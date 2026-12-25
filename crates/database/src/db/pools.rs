//! Connection pooling, read/write endpoint routing, and test-connection pinning.

use std::borrow::Cow;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime};

use futures_util::future::join_all;
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::config::database::{ConnectionConfig, Endpoint, Host as EndpointHost, PasswordProvider, Source};
use crate::db::{Driver, SqlStr};
use crate::error::ErrorInternals as _;
use crate::{Error, Result};

use super::Entry;
use super::driver::{DatabaseError, DriverConn, DriverOptions};
use super::migrations::refresh::Slot;
use super::routing::RoutingState;

/// How long a pooled connection may sit idle before it's pinged on checkout.
const PING_IDLE_AFTER: Duration = Duration::from_secs(1);

/// Maximum time an idle-connection ping waits before the connection is discarded.
const PING_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a test waits for its one connection, which only an unfinished transaction or query
/// can hold.
const TEST_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

const CHECKOUT_SAVEPOINT: &str = "SAVEPOINT laravel_checkout";
const CHECKOUT_RELEASE: &str = "RELEASE SAVEPOINT laravel_checkout";
const CHECKOUT_ROLLBACK: &str = "ROLLBACK TO SAVEPOINT laravel_checkout; RELEASE SAVEPOINT laravel_checkout";

/// A point in time on both clocks so suspend and checkpoint restores that pause `Instant` still count.
#[derive(Clone, Copy)]
struct Moment {
    monotonic: Instant,
    system: SystemTime,
}

impl Moment {
    fn now() -> Self {
        Self {
            monotonic: Instant::now(),
            system: SystemTime::now(),
        }
    }

    fn elapsed(self, now: Self) -> Duration {
        let monotonic = now.monotonic.saturating_duration_since(self.monotonic);
        let system = now.system.duration_since(self.system).unwrap_or_default();
        monotonic.max(system)
    }
}

struct IdleConn {
    conn: DriverConn,
    created_at: Moment,
    idle_since: Moment,
    needs_checkout_reset: bool,
    pending_rollback_to: Option<usize>,
}

struct PoolState {
    idle: Vec<IdleConn>,
    /// Connections currently checked out as [`Lease`]s.
    checked_out: usize,
    /// Connections currently closing asynchronously.
    in_flight_closes: usize,
    closed: bool,
}

/// A single-host connection pool managing [`DriverConn`] instances directly.
pub(crate) struct Pool {
    options: DriverOptions,
    password_provider: Option<PasswordProvider>,
    init_sql: Arc<Vec<SqlStr>>,
    acquire_timeout: Duration,
    idle_timeout: Option<Duration>,
    max_lifetime: Option<Duration>,
    ping_idle_after: Duration,
    ping_timeout: Duration,
    test_pinned: bool,
    pg_checkout_savepoint: bool,
    preserve_local_connection: bool,
    permits: Arc<Semaphore>,
    state: Mutex<PoolState>,
    drained: Notify,
    /// The test database the pool connects to, which no other test can take until the pool drops.
    slot: Option<Arc<Slot>>,
}

impl Pool {
    #[expect(clippy::too_many_arguments, reason = "only `lazy_pools` and the tests build pools")]
    fn new(
        options: DriverOptions,
        password_provider: Option<PasswordProvider>,
        init_sql: Arc<Vec<SqlStr>>,
        max_connections: u32,
        acquire_timeout: Duration,
        idle_timeout: Option<Duration>,
        max_lifetime: Option<Duration>,
        test_pinned: bool,
        slot: Option<Arc<Slot>>,
    ) -> Arc<Self> {
        let pg_checkout_savepoint = test_pinned && options.driver() == Driver::Postgres;
        #[cfg(feature = "database-sqlite")]
        let preserve_local_connection =
            matches!(&options, DriverOptions::Sqlite(sqlite) if sqlite.in_memory && !sqlite.shared_cache);
        #[cfg(not(feature = "database-sqlite"))]
        let preserve_local_connection = false;
        let embedded_reddb = options.is_embedded_reddb();
        let preserve_local_connection = preserve_local_connection || embedded_reddb;
        let (max_connections, idle_timeout, max_lifetime) = if embedded_reddb {
            (1, None, None)
        } else {
            (max_connections, idle_timeout, max_lifetime)
        };
        let pool = Arc::new(Self {
            options,
            password_provider,
            init_sql,
            acquire_timeout,
            idle_timeout,
            max_lifetime,
            ping_idle_after: PING_IDLE_AFTER,
            ping_timeout: PING_TIMEOUT,
            test_pinned,
            pg_checkout_savepoint,
            preserve_local_connection,
            permits: Arc::new(Semaphore::new(max_connections as usize)),
            state: Mutex::new(PoolState {
                idle: Vec::new(),
                checked_out: 0,
                in_flight_closes: 0,
                closed: false,
            }),
            drained: Notify::new(),
            slot,
        });

        if !test_pinned
            && (idle_timeout.is_some() || max_lifetime.is_some())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(reap_idle(Arc::downgrade(&pool)));
        }

        pool
    }

    fn state(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn size(&self) -> usize {
        let state = self.state();
        state.idle.len() + state.checked_out
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state().closed
    }

    fn is_drained(&self) -> bool {
        let state = self.state();
        state.closed && state.idle.is_empty() && state.checked_out == 0 && state.in_flight_closes == 0
    }

    fn is_expired(&self, entry: &IdleConn, now: Moment) -> bool {
        !self.test_pinned
            && (self
                .idle_timeout
                .is_some_and(|limit| entry.idle_since.elapsed(now) >= limit)
                || self
                    .max_lifetime
                    .is_some_and(|limit| entry.created_at.elapsed(now) >= limit))
    }

    fn finish_closes(&self, count: usize) {
        let notify = {
            let mut state = self.state();
            state.in_flight_closes = state.in_flight_closes.saturating_sub(count);
            state.closed && state.checked_out == 0 && state.in_flight_closes == 0
        };
        if notify {
            self.drained.notify_waiters();
        }
    }

    fn spawn_close(self: &Arc<Self>, conns: Vec<DriverConn>) {
        // The test's runtime may end before a spawned close runs, and SQLite refuses the next test's
        // writes until this test's connection closes...
        let conns = if self.test_pinned || self.slot.is_some() {
            self.close_blocking(conns)
        } else {
            conns
        };
        if conns.is_empty() {
            return;
        }
        let count = conns.len();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let pool = Arc::clone(self);
            runtime.spawn(async move {
                join_all(conns.into_iter().map(DriverConn::close)).await;
                pool.finish_closes(count);
            });
        } else {
            drop(conns);
            self.finish_closes(count);
        }
    }

    /// Close the connections that can close without being awaited, and return the others.
    fn close_blocking(&self, conns: Vec<DriverConn>) -> Vec<DriverConn> {
        let count = conns.len();
        let open: Vec<DriverConn> = conns.into_iter().filter_map(DriverConn::close_blocking).collect();
        self.finish_closes(count - open.len());
        open
    }

    fn close_in_background(self: &Arc<Self>, conn: DriverConn) {
        self.state().in_flight_closes += 1;
        self.spawn_close(vec![conn]);
    }

    fn retire(self: &Arc<Self>) {
        let to_close = {
            let mut state = self.state();
            state.closed = true;
            self.permits.close();
            let conns: Vec<DriverConn> = state.idle.drain(..).map(|entry| entry.conn).collect();
            state.in_flight_closes += conns.len();
            conns
        };
        self.spawn_close(to_close);
        self.drained.notify_waiters();
    }

    async fn close(&self) {
        self.permits.close();
        loop {
            let (to_close, waiting) = {
                let mut state = self.state();
                state.closed = true;
                let conns: Vec<DriverConn> = state.idle.drain(..).map(|entry| entry.conn).collect();
                (conns, state.checked_out > 0 || state.in_flight_closes > 0)
            };
            if !to_close.is_empty() {
                join_all(to_close.into_iter().map(DriverConn::close)).await;
            }
            if !waiting {
                break;
            }
            let notified = self.drained.notified();
            {
                let state = self.state();
                if state.checked_out == 0 && state.in_flight_closes == 0 {
                    continue;
                }
            }
            notified.await;
        }
    }

    fn sweep_expired(&self) -> Vec<DriverConn> {
        let now = Moment::now();
        let mut state = self.state();
        if state.closed {
            return state.idle.drain(..).map(|e| e.conn).collect();
        }
        let mut expired = Vec::new();
        let mut kept = Vec::with_capacity(state.idle.len());
        for entry in state.idle.drain(..) {
            if entry.conn.is_closed() || self.is_expired(&entry, now) {
                expired.push(entry.conn);
            } else {
                kept.push(entry);
            }
        }
        state.idle = kept;
        expired
    }

    async fn acquire(self: &Arc<Self>, deadline: tokio::time::Instant) -> std::result::Result<Lease, DatabaseError> {
        if self.is_closed() {
            return Err(DatabaseError::PoolClosed);
        }

        let permit = tokio::time::timeout_at(deadline, Arc::clone(&self.permits).acquire_owned())
            .await
            .map_err(|_| DatabaseError::PoolTimedOut)?
            .map_err(|_| DatabaseError::PoolClosed)?;

        loop {
            let now = Moment::now();
            let (popped, stale) = {
                let mut state = self.state();
                if state.closed {
                    return Err(DatabaseError::PoolClosed);
                }
                let mut stale = Vec::new();
                let popped = loop {
                    let Some(entry) = state.idle.pop() else {
                        break None;
                    };
                    if entry.conn.is_closed() || self.is_expired(&entry, now) {
                        stale.push(entry.conn);
                        continue;
                    }
                    break Some(entry);
                };
                state.in_flight_closes += stale.len();
                (popped, stale)
            };
            self.spawn_close(stale);

            let Some(mut entry) = popped else {
                break;
            };

            // Roll back a dropped transaction before the checkout reset, whose release would keep its writes.
            if let Some(depth) = entry.pending_rollback_to {
                if depth == 0 {
                    // Roll back in place to preserve the local database.
                    let _ = entry.conn.execute_simple("ROLLBACK").await;
                } else {
                    let sql = super::transaction::rollback_savepoint_sql(depth);
                    if entry.conn.execute_simple(&sql).await.is_err() {
                        self.close_in_background(entry.conn);
                        if self.test_pinned {
                            return Err(DatabaseError::Protocol(
                                "failed to roll back abandoned transaction on pinned test connection".into(),
                            ));
                        }
                        continue;
                    }
                }
            }

            if self.pg_checkout_savepoint && entry.needs_checkout_reset {
                if entry.conn.execute_simple(CHECKOUT_RELEASE).await.is_err() {
                    let _ = entry.conn.execute_simple(CHECKOUT_ROLLBACK).await;
                }
                let _ = entry.conn.execute_simple(CHECKOUT_SAVEPOINT).await;
            }

            if !self.test_pinned && entry.idle_since.elapsed(now) > self.ping_idle_after {
                let ping_deadline = (tokio::time::Instant::now() + self.ping_timeout).min(deadline);
                match tokio::time::timeout_at(ping_deadline, entry.conn.ping()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        self.close_in_background(entry.conn);
                        continue;
                    }
                    Err(_) => {
                        self.close_in_background(entry.conn);
                        if ping_deadline >= deadline || tokio::time::Instant::now() >= deadline {
                            return Err(DatabaseError::PoolTimedOut);
                        }
                        continue;
                    }
                }
            }

            return Ok(self.checkout(entry.conn, entry.created_at, permit));
        }

        let options = self.connect_options(deadline).await?;
        let mut conn = DriverConn::connect(&options, deadline).await?;
        let setup = tokio::time::timeout_at(deadline, async {
            for statement in self.init_sql.iter() {
                conn.execute_simple(statement.as_str()).await?;
            }
            if self.test_pinned {
                conn.execute_simple("BEGIN").await?;
            }
            if self.pg_checkout_savepoint {
                conn.execute_simple(CHECKOUT_SAVEPOINT).await?;
            }
            Ok::<_, DatabaseError>(())
        })
        .await;
        match setup {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                self.close_in_background(conn);
                return Err(error);
            }
            Err(_) => {
                self.close_in_background(conn);
                return Err(DatabaseError::PoolTimedOut);
            }
        }

        if self.is_closed() {
            self.close_in_background(conn);
            return Err(DatabaseError::PoolClosed);
        }

        Ok(self.checkout(conn, Moment::now(), permit))
    }

    /// The options a new physical connection connects with, with the provider's password when
    /// the connection has one.
    async fn connect_options(
        &self,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Cow<'_, DriverOptions>, DatabaseError> {
        let Some(provider) = &self.password_provider else {
            return Ok(Cow::Borrowed(&self.options));
        };
        let mut options = self.options.clone();
        let Some((request, password)) = options.login() else {
            return Ok(Cow::Borrowed(&self.options));
        };
        let provided = tokio::time::timeout_at(deadline, provider.password(request))
            .await
            .map_err(|_| DatabaseError::PoolTimedOut)?
            .map_err(DatabaseError::Password)?;
        *password = Some(provided);

        Ok(Cow::Owned(options))
    }

    fn checkout(self: &Arc<Self>, conn: DriverConn, created_at: Moment, permit: OwnedSemaphorePermit) -> Lease {
        self.state().checked_out += 1;
        Lease {
            conn: Some(Box::new(conn)),
            pool: Arc::clone(self),
            _permit: permit,
            created_at,
            clean: AtomicBool::new(false),
            close_on_drop: false,
            base_tx_depth: usize::from(self.test_pinned),
            pending_rollback_to: None,
        }
    }
}

async fn reap_idle(pool: Weak<Pool>) {
    loop {
        let interval = {
            let Some(pool) = pool.upgrade() else {
                return;
            };
            if pool.is_closed() {
                return;
            }
            let base = pool
                .idle_timeout
                .or(pool.max_lifetime)
                .unwrap_or(Duration::from_secs(30));
            (base / 2).clamp(Duration::from_secs(1), Duration::from_secs(30))
        };
        tokio::time::sleep(interval).await;
        let Some(pool) = pool.upgrade() else {
            return;
        };
        if pool.is_closed() {
            return;
        }
        let expired = pool.sweep_expired();
        if !expired.is_empty() {
            join_all(expired.into_iter().map(DriverConn::close)).await;
        }
    }
}

/// A connection checked out from a [`Pool`]. Once marked clean, dropping it returns the connection
/// to the pool's idle stack; otherwise it's closed and discarded (except for healthy pinned test
/// connections, which stay alive for the test's transaction).
pub(crate) struct Lease {
    conn: Option<Box<DriverConn>>,
    pool: Arc<Pool>,
    _permit: OwnedSemaphorePermit,
    created_at: Moment,
    clean: AtomicBool,
    close_on_drop: bool,
    base_tx_depth: usize,
    pending_rollback_to: Option<usize>,
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("clean", &self.clean.load(Ordering::Relaxed))
            .field("close_on_drop", &self.close_on_drop)
            .field("base_tx_depth", &self.base_tx_depth)
            .finish_non_exhaustive()
    }
}

impl Lease {
    /// Mark the connection free of unread results and open transactions, after a statement ran to completion.
    pub(crate) fn mark_clean(&mut self) {
        self.clean.store(true, Ordering::Release);
    }

    /// Borrow the underlying driver connection alongside the clean-boundary flag for streaming cursors.
    pub(crate) fn conn_and_clean(&mut self) -> (&mut DriverConn, &AtomicBool) {
        (
            self.conn
                .as_deref_mut()
                .expect("a lease holds its connection until dropped"),
            &self.clean,
        )
    }

    /// Close the connection when the lease drops instead of returning it to the pool.
    pub(crate) fn close_on_drop(&mut self) {
        self.clean.store(false, Ordering::Release);
        self.close_on_drop = true;
    }

    /// Discard the connection on drop to roll back an abandoned root transaction, except on a
    /// local database that needs to keep its connection (there, queue a `ROLLBACK` instead).
    pub(crate) fn rollback_root_on_drop(&mut self) {
        if self.pool.preserve_local_connection {
            self.set_pending_rollback(0);
        } else {
            self.close_on_drop();
        }
    }

    /// Number of ambient transaction levels opened by the pool itself (`1` for a pinned test connection, `0` otherwise).
    pub(crate) const fn base_tx_depth(&self) -> usize {
        self.base_tx_depth
    }

    /// Record a savepoint depth that must be rolled back before the next checkout uses this pinned connection.
    pub(crate) fn set_pending_rollback(&mut self, depth: usize) {
        self.pending_rollback_to = Some(match self.pending_rollback_to {
            Some(existing) => existing.min(depth),
            None => depth,
        });
    }
}

impl Deref for Lease {
    type Target = DriverConn;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_deref()
            .expect("a lease holds its connection until dropped")
    }
}

impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_deref_mut()
            .expect("a lease holds its connection until dropped")
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take().map(|boxed| *boxed) else {
            return;
        };

        let mut discard = None;
        let notify;
        {
            let mut state = self.pool.state();
            state.checked_out = state.checked_out.saturating_sub(1);
            let is_clean = self.clean.load(Ordering::Acquire);
            let reusable = !state.closed
                && !self.close_on_drop
                && !conn.is_closed()
                && (is_clean || self.pool.test_pinned || self.pool.preserve_local_connection);

            if reusable {
                state.idle.push(IdleConn {
                    conn,
                    created_at: self.created_at,
                    idle_since: Moment::now(),
                    needs_checkout_reset: self.pool.pg_checkout_savepoint,
                    pending_rollback_to: self.pending_rollback_to,
                });
            } else {
                state.in_flight_closes += 1;
                discard = Some(conn);
            }

            notify = state.closed && state.checked_out == 0 && state.in_flight_closes == 0;
        }

        if let Some(conn) = discard {
            self.pool.spawn_close(vec![conn]);
        }
        if notify {
            self.pool.drained.notify_waiters();
        }
    }
}

#[derive(Default)]
pub(super) struct Lifecycle(Mutex<Resources>);

#[derive(Default)]
struct Resources {
    closed: bool,
    pools: Vec<Arc<Vec<Arc<Pool>>>>,
}

impl Lifecycle {
    fn register(&self, pools: &Arc<Vec<Arc<Pool>>>) -> Result<()> {
        let accepted = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if resources.closed {
                false
            } else {
                resources
                    .pools
                    .retain(|group| !group.iter().all(|pool| pool.is_drained()));
                resources.pools.push(Arc::clone(pools));
                true
            }
        };
        if !accepted {
            for pool in pools.iter() {
                pool.retire();
            }
            return Err(DatabaseError::PoolClosed.into());
        }
        Ok(())
    }

    fn is_closed(&self) -> bool {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).closed
    }

    pub(super) fn shutdown(&self) -> impl Future<Output = ()> + Send + use<> {
        let groups = {
            let mut resources = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            resources.closed = true;
            resources.pools.clone()
        };
        for group in &groups {
            for pool in group.iter() {
                pool.retire();
            }
        }
        async move {
            let futs = groups.iter().flat_map(|group| group.iter().map(|pool| pool.close()));
            join_all(futs).await;
        }
    }
}

/// How a connection's pools connect.
#[derive(Clone)]
pub(super) enum Mode {
    /// As the connection's configuration says.
    Configured,
    /// For a test that refreshes the database: one physical connection per pool, never replaced,
    /// to `slot`'s database instead of the configured one when it's set. When `pinned`, the
    /// connection begins a transaction as it connects and never commits it.
    Test { slot: Option<Arc<Slot>>, pinned: bool },
}

impl Mode {
    /// The database that replaces the connection's configured one.
    pub(super) fn database(&self) -> Option<&Source> {
        match self {
            Self::Test { slot, .. } => slot.as_ref().map(|slot| &slot.source),
            Self::Configured => None,
        }
    }
}

pub(super) struct Pools {
    pub(super) writer: Group,
    /// Readers, when the configuration names them. Reads use the writer otherwise.
    pub(super) reader: Option<Group>,
    /// A connection of their own for handles outside the transaction, which a pinned writer's one
    /// connection can't give them while a transaction holds it. SQLite has none, so those handles
    /// use the writer.
    pub(super) outside_transaction: Option<Group>,
}

impl Pools {
    pub(super) fn new(mode: Mode, config: &ConnectionConfig) -> Self {
        let reader = (matches!(mode, Mode::Configured) && config.read.is_some()).then(|| Group::new(mode.clone()));
        let outside_transaction = (matches!(mode, Mode::Test { pinned: true, .. }) && !is_sqlite(&config.source))
            .then(|| Group::new(mode.clone()));
        Self {
            writer: Group::new(mode),
            reader,
            outside_transaction,
        }
    }

    pub(super) const fn mode(&self) -> &Mode {
        &self.writer.mode
    }

    fn groups(&self) -> impl Iterator<Item = &Group> {
        [
            Some(&self.writer),
            self.reader.as_ref(),
            self.outside_transaction.as_ref(),
        ]
        .into_iter()
        .flatten()
    }

    pub(super) fn retire(&self) {
        self.groups().for_each(Group::retire);
    }

    pub(super) async fn close(&self) {
        self.retire();
        for group in self.groups() {
            if let Some(pools) = group.pools.get() {
                join_all(pools.iter().map(|pool| pool.close())).await;
            }
        }
    }
}

pub(super) struct Group {
    id: u64,
    mode: Mode,
    pools: OnceCell<Arc<Vec<Arc<Pool>>>>,
    preferred: AtomicUsize,
    retired: AtomicBool,
}

impl Group {
    fn new(mode: Mode) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            mode,
            pools: OnceCell::new(),
            preferred: AtomicUsize::new(0),
            retired: AtomicBool::new(false),
        }
    }

    async fn pools(&self, entry: &Entry, endpoint: Option<&Endpoint>) -> Result<&Arc<Vec<Arc<Pool>>>> {
        if entry.lifecycle.is_closed() || self.retired.load(Ordering::Acquire) {
            return Err(DatabaseError::PoolClosed.into());
        }
        let pools = self
            .pools
            .get_or_try_init(|| async {
                let pools = Arc::new(lazy_pools(entry, endpoint, &self.mode)?);
                entry.lifecycle.register(&pools)?;
                Ok::<_, Error>(pools)
            })
            .await?;

        if self.retired.load(Ordering::Acquire) || entry.lifecycle.is_closed() {
            for pool in pools.iter() {
                pool.retire();
            }
            return Err(DatabaseError::PoolClosed.into());
        }

        Ok(pools)
    }

    fn preferred(&self, state: Option<&RoutingState>, count: usize) -> Result<usize> {
        let Some(state) = state else {
            return Ok(self.preferred.load(Ordering::Acquire));
        };
        let mut reader = state.reader.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((id, index)) = *reader
            && id == self.id
        {
            return Ok(index);
        }
        let index = random_index(count)?;
        *reader = Some((self.id, index));
        Ok(index)
    }

    pub(super) async fn acquire(
        &self,
        entry: &Entry,
        endpoint: Option<&Endpoint>,
        state: Option<&RoutingState>,
    ) -> Result<Lease> {
        let pools = self.pools(entry, endpoint).await?;
        let start = self.preferred(state, pools.len())?;
        let mut last_error = DatabaseError::PoolClosed;
        let mut last_pool: Option<&Arc<Pool>> = None;

        for offset in 0..pools.len() {
            let index = (start + offset) % pools.len();
            let timeout = pools[index].acquire_timeout;
            let deadline = tokio::time::Instant::now() + timeout;
            match pools[index].acquire(deadline).await {
                Ok(lease) => {
                    if let Some(state) = state {
                        *state.reader.lock().unwrap_or_else(PoisonError::into_inner) = Some((self.id, index));
                    } else {
                        self.preferred.store(index, Ordering::Release);
                    }
                    return Ok(lease);
                }
                Err(error) => {
                    last_error = error;
                    last_pool = Some(&pools[index]);
                }
            }
            if self.retired.load(Ordering::Acquire) {
                break;
            }
        }

        let held = pools.iter().any(|pool| pool.size() > 0);
        let context = if last_error.is_connection_refused() {
            match last_pool.and_then(|pool| pool.options.endpoint_display()) {
                Some(address) => format!(
                    "couldn't connect to database `{}` at `{address}`; make sure the database server is running",
                    entry.name
                ),
                None => format!(
                    "couldn't connect to database `{}`; make sure the database server is running",
                    entry.name
                ),
            }
        } else if matches!(self.mode, Mode::Test { .. }) && held && matches!(last_error, DatabaseError::PoolTimedOut) {
            format!(
                "couldn't acquire a connection to database `{}`: a test that refreshes the database runs on \
                 one connection, and an unfinished transaction or query is holding it",
                entry.name
            )
        } else {
            format!("couldn't acquire a connection to database `{}`", entry.name)
        };
        Err(crate::Error::wrap(last_error, context))
    }

    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        if let Some(pools) = self.pools.get() {
            for pool in pools.iter() {
                pool.retire();
            }
        }
    }
}

fn lazy_pools(entry: &Entry, endpoint: Option<&Endpoint>, mode: &Mode) -> Result<Vec<Arc<Pool>>> {
    let config = &entry.config;
    let expected = entry.driver;
    let targets = match mode.database() {
        Some(database) => vec![(Cow::Borrowed(database), None)],
        None => shuffled_targets(&config.source, endpoint)?,
    };

    if config.max_connections == 0 {
        return Err(crate::error::fail(
            "database `max_connections` must be greater than zero",
        ));
    }
    if config.time_precision > 6 {
        return Err(crate::error::fail(format!(
            "database `time_precision` must be 6 or less, not {}: databases keep at most microseconds",
            config.time_precision
        )));
    }

    if config.password_provider.is_some() && expected == Driver::Sqlite {
        return Err(crate::error::fail(format!(
            "database `{}` has a password provider, but SQLite connections don't log in with a password",
            entry.name
        )));
    }

    let statements = Arc::new(config.init_sql.clone());
    targets
        .into_iter()
        .map(|(source, host)| {
            let options = DriverOptions::resolve(&source, &entry.base_path, host)?;
            if options.is_embedded_reddb() && (config.read.is_some() || config.write.is_some()) {
                return Err(crate::error::fail(
                    "embedded RedDB cannot use separate read or write endpoints",
                ));
            }
            if !DriverOptions::same_backend(options.driver(), expected) {
                return Err(crate::error::fail(format!(
                    "database endpoint for `{}` doesn't use {}",
                    entry.name, expected
                )));
            }
            let pool = match mode {
                Mode::Configured => Pool::new(
                    options,
                    config.password_provider.clone(),
                    Arc::clone(&statements),
                    config.max_connections,
                    *config.acquire_timeout,
                    config.idle_timeout.map(Duration::from),
                    config.max_lifetime.map(Duration::from),
                    false,
                    None,
                ),
                Mode::Test { slot, pinned } => Pool::new(
                    options,
                    config.password_provider.clone(),
                    Arc::clone(&statements),
                    1,
                    (*config.acquire_timeout).min(TEST_ACQUIRE_TIMEOUT),
                    None,
                    None,
                    *pinned,
                    slot.clone(),
                ),
            };
            Ok(pool)
        })
        .collect()
}

fn is_sqlite(source: &Source) -> bool {
    DriverOptions::detect_driver(source) == Some(Driver::Sqlite)
}

fn shuffled_targets<'a>(
    source: &'a Source,
    endpoint: Option<&'a Endpoint>,
) -> Result<Vec<(Cow<'a, Source>, Option<&'a str>)>> {
    let mut targets: Vec<_> = match endpoint {
        Some(endpoint) if !endpoint.hosts.is_empty() => endpoint
            .hosts
            .iter()
            .map(|host| match host {
                EndpointHost::Address(address) => (Cow::Borrowed(source), Some(address.as_str())),
                EndpointHost::Url(url) => (Cow::Owned(Source::Url(url.clone())), None),
            })
            .collect(),
        _ => vec![(Cow::Borrowed(source), None)],
    };
    for last in (1..targets.len()).rev() {
        targets.swap(last, random_index(last + 1)?);
    }

    Ok(targets)
}

fn random_index(count: usize) -> Result<usize> {
    if count == 1 {
        return Ok(0);
    }
    let mut bytes = [0; size_of::<usize>()];
    getrandom::fill(&mut bytes).map_err(|_| crate::error::fail("couldn't randomize database hosts"))?;
    Ok(usize::from_ne_bytes(bytes) % count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moment_elapsed_counts_suspended_time_and_ignores_backward_clock_steps() {
        let now = Moment::now();
        let before_suspend = Moment {
            monotonic: now.monotonic,
            system: now.system - Duration::from_mins(5),
        };
        assert_eq!(before_suspend.elapsed(now), Duration::from_mins(5));

        let after_step_back = Moment {
            monotonic: now.monotonic + Duration::from_mins(2),
            system: now.system - Duration::from_hours(1),
        };
        assert_eq!(now.elapsed(after_step_back), Duration::from_mins(2));
    }

    #[cfg(feature = "database-postgres")]
    mod postgres_timeouts {
        use super::*;

        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        use tokio::net::TcpListener;

        use crate::config::database::{PostgresOptions, SslMode};

        #[derive(Clone, Copy)]
        enum Behavior {
            StallFirstConnAfterSetup,
            StallAfterQuery(usize),
        }

        const PG_AUTH_AND_READY: &[u8] = &[b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'];
        const PG_EMPTY_QUERY_READY: &[u8] = &[b'I', 0, 0, 0, 4, b'Z', 0, 0, 0, 5, b'I'];
        const PG_COMMAND_COMPLETE_READY: &[u8] = &[b'C', 0, 0, 0, 7, b'O', b'K', 0, b'Z', 0, 0, 0, 5, b'I'];

        async fn spawn_pg_server(behavior: Behavior) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let connections = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&connections);

            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let conn_index = counter.fetch_add(1, Ordering::AcqRel);
                    tokio::spawn(async move {
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).await.is_err() {
                            return;
                        }
                        let startup_len = u32::from_be_bytes(len_buf) as usize;
                        let mut startup = vec![0u8; startup_len.saturating_sub(4)];
                        if stream.read_exact(&mut startup).await.is_err() {
                            return;
                        }

                        if stream.write_all(PG_AUTH_AND_READY).await.is_err() {
                            return;
                        }

                        let mut query_index = 0usize;
                        let mut header = [0u8; 5];
                        while stream.read_exact(&mut header).await.is_ok() {
                            let msg_len = u32::from_be_bytes(header[1..5].try_into().unwrap()) as usize;
                            let mut body = vec![0u8; msg_len.saturating_sub(4)];
                            if stream.read_exact(&mut body).await.is_err() {
                                return;
                            }
                            if header[0] == b'X' {
                                return;
                            }
                            if header[0] != b'Q' {
                                continue;
                            }

                            let should_stall = match behavior {
                                Behavior::StallFirstConnAfterSetup => conn_index == 0 && query_index >= 1,
                                Behavior::StallAfterQuery(after) => query_index >= after,
                            };
                            query_index += 1;

                            if should_stall {
                                std::future::pending::<()>().await;
                            }

                            let reply = if body == [0] {
                                PG_EMPTY_QUERY_READY
                            } else {
                                PG_COMMAND_COMPLETE_READY
                            };
                            if stream.write_all(reply).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            });

            (port, connections, task)
        }

        fn test_pool(
            port: u16,
            init_sql: Vec<SqlStr>,
            acquire_timeout: Duration,
            ping_idle_after: Duration,
            ping_timeout: Duration,
        ) -> Arc<Pool> {
            let mut pg = PostgresOptions::new();
            pg.host = "127.0.0.1".into();
            pg.port = port;
            pg.ssl_mode = SslMode::Disable;

            let mut pool = Pool::new(
                DriverOptions::Postgres(pg),
                None,
                Arc::new(init_sql),
                2,
                acquire_timeout,
                None,
                None,
                false,
                None,
            );
            Arc::get_mut(&mut pool).unwrap().ping_idle_after = ping_idle_after;
            Arc::get_mut(&mut pool).unwrap().ping_timeout = ping_timeout;
            pool
        }

        fn provided_pool(port: u16, acquire_timeout: Duration, provider: PasswordProvider) -> Arc<Pool> {
            let mut pg = PostgresOptions::new();
            pg.host = "127.0.0.1".into();
            pg.port = port;
            pg.ssl_mode = SslMode::Disable;

            Pool::new(
                DriverOptions::Postgres(pg),
                Some(provider),
                Arc::new(Vec::new()),
                2,
                acquire_timeout,
                None,
                None,
                false,
                None,
            )
        }

        #[tokio::test]
        async fn a_failed_password_provider_fails_the_acquire_without_connecting() {
            #[derive(Debug, thiserror::Error)]
            #[error("the token service is down")]
            struct TokenServiceDown;

            let (port, connections, server) = spawn_pg_server(Behavior::StallAfterQuery(usize::MAX)).await;
            let provider = PasswordProvider::new(|_| async { Err(crate::Error::from(TokenServiceDown)) });
            let pool = provided_pool(port, Duration::from_secs(5), provider);

            let result = pool.acquire(tokio::time::Instant::now() + pool.acquire_timeout).await;
            let Err(error @ DatabaseError::Password(_)) = result else {
                panic!("expected the provider's error, got {result:?}");
            };
            assert!(error.to_string().contains("the token service is down"), "{error}");
            let DatabaseError::Password(ref provider_error) = error else {
                unreachable!();
            };
            assert!(provider_error.is::<TokenServiceDown>());
            let wrapped = crate::Error::wrap(error, "couldn't acquire a connection");
            assert!(wrapped.chain().any(|cause| cause.is::<TokenServiceDown>()));
            assert_eq!(connections.load(Ordering::Acquire), 0);

            pool.close().await;
            server.abort();
        }

        #[tokio::test]
        async fn a_stalled_password_provider_stops_at_the_acquire_deadline() {
            let (port, connections, server) = spawn_pg_server(Behavior::StallAfterQuery(usize::MAX)).await;
            let provider = PasswordProvider::new(|_| std::future::pending());
            let pool = provided_pool(port, Duration::from_millis(150), provider);

            let started = Instant::now();
            let result = pool.acquire(tokio::time::Instant::now() + pool.acquire_timeout).await;
            assert!(matches!(result, Err(DatabaseError::PoolTimedOut)), "got {result:?}");
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the provider held the acquire for {:?} past its 150ms deadline",
                started.elapsed()
            );
            assert_eq!(connections.load(Ordering::Acquire), 0);

            pool.close().await;
            server.abort();
        }

        #[tokio::test]
        async fn stalled_idle_ping_discards_the_connection_and_reconnects() {
            let (port, connections, server) = spawn_pg_server(Behavior::StallFirstConnAfterSetup).await;
            let pool = test_pool(
                port,
                Vec::new(),
                Duration::from_secs(5),
                Duration::from_millis(20),
                Duration::from_millis(150),
            );

            let mut first = pool
                .acquire(tokio::time::Instant::now() + pool.acquire_timeout)
                .await
                .unwrap();
            first.mark_clean();
            drop(first);

            tokio::time::sleep(Duration::from_millis(40)).await;

            let started = Instant::now();
            let second = pool.acquire(tokio::time::Instant::now() + pool.acquire_timeout).await;
            assert!(second.is_ok(), "expected reconnect after stalled ping, got {second:?}");
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "reconnect waited {:?} instead of timing out the ping at 150ms",
                started.elapsed()
            );
            assert_eq!(connections.load(Ordering::Acquire), 2);

            drop(second);
            pool.close().await;
            server.abort();
        }

        #[tokio::test]
        async fn stalled_idle_ping_stops_at_a_shorter_acquire_deadline() {
            let (port, connections, server) = spawn_pg_server(Behavior::StallFirstConnAfterSetup).await;
            let pool = test_pool(
                port,
                Vec::new(),
                Duration::from_millis(150),
                Duration::from_millis(20),
                Duration::from_secs(5),
            );

            let mut first = pool
                .acquire(tokio::time::Instant::now() + Duration::from_secs(5))
                .await
                .unwrap();
            first.mark_clean();
            drop(first);

            tokio::time::sleep(Duration::from_millis(40)).await;

            let started = Instant::now();
            let result = pool.acquire(tokio::time::Instant::now() + pool.acquire_timeout).await;
            assert!(matches!(result, Err(DatabaseError::PoolTimedOut)), "got {result:?}");
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "acquire waited {:?} past its 150ms deadline",
                started.elapsed()
            );
            assert_eq!(connections.load(Ordering::Acquire), 1);

            pool.close().await;
            server.abort();
        }

        #[tokio::test]
        async fn stalled_post_connect_setup_stops_at_the_acquire_deadline() {
            for (behavior, init_sql) in [
                (Behavior::StallAfterQuery(0), Vec::new()),
                (Behavior::StallAfterQuery(1), vec![SqlStr::from_static("SELECT 1")]),
            ] {
                let (port, _, server) = spawn_pg_server(behavior).await;
                let pool = test_pool(
                    port,
                    init_sql,
                    Duration::from_millis(150),
                    PING_IDLE_AFTER,
                    PING_TIMEOUT,
                );

                let started = Instant::now();
                let result = pool.acquire(tokio::time::Instant::now() + pool.acquire_timeout).await;
                assert!(matches!(result, Err(DatabaseError::PoolTimedOut)), "got {result:?}");
                assert!(
                    started.elapsed() < Duration::from_secs(2),
                    "setup waited {:?} past its 150ms deadline",
                    started.elapsed()
                );

                pool.close().await;
                server.abort();
            }
        }
    }
}

//! Managed database connection handles.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::config::database::ConnectionConfig;
use crate::context::Internals;
use crate::{Error, Result};

use super::callbacks::{Enclosing, TransactionObserver};
use super::driver::DatabaseError;
use super::pools::{Lease, Pools};
use super::query::Source;
use super::routing::RoutingState;
use super::transaction::Joined;
use super::{Driver, Entry, Query, SqlSafeStr, Transaction};

/// A handle to a managed database connection on any enabled backend.
///
/// Get one with [`db::connection`](super::connection) or
/// [`db::default_connection`](super::default_connection). Clones share the connection's reader and
/// writer pools, which open lazily on the first query that needs them.
#[derive(Clone)]
pub struct Connection {
    pub(super) entry: Arc<Entry>,
    outside_transaction: bool,
}

/// The pools a connection comes from: the reader, routed by the request's state, or the writer.
#[derive(Clone, Copy, Debug)]
pub(super) enum Side<'a> {
    Reader(Option<&'a RoutingState>),
    Writer,
}

impl Connection {
    pub(super) const fn new(entry: Arc<Entry>) -> Self {
        Self {
            entry,
            outside_transaction: false,
        }
    }

    /// Return a handle whose queries don't join a transaction open on this connection.
    ///
    /// The queries run on another pooled connection, so they don't see the transaction's uncommitted
    /// rows, and the transaction's rollback doesn't undo them.
    ///
    /// On writable SQLite connections, Laravel starts transactions with `BEGIN IMMEDIATE`. Writes
    /// to the same database through this handle must wait for the transaction to end and may time out.
    #[must_use]
    pub const fn outside_transaction(mut self) -> Self {
        self.outside_transaction = true;
        self
    }

    /// Return the name the connection is registered under, or `on-demand` for one from
    /// [`DatabaseManager::connect`](super::DatabaseManager::connect).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.entry.name
    }

    /// Return the database backend's name, such as `PostgreSQL`, `MySQL`, `MariaDB`, or `SQLite`.
    #[must_use]
    pub fn driver_name(&self) -> &'static str {
        self.entry.driver.name()
    }

    /// Return the connection's SQL dialect.
    #[must_use]
    pub fn driver(&self) -> Driver {
        self.entry.driver
    }

    /// Return the configuration this handle was created with. A later
    /// [`add_connection`](super::DatabaseManager::add_connection) under the same name doesn't change it.
    /// The configuration may hold credentials, so don't log or serialize it.
    #[must_use]
    pub fn configuration(&self) -> &ConnectionConfig {
        &self.entry.config
    }

    /// Where writes go: a test's own database, the writer's first URL, or the connection's source.
    pub(crate) fn writer_source(&self) -> crate::config::database::Source {
        self.entry.writer_source()
    }

    /// The application's base path, which a relative SQLite file is in.
    pub(crate) fn base_path(&self) -> std::path::PathBuf {
        self.entry.base_path.clone()
    }

    fn uses_writer(&self, state: Option<&RoutingState>, force_write: bool) -> bool {
        force_write || state.is_none_or(|state| state.uses_writer(self.entry.config.sticky))
    }

    /// Lease a writer connection for the framework's own queries and transactions, which decide
    /// whether to join an open transaction before they lease.
    pub(crate) async fn lease(&self) -> Result<Lease> {
        self.acquire_from_pools(Side::Writer).await
    }

    /// Acquire from `side`'s pools. A lost connection replaces the pools and closes the old ones,
    /// which fails every wait on them, so a closed wait moves to the new pools.
    pub(super) async fn acquire_from_pools(&self, side: Side<'_>) -> Result<Lease> {
        let pools = self.entry.pools();
        let acquired = self.acquire_in(&pools, side).await;
        let current = self.entry.pools();
        match acquired {
            Err(error)
                if !Arc::ptr_eq(&pools, &current)
                    && matches!(error.downcast_ref::<DatabaseError>(), Some(DatabaseError::PoolClosed)) =>
            {
                self.acquire_in(&current, side).await
            }
            acquired => acquired,
        }
    }

    async fn acquire_in(&self, pools: &Pools, side: Side<'_>) -> Result<Lease> {
        let config = &self.entry.config;
        let (group, endpoint, state) = match (side, &pools.reader, &pools.outside_transaction) {
            (Side::Reader(state), Some(reader), _) => (reader, config.read.as_ref(), state),
            (_, _, Some(outside)) if self.outside_transaction => (outside, config.write.as_ref(), None),
            _ => (&pools.writer, config.write.as_ref(), None),
        };
        group.acquire(&self.entry, endpoint, state).await
    }

    /// The open transaction level that this handle's queries join in the current task, if any.
    pub(super) fn joined(&self, sql: Option<&str>) -> Result<Option<Joined>> {
        if self.outside_transaction {
            return Ok(None);
        }
        match super::callbacks::enclosing(self.entry.id) {
            Enclosing::Outside => Ok(None),
            Enclosing::Joins(frame) => Ok(Joined::from_frame(frame)),
            Enclosing::OtherTask => {
                let query = sql.map_or_else(|| "this query".to_owned(), |sql| format!("the query `{sql}`"));
                Err(crate::error::fail(format!(
                    "database connection `{}` has a transaction open in another task, such as the one that \
                         spawned this task, and {query} can't join it from here; await the work inside the \
                         transaction instead of spawning it, spawn it after the transaction, or use \
                         `task::background` to run it outside the transaction",
                    self.entry.name
                )))
            }
        }
    }

    /// Return whether this handle's queries join a transaction open on this connection in the
    /// current task.
    ///
    /// It's `true` inside a [`transaction`](Self::transaction) closure or a
    /// [`scope`](Transaction::scope) on this connection, including in a savepoint, and `false`
    /// outside one, inside another connection's transaction, and on a handle from
    /// [`outside_transaction`](Self::outside_transaction).
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        matches!(self.joined(None), Ok(Some(_)))
    }

    /// An observer for the open transaction level that this handle's queries join, if any.
    pub(crate) fn observe_transaction(&self) -> Option<TransactionObserver> {
        let joined = self.joined(None).ok().flatten()?;
        Some(joined.frame.observe())
    }

    /// How many attempts a transaction gets, and which errors retry it. Inside a pending transaction of
    /// this connection, it runs once in a savepoint, because a deadlock aborts the whole transaction.
    pub(super) fn retry_policy(&self, attempts: u32) -> (u32, impl Fn(&Error) -> bool) {
        let attempts = if self.in_transaction() {
            attempts.min(1)
        } else {
            attempts
        };
        let driver = self.driver();
        (attempts, move |error: &Error| {
            error
                .downcast_ref::<DatabaseError>()
                .is_some_and(|error| error.is_retryable(driver))
        })
    }

    pub(super) async fn acquire_read(&self, state: Option<&RoutingState>, force_write: bool) -> Result<Lease> {
        if self.entry.pools().reader.is_some() && !self.uses_writer(state, force_write) {
            return self.acquire_from_pools(Side::Reader(state)).await;
        }
        self.lease().await
    }

    /// Begin a transaction on one writer connection, which you commit or roll back yourself.
    ///
    /// Queries on this connection that don't go through the transaction join it only while this task
    /// runs its [`scope`](Transaction::scope). Inside a transaction already open on this connection,
    /// this method begins a savepoint, which commits with the outer transaction.
    ///
    /// # Errors
    ///
    /// Returns an error when a writer connection can't be acquired, the database can't begin the
    /// transaction, or a
    /// [`before_starting_transaction`](super::DatabaseManager::before_starting_transaction) guard
    /// rejects it.
    pub async fn begin(&self) -> Result<Transaction<'static>> {
        if let Some(joined) = self.joined(None)? {
            self.entry.before_transaction(joined.pinned.depth)?;
            let frame = Arc::clone(&joined.frame);
            return Transaction::new(self.clone(), joined.pinned, Some(frame)).await;
        }
        self.entry.before_transaction(0)?;
        for attempt in 0..2 {
            let result = Transaction::new(
                self.clone(),
                super::transaction::share(self.lease().await?, self.driver()),
                None,
            )
            .await;
            match result {
                Err(error) if attempt == 0 && super::is_lost_connection(&error) => self.disconnect(),
                result => return result,
            }
        }
        unreachable!("the second begin attempt always returns")
    }

    /// Run `callback` in a transaction on this connection's writer, returning the callback's value.
    ///
    /// The transaction commits when the callback returns `Ok`, and rolls back when it returns an
    /// error. Queries on this connection that don't go through `tx` join the transaction while the
    /// callback runs. Inside a transaction already open on this connection, the callback runs in a
    /// savepoint.
    ///
    /// # Errors
    ///
    /// Returns the callback's error after rolling back. Also returns an error when the transaction
    /// can't begin, commit, or roll back, or when [`after_commit`](super::after_commit) work fails
    /// after the commit, as an [`AfterCommitError`](super::AfterCommitError).
    pub async fn transaction<T, F>(&self, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
    {
        super::transaction::run_once(self.begin(), callback).await
    }

    /// Run `callback` in a transaction, and run it again from the start when the database cancels the
    /// transaction for a deadlock, a serialization failure, or a lock it can't get.
    ///
    /// `attempts` counts the first attempt and must be at least 1. Each failed attempt rolls back and
    /// discards its after-commit work.
    ///
    /// # Errors
    ///
    /// Returns an error when `attempts` is 0, an error doesn't retry, the last attempt fails, or a
    /// rollback fails.
    pub async fn transaction_with_attempts<T, F>(&self, attempts: u32, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T> + Clone,
    {
        let (attempts, retryable) = self.retry_policy(attempts);
        super::transaction::run(attempts, || self.begin(), callback, retryable).await
    }

    /// Send this connection's reads to the writer for the rest of the current request or command.
    /// Returns `self` for chaining.
    ///
    /// # Panics
    ///
    /// Panics outside an application context. Call a query's `use_write_connection` there instead.
    #[track_caller]
    pub fn use_write_connection_when_reading(&self, value: bool) -> &Self {
        let state = crate::context::Context::expect("db::Connection::use_write_connection_when_reading")
            .database_routing(self.entry.id);
        state.force_write.store(value, Ordering::Release);
        self
    }

    /// Return whether a write on this connection has run in the current request or command, which
    /// sends later reads to the writer when the connection is `sticky`. Returns `false` outside an
    /// application context.
    #[must_use]
    pub fn has_modified_records(&self) -> bool {
        self.entry
            .routing()
            .is_some_and(|state| state.modified.load(Ordering::Acquire))
    }

    /// Set whether the current request or command has written to this connection.
    ///
    /// # Panics
    ///
    /// Panics outside an application context.
    #[track_caller]
    pub fn set_record_modification_state(&self, value: bool) {
        let state = crate::context::Context::expect("db::Connection::set_record_modification_state")
            .database_routing(self.entry.id);
        state.modified.store(value, Ordering::Release);
    }

    /// Close the connection's reader and writer pools.
    ///
    /// Every handle opens new pools on its next query, and connections already checked out, such as
    /// an open transaction's, may finish. Read routing state doesn't change.
    pub fn disconnect(&self) {
        self.entry.disconnect();
    }

    /// Close the connection's pools and wait until their checked-out connections are returned.
    ///
    /// Afterward, queries through every handle fail until a call to [`disconnect`](Self::disconnect)
    /// lets them open new pools.
    pub async fn close(&self) {
        self.entry.pools().close().await;
    }

    /// Start a raw SQL query with the backend's own placeholders, `$1` on PostgreSQL and `?` on MySQL
    /// and SQLite. Bind a value for each with [`Query::bind`].
    ///
    /// The method that runs the query decides whether it reads from a replica or the writer. Wrap SQL
    /// built at run time in [`AssertSqlSafe`](super::AssertSqlSafe), and never build it from user
    /// input. Prefer [`db::query!`](super::query!), which writes the placeholders for you.
    #[track_caller]
    pub fn query(&self, sql: impl SqlSafeStr) -> Query<'static> {
        Query::new(Source::Connection(self.clone()), sql)
    }

    /// Return the writer's version string, such as `8.4.3` on MySQL. Each call runs a query.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails, or the server returns no version.
    pub async fn server_version(&self) -> Result<String> {
        let sql = match self.driver() {
            Driver::Sqlite => "SELECT sqlite_version()",
            Driver::RedDb => return Err(crate::error::fail("RedDB does not expose a server version through SQL")),
            Driver::Postgres | Driver::MySql | Driver::MariaDb => "SELECT version()",
        };
        self.query(sql)
            .use_write_connection()
            .scalar::<String>()
            .await?
            .ok_or_else(|| crate::error::fail("database server returned no version"))
    }

    /// Begin a transaction on its own writer connection with foreign key checks off. Returns the
    /// checks to restore once the transaction ends, or `None` when they were off. Inside a pending
    /// transaction of this connection, checks can't change, so this begins a savepoint and returns
    /// `None`.
    #[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
    pub(super) async fn begin_without_foreign_keys(
        &self,
    ) -> Result<(Transaction<'static>, Option<super::transaction::ForeignKeysOff>)> {
        if self.joined(None)?.is_some() {
            return Ok((self.begin().await?, None));
        }
        self.entry.before_transaction(0)?;
        let pinned = super::transaction::share(self.lease().await?, self.driver());
        let off = super::transaction::ForeignKeysOff::turn_off(&pinned, self.driver()).await?;
        let tx = Transaction::new(self.clone(), pinned, None).await?;
        Ok((tx, off))
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("name", &self.entry.name)
            .field("driver", &self.entry.driver)
            .finish()
    }
}

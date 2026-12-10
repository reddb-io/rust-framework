//! Database transactions, nested savepoints, task-scoped joining, and after-commit callbacks.

use std::fmt;
use std::marker::PhantomData;
use std::panic::Location;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, Weak};

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::context::Internals;
use crate::error::ErrorInternals as _;
use crate::{Error, Result};

use super::callbacks::{self, Frame};
use super::driver::{DatabaseError, DriverConn};
use super::pools::Lease;
use super::query::Source;
use super::routing::ActiveTransaction;
use super::{Connection, Driver, Entry, Query, QueryInfo, SqlSafeStr};

/// Where a transaction's physical connection stands. Only code holding the connection's lock reads
/// or changes it.
pub(super) enum State {
    /// Statements can run.
    Usable,
    /// A statement built at this location is running. A statement dropped before the database answers
    /// leaves this behind, because it may or may not have run.
    Running(&'static Location<'static>),
    /// The server's transaction state is unknown, so the connection must be discarded.
    Uncertain(Uncertainty),
}

pub(super) enum Uncertainty {
    /// A command that begins, commits or rolls back a level was interrupted.
    Lifecycle,
    /// A statement failed in a way that leaves the transaction uncertain, such as a lost connection.
    Failed(Error),
    /// A level ended while its connection was busy or a savepoint inside it was open, so it couldn't roll back.
    Abandoned,
}

impl State {
    const fn is_usable(&self) -> bool {
        matches!(self, Self::Usable)
    }

    /// The database answered the running statement.
    pub(super) fn answered(&mut self) {
        if matches!(self, Self::Running(_)) {
            *self = Self::Usable;
        }
    }

    fn ensure_usable(&self) -> Result<()> {
        let message = match self {
            Self::Usable => return Ok(()),
            Self::Running(at) => format!(
                "the query at {at} was canceled before the database answered, such as by a timeout, so it may or \
                 may not have run; roll this transaction back and start again"
            ),
            Self::Uncertain(Uncertainty::Failed(cause)) => format!(
                "an earlier query left this transaction's state uncertain; roll it back and start again. The query {}",
                describe(cause)
            ),
            Self::Uncertain(Uncertainty::Lifecycle) => "a command that begins, commits or rolls back a transaction \
                 was interrupted, such as by a timeout, so this transaction's state is uncertain; roll it back and \
                 start again"
                .to_owned(),
            Self::Uncertain(Uncertainty::Abandoned) => "a transaction level on this connection ended while the \
                 connection was still in use, so it couldn't roll back; roll this transaction back and start again"
                .to_owned(),
        };
        Err(crate::error::fail(message).without_location())
    }
}

/// An earlier statement error with where it ran, for an error about its consequences.
fn describe(error: &Error) -> String {
    let message = format!("{error:#}");
    match error.location() {
        Some(location) => format!("at {} failed: {message}", crate::error::display_location(location)),
        None => format!("failed: {message}"),
    }
}

pub(super) async fn run_once<T, F>(begin: impl Future<Output = Result<Transaction<'static>>>, callback: F) -> Result<T>
where
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
{
    let mut transaction = begin.await?;
    match callbacks::scope(Arc::clone(&transaction.level.frame), callback(&mut transaction)).await {
        Ok(value) => transaction.commit().await.map(|()| value),
        Err(error) => {
            transaction.rollback_after_error(&error).await?;
            Err(error)
        }
    }
}

pub(super) async fn run<T, F, BeginFuture>(
    attempts: u32,
    mut begin: impl FnMut() -> BeginFuture,
    callback: F,
    retryable: impl Fn(&Error) -> bool,
) -> Result<T>
where
    BeginFuture: Future<Output = Result<Transaction<'static>>>,
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T> + Clone,
{
    if attempts == 0 {
        return Err(crate::error::fail("transaction attempts must be positive"));
    }
    for attempt in 1..=attempts {
        match run_once(begin(), callback.clone()).await {
            Err(error) if attempt < attempts && retryable(&error) => {}
            result => return result,
        }
    }
    unreachable!("positive attempt count returns on its final attempt")
}

/// A transaction on one writer connection, or a savepoint inside one.
///
/// Dropping a transaction you haven't committed or rolled back rolls it back. Queries on the same
/// connection that don't go through the transaction join it while this task runs its closure or
/// [`scope`](Self::scope), and they take turns with queries through it. Begin, commit, and roll back
/// with these methods, not with SQL such as `COMMIT`.
pub struct Transaction<'c> {
    connection: Connection,
    level: Level,
    active: ActiveTransaction,
    parent: PhantomData<&'c mut ()>,
}

impl fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("connection", &self.connection)
            .field("level", &self.level.pinned.depth)
            .finish_non_exhaustive()
    }
}

impl<'c> Transaction<'c> {
    /// Begin a level inside `outer`: a root transaction inside a newly shared connection's depth zero,
    /// or a savepoint inside an open level, whose frame is `parent`.
    pub(super) async fn new(connection: Connection, outer: Pinned, parent: Option<Arc<Frame>>) -> Result<Self> {
        let shared = Arc::clone(&outer.shared);
        let pinned = Pinned {
            shared: Arc::clone(&shared),
            failed: Arc::default(),
            depth: outer.depth + 1,
        };
        let handle = Handle {
            shared: Arc::downgrade(&shared),
            failed: Arc::clone(&pinned.failed),
            depth: pinned.depth,
        };
        let frame = Frame::new(connection.entry.id, Box::new(handle), parent.as_ref());

        let begun = outer
            .lock()
            .await?
            .lifecycle(Lifecycle::Begin, &connection.entry)
            .await?;
        connection.entry.record_query(&begun);
        if let Some(parent) = parent {
            parent.nest(Arc::clone(&frame));
        }

        let active = ActiveTransaction::new(connection.entry.routing());
        Ok(Self {
            connection,
            level: Level {
                pinned,
                frame,
                open: true,
            },
            active,
            parent: PhantomData,
        })
    }

    /// Start a raw SQL query on this transaction's connection, with the backend's own placeholders.
    /// The query borrows the transaction until it runs or drops.
    #[track_caller]
    pub fn query(&mut self, sql: impl SqlSafeStr) -> Query<'_> {
        Query::new(
            Source::Transaction {
                pinned: self.level.pinned.clone(),
                entry: Arc::clone(&self.connection.entry),
                joined: false,
                parent: PhantomData,
            },
            sql,
        )
    }

    /// Return the transaction's SQL dialect, which tells MySQL and MariaDB apart.
    #[must_use]
    pub fn driver(&self) -> Driver {
        self.connection.driver()
    }

    /// The fractional digits of seconds that the transaction's connection keeps of times.
    pub(crate) fn time_precision(&self) -> u8 {
        self.connection.entry.config.time_precision
    }

    /// Return the nesting level: 1 for a root transaction, and 2 or more for a savepoint.
    #[must_use]
    pub fn level(&self) -> usize {
        self.level.pinned.depth
    }

    /// Begin a savepoint inside this transaction. Committing the savepoint releases it, and its writes
    /// commit with the outer transaction. Rolling it back undoes only its own writes.
    ///
    /// # Errors
    ///
    /// Returns an error when the transaction is no longer usable, the database can't create the
    /// savepoint, or a [`before_starting_transaction`](super::DatabaseManager::before_starting_transaction)
    /// guard rejects it.
    pub async fn begin(&mut self) -> Result<Transaction<'_>> {
        self.connection.entry.before_transaction(self.level())?;
        Transaction::new(
            self.connection.clone(),
            self.level.pinned.clone(),
            Some(Arc::clone(&self.level.frame)),
        )
        .await
    }

    /// Run `callback` inside this transaction without committing it, returning the callback's value.
    ///
    /// While the callback runs, [`db::after_commit`](super::after_commit) and queries on this
    /// connection that don't go through `tx` belong to this transaction. You still commit or roll
    /// back afterward.
    ///
    /// # Errors
    ///
    /// Returns the callback's error, without rolling back.
    pub async fn scope<T, F>(&mut self, callback: F) -> Result<T>
    where
        F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
    {
        callbacks::scope(Arc::clone(&self.level.frame), async move { callback(self).await }).await
    }

    /// Run `callback` once the outermost transaction commits. A rollback discards it. Unlike
    /// [`db::after_commit`](super::after_commit), this works outside [`scope`](Self::scope).
    ///
    /// # Errors
    ///
    /// Returns an error when the transaction, or one enclosing it, has rolled back. When the
    /// transaction has already committed, `callback` runs right away and this method returns its
    /// error.
    pub async fn after_commit<F, Fut>(&self, callback: F) -> Result<()>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        callbacks::register(Some(Arc::clone(&self.level.frame)), callback).await
    }

    /// Commit the transaction, or release the savepoint. A root commit then runs its after-commit work.
    /// Writes still count as writes for sticky reads afterward.
    ///
    /// # Errors
    ///
    /// Returns an error when the database can't commit or release the savepoint, or when a savepoint
    /// begun inside this one is still open, which leaves the transaction unusable. An
    /// [`AfterCommitError`](super::AfterCommitError) means the commit succeeded and after-commit work
    /// failed, so don't run the transaction again.
    pub async fn commit(self) -> Result<()> {
        if self.level.pinned.depth > 1 {
            return self.finish_commit().await.map(drop);
        }

        // A root commit and the hand-off of its after-commit work run in a task of their own, so a caller
        // that stops waiting, such as a handler whose client disconnected, can't commit the data and drop
        // the work that depends on it.
        let Self {
            connection,
            level,
            active,
            parent: _,
        } = self;
        let root = Transaction::<'static> {
            connection,
            level,
            active,
            parent: PhantomData,
        };
        let context = crate::context::Context::current();
        let work = context.as_ref().and_then(crate::context::Context::committed_work);
        let cut_off = context.as_ref().map(crate::context::Context::cutting_off);
        let running = callbacks::commit_started();
        let commit = async move {
            let _work = work;
            let _running = running;
            let callbacks = match context {
                Some(context) => context.scope(root.finish_commit()).await?,
                None => root.finish_commit().await?,
            };
            if callbacks.is_empty() {
                return Ok(());
            }
            callbacks::run_committed(callbacks, cut_off).await
        };
        let task = tokio::spawn(tracing::Instrument::instrument(commit, tracing::Span::current()));
        task.await.unwrap_or_else(|error| Err(error.into()))
    }

    async fn finish_commit(mut self) -> Result<Vec<callbacks::Callback>> {
        let committed = match self.level.pinned.lock().await {
            Ok(mut locked) => locked
                .lifecycle(Lifecycle::Commit, &self.connection.entry)
                .await
                .map(Ok),
            Err(unusable) => Ok(Err(unusable)),
        };
        match committed {
            Ok(Ok(committed)) => self.connection.entry.record_query(&committed),
            Ok(Err(unusable)) => {
                self.rollback().await?;
                return Err(unusable);
            }
            Err(error) => {
                if rejected_by_database(&error) {
                    self.rollback_after_error(&error).await?;
                }
                return Err(error);
            }
        }

        // Return the connection to its pool before after-commit work, which may need it.
        self.level.open = false;
        let frame = Arc::clone(&self.level.frame);
        drop(self.level);
        drop(self.active);
        Ok(frame.commit())
    }

    /// Roll back the transaction or savepoint and discard its after-commit work. Its writes still
    /// count as writes for sticky reads.
    ///
    /// # Errors
    ///
    /// Returns an error when the database can't roll back, or when a savepoint begun inside this one is
    /// still open, which leaves the transaction unusable.
    pub async fn rollback(self) -> Result<()> {
        self.roll_back(None).await
    }

    pub(super) async fn rollback_after_error(self, error: &Error) -> Result<()> {
        self.roll_back(Some(error)).await
    }

    async fn roll_back(mut self, error: Option<&Error>) -> Result<()> {
        let rolled_back = async {
            let Some(mut locked) = self.level.pinned.lock_for_rollback().await else {
                return Ok(None);
            };
            if let Some(error) = error {
                locked.record(error);
            }
            if !locked.state().is_usable() {
                return Ok(None);
            }
            if let Err(error) = locked.ensure_innermost() {
                locked.physical.state = State::Uncertain(Uncertainty::Abandoned);
                return Err(error);
            }
            locked
                .lifecycle(Lifecycle::Rollback, &self.connection.entry)
                .await
                .map(Some)
        }
        .await;
        self.level.open = false;
        self.level.frame.abort();
        if let Ok(Some(rolled_back)) = &rolled_back {
            self.connection.entry.record_query(rolled_back);
        }
        rolled_back.map(drop)
    }
}

/// Whether the server answered a commit with an error, so the transaction is still open there and
/// can roll back, unlike a lost connection, whose state is uncertain.
fn rejected_by_database(error: &Error) -> bool {
    !super::is_lost_connection(error)
        && error
            .downcast_ref::<DatabaseError>()
            .is_some_and(|error| error.as_server_error().is_some())
}

pub(super) struct SharedState {
    physical: Arc<Mutex<Physical>>,
    /// Set when a level ends while another holder has the connection locked, so it can't record that in
    /// the connection's [`State`]. The next lock and the connection's drop read it.
    abandoned: Arc<AtomicBool>,
    /// What holds the connection beyond one statement, which a joined query would wait on forever.
    held: tokio::sync::watch::Sender<Option<Holder>>,
    /// PostgreSQL cursors dropped before they finished, to close before the next cursor opens.
    unclosed_cursors: std::sync::Mutex<Vec<String>>,
    driver: Driver,
}

/// What holds a transaction's connection beyond one statement.
#[derive(Clone, Copy)]
pub(super) enum Holder {
    /// A cursor streaming rows on the connection.
    Cursor,
}

impl SharedState {
    fn hold(&self, holder: Holder) {
        self.held.send_replace(Some(holder));
    }

    fn release(&self) {
        self.held.send_replace(None);
    }

    fn ensure_free(&self) -> Result<()> {
        match *self.held.borrow() {
            None => Ok(()),
            Some(Holder::Cursor) => Err(crate::error::fail(
                "a cursor is reading from the transaction's connection, so other queries in the transaction can't \
                 run until it finishes or is dropped; read the rows with `select()` first, or page through them \
                 by key",
            )),
        }
    }
}

/// Formats the SQL that rolls back and releases an internal savepoint at `depth`.
pub(super) fn rollback_savepoint_sql(depth: usize) -> String {
    format!("ROLLBACK TO SAVEPOINT laravel_savepoint_{depth}; RELEASE SAVEPOINT laravel_savepoint_{depth}")
}

/// Share a pooled connection for a new root transaction.
pub(super) fn share(connection: Lease, driver: Driver) -> Pinned {
    let abandoned = Arc::<AtomicBool>::default();
    let shared = Arc::new(SharedState {
        physical: Arc::new(Mutex::new(Physical {
            connection,
            state: State::Usable,
            depth: 0,
            pending_rollback_to: None,
            abandoned: Arc::clone(&abandoned),
        })),
        abandoned,
        held: tokio::sync::watch::Sender::new(None),
        unclosed_cursors: std::sync::Mutex::default(),
        driver,
    });
    Pinned {
        shared,
        failed: Arc::default(),
        depth: 0,
    }
}

/// One transaction level's view of the shared connection, with its own failure state, so rolling back
/// a failed savepoint leaves its parent usable. A newly shared connection is level zero.
#[derive(Clone)]
pub(super) struct Pinned {
    shared: Arc<SharedState>,
    /// The statement error that failed this level, after which PostgreSQL rejects other statements.
    failed: Arc<OnceLock<Error>>,
    pub(super) depth: usize,
}

impl Pinned {
    /// Lock the connection for a statement in this level.
    pub(super) async fn lock(&self) -> Result<Locked> {
        let mut locked = self.lock_usable().await?;
        locked.ensure_innermost()?;
        locked.flush_pending_rollback().await?;
        Ok(locked)
    }

    /// Lock the connection to read from a server-side cursor this level declared.
    pub(super) async fn lock_for_cursor(&self) -> Result<Locked> {
        let mut locked = self.lock_usable().await?;
        if locked.physical.depth < self.depth {
            return Err(crate::error::fail(
                "the nested transaction this cursor was opened in has ended, which closed the cursor; read the \
                 cursor before the nested transaction finishes, or open it in the enclosing transaction",
            ));
        }
        locked.flush_pending_rollback().await?;
        Ok(locked)
    }

    async fn lock_usable(&self) -> Result<Locked> {
        let mut locked = self.lock_any().await?;
        locked.state().ensure_usable()?;
        if let Some(failed) = self.failed.get() {
            return Err(crate::error::fail(format!(
                "the database rejects further statements in this transaction until it rolls back to before \
                     the failure, such as by returning the error from a `db::transaction` closure. The query {}",
                describe(failed)
            ))
            .without_location());
        }
        Ok(locked)
    }

    async fn lock_for_rollback(&self) -> Option<Locked> {
        match self.lock_any().await {
            Ok(locked) => Some(locked),
            Err(_) => {
                self.shared.abandoned.store(true, Ordering::Release);
                None
            }
        }
    }

    async fn lock_any(&self) -> Result<Locked> {
        let mut held = self.shared.held.subscribe();
        let physical = Arc::clone(&self.shared.physical).lock_owned();
        tokio::pin!(physical);

        loop {
            self.shared.ensure_free()?;
            tokio::select! {
                biased;
                _ = held.changed() => {}
                physical = &mut physical => return Ok(Locked {
                    physical,
                    pinned: self.clone(),
                }),
            }
        }
    }

    pub(super) fn hold(&self, holder: Holder) -> Hold {
        self.shared.hold(holder);
        Hold {
            shared: Arc::clone(&self.shared),
        }
    }

    pub(super) fn abandon_cursor(&self, name: String) {
        self.shared
            .unclosed_cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(name);
    }

    pub(super) fn take_unclosed_cursors(&self) -> Vec<String> {
        std::mem::take(
            &mut *self
                .shared
                .unclosed_cursors
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }
}

/// A transaction level's connection, locked.
pub(super) struct Locked {
    physical: OwnedMutexGuard<Physical>,
    pinned: Pinned,
}

impl Locked {
    pub(super) const fn pinned(&self) -> &Pinned {
        &self.pinned
    }

    fn state(&mut self) -> &State {
        let physical = &mut *self.physical;
        if physical.state.is_usable() && physical.abandoned.swap(false, Ordering::AcqRel) {
            physical.state = State::Uncertain(Uncertainty::Abandoned);
        }
        &physical.state
    }

    fn ensure_innermost(&self) -> Result<()> {
        match self.physical.depth.cmp(&self.pinned.depth) {
            std::cmp::Ordering::Equal => Ok(()),
            std::cmp::Ordering::Greater => Err(crate::error::fail(
                "a nested transaction on this connection is still open; finish it first, and don't run \
                 work in a transaction concurrently with a nested transaction, such as in `join!`",
            )),
            std::cmp::Ordering::Less => Err(crate::error::fail(ENDED)),
        }
    }

    /// Flushes any lazy savepoint rollback recorded when a nested `Transaction` was dropped.
    async fn flush_pending_rollback(&mut self) -> Result<()> {
        let Some(depth) = self.physical.pending_rollback_to.take() else {
            return Ok(());
        };
        let sql = rollback_savepoint_sql(depth);
        self.physical.state = State::Uncertain(Uncertainty::Lifecycle);
        let result = self.physical.connection.execute_simple(&sql).await;
        match result {
            Ok(_) => {
                self.physical.state = State::Usable;
                Ok(())
            }
            Err(error) => {
                let err = Error::from(error);
                self.physical.state = State::Uncertain(Uncertainty::Failed(err.clone()));
                Err(err)
            }
        }
    }

    /// Run one statement, which counts as running until the database answers, and record its error
    /// against the transaction.
    pub(super) async fn run<T>(
        &mut self,
        info: &QueryInfo,
        statement: impl AsyncFnOnce(&mut DriverConn) -> std::result::Result<T, DatabaseError>,
    ) -> Result<T> {
        let (connection, state) = self.statement(info.location);
        let result = statement(connection).await;
        state.answered();
        self.finish(result, info)
    }

    pub(super) fn statement(&mut self, location: &'static Location<'static>) -> (&mut DriverConn, &mut State) {
        let physical = &mut *self.physical;
        physical.state = State::Running(location);
        (&mut *physical.connection, &mut physical.state)
    }

    pub(super) fn finish<T>(&mut self, result: std::result::Result<T, DatabaseError>, info: &QueryInfo) -> Result<T> {
        let driver = info.driver;
        result.map_err(|error| {
            let error = super::query::explain_busy(driver, info.error(error), super::query::Waiting::Transaction);
            self.record(&error);
            error
        })
    }

    fn record(&mut self, error: &Error) {
        let driver = self.pinned.shared.driver;
        let invalidates = error
            .downcast_ref::<DatabaseError>()
            .is_some_and(|err| err.invalidates_transaction(driver));
        if invalidates || super::is_lost_connection(error) {
            self.physical.state = State::Uncertain(Uncertainty::Failed(error.clone()));
        }
        let aborts = error
            .downcast_ref::<DatabaseError>()
            .is_some_and(|err| err.aborts_transaction_scope(driver));
        if aborts {
            let _ = self.pinned.failed.set(error.clone());
        }
    }

    async fn lifecycle(&mut self, command: Lifecycle, entry: &Entry) -> Result<QueryInfo> {
        // Flush any dropped inner savepoint before committing, rolling back, or beginning a new savepoint.
        if command != Lifecycle::Rollback {
            self.flush_pending_rollback().await?;
        } else if let Some(pending) = self.physical.pending_rollback_to.take() {
            let sql = rollback_savepoint_sql(pending);
            let _ = self.physical.connection.execute_simple(&sql).await;
        }

        self.physical.state = State::Uncertain(Uncertainty::Lifecycle);
        let driver = entry.driver;
        let base = self.physical.connection.base_tx_depth();
        let depth = self.physical.depth;

        let (exec_sql, display_sql): (String, String) = match command {
            Lifecycle::Begin => {
                let total = base + depth;
                if total == 0 {
                    ("BEGIN".into(), "BEGIN".into())
                } else {
                    let s = format!("SAVEPOINT laravel_savepoint_{total}");
                    (s.clone(), s)
                }
            }
            Lifecycle::Commit => {
                let total = base + depth - 1;
                if total == 0 {
                    ("COMMIT".into(), "COMMIT".into())
                } else {
                    let s = format!("RELEASE SAVEPOINT laravel_savepoint_{total}");
                    (s.clone(), s)
                }
            }
            Lifecycle::Rollback => {
                let total = base + depth - 1;
                if total == 0 {
                    ("ROLLBACK".into(), "ROLLBACK".into())
                } else {
                    let display = format!("ROLLBACK TO SAVEPOINT laravel_savepoint_{total}");
                    (rollback_savepoint_sql(total), display)
                }
            }
        };

        let span = super::query::span(driver, &display_sql);
        let connection: &mut DriverConn = &mut self.physical.connection;
        let started = std::time::Instant::now();
        let result = tracing::Instrument::instrument(connection.execute_simple(&exec_sql), span.clone())
            .await
            .map(|_| ())
            .map_err(Error::from);
        let elapsed = started.elapsed();

        if let Err(error) = &result {
            crate::foundation::telemetry::fail(&span, error);
        }

        let answered = match &result {
            Ok(()) => true,
            Err(error) => command != Lifecycle::Rollback && rejected_by_database(error),
        };
        if answered {
            self.physical.state = State::Usable;
        }
        if result.is_ok() {
            match command {
                Lifecycle::Begin => self.physical.depth += 1,
                Lifecycle::Commit | Lifecycle::Rollback => self.physical.depth -= 1,
            }
            if self.physical.depth == 0 {
                self.physical.connection.mark_clean();
            }
        }

        result.map(|()| QueryInfo {
            connection: entry.name.clone(),
            driver,
            sql: display_sql,
            bindings: Vec::new(),
            read: false,
            joined_transaction: false,
            elapsed: elapsed.into(),
            location: Location::caller(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lifecycle {
    Begin,
    Commit,
    Rollback,
}

const ENDED: &str = "this transaction already ended with an enclosing transaction";

/// Releases a hold on the transaction's connection when dropped.
pub(super) struct Hold {
    shared: Arc<SharedState>,
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.shared.release();
    }
}

struct Handle {
    shared: Weak<SharedState>,
    failed: Arc<OnceLock<Error>>,
    depth: usize,
}

/// The transaction level that a connection's queries join in the current task.
pub(super) struct Joined {
    pub(super) pinned: Pinned,
    pub(super) frame: Arc<Frame>,
}

impl Joined {
    pub(super) fn from_frame(frame: Arc<Frame>) -> Option<Self> {
        let handle = frame.handle::<Handle>()?;
        let pinned = Pinned {
            shared: handle.shared.upgrade()?,
            failed: Arc::clone(&handle.failed),
            depth: handle.depth,
        };
        Some(Self { pinned, frame })
    }
}

struct Level {
    pinned: Pinned,
    frame: Arc<Frame>,
    open: bool,
}

impl Drop for Level {
    fn drop(&mut self) {
        if !self.open {
            return;
        }
        self.frame.abort();
        let shared = &self.pinned.shared;
        let Ok(mut physical) = shared.physical.try_lock() else {
            shared.abandoned.store(true, Ordering::Release);
            return;
        };
        if !physical.state.is_usable() || shared.abandoned.load(Ordering::Acquire) {
            return;
        }
        if physical.depth == self.pinned.depth {
            let target_total = physical.connection.base_tx_depth() + physical.depth - 1;
            physical.depth -= 1;
            if target_total == 0 {
                // Dropping an uncommitted root transaction discards the connection (or queues a
                // `ROLLBACK` on private in-memory SQLite so the database survives).
                physical.connection.rollback_root_on_drop();
            } else if physical.depth == 0 {
                // Dropping a root transaction on a pinned test connection queues its savepoint rollback
                // for the next checkout without closing the pinned connection.
                physical.connection.set_pending_rollback(target_total);
            } else {
                // Dropping a nested savepoint queues a lazy rollback before the parent's next statement.
                physical.pending_rollback_to = Some(match physical.pending_rollback_to {
                    Some(existing) => existing.min(target_total),
                    None => target_total,
                });
            }
        } else if physical.depth > self.pinned.depth {
            physical.state = State::Uncertain(Uncertainty::Abandoned);
        }
    }
}

pub(super) struct Physical {
    connection: Lease,
    state: State,
    depth: usize,
    pending_rollback_to: Option<usize>,
    abandoned: Arc<AtomicBool>,
}

impl Drop for Physical {
    fn drop(&mut self) {
        if !self.state.is_usable() || self.abandoned.load(Ordering::Acquire) {
            self.connection.rollback_root_on_drop();
        }
    }
}

/// Foreign key checks turned off on a connection. Dropping it before [`Self::restore`] discards
/// the connection, so the pool never hands out a connection without checks.
#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
pub(super) struct ForeignKeysOff {
    pinned: Option<Pinned>,
    driver: Driver,
}

#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
impl ForeignKeysOff {
    /// Turn checks off on the connection, outside any transaction. Returns `None` when they were off.
    pub(super) async fn turn_off(pinned: &Pinned, driver: Driver) -> Result<Option<Self>> {
        let mut locked = pinned.lock_any().await?;
        let conn: &mut DriverConn = &mut locked.physical.connection;
        let enabled = fk_enabled(conn, driver).await?;
        if !enabled {
            return Ok(None);
        }
        let off = Self {
            pinned: Some(pinned.clone()),
            driver,
        };
        fk_set(conn, driver, false).await?;
        Ok(Some(off))
    }

    /// Turn checks back on once the transaction has ended.
    pub(super) async fn restore(mut self) -> Result<()> {
        let Some(pinned) = &self.pinned else {
            return Ok(());
        };
        let mut locked = pinned.lock_any().await?;
        if locked.physical.depth == 0 && locked.state().is_usable() {
            let conn: &mut DriverConn = &mut locked.physical.connection;
            fk_set(conn, self.driver, true).await?;
            self.pinned = None;
        }
        Ok(())
    }
}

#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
async fn fk_enabled(conn: &mut DriverConn, driver: Driver) -> Result<bool> {
    let sql = match driver {
        Driver::Sqlite => "PRAGMA foreign_keys",
        Driver::MySql | Driver::MariaDb => "SELECT CAST(@@foreign_key_checks AS SIGNED)",
        Driver::Postgres | Driver::RedDb => return Ok(false),
    };
    let row = conn
        .query_one(sql, &[], 6, false, false)
        .await?
        .ok_or_else(|| crate::error::fail("failed to read foreign key setting"))?;
    let row = super::Row(row);
    Ok(row.try_get::<i64>(0)? != 0)
}

#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
async fn fk_set(conn: &mut DriverConn, driver: Driver, enabled: bool) -> Result<()> {
    let sql = match (driver, enabled) {
        (Driver::Sqlite, true) => "PRAGMA foreign_keys = ON",
        (Driver::Sqlite, false) => "PRAGMA foreign_keys = OFF",
        (Driver::MySql | Driver::MariaDb, true) => "SET foreign_key_checks = 1",
        (Driver::MySql | Driver::MariaDb, false) => "SET foreign_key_checks = 0",
        (Driver::Postgres | Driver::RedDb, _) => return Ok(()),
    };
    conn.execute_simple(sql).await?;
    Ok(())
}

#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
impl Drop for ForeignKeysOff {
    fn drop(&mut self) {
        if let Some(pinned) = &self.pinned {
            pinned.shared.abandoned.store(true, Ordering::Release);
        }
    }
}

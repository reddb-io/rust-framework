//! Database transactions, nested savepoints, task-scoped joining, and after-commit callbacks.

use std::fmt;
use std::marker::PhantomData;
use std::panic::Location;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, Weak};

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::context::Internals;
use crate::error::ErrorInternals as _;
use crate::{Error, Result};

use super::callbacks::{self, Frame, TransactionObserver, TransactionOutcome};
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
    /// The driver must confirm the transaction is still open before the next command.
    NeedsVerification,
    /// PostgreSQL rejects further statements until we roll back the transaction or savepoint.
    Aborted(Error),
    /// The server's transaction state is unknown, so the connection must be discarded.
    Uncertain(Uncertainty),
}

pub(super) enum Uncertainty {
    /// The driver couldn't confirm the transaction is still open.
    Verification,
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

    const fn can_roll_back(&self) -> bool {
        matches!(self, Self::Usable | Self::Aborted(_))
    }

    /// The database answered the running statement.
    pub(super) fn answered(&mut self) {
        if matches!(self, Self::Running(_) | Self::NeedsVerification) {
            *self = Self::Usable;
        }
    }

    fn ensure_usable(&self) -> Result<()> {
        let message = match self {
            Self::Usable => return Ok(()),
            Self::Aborted(cause) => format!(
                "the database rejects further statements in this transaction until it rolls back to before \
                 the failure, such as by returning the error from a `db::transaction` closure. The query {}",
                describe(cause)
            ),
            Self::NeedsVerification | Self::Uncertain(Uncertainty::Verification) => {
                "couldn't confirm that the transaction is still open; start a new transaction".to_owned()
            }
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
    // Drop `active` before `level` so routing leaves the transaction before observers wake up...
    active: ActiveTransaction,
    level: Level,
    parent: PhantomData<&'c mut ()>,
}

impl fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("connection", &self.connection)
            .field("level", &self.level.pinned().depth)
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
            depth: outer.depth + 1,
        };
        let handle = Handle {
            shared: Arc::downgrade(&shared),
            depth: pinned.depth,
        };
        let frame = Frame::new(connection.entry.id, Box::new(handle), parent.as_ref());

        let mut locked = outer.lock().await?;
        let begun = locked.lifecycle(Lifecycle::Begin, &connection.entry).await?;
        if let Some(parent) = parent {
            parent.nest(Arc::clone(&frame));
        }
        drop(locked);

        let active = ActiveTransaction::new(connection.entry.routing());
        let transaction = Self {
            connection,
            active,
            level: Level {
                pinned: Some(pinned),
                frame,
                on_drop: Some(TransactionOutcome::RolledBack),
            },
            parent: PhantomData,
        };
        transaction.connection.entry.record_query(&begun);
        Ok(transaction)
    }

    /// Start a raw SQL query on this transaction's connection, with the backend's own placeholders.
    /// The query borrows the transaction until it runs or drops.
    #[track_caller]
    pub fn query(&mut self, sql: impl SqlSafeStr) -> Query<'_> {
        Query::new(
            Source::Transaction {
                pinned: self.level.pinned().clone(),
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
        self.level.pinned().depth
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
            self.level.pinned().clone(),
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

    /// Observe the outcome of this transaction or savepoint. Unlike
    /// [`db::observe_transaction`](super::observe_transaction), this works outside
    /// [`scope`](Self::scope).
    ///
    /// ```no_run
    /// # async fn example() -> laravel::Result<()> {
    /// use laravel::db;
    ///
    /// let mut transaction = db::begin().await?;
    /// let savepoint = transaction.begin().await?;
    /// let observer = savepoint.observe();
    ///
    /// savepoint.commit().await?;
    /// assert_eq!(observer.outcome(), None);
    ///
    /// transaction.rollback().await?;
    /// assert_eq!(observer.wait().await, db::TransactionOutcome::RolledBack);
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn observe(&self) -> TransactionObserver {
        self.level.frame.observe()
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
        self.level.frame.begin_finalization();
        if self.level.pinned().depth > 1 {
            return self.finish_commit().await.map(drop);
        }

        // A root commit and the hand-off of its after-commit work run in a task of their own, so a caller
        // that stops waiting, such as a handler whose client disconnected, can't commit the data and drop
        // the work that depends on it.
        let Self {
            connection,
            active,
            level,
            parent: _,
        } = self;
        let root = Transaction::<'static> {
            connection,
            active,
            level,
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
        let mut locked = match self.level.pinned().lock().await {
            Ok(locked) => locked,
            Err(unusable) => {
                self.rollback().await?;
                return Err(unusable);
            }
        };
        let is_root = self.level.pinned().depth == 1;
        if is_root {
            // If we lose the connection or the task is canceled before the server replies...
            // we can't tell whether it committed...
            self.level.on_drop = Some(TransactionOutcome::Unknown);
        }
        let committed = match locked.lifecycle(Lifecycle::Commit, &self.connection.entry).await {
            Ok(committed) => committed,
            Err(error) => {
                if locked.state().is_usable() {
                    drop(locked);
                    self.level.on_drop = Some(TransactionOutcome::RolledBack);
                    self.rollback_after_error(&error).await?;
                }
                return Err(error);
            }
        };

        self.level.on_drop = None;
        let finished = if is_root {
            // Return the connection to its pool before waking observers or running after-commit work...
            let frame = Arc::clone(&self.level.frame);
            drop(locked);
            drop(self.active);
            drop(self.level);
            frame.commit()
        } else {
            let finished = self.level.frame.commit();
            drop(locked);
            drop(self.active);
            drop(self.level);
            finished
        };
        drop(finished.discard);
        self.connection.entry.record_query(&committed);
        Ok(finished.run)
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
        self.level.frame.begin_finalization();
        let is_root = self.level.pinned().depth == 1;
        let mut locked = self.level.pinned().lock_for_rollback().await;
        if let Some(locked) = &mut locked {
            if let Some(error) = error {
                locked.discard_if_invalid(error);
            }
            // If verification fails, leave the savepoint for `Level::drop` to roll back...
            locked.verify().await?;
        }
        let rolled_back = async {
            let Some(locked) = &mut locked else {
                return Ok(None);
            };
            if !locked.state().can_roll_back() {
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
        self.level.on_drop = None;
        let discarded = if is_root {
            let frame = Arc::clone(&self.level.frame);
            drop(locked);
            drop(self.active);
            drop(self.level);
            frame.finish(TransactionOutcome::RolledBack)
        } else {
            let discarded = self.level.frame.finish(TransactionOutcome::RolledBack);
            drop(locked);
            drop(self.active);
            drop(self.level);
            discarded
        };
        drop(discarded);
        if let Ok(Some(rolled_back)) = &rolled_back {
            self.connection.entry.record_query(rolled_back);
        }
        rolled_back.map(drop)
    }
}

/// Primary SQLite result code for `SQLITE_IOERR`.
const SQLITE_IOERR: i32 = 10;

/// A server error doesn't always mean the database rejected the transaction command.
fn rejected_by_database(driver: Driver, error: &Error, committing: bool) -> bool {
    let Some(cause) = error.downcast_ref::<DatabaseError>() else {
        return false;
    };
    let Some(server) = cause.as_server_error() else {
        return false;
    };
    // SQLSTATE 40003 means the server couldn't determine whether the statement completed...
    if server.is_lost_connection() || server.code.as_deref() == Some("40003") {
        return false;
    }
    match driver {
        // SQLite can report `SQLITE_IOERR` after it has already deleted the rollback journal...
        Driver::Sqlite => server
            .code
            .as_deref()
            .and_then(|code| code.parse::<i32>().ok())
            .is_some_and(|code| code & 0xff != SQLITE_IOERR),
        // MySQL can report a binary log error after InnoDB commits. Only a known rollback...
        // or a lock timeout on the command itself tells us that `COMMIT` failed...
        Driver::MySql | Driver::MariaDb if committing => {
            cause.invalidates_transaction(driver) || server.mysql_errno == Some(1205)
        }
        Driver::RedDb | Driver::Postgres | Driver::MySql | Driver::MariaDb => true,
    }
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
    Pinned { shared, depth: 0 }
}

/// One transaction level's view of the shared connection. A newly shared connection is level zero.
#[derive(Clone)]
pub(super) struct Pinned {
    shared: Arc<SharedState>,
    pub(super) depth: usize,
}

impl Pinned {
    /// Lock the connection for a statement in this level.
    pub(super) async fn lock(&self) -> Result<Locked> {
        let locked = self.lock_usable().await?;
        locked.ensure_innermost()?;
        Ok(locked)
    }

    /// Lock the connection to read from a server-side cursor this level declared.
    pub(super) async fn lock_for_cursor(&self) -> Result<Locked> {
        let locked = self.lock_usable().await?;
        if locked.physical.depth < self.depth {
            return Err(crate::error::fail(
                "the nested transaction this cursor was opened in has ended, which closed the cursor; read the \
                 cursor before the nested transaction finishes, or open it in the enclosing transaction",
            ));
        }
        Ok(locked)
    }

    async fn lock_usable(&self) -> Result<Locked> {
        let mut locked = self.lock_any().await?;
        // Rolling back a dropped savepoint can clear a PostgreSQL error in that savepoint...
        if locked.state().can_roll_back() {
            locked.flush_pending_rollback().await?;
        }
        locked.state().ensure_usable()?;
        Ok(locked)
    }

    async fn lock_for_rollback(&self) -> Option<Locked> {
        match self.acquire().await {
            Ok(locked) => Some(locked),
            Err(_) => {
                self.shared.abandoned.store(true, Ordering::Release);
                None
            }
        }
    }

    async fn lock_any(&self) -> Result<Locked> {
        let mut locked = self.acquire().await?;
        locked.verify().await?;
        Ok(locked)
    }

    async fn acquire(&self) -> Result<Locked> {
        let mut held = self.shared.held.subscribe();
        let physical = Arc::clone(&self.shared.physical).lock_owned();
        tokio::pin!(physical);

        let physical = loop {
            self.shared.ensure_free()?;
            tokio::select! {
                biased;
                _ = held.changed() => {}
                physical = &mut physical => break physical,
            }
        };
        Ok(Locked {
            physical,
            pinned: self.clone(),
        })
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

    async fn verify(&mut self) -> Result<()> {
        let physical = &mut *self.physical;
        if !matches!(physical.state, State::NeedsVerification) {
            return Ok(());
        }

        let driver = self.pinned.shared.driver;
        // Cancellation during the check must leave the connection unusable...
        physical.state = State::Uncertain(Uncertainty::Verification);
        match physical.connection.transaction_active().await {
            Ok(true) => physical.state = State::Usable,
            Ok(false) => {}
            Err(error) if error.aborts_transaction_scope(driver) && !error.is_lost_connection() => {
                physical.state = State::Aborted(error.into());
            }
            Err(error)
                if matches!(driver, Driver::MySql | Driver::MariaDb)
                    && error.as_server_error().is_some()
                    && !error.is_lost_connection()
                    && !error.invalidates_transaction(driver) =>
            {
                // MySQL can return a dropped cursor's error before sending the ping...
                physical.state = State::NeedsVerification;
                return Err(error.into());
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    fn state(&mut self) -> &State {
        let physical = &mut *self.physical;
        if physical.state.can_roll_back() && physical.abandoned.swap(false, Ordering::AcqRel) {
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
        result.map_err(|error| {
            let error = super::query::explain_busy(info.driver, info.error(error), super::query::Waiting::Transaction);
            self.record(&error);
            error
        })
    }

    fn record(&mut self, error: &Error) {
        self.discard_if_invalid(error);
        if !self.physical.state.is_usable() {
            return;
        }
        let Some(cause) = error.downcast_ref::<DatabaseError>() else {
            return;
        };
        self.physical.state = if cause.aborts_transaction_scope(self.pinned.shared.driver) {
            State::Aborted(error.clone())
        } else {
            // A driver error can hide a later server error that rolled back the transaction...
            State::NeedsVerification
        };
    }

    fn discard_if_invalid(&mut self, error: &Error) {
        let driver = self.pinned.shared.driver;
        if let Some(cause) = error.downcast_ref::<DatabaseError>()
            && (cause.is_lost_connection() || cause.invalidates_transaction(driver))
        {
            self.physical.state = State::Uncertain(Uncertainty::Failed(error.clone()));
        }
    }

    async fn lifecycle(&mut self, command: Lifecycle, entry: &Entry) -> Result<QueryInfo> {
        self.physical.state = State::Uncertain(Uncertainty::Lifecycle);
        if command == Lifecycle::Rollback
            && let Some(pending) = self.physical.pending_rollback_to.take()
        {
            let sql = rollback_savepoint_sql(pending);
            let _ = self.physical.connection.execute_simple(&sql).await;
        }

        let driver = entry.driver;
        let base = self.physical.connection.base_tx_depth();
        let depth = self.physical.depth;

        let (exec_sql, display_sql): (String, String) = match command {
            Lifecycle::Begin => {
                let total = base + depth;
                if total == 0 {
                    let sql = if driver == Driver::Sqlite && !self.physical.connection.is_read_only_sqlite() {
                        "BEGIN IMMEDIATE"
                    } else {
                        "BEGIN"
                    };
                    (sql.into(), sql.into())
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
            let committing = command == Lifecycle::Commit && base + depth == 1;
            if command != Lifecycle::Rollback && rejected_by_database(driver, error, committing) {
                self.physical.state = State::Usable;
                // The driver may report an earlier cursor's error before sending `SAVEPOINT`...
                if command == Lifecycle::Begin && depth > 0 {
                    self.record(error);
                }
            }
        } else {
            self.physical.state = State::Usable;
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
            depth: handle.depth,
        };
        Some(Self { pinned, frame })
    }
}

struct Level {
    pinned: Option<Pinned>,
    frame: Arc<Frame>,
    on_drop: Option<TransactionOutcome>,
}

impl Level {
    fn pinned(&self) -> &Pinned {
        self.pinned
            .as_ref()
            .expect("a live transaction level holds its pinned connection")
    }
}

impl Drop for Level {
    fn drop(&mut self) {
        let Some(outcome) = self.on_drop else { return };
        let Some(pinned) = self.pinned.take() else { return };
        let is_root = pinned.depth == 1;
        let mut physical = pinned.shared.physical.try_lock();
        if let Ok(physical) = &mut physical {
            rollback_on_drop(&pinned, physical);
        } else {
            pinned.shared.abandoned.store(true, Ordering::Release);
        }
        let discarded = if is_root {
            // Return or close the connection before waking observers, which may query right away...
            drop(physical);
            drop(pinned);
            self.frame.finish(outcome)
        } else {
            // Mark the savepoint finished before releasing the lock so the parent can't commit it...
            let discarded = self.frame.finish(outcome);
            drop(physical);
            drop(pinned);
            discarded
        };
        drop(discarded);
    }
}

fn rollback_on_drop(pinned: &Pinned, physical: &mut Physical) {
    if !matches!(
        physical.state,
        State::Usable | State::Aborted(_) | State::NeedsVerification
    ) || pinned.shared.abandoned.load(Ordering::Acquire)
    {
        return;
    }
    if physical.depth == pinned.depth {
        let target_total = physical.connection.base_tx_depth() + physical.depth - 1;
        physical.depth -= 1;
        if target_total == 0 {
            // Dropping an uncommitted root transaction discards the connection (or queues a...
            // `ROLLBACK` on private in-memory SQLite so the database survives)...
            physical.connection.rollback_root_on_drop();
        } else if physical.depth == 0 {
            // The pool checks that the savepoint rollback succeeds before handing the pinned...
            // connection back, and closing it here would also roll back the test's fixtures...
            physical.connection.set_pending_rollback(target_total);
            physical.state = State::Usable;
        } else {
            // Roll back the dropped savepoint before the parent's next statement...
            physical.pending_rollback_to = Some(match physical.pending_rollback_to {
                Some(existing) => existing.min(target_total),
                None => target_total,
            });
        }
    } else if physical.depth > pinned.depth {
        physical.state = State::Uncertain(Uncertainty::Abandoned);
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

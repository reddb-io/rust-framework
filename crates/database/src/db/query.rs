//! Raw SQL queries, streaming cursors, result sets, and OTel SQL span instrumentation.

use std::fmt;
use std::marker::PhantomData;
use std::panic::Location;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use futures_util::TryStreamExt as _;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use tracing::Instrument as _;

use crate::context::Internals as _;
use crate::error::ErrorInternals as _;
use crate::{Error, Result};

use super::builder::{PendingVector, vector_text};
#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
use super::driver::LastInsertId;
use super::driver::{DatabaseError, DriverConn, DriverResult};
use super::pools::Lease;
use super::routing::RoutingState;
use super::transaction::{Holder, Locked, Pinned, State};
use super::{Binding, Connection, Decode, Driver, Entry, FromRow, QueryInfo, Row, SqlSafeStr, SqlStr, Value};

pub(super) enum Source<'c> {
    Connection(Connection),
    Transaction {
        pinned: Pinned,
        entry: Arc<Entry>,
        /// Whether the query joined the transaction instead of going through `tx`.
        joined: bool,
        parent: PhantomData<&'c mut ()>,
    },
}

enum Session {
    Pooled(Lease),
    Transaction(Locked),
}

enum CursorExecution {
    Streaming(Session),
    Declared(Declared),
}

enum QueryOp {
    Select,
    ColumnNames,
    SelectOne,
    ResultSets,
    Statement,
    Unprepared,
    Returning { insert: bool, limit: usize },
    Update,
}

enum QueryOutput {
    Rows(Vec<Row>),
    ColumnNames(Vec<String>),
    Row(Option<Row>),
    ResultSets(Vec<ResultSet>),
    Result(QueryResult),
    Returning { rows: Vec<Row>, modified: bool },
    Affected(u64),
}

impl QueryOp {
    const fn is_read(&self) -> bool {
        matches!(
            self,
            Self::Select | Self::ColumnNames | Self::SelectOne | Self::ResultSets
        )
    }

    const fn marks_write_before(&self) -> bool {
        matches!(self, Self::Statement | Self::Returning { insert: true, .. })
    }

    fn marks_write_after(&self, output: &QueryOutput) -> Option<bool> {
        match (self, output) {
            (Self::Unprepared, _) => Some(true),
            (Self::Returning { insert: false, .. }, QueryOutput::Returning { modified, .. }) => Some(*modified),
            (Self::Update, QueryOutput::Affected(count)) => Some(*count > 0),
            _ => None,
        }
    }

    async fn execute(
        &self,
        conn: &mut DriverConn,
        sql: &str,
        params: &[Value<'static>],
        precision: u8,
        in_tx: bool,
    ) -> std::result::Result<QueryOutput, DatabaseError> {
        match *self {
            Self::Select => conn
                .query_all(sql, params, precision, true, in_tx)
                .await
                .map(|rows| QueryOutput::Rows(rows.into_iter().map(Row).collect())),
            Self::ColumnNames => conn
                .column_names(sql, params, precision, in_tx)
                .await
                .map(QueryOutput::ColumnNames),
            Self::SelectOne => conn
                .query_one(sql, params, precision, true, in_tx)
                .await
                .map(|row| QueryOutput::Row(row.map(Row))),
            Self::ResultSets => conn.query_result_sets(sql, params, precision, in_tx).await.map(|sets| {
                QueryOutput::ResultSets(
                    sets.into_iter()
                        .map(|(rows, result)| ResultSet {
                            rows: rows.into_iter().map(Row).collect(),
                            result: QueryResult(result),
                        })
                        .collect(),
                )
            }),
            Self::Statement => conn
                .execute(sql, params, precision, true, in_tx)
                .await
                .map(|result| QueryOutput::Result(QueryResult(result))),
            Self::Unprepared => conn
                .execute_simple(sql)
                .await
                .map(|result| QueryOutput::Result(QueryResult(result))),
            Self::Returning { limit, .. } => {
                conn.returning(sql, params, precision, limit, in_tx)
                    .await
                    .map(|(rows, modified)| QueryOutput::Returning {
                        rows: rows.into_iter().map(Row).collect(),
                        modified,
                    })
            }
            Self::Update => conn
                .execute(sql, params, precision, true, in_tx)
                .await
                .map(|result| QueryOutput::Affected(result.rows_affected)),
        }
    }
}

impl Session {
    const fn in_transaction(&self) -> bool {
        match self {
            Self::Pooled(connection) => connection.base_tx_depth() > 0,
            Self::Transaction(_) => true,
        }
    }

    async fn run(
        &mut self,
        info: &QueryInfo,
        sql: &str,
        params: &[Value<'static>],
        precision: u8,
        op: &QueryOp,
    ) -> Result<QueryOutput> {
        let in_tx = self.in_transaction();
        match self {
            Self::Pooled(connection) => {
                let result = op.execute(connection, sql, params, precision, in_tx).await;
                if result.as_ref().err().is_none_or(DatabaseError::finished) {
                    connection.mark_clean();
                }
                result.map_err(|error| pooled_error(info, error))
            }
            Self::Transaction(locked) => {
                let (connection, state) = locked.statement(info.location);
                let result = op.execute(connection, sql, params, precision, in_tx).await;
                state.answered();
                locked.finish(result, info)
            }
        }
    }
}

impl Source<'_> {
    fn entry(&self) -> Arc<Entry> {
        match self {
            Self::Connection(connection) => Arc::clone(&connection.entry),
            Self::Transaction { entry, .. } => Arc::clone(entry),
        }
    }

    fn resolve(&mut self, sql: &str) -> Result<()> {
        if let Self::Connection(connection) = self
            && let Some(joined) = connection.joined(Some(sql))?
        {
            let entry = Arc::clone(&connection.entry);
            *self = Self::Transaction {
                pinned: joined.pinned,
                entry,
                joined: true,
                parent: PhantomData,
            };
        }
        Ok(())
    }

    const fn joined(&self) -> bool {
        matches!(self, Self::Transaction { joined: true, .. })
    }

    async fn acquire(self, read: bool, force_write: bool) -> Result<(Session, Option<Arc<RoutingState>>)> {
        match self {
            Self::Connection(connection) => {
                let state = connection.entry.routing();
                let physical = if read {
                    connection.acquire_read(state.as_deref(), force_write).await?
                } else {
                    connection.lease().await?
                };
                Ok((Session::Pooled(physical), state))
            }
            Self::Transaction { pinned, entry, .. } => {
                Ok((Session::Transaction(pinned.lock().await?), entry.routing()))
            }
        }
    }
}

/// Maps a query's rows with [`FromRow`], and reports mapping errors at the query's call site.
#[derive(Clone, Debug)]
pub(crate) struct RowReader {
    location: Option<&'static Location<'static>>,
    connection: Option<Arc<str>>,
}

impl RowReader {
    pub(crate) fn read<T: FromRow>(&self, row: &Row) -> Result<T> {
        super::row::read(row, self.connection.as_ref()).map_err(|error| match self.location {
            Some(location) => error.at(location),
            None => error,
        })
    }
}

/// The result of a non-returning statement (`INSERT`, `UPDATE`, `DELETE`, DDL).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryResult(DriverResult);

impl QueryResult {
    /// Return the number of rows the statement affected.
    #[must_use]
    pub const fn rows_affected(&self) -> u64 {
        self.0.rows_affected
    }

    /// Return the last inserted row ID, on MySQL, MariaDB, and SQLite.
    ///
    /// Returns `Ok(None)` on PostgreSQL (use `RETURNING`), and on MySQL when no auto-increment ID
    /// was generated.
    ///
    /// # Errors
    ///
    /// Returns an error when a MySQL auto-increment ID exceeds `i64::MAX`.
    pub fn last_insert_id(&self) -> Result<Option<i64>> {
        match self.0.last_insert_id {
            None => Ok(None),
            Some(id) => match id {
                #[cfg(feature = "database-sqlite")]
                LastInsertId::Signed(id) => Ok(Some(id)),
                #[cfg(feature = "database-mysql")]
                LastInsertId::Unsigned(id) => i64::try_from(id).map(Some).map_err(Into::into),
            },
        }
    }
}

/// One result set from [`Query::select_result_sets`], including sets with no rows.
#[derive(Debug)]
#[non_exhaustive]
pub struct ResultSet {
    /// The set's rows.
    pub rows: Vec<Row>,
    /// The set's result metadata (affected-row count and, on MySQL/SQLite, last inserted ID).
    pub result: QueryResult,
}

type TextEmbedderFn =
    Arc<dyn Fn(Vec<String>, Option<u32>, bool) -> BoxFuture<'static, Result<Vec<Vec<f32>>>> + Send + Sync>;

/// Framework-internal hook registered by the `ai` feature so vector queries and semantic search
/// can embed plain strings automatically.
#[derive(Clone)]
pub struct TextEmbedder {
    embed: TextEmbedderFn,
}

impl fmt::Debug for TextEmbedder {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("TextEmbedder").finish_non_exhaustive()
    }
}

impl TextEmbedder {
    /// Wrap an async batch embedding callback (`(inputs, dimensions, for_query) -> vectors`).
    pub fn new<F, Fut>(embed: F) -> Self
    where
        F: Fn(Vec<String>, Option<u32>, bool) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Vec<f32>>>> + Send + 'static,
    {
        Self {
            embed: Arc::new(move |inputs, dimensions, for_query| Box::pin(embed(inputs, dimensions, for_query))),
        }
    }

    /// Embed `inputs` with an optional target `dimensions` count and document/query retrieval hint.
    ///
    /// # Errors
    ///
    /// Returns any error reported by the underlying embedding provider callback.
    pub async fn embed(&self, inputs: Vec<String>, dimensions: Option<u32>, for_query: bool) -> Result<Vec<Vec<f32>>> {
        (self.embed)(inputs, dimensions, for_query).await
    }
}

struct ReadyQuery<'c> {
    source: Source<'c>,
    sql: SqlStr,
    params: std::result::Result<Vec<Value<'static>>, String>,
    pending_vectors: Vec<PendingVector>,
    force_write: bool,
    bindings: Vec<Binding>,
    location: &'static Location<'static>,
}

enum QueryState<'c> {
    Ready(Box<ReadyQuery<'c>>),
    Failed(Error),
}

/// A raw SQL query on a managed connection or transaction, from [`db::query!`](super::query!),
/// [`Connection::query`], or [`Transaction::query`](super::Transaction::query).
///
/// Nothing runs until you call one of the methods that execute it. Reads, such as
/// [`select`](Self::select), go to a read replica when the connection has one, unless a transaction,
/// a sticky write, or [`use_write_connection`](Self::use_write_connection) sends them to the writer.
/// Writes, such as [`insert`](Self::insert), and every `_returning` method use the writer.
///
/// If the connection drops, Laravel retries the query once on a new connection, except for
/// cursors and queries in a transaction. A write can run twice if the server lost the reply.
#[must_use = "a query does nothing until it is executed"]
pub struct Query<'c>(QueryState<'c>);

impl fmt::Debug for Query<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            QueryState::Ready(ready) => f
                .debug_struct("Query")
                .field("connection", &ready.source.entry().name)
                .field("driver", &ready.source.entry().driver)
                .field("sql", &ready.sql.as_str())
                .field("bindings", &ready.bindings)
                .field("force_write", &ready.force_write)
                .finish_non_exhaustive(),
            QueryState::Failed(error) => f.debug_tuple("Query::Failed").field(error).finish(),
        }
    }
}

impl<'c> Query<'c> {
    #[track_caller]
    pub(super) fn new(source: Source<'c>, sql: impl SqlSafeStr) -> Self {
        Self(QueryState::Ready(Box::new(ReadyQuery {
            source,
            sql: sql.into_sql_str(),
            params: Ok(Vec::new()),
            pending_vectors: Vec::new(),
            force_write: false,
            bindings: Vec::new(),
            location: Location::caller(),
        })))
    }

    pub(crate) fn failed(error: Error) -> Self {
        Self(QueryState::Failed(error))
    }

    /// Bind `value` to the next placeholder. Query listeners see the value's type but not its value.
    pub fn bind<'a, T: Into<Value<'a>>>(self, value: T) -> Self {
        let type_name = std::any::type_name::<T>();
        self.push_value(value.into(), type_name, None)
    }

    /// Bind `value` to the next placeholder, and show its `Debug` output to query listeners and in
    /// errors. Never use this for passwords, tokens, or other secrets.
    pub fn bind_visible<'a, T: Into<Value<'a>> + fmt::Debug>(self, value: T) -> Self {
        let type_name = std::any::type_name::<T>();
        let shown = format!("{value:?}");
        self.push_value(value.into(), type_name, Some(shown))
    }

    fn push_value(mut self, value: Value<'_>, type_name: &'static str, shown: Option<String>) -> Self {
        if let QueryState::Ready(ready) = &mut self.0 {
            ready.bindings.push(Binding {
                type_name,
                value: shown,
            });
            if let Ok(params) = &mut ready.params {
                params.push(value.into_owned());
            }
        }
        self
    }

    #[doc(hidden)]
    pub fn __bind_template<'a, T: Into<Value<'a>>>(self, sql: &mut String, value: T) -> Self {
        use std::fmt::Write as _;

        if let QueryState::Ready(ready) = &self.0 {
            match ready.source.entry().driver {
                Driver::Postgres | Driver::RedDb => {
                    write!(sql, "${}", ready.bindings.len() + 1).expect("writing to a String cannot fail");
                }
                Driver::MySql | Driver::MariaDb | Driver::Sqlite => sql.push('?'),
            }
        }
        self.bind(value)
    }

    #[doc(hidden)]
    pub fn __finish_template(mut self, sql: impl SqlSafeStr, empty_list: bool) -> Self {
        if let QueryState::Ready(ready) = &mut self.0 {
            ready.sql = sql.into_sql_str();
            if empty_list {
                ready.params = Err("SQL expansion requires at least one value or row".into());
            }
        }
        self
    }

    /// Report this query's diagnostics and errors at `location`, for a query the framework builds for the application.
    pub(crate) fn at(mut self, location: &'static Location<'static>) -> Self {
        if let QueryState::Ready(ready) = &mut self.0 {
            ready.location = location;
        }
        self
    }

    pub(crate) fn with_pending_vectors(mut self, pending: Vec<PendingVector>) -> Self {
        if let QueryState::Ready(ready) = &mut self.0 {
            ready.pending_vectors = pending;
        }
        self
    }

    /// Map rows with [`FromRow`], reporting mapping errors at the query's call site instead of inside the mapping code.
    pub(crate) fn row_mapper<T: FromRow>(&self) -> impl Fn(&Row) -> Result<T> + Send + use<T> {
        let reader = self.row_reader();
        move |row| reader.read(row)
    }

    pub(crate) fn row_reader(&self) -> RowReader {
        match &self.0 {
            QueryState::Ready(ready) => RowReader {
                location: Some(ready.location),
                connection: Some(ready.source.entry().name.as_str().into()),
            },
            QueryState::Failed(_) => RowReader {
                location: None,
                connection: None,
            },
        }
    }

    /// Run this query on the writer, such as a `SELECT ... FOR UPDATE`. Writes and queries in a
    /// transaction always use the writer.
    pub fn use_write_connection(mut self) -> Self {
        if let QueryState::Ready(ready) = &mut self.0 {
            ready.force_write = true;
        }
        self
    }

    /// Run the query as a read and return every row.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query fails.
    pub async fn select(self) -> Result<Vec<Row>> {
        let QueryOutput::Rows(rows) = self.run_op(QueryOp::Select).await? else {
            unreachable!()
        };
        Ok(rows)
    }

    pub(crate) async fn column_names(self) -> Result<Vec<String>> {
        let QueryOutput::ColumnNames(names) = self.run_op(QueryOp::ColumnNames).await? else {
            unreachable!()
        };
        Ok(names)
    }

    /// Run the query as a read and return its first row, or `None` when it returns no rows.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query fails.
    pub async fn select_one(self) -> Result<Option<Row>> {
        let QueryOutput::Row(row) = self.run_op(QueryOp::SelectOne).await? else {
            unreachable!()
        };
        Ok(row)
    }

    /// Run the query as a read and map every row into `T`.
    ///
    /// # Errors
    ///
    /// Returns the query's error, or the first row that fails to map.
    pub async fn select_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.select().await?.iter().map(&map).collect()
    }

    /// Run the query as a read and map its first row into `T`, or return `None` when it returns no rows.
    ///
    /// # Errors
    ///
    /// Returns the query's error, or the row's mapping error.
    pub async fn select_one_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.select_one().await?.as_ref().map(&map).transpose()
    }

    /// Run the query as a read and return its first row's only column, or `None` when it returns no
    /// rows. Read a column that can be NULL as `Option<T>`, so `Some(None)` is a NULL.
    ///
    /// # Errors
    ///
    /// Returns the query's error, or an error when the row has more than one column or its value
    /// doesn't decode as `T`.
    pub async fn scalar<T: Decode>(self) -> Result<Option<T>> {
        self.select_one_as().await
    }

    /// Run the query as a read and return every result set, such as from a stored procedure that
    /// returns several.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the query fails.
    pub async fn select_result_sets(self) -> Result<Vec<ResultSet>> {
        let QueryOutput::ResultSets(sets) = self.run_op(QueryOp::ResultSets).await? else {
            unreachable!()
        };
        Ok(sets)
    }

    /// Run a statement on the writer, such as DDL, and return its result.
    ///
    /// The statement counts as a write for sticky reads as soon as it starts, even when it changes
    /// no rows or fails.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the statement fails.
    pub async fn statement(self) -> Result<QueryResult> {
        let QueryOutput::Result(result) = self.run_op(QueryOp::Statement).await? else {
            unreachable!()
        };
        Ok(result)
    }

    /// Run SQL on the writer without preparing it, such as several statements separated by
    /// semicolons. The query can't have bindings.
    ///
    /// # Errors
    ///
    /// Returns an error when the query has bindings, a connection can't be acquired, or the SQL fails.
    pub async fn unprepared(self) -> Result<QueryResult> {
        if let QueryState::Ready(ready) = &self.0
            && !ready.bindings.is_empty()
        {
            return Err(crate::error::fail("unprepared SQL can't have bindings").returned_at(ready.location));
        }
        let QueryOutput::Result(result) = self.run_op(QueryOp::Unprepared).await? else {
            unreachable!()
        };
        Ok(result)
    }

    /// Run an insert on the writer and return its result.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert fails.
    pub async fn insert(self) -> Result<QueryResult> {
        self.statement().await
    }

    /// Run an insert on the writer and return the first row its `RETURNING` clause returns, or `None`.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert fails.
    pub async fn insert_returning(self) -> Result<Option<Row>> {
        Ok(self.returning(true, 1).await?.into_iter().next())
    }

    /// Run an insert on the writer and return every row its `RETURNING` clause returns.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the insert fails.
    pub async fn insert_returning_all(self) -> Result<Vec<Row>> {
        self.returning(true, usize::MAX).await
    }

    /// Run an insert on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`.
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or the row's mapping error.
    pub async fn insert_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.insert_returning().await?.as_ref().map(&map).transpose()
    }

    /// Run an insert on the writer and map every row its `RETURNING` clause returns into `T`.
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or the first row that fails to map, after the insert ran.
    pub async fn insert_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.insert_returning_all().await?.iter().map(&map).collect()
    }

    /// Run an update on the writer and return the first row its `RETURNING` clause returns, or `None`.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update fails.
    pub async fn update_returning(self) -> Result<Option<Row>> {
        Ok(self.returning(false, 1).await?.into_iter().next())
    }

    /// Run an update on the writer and return every row its `RETURNING` clause returns.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update fails.
    pub async fn update_returning_all(self) -> Result<Vec<Row>> {
        self.returning(false, usize::MAX).await
    }

    /// Run an update on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`.
    ///
    /// # Errors
    ///
    /// Returns the update's error, or the row's mapping error.
    pub async fn update_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        let map = self.row_mapper::<T>();
        self.update_returning().await?.as_ref().map(&map).transpose()
    }

    /// Run an update on the writer and map every row its `RETURNING` clause returns into `T`.
    ///
    /// # Errors
    ///
    /// Returns the update's error, or the first row that fails to map, after the update ran.
    pub async fn update_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        let map = self.row_mapper::<T>();
        self.update_returning_all().await?.iter().map(&map).collect()
    }

    /// Run a delete on the writer and return the first row its `RETURNING` clause returns, or `None`.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete fails.
    pub async fn delete_returning(self) -> Result<Option<Row>> {
        self.update_returning().await
    }

    /// Run a delete on the writer and return every row its `RETURNING` clause returns.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete fails.
    pub async fn delete_returning_all(self) -> Result<Vec<Row>> {
        self.update_returning_all().await
    }

    /// Run a delete on the writer and map the first row its `RETURNING` clause returns into `T`, or
    /// return `None`.
    ///
    /// # Errors
    ///
    /// Returns the delete's error, or the row's mapping error.
    pub async fn delete_returning_as<T: FromRow>(self) -> Result<Option<T>> {
        self.update_returning_as().await
    }

    /// Run a delete on the writer and map every row its `RETURNING` clause returns into `T`.
    ///
    /// # Errors
    ///
    /// Returns the delete's error, or the first row that fails to map, after the delete ran.
    pub async fn delete_returning_all_as<T: FromRow>(self) -> Result<Vec<T>> {
        self.update_returning_all_as().await
    }

    async fn returning(self, insert: bool, limit: usize) -> Result<Vec<Row>> {
        let QueryOutput::Returning { rows, .. } = self.run_op(QueryOp::Returning { insert, limit }).await? else {
            unreachable!()
        };
        Ok(rows)
    }

    /// Run an insert on the writer and return the integer ID of the row it created.
    ///
    /// On PostgreSQL and SQLite, add `RETURNING id` with exactly one integer column. On MySQL and
    /// MariaDB, leave it off, and the ID comes from the auto-increment column.
    ///
    /// # Errors
    ///
    /// Returns the insert's error, or an error when it returns more than one column, a NULL or
    /// non-integer ID, or a MySQL ID above `i64::MAX`.
    pub async fn insert_returning_id(self) -> Result<Option<i64>> {
        let driver = match &self.0 {
            QueryState::Ready(ready) => ready.source.entry().driver,
            QueryState::Failed(error) => return Err(error.clone()),
        };

        if matches!(driver, Driver::MySql | Driver::MariaDb) {
            return self.insert().await?.last_insert_id();
        }

        self.insert_returning()
            .await?
            .map(|row| {
                if row.len() != 1 {
                    return Err(crate::error::fail(
                        "an insert returning ID must return exactly one column",
                    ));
                }
                row.try_get::<i64>(0)
            })
            .transpose()
    }

    /// Run an update on the writer and return the number of rows it affected. It counts as a write
    /// for sticky reads only when that number is above 0.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the update fails.
    pub async fn update(self) -> Result<u64> {
        let QueryOutput::Affected(count) = self.run_op(QueryOp::Update).await? else {
            unreachable!()
        };
        Ok(count)
    }

    /// Run a delete on the writer and return the number of rows it removed. It counts as a write for
    /// sticky reads only when that number is above 0.
    ///
    /// # Errors
    ///
    /// Returns an error when a connection can't be acquired, a value can't be bound, or the delete fails.
    pub async fn delete(self) -> Result<u64> {
        self.update().await
    }

    fn run_op(self, op: QueryOp) -> BoxFuture<'c, Result<QueryOutput>> {
        Box::pin(async move {
            let ready = match self.0 {
                QueryState::Ready(ready) => *ready,
                QueryState::Failed(error) => return Err(error),
            };
            let span = span(ready.source.entry().driver, ready.sql.as_str());
            let outcome = run_query(ready, op).instrument(span.clone()).await;
            if let Err(error) = &outcome {
                crate::foundation::telemetry::fail(&span, error);
            }
            outcome
        })
    }

    /// Run the query as a read and call `callback` on each row in turn, without loading every row
    /// into memory.
    ///
    /// # Errors
    ///
    /// Stops at the first acquisition, binding, query, or callback error and returns it.
    pub async fn each<F, Fut>(self, mut callback: F) -> Result<()>
    where
        F: FnMut(Row) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let mut cursor = self.cursor();
        while let Some(row) = cursor.try_next().await? {
            callback(row).await?;
        }
        Ok(())
    }

    /// Run the query as a read, map each row into `T`, and call `callback` on each in turn.
    ///
    /// # Errors
    ///
    /// Stops at the first acquisition, binding, query, mapping, or callback error and returns it.
    pub async fn each_as<T, F, Fut>(self, mut callback: F) -> Result<()>
    where
        T: FromRow,
        F: FnMut(T) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let map = self.row_mapper::<T>();
        let mut cursor = self.cursor();
        while let Some(row) = cursor.try_next().await? {
            callback(map(&row)?).await?;
        }
        Ok(())
    }

    /// Run the query as a read and return a stream of its rows, read as you poll it.
    ///
    /// Inside a transaction on PostgreSQL, this declares a server-side cursor fetching 1000 rows at
    /// a time so other queries in the transaction can run between batches. On MySQL and SQLite, the
    /// cursor holds the transaction connection until it finishes or drops.
    pub fn cursor(self) -> BoxStream<'c, Result<Row>> {
        let ready = match self.0 {
            QueryState::Ready(ready) => *ready,
            QueryState::Failed(error) => {
                return Box::pin(futures_util::stream::once(async move { Err(error) }));
            }
        };

        let context = crate::context::Context::current();
        let span = span(ready.source.entry().driver, ready.sql.as_str());
        let stream = async_stream::try_stream! {
            let mut ready = ready;
            resolve_pending_vectors(&mut ready).await?;
            let (mut info, entry, params) = start(&mut ready, true)?;
            let precision = entry.config.time_precision;

            let execution = match ready.source {
                Source::Transaction { pinned, .. } => {
                    let mut locked = pinned.lock().await.map_err(|error| info.locate(error))?;
                    let declared = if entry.driver == Driver::Postgres {
                        declare(&mut locked, &info.sql, &params, precision, &info).await?
                    } else {
                        None
                    };
                    match declared {
                        Some(name) => CursorExecution::Declared(Declared { name, pinned, open: true }),
                        None => CursorExecution::Streaming(Session::Transaction(locked)),
                    }
                }
                source => CursorExecution::Streaming(
                    source.acquire(true, ready.force_write).await.map_err(|error| info.locate(error))?.0
                ),
            };

            let started = Instant::now();
            let mut session = match execution {
                CursorExecution::Streaming(session) => session,
                CursorExecution::Declared(mut cursor) => {
                    let fetch = format!("FETCH {CURSOR_BATCH} FROM {}", cursor.name);
                    let mut observed = false;
                    loop {
                        let fetch_sql = fetch.as_str();
                        let rows = cursor
                            .run(&info, async |connection| {
                                connection
                                    .query_all(fetch_sql, &[], precision, false, true)
                                    .await
                                    .map(|rows| rows.into_iter().map(Row).collect::<Vec<_>>())
                            })
                            .await?;
                        if !observed {
                            info.elapsed = started.elapsed().into();
                            entry.record_query(&info);
                            observed = true;
                        }
                        let last = rows.len() < CURSOR_BATCH;
                        for row in rows {
                            yield row;
                        }
                        if last {
                            break;
                        }
                    }
                    let close = format!("CLOSE {}", cursor.name);
                    cursor
                        .run(&info, async |connection| connection.execute_simple(&close).await.map(|_| ()))
                        .await?;
                    cursor.open = false;
                    return;
                }
            };

            let _hold = match &session {
                Session::Transaction(locked) => Some(locked.pinned().hold(Holder::Cursor)),
                Session::Pooled(_) => None,
            };
            let in_tx = session.in_transaction();
            let (connection, clean, mut state) = match &mut session {
                Session::Pooled(connection) => {
                    let (conn, clean) = connection.conn_and_clean();
                    (conn, Some(clean), None)
                }
                Session::Transaction(locked) => {
                    let (connection, state) = locked.statement(info.location);
                    (connection, None, Some(state))
                }
            };

            let mut observed = false;
            let error = match connection.query_stream(ready.sql.as_str(), &params, precision, in_tx).await {
                Err(error) => Some(error),
                Ok(mut rows) => loop {
                    if let Some(clean) = clean {
                        clean.store(false, std::sync::atomic::Ordering::Release);
                    }
                    match rows.try_next().await {
                        Ok(row) => {
                            if !observed {
                                if let Some(state) = state.as_deref_mut() {
                                    // Dropping the stream can hide a later error or interrupt a write...
                                    *state = State::NeedsVerification;
                                }
                                info.elapsed = started.elapsed().into();
                                entry.record_query(&info);
                                observed = true;
                            }
                            if let Some(clean) = clean {
                                clean.store(true, std::sync::atomic::Ordering::Release);
                            }
                            match row {
                                Some(row) => yield Row(row),
                                None => break None,
                            }
                        }
                        Err(error) => break Some(error),
                    }
                },
            };

            if let Some(state) = state {
                state.answered();
            }

            if let Session::Pooled(connection) = &mut session
                && error.as_ref().is_none_or(DatabaseError::finished)
            {
                connection.mark_clean();
            }
            if let Some(error) = error {
                info.elapsed = started.elapsed().into();
                match &mut session {
                    Session::Pooled(_) => Err(pooled_error(&info, error))?,
                    Session::Transaction(locked) => locked.finish::<()>(Err(error), &info)?,
                }
            }
        };

        let mut stream = Box::pin(stream);
        Box::pin(futures_util::stream::poll_fn(move |cx| {
            let _entered = span.enter();
            let polled = match &context {
                Some(context) => context
                    .clone()
                    .sync_scope(|| futures_util::Stream::poll_next(stream.as_mut(), cx)),
                None => futures_util::Stream::poll_next(stream.as_mut(), cx),
            };
            if let std::task::Poll::Ready(Some(Err(error))) = &polled {
                crate::foundation::telemetry::fail(&span, error);
            }
            polled
        }))
    }

    /// Run the query as a read and return a stream of its rows mapped into `T`.
    pub fn cursor_as<T: FromRow + Send + 'c>(self) -> BoxStream<'c, Result<T>> {
        let map = self.row_mapper::<T>();
        let mut cursor = self.cursor();
        Box::pin(async_stream::try_stream! {
            while let Some(row) = cursor.try_next().await? {
                yield map(&row)?;
            }
        })
    }
}

fn start(ready: &mut ReadyQuery<'_>, read: bool) -> Result<(QueryInfo, Arc<Entry>, Vec<Value<'static>>)> {
    let entry = ready.source.entry();
    let mut info = QueryInfo {
        connection: entry.name.clone(),
        driver: entry.driver,
        sql: ready.sql.as_str().to_owned(),
        bindings: std::mem::take(&mut ready.bindings),
        read,
        joined_transaction: false,
        elapsed: crate::time::ExactDuration::default(),
        location: ready.location,
    };
    ready.source.resolve(&info.sql).map_err(|error| info.locate(error))?;
    info.joined_transaction = ready.source.joined();
    entry.before_query(&info)?;
    let params = std::mem::replace(&mut ready.params, Ok(Vec::new()))
        .map_err(|error| info.error(DatabaseError::Encode(error)))?;
    validate_params(entry.driver, &params).map_err(|error| info.error(error))?;

    Ok((info, entry, params))
}

fn validate_params(driver: Driver, params: &[Value<'static>]) -> std::result::Result<(), DatabaseError> {
    for value in params {
        match value {
            Value::Json(Some(encoded)) => {
                if let Err(error) = &encoded.0 {
                    return Err(DatabaseError::Encode(error.to_string()));
                }
            }
            Value::UnsignedInteger(Some(v))
                if !matches!(driver, Driver::MySql | Driver::MariaDb) && i64::try_from(*v).is_err() =>
            {
                return Err(DatabaseError::Encode(format!(
                    "unsigned integer {v} exceeds i64::MAX for {driver}"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

async fn resolve_pending_vectors(ready: &mut ReadyQuery<'_>) -> Result<()> {
    if ready.pending_vectors.is_empty() {
        return Ok(());
    }

    let pending = std::mem::take(&mut ready.pending_vectors);
    let embedder = crate::context::Context::current()
        .and_then(|ctx| ctx.try_part::<TextEmbedder>().cloned())
        .ok_or_else(|| {
            crate::error::fail(
                "passing a text string to `similar_to`, `cosine_distance`, or `db::vector` requires the `ai` feature on `laravel-rust`",
            )
            .at(ready.location)
        })?;

    // Partition by `for_query` and deduplicate identical strings so reusing a distance expression...
    // across `select`, `filter`, and `order_by` makes a single embedding request...
    let mut resolved: Vec<Option<String>> = vec![None; pending.len()];
    for for_query in [true, false] {
        let mut unique_texts: Vec<String> = Vec::new();
        let mut slot_map: Vec<(usize, usize)> = Vec::new();

        for (pending_idx, item) in pending.iter().enumerate() {
            if item.for_query != for_query {
                continue;
            }
            let text_idx = if let Some(pos) = unique_texts.iter().position(|t| t == item.text.as_ref()) {
                pos
            } else {
                let pos = unique_texts.len();
                unique_texts.push(item.text.to_string());
                pos
            };
            slot_map.push((pending_idx, text_idx));
        }

        if unique_texts.is_empty() {
            continue;
        }

        let vectors = embedder
            .embed(unique_texts, None, for_query)
            .await
            .map_err(|error| error.at(ready.location))?;
        let formatted: Vec<String> = vectors.iter().map(|v| vector_text(v)).collect();

        for (pending_idx, text_idx) in slot_map {
            let Some(text) = formatted.get(text_idx) else {
                return Err(
                    crate::error::fail("embedding provider returned fewer vectors than requested").at(ready.location),
                );
            };
            resolved[pending_idx] = Some(text.clone());
        }
    }

    if let Ok(params) = &mut ready.params {
        for (item, formatted) in pending.into_iter().zip(resolved) {
            if let (Some(slot), Some(text)) = (params.get_mut(item.index), formatted) {
                *slot = Value::Text(Some(text.into()));
            }
        }
    }

    Ok(())
}

async fn run_query(mut ready: ReadyQuery<'_>, op: QueryOp) -> Result<QueryOutput> {
    let read = op.is_read();
    resolve_pending_vectors(&mut ready).await?;
    let (mut info, entry, params) = start(&mut ready, read)?;
    let precision = entry.config.time_precision;
    let sql = ready.sql;
    let pooled = match &ready.source {
        Source::Connection(connection) => Some(connection.clone()),
        Source::Transaction { .. } => None,
    };

    let (mut session, state) = ready
        .source
        .acquire(read, ready.force_write)
        .await
        .map_err(|error| info.locate(error))?;
    if op.marks_write_before()
        && let Some(state) = &state
    {
        state.mark_modified(true);
    }

    let started = Instant::now();
    let result = session.run(&info, sql.as_str(), &params, precision, &op).await;
    info.elapsed = started.elapsed().into();
    drop(session);

    let result = match (result, pooled) {
        (Err(error), Some(connection)) if super::is_lost_connection(&error) => {
            connection.disconnect();
            let (mut session, _) = Source::Connection(connection)
                .acquire(read, ready.force_write)
                .await
                .map_err(|error| info.locate(error))?;
            let started = Instant::now();
            let result = session.run(&info, sql.as_str(), &params, precision, &op).await;
            info.elapsed += started.elapsed();
            result
        }
        (result, _) => result,
    };

    let value = result?;
    if let Some(modified) = op.marks_write_after(&value)
        && let Some(state) = state
    {
        state.mark_modified(modified);
    }
    entry.record_query(&info);

    Ok(value)
}

fn pooled_error(info: &QueryInfo, error: DatabaseError) -> crate::Error {
    let in_transaction = super::callbacks::current().is_some();
    explain_busy(info.driver, info.error(error), Waiting::Pooled { in_transaction })
}

#[derive(Clone, Copy)]
pub(super) enum Waiting {
    Pooled { in_transaction: bool },
    Transaction,
}

pub(super) fn explain_busy(driver: Driver, error: crate::Error, waiting: Waiting) -> crate::Error {
    let retryable = error
        .downcast_ref::<DatabaseError>()
        .is_some_and(|err| err.is_retryable(driver));
    if !matches!(driver, Driver::Sqlite) || !retryable {
        return error;
    }
    // SQLITE_BUSY_SNAPSHOT: SQLite fails it at once, without waiting for the busy timeout.
    let snapshot = error
        .downcast_ref::<DatabaseError>()
        .and_then(DatabaseError::as_server_error)
        .and_then(|server| server.code.as_deref())
        .is_some_and(|code| code == "517");
    let message = match waiting {
        _ if snapshot => {
            "another connection wrote to the SQLite database after this transaction read it, so this transaction \
             can't write. Retry the transaction, such as with `transaction_with_attempts`"
        }
        Waiting::Pooled { in_transaction: true } => {
            "the SQLite database is locked by another write. This task has a transaction open, and SQLite allows \
             one writer, so once that transaction has written, a write on another connection to the same database \
             waits for it until the busy timeout. Run the write in the transaction, or after it"
        }
        Waiting::Pooled { in_transaction: false } => {
            "the SQLite database is locked by another connection's write, and the busy timeout passed. If this task \
             began a transaction with `begin` and has written in it, run this query inside `tx.scope` or through \
             `tx`, because a query beside the transaction waits for it"
        }
        Waiting::Transaction => {
            "the SQLite database is locked by another connection's write, and the busy timeout passed, so this \
             transaction couldn't write"
        }
    };
    error.context(message)
}

/// Rows a PostgreSQL server-side cursor fetches at a time inside a transaction.
const CURSOR_BATCH: usize = 1000;

/// Numbers server-side cursors, whose names must be unique within a transaction.
static CURSORS: AtomicU64 = AtomicU64::new(1);

async fn declare(
    locked: &mut Locked,
    sql: &str,
    params: &[Value<'static>],
    precision: u8,
    info: &QueryInfo,
) -> Result<Option<String>> {
    let unclosed = locked.pinned().take_unclosed_cursors();
    let name = format!("laravel_cursor_{}", CURSORS.fetch_add(1, Ordering::Relaxed));
    let declare = format!("DECLARE {name} NO SCROLL CURSOR FOR {sql}");
    locked
        .run(info, async |connection| {
            for old in unclosed {
                let exists = format!("SELECT 1 FROM pg_cursors WHERE name = '{old}'");
                if connection
                    .query_one(&exists, &[], precision, false, true)
                    .await?
                    .is_some()
                {
                    connection.execute_simple(&format!("CLOSE {old}")).await?;
                }
            }
            connection.execute_simple("SAVEPOINT laravel_cursor").await?;
            let declared = connection.execute(&declare, params, precision, false, true).await;
            match declared {
                Ok(_) => {
                    connection.execute_simple("RELEASE SAVEPOINT laravel_cursor").await?;
                    Ok(Some(name))
                }
                Err(error) if error.as_server_error().is_some() => {
                    connection
                        .execute_simple("ROLLBACK TO SAVEPOINT laravel_cursor; RELEASE SAVEPOINT laravel_cursor")
                        .await?;
                    Ok(None)
                }
                Err(error) => Err(error),
            }
        })
        .await
}

struct Declared {
    name: String,
    pinned: Pinned,
    open: bool,
}

impl Declared {
    async fn run<T>(
        &self,
        info: &QueryInfo,
        statement: impl AsyncFnOnce(&mut DriverConn) -> std::result::Result<T, DatabaseError>,
    ) -> Result<T> {
        let mut locked = self
            .pinned
            .lock_for_cursor()
            .await
            .map_err(|error| info.locate(error))?;
        locked.run(info, statement).await
    }
}

impl Drop for Declared {
    fn drop(&mut self) {
        if self.open {
            self.pinned.abandon_cursor(std::mem::take(&mut self.name));
        }
    }
}

/// The span of one statement: a query, or a transaction's `BEGIN`, `COMMIT`, `ROLLBACK`, or
/// savepoint command.
pub(super) fn span(driver: Driver, sql: &str) -> tracing::Span {
    let system = match driver {
        Driver::Postgres => "postgresql",
        Driver::RedDb => "reddb",
        Driver::MariaDb => "mariadb",
        Driver::MySql => "mysql",
        Driver::Sqlite => "sqlite",
    };
    let span = tracing::debug_span!(
        target: crate::foundation::telemetry::DB_TARGET,
        "db_query",
        otel.name = system,
        otel.kind = "client",
        sentry.name = system,
        sentry.op = "db",
        otel.status_code = tracing::field::Empty,
        db.system.name = system,
        db.operation.name = tracing::field::Empty,
        db.collection.name = tracing::field::Empty,
        db.query.text = tracing::field::Empty,
    );

    if span.is_disabled() {
        return span;
    }
    if let Some(text) = super::sanitize::sanitize(sql, driver) {
        span.record("db.query.text", text.as_str());
    }
    if let Some((operation, collection)) = statement_target(sql) {
        span.record("db.operation.name", operation.as_str());
        if let Some(collection) = collection {
            let name = format!("{operation} {collection}");
            span.record("otel.name", name.as_str());
            span.record("sentry.name", name.as_str());
            span.record("db.collection.name", collection.as_str());
        } else {
            span.record("otel.name", operation.as_str());
            span.record("sentry.name", operation.as_str());
        }
    }

    span
}

/// Extract the SQL operation (such as `SELECT`) and primary target table name (such as `orders`)
/// from a SQL statement.
fn statement_target(query: &str) -> Option<(String, Option<String>)> {
    let mut scanner = SqlScanner::new(query);
    let mut token = scanner.next();
    while matches!(token, SqlToken::LParen) {
        token = scanner.next();
    }
    let SqlToken::Word(word) = token else {
        return None;
    };
    if !is_ascii_alpha(word) {
        return None;
    }

    let op = word.to_ascii_uppercase();
    if op == "WITH" {
        return Some(parse_cte(&mut scanner).unwrap_or((op, None)));
    }

    let collection = parse_table_for_op(&op, &mut scanner);
    Some((op, collection))
}

fn parse_cte(scanner: &mut SqlScanner<'_>) -> Option<(String, Option<String>)> {
    let mut token = scanner.next();
    if token.is_keyword("RECURSIVE") {
        token = scanner.next();
    }
    loop {
        if !matches!(token, SqlToken::Word(_) | SqlToken::Ident(_)) {
            return None;
        }
        token = scanner.next();
        if matches!(token, SqlToken::LParen) {
            if !scanner.skip_balanced_parens() {
                return None;
            }
            token = scanner.next();
        }
        if !token.is_keyword("AS") {
            return None;
        }
        token = scanner.next();
        if token.is_keyword("NOT") {
            token = scanner.next();
        }
        if token.is_keyword("MATERIALIZED") {
            token = scanner.next();
        }
        if !matches!(token, SqlToken::LParen) || !scanner.skip_balanced_parens() {
            return None;
        }
        token = scanner.next();
        if matches!(token, SqlToken::Comma) {
            token = scanner.next();
            continue;
        }
        break;
    }
    let SqlToken::Word(word) = token else {
        return None;
    };
    if !is_ascii_alpha(word) {
        return None;
    }

    let op = word.to_ascii_uppercase();
    let collection = parse_table_for_op(&op, scanner);
    Some((op, collection))
}

fn parse_table_for_op(op: &str, scanner: &mut SqlScanner<'_>) -> Option<String> {
    match op {
        "SELECT" | "DELETE" => scanner.find_table_after_from(),
        "INSERT" | "REPLACE" => {
            let token = scanner.next();
            let mut token = scanner.skip_keywords(token, &["IGNORE", "LOW_PRIORITY", "DELAYED", "HIGH_PRIORITY"]);
            if token.is_keyword("INTO") {
                token = scanner.next();
            }
            scanner.read_table(token)
        }
        "UPDATE" => {
            let token = scanner.next();
            let token = scanner.skip_keywords(token, &["LOW_PRIORITY", "IGNORE", "ONLY"]);
            scanner.read_table(token)
        }
        "MERGE" => {
            let token = scanner.next();
            let token = scanner.skip_keywords(token, &["INTO", "ONLY"]);
            scanner.read_table(token)
        }
        "TRUNCATE" => {
            let token = scanner.next();
            let token = scanner.skip_keywords(token, &["TABLE", "ONLY"]);
            scanner.read_table(token)
        }
        "CREATE" | "ALTER" | "DROP" => {
            let token = scanner.next();
            let token = scanner.skip_keywords(token, &["TEMP", "TEMPORARY", "UNLOGGED", "GLOBAL", "LOCAL"]);
            if !token.is_keyword("TABLE") {
                return None;
            }
            let mut token = scanner.next();
            if token.is_keyword("IF") {
                token = scanner.next();
                if token.is_keyword("NOT") {
                    token = scanner.next();
                }
                if !token.is_keyword("EXISTS") {
                    return None;
                }
                token = scanner.next();
            }
            let token = scanner.skip_keywords(token, &["ONLY"]);
            scanner.read_table(token)
        }
        _ => None,
    }
}

enum SqlToken<'a> {
    Eof,
    Word(&'a str),
    Ident(String),
    LParen,
    RParen,
    Dot,
    Comma,
    Semicolon,
    Other,
}

impl SqlToken<'_> {
    fn is_keyword(&self, kw: &str) -> bool {
        matches!(self, Self::Word(word) if word.eq_ignore_ascii_case(kw))
    }
}

struct SqlScanner<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> SqlScanner<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    fn find_table_after_from(&mut self) -> Option<String> {
        let mut depth = 0usize;
        loop {
            match self.next() {
                SqlToken::Eof => return None,
                SqlToken::Semicolon if depth == 0 => return None,
                SqlToken::LParen => depth += 1,
                SqlToken::RParen => depth = depth.saturating_sub(1),
                SqlToken::Word(word) if depth == 0 && word.eq_ignore_ascii_case("FROM") => {
                    let mut next = self.next();
                    if next.is_keyword("ONLY") {
                        next = self.next();
                    }
                    let table = self.read_table(next)?;
                    if matches!(self.next(), SqlToken::LParen) {
                        return None;
                    }
                    return Some(table);
                }
                _ => {}
            }
        }
    }

    fn read_table(&mut self, first: SqlToken<'a>) -> Option<String> {
        let mut name = match first {
            SqlToken::Word(word) => {
                if word.is_empty()
                    || word.eq_ignore_ascii_case("LATERAL")
                    || word.eq_ignore_ascii_case("SELECT")
                    || word.eq_ignore_ascii_case("VALUES")
                    || word.eq_ignore_ascii_case("WHERE")
                    || word.eq_ignore_ascii_case("SET")
                {
                    return None;
                }
                word.to_owned()
            }
            SqlToken::Ident(ident) if !ident.is_empty() => ident,
            _ => return None,
        };

        loop {
            let saved = self.pos;
            if !matches!(self.next(), SqlToken::Dot) {
                self.pos = saved;
                return Some(name);
            }
            match self.next() {
                SqlToken::Word(part) if !part.is_empty() => {
                    name.push('.');
                    name.push_str(part);
                }
                SqlToken::Ident(part) if !part.is_empty() => {
                    name.push('.');
                    name.push_str(&part);
                }
                _ => {
                    self.pos = saved;
                    return Some(name);
                }
            }
        }
    }

    fn skip_keywords(&mut self, mut token: SqlToken<'a>, keywords: &[&str]) -> SqlToken<'a> {
        loop {
            if token.is_keyword("OR") {
                self.next();
            } else if !keywords.iter().any(|keyword| token.is_keyword(keyword)) {
                return token;
            }
            token = self.next();
        }
    }

    fn skip_balanced_parens(&mut self) -> bool {
        let mut depth = 1usize;
        while depth > 0 {
            match self.next() {
                SqlToken::Eof => return false,
                SqlToken::LParen => depth += 1,
                SqlToken::RParen => depth -= 1,
                _ => {}
            }
        }
        true
    }

    fn next(&mut self) -> SqlToken<'a> {
        while self.pos < self.bytes.len() {
            let c = self.bytes[self.pos];
            if matches!(c, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
                continue;
            }
            if c == b'-' && self.bytes.get(self.pos + 1) == Some(&b'-') {
                self.pos += 2;
                while self.pos < self.bytes.len() && self.bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }
            if c == b'/' && self.bytes.get(self.pos + 1) == Some(&b'*') {
                self.pos += 2;
                while self.pos + 1 < self.bytes.len()
                    && !(self.bytes[self.pos] == b'*' && self.bytes[self.pos + 1] == b'/')
                {
                    self.pos += 1;
                }
                self.pos = if self.pos + 1 < self.bytes.len() {
                    self.pos + 2
                } else {
                    self.bytes.len()
                };
                continue;
            }

            match c {
                b'(' => {
                    self.pos += 1;
                    return SqlToken::LParen;
                }
                b')' => {
                    self.pos += 1;
                    return SqlToken::RParen;
                }
                b'.' => {
                    self.pos += 1;
                    return SqlToken::Dot;
                }
                b',' => {
                    self.pos += 1;
                    return SqlToken::Comma;
                }
                b';' => {
                    self.pos += 1;
                    return SqlToken::Semicolon;
                }
                b'\'' => {
                    self.skip_quoted(b'\'');
                    return SqlToken::Other;
                }
                b'"' | b'`' => {
                    return self.read_quoted(c).map_or(SqlToken::Other, SqlToken::Ident);
                }
                b'[' => {
                    return self.read_quoted(b']').map_or(SqlToken::Other, SqlToken::Ident);
                }
                _ => {}
            }

            if is_word_start(c) {
                let start = self.pos;
                self.pos += 1;
                while self.pos < self.bytes.len() && is_word_continue(self.bytes[self.pos]) {
                    self.pos += 1;
                }
                return SqlToken::Word(&self.src[start..self.pos]);
            }

            self.pos += 1;
            return SqlToken::Other;
        }

        SqlToken::Eof
    }

    fn skip_quoted(&mut self, close: u8) {
        self.pos += 1;
        while self.pos < self.bytes.len() {
            if self.bytes[self.pos] == close {
                self.pos += 1;
                if self.bytes.get(self.pos) == Some(&close) {
                    self.pos += 1;
                    continue;
                }
                return;
            }
            self.pos += 1;
        }
    }

    fn read_quoted(&mut self, close: u8) -> Option<String> {
        self.pos += 1;
        let mut start = self.pos;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            if self.bytes[self.pos] == close {
                let end = self.pos;
                self.pos += 1;
                if self.bytes.get(self.pos) == Some(&close) {
                    out.push_str(&self.src[start..end]);
                    out.push(char::from(close));
                    self.pos += 1;
                    start = self.pos;
                    continue;
                }
                if out.is_empty() {
                    return Some(self.src[start..end].to_owned());
                }
                out.push_str(&self.src[start..end]);
                return Some(out);
            }
            self.pos += 1;
        }
        None
    }
}

fn is_ascii_alpha(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphabetic())
}

fn is_word_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_'
}

fn is_word_continue(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_' || c == b'$'
}

#[cfg(test)]
mod tests {
    use super::statement_target;

    #[test]
    fn extracts_operation_and_table_from_sql() {
        let cases = [
            (
                r#"select "orders".* from "orders" where "orders"."id" = $1 limit 1"#,
                Some(("SELECT", Some("orders"))),
            ),
            (
                "SELECT * FROM `app`.`orders` WHERE `id` = ?",
                Some(("SELECT", Some("app.orders"))),
            ),
            (
                r#"select * from "public"."orders""#,
                Some(("SELECT", Some("public.orders"))),
            ),
            (
                r#"SELECT 'from fake', EXTRACT(YEAR FROM created_at), (SELECT count(*) FROM "items") FROM "orders""#,
                Some(("SELECT", Some("orders"))),
            ),
            (r#"SELECT * FROM ONLY "orders""#, Some(("SELECT", Some("orders")))),
            ("select 1", Some(("SELECT", None))),
            (
                r#"select * from (select * from "orders") as sub"#,
                Some(("SELECT", None)),
            ),
            ("select * from generate_series(1, 10)", Some(("SELECT", None))),
            (
                r#"insert into "jobs" ("queue", "payload") values ($1, $2)"#,
                Some(("INSERT", Some("jobs"))),
            ),
            (
                r#"insert or replace into "cache" ("key", "value") values (?, ?)"#,
                Some(("INSERT", Some("cache"))),
            ),
            (
                "INSERT IGNORE INTO `jobs` (`queue`) VALUES (?)",
                Some(("INSERT", Some("jobs"))),
            ),
            (
                r#"REPLACE INTO "sessions" ("id") VALUES (?)"#,
                Some(("REPLACE", Some("sessions"))),
            ),
            (
                r#"update "workflow_runs" set "status" = $1 where "id" = $2"#,
                Some(("UPDATE", Some("workflow_runs"))),
            ),
            (
                r#"UPDATE ONLY "orders" SET status = $1"#,
                Some(("UPDATE", Some("orders"))),
            ),
            (
                r#"delete from "workflow_waits" where "run_id" in ($1)"#,
                Some(("DELETE", Some("workflow_waits"))),
            ),
            (r#"TRUNCATE TABLE "sessions""#, Some(("TRUNCATE", Some("sessions")))),
            (
                r#"MERGE INTO "orders" USING "staging" ON orders.id = staging.id"#,
                Some(("MERGE", Some("orders"))),
            ),
            (
                r#"CREATE TABLE IF NOT EXISTS "users" ("id" integer primary key)"#,
                Some(("CREATE", Some("users"))),
            ),
            (
                r#"CREATE INDEX "orders_tenant_idx" ON "orders" ("tenant")"#,
                Some(("CREATE", None)),
            ),
            (
                r#"ALTER TABLE "users" ADD COLUMN "bio" text"#,
                Some(("ALTER", Some("users"))),
            ),
            (
                r#"DROP TABLE IF EXISTS "temp_imports""#,
                Some(("DROP", Some("temp_imports"))),
            ),
            (
                r#"WITH stale AS (SELECT id FROM "jobs" WHERE attempts > 3) DELETE FROM "jobs" WHERE id IN (SELECT id FROM stale)"#,
                Some(("DELETE", Some("jobs"))),
            ),
            (
                "/* load orders */\n-- primary lookup\n(SELECT * FROM \"orders\")",
                Some(("SELECT", Some("orders"))),
            ),
            ("COMMIT", Some(("COMMIT", None))),
            ("   ", None),
        ];

        for (sql, expected) in cases {
            let actual = statement_target(sql);
            let expected = expected.map(|(op, col)| (op.to_owned(), col.map(str::to_owned)));
            assert_eq!(actual, expected, "sql: {sql}");
        }
    }
}

//! Thin internal database driver layer over `tokio-postgres`, `mysql_async`, and `rusqlite`.

pub(crate) mod error;
#[cfg(feature = "database-mysql")]
pub(crate) mod mysql;
pub(crate) mod options;
#[cfg(feature = "database-postgres")]
pub(crate) mod postgres;
#[cfg(feature = "database-reddb")]
pub(crate) mod reddb;
#[cfg(feature = "database-sqlite")]
pub(crate) mod sqlite;
#[cfg(feature = "database-postgres")]
pub(crate) mod tls;

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use std::borrow::Borrow;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use std::collections::HashMap;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use std::hash::{Hash, Hasher};

use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;

use crate::db::Value;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use crate::numeric::Decimal;

pub use self::error::{DatabaseError, ErrorKind, ServerError};
pub(crate) use self::options::DriverOptions;

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(crate) fn decimal_to_i64(decimal: &Decimal) -> crate::Result<i64> {
    if !decimal.is_integer() {
        return Err(crate::Error::msg(format!("the decimal {decimal} isn't a whole number")));
    }
    decimal
        .to_i64()
        .ok_or_else(|| crate::Error::msg(format!("the decimal {decimal} doesn't fit in an i64")))
}

/// The result of a non-returning statement (`INSERT`, `UPDATE`, `DELETE`, DDL).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DriverResult {
    pub rows_affected: u64,
    pub last_insert_id: Option<LastInsertId>,
}

pub(crate) type DriverResultSet = (Vec<DriverRow>, DriverResult);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LastInsertId {
    #[cfg(feature = "database-sqlite")]
    Signed(i64),
    #[cfg(feature = "database-mysql")]
    Unsigned(u64),
}

/// Wire parameter kind used as part of the prepared-statement cache key alongside SQL text, so the
/// same SQL executed with different parameter types never collides on a mismatched prepared statement.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum ParamKind {
    Bool,
    I16,
    I32,
    I64,
    U64,
    F32,
    F64,
    Text,
    Binary,
    Date,
    Time,
    DateTime,
    Timestamp,
    Decimal,
    Json,
    Uuid,
    Vector,
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl ParamKind {
    pub(crate) fn of(value: &Value<'_>) -> Self {
        match value {
            Value::Boolean(_) => Self::Bool,
            Value::SmallInteger(_) => Self::I16,
            Value::Integer(_) => Self::I32,
            Value::BigInteger(_) => Self::I64,
            Value::UnsignedInteger(_) => Self::U64,
            Value::Real(_) => Self::F32,
            Value::Double(_) => Self::F64,
            Value::Text(_) | Value::Ulid(_) => Self::Text,
            Value::Binary(_) => Self::Binary,
            Value::Date(_) => Self::Date,
            Value::Time(_) => Self::Time,
            Value::DateTime(_) => Self::DateTime,
            Value::Timestamp(_) => Self::Timestamp,
            Value::Decimal(_) => Self::Decimal,
            Value::Json(_) => Self::Json,
            Value::Uuid(_) => Self::Uuid,
            Value::Vector(_) => Self::Vector,
        }
    }
}

/// Stack-backed parameter kind list; avoids heap allocation for queries with up to 16 bindings.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
#[derive(Clone)]
enum ParamKinds {
    Inline([ParamKind; 16], u8),
    Heap(Vec<ParamKind>),
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl ParamKinds {
    fn from_values(params: &[Value<'_>]) -> Self {
        if params.len() <= 16 {
            let mut buf = [ParamKind::Text; 16];
            for (slot, value) in buf.iter_mut().zip(params) {
                *slot = ParamKind::of(value);
            }
            Self::Inline(buf, params.len() as u8)
        } else {
            Self::Heap(params.iter().map(ParamKind::of).collect())
        }
    }

    fn as_slice(&self) -> &[ParamKind] {
        match self {
            Self::Inline(buf, len) => &buf[..usize::from(*len)],
            Self::Heap(vec) => vec,
        }
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
trait StatementKeyRef {
    fn key_parts(&self) -> (&str, &[ParamKind]);
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl Hash for dyn StatementKeyRef + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let (sql, kinds) = self.key_parts();
        sql.hash(state);
        kinds.hash(state);
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl PartialEq for dyn StatementKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl Eq for dyn StatementKeyRef + '_ {}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
#[derive(Clone)]
struct StatementKey {
    sql: String,
    kinds: ParamKinds,
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl StatementKeyRef for StatementKey {
    fn key_parts(&self) -> (&str, &[ParamKind]) {
        (&self.sql, self.kinds.as_slice())
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl Hash for StatementKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        (self as &dyn StatementKeyRef).hash(state);
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl PartialEq for StatementKey {
    fn eq(&self, other: &Self) -> bool {
        self.key_parts() == other.key_parts()
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl Eq for StatementKey {}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl<'a> Borrow<dyn StatementKeyRef + 'a> for StatementKey {
    fn borrow(&self) -> &(dyn StatementKeyRef + 'a) {
        self
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
struct LookupKey<'a>(&'a str, &'a [ParamKind]);

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl StatementKeyRef for LookupKey<'_> {
    fn key_parts(&self) -> (&str, &[ParamKind]) {
        (self.0, self.1)
    }
}

/// Small bounded LRU cache keyed by `(sql, param_kinds)` with allocation-free hits.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(crate) struct StatementCache<T> {
    capacity: usize,
    clock: u64,
    entries: HashMap<StatementKey, (T, u64)>,
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
impl<T> StatementCache<T> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            clock: 0,
            entries: HashMap::new(),
        }
    }

    pub(crate) const fn is_enabled(&self) -> bool {
        self.capacity > 0
    }

    pub(crate) fn get(&mut self, sql: &str, params: &[Value<'_>]) -> Option<&T> {
        let kinds = ParamKinds::from_values(params);
        let lookup = LookupKey(sql, kinds.as_slice());
        let entry = self.entries.get_mut(&lookup as &dyn StatementKeyRef)?;
        self.clock = self.clock.wrapping_add(1);
        entry.1 = self.clock;
        Some(&entry.0)
    }

    pub(crate) fn insert(&mut self, sql: &str, params: &[Value<'_>], value: T) -> Option<T> {
        if self.capacity == 0 {
            return Some(value);
        }
        let key = StatementKey {
            sql: sql.to_owned(),
            kinds: ParamKinds::from_values(params),
        };
        let evicted = if self.entries.len() >= self.capacity && !self.entries.contains_key(&key) {
            self.entries
                .iter()
                .min_by_key(|(_, (_, tick))| *tick)
                .map(|(k, _)| k.clone())
                .and_then(|oldest| self.entries.remove(&oldest).map(|(v, _)| v))
        } else {
            None
        };
        self.clock = self.clock.wrapping_add(1);
        self.entries.insert(key, (value, self.clock));
        evicted
    }

    #[cfg(feature = "database-postgres")]
    pub(crate) fn remove(&mut self, sql: &str, params: &[Value<'_>]) -> Option<T> {
        let kinds = ParamKinds::from_values(params);
        let lookup = LookupKey(sql, kinds.as_slice());
        self.entries.remove(&lookup as &dyn StatementKeyRef).map(|(v, _)| v)
    }
}

/// A driver-specific row wrapped by the public [`Row`](crate::db::Row).
#[derive(Debug)]
pub(crate) enum DriverRow {
    #[cfg(feature = "database-postgres")]
    Postgres(postgres::PgRow),
    #[cfg(feature = "database-mysql")]
    MySql(mysql::MySqlRow),
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlite::SqliteRow),
    #[cfg(feature = "database-reddb")]
    RedDb(reddb::RedDbRow),
}

/// A live physical connection to one enabled backend.
pub(crate) enum DriverConn {
    #[cfg(feature = "database-postgres")]
    Postgres(postgres::PgConn),
    #[cfg(feature = "database-mysql")]
    MySql(mysql::MySqlConn),
    #[cfg(feature = "database-sqlite")]
    Sqlite(sqlite::SqliteConn),
    #[cfg(feature = "database-reddb")]
    RedDb(reddb::RedDbConn),
}

impl DriverConn {
    // Lifecycle methods (`connect`, `ping`, `close`, `execute_simple`) erase deep driver futures
    // (especially `mysql_async`) so `Connection::begin` and `Transaction` stay under rustc's default
    // recursion limit (`tests/future_depth.rs`). Query methods stay unboxed because `Query::run_op`
    // and `Query::cursor` already provide a single outer box.
    pub(crate) fn connect<'a>(
        options: &'a DriverOptions,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'a, Result<Self, DatabaseError>> {
        Box::pin(async move {
            match options {
                #[cfg(feature = "database-postgres")]
                DriverOptions::Postgres(options) => {
                    postgres::PgConn::connect(options, deadline).await.map(Self::Postgres)
                }
                #[cfg(feature = "database-mysql")]
                DriverOptions::MySql { options, .. } => {
                    mysql::MySqlConn::connect(options, deadline).await.map(Self::MySql)
                }
                #[cfg(feature = "database-sqlite")]
                DriverOptions::Sqlite(options) => {
                    sqlite::SqliteConn::connect(options, deadline).await.map(Self::Sqlite)
                }
                #[cfg(feature = "database-reddb")]
                DriverOptions::RedDb(options) => reddb::RedDbConn::connect(options, deadline).await.map(Self::RedDb),
            }
        })
    }

    pub(crate) const fn is_read_only_sqlite(&self) -> bool {
        match self {
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.is_read_only(),
            #[cfg(any(
                feature = "database-postgres",
                feature = "database-mysql",
                feature = "database-reddb"
            ))]
            _ => false,
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn.is_closed(),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.is_closed(),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.is_closed(),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn.is_closed(),
        }
    }

    pub(crate) fn ping(&mut self) -> BoxFuture<'_, Result<(), DatabaseError>> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.ping().await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.ping().await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.ping().await,
                #[cfg(feature = "database-reddb")]
                Self::RedDb(conn) => conn.ping().await,
            }
        })
    }

    pub(crate) fn transaction_active(&mut self) -> BoxFuture<'_, Result<bool, DatabaseError>> {
        Box::pin(async move {
            if self.is_closed() {
                return Ok(false);
            }
            match self {
                #[cfg(feature = "database-postgres")]
                // `SHOW` fails in an aborted transaction without taking a snapshot that would...
                // prevent the caller from changing the isolation level...
                Self::Postgres(conn) => conn.execute_simple("SHOW transaction_isolation").await.map(|_| true),
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.transaction_active().await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => Ok(!conn.is_autocommit().await?),
                #[cfg(feature = "database-reddb")]
                Self::RedDb(_) => Ok(true),
            }
        })
    }

    pub(crate) fn close(self) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.close().await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.close().await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.close().await,
                #[cfg(feature = "database-reddb")]
                Self::RedDb(conn) => conn.close().await,
            }
        })
    }

    /// Close a SQLite connection before returning, without awaiting. A connection to a server
    /// can't close that way, so it's returned for the caller to close with [`Self::close`].
    pub(crate) fn close_blocking(self) -> Option<Self> {
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => Some(Self::Postgres(conn)),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => Some(Self::MySql(conn)),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => {
                conn.close_blocking();
                None
            }
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => Some(Self::RedDb(conn)),
        }
    }

    pub(crate) fn execute_simple<'a>(&'a mut self, sql: &'a str) -> BoxFuture<'a, Result<DriverResult, DatabaseError>> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "database-postgres")]
                Self::Postgres(conn) => conn.execute_simple(sql).await,
                #[cfg(feature = "database-mysql")]
                Self::MySql(conn) => conn.execute_simple(sql).await,
                #[cfg(feature = "database-sqlite")]
                Self::Sqlite(conn) => conn.execute_simple(sql).await,
                #[cfg(feature = "database-reddb")]
                Self::RedDb(conn) => conn.execute(sql, &[]).await,
            }
        })
    }

    pub(crate) async fn query_all(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> Result<Vec<DriverRow>, DatabaseError> {
        let _ = (time_precision, persistent, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn
                .query_all(sql, params, time_precision, persistent, in_transaction)
                .await
                .map(|rows| rows.into_iter().map(DriverRow::Postgres).collect()),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn
                .query_all(sql, params, time_precision, persistent)
                .await
                .map(|rows| rows.into_iter().map(DriverRow::MySql).collect()),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn
                .query_all(sql, params, time_precision, persistent)
                .await
                .map(|rows| rows.into_iter().map(DriverRow::Sqlite).collect()),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn
                .query(sql, params)
                .await
                .map(|result| result.rows.into_iter().map(DriverRow::RedDb).collect()),
        }
    }

    pub(crate) async fn query_one(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> Result<Option<DriverRow>, DatabaseError> {
        let _ = (time_precision, persistent, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn
                .query_one(sql, params, time_precision, persistent, in_transaction)
                .await
                .map(|row| row.map(DriverRow::Postgres)),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn
                .query_one(sql, params, time_precision, persistent)
                .await
                .map(|row| row.map(DriverRow::MySql)),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn
                .query_one(sql, params, time_precision, persistent)
                .await
                .map(|row| row.map(DriverRow::Sqlite)),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn
                .query(sql, params)
                .await
                .map(|result| result.rows.into_iter().next().map(DriverRow::RedDb)),
        }
    }

    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        persistent: bool,
        in_transaction: bool,
    ) -> Result<DriverResult, DatabaseError> {
        let _ = (time_precision, persistent, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => {
                conn.execute(sql, params, time_precision, persistent, in_transaction)
                    .await
            }
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.execute(sql, params, time_precision, persistent).await,
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.execute(sql, params, time_precision, persistent).await,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn.execute(sql, params).await,
        }
    }

    pub(crate) async fn returning(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        limit: usize,
        in_transaction: bool,
    ) -> Result<(Vec<DriverRow>, bool), DatabaseError> {
        let _ = (time_precision, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn
                .returning(sql, params, time_precision, limit, in_transaction)
                .await
                .map(|(rows, modified)| (rows.into_iter().map(DriverRow::Postgres).collect(), modified)),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn
                .returning(sql, params, time_precision, limit)
                .await
                .map(|(rows, modified)| (rows.into_iter().map(DriverRow::MySql).collect(), modified)),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn
                .returning(sql, params, time_precision, limit)
                .await
                .map(|(rows, modified)| (rows.into_iter().map(DriverRow::Sqlite).collect(), modified)),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn.query(sql, params).await.map(|result| {
                let modified = result.result.rows_affected > 0 || !result.rows.is_empty();
                (
                    result.rows.into_iter().take(limit).map(DriverRow::RedDb).collect(),
                    modified,
                )
            }),
        }
    }

    pub(crate) async fn query_result_sets(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        in_transaction: bool,
    ) -> Result<Vec<DriverResultSet>, DatabaseError> {
        let _ = (time_precision, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn
                .query_result_sets(sql, params, time_precision, in_transaction)
                .await
                .map(|sets| {
                    sets.into_iter()
                        .map(|(rows, res)| (rows.into_iter().map(DriverRow::Postgres).collect(), res))
                        .collect()
                }),
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.query_result_sets(sql, params, time_precision).await.map(|sets| {
                sets.into_iter()
                    .map(|(rows, res)| (rows.into_iter().map(DriverRow::MySql).collect(), res))
                    .collect()
            }),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.query_result_sets(sql, params, time_precision).await.map(|sets| {
                sets.into_iter()
                    .map(|(rows, res)| (rows.into_iter().map(DriverRow::Sqlite).collect(), res))
                    .collect()
            }),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => conn
                .query(sql, params)
                .await
                .map(|result| vec![(result.rows.into_iter().map(DriverRow::RedDb).collect(), result.result)]),
        }
    }

    pub(crate) async fn column_names(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
        time_precision: u8,
        in_transaction: bool,
    ) -> Result<Vec<String>, DatabaseError> {
        let _ = (sql, params, time_precision, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn.column_names(sql, params, time_precision, in_transaction).await,
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.column_names(sql).await,
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.column_names(sql).await,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(_) => Err(DatabaseError::Protocol(
                "RedDB does not expose prepared column metadata".into(),
            )),
        }
    }

    pub(crate) async fn query_stream<'a>(
        &'a mut self,
        sql: &'a str,
        params: &'a [Value<'static>],
        time_precision: u8,
        in_transaction: bool,
    ) -> Result<BoxStream<'a, Result<DriverRow, DatabaseError>>, DatabaseError> {
        let _ = (time_precision, in_transaction);
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(conn) => conn.query_stream(sql, params, time_precision, in_transaction).await,
            #[cfg(feature = "database-mysql")]
            Self::MySql(conn) => conn.query_stream(sql, params, time_precision).await,
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(conn) => conn.query_stream(sql, params, time_precision).await,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(conn) => {
                let rows = conn.query(sql, params).await?.rows;
                Ok(Box::pin(futures_util::stream::iter(
                    rows.into_iter().map(|row| Ok(DriverRow::RedDb(row))),
                )))
            }
        }
    }
}

//! Database connections and the query builder. The `laravel-rust` package documents them as `laravel::db`.

mod builder;
#[doc(hidden)]
pub use laravel_core::db::callbacks;
mod connection;
pub(crate) use laravel_core::db::defaults;
mod diagnostics;
mod driver;
#[doc(hidden)]
pub mod identifier;
mod json;
mod literal;
#[doc(hidden)]
pub mod migrations;
mod pools;
mod query;
mod row;
mod sanitize;
pub(crate) use laravel_core::db::routing;
pub mod schema;
#[doc(hidden)]
pub mod seeders;
mod temporal;
mod transaction;
mod value;

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use crate::Result;
use crate::config::database::{ConnectionConfig, Database as DatabaseConfig};
use crate::container::Inject;
use crate::context::Internals;

use self::diagnostics::Diagnostics;
use self::driver::DriverOptions;
use self::migrations::refresh::Refresh;
use self::pools::{Lifecycle, Mode, Pools};
use self::routing::RoutingState;

pub use laravel_core::db::{AssertSqlSafe, SqlSafeStr, SqlStr};

pub(crate) use self::builder::borrowed_exprs;
pub use self::builder::{
    Builder, Condition, Direction, Expr, InOrderOfColumn, IntoColumn, IntoCondition, IntoExpr, IntoList, IntoRows,
    IntoSelections, IntoUpdates, IntoVector, MultipleRecordsFound, Order, OrderColumn, Raw, RecordNotFound, Search,
    Selection, Source, Sql, Values, Vector, all, any, any_present, col, excluded, exists, expr, random, search, sub,
    table, union, union_all, vector,
};
/// What the framework's search crate reads from conditions, orders, and queries. `laravel`
/// doesn't export them.
pub use self::builder::{
    BuilderInternals, ColumnTest, ConditionInternals, ExprInternals, Operator, OrderInternals, Test,
};
pub(crate) use self::builder::{ColumnName, ExprKind, On, Requalify, Select, SourceKind, row_number};
pub(crate) use self::builder::{Creates, Entries, InlineColumn, Loader, Timestamps};
pub use self::callbacks::{
    AfterCommitError, TransactionObserver, TransactionOutcome, after_commit, observe_transaction,
};
pub use self::connection::Connection;
pub use self::diagnostics::{
    Binding, QueryError, QueryInfo, is_check_violation, is_foreign_key_violation, is_lost_connection,
    is_unique_violation,
};
pub use self::driver::{DatabaseError, ErrorKind, ServerError};
pub use self::json::{Json, JsonElement};
pub use self::literal::Literal;
pub use self::migrations::Migrations;
pub use self::migrations::schema_dump::SchemaDumps;
#[doc(hidden)]
pub use self::migrations::{Migration as __Migration, Step as __Step, StepFuture as __StepFuture};
pub(crate) use self::query::RowReader;
pub use self::query::{Query, QueryResult, ResultSet, TextEmbedder};
#[doc(hidden)]
pub use self::row::__decode_enum;
pub(crate) use self::row::read;
pub use self::row::{ColumnIndex, Decode, FromRow, RawColumn, Row};
#[doc(hidden)]
pub use self::seeders::{__Seeder, __seed, Seeders};
pub use self::temporal::truncate_timestamp;
pub use self::transaction::Transaction;
pub use self::value::{EncodedJson, Nullable, Value};
pub use crate::__db_values as values;
pub use laravel_rust_database_macros::{Embed, FromRow, Json, migrations, query, raw, seeder};
/// RedDB's Rust SDK for native document, KV, queue, graph and vector operations.
#[cfg(feature = "database-reddb")]
pub use reddb_client as reddb;
#[doc(hidden)]
pub use serde::Serialize as __Serialize;
#[doc(hidden)]
pub use serde::de::DeserializeOwned as __DeserializeOwned;

/// The SQL dialect a connection uses.
///
/// MySQL and MariaDB share a wire protocol, but each accepts statements the other rejects, so
/// they're separate dialects. A `mariadb://` URL or
/// [`ConnectionConfig::mariadb`](crate::config::database::ConnectionConfig::mariadb) selects MariaDB.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Driver {
    /// PostgreSQL.
    Postgres,
    /// MySQL.
    MySql,
    /// MariaDB.
    MariaDb,
    /// SQLite.
    Sqlite,
    /// Native RedDB.
    RedDb,
}

impl Driver {
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Postgres => "PostgreSQL",
            Self::MySql => "MySQL",
            Self::MariaDb => "MariaDB",
            Self::Sqlite => "SQLite",
            Self::RedDb => "RedDB",
        }
    }

    /// Whether an insert can return the row it inserted, with `returning`. MariaDB can from 10.5,
    /// and the bundled SQLite from 3.35.
    pub(crate) const fn returns_inserted_rows(self) -> bool {
        !matches!(self, Self::MySql)
    }
}

/// The database's name, such as `PostgreSQL` or `MariaDB`.
impl fmt::Display for Driver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name())
    }
}

struct Entry {
    id: u64,
    name: String,
    driver: Driver,
    config: ConnectionConfig,
    base_path: PathBuf,
    pools: Mutex<Arc<Pools>>,
    diagnostics: Arc<Diagnostics>,
    global_diagnostics: Arc<Diagnostics>,
    lifecycle: Arc<Lifecycle>,
}

impl Entry {
    /// A definition with the identity `id`, which a transaction's queries join by. Keep a registered
    /// name's identity when its definition changes, so a transaction open on it keeps its queries.
    fn new(
        id: Option<u64>,
        name: String,
        driver: Driver,
        config: ConnectionConfig,
        manager: &DatabaseManager,
        mode: Mode,
    ) -> Arc<Self> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);

        let pools = Pools::new(mode, &config);
        Arc::new(Self {
            id: id.unwrap_or_else(|| NEXT_ID.fetch_add(1, Ordering::Relaxed)),
            name,
            driver,
            config,
            base_path: manager.base_path.clone(),
            pools: Mutex::new(Arc::new(pools)),
            diagnostics: Arc::default(),
            global_diagnostics: Arc::clone(&manager.diagnostics),
            lifecycle: Arc::clone(&manager.lifecycle),
        })
    }

    fn pools(&self) -> Arc<Pools> {
        Arc::clone(&self.pools.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Where writes go: a test's own database, the writer's first URL, or the connection's source.
    fn writer_source(&self) -> crate::config::database::Source {
        use crate::config::database::{Host, Source};

        if let Some(database) = self.pools().mode().database() {
            return database.clone();
        }
        let url = self
            .config
            .write
            .iter()
            .flat_map(|write| &write.hosts)
            .find_map(|host| match host {
                Host::Url(url) => Some(url),
                Host::Address(_) => None,
            });
        match url {
            Some(url) => Source::Url(url.clone()),
            None => self.config.source.clone(),
        }
    }

    fn disconnect(&self) {
        self.connect_with(self.pools().mode().clone());
    }

    /// Replace the pools with fresh ones that connect as `mode` says, and retire the old ones.
    fn connect_with(&self, mode: Mode) -> Arc<Pools> {
        let fresh = Arc::new(Pools::new(mode, &self.config));
        let old = std::mem::replace(&mut *self.pools.lock().unwrap_or_else(PoisonError::into_inner), fresh);
        old.retire();
        old
    }

    fn routing(&self) -> Option<Arc<RoutingState>> {
        crate::context::Context::current().map(|context| context.database_routing(self.id))
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        let pools = self.pools.get_mut().unwrap_or_else(PoisonError::into_inner);
        pools.retire();
    }
}

enum Registered {
    Ready(Arc<Entry>),
    /// A connection configured with an unsupported or disabled driver, which fails only when looked up.
    Unsupported {
        id: u64,
        config: Box<ConnectionConfig>,
    },
}

impl Registered {
    fn id(&self) -> u64 {
        match self {
            Self::Ready(entry) => entry.id,
            Self::Unsupported { id, .. } => *id,
        }
    }

    fn config(&self) -> &ConnectionConfig {
        match self {
            Self::Ready(entry) => &entry.config,
            Self::Unsupported { config, .. } => config,
        }
    }
}

struct Registry {
    default: String,
    connections: BTreeMap<String, Registered>,
}

/// The application's registered connections and its default connection name.
///
/// The framework registers one manager per application, built from the database configuration.
/// Resolve it with [`manager`]. Registering and looking up connections never opens a database.
pub struct DatabaseManager {
    id: u64,
    base_path: PathBuf,
    registry: Mutex<Registry>,
    diagnostics: Arc<Diagnostics>,
    lifecycle: Arc<Lifecycle>,
    refresh: OnceLock<Refresh>,
}

impl DatabaseManager {
    /// Build a manager from the database configuration.
    ///
    /// Relative SQLite paths resolve against `base_path`. The manager doesn't parse a connection's
    /// URL or create its pools until the connection is first used.
    pub fn new(config: &DatabaseConfig, base_path: impl Into<PathBuf>) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);

        let manager = Self {
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            base_path: base_path.into(),
            diagnostics: Arc::default(),
            lifecycle: Arc::default(),
            refresh: OnceLock::new(),
            registry: Mutex::new(Registry {
                default: config.default.clone(),
                connections: BTreeMap::new(),
            }),
        };
        for (name, config) in &config.connections {
            manager.add_connection(name, config.clone());
        }

        manager
    }

    /// Register a connection under `name`, replacing any connection already registered there.
    pub fn add_connection(&self, name: impl Into<String>, config: ConnectionConfig) {
        static NEXT_UNSUPPORTED_ID: AtomicU64 = AtomicU64::new(1 << 60);

        let name = name.into();
        let mode = self.mode(&name);
        let old = {
            let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            let id = registry.connections.get(&name).map(Registered::id);
            let item = match DriverOptions::detect_driver(&config.source) {
                Some(driver) => Registered::Ready(Entry::new(id, name.clone(), driver, config, self, mode)),
                None => Registered::Unsupported {
                    id: id.unwrap_or_else(|| NEXT_UNSUPPORTED_ID.fetch_add(1, Ordering::Relaxed)),
                    config: Box::new(config),
                },
            };
            registry.connections.insert(name, item)
        };
        drop(old);
    }

    /// Set the default connection name for later lookups across the whole application.
    pub fn set_default_connection(&self, name: impl Into<String>) {
        let name = name.into();
        self.registry.lock().unwrap_or_else(PoisonError::into_inner).default = name;
    }

    /// Return the default connection name, or the name a surrounding
    /// [`using_connection`](Self::using_connection) set for this task.
    pub fn default_connection_name(&self) -> String {
        defaults::name(self.id).unwrap_or_else(|| self.configured_default_connection_name())
    }

    /// Return the application's default connection name, ignoring any surrounding
    /// [`using_connection`](Self::using_connection), as code that runs outside the scope sees it.
    pub(crate) fn configured_default_connection_name(&self) -> String {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .default
            .clone()
    }

    /// Return every registered connection name in sorted order, including connections never used.
    pub fn connection_names(&self) -> Vec<String> {
        self.registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connections
            .keys()
            .cloned()
            .collect()
    }

    /// Return a copy of a connection's configuration.
    ///
    /// # Errors
    ///
    /// Returns an error when no connection is registered under `name`.
    pub fn configuration(&self, name: &str) -> Result<ConnectionConfig> {
        let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        registry
            .connections
            .get(name)
            .map(|item| item.config().clone())
            .ok_or_else(|| crate::error::fail(format!("database connection `{name}` isn't defined")))
    }

    /// Run `future` with `name` as its default connection, leaving the application's default unchanged.
    pub async fn using_connection<F: Future>(&self, name: impl Into<String>, future: F) -> F::Output {
        defaults::using(self.id, name.into(), future).await
    }

    /// Return a handle to the default connection, without opening it.
    ///
    /// # Errors
    ///
    /// Returns an error when the default name isn't registered, or its driver's Cargo feature isn't
    /// enabled.
    #[track_caller]
    pub fn default_connection(&self) -> Result<Connection> {
        self.connection(&self.default_connection_name())
    }

    /// Return a handle to the connection registered under `name`, without opening it.
    ///
    /// # Errors
    ///
    /// Returns an error when `name` isn't registered, or its driver's Cargo feature isn't enabled.
    #[track_caller]
    pub fn connection(&self, name: &str) -> Result<Connection> {
        Ok(Connection::new(self.entry(name)?))
    }

    #[track_caller]
    fn entry(&self, name: &str) -> Result<Arc<Entry>> {
        let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
        match registry.connections.get(name) {
            Some(Registered::Ready(entry)) => Ok(Arc::clone(entry)),
            Some(Registered::Unsupported { .. }) => Err(crate::error::fail(format!(
                "database connection `{name}` uses an unsupported or disabled driver"
            ))),
            None => Err(crate::error::fail(format!(
                "database connection `{name}` isn't defined"
            ))),
        }
    }

    /// Create a connection that isn't registered under any name. Its [`name`](Connection::name) is
    /// `on-demand`.
    ///
    /// # Errors
    ///
    /// Returns an error when the configuration's driver feature isn't enabled.
    pub fn connect(&self, config: ConnectionConfig) -> Result<Connection> {
        let Some(driver) = DriverOptions::detect_driver(&config.source) else {
            return Err(crate::error::fail(
                "database connection `on-demand` uses an unsupported or disabled driver",
            ));
        };
        Ok(Connection::new(Entry::new(
            None,
            "on-demand".into(),
            driver,
            config,
            self,
            Mode::Configured,
        )))
    }

    /// How a connection named `name` connects: as configured, or as a test's.
    fn mode(&self, name: &str) -> Mode {
        self.refresh
            .get()
            .map_or(Mode::Configured, |refresh| refresh.mode(name))
    }

    /// Close the reader and writer pools of the connection registered under `name`.
    pub fn disconnect(&self, name: &str) {
        if let Ok(entry) = self.entry(name) {
            entry.disconnect();
        }
    }

    /// Give later lookups of the connection new pools with the same configuration.
    pub fn purge(&self, name: &str) {
        let mode = self.mode(name);
        let old = {
            let mut registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            registry.connections.get_mut(name).map(|item| {
                let id = item.id();
                let config = item.config().clone();
                let fresh = match DriverOptions::detect_driver(&config.source) {
                    Some(driver) => {
                        Registered::Ready(Entry::new(Some(id), name.to_owned(), driver, config, self, mode))
                    }
                    None => Registered::Unsupported {
                        id,
                        config: Box::new(config),
                    },
                };
                std::mem::replace(item, fresh)
            })
        };
        drop(old);
    }

    /// Unregister a connection, so later lookups of `name` fail.
    pub fn remove_connection(&self, name: &str) {
        let old = self
            .registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connections
            .remove(name);
        drop(old);
    }

    /// Close every pool this manager opened, permanently, and return a future that resolves once
    /// every connection checked out of them is returned.
    pub fn shutdown(&self) -> impl Future<Output = ()> + Send + use<> {
        self.lifecycle.shutdown()
    }
}

impl fmt::Debug for DatabaseManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (default, names) = {
            let registry = self.registry.lock().unwrap_or_else(PoisonError::into_inner);
            (
                registry.default.clone(),
                registry.connections.keys().cloned().collect::<Vec<_>>(),
            )
        };
        f.debug_struct("DatabaseManager")
            .field("default", &default)
            .field("connections", &names)
            .finish()
    }
}

/// Return the current application's [`DatabaseManager`].
///
/// # Panics
///
/// Panics outside an application context, or when the application has no database manager.
#[track_caller]
#[must_use]
pub fn manager() -> Inject<DatabaseManager> {
    crate::container::built("laravel::db::manager()")
}

/// Return a handle to the default connection, without opening it. Inside
/// [`using_connection`], this is the connection that call names.
///
/// # Errors
///
/// Returns an error when the default name isn't registered, or its driver's Cargo feature isn't
/// enabled.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn default_connection() -> Result<Connection> {
    manager().default_connection()
}

/// An empty query on the default connection, for `db::query!` without a connection.
#[doc(hidden)]
#[track_caller]
pub fn __query_default_connection() -> Query<'static> {
    match default_connection() {
        Ok(connection) => connection.query(""),
        Err(error) => Query::failed(error),
    }
}

/// Return a handle to the connection registered under `name`, without opening it.
///
/// # Errors
///
/// Returns an error when `name` isn't registered, or its driver's Cargo feature isn't enabled.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn connection(name: &str) -> Result<Connection> {
    manager().connection(name)
}

/// Return whether queries on the default connection join a transaction open in the current task.
/// Inside [`using_connection`], this checks the connection that call names. For another
/// connection, call [`Connection::in_transaction`].
///
/// # Errors
///
/// Returns an error when the default connection can't be resolved.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn in_transaction() -> Result<bool> {
    Ok(default_connection()?.in_transaction())
}

/// Begin a transaction on the default connection's writer, which you commit or roll back yourself.
///
/// # Errors
///
/// Returns an error when the default connection can't be resolved, a writer connection can't be
/// acquired, or the database can't begin the transaction.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn begin() -> impl Future<Output = Result<Transaction<'static>>> {
    let connection = default_connection();
    async move { connection?.begin().await }
}

/// Run `callback` in a transaction on the default connection, returning the callback's value.
///
/// # Errors
///
/// Returns the callback's error after rolling back.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn transaction<T, F>(callback: F) -> impl Future<Output = Result<T>>
where
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T>,
{
    let connection = default_connection();
    async move { connection?.transaction(callback).await }
}

/// Run `callback` in a transaction on the default connection, and run it again from the start
/// when the database cancels the transaction for a deadlock or serialization failure.
///
/// # Errors
///
/// Returns an error when `attempts` is 0, the default connection can't be resolved, an error
/// doesn't retry, or the last attempt fails.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn transaction_with_attempts<T, F>(attempts: u32, callback: F) -> impl Future<Output = Result<T>>
where
    F: AsyncFnOnce(&mut Transaction<'_>) -> Result<T> + Clone,
{
    let connection = default_connection();
    async move { connection?.transaction_with_attempts(attempts, callback).await }
}

/// Call `callback` after each successful query on every connection, including the begins, commits,
/// rollbacks, and savepoints of transactions.
///
/// # Panics
///
/// Panics outside an application context.
#[track_caller]
pub fn listen(callback: impl Fn(&QueryInfo) + Send + Sync + 'static) {
    manager().listen(callback);
}

/// Run `future` with `name` as its default connection.
///
/// # Panics
///
/// Panics outside an application context.
pub async fn using_connection<F: Future>(name: impl Into<String>, future: F) -> F::Output {
    manager().using_connection(name, future).await
}

/// Run pending migrations on the default connection and return how many ran.
///
/// If no migration has run yet, Laravel loads the connection's schema dump first. Migrations
/// already in the dump don't count toward the total. Use [`using_connection`] to migrate a
/// named connection.
///
/// ```no_run
/// # async fn start(app: laravel::Application) -> laravel::Result<()> {
/// app.scope(laravel::db::migrate).await?;
/// app.serve("0.0.0.0:8000").await?;
/// # Ok(()) }
/// ```
///
/// Unlike the `migrate` command, this function never prompts for confirmation or creates a
/// missing PostgreSQL or MySQL database. Only one process should run migrations at a time.
///
/// # Errors
///
/// Returns an error if Laravel can't resolve the connection, load the dump, or run a migration.
///
/// # Panics
///
/// Panics outside an application context.
pub async fn migrate() -> Result<usize> {
    let migrations = crate::container::built::<Migrations>("laravel::db::migrate()");
    let connection = default_connection()?;
    let dumps = crate::resolve::<SchemaDumps>().await?;
    let dump = dumps.for_connection(connection.name(), &connection.base_path())?;

    migrations.apply(connection, dump.as_ref()).await
}

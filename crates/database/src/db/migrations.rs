//! Migrations, which change the database schema in order and record each change in a `migrations`
//! table.
//!
//! As an application grows, its tables change, and every machine that runs the application needs
//! the same changes in the same order. A migration is a Rust file with a `migrate` function, and
//! the `migrate` command runs the migrations that haven't run yet. Migrations only run forward, so
//! to undo a change, add a new migration. The
//! [migrations guide](https://github.com/laravel/rust-framework/blob/0.x/docs/migrations.md)
//! explains how to write and run them.
//!
//! [`migrations!`](crate::db::migrations!) compiles a directory of migrations into the binary.
//! Each file in the directory looks like this one:
//!
//! ```ignore
//! // database/migrations/2026_10_27_143000_create_posts_table.rs
//! use laravel::db::Transaction;
//!
//! pub async fn migrate(tx: &mut Transaction<'_>) -> laravel::Result<()> {
//!     tx.schema()
//!         .create("posts", |table| {
//!             table.id();
//!             table.string("title");
//!             table.timestamps();
//!         })
//!         .await
//! }
//! ```

#[doc(hidden)]
pub mod database;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
mod missing_database;
#[doc(hidden)]
pub mod refresh;
#[doc(hidden)]
pub mod schema_dump;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use self::missing_database::MissingDatabase;
use super::{Connection, Transaction};
use crate::Result;
use crate::error::ErrorInternals as _;

/// The migrations that an application runs, in name order.
///
/// If two migrations have the same name, the application fails to start. Each `migrate` run
/// records its migrations under one batch number, which is one higher than the previous run's.
///
/// `migrate:fresh` drops every table and view, whatever created them, regardless of foreign keys.
/// On PostgreSQL, it drops them in every schema on the search path, along with the functions,
/// procedures, types such as enums, domains, and sequences there. It leaves extensions and the
/// objects they own alone.
///
/// If a PostgreSQL or MySQL database doesn't exist, `migrate` and `migrate:fresh` offer to create
/// it. With `--force`, they create it without asking. With `--no-interaction` and without
/// `--force`, they don't create the database and fail.
///
/// Build a set with [`migrations!`](crate::db::migrations!), then register it with
/// [`ApplicationBuilder::with_migrations`](crate::foundation::ApplicationBuilder::with_migrations),
/// or from a package with [`Registrar::migrations`](crate::container::Registrar::migrations).
#[derive(Clone, Debug, Default)]
pub struct Migrations {
    migrations: Vec<Migration>,
    /// One number for each `migrations!` call, new each time its crate compiles.
    builds: Vec<u64>,
    /// Whether a `migrations!` call was compiled into its crate's own unit tests. Cargo compiles
    /// that crate twice for `cargo test`, with different builds, so those tests get their own test
    /// databases.
    pub(in crate::db) unit_tests: bool,
}

impl Migrations {
    /// Load the initial schema, if any, then run the remaining migrations.
    pub(super) async fn apply(&self, connection: Connection, dump: Option<&schema_dump::SchemaFile>) -> Result<usize> {
        let migrator = Migrator {
            connection,
            migrations: self,
        };
        if let Some(dump) = dump
            && !migrator.has_run().await?
        {
            migrator.load_schema(dump).await?;
        }

        migrator.migrate(|_| {}).await
    }

    /// Add the migrations of another set, such as a package's migrations.
    ///
    /// ```
    /// use laravel::db::Migrations;
    ///
    /// let mut migrations = Migrations::default();
    /// migrations.add(Migrations::default());
    /// ```
    pub fn add(&mut self, migrations: Self) -> &mut Self {
        self.migrations.extend(migrations.migrations);
        self.builds.extend(migrations.builds);
        self.unit_tests |= migrations.unit_tests;
        self
    }

    #[doc(hidden)]
    #[must_use]
    pub fn __new(build: u64, unit_tests: bool, migrations: Vec<Migration>) -> Self {
        Self {
            migrations,
            builds: vec![build],
            unit_tests,
        }
    }

    #[doc(hidden)]
    pub fn validate(&self) -> Result<(), String> {
        let mut names = BTreeSet::new();
        let duplicates: BTreeSet<_> = self
            .migrations
            .iter()
            .filter(|migration| !names.insert(migration.name))
            .map(|migration| format!("`{}`", migration.name))
            .collect();
        if duplicates.is_empty() {
            Ok(())
        } else {
            let duplicates: Vec<_> = duplicates.into_iter().collect();
            Err(format!(
                "migrations are registered more than once: {}",
                duplicates.join(", ")
            ))
        }
    }
}

/// Framework-only operations on [`Migrations`], unexported by `laravel`.
pub trait MigrationsInternals {
    fn by_name(&self) -> BTreeMap<&'static str, &Migration>;
}

impl MigrationsInternals for Migrations {
    fn by_name(&self) -> BTreeMap<&'static str, &Migration> {
        self.migrations
            .iter()
            .map(|migration| (migration.name, migration))
            .collect()
    }
}

/// One migration, created by [`migrations!`](crate::db::migrations!).
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub struct Migration {
    name: &'static str,
    step: Step,
}

impl Migration {
    #[doc(hidden)]
    #[must_use]
    pub const fn __new(name: &'static str, step: Step) -> Self {
        Self { name, step }
    }
}

#[doc(hidden)]
pub type StepFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// How a migration's `migrate` function runs, which its parameter type decides.
#[doc(hidden)]
#[derive(Clone, Copy, Debug)]
pub enum Step {
    /// A `migrate` function that takes `&mut Transaction<'_>` runs in a transaction, which
    /// also writes the `migrations` row.
    Transaction(for<'a, 'b> fn(&'a mut Transaction<'b>) -> StepFuture<'a>),
    /// A `migrate` function that takes `&Connection` runs without a transaction. The migrator
    /// writes the `migrations` row after the function succeeds.
    Connection(for<'a> fn(&'a Connection) -> StepFuture<'a>),
}

/// A row of the `migrations` table.
#[derive(Debug)]
pub struct Ran {
    pub name: String,
    pub batch: i64,
}

/// Runs migrations on one connection and records them in its `migrations` table.
pub struct Migrator<'m> {
    pub connection: Connection,
    pub migrations: &'m Migrations,
}

impl<'m> std::fmt::Debug for Migrator<'m> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Migrator").finish_non_exhaustive()
    }
}

impl<'m> Migrator<'m> {
    async fn create_table(&self) -> Result<()> {
        if self.table_exists().await? {
            return Ok(());
        }

        let reddb = self.connection.driver() == crate::db::Driver::RedDb;
        self.connection
            .schema()
            .create("migrations", |table| {
                if reddb {
                    table.string("migration").primary();
                } else {
                    table.increments("id");
                    table.string("migration");
                }
                table.integer("batch");
            })
            .await
    }

    async fn table_exists(&self) -> Result<bool> {
        self.connection.schema().has_table("migrations").await
    }

    /// Return the connection's database if it doesn't exist yet, as on a new machine.
    #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
    pub async fn missing_database(&self) -> Result<Option<MissingDatabase>> {
        let Err(error) = self.table_exists().await else {
            return Ok(None);
        };
        match MissingDatabase::from_error(&self.connection, &error)? {
            Some(missing) => Ok(Some(missing)),
            None => Err(error),
        }
    }

    /// Whether any migration has run, which a new database's `migrations` table doesn't record yet.
    pub async fn has_run(&self) -> Result<bool> {
        Ok(!self.ran().await?.is_empty())
    }

    /// Load a schema dump, which creates the `migrations` table and records the migrations it
    /// squashed, so drop the table first.
    pub async fn load_schema(&self, dump: &schema_dump::SchemaFile) -> Result<()> {
        if self.table_exists().await? {
            self.connection.schema().drop("migrations").await?;
        }
        schema_dump::load(&self.connection, dump).await.map_err(|error| {
            let path = dump.display_path(&self.connection.base_path());
            error.for_boot(format!("loading the schema dump `{path}` failed"))
        })
    }

    /// Run the pending migrations in one new batch, and return how many migrations ran. Before
    /// each migration runs, `migrate` calls `starting` with its name.
    pub async fn migrate(&self, mut starting: impl FnMut(&str)) -> Result<usize> {
        self.create_table().await?;
        let ran = self.ran().await?;
        let pending = self.pending(&ran);
        let batch = ran.iter().map(|ran| ran.batch).max().unwrap_or(0) + 1;
        for migration in &pending {
            starting(migration.name);
            self.run(migration, batch).await?;
        }
        Ok(pending.len())
    }

    /// Return the recorded migrations, oldest first. If there is no `migrations` table, no
    /// migration has run.
    pub async fn ran(&self) -> Result<Vec<Ran>> {
        if !self.table_exists().await? {
            return Ok(Vec::new());
        }

        let rows = self
            .connection
            .query("SELECT migration, batch FROM migrations ORDER BY batch, migration")
            .use_write_connection()
            .select()
            .await?;
        rows.iter()
            .map(|row| {
                Ok(Ran {
                    name: row.try_get("migration")?,
                    batch: row.try_get("batch")?,
                })
            })
            .collect()
    }

    /// The registered migrations that haven't run, in name order.
    fn pending(&self, ran: &[Ran]) -> Vec<&'m Migration> {
        let ran: BTreeSet<_> = ran.iter().map(|ran| ran.name.as_str()).collect();
        self.migrations
            .by_name()
            .into_values()
            .filter(|migration| !ran.contains(migration.name))
            .collect()
    }

    /// Run a migration, then record it in `batch`. In a transaction step, both commit together.
    async fn run(&self, migration: &Migration, batch: i64) -> Result<()> {
        let name = migration.name;
        let run = async {
            match migration.step {
                Step::Transaction(step) => {
                    super::schema::transaction(&self.connection, async |tx| {
                        step(tx).await?;
                        record(tx, name, batch).await
                    })
                    .await
                }
                Step::Connection(step) => {
                    step(&self.connection).await?;
                    self.connection
                        .transaction(async |tx| record(tx, name, batch).await)
                        .await
                }
            }
        };
        run.await
            .map_err(|error| error.for_boot(format!("migration `{name}` failed")))
    }
}

async fn record(tx: &mut Transaction<'_>, name: &str, batch: i64) -> Result<()> {
    crate::db::query!(tx, "INSERT INTO migrations (migration, batch) VALUES ({name}, {batch})")
        .insert()
        .await?;
    Ok(())
}

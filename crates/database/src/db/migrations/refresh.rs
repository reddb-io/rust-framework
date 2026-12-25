//! Refreshes the database for tests that use [`ApplicationBuilder::refresh_database`].
//!
//! Each test borrows a database of its own, called a slot, for as long as it runs. Slots are
//! numbered copies of the configured database, such as `laravel_test_1`. A file lock marks the
//! slots in use, so tests on other threads and in other processes take other slots. Each
//! connection runs in a transaction that begins when it connects and never commits, so the slot is
//! unchanged when the test gives it back. The pools share the slot, so the test gives it back once
//! the last of them has closed its connections.
//!
//! A slot holds one row: the fingerprint of the build that built it. Each `migrations!` call writes
//! a number that's new each time its crate compiles, so any change to the application's code, a
//! migration included, changes the fingerprint. The fingerprint also hashes the schema dump, so a
//! new dump changes it too, even from a crate that didn't recompile. A test deletes the row inside
//! its transaction. When the delete finds no row, the application has recompiled, or something
//! committed a previous test's transaction, such as DDL on MySQL, and the test rebuilds the slot.
//!
//! Booting the application prepares the slot. After that, only the connection's pools, which
//! [`Mode::Test`] builds, know that a test is running. Queries and transactions don't.
//!
//! [`ApplicationBuilder::refresh_database`]: crate::foundation::ApplicationBuilder::refresh_database

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions, TryLockError};
use std::sync::{Arc, Mutex, PoisonError};

use super::Migrations;
use super::database::drop_all;
use super::schema_dump::{SchemaDumps, SchemaFile};
use crate::Result;
#[cfg(feature = "database-mysql")]
use crate::config::database::MySqlOptions;
#[cfg(feature = "database-postgres")]
use crate::config::database::PostgresOptions;
use crate::config::database::Source;
#[cfg(feature = "database-sqlite")]
use crate::config::database::SqliteOptions;
use crate::db::driver::{DatabaseError, DriverOptions};
use crate::db::pools::Mode;
use crate::db::seeders::{self, __Seeder};
use crate::db::{Connection, DatabaseManager, Entry};

/// Registered by [`ApplicationBuilder::refresh_database`], so the database provider refreshes the
/// database when the application boots.
///
/// [`ApplicationBuilder::refresh_database`]: crate::foundation::ApplicationBuilder::refresh_database
#[derive(Debug)]
pub struct RefreshDatabase;

/// The connection a test refreshes, and the slot it borrowed. An in-memory database has no slot.
pub(in crate::db) struct Refresh {
    connection: String,
    slot: Option<Arc<Slot>>,
    /// The seeders that have seeded the test's database: the slot's `seed_once` seeders, and the
    /// ones the test ran.
    seeded: Mutex<BTreeSet<String>>,
}

impl DatabaseManager {
    /// The seeders that have seeded the test's database, or `None` outside a test that refreshes
    /// the database.
    pub(crate) fn seeded(&self) -> Option<BTreeSet<String>> {
        let refresh = self.refresh.get()?;
        Some(refresh.seeded.lock().unwrap_or_else(PoisonError::into_inner).clone())
    }

    /// Record seeders that seeded the test's database, so later seeding in the test skips them.
    pub(crate) fn add_seeded(&self, seeders: BTreeSet<String>) {
        if let Some(refresh) = self.refresh.get() {
            refresh
                .seeded
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(seeders);
        }
    }
}

impl Refresh {
    /// How the connection named `name` connects. Every connection runs in the test's transaction,
    /// except an in-memory database, which each pool has its own of, so the test's queries and the
    /// ones outside its transaction must share one connection.
    pub(in crate::db) fn mode(&self, name: &str) -> Mode {
        if name != self.connection {
            return Mode::Test {
                slot: None,
                pinned: true,
            };
        }
        Mode::Test {
            slot: self.slot.clone(),
            pinned: self.slot.is_some(),
        }
    }
}

/// Refresh the default connection's database for a test: borrow a slot, switch every connection
/// to the test's pools, and claim the slot, rebuilding it first when it needs that. A rebuild
/// loads the connection's schema dump, if it has one, then runs the pending migrations. With a
/// `seed_once` seeder, the slots are the seeder's own, and a rebuild seeds them.
pub async fn refresh(
    manager: &DatabaseManager,
    migrations: &Migrations,
    dumps: &SchemaDumps,
    seed: Option<&__Seeder>,
) -> Result<()> {
    let name = manager.default_connection_name();
    let entry = manager.entry(&name)?;
    let target = Build {
        migrations,
        dump: dumps.for_connection(&name, &entry.base_path)?,
    };
    let slot = Slot::lease(&entry, migrations.unit_tests, seed.map(|seed| seed.name))?.map(Arc::new);
    let refresh = manager.refresh.get_or_init(|| Refresh {
        connection: name,
        slot,
        seeded: Mutex::default(),
    });
    let entries: Vec<_> = {
        let registry = manager.registry.lock().unwrap_or_else(PoisonError::into_inner);
        registry
            .connections
            .values()
            .filter_map(|item| match item {
                crate::db::Registered::Ready(entry) => Some(Arc::clone(entry)),
                crate::db::Registered::Unsupported { .. } => None,
            })
            .collect()
    };
    for entry in entries {
        entry.connect_with(refresh.mode(&entry.name));
    }

    let connection = Connection::new(Arc::clone(&entry));
    let Some(slot) = &refresh.slot else {
        migrations.apply(connection, target.dump.as_ref()).await?;
        manager.add_seeded(run_seed(seed).await?);
        return Ok(());
    };
    let fingerprint = fingerprint(&target);
    if let Some(seeded) = claim(&connection, &fingerprint).await? {
        manager.add_seeded(seeded);
        return Ok(());
    }

    // Rebuild outside the test's transaction, once the claim's has rolled back...
    let unpinned = Mode::Test {
        slot: Some(Arc::clone(slot)),
        pinned: false,
    };
    entry.connect_with(unpinned).close().await;
    let rebuilt = Box::pin(rebuild(manager, &connection, &target, &fingerprint, seed)).await;
    entry.connect_with(refresh.mode(&entry.name)).close().await;
    rebuilt?;

    if let Some(seeded) = claim(&connection, &fingerprint).await? {
        manager.add_seeded(seeded);
        return Ok(());
    }
    Err(crate::error::fail(format!(
        "database connection `{}` couldn't claim its rebuilt test database",
        entry.name
    )))
}

/// What builds a test's database: the schema dump, if any, then the migrations.
struct Build<'a> {
    migrations: &'a Migrations,
    dump: Option<SchemaFile>,
}

/// A hash of the builds of the crates that registered migrations, which changes whenever one of
/// them recompiles, and of the schema dump. It leaves out the `seed_once` seeder, whose slots are
/// its own.
fn fingerprint(build: &Build<'_>) -> String {
    let mut builds = build.migrations.builds.clone();
    builds.sort_unstable();
    let dump = build.dump.as_ref().map_or(&[][..], SchemaFile::contents);
    format!(
        "{:016x}",
        fnv1a(
            builds
                .into_iter()
                .flat_map(u64::to_le_bytes)
                .chain(dump.iter().copied())
        )
    )
}

/// Run the `seed_once` seeder, if there is one, and return the seeders that ran.
async fn run_seed(seed: Option<&__Seeder>) -> Result<BTreeSet<String>> {
    match seed {
        Some(seed) => seeders::run((seed.run)(), BTreeSet::new(), None).await,
        None => Ok(BTreeSet::new()),
    }
}

/// The 64-bit FNV-1a hash.
fn fnv1a(bytes: impl IntoIterator<Item = u8>) -> u64 {
    bytes.into_iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Claim the slot in the test's transaction: read which seeders seeded it, then delete its
/// fingerprint row. Returns `None` without a matching row, or when the database reports that it or
/// the table doesn't exist, so the slot needs rebuilding. Errors reaching the server, such as a
/// timeout, are the test's to report.
async fn claim(connection: &Connection, fingerprint: &str) -> Result<Option<BTreeSet<String>>> {
    let seeded = crate::db::query!(
        connection,
        "SELECT seeded FROM refreshed_database WHERE fingerprint = {fingerprint}"
    )
    .scalar::<String>()
    .await;
    let seeded = match seeded {
        Ok(Some(seeded)) => seeded,
        Ok(None) => return Ok(None),
        Err(error)
            if error
                .downcast_ref::<DatabaseError>()
                .is_some_and(|error| error.as_server_error().is_some()) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let deleted = crate::db::query!(
        connection,
        "DELETE FROM refreshed_database WHERE fingerprint = {fingerprint}"
    )
    .delete()
    .await?;

    Ok((deleted == 1).then(|| {
        seeded
            .split(',')
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .collect()
    }))
}

/// Rebuild the slot's database from the schema dump and the migrations, creating it if it doesn't
/// exist.
#[cfg_attr(
    not(any(feature = "database-postgres", feature = "database-mysql")),
    expect(unused_variables, reason = "only PostgreSQL and MySQL create a missing database")
)]
async fn rebuild(
    manager: &DatabaseManager,
    connection: &Connection,
    build: &Build<'_>,
    fingerprint: &str,
    seed: Option<&__Seeder>,
) -> Result<()> {
    #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
    {
        let migrator = super::Migrator {
            connection: connection.clone(),
            migrations: build.migrations,
        };
        if let Some(missing) = migrator.missing_database().await? {
            missing.create(manager).await?;
        }
    }
    drop_all(connection).await?;
    build.migrations.apply(connection.clone(), build.dump.as_ref()).await?;
    let seeded = Vec::from_iter(run_seed(seed).await?).join(",");
    connection
        .query("CREATE TABLE refreshed_database (fingerprint VARCHAR(16) NOT NULL, seeded TEXT NOT NULL)")
        .statement()
        .await?;
    crate::db::query!(
        connection,
        "INSERT INTO refreshed_database (fingerprint, seeded) VALUES ({fingerprint}, {seeded})"
    )
    .insert()
    .await?;
    Ok(())
}

/// A database that one test uses at a time, held by a lock on a file in the temporary directory.
pub(in crate::db) struct Slot {
    pub(in crate::db) source: Source,
    lock: File,
}

impl Drop for Slot {
    fn drop(&mut self) {
        // Explicit `LOCK_UN` releases the `flock` even while a sibling thread's `fork()` holds a...
        // duplicate descriptor before `execve()`...
        let _ = self.lock.unlock();
    }
}

impl Slot {
    /// Take the lowest-numbered slot no other test holds, which may be one that doesn't exist yet.
    /// A crate's unit tests, and each `seed_once` seeder, have slots of their own, so tests built or
    /// seeded differently don't rebuild each other's. An in-memory database needs none.
    fn lease(entry: &Entry, unit_tests: bool, seed: Option<&str>) -> Result<Option<Self>> {
        if is_in_memory(entry) {
            return Ok(None);
        }
        let database = Database::of(entry)?;
        let directory = std::env::temp_dir().join("laravel-rust-test-databases");
        std::fs::create_dir_all(&directory)?;
        let prefix = database.slot_prefix(unit_tests, seed);

        for number in 1.. {
            let suffix = format!("{prefix}{number}");
            let path = directory.join(format!("{}-{suffix}.lock", database.key()));
            let file = OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)?;
            match file.try_lock() {
                Ok(()) => {
                    return Ok(Some(Self {
                        source: database.slot(&suffix),
                        lock: file,
                    }));
                }
                Err(TryLockError::WouldBlock) => {}
                Err(TryLockError::Error(error)) => return Err(error.into()),
            }
        }
        unreachable!("some slot is always free")
    }
}

/// The database a connection's slots are numbered copies of.
enum Database {
    #[cfg(feature = "database-postgres")]
    Postgres(PostgresOptions, String),
    #[cfg(feature = "database-mysql")]
    MySql(MySqlOptions, bool, String),
    #[cfg(feature = "database-sqlite")]
    Sqlite(SqliteOptions, std::path::PathBuf),
    #[cfg(feature = "database-reddb")]
    RedDb(std::path::PathBuf),
}

impl Database {
    /// The connection's source, not its writer: a write endpoint, such as `DB_WRITE_URL`, doesn't
    /// move tests to another server.
    fn of(entry: &Entry) -> Result<Self> {
        let source = &entry.config.source;
        #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
        let unnamed = || {
            crate::error::fail(format!(
                "database connection `{}` doesn't name a database to test with",
                entry.name
            ))
        };
        match DriverOptions::resolve(source, &entry.base_path, None)? {
            #[cfg(feature = "database-reddb")]
            DriverOptions::RedDb(options) => {
                options
                    .file_path()
                    .map(|path| Self::RedDb(path.to_owned()))
                    .ok_or_else(|| {
                        crate::error::fail("RedDB test databases require a local memory, temporary, or file URL")
                    })
            }
            #[cfg(feature = "database-postgres")]
            DriverOptions::Postgres(options) => {
                let name = options.database.clone().ok_or_else(unnamed)?;
                Ok(Self::Postgres(options, name))
            }
            #[cfg(feature = "database-mysql")]
            DriverOptions::MySql { options, mariadb } => {
                let name = options.database.clone().ok_or_else(unnamed)?;
                Ok(Self::MySql(options, mariadb, name))
            }
            #[cfg(feature = "database-sqlite")]
            DriverOptions::Sqlite(options) => {
                let path = options.filename.clone();
                Ok(Self::Sqlite(options, path))
            }
        }
    }

    /// The name of the slots' lock files, unique to the driver and the database's name or path.
    fn key(&self) -> String {
        let identity: String = match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(_, name) => format!("postgres:{name}"),
            #[cfg(feature = "database-mysql")]
            Self::MySql(_, _, name) => format!("mysql:{name}"),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_, path) => format!("sqlite:{}", path.display()),
            #[cfg(feature = "database-reddb")]
            Self::RedDb(path) => format!("reddb:{}", path.display()),
        };
        format!("{:016x}", fnv1a(identity.bytes()))
    }

    /// The part of a slot's name between the database's name and the slot's number, such as
    /// `unit_roles_`. When the name could pass PostgreSQL's 63-byte limit for identifiers, which
    /// would truncate every slot to one name, the part ends at the limit with a hash of all of it.
    fn slot_prefix(&self, unit_tests: bool, seed: Option<&str>) -> String {
        let unit = if unit_tests { "unit_" } else { "" };
        let prefix = match seed {
            Some(seed) => format!("{unit}{seed}_"),
            None => unit.to_owned(),
        };
        let name: Option<usize> = match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(_, name) => Some(name.len()),
            #[cfg(feature = "database-mysql")]
            Self::MySql(_, _, name) => Some(name.len()),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(..) => None,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(..) => None,
        };
        let Some(room) = name.map(|name| 63_usize.saturating_sub(name + 1 + 4)) else {
            return prefix;
        };
        if prefix.len() <= room {
            return prefix;
        }
        let hash = format!("{:016x}_", fnv1a(prefix.bytes()));
        let mut kept = room.saturating_sub(hash.len());
        while !prefix.is_char_boundary(kept) {
            kept -= 1;
        }
        format!("{}{hash}", &prefix[..kept])
    }

    /// The slot named by `suffix`, such as `1`: `laravel_test_1` for `laravel_test`, or
    /// `database_1.sqlite` for `database.sqlite`.
    fn slot(&self, suffix: &str) -> Source {
        match self {
            #[cfg(feature = "database-reddb")]
            Self::RedDb(path) => {
                let stem = path.file_stem().unwrap_or_default().to_string_lossy();
                let file = path.with_file_name(format!("{stem}_{suffix}.rdb"));
                Source::Url(format!("file://{}", file.display()))
            }
            #[cfg(feature = "database-postgres")]
            Self::Postgres(options, name) => Source::Postgres(options.clone().database(format!("{name}_{suffix}"))),
            #[cfg(feature = "database-mysql")]
            Self::MySql(options, mariadb, name) => {
                let opts = options.clone().database(format!("{name}_{suffix}"));
                if *mariadb {
                    Source::MariaDb(opts)
                } else {
                    Source::MySql(opts)
                }
            }
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(options, path) => {
                let stem = path.file_stem().unwrap_or_default().to_string_lossy();
                let file = match path.extension() {
                    Some(extension) => format!("{stem}_{suffix}.{}", extension.to_string_lossy()),
                    None => format!("{stem}_{suffix}"),
                };
                Source::Sqlite(
                    options
                        .clone()
                        .filename(path.with_file_name(file))
                        .create_if_missing(true),
                )
            }
        }
    }
}

/// Whether the connection is to an in-memory SQLite database, which each pool has its own of.
fn is_in_memory(entry: &Entry) -> bool {
    #[cfg(feature = "database-reddb")]
    if let Ok(DriverOptions::RedDb(options)) = DriverOptions::resolve(&entry.config.source, &entry.base_path, None) {
        return options.is_ephemeral();
    }

    #[cfg(feature = "database-sqlite")]
    if let Ok(DriverOptions::Sqlite(options)) = DriverOptions::resolve(&entry.config.source, &entry.base_path, None) {
        return options.in_memory || options.filename == std::path::Path::new(":memory:");
    }
    let _ = entry;
    false
}

#[cfg(all(test, unix, feature = "database-sqlite"))]
mod tests {
    use std::process::{Command, Stdio};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;
    use crate::config::database::{ConnectionConfig, Database as DatabaseConfig};

    #[test]
    fn releasing_a_slot_unlocks_it_while_another_thread_spawns_subprocesses() -> Result<()> {
        let path = std::env::temp_dir().join(format!("laravel-slot-unlock-{}.sqlite", std::process::id()));
        let mut config = DatabaseConfig {
            default: "primary".into(),
            ..DatabaseConfig::default()
        };
        config.add_connection("primary", ConnectionConfig::new(format!("sqlite://{}", path.display())));
        let manager = DatabaseManager::new(&config, std::env::temp_dir());
        let entry = manager.entry("primary")?;
        let expected = path.with_file_name(format!("laravel-slot-unlock-{}_unit_1.sqlite", std::process::id()));

        let stop = Arc::new(AtomicBool::new(false));
        let stop_spawner = Arc::clone(&stop);
        let spawner = std::thread::spawn(move || {
            while !stop_spawner.load(Ordering::Relaxed) {
                let mut child = Command::new("true")
                    .env("LARAVEL_SLOT_TEST", "1")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                    .expect("`true` should spawn");
                let _ = child.wait();
            }
        });

        let mut outcome = Ok(());
        for iteration in 0..5_000 {
            let slot = Slot::lease(&entry, true, None)?.expect("file-backed SQLite uses a slot");
            let Source::Sqlite(options) = &slot.source else {
                unreachable!("SQLite slot produces a SQLite source");
            };
            if options.filename != expected {
                outcome = Err(format!(
                    "iteration {iteration} leased {} instead of {}",
                    options.filename.display(),
                    expected.display()
                ));
                break;
            }
        }

        stop.store(true, Ordering::Relaxed);
        spawner.join().expect("spawner thread should finish");

        let lock_dir = std::env::temp_dir().join("laravel-rust-test-databases");
        let key = Database::of(&entry)?.key();
        let _ = std::fs::remove_file(lock_dir.join(format!("{key}-unit_1.lock")));
        let _ = std::fs::remove_file(lock_dir.join(format!("{key}-unit_2.lock")));

        if let Err(message) = outcome {
            panic!("{message}");
        }
        Ok(())
    }
}

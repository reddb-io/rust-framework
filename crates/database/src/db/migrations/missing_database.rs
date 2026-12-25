//! Creates a PostgreSQL or MySQL database that doesn't exist yet, for `migrate` and
//! `migrate:fresh`.

use std::path::Path;

use crate::config::database::{ConnectionConfig, Host, Source};
use crate::db::driver::{DatabaseError, DriverOptions};
use crate::db::{AssertSqlSafe, Connection, DatabaseManager, Driver};
use crate::{Error, Result};

/// A PostgreSQL or MySQL database that a connection names but that doesn't exist, with what
/// [`create`](Self::create) needs to create it.
#[derive(Debug)]
pub struct MissingDatabase {
    /// The database's name.
    pub name: String,
    driver: Driver,
    /// The same server and credentials, connecting to a database that always exists.
    server: ConnectionConfig,
}

impl MissingDatabase {
    /// The connection's database, when `error` says it doesn't exist. Other errors return `None`.
    pub(super) fn from_error(connection: &Connection, error: &Error) -> Result<Option<Self>> {
        let missing = error
            .downcast_ref::<DatabaseError>()
            .is_some_and(|err| err.is_missing_database(connection.driver()));
        if !missing {
            return Ok(None);
        }

        let source = connection.writer_source();
        let mut server = connection.configuration().clone();
        if let Some(write) = server.write.as_mut() {
            write.hosts.retain(|host| matches!(host, Host::Address(_)));
        }
        server.read = None;
        server.init_sql.clear();
        server.max_connections = 1;

        let resolved = DriverOptions::resolve(&source, Path::new(""), None)?;
        let (name, source) = match resolved {
            #[cfg(feature = "database-reddb")]
            DriverOptions::RedDb(_) => return Ok(None),
            #[cfg(feature = "database-postgres")]
            DriverOptions::Postgres(options) => {
                let name = database_name(options.database.as_deref())?;
                (name, Source::Postgres(options.database("postgres")))
            }
            #[cfg(feature = "database-mysql")]
            DriverOptions::MySql { options, mariadb } => {
                let name = database_name(options.database.as_deref())?;
                let opts = options.database("information_schema");
                let source = if mariadb {
                    Source::MariaDb(opts)
                } else {
                    Source::MySql(opts)
                };
                (name, source)
            }
            #[cfg(feature = "database-sqlite")]
            DriverOptions::Sqlite(_) => unreachable!("only PostgreSQL and MySQL report a missing database"),
        };
        server.source = source;

        Ok(Some(Self {
            name,
            driver: connection.driver(),
            server,
        }))
    }

    /// Create the database on its server.
    pub async fn create(self, manager: &DatabaseManager) -> Result<()> {
        let sql = match self.driver {
            Driver::Postgres => format!("CREATE DATABASE \"{}\"", self.name.replace('"', "\"\"")),
            Driver::MySql | Driver::MariaDb => {
                format!("CREATE DATABASE IF NOT EXISTS `{}`", self.name.replace('`', "``"))
            }
            Driver::Sqlite | Driver::RedDb => unreachable!("only PostgreSQL and MySQL databases are created"),
        };
        let server = manager.connect(self.server)?;
        let created = server.query(AssertSqlSafe(sql)).statement().await.map(drop);
        server.close().await;
        created
    }
}

fn database_name(name: Option<&str>) -> Result<String> {
    name.map(str::to_owned)
        .ok_or_else(|| crate::error::fail("the database connection doesn't name a database to create"))
}

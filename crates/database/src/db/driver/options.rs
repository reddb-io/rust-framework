//! Parsing and resolving driver options from URLs and typed config structs.

use std::path::Path;
#[cfg(feature = "database-sqlite")]
use std::path::PathBuf;
#[cfg(feature = "database-sqlite")]
use std::time::Duration;

use crate::Result;
#[cfg(feature = "database-mysql")]
use crate::config::database::MySqlOptions;
use crate::config::database::PasswordRequest;
#[cfg(feature = "database-postgres")]
use crate::config::database::PostgresOptions;
use crate::config::database::Source;
#[cfg(feature = "database-sqlite")]
use crate::config::database::SqliteOptions;
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
use crate::config::database::SslMode;
use crate::db::Driver;

/// Resolved, ready-to-connect options for one enabled driver.
#[derive(Clone, Debug)]
pub(crate) enum DriverOptions {
    #[cfg(feature = "database-postgres")]
    Postgres(PostgresOptions),
    #[cfg(feature = "database-mysql")]
    MySql { options: MySqlOptions, mariadb: bool },
    #[cfg(feature = "database-sqlite")]
    Sqlite(SqliteOptions),
    #[cfg(feature = "database-reddb")]
    RedDb(super::reddb::RedDbOptions),
}

impl DriverOptions {
    /// Returns the driver selected by `source`, without parsing URL parameters or checking host overrides.
    pub(crate) fn detect_driver(source: &Source) -> Option<Driver> {
        match source {
            #[cfg(feature = "database-postgres")]
            Source::Postgres(_) => Some(Driver::Postgres),
            #[cfg(feature = "database-mysql")]
            Source::MySql(_) => Some(Driver::MySql),
            #[cfg(feature = "database-mysql")]
            Source::MariaDb(_) => Some(Driver::MariaDb),
            #[cfg(feature = "database-sqlite")]
            Source::Sqlite(_) => Some(Driver::Sqlite),
            Source::Url(url) => match url.split_once(':').map(|(scheme, _)| scheme) {
                #[cfg(feature = "database-postgres")]
                Some("postgres" | "postgresql") => Some(Driver::Postgres),
                #[cfg(feature = "database-mysql")]
                Some("mysql") => Some(Driver::MySql),
                #[cfg(feature = "database-mysql")]
                Some("mariadb") => Some(Driver::MariaDb),
                #[cfg(feature = "database-sqlite")]
                Some("sqlite") => Some(Driver::Sqlite),
                #[cfg(feature = "database-reddb")]
                Some(
                    "red" | "reds" | "ws" | "wss" | "red+ws" | "red+wss" | "grpc" | "grpcs" | "http" | "https"
                    | "memory" | "tmp" | "file" | "unix",
                ) => Some(Driver::RedDb),
                _ => None,
            },
            _ => None,
        }
    }

    pub(crate) fn resolve(source: &Source, base_path: &Path, host: Option<&str>) -> Result<Self> {
        let _ = base_path;
        let Some(driver) = Self::detect_driver(source) else {
            return Err(crate::error::fail(
                "database connection uses an unsupported or disabled driver",
            ));
        };

        match driver {
            #[cfg(feature = "database-postgres")]
            Driver::Postgres => {
                let mut options = match source {
                    Source::Postgres(options) => options.clone(),
                    Source::Url(url) => parse_postgres_url(url)?,
                    _ => unreachable!(),
                };
                if let Some(address) = host {
                    apply_host_override(address, &mut options.host, &mut options.port, &mut options.socket)?;
                }
                Ok(Self::Postgres(options))
            }
            #[cfg(feature = "database-mysql")]
            Driver::MySql | Driver::MariaDb => {
                let mariadb = driver == Driver::MariaDb;
                let mut options = match source {
                    Source::MySql(options) | Source::MariaDb(options) => options.clone(),
                    Source::Url(url) => parse_mysql_url(url)?,
                    _ => unreachable!(),
                };
                if options.enable_cleartext_plugin && matches!(options.ssl_mode, SslMode::Disable | SslMode::Prefer) {
                    return Err(crate::error::fail(
                        "`enable_cleartext_plugin` requires TLS (`ssl-mode=require`, `verify-ca`, or `verify-full`)",
                    ));
                }
                if let Some(address) = host {
                    apply_host_override(address, &mut options.host, &mut options.port, &mut options.socket)?;
                }
                Ok(Self::MySql { options, mariadb })
            }
            #[cfg(feature = "database-sqlite")]
            Driver::Sqlite => {
                if host.is_some() {
                    return Err(crate::error::fail("SQLite doesn't support database host overrides"));
                }
                let mut options = match source {
                    Source::Sqlite(options) => options.clone(),
                    Source::Url(url) => parse_sqlite_url(url)?,
                    _ => unreachable!(),
                };
                if !options.in_memory && !options.filename.is_absolute() && options.filename != Path::new(":memory:") {
                    options.filename = base_path.join(&options.filename);
                }
                Ok(Self::Sqlite(options))
            }
            #[cfg(feature = "database-reddb")]
            Driver::RedDb => {
                let Source::Url(uri) = source else { unreachable!() };
                Ok(Self::RedDb(super::reddb::RedDbOptions::new(uri, base_path, host)?))
            }
            #[cfg(not(all(
                feature = "database-reddb",
                feature = "database-postgres",
                feature = "database-mysql",
                feature = "database-sqlite"
            )))]
            _ => Err(crate::error::fail("database connection uses a disabled driver")),
        }
    }

    pub(crate) const fn driver(&self) -> Driver {
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(_) => Driver::Postgres,
            #[cfg(feature = "database-mysql")]
            Self::MySql { mariadb: true, .. } => Driver::MariaDb,
            #[cfg(feature = "database-mysql")]
            Self::MySql { mariadb: false, .. } => Driver::MySql,
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_) => Driver::Sqlite,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(_) => Driver::RedDb,
        }
    }

    /// Returns whether two sources target the same underlying driver engine (MySQL and MariaDB share one).
    pub(crate) const fn same_backend(a: Driver, b: Driver) -> bool {
        matches!(
            (a, b),
            (Driver::Postgres, Driver::Postgres)
                | (Driver::Sqlite, Driver::Sqlite)
                | (Driver::RedDb, Driver::RedDb)
                | (Driver::MySql | Driver::MariaDb, Driver::MySql | Driver::MariaDb)
        )
    }

    /// The server and user the connection logs in to, and its password, which a password provider
    /// replaces. SQLite and RedDB connections don't log in here.
    pub(crate) fn login(&mut self) -> Option<(PasswordRequest, &mut Option<String>)> {
        #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
        let login = |host: &str, port: u16, socket: Option<&Path>, username: &str| match socket {
            Some(socket) => PasswordRequest::new(socket.display().to_string(), port, username),
            None => PasswordRequest::new(host, port, username),
        };
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(options) => Some((
                login(
                    &options.host,
                    options.port,
                    options.socket.as_deref(),
                    &options.username,
                ),
                &mut options.password,
            )),
            #[cfg(feature = "database-mysql")]
            Self::MySql { options, .. } => Some((
                login(
                    &options.host,
                    options.port,
                    options.socket.as_deref(),
                    &options.username,
                ),
                &mut options.password,
            )),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_) => None,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(_) => None,
        }
    }

    pub(crate) fn is_embedded_reddb(&self) -> bool {
        #[cfg(feature = "database-reddb")]
        match self {
            Self::RedDb(options) => options.is_embedded(),
            #[cfg(any(
                feature = "database-postgres",
                feature = "database-mysql",
                feature = "database-sqlite"
            ))]
            _ => false,
        }
        #[cfg(not(feature = "database-reddb"))]
        false
    }

    /// The `host:port` or Unix socket path for error diagnostics (never includes credentials).
    pub(crate) fn endpoint_display(&self) -> Option<String> {
        match self {
            #[cfg(feature = "database-postgres")]
            Self::Postgres(options) => Some(match &options.socket {
                Some(socket) => socket.display().to_string(),
                None => format_host_port(&options.host, options.port),
            }),
            #[cfg(feature = "database-mysql")]
            Self::MySql { options, .. } => Some(match &options.socket {
                Some(socket) => socket.display().to_string(),
                None => format_host_port(&options.host, options.port),
            }),
            #[cfg(feature = "database-sqlite")]
            Self::Sqlite(_) => None,
            #[cfg(feature = "database-reddb")]
            Self::RedDb(options) => options.endpoint_display(),
        }
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Splits an address such as `replica-1:5432` or `[::1]:5432` into its host and port. An address
/// without a port, including a bare IPv6 address, keeps the source's port.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
pub(crate) fn host_and_port(address: &str) -> Result<(&str, Option<u16>)> {
    let (host, port) = match address.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        Some((host, "")) => (host, None),
        Some((host, rest)) => (host, Some(rest.strip_prefix(':').unwrap_or(rest))),
        None => match address.split_once(':') {
            Some((host, port)) if !port.contains(':') => (host, Some(port)),
            _ => (address, None),
        },
    };
    let port = port
        .map(|port| {
            port.parse()
                .map_err(|_| crate::error::fail(format!("the database host `{address}` has an invalid port")))
        })
        .transpose()?;

    Ok((host, port))
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn percent_decode(value: &str) -> String {
    percent_encoding::percent_decode_str(value)
        .decode_utf8_lossy()
        .into_owned()
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn apply_host_override(
    address: &str,
    host: &mut String,
    port: &mut u16,
    socket: &mut Option<std::path::PathBuf>,
) -> Result<()> {
    let (new_host, new_port) = host_and_port(address)?;
    *host = new_host.to_owned();
    *socket = None;
    if let Some(new_port) = new_port {
        *port = new_port;
    }
    Ok(())
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn parse_network_url(
    raw: &str,
    label: &str,
    host: &mut String,
    port: &mut u16,
    username: &mut String,
    password: &mut Option<String>,
    database: &mut Option<String>,
) -> Result<url::Url> {
    let parsed =
        url::Url::parse(raw).map_err(|error| crate::error::fail(format!("invalid {label} database URL: {error}")))?;
    if let Some(raw_host) = parsed.host_str()
        && !raw_host.is_empty()
    {
        *host = percent_decode(raw_host.trim_start_matches('[').trim_end_matches(']'));
    }
    if let Some(parsed_port) = parsed.port() {
        *port = parsed_port;
    }
    if !parsed.username().is_empty() {
        *username = percent_decode(parsed.username());
    }
    if let Some(parsed_password) = parsed.password() {
        *password = Some(percent_decode(parsed_password));
    }
    let db = parsed.path().trim_start_matches('/');
    if !db.is_empty() {
        *database = Some(percent_decode(db));
    }
    Ok(parsed)
}

#[cfg(feature = "database-postgres")]
pub(crate) fn parse_postgres_url(raw: &str) -> Result<PostgresOptions> {
    let mut options = PostgresOptions::new();
    let parsed = parse_network_url(
        raw,
        "PostgreSQL",
        &mut options.host,
        &mut options.port,
        &mut options.username,
        &mut options.password,
        &mut options.database,
    )?;

    let mut explicit_ssl_mode = false;
    let mut system_root_cert = false;

    for (key, value) in parsed.query_pairs() {
        match key.as_ref() {
            "host" => {
                if value.starts_with('/') {
                    options.socket = Some(value.into_owned().into());
                } else if !value.is_empty() {
                    options.host = value.into_owned();
                }
            }
            "port" => {
                options.port = value
                    .parse()
                    .map_err(|_| crate::error::fail(format!("invalid PostgreSQL port `{value}`")))?;
            }
            "user" => options.username = value.into_owned(),
            "password" => options.password = Some(value.into_owned()),
            "dbname" => options.database = Some(value.into_owned()),
            "sslmode" | "ssl-mode" => {
                explicit_ssl_mode = true;
                options.ssl_mode = value.parse::<SslMode>()?;
            }
            "sslrootcert" => {
                if value == "system" {
                    system_root_cert = true;
                    options.ssl_root_cert = None;
                } else {
                    system_root_cert = false;
                    options.ssl_root_cert = Some(value.into_owned().into());
                }
            }
            "sslcert" => options.ssl_client_cert = Some(value.into_owned().into()),
            "sslkey" => options.ssl_client_key = Some(value.into_owned().into()),
            "application_name" => options.application_name = Some(value.into_owned()),
            "options" => options.options = Some(value.into_owned()),
            "statement_cache_capacity" | "statement-cache-capacity" => {
                options.statement_cache_capacity = value
                    .parse()
                    .map_err(|_| crate::error::fail(format!("invalid `statement_cache_capacity` value `{value}`")))?;
            }
            _ => {}
        }
    }

    if system_root_cert {
        if !explicit_ssl_mode {
            options.ssl_mode = SslMode::VerifyFull;
        } else if options.ssl_mode != SslMode::VerifyFull {
            return Err(crate::error::fail(
                "`sslrootcert=system` requires `sslmode=verify-full`",
            ));
        }
    }

    Ok(options)
}

#[cfg(feature = "database-mysql")]
pub(crate) fn parse_mysql_url(raw: &str) -> Result<MySqlOptions> {
    let mut options = MySqlOptions::new();
    let parsed = parse_network_url(
        raw,
        "MySQL",
        &mut options.host,
        &mut options.port,
        &mut options.username,
        &mut options.password,
        &mut options.database,
    )?;

    for (key, value) in parsed.query_pairs() {
        match key.as_ref() {
            "socket" => options.socket = Some(value.into_owned().into()),
            "ssl-mode" | "sslmode" => options.ssl_mode = value.parse::<SslMode>()?,
            "ssl-ca" | "sslrootcert" => options.ssl_root_cert = Some(value.into_owned().into()),
            "ssl-cert" | "sslcert" => options.ssl_client_cert = Some(value.into_owned().into()),
            "ssl-key" | "sslkey" => options.ssl_client_key = Some(value.into_owned().into()),
            "charset" => options.charset = value.into_owned(),
            "statement_cache_capacity" | "statement-cache-capacity" => {
                options.statement_cache_capacity = value
                    .parse()
                    .map_err(|_| crate::error::fail(format!("invalid `statement_cache_capacity` value `{value}`")))?;
            }
            "enable_cleartext_plugin" | "enable-cleartext-plugin" => {
                options.enable_cleartext_plugin = match value.to_ascii_lowercase().as_str() {
                    "1" | "true" | "on" | "yes" => true,
                    "0" | "false" | "off" | "no" => false,
                    _ => {
                        return Err(crate::error::fail(format!(
                            "unknown value {value:?} for `enable_cleartext_plugin`"
                        )));
                    }
                };
            }
            _ => {}
        }
    }

    Ok(options)
}

#[cfg(feature = "database-sqlite")]
pub(crate) fn parse_sqlite_url(raw: &str) -> Result<SqliteOptions> {
    let rest = raw
        .strip_prefix("sqlite:")
        .ok_or_else(|| crate::error::fail("SQLite URL must start with `sqlite:`"))?;
    let (path_part, query) = match rest.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (rest, None),
    };
    let path_part = path_part.strip_prefix("//").unwrap_or(path_part);

    let mut options = SqliteOptions::new();
    if path_part.is_empty() || path_part == ":memory:" {
        options.in_memory = true;
        options.filename = PathBuf::from(":memory:");
    } else {
        let decoded = percent_encoding::percent_decode_str(path_part)
            .decode_utf8_lossy()
            .into_owned();
        options.in_memory = false;
        options.filename = PathBuf::from(decoded);
    }

    if let Some(query) = query {
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "mode" => match value.as_ref() {
                    "ro" => {
                        options.read_only = true;
                        options.create_if_missing = false;
                        options.in_memory = false;
                    }
                    "rw" => {
                        options.read_only = false;
                        options.create_if_missing = false;
                    }
                    "rwc" => {
                        options.read_only = false;
                        options.create_if_missing = true;
                    }
                    "memory" => {
                        options.in_memory = true;
                        options.filename = PathBuf::from(":memory:");
                    }
                    other => {
                        return Err(crate::error::fail(format!("unknown value {other:?} for SQLite `mode`")));
                    }
                },
                "cache" => match value.as_ref() {
                    "shared" => options.shared_cache = true,
                    "private" => options.shared_cache = false,
                    other => {
                        return Err(crate::error::fail(format!(
                            "unknown value {other:?} for SQLite `cache`"
                        )));
                    }
                },
                "vfs" if value.is_empty() => {
                    return Err(crate::error::fail("SQLite `vfs` must not be empty"));
                }
                "vfs" => options.vfs = Some(value.into_owned()),
                "journal_mode" => options.journal_mode = Some(value.parse()?),
                "synchronous" => options.synchronous = Some(value.parse()?),
                "busy_timeout" => {
                    let millis: u64 = value
                        .parse()
                        .map_err(|_| crate::error::fail(format!("unknown value {value:?} for `busy_timeout`")))?;
                    options.busy_timeout = Duration::from_millis(millis).into();
                }
                "foreign_keys" => {
                    options.foreign_keys = match value.to_ascii_lowercase().as_str() {
                        "1" | "true" | "on" | "yes" => true,
                        "0" | "false" | "off" | "no" => false,
                        _ => {
                            return Err(crate::error::fail(format!(
                                "unknown value {value:?} for `foreign_keys`"
                            )));
                        }
                    };
                }
                "statement_cache_capacity" => {
                    options.statement_cache_capacity = value.parse().map_err(|_| {
                        crate::error::fail(format!("unknown value {value:?} for `statement_cache_capacity`"))
                    })?;
                }
                _ => {}
            }
        }
    }

    Ok(options)
}

#[cfg(all(test, feature = "database-postgres"))]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn postgres_sslrootcert_system_uses_default_roots_with_verify_full() {
        let with_mode =
            parse_postgres_url("postgres://app:secret@db.psdb.cloud:5432/app?sslmode=verify-full&sslrootcert=system")
                .unwrap();
        assert_eq!(with_mode.ssl_mode, SslMode::VerifyFull);
        assert_eq!(with_mode.ssl_root_cert, None);
        super::super::tls::client_config(with_mode.ssl_mode, with_mode.ssl_root_cert.as_deref(), None, None).unwrap();

        let implicit = parse_postgres_url("postgres://app@db/app?sslrootcert=system").unwrap();
        assert_eq!(implicit.ssl_mode, SslMode::VerifyFull);
        assert_eq!(implicit.ssl_root_cert, None);
    }

    #[test]
    fn postgres_sslrootcert_system_rejects_weaker_sslmodes() {
        for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
            let url = format!("postgres://app@db/app?sslmode={mode}&sslrootcert=system");
            assert!(
                parse_postgres_url(&url).is_err(),
                "expected sslmode={mode} with sslrootcert=system to fail"
            );
        }
    }

    #[test]
    fn postgres_sslrootcert_file_path_is_kept() {
        let options =
            parse_postgres_url("postgres://app@db/app?sslmode=verify-full&sslrootcert=/etc/ssl/ca.pem").unwrap();
        assert_eq!(options.ssl_root_cert, Some(PathBuf::from("/etc/ssl/ca.pem")));

        let local = parse_postgres_url("postgres://app@db/app?sslmode=verify-full&sslrootcert=./system").unwrap();
        assert_eq!(local.ssl_root_cert, Some(PathBuf::from("./system")));

        let overridden =
            parse_postgres_url("postgres://app@db/app?sslrootcert=system&sslrootcert=/etc/ssl/ca.pem").unwrap();
        assert_eq!(overridden.ssl_mode, SslMode::Prefer);
        assert_eq!(overridden.ssl_root_cert, Some(PathBuf::from("/etc/ssl/ca.pem")));
    }
}

#[cfg(all(test, feature = "database-mysql"))]
mod mysql_tests {
    use super::*;

    #[test]
    fn mysql_enable_cleartext_plugin_parses_from_url_and_requires_tls() {
        for url in [
            "mysql://app@db/app?ssl-mode=required&enable_cleartext_plugin=true",
            "mysql://app@db/app?ssl-mode=verify_ca&enable-cleartext-plugin=1",
            "mariadb://app@db/app?ssl-mode=verify_identity&enable_cleartext_plugin=yes",
        ] {
            let DriverOptions::MySql { options, .. } =
                DriverOptions::resolve(&Source::Url(url.into()), Path::new(""), None).unwrap()
            else {
                panic!("expected MySQL options for {url}");
            };
            assert!(options.enable_cleartext_plugin, "{url}");
        }

        let disabled = parse_mysql_url("mysql://app@db/app?enable_cleartext_plugin=false").unwrap();
        assert!(!disabled.enable_cleartext_plugin);

        assert!(parse_mysql_url("mysql://app@db/app?enable_cleartext_plugin=maybe").is_err());

        for url in [
            "mysql://app@db/app?enable_cleartext_plugin=true",
            "mysql://app@db/app?ssl-mode=disabled&enable_cleartext_plugin=true",
            "mysql://app@db/app?ssl-mode=preferred&enable_cleartext_plugin=true",
        ] {
            let error = DriverOptions::resolve(&Source::Url(url.into()), Path::new(""), None).unwrap_err();
            assert!(error.to_string().contains("enable_cleartext_plugin"), "{url}: {error}");
        }

        let typed = MySqlOptions::new().enable_cleartext_plugin(true);
        assert!(DriverOptions::resolve(&Source::MySql(typed), Path::new(""), None).is_err());

        let typed_tls = MySqlOptions::new()
            .ssl_mode(SslMode::VerifyFull)
            .enable_cleartext_plugin(true);
        let DriverOptions::MySql { options, .. } =
            DriverOptions::resolve(&Source::MySql(typed_tls), Path::new(""), None).unwrap()
        else {
            panic!("expected MySQL options");
        };
        assert!(options.enable_cleartext_plugin);
    }
}

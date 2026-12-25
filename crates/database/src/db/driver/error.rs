//! Database driver errors and classification.

use std::fmt;

use crate::db::Driver;
use crate::error::ErrorInternals as _;

/// An error returned by a database driver, pool, or row decoder.
#[derive(Debug)]
#[non_exhaustive]
pub enum DatabaseError {
    /// An error reported by the database server or engine.
    Database(ServerError),
    /// An underlying network or file I/O error.
    Io(std::io::Error),
    /// A TLS configuration or handshake error.
    Tls(String),
    /// Timed out waiting for a connection from the pool.
    PoolTimedOut,
    /// The connection pool has been closed.
    PoolClosed,
    /// A query parameter couldn't be encoded.
    Encode(String),
    /// A column couldn't be decoded into the requested Rust type.
    ColumnDecode {
        /// Column name or zero-based position.
        index: String,
        /// Underlying decode error.
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// A column name or index didn't exist in the row.
    ColumnNotFound(String),
    /// A driver or wire-protocol error.
    Protocol(String),
    /// The connection's [password provider](crate::config::database::PasswordProvider) failed.
    Password(crate::Error),
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => fmt::Display::fmt(error, f),
            Self::Io(error) => fmt::Display::fmt(error, f),
            Self::Tls(message) | Self::Encode(message) | Self::Protocol(message) => f.write_str(message),
            Self::PoolTimedOut => f.write_str("timed out waiting for a database connection"),
            Self::PoolClosed => f.write_str("the database pool is closed"),
            Self::ColumnDecode { index, source } => {
                write!(f, "error occurred while decoding column {index}: {source}")
            }
            Self::ColumnNotFound(name) => write!(f, "no column found for name: {name}"),
            Self::Password(error) => write!(f, "the database password provider failed: {error}"),
        }
    }
}

impl std::error::Error for DatabaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::ColumnDecode { source, .. } => Some(source.as_ref()),
            Self::Password(error) => Some(&**error.without_context()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for DatabaseError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

/// A structured error reported by the database server or SQLite engine.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ServerError {
    /// The database's error message.
    pub message: String,
    /// SQLSTATE (PostgreSQL, MySQL, MariaDB) or extended numeric code string (SQLite).
    pub code: Option<String>,
    /// Numeric error number on MySQL and MariaDB.
    pub mysql_errno: Option<u16>,
    /// Violated constraint name when the server reports one.
    pub constraint: Option<String>,
    /// Internal server routine when reported (such as PostgreSQL's `RevalidateCachedQuery`).
    pub routine: Option<String>,
    /// Normalized error classification.
    pub kind: ErrorKind,
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ServerError {}

/// Normalized classification of a [`ServerError`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Unique or primary-key constraint violation.
    UniqueViolation,
    /// Foreign-key constraint violation.
    ForeignKeyViolation,
    /// `CHECK` constraint violation.
    CheckViolation,
    /// `NOT NULL` constraint violation.
    NotNullViolation,
    /// Deadlock detected by the server.
    Deadlock,
    /// Serialization failure.
    SerializationFailure,
    /// SQLite busy error (`SQLITE_BUSY` / extended).
    Busy,
    /// SQLite table-lock error (`SQLITE_LOCKED` / extended).
    Locked,
    /// Server reported the connection or session can no longer serve requests.
    LostConnection,
    /// Any other server error.
    Other,
}

/// Server messages that mean the connection should be replaced. A failed-over primary keeps answering, but
/// as a read-only replica, and PlanetScale's proxies report a shard or branch they can't reach as an
/// ordinary error with only its message to go on.
#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
const LOST_CONNECTION_MESSAGES: [&str; 14] = [
    "read-only option so it cannot execute this statement",
    "server is shutting down",
    "vtgate connection error: no healthy endpoints",
    "primary is not serving, there may be a reparent operation in progress",
    "current keyspace is being resharded",
    "no healthy tablet available",
    "transaction pool connection limit exceeded",
    "no primary available for branch",
    "no replica available for branch",
    "no running members available for branch",
    "failed to connect to upstream",
    "failed to send startup message",
    "failed to read startup message",
    "canceling statement due to conflict with recovery",
];

impl DatabaseError {
    /// Returns the underlying server error when this error came from the database engine.
    #[must_use]
    pub const fn as_server_error(&self) -> Option<&ServerError> {
        match self {
            Self::Database(error) => Some(error),
            _ => None,
        }
    }

    #[must_use]
    pub(crate) fn is_connection_refused(&self) -> bool {
        matches!(self, Self::Io(io) if io.kind() == std::io::ErrorKind::ConnectionRefused)
    }

    #[must_use]
    pub(crate) fn finished(&self) -> bool {
        match self {
            Self::Database(error) => !error.is_lost_connection(),
            _ => false,
        }
    }

    /// Returns whether this error indicates a broken or unservable connection.
    #[must_use]
    pub fn is_lost_connection(&self) -> bool {
        match self {
            Self::Io(error) => matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
            ),
            Self::Database(error) => error.is_lost_connection(),
            _ => false,
        }
    }

    /// Returns whether this error is a unique constraint violation.
    #[must_use]
    pub fn is_unique_violation(&self) -> bool {
        matches!(self, Self::Database(error) if error.kind == ErrorKind::UniqueViolation)
    }

    /// Returns whether this error is a foreign key constraint violation.
    #[must_use]
    pub fn is_foreign_key_violation(&self) -> bool {
        matches!(self, Self::Database(error) if error.kind == ErrorKind::ForeignKeyViolation)
    }

    /// Returns whether this error is a `CHECK` constraint violation.
    #[must_use]
    pub fn is_check_violation(&self) -> bool {
        matches!(self, Self::Database(error) if error.kind == ErrorKind::CheckViolation)
    }

    #[must_use]
    pub(crate) fn is_retryable(&self, driver: Driver) -> bool {
        let Some(server) = self.as_server_error() else {
            return false;
        };
        match driver {
            Driver::Postgres => matches!(server.kind, ErrorKind::Deadlock | ErrorKind::SerializationFailure),
            Driver::MySql | Driver::MariaDb => {
                matches!(server.mysql_errno, Some(1020 | 1205 | 1213))
            }
            Driver::Sqlite => matches!(server.kind, ErrorKind::Busy | ErrorKind::Locked),
            Driver::RedDb => false,
        }
    }

    #[must_use]
    pub(crate) fn invalidates_transaction(&self, driver: Driver) -> bool {
        match driver {
            Driver::MySql | Driver::MariaDb => self
                .as_server_error()
                .is_some_and(|server| matches!(server.mysql_errno, Some(1020 | 1206 | 1213))),
            Driver::Postgres | Driver::Sqlite | Driver::RedDb => false,
        }
    }

    #[must_use]
    pub(crate) fn aborts_transaction_scope(&self, driver: Driver) -> bool {
        matches!(driver, Driver::Postgres) && self.as_server_error().is_some()
    }

    #[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
    #[must_use]
    pub(crate) fn is_missing_database(&self, driver: Driver) -> bool {
        let Some(server) = self.as_server_error() else {
            return false;
        };
        match driver {
            Driver::Postgres => server.code.as_deref() == Some("3D000"),
            Driver::MySql | Driver::MariaDb => server.mysql_errno == Some(1049),
            Driver::Sqlite | Driver::RedDb => false,
        }
    }
}

#[cfg(any(feature = "database-postgres", feature = "database-mysql"))]
fn is_lost_connection_message(message: &str) -> bool {
    LOST_CONNECTION_MESSAGES.iter().any(|needle| message.contains(needle))
}

impl ServerError {
    /// Returns whether the server's error means the connection broke or reached a server that can't serve it.
    #[must_use]
    pub const fn is_lost_connection(&self) -> bool {
        matches!(self.kind, ErrorKind::LostConnection)
    }
}

#[cfg(feature = "database-postgres")]
pub(crate) fn classify_postgres(code: &str, message: &str) -> ErrorKind {
    match code {
        "23505" => ErrorKind::UniqueViolation,
        "23503" => ErrorKind::ForeignKeyViolation,
        "23514" => ErrorKind::CheckViolation,
        "23502" => ErrorKind::NotNullViolation,
        "40P01" => ErrorKind::Deadlock,
        "40001" => ErrorKind::SerializationFailure,
        "25006" | "25P03" | "57P01" | "57P02" | "57P03" | "57P05" => ErrorKind::LostConnection,
        code if code.starts_with("08") => ErrorKind::LostConnection,
        _ if is_lost_connection_message(message) => ErrorKind::LostConnection,
        _ => ErrorKind::Other,
    }
}

/// The text in the error a MySQL or MariaDB upsert raises when an incoming row duplicates a row
/// other than the one its unique columns match.
pub(crate) const UPSERT_MISMATCH: &str = "duplicate entry outside the unique columns of the upsert";

#[cfg(feature = "database-mysql")]
pub(crate) fn classify_mysql(errno: u16, state: &str, message: &str) -> ErrorKind {
    match errno {
        1062 | 1586 => ErrorKind::UniqueViolation,
        1690 if message.contains(UPSERT_MISMATCH) => ErrorKind::UniqueViolation,
        1216 | 1217 | 1451 | 1452 => ErrorKind::ForeignKeyViolation,
        3819 | 4025 => ErrorKind::CheckViolation,
        1048 | 1364 => ErrorKind::NotNullViolation,
        1213 => ErrorKind::Deadlock,
        4031 => ErrorKind::LostConnection,
        _ if state.starts_with("08") => ErrorKind::LostConnection,
        _ if is_lost_connection_message(message) => ErrorKind::LostConnection,
        _ => ErrorKind::Other,
    }
}

#[cfg(feature = "database-sqlite")]
pub(crate) fn classify_sqlite(extended_code: i32) -> ErrorKind {
    match extended_code {
        1555 | 2067 | 2579 => ErrorKind::UniqueViolation,
        787 => ErrorKind::ForeignKeyViolation,
        275 => ErrorKind::CheckViolation,
        1299 => ErrorKind::NotNullViolation,
        code if (code & 0xff) == 5 => ErrorKind::Busy,
        code if (code & 0xff) == 6 => ErrorKind::Locked,
        _ => ErrorKind::Other,
    }
}

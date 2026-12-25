//! Dialect-aware SQL literal escaping for DDL and contexts where parameters aren't allowed.

use std::borrow::Cow;

use crate::Result;

use super::{AssertSqlSafe, Connection, Driver, SqlSafeStr as _, SqlStr};

/// A value to write into SQL as a literal with [`Connection::escape`].
///
/// Bind values instead wherever SQL accepts a parameter. Every primitive and `Option` of one
/// converts into a `Literal`, with `None` as SQL NULL.
#[derive(Clone, Debug)]
pub enum Literal<'a> {
    /// SQL NULL.
    Null,
    /// A boolean.
    Boolean(bool),
    /// A signed integer.
    Integer(i64),
    /// An unsigned integer.
    Unsigned(u64),
    /// A finite floating-point number.
    Float(f64),
    /// Unicode text, without NUL characters.
    Text(Cow<'a, str>),
    /// Arbitrary bytes.
    Binary(Cow<'a, [u8]>),
}

impl<'a> From<&'a str> for Literal<'a> {
    fn from(value: &'a str) -> Self {
        Self::Text(value.into())
    }
}

impl From<String> for Literal<'_> {
    fn from(value: String) -> Self {
        Self::Text(value.into())
    }
}

impl<'a> From<&'a [u8]> for Literal<'a> {
    fn from(value: &'a [u8]) -> Self {
        Self::Binary(value.into())
    }
}

impl From<Vec<u8>> for Literal<'_> {
    fn from(value: Vec<u8>) -> Self {
        Self::Binary(value.into())
    }
}

impl<T: Into<Self>> From<Option<T>> for Literal<'_> {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

macro_rules! numbers {
    ($variant:ident: $($type:ty),+) => {
        $(impl From<$type> for Literal<'_> {
            fn from(value: $type) -> Self { Self::$variant(value.into()) }
        })+
    };
}

numbers!(Integer: i8, i16, i32, i64);
numbers!(Unsigned: u8, u16, u32, u64);
numbers!(Float: f32, f64);
numbers!(Boolean: bool);

impl Connection {
    /// Write `value` as a SQL literal in this connection's dialect, for SQL that can't take a
    /// parameter, such as a column default in DDL.
    ///
    /// This method escapes values, not identifiers, and it doesn't open a connection. Bind values
    /// instead wherever SQL accepts a parameter. MySQL text becomes a UTF-8 hex literal and
    /// PostgreSQL text becomes an `E'...'` string, so the result doesn't depend on the server's
    /// escaping settings.
    ///
    /// # Errors
    ///
    /// Returns an error for a NaN or infinite float, or text that contains a NUL character. Escape
    /// arbitrary bytes as binary instead.
    pub fn escape<'a>(&self, value: impl Into<Literal<'a>>) -> Result<SqlStr> {
        escape(self.driver(), value.into())
    }
}

/// Escape a primitive as SQL for `driver`, where SQL can't take a parameter, such as in DDL.
pub(crate) fn escape(driver: Driver, literal: Literal<'_>) -> Result<SqlStr> {
    let sql = match literal {
        Literal::Null => "NULL".into(),
        Literal::Boolean(value) => match driver {
            Driver::Postgres | Driver::RedDb => if value { "TRUE" } else { "FALSE" }.into(),
            Driver::MySql | Driver::MariaDb | Driver::Sqlite => if value { "1" } else { "0" }.into(),
        },
        // Parentheses keep a negative number after a minus, as in `10-(-5)`, from starting a comment...
        Literal::Integer(value) if value < 0 => format!("({value})"),
        Literal::Integer(value) => value.to_string(),
        Literal::Unsigned(value) => value.to_string(),
        Literal::Float(value) if value.is_finite() && value.is_sign_negative() => format!("({value})"),
        Literal::Float(value) if value.is_finite() => value.to_string(),
        Literal::Float(_) => return Err(crate::error::fail("can't escape a non-finite database literal")),
        Literal::Text(value) => {
            if value.contains('\0') {
                return Err(crate::error::fail(
                    "can't escape NUL-containing text; bind or escape binary bytes",
                ));
            }
            match driver {
                // An introducer, unlike `CONVERT`, takes the collation of the column it's compared with...
                Driver::MySql | Driver::MariaDb => format!("_utf8mb4 X'{}'", hex::encode(value.as_bytes())),
                Driver::Postgres => format!("E'{}'", value.replace('\\', "\\\\").replace('\'', "''")),
                Driver::RedDb => format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''")),
                Driver::Sqlite => format!("'{}'", value.replace('\'', "''")),
            }
        }
        Literal::Binary(value) => {
            let hex = hex::encode(value);
            match driver {
                Driver::Postgres => format!("E'\\\\x{hex}'::pg_catalog.bytea"),
                Driver::MySql | Driver::MariaDb | Driver::Sqlite | Driver::RedDb => format!("X'{hex}'"),
            }
        }
    };
    Ok(AssertSqlSafe(sql).into_sql_str())
}

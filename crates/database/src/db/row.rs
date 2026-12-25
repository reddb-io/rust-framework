//! Database row representation and typed column/row decoding traits.

use std::borrow::Cow;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;

use crate::str::Ulid;
use jiff::Timestamp;
use jiff::civil::{Date, DateTime, Time};
use uuid::Uuid;

use crate::Result;
use crate::numeric::Decimal;

use super::driver::{DatabaseError, DriverRow};
use super::{Json, Value};

/// A type that a database row maps into, for `select_as`, `cursor_as`, and the query builder's `get`.
///
/// Deriving this trait maps each named field from the column with the same name, and
/// `#[db(rename = "column")]` reads a field from a column with another name. Mapping ignores extra
/// columns. A missing column fails, even for an `Option` field.
///
/// `#[db(json)]` deserializes a JSON column into a field that implements
/// `serde::de::DeserializeOwned`. On an `Option<T>` field, both SQL NULL and JSON null read as
/// `None`.
pub trait FromRow: Sized {
    /// Build the value from `row`.
    ///
    /// # Errors
    ///
    /// Returns an error when a column is missing, or a column's value can't be decoded.
    fn from_row(row: &Row) -> Result<Self>;

    /// Record that the value was read from the connection named `connection`, as a model does so
    /// that its writes go there too.
    #[doc(hidden)]
    fn __read_from(&mut self, _connection: &Arc<str>) {}
}

/// `T` from `row`, read from the connection named `connection`.
pub(crate) fn read<T: FromRow>(row: &Row, connection: Option<&Arc<str>>) -> Result<T> {
    let mut value = T::from_row(row)?;
    if let Some(connection) = connection {
        value.__read_from(connection);
    }
    Ok(value)
}

impl<T: Decode> FromRow for T {
    fn from_row(row: &Row) -> Result<Self> {
        if row.len() != 1 {
            return Err(crate::error::fail(
                "a single-value database query must return exactly one column",
            ));
        }
        row.decode_at(0, || row.column_names()[0].to_owned())
    }
}

macro_rules! tuple_from_row {
    ($(($($item:ident $index:literal),+)),+) => { $(
        impl<$($item: Decode),+> FromRow for ($($item,)+) {
            fn from_row(row: &Row) -> Result<Self> {
                let expected = [$($index),+].len();
                if row.len() != expected {
                    return Err(crate::error::fail(format!(
                        "a database query mapped to a tuple must return one column per element, {expected} expected and {} returned",
                        row.len()
                    )));
                }
                Ok(($(row.try_get::<$item>(ColumnIndex::Position($index))?,)+))
            }
        }
    )+ };
}

tuple_from_row!(
    (A 0),
    (A 0, B 1),
    (A 0, B 1, C 2),
    (A 0, B 1, C 2, D 3),
    (A 0, B 1, C 2, D 3, E 4),
    (A 0, B 1, C 2, D 3, E 4, F 5),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14),
    (A 0, B 1, C 2, D 3, E 4, F 5, G 6, H 7, I 8, J 9, K 10, L 11, M 12, N 13, O 14, P 15)
);

/// A row returned from a database query. Each column decodes when you read it with
/// [`try_get`](Self::try_get).
#[derive(Debug)]
pub struct Row(pub(crate) DriverRow);

/// A column's bytes and the name of its database type, from [`Row::raw`].
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct RawColumn<'a> {
    /// The type's name on PostgreSQL, such as `geometry`, or `_int4` for an array of `int4`. On MySQL
    /// and MariaDB, the type the server reports, such as `geometry` or `varchar`. On SQLite, `text` or
    /// `blob`.
    pub type_name: &'a str,
    /// The value in the format the database sends it. PostgreSQL sends each type's binary format.
    pub bytes: &'a [u8],
}

/// A column's zero-based position or name.
#[derive(Debug)]
pub enum ColumnIndex<'a> {
    /// A zero-based position.
    Position(usize),
    /// A column name.
    Name(Cow<'a, str>),
}

impl From<usize> for ColumnIndex<'_> {
    fn from(value: usize) -> Self {
        Self::Position(value)
    }
}

impl<'a> From<&'a str> for ColumnIndex<'a> {
    fn from(value: &'a str) -> Self {
        Self::Name(value.into())
    }
}

impl From<String> for ColumnIndex<'_> {
    fn from(value: String) -> Self {
        Self::Name(value.into())
    }
}

macro_rules! dispatch_row {
    ($row:expr, $inner:ident => $body:expr) => {
        match &$row {
            #[cfg(feature = "database-postgres")]
            DriverRow::Postgres($inner) => $body,
            #[cfg(feature = "database-mysql")]
            DriverRow::MySql($inner) => $body,
            #[cfg(feature = "database-sqlite")]
            DriverRow::Sqlite($inner) => $body,
            #[cfg(feature = "database-reddb")]
            DriverRow::RedDb($inner) => $body,
        }
    };
}

impl Row {
    /// Read a column by name or zero-based position, decoded as `T`. Integers convert between widths
    /// only when the value fits.
    ///
    /// # Errors
    ///
    /// Returns an error when the column is missing, it's NULL and `T` isn't an `Option`, its type
    /// doesn't decode as `T`, or an integer doesn't fit. The error names the column as you passed it.
    pub fn try_get<'a, T: Decode>(&self, index: impl Into<ColumnIndex<'a>>) -> Result<T> {
        let column = index.into();
        let ordinal = self.resolve_index(&column)?;
        self.decode_at(ordinal, || match column {
            ColumnIndex::Position(index) => index.to_string(),
            ColumnIndex::Name(name) => name.into_owned(),
        })
    }

    fn decode_at<T: Decode>(&self, ordinal: usize, label: impl FnOnce() -> String) -> Result<T> {
        let result = if !T::NULLABLE && self.is_null(ordinal)? {
            Err(crate::error::fail("unexpected null; try decoding as an `Option`"))
        } else {
            T::decode(self, ordinal)
        };

        result.map_err(|cause| {
            DatabaseError::ColumnDecode {
                index: label(),
                source: cause.into(),
            }
            .into()
        })
    }

    /// Read a column's bytes without decoding them, to implement [`Decode`] for a database type that
    /// Laravel has no Rust type for. Check [`RawColumn::type_name`] before you parse the bytes, because
    /// each type has its own format.
    ///
    /// ```
    /// use laravel::db::{Decode, Row};
    ///
    /// /// A PostgreSQL `macaddr`.
    /// struct MacAddress([u8; 6]);
    ///
    /// impl Decode for MacAddress {
    ///     fn decode(row: &Row, index: usize) -> laravel::Result<Self> {
    ///         let column = row.raw(index)?;
    ///         if column.type_name != "macaddr" {
    ///             return Err(laravel::Error::msg(format!("can't read `{}` as a MAC address", column.type_name)));
    ///         }
    ///
    ///         Ok(Self(column.bytes.try_into()?))
    ///     }
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the column is missing or NULL. MySQL, MariaDB, and SQLite also return one for
    /// a number, and MySQL and MariaDB for a date or time, because those don't arrive as bytes.
    pub fn raw<'a>(&self, index: impl Into<ColumnIndex<'a>>) -> Result<RawColumn<'_>> {
        let index = self.resolve_index(&index.into())?;
        dispatch_row!(self.0, row => row.raw_column(index))
    }

    /// Return the number of columns.
    #[must_use]
    pub fn len(&self) -> usize {
        dispatch_row!(self.0, row => row.len())
    }

    /// Return whether the row has no columns.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the column names in the order the query returned them.
    #[must_use]
    pub fn column_names(&self) -> Vec<&str> {
        dispatch_row!(self.0, row => row.column_names())
    }

    fn resolve_index(&self, column: &ColumnIndex<'_>) -> Result<usize> {
        let index = match column {
            ColumnIndex::Position(pos) => dispatch_row!(self.0, row => row.check_position(*pos)),
            ColumnIndex::Name(name) => dispatch_row!(self.0, row => row.column_index(name)),
        };
        Ok(index?)
    }

    pub(crate) fn is_null(&self, index: usize) -> Result<bool> {
        Ok(dispatch_row!(self.0, row => row.is_null(index))?)
    }

    /// The value of `column` as the column's database type decodes it, so binding it compares it
    /// with the column as the same type.
    pub(crate) fn value(&self, column: &ColumnIndex<'_>) -> Result<Value<'static>> {
        let index = self.resolve_index(column)?;
        dispatch_row!(self.0, row => row.value(index))
    }
}

/// A type that [`Row::try_get`] can read a column as.
///
/// Primitives, strings, bytes, dates and times, decimals, JSON, UUIDs, ULIDs, IP addresses, and
/// `Option` of each implement it. To read another database type, implement it with [`Row::raw`].
#[diagnostic::on_unimplemented(note = "mark a `FromRow` field `#[db(json)]` to decode it from a JSON column")]
pub trait Decode: Sized {
    /// Whether SQL NULL decodes into this type, as it does into `Option<T>`.
    /// When `false`, `Row::try_get` fails on NULL without calling [`Decode::decode`].
    const NULLABLE: bool = false;

    /// Decode the column at the zero-based position `index`.
    ///
    /// # Errors
    ///
    /// Returns an error when the column's value can't be converted into this type.
    fn decode(row: &Row, index: usize) -> Result<Self>;
}

#[doc(hidden)]
pub fn __decode_enum<T: serde::de::DeserializeOwned>(row: &Row, index: usize) -> Result<T> {
    let value = String::decode(row, index)?;
    Ok(serde_json::from_value(serde_json::Value::String(value))?)
}

macro_rules! decode_driver {
    ($($type:ty => $method:ident),+ $(,)?) => { $(
        impl Decode for $type {
            fn decode(row: &Row, index: usize) -> Result<Self> {
                dispatch_row!(row.0, inner => inner.$method(index))
            }
        }
    )+ };
}

decode_driver!(
    bool => decode_bool,
    i64 => decode_i64,
    f32 => decode_f32,
    f64 => decode_f64,
    String => decode_string,
    Vec<u8> => decode_bytes,
    Uuid => decode_uuid,
    Decimal => decode_decimal,
    Date => decode_date,
    Time => decode_time,
    DateTime => decode_datetime,
    Timestamp => decode_timestamp,
);

macro_rules! integer {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &Row, index: usize) -> Result<Self> {
                Ok(Self::try_from(i64::decode(row, index)?)?)
            }
        }
    )+ };
}

integer!(i8, i16, i32);

impl Decode for u64 {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        match &row.0 {
            #[cfg(feature = "database-mysql")]
            DriverRow::MySql(row) => row.decode_u64(index),
            #[cfg(feature = "database-reddb")]
            DriverRow::RedDb(row) => row.decode_u64(index),
            #[cfg(any(feature = "database-postgres", feature = "database-sqlite"))]
            _ => Ok(Self::try_from(i64::decode(row, index)?)?),
        }
    }
}

macro_rules! unsigned {
    ($($type:ty),+) => { $(
        impl Decode for $type {
            fn decode(row: &Row, index: usize) -> Result<Self> {
                Ok(Self::try_from(u64::decode(row, index)?)?)
            }
        }
    )+ };
}

unsigned!(u8, u16, u32, usize);

impl Decode for Ulid {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        Ok(String::decode(row, index)?.parse()?)
    }
}

impl Decode for IpAddr {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        match &row.0 {
            #[cfg(feature = "database-postgres")]
            DriverRow::Postgres(row) => row.decode_ip(index),
            #[cfg(any(feature = "database-mysql", feature = "database-sqlite", feature = "database-reddb"))]
            _ => Ok(String::decode(row, index)?.parse()?),
        }
    }
}

macro_rules! ip_version {
    ($($type:ty => $version:ident $name:literal),+ $(,)?) => { $(
        impl Decode for $type {
            fn decode(row: &Row, index: usize) -> Result<Self> {
                match IpAddr::decode(row, index)? {
                    IpAddr::$version(address) => Ok(address),
                    address => Err(crate::error::fail(format!("`{address}` isn't an {} address", $name))),
                }
            }
        }
    )+ };
}

ip_version!(Ipv4Addr => V4 "IPv4", Ipv6Addr => V6 "IPv6");

impl<T: serde::de::DeserializeOwned> Decode for Json<T> {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        Ok(Self(dispatch_row!(row.0, inner => inner.decode_json(index)?)))
    }
}

impl Decode for serde_json::Value {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        Json::<Self>::decode(row, index).map(|value| value.0)
    }
}

impl Decode for crate::db::Vector {
    fn decode(row: &Row, index: usize) -> Result<Self> {
        let _ = index;
        match &row.0 {
            #[cfg(feature = "database-postgres")]
            DriverRow::Postgres(row) => Ok(row.decode_vector(index)?.into()),
            #[cfg(feature = "database-mysql")]
            DriverRow::MySql(row) => Ok(row.decode_vector(index)?.into()),
            #[cfg(feature = "database-sqlite")]
            DriverRow::Sqlite(_) => Err(crate::error::fail("SQLite has no vector columns")),
            #[cfg(feature = "database-reddb")]
            DriverRow::RedDb(row) => Ok(row.decode_vector(index)?.into()),
        }
    }
}

impl<T: Decode> Decode for Option<T> {
    const NULLABLE: bool = true;

    fn decode(row: &Row, index: usize) -> Result<Self> {
        if row.is_null(index)? {
            return Ok(None);
        }
        T::decode(row, index).map(Some)
    }
}

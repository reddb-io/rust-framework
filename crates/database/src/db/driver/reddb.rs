mod channel;

use std::fmt;
use std::path::{Path, PathBuf};
#[cfg(feature = "database-reddb-embedded")]
use std::sync::{Arc, Mutex};

use jiff::Timestamp;
use jiff::civil::{Date, DateTime, Time};
use reddb_client::{ClientError, ErrorCode, JsonValue, Reddb, Value as Param};
use serde_json::Value as Cell;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::db::Value;
use crate::numeric::Decimal;

use super::{DatabaseError, DriverResult, ErrorKind, ServerError};

#[derive(Clone)]
pub(crate) struct RedDbOptions {
    target: Target,
}

#[derive(Clone)]
enum Target {
    Remote { uri: String, protocol: String },
    Memory,
    Temporary,
    File(PathBuf),
}

impl fmt::Debug for RedDbOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedDbOptions")
            .field("endpoint", &self.endpoint_display())
            .finish_non_exhaustive()
    }
}

impl RedDbOptions {
    pub(crate) fn new(uri: &str, base: &Path, host: Option<&str>) -> crate::Result<Self> {
        let target = match uri {
            "memory:" | "memory://" | "red:" | "red://" | "red:///" | "red://:memory" | "red://:memory:" => {
                Target::Memory
            }
            "tmp:" | "tmp://" => Target::Temporary,
            _ if uri.starts_with("file://") || uri.starts_with("red:///") => {
                let path = uri.strip_prefix("file://").unwrap_or(&uri["red://".len()..]);
                if path.is_empty() {
                    return Err(crate::error::fail("RedDB file URL requires a path"));
                }
                let decoded = percent_encoding::percent_decode_str(path).decode_utf8()?.into_owned();
                #[cfg(windows)]
                let decoded = if decoded.as_bytes().get(2) == Some(&b':') {
                    decoded.trim_start_matches('/').to_owned()
                } else {
                    decoded
                };
                let path = PathBuf::from(decoded);
                Target::File(if path.is_absolute() { path } else { base.join(path) })
            }
            _ => {
                let protocol = uri.split_once(':').map_or("", |(protocol, _)| protocol).to_owned();
                Target::Remote {
                    uri: uri.to_owned(),
                    protocol,
                }
            }
        };
        if host.is_some() {
            return Err(crate::error::fail(
                "RedDB connection endpoints use complete URLs; use a URL in read/write hosts",
            ));
        }
        Ok(Self { target })
    }

    pub(crate) fn is_embedded(&self) -> bool {
        !matches!(&self.target, Target::Remote { .. })
    }

    pub(crate) fn is_ephemeral(&self) -> bool {
        matches!(&self.target, Target::Memory | Target::Temporary)
    }

    pub(crate) fn file_path(&self) -> Option<&Path> {
        match &self.target {
            Target::File(path) => Some(path),
            _ => None,
        }
    }

    pub(crate) fn endpoint_display(&self) -> Option<String> {
        let Target::Remote { uri, .. } = &self.target else {
            return None;
        };
        let url = url::Url::parse(uri).ok()?;
        let host = url.host_str()?;
        Some(match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_owned(),
        })
    }
}

enum Backend {
    Channel(channel::ChannelClient),
    Remote {
        client: Reddb,
        transactions: bool,
    },
    #[cfg(feature = "database-reddb-embedded")]
    Embedded(Arc<Mutex<reddb_server::runtime::RedDBRuntime>>),
}

pub(crate) struct RedDbConn {
    backend: Backend,
    closed: bool,
}

impl RedDbConn {
    pub(crate) async fn connect(options: &RedDbOptions, deadline: Instant) -> Result<Self, DatabaseError> {
        let backend = if let Target::Remote { uri, protocol } = &options.target {
            if matches!(protocol.as_str(), "ws" | "wss" | "red+ws" | "red+wss" | "unix") {
                Backend::Channel(
                    timeout_at(deadline, channel::ChannelClient::connect(uri))
                        .await
                        .map_err(|_| DatabaseError::PoolTimedOut)??,
                )
            } else {
                let client = timeout_at(deadline, Reddb::connect(uri))
                    .await
                    .map_err(|_| DatabaseError::PoolTimedOut)?
                    .map_err(map_error)?;
                // HTTP and gRPC execute separate requests without a pinned SQL transaction.
                let transactions = matches!(protocol.as_str(), "red" | "reds");
                Backend::Remote { client, transactions }
            }
        } else {
            #[cfg(feature = "database-reddb-embedded")]
            {
                use reddb_server::{api::RedDBOptions, runtime::RedDBRuntime};
                let options = match &options.target {
                    Target::Memory => RedDBOptions::memory_only(),
                    Target::Temporary => RedDBOptions::temporary(),
                    Target::File(path) => RedDBOptions::persistent(path),
                    Target::Remote { .. } => unreachable!(),
                };
                let runtime = timeout_at(
                    deadline,
                    blocking(move || {
                        RedDBRuntime::with_options(options).map_err(|error| DatabaseError::Protocol(error.to_string()))
                    }),
                )
                .await
                .map_err(|_| DatabaseError::PoolTimedOut)??;
                Backend::Embedded(Arc::new(Mutex::new(runtime)))
            }
            #[cfg(not(feature = "database-reddb-embedded"))]
            {
                if let Target::File(path) = &options.target {
                    let _ = path;
                }
                return Err(DatabaseError::Protocol(
                    "enable the database-reddb-embedded feature for local RedDB URLs".into(),
                ));
            }
        };
        Ok(Self { backend, closed: false })
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed || matches!(&self.backend, Backend::Channel(client) if client.is_closed())
    }

    pub(crate) async fn close(self) {
        match self.backend {
            Backend::Channel(client) => client.close().await,
            Backend::Remote { client, .. } => {
                let _ = client.close().await;
            }
            #[cfg(feature = "database-reddb-embedded")]
            Backend::Embedded(runtime) => {
                let _ = blocking(move || {
                    let runtime = runtime.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    runtime
                        .flush()
                        .map_err(|error| DatabaseError::Protocol(error.to_string()))
                })
                .await;
            }
        }
    }

    pub(crate) async fn ping(&mut self) -> Result<(), DatabaseError> {
        self.run("SELECT 1", &[], false).await.map(|_| ())
    }

    pub(crate) async fn execute(
        &mut self,
        sql: &str,
        params: &[Value<'static>],
    ) -> Result<DriverResult, DatabaseError> {
        // The transaction manager sends these two savepoint commands together on other drivers.
        if params.is_empty()
            && let Some((rollback, release)) = sql.split_once("; ")
            && let Some(name) = rollback.strip_prefix("ROLLBACK TO SAVEPOINT laravel_savepoint_")
            && !name.is_empty()
            && name.bytes().all(|byte| byte.is_ascii_digit())
            && release.strip_prefix("RELEASE SAVEPOINT laravel_savepoint_") == Some(name)
        {
            self.run(rollback, params, false).await?;
            return self.run(release, params, false).await.map(|result| result.result);
        }
        self.run(sql, params, false).await.map(|result| result.result)
    }

    pub(crate) async fn query(&mut self, sql: &str, params: &[Value<'static>]) -> Result<Response, DatabaseError> {
        self.run(sql, params, true).await
    }

    async fn run(&mut self, sql: &str, params: &[Value<'static>], read: bool) -> Result<Response, DatabaseError> {
        let params = params.iter().map(parameter).collect::<Result<Vec<_>, _>>()?;
        let result = match &mut self.backend {
            Backend::Channel(client) => client.query(sql, params).await,
            Backend::Remote { client, transactions } => {
                if !*transactions && is_transaction_control(sql) {
                    return Err(DatabaseError::Protocol(
                        "RedDB interactive transactions require RedWire or the embedded engine".into(),
                    ));
                }
                if read {
                    client
                        .query_json(sql, &params, None)
                        .await
                        .map_err(map_error)
                        .and_then(Response::from_json)
                } else {
                    client
                        .query_with(sql, params)
                        .await
                        .map_err(map_error)
                        .map(|result| Response {
                            result: DriverResult {
                                rows_affected: result.affected,
                                last_insert_id: None,
                            },
                            rows: Vec::new(),
                        })
                }
            }
            #[cfg(feature = "database-reddb-embedded")]
            Backend::Embedded(runtime) => {
                let runtime = Arc::clone(runtime);
                let sql = sql.to_owned();
                blocking(move || {
                    let runtime = runtime.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let result = if params.is_empty() {
                        runtime.execute_query(&sql)
                    } else {
                        let params = params.into_iter().map(Param::into_schema_value).collect::<Vec<_>>();
                        runtime.execute_query_with_params(&sql, &params)
                    }
                    .map_err(|error| map_server_error("QUERY_ERROR", error.to_string()))?;
                    Response::from_embedded(result, read)
                })
                .await
            }
        };
        if result.as_ref().is_err_and(DatabaseError::is_lost_connection) {
            self.closed = true;
        }
        result
    }
}

#[cfg(feature = "database-reddb-embedded")]
async fn blocking<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, DatabaseError> + Send + 'static,
) -> Result<T, DatabaseError> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|error| DatabaseError::Protocol(error.to_string()))?
}

fn is_transaction_control(sql: &str) -> bool {
    use reddb_wire::sql_routing::{SqlRoute, sql_route};
    matches!(sql_route(sql), SqlRoute::Begin | SqlRoute::End)
}

pub(crate) struct Response {
    pub(crate) rows: Vec<RedDbRow>,
    pub(crate) result: DriverResult,
}

impl Response {
    fn from_json(mut envelope: Cell) -> Result<Self, DatabaseError> {
        #[derive(serde::Deserialize)]
        struct Rows {
            #[serde(default)]
            columns: Vec<String>,
            #[serde(default)]
            rows: Vec<Cell>,
            #[serde(default)]
            records: Vec<Cell>,
        }

        let object = envelope
            .as_object_mut()
            .ok_or_else(|| DatabaseError::Protocol("invalid RedDB query response".into()))?;
        let affected = object
            .get("affected")
            .or_else(|| object.get("affected_rows"))
            .and_then(Cell::as_u64)
            .unwrap_or(0);
        // RedWire, REST and gRPC can return the canonical nested envelope or flat rows.
        let nested = object.remove("result");
        let canonical = nested.is_some();
        let Rows { columns, rows, records } = serde_json::from_value(nested.unwrap_or(envelope))
            .map_err(|error| DatabaseError::Protocol(format!("invalid RedDB query response: {error}")))?;
        let rows = if rows.is_empty() { records } else { rows };
        let rows = rows
            .into_iter()
            .map(|row| match row {
                Cell::Object(mut values) => {
                    if canonical && let Some(Cell::Object(projected)) = values.remove("values") {
                        values = projected;
                    }
                    if columns.is_empty() {
                        return Ok(RedDbRow(values.into_iter().collect()));
                    }
                    Ok(RedDbRow(
                        columns
                            .iter()
                            .map(|name| {
                                let value = values.get(name).cloned().unwrap_or(Cell::Null);
                                (name.clone(), value)
                            })
                            .collect(),
                    ))
                }
                Cell::Array(values) if values.len() == columns.len() => {
                    Ok(RedDbRow(columns.iter().cloned().zip(values).collect()))
                }
                _ => Err(DatabaseError::Protocol("invalid row in RedDB query response".into())),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            rows,
            result: DriverResult {
                rows_affected: affected,
                last_insert_id: None,
            },
        })
    }

    #[cfg(feature = "database-reddb-embedded")]
    fn from_embedded(result: reddb_server::runtime::RuntimeQueryResult, read: bool) -> Result<Self, DatabaseError> {
        let rows = if read {
            result
                .result
                .records
                .iter()
                .map(|record| {
                    let ordered = &result.result.columns;
                    let columns = if ordered.is_empty() {
                        record
                            .column_names()
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                    } else {
                        ordered.clone()
                    };
                    let values = columns
                        .into_iter()
                        .map(|name| {
                            let value = record.get(&name).map_or(Ok(Cell::Null), |value| {
                                let json = reddb_server::json::to_string(&value.to_json())
                                    .map_err(|error| DatabaseError::Protocol(error.to_string()))?;
                                serde_json::from_str(&json).map_err(|error| DatabaseError::Protocol(error.to_string()))
                            })?;
                            Ok((name, value))
                        })
                        .collect::<Result<_, DatabaseError>>()?;
                    Ok(RedDbRow(values))
                })
                .collect::<Result<_, DatabaseError>>()?
        } else {
            Vec::new()
        };
        Ok(Self {
            rows,
            result: DriverResult {
                rows_affected: result.affected_rows,
                last_insert_id: None,
            },
        })
    }
}

fn parameter(value: &Value<'_>) -> Result<Param, DatabaseError> {
    if value.is_null() {
        return Ok(Param::Null);
    }
    let param = match value {
        Value::Boolean(Some(value)) => Param::Bool(*value),
        Value::SmallInteger(Some(value)) => Param::Int(i64::from(*value)),
        Value::Integer(Some(value)) => Param::Int(i64::from(*value)),
        Value::BigInteger(Some(value)) => Param::Int(*value),
        Value::UnsignedInteger(Some(value)) => Param::Int(
            i64::try_from(*value)
                .map_err(|_| DatabaseError::Encode("RedDB parameters require a signed 64-bit integer".into()))?,
        ),
        Value::Real(Some(value)) if value.is_finite() => Param::Float(f64::from(*value)),
        Value::Double(Some(value)) if value.is_finite() => Param::Float(*value),
        Value::Real(_) | Value::Double(_) => {
            return Err(DatabaseError::Encode("RedDB parameters require a finite float".into()));
        }
        Value::Text(Some(value)) => Param::Text(value.to_string()),
        Value::Binary(Some(value)) => Param::Bytes(value.to_vec()),
        Value::Date(Some(value)) => Param::Text(value.to_string()),
        Value::Time(Some(value)) => Param::Text(value.to_string()),
        Value::DateTime(Some(value)) => Param::Text(value.to_string()),
        Value::Timestamp(Some(value)) => Param::Text(value.to_string()),
        Value::Decimal(Some(value)) => Param::Text(value.to_string()),
        Value::Json(Some(value)) => {
            let value = value
                .0
                .as_ref()
                .map_err(|error| DatabaseError::Encode(error.to_string()))?;
            let json = serde_json::from_str(&value.to_json_string())
                .map_err(|error| DatabaseError::Encode(error.to_string()))?;
            Param::Json(json_param(json)?)
        }
        Value::Uuid(Some(value)) => Param::Uuid(*value.as_bytes()),
        Value::Ulid(Some(value)) => Param::Text(value.to_string()),
        Value::Vector(Some(value)) if value.iter().all(|entry| entry.is_finite()) => Param::Vector(value.to_vec()),
        Value::Vector(_) => return Err(DatabaseError::Encode("RedDB vector entries must be finite".into())),
        _ => Param::Null,
    };
    Ok(param)
}

fn json_param(value: Cell) -> Result<JsonValue, DatabaseError> {
    Ok(match value {
        Cell::Null => JsonValue::Null,
        Cell::Bool(value) => JsonValue::Bool(value),
        Cell::Number(value) => {
            if value
                .as_i64()
                .is_some_and(|value| value.unsigned_abs() > 9_007_199_254_740_991)
                || value.as_u64().is_some_and(|value| value > 9_007_199_254_740_991)
            {
                return Err(DatabaseError::Encode(
                    "RedDB SDK JSON parameters cannot represent this integer exactly".into(),
                ));
            }
            JsonValue::Number(
                value
                    .as_f64()
                    .ok_or_else(|| DatabaseError::Encode("unsupported RedDB JSON number".into()))?,
            )
        }
        Cell::String(value) => JsonValue::String(value),
        Cell::Array(values) => JsonValue::Array(values.into_iter().map(json_param).collect::<Result<_, _>>()?),
        Cell::Object(values) => JsonValue::Object(
            values
                .into_iter()
                .map(|(key, value)| json_param(value).map(|value| (key, value)))
                .collect::<Result<_, _>>()?,
        ),
    })
}

fn map_error(error: ClientError) -> DatabaseError {
    match error.code {
        ErrorCode::Network | ErrorCode::ClientClosed => DatabaseError::Database(ServerError {
            message: error.message,
            code: Some(error.code.to_string()),
            mysql_errno: None,
            constraint: None,
            routine: None,
            kind: ErrorKind::LostConnection,
        }),
        ErrorCode::Engine | ErrorCode::QueryError | ErrorCode::NotFound => {
            map_server_error(error.code.as_str(), error.message)
        }
        _ => DatabaseError::Protocol(error.to_string()),
    }
}

fn map_server_error(code: &str, message: String) -> DatabaseError {
    DatabaseError::Database(ServerError {
        message,
        code: Some(code.to_owned()),
        mysql_errno: None,
        constraint: None,
        routine: None,
        kind: ErrorKind::Other,
    })
}

#[derive(Debug)]
pub(crate) struct RedDbRow(Vec<(String, Cell)>);

impl RedDbRow {
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    pub(crate) fn column_names(&self) -> Vec<&str> {
        self.0.iter().map(|(name, _)| name.as_str()).collect()
    }

    pub(crate) fn check_position(&self, index: usize) -> Result<usize, DatabaseError> {
        self.0
            .get(index)
            .map(|_| index)
            .ok_or_else(|| DatabaseError::ColumnNotFound(index.to_string()))
    }

    pub(crate) fn column_index(&self, name: &str) -> Result<usize, DatabaseError> {
        self.0
            .iter()
            .position(|(column, _)| column == name)
            .ok_or_else(|| DatabaseError::ColumnNotFound(name.to_owned()))
    }

    fn cell(&self, index: usize) -> Result<&Cell, DatabaseError> {
        Ok(&self.0[self.check_position(index)?].1)
    }

    pub(crate) fn is_null(&self, index: usize) -> Result<bool, DatabaseError> {
        Ok(self.cell(index)?.is_null())
    }

    pub(crate) fn raw_column(&self, index: usize) -> crate::Result<crate::db::row::RawColumn<'_>> {
        match self.cell(index)? {
            Cell::String(text) => Ok(crate::db::row::RawColumn {
                type_name: "text",
                bytes: text.as_bytes(),
            }),
            other => {
                let kind = match other {
                    Cell::Null => "null",
                    Cell::Bool(_) => "boolean",
                    Cell::Number(_) => "number",
                    Cell::String(_) => "text",
                    Cell::Array(_) => "array",
                    Cell::Object(_) => "object",
                };
                Err(crate::error::fail(format!(
                    "can't read RedDB `{kind}` column as raw bytes"
                )))
            }
        }
    }

    fn decode<T: serde::de::DeserializeOwned>(&self, index: usize) -> crate::Result<T> {
        Ok(T::deserialize(self.cell(index)?)?)
    }

    pub(crate) fn decode_bool(&self, index: usize) -> crate::Result<bool> {
        self.decode(index)
    }
    pub(crate) fn decode_i64(&self, index: usize) -> crate::Result<i64> {
        if let Some(value) = self.cell(index)?.get("$int").and_then(Cell::as_str) {
            return Ok(value.parse()?);
        }
        self.decode(index)
    }
    pub(crate) fn decode_u64(&self, index: usize) -> crate::Result<u64> {
        let cell = self.cell(index)?;
        if let Some(value) = cell.get("$uint").or_else(|| cell.get("$int")).and_then(Cell::as_str) {
            return Ok(value.parse()?);
        }
        self.decode(index)
    }
    pub(crate) fn decode_f32(&self, index: usize) -> crate::Result<f32> {
        self.decode(index)
    }
    pub(crate) fn decode_f64(&self, index: usize) -> crate::Result<f64> {
        self.decode(index)
    }
    pub(crate) fn decode_string(&self, index: usize) -> crate::Result<String> {
        self.decode(index)
    }
    pub(crate) fn decode_bytes(&self, index: usize) -> crate::Result<Vec<u8>> {
        Ok(hex::decode(self.decode_string(index)?)?)
    }
    pub(crate) fn decode_uuid(&self, index: usize) -> crate::Result<Uuid> {
        Ok(self.decode_string(index)?.parse()?)
    }
    pub(crate) fn decode_decimal(&self, index: usize) -> crate::Result<Decimal> {
        let cell = self.cell(index)?;
        let text = cell.get("$decimal").and_then(Cell::as_str).or_else(|| cell.as_str());
        if let Some(value) = text {
            return Ok(value.parse()?);
        }
        Ok(cell.to_string().parse()?)
    }
    pub(crate) fn decode_date(&self, index: usize) -> crate::Result<Date> {
        if let Some(value) = self.cell(index)?.as_str() {
            return Ok(value.parse()?);
        }
        let days = self.decode_i64(index)?;
        Ok(Timestamp::from_second(
            days.checked_mul(86_400)
                .ok_or_else(|| crate::error::fail("RedDB date is out of range"))?,
        )?
        .to_zoned_datetime(jiff::tz::TimeZone::UTC)
        .date())
    }
    pub(crate) fn decode_time(&self, index: usize) -> crate::Result<Time> {
        if let Some(value) = self.cell(index)?.as_str() {
            return Ok(value.parse()?);
        }
        Ok(Timestamp::from_millisecond(self.decode_i64(index)?)?
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .time())
    }
    pub(crate) fn decode_datetime(&self, index: usize) -> crate::Result<DateTime> {
        if let Some(value) = self.cell(index)?.as_str()
            && let Ok(datetime) = value.parse()
        {
            return Ok(datetime);
        }
        Ok(self
            .decode_timestamp(index)?
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .datetime())
    }
    pub(crate) fn decode_timestamp(&self, index: usize) -> crate::Result<Timestamp> {
        if let Some(value) = self.cell(index)?.as_str() {
            return Ok(value.parse()?);
        }
        Ok(Timestamp::from_second(self.decode_i64(index)?)?)
    }
    pub(crate) fn decode_json<T: serde::de::DeserializeOwned>(&self, index: usize) -> crate::Result<T> {
        self.decode(index)
    }
    pub(crate) fn decode_vector(&self, index: usize) -> crate::Result<Vec<f32>> {
        self.decode(index)
    }

    pub(crate) fn value(&self, index: usize) -> crate::Result<Value<'static>> {
        let cell = self.cell(index)?;
        Ok(match cell {
            Cell::Null => Value::Text(None),
            Cell::Bool(value) => Value::Boolean(Some(*value)),
            Cell::Number(value) if value.is_i64() => Value::BigInteger(value.as_i64()),
            Cell::Number(value) if value.is_u64() => Value::UnsignedInteger(value.as_u64()),
            Cell::Number(value) => Value::Double(value.as_f64()),
            Cell::String(value) => Value::Text(Some(value.clone().into())),
            Cell::Object(value) if value.len() == 1 && value.contains_key("$int") => {
                Value::BigInteger(Some(self.decode_i64(index)?))
            }
            Cell::Object(value) if value.len() == 1 && value.contains_key("$uint") => {
                Value::UnsignedInteger(Some(self.decode_u64(index)?))
            }
            Cell::Object(value) if value.len() == 1 && value.contains_key("$decimal") => {
                Value::Decimal(Some(std::borrow::Cow::Owned(self.decode_decimal(index)?)))
            }
            value => Value::Json(Some(crate::db::EncodedJson(Ok(crate::db::value::JsonPayload::Value(
                value.clone(),
            ))))),
        })
    }
}

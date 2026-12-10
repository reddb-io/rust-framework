use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use tokio::sync::watch;

use super::driver::{ReserveUntil, is_stopped};
use super::{Driver, JobId, LEASE, QueueSizes, Reservation, ReservedJob};
use crate::clock::system_timestamp;
use crate::config::queue::{DatabaseFailedJobs, DatabaseQueue};
use crate::container::{Container, ContainerInternals as _};
use crate::db::{
    Builder, BuilderInternals as _, Condition, Connection, DatabaseManager, Driver as DatabaseDriver, Expr, Values,
    col, values,
};
use crate::error::Result;

/// How many jobs one `INSERT` adds at most, which keeps its bound values under every database's limit.
const BULK_ROWS: usize = 500;

pub(crate) struct Jobs {
    database: Arc<DatabaseManager>,
    connection: Option<String>,
    table: String,
}

impl Jobs {
    pub(crate) fn new(database: Arc<DatabaseManager>, config: &DatabaseQueue) -> Self {
        Self {
            database,
            connection: config.connection.clone(),
            table: config.table.clone(),
        }
    }

    fn table(&self) -> Result<Builder> {
        Ok(connection(&self.database, self.connection.as_deref())?.table(self.table.as_str()))
    }

    async fn reserve_first(&self, queues: &[String], stop: Option<&watch::Receiver<bool>>) -> Result<Option<Reserved>> {
        let connection = connection(&self.database, self.connection.as_deref())?;
        let table = Table(connection.table(self.table.as_str()));
        for queue in queues {
            if is_stopped(stop) {
                return Ok(None);
            }
            if let Some(job) = table.reserve(&connection, queue).await? {
                return Ok(Some(job));
            }
        }

        Ok(None)
    }
}

impl Driver for Jobs {
    type Job = Reserved;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> Result<()> {
        let now = system_timestamp();
        self.table()?
            .insert(job(queue, payload, later(now, delay), now))
            .await?;

        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> Result<Option<Reserved>> {
        self.reserve_first(queues, None).await
    }

    async fn clear(&self, queue: &str) -> Result<u64> {
        self.table()?.filter(col("queue").eq(queue)).delete().await
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> Result<()> {
        let table = self.table()?;
        let now = system_timestamp();
        let mut payloads = payloads.into_iter().peekable();
        while payloads.peek().is_some() {
            let rows: Vec<Values> = payloads
                .by_ref()
                .take(BULK_ROWS)
                .map(|payload| job(queue, payload, now, now))
                .collect();
            table.insert(rows).await?;
        }

        Ok(())
    }

    async fn sizes(&self, queue: &str) -> Result<Option<QueueSizes>> {
        let now = system_timestamp();
        let jobs = self.table()?.filter(col("queue").eq(queue)).use_write_connection();
        let pending = jobs.clone().filter(available(now));
        let delayed = jobs
            .clone()
            .filter(col("reserved_at").is_null() & col("available_at").gt(now));
        let reserved = jobs.filter(col("reserved_at").gt(lease_start(now)));

        Ok(Some(QueueSizes {
            pending: pending.count().await?,
            delayed: delayed.count().await?,
            reserved: reserved.count().await?,
            oldest_pending: pending.order_by("id").value::<Timestamp>("created_at").await?,
            approximate: false,
        }))
    }
}

impl ReserveUntil for Jobs {
    async fn reserve_until(&self, queues: &[String], stop: &mut watch::Receiver<bool>) -> Result<Option<Reserved>> {
        self.reserve_first(queues, Some(stop)).await
    }
}

fn job(queue: &str, payload: String, available_at: Timestamp, created_at: Timestamp) -> Values {
    values! {
        queue: queue,
        payload: payload,
        attempts: 0,
        available_at: available_at,
        created_at: created_at,
    }
}

/// Whether a worker can take a job now: it's past its delay and unreserved, or its reservation lapsed.
fn available(now: Timestamp) -> Condition {
    (col("reserved_at").is_null() & col("available_at").le(now)) | col("reserved_at").le(lease_start(now))
}

/// When a reservation made now would have to have started to still hold.
fn lease_start(now: Timestamp) -> Timestamp {
    now.checked_sub(LEASE).unwrap_or(Timestamp::MIN)
}

fn later(now: Timestamp, delay: Duration) -> Timestamp {
    now.checked_add(delay).unwrap_or(Timestamp::MAX)
}

#[derive(Clone)]
struct Table(Builder);

impl Table {
    /// The job with `id`, while it's on its `attempts`th attempt. A worker that claims it moves it to the next
    /// attempt, so a stale reservation matches nothing.
    fn attempt(&self, id: i64, attempts: i64) -> Builder {
        self.0.clone().filter(col("id").eq(id) & col("attempts").eq(attempts))
    }

    async fn reserve(&self, connection: &Connection, queue: &str) -> Result<Option<Reserved>> {
        let now = system_timestamp();
        match connection.driver() {
            DatabaseDriver::Postgres | DatabaseDriver::Sqlite => self.reserve_returning(queue, now).await,
            DatabaseDriver::MySql | DatabaseDriver::MariaDb => self.reserve_locked(connection, queue, now).await,
            DatabaseDriver::RedDb => Err(crate::error::fail(
                "the Laravel database queue does not support RedDB; use the native RedDB queue API",
            )),
        }
    }

    async fn reserve_returning(&self, queue: &str, now: Timestamp) -> Result<Option<Reserved>> {
        let next = self
            .0
            .clone()
            .select(["id"])
            .filter(col("queue").eq(queue) & available(now))
            .order_by("id")
            .limit(1)
            .skip_locked();
        let row: Option<(i64, String, String, i64)> = self
            .0
            .clone()
            .select(["id", "queue", "payload", "attempts"])
            .filter(col("id").eq(next))
            .update_returning_first(values! { attempts: col("attempts") + 1, reserved_at: now })
            .await?;

        Ok(row.map(|(id, queue, payload, attempts)| Reserved {
            table: self.clone(),
            id,
            queue,
            payload,
            attempts: count(attempts),
        }))
    }

    async fn reserve_locked(&self, connection: &Connection, queue: &str, now: Timestamp) -> Result<Option<Reserved>> {
        connection
            .transaction(async |_| {
                let row: Option<(i64, String, String, i64)> = self
                    .0
                    .clone()
                    .select(["id", "queue", "payload", "attempts"])
                    .filter(col("queue").eq(queue) & available(now))
                    .order_by("id")
                    .skip_locked()
                    .first()
                    .await?;
                let Some((id, queue, payload, attempts)) = row else {
                    return Ok(None);
                };

                let next_attempts = attempts + 1;
                self.0
                    .clone()
                    .filter(col("id").eq(id))
                    .update(values! { attempts: next_attempts, reserved_at: now })
                    .await?;

                Ok(Some(Reserved {
                    table: self.clone(),
                    id,
                    queue,
                    payload,
                    attempts: count(next_attempts),
                }))
            })
            .await
    }
}

pub(crate) struct Reserved {
    table: Table,
    id: i64,
    queue: String,
    payload: String,
    attempts: u32,
}

impl Reserved {
    fn reservation(&self) -> Builder {
        self.table.attempt(self.id, i64::from(self.attempts))
    }
}

impl ReservedJob for Reserved {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> Result<Reservation> {
        let renewed = self
            .reservation()
            .filter(!col("reserved_at").is_null())
            .update(values! { reserved_at: system_timestamp() })
            .await?;

        Ok(Reservation::held_if(renewed > 0))
    }

    async fn delete(&self) -> Result<Reservation> {
        let deleted = self.reservation().delete().await?;

        Ok(Reservation::held_if(deleted > 0))
    }

    async fn release(&self, delay: Duration) -> Result<Reservation> {
        let released = self
            .reservation()
            .update(values! {
                reserved_at: None::<Expr>,
                available_at: later(system_timestamp(), delay),
            })
            .await?;

        Ok(Reservation::held_if(released > 0))
    }
}

#[derive(Debug)]
pub(crate) struct FailedJob {
    pub(crate) id: JobId,
    pub(crate) connection: String,
    pub(crate) queue: String,
    pub(crate) payload: String,
    pub(crate) error: String,
    pub(crate) failed_at: Timestamp,
}

type FailedRow = (String, String, String, String, String, Timestamp);

pub(crate) struct Failed(Builder);

impl Failed {
    const COLUMNS: [&str; 6] = ["job_id", "connection", "queue", "payload", "error", "failed_at"];

    pub(crate) fn new(database: &DatabaseManager, config: &DatabaseFailedJobs) -> Result<Self> {
        let connection = connection(database, config.connection.as_deref())?;

        Ok(Self(connection.table(config.table.as_str())))
    }

    fn job(&self, id: JobId) -> Builder {
        self.0.clone().filter(col("job_id").eq(id.to_string()))
    }

    pub(crate) async fn record(&self, job: &FailedJob) -> Result<()> {
        self.forget(job.id).await?;
        self.0
            .insert(values! {
                job_id: job.id.to_string(),
                connection: job.connection.as_str(),
                queue: job.queue.as_str(),
                payload: job.payload.as_str(),
                error: job.error.as_str(),
                failed_at: job.failed_at,
            })
            .await?;

        Ok(())
    }

    pub(crate) async fn all(&self) -> Result<Vec<FailedJob>> {
        let rows: Vec<FailedRow> = self
            .0
            .clone()
            .select(Self::COLUMNS)
            .order_by(col("id").desc())
            .get()
            .await?;

        rows.into_iter().map(failed_job).collect()
    }

    pub(crate) async fn find(&self, id: JobId) -> Result<Option<FailedJob>> {
        let row: Option<FailedRow> = self
            .job(id)
            .select(Self::COLUMNS)
            .use_write_connection()
            .first()
            .await?;

        row.map(failed_job).transpose()
    }

    pub(crate) async fn forget(&self, id: JobId) -> Result<bool> {
        Ok(self.job(id).delete().await? > 0)
    }

    pub(crate) async fn flush(&self, before: Option<Timestamp>) -> Result<u64> {
        self.0
            .clone()
            .filter(before.map(|before| col("failed_at").lt(before)))
            .delete()
            .await
    }
}

fn failed_job((id, connection, queue, payload, error, failed_at): FailedRow) -> Result<FailedJob> {
    Ok(FailedJob {
        id: id
            .parse()
            .map_err(|error| crate::error::fail(format!("the failed job ID `{id}` isn't a job ID: {error}")))?,
        connection,
        queue,
        payload,
        error,
        failed_at,
    })
}

pub(crate) fn manager(services: &Container) -> Result<Arc<DatabaseManager>> {
    services
        .built::<DatabaseManager>()
        .ok_or_else(|| crate::error::fail("the database queue needs the database manager"))
}

pub(crate) fn connection(database: &DatabaseManager, name: Option<&str>) -> Result<Connection> {
    name.map_or_else(|| database.default_connection(), |name| database.connection(name))
}

fn count(value: i64) -> u32 {
    u32::try_from(value.max(0)).unwrap_or(u32::MAX)
}

#[cfg(all(test, feature = "database-sqlite"))]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use super::*;
    use crate::config::database::{ConnectionConfig, Database};

    async fn sqlite_jobs() -> (tempfile::TempDir, Jobs) {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Database {
            default: "sqlite".into(),
            ..Database::default()
        };
        let url = format!("sqlite://{}?mode=rwc", directory.path().join("queue.sqlite").display());
        config.add_connection("sqlite", ConnectionConfig::new(url));
        let database = Arc::new(DatabaseManager::new(&config, directory.path()));
        database
            .default_connection()
            .unwrap()
            .query(
                "CREATE TABLE jobs (id INTEGER PRIMARY KEY AUTOINCREMENT, queue VARCHAR(255) NOT NULL, \
                 payload TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, reserved_at DATETIME, \
                 available_at DATETIME NOT NULL, created_at DATETIME NOT NULL)",
            )
            .statement()
            .await
            .unwrap();

        (directory, Jobs::new(database, &DatabaseQueue::new()))
    }

    #[tokio::test]
    async fn a_renewal_landing_after_a_release_leaves_the_job_released() {
        let (_directory, jobs) = sqlite_jobs().await;
        let queues = ["default".to_owned()];

        jobs.push("default", "{}".into(), Duration::ZERO).await.unwrap();
        let reserved = jobs.reserve(&queues).await.unwrap().unwrap();
        assert_eq!(
            reserved.release(Duration::from_secs(600)).await.unwrap(),
            Reservation::Held
        );

        assert_eq!(
            reserved.renew().await.unwrap(),
            Reservation::Lost,
            "a released job has no reservation to renew"
        );
        let sizes = jobs.sizes("default").await.unwrap().unwrap();
        assert_eq!((sizes.reserved, sizes.delayed), (0, 1), "{sizes:?}");
    }

    #[tokio::test]
    async fn stopping_mid_reserve_returns_an_in_flight_claim() {
        let (_directory, jobs) = sqlite_jobs().await;
        let queues = ["default".to_owned()];
        jobs.push("default", r#"{"job":"in-flight"}"#.into(), Duration::ZERO)
            .await
            .unwrap();

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let reserved = {
            let mut reserve = pin!(jobs.reserve_until(&queues, &mut stop_rx));
            let first_poll = reserve.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            // Stop while the claiming query is in flight...
            stop_tx.send_replace(true);
            match first_poll {
                Poll::Ready(result) => result.unwrap(),
                Poll::Pending => reserve.await.unwrap(),
            }
        };
        let reserved = reserved.expect("an in-flight database claim must not be dropped on stop");
        assert_eq!(reserved.attempts(), 1);
        assert_eq!(reserved.payload(), r#"{"job":"in-flight"}"#);

        jobs.push("default", r#"{"job":"after-stop"}"#.into(), Duration::ZERO)
            .await
            .unwrap();
        assert!(jobs.reserve_until(&queues, &mut stop_rx).await.unwrap().is_none());
        let sizes = jobs.sizes("default").await.unwrap().unwrap();
        assert_eq!((sizes.pending, sizes.reserved), (1, 1), "{sizes:?}");
    }
}

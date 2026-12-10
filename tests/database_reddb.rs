use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::{self, AssertSqlSafe, DatabaseManager, Driver};

fn manager(uri: &str) -> DatabaseManager {
    let mut config = Database::default();
    config.add_connection("integration", ConnectionConfig::new(uri));
    DatabaseManager::new(&config, ".")
}

async fn exercise(uri: &str, name: &str, transactions: bool) -> laravel::Result<()> {
    let manager = manager(uri);
    let conn = manager.connection("integration")?;
    assert_eq!(conn.driver(), Driver::RedDb);

    let record_id = 9_007_199_254_740_993_i64;
    conn.schema()
        .create(name, |table| {
            table.big_integer("id").primary();
            table.string("name");
            table.json("settings").nullable();
        })
        .await?;
    if !conn.schema().has_table(name).await? {
        return Err(laravel::Error::msg(format!("table {name} missing after CREATE")));
    }
    let columns = conn.schema().columns(name).await?;
    assert!(columns.iter().any(|column| column.name == "settings"));

    let id = conn
        .query(AssertSqlSafe(format!(
            "INSERT INTO {name} (id, name, settings) VALUES ($1, $2, $3) RETURNING id"
        )))
        .bind(record_id)
        .bind("initial")
        .bind(db::Value::json(serde_json::json!({ "tag": ["native", 42] })))
        .insert_returning_as::<i64>()
        .await?;
    assert_eq!(id, Some(record_id));
    let selected_id = conn
        .table(name)
        .select(["id"])
        .filter(db::col("id").eq(record_id))
        .first::<i64>()
        .await?;
    assert_eq!(selected_id, Some(record_id));
    let label = conn
        .table(name)
        .select(["name"])
        .filter(db::col("id").eq(record_id))
        .first::<String>()
        .await?;
    assert_eq!(label.as_deref(), Some("initial"));
    let json = conn
        .table(name)
        .select(["settings"])
        .filter(db::col("id").eq(record_id))
        .first::<serde_json::Value>()
        .await?;
    assert_eq!(json, Some(serde_json::json!({ "tag": ["native", 42] })));

    let read = AssertSqlSafe(format!("SELECT name AS name FROM {name} WHERE id = $1"));
    let update = AssertSqlSafe(format!("UPDATE {name} SET name = $1 WHERE id = $2"));
    if transactions {
        let mut tx = conn.begin().await?;
        let mut nested = tx.begin().await?;
        assert_eq!(
            nested.query(update).bind("discarded").bind(record_id).update().await?,
            1
        );
        let changed = nested.query(read.clone()).bind(record_id).scalar::<String>().await?;
        assert_eq!(changed.as_deref(), Some("discarded"));
        nested.rollback().await?;
        tx.commit().await?;
        assert_eq!(
            conn.query(read).bind(record_id).scalar::<String>().await?.as_deref(),
            Some("initial")
        );
    } else {
        assert!(conn.begin().await.is_err());
        assert_eq!(conn.query(update).bind("changed").bind(record_id).update().await?, 1);
        assert_eq!(
            conn.query(read).bind(record_id).scalar::<String>().await?.as_deref(),
            Some("changed")
        );
    }
    assert_eq!(conn.table(name).filter(db::col("id").eq(record_id)).delete().await?, 1);
    conn.schema().drop(name).await?;
    conn.close().await;
    Ok(())
}

#[cfg(feature = "database-reddb-embedded")]
#[tokio::test]
async fn embedded_connections_support_queries_and_savepoints() -> laravel::Result<()> {
    exercise("memory://", "memory_integration", true).await?;
    exercise("tmp://", "temporary_integration", true).await
}

#[cfg(feature = "database-reddb-embedded")]
#[tokio::test]
async fn embedded_file_persists_and_dropped_transaction_releases_the_session() -> laravel::Result<()> {
    let temp = tempfile::tempdir()?;
    let uri = url::Url::from_file_path(temp.path().join("file.rdb"))
        .unwrap()
        .to_string();
    let source = manager(&uri);
    let conn = source.connection("integration")?;
    conn.query("CREATE TABLE saved (value INTEGER)").statement().await?;
    conn.query("INSERT INTO saved (value) VALUES (17)").insert().await?;
    let mut tx = conn.begin().await?;
    tx.query("INSERT INTO saved (value) VALUES (28)").insert().await?;
    drop(tx);
    let saved = conn.table("saved").select(["value"]).get::<i64>().await?;
    assert_eq!(saved, [17]);
    conn.close().await;
    let reopened = manager(&uri).connection("integration")?;
    assert_eq!(reopened.table("saved").select(["value"]).get::<i64>().await?, [17]);
    reopened.close().await;
    Ok(())
}

#[tokio::test]
async fn configured_remote_connections() -> laravel::Result<()> {
    let Ok(uris) = std::env::var("LARAVEL_REDDB_TEST_URLS") else {
        return Ok(());
    };
    let mut failed = Vec::new();
    for (i, uri) in uris.lines().map(str::trim).filter(|line| !line.is_empty()).enumerate() {
        let protocol = uri.split_once(':').unwrap().0;
        let transactions = !matches!(protocol, "http" | "https" | "grpc" | "grpcs");
        match exercise(uri, &format!("laravel_reddb_transport_{i}"), transactions).await {
            Ok(()) => eprintln!("{protocol}: passed"),
            Err(error) => failed.push(format!("{protocol}: {error:?}")),
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

#[cfg(feature = "database-reddb-embedded")]
#[laravel::model::model(table = "integration_notes")]
struct Note {
    id: i64,
    name: String,
}

#[cfg(feature = "database-reddb-embedded")]
#[tokio::test]
async fn a_model_uses_the_configured_reddb_connection() -> laravel::Result<()> {
    use laravel::model::create;

    let app_path = tempfile::tempdir()?;
    let app = laravel::Application::configure()
        .for_testing(app_path.path())
        .with_config(|config, _| {
            let mut database = Database::default();
            database.default = "integration".into();
            database.add_connection("integration", ConnectionConfig::new("memory://"));
            config.set(database);
        })
        .create();
    app.scope(async || {
        let connection = db::default_connection()?;
        connection
            .schema()
            .create("integration_notes", |table| {
                table.big_integer("id").primary();
                table.string("name");
            })
            .await?;
        let note = create!(Note { id: 42, name: "native" }).await?;
        assert_eq!(note.id, 42);
        assert_eq!(Note::find(42).await?.unwrap().name, "native");
        connection.close().await;
        Ok(())
    })
    .await
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
async fn postgres_urls_use_laravels_existing_driver() -> laravel::Result<()> {
    let Ok(uri) = std::env::var("LARAVEL_REDDB_PG_TEST_URL") else {
        return Ok(());
    };
    let conn = manager(&uri).connection("integration")?;
    assert_eq!(conn.driver(), Driver::Postgres);
    let result = conn
        .query("SELECT $1::bigint AS value")
        .bind(42_i64)
        .scalar::<i64>()
        .await?;
    assert_eq!(result, Some(42));
    conn.close().await;
    Ok(())
}

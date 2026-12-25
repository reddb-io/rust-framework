use std::time::Duration;

use laravel::Application;
use laravel::auth::{Auth, Authenticatable, Passwords, UserProvider};
use laravel::config::Env;
use laravel::config::database::{ConnectionConfig, Endpoint};
use laravel::config::session::Driver;
use laravel::crypt::{Cipher, Encrypter};
use laravel::db::{self, Connection, DatabaseManager};
use laravel::hash::PasswordHash;
use laravel::http::Request;
use laravel::http::middleware::PreventStaleDatabaseReads;
use laravel::lottery::Lottery;
use laravel::testing::MakesHttpRequests;
use laravel::time::ToSpan;
use serde_json::json;
use tokio::sync::Notify;

use crate::support::TempDir;

const TABLE: &str = "laravel_sessions";

/// Taylor, whose ID is 7 and whose email is `taylor@example.com`, is the only user.
#[derive(Default)]
struct Users;

#[derive(Clone)]
struct User;

impl Authenticatable for User {
    type Id = u64;

    fn auth_id(&self) -> u64 {
        7
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}

impl UserProvider for Users {
    type User = User;

    async fn find(&self, id: &u64) -> laravel::Result<Option<User>> {
        Ok((*id == 7).then_some(User))
    }

    async fn find_for_login(&self, email: &str) -> laravel::Result<Option<User>> {
        Ok((email == "taylor@example.com").then_some(User))
    }

    async fn update_password(&self, _: &User, _: &PasswordHash) -> laravel::Result<()> {
        Ok(())
    }

    async fn update_remember_token(&self, _: &User, _: &str) -> laravel::Result<()> {
        Ok(())
    }
}

/// Holds `/slow` requests after they've read the session, until the test releases them.
#[derive(Default)]
struct Gate {
    started: Notify,
    release: Notify,
}

fn create_table(connection: &Connection) -> String {
    let (payload, time) = match connection.driver() {
        db::Driver::MySql | db::Driver::MariaDb => ("MEDIUMTEXT", "DATETIME(6)"),
        _ => ("TEXT", "TIMESTAMP(6)"),
    };

    format!(
        "CREATE TABLE {TABLE} (id VARCHAR(255) NOT NULL PRIMARY KEY, user_id BIGINT NULL, \
         ip_address VARCHAR(45) NULL, user_agent TEXT NULL, payload {payload} NOT NULL, \
         last_activity {time} NOT NULL)"
    )
}

async fn application(connection: ConnectionConfig, lottery: Lottery) -> laravel::Result<Application> {
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.database.default = "app".into();
            config
                .database
                .add_connection("app", ConnectionConfig::new("sqlite::memory:"));
            config.database.add_connection("sessions", connection);
            config.session.driver = Driver::Database;
            config.session.connection = Some("sessions".into());
            config.session.table = TABLE.into();
            config.session.lottery = lottery;
        })
        .with_services(|app| {
            app.instance(Users);
            app.instance(Gate::default());
        })
        .with_auth(|auth, _| {
            auth.session::<Users>();
        })
        .with_middleware(|middleware, _| {
            middleware.trust_proxies(["10.0.0.0/8"]);
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                #[derive(serde::Deserialize, laravel::validation::Validate)]
                struct Remembered {
                    #[serde(default)]
                    name: String,
                }
                route.post("/remember", |request: Request| async move {
                    let session = request.session()?;
                    session.put("name", request.parse::<Remembered>()?.name);
                    Ok::<_, laravel::Error>(session.id())
                });
                route.get("/show", |request: Request| async move {
                    Ok::<_, laravel::Error>(laravel::http::Json(json!({
                        "id": request.session()?.id(),
                        "name": request.session()?.get::<String>("name"),
                    })))
                });
                route.get("/slow", |request: Request| async move {
                    let gate = laravel::resolve::<Gate>().await?;
                    gate.started.notify_one();
                    gate.release.notified().await;
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
                route.post("/login", |request: Request| async move {
                    let session = request.session()?;
                    session.regenerate()?;
                    Ok::<_, laravel::Error>(session.id())
                });
                route.post("/logout", |request: Request| async move {
                    let session = request.session()?;
                    session.invalidate()?;
                    Ok::<_, laravel::Error>(session.id())
                });
                route.post("/auth/login", |auth: Auth<User>, request: Request| async move {
                    auth.login(&User).await?;
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
                route.post("/auth/password", |auth: Auth<User>, request: Request| async move {
                    auth.update_password(&"new-password".into()).await?;
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
                route.post(
                    "/auth/reset",
                    |passwords: Passwords<User>, request: Request| async move {
                        let mut token = None;
                        passwords
                            .send_reset_link_with("taylor@example.com", async |_, sent| {
                                token = Some(sent);
                                Ok(())
                            })
                            .await?;
                        let token = token.expect("a reset token");
                        passwords
                            .reset("taylor@example.com", &token, &"new-password".into())
                            .await?;
                        Ok::<_, laravel::Error>(request.session()?.id())
                    },
                );
                route.post("/auth/logout", |auth: Auth<User>, request: Request| async move {
                    auth.logout().await?;
                    Ok::<_, laravel::Error>(request.session()?.id())
                });
            });
        })
        .create();

    let connection = sessions(&app).await?;
    connection
        .query(db::AssertSqlSafe(format!("DROP TABLE IF EXISTS {TABLE}")))
        .statement()
        .await?;
    connection
        .query(db::AssertSqlSafe(create_table(&connection)))
        .statement()
        .await?;

    Ok(app)
}

async fn sessions(app: &Application) -> laravel::Result<Connection> {
    app.resolve::<DatabaseManager>().await.connection("sessions")
}

fn sqlite(directory: &TempDir) -> ConnectionConfig {
    ConnectionConfig::new(format!(
        "sqlite://{}?mode=rwc",
        directory.join("sessions.sqlite").display()
    ))
}

const NEVER: Lottery = Lottery { wins: 0, out_of: 1 };
const ALWAYS: Lottery = Lottery { wins: 1, out_of: 1 };

async fn rows(app: &Application) -> laravel::Result<Vec<(String, laravel::time::Timestamp)>> {
    let rows = sessions(app)
        .await?
        .query(db::AssertSqlSafe(format!(
            "SELECT id, last_activity FROM {TABLE} ORDER BY id"
        )))
        .select()
        .await?;

    rows.iter()
        .map(|row| Ok((row.try_get(0_usize)?, row.try_get(1_usize)?)))
        .collect()
}

async fn identity(app: &Application, id: &str) -> laravel::Result<(Option<i64>, Option<String>, Option<String>)> {
    let connection = sessions(app).await?;
    let placeholder = match connection.driver() {
        db::Driver::Postgres | db::Driver::RedDb => "$1",
        _ => "?",
    };
    let row = connection
        .query(db::AssertSqlSafe(format!(
            "SELECT user_id, ip_address, user_agent FROM {TABLE} WHERE id = {placeholder}"
        )))
        .bind(id)
        .select_one()
        .await?
        .expect("the session is stored");

    Ok((row.try_get(0_usize)?, row.try_get(1_usize)?, row.try_get(2_usize)?))
}

async fn identity_contract(app: &Application) -> laravel::Result<()> {
    let first = app
        .post("/remember")
        .with_ip([10, 0, 0, 1])
        .header("x-forwarded-for", "203.0.113.7")
        .header("user-agent", "Mozilla/5.0 (Macintosh)")
        .json(json!({ "name": "Taylor" }))
        .await;
    let id = first.text();
    assert_eq!(
        identity(app, &id).await?,
        (None, Some("203.0.113.7".into()), Some("Mozilla/5.0 (Macintosh)".into()))
    );

    app.get("/show")
        .with_cookies_from(&first)
        .header("user-agent", "é".repeat(600))
        .await;
    assert_eq!(
        identity(app, &id).await?,
        (None, Some("127.0.0.1".into()), Some("é".repeat(500)))
    );

    app.get("/show").with_cookies_from(&first).await;
    assert_eq!(identity(app, &id).await?, (None, Some("127.0.0.1".into()), None));

    let login = app.post("/auth/login").with_cookies_from(&first).await;
    let login_id = login.text();
    assert_eq!(
        identity(app, &login_id).await?.0,
        Some(7),
        "the row records the logged-in user"
    );

    app.get("/show").with_cookies_from(&login).await;
    assert_eq!(
        identity(app, &login_id).await?.0,
        Some(7),
        "later requests keep the user"
    );

    let other_device = app.post("/auth/login").await.text();
    let guest = app.post("/remember").json(json!({ "name": "Abigail" })).await.text();
    let changed = app.post("/auth/password").with_cookies_from(&login).await;
    let changed_id = changed.text();
    let ids: Vec<String> = rows(app).await?.into_iter().map(|(id, _)| id).collect();
    assert!(
        !ids.contains(&other_device),
        "changing the password destroys the user's other sessions"
    );
    assert!(ids.contains(&guest), "other users' sessions are kept");
    assert_eq!(
        identity(app, &changed_id).await?.0,
        Some(7),
        "the current session is kept"
    );

    let guest_id = app.post("/auth/logout").with_cookies_from(&changed).await.text();
    assert_eq!(identity(app, &guest_id).await?.0, None, "logging out clears the user");

    let other_device = app.post("/auth/login").await.text();
    let reset_id = app.post("/auth/reset").await.text();
    let ids: Vec<String> = rows(app).await?.into_iter().map(|(id, _)| id).collect();
    assert!(
        !ids.contains(&other_device),
        "resetting the password from a guest's session destroys the user's sessions"
    );
    assert!(ids.contains(&reset_id), "the guest's session is kept");
    assert!(ids.contains(&guest_id), "other guests' sessions are kept");
    Ok(())
}

async fn session_contract(app: &Application) -> laravel::Result<()> {
    app.freeze_time();
    let first = app.post("/remember").json(json!({ "name": "Taylor" })).await;
    let id = first.text();

    app.get("/show")
        .with_cookies_from(&first)
        .await
        .assert_json(json!({ "id": id, "name": "Taylor" }));

    app.travel(Duration::from_secs(100 * 60));
    let second = app
        .post("/remember")
        .with_cookies_from(&first)
        .json(json!({ "name": "Abigail" }))
        .await;
    assert_eq!(second.text(), id, "the session keeps its ID");
    assert_eq!(rows(app).await?.len(), 1, "a session is updated in place");

    app.travel(Duration::from_secs(120 * 60));
    app.get("/show")
        .with_cookies_from(&second)
        .await
        .assert_json(json!({ "id": id, "name": "Abigail" }));

    // The cookie expires with the session, so send it by hand to check that the table expires the session too...
    let cookie = &app.config().session.cookie;
    let stale = second.cookie(cookie).expect("a session cookie");
    app.travel(Duration::from_secs(120 * 60 + 1));
    app.get("/show")
        .cookie(cookie, &stale)
        .await
        .assert_json_path("name", json!(null))
        .assert_json_path_where("id", |fresh: String| fresh != id);

    let third = app
        .post("/remember")
        .cookie(cookie, &stale)
        .json(json!({ "name": "Jess" }))
        .await;
    let login = app.post("/login").with_cookies_from(&third).await;
    let login_id = login.text();
    assert_ne!(login_id, id);
    let ids = rows(app).await?.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
    assert!(
        ids.contains(&login_id) && !ids.contains(&third.text()),
        "regenerating destroys the old ID's session"
    );
    app.get("/show")
        .with_cookies_from(&login)
        .await
        .assert_json(json!({ "id": login_id, "name": "Jess" }));

    let gate = app.resolve::<Gate>().await;
    let (_, new_id) = tokio::join!(app.get("/slow").with_cookies_from(&login), async {
        gate.started.notified().await;
        let new_id = app.post("/logout").with_cookies_from(&login).await.text();
        gate.release.notify_one();
        new_id
    });
    assert_ne!(new_id, login_id);
    let ids = rows(app).await?.into_iter().map(|(id, _)| id).collect::<Vec<_>>();
    assert!(
        ids.contains(&new_id) && !ids.contains(&login_id),
        "a request in flight during logout doesn't store the invalidated session again"
    );
    app.get("/show")
        .with_cookies_from(&login)
        .await
        .assert_json_path("name", json!(null))
        .assert_json_path_where("id", |fresh: String| fresh != login_id);
    app.get("/show")
        .with_cookies_from(&third)
        .await
        .assert_json_path("name", json!(null))
        .assert_json_path_where("id", |fresh: String| fresh != third.text());

    identity_contract(app).await
}

#[tokio::test]
async fn sqlite_keeps_sessions_in_the_table() -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite");
    let app = application(sqlite(&directory), NEVER).await?;

    session_contract(&app).await
}

#[rstest::rstest]
#[case(PreventStaleDatabaseReads::default(), 2)]
#[case(PreventStaleDatabaseReads::new(5.seconds()), 5)]
#[tokio::test]
async fn recent_writes_send_only_the_same_sessions_reads_to_the_writer(
    #[case] middleware: PreventStaleDatabaseReads,
    #[case] seconds: u64,
) -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite-replica");
    let writer = sqlite(&directory);
    let replica = format!("sqlite://{}?mode=rwc", directory.join("replica.sqlite").display());
    let mut primary = writer.clone();
    primary.read = Some(Endpoint::new(&replica));
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.database.default = "primary".into();
            config.database.add_connection("primary", primary);
            config.session.driver = Driver::Database;
            config.session.table = TABLE.into();
            config.session.lottery = ALWAYS;
        })
        .with_middleware(move |config, _| {
            config.web(|web| {
                web.append(middleware);
            });
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/post", || async {
                    let title = db::query!("SELECT title FROM posts WHERE id = 1")
                        .scalar::<String>()
                        .await?;
                    Ok::<_, laravel::Error>(title.unwrap())
                });
                route.post("/post", || async {
                    db::query!("UPDATE posts SET title = 'New title' WHERE id = 1")
                        .update()
                        .await?;
                    Ok::<_, laravel::Error>("Saved")
                });
            });
        })
        .create();

    let database = app.resolve::<DatabaseManager>().await;
    for (connection, title) in [(writer, "Writer title"), (ConnectionConfig::new(replica), "Old title")] {
        let connection = database.connect(connection)?;
        connection
            .query(db::AssertSqlSafe(create_table(&connection)))
            .statement()
            .await?;
        connection
            .query("CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT NOT NULL)")
            .statement()
            .await?;
        connection
            .query("INSERT INTO posts VALUES (1, ?)")
            .bind(title)
            .statement()
            .await?;
    }

    app.freeze_time();
    assert_eq!(app.get("/post").await.text(), "Old title");
    app.travel(3.hours());
    let first = app.get("/post").await;
    assert_eq!(first.text(), "Old title");
    assert_eq!(
        app.get("/post").with_cookies_from(&first).await.text(),
        "Old title",
        "pruning an expired session must not make a read-only request sticky"
    );

    let saved = app.post("/post").with_cookies_from(&first).await;
    assert_eq!(saved.text(), "Saved");
    assert_eq!(
        app.get("/post").await.text(),
        "Old title",
        "another session uses the replica"
    );

    app.travel(Duration::from_secs(seconds) - Duration::from_millis(1));
    let recent = app.get("/post").with_cookies_from(&saved).await;
    assert_eq!(
        recent.text(),
        "New title",
        "the session and post both come from the writer"
    );

    app.travel(Duration::from_millis(1));
    assert_eq!(
        app.get("/post").with_cookies_from(&recent).await.text(),
        "Old title",
        "reads and session saves must not extend the window"
    );
    Ok(())
}

#[tokio::test]
async fn rows_hold_the_session_json_and_its_last_activity() -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite-rows");
    let app = application(sqlite(&directory), NEVER).await?;
    app.travel_to("2026-10-12T12:00:00Z".parse::<laravel::time::Timestamp>()?);

    let id = app.post("/remember").json(json!({ "name": "Taylor" })).await.text();

    let row = sessions(&app)
        .await?
        .query(db::AssertSqlSafe(format!(
            "SELECT id, payload, last_activity FROM {TABLE}"
        )))
        .select_one()
        .await?
        .expect("the session is stored");
    let payload: serde_json::Value = serde_json::from_str(&row.try_get::<String>(1_usize)?)?;

    assert_eq!(row.try_get::<String>(0_usize)?, id);
    assert_eq!(payload["name"], "Taylor");
    assert_eq!(
        row.try_get::<laravel::time::Timestamp>(2_usize)?,
        "2026-10-12T12:00:00Z".parse::<laravel::time::Timestamp>()?
    );
    Ok(())
}

#[tokio::test]
async fn garbage_collection_deletes_only_expired_sessions() -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite-gc");
    let app = application(sqlite(&directory), ALWAYS).await?;
    app.freeze_time();

    app.post("/remember").json(json!({ "name": "Expired" })).await;
    app.travel(Duration::from_secs(60 * 60));
    let kept = app.post("/remember").json(json!({ "name": "Kept" })).await.text();
    app.travel(Duration::from_secs(60 * 60 + 1));

    let new = app.post("/remember").json(json!({ "name": "New" })).await.text();

    let mut expected = vec![kept, new];
    expected.sort();
    assert_eq!(
        rows(&app).await?.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

#[tokio::test]
async fn garbage_collection_follows_the_applications_lottery() -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite-gc-lottery");
    let app = application(sqlite(&directory), NEVER).await?;
    app.freeze_time();
    app.scope(async || Lottery::always_win()).await;

    app.post("/remember").json(json!({ "name": "Expired" })).await;
    app.travel(Duration::from_secs(3 * 60 * 60));
    let new = app.post("/remember").json(json!({ "name": "New" })).await.text();

    assert_eq!(
        rows(&app).await?.into_iter().map(|(id, _)| id).collect::<Vec<_>>(),
        [new]
    );
    Ok(())
}

#[tokio::test]
async fn invalid_table_names_stop_startup_and_missing_tables_fail_requests() -> laravel::Result<()> {
    let directory = TempDir::new("session-sqlite-invalid");
    let connection = sqlite(&directory);
    let invalid = Application::configure()
        .replace_env(Env::from_iter([
            ("SESSION_DRIVER", "database"),
            ("SESSION_TABLE", "sessions; DROP TABLE users"),
        ]))
        .try_create()
        .unwrap_err();
    assert!(invalid.to_string().contains("must be letters, digits and underscores"));

    let app = Application::configure()
        .replace_env(Env::from_iter([("SESSION_DRIVER", "database")]))
        .with_config(move |config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.database.add_connection("sqlite", connection);
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/", || async { "home" });
            });
        })
        .create();

    app.get("/").await.assert_status(500);
    Ok(())
}

#[cfg(feature = "database-postgres")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_POSTGRES_URL pointing to a disposable database"]
async fn postgres_keeps_sessions_in_the_table() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_POSTGRES_URL")?;
    let app = application(ConnectionConfig::new(url), NEVER).await?;
    session_contract(&app).await?;

    // A guest's user_id is a literal NULL, so it fits a UUID column too...
    sessions(&app)
        .await?
        .query(db::AssertSqlSafe(format!(
            "ALTER TABLE {TABLE} ALTER COLUMN user_id TYPE UUID USING NULL"
        )))
        .statement()
        .await?;

    let first = app.post("/remember").json(json!({ "name": "Taylor" })).await;
    let id = first.assert_ok().text();
    app.get("/show")
        .with_cookies_from(&first)
        .await
        .assert_json(json!({ "id": id, "name": "Taylor" }));
    let row = sessions(&app)
        .await?
        .query(db::AssertSqlSafe(format!(
            "SELECT user_id IS NULL FROM {TABLE} WHERE id = $1"
        )))
        .bind(id)
        .select_one()
        .await?
        .expect("the session is stored");
    assert!(row.try_get::<bool>(0_usize)?, "a guest's user_id is NULL");

    Ok(())
}

#[cfg(feature = "database-mysql")]
#[tokio::test]
#[ignore = "requires LARAVEL_TEST_MYSQL_URL pointing to a disposable database"]
async fn mysql_keeps_sessions_in_the_table() -> laravel::Result<()> {
    let url = std::env::var("LARAVEL_TEST_MYSQL_URL")?;
    let app = application(ConnectionConfig::new(url), NEVER).await?;

    session_contract(&app).await
}

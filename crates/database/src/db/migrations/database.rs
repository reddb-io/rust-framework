//! Drops every table and view in a database, for `migrate:fresh`.

use crate::Result;
use crate::db::{AssertSqlSafe, Connection, Driver};

/// Drop every view and table in the connection's database, including those no migration created.
/// Foreign keys between the tables don't stop the drop. On PostgreSQL, also drop materialized
/// views, foreign tables, functions, procedures, aggregates, types, domains, and sequences in the
/// schemas on the search path, except those an extension owns, so a schema dump can create them
/// again.
pub async fn drop_all(connection: &Connection) -> Result<()> {
    match connection.driver() {
        Driver::Postgres => drop_postgres(connection).await,
        Driver::RedDb => Err(crate::error::fail("migrate:fresh is unavailable on RedDB")),
        #[cfg(feature = "database-mysql")]
        Driver::MySql | Driver::MariaDb => drop_mysql(connection).await,
        #[cfg(feature = "database-sqlite")]
        Driver::Sqlite => drop_sqlite(connection).await,
        #[cfg_attr(
            all(feature = "database-mysql", feature = "database-sqlite"),
            expect(unreachable_patterns, reason = "every driver is enabled")
        )]
        _ => unreachable!("a connection's driver is always an enabled one"),
    }
}

async fn drop_postgres(connection: &Connection) -> Result<()> {
    let rows = connection
        .query(POSTGRES_OBJECTS)
        .use_write_connection()
        .select()
        .await?;
    let statements: Vec<String> = rows.iter().map(|row| row.try_get("statement")).collect::<Result<_>>()?;
    if statements.is_empty() {
        return Ok(());
    }
    connection
        .query(AssertSqlSafe(statements.join("; ")))
        .unprepared()
        .await?;
    Ok(())
}

#[cfg(feature = "database-mysql")]
async fn drop_mysql(connection: &Connection) -> Result<()> {
    let (views, tables) = objects(connection).await?;
    let mut statements = Vec::new();
    if !views.is_empty() {
        statements.push(format!("DROP VIEW {}", views.join(", ")));
    }
    if !tables.is_empty() {
        statements.push(format!("DROP TABLE {}", tables.join(", ")));
    }
    if statements.is_empty() {
        return Ok(());
    }

    // Foreign key checks are a session setting, so they're turned off and back on with the drop
    // on one physical connection...
    let mut lease = connection.lease().await?;
    let sql = format!("SET FOREIGN_KEY_CHECKS = 0; {}", statements.join("; "));
    let dropped = lease.execute_simple(&sql).await;
    let restored = lease.execute_simple("SET FOREIGN_KEY_CHECKS = 1").await;
    if dropped.is_ok() && restored.is_ok() {
        lease.mark_clean();
    }
    dropped?;
    restored?;
    Ok(())
}

#[cfg(feature = "database-sqlite")]
async fn drop_sqlite(connection: &Connection) -> Result<()> {
    let (views, tables) = objects(connection).await?;
    if views.is_empty() && tables.is_empty() {
        return Ok(());
    }

    // SQLite ignores `PRAGMA foreign_keys` inside a transaction, so this runs on one physical
    // connection outside any, and restores the setting it found. It drops one object per statement...
    let mut lease = connection.lease().await?;
    let row = lease
        .query_one("PRAGMA foreign_keys", &[], 6, false, false)
        .await?
        .ok_or_else(|| crate::error::fail("failed to read SQLite foreign_keys setting"))?;
    let enforced = crate::db::Row(row).try_get::<i64>(0)? != 0;
    lease.execute_simple("PRAGMA foreign_keys = OFF").await?;
    let drops = views
        .iter()
        .map(|view| format!("DROP VIEW {view}"))
        .chain(tables.iter().map(|table| format!("DROP TABLE {table}")));
    let mut dropped = Ok(());
    for statement in drops {
        dropped = lease.execute_simple(&statement).await.map(drop);
        if dropped.is_err() {
            break;
        }
    }
    let restored = if enforced {
        lease.execute_simple("PRAGMA foreign_keys = ON").await.map(drop)
    } else {
        Ok(())
    };
    if dropped.is_ok() && restored.is_ok() {
        lease.mark_clean();
    }
    restored?;
    dropped?;
    Ok(())
}

const POSTGRES_OBJECTS: &str = "\
    SELECT statement || ' CASCADE' AS statement FROM ( \
        SELECT CASE c.relkind WHEN 'm' THEN 1 WHEN 'v' THEN 2 WHEN 'r' THEN 3 WHEN 'p' THEN 3 ELSE 4 END AS rank, \
            CASE c.relkind \
                WHEN 'm' THEN 'DROP MATERIALIZED VIEW IF EXISTS ' \
                WHEN 'v' THEN 'DROP VIEW IF EXISTS ' \
                WHEN 'f' THEN 'DROP FOREIGN TABLE IF EXISTS ' \
                ELSE 'DROP TABLE IF EXISTS ' \
            END || quote_ident(n.nspname) || '.' || quote_ident(c.relname) AS statement \
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
        WHERE c.relkind IN ('m', 'v', 'r', 'p', 'f') AND n.nspname = ANY (current_schemas(false)) \
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e') \
        UNION ALL \
        SELECT 5, 'DROP ROUTINE IF EXISTS ' || quote_ident(n.nspname) || '.' || quote_ident(p.proname) \
            || '(' || pg_get_function_identity_arguments(p.oid) || ')' \
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace \
        WHERE p.prokind IN ('f', 'p', 'a', 'w') AND n.nspname = ANY (current_schemas(false)) \
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e') \
        UNION ALL \
        SELECT CASE t.typtype WHEN 'd' THEN 6 ELSE 7 END, \
            CASE t.typtype WHEN 'd' THEN 'DROP DOMAIN IF EXISTS ' ELSE 'DROP TYPE IF EXISTS ' END \
            || quote_ident(n.nspname) || '.' || quote_ident(t.typname) \
        FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace \
        WHERE n.nspname = ANY (current_schemas(false)) \
        AND (t.typtype IN ('e', 'd', 'r') \
            OR (t.typtype = 'c' AND (SELECT c.relkind FROM pg_class c WHERE c.oid = t.typrelid) = 'c')) \
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_type'::regclass AND d.objid = t.oid AND d.deptype = 'e') \
        UNION ALL \
        SELECT 8, 'DROP SEQUENCE IF EXISTS ' || quote_ident(n.nspname) || '.' || quote_ident(c.relname) \
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
        WHERE c.relkind = 'S' AND n.nspname = ANY (current_schemas(false)) \
        AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid \
            AND (d.deptype = 'e' OR (d.deptype IN ('a', 'i') AND d.refclassid = 'pg_class'::regclass))) \
    ) objects ORDER BY rank, statement";

#[cfg(any(feature = "database-mysql", feature = "database-sqlite"))]
async fn objects(connection: &Connection) -> Result<(Vec<String>, Vec<String>)> {
    let sql = match connection.driver() {
        Driver::Postgres | Driver::RedDb => unreachable!("PostgreSQL drops through `drop_postgres`"),
        Driver::MySql | Driver::MariaDb => {
            "SELECT CONCAT('`', REPLACE(table_name, '`', '``'), '`') AS name, table_type = 'VIEW' AS is_view \
             FROM information_schema.tables WHERE table_schema = DATABASE() \
             AND table_type IN ('BASE TABLE', 'SYSTEM VERSIONED', 'VIEW') ORDER BY name"
        }
        Driver::Sqlite => {
            "SELECT '\"' || REPLACE(name, '\"', '\"\"') || '\"' AS name, type = 'view' AS is_view \
             FROM pragma_table_list WHERE schema = 'main' AND type IN ('table', 'virtual', 'view') \
             AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name"
        }
    };
    let rows = connection.query(sql).use_write_connection().select().await?;
    let (mut views, mut tables) = (Vec::new(), Vec::new());
    for row in &rows {
        let name: String = row.try_get("name")?;
        if row.try_get::<i64>("is_view")? != 0 {
            views.push(name);
        } else {
            tables.push(name);
        }
    }

    Ok((views, tables))
}

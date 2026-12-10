# RedDB connections

Enable `database-reddb` on `laravel-rust` for a standalone RedDB server. Add `database-reddb-embedded` to run the RedDB engine in the Laravel process. Enable `database-postgres` independently to use the PostgreSQL wire protocol.

```toml
[dependencies]
laravel-rust = { path = "../laravel-reddb", features = ["database-reddb-embedded", "database-postgres"] }
```

With Laravel's environment-based database configuration, choose a connection name and its URL.

```dotenv
DB_CONNECTION=reddb
DATABASE_URL=red://127.0.0.1:5050
```

Use `ConnectionConfig::new(url)` to register additional named connections. Each Laravel connection uses the RedDB dialect selected by its URL. PostgreSQL URLs select Laravel's existing PostgreSQL driver.

| URL | Runtime and behavior |
| --- | --- |
| `red://`, `reds://` | Backend RedWire over TCP or TLS. Supports pinned SQL transactions. |
| `http://`, `https://`, `grpc://`, `grpcs://` | Backend REST or gRPC. Interactive SQL transactions are unavailable through this adapter. |
| `ws://`, `red+ws://`, `wss://`, `red+wss://` | RedWire through a WebSocket endpoint. The default path is `/redwire`. |
| `unix:///path/to/red.sock` | RedWire through a local Unix listener on Unix hosts. |
| `memory://`, `tmp://`, `file:///path/to/app.rdb` | Embedded engine. Laravel keeps a single connection open for each database. |
| `postgres://`, `postgresql://` | PostgreSQL wire. RedDB must have its PostgreSQL listener enabled. |

For WebSocket gateways, Laravel sends the HTTP(S) origin corresponding to the endpoint. Set `origin` in the URL query when the gateway expects a different origin. The connector accepts `token` for bearer authentication and `ca` for a private TLS certificate authority. It accepts `cert` and `key` together for client certificate authentication. The server or gateway must expose the RedWire WebSocket endpoint and allow the selected origin. For direct WSS on a RedDB build with the HTTPS upgrade fix, set `REDDB_WSS_ALLOWED_ORIGINS` to the allowed origins on the RedDB server. The published 1.52.0 build can use the `red ui` WebSocket bridge with a TLS gateway in front of it.

To accept a Unix socket connection, run the RedDB server with `--wire-bind unix:///path/to/red.sock` and use that URL as the Laravel connection address on the same host.

Use explicit integer keys, UUIDs, or ULIDs for schema-builder tables. RedDB exposes its own `rid` for records created without a Laravel-generated key. Laravel's `table.id()` shorthand assumes a database sequence and is unavailable in this driver. `cursor()` iterates over materialized results. For scalar reads from raw SQL, explicitly alias the projected column, for example SELECT name AS name. The query builder does this for named columns. The published RedDB 1.52.0 build emits `null` for `BIGINT` over gRPC. Use a RedDB build with the gRPC result encoder fix for `BIGINT` through gRPC, or use RedWire or HTTP with the published build. Schema dumps, `migrate:fresh`, and Laravel's SQL-backed queue are unavailable on native RedDB connections.

```rust
use laravel::db;

let connection = db::connection("reddb")?;
let names = connection.table("people")
    .select(["name"])
    .filter(db::col("active").eq(true))
    .get::<String>()
    .await?;
```

`laravel::db::reddb` re-exports the Rust SDK for direct document, KV, queue, and routing APIs. Its client opens a separate session. For browser access, use `@reddb-io/client/browser` over HTTP(S) or WebSocket. For a browser-local database, use `@reddb-io/browser` with in-memory or OPFS-backed storage. In Node.js, `@reddb-io/sdk` also supports local databases through a `red rpc --stdio` subprocess. Laravel's embedded feature runs the engine in the application process.

Run the integration tests with Cargo.

```sh
cargo test --no-default-features --features database-reddb-embedded,database-postgres --test database_reddb
```

Set `LARAVEL_REDDB_TEST_URLS` to a newline-separated list of URLs on disposable RedDB instances to exercise remote connections. The test creates and drops its own tables. Set `LARAVEL_REDDB_PG_TEST_URL` to also check Laravel's PostgreSQL driver against a RedDB PostgreSQL listener.

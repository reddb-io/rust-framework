//! The methods that read which tables, views, columns, indexes, foreign keys, and types a database
//! has.

use std::panic::Location;

use futures_util::future::BoxFuture;

use super::blueprint::{IndexRef, IntoColumns, IntoIndexName, ReferentialAction};
use super::{On, Schema};
use crate::Result;
use crate::db::identifier::{TableName, quote};
use crate::db::{Driver, Row};
use crate::error::ErrorInternals as _;

/// A table that [`Schema::tables`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Table {
    /// The table's name.
    pub name: String,
    /// The PostgreSQL schema, or the MySQL or MariaDB database, that holds the table. On SQLite,
    /// it is `main`.
    pub schema: String,
}

/// A column that [`Schema::columns`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Column {
    /// The column's name.
    pub name: String,
    /// The column's type as the database names it, such as `character varying(255)` on
    /// PostgreSQL and `varchar(255)` on MySQL.
    pub type_name: String,
    /// Whether the column allows NULL.
    pub nullable: bool,
    /// The column's default, as the SQL that the database reports.
    pub default: Option<String>,
    /// Whether the database generates the column's values from a sequence.
    pub auto_increment: bool,
    /// The column's comment, on PostgreSQL, MySQL, and MariaDB.
    pub comment: Option<String>,
}

/// An index or a primary key that [`Schema::indexes`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Index {
    /// The index's name. When a SQLite table's key is its `integer primary key` column, the
    /// primary key is named `primary`.
    pub name: String,
    /// The indexed columns, in order. An index on expressions, such as a PostgreSQL full-text
    /// index, has no columns here.
    pub columns: Vec<String>,
    /// Whether the index allows each value only once.
    pub unique: bool,
    /// Whether the index is the table's primary key.
    pub primary: bool,
}

impl Index {
    fn is(&self, index: &IndexRef) -> bool {
        match index {
            IndexRef::Name(name) => self.name.eq_ignore_ascii_case(name),
            IndexRef::Columns(columns) => self.columns == *columns,
        }
    }
}

/// A view that [`Schema::views`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct View {
    /// The view's name.
    pub name: String,
    /// The PostgreSQL schema, or the MySQL or MariaDB database, that holds the view. On SQLite, it
    /// is `main`.
    pub schema: String,
    /// The query that the view runs, as the database reports it. SQLite reports the whole
    /// `create view` statement.
    pub definition: String,
}

/// A foreign key that [`Schema::foreign_keys`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ForeignKey {
    /// The constraint's name. SQLite doesn't report one.
    pub name: Option<String>,
    /// The columns that reference another table, in order.
    pub columns: Vec<String>,
    /// The schema or database of the referenced table. On SQLite, it is the schema of the table
    /// that has the foreign key.
    pub foreign_schema: String,
    /// The referenced table.
    pub foreign_table: String,
    /// The referenced columns, in the same order as [`Self::columns`].
    pub foreign_columns: Vec<String>,
    /// What happens to a row when the row it references changes its key.
    pub on_update: ReferentialAction,
    /// What happens to a row when the row it references is deleted.
    pub on_delete: ReferentialAction,
}

/// A user-defined PostgreSQL type that [`Schema::types`] returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct UserType {
    /// The type's name.
    pub name: String,
    /// The schema the type is in.
    pub schema: String,
    /// The kind of type.
    pub kind: TypeKind,
}

/// What kind of type a [`UserType`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TypeKind {
    /// A type that an extension or C code defines.
    Base,
    /// A row type, from `create type .. as (..)`.
    Composite,
    /// A type that adds constraints to another type, from `create domain`.
    Domain,
    /// A list of labels, from `create type .. as enum (..)`.
    Enum,
    /// A range type, from `create type .. as range (..)`.
    Range,
    /// The multirange that PostgreSQL 14 and later creates with each range type.
    Multirange,
}

impl<'a> Schema<'a> {
    /// Return whether a table exists. A qualified name such as `"analytics.events"` looks in
    /// another PostgreSQL schema, MySQL database, or attached SQLite database.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_table(self, table: impl Into<String>) -> BoxFuture<'a, Result<bool>> {
        let location = Location::caller();
        let table = TableName::parse(&table.into());
        let mut on = self.on;
        Box::pin(async move {
            let driver = on.driver();
            if driver == Driver::RedDb {
                for row in on.query("SHOW TABLES".into()).at(location).select().await? {
                    if !row.try_get::<bool>("internal")?
                        && row.try_get::<String>("model")? == "table"
                        && row.try_get::<String>("name")? == reddb_table_name(&table)
                    {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
            let query = match driver {
                Driver::RedDb => unreachable!(),
                Driver::Postgres => on
                    .query("select count(*) from pg_class where oid = to_regclass($1) and relkind in ('r', 'p')".into())
                    .bind(table.quoted(driver)),
                Driver::MySql | Driver::MariaDb => on
                    .query(
                        "select count(*) from information_schema.tables where table_schema = coalesce(?, database()) \
                         and table_name = ? and table_type in ('BASE TABLE', 'SYSTEM VERSIONED')"
                            .into(),
                    )
                    .bind(table.schema.clone())
                    .bind(table.name.clone()),
                Driver::Sqlite => {
                    let master = format!("{}.sqlite_master", quote(driver, table.sqlite_schema()));
                    on.query(format!(
                        "select count(*) from {master} where type = 'table' and name = ? collate nocase"
                    ))
                    .bind(table.name.clone())
                }
            };
            let count = query.at(location).scalar::<i64>().await?;
            Ok(count.unwrap_or(0) > 0)
        })
    }

    /// Return whether a table has a column, ignoring case.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_column(self, table: impl Into<String>, column: impl Into<String>) -> BoxFuture<'a, Result<bool>> {
        self.has_columns(table, column.into())
    }

    /// Return whether a table has an index or a primary key that matches `index`. A name matches
    /// while ignoring case, and a list of columns matches an index on exactly those columns, in
    /// order.
    ///
    /// ```no_run
    /// # async fn example(db: &laravel::db::Connection) -> laravel::Result<()> {
    /// let named = db.schema().has_index("users", "users_email_unique").await?;
    /// let on_columns = db.schema().has_index("users", ["team_id", "created_at"]).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_index(self, table: impl Into<String>, index: impl IntoIndexName) -> BoxFuture<'a, Result<bool>> {
        let indexes = self.indexes(table);
        let index = index.into_index();
        Box::pin(async move { Ok(indexes.await?.iter().any(|other| other.is(&index))) })
    }

    /// Return whether a table has a unique index or a primary key that matches `index`. A name
    /// matches while ignoring case, and a list of columns matches an index on exactly those
    /// columns, in order.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_unique(self, table: impl Into<String>, index: impl IntoIndexName) -> BoxFuture<'a, Result<bool>> {
        let indexes = self.indexes(table);
        let index = index.into_index();
        Box::pin(async move {
            Ok(indexes
                .await?
                .iter()
                .any(|other| (other.unique || other.primary) && other.is(&index)))
        })
    }

    /// Return whether a table has every one of these columns, ignoring case.
    ///
    /// ```no_run
    /// # async fn example(db: &laravel::db::Connection) -> laravel::Result<()> {
    /// if !db.schema().has_columns("users", ["first_name", "last_name"]).await? {
    ///     // ...
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_columns(self, table: impl Into<String>, columns: impl IntoColumns) -> BoxFuture<'a, Result<bool>> {
        let existing = self.columns(table);
        let columns = columns.into_columns();
        Box::pin(async move {
            let existing = existing.await?;
            Ok(columns
                .iter()
                .all(|column| existing.iter().any(|other| other.name.eq_ignore_ascii_case(column))))
        })
    }

    /// Return whether a view exists, ignoring case. A qualified name such as
    /// `"analytics.daily_signups"` looks in another PostgreSQL schema or MySQL database.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn has_view(self, view: impl Into<String>) -> BoxFuture<'a, Result<bool>> {
        let location = Location::caller();
        let view = TableName::parse(&view.into());
        let mut on = self.on;
        Box::pin(async move {
            let views = views(&mut on, view.schema.as_deref(), location).await?;
            Ok(views.iter().any(|other| other.name.eq_ignore_ascii_case(&view.name)))
        })
    }

    /// Return the views, ordered by schema and name.
    ///
    /// On PostgreSQL, these are the views of the schemas on the search path. On MySQL and MariaDB,
    /// they are the views of the connection's database, and on SQLite, the views of the `main`
    /// database.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn views(self) -> BoxFuture<'a, Result<Vec<View>>> {
        let location = Location::caller();
        let mut on = self.on;
        Box::pin(async move { views(&mut on, None, location).await })
    }

    /// Return a table's foreign keys. SQLite doesn't report their names.
    ///
    /// ```no_run
    /// # async fn example(db: &laravel::db::Connection) -> laravel::Result<()> {
    /// use laravel::db::schema::ReferentialAction;
    ///
    /// let cascades = db
    ///     .schema()
    ///     .foreign_keys("posts")
    ///     .await?
    ///     .into_iter()
    ///     .any(|key| key.foreign_table == "users" && key.on_delete == ReferentialAction::Cascade);
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails. A table that doesn't exist has no foreign keys.
    #[track_caller]
    pub fn foreign_keys(self, table: impl Into<String>) -> BoxFuture<'a, Result<Vec<ForeignKey>>> {
        let location = Location::caller();
        let table = TableName::parse(&table.into());
        let mut on = self.on;
        Box::pin(async move {
            let driver = on.driver();
            let query = match driver {
                Driver::RedDb => {
                    return Err(crate::error::fail("foreign key inspection is unavailable on RedDB").at(location));
                }
                Driver::Postgres => on
                    .query(
                        "select c.conname as name, string_agg(la.attname, ',' order by k.ord) as columns, \
                         fn.nspname as foreign_schema, fc.relname as foreign_table, \
                         string_agg(fa.attname, ',' order by k.ord) as foreign_columns, \
                         c.confupdtype::text as on_update, c.confdeltype::text as on_delete \
                         from pg_constraint c join pg_class fc on fc.oid = c.confrelid \
                         join pg_namespace fn on fn.oid = fc.relnamespace \
                         join lateral unnest(c.conkey) with ordinality as k(num, ord) on true \
                         join pg_attribute la on la.attrelid = c.conrelid and la.attnum = k.num \
                         join pg_attribute fa on fa.attrelid = c.confrelid and fa.attnum = c.confkey[k.ord] \
                         where c.contype = 'f' and c.conrelid = to_regclass($1) \
                         group by c.conname, fn.nspname, fc.relname, c.confupdtype, c.confdeltype order by c.conname"
                            .into(),
                    )
                    .bind(table.quoted(driver)),
                Driver::MySql | Driver::MariaDb => on
                    .query(
                        "select kc.constraint_name as `name`, \
                         group_concat(kc.column_name order by kc.ordinal_position separator ',') as `columns`, \
                         kc.referenced_table_schema as `foreign_schema`, kc.referenced_table_name as `foreign_table`, \
                         group_concat(kc.referenced_column_name order by kc.ordinal_position separator ',') \
                         as `foreign_columns`, rc.update_rule as `on_update`, rc.delete_rule as `on_delete` \
                         from information_schema.key_column_usage kc join information_schema.referential_constraints rc \
                         on rc.constraint_schema = kc.constraint_schema and rc.constraint_name = kc.constraint_name \
                         where kc.table_schema = coalesce(?, database()) and kc.table_name = ? \
                         and kc.referenced_table_name is not null \
                         group by kc.constraint_name, kc.referenced_table_schema, kc.referenced_table_name, \
                         rc.update_rule, rc.delete_rule order by kc.constraint_name"
                            .into(),
                    )
                    .bind(table.schema.clone())
                    .bind(table.name.clone()),
                // SQLite numbers a table's foreign keys from the last one declared...
                Driver::Sqlite => on
                    .query(
                        "select null as name, group_concat(\"from\", ',') as columns, ?2 as foreign_schema, \
                         \"table\" as foreign_table, group_concat(\"to\", ',') as foreign_columns, on_update, on_delete \
                         from (select * from pragma_foreign_key_list(?1, ?2) order by id desc, seq) \
                         group by id, \"table\", on_update, on_delete order by id desc"
                            .into(),
                    )
                    .bind(table.name.clone())
                    .bind(table.sqlite_schema().to_owned()),
            };
            let rows = query.at(location).select().await?;
            rows.iter()
                .map(foreign_key)
                .collect::<Result<_>>()
                .map_err(|error| error.at(location))
        })
    }

    /// Return the user-defined types of the PostgreSQL schemas on the search path, such as enums
    /// and domains. The list leaves out the array type that PostgreSQL creates for each type.
    ///
    /// # Errors
    /// Returns an error when the query fails. Also returns an error on databases other than
    /// PostgreSQL, which have no user-defined types.
    #[track_caller]
    pub fn types(self) -> BoxFuture<'a, Result<Vec<UserType>>> {
        let location = Location::caller();
        let mut on = self.on;
        Box::pin(async move {
            if on.driver() != Driver::Postgres {
                return Err(crate::error::fail("only PostgreSQL has user-defined types").at(location));
            }
            let rows = on
                .query(
                    "select t.typname as name, n.nspname as schema, t.typtype::text as kind \
                     from pg_type t join pg_namespace n on n.oid = t.typnamespace \
                     left join pg_class c on c.oid = t.typrelid \
                     where (t.typrelid = 0 or c.relkind = 'c') and t.typtype <> 'p' \
                     and not (t.typinput = 'array_in'::regproc and t.typoutput = 'array_out'::regproc) \
                     and not exists (select 1 from pg_depend d where d.objid = t.oid and d.deptype = 'e') \
                     and n.nspname = any(current_schemas(false)) order by n.nspname, t.typname"
                        .into(),
                )
                .at(location)
                .select()
                .await?;
            rows.iter()
                .map(|row| {
                    let kind = match row.try_get::<String>("kind")?.as_str() {
                        "c" => TypeKind::Composite,
                        "d" => TypeKind::Domain,
                        "e" => TypeKind::Enum,
                        "r" => TypeKind::Range,
                        "m" => TypeKind::Multirange,
                        _ => TypeKind::Base,
                    };
                    Ok(UserType {
                        name: row.try_get("name")?,
                        schema: row.try_get("schema")?,
                        kind,
                    })
                })
                .collect::<Result<_>>()
                .map_err(|error: crate::Error| error.at(location))
        })
    }

    /// Return the tables, ordered by schema and name.
    ///
    /// On PostgreSQL, these are the tables of the schemas on the search path. On MySQL and MariaDB,
    /// they are the tables of the connection's database, and on SQLite, the tables of the `main`
    /// database.
    ///
    /// ```no_run
    /// # async fn example(db: &laravel::db::Connection) -> laravel::Result<()> {
    /// let names: Vec<String> = db
    ///     .schema()
    ///     .tables()
    ///     .await?
    ///     .into_iter()
    ///     .map(|table| table.name)
    ///     .collect();
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails.
    #[track_caller]
    pub fn tables(self) -> BoxFuture<'a, Result<Vec<Table>>> {
        let location = Location::caller();
        let mut on = self.on;
        Box::pin(async move {
            let sql = match on.driver() {
                Driver::RedDb => "SHOW TABLES",
                Driver::Postgres => {
                    "select c.relname as name, n.nspname as schema from pg_class c \
                     join pg_namespace n on n.oid = c.relnamespace \
                     where c.relkind in ('r', 'p') and n.nspname = any(current_schemas(false)) \
                     order by n.nspname, c.relname"
                }
                Driver::MySql | Driver::MariaDb => {
                    "select table_name as `name`, table_schema as `schema` from information_schema.tables \
                     where table_schema = database() and table_type in ('BASE TABLE', 'SYSTEM VERSIONED') \
                     order by table_name"
                }
                Driver::Sqlite => {
                    "select name, schema from pragma_table_list \
                     where schema = 'main' and type in ('table', 'virtual') \
                     and name not like 'sqlite\\_%' escape '\\' order by name"
                }
            };
            let rows = on.query(sql.into()).at(location).select().await?;
            if on.driver() == Driver::RedDb {
                let mut tables = Vec::new();
                for row in &rows {
                    if !row.try_get::<bool>("internal")? && row.try_get::<String>("model")? == "table" {
                        tables.push(Table {
                            name: row.try_get("name")?,
                            schema: String::new(),
                        });
                    }
                }
                return Ok(tables);
            }
            rows.iter()
                .map(|row| {
                    Ok(Table {
                        name: row.try_get("name")?,
                        schema: row.try_get("schema")?,
                    })
                })
                .collect::<Result<_>>()
                .map_err(|error: crate::Error| error.at(location))
        })
    }

    /// Return a table's columns, in order.
    ///
    /// ```no_run
    /// # async fn example(db: &laravel::db::Connection) -> laravel::Result<()> {
    /// for column in db.schema().columns("users").await? {
    ///     let null = if column.nullable { "null" } else { "not null" };
    ///
    ///     println!("{} {} {null}", column.name, column.type_name);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails. A table that doesn't exist has no columns.
    #[track_caller]
    pub fn columns(self, table: impl Into<String>) -> BoxFuture<'a, Result<Vec<Column>>> {
        let location = Location::caller();
        let table = TableName::parse(&table.into());
        let mut on = self.on;
        Box::pin(async move {
            let driver = on.driver();
            if driver == Driver::RedDb {
                let query = format!("DESCRIBE {}", quote(driver, &reddb_table_name(&table)));
                let rows = on.query(query).at(location).select().await?;
                return rows
                    .iter()
                    .map(|row| {
                        Ok(Column {
                            name: row.try_get("name")?,
                            type_name: row.try_get("type")?,
                            nullable: row.try_get("nullable")?,
                            default: row.try_get("default")?,
                            auto_increment: false,
                            comment: None,
                        })
                    })
                    .collect();
            }
            let query = match driver {
                Driver::RedDb => unreachable!(),
                Driver::Postgres => on
                    .query(
                        "select a.attname as name, format_type(a.atttypid, a.atttypmod) as type_name, \
                         (not a.attnotnull)::int as nullable, \
                         case when a.attgenerated = '' then pg_get_expr(d.adbin, d.adrelid) end as default_value, \
                         (a.attidentity <> '' or coalesce(pg_get_expr(d.adbin, d.adrelid) like 'nextval(%', false))::int \
                         as auto_increment, col_description(a.attrelid, a.attnum) as comment \
                         from pg_attribute a left join pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum \
                         where a.attrelid = to_regclass($1) and a.attnum > 0 and not a.attisdropped order by a.attnum"
                            .into(),
                    )
                    .bind(table.quoted(driver)),
                Driver::MySql | Driver::MariaDb => {
                    on.query(
                        "select column_name as `name`, column_type as `type_name`, (is_nullable = 'YES') as `nullable`, \
                         column_default as `default_value`, (extra like '%auto_increment%') as `auto_increment`, \
                         nullif(column_comment, '') as `comment` from information_schema.columns \
                         where table_schema = coalesce(?, database()) and table_name = ? order by ordinal_position"
                            .into(),
                    )
                    .bind(table.schema.clone())
                    .bind(table.name.clone())
                }
                Driver::Sqlite => {
                    let master = format!("{}.sqlite_master", quote(driver, table.sqlite_schema()));
                    on.query(format!(
                        "select name, type as type_name, (\"notnull\" = 0) as nullable, dflt_value as default_value, \
                         (pk = 1 and lower(type) = 'integer' and (select sql from {master} where type = 'table' \
                         and name = ?1 collate nocase) like '%autoincrement%') as auto_increment, null as comment \
                         from pragma_table_xinfo(?1, ?2) where hidden <> 1 order by cid"
                    ))
                    .bind(table.name.clone())
                    .bind(table.sqlite_schema().to_owned())
                }
            };
            let rows = query.at(location).select().await?;
            rows.iter()
                .map(|row| column(driver, row))
                .collect::<Result<_>>()
                .map_err(|error| error.at(location))
        })
    }

    /// Return a table's indexes and primary key, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns an error when the query fails. A table that doesn't exist has no indexes.
    #[track_caller]
    pub fn indexes(self, table: impl Into<String>) -> BoxFuture<'a, Result<Vec<Index>>> {
        let location = Location::caller();
        let table = TableName::parse(&table.into());
        let mut on = self.on;
        Box::pin(async move {
            let driver = on.driver();
            let mut indexes = indexes(&mut on, driver, &table, location).await?;
            if driver == Driver::Sqlite && !indexes.iter().any(|index| index.primary) {
                let primary = rowid_key(&mut on, &table, location).await?;
                if !primary.is_empty() {
                    indexes.push(Index {
                        name: "primary".into(),
                        columns: primary,
                        unique: true,
                        primary: true,
                    });
                    indexes.sort_by(|a, b| a.name.cmp(&b.name));
                }
            }

            Ok(indexes)
        })
    }
}

async fn indexes(
    on: &mut On<'_>,
    driver: Driver,
    table: &TableName,
    location: &'static Location<'static>,
) -> Result<Vec<Index>> {
    let query = match driver {
        Driver::RedDb => return Err(crate::error::fail("index inspection is unavailable on RedDB").at(location)),
        Driver::Postgres => on
            .query(
                "select ic.relname as name, (select string_agg(a.attname, ',' order by k.position) \
                 from unnest(i.indkey::int2[]) with ordinality as k(attnum, position) \
                 join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum) as columns, \
                 i.indisunique::int as is_unique, i.indisprimary::int as is_primary \
                 from pg_index i join pg_class ic on ic.oid = i.indexrelid \
                 where i.indrelid = to_regclass($1) order by ic.relname"
                    .into(),
            )
            .bind(table.quoted(driver)),
        Driver::MySql | Driver::MariaDb => {
            on.query(
                "select index_name as `name`, group_concat(column_name order by seq_in_index separator ',') as `columns`, \
                 (min(non_unique) = 0) as `is_unique`, (index_name = 'PRIMARY') as `is_primary` \
                 from information_schema.statistics where table_schema = coalesce(?, database()) and table_name = ? \
                 group by index_name order by index_name"
                    .into(),
            )
            .bind(table.schema.clone())
            .bind(table.name.clone())
        }
        Driver::Sqlite => {
            on.query(
                "select l.name as name, (select group_concat(name, ',') from \
                 (select name from pragma_index_info(l.name, ?2) order by seqno)) as columns, \
                 l.\"unique\" as is_unique, (l.origin = 'pk') as is_primary \
                 from pragma_index_list(?1, ?2) l order by l.name"
                    .into(),
            )
            .bind(table.name.clone())
            .bind(table.sqlite_schema().to_owned())
        }
    };
    let rows = query.at(location).select().await?;
    rows.iter()
        .map(|row| {
            let columns: Option<String> = row.try_get("columns")?;
            Ok(Index {
                name: row.try_get("name")?,
                columns: columns
                    .map(|columns| columns.split(',').map(str::to_owned).collect())
                    .unwrap_or_default(),
                unique: row.try_get::<i64>("is_unique")? != 0,
                primary: row.try_get::<i64>("is_primary")? != 0,
            })
        })
        .collect::<Result<_>>()
        .map_err(|error| error.at(location))
}

/// The columns of a SQLite primary key that's the table's rowid, which has no index of its own.
async fn rowid_key(on: &mut On<'_>, table: &TableName, location: &'static Location<'static>) -> Result<Vec<String>> {
    on.query("select name from pragma_table_xinfo(?, ?) where pk > 0 order by pk".into())
        .bind(table.name.clone())
        .bind(table.sqlite_schema().to_owned())
        .at(location)
        .select_as()
        .await
}

fn column(driver: Driver, row: &Row) -> Result<Column> {
    let mut default: Option<String> = row.try_get("default_value")?;
    // MariaDB reports a column without a default as defaulting to NULL...
    if driver == Driver::MariaDb && default.as_deref() == Some("NULL") {
        default = None;
    }

    Ok(Column {
        name: row.try_get("name")?,
        type_name: row.try_get("type_name")?,
        nullable: row.try_get::<i64>("nullable")? != 0,
        default,
        auto_increment: row.try_get::<Option<i64>>("auto_increment")?.unwrap_or(0) != 0,
        comment: row.try_get("comment")?,
    })
}

/// The views of `schema`, or of the PostgreSQL search path, the connection's MySQL or MariaDB
/// database, or the SQLite `main` database.
async fn views(on: &mut On<'_>, schema: Option<&str>, location: &'static Location<'static>) -> Result<Vec<View>> {
    let query = match on.driver() {
        Driver::RedDb => return Err(crate::error::fail("view inspection is unavailable on RedDB").at(location)),
        Driver::Postgres => on
            .query(
                "select viewname as name, schemaname as schema, definition from pg_views \
                 where coalesce(schemaname = $1::text, schemaname = any(current_schemas(false))) \
                 order by schemaname, viewname"
                    .into(),
            )
            .bind(schema.map(str::to_owned)),
        Driver::MySql | Driver::MariaDb => on
            .query(
                "select table_name as `name`, table_schema as `schema`, view_definition as `definition` \
                 from information_schema.views where table_schema = coalesce(?, database()) order by table_name"
                    .into(),
            )
            .bind(schema.map(str::to_owned)),
        Driver::Sqlite => {
            let schema = schema.unwrap_or("main");
            on.query(format!(
                "select name, ? as schema, sql as definition from {}.sqlite_master where type = 'view' order by name",
                quote(Driver::Sqlite, schema)
            ))
            .bind(schema.to_owned())
        }
    };
    let rows = query.at(location).select().await?;
    rows.iter()
        .map(|row| {
            Ok(View {
                name: row.try_get("name")?,
                schema: row.try_get("schema")?,
                definition: row.try_get::<Option<String>>("definition")?.unwrap_or_default(),
            })
        })
        .collect::<Result<_>>()
        .map_err(|error: crate::Error| error.at(location))
}

fn foreign_key(row: &Row) -> Result<ForeignKey> {
    let list = |column: &str| -> Result<Vec<String>> {
        Ok(row.try_get::<String>(column)?.split(',').map(str::to_owned).collect())
    };
    let action = |column: &str| -> Result<ReferentialAction> {
        let action: String = row.try_get(column)?;
        ReferentialAction::parse(&action)
            .ok_or_else(|| crate::error::fail(format!("unknown foreign key action `{action}`")))
    };
    Ok(ForeignKey {
        name: row.try_get("name")?,
        columns: list("columns")?,
        foreign_schema: row.try_get("foreign_schema")?,
        foreign_table: row.try_get("foreign_table")?,
        foreign_columns: list("foreign_columns")?,
        on_update: action("on_update")?,
        on_delete: action("on_delete")?,
    })
}

fn reddb_table_name(table: &TableName) -> String {
    match &table.schema {
        Some(schema) => format!("{schema}.{}", table.name),
        None => table.name.clone(),
    }
}

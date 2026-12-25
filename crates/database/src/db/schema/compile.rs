//! A compiler that turns schema changes into DDL. Each difference between dialects is a `match` on
//! the driver.
//!
//! DDL can't bind parameters, so values in defaults, checks, and generated columns become SQL
//! literals through [`Literal`].

use std::fmt::Write as _;

use super::Operation;
use super::blueprint::{
    Blueprint, ColumnDefinition, ColumnValue, Command, Deferral, ForeignKeyDefinition, IndexDefinition,
};
use super::blueprint::{IndexKind, IntegerSize, Lock, Position, TextSize, Type, index_name};
use super::sqlite::{Rebuild, Task};
use crate::Result;
use crate::db::builder::{Fragment, Parameters, render, search_language, sql_name};
use crate::db::identifier::{TableName, quote};
use crate::db::literal::escape;
use crate::db::{Condition, Driver, Expr, Literal, Value};

/// One step of a schema change. SQLite can't alter some things in place, so it changes them from
/// the table's current definition, which only the database knows.
#[derive(Debug)]
pub(crate) enum Step {
    Sql(String),
    Sqlite(Task),
}

pub(crate) fn plan(driver: Driver, operation: &Operation) -> Result<Vec<Step>> {
    let mut ddl = Ddl {
        driver,
        steps: Vec::new(),
    };
    match operation {
        Operation::Create(blueprint) => ddl.create(blueprint)?,
        Operation::Alter(blueprint) => ddl.alter(blueprint)?,
        Operation::Drop { table, if_exists } => {
            let sql = format!(
                "drop table {}{}",
                if *if_exists { "if exists " } else { "" },
                ddl.table(table)
            );
            ddl.sql(sql);
        }
        Operation::Rename { from, to } => {
            let sql = match driver {
                Driver::MySql | Driver::MariaDb => format!("rename table {} to {}", ddl.table(from), ddl.table(to)),
                Driver::RedDb | Driver::Postgres | Driver::Sqlite => {
                    format!("alter table {} rename to {}", ddl.table(from), ddl.quote(&to.name))
                }
            };
            ddl.sql(sql);
            // PostgreSQL names a primary key after its table, and `drop_primary` looks for that name...
            if driver == Driver::Postgres {
                let sql = format!(
                    "alter index if exists {} rename to {}",
                    ddl.index_in_schema(from, &format!("{}_pkey", from.name)),
                    ddl.quote(&format!("{}_pkey", to.name))
                );
                ddl.sql(sql);
            }
        }
        Operation::VectorExtension => match driver {
            Driver::RedDb => {}
            Driver::Postgres => ddl.sql("create extension if not exists vector".into()),
            Driver::MySql | Driver::MariaDb | Driver::Sqlite => {
                return Err(crate::error::fail("the vector extension is a PostgreSQL extension"));
            }
        },
    }

    Ok(ddl.steps)
}

struct Ddl {
    driver: Driver,
    steps: Vec<Step>,
}

impl Ddl {
    fn sql(&mut self, sql: String) {
        self.steps.push(Step::Sql(sql));
    }

    fn create(&mut self, blueprint: &Blueprint) -> Result<()> {
        if let Some(command) = blueprint.commands.iter().find(|command| !creates(command)) {
            return Err(crate::error::fail(format!(
                "`{}` can't run in `create`; use `alter`",
                command_name(command)
            )));
        }
        if let Some(column) = blueprint.columns.iter().find(|column| column.change) {
            return Err(crate::error::fail(format!(
                "`change` can't run in `create`, as on column `{}`",
                column.name
            )));
        }

        let mut definitions = Vec::new();
        for column in &blueprint.columns {
            definitions.push(self.column(column)?);
        }
        let primary = primary_key(blueprint);
        if !primary.is_empty() {
            definitions.push(format!("primary key ({})", self.columns(&primary)));
        }
        for foreign in foreign_keys(blueprint) {
            definitions.push(self.foreign(blueprint, foreign));
        }
        for command in &blueprint.commands {
            if let Command::Check { name, condition } = command {
                definitions.push(self.check(name, condition)?);
            }
        }

        let options = &blueprint.options;
        let mut sql = format!(
            "create {}table {} ({})",
            if options.temporary { "temporary " } else { "" },
            self.table(&blueprint.table),
            definitions.join(", ")
        );
        if self.is_mysql() {
            if let Some(charset) = &options.charset {
                let _ = write!(sql, " default character set {}", sql_name(charset)?);
            }
            if let Some(collation) = &options.collation {
                let _ = write!(sql, " collate {}", sql_name(collation)?);
            }
            if let Some(engine) = &options.engine {
                let _ = write!(sql, " engine = {}", sql_name(engine)?);
            }
            if let Some(comment) = &options.comment {
                let _ = write!(sql, " comment = {}", self.text(comment)?);
            }
        }
        self.sql(sql);

        self.after_columns(blueprint)?;
        for command in &blueprint.commands {
            if let Command::Index(index) = command
                && index.kind != IndexKind::Primary
            {
                self.add_index(blueprint, index)?;
            }
        }
        // MySQL and MariaDB write the comment into `create table`...
        if self.driver == Driver::Postgres
            && let Some(comment) = &options.comment
        {
            self.table_comment(blueprint, comment)?;
        }

        Ok(())
    }

    fn alter(&mut self, blueprint: &Blueprint) -> Result<()> {
        let options = &blueprint.options;
        if options.temporary || options.engine.is_some() || options.charset.is_some() || options.collation.is_some() {
            return Err(crate::error::fail(
                "`temporary`, `engine`, `charset`, and `collation` apply only to `create`",
            ));
        }
        if self.driver == Driver::Sqlite && needs_rebuild(blueprint) {
            return self.rebuild(blueprint);
        }

        for column in &blueprint.columns {
            if column.change {
                self.change_column(blueprint, column)?;
            } else {
                let keyword = if self.is_mysql() { "add" } else { "add column" };
                let mut sql = format!(
                    "alter table {} {keyword} {}",
                    self.table(&blueprint.table),
                    self.column(column)?
                );
                self.push_algorithm(&mut sql, column.instant, column.lock);
                self.sql(sql);
            }
        }
        self.after_columns(blueprint)?;
        for command in &blueprint.commands {
            self.command(blueprint, command)?;
        }
        if let Some(comment) = &options.comment {
            self.table_comment(blueprint, comment)?;
        }

        Ok(())
    }

    /// Statements that follow the columns: their starting values and PostgreSQL comments.
    fn after_columns(&mut self, blueprint: &Blueprint) -> Result<()> {
        for column in &blueprint.columns {
            if let Some(value) = column.starting_value {
                let table = self.table(&blueprint.table);
                match self.driver {
                    Driver::RedDb | Driver::Postgres => {
                        let sequence = sequence(self.driver, &blueprint.table, &column.name);
                        self.sql(format!("alter sequence {sequence} restart with {value}"));
                    }
                    Driver::MySql | Driver::MariaDb => {
                        self.sql(format!("alter table {table} auto_increment = {value}"))
                    }
                    Driver::Sqlite => {}
                }
            }
            // A changed column's definition replaces the old one whole, including its comment...
            if self.driver == Driver::Postgres && (column.comment.is_some() || column.change) {
                let comment = match &column.comment {
                    Some(comment) => self.text(comment)?,
                    None => "null".into(),
                };
                let sql = format!(
                    "comment on column {}.{} is {comment}",
                    self.table(&blueprint.table),
                    self.quote(&column.name),
                );
                self.sql(sql);
            }
        }

        Ok(())
    }

    fn command(&mut self, blueprint: &Blueprint, command: &Command) -> Result<()> {
        let table = self.table(&blueprint.table);
        match command {
            Command::Index(index) if index.kind == IndexKind::Primary => self.add_primary(blueprint, &index.columns),
            Command::Index(index) => self.add_index(blueprint, index)?,
            Command::Foreign(foreign) => self.add_foreign(blueprint, foreign),
            Command::Check { name, condition } => {
                let sql = format!("alter table {table} add {}", self.check(name, condition)?);
                self.sql(sql);
            }
            Command::DropColumns(drop) => match self.driver {
                Driver::RedDb | Driver::Postgres | Driver::MySql | Driver::MariaDb => {
                    let keyword = if self.is_mysql() { "drop" } else { "drop column" };
                    let drops: Vec<String> = drop
                        .columns
                        .iter()
                        .map(|column| format!("{keyword} {}", self.quote(column)))
                        .collect();
                    let mut sql = format!("alter table {table} {}", drops.join(", "));
                    self.push_algorithm(&mut sql, drop.instant, drop.lock);
                    self.sql(sql);
                }
                Driver::Sqlite => self.steps.push(Step::Sqlite(Task::DropColumns {
                    table: blueprint.table.clone(),
                    columns: drop.columns.clone(),
                })),
            },
            Command::RenameColumn { from, to } => {
                let sql = format!(
                    "alter table {table} rename column {} to {}",
                    self.quote(from),
                    self.quote(to)
                );
                self.sql(sql);
            }
            Command::DropPrimary => match self.driver {
                Driver::RedDb | Driver::Postgres => {
                    let name = self.quote(&format!("{}_pkey", blueprint.table.name));
                    self.sql(format!("alter table {table} drop constraint {name}"));
                }
                Driver::MySql | Driver::MariaDb => self.sql(format!("alter table {table} drop primary key")),
                Driver::Sqlite => unreachable!("SQLite rebuilds the table to drop its primary key"),
            },
            Command::DropIndex { kind, name } => {
                let sql = match (self.driver, kind) {
                    (Driver::Postgres, IndexKind::Unique) => {
                        format!("alter table {table} drop constraint {}", self.quote(name))
                    }
                    (Driver::MySql | Driver::MariaDb, _) => {
                        format!("alter table {table} drop index {}", self.quote(name))
                    }
                    (Driver::RedDb | Driver::Postgres | Driver::Sqlite, _) => {
                        format!("drop index {}", self.index_in_schema(&blueprint.table, name))
                    }
                };
                self.sql(sql);
            }
            Command::DropForeign(name) => {
                let sql = match self.driver {
                    Driver::RedDb | Driver::Postgres => {
                        format!("alter table {table} drop constraint {}", self.quote(name))
                    }
                    Driver::MySql | Driver::MariaDb => {
                        format!("alter table {table} drop foreign key {}", self.quote(name))
                    }
                    Driver::Sqlite => unreachable!("SQLite rebuilds the table to drop a foreign key"),
                };
                self.sql(sql);
            }
            Command::DropCheck(name) => {
                let sql = match self.driver {
                    Driver::MySql => format!("alter table {table} drop check {}", self.quote(name)),
                    Driver::RedDb | Driver::Postgres | Driver::MariaDb => {
                        format!("alter table {table} drop constraint {}", self.quote(name))
                    }
                    Driver::Sqlite => unreachable!("SQLite rebuilds the table to drop a check"),
                };
                self.sql(sql);
            }
            Command::RenameIndex { from, to } => match self.driver {
                Driver::RedDb | Driver::Postgres => {
                    let sql = format!(
                        "alter index {} rename to {}",
                        self.index_in_schema(&blueprint.table, from),
                        self.quote(to)
                    );
                    self.sql(sql);
                }
                Driver::MySql | Driver::MariaDb => {
                    let sql = format!(
                        "alter table {table} rename index {} to {}",
                        self.quote(from),
                        self.quote(to)
                    );
                    self.sql(sql);
                }
                Driver::Sqlite => self.steps.push(Step::Sqlite(Task::RenameIndex {
                    table: blueprint.table.clone(),
                    from: from.clone(),
                    to: to.clone(),
                })),
            },
        }

        Ok(())
    }

    /// SQLite rebuilds the table for the columns and constraints, then runs the other commands in place.
    fn rebuild(&mut self, blueprint: &Blueprint) -> Result<()> {
        let mut rebuild = Rebuild::new(blueprint.table.clone());
        for column in &blueprint.columns {
            let definition = self.column(column)?;
            if column.change {
                if matches!(column.value, Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_))) {
                    rebuild.generated.push(column.name.clone());
                }
                rebuild.changed.push((column.name.clone(), definition));
            } else {
                rebuild.added.push(definition);
            }
        }
        let primary = primary_key(blueprint);
        if !primary.is_empty() {
            rebuild
                .constraints
                .push(format!("primary key ({})", self.columns(&primary)));
        }
        for foreign in foreign_keys(blueprint) {
            rebuild.constraints.push(self.foreign(blueprint, foreign));
        }
        let mut in_place = Vec::new();
        for command in &blueprint.commands {
            match command {
                Command::Check { name, condition } => rebuild.constraints.push(self.check(name, condition)?),
                Command::DropPrimary => rebuild.drop_primary = true,
                Command::DropForeign(name) | Command::DropCheck(name) => rebuild.dropped.push(name.clone()),
                // The primary key and foreign keys are collected above...
                command if rebuilds(command) => {}
                command => in_place.push(command),
            }
        }
        self.steps.push(Step::Sqlite(Task::Rebuild(rebuild)));

        self.after_columns(blueprint)?;
        for command in in_place {
            self.command(blueprint, command)?;
        }

        Ok(())
    }

    fn change_column(&mut self, blueprint: &Blueprint, column: &ColumnDefinition) -> Result<()> {
        let table = self.table(&blueprint.table);
        match self.driver {
            Driver::MySql | Driver::MariaDb => {
                let mut sql = format!("alter table {table} modify {}", self.column(column)?);
                self.push_algorithm(&mut sql, column.instant, column.lock);
                self.sql(sql);
            }
            Driver::RedDb | Driver::Postgres => {
                if matches!(column.value, Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_))) {
                    return Err(crate::error::fail(format!(
                        "PostgreSQL can't change column `{}` into a generated column",
                        column.name
                    )));
                }
                let name = self.quote(&column.name);
                let mut clauses = vec![format!("alter column {name} type {}", self.change_type(column)?)];
                if let Some(collation) = &column.collation {
                    let _ = write!(clauses[0], " collate {}", self.quote(collation));
                }
                if let Some(using) = &column.using {
                    let _ = write!(clauses[0], " using {}", self.expr(using)?);
                }
                let nullability = if column.nullable {
                    "drop not null"
                } else {
                    "set not null"
                };
                clauses.push(format!("alter column {name} {nullability}"));
                match &column.value {
                    // PostgreSQL drops a default before it changes the type, and casts one it keeps...
                    Some(ColumnValue::Default(_) | ColumnValue::CurrentTimestamp) => {
                        clauses.push(format!("alter column {name} drop default"));
                        clauses.push(format!("alter column {name} set default {}", self.default(column)?));
                    }
                    Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_)) => unreachable!(),
                    // An auto-incrementing column's default draws from its sequence...
                    None if is_auto_increment(column) => {}
                    None => clauses.push(format!("alter column {name} drop default")),
                }
                // The check constraint that holds an enumeration's values is named after its column...
                if let Type::Enum(values) = &column.kind {
                    let check = self.quote(&format!("{}_{}_check", blueprint.table.name, column.name));
                    clauses.push(format!("drop constraint if exists {check}"));
                    clauses.push(format!(
                        "add constraint {check} check ({name} in ({}))",
                        self.list(values)?
                    ));
                }
                self.sql(format!("alter table {table} {}", clauses.join(", ")));
                // A serial column's sequence keeps the type it was created with, which caps the key...
                if let Type::Integer {
                    size: IntegerSize::Big,
                    auto_increment: true,
                    ..
                } = column.kind
                {
                    let sequence = sequence(self.driver, &blueprint.table, &column.name);
                    self.sql(format!("alter sequence {sequence} as bigint"));
                }
            }
            Driver::Sqlite => unreachable!("SQLite rebuilds the table to change a column"),
        }

        Ok(())
    }

    /// PostgreSQL's type for `alter column .. type`, where serial types don't exist.
    fn change_type(&self, column: &ColumnDefinition) -> Result<String> {
        match column.kind {
            Type::Integer { size, .. } => Ok(postgres_integer(size).into()),
            Type::Enum(_) => Ok("varchar(255)".into()),
            _ => self.column_type(column),
        }
    }

    fn add_primary(&mut self, blueprint: &Blueprint, columns: &[String]) {
        match self.driver {
            Driver::RedDb | Driver::Postgres | Driver::MySql | Driver::MariaDb => {
                let sql = format!(
                    "alter table {} add primary key ({})",
                    self.table(&blueprint.table),
                    self.columns(columns)
                );
                self.sql(sql);
            }
            Driver::Sqlite => unreachable!("SQLite rebuilds the table to add a primary key"),
        }
    }

    fn add_foreign(&mut self, blueprint: &Blueprint, foreign: &ForeignKeyDefinition) {
        let mut sql = format!(
            "alter table {} add {}",
            self.table(&blueprint.table),
            self.foreign(blueprint, foreign)
        );
        self.push_algorithm(&mut sql, false, foreign.lock);
        self.sql(sql);
    }

    /// Ask MySQL and MariaDB to change the table instantly, or with no more than `lock`.
    fn push_algorithm(&self, sql: &mut String, instant: bool, lock: Option<Lock>) {
        if !self.is_mysql() {
            return;
        }
        if instant {
            sql.push_str(", algorithm=instant");
        }
        if let Some(lock) = lock {
            let _ = write!(sql, ", lock={}", lock.sql());
        }
    }

    fn add_index(&mut self, blueprint: &Blueprint, index: &IndexDefinition) -> Result<()> {
        let name = match &index.name {
            Some(name) => name.clone(),
            None => index_name(&blueprint.table.to_string(), &index.columns, index.kind.suffix()),
        };
        let table = self.table(&blueprint.table);
        let quoted = self.quote(&name);
        let columns = self.columns(&index.columns);
        let concurrently = if index.online { "concurrently " } else { "" };
        let algorithm = match (&index.algorithm, index.kind) {
            (None, _) => None,
            (Some(algorithm), IndexKind::Index) => Some(sql_name(algorithm)?),
            (Some(_), _) => {
                return Err(crate::error::fail(format!(
                    "`algorithm` applies only to `index`, not to `{name}`"
                )));
            }
        };
        let mut sql = match (self.driver, index.kind) {
            (_, IndexKind::Primary) => unreachable!("primary keys aren't indexes here"),
            (Driver::RedDb, IndexKind::Unique | IndexKind::Index) => {
                let unique = if index.kind == IndexKind::Unique { "unique " } else { "" };
                format!("create {unique}index {quoted} on {table} ({columns})")
            }
            (Driver::RedDb, _) => return Err(crate::error::fail("use native RedDB DDL for this index type")),
            (Driver::Postgres, IndexKind::Unique) if index.online => {
                self.sql(format!(
                    "create unique index concurrently {quoted} on {table} ({columns})"
                ));
                format!("alter table {table} add constraint {quoted} unique using index {quoted}")
            }
            (Driver::Postgres, IndexKind::Unique) => {
                format!("alter table {table} add constraint {quoted} unique ({columns})")
            }
            (Driver::Postgres, IndexKind::Index) => {
                let using = algorithm
                    .map(|algorithm| format!("using {algorithm} "))
                    .unwrap_or_default();
                format!("create index {concurrently}{quoted} on {table} {using}({columns})")
            }
            (Driver::Postgres, IndexKind::FullText) => {
                let language = search_language(index.language.as_deref())?;
                let vectors: Vec<String> = index
                    .columns
                    .iter()
                    .map(|column| format!("to_tsvector('{language}', coalesce({}, ''))", self.quote(column)))
                    .collect();
                format!(
                    "create index {concurrently}{quoted} on {table} using gin (({}))",
                    vectors.join(" || ")
                )
            }
            (Driver::Postgres, IndexKind::Spatial) => {
                format!("create index {concurrently}{quoted} on {table} using gist ({columns})")
            }
            (Driver::Postgres, IndexKind::Vector) => {
                format!("create index {concurrently}{quoted} on {table} using hnsw ({columns} vector_cosine_ops)")
            }
            (Driver::MySql | Driver::MariaDb, IndexKind::Unique) => {
                format!("alter table {table} add unique {quoted}({columns})")
            }
            (Driver::MySql | Driver::MariaDb, IndexKind::Index) => {
                let using = algorithm
                    .map(|algorithm| format!(" using {algorithm}"))
                    .unwrap_or_default();
                format!("alter table {table} add index {quoted}({columns}){using}")
            }
            (Driver::MySql | Driver::MariaDb, IndexKind::FullText) => {
                format!("alter table {table} add fulltext {quoted}({columns})")
            }
            (Driver::MySql | Driver::MariaDb, IndexKind::Spatial) => {
                format!("alter table {table} add spatial index {quoted}({columns})")
            }
            (Driver::MariaDb, IndexKind::Vector) => {
                format!("alter table {table} add vector index {quoted}({columns}) distance=cosine")
            }
            (Driver::MySql | Driver::Sqlite, IndexKind::Vector) => return Err(vector_error()),
            (Driver::Sqlite, IndexKind::Unique | IndexKind::Index) => {
                let unique = if index.kind == IndexKind::Unique { "unique " } else { "" };
                format!(
                    "create {unique}index {} on {} ({columns})",
                    self.index_in_schema(&blueprint.table, &name),
                    self.quote(&blueprint.table.name)
                )
            }
            (Driver::Sqlite, IndexKind::FullText) => {
                return Err(crate::error::fail(
                    "full-text indexes run on PostgreSQL, MySQL, and MariaDB, not SQLite",
                ));
            }
            (Driver::Sqlite, IndexKind::Spatial) => {
                return Err(crate::error::fail("spatial indexes don't run on SQLite"));
            }
        };
        self.push_algorithm(&mut sql, false, index.lock);
        self.sql(sql);

        Ok(())
    }

    fn foreign(&self, blueprint: &Blueprint, foreign: &ForeignKeyDefinition) -> String {
        let name = match &foreign.name {
            Some(name) => name.clone(),
            None => index_name(&blueprint.table.to_string(), &foreign.columns, "foreign"),
        };
        let mut sql = format!(
            "constraint {} foreign key ({}) references {} ({})",
            self.quote(&name),
            self.columns(&foreign.columns),
            self.table(&foreign.table),
            self.columns(&foreign.references)
        );
        if let Some(action) = foreign.on_delete {
            let _ = write!(sql, " on delete {}", action.sql());
        }
        if let Some(action) = foreign.on_update {
            let _ = write!(sql, " on update {}", action.sql());
        }
        match (self.driver, foreign.deferral) {
            (Driver::MySql | Driver::MariaDb, _) | (_, None) => {}
            (_, Some(Deferral::Deferrable)) => sql.push_str(" deferrable"),
            (_, Some(Deferral::InitiallyDeferred)) => sql.push_str(" deferrable initially deferred"),
        }

        sql
    }

    fn check(&self, name: &str, condition: &Condition) -> Result<String> {
        Ok(format!(
            "constraint {} check ({})",
            self.quote(name),
            self.fragment(Fragment::Condition(condition), true)?
        ))
    }

    fn table_comment(&mut self, blueprint: &Blueprint, comment: &str) -> Result<()> {
        let table = self.table(&blueprint.table);
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                let sql = format!("comment on table {table} is {}", self.text(comment)?);
                self.sql(sql);
            }
            Driver::MySql | Driver::MariaDb => {
                let sql = format!("alter table {table} comment = {}", self.text(comment)?);
                self.sql(sql);
            }
            Driver::Sqlite => {}
        }

        Ok(())
    }

    /// A column's definition: its name, type, and modifiers.
    fn column(&self, column: &ColumnDefinition) -> Result<String> {
        if let Some(misuse) = &column.misuse {
            return Err(crate::error::fail(misuse.clone()));
        }
        let generated = matches!(column.value, Some(ColumnValue::Stored(_) | ColumnValue::Virtual(_)));
        let auto_increment = is_auto_increment(column);
        if column.starting_value.is_some() && !auto_increment {
            return Err(crate::error::fail(format!(
                "`starting_value` needs an auto-incrementing column; add `auto_increment` to column `{}`",
                column.name
            )));
        }
        if column.using.is_some() && !column.change {
            return Err(crate::error::fail(format!(
                "`using` converts the values of a column that `change` changes; add `change` to column `{}`",
                column.name
            )));
        }
        let mut sql = format!("{} {}", self.quote(&column.name), self.column_type(column)?);

        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                if let Some(collation) = &column.collation {
                    let _ = write!(sql, " collate {}", self.quote(collation));
                }
                if !generated && (self.driver != Driver::RedDb || !column.nullable) {
                    sql.push_str(if column.nullable { " null" } else { " not null" });
                }
                self.push_value(&mut sql, column)?;
                if auto_increment {
                    sql.push_str(" primary key");
                }
            }
            Driver::MySql | Driver::MariaDb => {
                if let Some(charset) = &column.charset {
                    let _ = write!(sql, " character set {}", sql_name(charset)?);
                }
                if let Some(collation) = &column.collation {
                    let _ = write!(sql, " collate {}", sql_name(collation)?);
                }
                if !generated {
                    sql.push_str(if column.nullable { " null" } else { " not null" });
                }
                self.push_value(&mut sql, column)?;
                if column.on_update_current {
                    let _ = write!(sql, " on update {}", current_timestamp(self.driver, &column.kind));
                }
                if column.invisible {
                    sql.push_str(" invisible");
                }
                // A changed column keeps the table's primary key, so naming it again would define two...
                if auto_increment {
                    sql.push_str(if column.change {
                        " auto_increment"
                    } else {
                        " auto_increment primary key"
                    });
                }
                if let Some(comment) = &column.comment {
                    let _ = write!(sql, " comment {}", self.text(comment)?);
                }
                match &column.position {
                    Some(Position::First) => sql.push_str(" first"),
                    Some(Position::After(after)) => {
                        let _ = write!(sql, " after {}", self.quote(after));
                    }
                    None => {}
                }
            }
            Driver::Sqlite => {
                if auto_increment {
                    sql.push_str(" primary key autoincrement");
                }
                if !generated {
                    sql.push_str(if column.nullable { " null" } else { " not null" });
                }
                if let Some(collation) = &column.collation {
                    let _ = write!(sql, " collate {}", sql_name(collation)?);
                }
                self.push_value(&mut sql, column)?;
            }
        }

        Ok(sql)
    }

    /// Write the column's default, or the expression that generates it.
    fn push_value(&self, sql: &mut String, column: &ColumnDefinition) -> Result<()> {
        match &column.value {
            None => {}
            Some(ColumnValue::Default(_) | ColumnValue::CurrentTimestamp) => {
                let _ = write!(sql, " default {}", self.default(column)?);
            }
            Some(ColumnValue::Stored(expr)) => {
                let _ = write!(sql, " generated always as ({}) stored", self.expr(expr)?);
            }
            Some(ColumnValue::Virtual(expr)) => {
                let _ = write!(sql, " generated always as ({}) virtual", self.expr(expr)?);
            }
        }

        Ok(())
    }

    /// A value becomes a literal, and another expression is parenthesized, which every database
    /// reads as an expression default. MySQL takes only expression defaults on text, binary, and
    /// JSON columns, so it parenthesizes their literals too.
    fn default(&self, column: &ColumnDefinition) -> Result<String> {
        let expr = match &column.value {
            Some(ColumnValue::Default(expr)) => expr,
            Some(ColumnValue::CurrentTimestamp) => return Ok(current_timestamp(self.driver, &column.kind)),
            _ => unreachable!("only defaults have a default"),
        };
        let literal = expr.is_value();
        let text_like = matches!(
            column.kind,
            Type::Text(_)
                | Type::Json
                | Type::Jsonb
                | Type::Binary { length: None, .. }
                | Type::Geometry
                | Type::Geography
        );
        let expression_only = self.driver == Driver::MySql && text_like;
        // MariaDB keeps a literal default as the column's value, except on text-like columns...
        let sql = self.fragment(Fragment::Expr(expr), !literal || text_like)?;

        Ok(if literal && !expression_only {
            sql
        } else {
            format!("({sql})")
        })
    }

    fn column_type(&self, column: &ColumnDefinition) -> Result<String> {
        let unsupported = |driver: &str| {
            crate::error::fail(format!(
                "{} columns don't run on {driver}, as column `{}`",
                column.kind.name(),
                column.name
            ))
        };
        let sql = match self.driver {
            Driver::RedDb => match &column.kind {
                Type::Integer {
                    auto_increment: true, ..
                } => {
                    return Err(crate::error::fail(
                        "RedDB requires an explicit key or its native rid; use a non-incrementing column",
                    ));
                }
                Type::Integer { size, .. } => postgres_integer(*size).into(),
                Type::Char(_) | Type::String(_) | Type::Text(_) | Type::Ulid => "text".into(),
                Type::Boolean => "boolean".into(),
                Type::Float(_) | Type::Double => "double".into(),
                Type::Decimal { total, places } => format!("decimal({total}, {places})"),
                Type::Json | Type::Jsonb => "json".into(),
                Type::Date => "date".into(),
                Type::DateTime { .. } | Type::Timestamp { .. } => "timestamp".into(),
                Type::Time { time_zone: false, .. } => "time".into(),
                Type::Year => "integer".into(),
                Type::Binary { .. } => "blob".into(),
                Type::Uuid => "uuid".into(),
                Type::IpAddress | Type::MacAddress => "text".into(),
                Type::Vector(dimensions) => format!("vector({dimensions})"),
                _ => return Err(unsupported("RedDB")),
            },
            Driver::Postgres => match &column.kind {
                Type::Char(length) => format!("char({length})"),
                Type::String(length) => format!("varchar({length})"),
                Type::Text(_) => "text".into(),
                Type::Integer {
                    size,
                    auto_increment: true,
                    ..
                } => match size {
                    IntegerSize::Tiny | IntegerSize::Small => "smallserial",
                    IntegerSize::Medium | IntegerSize::Integer => "serial",
                    IntegerSize::Big => "bigserial",
                }
                .into(),
                Type::Integer { size, .. } => postgres_integer(*size).into(),
                Type::Float(precision) => format!("float({precision})"),
                Type::Double => "double precision".into(),
                Type::Decimal { total, places } => format!("decimal({total}, {places})"),
                Type::Boolean => "boolean".into(),
                Type::Enum(values) => format!(
                    "varchar(255) check ({} in ({}))",
                    self.quote(&column.name),
                    self.list(values)?
                ),
                Type::Set(_) => return Err(unsupported("PostgreSQL")),
                Type::Json => "json".into(),
                Type::Jsonb => "jsonb".into(),
                Type::Date => "date".into(),
                Type::DateTime { precision } => format!("timestamp({precision}) without time zone"),
                Type::Timestamp { precision, time_zone } => {
                    format!(
                        "timestamp({precision}) {} time zone",
                        if *time_zone { "with" } else { "without" }
                    )
                }
                Type::Time { precision, time_zone } => {
                    format!(
                        "time({precision}) {} time zone",
                        if *time_zone { "with" } else { "without" }
                    )
                }
                Type::Year => "integer".into(),
                Type::Binary { .. } => "bytea".into(),
                Type::Uuid => "uuid".into(),
                // A `Ulid` binds as text, and PostgreSQL compares a `char(26)` column with text...
                // as text, which no index on the column serves. A `varchar(26)` uses its index...
                Type::Ulid => "varchar(26)".into(),
                Type::IpAddress => "inet".into(),
                Type::MacAddress => "varchar(17)".into(),
                Type::Geometry => "geometry".into(),
                Type::Geography => "geography(geometry, 4326)".into(),
                Type::Vector(dimensions) => format!("vector({dimensions})"),
                Type::Raw(definition) => definition.as_str().into(),
            },
            Driver::MySql | Driver::MariaDb => match &column.kind {
                Type::Char(length) => format!("char({length})"),
                Type::String(length) => format!("varchar({length})"),
                Type::Text(size) => match size {
                    TextSize::Tiny => "tinytext",
                    TextSize::Text => "text",
                    TextSize::Medium => "mediumtext",
                    TextSize::Long => "longtext",
                }
                .into(),
                Type::Integer { size, unsigned, .. } => {
                    let name = match size {
                        IntegerSize::Tiny => "tinyint",
                        IntegerSize::Small => "smallint",
                        IntegerSize::Medium => "mediumint",
                        IntegerSize::Integer => "int",
                        IntegerSize::Big => "bigint",
                    };
                    if *unsigned {
                        format!("{name} unsigned")
                    } else {
                        name.into()
                    }
                }
                Type::Float(precision) => format!("float({precision})"),
                Type::Double => "double".into(),
                Type::Decimal { total, places } => format!("decimal({total}, {places})"),
                Type::Boolean => "tinyint(1)".into(),
                Type::Enum(values) => format!("enum({})", self.list(values)?),
                Type::Set(values) => format!("set({})", self.list(values)?),
                Type::Json | Type::Jsonb => "json".into(),
                Type::Date => "date".into(),
                Type::DateTime { precision } | Type::Timestamp { precision, .. } => {
                    with_precision("datetime", *precision)
                }
                Type::Time { precision, .. } => with_precision("time", *precision),
                Type::Year => "year".into(),
                Type::Binary {
                    length: None,
                    fixed: true,
                } => {
                    return Err(crate::error::fail(format!(
                        "`fixed` needs a `length`, as on column `{}`",
                        column.name
                    )));
                }
                Type::Binary { length: None, .. } => "blob".into(),
                Type::Binary {
                    length: Some(length),
                    fixed,
                } => format!("{}binary({length})", if *fixed { "" } else { "var" }),
                Type::Uuid if self.driver == Driver::MariaDb => "uuid".into(),
                Type::Uuid => "char(36)".into(),
                Type::Ulid => "char(26)".into(),
                Type::IpAddress => "varchar(45)".into(),
                Type::MacAddress => "varchar(17)".into(),
                Type::Geometry => "geometry".into(),
                Type::Geography if self.driver == Driver::MariaDb => "geometry ref_system_id=4326".into(),
                Type::Geography => "geometry srid 4326".into(),
                Type::Vector(dimensions) if self.driver == Driver::MariaDb => format!("vector({dimensions})"),
                Type::Vector(_) => return Err(vector_error()),
                Type::Raw(definition) => definition.as_str().into(),
            },
            Driver::Sqlite => match &column.kind {
                Type::Char(_) | Type::String(_) | Type::Uuid | Type::Ulid | Type::IpAddress | Type::MacAddress => {
                    "varchar".into()
                }
                Type::Text(_) | Type::Json | Type::Jsonb => "text".into(),
                Type::Integer { .. } | Type::Year => "integer".into(),
                Type::Float(_) => "float".into(),
                Type::Double => "double".into(),
                Type::Decimal { .. } => "numeric".into(),
                Type::Boolean => "tinyint(1)".into(),
                Type::Enum(values) => format!(
                    "varchar check ({} in ({}))",
                    self.quote(&column.name),
                    self.list(values)?
                ),
                Type::Set(_) => return Err(unsupported("SQLite")),
                Type::Date => "date".into(),
                Type::DateTime { .. } | Type::Timestamp { .. } => "datetime".into(),
                Type::Time { .. } => "time".into(),
                Type::Binary { .. } => "blob".into(),
                Type::Geometry | Type::Geography => "geometry".into(),
                Type::Vector(_) => return Err(vector_error()),
                Type::Raw(definition) => definition.as_str().into(),
            },
        };

        Ok(sql)
    }

    fn list(&self, values: &[String]) -> Result<String> {
        let literals: Vec<String> = values.iter().map(|value| self.text(value)).collect::<Result<_>>()?;
        Ok(literals.join(", "))
    }

    /// A string literal for comments and enumeration values, where MySQL and MariaDB take only a
    /// quoted string.
    fn text(&self, text: &str) -> Result<String> {
        match self.driver {
            Driver::MySql | Driver::MariaDb => quoted(text).ok_or_else(|| {
                crate::error::fail(format!(
                    "MySQL and MariaDB comments and enumeration values can't contain `\\` or NUL, as in `{text}`"
                ))
            }),
            Driver::RedDb | Driver::Postgres | Driver::Sqlite => {
                Ok(escape(self.driver, Literal::from(text))?.as_str().to_owned())
            }
        }
    }

    fn expr(&self, expr: &Expr) -> Result<String> {
        self.fragment(Fragment::Expr(expr), true)
    }

    /// The SQL of a fragment with its values as literals. `expression` says whether the database
    /// stores the fragment as an expression, as it does a check, rather than as a value.
    fn fragment(&self, fragment: Fragment<'_>, expression: bool) -> Result<String> {
        let mut literals = Literals {
            error: None,
            expression,
        };
        let sql = render(self.driver, fragment, &mut literals)?;
        match literals.error {
            Some(error) => Err(error),
            None => Ok(sql),
        }
    }

    fn quote(&self, name: &str) -> String {
        quote(self.driver, name)
    }

    fn table(&self, table: &TableName) -> String {
        table.quoted(self.driver)
    }

    /// An index's name, qualified with its table's schema, where PostgreSQL and SQLite look for it.
    fn index_in_schema(&self, table: &TableName, name: &str) -> String {
        table.in_schema(self.driver, name)
    }

    fn columns(&self, columns: &[String]) -> String {
        columns
            .iter()
            .map(|column| self.quote(column))
            .collect::<Vec<_>>()
            .join(", ")
    }

    const fn is_mysql(&self) -> bool {
        matches!(self.driver, Driver::MySql | Driver::MariaDb)
    }
}

/// Writes every value as a literal, keeping the first value that has none.
struct Literals {
    error: Option<crate::Error>,
    expression: bool,
}

impl Parameters for Literals {
    fn write(&mut self, driver: Driver, sql: &mut String, value: Value<'static>) {
        let written = literal(value).and_then(|literal| match (driver, literal) {
            (Driver::MariaDb, Literal::Text(text)) if self.expression => expression_text(&text),
            (_, Literal::Integer(value)) if !self.expression => Ok(value.to_string()),
            (_, Literal::Float(value)) if !self.expression && value.is_finite() => Ok(value.to_string()),
            (_, literal) => Ok(escape(driver, literal)?.as_str().to_owned()),
        });
        match written {
            Ok(literal) => sql.push_str(&literal),
            Err(error) => {
                self.error.get_or_insert(error);
            }
        }
    }
}

/// Text in an expression that MariaDB stores, such as a check. MariaDB stores it as SQL that it
/// prints from the parsed expression, and it prints text written as `_utf8mb4 X'..'` without
/// escaping it, so a `'` in the text breaks the statement and a `\` starts an escape. It prints a
/// quoted string correctly.
fn expression_text(text: &str) -> Result<String> {
    quoted(text).ok_or_else(|| {
        crate::error::fail(format!(
            "MariaDB stores checks, generated columns, and the defaults of text and JSON columns as \
                 expressions, which can't contain text with `\\` or NUL, as in `{text}`"
        ))
    })
}

/// Text as a MySQL or MariaDB quoted string. They read a backslash in one by the session's
/// `NO_BACKSLASH_ESCAPES` mode, so text with one, or with NUL, has no single meaning there.
fn quoted(text: &str) -> Option<String> {
    (!text.contains(['\\', '\0'])).then(|| format!("'{}'", text.replace('\'', "''")))
}

/// Values without a literal of their own, such as dates and decimals, are written as text, which
/// each database converts to the column's type.
fn literal(value: Value<'static>) -> Result<Literal<'static>> {
    Ok(match value {
        Value::Boolean(value) => value.map_or(Literal::Null, Literal::Boolean),
        Value::SmallInteger(value) => value.map_or(Literal::Null, |value| Literal::Integer(value.into())),
        Value::Integer(value) => value.map_or(Literal::Null, |value| Literal::Integer(value.into())),
        Value::BigInteger(value) => value.map_or(Literal::Null, Literal::Integer),
        Value::UnsignedInteger(value) => value.map_or(Literal::Null, Literal::Unsigned),
        Value::Real(value) => value.map_or(Literal::Null, |value| Literal::Float(value.into())),
        Value::Double(value) => value.map_or(Literal::Null, Literal::Float),
        Value::Text(value) => value.map_or(Literal::Null, Literal::Text),
        Value::Binary(value) => value.map_or(Literal::Null, Literal::Binary),
        Value::Decimal(value) => value.map_or(Literal::Null, |value| Literal::Text(value.to_string().into())),
        value => match value.to_json_value()? {
            serde_json::Value::Null => Literal::Null,
            serde_json::Value::String(text) => Literal::Text(text.into()),
            json => Literal::Text(json.to_string().into()),
        },
    })
}

fn current_timestamp(driver: Driver, kind: &Type) -> String {
    match (driver, kind) {
        (Driver::MySql | Driver::MariaDb, Type::Date) => "(curdate())".into(),
        (Driver::MySql | Driver::MariaDb, Type::Time { .. }) => "(curtime())".into(),
        (_, Type::Date) => "current_date".into(),
        (_, Type::Time { .. }) => "current_time".into(),
        (Driver::MySql | Driver::MariaDb, Type::DateTime { precision } | Type::Timestamp { precision, .. })
            if *precision > 0 =>
        {
            format!("current_timestamp({precision})")
        }
        _ => "current_timestamp".into(),
    }
}

/// The sequence PostgreSQL creates for a serial column, in its table's schema.
fn sequence(driver: Driver, table: &TableName, column: &str) -> String {
    table.in_schema(driver, &format!("{}_{column}_seq", table.name))
}

const fn postgres_integer(size: IntegerSize) -> &'static str {
    match size {
        IntegerSize::Tiny | IntegerSize::Small => "smallint",
        IntegerSize::Medium | IntegerSize::Integer => "integer",
        IntegerSize::Big => "bigint",
    }
}

fn with_precision(name: &str, precision: u8) -> String {
    if precision > 0 {
        format!("{name}({precision})")
    } else {
        name.into()
    }
}

const fn is_auto_increment(column: &ColumnDefinition) -> bool {
    matches!(
        column.kind,
        Type::Integer {
            auto_increment: true,
            ..
        }
    )
}

/// The primary key's columns, in order.
fn primary_key(blueprint: &Blueprint) -> Vec<String> {
    blueprint
        .commands
        .iter()
        .flat_map(|command| match command {
            Command::Index(index) if index.kind == IndexKind::Primary => index.columns.clone(),
            _ => Vec::new(),
        })
        .collect()
}

fn foreign_keys(blueprint: &Blueprint) -> impl Iterator<Item = &ForeignKeyDefinition> {
    blueprint.commands.iter().filter_map(|command| match command {
        Command::Foreign(foreign) => Some(foreign),
        _ => None,
    })
}

/// Whether SQLite has to rebuild the table, because the blueprint changes a column or a constraint,
/// or adds a column that `add column` can't add to a table with rows.
fn needs_rebuild(blueprint: &Blueprint) -> bool {
    blueprint
        .columns
        .iter()
        .any(|column| column.change || !adds_in_place(column))
        || blueprint.commands.iter().any(rebuilds)
}

/// Whether SQLite has to rebuild the table to run `command`.
fn rebuilds(command: &Command) -> bool {
    matches!(
        command,
        Command::Foreign(_)
            | Command::Check { .. }
            | Command::DropPrimary
            | Command::DropForeign(_)
            | Command::DropCheck(_)
    ) || matches!(command, Command::Index(index) if index.kind == IndexKind::Primary)
}

/// Whether SQLite's `add column` takes the column when the table has rows: it fills them with a
/// constant default, and computes only virtual columns.
fn adds_in_place(column: &ColumnDefinition) -> bool {
    match &column.value {
        Some(ColumnValue::Default(expr)) => expr.is_value(),
        Some(ColumnValue::CurrentTimestamp | ColumnValue::Stored(_)) => false,
        Some(ColumnValue::Virtual(_)) | None => true,
    }
}

/// Whether `create` can run the command.
const fn creates(command: &Command) -> bool {
    matches!(command, Command::Index(_) | Command::Foreign(_) | Command::Check { .. })
}

const fn command_name(command: &Command) -> &'static str {
    match command {
        Command::Index(_) => "index",
        Command::Foreign(_) => "foreign",
        Command::Check { .. } => "check",
        Command::DropColumns(_) => "drop_column",
        Command::RenameColumn { .. } => "rename_column",
        Command::DropPrimary => "drop_primary",
        Command::DropIndex { .. } => "drop_index",
        Command::DropForeign(_) => "drop_foreign",
        Command::DropCheck(_) => "drop_check",
        Command::RenameIndex { .. } => "rename_index",
    }
}

fn vector_error() -> crate::Error {
    crate::error::fail("vector columns run only on PostgreSQL with pgvector and on MariaDB 11.7 or later")
}

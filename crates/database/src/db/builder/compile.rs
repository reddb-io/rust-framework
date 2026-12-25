//! A single-pass compiler that turns statement trees into SQL and bindings. Each difference
//! between dialects is a `match` on the driver.

use std::fmt::Write as _;
use std::sync::Arc;

use super::expr::{
    Aggregate, Arithmetic, Case, ColumnName, ColumnRef, Condition, ConditionKind, Escape, Expr, ExprKind, Function,
    JsonKey, JsonPath, List, Operator, Order, Raw, RawPart, Search, SearchMode, Selection, Source, SourceKind, Target,
    Values, excluded, union_alias,
};
use super::{Direction, JoinKind, Lock, Select, Strength, Wait};
use crate::Result;
use crate::db::driver::error::UPSERT_MISMATCH;
use crate::db::identifier::push_quoted;
use crate::db::{Driver, Value};

/// A text vector binding awaiting embedding right before the query executes.
#[derive(Clone, Debug)]
pub(crate) struct PendingVector {
    pub(crate) index: usize,
    pub(crate) text: Arc<str>,
    pub(crate) for_query: bool,
}

/// The SQL text of a query and its bindings in placeholder order, which
/// [`Builder::to_sql`](crate::db::Builder::to_sql) returns.
#[derive(Clone, Debug)]
pub struct Sql {
    pub(crate) text: String,
    pub(crate) bindings: Vec<Value<'static>>,
    pub(crate) pending_vectors: Vec<PendingVector>,
}

impl Sql {
    /// Return the SQL text, with the connection's placeholders, such as `$1` on PostgreSQL.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Return the bound values, in placeholder order.
    #[must_use]
    pub fn bindings(&self) -> &[Value<'static>] {
        &self.bindings
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Statement<'a> {
    Select(&'a Select),
    /// `select exists(<query>) as "exists"`.
    Exists(&'a Select),
    Insert {
        table: &'a Source,
        rows: &'a [Values],
        conflict: Conflict<'a>,
        returning: Returning<'a>,
    },
    /// `insert into <table> (<columns>) <source>`. No columns means the source's columns fill the
    /// table's columns in order.
    InsertSelect {
        table: &'a Source,
        columns: &'a [Expr],
        source: &'a Select,
    },
    Update {
        query: &'a Select,
        /// The rows that `update_from` pairs with the table's rows, and the condition that pairs them.
        from: Option<(&'a Source, &'a Condition)>,
        values: &'a Values,
        returning: bool,
    },
    Delete(&'a Select),
    /// On SQLite this deletes the rows. Resetting the table's sequence is a separate statement.
    Truncate(&'a Source),
}

/// What an insert returns besides its affected row count.
#[derive(Clone, Copy)]
pub(crate) enum Returning<'a> {
    Nothing,
    /// The integer key column. MySQL and MariaDB report it as the last insert ID instead.
    Id(&'a str),
    /// The inserted row, on a driver that [returns inserted rows](Driver::returns_inserted_rows): the
    /// columns that the query selects by name, or every column when it selects anything else.
    Row(&'a [Selection]),
}

/// `insert`, `insert_or_ignore`, and `upsert` are three states of one insert.
#[derive(Clone, Copy)]
pub(crate) enum Conflict<'a> {
    Fail,
    Ignore,
    Update { unique_by: &'a [Expr], updates: &'a Values },
}

/// The check that the row an upsert updates matches the incoming one on `unique_by`. MySQL and
/// MariaDB run an upsert's update for a duplicate in any unique index, and can't name the one it's
/// for.
struct UniqueMatch<'a> {
    table: &'a Source,
    inserted: &'a [&'a str],
    unique_by: &'a [Expr],
}

pub(crate) fn compile(driver: Driver, statement: Statement<'_>) -> Result<Sql> {
    let mut bindings = Vec::new();
    let mut pending_vectors = Vec::new();
    let mut compiler = Compiler {
        driver,
        sql: String::new(),
        parameters: &mut bindings,
        pending_vectors: Some(&mut pending_vectors),
        binding_count: 0,
        embed_as_query: true,
    };
    match statement {
        Statement::Select(query) => compiler.select(query)?,
        Statement::Exists(query) => {
            compiler.sql.push_str("select exists(");
            compiler.select(query)?;
            compiler.sql.push_str(") as ");
            compiler.identifier("exists");
        }
        Statement::Insert {
            table,
            rows,
            conflict,
            returning,
        } => compiler.insert(table, rows, conflict, returning)?,
        Statement::InsertSelect { table, columns, source } => compiler.insert_select(table, columns, source)?,
        Statement::Update {
            query,
            from,
            values,
            returning,
        } => compiler.update(query, from, values, returning)?,
        Statement::Delete(query) => compiler.delete(query)?,
        Statement::Truncate(table) => compiler.truncate(table)?,
    }

    Ok(Sql {
        text: compiler.sql,
        bindings,
        pending_vectors,
    })
}

/// An expression or a condition on its own, outside a query.
#[derive(Clone, Copy)]
pub(crate) enum Fragment<'a> {
    Expr(&'a Expr),
    Condition(&'a Condition),
}

/// Write a fragment, such as a column's default or a check constraint, with its values written by `parameters`.
pub(crate) fn render(driver: Driver, fragment: Fragment<'_>, parameters: &mut dyn Parameters) -> Result<String> {
    let mut compiler = Compiler {
        driver,
        sql: String::new(),
        parameters,
        pending_vectors: None,
        binding_count: 0,
        embed_as_query: true,
    };
    match fragment {
        Fragment::Expr(expr) => compiler.expr(expr)?,
        Fragment::Condition(condition) => compiler.condition(condition, Group::Top)?,
    }

    Ok(compiler.sql)
}

/// Where the compiler writes each value: a query binds it as a parameter, and DDL writes it as a literal.
pub(crate) trait Parameters {
    fn write(&mut self, driver: Driver, sql: &mut String, value: Value<'static>);
}

impl Parameters for Vec<Value<'static>> {
    fn write(&mut self, driver: Driver, sql: &mut String, value: Value<'static>) {
        match driver {
            Driver::RedDb | Driver::Postgres => {
                self.push(widened(value));
                let _ = write!(sql, "${}", self.len());
            }
            Driver::MySql | Driver::MariaDb | Driver::Sqlite => {
                self.push(value);
                sql.push('?');
            }
        }
    }
}

/// The compiler writes text and values together, so placeholders and bindings can't fall out of
/// order.
struct Compiler<'p> {
    driver: Driver,
    sql: String,
    parameters: &'p mut dyn Parameters,
    pending_vectors: Option<&'p mut Vec<PendingVector>>,
    binding_count: usize,
    embed_as_query: bool,
}

/// The connective a condition appears under, which decides whether a group needs parentheses.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Group {
    Top,
    And,
    Or,
}

/// How the values compared with an expression bind.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Operand {
    Plain,
    /// PostgreSQL compares non-text values with `jsonb`, as JSON.
    Jsonb,
    /// MySQL extracts JSON booleans as the text `true` and `false`.
    BooleanText,
    /// MySQL compares a JSON column with bound text as a JSON string, so a JSON value needs a cast.
    CastJson,
    /// MariaDB stores JSON as text, so two equal documents match only once both are normalized.
    NormalizedJson,
    /// SQLite binds a decimal as text, which only a column's own type converts to a number.
    Numeric,
}

impl Compiler<'_> {
    fn select(&mut self, query: &Select) -> Result<()> {
        let union = match &query.from.0 {
            SourceKind::Union { .. } if query.lock.is_some() => {
                return Err(crate::error::fail("a query with a `union` can't lock rows"));
            }
            SourceKind::Union { all, queries } if query.only_reads_from() => Some((*all, queries)),
            _ => None,
        };
        match union {
            Some((all, queries)) => self.union(all, queries)?,
            None => self.select_body(query)?,
        }
        self.order_by(&query.order_by, union.is_some())?;
        self.limit_offset(query.limit, query.offset);
        if let Some(lock) = &query.lock {
            self.lock(lock);
        }

        Ok(())
    }

    /// The union's queries, each with its own ordering and limit.
    fn union(&mut self, all: bool, queries: &[Arc<Select>]) -> Result<()> {
        if queries.is_empty() {
            return Err(crate::error::fail("a `union` needs at least one query"));
        }
        for (index, query) in queries.iter().enumerate() {
            self.separator(index, if all { " union all " } else { " union " });
            self.union_member(|compiler| compiler.select(query))?;
        }

        Ok(())
    }

    /// Everything up to `having`.
    fn select_body(&mut self, query: &Select) -> Result<()> {
        self.sql
            .push_str(if query.distinct { "select distinct " } else { "select " });
        if query.columns.is_empty() {
            self.sql.push('*');
        }
        for (index, selection) in query.columns.iter().enumerate() {
            self.separator(index, ", ");
            self.expr(&selection.expr)?;
            // RedDB's unaliased document projections may include entity metadata. An explicit
            // alias gives Laravel exactly the selected column and its normal output name.
            let alias = if self.driver == Driver::RedDb {
                selection.output_name()
            } else {
                selection.alias.as_deref()
            };
            if let Some(alias) = alias {
                self.sql.push_str(" as ");
                self.identifier(alias);
            }
        }
        self.sql.push_str(" from ");
        self.source(&query.from)?;
        for join in &query.joins {
            let (keyword, on) = match &join.kind {
                JoinKind::Inner(on) => (" inner join ", Some(on)),
                JoinKind::Left(on) => (" left join ", Some(on)),
                JoinKind::Right(on) => (" right join ", Some(on)),
                JoinKind::Cross => (" cross join ", None),
            };
            self.sql.push_str(keyword);
            self.source(&join.source)?;
            if let Some(on) = on {
                self.sql.push_str(" on ");
                self.condition(on, Group::Top)?;
            }
        }
        self.filter(" where ", &query.filter)?;
        if !query.group_by.is_empty() {
            self.sql.push_str(" group by ");
            self.list(&query.group_by)?;
        }
        self.filter(" having ", &query.having)
    }

    /// SQLite rejects parenthesized union members, so it selects from each as a subquery.
    fn union_member(&mut self, member: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        if self.driver == Driver::Sqlite {
            self.sql.push_str("select * from ");
        }
        self.parenthesized(member)
    }

    /// A row without a vector has no distance, so it sorts after every row that has one, in both
    /// directions. MariaDB sorts NULL first in ascending order, so it orders by `is null` first.
    ///
    /// A union's ordering sorts the combined rows, which have no table, so a column such as a model's
    /// `"posts"."id"` loses its table there.
    fn order_by(&mut self, orders: &[Order], union: bool) -> Result<()> {
        for (index, order) in orders.iter().enumerate() {
            self.sql.push_str(if index == 0 { " order by " } else { ", " });
            let distance = matches!(order.expr.0, ExprKind::CosineDistance(..));
            if distance && self.driver == Driver::MariaDb {
                self.expr(&order.expr)?;
                self.sql.push_str(" is null, ");
            }
            match &order.expr.0 {
                ExprKind::Column(column) if union => self.column_name(&ColumnRef {
                    qualifiers: Vec::new(),
                    name: column.name.clone(),
                }),
                _ => self.expr(&order.expr)?,
            }
            self.sql.push_str(match order.direction {
                Direction::Asc => " asc",
                Direction::Desc => " desc",
            });
            if distance && self.driver == Driver::Postgres {
                self.sql.push_str(" nulls last");
            }
        }

        Ok(())
    }

    fn limit_offset(&mut self, limit: Option<u64>, offset: Option<u64>) {
        match (limit, offset) {
            (Some(limit), _) => {
                let _ = write!(self.sql, " limit {limit}");
            }
            (None, Some(_)) => match self.driver {
                Driver::RedDb | Driver::Postgres => {}
                Driver::MySql | Driver::MariaDb => self.sql.push_str(" limit 18446744073709551615"),
                Driver::Sqlite => self.sql.push_str(" limit -1"),
            },
            (None, None) => {}
        }
        if let Some(offset) = offset {
            let _ = write!(self.sql, " offset {offset}");
        }
    }

    /// MySQL takes `of`, `skip locked`, and `nowait` only after `for share`, which MySQL 5.7 lacks,
    /// so a plain shared lock keeps `lock in share mode`.
    ///
    /// A driver that lacks the lock a query asks for takes the next stronger one: `for update` in
    /// place of `for no key update`, and every table's rows in place of some tables' on MariaDB.
    fn lock(&mut self, lock: &Lock) {
        if self.driver == Driver::Sqlite {
            return;
        }
        let tables: &[String] = match self.driver {
            Driver::MariaDb => &[],
            _ => &lock.tables,
        };
        let plain = lock.wait == Wait::Block && tables.is_empty();
        self.sql.push_str(match (self.driver, lock.strength) {
            (Driver::Postgres, Strength::NoKeyUpdate) => " for no key update",
            (_, Strength::Update | Strength::NoKeyUpdate) => " for update",
            (Driver::RedDb | Driver::Postgres, Strength::Share) => " for share",
            (Driver::MySql, Strength::Share) if !plain => " for share",
            (_, Strength::Share) => " lock in share mode",
        });
        for (index, table) in tables.iter().enumerate() {
            self.sql.push_str(if index == 0 { " of " } else { ", " });
            self.identifier(table);
        }
        self.sql.push_str(match lock.wait {
            Wait::Block => "",
            Wait::Fail => " nowait",
            Wait::SkipLocked => " skip locked",
        });
    }

    fn source(&mut self, source: &Source) -> Result<()> {
        match &source.0 {
            SourceKind::Table { name, alias } => {
                self.sql.push_str(&name.quoted(self.driver));
                if let Some(alias) = alias {
                    self.sql.push_str(" as ");
                    self.identifier(alias);
                }
            }
            SourceKind::Subquery { query, alias } => {
                self.parenthesized(|compiler| compiler.select(query))?;
                self.sql.push_str(" as ");
                self.identifier(alias);
            }
            SourceKind::Union { all, queries } => {
                self.parenthesized(|compiler| compiler.union(*all, queries))?;
                self.sql.push_str(" as ");
                self.identifier(union_alias(queries));
            }
            SourceKind::Raw(raw) => self.raw(raw)?,
        }

        Ok(())
    }

    fn filter(&mut self, keyword: &str, conditions: &[Condition]) -> Result<()> {
        match conditions {
            [] => {}
            [condition] => {
                self.sql.push_str(keyword);
                self.condition(condition, Group::Top)?;
            }
            conditions => {
                self.sql.push_str(keyword);
                for (index, condition) in conditions.iter().enumerate() {
                    self.separator(index, " and ");
                    self.condition(condition, Group::And)?;
                }
            }
        }

        Ok(())
    }

    fn condition(&mut self, condition: &Condition, group: Group) -> Result<()> {
        match &condition.0 {
            ConditionKind::All(conditions) => self.group(conditions, Group::And, group),
            ConditionKind::Any(conditions) => self.group(conditions, Group::Or, group),
            ConditionKind::Not(inner) => self.negation(inner),
            ConditionKind::Compare(left, operator, right) => self.compare(left, *operator, right),
            ConditionKind::CompareRow(pairs, operator) => self.compare_row(pairs, *operator, group),
            ConditionKind::In(expr, list) => self.is_in(expr, list, false),
            ConditionKind::Null(expr) => self.is_null(expr, false),
            ConditionKind::Distinct(left, right) => self.distinct(left, right, false),
            ConditionKind::Between(expr, low, high) => self.between(expr, low, high, false),
            ConditionKind::Like(expr, pattern, escape, case) => self.like(expr, pattern, *escape, *case, false),
            ConditionKind::Exists(query) => self.exists(query, false),
            ConditionKind::JsonContains(expr, value) => self.json_contains(expr, value, group),
            ConditionKind::JsonHasKey(expr) => self.json_has_key(expr),
            ConditionKind::Search(search) => self.search(search, false),
            ConditionKind::Expr(expr @ Expr(ExprKind::Raw(_))) if group != Group::Top => {
                self.parenthesized(|compiler| compiler.expr(expr))
            }
            ConditionKind::Expr(expr) => self.expr(expr),
            ConditionKind::Typed(condition, _) => self.condition(condition, group),
        }
    }

    fn group(&mut self, conditions: &[Condition], connective: Group, parent: Group) -> Result<()> {
        match conditions {
            [] if connective == Group::And => self.sql.push_str("1 = 1"),
            [] => self.sql.push_str("0 = 1"),
            [condition] => self.condition(condition, parent)?,
            conditions => {
                let parenthesized = parent != Group::Top && parent != connective;
                if parenthesized {
                    self.sql.push('(');
                }
                for (index, condition) in conditions.iter().enumerate() {
                    self.separator(index, if connective == Group::And { " and " } else { " or " });
                    self.condition(condition, connective)?;
                }
                if parenthesized {
                    self.sql.push(')');
                }
            }
        }

        Ok(())
    }

    fn negation(&mut self, inner: &Condition) -> Result<()> {
        match &inner.0 {
            ConditionKind::Typed(condition, _) => self.negation(condition),
            ConditionKind::In(expr, list) => self.is_in(expr, list, true),
            ConditionKind::Null(expr) => self.is_null(expr, true),
            ConditionKind::Distinct(left, right) => self.distinct(left, right, true),
            ConditionKind::Between(expr, low, high) => self.between(expr, low, high, true),
            ConditionKind::Like(expr, pattern, escape, case) => self.like(expr, pattern, *escape, *case, true),
            ConditionKind::Exists(query) => self.exists(query, true),
            _ => {
                self.sql.push_str("not ");
                self.parenthesized(|compiler| compiler.condition(inner, Group::Top))
            }
        }
    }

    fn compare(&mut self, left: &Expr, operator: Operator, right: &Expr) -> Result<()> {
        let operand = self.compared(left, &[right])?;
        self.sql.push_str(operator_sql(operator));
        self.operand(right, operand)
    }

    /// Compare two tuples lexicographically. PostgreSQL and SQLite use a row comparison so a
    /// composite B-tree index seeks past tied leading values. MySQL and MariaDB expand the check
    /// into nested `OR` branches because MySQL falls back to a full index scan on row comparisons
    /// with `ORDER BY ... LIMIT`.
    fn compare_row(&mut self, pairs: &[(Expr, Expr)], operator: Operator, group: Group) -> Result<()> {
        match pairs {
            [] => {
                self.sql.push_str("1 = 1");
                Ok(())
            }
            [(left, right)] => self.compare(left, operator, right),
            pairs if matches!(self.driver, Driver::Postgres | Driver::Sqlite) => {
                let mut operands = Vec::with_capacity(pairs.len());
                self.sql.push('(');
                for (index, (left, right)) in pairs.iter().enumerate() {
                    self.separator(index, ", ");
                    operands.push(self.compared(left, &[right])?);
                }
                self.sql.push(')');
                self.sql.push_str(operator_sql(operator));
                self.sql.push('(');
                for (index, ((_, right), operand)) in pairs.iter().zip(operands).enumerate() {
                    self.separator(index, ", ");
                    self.operand(right, operand)?;
                }
                self.sql.push(')');

                Ok(())
            }
            pairs => self.compare_row_expanded(pairs, operator, group),
        }
    }

    fn compare_row_expanded(&mut self, pairs: &[(Expr, Expr)], operator: Operator, parent: Group) -> Result<()> {
        match pairs {
            [(left, right)] => self.compare(left, operator, right),
            [(left, right), rest @ ..] => {
                let strict = match operator {
                    Operator::Le => Operator::Lt,
                    Operator::Ge => Operator::Gt,
                    other => other,
                };
                let parenthesized = parent != Group::Top && parent != Group::Or;
                if parenthesized {
                    self.sql.push('(');
                }
                self.compare(left, strict, right)?;
                self.sql.push_str(" or ");
                self.parenthesized(|compiler| {
                    compiler.compare(left, Operator::Eq, right)?;
                    compiler.sql.push_str(" and ");
                    compiler.compare_row_expanded(rest, operator, Group::And)
                })?;
                if parenthesized {
                    self.sql.push(')');
                }

                Ok(())
            }
            [] => {
                self.sql.push_str("1 = 1");
                Ok(())
            }
        }
    }

    fn is_null(&mut self, expr: &Expr, negated: bool) -> Result<()> {
        self.expr(expr)?;
        self.sql.push_str(if negated { " is not null" } else { " is null" });

        Ok(())
    }

    /// A null-safe comparison. MySQL has only the null-safe equality `<=>`, so it negates that.
    fn distinct(&mut self, left: &Expr, right: &Expr, negated: bool) -> Result<()> {
        if right.is_null_value() {
            return self.is_null(left, !negated);
        }
        let mysql = matches!(self.driver, Driver::MySql | Driver::MariaDb);
        if mysql && !negated {
            self.sql.push_str("not (");
        }
        let operand = self.compared(left, &[right])?;
        self.sql.push_str(match (self.driver, negated) {
            (Driver::RedDb | Driver::Postgres, false) => " is distinct from ",
            (Driver::RedDb | Driver::Postgres, true) => " is not distinct from ",
            (Driver::Sqlite, false) => " is not ",
            (Driver::Sqlite, true) => " is ",
            (Driver::MySql | Driver::MariaDb, _) => " <=> ",
        });
        self.operand(right, operand)?;
        if mysql && !negated {
            self.sql.push(')');
        }

        Ok(())
    }

    fn is_in(&mut self, expr: &Expr, list: &List, negated: bool) -> Result<()> {
        match list {
            List::Items(items) if items.is_empty() => {
                self.sql.push_str(if negated { "1 = 1" } else { "0 = 1" });
            }
            // MariaDB servers without the fix for MDEV-37640 crash on `json_normalize` in an `in` list...
            List::Items(items) if self.driver == Driver::MariaDb && items.iter().all(is_json) => {
                let (operator, connective) = if negated {
                    (Operator::Ne, " and ")
                } else {
                    (Operator::Eq, " or ")
                };
                self.parenthesized(|compiler| {
                    for (index, item) in items.iter().enumerate() {
                        compiler.separator(index, connective);
                        compiler.compare(expr, operator, item)?;
                    }

                    Ok(())
                })?;
            }
            List::Items(items) => {
                let operand = self.compared(expr, &items.iter().collect::<Vec<_>>())?;
                self.sql.push_str(if negated { " not in (" } else { " in (" });
                for (index, item) in items.iter().enumerate() {
                    self.separator(index, ", ");
                    self.operand(item, operand)?;
                }
                self.sql.push(')');
            }
            List::Subquery(query) => {
                self.expr(expr)?;
                self.sql.push_str(if negated { " not in " } else { " in " });
                self.parenthesized(|compiler| compiler.select(query))?;
            }
        }

        Ok(())
    }

    fn between(&mut self, expr: &Expr, low: &Expr, high: &Expr, negated: bool) -> Result<()> {
        let operand = self.compared(expr, &[low, high])?;
        self.sql.push_str(if negated { " not between " } else { " between " });
        self.operand(low, operand)?;
        self.sql.push_str(" and ");
        self.operand(high, operand)
    }

    fn like(&mut self, expr: &Expr, pattern: &Expr, escape: Escape, case: Case, negated: bool) -> Result<()> {
        let not = if negated { " not" } else { "" };
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                self.cast_operand(expr)?;
                let operator = match case {
                    Case::Insensitive => "ilike",
                    Case::Sensitive => "like",
                };
                let _ = write!(self.sql, "::text{not} {operator} ");
                self.expr(pattern)?;
            }
            Driver::MySql | Driver::MariaDb => {
                self.expr(expr)?;
                // A JSON path reads as binary text, which would compare case-sensitively...
                if case == Case::Insensitive && matches!(expr.0, ExprKind::Json(_)) {
                    self.sql.push_str(" collate utf8mb4_unicode_ci");
                }
                let _ = write!(self.sql, "{not} like ");
                self.expr(pattern)?;
                if case == Case::Sensitive {
                    self.sql.push_str(" collate utf8mb4_bin");
                }
            }
            Driver::Sqlite if case == Case::Sensitive => self.glob(expr, pattern, escape, not)?,
            Driver::Sqlite => {
                self.expr(expr)?;
                let _ = write!(self.sql, "{not} like ");
                self.expr(pattern)?;
                if escape == Escape::Backslash {
                    self.sql.push_str(" escape '\\'");
                }
            }
        }

        Ok(())
    }

    /// A case-sensitive `like` on SQLite, whose `like` ignores case for every query on a connection
    /// or for none. `glob` never ignores case, so the pattern becomes a `glob` pattern.
    fn glob(&mut self, expr: &Expr, pattern: &Expr, escape: Escape, not: &str) -> Result<()> {
        let Expr(ExprKind::Value(Value::Text(pattern))) = pattern else {
            return Err(crate::error::fail(
                "a case-sensitive `like` on SQLite needs a text pattern, not a column or SQL",
            ));
        };
        self.expr(expr)?;
        let _ = write!(self.sql, "{not} glob ");
        let glob = pattern.as_deref().map(|pattern| glob_pattern(pattern, escape));
        self.bind(Value::Text(glob.map(Into::into)));

        Ok(())
    }

    fn exists(&mut self, query: &Select, negated: bool) -> Result<()> {
        self.sql.push_str(if negated { "not exists " } else { "exists " });
        self.parenthesized(|compiler| compiler.select(query))
    }

    /// Write the left side of a comparison, and decide how the values compared with it bind.
    fn compared(&mut self, left: &Expr, values: &[&Expr]) -> Result<Operand> {
        let Expr(ExprKind::Json(path)) = left else {
            let computed = !matches!(left.0, ExprKind::Column(_));
            let operand = match self.driver {
                Driver::MySql => Operand::CastJson,
                Driver::MariaDb if values.iter().all(|value| is_json(value)) => Operand::NormalizedJson,
                Driver::Sqlite if computed => Operand::Numeric,
                Driver::RedDb | Driver::Postgres | Driver::MariaDb | Driver::Sqlite => Operand::Plain,
            };
            if operand == Operand::NormalizedJson {
                self.normalized_json(left)?;
            } else {
                self.expr(left)?;
            }

            return Ok(operand);
        };
        let operand = match self.driver {
            Driver::RedDb | Driver::Postgres if values.iter().all(|value| is_json_scalar(value)) => Operand::Jsonb,
            Driver::MySql | Driver::MariaDb => Operand::BooleanText,
            Driver::RedDb | Driver::Postgres | Driver::Sqlite => Operand::Plain,
        };
        self.json_read(path, operand == Operand::Jsonb)?;

        Ok(operand)
    }

    fn operand(&mut self, expr: &Expr, operand: Operand) -> Result<()> {
        match (&expr.0, operand) {
            (ExprKind::Value(value), Operand::Jsonb) => self.bind(Value::Json(Some(value.to_encoded_json()?))),
            (ExprKind::Value(Value::Boolean(Some(value))), Operand::BooleanText) => {
                self.bind(Value::Text(Some(if *value { "true" } else { "false" }.into())));
            }
            (ExprKind::Value(value @ Value::Json(Some(_))), Operand::CastJson) => {
                self.sql.push_str("cast(");
                self.bind(value.clone());
                self.sql.push_str(" as json)");
            }
            (_, Operand::NormalizedJson) => self.normalized_json(expr)?,
            (ExprKind::Value(value @ Value::Decimal(Some(_))), Operand::Numeric) => {
                self.sql.push_str("cast(");
                self.bind(value.clone());
                self.sql.push_str(" as numeric)");
            }
            _ => self.expr(expr)?,
        }

        Ok(())
    }

    fn normalized_json(&mut self, expr: &Expr) -> Result<()> {
        self.sql.push_str("json_normalize(");
        self.expr(expr)?;
        self.sql.push(')');

        Ok(())
    }

    fn expr(&mut self, expr: &Expr) -> Result<()> {
        match &expr.0 {
            ExprKind::Column(column) => self.column_name(column),
            ExprKind::Json(path) => self.json_read(path, false)?,
            ExprKind::Value(Value::Vector(Some(embedding))) => self.vector(embedding)?,
            ExprKind::Value(Value::Vector(None)) => self.sql.push_str("NULL"),
            ExprKind::Value(value) => self.bind(value.clone()),
            // MySQL names the incoming row with the alias the insert gives it, and MariaDB has no row alias...
            ExprKind::Excluded(column) => match self.driver {
                Driver::RedDb | Driver::Postgres | Driver::MySql | Driver::Sqlite => {
                    self.identifier("excluded");
                    self.sql.push('.');
                    self.identifier(column);
                }
                Driver::MariaDb => {
                    self.sql.push_str("values(");
                    self.identifier(column);
                    self.sql.push(')');
                }
            },
            ExprKind::Binary(left, arithmetic, right) => {
                self.arithmetic_operand(left, *arithmetic, false)?;
                self.sql.push_str(match arithmetic {
                    Arithmetic::Add => " + ",
                    Arithmetic::Subtract => " - ",
                    Arithmetic::Multiply => " * ",
                    Arithmetic::Divide => " / ",
                    Arithmetic::Remainder => " % ",
                });
                self.arithmetic_operand(right, *arithmetic, true)?;
            }
            ExprKind::Function(function, expr) => self.function(*function, expr)?,
            // PostgreSQL and MySQL average integers and decimals as decimals, and SQLite as floats, so...
            // every driver averages as a float, which decodes into `f64` on each of them...
            ExprKind::Aggregate(Aggregate::Avg, expr) => {
                self.sql.push_str("cast(avg(");
                self.expr(expr)?;
                self.sql.push_str(match self.driver {
                    Driver::RedDb | Driver::Postgres => ") as double precision)",
                    Driver::MySql | Driver::MariaDb => ") as double)",
                    Driver::Sqlite => ") as real)",
                });
            }
            ExprKind::Aggregate(Aggregate::SumOrZero, expr) => {
                self.sql.push_str("coalesce(sum(");
                self.expr(expr)?;
                self.sql.push_str("), 0)");
            }
            ExprKind::Aggregate(aggregate, expr) => {
                self.sql.push_str(aggregate.name());
                self.sql.push_str(match aggregate {
                    Aggregate::CountDistinct => "(distinct ",
                    _ => "(",
                });
                self.expr(expr)?;
                self.sql.push(')');
            }
            ExprKind::Subquery(query) => self.parenthesized(|compiler| compiler.select(query))?,
            ExprKind::Condition(condition) => {
                self.parenthesized(|compiler| compiler.condition(condition, Group::Top))?;
            }
            ExprKind::JsonLength(expr) => self.json_length(expr)?,
            ExprKind::Relevance(search) => self.search(search, true)?,
            ExprKind::Null => self.sql.push_str("null"),
            ExprKind::Vector(embedding) => self.vector(embedding)?,
            ExprKind::TextVector(text) => self.text_vector(text)?,
            ExprKind::CosineDistance(left, right) => {
                let prev = self.embed_as_query;
                self.embed_as_query = true;
                let outcome = match self.driver {
                    Driver::RedDb | Driver::Postgres => self.parenthesized(|compiler| {
                        compiler.expr(left)?;
                        compiler.sql.push_str(" <=> ");
                        compiler.expr(right)
                    }),
                    Driver::MariaDb => {
                        self.sql.push_str("vec_distance_cosine(");
                        self.expr(left)?;
                        self.sql.push_str(", ");
                        self.expr(right)?;
                        self.sql.push(')');
                        Ok(())
                    }
                    Driver::MySql | Driver::Sqlite => Err(vectors_unsupported()),
                };
                self.embed_as_query = prev;
                outcome?;
            }
            ExprKind::Random => self.sql.push_str(match self.driver {
                Driver::RedDb | Driver::Postgres | Driver::Sqlite => "random()",
                Driver::MySql | Driver::MariaDb => "rand()",
            }),
            ExprKind::Sequence(matches) => {
                self.sql.push_str("case");
                for (index, condition) in matches.iter().enumerate() {
                    self.sql.push_str(" when ");
                    self.condition(condition, Group::Top)?;
                    let _ = write!(self.sql, " then {index}");
                }
                let _ = write!(self.sql, " else {} end", matches.len());
            }
            ExprKind::RowNumber(partition, order) => {
                self.sql.push_str("row_number() over ");
                self.parenthesized(|compiler| {
                    compiler.sql.push_str("partition by ");
                    compiler.list(partition)?;
                    compiler.order_by(order, false)
                })?;
            }
            ExprKind::Raw(raw) => self.raw(raw)?,
        }

        Ok(())
    }

    /// Parenthesize a nested operation that binds looser than its parent, or as loosely on the right.
    fn arithmetic_operand(&mut self, expr: &Expr, parent: Arithmetic, right: bool) -> Result<()> {
        let precedence = |arithmetic| match arithmetic {
            Arithmetic::Add | Arithmetic::Subtract => 1,
            Arithmetic::Multiply | Arithmetic::Divide | Arithmetic::Remainder => 2,
        };
        let parenthesized = match &expr.0 {
            ExprKind::Binary(_, child, _) => {
                precedence(*child) < precedence(parent) || (right && precedence(*child) == precedence(parent))
            }
            ExprKind::Raw(_) => true,
            _ => false,
        };
        if parenthesized {
            self.sql.push('(');
        }
        self.expr(expr)?;
        if parenthesized {
            self.sql.push(')');
        }

        Ok(())
    }

    /// Write an expression that a PostgreSQL `::` cast follows, parenthesized unless it's a column.
    fn cast_operand(&mut self, expr: &Expr) -> Result<()> {
        match &expr.0 {
            ExprKind::Column(column) => {
                self.column_name(column);
                Ok(())
            }
            _ => self.parenthesized(|compiler| compiler.expr(expr)),
        }
    }

    fn function(&mut self, function: Function, expr: &Expr) -> Result<()> {
        match self.driver {
            Driver::RedDb | Driver::Postgres => match function {
                Function::Date | Function::Time => {
                    self.cast_operand(expr)?;
                    let _ = write!(self.sql, "::{}", function.name());
                }
                Function::Year | Function::Month | Function::Day => {
                    let _ = write!(self.sql, "extract({} from ", function.name());
                    self.expr(expr)?;
                    self.sql.push_str(")::integer");
                }
            },
            Driver::MySql | Driver::MariaDb => {
                let _ = write!(self.sql, "{}(", function.name());
                self.expr(expr)?;
                self.sql.push(')');
            }
            Driver::Sqlite => {
                let (format, integer) = match function {
                    Function::Date => ("'%Y-%m-%d'", false),
                    Function::Time => ("'%H:%M:%S'", false),
                    Function::Year => ("'%Y'", true),
                    Function::Month => ("'%m'", true),
                    Function::Day => ("'%d'", true),
                };
                if integer {
                    self.sql.push_str("cast(");
                }
                let _ = write!(self.sql, "strftime({format}, ");
                self.expr(expr)?;
                self.sql.push(')');
                if integer {
                    self.sql.push_str(" as integer)");
                }
            }
        }

        Ok(())
    }

    /// Read the value at a JSON path as text, or as `jsonb` on PostgreSQL when `jsonb` is set.
    fn json_read(&mut self, path: &JsonPath, jsonb: bool) -> Result<()> {
        match self.driver {
            // `->` reads a JSON null as the `jsonb` value `null`, which compares like any other value,
            // so `nullif` reads it as NULL, as `->>` does.
            Driver::RedDb | Driver::Postgres if jsonb => {
                self.sql.push_str("nullif(");
                self.column_name(&path.column);
                self.sql.push_str("::jsonb");
                self.json_arrows(&path.keys, false)?;
                self.sql.push_str(", 'null'::jsonb)");
            }
            Driver::RedDb | Driver::Postgres => {
                self.column_name(&path.column);
                self.json_arrows(&path.keys, true)?;
            }
            // `json_unquote` reads a JSON null as the text "null". Comparing JSON types works under any collation.
            Driver::MySql | Driver::MariaDb => {
                self.sql.push_str("case when json_type(");
                self.json_extract(path)?;
                self.sql.push_str(") <> json_type('null') then json_unquote(");
                self.json_extract(path)?;
                self.sql.push_str(") end");
            }
            Driver::Sqlite => self.json_extract(path)?,
        }

        Ok(())
    }

    /// MySQL's and SQLite's `json_extract(<column>, '<path>')`.
    fn json_extract(&mut self, path: &JsonPath) -> Result<()> {
        self.sql.push_str("json_extract(");
        self.column_name(&path.column);
        self.sql.push_str(", ");
        self.json_path(&path.keys)?;
        self.sql.push(')');

        Ok(())
    }

    fn column_name(&mut self, column: &ColumnRef) {
        for qualifier in &column.qualifiers {
            self.identifier(qualifier);
            self.sql.push('.');
        }
        match &column.name {
            ColumnName::Star => self.sql.push('*'),
            ColumnName::Named(name) => self.identifier(name),
        }
    }

    /// A PostgreSQL path such as `->'languages'->0`. With `text_last`, the last step reads text with `->>`.
    fn json_arrows(&mut self, json: &[JsonKey], text_last: bool) -> Result<()> {
        for (index, key) in json.iter().enumerate() {
            let last = index + 1 == json.len();
            self.sql.push_str(if last && text_last { "->>" } else { "->" });
            match key {
                JsonKey::Key(key) => {
                    let _ = write!(self.sql, "'{}'", json_key(key)?);
                }
                JsonKey::Index(index) => {
                    let _ = write!(self.sql, "{index}");
                }
            }
        }

        Ok(())
    }

    /// Write a JSON document without its path: a column's name, or another expression. Returns the
    /// column's path, which each check writes in its driver's form.
    fn json_document<'e>(&mut self, expr: &'e Expr) -> Result<&'e [JsonKey]> {
        match &expr.0 {
            ExprKind::Json(path) => {
                self.column_name(&path.column);
                Ok(&path.keys)
            }
            _ => {
                self.expr(expr)?;
                Ok(&[])
            }
        }
    }

    /// PostgreSQL's `(<document>-><path>)::jsonb`.
    fn jsonb_at(&mut self, expr: &Expr, path: Option<&[JsonKey]>) -> Result<()> {
        self.sql.push('(');
        let json = self.json_document(expr)?;
        self.json_arrows(path.unwrap_or(json), false)?;
        self.sql.push_str(")::jsonb");

        Ok(())
    }

    /// MySQL's and SQLite's `<document>, '<path>'`, or the document alone without a path.
    fn json_document_and_path(&mut self, expr: &Expr) -> Result<()> {
        let json = self.json_document(expr)?;
        if !json.is_empty() {
            self.sql.push_str(", ");
            self.json_path(json)?;
        }

        Ok(())
    }

    fn json_contains(&mut self, expr: &Expr, value: &Value<'static>, group: Group) -> Result<()> {
        // A missing path makes containment NULL, which `not` keeps NULL. `coalesce` makes it...
        // false, so the negation matches those rows, as it does on SQLite...
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                let json = value.to_encoded_json()?;
                self.sql.push_str("coalesce(");
                self.jsonb_at(expr, None)?;
                self.sql.push_str(" @> ");
                self.bind(Value::Json(Some(json)));
                self.sql.push_str(", false)");
            }
            Driver::MySql | Driver::MariaDb => {
                let json = value.to_json_string()?;
                self.sql.push_str("coalesce(json_contains(");
                if column_json_path(expr).is_empty() {
                    self.json_document(expr)?;
                } else {
                    self.sql.push_str("json_extract(");
                    self.json_document_and_path(expr)?;
                    self.sql.push(')');
                }
                self.sql.push_str(", ");
                self.bind(Value::Text(Some(json.into())));
                self.sql.push_str("), 0)");
            }
            // SQLite has no containment operator, so an array needs each of its elements...
            Driver::Sqlite => {
                let elements = match value.to_json_value()? {
                    serde_json::Value::Array(elements) => elements,
                    element => vec![element],
                };
                let elements = elements
                    .into_iter()
                    .map(json_each_value)
                    .collect::<Option<Vec<_>>>()
                    .ok_or_else(|| {
                        crate::error::fail("`json_contains` on SQLite checks only scalars and arrays of scalars")
                    })?;
                // Every array contains an empty list, and nothing else does...
                if elements.is_empty() {
                    self.sql.push_str("json_type(");
                    self.json_document_and_path(expr)?;
                    self.sql.push_str(") is 'array'");
                    return Ok(());
                }
                let parenthesized = elements.len() > 1 && group == Group::Or;
                if parenthesized {
                    self.sql.push('(');
                }
                for (index, element) in elements.into_iter().enumerate() {
                    self.separator(index, " and ");
                    self.sql.push_str("exists (select 1 from json_each(");
                    self.json_document_and_path(expr)?;
                    self.sql.push_str(") where ");
                    self.identifier("json_each");
                    self.sql.push('.');
                    self.identifier("value");
                    self.sql.push_str(" is ");
                    self.bind(element);
                    self.sql.push(')');
                }
                if parenthesized {
                    self.sql.push(')');
                }
            }
        }

        Ok(())
    }

    fn json_has_key(&mut self, expr: &Expr) -> Result<()> {
        let Some((last, parent)) = column_json_path(expr).split_last() else {
            return Err(crate::error::fail(
                "`json_has_key` needs a column with a JSON path, such as `col(\"options->theme\")`",
            ));
        };
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                let (kind, test) = match last {
                    JsonKey::Key(_) => ("object", "jsonb_exists"),
                    JsonKey::Index(_) => ("array", "jsonb_array_length"),
                };
                self.sql.push_str("case when jsonb_typeof(");
                self.jsonb_at(expr, Some(parent))?;
                let _ = write!(self.sql, ") = '{kind}' then {test}(");
                self.jsonb_at(expr, Some(parent))?;
                match last {
                    JsonKey::Key(key) => {
                        let _ = write!(self.sql, ", '{}')", json_key(key)?);
                    }
                    JsonKey::Index(index) => {
                        let _ = write!(self.sql, ") > {index}");
                    }
                }
                self.sql.push_str(" else false end");
            }
            Driver::MySql | Driver::MariaDb => {
                self.sql.push_str("ifnull(json_contains_path(");
                self.json_document(expr)?;
                self.sql.push_str(", 'one', ");
                self.json_path(column_json_path(expr))?;
                self.sql.push_str("), 0)");
            }
            Driver::Sqlite => {
                self.sql.push_str("json_type(");
                self.json_document_and_path(expr)?;
                self.sql.push_str(") is not null");
            }
        }

        Ok(())
    }

    /// A search as a condition, or as its relevance score when `relevance` is set. MySQL's
    /// `match` is both: a score, which is true when it isn't zero.
    fn search(&mut self, search: &Search, relevance: bool) -> Result<()> {
        if search.columns.is_empty() {
            return Err(crate::error::fail("`db::search` needs at least one column"));
        }
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                let query = match search.mode {
                    SearchMode::Natural => "plainto_tsquery",
                    SearchMode::Phrase => "phraseto_tsquery",
                    SearchMode::Websearch => "websearch_to_tsquery",
                    SearchMode::Boolean => return Err(search_mode_error("boolean", "MySQL")),
                    SearchMode::Expanded => return Err(search_mode_error("expanded", "MySQL")),
                };
                let language = search_language(search.language.as_deref())?;
                self.sql.push_str(if relevance { "ts_rank(" } else { "(" });
                for (index, column) in search.columns.iter().enumerate() {
                    self.separator(index, " || ");
                    // A NULL column would make the whole vector NULL...
                    let _ = write!(self.sql, "to_tsvector('{language}', coalesce(");
                    self.expr(column)?;
                    self.sql.push_str(", ''))");
                }
                let operator = if relevance { ", " } else { ") @@ " };
                let _ = write!(self.sql, "{operator}{query}('{language}', ");
                self.bind(Value::Text(Some(search.terms.clone().into())));
                self.sql.push(')');
                if relevance {
                    self.sql.push(')');
                }
            }
            Driver::MySql | Driver::MariaDb => {
                let mode = match search.mode {
                    SearchMode::Natural => " in natural language mode",
                    SearchMode::Boolean => " in boolean mode",
                    SearchMode::Expanded => " in natural language mode with query expansion",
                    SearchMode::Phrase => return Err(search_mode_error("phrase", "PostgreSQL")),
                    SearchMode::Websearch => return Err(search_mode_error("websearch", "PostgreSQL")),
                };
                self.sql.push_str("match ");
                self.parenthesized(|compiler| compiler.list(&search.columns))?;
                self.sql.push_str(" against (");
                self.bind(Value::Text(Some(search.terms.clone().into())));
                self.sql.push_str(mode);
                self.sql.push(')');
            }
            Driver::Sqlite => {
                return Err(crate::error::fail(
                    "full-text search runs only on PostgreSQL and MySQL, not SQLite",
                ));
            }
        }

        Ok(())
    }

    /// pgvector reads a vector from text such as `[0.1,0.2]`, and so does MariaDB's `vec_fromtext`.
    fn vector(&mut self, embedding: &[f32]) -> Result<()> {
        let text = vector_text(embedding);
        match self.driver {
            Driver::RedDb => self.bind(Value::Vector(Some(embedding.to_vec().into()))),
            Driver::Postgres => {
                self.bind(Value::Text(Some(text.into())));
                self.sql.push_str("::vector");
            }
            Driver::MariaDb => {
                self.sql.push_str("vec_fromtext(");
                self.bind(Value::Text(Some(text.into())));
                self.sql.push(')');
            }
            Driver::MySql | Driver::Sqlite => return Err(vectors_unsupported()),
        }

        Ok(())
    }

    fn text_vector(&mut self, text: &Arc<str>) -> Result<()> {
        let index = self.binding_count;
        let for_query = self.embed_as_query;
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                self.bind(Value::Text(Some(std::borrow::Cow::Borrowed(""))));
                self.sql.push_str("::vector");
            }
            Driver::MariaDb => {
                self.sql.push_str("vec_fromtext(");
                self.bind(Value::Text(Some(std::borrow::Cow::Borrowed(""))));
                self.sql.push(')');
            }
            Driver::MySql | Driver::Sqlite => return Err(vectors_unsupported()),
        }
        let Some(pending) = self.pending_vectors.as_deref_mut() else {
            return Err(crate::error::fail(
                "text vector embeddings can't be used in DDL defaults or constraints",
            ));
        };
        pending.push(PendingVector {
            index,
            text: Arc::clone(text),
            for_query,
        });

        Ok(())
    }

    fn json_length(&mut self, expr: &Expr) -> Result<()> {
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                self.sql.push_str("jsonb_array_length(");
                self.jsonb_at(expr, None)?;
            }
            Driver::MySql | Driver::MariaDb => {
                self.sql.push_str("json_length(");
                self.json_document_and_path(expr)?;
            }
            Driver::Sqlite => {
                self.sql.push_str("json_array_length(");
                self.json_document_and_path(expr)?;
            }
        }
        self.sql.push(')');

        Ok(())
    }

    /// A MySQL and SQLite path literal, such as `'$."options"[0]'`.
    fn json_path(&mut self, json: &[JsonKey]) -> Result<()> {
        self.sql.push_str("'$");
        for key in json {
            match key {
                JsonKey::Key(key) => {
                    let _ = write!(self.sql, ".\"{}\"", json_key(key)?);
                }
                JsonKey::Index(index) => {
                    let _ = write!(self.sql, "[{index}]");
                }
            }
        }
        self.sql.push('\'');

        Ok(())
    }

    /// `column = value`. Writes to keys of one JSON column combine into one assignment, because a
    /// column can only be assigned once.
    ///
    /// `table` qualifies the columns of an update that reads other rows too, whose columns may have
    /// the same names. Only MySQL and MariaDB accept it on the column an assignment sets.
    ///
    /// The first assignment makes the `unique_match` check of a MySQL or MariaDB upsert.
    fn assignments(
        &mut self,
        values: &Values,
        table: &[String],
        mut unique_match: Option<UniqueMatch<'_>>,
    ) -> Result<()> {
        let mut json_columns: Vec<&str> = Vec::new();
        let mut assigned = 0;
        for (target, value) in &values.0 {
            let name = match target {
                Target::Column(column) => assigned_name(column)?,
                Target::Json(path) => {
                    let name = assigned_name(&path.column)?;
                    if json_columns.contains(&name) {
                        continue;
                    }
                    name
                }
            };
            self.separator(assigned, ", ");
            assigned += 1;
            let column = ColumnRef {
                qualifiers: table.to_vec(),
                name: ColumnName::Named(name.to_owned()),
            };
            match self.driver {
                Driver::MySql | Driver::MariaDb => self.column_name(&column),
                Driver::RedDb | Driver::Postgres | Driver::Sqlite => self.identifier(name),
            }
            self.sql.push_str(" = ");
            let unique_match = unique_match.take();
            if let Some(unique_match) = &unique_match {
                self.sql.push_str("case when ");
                self.unique_match(unique_match)?;
                self.sql.push_str(" then ");
            }
            match target {
                Target::Column(_) => self.expr(value)?,
                Target::Json(_) => {
                    json_columns.push(name);
                    let writes: Vec<(&[JsonKey], &Expr)> = values
                        .0
                        .iter()
                        .filter_map(|(target, value)| match target {
                            Target::Json(path) if path.column.named() == Some(name) => {
                                Some((path.keys.as_slice(), value))
                            }
                            _ => None,
                        })
                        .collect();
                    self.json_write(&column, 0, &writes)?;
                }
            }
            if unique_match.is_some() {
                self.sql.push_str(" end");
            }
        }

        Ok(())
    }

    /// A condition that holds when the existing row matches the incoming one on an upsert's unique
    /// columns, and fails the statement when it doesn't.
    fn unique_match(&mut self, unique_match: &UniqueMatch<'_>) -> Result<()> {
        for (index, column) in unique_match.unique_by.iter().enumerate() {
            let ExprKind::Column(column) = &column.0 else {
                return Err(crate::error::fail("`unique_by` columns must be column names"));
            };
            let name = assigned_name(column)?;
            self.separator(index, " and ");
            self.table("insert", unique_match.table, false)?;
            self.sql.push('.');
            self.identifier(name);
            self.sql.push_str(" = ");
            if unique_match.inserted.contains(&name) {
                self.expr(&excluded(name))?;
            } else {
                // MySQL's alias has only the inserted columns, not one left to its default or generated...
                self.sql.push_str("values(");
                self.identifier(name);
                self.sql.push(')');
            }
        }
        // `exp` overflows, and the error repeats this text, which `classify_mysql` recognizes...
        let _ = write!(self.sql, " or exp(1000 + length('{UPSERT_MISMATCH}'))");

        Ok(())
    }

    /// The document that the first `depth` keys of every write lead to in the JSON column `column`,
    /// with the writes in it. Each nested document is set whole, because the databases' JSON
    /// functions don't create a missing parent.
    fn json_write(&mut self, column: &ColumnRef, depth: usize, writes: &[(&[JsonKey], &Expr)]) -> Result<()> {
        // A write to the whole document replaces the writes before it...
        let whole = writes.iter().rposition(|(json, _)| json.len() == depth);
        let nested = &writes[whole.map_or(0, |index| index + 1)..];
        let mut children: Vec<Vec<(&[JsonKey], &Expr)>> = Vec::new();
        for write in nested {
            match children.iter_mut().find(|child| child[0].0[depth] == write.0[depth]) {
                Some(child) => child.push(*write),
                None => children.push(vec![*write]),
            }
        }

        let postgres = matches!(self.driver, Driver::RedDb | Driver::Postgres);
        let set = if postgres { "jsonb_set(" } else { "json_set(" };
        self.sql.push_str(&set.repeat(children.len()));
        match whole {
            Some(index) => self.json_value(writes[index].1)?,
            None => self.json_container(column, &nested[0].0[..depth], &nested[0].0[depth])?,
        }
        for child in &children {
            let key = &child[0].0[depth..=depth];
            self.sql.push_str(", ");
            if postgres {
                self.postgres_json_path(key)?;
            } else {
                self.json_path(key)?;
            }
            self.sql.push_str(", ");
            self.json_write(column, depth + 1, child)?;
            self.sql.push(')');
        }

        Ok(())
    }

    /// The object or array at `json` that holds `next`, or an empty one when the path is missing
    /// or holds a JSON null.
    fn json_container(&mut self, column: &ColumnRef, json: &[JsonKey], next: &JsonKey) -> Result<()> {
        let empty = match next {
            JsonKey::Key(_) => "{}",
            JsonKey::Index(_) => "[]",
        };
        match self.driver {
            Driver::RedDb | Driver::Postgres => {
                self.sql.push_str("coalesce(nullif(");
                self.column_name(column);
                self.sql.push_str("::jsonb #> ");
                self.postgres_json_path(json)?;
                let _ = write!(self.sql, ", 'null'::jsonb), '{empty}'::jsonb)");
            }
            Driver::Sqlite => {
                self.sql.push_str("coalesce(nullif(");
                self.column_name(column);
                self.sql.push_str(" -> ");
                self.json_path(json)?;
                let _ = write!(self.sql, ", 'null'), '{empty}')");
            }
            Driver::MySql | Driver::MariaDb => {
                self.sql.push_str("case when json_type(json_extract(");
                self.column_name(column);
                self.sql.push_str(", ");
                self.json_path(json)?;
                self.sql.push_str(")) <> json_type('null') then json_extract(");
                self.column_name(column);
                self.sql.push_str(", ");
                self.json_path(json)?;
                let _ = write!(self.sql, ") else json_extract('{empty}', '$') end");
            }
        }

        Ok(())
    }

    /// A value written into a JSON document.
    fn json_value(&mut self, value: &Expr) -> Result<()> {
        match (self.driver, &value.0) {
            (Driver::RedDb | Driver::Postgres, ExprKind::Value(value)) => {
                self.bind(Value::Json(Some(value.to_encoded_json()?)))
            }
            (Driver::RedDb | Driver::Postgres, _) => {
                self.sql.push_str("coalesce(to_jsonb(");
                self.expr(value)?;
                self.sql.push_str("), 'null'::jsonb)");
            }
            (Driver::Sqlite, ExprKind::Value(value)) => {
                self.sql.push_str("json(");
                self.bind(Value::Text(Some(value.to_json_string()?.into())));
                self.sql.push(')');
            }
            // MySQL and MariaDB read a fraction in JSON text as a double, so a decimal
            // is written as a literal to keep its exact digits.
            (_, ExprKind::Value(Value::Decimal(Some(value)))) => {
                let _ = write!(self.sql, "{value}");
            }
            // Any other bound value would be converted from its SQL type, which turns
            // dates into MySQL datetimes and bytes into base64 strings, so bind the
            // value's JSON text, as PostgreSQL and SQLite do.
            (_, ExprKind::Value(value)) => {
                self.sql.push_str("json_extract(");
                self.bind(Value::Text(Some(value.to_json_string()?.into())));
                self.sql.push_str(", '$')");
            }
            _ => self.expr(value)?,
        }

        Ok(())
    }

    /// The path that PostgreSQL's `jsonb_set` and `#>` take, such as `'{"options",0}'`.
    fn postgres_json_path(&mut self, json: &[JsonKey]) -> Result<()> {
        self.sql.push_str("'{");
        for (index, key) in json.iter().enumerate() {
            self.separator(index, ",");
            match key {
                JsonKey::Key(key) => {
                    let _ = write!(self.sql, "\"{}\"", json_key(key)?);
                }
                JsonKey::Index(index) => {
                    let _ = write!(self.sql, "{index}");
                }
            }
        }
        self.sql.push_str("}'");

        Ok(())
    }

    fn insert(
        &mut self,
        table: &Source,
        rows: &[Values],
        conflict: Conflict<'_>,
        returning: Returning<'_>,
    ) -> Result<()> {
        let columns: Vec<&Target> = rows
            .first()
            .map(|row| row.0.iter().map(|(column, _)| column).collect())
            .unwrap_or_default();
        let names = columns
            .iter()
            .map(|column| match column {
                Target::Column(column) => assigned_name(column),
                Target::Json(_) => Err(json_insert()),
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = rows
            .iter()
            .enumerate()
            .map(|(index, row)| {
                if row.0.len() != columns.len() {
                    return Err(different_columns(index));
                }
                columns
                    .iter()
                    .map(|column| {
                        row.0
                            .iter()
                            .find_map(|(name, value)| (name == *column).then_some(value))
                            .ok_or_else(|| different_columns(index))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;

        self.sql.push_str(match (&conflict, self.driver) {
            (Conflict::Ignore, Driver::MySql | Driver::MariaDb) => "insert ignore into ",
            (Conflict::Ignore, Driver::Sqlite) => "insert or ignore into ",
            _ => "insert into ",
        });
        // An upsert's update may read the table through its alias, which MySQL can't name...
        self.table(
            "insert",
            table,
            matches!(self.driver, Driver::Postgres | Driver::Sqlite | Driver::RedDb),
        )?;
        if columns.is_empty() {
            match self.driver {
                Driver::RedDb | Driver::Postgres | Driver::Sqlite if rows.len() == 1 => {
                    self.sql.push_str(" default values")
                }
                Driver::RedDb | Driver::Postgres | Driver::Sqlite => {
                    return Err(crate::error::fail(
                        "an insert of several rows needs at least one column",
                    ));
                }
                Driver::MySql | Driver::MariaDb => {
                    self.sql.push_str(" () values ");
                    for index in 0..rows.len() {
                        self.separator(index, ", ");
                        self.sql.push_str("()");
                    }
                }
            }
        } else {
            self.sql.push_str(" (");
            for (index, name) in names.iter().enumerate() {
                self.separator(index, ", ");
                self.identifier(name);
            }
            self.sql.push_str(") values ");
            let prev = self.embed_as_query;
            self.embed_as_query = false;
            for (index, row) in rows.iter().enumerate() {
                self.separator(index, ", ");
                if let Err(error) = self.parenthesized(|compiler| compiler.list(row.iter().copied())) {
                    self.embed_as_query = prev;
                    return Err(error);
                }
            }
            self.embed_as_query = prev;
        }

        match conflict {
            Conflict::Fail => {}
            Conflict::Ignore => {
                if matches!(self.driver, Driver::Postgres | Driver::RedDb) {
                    self.sql.push_str(" on conflict do nothing");
                }
            }
            Conflict::Update { unique_by, updates } => {
                if unique_by.is_empty() {
                    return Err(crate::error::fail("`upsert` needs at least one `unique_by` column"));
                }
                if updates.0.is_empty() {
                    return Err(crate::error::fail("`upsert` needs at least one column to update"));
                }
                match self.driver {
                    Driver::RedDb | Driver::Postgres | Driver::Sqlite => {
                        self.sql.push_str(" on conflict ");
                        self.parenthesized(|compiler| compiler.list(unique_by))?;
                        self.sql.push_str(" do update set ");
                    }
                    Driver::MySql => self.sql.push_str(" as `excluded` on duplicate key update "),
                    Driver::MariaDb => self.sql.push_str(" on duplicate key update "),
                }
                let unique_match = matches!(self.driver, Driver::MySql | Driver::MariaDb).then_some(UniqueMatch {
                    table,
                    inserted: &names,
                    unique_by,
                });
                let prev = self.embed_as_query;
                self.embed_as_query = false;
                let outcome = self.assignments(updates, &[], unique_match);
                self.embed_as_query = prev;
                outcome?;
            }
        }
        match returning {
            Returning::Nothing => {}
            Returning::Id(_) if matches!(self.driver, Driver::MySql | Driver::MariaDb) => {}
            Returning::Id(column) => {
                self.sql.push_str(" returning ");
                self.identifier(column);
            }
            Returning::Row(columns) if self.driver.returns_inserted_rows() => {
                self.returning_columns(columns);
            }
            Returning::Row(_) => return Err(crate::error::fail("MySQL can't return an inserted row")),
        }

        Ok(())
    }

    fn returning_columns(&mut self, columns: &[Selection]) {
        self.sql.push_str(" returning ");
        // By name when it can, so the statement returns the same columns after a migration...
        // adds one, which a prepared statement on PostgreSQL requires...
        match returned_names(columns) {
            Some(names) => {
                for (index, name) in names.into_iter().enumerate() {
                    self.separator(index, ", ");
                    self.identifier(name);
                }
            }
            None => self.sql.push('*'),
        }
    }

    fn insert_select(&mut self, table: &Source, columns: &[Expr], source: &Select) -> Result<()> {
        self.sql.push_str("insert into ");
        self.table("insert", table, false)?;
        if !columns.is_empty() {
            self.sql.push_str(" (");
            for (index, column) in columns.iter().enumerate() {
                let name = match &column.0 {
                    ExprKind::Column(ColumnRef {
                        name: ColumnName::Named(name),
                        ..
                    }) => name,
                    ExprKind::Json(_) => return Err(json_insert()),
                    _ => return Err(crate::error::fail("`insert_using` columns must be column names")),
                };
                self.separator(index, ", ");
                self.identifier(name);
            }
            self.sql.push(')');
        }
        self.sql.push(' ');
        self.select(source)
    }

    /// An update that reads `from` too joins it to the table on MySQL and MariaDB, and lists it after
    /// the assignments on PostgreSQL and SQLite.
    fn update(
        &mut self,
        query: &Select,
        from: Option<(&Source, &Condition)>,
        values: &Values,
        returning: bool,
    ) -> Result<()> {
        single_table("update", query)?;
        if values.0.is_empty() {
            return Err(crate::error::fail("`update` needs at least one column"));
        }
        self.sql.push_str("update ");
        self.table("update", &query.from, true)?;
        let joins = matches!(self.driver, Driver::MySql | Driver::MariaDb);
        if let Some((source, on)) = from
            && joins
        {
            self.sql.push_str(" inner join ");
            self.source(source)?;
            self.sql.push_str(" on ");
            self.condition(on, Group::Top)?;
        }
        self.sql.push_str(" set ");
        let table: Vec<String> = from
            .and_then(|_| query.from.qualifier())
            .map(|name| name.split('.').map(str::to_owned).collect())
            .unwrap_or_default();
        let prev = self.embed_as_query;
        self.embed_as_query = false;
        let outcome = self.assignments(values, &table, None);
        self.embed_as_query = prev;
        outcome?;
        match from {
            Some((source, on)) if !joins => {
                self.sql.push_str(" from ");
                self.source(source)?;
                let conditions: Vec<Condition> = std::iter::once(on).chain(&query.filter).cloned().collect();
                self.filter(" where ", &conditions)?;
            }
            _ => self.filter(" where ", &query.filter)?,
        }
        if returning {
            if !matches!(self.driver, Driver::Postgres | Driver::Sqlite | Driver::RedDb) {
                return Err(crate::error::fail(format!(
                    "{} can't return an updated row",
                    self.driver
                )));
            }
            self.returning_columns(&query.columns);
        }

        Ok(())
    }

    fn delete(&mut self, query: &Select) -> Result<()> {
        single_table("delete", query)?;
        self.sql.push_str("delete ");
        // MySQL deletes from an aliased table only when the alias names the target...
        if matches!(self.driver, Driver::MySql | Driver::MariaDb)
            && let SourceKind::Table { alias: Some(alias), .. } = &query.from.0
        {
            self.identifier(alias);
            self.sql.push(' ');
        }
        self.sql.push_str("from ");
        self.table("delete", &query.from, true)?;
        self.filter(" where ", &query.filter)
    }

    fn truncate(&mut self, table: &Source) -> Result<()> {
        self.sql.push_str(match self.driver {
            Driver::RedDb => "delete from ",
            Driver::Postgres => "truncate ",
            Driver::MySql | Driver::MariaDb => "truncate table ",
            Driver::Sqlite => "delete from ",
        });
        self.table("truncate", table, false)?;
        if self.driver == Driver::Postgres {
            self.sql.push_str(" restart identity cascade");
        }

        Ok(())
    }

    /// The table a write changes. Only tables can be written.
    fn table(&mut self, statement: &str, source: &Source, alias: bool) -> Result<()> {
        let SourceKind::Table {
            name,
            alias: table_alias,
        } = &source.0
        else {
            return Err(crate::error::fail(format!(
                "`{statement}` needs a table, not a subquery, a union, or raw SQL"
            )));
        };
        self.sql.push_str(&name.quoted(self.driver));
        if let Some(table_alias) = table_alias.as_ref().filter(|_| alias) {
            self.sql.push_str(" as ");
            self.identifier(table_alias);
        }

        Ok(())
    }

    /// Copy raw SQL, writing this driver's placeholder for each captured value.
    fn raw(&mut self, raw: &Raw) -> Result<()> {
        if raw.empty_list {
            return Err(crate::error::fail("a `{...values}` list in `db::raw!` is empty"));
        }
        for part in &raw.parts {
            match part {
                RawPart::Sql(sql) => self.sql.push_str(sql.as_str()),
                RawPart::Expr(expr) => self.raw_operand(expr)?,
            }
        }

        Ok(())
    }

    /// Write an expression between raw SQL, parenthesized when an operator beside it could split it.
    fn raw_operand(&mut self, expr: &Expr) -> Result<()> {
        match &expr.0 {
            ExprKind::Value(value) => self.bind(value.clone()),
            ExprKind::Binary(..) | ExprKind::Json(_) | ExprKind::Raw(_) => {
                self.parenthesized(|compiler| compiler.expr(expr))?;
            }
            _ => self.expr(expr)?,
        }

        Ok(())
    }

    fn list<'e>(&mut self, items: impl IntoIterator<Item = &'e Expr>) -> Result<()> {
        for (index, item) in items.into_iter().enumerate() {
            self.separator(index, ", ");
            self.expr(item)?;
        }

        Ok(())
    }

    fn parenthesized(&mut self, inner: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        self.sql.push('(');
        inner(self)?;
        self.sql.push(')');

        Ok(())
    }

    fn bind(&mut self, value: Value<'static>) {
        self.parameters.write(self.driver, &mut self.sql, value);
        self.binding_count += 1;
    }

    fn identifier(&mut self, name: &str) {
        push_quoted(&mut self.sql, self.driver, name);
    }

    fn separator(&mut self, index: usize, separator: &str) {
        if index > 0 {
            self.sql.push_str(separator);
        }
    }
}

/// PostgreSQL reuses a prepared statement's parameter types for the same SQL, so `find(1)` after
/// `find(id)` with an `i64` would send four bytes where it expects eight. Every integer binds as
/// `bigint` and every float as `double precision`, which PostgreSQL converts for narrower columns.
fn widened(value: Value<'static>) -> Value<'static> {
    match value {
        Value::SmallInteger(value) => Value::BigInteger(value.map(i64::from)),
        Value::Integer(value) => Value::BigInteger(value.map(i64::from)),
        Value::Real(value) => Value::Double(value.map(f64::from)),
        value => value,
    }
}

/// The name a write assigns to. A star names no column.
fn assigned_name(column: &ColumnRef) -> Result<&str> {
    column
        .named()
        .ok_or_else(|| crate::error::fail("can't assign a value to `*`"))
}

fn json_insert() -> crate::Error {
    crate::error::fail("insert columns can't have JSON paths")
}

/// The JSON path of an expression, empty unless it's a path into a JSON column.
fn column_json_path(expr: &Expr) -> &[JsonKey] {
    match &expr.0 {
        ExprKind::Json(path) => &path.keys,
        _ => &[],
    }
}

/// A scalar as SQLite's `json_each` reports it. It reports an object or array as JSON text, which
/// says nothing about containment, so those have none.
fn json_each_value(element: serde_json::Value) -> Option<Value<'static>> {
    Some(match element {
        serde_json::Value::Null => Value::Text(None),
        serde_json::Value::Bool(value) => Value::Boolean(Some(value)),
        serde_json::Value::Number(number) => match number.as_i64() {
            Some(integer) => Value::BigInteger(Some(integer)),
            None => Value::Double(number.as_f64()),
        },
        serde_json::Value::String(text) => Value::Text(Some(text.into())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => return None,
    })
}

/// A `like` pattern as a `glob` pattern: `%` becomes `*`, `_` becomes `?`, and `*`, `?`, and `[`
/// match only themselves. With `Escape::Backslash`, `\` makes the next character match only itself.
fn glob_pattern(pattern: &str, escape: Escape) -> String {
    let literal = |glob: &mut String, character| match character {
        '*' | '?' | '[' => {
            let _ = write!(glob, "[{character}]");
        }
        character => glob.push(character),
    };
    let mut glob = String::with_capacity(pattern.len());
    let mut characters = pattern.chars();
    while let Some(character) = characters.next() {
        match character {
            '%' => glob.push('*'),
            '_' => glob.push('?'),
            '\\' if escape == Escape::Backslash => literal(&mut glob, characters.next().unwrap_or('\\')),
            character => literal(&mut glob, character),
        }
    }

    glob
}

/// A non-null value that isn't text, which PostgreSQL compares with a JSON path as `jsonb`.
fn is_json_scalar(expr: &Expr) -> bool {
    matches!(&expr.0, ExprKind::Value(value) if !value.is_null() && !matches!(value, Value::Text(_)))
}

fn is_json(expr: &Expr) -> bool {
    matches!(expr.0, ExprKind::Value(Value::Json(_)))
}

/// Keys become SQL string literals, so only characters that need no escaping on any driver pass.
fn json_key(key: &str) -> Result<&str> {
    if !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-') {
        return Ok(key);
    }

    Err(crate::error::fail(format!(
        "JSON path key `{key}` must contain only letters, digits, `_`, and `-`"
    )))
}

/// The PostgreSQL text search configuration of a search or a full-text index, `english` unless one
/// is set. A full-text index serves a search only when both use the same configuration.
pub(crate) fn search_language(language: Option<&str>) -> Result<&str> {
    sql_name(language.unwrap_or("english"))
}

/// A name written into SQL without quotes or escaping, such as a search configuration, a
/// character set, or a storage engine, so it may contain only letters, digits, and `_`.
pub(crate) fn sql_name(name: &str) -> Result<&str> {
    if !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Ok(name);
    }

    Err(crate::error::fail(format!(
        "`{name}` must contain only letters, digits, and `_`"
    )))
}

fn vectors_unsupported() -> crate::Error {
    crate::error::fail("vectors run only on PostgreSQL with pgvector and on MariaDB 11.7 or later")
}

fn search_mode_error(mode: &str, driver: &str) -> crate::Error {
    crate::error::fail(format!("`{mode}` full-text search runs only on {driver}"))
}

/// Updates and deletes change one table's filtered rows, so they reject every clause that would
/// choose other rows.
fn single_table(statement: &str, query: &Select) -> Result<()> {
    match choosing_clause(query, false) {
        None => Ok(()),
        Some(clause) => Err(crate::error::fail(format!(
            "`{statement}` can't use {clause}; filter with a subquery instead"
        ))),
    }
}

/// `truncate` deletes every row of a table, so it rejects every clause that would choose rows.
pub(super) fn whole_table(query: &Select) -> Result<()> {
    match choosing_clause(query, true) {
        None => Ok(()),
        Some(clause) => Err(crate::error::fail(format!(
            "`truncate` deletes every row, so it can't use {clause}; use `delete` for the rows a query matches"
        ))),
    }
}

/// The first clause of `query` that chooses which rows a write changes, counting its filter only
/// when `filter` is set.
fn choosing_clause(query: &Select, filter: bool) -> Option<&'static str> {
    [
        (filter && !query.filter.is_empty(), "a filter"),
        (!query.joins.is_empty(), "a join"),
        (!query.having.is_empty(), "`having`"),
        (!query.order_by.is_empty(), "`order_by`"),
        (query.limit.is_some(), "`limit`"),
        (query.offset.is_some(), "`offset`"),
    ]
    .into_iter()
    .find_map(|(used, clause)| used.then_some(clause))
}

const fn operator_sql(operator: Operator) -> &'static str {
    match operator {
        Operator::Eq => " = ",
        Operator::Ne => " <> ",
        Operator::Lt => " < ",
        Operator::Le => " <= ",
        Operator::Gt => " > ",
        Operator::Ge => " >= ",
    }
}

fn different_columns(index: usize) -> crate::Error {
    crate::error::fail(format!(
        "row {} of the insert has different columns than row 1",
        index + 1
    ))
}

/// A vector as the text pgvector and MariaDB's `vec_fromtext` read, such as `[0.1,0.2]`.
pub(crate) fn vector_text(embedding: &[f32]) -> String {
    let mut text = String::with_capacity(embedding.len() * 10 + 2);
    text.push('[');
    for (index, component) in embedding.iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        let _ = write!(text, "{component}");
    }
    text.push(']');
    text
}

/// The names of `columns` for an insert's `returning` clause, when each is a named column of the
/// table, or `None` when the query selects every column or anything else.
fn returned_names(columns: &[Selection]) -> Option<Vec<&str>> {
    if columns.is_empty() {
        return None;
    }
    columns
        .iter()
        .map(|column| match (&column.expr.0, &column.alias) {
            (
                ExprKind::Column(ColumnRef {
                    name: ColumnName::Named(name),
                    ..
                }),
                None,
            ) => Some(name.as_str()),
            _ => None,
        })
        .collect()
}

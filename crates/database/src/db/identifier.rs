use super::Driver;

/// Quote an identifier for `driver`, including a schema-qualified one such as `analytics.events`.
/// Check it with [`is_identifier_path`] first.
pub fn quote(driver: Driver, identifier: &str) -> String {
    let mut quoted = String::with_capacity(identifier.len() + 2);
    for (index, part) in identifier.split('.').enumerate() {
        if index > 0 {
            quoted.push('.');
        }
        push_quoted(&mut quoted, driver, part);
    }

    quoted
}

/// A table's name, with the schema it's in when the name is qualified, as in `analytics.events`.
/// On MySQL and MariaDB, the schema is a database, and on SQLite, an attached database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TableName {
    pub(crate) schema: Option<String>,
    pub(crate) name: String,
}

impl TableName {
    pub(crate) fn parse(table: &str) -> Self {
        match table.rsplit_once('.') {
            Some((schema, name)) => Self {
                schema: Some(schema.to_owned()),
                name: name.to_owned(),
            },
            None => Self {
                schema: None,
                name: table.to_owned(),
            },
        }
    }

    /// The SQLite database the table is in, `main` unless the name is qualified.
    pub(crate) fn sqlite_schema(&self) -> &str {
        self.schema.as_deref().unwrap_or("main")
    }

    /// The name, quoted for the driver, with its schema when it has one.
    pub(crate) fn quoted(&self, driver: Driver) -> String {
        self.in_schema(driver, &self.name)
    }

    /// Another name in the table's schema, such as one of its indexes, quoted for the driver.
    pub(crate) fn in_schema(&self, driver: Driver, name: &str) -> String {
        let mut sql = self
            .schema
            .as_deref()
            .map(|schema| quote(driver, schema) + ".")
            .unwrap_or_default();
        push_quoted(&mut sql, driver, name);
        sql
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(schema) = &self.schema {
            write!(f, "{schema}.")?;
        }
        f.write_str(&self.name)
    }
}

/// Append one quoted identifier, doubling any quote character inside it, so a name never becomes SQL syntax.
pub(crate) fn push_quoted(sql: &mut String, driver: Driver, name: &str) {
    // SQLite reads a double-quoted name it can't resolve as a string literal, so a misspelled...
    // column would match nothing instead of failing. It never reads a backtick-quoted name that way...
    let quote = match driver {
        Driver::MySql | Driver::MariaDb | Driver::Sqlite => '`',
        Driver::Postgres | Driver::RedDb => '"',
    };
    sql.push(quote);
    for c in name.chars() {
        if c == quote {
            sql.push(quote);
        }
        sql.push(c);
    }
    sql.push(quote);
}

pub fn is_identifier_path(table: &str) -> bool {
    let is_identifier = |part: &str| {
        part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    };

    table.split('.').count() <= 2 && table.split('.').all(is_identifier)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_are_identifiers_optionally_qualified_by_a_schema() {
        assert!(is_identifier_path("cache"));
        assert!(is_identifier_path("_cache_2"));
        assert!(is_identifier_path("app.cache"));
        assert!(!is_identifier_path(""));
        assert!(!is_identifier_path("2cache"));
        assert!(!is_identifier_path("cache entries"));
        assert!(!is_identifier_path("a.b.c"));
        assert!(!is_identifier_path("cache\"; DROP TABLE users; --"));
        assert!(!is_identifier_path("app."));
    }
}

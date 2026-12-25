//! What a query's span exports as `db.query.text`: its SQL with every literal replaced by `?`.

use super::Driver;

/// `sql` with each quoted string, number, hex or binary literal, and PostgreSQL dollar-quoted
/// string replaced by `?`, and comments removed. Placeholders such as `$1` and `?` stay as
/// written. Returns `None` when the text can't be parsed, such as with an unterminated quote, so
/// the span leaves the text out rather than export a literal.
pub(super) fn sanitize(sql: &str, driver: Driver) -> Option<String> {
    let mysql = matches!(driver, Driver::MySql | Driver::MariaDb);
    let backslash_quotes = mysql || driver == Driver::RedDb;
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        let rest = &sql[i..];
        let follows_word = i > 0 && is_word(bytes[i - 1]);
        match byte {
            b'\'' => {
                i = string_end(bytes, i, b'\'', backslash_quotes)?;
                out.push('?');
            }
            // MySQL quotes strings with double quotes too; elsewhere they quote identifiers...
            b'"' if backslash_quotes => {
                i = string_end(bytes, i, b'"', true)?;
                out.push('?');
            }
            b'"' | b'`' => {
                let end = string_end(bytes, i, byte, false)?;
                out.push_str(&sql[i..end]);
                i = end;
            }
            // A prefixed string, such as `x'ff'`, `b'01'`, `E'\n'`, or `N'name'`...
            b'x' | b'X' | b'b' | b'B' | b'e' | b'E' | b'n' | b'N'
                if !follows_word && bytes.get(i + 1) == Some(&b'\'') =>
            {
                let backslashes = backslash_quotes || matches!(byte, b'e' | b'E');
                i = string_end(bytes, i + 1, b'\'', backslashes)?;
                out.push('?');
            }
            b'-' if rest.starts_with("--") => {
                i += rest.find('\n').unwrap_or(rest.len());
            }
            b'#' if mysql => {
                i += rest.find('\n').unwrap_or(rest.len());
            }
            b'/' if rest.starts_with("/*") => {
                i += 2 + rest[2..].find("*/")? + 2;
                out.push(' ');
            }
            b'$' if !follows_word => {
                let digits = rest[1..].bytes().take_while(u8::is_ascii_digit).count();
                if digits > 0 {
                    out.push_str(&rest[..=digits]);
                    i += 1 + digits;
                    continue;
                }
                // A dollar-quoted string, such as `$$text$$` or `$tag$text$tag$`...
                let tag_length = rest[1..].bytes().take_while(|byte| is_word(*byte)).count();
                if rest.as_bytes().get(1 + tag_length) != Some(&b'$') {
                    out.push('$');
                    i += 1;
                    continue;
                }
                let tag = &rest[..tag_length + 2];
                i += tag.len() + rest[tag.len()..].find(tag)? + tag.len();
                out.push('?');
            }
            b'0'..=b'9' if !follows_word => {
                i += number_length(&bytes[i..]);
                out.push('?');
            }
            b'.' if !follows_word && bytes.get(i + 1).is_some_and(u8::is_ascii_digit) => {
                i += number_length(&bytes[i..]);
                out.push('?');
            }
            _ => {
                let length = rest.chars().next().map_or(1, char::len_utf8);
                out.push_str(&rest[..length]);
                i += length;
            }
        }
    }

    Some(out)
}

/// Where the string quoted by `quote` at `start` ends, after its closing quote. A doubled quote
/// continues the string, as does a backslash escape when `backslashes` allows it.
pub(super) fn string_end(bytes: &[u8], start: usize, quote: u8, backslashes: bool) -> Option<usize> {
    let mut i = start + 1;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' if backslashes => i += 2,
            byte if byte == quote && bytes.get(i + 1) == Some(&quote) => i += 2,
            byte if byte == quote => return Some(i + 1),
            _ => i += 1,
        }
    }

    None
}

/// The length of the number at the start of `bytes`: decimal with an optional fraction and
/// exponent, or a `0x` or `0b` literal.
fn number_length(bytes: &[u8]) -> usize {
    if bytes.len() > 2 && bytes[0] == b'0' && matches!(bytes[1], b'x' | b'X' | b'b' | b'B') {
        return 2 + bytes[2..].iter().take_while(|byte| byte.is_ascii_hexdigit()).count();
    }
    let mut i = bytes.iter().take_while(|byte| byte.is_ascii_digit()).count();
    if bytes.get(i) == Some(&b'.') {
        i += 1 + bytes[i + 1..].iter().take_while(|byte| byte.is_ascii_digit()).count();
    }
    if matches!(bytes.get(i), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(i + 1), Some(b'+' | b'-')));
        let digits = bytes[(i + 1 + sign).min(bytes.len())..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count();
        if digits > 0 {
            i += 1 + sign + digits;
        }
    }

    i
}

fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_become_placeholders_and_placeholders_stay() {
        for (driver, sql, sanitized) in [
            (
                Driver::Postgres,
                r#"select "id" from "users" where "email" = 'a@b.test' and "age" > 41 and "id" = $1"#,
                r#"select "id" from "users" where "email" = ? and "age" > ? and "id" = $1"#,
            ),
            (
                Driver::Postgres,
                "select 'it''s'::text, 1.5e3, .5, -7",
                "select ?::text, ?, ?, -?",
            ),
            (
                Driver::Postgres,
                "select $$secret$$, $tag$a $$ b$tag$, E'a\\'b'",
                "select ?, ?, ?",
            ),
            (
                Driver::Postgres,
                "select x'ff', b'01', table2.col1 from t1",
                "select ?, ?, table2.col1 from t1",
            ),
            (
                Driver::Sqlite,
                "select * from t -- token 'abc'\nwhere a = ? /* 42 */",
                "select * from t \nwhere a = ?  ",
            ),
            (
                Driver::MySql,
                r#"select `t1`.`id` from `t1` where a = "secret" and b = 'it\'s' and c = 0xFF"#,
                "select `t1`.`id` from `t1` where a = ? and b = ? and c = ?",
            ),
            (Driver::MySql, "select ? # 99\n", "select ? \n"),
        ] {
            assert_eq!(sanitize(sql, driver).as_deref(), Some(sanitized), "{sql}");
        }
    }

    #[test]
    fn unparsable_text_is_left_out() {
        assert_eq!(sanitize("select 'secret", Driver::Postgres), None);
        assert_eq!(sanitize("select $$secret", Driver::Postgres), None);
        assert_eq!(sanitize("select /* secret", Driver::Sqlite), None);
        // PostgreSQL's standard strings don't escape with backslashes, so this one ends after `\`...
        assert_eq!(
            sanitize(r"select 'a\', 'secret'", Driver::Postgres).as_deref(),
            Some("select ?, ?")
        );
        // ...while MySQL's do, so the quote never closes...
        assert_eq!(sanitize(r"select 'a\'", Driver::MySql), None);
    }
}

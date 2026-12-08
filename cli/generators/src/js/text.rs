//! How JavaScript and protoplugin quote and compare strings.

use std::cmp::Ordering;
use std::fmt::Write;

/// A string as `JSON.stringify` writes it.
pub fn json_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len().saturating_add(2));
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < ' ' => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A string literal as protoplugin's `escapeString` writes it, for import paths: only
/// backslashes, double quotes and line breaks are escaped.
pub fn escape_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len().saturating_add(2));
    out.push('"');
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\r' => out.push_str("\\r"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// A value in a `//` comment of the preamble, escaped like the body of a string literal, and U+2028
/// and U+2029 too, which end a line comment: protoplugin's `escapeValue`.
pub fn escape_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            c => out.push(c),
        }
    }
    out
}

/// Compares two identifiers as `String.prototype.localeCompare` does in Node, with ICU's root
/// collation, which every locale shares for these characters: `_`, then `$`, then digits, then
/// letters, regardless of case, and only then lowercase before uppercase. Imported names are
/// sorted so; they are protobuf identifiers with `$` added, so other characters, which compare
/// by code point after letters here, don't occur.
pub fn locale_compare(a: &str, b: &str) -> Ordering {
    fn primary(c: char) -> (u8, u32) {
        match c {
            '_' => (0, 0),
            '$' => (1, 0),
            '0'..='9' => (2, u32::from(c)),
            c if c.is_ascii_alphabetic() => (3, u32::from(c.to_ascii_lowercase())),
            c => (4, u32::from(c)),
        }
    }
    a.chars()
        .map(primary)
        .cmp(b.chars().map(primary))
        .then_with(|| {
            a.chars()
                .map(|c| c.is_ascii_uppercase())
                .cmp(b.chars().map(|c| c.is_ascii_uppercase()))
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_sort_as_node_sorts_them() {
        // As `[...].sort((a, b) => a.localeCompare(b))` sorts them in Node 26.
        let want = [
            "_a",
            "$a",
            "0a",
            "a",
            "A",
            "a_b",
            "a$b",
            "a0",
            "ab",
            "aB",
            "Ab",
            "b",
            "B",
            "EmptyBytes",
            "emptyMessage",
            "Foo_Bar",
            "Foo$",
            "Foo$1",
            "FooBar",
            "fooSchema",
            "FooSchema",
            "Int64Zero",
            "intKey",
        ];
        let mut names = want;
        names.reverse();
        names.sort_by(|a, b| locale_compare(a, b));
        assert_eq!(names, want);
    }

    #[test]
    fn strings_are_quoted_as_javascript_quotes_them() {
        assert_eq!(json_string("a\"b\\c\n\u{1}"), "\"a\\\"b\\\\c\\n\\u0001\"");
        assert_eq!(escape_string("a\"b\\c\n\t"), "\"a\\\"b\\\\c\\n\t\"");
        assert_eq!(escape_value("a\u{2028}\"b"), "a\\u2028\\\"b");
    }
}

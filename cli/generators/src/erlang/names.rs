//! The Erlang names of protobuf things, as `trevrpc_gen_names` has them: the snake case of
//! functions and modules, atoms in source, and the names of the generated modules.

use std::fmt::Write as _;

/// The words `erl_scan:reserved_word/1` reserves in OTP 29, `maybe` and `else` included, which
/// an atom must be quoted to be.
const RESERVED_WORDS: [&str; 29] = [
    "after", "and", "andalso", "band", "begin", "bnot", "bor", "bsl", "bsr", "bxor", "case",
    "catch", "cond", "div", "end", "fun", "if", "let", "not", "of", "or", "orelse", "receive",
    "rem", "try", "when", "xor", "maybe", "else",
];

/// The options that name the generated modules: `module_prefix`, `pb_suffix` and
/// `service_suffix`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Modules {
    pub prefix: String,
    pub pb_suffix: String,
    pub service_suffix: String,
}

/// A protobuf identifier in snake case: `SayHello` is `say_hello`, `HTTPRequest` `http_request`
/// and `GetV2` `get_v2`. A capital starts a word after a lower-case letter or a digit, and so does
/// the last capital of a run before a lower-case letter. Only ASCII letters have a case, as the
/// plugin reads names byte by byte.
#[must_use]
pub fn snake(name: &str) -> String {
    let mut snake = String::with_capacity(name.len());
    let mut previous: Option<char> = None;
    let mut chars = name.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_ascii_uppercase() {
            let next = chars.peek().copied();
            let starts = previous.is_some_and(|previous| {
                previous != '_'
                    && (is_lower_or_digit(previous)
                        || (previous.is_ascii_uppercase()
                            && next.is_some_and(|next| next.is_ascii_lowercase())))
            });
            if starts {
                snake.push('_');
            }
            snake.push(c.to_ascii_lowercase());
        } else {
            snake.push(c);
        }
        previous = Some(c);
    }
    snake
}

const fn is_lower_or_digit(c: char) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}

/// The full name of `name` in package `package`: `example.v1.Greeter`, or `Greeter` without a
/// package.
#[must_use]
pub fn qualified(package: &str, name: &str) -> String {
    if package.is_empty() {
        name.to_owned()
    } else {
        format!("{package}.{name}")
    }
}

/// `name` as an atom in Erlang source, as `io_lib:write_atom/1` writes it: quoted where it must
/// be (a reserved word such as `receive`, or one that starts with an underscore), with the escapes
/// of `io_lib`'s quoted strings.
#[must_use]
pub fn atom(name: &str) -> String {
    if !needs_quotes(name) {
        return name.to_owned();
    }
    let mut quoted = String::with_capacity(name.len().saturating_add(2));
    quoted.push('\'');
    for c in name.chars() {
        match c {
            '\'' => quoted.push_str("\\'"),
            '\\' => quoted.push_str("\\\\"),
            ' '..='~' | '\u{a0}'.. => quoted.push(c),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            '\u{b}' => quoted.push_str("\\v"),
            '\u{8}' => quoted.push_str("\\b"),
            '\u{c}' => quoted.push_str("\\f"),
            '\u{1b}' => quoted.push_str("\\e"),
            '\u{7f}' => quoted.push_str("\\d"),
            // The other control characters, as three octal digits.
            _ => {
                let _ = write!(quoted, "\\{:03o}", u32::from(c));
            }
        }
    }
    quoted.push('\'');
    quoted
}

/// Whether `io_lib` quotes the atom `name`: a reserved word, or one that doesn't start with a
/// lower-case letter or has a character an unquoted atom can't.
fn needs_quotes(name: &str) -> bool {
    if RESERVED_WORDS.contains(&name) {
        return true;
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if is_atom_start(first) => !chars.all(is_name_char),
        _ => true,
    }
}

/// A lower-case letter of Latin-1, which starts an unquoted atom.
fn is_atom_start(c: char) -> bool {
    c.is_ascii_lowercase() || (('\u{df}'..='\u{ff}').contains(&c) && c != '\u{f7}')
}

/// A character of an unquoted atom after its first: a letter or a digit of Latin-1, `_` or `@`.
fn is_name_char(c: char) -> bool {
    is_atom_start(c)
        || c.is_ascii_uppercase()
        || (('\u{c0}'..='\u{de}').contains(&c) && c != '\u{d7}')
        || c.is_ascii_digit()
        || c == '_'
        || c == '@'
}

/// What of `value` an Erlang `re` pattern anchored with `^` and `$` must match, when nothing it
/// matches is a line feed: `value` without one final line feed, as `$` matches before it too.
#[must_use]
pub fn anchored(value: &str) -> &str {
    value.strip_suffix('\n').unwrap_or(value)
}

/// Checks `value`, the value of parameter `name`, which goes in the names of Erlang modules: it
/// must keep them atoms that need no quotes.
///
/// # Errors
///
/// A value with another character than a lower-case letter, a digit or an underscore. As the
/// plugin matches it with `^[a-z0-9_]*$`, whose `$` matches before a final line feed too, a value
/// may end in one.
pub fn check_part(name: &str, value: &str) -> Result<(), String> {
    if anchored(value)
        .bytes()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
    {
        Ok(())
    } else {
        Err(format!(
            "invalid {name} \"{value}\": expected lower-case letters, digits and underscores"
        ))
    }
}

/// The module of a proto file's messages: the file's base name in snake case, with the prefix
/// before and `pb_suffix` after; `foo/bar.proto` is `bar_pb` by default, as gpb names it.
#[must_use]
pub fn message_module(file: &str, modules: &Modules) -> String {
    let base = file.rsplit('/').next().unwrap_or(file);
    let base = base.strip_suffix(".proto").unwrap_or(base);
    format!(
        "{}{}{}",
        modules.prefix,
        identifier(base),
        modules.pb_suffix
    )
}

/// The module of a service: its package and name in snake case, joined by underscores;
/// `trevrpc.interop.v1.Echo` is `trevrpc_interop_v1_echo`.
#[must_use]
pub fn service_module(package: &str, service: &str, modules: &Modules) -> String {
    let parts: Vec<String> = package
        .split('.')
        .filter(|part| !part.is_empty())
        .map(identifier)
        .chain([identifier(service)])
        .collect();
    format!(
        "{}{}{}",
        modules.prefix,
        parts.join("_"),
        modules.service_suffix
    )
}

/// A name in snake case, each byte that can't be in an unquoted atom replaced by an underscore.
#[must_use]
pub fn identifier(name: &str) -> String {
    let mut identifier = String::with_capacity(name.len());
    for c in snake(name).chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' {
            identifier.push(c);
        } else {
            identifier.extend(std::iter::repeat_n('_', c.len_utf8()));
        }
    }
    identifier
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snake_case_starts_words_at_capitals() {
        for (name, want) in [
            ("SayHello", "say_hello"),
            ("HTTPRequest", "http_request"),
            ("GetHTTPStatus", "get_http_status"),
            ("GetV2", "get_v2"),
            ("already_snake", "already_snake"),
            ("Get_Foo", "get_foo"),
            ("ID", "id"),
            ("x", "x"),
        ] {
            assert_eq!(snake(name), want, "{name}");
        }
    }

    #[test]
    fn atoms_are_quoted_where_they_must_be() {
        assert_eq!(atom("receive"), "'receive'");
        assert_eq!(atom("maybe"), "'maybe'");
        assert_eq!(atom("unary"), "unary");
        assert_eq!(atom("pkg.Msg"), "'pkg.Msg'");
        assert_eq!(atom("_x"), "'_x'");
        assert_eq!(atom(""), "''");
        assert_eq!(atom("a\nb"), "'a\\nb'");
        assert_eq!(atom("a\u{1}\u{7f}\\'b"), "'a\\001\\d\\\\\\'b'");
    }

    #[test]
    fn module_names() {
        let modules = Modules {
            prefix: String::new(),
            pb_suffix: "_pb".to_owned(),
            service_suffix: String::new(),
        };
        assert_eq!(message_module("foo/bar.proto", &modules), "bar_pb");
        assert_eq!(message_module("My-File.proto", &modules), "my_file_pb");
        assert_eq!(message_module("a/.proto", &modules), "_pb");
        assert_eq!(message_module("b.proto.proto", &modules), "b_proto_pb");
        assert_eq!(
            service_module("trevrpc.interop.v1", "CompressedEcho", &modules),
            "trevrpc_interop_v1_compressed_echo"
        );
        assert_eq!(service_module("", "Echo", &modules), "echo");
        assert_eq!(identifier("é"), "__");
    }

    #[test]
    fn parts_may_end_in_a_line_feed() {
        assert!(check_part("module_prefix", "my_\n").is_ok());
        assert!(check_part("module_prefix", "my\n\n").is_err());
        assert!(check_part("module_prefix", "My-").is_err());
    }
}

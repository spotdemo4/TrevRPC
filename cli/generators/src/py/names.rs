//! Names and strings as protobuf-py (`protobuf._sanitization`) and Python's `str` methods make
//! them: identifier escaping, module path components, the plugin's snake case, and the
//! whitespace, line breaks and `repr` of Python strings.

use std::fmt::Write as _;

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

use sha2::{Digest, Sha256};

/// `python_keywords()`: the hard keywords of every Python version protobuf-py supports.
pub const PYTHON_KEYWORDS: [&str; 35] = [
    "False", "None", "True", "and", "as", "assert", "async", "await", "break", "class", "continue",
    "def", "del", "elif", "else", "except", "finally", "for", "from", "global", "if", "import",
    "in", "is", "lambda", "nonlocal", "not", "or", "pass", "raise", "return", "try", "while",
    "with", "yield",
];

/// The names a message or enum class must not take beyond the keywords (`_RESERVED_CLASS_NAMES`):
/// builtin types (`_DISALLOWED_CLASS_NAMES`) and message attributes (`_RESERVED_MESSAGE_ATTRS`).
const RESERVED_CLASS_NAMES: [&str; 15] = [
    "int",
    "str",
    "bytes",
    "float",
    "bool",
    "list",
    "dict",
    "has_field",
    "clear_field",
    "to_binary",
    "to_json",
    "from_binary",
    "from_json",
    "desc",
    "self",
];

/// Whether `name` is a Python keyword.
pub fn is_keyword(name: &str) -> bool {
    PYTHON_KEYWORDS.contains(&name)
}

/// `escape_public_identifier`: suffixes a reserved word, or one already suffixed, with `_`, and
/// prefixes a name that starts with `_` or `pb_` with `pb_`.
pub fn escape_public_identifier(ident: &str, reserved: impl Fn(&str) -> bool) -> String {
    let mut escaped = ident.to_owned();
    if reserved(ident.trim_end_matches('_')) {
        escaped.push('_');
    }
    if escaped.starts_with('_') || escaped.starts_with("pb_") {
        escaped.insert_str(0, "pb_");
    }
    escaped
}

/// `escape_class_name`: the name of the Python class of a message or enum.
pub fn escape_class_name(name: &str) -> String {
    let escaped = escape_public_identifier(name, |name| {
        is_keyword(name) || RESERVED_CLASS_NAMES.contains(&name)
    });
    if escaped.starts_with("ext_") {
        return format!("pb_{escaped}");
    }
    escaped
}

/// `escape_proto_module_component`: one component of the module path of a proto file. Every
/// character but an ASCII letter, digit or `_` becomes `_`, and with `escape_with_hash` a component
/// that changed gets the start of the SHA-256 of the original.
pub fn escape_proto_module_component(ident: &str, escape_with_hash: bool) -> String {
    let mut component: String = ident
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if component != ident && escape_with_hash {
        component.push('_');
        for byte in Sha256::digest(ident.as_bytes()).iter().take(4) {
            let _ = write!(component, "{byte:02x}");
        }
    }
    if component.starts_with(|c: char| c.is_ascii_digit()) {
        component.insert(0, '_');
    }
    let mut component = escape_public_identifier(&component, is_keyword);
    // The `_pb` suffix is reserved for the modules of proto files.
    if component.trim_end_matches('_').ends_with("_pb") {
        component.push('_');
    }
    component
}

/// The plugin's `_snake_case`: `_RE_UPPER_TO_LOWER` (`([^_])([A-Z][a-z]+)`) and then
/// `_RE_LOWER_TO_UPPER` (`([a-z0-9])([A-Z])`), each substituted with `\1_\2`, then lowercased.
pub fn snake_case(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    // ([^_])([A-Z][a-z]+), matched left to right without overlaps, as re.sub does.
    let mut first = Vec::with_capacity(chars.len());
    let mut rest = chars.as_slice();
    while let [c, tail @ ..] = rest {
        if let [upper, lower, ..] = tail
            && *c != '_'
            && upper.is_ascii_uppercase()
            && lower.is_ascii_lowercase()
        {
            let lowers = tail
                .iter()
                .skip(1)
                .take_while(|c| c.is_ascii_lowercase())
                .count();
            let (word, after) = tail.split_at(lowers.saturating_add(1));
            first.push(*c);
            first.push('_');
            first.extend_from_slice(word);
            rest = after;
        } else {
            first.push(*c);
            rest = tail;
        }
    }
    // ([a-z0-9])([A-Z]).
    let mut second = String::with_capacity(first.len());
    let mut rest = first.as_slice();
    while let [c, tail @ ..] = rest {
        if let [upper, after @ ..] = tail
            && (c.is_ascii_lowercase() || c.is_ascii_digit())
            && upper.is_ascii_uppercase()
        {
            second.push(*c);
            second.push('_');
            second.push(*upper);
            rest = after;
        } else {
            second.push(*c);
            rest = tail;
        }
    }
    second.to_lowercase()
}

/// Whether Python's `str.isspace` holds for `c`.
pub const fn is_python_space(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n'
            | '\u{0b}'
            | '\u{0c}'
            | '\r'
            | '\u{1c}'..='\u{1f}'
            | ' '
            | '\u{85}'
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
    )
}

/// Python's `str.strip()`.
pub fn python_strip(text: &str) -> &str {
    text.trim_matches(is_python_space)
}

/// Python's `str.rstrip()`.
pub fn python_rstrip(text: &str) -> &str {
    text.trim_end_matches(is_python_space)
}

/// Python's `str.splitlines()`: the lines of `text`, split at every line boundary Python knows,
/// `\r\n` as one, without a last empty line.
pub fn python_splitlines(text: &str) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut start = 0;
    let mut chars = text.char_indices().peekable();
    while let Some((index, c)) = chars.next() {
        let boundary = matches!(
            c,
            '\n' | '\r'
                | '\u{0b}'
                | '\u{0c}'
                | '\u{1c}'
                | '\u{1d}'
                | '\u{1e}'
                | '\u{85}'
                | '\u{2028}'
                | '\u{2029}'
        );
        if !boundary {
            continue;
        }
        lines.push(text.get(start..index).unwrap_or_default());
        let mut end = index.saturating_add(c.len_utf8());
        if c == '\r'
            && let Some((_, '\n')) = chars.peek()
        {
            chars.next();
            end = end.saturating_add(1);
        }
        start = end;
    }
    if start < text.len() {
        lines.push(text.get(start..).unwrap_or_default());
    }
    lines
}

/// Python's `repr` of a string.
pub fn python_repr(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut repr = String::with_capacity(text.len().saturating_add(2));
    repr.push(quote);
    for c in text.chars() {
        let code = u32::from(c);
        match c {
            _ if c == quote || c == '\\' => {
                repr.push('\\');
                repr.push(c);
            }
            '\t' => repr.push_str("\\t"),
            '\n' => repr.push_str("\\n"),
            '\r' => repr.push_str("\\r"),
            _ if code < 0x20 || code == 0x7f => {
                let _ = write!(repr, "\\x{code:02x}");
            }
            _ if code < 0x7f || is_printable(c) => repr.push(c),
            _ if code <= 0xff => {
                let _ = write!(repr, "\\x{code:02x}");
            }
            _ if code <= 0xffff => {
                let _ = write!(repr, "\\u{code:04x}");
            }
            _ => {
                let _ = write!(repr, "\\U{code:08x}");
            }
        }
    }
    repr.push(quote);
    repr
}

/// Python's `str.isprintable` for one character: false for separators and other characters
/// (categories Z and C), but for the space.
fn is_printable(c: char) -> bool {
    c == ' '
        || !matches!(
            c.general_category(),
            GeneralCategory::Control
                | GeneralCategory::Format
                | GeneralCategory::Surrogate
                | GeneralCategory::PrivateUse
                | GeneralCategory::Unassigned
                | GeneralCategory::SpaceSeparator
                | GeneralCategory::LineSeparator
                | GeneralCategory::ParagraphSeparator
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snake_case_follows_the_plugins_expressions() {
        for (name, want) in [
            ("SayHello", "say_hello"),
            ("HTTPServerName", "http_server_name"),
            ("getV2Thing", "get_v2_thing"),
            ("ABC", "abc"),
            ("_Foo", "_foo"),
            ("Foo_Bar", "foo_bar"),
            ("lowercase", "lowercase"),
            ("A1B", "a1_b"),
        ] {
            assert_eq!(snake_case(name), want, "{name}");
        }
    }

    #[test]
    fn module_components_are_escaped_as_protobuf_py_escapes_them() {
        for (component, hash, want) in [
            ("greeter", false, "greeter"),
            ("my-dir", false, "my_dir"),
            ("class", false, "class_"),
            ("class_", false, "class__"),
            ("1st", false, "pb__1st"),
            ("_private", false, "pb__private"),
            ("pb_thing", false, "pb_pb_thing"),
            ("foo_pb", false, "foo_pb_"),
            ("my-dir", true, "my_dir_e2012d90"),
        ] {
            assert_eq!(
                escape_proto_module_component(component, hash),
                want,
                "{component}"
            );
        }
    }

    #[test]
    fn class_names_are_escaped_as_protobuf_py_escapes_them() {
        assert_eq!(escape_class_name("Greeting"), "Greeting");
        assert_eq!(escape_class_name("int"), "int_");
        assert_eq!(escape_class_name("to_json__"), "to_json___");
        assert_eq!(escape_class_name("ext_Foo"), "pb_ext_Foo");
        assert_eq!(escape_class_name("_Hidden"), "pb__Hidden");
    }

    #[test]
    fn strings_split_and_quote_as_in_python() {
        assert_eq!(
            python_splitlines("a\r\nb\rc\u{2028}d\n"),
            vec!["a", "b", "c", "d"]
        );
        assert_eq!(python_splitlines(""), Vec::<&str>::new());
        assert_eq!(python_splitlines("a\n\nb"), vec!["a", "", "b"]);
        assert_eq!(python_repr("a,b"), "'a,b'");
        assert_eq!(python_repr("it's"), "\"it's\"");
        assert_eq!(python_repr("'\""), "'\\'\"'");
        assert_eq!(
            python_repr("a\tb\n\u{1}\u{7f}é\u{a0}\u{200b}"),
            "'a\\tb\\n\\x01\\x7fé\\xa0\\u200b'"
        );
    }
}

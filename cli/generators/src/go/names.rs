//! Go names, as protogen (`google.golang.org/protobuf/compiler/protogen` and its `internal/strs`)
//! makes them, so that the generated code names what protoc-gen-go generates.

use std::fmt::Write as _;

use unicode_properties::{GeneralCategory, GeneralCategoryGroup, UnicodeGeneralCategory};

/// Go's keywords, which `GoSanitized` prefixes with `_`.
const KEYWORDS: [&str; 25] = [
    "break",
    "case",
    "chan",
    "const",
    "continue",
    "default",
    "defer",
    "else",
    "fallthrough",
    "for",
    "func",
    "go",
    "goto",
    "if",
    "import",
    "interface",
    "map",
    "package",
    "range",
    "return",
    "select",
    "struct",
    "switch",
    "type",
    "var",
];

/// The names of Go's universe scope (`types.Universe.Names()`), which an import may not take.
pub const UNIVERSE: [&str; 44] = [
    "any",
    "append",
    "bool",
    "byte",
    "cap",
    "clear",
    "close",
    "comparable",
    "complex",
    "complex128",
    "complex64",
    "copy",
    "delete",
    "error",
    "false",
    "float32",
    "float64",
    "imag",
    "int",
    "int16",
    "int32",
    "int64",
    "int8",
    "iota",
    "len",
    "make",
    "max",
    "min",
    "new",
    "nil",
    "panic",
    "print",
    "println",
    "real",
    "recover",
    "rune",
    "string",
    "true",
    "uint",
    "uint16",
    "uint32",
    "uint64",
    "uint8",
    "uintptr",
];

/// `strs.GoCamelCase`: camel-cases a protobuf name for a Go identifier, byte by byte. An interior
/// `_` or `.` before a lower case letter is dropped and the letter upper-cased; a leading `_`, or
/// one after a `.`, becomes `X`; another `.` becomes `_`.
pub fn go_camel_case(name: &str) -> String {
    let bytes = name.as_bytes();
    let lower = |index: usize| bytes.get(index).is_some_and(u8::is_ascii_lowercase);
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while let Some(&byte) = bytes.get(index) {
        let next = index.saturating_add(1);
        match byte {
            b'.' if lower(next) => {}
            b'.' => out.push(b'_'),
            b'_' if index == 0 || bytes.get(index.wrapping_sub(1)) == Some(&b'.') => out.push(b'X'),
            b'_' if lower(next) => {}
            byte if byte.is_ascii_digit() => out.push(byte),
            byte => {
                out.push(byte.to_ascii_uppercase());
                while lower(index.saturating_add(1)) {
                    index = index.saturating_add(1);
                    out.extend(bytes.get(index));
                }
            }
        }
        index = index.saturating_add(1);
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `strs.GoSanitized`: a valid Go identifier for `name`. Characters other than letters and digits
/// become `_`, and a keyword, or a name that doesn't start with a letter, takes a leading `_`.
pub fn go_sanitized(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| if is_letter(c) || is_digit(c) { c } else { '_' })
        .collect();
    let starts_with_letter = sanitized.chars().next().is_some_and(is_letter);
    if KEYWORDS.contains(&sanitized.as_str()) || !starts_with_letter {
        format!("_{sanitized}")
    } else {
        sanitized
    }
}

/// `unicode.IsLetter`: whether `c` is in a letter category (L), which is narrower than Rust's
/// alphabetic, which takes letter numbers and some marks too.
fn is_letter(c: char) -> bool {
    c.general_category_group() == GeneralCategoryGroup::Letter
}

/// `unicode.IsDigit`: whether `c` is a decimal digit (Nd), which is narrower than Rust's numeric,
/// which takes other numbers, such as `²`, too.
fn is_digit(c: char) -> bool {
    c.general_category() == GeneralCategory::DecimalNumber
}

/// `strconv.IsPrint`: whether `c` is a letter, mark, number, punctuation or symbol, or the ASCII
/// space, which `strconv.Quote` writes as it is.
fn is_print(c: char) -> bool {
    c == ' '
        || matches!(
            c.general_category_group(),
            GeneralCategoryGroup::Letter
                | GeneralCategoryGroup::Mark
                | GeneralCategoryGroup::Number
                | GeneralCategoryGroup::Punctuation
                | GeneralCategoryGroup::Symbol
        )
}

/// `cleanPackageName`: the Go package name for `name`.
pub fn clean_package_name(name: &str) -> String {
    go_sanitized(name)
}

/// `path.Base`: the last element of a `/`-separated path, trailing slashes removed.
pub fn path_base(path: &str) -> &str {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return if path.is_empty() { "." } else { "/" };
    }
    trimmed.rsplit('/').next().unwrap_or(trimmed)
}

/// `path.Join` of two elements, cleaned as Go's `path.Clean` cleans it.
pub fn path_join(a: &str, b: &str) -> String {
    let joined = match (a.is_empty(), b.is_empty()) {
        (true, true) => return String::new(),
        (true, false) => b.to_owned(),
        (false, true) => a.to_owned(),
        (false, false) => format!("{a}/{b}"),
    };
    path_clean(&joined)
}

/// `path.Clean`.
fn path_clean(path: &str) -> String {
    if path.is_empty() {
        return ".".to_owned();
    }
    let rooted = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.last().is_some_and(|last| *last != "..") {
                    parts.pop();
                } else if !rooted {
                    parts.push("..");
                }
            }
            part => parts.push(part),
        }
    }
    let joined = parts.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_owned(),
        (false, false) => joined,
    }
}

/// Go's `%q` of a string, `strconv.Quote`: `"` and `\\` escaped, printable characters as they
/// are, and the others as Go escapes them.
pub fn quoted(value: &str) -> String {
    let mut out = String::with_capacity(value.len().saturating_add(2));
    out.push('"');
    for c in value.chars() {
        let code = u32::from(c);
        let _ = match c {
            '"' => write!(out, "\\\""),
            '\\' => write!(out, "\\\\"),
            c if is_print(c) => write!(out, "{c}"),
            '\u{7}' => write!(out, "\\a"),
            '\u{8}' => write!(out, "\\b"),
            '\u{c}' => write!(out, "\\f"),
            '\n' => write!(out, "\\n"),
            '\r' => write!(out, "\\r"),
            '\t' => write!(out, "\\t"),
            '\u{b}' => write!(out, "\\v"),
            _ if code < 0x20 || code == 0x7f => write!(out, "\\x{code:02x}"),
            _ if code < 0x1_0000 => write!(out, "\\u{code:04x}"),
            _ => write!(out, "\\U{code:08x}"),
        };
    }
    out.push('"');
    out
}

/// Whether `name` is a Go identifier, as `go/token.IsIdentifier` has it: a letter or `_`, then
/// letters, decimal digits and `_`, and not a keyword.
pub fn is_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    let starts = chars.next().is_some_and(|c| c == '_' || is_letter(c));
    starts && chars.all(|c| c == '_' || is_letter(c) || is_digit(c)) && !KEYWORDS.contains(&name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_case_matches_protogen() {
        for (name, expected) in [
            ("greeter", "Greeter"),
            ("say_hello", "SayHello"),
            ("SayHello", "SayHello"),
            ("_private", "XPrivate"),
            ("v2_thing", "V2Thing"),
            ("get2_things", "Get2Things"),
            ("Outer.Inner", "Outer_Inner"),
            ("outer.inner", "OuterInner"),
            ("a.b_c", "ABC"),
            ("HTTPServer", "HTTPServer"),
            ("snake_Case", "Snake_Case"),
            ("x__y", "X_Y"),
            ("", ""),
        ] {
            assert_eq!(go_camel_case(name), expected, "{name}");
        }
    }

    #[test]
    fn sanitized_names_are_go_identifiers() {
        assert_eq!(go_sanitized("trevrpc-go"), "trevrpc_go");
        assert_eq!(
            go_sanitized("hello/v1/greeter.proto"),
            "hello_v1_greeter_proto"
        );
        assert_eq!(go_sanitized("1x.proto"), "_1x_proto");
        assert_eq!(go_sanitized("func"), "_func");
        assert_eq!(go_sanitized("v1"), "v1");
        // Go's letters and digits, not Rust's alphabetic and numeric characters.
        assert_eq!(go_sanitized("x²"), "x_");
        assert_eq!(go_sanitized("ⅻ"), "__");
        assert_eq!(go_sanitized("ünï٣"), "ünï٣");
    }

    #[test]
    fn paths_join_and_clean_as_go_does() {
        assert_eq!(path_base("example.com/a/v1"), "v1");
        assert_eq!(path_base("example.com/a/"), "a");
        assert_eq!(
            path_join("example.com/a", "greeter"),
            "example.com/a/greeter"
        );
        assert_eq!(path_join("example.com/./a/../b", "x"), "example.com/b/x");
    }

    #[test]
    fn quoting_escapes_as_go_does() {
        assert_eq!(quoted("/a.B/C"), "\"/a.B/C\"");
        assert_eq!(quoted("a\"b\\c\n"), "\"a\\\"b\\\\c\\n\"");
        assert_eq!(quoted("ünï x²\u{1}\u{7f}"), "\"ünï x²\\x01\\x7f\"");
        assert_eq!(
            quoted("a\u{ad}\u{a0}\u{e0001}"),
            "\"a\\u00ad\\u00a0\\U000e0001\""
        );
    }

    #[test]
    fn identifiers_are_checked_as_go_does() {
        assert!(is_identifier("ApiService"));
        assert!(is_identifier("_x"));
        assert!(!is_identifier("1x"));
        assert!(!is_identifier("a-b"));
        assert!(!is_identifier("func"));
        assert!(is_identifier("ünï٣"));
        assert!(!is_identifier("x²"));
    }

    /// That the general categories are those of the flake's Go, whose letters and digits the names
    /// must take: `unicode-properties` is held at its Unicode version (Cargo.toml).
    /// `TREVRPC_GO_UNICODE_VERSION` is Go's `unicode.Version`; the trevrpc-cli-test check sets it
    /// from the flake's Go, and locally:
    ///
    /// ```sh
    /// TREVRPC_GO_UNICODE_VERSION=$(go doc unicode.Version | sed -n 's/^const Version = "\(.*\)"/\1/p') \
    ///   cargo test --workspace --lib unicode_version_is_go_s -- --ignored
    /// ```
    #[test]
    #[ignore = "needs TREVRPC_GO_UNICODE_VERSION, Go's unicode.Version"]
    fn unicode_version_is_go_s() {
        let go = std::env::var("TREVRPC_GO_UNICODE_VERSION")
            .expect("TREVRPC_GO_UNICODE_VERSION is Go's unicode.Version");
        let (major, minor, update) = unicode_properties::UNICODE_VERSION;
        assert_eq!(
            format!("{major}.{minor}.{update}"),
            go.trim(),
            "unicode-properties has another Unicode version than Go's unicode package"
        );
    }
}

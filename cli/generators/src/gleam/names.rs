//! Gleam's names of protobuf things, as `trevrpc_gen_gleam` has them: the compiler's snake and
//! upper camel cases, labels, and the names Gleam itself takes.

use crate::erlang::names::snake;

/// Gleam's keywords, which a label or a module's path can't be.
pub const KEYWORDS: [&str; 22] = [
    "as",
    "assert",
    "auto",
    "case",
    "const",
    "delegate",
    "derive",
    "echo",
    "else",
    "fn",
    "if",
    "implement",
    "import",
    "let",
    "macro",
    "opaque",
    "panic",
    "pub",
    "test",
    "todo",
    "type",
    "use",
];

/// Types of the prelude and of the modules the generated code uses, which generated names must
/// not hide.
pub const TAKEN_TYPES: [&str; 11] = [
    "Int",
    "Float",
    "Bool",
    "String",
    "BitArray",
    "List",
    "Result",
    "Nil",
    "UtfCodepoint",
    "Option",
    "Dict",
];

/// Constructors of the prelude, which generated names must not hide.
pub const TAKEN_CONSTRUCTORS: [&str; 5] = ["True", "False", "Nil", "Ok", "Error"];

/// Modules the generated code imports, whose names a proto file's module can't take as its alias.
pub const TAKEN_ALIASES: [&str; 8] = [
    "dict", "option", "channel", "client", "handler", "schema", "server", "status",
];

/// Gleam's snake case, with which it names the atoms of constructors: a capital starts a word, so
/// `ShapeStyle` is `shape_style` and `HTTPStatus` `h_t_t_p_status`. As the Gleam compiler's
/// `to_snake_case`, byte by byte, as the plugin reads names.
#[must_use]
pub fn gleam_snake(name: &str) -> String {
    let mut out = String::with_capacity(name.len().saturating_add(4));
    let mut boundary = true;
    for c in name.chars() {
        if c == '_' || c == ' ' {
            boundary = true;
            continue;
        }
        let starts = boundary || c.is_ascii_uppercase();
        if starts && !out.is_empty() {
            out.push('_');
        }
        out.push(c.to_ascii_lowercase());
        boundary = false;
    }
    out
}

/// Gleam's upper camel case: underscores go, and the letter after each is a capital. As the Gleam
/// compiler's `to_upper_camel_case`.
#[must_use]
pub fn upper_camel(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut boundary = true;
    for c in name.chars() {
        if c == '_' {
            boundary = true;
        } else if boundary {
            out.push(c.to_ascii_uppercase());
            boundary = false;
        } else {
            out.push(c);
        }
    }
    out
}

/// A field's label, or a function's name: its name in snake case, with an underscore after a Gleam
/// keyword.
#[must_use]
pub fn label(name: &str) -> String {
    let mut snake = snake(name);
    if KEYWORDS.contains(&snake.as_str()) {
        snake.push('_');
    }
    snake
}

/// Whether `name` is a lower-case name Gleam takes: `^[a-z][a-z0-9_]*$`, as the plugin matches it,
/// whose `$` matches before a final line feed too.
#[must_use]
pub fn is_lower_name(name: &str) -> bool {
    let name = name.strip_suffix('\n').unwrap_or(name);
    let mut bytes = name.bytes();
    bytes.next().is_some_and(|c| c.is_ascii_lowercase())
        && bytes.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gleam_snake_case_starts_a_word_at_every_capital() {
        for (name, want) in [
            ("ShapeStyle", "shape_style"),
            ("HTTPStatus", "h_t_t_p_status"),
            ("Point3D", "point3_d"),
            ("End", "end"),
            ("Ok", "ok"),
            ("a__b", "a_b"),
            ("_A", "a"),
        ] {
            assert_eq!(gleam_snake(name), want, "{name}");
        }
    }

    #[test]
    fn upper_camel_case_drops_underscores() {
        for (name, want) in [
            ("login_user", "LoginUser"),
            ("Int_Value", "IntValue"),
            ("wibble", "Wibble"),
            ("Wibble", "Wibble"),
            ("wibble__wobble_", "WibbleWobble"),
            ("Shape_Style", "ShapeStyle"),
            ("", ""),
        ] {
            assert_eq!(upper_camel(name), want, "{name}");
        }
    }

    #[test]
    fn labels_avoid_keywords() {
        assert_eq!(label("type"), "type_");
        assert_eq!(label("camelCase"), "camel_case");
        assert_eq!(label("receive"), "receive");
        assert!(is_lower_name("a1_b"));
        assert!(is_lower_name("a\n"));
        assert!(!is_lower_name("_a"));
        assert!(!is_lower_name(""));
    }
}

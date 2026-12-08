//! The naming rules of swift-protobuf's `SwiftProtobufPluginLibrary` (`NamingUtils`,
//! `SwiftLanguage`, `SwiftProtobufNamer`) that the Swift plugin uses: Swift type names from proto
//! names, method names, and the Swift keywords those avoid. Also how Swift prints strings in the
//! errors it describes, and the whitespace Foundation trims.

use std::fmt::Write as _;

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

/// `swiftKeywordsUsedInDeclarations`.
const KEYWORDS_IN_DECLARATIONS: &[&str] = &[
    "associatedtype",
    "class",
    "deinit",
    "enum",
    "extension",
    "fileprivate",
    "func",
    "import",
    "init",
    "inout",
    "internal",
    "let",
    "open",
    "operator",
    "private",
    "protocol",
    "public",
    "static",
    "struct",
    "subscript",
    "typealias",
    "var",
];

/// `swiftKeywordsUsedInStatements`.
const KEYWORDS_IN_STATEMENTS: &[&str] = &[
    "break",
    "case",
    "continue",
    "default",
    "defer",
    "do",
    "else",
    "fallthrough",
    "for",
    "guard",
    "if",
    "in",
    "repeat",
    "return",
    "switch",
    "where",
    "while",
];

/// `swiftKeywordsUsedInExpressionsAndTypes`.
const KEYWORDS_IN_EXPRESSIONS_AND_TYPES: &[&str] = &[
    "as", "Any", "catch", "false", "is", "nil", "rethrows", "super", "self", "Self", "throw",
    "throws", "true", "try",
];

/// `swiftCommonTypes`.
const COMMON_TYPES: &[&str] = &[
    "Bool", "Data", "Double", "Float", "Int", "Int32", "Int64", "String", "UInt", "UInt32",
    "UInt64",
];

/// `swiftSpecialVariables`.
const SPECIAL_VARIABLES: &[&str] = &["__COLUMN__", "__FILE__", "__FUNCTION__", "__LINE__"];

/// The names of `reservedTypeNames` beyond the keywords, common types and special variables.
const RESERVED_TYPE_NAMES: &[&str] = &[
    "SwiftProtobuf",
    "Extensions",
    "protoMessageName",
    "decodeMessage",
    "traverse",
    "isInitialized",
    "unknownFields",
    "debugDescription",
    "description",
    "dynamicType",
    "hashValue",
    "Type",
    "Protocol",
    "Swift",
    "Equatable",
    "Hashable",
    "Sendable",
];

/// The name of the `SwiftProtobuf` module, which `SwiftProtobufNamer` forbids as a type name.
pub const SWIFT_PROTOBUF_MODULE: &str = "SwiftProtobuf";

fn is_keyword(name: &str) -> bool {
    [
        KEYWORDS_IN_DECLARATIONS,
        KEYWORDS_IN_STATEMENTS,
        KEYWORDS_IN_EXPRESSIONS_AND_TYPES,
    ]
    .iter()
    .any(|set| set.contains(&name))
}

/// Whether `reservedTypeNames` holds `name`.
fn is_reserved_type_name(name: &str) -> bool {
    is_keyword(name)
        || [RESERVED_TYPE_NAMES, COMMON_TYPES, SPECIAL_VARIABLES]
            .iter()
            .any(|set| set.contains(&name))
}

/// `isAllUnderscore`.
fn is_all_underscore(name: &str) -> bool {
    !name.is_empty() && name.chars().all(|c| c == '_')
}

/// `NamingUtils.sanitize(messageName:forbiddenTypeNames:)` with the namer's forbidden name, the
/// `SwiftProtobuf` module.
pub fn sanitize_message_name(name: &str) -> String {
    sanitize_type_name(name, "Message")
}

/// `sanitizeTypeName`.
fn sanitize_type_name(name: &str, disambiguator: &str) -> String {
    if is_reserved_type_name(name) || is_all_underscore(name) {
        format!("{name}{disambiguator}")
    } else if let Some(truncated) = name.strip_suffix(disambiguator) {
        // `foo` and `fooMessage` both exist, and `foo` becomes `fooMessage`, so `fooMessage`
        // becomes `fooMessageMessage`.
        format!(
            "{}{disambiguator}",
            sanitize_type_name(truncated, disambiguator)
        )
    } else if name == SWIFT_PROTOBUF_MODULE {
        format!("{name}{disambiguator}")
    } else {
        name.to_owned()
    }
}

/// `NamingUtils.typePrefix(protoPackage:fileOptions:)`: the `swift_prefix` file option when the
/// file sets it, even blank, or else the package in upper camel case, `_` between its parts and
/// at the end: `foo.bar_baz` is `Foo_BarBaz_`.
pub fn type_prefix(package: &str, swift_prefix: Option<&str>) -> String {
    if let Some(prefix) = swift_prefix {
        return prefix.to_owned();
    }
    if package.is_empty() {
        return String::new();
    }
    let mut prefix = String::new();
    let mut make_upper = true;
    for c in package.chars() {
        match c {
            '_' => make_upper = true,
            '.' => {
                make_upper = true;
                prefix.push('_');
            }
            _ => {
                if prefix.is_empty() && c.is_ascii_digit() {
                    prefix.push('_');
                }
                if make_upper {
                    prefix.push(c.to_ascii_uppercase());
                    make_upper = false;
                } else {
                    prefix.push(c);
                }
            }
        }
    }
    prefix.push('_');
    prefix
}

/// `NamingUtils.stripProto(filename:)`.
pub fn strip_proto(file_name: &str) -> &str {
    file_name
        .strip_suffix(".protodevel")
        .or_else(|| file_name.strip_suffix(".proto"))
        .unwrap_or(file_name)
}

/// The character classes of `CamelCaser`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CharClass {
    Digit,
    Lower,
    Upper,
    Underscore,
    Other,
}

impl CharClass {
    const fn of(c: char) -> Self {
        match c {
            '0'..='9' => Self::Digit,
            'a'..='z' => Self::Lower,
            'A'..='Z' => Self::Upper,
            '_' => Self::Underscore,
            _ => Self::Other,
        }
    }
}

/// The words `CamelCaser` writes in upper case.
const ABBREVIATIONS: &[&str] = &["url", "http", "https", "id"];

/// `NamingUtils.toLowerCamelCase`: `say_hello` is `sayHello`, `get_http_url` is `getHTTPURL`.
pub fn lower_camel_case(name: &str) -> String {
    let mut result = String::new();
    // Collected in lower case.
    let mut current = String::new();
    let mut last = CharClass::of('\0');

    let add_current = |result: &mut String, current: &mut String| {
        if current.is_empty() {
            return;
        }
        if result.is_empty() {
            // The first word stays in lower case.
            result.push_str(current);
        } else if ABBREVIATIONS.contains(&current.as_str()) {
            result.push_str(&current.to_ascii_uppercase());
        } else {
            result.push_str(&uppercase_first_character(current));
        }
        current.clear();
    };

    for c in name.chars() {
        let class = CharClass::of(c);
        match class {
            CharClass::Digit => {
                if last != CharClass::Digit {
                    add_current(&mut result, &mut current);
                }
                if result.is_empty() {
                    // Not a digit first.
                    result.push('_');
                }
                current.push(c);
            }
            CharClass::Upper => {
                if last != CharClass::Upper {
                    add_current(&mut result, &mut current);
                }
                current.push(c.to_ascii_lowercase());
            }
            CharClass::Lower => {
                if last != CharClass::Lower && last != CharClass::Upper {
                    add_current(&mut result, &mut current);
                }
                current.push(c);
            }
            CharClass::Underscore => {
                add_current(&mut result, &mut current);
                if last == CharClass::Underscore {
                    result.push('_');
                }
            }
            CharClass::Other => {
                add_current(&mut result, &mut current);
                let escape = if result.is_empty() {
                    !is_identifier_head(c)
                } else {
                    !is_identifier_character(c)
                };
                if escape {
                    let _ = write!(result, "_u{}", u32::from(c));
                } else {
                    current.push(c);
                }
            }
        }
        last = class;
    }
    add_current(&mut result, &mut current);
    if last == CharClass::Underscore {
        result.push('_');
    }
    result
}

/// `NamingUtils.uppercaseFirstCharacter`, which only upper-cases ASCII.
fn uppercase_first_character(word: &str) -> String {
    let mut chars = word.chars();
    chars.next().map_or_else(String::new, |first| {
        let mut result = String::from(first.to_ascii_uppercase());
        result.push_str(chars.as_str());
        result
    })
}

/// `isSwiftIdentifierHeadCharacter`.
fn is_identifier_head(c: char) -> bool {
    matches!(
        u32::from(c),
        0x61..=0x7a
            | 0x41..=0x5a
            | 0x5f
            | 0xa8
            | 0xaa
            | 0xad
            | 0xaf
            | 0xb2..=0xb5
            | 0xb7..=0xba
            | 0xbc..=0xbe
            | 0xc0..=0xd6
            | 0xd8..=0xf6
            | 0xf8..=0xff
            | 0x100..=0x2ff
            | 0x370..=0x167f
            | 0x1681..=0x180d
            | 0x180f..=0x1dbf
            | 0x1e00..=0x1fff
            | 0x200b..=0x200d
            | 0x202a..=0x202e
            | 0x203f
            | 0x2040
            | 0x2054
            | 0x2060..=0x206f
            | 0x2070..=0x20cf
            | 0x2100..=0x218f
            | 0x2460..=0x24ff
            | 0x2776..=0x2793
            | 0x2c00..=0x2dff
            | 0x2e80..=0x2fff
            | 0x3004..=0x3007
            | 0x3021..=0x302f
            | 0x3031..=0x303f
            | 0x3040..=0xd7ff
            | 0xf900..=0xfd3d
            | 0xfd40..=0xfdcf
            | 0xfdf0..=0xfe1f
            | 0xfe30..=0xfe44
            | 0xfe47..=0xfffd
            | 0x10000..=0x1fffd
            | 0x20000..=0x2fffd
            | 0x30000..=0x3fffd
            | 0x40000..=0x4fffd
            | 0x50000..=0x5fffd
            | 0x60000..=0x6fffd
            | 0x70000..=0x7fffd
            | 0x80000..=0x8fffd
            | 0x90000..=0x9fffd
            | 0xa0000..=0xafffd
            | 0xb0000..=0xbfffd
            | 0xc0000..=0xcfffd
            | 0xd0000..=0xdfffd
            | 0xe0000..=0xefffd
    )
}

/// `isSwiftIdentifierCharacter`.
fn is_identifier_character(c: char) -> bool {
    matches!(
        u32::from(c),
        0x30..=0x39 | 0x300..=0x36f | 0x1dc0..=0x1dff | 0x20d0..=0x20ff | 0xfe20..=0xfe2f
    ) || is_identifier_head(c)
}

/// The plugin's `escape`: a method name with an underscore when it names a member a client
/// already has, and in backquotes when it is a Swift keyword (or `self`, `Type` or `Protocol`).
pub fn escape_member(name: &str) -> String {
    if name == "channel" || name == "init" {
        return format!("{name}_");
    }
    if is_keyword(name) || matches!(name, "self" | "Type" | "Protocol") {
        format!("`{name}`")
    } else {
        name.to_owned()
    }
}

/// A string as Swift's `String(describing:)` prints it inside a value, as `String.debugDescription`
/// does: quoted, with `\`, quotes and ASCII control characters escaped.
pub fn swift_debug_string(value: &str) -> String {
    let mut out = String::from("\"");
    for c in value.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\'' => out.push_str("\\'"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_ascii_control() => {
                let _ = write!(out, "\\u{{{:02X}}}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Whether Foundation's `CharacterSet.whitespaces` holds `c`: the space separators and tab.
pub fn is_whitespace(c: char) -> bool {
    c == '\t' || c.general_category() == GeneralCategory::SpaceSeparator
}

/// Whether Foundation's `CharacterSet.newlines` holds `c`.
pub const fn is_newline(c: char) -> bool {
    matches!(
        c,
        '\n' | '\u{b}' | '\u{c}' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'
    )
}

/// Whether Foundation's `CharacterSet.whitespacesAndNewlines` holds `c`: the separators, and
/// U+0009 to U+000D and U+0085.
pub fn is_whitespace_or_newline(c: char) -> bool {
    matches!(c, '\t'..='\r' | '\u{85}')
        || matches!(
            c.general_category(),
            GeneralCategory::SpaceSeparator
                | GeneralCategory::LineSeparator
                | GeneralCategory::ParagraphSeparator
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn method_names_take_lower_camel_case() {
        assert_eq!(lower_camel_case("SayHello"), "sayHello");
        assert_eq!(lower_camel_case("say_hello_again"), "sayHelloAgain");
        assert_eq!(lower_camel_case("get_http_url_id"), "getHTTPURLID");
        assert_eq!(lower_camel_case("_private"), "private");
        assert_eq!(lower_camel_case("get2_things"), "get2Things");
        assert_eq!(lower_camel_case("a__b_"), "a_B_");
        assert_eq!(lower_camel_case("3d"), "_3D");
    }

    #[test]
    fn type_names_avoid_reserved_names() {
        assert_eq!(sanitize_message_name("Type"), "TypeMessage");
        assert_eq!(sanitize_message_name("FooMessage"), "FooMessage");
        assert_eq!(sanitize_message_name("TypeMessage"), "TypeMessageMessage");
        assert_eq!(sanitize_message_name("__"), "__Message");
        assert_eq!(type_prefix("foo.bar_baz.v1", None), "Foo_BarBaz_V1_");
        assert_eq!(type_prefix("_3d", None), "_3d_");
        assert_eq!(type_prefix("x", Some("")), "");
    }

    #[test]
    fn strings_print_as_swift_prints_them() {
        assert_eq!(
            swift_debug_string("it's \"a\"\t\u{1}é"),
            "\"it\\'s \\\"a\\\"\\t\\u{01}é\""
        );
    }
}

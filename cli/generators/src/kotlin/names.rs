//! The names the Kotlin plugin gives things, and how it quotes and escapes them: Kotlin
//! identifiers, the Java names protobuf-java gives a file's classes, and Kotlin string literals.
//!
//! The plugin runs on the JVM, whose characters are UTF-16 code units: a character outside the
//! Basic Multilingual Plane is two surrogates there, which are neither letters nor digits, so the
//! Unicode classes below take only the plane's characters.

use std::cmp::Ordering;

use prost_types::FileDescriptorProto;
use sha2::{Digest, Sha256};
use unicode_properties::{GeneralCategory, GeneralCategoryGroup, UnicodeGeneralCategory};

/// The words the plugin escapes with backticks: Kotlin's hard, soft and modifier keywords, and a
/// few more, such as `field` and `value`.
const KEYWORDS: &[&str] = &[
    "as",
    "abstract",
    "actual",
    "annotation",
    "break",
    "by",
    "catch",
    "class",
    "companion",
    "const",
    "constructor",
    "continue",
    "context",
    "crossinline",
    "data",
    "delegate",
    "do",
    "dynamic",
    "else",
    "enum",
    "expect",
    "external",
    "false",
    "field",
    "file",
    "final",
    "finally",
    "for",
    "fun",
    "get",
    "if",
    "import",
    "in",
    "infix",
    "init",
    "inline",
    "inner",
    "interface",
    "internal",
    "is",
    "lateinit",
    "noinline",
    "null",
    "object",
    "open",
    "operator",
    "out",
    "override",
    "package",
    "param",
    "private",
    "property",
    "protected",
    "public",
    "receiver",
    "reified",
    "return",
    "sealed",
    "set",
    "setparam",
    "super",
    "suspend",
    "tailrec",
    "this",
    "throw",
    "true",
    "try",
    "typealias",
    "typeof",
    "val",
    "value",
    "var",
    "vararg",
    "when",
    "where",
    "while",
];

/// Whether a JVM character is in the Basic Multilingual Plane, which is all a `char` holds there.
fn in_bmp(c: char) -> bool {
    u32::from(c) <= 0xFFFF
}

/// `Char.isLetter()`: whether `c` is a letter (Lu, Ll, Lt, Lm or Lo).
fn is_letter(c: char) -> bool {
    in_bmp(c) && c.general_category_group() == GeneralCategoryGroup::Letter
}

/// `Char.isDigit()`: whether `c` is a decimal digit (Nd).
fn is_digit(c: char) -> bool {
    in_bmp(c) && c.general_category() == GeneralCategory::DecimalNumber
}

/// `Char.uppercaseChar()`: `c` in upper case, when that is one character, as
/// `Character.toUpperCase(char)` maps it.
fn uppercase_char(c: char) -> char {
    single(c, c.to_uppercase())
}

/// `Char.lowercaseChar()`: `c` in lower case, when that is one character, as
/// `Character.toLowerCase(char)` maps it, which takes `İ` to `i`.
fn lowercase_char(c: char) -> char {
    if c == '\u{130}' {
        return 'i';
    }
    single(c, c.to_lowercase())
}

/// The one character `mapped` holds, or `c` when it holds more, which the JVM's one-character
/// mappings leave as it is.
fn single(c: char, mut mapped: impl Iterator<Item = char>) -> char {
    match (mapped.next(), mapped.next()) {
        (Some(one), None) if in_bmp(c) => one,
        _ => c,
    }
}

/// `kotlinIdent`: `identifier` as Kotlin source, in backticks when it is a keyword or not an
/// identifier.
pub fn kotlin_ident(identifier: &str) -> String {
    if KEYWORDS.contains(&identifier) || !is_kotlin_identifier(identifier) {
        format!("`{identifier}`")
    } else {
        identifier.to_owned()
    }
}

/// `isKotlinIdentifier`: a letter or `_`, then letters, digits and `_`.
fn is_kotlin_identifier(identifier: &str) -> bool {
    let mut chars = identifier.chars();
    chars
        .next()
        .is_some_and(|first| first == '_' || is_letter(first))
        && chars.all(|c| c == '_' || is_letter(c) || is_digit(c))
}

/// `kotlinIdent` of each of the parts of `name` between dots, joined with dots again; empty parts
/// stay in, as backticks.
pub fn kotlin_dotted(name: &str) -> String {
    name.split('.')
        .map(kotlin_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// The parts of the dotted `name` that aren't empty.
pub fn dotted_parts(name: &str) -> impl Iterator<Item = &str> {
    name.split('.').filter(|part| !part.is_empty())
}

/// `camelCase`: `input` with `_`, `-` and `.` dropped and the letter after each, or after a digit,
/// in upper case, and its first letter in upper case or, without `upper_first`, lower case; `_`
/// when that leaves nothing.
pub fn camel_case(input: &str, upper_first: bool) -> String {
    let mut output = String::with_capacity(input.len());
    let mut capitalize_next = upper_first;
    for (index, c) in input.chars().enumerate() {
        if matches!(c, '_' | '-' | '.') {
            capitalize_next = true;
        } else if is_digit(c) {
            output.push(c);
            capitalize_next = true;
        } else if capitalize_next {
            output.push(uppercase_char(c));
            capitalize_next = false;
        } else if index == 0 && !upper_first {
            output.push(lowercase_char(c));
        } else {
            output.push(c);
        }
    }
    if output.is_empty() {
        output.push('_');
    }
    output
}

/// `screamingSnake`: `input` in upper case, with `_` before each upper-case letter but the first
/// and those after `_`, and in place of `-` and `.`; `_` when it is empty.
pub fn screaming_snake(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut previous = None;
    for c in input.chars() {
        if c.is_uppercase() && in_bmp(c) && previous.is_some_and(|previous| previous != '_') {
            output.push('_');
        }
        if matches!(c, '-' | '.') {
            output.push('_');
        } else {
            output.push(uppercase_char(c));
        }
        previous = Some(c);
    }
    if output.is_empty() {
        output.push('_');
    }
    output
}

/// `protocCamelCase`: protoc's `UnderscoresToCamelCase` for the outer class of a file, which keeps
/// only ASCII letters and digits and capitalizes the letter after anything else or a digit.
fn protoc_camel_case(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut capitalize_next = true;
    for (index, c) in input.chars().enumerate() {
        if c.is_ascii_lowercase() {
            output.push(if capitalize_next {
                c.to_ascii_uppercase()
            } else {
                c
            });
            capitalize_next = false;
        } else if c.is_ascii_uppercase() {
            output.push(if index == 0 && !capitalize_next {
                c.to_ascii_lowercase()
            } else {
                c
            });
            capitalize_next = false;
        } else if c.is_ascii_digit() {
            output.push(c);
            capitalize_next = true;
        } else {
            capitalize_next = true;
        }
    }
    if input.ends_with('#') {
        output.push('_');
    }
    output
}

/// `javaPackage`: the Java package of `file`, its `java_package` when it sets one, even empty, or
/// else its protobuf package.
pub fn java_package(file: &FileDescriptorProto) -> &str {
    match file
        .options
        .as_ref()
        .and_then(|options| options.java_package.as_deref())
    {
        Some(package) => package,
        None => file.package(),
    }
}

/// Whether `file` sets `java_multiple_files`.
pub fn java_multiple_files(file: &FileDescriptorProto) -> bool {
    file.options
        .as_ref()
        .is_some_and(prost_types::FileOptions::java_multiple_files)
}

/// `javaOuterClassName`: the class protobuf-java generates for `file`, its `java_outer_classname`
/// when it sets one, even empty, or else its file name in camel case, with `OuterClass` after it
/// when a top-level message, enum or service takes that name.
///
/// # Errors
///
/// When a top-level declaration takes the name with `OuterClass` too.
pub fn java_outer_class_name(file: &FileDescriptorProto) -> Result<String, String> {
    if let Some(name) = file
        .options
        .as_ref()
        .and_then(|options| options.java_outer_classname.as_deref())
    {
        return Ok(name.to_owned());
    }
    let name = file.name();
    let file_name = name
        .rsplit_once('/')
        .map_or(name, |(_, file_name)| file_name);
    let basename = file_name
        .strip_suffix(".protodevel")
        .or_else(|| file_name.strip_suffix(".proto"))
        .unwrap_or(file_name);
    let mut candidate = protoc_camel_case(basename);
    let taken = |candidate: &str| {
        file.message_type
            .iter()
            .any(|message| message.name() == candidate)
            || file
                .enum_type
                .iter()
                .any(|enumeration| enumeration.name() == candidate)
            || file
                .service
                .iter()
                .any(|service| service.name() == candidate)
    };
    if taken(&candidate) {
        candidate.push_str("OuterClass");
    }
    if taken(&candidate) {
        return Err(format!(
            "protobuf file {} requires an explicit java_outer_classname because protoc-derived \
             outer class {} conflicts with a top-level declaration",
            quote(name),
            quote(&candidate)
        ));
    }
    Ok(candidate)
}

/// `kotlinFileFacadeName`: the JVM class of the functions and properties of the file generated for
/// the proto file `name`, named for the SHA-256 digest of its name.
pub fn file_facade_name(name: &str) -> String {
    let digest = Sha256::digest(name.as_bytes());
    let mut facade = String::from("TrevRpcGenerated_");
    for byte in digest {
        for nibble in [byte >> 4, byte & 0x0f] {
            facade.push(char::from_digit(u32::from(nibble), 16).unwrap_or('0'));
        }
    }
    facade
}

/// `quote`: `s` as a Kotlin string literal, which escapes `$` too.
pub fn quote(s: &str) -> String {
    let mut quoted = String::with_capacity(s.len().saturating_add(2));
    quoted.push('"');
    for c in s.chars() {
        match c {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            '$' => quoted.push_str("\\$"),
            _ => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

/// Orders `a` and `b` as the JVM's `String.compareTo` does, by their UTF-16 code units, which puts
/// characters outside the Basic Multilingual Plane before those from U+E000 up.
pub fn compare_utf16(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_take_backticks_when_kotlin_needs_them() {
        assert_eq!(kotlin_ident("Greeter"), "Greeter");
        assert_eq!(kotlin_ident("_x9"), "_x9");
        assert_eq!(kotlin_ident("in"), "`in`");
        assert_eq!(kotlin_ident("value"), "`value`");
        assert_eq!(kotlin_ident(""), "``");
        assert_eq!(kotlin_ident("9a"), "`9a`");
        assert_eq!(kotlin_ident("a-b"), "`a-b`");
        assert_eq!(kotlin_ident("é"), "é");
        // Two surrogates on the JVM.
        assert_eq!(kotlin_ident("\u{1D400}"), "`\u{1D400}`");
        assert_eq!(kotlin_dotted("a..in"), "a.``.`in`");
    }

    #[test]
    fn names_are_cased_as_the_plugin_cases_them() {
        assert_eq!(camel_case("say_hello", true), "SayHello");
        assert_eq!(camel_case("SayHello", false), "sayHello");
        assert_eq!(camel_case("_private", false), "Private");
        assert_eq!(camel_case("get2_things", false), "get2Things");
        assert_eq!(camel_case("__", false), "_");
        assert_eq!(screaming_snake("SayHello"), "SAY_HELLO");
        assert_eq!(screaming_snake("say_Hello"), "SAY_HELLO");
        assert_eq!(screaming_snake("HTTPGet"), "H_T_T_P_GET");
        assert_eq!(screaming_snake(""), "_");
        assert_eq!(protoc_camel_case("foo_bar2baz"), "FooBar2Baz");
        assert_eq!(protoc_camel_case("trailing_hash#"), "TrailingHash_");
    }

    #[test]
    fn file_facades_are_named_for_the_digest_of_the_file_name() {
        assert_eq!(
            file_facade_name(""),
            "TrevRpcGenerated_e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn strings_are_quoted_and_compared_as_kotlin_does() {
        assert_eq!(quote("a\"b$c\\\n"), "\"a\\\"b\\$c\\\\\\n\"");
        assert_eq!(compare_utf16("\u{10000}", "\u{FFFD}"), Ordering::Less);
        assert_eq!("\u{10000}".cmp("\u{FFFD}"), Ordering::Greater);
    }
}

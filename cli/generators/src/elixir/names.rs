//! The Elixir names of protobuf things, as `trevrpc_gen_elixir` has them: the aliases of service
//! modules and their paths under Mix's conventions, and the function names, atoms, map keys and
//! strings of the generated source.
//!
//! The plugin matches names with Erlang's `re`, byte by byte, whose `$` matches before a final line
//! feed too (see [`anchored`]): a name may end in one where the plugin's patterns allow it.

use crate::erlang::names::{anchored, qualified, snake};

/// Elixir's reserved words, which a function's definition takes only through `unquote`, and the
/// special forms that work the same.
const UNQUOTED: [&str; 16] = [
    "true",
    "false",
    "nil",
    "fn",
    "do",
    "end",
    "in",
    "not",
    "and",
    "or",
    "catch",
    "rescue",
    "after",
    "else",
    "unquote",
    "unquote_splicing",
];

/// Checks the option `module_prefix`: an Elixir alias, such as `MyApp.Rpc`, or nothing.
///
/// # Errors
///
/// A value that is no alias: parts separated by dots, each an ASCII capital followed by ASCII
/// letters, digits and underscores.
pub fn check_prefix(prefix: &str) -> Result<(), String> {
    if prefix.is_empty() || anchored(prefix).split('.').all(is_alias_part) {
        Ok(())
    } else {
        Err(format!(
            "invalid module_prefix \"{prefix}\": expected an Elixir alias, such as MyApp.Rpc"
        ))
    }
}

/// The Elixir module of a service, as its alias's parts: the prefix's, then its package's and its
/// name, each camelized (see [`camelize`]); `example.greeter.v1.Greeter` is
/// `Example.Greeter.V1.Greeter`.
///
/// # Errors
///
/// A part of the package or the name that camelizes to no part of an alias, such as `_2fa`.
pub fn service_module(prefix: &str, package: &str, service: &str) -> Result<Vec<String>, String> {
    let alias: Vec<String> = package
        .split('.')
        .filter(|part| !part.is_empty())
        .chain([service])
        .map(camelize)
        .collect();
    if !alias.iter().all(|part| is_alias_part(anchored(part))) {
        return Err(format!(
            "service {} needs Elixir module {}, which is no alias: each part must start with a \
             letter",
            qualified(package, service),
            alias.join(".")
        ));
    }
    Ok(prefix
        .split('.')
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .chain(alias)
        .collect())
}

/// A protobuf identifier as Mix's `Macro.camelize/1` has it: its first letter, and every letter
/// after an underscore, upper-case, and the underscores dropped; `greeter_v1` is `GreeterV1`,
/// `Greeter` stays. Only ASCII letters have a case.
#[must_use]
pub fn camelize(name: &str) -> String {
    let mut camel = String::with_capacity(name.len());
    for word in name.split('_') {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            camel.push(first.to_ascii_uppercase());
            camel.push_str(chars.as_str());
        }
    }
    camel
}

/// A part of an alias, as `^[A-Z][A-Za-z0-9_]*$` matches it without its final line feed.
fn is_alias_part(part: &str) -> bool {
    let mut bytes = part.bytes();
    bytes.next().is_some_and(|first| first.is_ascii_uppercase())
        && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// A module's alias: its parts joined by dots.
#[must_use]
pub fn alias(module: &[String]) -> String {
    module.join(".")
}

/// Mix's path of a module: its alias's parts in snake case, as directories and the file.
#[must_use]
pub fn path(module: &[String]) -> String {
    let parts: Vec<String> = module.iter().map(|part| snake(part)).collect();
    format!("{}.ex", parts.join("/"))
}

/// Whether Elixir lets a module define the function `name`, a method's in snake case: not `when`,
/// nor the special forms such as `__block__`, nor `__info__`, which Elixir defines.
#[must_use]
pub fn definable(name: &str) -> bool {
    // `^__.*__$`, whose `.` matches no line feed.
    let name = anchored(name);
    name != "when"
        && !(name.len() >= 4
            && name.starts_with("__")
            && name.ends_with("__")
            && !name.contains('\n'))
}

/// A function's name where it is defined, through `unquote` where Elixir reserves it.
#[must_use]
pub fn definition(name: &str) -> String {
    if UNQUOTED.contains(&name) {
        format!("unquote({})", atom(name))
    } else {
        name.to_owned()
    }
}

/// `name` as an atom literal, quoted where it must be, and only there: Elixir warns of quotes it
/// doesn't need.
#[must_use]
pub fn atom(name: &str) -> String {
    format!(":{}", key_name(name))
}

/// `name` as a map key in keyword syntax, without its colon: quoted where an atom must be.
#[must_use]
pub fn key_name(name: &str) -> String {
    if is_plain_atom(name) {
        name.to_owned()
    } else {
        string(name)
    }
}

/// `name` as the name of a remote call or type, quoted where it must be.
#[must_use]
pub fn call(name: &str) -> String {
    // `^[a-z_][A-Za-z0-9_]*$`.
    let mut bytes = anchored(name).bytes();
    if bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first == b'_')
        && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_')
    {
        name.to_owned()
    } else {
        string(name)
    }
}

/// An atom that needs no quotes, as `^[A-Za-z_][A-Za-z0-9_]*[?!]?$` matches it.
fn is_plain_atom(name: &str) -> bool {
    let name = anchored(name);
    let name = name
        .strip_suffix('?')
        .or_else(|| name.strip_suffix('!'))
        .unwrap_or(name);
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// A string literal. Protobuf names hold no characters to escape, but the ones Elixir would read
/// otherwise are escaped all the same: `"`, `\` and `#`, which could start an interpolation.
#[must_use]
pub fn string(value: &str) -> String {
    let mut literal = String::with_capacity(value.len().saturating_add(2));
    literal.push('"');
    for c in value.chars() {
        match c {
            '"' => literal.push_str("\\\""),
            '\\' => literal.push_str("\\\\"),
            '#' => literal.push_str("\\#"),
            _ => literal.push(c),
        }
    }
    literal.push('"');
    literal
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camelize_as_mix_does() {
        for (name, want) in [
            ("greeter", "Greeter"),
            ("Greeter", "Greeter"),
            ("greeter_v1", "GreeterV1"),
            ("v1", "V1"),
            ("fooBar", "FooBar"),
            ("foo__bar_", "FooBar"),
            ("_2fa", "2fa"),
        ] {
            assert_eq!(camelize(name), want, "{name}");
        }
    }

    #[test]
    fn service_modules_and_their_paths() {
        let module = service_module("MyApp.Rpc", "example.greeter_v1", "HTTPServer").unwrap();
        assert_eq!(alias(&module), "MyApp.Rpc.Example.GreeterV1.HTTPServer");
        assert_eq!(
            path(&module),
            "my_app/rpc/example/greeter_v1/http_server.ex"
        );
        assert_eq!(
            service_module("", "elixirgen.v1._2fa", "Codes"),
            Err(
                "service elixirgen.v1._2fa.Codes needs Elixir module Elixirgen.V1.2fa.Codes, \
                 which is no alias: each part must start with a letter"
                    .to_owned()
            )
        );
    }

    #[test]
    fn prefixes_are_aliases() {
        assert!(check_prefix("").is_ok());
        assert!(check_prefix("MyApp.Rpc").is_ok());
        assert!(check_prefix("MyApp\n").is_ok());
        assert!(check_prefix("MyApp.").is_err());
        assert!(check_prefix("my_app").is_err());
        assert!(check_prefix("\n").is_err());
    }

    #[test]
    fn functions_elixir_does_not_allow() {
        assert!(!definable("when"));
        assert!(!definable("__info__"));
        assert!(!definable("____"));
        assert!(definable("___"));
        assert!(definable("__x"));
        assert!(definable("receive"));
        assert_eq!(definition("do"), "unquote(:do)");
        assert_eq!(definition("receive"), "receive");
    }

    #[test]
    fn atoms_keys_and_calls_are_quoted_where_they_must_be() {
        assert_eq!(atom("unary"), ":unary");
        assert_eq!(atom("ok?"), ":ok?");
        assert_eq!(atom("1st_pb"), ":\"1st_pb\"");
        assert_eq!(atom("pkg.Msg"), ":\"pkg.Msg\"");
        assert_eq!(atom("x_pb\n"), ":x_pb\n");
        assert_eq!(key_name("Get"), "Get");
        assert_eq!(call("lonely"), "lonely");
        assert_eq!(call("Lonely"), "\"Lonely\"");
        assert_eq!(string("a\"#\\"), "\"a\\\"\\#\\\\\"");
    }
}

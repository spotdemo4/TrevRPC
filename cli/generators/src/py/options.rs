//! The options of protobuf-py's plugin framework (`protobuf.plugin._run._FrameworkOptions`), the
//! only ones `protoc-gen-trevrpc-py` takes, parsed and checked as `parse_options`,
//! `_parse_plugin_options` and `compile_map_imports` do, with their errors.

use super::names::{python_repr, python_strip};

/// The framework's options.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Options {
    /// `no_fmt_off`: leaves `# fmt: off` out of the preamble.
    pub no_fmt_off: bool,
    /// `escape_module_with_hash`: suffixes escaped module names with a hash of the original.
    pub escape_module_with_hash: bool,
    /// `map_imports`: the package each proto file's module is imported from, by glob.
    pub map_imports: Vec<(Glob, String)>,
}

impl Options {
    /// Parses the request's parameter, which takes no options but the framework's.
    pub fn parse(parameter: &str) -> Result<Self, String> {
        // parse_options: comma-separated `key` or `key=value` tokens, keys stripped.
        let mut no_fmt_off = Vec::new();
        let mut escape_module_with_hash = Vec::new();
        let mut map_imports = Vec::new();
        let mut unknown = Vec::new();
        if !parameter.is_empty() {
            for token in parameter.split(',') {
                let (key, value) = match token.split_once('=') {
                    Some((key, value)) => (python_strip(key), Some(value)),
                    None => (python_strip(token), None),
                };
                match key {
                    "no_fmt_off" => no_fmt_off.push(value),
                    "escape_module_with_hash" => escape_module_with_hash.push(value),
                    "map_imports" => map_imports.push(value),
                    _ => unknown.push(
                        value.map_or_else(|| key.to_owned(), |value| format!("{key}={value}")),
                    ),
                }
            }
        }
        // The fields in their order in the dataclass.
        let no_fmt_off = parse_bool("no_fmt_off", &no_fmt_off)?;
        let escape_module_with_hash =
            parse_bool("escape_module_with_hash", &escape_module_with_hash)?;
        let map_imports = parse_map_imports(&map_imports)?;
        // _parse_plugin_options: the plugin has no options of its own.
        let unknown = unknown.join(",");
        if !unknown.is_empty() {
            return Err(format!(
                "plugin does not accept options but got parameter: {}",
                python_repr(&unknown)
            ));
        }
        Ok(Self {
            no_fmt_off,
            escape_module_with_hash,
            map_imports: compile_map_imports(map_imports)?,
        })
    }

    /// `map_import_target`: the package that the first matching `map_imports` glob maps the
    /// module of `proto_name` into, empty for the module's own path.
    pub fn map_import_target(&self, proto_name: &str) -> Option<&str> {
        self.map_imports
            .iter()
            .find(|(glob, _)| glob.matches(proto_name))
            .map(|(_, target)| target.as_str())
    }
}

/// A boolean option given `entries` times: a bare key is true.
fn parse_bool(name: &str, entries: &[Option<&str>]) -> Result<bool, String> {
    match entries {
        [] => Ok(false),
        [None] => Ok(true),
        [Some(value)] => match value.to_lowercase().as_str() {
            "true" => Ok(true),
            "false" => Ok(false),
            _ => Err(format!(
                "option '{name}': cannot parse '{value}' as bool; use 'true' or 'false'"
            )),
        },
        _ => Err(format!(
            "option '{name}' specified {} times but expects a single value",
            entries.len()
        )),
    }
}

/// The `map_imports` entries, each `pattern:target`, in order.
fn parse_map_imports(entries: &[Option<&str>]) -> Result<Vec<(String, String)>, String> {
    const NAME: &str = "map_imports";
    let mut mappings: Vec<(String, String)> = Vec::new();
    for entry in entries {
        let Some(value) = entry else {
            return Err(format!(
                "option '{NAME}' requires a value in the form '{NAME}=key:value'"
            ));
        };
        let Some((key, target)) = value.split_once(':') else {
            return Err(format!(
                "option '{NAME}' value '{value}' must contain ':' to separate key and value"
            ));
        };
        if mappings.iter().any(|(other, _)| other == key) {
            return Err(format!("option '{NAME}' has duplicate key '{key}'"));
        }
        mappings.push((key.to_owned(), target.to_owned()));
    }
    Ok(mappings)
}

/// `compile_map_imports`: the globs of the mappings, and their targets without a trailing `.`.
fn compile_map_imports(mappings: Vec<(String, String)>) -> Result<Vec<(Glob, String)>, String> {
    mappings
        .into_iter()
        .map(|(pattern, target)| {
            if pattern.is_empty() {
                return Err("option 'map_imports': pattern must not be empty".to_owned());
            }
            let normalized = target.strip_suffix('.').unwrap_or(&target);
            if !normalized.is_empty() && !is_package_path(normalized) {
                return Err(format!(
                    "option 'map_imports': target '{target}' must be a Python package path"
                ));
            }
            Ok((Glob::new(&pattern), normalized.to_owned()))
        })
        .collect()
}

/// Whether `path` matches `[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*`.
fn is_package_path(path: &str) -> bool {
    path.split('.').all(|part| {
        part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

/// A `map_imports` glob, as `_glob_to_regex` translates it into a regular expression.
#[derive(Debug, PartialEq, Eq)]
pub struct Glob(Vec<Token>);

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Token {
    /// A character, matched as itself.
    Literal(char),
    /// `*`: `[^/]*`.
    Star,
    /// `**`: `.*`, which doesn't match a line feed.
    AnyPath,
    /// `**/`: `([^/]+/)*`.
    Directories,
    /// A trailing `/`: `/.*`.
    Directory,
}

impl Glob {
    fn new(pattern: &str) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        let mut tokens = Vec::new();
        let mut rest = chars.as_slice();
        while let [c, tail @ ..] = rest {
            rest = tail;
            tokens.push(match (c, tail) {
                ('*', ['*', '/', after @ ..]) => {
                    rest = after;
                    Token::Directories
                }
                ('*', ['*', after @ ..]) => {
                    rest = after;
                    Token::AnyPath
                }
                ('*', _) => Token::Star,
                ('/', []) => Token::Directory,
                (c, _) => Token::Literal(*c),
            });
        }
        Self(tokens)
    }

    /// Whether the whole of `name` matches, as `re.fullmatch` does.
    fn matches(&self, name: &str) -> bool {
        let chars: Vec<char> = name.chars().collect();
        matches_from(&self.0, &chars)
    }
}

fn matches_from(tokens: &[Token], text: &[char]) -> bool {
    let Some((token, rest)) = tokens.split_first() else {
        return text.is_empty();
    };
    match token {
        Token::Literal(c) => text
            .split_first()
            .is_some_and(|(first, after)| first == c && matches_from(rest, after)),
        Token::Star => (0..=text.len())
            .take_while(|&count| text.get(..count).is_some_and(|run| !run.contains(&'/')))
            .any(|count| matches_from(rest, text.get(count..).unwrap_or_default())),
        Token::AnyPath => any_line(rest, text),
        Token::Directory => text
            .split_first()
            .is_some_and(|(first, after)| *first == '/' && any_line(rest, after)),
        Token::Directories => {
            if matches_from(rest, text) {
                return true;
            }
            // One `[^/]+/` more, then the same token again.
            text.iter()
                .position(|&c| c == '/')
                .filter(|&slash| slash > 0)
                .is_some_and(|slash| {
                    matches_from(
                        tokens,
                        text.get(slash.saturating_add(1)..).unwrap_or_default(),
                    )
                })
        }
    }
}

/// `.*` and then `rest`.
fn any_line(rest: &[Token], text: &[char]) -> bool {
    (0..=text.len())
        .take_while(|&count| text.get(..count).is_some_and(|run| !run.contains(&'\n')))
        .any(|count| matches_from(rest, text.get(count..).unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn globs_match_as_their_regular_expressions_do() {
        let cases = [
            ("a/*.proto", "a/b.proto", true),
            ("a/*.proto", "a/b/c.proto", false),
            ("a/**", "a/b/c.proto", true),
            ("**/c.proto", "c.proto", true),
            ("**/c.proto", "a/b/c.proto", true),
            ("**/c.proto", "a//c.proto", false),
            ("a/", "a/b/c.proto", true),
            ("a/", "a", false),
            ("a.proto", "a.proto", true),
            ("a.proto", "aXproto", false),
        ];
        for (pattern, name, want) in cases {
            assert_eq!(Glob::new(pattern).matches(name), want, "{pattern} {name}");
        }
    }

    #[test]
    fn options_parse_as_the_framework_parses_them() {
        assert_eq!(Options::parse(""), Ok(Options::default()));
        let options =
            Options::parse("no_fmt_off, escape_module_with_hash =TRUE,map_imports=a/*:x.")
                .unwrap_or_default();
        assert!(options.no_fmt_off && options.escape_module_with_hash);
        assert_eq!(options.map_import_target("a/b.proto"), Some("x"));
        assert_eq!(options.map_import_target("b.proto"), None);
        assert_eq!(
            Options::parse("x,no_fmt_off=maybe"),
            Err(
                "option 'no_fmt_off': cannot parse 'maybe' as bool; use 'true' or 'false'"
                    .to_owned()
            )
        );
        assert_eq!(
            Options::parse(" x =1,,y"),
            Err("plugin does not accept options but got parameter: 'x=1,,y'".to_owned())
        );
    }
}

//! Import paths, as protoplugin derives, maps, rewrites and relativizes them (`import-path.ts`,
//! `map-imports.ts` and `names.ts`).

/// The package the well-known types and the runtime come from.
const PROTOBUF: &str = "@bufbuild/protobuf";
/// Where protobuf-es exports the older well-known types from.
const WKT_BARREL: &str = "@bufbuild/protobuf/wkt";

/// Where protobuf-es publishes the code of each well-known type: `wktPublicImportPaths`.
fn wkt_public_import_path(proto_name: &str) -> Option<String> {
    let barrel = matches!(
        proto_name,
        "google/protobuf/compiler/plugin.proto"
            | "google/protobuf/any.proto"
            | "google/protobuf/descriptor.proto"
            | "google/protobuf/duration.proto"
            | "google/protobuf/empty.proto"
            | "google/protobuf/field_mask.proto"
            | "google/protobuf/struct.proto"
            | "google/protobuf/timestamp.proto"
            | "google/protobuf/wrappers.proto"
    );
    if barrel {
        return Some(WKT_BARREL.to_owned());
    }
    let own = matches!(
        proto_name,
        "google/protobuf/api.proto"
            | "google/protobuf/c_sharp_features.proto"
            | "google/protobuf/cpp_features.proto"
            | "google/protobuf/cpp_file_options.proto"
            | "google/protobuf/cpp_options.proto"
            | "google/protobuf/go_features.proto"
            | "google/protobuf/java_features.proto"
            | "google/protobuf/json_enumvalue_options.proto"
            | "google/protobuf/json_options.proto"
            | "google/protobuf/source_context.proto"
            | "google/protobuf/type.proto"
    );
    own.then(|| {
        let name = proto_name.strip_suffix(".proto").unwrap_or(proto_name);
        format!("{PROTOBUF}/wkt/{name}_pb.js")
    })
}

/// A pattern of `rewrite_imports` or `map_imports`, compiled.
#[derive(Clone, Debug)]
pub struct Pattern(Vec<Token>);

/// A part of a pattern, which matches as the regular expression in its comment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Token {
    /// The character itself.
    Char(char),
    /// `[^\/]*`
    Star,
    /// `([^\/]+\/)*`
    Dirs,
    /// `.*`, which stops at line terminators.
    Any,
}

impl Pattern {
    /// A pattern of `rewrite_imports`: protoplugin's `starToRegExp`.
    pub fn star(pattern: &str) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        let mut tokens = Vec::new();
        let mut i = 0;
        while let Some(&c) = chars.get(i) {
            if c == '*' {
                if chars.get(i.saturating_add(1)) == Some(&'*')
                    && chars.get(i.saturating_add(2)) == Some(&'/')
                {
                    i = i.saturating_add(2);
                    tokens.push(Token::Dirs);
                } else {
                    tokens.push(Token::Star);
                }
            } else {
                tokens.push(Token::Char(c));
            }
            i = i.saturating_add(1);
        }
        Self(tokens)
    }

    /// A pattern of `map_imports`: protoplugin's `globToRegExp`.
    pub fn glob(pattern: &str) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        let mut tokens = Vec::new();
        let mut i = 0;
        while let Some(&c) = chars.get(i) {
            match c {
                '*' if chars.get(i.saturating_add(1)) == Some(&'*') => {
                    if chars.get(i.saturating_add(2)) == Some(&'/') {
                        i = i.saturating_add(2);
                        tokens.push(Token::Dirs);
                    } else {
                        i = i.saturating_add(1);
                        tokens.push(Token::Any);
                    }
                }
                '*' => tokens.push(Token::Star),
                // A trailing slash matches everything in the directory.
                '/' if i.saturating_add(1) == chars.len() => {
                    tokens.push(Token::Char('/'));
                    tokens.push(Token::Any);
                }
                c => tokens.push(Token::Char(c)),
            }
            i = i.saturating_add(1);
        }
        Self(tokens)
    }

    /// Whether the pattern matches all of `text`.
    pub fn matches(&self, text: &str) -> bool {
        let text: Vec<char> = text.chars().collect();
        matches_at(&self.0, &text)
    }
}

/// Whether `tokens` match all of `text`, backtracking as a regular expression does.
fn matches_at(tokens: &[Token], text: &[char]) -> bool {
    let Some((token, rest)) = tokens.split_first() else {
        return text.is_empty();
    };
    match *token {
        Token::Char(c) => text
            .split_first()
            .is_some_and(|(&first, after)| first == c && matches_at(rest, after)),
        Token::Star => {
            let run = text.iter().take_while(|&&c| c != '/').count();
            (0..=run).any(|n| text.get(n..).is_some_and(|after| matches_at(rest, after)))
        }
        Token::Any => {
            let run = text
                .iter()
                .take_while(|&&c| !matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}'))
                .count();
            (0..=run).any(|n| text.get(n..).is_some_and(|after| matches_at(rest, after)))
        }
        Token::Dirs => {
            if matches_at(rest, text) {
                return true;
            }
            // One more directory, then the rest of them.
            let run = text.iter().take_while(|&&c| c != '/').count();
            run > 0
                && text.get(run) == Some(&'/')
                && text
                    .get(run.saturating_add(1)..)
                    .is_some_and(|after| matches_at(tokens, after))
        }
    }
}

/// A `map_imports` option: the protos a pattern matches are imported from under `target`.
#[derive(Clone, Debug)]
pub struct MapImport {
    pub pattern: Pattern,
    /// The target, without a trailing slash.
    pub target: String,
}

/// A `rewrite_imports` option: imports a pattern matches are rewritten to `target`.
#[derive(Clone, Debug)]
pub struct RewriteImport {
    pub pattern: Pattern,
    pub target: String,
}

/// The extension `import_extension` gives relative imports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportExtension {
    None,
    Js,
    Ts,
}

/// Whether an import path is relative: `relativePathRE`.
fn relative_prefix(path: &str) -> Option<&str> {
    path.strip_prefix("./").or_else(|| path.strip_prefix("../"))
}

/// Where the code of a proto file is imported from: protoplugin's `generateFilePath`. The
/// well-known types come from protobuf-es, unless they are generated in the same run.
pub fn generate_file_path(
    proto_name: &str,
    name: &str,
    bootstrap_wkt: bool,
    generated: bool,
    map_imports: &[MapImport],
) -> String {
    if let Some(wkt) = wkt_public_import_path(proto_name)
        && !bootstrap_wkt
        && !generated
    {
        return wkt;
    }
    if let Some(map) = map_imports
        .iter()
        .find(|map| map.pattern.matches(proto_name))
    {
        return format!("{}/{name}_pb.js", map.target);
    }
    format!("./{name}_pb.js")
}

/// The path other modules import a generated file by: `deriveImportPath`, which replaces what
/// `/\.(js|ts|d.ts)$/` matches with `.js` (its unescaped dot matching any character but a line
/// terminator) and makes the path relative.
pub fn derive_import_path(file_name: &str) -> String {
    let matched = file_name.char_indices().find_map(|(i, c)| {
        if c != '.' {
            return None;
        }
        let rest = file_name.get(i.saturating_add(1)..)?;
        let mut chars = rest.chars();
        let declaration = chars.next() == Some('d')
            && chars
                .next()
                .is_some_and(|c| !matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}'))
            && chars.as_str() == "ts";
        (matches!(rest, "js" | "ts") || declaration).then_some(i)
    });
    let path = match matched {
        Some(i) => format!("{}.js", file_name.get(..i).unwrap_or_default()),
        None => file_name.to_owned(),
    };
    if relative_prefix(&path).is_some() {
        path
    } else {
        format!("./{path}")
    }
}

/// Rewrites an import path by the first `rewrite_imports` pattern it matches, and gives relative
/// paths ending in `.js` the extension of `import_extension`: `rewriteImportPath`.
pub fn rewrite_import_path(
    path: &str,
    rewrites: &[RewriteImport],
    extension: ImportExtension,
) -> String {
    let mut path = path.to_owned();
    if let Some(rewrite) = rewrites
        .iter()
        .find(|rewrite| rewrite.pattern.matches(&path))
    {
        path = match relative_prefix(&path) {
            Some(rest) => {
                let target = rewrite.target.strip_suffix('/').unwrap_or(&rewrite.target);
                format!("{target}/{rest}")
            }
            None => rewrite.target.clone(),
        };
    }
    if relative_prefix(&path).is_some()
        && let Some(stem) = path.strip_suffix(".js")
    {
        return match extension {
            ImportExtension::None => stem.to_owned(),
            ImportExtension::Js => format!("{stem}.js"),
            ImportExtension::Ts => format!("{stem}.ts"),
        };
    }
    path
}

/// An import path relative to the file that imports it, both relative to the output directory:
/// `makeImportPathRelative`. Package imports stay as they are.
pub fn make_import_path_relative(importer: &str, path: &str) -> String {
    if relative_prefix(path).is_none() {
        return path.to_owned();
    }
    let parts = |path: &str| -> Vec<String> {
        path.strip_prefix("./")
            .unwrap_or(path)
            .split('/')
            .filter(|part| !part.is_empty())
            .map(str::to_owned)
            .collect()
    };
    let mut from = parts(importer);
    from.pop();
    let to = parts(path);
    let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut joined: Vec<&str> = from.iter().skip(common).map(|_| "..").collect();
    joined.extend(to.iter().skip(common).map(String::as_str));
    let joined = joined.join("/");
    if relative_prefix(&joined).is_some() {
        joined
    } else {
        format!("./{joined}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_files_are_imported_by_their_javascript_path() {
        assert_eq!(derive_import_path("a/b_trevrpc.d.ts"), "./a/b_trevrpc.js");
        assert_eq!(derive_import_path("b_trevrpc.ts"), "./b_trevrpc.js");
        assert_eq!(derive_import_path("b_trevrpc.js"), "./b_trevrpc.js");
        assert_eq!(derive_import_path("b.dxts"), "./b.js");
        assert_eq!(derive_import_path("b.txt"), "./b.txt");
    }

    #[test]
    fn imports_are_relative_to_their_importer() {
        assert_eq!(
            make_import_path_relative("./a/b/c.js", "./a/d/e.js"),
            "../d/e.js"
        );
        assert_eq!(make_import_path_relative("./c.js", "./a/e.js"), "./a/e.js");
        assert_eq!(make_import_path_relative("./a/c.js", "./a/e.js"), "./e.js");
        assert_eq!(
            make_import_path_relative("./a/c.js", "pkg/x.js"),
            "pkg/x.js"
        );
    }

    #[test]
    fn rewrites_and_extensions_apply_as_protoplugin_applies_them() {
        let rewrites = [RewriteImport {
            pattern: Pattern::star("./**/*_pb.js"),
            target: "@scope/gen/".to_owned(),
        }];
        assert_eq!(
            rewrite_import_path("./a/b_pb.js", &rewrites, ImportExtension::None),
            "@scope/gen/a/b_pb.js"
        );
        assert_eq!(
            rewrite_import_path("./a/b_trevrpc.js", &rewrites, ImportExtension::None),
            "./a/b_trevrpc"
        );
        assert_eq!(
            rewrite_import_path("./b_trevrpc.js", &[], ImportExtension::Ts),
            "./b_trevrpc.ts"
        );
        assert_eq!(
            rewrite_import_path("@trevrpc/x.js", &[], ImportExtension::None),
            "@trevrpc/x.js"
        );
    }

    #[test]
    fn globs_match_as_their_regular_expressions_do() {
        assert!(Pattern::glob("vendor/").matches("vendor/a/b.proto"));
        assert!(!Pattern::glob("vendor/").matches("vendor"));
        assert!(Pattern::glob("**/x.proto").matches("x.proto"));
        assert!(Pattern::glob("**/x.proto").matches("a/b/x.proto"));
        assert!(Pattern::glob("a/**").matches("a/b/c"));
        assert!(Pattern::glob("a/*.proto").matches("a/b.proto"));
        assert!(!Pattern::glob("a/*.proto").matches("a/b/c.proto"));
        assert!(Pattern::star("a**b").matches("axxb"));
        assert!(!Pattern::star("a**b").matches("ax/xb"));
    }
}

//! The import roots of a tree's `.proto` files. A file's root is the directory its path from
//! which spells its package, as buf lays files out (`proto/acme/weather/v1/weather.proto` of
//! package `acme.weather.v1` is under the root `proto`), or else its own directory. Roots inside
//! other roots are merged into them, as a file under two roots would be compiled under two names.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

use super::tree::Tree;

/// Directories whose protos are someone else's, imported but not generated.
const VENDORED: [&str; 6] = [
    "vendor",
    "third_party",
    "third-party",
    "thirdparty",
    "external",
    "extern",
];

/// The import roots of a tree's protos.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Roots {
    /// The roots to generate, relative to the tree.
    pub inputs: Vec<PathBuf>,
    /// The roots of vendored protos, which are imported but not generated.
    pub includes: Vec<PathBuf>,
}

/// What the protos under the inputs are.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Inputs {
    /// Their directories, relative to the input each is under, where the generators that lay
    /// files out by their protos' paths write them.
    pub dirs: BTreeSet<PathBuf>,
    /// The names their generated files start with: the protos' file names without `.proto`, and
    /// their packages, with `.`, `_` or `@` between the parts, lowercase.
    pub names: BTreeSet<String>,
    /// Whether any is an editions file, which prost can't read.
    pub editions: bool,
    /// The protos, without the files `trevrpc` carries.
    pub files: Vec<InputFile>,
}

/// A proto under the inputs.
#[derive(Debug, PartialEq, Eq)]
pub struct InputFile {
    /// Its path from the input it is under.
    pub path: PathBuf,
    pub package: Option<String>,
    /// Whether it declares its `go_package`.
    pub go_package: bool,
}

/// The roots of the protos of `tree`. Roots of `trevrpc` copies of the files it carries, such as
/// `google/protobuf/*.proto`, alone are left out.
pub fn find(tree: &Tree) -> Roots {
    let mut roots: BTreeMap<PathBuf, bool> = BTreeMap::new();
    for file in tree.with_extension("proto") {
        let source = tree.read(file).unwrap_or_default();
        let declarations = declarations(&source);
        let (root, path) = root_of(file, declarations.package.as_deref());
        let own = !carried(&path);
        let entry = roots.entry(root).or_insert(false);
        *entry |= own;
    }
    let mut kept: Vec<PathBuf> = Vec::new();
    // Shallowest first, so a root's ancestor is kept before it is looked at.
    let mut by_depth: Vec<(PathBuf, bool)> = roots.into_iter().collect();
    by_depth.sort_by_key(|(root, _)| (root.components().count(), root.clone()));
    let mut owns: BTreeMap<PathBuf, bool> = BTreeMap::new();
    for (root, own) in by_depth {
        if let Some(outer) = kept.iter().find(|outer| root.starts_with(outer)) {
            if let Some(entry) = owns.get_mut(outer) {
                *entry |= own;
            }
        } else {
            kept.push(root.clone());
            owns.insert(root, own);
        }
    }
    let mut roots = Roots::default();
    for (root, own) in owns {
        if !own {
            continue;
        }
        if vendored(&root) {
            roots.includes.push(root);
        } else {
            roots.inputs.push(root);
        }
    }
    roots
}

/// What the protos under `inputs` are.
pub fn inputs(tree: &Tree, inputs: &[PathBuf]) -> Inputs {
    let mut found = Inputs::default();
    for file in tree.with_extension("proto") {
        let Some(input) = inputs.iter().find(|input| file.starts_with(input)) else {
            continue;
        };
        let Some(dir) = file.strip_prefix(input).ok().and_then(Path::parent) else {
            continue;
        };
        found.dirs.insert(dir.to_path_buf());
        let declarations = declarations(&tree.read(file).unwrap_or_default());
        if let Ok(path) = file.strip_prefix(input)
            && !carried(path)
        {
            found.files.push(InputFile {
                path: path.to_path_buf(),
                package: declarations.package.clone(),
                go_package: declarations.go_package,
            });
        }
        if let Some(stem) = file.file_stem().and_then(|stem| stem.to_str()) {
            found.names.insert(stem.to_lowercase());
        }
        found.editions |= declarations.edition;
        if let Some(package) = declarations.package {
            let package = package.to_lowercase();
            for separator in ["_", "@"] {
                found.names.insert(package.replace('.', separator));
            }
            found.names.insert(package);
        }
    }
    found
}

/// The root of `file` given its package, and the file's path from it.
fn root_of(file: &Path, package: Option<&str>) -> (PathBuf, PathBuf) {
    let dir = file.parent().unwrap_or_else(|| Path::new(""));
    let name = file.file_name().map(PathBuf::from).unwrap_or_default();
    let package_dir: PathBuf = package.unwrap_or_default().split('.').collect();
    match package.filter(|_| dir.ends_with(&package_dir)) {
        Some(_) => {
            let depth = dir
                .components()
                .count()
                .saturating_sub(package_dir.components().count());
            let root: PathBuf = dir.components().take(depth).collect();
            (root, package_dir.join(name))
        }
        None => (dir.to_path_buf(), name),
    }
}

/// Whether `path`, from its root, is one of the files `trevrpc` carries.
fn carried(path: &Path) -> bool {
    path.starts_with("google/protobuf")
        || path.starts_with("buf/validate")
        || path == Path::new("trevrpc/options.proto")
}

/// Whether `root` is under a directory of vendored files.
fn vendored(root: &Path) -> bool {
    root.components().any(|component| {
        matches!(component, Component::Normal(name) if name.to_str().is_some_and(|name| VENDORED.contains(&name)))
    })
}

/// What a proto file declares at its top: its package, and whether it is an editions file.
#[derive(Debug, Default, PartialEq, Eq)]
struct Declarations {
    package: Option<String>,
    edition: bool,
    go_package: bool,
}

/// The declarations of `source`, read from its tokens, past comments and strings.
fn declarations(source: &str) -> Declarations {
    let tokens = tokens(source);
    let mut declarations = Declarations::default();
    let mut iter = tokens.iter().peekable();
    while let Some(token) = iter.next() {
        match token.as_str() {
            "edition" if iter.peek().is_some_and(|next| *next == "=") => {
                declarations.edition = true;
            }
            "option" if iter.peek().is_some_and(|next| *next == "go_package") => {
                declarations.go_package = true;
            }
            "package" if declarations.package.is_none() => {
                let mut package = String::new();
                for part in iter.by_ref() {
                    if part == ";" {
                        break;
                    }
                    package.push_str(part);
                }
                if !package.is_empty() {
                    declarations.package = Some(package);
                }
            }
            // The declarations come before the first definition.
            "message" | "service" | "enum" | "extend" => break,
            _ => {}
        }
    }
    declarations
}

/// The tokens of a proto: identifiers, numbers and punctuation, without comments and strings,
/// which stand as a `"` token.
fn tokens(source: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut chars = source.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '/' if chars.peek() == Some(&'/') => {
                for c in chars.by_ref() {
                    if c == '\n' {
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut previous = '\0';
                for c in chars.by_ref() {
                    if previous == '*' && c == '/' {
                        break;
                    }
                    previous = c;
                }
            }
            '"' | '\'' => {
                let mut escaped = false;
                for next in chars.by_ref() {
                    if escaped {
                        escaped = false;
                    } else if next == '\\' {
                        escaped = true;
                    } else if next == c {
                        break;
                    }
                }
                tokens.push("\"".to_owned());
            }
            c if c.is_alphanumeric() || c == '_' => {
                let mut token = String::from(c);
                while let Some(&next) = chars.peek() {
                    if next.is_alphanumeric() || next == '_' {
                        token.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
                tokens.push(token);
            }
            c if c.is_whitespace() => {}
            c => tokens.push(c.to_string()),
        }
    }
    tokens
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn declarations_are_read_past_comments_and_strings() {
        assert_eq!(
            declarations(
                "// package wrong;\n/* package wrong; */ syntax = \"proto3\";\n\
                 package acme . weather.v1; option go_package = \"package x\";\nmessage A {}"
            ),
            Declarations {
                package: Some("acme.weather.v1".to_owned()),
                edition: false,
                go_package: true,
            }
        );
        assert_eq!(
            declarations("edition = \"2023\";\npackage a;"),
            Declarations {
                package: Some("a".to_owned()),
                edition: true,
                go_package: false,
            }
        );
        assert_eq!(
            declarations("syntax = \"proto3\";"),
            Declarations::default()
        );
    }

    #[test]
    fn a_root_is_where_the_path_spells_the_package() {
        let root = |file: &str, package: Option<&str>| root_of(Path::new(file), package);
        assert_eq!(
            root("proto/acme/weather/v1/w.proto", Some("acme.weather.v1")),
            (
                PathBuf::from("proto"),
                PathBuf::from("acme/weather/v1/w.proto")
            )
        );
        assert_eq!(
            root("acme/v1/w.proto", Some("acme.v1")),
            (PathBuf::new(), PathBuf::from("acme/v1/w.proto"))
        );
        assert_eq!(
            root("proto/v1/w.proto", Some("acme.v1")),
            (PathBuf::from("proto/v1"), PathBuf::from("w.proto"))
        );
        assert_eq!(
            root("proto/w.proto", None),
            (PathBuf::from("proto"), PathBuf::from("w.proto"))
        );
    }

    #[test]
    fn roots_merge_and_vendored_ones_are_includes() {
        let temp = tempfile::tempdir().unwrap();
        let files = [
            ("proto/acme/v1/a.proto", "package acme.v1;"),
            ("proto/acme/v1/odd/b.proto", "package other;"),
            ("third_party/google/api/http.proto", "package google.api;"),
            (
                "copies/google/protobuf/empty.proto",
                "package google.protobuf;",
            ),
            ("editions/e.proto", "edition = \"2023\";"),
        ];
        for (file, source) in files {
            let path = temp.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, source).unwrap();
        }
        let tree = Tree::of(temp.path(), &files.map(|(file, _)| file));
        let roots = find(&tree);
        assert_eq!(
            roots,
            Roots {
                inputs: vec![PathBuf::from("editions"), PathBuf::from("proto")],
                includes: vec![PathBuf::from("third_party")],
            }
        );
        let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(
            inputs(&tree, &[PathBuf::from("proto")]),
            Inputs {
                dirs: BTreeSet::from([PathBuf::from("acme/v1"), PathBuf::from("acme/v1/odd")]),
                names: names(&["a", "acme.v1", "acme@v1", "acme_v1", "b", "other"]),
                editions: false,
                files: vec![
                    InputFile {
                        path: PathBuf::from("acme/v1/a.proto"),
                        package: Some("acme.v1".to_owned()),
                        go_package: false,
                    },
                    InputFile {
                        path: PathBuf::from("acme/v1/odd/b.proto"),
                        package: Some("other".to_owned()),
                        go_package: false,
                    },
                ],
            }
        );
        assert!(inputs(&tree, &roots.inputs).editions);
    }
}

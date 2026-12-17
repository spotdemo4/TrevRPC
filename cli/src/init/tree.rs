//! The files of the directory `trevrpc init` describes: those git lists in a repository, which
//! leaves out what `.gitignore` does and keeps every file git tracks, or else every file found by
//! walking it, but none under hidden directories or the build and dependency directories of the
//! languages, which a walk can't tell from the project's own but by their names.

use std::ffi::OsStr;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::git::Git;

/// The directories a walk passes over, whose files are dependencies or build output.
const SKIPPED: [&str; 10] = [
    "node_modules",
    "target",
    "_build",
    "build",
    "dist",
    "deps",
    "Pods",
    "DerivedData",
    "__pycache__",
    "venv",
];

/// How much of a file [`Tree::head`] reads: enough for the header of a generated file.
const HEAD: u64 = 1024;

/// The files under a directory.
pub struct Tree {
    /// The directory, absolute.
    pub root: PathBuf,
    /// The files, relative to [`Tree::root`], sorted.
    pub files: Vec<PathBuf>,
    /// Why git didn't list the files of a repository, which were walked instead.
    pub warning: Option<String>,
}

impl Tree {
    /// The files under `root`.
    pub fn scan(root: &Path) -> Result<Self, String> {
        // Canonical, so that its ancestors are the directories it is in, `..` and links resolved.
        let root =
            fs::canonicalize(root).map_err(|error| format!("{}: {error}", root.display()))?;
        if !root.is_dir() {
            return Err(format!("{}: not a directory", root.display()));
        }
        let in_repository = root.ancestors().any(|dir| dir.join(".git").exists());
        let mut warning = None;
        let mut files = if in_repository {
            match Git::find().and_then(|git| git.work_tree_files(&root)) {
                Ok(files) => files
                    .into_iter()
                    .filter(|file| root.join(file).is_file())
                    .collect(),
                Err(error) => {
                    warning = Some(format!(
                        "{} is in a git repository, but git didn't list its files, so they were \
                         walked instead, without .gitignore: {error}",
                        root.display()
                    ));
                    walk(&root)?
                }
            }
        } else {
            walk(&root)?
        };
        files.sort();
        files.dedup();
        Ok(Self {
            root,
            files,
            warning,
        })
    }

    /// A tree of `files` under `root`, as a scan would have found them.
    #[cfg(test)]
    pub fn of(root: &Path, files: &[&str]) -> Self {
        let mut files: Vec<PathBuf> = files.iter().map(PathBuf::from).collect();
        files.sort();
        Self {
            root: root.to_path_buf(),
            files,
            warning: None,
        }
    }

    /// The files named `name`.
    pub fn named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Path> + 'a {
        self.files
            .iter()
            .map(PathBuf::as_path)
            .filter(move |file| file.file_name().is_some_and(|file_name| file_name == name))
    }

    /// The files whose extension is `extension`.
    pub fn with_extension<'a>(&'a self, extension: &'a str) -> impl Iterator<Item = &'a Path> + 'a {
        self.files
            .iter()
            .map(PathBuf::as_path)
            .filter(move |file| file.extension().is_some_and(|ext| ext == extension))
    }

    /// Whether the tree holds `file`.
    pub fn contains(&self, file: &Path) -> bool {
        self.files
            .binary_search_by(|probe| probe.as_path().cmp(file))
            .is_ok()
    }

    /// The text of `file`, if it is readable UTF-8.
    pub fn read(&self, file: &Path) -> Option<String> {
        fs::read_to_string(self.root.join(file)).ok()
    }

    /// The start of `file`, as text, with what isn't UTF-8 replaced.
    pub fn head(&self, file: &Path) -> Option<String> {
        let mut head = Vec::new();
        fs::File::open(self.root.join(file))
            .ok()?
            .take(HEAD)
            .read_to_end(&mut head)
            .ok()?;
        Some(String::from_utf8_lossy(&head).into_owned())
    }
}

/// Whether a walk passes over the directory `name`: a hidden one or one of [`SKIPPED`].
fn skipped(name: &OsStr) -> bool {
    name.to_str()
        .is_none_or(|name| name.starts_with('.') || SKIPPED.contains(&name))
}

/// Every file under `root`, relative to it, without following links to directories, which may
/// lead outside it or around in a circle.
fn walk(root: &Path) -> Result<Vec<PathBuf>, String> {
    let mut files = Vec::new();
    let mut pending = vec![PathBuf::new()];
    while let Some(dir) = pending.pop() {
        let entries = match fs::read_dir(root.join(&dir)) {
            Ok(entries) => entries,
            // The root must be readable; a directory under it that isn't is passed over.
            Err(error) if dir.as_os_str().is_empty() => {
                return Err(format!("{}: {error}", root.display()));
            }
            Err(_) => continue,
        };
        for entry in entries.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            let path = dir.join(entry.file_name());
            if file_type.is_dir() {
                if !skipped(&entry.file_name()) {
                    pending.push(path);
                }
            } else if file_type.is_file() || root.join(&path).is_file() {
                files.push(path);
            }
        }
    }
    Ok(files)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn hidden_build_and_dependency_directories_are_passed_over() {
        let temp = tempfile::tempdir().unwrap();
        for file in [
            "proto/a.proto",
            "web/node_modules/x/b.proto",
            ".hidden/c.proto",
            "rust/target/d.proto",
            "e.proto",
        ] {
            let path = temp.path().join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "").unwrap();
        }
        let tree = Tree::scan(temp.path()).unwrap();
        assert_eq!(
            tree.files,
            [PathBuf::from("e.proto"), PathBuf::from("proto/a.proto")]
        );
        assert_eq!(tree.warning, None);
        assert!(tree.contains(Path::new("proto/a.proto")));
        assert_eq!(tree.with_extension("proto").count(), 2);
        assert_eq!(tree.named("a.proto").count(), 1);
    }

    fn write(dir: &Path, files: &[&str]) {
        for file in files {
            let path = dir.join(file);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "").unwrap();
        }
    }

    fn git(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .current_dir(dir)
            .args(args)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    }

    /// In a repository, git's files are taken as they are: tracked ones whatever their
    /// directories' names, and untracked ones that `.gitignore` doesn't ignore.
    #[test]
    fn a_repository_has_the_files_git_lists() {
        let temp = tempfile::tempdir().unwrap();
        git(temp.path(), &["init", "--quiet"]);
        fs::write(temp.path().join(".gitignore"), "ignored/\n").unwrap();
        write(
            temp.path(),
            &[
                "proto/acme/build/v1/build.proto",
                "proto/acme/deps/v1/deps.proto",
                "proto/untracked.proto",
                "ignored/x.proto",
                "web/node_modules/y.proto",
            ],
        );
        git(
            temp.path(),
            &[
                "add",
                "proto/acme/build/v1/build.proto",
                "proto/acme/deps/v1/deps.proto",
                "web/node_modules/y.proto",
            ],
        );
        // Tracked, then removed from the work tree.
        write(temp.path(), &["gone.proto"]);
        git(temp.path(), &["add", "gone.proto"]);
        fs::remove_file(temp.path().join("gone.proto")).unwrap();

        let tree = Tree::scan(temp.path()).unwrap();
        let files = |tree: &Tree| -> Vec<String> {
            tree.files
                .iter()
                .map(|file| file.to_str().unwrap().to_owned())
                .collect()
        };
        assert_eq!(
            files(&tree),
            [
                ".gitignore",
                "proto/acme/build/v1/build.proto",
                "proto/acme/deps/v1/deps.proto",
                "proto/untracked.proto",
                "web/node_modules/y.proto",
            ]
        );
        assert_eq!(tree.warning, None);
        assert_eq!(tree.root, fs::canonicalize(temp.path()).unwrap());

        // A directory of the repository, named with `..`, has its own files, relative to it.
        let proto = temp.path().join("web/../proto");
        let tree = Tree::scan(&proto).unwrap();
        assert_eq!(
            tree.root,
            fs::canonicalize(temp.path().join("proto")).unwrap()
        );
        assert_eq!(
            files(&tree),
            [
                "acme/build/v1/build.proto",
                "acme/deps/v1/deps.proto",
                "untracked.proto",
            ]
        );
    }

    /// When git can't list a repository's files, they are walked, with a warning.
    #[test]
    fn a_repository_git_cant_list_is_walked_with_a_warning() {
        let temp = tempfile::tempdir().unwrap();
        // Not a repository git can read.
        fs::create_dir(temp.path().join(".git")).unwrap();
        write(temp.path(), &["proto/a.proto", "build/b.proto"]);
        let tree = Tree::scan(temp.path()).unwrap();
        assert_eq!(tree.files, [PathBuf::from("proto/a.proto")]);
        assert!(
            tree.warning
                .as_deref()
                .is_some_and(|warning| warning.contains("git didn't list its files")),
            "{:?}",
            tree.warning
        );
    }
}

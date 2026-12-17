//! The project of the current directory: where its generators and its `trevrpc.toml` are found.

use std::path::{Path, PathBuf};

/// The directories of the project of `current`: `current` and those above it up to the root of its
/// repository, the nearest that holds a `.git`, nearest first. Outside a repository, `current`
/// alone: a directory above it, such as `/tmp`, may be anyone's, and a generator or a
/// configuration there must not be taken for the project's.
pub fn dirs(current: &Path) -> Vec<&Path> {
    current
        .ancestors()
        .position(|dir| dir.join(".git").exists())
        .map_or_else(
            || vec![current],
            |root| current.ancestors().take(root.saturating_add(1)).collect(),
        )
}

/// The directory of the nearest `file`, such as `go.mod`, in `dir` or above it, within its project.
/// `dir` need not exist yet, as an output directory may not.
pub fn nearest(dir: &Path, file: &str) -> Option<PathBuf> {
    nearest_where(dir, |dir| dir.join(file).is_file())
}

/// The directory of the nearest `entry`, a file or a directory such as `node_modules`, in `dir` or
/// above it, within its project. `dir` need not exist yet.
pub fn nearest_entry(dir: &Path, entry: &str) -> Option<PathBuf> {
    nearest_where(dir, |dir| dir.join(entry).exists())
}

fn nearest_where(dir: &Path, holds: impl Fn(&Path) -> bool) -> Option<PathBuf> {
    let dir = std::path::absolute(dir).ok()?;
    let existing = dir.ancestors().find(|ancestor| ancestor.is_dir())?;
    dirs(existing)
        .into_iter()
        .find(|dir| holds(dir))
        .map(Path::to_path_buf)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn a_project_reaches_up_to_the_repository_root() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let nested = repo.join("web").join("app");
        fs::create_dir_all(&nested).unwrap();
        fs::create_dir(repo.join(".git")).unwrap();
        assert_eq!(dirs(&nested), [nested.as_path(), &repo.join("web"), &repo]);
        let outside = temp.path().join("loose");
        fs::create_dir(&outside).unwrap();
        assert_eq!(dirs(&outside), [outside.as_path()]);
    }
}

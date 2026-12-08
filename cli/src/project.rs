//! The project of the current directory: where its generators and its `trevrpc.toml` are found.

use std::path::Path;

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

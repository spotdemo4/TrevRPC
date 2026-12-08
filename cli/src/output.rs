//! The generated files: checked, collected from every generator, and written once all of them
//! have succeeded.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Component, Path, PathBuf};

/// A file a generator generated, relative to its output directory.
pub struct GeneratedFile {
    pub path: PathBuf,
    pub content: Vec<u8>,
}

/// The relative path of a generated file named `name`, as protoc checks it: a file can't leave the
/// output directory.
pub fn relative_path(name: &str) -> Result<PathBuf, String> {
    let invalid = || format!("invalid generated file name {name:?}");
    if name.starts_with('/') || name.contains('\\') {
        return Err(invalid());
    }
    let mut path = PathBuf::new();
    for part in name.split('/') {
        match part {
            "" | "." => {}
            ".." => return Err(invalid()),
            part => {
                // A part such as "C:" is a prefix on Windows.
                if !matches!(
                    Path::new(part).components().next(),
                    Some(Component::Normal(_))
                ) {
                    return Err(invalid());
                }
                path.push(part);
            }
        }
    }
    if path.as_os_str().is_empty() {
        return Err(invalid());
    }
    Ok(path)
}

/// The files of every generator, by absolute path.
#[derive(Default)]
pub struct Output {
    files: BTreeMap<PathBuf, (String, Vec<u8>)>,
}

impl Output {
    /// Adds the file at `path`, which `owner`, a generator, generated. Two generators can't
    /// generate the same file.
    pub fn add(&mut self, path: &Path, owner: &str, content: Vec<u8>) -> Result<(), String> {
        let path =
            std::path::absolute(path).map_err(|error| format!("{}: {error}", path.display()))?;
        if let Some((other, _)) = self.files.get(&path) {
            return Err(if other == owner {
                format!("{owner} generated {} twice", path.display())
            } else {
                format!("{other} and {owner} both generated {}", path.display())
            });
        }
        self.files.insert(path, (owner.to_owned(), content));
        Ok(())
    }

    /// Writes every file whose content changed, leaving the others untouched for build tools
    /// that compare modification times, and returns how many it wrote.
    ///
    /// Each file is written to a temporary file beside it first, and the temporary files replace
    /// theirs only once all of them are written, so that a failure to write one, such as a full
    /// disk, leaves every file as it was rather than some files of each version.
    pub fn write(self) -> Result<usize, String> {
        let mut staged = Vec::new();
        for (path, (_, content)) in self.files {
            if fs::read(&path).is_ok_and(|existing| existing == content) {
                continue;
            }
            staged.push((stage(&path, &content)?, path));
        }
        let written = staged.len();
        for (temp, path) in staged {
            temp.persist(&path)
                .map_err(|error| format!("{}: {}", path.display(), error.error))?;
        }
        Ok(written)
    }
}

/// Writes `content` to a new temporary file in the directory of `path`, which it replaces when
/// persisted, with the permissions of the file it replaces or those of a new file.
fn stage(path: &Path, content: &[u8]) -> Result<tempfile::NamedTempFile, String> {
    let describe = |error: std::io::Error| format!("{}: {error}", path.display());
    let parent = path
        .parent()
        .ok_or_else(|| format!("{}: no parent directory", path.display()))?;
    fs::create_dir_all(parent).map_err(|error| format!("{}: {error}", parent.display()))?;
    let mut builder = tempfile::Builder::new();
    builder.prefix(".trevrpc-");
    #[cfg(unix)]
    let permissions = fs::metadata(path).map_or_else(
        |_| {
            use std::os::unix::fs::PermissionsExt;
            // Masked by the umask, as a file fs::write creates is.
            fs::Permissions::from_mode(0o666)
        },
        |metadata| metadata.permissions(),
    );
    #[cfg(unix)]
    builder.permissions(permissions);
    let mut temp = builder.tempfile_in(parent).map_err(describe)?;
    temp.write_all(content).map_err(describe)?;
    Ok(temp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_write_leaves_every_file_as_it_was() {
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("a.go");
        fs::write(&first, "old").unwrap();
        // A file where the second file's directory would go, which can't be created.
        fs::write(temp.path().join("blocked"), "").unwrap();
        let mut output = Output::default();
        output.add(&first, "go", b"new".to_vec()).unwrap();
        output
            .add(&temp.path().join("blocked/b.go"), "go", b"new".to_vec())
            .unwrap();
        assert!(output.write().is_err());
        assert_eq!(fs::read_to_string(&first).unwrap(), "old");
        let leftovers: Vec<_> = fs::read_dir(temp.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().starts_with(".trevrpc-"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }

    #[cfg(unix)]
    #[test]
    fn replaced_files_keep_their_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("a.go");
        fs::write(&path, "old").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        let mut output = Output::default();
        output.add(&path, "go", b"new".to_vec()).unwrap();
        assert_eq!(output.write().unwrap(), 1);
        assert_eq!(fs::read_to_string(&path).unwrap(), "new");
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
    }

    #[test]
    fn generated_files_stay_in_the_output_directory() {
        assert_eq!(
            relative_path("a/./b.go").unwrap(),
            Path::new("a").join("b.go")
        );
        for name in [
            "",
            "/etc/passwd",
            "../up.go",
            "a/../../up.go",
            "a\\..\\up.go",
        ] {
            assert!(relative_path(name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn two_generators_cannot_write_one_file() {
        let mut output = Output::default();
        output.add(Path::new("gen/a.go"), "go", Vec::new()).unwrap();
        let error = output
            .add(Path::new("./gen/a.go"), "trevrpc-go", Vec::new())
            .unwrap_err();
        assert!(
            error.contains("go and trevrpc-go both generated"),
            "{error}"
        );
    }
}

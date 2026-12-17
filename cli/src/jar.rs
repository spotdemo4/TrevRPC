//! Generators that run as JARs from Maven Central with `java -jar`, such as the Kotlin generator,
//! which no package manager installs as an executable. Installing one downloads the release that
//! `trevrpc.toml` pins, or else its newest, into the cache, checked against the SHA-1 checksum
//! Maven Central publishes beside it, and the JAR of the pinned release in the cache, or else the
//! newest, whose checksum still matches is the one that runs. `TREVRPC_MAVEN_URL`
//! replaces Maven Central's URL, for a mirror, and for the tests.

use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha1::{Digest, Sha1};

use crate::cache;
use crate::digest;
use crate::http;
use crate::version::Version;

/// Maven Central's repository.
const MAVEN_CENTRAL: &str = "https://repo1.maven.org/maven2";
/// The most the version metadata may be.
const METADATA_LIMIT: u64 = 1 << 20;
/// The most a JAR may be.
const JAR_LIMIT: u64 = 256 << 20;
/// The most a checksum file may be.
const CHECKSUM_LIMIT: u64 = 1 << 10;
/// How long a download may take: the JAR is a few megabytes, but may be up to `JAR_LIMIT` on a
/// slow link, so it takes longer than the HTTP client's default.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_mins(30);

/// An executable JAR on Maven Central.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Jar {
    pub group: &'static str,
    pub artifact: &'static str,
    /// The classifier of the executable JAR, such as `jdk21`.
    pub classifier: &'static str,
    /// What else installs it, for the error when it can't be found.
    pub otherwise: &'static str,
}

impl Jar {
    /// Its coordinates at `version`, as Gradle and Maven name them.
    fn coordinates(&self, version: &str) -> String {
        format!(
            "{}:{}:{version}:{}",
            self.group, self.artifact, self.classifier
        )
    }

    /// How to install it at `version`, or the newest release, for the error when it can't be
    /// found.
    pub fn hint(&self, version: Option<&Version>) -> String {
        format!(
            "run again with --install to download the {} JAR from Maven Central, which runs \
             with `java -jar`, or {}",
            self.coordinates(version.map_or("<version>", Version::as_str)),
            self.otherwise
        )
    }

    /// What installing it at `version`, or the newest release, does, after "Install it" and
    /// "installing it".
    pub fn describe(&self, version: Option<&Version>) -> String {
        let dir = cache::root().map_or_else(
            || "the cache".to_owned(),
            |root| self.dir(&root).display().to_string(),
        );
        let release = match version {
            Some(version) => format!("release {version}"),
            None => "the newest release".to_owned(),
        };
        format!(
            "by downloading {release} of {}:{} ({} JAR) from Maven Central into {dir}",
            self.group, self.artifact, self.classifier
        )
    }

    /// Its versions' directory in the cache at `root`.
    fn dir(&self, root: &Path) -> PathBuf {
        root.join("maven").join(self.group).join(self.artifact)
    }

    /// Its file at `version`.
    fn file_name(&self, version: &str) -> String {
        format!("{}-{version}-{}.jar", self.artifact, self.classifier)
    }

    /// The URL of `path` in its directory of the repository.
    fn url(&self, path: &str) -> String {
        let base = std::env::var("TREVRPC_MAVEN_URL")
            .ok()
            .filter(|url| !url.is_empty())
            .unwrap_or_else(|| MAVEN_CENTRAL.to_owned());
        format!(
            "{}/{}/{}/{path}",
            base.trim_end_matches('/'),
            self.group.replace('.', "/"),
            self.artifact
        )
    }
}

/// The JAR of `jar` at `version`, or else the newest, in the cache whose checksum matches the one
/// written beside it.
pub fn cached(jar: &Jar, version: Option<&Version>) -> Option<PathBuf> {
    cached_in(jar, version, &cache::root()?)
}

fn cached_in(jar: &Jar, version: Option<&Version>, root: &Path) -> Option<PathBuf> {
    cache::release(&jar.dir(root), version, |dir, version| {
        let path = dir.join(jar.file_name(version));
        let expected = fs::read_to_string(checksum_path(&path)).ok()?;
        let content = fs::read(&path).ok()?;
        (sha1_hex(&content) == expected.trim()).then_some(path)
    })
}

/// The path of the checksum written beside `path`.
fn checksum_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".sha1");
    PathBuf::from(name)
}

fn sha1_hex(content: &[u8]) -> String {
    digest::hex(&Sha1::digest(content))
}

/// The java that runs JARs: `JAVA_HOME`'s, as Gradle and Maven take it, or else the one `search`
/// finds.
pub fn java(search: impl Fn(&str) -> Option<PathBuf>) -> Option<PathBuf> {
    let executable = if cfg!(windows) { "java.exe" } else { "java" };
    std::env::var_os("JAVA_HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join("bin").join(executable))
        .filter(|java| java.is_file())
        .or_else(|| search("java"))
}

/// Downloads the release of `jar` at `version`, or else the newest, into the cache, and returns its
/// path.
pub fn download(jar: &Jar, version: Option<&Version>) -> Result<PathBuf, String> {
    download_into(jar, version, &cache::required()?)
}

fn download_into(jar: &Jar, version: Option<&Version>, root: &Path) -> Result<PathBuf, String> {
    let base = jar.url("");
    if !base.starts_with("https://") {
        // The checksum comes from the same server as the JAR, so it guards against corruption,
        // not against a server, or anyone between, that changes both.
        eprintln!(
            "trevrpc: warning: downloading {} over {base}, which isn't https: its checksum can't \
             tell that the JAR wasn't changed on the way",
            jar.artifact
        );
    }
    let agent = http::agent();
    let get = |url: &str, limit: u64| -> Result<Vec<u8>, String> {
        let mut response = agent
            .get(url)
            .config()
            .timeout_global(Some(DOWNLOAD_TIMEOUT))
            .build()
            .call()
            .map_err(|error| format!("{url}: {error}"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("{url}: {status}"));
        }
        response
            .body_mut()
            .with_config()
            .limit(limit)
            .read_to_vec()
            .map_err(|error| format!("{url}: {error}"))
    };

    let version = if let Some(version) = version {
        version.to_string()
    } else {
        let metadata = get(&jar.url("maven-metadata.xml"), METADATA_LIMIT)?;
        release(&String::from_utf8_lossy(&metadata)).ok_or_else(|| {
            format!(
                "{}: no release in its version metadata",
                jar.url("maven-metadata.xml")
            )
        })?
    };
    let file_name = jar.file_name(&version);
    let url = jar.url(&format!("{version}/{file_name}"));
    let content = get(&url, JAR_LIMIT)?;
    let checksum = get(&format!("{url}.sha1"), CHECKSUM_LIMIT)?;
    // The checksum alone, or followed by the file's name, as some tools write it.
    let expected = String::from_utf8_lossy(&checksum)
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let actual = sha1_hex(&content);
    if actual != expected {
        return Err(format!(
            "{url} does not match its checksum: expected {expected}, got {actual}"
        ));
    }

    let dir = jar.dir(root).join(&version);
    fs::create_dir_all(&dir).map_err(|error| format!("{}: {error}", dir.display()))?;
    let path = dir.join(&file_name);
    // Each written beside its place first, then renamed into it, so that neither is ever partly
    // written. The checksum goes first: a JAR whose checksum is missing or older is never run.
    write_atomically(&checksum_path(&path), actual.as_bytes())?;
    write_atomically(&path, &content)?;
    Ok(path)
}

fn write_atomically(path: &Path, content: &[u8]) -> Result<(), String> {
    let error = |error: std::io::Error| format!("{}: {error}", path.display());
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let mut temp = tempfile::Builder::new()
        .prefix(".trevrpc-")
        .tempfile_in(dir)
        .map_err(error)?;
    temp.write_all(content).map_err(error)?;
    temp.persist(path).map_err(|persist| error(persist.error))?;
    Ok(())
}

/// The release that Maven version metadata names, its `<release>`, or else its `<latest>`, when it
/// is a release's version.
fn release(metadata: &str) -> Option<String> {
    let element = |name: &str| {
        let open = format!("<{name}>");
        let start = metadata.find(&open)?.checked_add(open.len())?;
        let length = metadata.get(start..)?.find(&format!("</{name}>"))?;
        Some(
            metadata
                .get(start..start.checked_add(length)?)?
                .trim()
                .to_owned(),
        )
    };
    element("release")
        .or_else(|| element("latest"))
        .filter(|version| cache::version_key(version).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    const JAR: Jar = Jar {
        group: "com.example",
        artifact: "protoc-gen-x",
        classifier: "jdk21",
        otherwise: "build it",
    };

    #[test]
    fn the_release_is_read_from_the_version_metadata() {
        let metadata = |versioning: &str| {
            format!(
                "<?xml version=\"1.0\"?>\n<metadata>\n  <groupId>com.example</groupId>\n  \
                 <versioning>\n{versioning}\n  </versioning>\n</metadata>\n"
            )
        };
        assert_eq!(
            release(&metadata(
                "<latest>2.0.0</latest><release> 1.14.1 </release>"
            )),
            Some("1.14.1".to_owned())
        );
        assert_eq!(
            release(&metadata("<latest>1.2.0</latest>")),
            Some("1.2.0".to_owned())
        );
        // Not a release's version, such as one with a path in it.
        assert_eq!(release(&metadata("<release>../1.0.0</release>")), None);
        assert_eq!(
            release(&metadata("<release>1.0.0-SNAPSHOT</release>")),
            None
        );
        assert_eq!(release(&metadata("")), None);
        assert_eq!(release("<release>1.0.0"), None);
    }

    /// Writes `content` as the JAR of `version` in the cache at `root`, with `checksum`, or its own.
    fn put(root: &Path, version: &str, content: &[u8], checksum: Option<&str>) -> PathBuf {
        let dir = JAR.dir(root).join(version);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(JAR.file_name(version));
        fs::write(&path, content).unwrap();
        let checksum = checksum.map_or_else(|| sha1_hex(content), str::to_owned);
        fs::write(checksum_path(&path), checksum).unwrap();
        path
    }

    #[test]
    fn the_newest_cached_jar_that_matches_its_checksum_runs() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert_eq!(cached_in(&JAR, None, root), None);
        let old = put(root, "1.9.0", b"old", None);
        let newest = put(root, "1.10.0", b"new", None);
        fs::create_dir_all(JAR.dir(root).join(".trevrpc-partial")).unwrap();
        assert_eq!(cached_in(&JAR, None, root), Some(newest.clone()));
        // A pinned version runs its own JAR, or none.
        let version = |text: &str| Version::parse(text).unwrap();
        assert_eq!(cached_in(&JAR, Some(&version("1.9.0")), root), Some(old));
        assert_eq!(cached_in(&JAR, Some(&version("1.8.0")), root), None);
        // A newer one that changed since it was written is passed over, as is one without a
        // checksum.
        put(root, "1.11.0", b"newer", Some(&sha1_hex(b"other")));
        fs::create_dir_all(JAR.dir(root).join("1.12.0")).unwrap();
        fs::write(
            JAR.dir(root).join("1.12.0").join(JAR.file_name("1.12.0")),
            "x",
        )
        .unwrap();
        assert_eq!(cached_in(&JAR, None, root), Some(newest));
        assert_eq!(cached_in(&JAR, Some(&version("1.11.0")), root), None);
    }

    #[test]
    fn hints_name_the_coordinates() {
        assert_eq!(
            JAR.hint(Some(&Version::parse("1.14.1").unwrap())),
            "run again with --install to download the com.example:protoc-gen-x:1.14.1:jdk21 \
             JAR from Maven Central, which runs with `java -jar`, or build it"
        );
        assert_eq!(
            JAR.hint(None),
            "run again with --install to download the com.example:protoc-gen-x:<version>:jdk21 \
             JAR from Maven Central, which runs with `java -jar`, or build it"
        );
    }
}

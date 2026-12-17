//! Whether `TrevRPC`'s generators and the runtimes the generated code runs on are at one version: the
//! one `trevrpc.toml` pins, or without a pin, the same one. `trevrpc validate` reports them, and
//! fails when they aren't; `trevrpc generate` warns.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use crate::languages::LANGUAGES;
use crate::plugin::{Invocation, Locator, Runner};
use crate::runtime::Locked;
use crate::settings::Settings;
use crate::version::Version;

/// What was found of a generator or a runtime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// At a version, as `from` says: a path, or "built in".
    At { version: Version, from: String },
    /// At a version that no release is at, as written, as `from` says: a runtime locked at a
    /// prerelease or a Go pseudo-version. It is never in sync.
    Other { version: String, from: String },
    /// Found, as `from` says, at a version that can't be told, as of a generator from before
    /// `--version` that its package's metadata doesn't name either. With a pin, it isn't in sync.
    Unknown { from: String },
    /// Not found: a generator not installed, or a project that doesn't depend on the runtime.
    Missing,
}

/// A generator or a runtime of a language.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub language: &'static str,
    /// The generator, as `protoc-gen-<name>`, or the runtime, as its package manager names it.
    pub component: String,
    pub state: State,
}

impl Entry {
    fn version(&self) -> Option<&Version> {
        match &self.state {
            State::At { version, .. } => Some(version),
            _ => None,
        }
    }
}

/// The versions of the generators and runtimes of a run's languages.
#[derive(Debug, PartialEq, Eq)]
pub struct Report {
    pub pinned: Option<Version>,
    pub entries: Vec<Entry>,
}

impl Report {
    /// The versions of `TrevRPC`'s generators among `invocations`, as `locator` finds them, and of
    /// the runtimes that the projects of the languages of `settings` depend on, from `current`.
    pub fn collect(
        settings: &Settings,
        invocations: &[Invocation],
        locator: &Locator,
        current: &Path,
    ) -> Result<Self, String> {
        // Each generator once, in the order of the run.
        let mut generators: Vec<&Invocation> = Vec::new();
        for invocation in invocations.iter().filter(|invocation| invocation.trevrpc) {
            if !generators
                .iter()
                .any(|known| known.name == invocation.name && known.out == invocation.out)
            {
                generators.push(invocation);
            }
        }
        // Found at once: most run to print their version.
        let states: Vec<Result<State, String>> = std::thread::scope(|scope| {
            let handles: Vec<_> = generators
                .iter()
                .map(|invocation| scope.spawn(|| generator_state(invocation, locator)))
                .collect();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err("finding a generator's version panicked".to_owned())
                    })
                })
                .collect()
        });
        let mut entries = Vec::new();
        for language in &LANGUAGES {
            for (invocation, state) in generators.iter().zip(&states) {
                if invocation.language == Some(language.name) {
                    entries.push(Entry {
                        language: language.name,
                        component: format!("protoc-gen-{}", invocation.name),
                        state: state.clone()?,
                    });
                }
            }
            let Some(out) = settings
                .languages
                .get(language.name)
                .and_then(|settings| settings.out.as_ref())
            else {
                continue;
            };
            let component = language.runtime.name();
            let found = language.runtime.find(out, current);
            if found.is_empty() {
                entries.push(Entry {
                    language: language.name,
                    component: component.clone(),
                    state: State::Missing,
                });
            }
            for found in found {
                let from = found.file.display().to_string();
                let state = match found.version {
                    Locked::Release(version) => State::At { version, from },
                    Locked::Other(version) => State::Other { version, from },
                };
                // The Erlang family's languages share their runtime: one project's is one entry.
                if !entries
                    .iter()
                    .any(|entry| entry.component == component && entry.state == state)
                {
                    entries.push(Entry {
                        language: language.name,
                        component: component.clone(),
                        state,
                    });
                }
            }
        }
        Ok(Self {
            pinned: settings.version.clone(),
            entries,
        })
    }

    /// The version every generator and runtime should be at: the pinned one, or else the one most
    /// of them are at, the newest of those when they are as many.
    pub fn expected(&self) -> Option<Version> {
        if let Some(pinned) = &self.pinned {
            return Some(pinned.clone());
        }
        let mut counts: BTreeMap<Vec<u64>, (usize, &Version)> = BTreeMap::new();
        for version in self.entries.iter().filter_map(Entry::version) {
            let count = &mut counts.entry(version.key()).or_insert((0, version)).0;
            *count = count.saturating_add(1);
        }
        // In ascending order of the versions, so the last of the most common is the newest.
        counts
            .values()
            .max_by_key(|(count, version)| (*count, version.key()))
            .map(|(_, version)| (*version).clone())
    }

    /// The entries out of sync: those at another version than [`Self::expected`], those at a
    /// version no release is at, and, with a pin, those whose version can't be told.
    pub fn out_of_sync(&self) -> Vec<&Entry> {
        let expected = self.expected();
        self.entries
            .iter()
            .filter(|entry| match &entry.state {
                State::At { version, .. } => expected.as_ref().is_some_and(|e| version != e),
                State::Other { .. } => true,
                State::Unknown { .. } => self.pinned.is_some(),
                State::Missing => false,
            })
            .collect()
    }

    /// What `expected` is, for messages.
    fn expectation(&self, expected: &Version) -> String {
        if self.pinned.is_some() {
            format!("TrevRPC {expected} is pinned")
        } else {
            format!("most are at {expected}")
        }
    }

    /// The warnings of `trevrpc generate`: one for each entry out of sync.
    pub fn warnings(&self) -> Vec<String> {
        let expected = self.expected();
        let but = |expected: &Option<Version>| {
            expected
                .as_ref()
                .map(|expected| format!(", but {}", self.expectation(expected)))
                .unwrap_or_default()
        };
        self.out_of_sync()
            .into_iter()
            .filter_map(|entry| {
                let component = &entry.component;
                match &entry.state {
                    State::At { version, from } => Some(format!(
                        "{component} ({from}) is {version}{}; run `trevrpc validate` for every \
                         version",
                        but(&expected)
                    )),
                    State::Other { version, from } => Some(format!(
                        "{component} ({from}) is {version}, which no release is at{}; run \
                         `trevrpc validate` for every version",
                        but(&expected)
                    )),
                    State::Unknown { from } => Some(format!(
                        "can't tell the version of {component} ({from}){}: run again with \
                         --install to install it at that version",
                        but(&expected)
                    )),
                    State::Missing => None,
                }
            })
            .collect()
    }

    /// The report of `trevrpc validate`: a line for each generator and runtime.
    pub fn render(&self) -> String {
        let mut text = String::new();
        let expected = self.expected();
        let _ = match (&self.pinned, &expected) {
            (Some(pinned), _) => writeln!(text, "TrevRPC {pinned}, as pinned"),
            (None, Some(expected)) => writeln!(
                text,
                "TrevRPC {expected}, as most are at (pin a version with `version` in trevrpc.toml)"
            ),
            (None, None) => writeln!(text, "TrevRPC: no versions found"),
        };
        let width =
            |column: fn(&Entry) -> usize| self.entries.iter().map(column).max().unwrap_or_default();
        let language_width = width(|entry| entry.language.len());
        let component_width = width(|entry| entry.component.len());
        for entry in &self.entries {
            let (version, from, verdict) = match &entry.state {
                State::At { version, from } => {
                    let verdict = match &expected {
                        Some(expected) if version != expected => format!("expected {expected}"),
                        _ => "ok".to_owned(),
                    };
                    (version.to_string(), from.as_str(), verdict)
                }
                State::Other { version, from } => {
                    let verdict = expected.as_ref().map_or_else(
                        || "not a release".to_owned(),
                        |expected| format!("expected {expected}"),
                    );
                    (version.clone(), from.as_str(), verdict)
                }
                State::Unknown { from } => {
                    let verdict = self.pinned.as_ref().map_or_else(
                        || "unknown".to_owned(),
                        |pinned| format!("unknown, expected {pinned}"),
                    );
                    ("?".to_owned(), from.as_str(), verdict)
                }
                State::Missing => ("-".to_owned(), "", "not found".to_owned()),
            };
            let from = if from.is_empty() {
                String::new()
            } else {
                format!("  {from}")
            };
            let _ = writeln!(
                text,
                "  {:language_width$}  {:component_width$}  {version:8}  {verdict}{from}",
                entry.language, entry.component,
            );
        }
        text
    }
}

/// What is found of `TrevRPC`'s generator `invocation` runs.
fn generator_state(invocation: &Invocation, locator: &Locator) -> Result<State, String> {
    if let Runner::Builtin(_) = invocation.runner {
        return Ok(State::At {
            version: Version::builtin(),
            from: "built in".to_owned(),
        });
    }
    let version = invocation.version.as_ref();
    let Some(executable) = locator.generator(
        &invocation.name,
        &invocation.out,
        invocation.install,
        version,
    )?
    else {
        return Ok(State::Missing);
    };
    let from = executable.describe();
    Ok(
        match locator.version_of(&invocation.name, &executable, invocation.install) {
            Some(version) => State::At { version, from },
            None => State::Unknown { from },
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(language: &'static str, component: &str, version: &str) -> Entry {
        Entry {
            language,
            component: component.to_owned(),
            state: State::At {
                version: Version::parse(version).unwrap(),
                from: format!("/{component}"),
            },
        }
    }

    fn report(pinned: Option<&str>, entries: Vec<Entry>) -> Report {
        Report {
            pinned: pinned.map(|version| Version::parse(version).unwrap()),
            entries,
        }
    }

    fn components<'a>(entries: &[&'a Entry]) -> Vec<&'a str> {
        entries
            .iter()
            .map(|entry| entry.component.as_str())
            .collect()
    }

    #[test]
    fn with_a_pin_everything_else_is_out_of_sync() {
        let report = report(
            Some("1.14.1"),
            vec![
                at("go", "protoc-gen-trevrpc-go", "1.14.1"),
                at("go", "go-runtime", "1.14.0"),
                at("rust", "protoc-gen-trevrpc-rust", "1.14.0"),
                Entry {
                    language: "erlang",
                    component: "protoc-gen-trevrpc-erlang".to_owned(),
                    state: State::Unknown {
                        from: "/escript".to_owned(),
                    },
                },
                Entry {
                    language: "erlang",
                    component: "trevrpc".to_owned(),
                    state: State::Missing,
                },
            ],
        );
        assert_eq!(
            components(&report.out_of_sync()),
            [
                "go-runtime",
                "protoc-gen-trevrpc-rust",
                "protoc-gen-trevrpc-erlang"
            ]
        );
        assert_eq!(
            report.warnings(),
            [
                "go-runtime (/go-runtime) is 1.14.0, but TrevRPC 1.14.1 is pinned; run `trevrpc \
                 validate` for every version",
                "protoc-gen-trevrpc-rust (/protoc-gen-trevrpc-rust) is 1.14.0, but TrevRPC 1.14.1 \
                 is pinned; run `trevrpc validate` for every version",
                "can't tell the version of protoc-gen-trevrpc-erlang (/escript), but TrevRPC \
                 1.14.1 is pinned: run again with --install to install it at that version",
            ]
        );
        assert_eq!(
            report.render(),
            "TrevRPC 1.14.1, as pinned\n  \
             go      protoc-gen-trevrpc-go      1.14.1    ok  /protoc-gen-trevrpc-go\n  \
             go      go-runtime                 1.14.0    expected 1.14.1  /go-runtime\n  \
             rust    protoc-gen-trevrpc-rust    1.14.0    expected 1.14.1  /protoc-gen-trevrpc-rust\n  \
             erlang  protoc-gen-trevrpc-erlang  ?         unknown, expected 1.14.1  /escript\n  \
             erlang  trevrpc                    -         not found\n"
        );
    }

    #[test]
    fn without_a_pin_the_most_common_version_is_expected() {
        let report = report(
            None,
            vec![
                at("go", "a", "1.14.1"),
                at("go", "b", "1.14.0"),
                at("js", "c", "1.14.0"),
            ],
        );
        assert_eq!(report.expected(), Version::parse("1.14.0").ok());
        assert_eq!(components(&report.out_of_sync()), ["a"]);
        // As many of each: the newest.
        let report = self::report(None, vec![at("go", "a", "1.9.0"), at("go", "b", "1.10.0")]);
        assert_eq!(report.expected(), Version::parse("1.10.0").ok());
        assert_eq!(
            report.warnings(),
            ["a (/a) is 1.9.0, but most are at 1.10.0; run `trevrpc validate` for every version"]
        );
        // Nothing found, nothing expected.
        assert_eq!(self::report(None, Vec::new()).expected(), None);
    }

    /// A version no release is at, such as a prerelease, is out of sync, with a pin or without.
    #[test]
    fn versions_that_arent_releases_are_out_of_sync() {
        let prerelease = Entry {
            language: "kotlin",
            component: "zip.trev.trevrpc:core".to_owned(),
            state: State::Other {
                version: "1.15.0-rc.1".to_owned(),
                from: "/build.gradle.kts".to_owned(),
            },
        };
        let report = report(
            None,
            vec![
                at("kotlin", "protoc-gen-trevrpc-kotlin", "1.14.1"),
                prerelease.clone(),
            ],
        );
        assert_eq!(components(&report.out_of_sync()), ["zip.trev.trevrpc:core"]);
        assert_eq!(
            report.warnings(),
            [
                "zip.trev.trevrpc:core (/build.gradle.kts) is 1.15.0-rc.1, which no release is \
                 at, but most are at 1.14.1; run `trevrpc validate` for every version"
            ]
        );
        assert!(
            report
                .render()
                .contains("1.15.0-rc.1  expected 1.14.1  /build.gradle.kts\n"),
            "{}",
            report.render()
        );
        // Alone, it has nothing to be compared with, but still isn't a release.
        let report = self::report(None, vec![prerelease]);
        assert_eq!(report.out_of_sync().len(), 1);
        assert!(
            report
                .render()
                .contains("1.15.0-rc.1  not a release  /build.gradle.kts\n")
        );
    }

    #[test]
    fn unknown_versions_are_out_of_sync_only_with_a_pin() {
        let unknown = Entry {
            language: "elixir",
            component: "protoc-gen-trevrpc-elixir".to_owned(),
            state: State::Unknown {
                from: "/x".to_owned(),
            },
        };
        let unpinned = report(None, vec![unknown.clone()]);
        assert_eq!(unpinned.out_of_sync().len(), 0);
        assert_eq!(unpinned.warnings(), Vec::<String>::new());
        let pinned = report(Some("1.0.0"), vec![unknown]);
        assert_eq!(pinned.out_of_sync().len(), 1);
        assert_eq!(pinned.warnings().len(), 1);
    }
}

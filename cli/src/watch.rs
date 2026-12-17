//! `trevrpc watch`: `trevrpc generate`, again each time the protos, `trevrpc.toml` or
//! `trevrpc.lock` change.
//!
//! The watches are the operating system's (inotify, `FSEvents`, kqueue or
//! `ReadDirectoryChangesW`), on directories rather than files, so that a file an editor saves by
//! replacing it stays watched: each input directory and include, with everything in it, and the
//! directory of each input file, each file the compiler read, `trevrpc.toml` and `trevrpc.lock`.
//! The imports of a deps' module or repository are not watched: trevrpc.lock pins them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use notify::event::{CreateKind, ModifyKind};
use notify::{Config, Event, EventKind, EventKindMask, RecommendedWatcher, RecursiveMode, Watcher};

use crate::compile::{Schema, Trace, find_protos};
use crate::deps;
use crate::generate::Plan;
use crate::install;
use crate::settings::Settings;

/// How long the changes must pause before a run starts, so that the changes of a save or a
/// checkout, which come as several events, start one run.
const QUIET: Duration = Duration::from_millis(100);

/// What changed since the last run, in increasing order of what it takes to follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    None,
    /// A proto, or a directory that may hold protos: compile and generate again.
    Protos,
    /// `trevrpc.toml` or `trevrpc.lock`, or the watcher lost events: load the settings again too.
    Settings,
}

/// Generates as `trevrpc generate` does with the settings `load` gives, then again on every
/// change, until killed. `config` is the run's `trevrpc.toml`, whose changes, and those of its
/// `trevrpc.lock`, load the settings again; `mode` says whether to install the generators that
/// aren't found. A run's errors are printed, and the next change runs again.
pub fn watch(
    load: &dyn Fn() -> Result<Settings, String>,
    config: Option<&Path>,
    mode: install::Mode,
) -> Result<(), String> {
    let mut interest = Interest::new(config);
    let (sender, receiver) = mpsc::channel();
    let mut watches = Watches {
        os: RecommendedWatcher::new(
            sender,
            // Not the accesses: the compiler opening the protos would start another run.
            Config::default().with_event_kinds(
                EventKindMask::CREATE
                    | EventKindMask::REMOVE
                    | EventKindMask::MODIFY_DATA
                    | EventKindMask::MODIFY_NAME,
            ),
        )
        .map_err(|error| format!("failed to watch for changes: {error}"))?,
        paths: BTreeMap::new(),
    };

    let mut plan: Option<Plan> = None;
    // Whether `plan` is loaded and its generators installed.
    let mut ready = false;
    let mut read = BTreeSet::new();
    loop {
        if !ready {
            plan = load()
                .and_then(Plan::new)
                .inspect_err(|error| eprintln!("trevrpc: {error}"))
                .ok();
            if let Some(plan) = &plan {
                // Before it runs, so that a change made while it does starts another run.
                watches.update(wanted(Some(plan), &read, &interest));
                match plan.prepare(mode) {
                    Ok(()) => ready = true,
                    Err(error) => eprintln!("trevrpc: {error}"),
                }
            }
        }
        if ready && let Some(plan) = &plan {
            let started = Instant::now();
            match compile_watched(plan, &mut watches, &interest, &mut read)
                .and_then(|schema| plan.generate(&schema))
            {
                Ok(written) => eprintln!(
                    "trevrpc: generated in {} ms, {}",
                    started.elapsed().as_millis(),
                    match written {
                        0 => "no files changed".to_owned(),
                        1 => "1 file changed".to_owned(),
                        count => format!("{count} files changed"),
                    }
                ),
                Err(error) => eprintln!("trevrpc: {error}"),
            }
            interest.protos = reported(&read);
        }
        watches.update(wanted(plan.as_ref(), &read, &interest));
        eprintln!("trevrpc: watching for changes");
        if wait(&receiver, &mut watches, &interest)? == Change::Settings {
            ready = false;
        }
    }
}

/// Compiles the protos of `plan` as [`Plan::compile`] does, with the directories of the files it
/// read, which it adds to `read`, watched before it returns, so that a change made while the
/// generators run starts another run. A file read for the first time, such as a new import, in a
/// directory that wasn't watched yet, could change between the read and the watch unseen, so the
/// protos are compiled again for as long as a compilation adds watches. Only the last
/// compilation's diagnostics are printed.
fn compile_watched(
    plan: &Plan,
    watches: &mut Watches,
    interest: &Interest,
    read: &mut BTreeSet<PathBuf>,
) -> Result<Schema, String> {
    loop {
        let mut trace = Trace::default();
        let compiled = plan.compile(&mut trace);
        let added = watches.update(wanted(Some(plan), &trace.read, interest));
        if !added {
            trace.print();
            *read = trace.read;
            return compiled;
        }
    }
}

/// The files whose changes start a run, as the watcher may report them (see [`reported`]).
#[derive(Debug, Default)]
struct Interest {
    /// `trevrpc.toml` and `trevrpc.lock`.
    settings_files: BTreeSet<PathBuf>,
    /// The protos that the last run read.
    protos: BTreeSet<PathBuf>,
}

impl Interest {
    fn new(config: Option<&Path>) -> Self {
        let settings_files: Vec<PathBuf> = config
            .into_iter()
            .flat_map(|config| [config.to_path_buf(), config.with_file_name(deps::LOCK_FILE)])
            .collect();
        Self {
            settings_files: reported(&settings_files),
            protos: BTreeSet::new(),
        }
    }

    /// What an event of `kind` at `path` changed: a proto, or a file of the settings, anywhere it
    /// is watched, or a directory of protos that the last run read, removed or moved away. A
    /// directory made or moved here is [`new_dir`].
    fn change(&self, kind: EventKind, path: &Path) -> Change {
        let gone = matches!(
            kind,
            EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        );
        if matches!(kind, EventKind::Access(_)) {
            Change::None
        } else if self.settings_files.contains(path) {
            Change::Settings
        } else if path
            .extension()
            .is_some_and(|extension| extension == "proto")
            || (gone && self.holds_protos(path))
        {
            Change::Protos
        } else {
            Change::None
        }
    }

    /// Whether `dir` held protos of the last run.
    fn holds_protos(&self, dir: &Path) -> bool {
        // In path order, which compares components, the paths under `dir` follow it.
        self.protos
            .range(dir.to_path_buf()..)
            .next()
            .is_some_and(|proto| proto.starts_with(dir))
    }
}

/// Whether an event of `kind` at `path` made a directory or moved one here. Its protos may have
/// been written before the watcher watched it, and the watcher reports none that were, so it
/// changes the protos if it holds one when the changes pause; a generator's output directory
/// doesn't.
fn new_dir(kind: EventKind, path: &Path) -> bool {
    match kind {
        EventKind::Create(CreateKind::Folder) => true,
        EventKind::Create(CreateKind::Any | CreateKind::Other)
        | EventKind::Modify(ModifyKind::Name(_)) => path.is_dir(),
        _ => false,
    }
}

/// Whether `dir`, or a directory in it, holds a proto.
fn has_protos(dir: &Path) -> bool {
    find_protos(dir).is_ok_and(|protos| !protos.is_empty())
}

/// `paths` as the watcher may report them: absolute, and, as `FSEvents` reports them, without
/// symbolic links, of which the directory is resolved, as the file may not exist.
fn reported<'a>(paths: impl IntoIterator<Item = &'a PathBuf>) -> BTreeSet<PathBuf> {
    let mut reported = BTreeSet::new();
    for path in paths {
        let absolute = absolute(path);
        if let Some(resolved) = absolute
            .parent()
            .and_then(|dir| dir.canonicalize().ok())
            .zip(absolute.file_name())
            .map(|(dir, name)| dir.join(name))
        {
            reported.insert(resolved);
        }
        reported.insert(absolute);
    }
    reported
}

/// The paths to watch for `plan` (see [`paths_to_watch`]).
fn wanted(
    plan: Option<&Plan>,
    read: &BTreeSet<PathBuf>,
    interest: &Interest,
) -> BTreeMap<PathBuf, RecursiveMode> {
    paths_to_watch(
        plan.map(|plan| &plan.settings),
        plan.map_or(&[], Plan::dep_roots),
        read,
        interest,
    )
}

/// The paths to watch, absolute: the input directories and the includes of `settings`, with
/// everything in them, and the directories of the input files, of the files in `read` but those in
/// `dep_roots`, which `trevrpc.lock` pins, and of the settings files, alone. A directory that a
/// watch of everything in a directory above it covers is left out.
fn paths_to_watch(
    settings: Option<&Settings>,
    dep_roots: &[PathBuf],
    read: &BTreeSet<PathBuf>,
    interest: &Interest,
) -> BTreeMap<PathBuf, RecursiveMode> {
    let mut trees = BTreeSet::new();
    let mut files = Vec::new();
    if let Some(settings) = settings {
        for input in &settings.inputs {
            if input.is_dir() {
                trees.insert(absolute(input));
            } else {
                files.push(absolute(input));
            }
        }
        trees.extend(settings.includes.iter().map(|include| absolute(include)));
    }
    // The compiler reads a file as its import root joined with its name.
    files.extend(
        read.iter()
            .filter(|path| !dep_roots.iter().any(|root| path.starts_with(root)))
            .map(|path| absolute(path)),
    );
    files.extend(interest.settings_files.iter().cloned());

    // In path order, a tree comes before the trees under it.
    let mut paths = BTreeMap::new();
    for tree in trees {
        if !covered(&paths, &tree) {
            paths.insert(tree, RecursiveMode::Recursive);
        }
    }
    for dir in files.iter().filter_map(|file| file.parent()) {
        if !covered(&paths, dir) {
            paths.insert(dir.to_path_buf(), RecursiveMode::NonRecursive);
        }
    }
    paths
}

/// Whether a watch of `paths` of everything in a directory sees the changes in `dir`.
fn covered(paths: &BTreeMap<PathBuf, RecursiveMode>, dir: &Path) -> bool {
    paths
        .iter()
        .any(|(path, mode)| *mode == RecursiveMode::Recursive && dir.starts_with(path))
}

/// `path`, absolute, or as it is when the current directory can't be read.
fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

/// The paths the watcher watches.
struct Watches {
    os: RecommendedWatcher,
    paths: BTreeMap<PathBuf, RecursiveMode>,
}

impl Watches {
    /// Watches `wanted`, and stops watching the paths it lacks, returning whether it watches a path
    /// it didn't. A path that doesn't exist isn't watched: the next run, after a change around it,
    /// tries it again.
    fn update(&mut self, wanted: BTreeMap<PathBuf, RecursiveMode>) -> bool {
        let stale: Vec<PathBuf> = self
            .paths
            .iter()
            .filter(|(path, mode)| wanted.get(*path) != Some(*mode))
            .map(|(path, _)| path.clone())
            .collect();
        for path in stale {
            // It fails for a directory that was removed, whose watch went with it.
            let _ = self.os.unwatch(&path);
            self.paths.remove(&path);
        }
        let mut added = false;
        for (path, mode) in wanted {
            if self.paths.contains_key(&path) || !path.is_dir() {
                continue;
            }
            match self.os.watch(&path, mode) {
                Ok(()) => {
                    self.paths.insert(path, mode);
                    added = true;
                }
                Err(error) if matches!(error.kind, notify::ErrorKind::PathNotFound) => {}
                Err(error) => eprintln!(
                    "trevrpc: warning: failed to watch {}: {error}",
                    path.display()
                ),
            }
        }
        added
    }

    /// What `event` changed, with the directories it made or moved here added to `dirs` (see
    /// [`new_dir`]). A watched directory that it removes or renames is unwatched, as inotify's
    /// watch of a directory moved away would follow it, so that the next update watches the
    /// directory there again, if there is one.
    fn classify(&mut self, event: &Event, interest: &Interest, dirs: &mut Vec<PathBuf>) -> Change {
        if event.need_rescan() {
            return Change::Settings;
        }
        let gone = matches!(
            event.kind,
            EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        );
        let mut change = Change::None;
        for path in &event.paths {
            if gone && self.paths.remove(path).is_some() {
                // It fails for a directory that was removed, whose watch went with it.
                let _ = self.os.unwatch(path);
                change = Change::Protos.max(change);
            }
            change = change.max(interest.change(event.kind, path));
            if new_dir(event.kind, path) {
                dirs.push(path.clone());
            }
        }
        change
    }
}

/// Waits for a change, then for the changes to pause for [`QUIET`], and returns what they changed.
fn wait(
    receiver: &Receiver<notify::Result<Event>>,
    watches: &mut Watches,
    interest: &Interest,
) -> Result<Change, String> {
    let stopped = || "the file watcher stopped".to_owned();
    let mut change = Change::None;
    let mut dirs: Vec<PathBuf> = Vec::new();
    let mut deadline: Option<Instant> = None;
    loop {
        let message = match deadline {
            None => receiver.recv().map_err(|_| stopped())?,
            Some(at) => match receiver.recv_timeout(at.saturating_duration_since(Instant::now())) {
                Ok(message) => message,
                Err(RecvTimeoutError::Timeout) => {
                    if change == Change::None && dirs.iter().any(|dir| has_protos(dir)) {
                        change = Change::Protos;
                    }
                    if change > Change::None {
                        return Ok(change);
                    }
                    // Only directories without protos, such as a generator's.
                    dirs.clear();
                    deadline = None;
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => return Err(stopped()),
            },
        };
        let dirs_before = dirs.len();
        let this = match message {
            Ok(event) => watches.classify(&event, interest, &mut dirs),
            Err(error) => {
                // Such as inotify's queue overflowing: events may be lost, so all is looked at
                // again.
                eprintln!("trevrpc: warning: watching for changes: {error}");
                Change::Settings
            }
        };
        if this > Change::None || dirs.len() > dirs_before {
            change = change.max(this);
            // Only the changes that matter extend the wait, not those of other files.
            deadline = Instant::now().checked_add(QUIET);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use notify::event::{AccessKind, CreateKind, DataChange, RemoveKind, RenameMode};

    use super::*;

    /// Watches with a watcher whose events go nowhere.
    fn watches() -> Watches {
        let (sender, _) = mpsc::channel();
        Watches {
            os: RecommendedWatcher::new(sender, Config::default()).unwrap(),
            paths: BTreeMap::new(),
        }
    }

    #[test]
    fn updates_say_whether_they_watch_a_new_directory() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().canonicalize().unwrap().join("proto");
        fs::create_dir(&dir).unwrap();
        let mut watches = watches();
        let wanted = || BTreeMap::from([(dir.clone(), RecursiveMode::Recursive)]);
        assert!(watches.update(wanted()));
        assert!(!watches.update(wanted()));

        // Removed, it is unwatched, and watched again where it is made anew.
        let removed = Event::new(EventKind::Remove(RemoveKind::Folder)).add_path(dir.clone());
        let mut dirs = Vec::new();
        assert_eq!(
            watches.classify(&removed, &Interest::default(), &mut dirs),
            Change::Protos
        );
        assert!(watches.paths.is_empty());
        assert!(watches.update(wanted()));
        // A directory that doesn't exist isn't watched.
        let missing = BTreeMap::from([(dir.join("missing"), RecursiveMode::NonRecursive)]);
        assert!(!watches.update(missing));
        assert!(watches.paths.is_empty());
    }

    #[test]
    fn compiling_watches_the_directories_of_what_it_read_before_it_returns() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir_all(root.join("app")).unwrap();
        fs::create_dir_all(root.join("lib")).unwrap();
        fs::write(
            root.join("lib/lib.proto"),
            "syntax = \"proto3\";\npackage lib;\nmessage Lib {}\n",
        )
        .unwrap();
        fs::write(
            root.join("app/app.proto"),
            "syntax = \"proto3\";\nimport \"lib/lib.proto\";\nmessage App { lib.Lib lib = 1; }\n",
        )
        .unwrap();
        let plan = Plan::new(Settings {
            inputs: vec![root.join("app/app.proto")],
            includes: vec![root.clone()],
            descriptor_set_out: Some(root.join("out.pb")),
            ..Settings::default()
        })
        .unwrap();
        let interest = Interest::default();
        let mut watches = watches();

        let mut read = BTreeSet::new();
        let schema = compile_watched(&plan, &mut watches, &interest, &mut read).unwrap();
        assert!(schema.files.type_file(".lib.Lib").is_some());
        assert_eq!(
            read,
            BTreeSet::from([root.join("app/app.proto"), root.join("lib/lib.proto")])
        );
        assert_eq!(
            watches.paths,
            BTreeMap::from([(root, RecursiveMode::Recursive)])
        );
        // The loop ends: a second compilation adds no watch.
        assert!(!watches.update(wanted(Some(&plan), &read, &interest)));
    }

    #[test]
    fn trees_cover_the_directories_under_them_and_deps_are_not_watched() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let proto = root.join("proto");
        let vendor = root.join("vendor");
        fs::create_dir_all(proto.join("nested")).unwrap();
        fs::create_dir_all(vendor.join("google")).unwrap();
        let settings = Settings {
            inputs: vec![proto.clone(), root.join("app.proto")],
            includes: vec![vendor.clone(), vendor.join("google")],
            ..Settings::default()
        };
        let deps = root.join("cache/buf.build/acme/types/1234");
        let read = BTreeSet::from([
            proto.join("nested/a.proto"),
            vendor.join("google/b.proto"),
            root.join("other/c.proto"),
            deps.join("acme/types.proto"),
        ]);
        let interest = Interest::new(Some(&root.join("trevrpc.toml")));
        assert_eq!(
            paths_to_watch(Some(&settings), &[deps], &read, &interest),
            BTreeMap::from([
                (root.clone(), RecursiveMode::NonRecursive),
                (root.join("other"), RecursiveMode::NonRecursive),
                (proto, RecursiveMode::Recursive),
                (vendor, RecursiveMode::Recursive),
            ])
        );
        assert_eq!(
            paths_to_watch(None, &[], &BTreeSet::new(), &interest),
            BTreeMap::from([(root, RecursiveMode::NonRecursive)])
        );
    }

    #[test]
    fn protos_settings_and_directories_of_protos_change_but_other_files_do_not() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        fs::create_dir(root.join("moved")).unwrap();
        let mut interest = Interest::new(Some(&root.join("trevrpc.toml")));
        interest.protos = reported(&[root.join("v2/a.proto")]);
        let change = |kind, name: &str| interest.change(kind, &root.join(name));
        let modified = EventKind::Modify(ModifyKind::Data(DataChange::Any));
        let renamed = |mode| EventKind::Modify(ModifyKind::Name(mode));

        assert_eq!(change(modified, "b.proto"), Change::Protos);
        assert_eq!(change(modified, "trevrpc.toml"), Change::Settings);
        assert_eq!(
            change(EventKind::Create(CreateKind::File), "trevrpc.lock"),
            Change::Settings
        );
        assert_eq!(change(modified, "gen.go"), Change::None);
        assert_eq!(
            change(EventKind::Access(AccessKind::Any), "b.proto"),
            Change::None
        );
        // As a generator writes a file to rename over another.
        assert_eq!(
            change(renamed(RenameMode::From), ".trevrpc-1234"),
            Change::None
        );
        // A directory of protos removed or moved away.
        assert_eq!(
            change(EventKind::Remove(RemoveKind::Folder), "v2"),
            Change::Protos
        );
        assert_eq!(change(renamed(RenameMode::From), "v2"), Change::Protos);
        assert_eq!(change(renamed(RenameMode::From), "v"), Change::None);
    }

    #[test]
    fn new_directories_change_the_protos_when_they_hold_one() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::create_dir_all(root.join("gen/pkg")).unwrap();
        fs::write(root.join("gen/pkg/a.rs"), "").unwrap();
        fs::create_dir_all(root.join("v2/nested")).unwrap();
        fs::write(root.join("v2/nested/a.proto"), "").unwrap();
        let made = EventKind::Create(CreateKind::Folder);
        assert!(new_dir(made, &root.join("gen")));
        assert!(new_dir(
            EventKind::Modify(ModifyKind::Name(RenameMode::To)),
            &root.join("v2")
        ));
        assert!(!new_dir(
            EventKind::Modify(ModifyKind::Name(RenameMode::From)),
            &root.join("gone")
        ));
        assert!(!has_protos(&root.join("gen")));
        assert!(has_protos(&root.join("v2")));
        assert!(!has_protos(&root.join("gone")));
    }
}

//! swift-protobuf's `ProtoFileToModuleMappings`: the Swift module of each proto file, from a
//! `ProtoPathModuleMappings` file, and the errors of loading one.

use std::collections::HashMap;

use super::names::{SWIFT_PROTOBUF_MODULE, swift_debug_string};
use super::textformat::{self, Entry};

/// The proto files that ship in `SwiftProtobuf` (`SwiftProtobufInfo.bundledProtoFiles`).
const BUNDLED_PROTO_FILES: &[&str] = &[
    "google/protobuf/any.proto",
    "google/protobuf/api.proto",
    "google/protobuf/descriptor.proto",
    "google/protobuf/duration.proto",
    "google/protobuf/empty.proto",
    "google/protobuf/field_mask.proto",
    "google/protobuf/source_context.proto",
    "google/protobuf/struct.proto",
    "google/protobuf/timestamp.proto",
    "google/protobuf/type.proto",
    "google/protobuf/wrappers.proto",
];

/// The module of each proto file.
pub struct Mappings {
    /// By proto file name; the bundled files are in `SwiftProtobuf`.
    modules: HashMap<String, String>,
    /// Whether the mappings file mapped any file not bundled.
    has_mappings: bool,
}

impl Default for Mappings {
    fn default() -> Self {
        Self::from_entries(&[]).unwrap_or_else(|_| Self {
            modules: HashMap::new(),
            has_mappings: false,
        })
    }
}

impl Mappings {
    /// `ProtoFileToModuleMappings(path:)`: loads the mappings file at `path`, whose content `read`
    /// returns, or `None` when it can't be opened. The error is the plugin's description of it.
    pub fn load(path: &str, read: &dyn Fn(&str) -> Option<Vec<u8>>) -> Result<Self, String> {
        let fail_to_open = || format!("failToOpen(path: {})", swift_debug_string(path));
        let bytes = read(path).ok_or_else(fail_to_open)?;
        // Foundation drops a byte order mark when it reads UTF-8.
        let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
        let text = std::str::from_utf8(bytes).map_err(|_| fail_to_open())?;
        let entries = textformat::decode_module_mappings(text)
            .map_err(|error| error.describe().to_owned())?;
        Self::from_entries(&entries)
    }

    /// `ProtoFileToModuleMappings(moduleMappingsProto:)`.
    fn from_entries(entries: &[Entry]) -> Result<Self, String> {
        let mut modules: HashMap<String, String> = BUNDLED_PROTO_FILES
            .iter()
            .map(|file| ((*file).to_owned(), SWIFT_PROTOBUF_MODULE.to_owned()))
            .collect();
        let initial = modules.len();
        for (index, entry) in entries.iter().enumerate() {
            if entry.module_name.is_empty() {
                return Err(format!("entryMissingModuleName(mappingIndex: {index})"));
            }
            if entry.proto_file_path.is_empty() {
                return Err(format!("entryHasNoProtoPaths(mappingIndex: {index})"));
            }
            for path in &entry.proto_file_path {
                match modules.get(path) {
                    Some(existing) if *existing != entry.module_name => {
                        return Err(format!(
                            "duplicateProtoPathMapping(path: {}, firstModule: {}, secondModule: \
                             {})",
                            swift_debug_string(path),
                            swift_debug_string(existing),
                            swift_debug_string(&entry.module_name)
                        ));
                    }
                    // A repeat.
                    Some(_) => {}
                    None => {
                        modules.insert(path.clone(), entry.module_name.clone());
                    }
                }
            }
        }
        let has_mappings = modules.len() != initial;
        Ok(Self {
            modules,
            has_mappings,
        })
    }

    /// `moduleName(forFile:)`.
    pub fn module(&self, file: &str) -> Option<&str> {
        self.modules.get(file).map(String::as_str)
    }

    /// `neededModules(forFile:)`: the modules of the files that `dependencies`, the imports of
    /// `file`, expose, through `import public` too, less the file's own module and `SwiftProtobuf`,
    /// sorted; empty without mappings. `public_closure` gives the files an import exposes.
    pub fn needed_modules(
        &self,
        file: &str,
        dependencies: &[String],
        public_closure: impl Fn(&str) -> Vec<String>,
    ) -> Vec<String> {
        if !self.has_mappings {
            return Vec::new();
        }
        let mut modules: Vec<String> = dependencies
            .iter()
            .flat_map(|dependency| public_closure(dependency))
            .filter_map(|exposed| self.module(&exposed).map(str::to_owned))
            .filter(|module| Some(module.as_str()) != self.module(file))
            .filter(|module| module != SWIFT_PROTOBUF_MODULE)
            .collect();
        modules.sort();
        modules.dedup();
        modules
    }
}

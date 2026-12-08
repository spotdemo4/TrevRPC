//! What `google.golang.org/protobuf/compiler/protogen` makes of a `CodeGeneratorRequest` before a
//! plugin generates anything: its parameters, the files to generate and those they import, and the
//! Go import path, package name and output file prefix of each, with protogen's errors, so that the
//! output lands where protoc-gen-go's does.

use std::collections::{BTreeMap, HashMap, HashSet};

use prost_types::FileDescriptorProto;
use prost_types::compiler::CodeGeneratorRequest;

use super::names::{clean_package_name, go_camel_case, go_sanitized, path_base, path_join, quoted};

/// The URL protogen's import path errors point to.
const GO_PACKAGE_DOC_URL: &str = "https://protobuf.dev/reference/go/go-generated#package";

/// Where protogen puts generated files.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PathType {
    /// Under the Go import path, the default.
    Import,
    /// Beside the `.proto` file.
    SourceRelative,
}

/// A Go identifier, its name and the import path of its package.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GoIdent {
    pub name: String,
    pub import_path: String,
}

/// A file of the request, as protogen sees it.
pub struct File<'a> {
    /// The position of the file in the request's `proto_file`.
    pub index: usize,
    pub proto: &'a FileDescriptorProto,
    pub import_path: String,
    pub package_name: String,
    /// The path, without an extension, of the files generated for this one.
    pub prefix: String,
    /// The Go variable of the file's descriptor, `File_<name>`, in protoc-gen-go's output.
    pub descriptor_ident: GoIdent,
    /// Whether the request asks for this file's code, rather than importing it.
    pub generate: bool,
}

/// A request, as protogen sees it.
pub struct Plugin<'a> {
    /// The files to generate and every file they import, each after those it imports.
    pub files: Vec<File<'a>>,
    /// The Go type of each message of those files, by full name without a leading dot.
    pub messages: HashMap<String, GoIdent>,
    /// The `module=` prefix to remove from the names of generated files.
    pub module: Option<String>,
    /// Whether to write an annotations file beside each generated `.go` file.
    pub annotate_code: bool,
}

/// protogen's parameters, and the import path and package name of each file by file name.
struct Parameters {
    module: String,
    path_type: PathType,
    annotate_code: bool,
    import_paths: BTreeMap<String, String>,
    package_names: BTreeMap<String, String>,
}

impl Parameters {
    /// Reads the parameters, handing those protogen doesn't know to `set`.
    fn parse(
        parameter: &str,
        mut set: impl FnMut(&str, &str) -> Result<(), String>,
    ) -> Result<Self, String> {
        let mut parameters = Self {
            module: String::new(),
            path_type: PathType::Import,
            annotate_code: false,
            import_paths: BTreeMap::new(),
            package_names: BTreeMap::new(),
        };
        for parameter in parameter.split(',') {
            let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
            match name {
                "" => {}
                "module" => value.clone_into(&mut parameters.module),
                "paths" => {
                    parameters.path_type = match value {
                        "import" => PathType::Import,
                        "source_relative" => PathType::SourceRelative,
                        _ => {
                            return Err(format!(
                                "unknown path type {}: want \"import\" or \"source_relative\"",
                                quoted(value)
                            ));
                        }
                    };
                }
                "annotate_code" => match value {
                    "true" | "" => parameters.annotate_code = true,
                    "false" => {}
                    _ => {
                        return Err(format!(
                            "bad value for parameter {}: want \"true\" or \"false\"",
                            quoted(name)
                        ));
                    }
                },
                "default_api_level" => api_level(name, value)?,
                _ => {
                    // M<file>=<import path>[;<package name>]
                    if let Some(file) = name.strip_prefix('M') {
                        let (import_path, package_name) = split_import_path(value);
                        if !package_name.is_empty() {
                            parameters
                                .package_names
                                .insert(file.to_owned(), package_name.to_owned());
                        }
                        if !import_path.is_empty() {
                            parameters
                                .import_paths
                                .insert(file.to_owned(), import_path.to_owned());
                        }
                    } else if name.starts_with("apilevelM") {
                        api_level(name, value)?;
                    } else {
                        set(name, value)?;
                    }
                }
            }
        }
        // module= strips a prefix of the import path from generated files, so it means nothing
        // beside the .proto files.
        if !parameters.module.is_empty() && parameters.path_type == PathType::SourceRelative {
            return Err("cannot use module= with paths=source_relative".to_owned());
        }
        Ok(parameters)
    }

    /// Works out the import path and package name of each of `protos`.
    fn resolve(&mut self, protos: &[(usize, &FileDescriptorProto)]) -> Result<(), String> {
        for (_, proto) in protos {
            let name = proto.name();
            // The M parameters take precedence over the go_package option.
            let (go_package_path, go_package_name) = split_import_path(
                proto
                    .options
                    .as_ref()
                    .and_then(|options| options.go_package.as_deref())
                    .unwrap_or_default(),
            );
            if !self.import_paths.contains_key(name) && !go_package_path.is_empty() {
                self.import_paths
                    .insert(name.to_owned(), go_package_path.to_owned());
            }
            if !self.package_names.contains_key(name) && !go_package_name.is_empty() {
                self.package_names
                    .insert(name.to_owned(), go_package_name.to_owned());
            }
            let import_path = self
                .import_paths
                .get(name)
                .map(String::as_str)
                .unwrap_or_default();
            if import_path.is_empty() {
                return Err(format!(
                    "unable to determine Go import path for {}\n\n\
                     Please specify either:\n\
                     \t• a \"go_package\" option in the .proto source file, or\n\
                     \t• a \"M\" argument on the command line.\n\n\
                     See {GO_PACKAGE_DOC_URL} for more information.\n",
                    quoted(name)
                ));
            }
            if !import_path.contains('.') && !import_path.contains('/') {
                return Err(format!(
                    "invalid Go import path {} for {}\n\n\
                     The import path must contain at least one period ('.') or forward slash \
                     ('/') character.\n\n\
                     See {GO_PACKAGE_DOC_URL} for more information.\n",
                    quoted(import_path),
                    quoted(name)
                ));
            }
            if !self.package_names.contains_key(name) {
                // The name comes from go_package's import path first, then from the M parameter's,
                // so that it matches the Go toolchain's under a build system that sets M for every
                // file.
                let from = if go_package_path.is_empty() {
                    import_path
                } else {
                    go_package_path
                };
                let package_name = clean_package_name(path_base(from));
                self.package_names.insert(name.to_owned(), package_name);
            }
        }
        self.check_consistency()
    }

    /// Checks that every file with the same import path has the same package name, those of M
    /// parameters for files outside the request included when they name both.
    fn check_consistency(&self) -> Result<(), String> {
        let mut package_files: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (file, import_path) in &self.import_paths {
            if self.package_names.contains_key(file) {
                package_files.entry(import_path).or_default().push(file);
            }
        }
        for (import_path, files) in &package_files {
            let Some((first, rest)) = files.split_first() else {
                continue;
            };
            let a = self.package_names.get(*first);
            for other in rest {
                let b = self.package_names.get(*other);
                if let (Some(a), Some(b)) = (a, b)
                    && a != b
                {
                    return Err(format!(
                        "Go package {} has inconsistent names {a} ({first}) and {b} ({other})",
                        quoted(import_path)
                    ));
                }
            }
        }
        Ok(())
    }
}

impl<'a> Plugin<'a> {
    /// protogen's `Options.New`: reads the parameters, handing those it doesn't know to `set`, and
    /// works out the files. Errors are protogen's.
    pub fn new(
        request: &'a CodeGeneratorRequest,
        parameter: &str,
        set: impl FnMut(&str, &str) -> Result<(), String>,
    ) -> Result<Self, String> {
        let mut parameters = Parameters::parse(parameter, set)?;
        let protos = transitive_files(request);
        parameters.resolve(&protos)?;
        let Parameters {
            module,
            path_type,
            annotate_code,
            import_paths,
            package_names,
        } = parameters;

        let mut files = Vec::with_capacity(protos.len());
        let mut messages = HashMap::new();
        let mut seen = HashSet::new();
        for (index, proto) in protos {
            let name = proto.name();
            if !seen.insert(name) {
                return Err(format!("duplicate file name: {}", quoted(name)));
            }
            let import_path = import_paths.get(name).cloned().unwrap_or_default();
            let package_name = package_names.get(name).cloned().unwrap_or_default();
            let prefix = match extension_of(name) {
                extension @ (".proto" | ".protodevel") => {
                    name.strip_suffix(extension).unwrap_or(name)
                }
                _ => name,
            };
            let prefix = match path_type {
                PathType::Import => path_join(&import_path, path_base(prefix)),
                PathType::SourceRelative => prefix.to_owned(),
            };
            index_messages(proto, &import_path, &mut messages);
            files.push(File {
                index,
                proto,
                descriptor_ident: GoIdent {
                    name: format!("File_{}", go_sanitized(name)),
                    import_path: import_path.clone(),
                },
                import_path,
                package_name,
                prefix,
                generate: false,
            });
        }
        for name in &request.file_to_generate {
            let Some(file) = files.iter_mut().find(|file| file.proto.name() == name) else {
                return Err(format!("no descriptor for generated file: {name}"));
            };
            file.generate = true;
        }
        Ok(Self {
            files,
            messages,
            module: Some(module).filter(|module| !module.is_empty()),
            annotate_code,
        })
    }

    /// The Go type of the message `full_name`, with or without a leading dot.
    pub fn message(&self, full_name: &str) -> Result<&GoIdent, String> {
        self.messages
            .get(full_name.trim_start_matches('.'))
            .ok_or_else(|| format!("message type {full_name} is not in the request"))
    }
}

/// Checks the value of a `default_api_level` or `apilevelM<file>` parameter, which only
/// protoc-gen-go's message code depends on.
fn api_level(name: &str, value: &str) -> Result<(), String> {
    match value {
        "API_OPEN" | "API_HYBRID" | "API_OPAQUE" => Ok(()),
        _ => Err(format!(
            "unknown API level {} for parameter {}: want \"API_OPEN\", \"API_HYBRID\" or \
             \"API_OPAQUE\"",
            quoted(value),
            quoted(name)
        )),
    }
}

/// `path.Ext`: the extension of the last element of `path`, with its dot, or `""`.
fn extension_of(path: &str) -> &str {
    let base_start = path.rfind('/').map_or(0, |slash| slash.saturating_add(1));
    path.get(base_start..)
        .and_then(|base| base.rfind('.').and_then(|dot| base.get(dot..)))
        .unwrap_or_default()
}

/// Splits `<import path>;<package name>`, the package name being optional.
fn split_import_path(value: &str) -> (&str, &str) {
    value.split_once(';').unwrap_or((value, ""))
}

/// The files to generate and those they import, each after the files it imports, or every file
/// when the request names none to generate.
fn transitive_files(request: &CodeGeneratorRequest) -> Vec<(usize, &FileDescriptorProto)> {
    if request.file_to_generate.is_empty() {
        return request.proto_file.iter().enumerate().collect();
    }
    let by_name: HashMap<&str, (usize, &FileDescriptorProto)> = request
        .proto_file
        .iter()
        .enumerate()
        .map(|(index, file)| (file.name(), (index, file)))
        .collect();
    let mut added = HashSet::new();
    let mut ordered = Vec::new();
    for name in &request.file_to_generate {
        add_file(name, &by_name, &mut added, &mut ordered);
    }
    ordered
}

fn add_file<'a>(
    name: &str,
    by_name: &HashMap<&str, (usize, &'a FileDescriptorProto)>,
    added: &mut HashSet<String>,
    ordered: &mut Vec<(usize, &'a FileDescriptorProto)>,
) {
    if added.contains(name) {
        return;
    }
    // A file that isn't in the request fails later, when it is to be generated.
    let Some(&(index, file)) = by_name.get(name) else {
        return;
    };
    added.insert(name.to_owned());
    for dependency in &file.dependency {
        add_file(dependency, by_name, added, ordered);
    }
    ordered.push((index, file));
}

/// Adds the Go types of the messages of `file`, nested ones included, to `messages`.
fn index_messages(
    file: &FileDescriptorProto,
    import_path: &str,
    messages: &mut HashMap<String, GoIdent>,
) {
    fn add(
        scope: &str,
        package: &str,
        message: &prost_types::DescriptorProto,
        import_path: &str,
        messages: &mut HashMap<String, GoIdent>,
    ) {
        let full_name = if scope.is_empty() {
            message.name().to_owned()
        } else {
            format!("{scope}.{}", message.name())
        };
        for nested in &message.nested_type {
            add(&full_name, package, nested, import_path, messages);
        }
        // protogen names a message after its full name less the package, as protoc-gen-go does.
        let local = full_name
            .strip_prefix(&format!("{package}."))
            .unwrap_or(&full_name);
        messages.insert(
            full_name.clone(),
            GoIdent {
                name: go_camel_case(local),
                import_path: import_path.to_owned(),
            },
        );
    }
    for message in &file.message_type {
        add(
            file.package(),
            file.package(),
            message,
            import_path,
            messages,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extensions_are_those_of_the_last_element() {
        assert_eq!(extension_of("a/b.proto"), ".proto");
        assert_eq!(extension_of("a.b/c"), "");
        assert_eq!(extension_of("a/b.c.protodevel"), ".protodevel");
    }
}

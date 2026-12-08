//! A generated Python file, as protobuf-py's plugin framework (`protobuf.plugin._file`) prints it:
//! lines of text and identifiers, whose imports it gathers, relativizes, maps, sorts and groups as
//! ruff does, and whose names it aliases when two modules' clash.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::names::python_rstrip;
use super::options::Options;
use super::stdlib::is_stdlib_module;

const INDENT: &str = "    ";

/// The module of `TYPE_CHECKING`.
const TYPING: &str = "typing";

/// A name and the module it's imported from: `Ident`, which compares by both.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ident {
    /// The name, dotted for a nested message, such as `Outer.Inner`.
    pub name: String,
    /// The module's path, relative to the generation root when it starts with `.`.
    pub module: String,
}

impl Ident {
    pub fn new(module: &str, name: &str) -> Self {
        Self {
            name: name.to_owned(),
            module: module.to_owned(),
        }
    }
}

/// A message type to refer to: its identifier as `Ident.for_desc` makes it, and the proto file
/// that declares it.
pub struct MessageRef<'a> {
    pub ident: Ident,
    pub file: &'a str,
}

/// What a line is made of.
enum Element {
    Text(String),
    Ident(Ident),
}

/// An element to print.
pub enum Part<'a> {
    Text(&'a str),
    /// One of the runtime's names, which only type annotations use when `type_only`.
    Runtime {
        module: &'static str,
        name: &'static str,
        type_only: bool,
    },
    Message(&'a MessageRef<'a>),
}

/// A file being generated: `_File`.
pub struct File<'a> {
    /// Its path, relative to the output directory.
    path: String,
    /// Its module's path, such as `.greeter.v1.greeter_trevrpc`.
    module: String,
    files_to_generate: &'a [String],
    options: &'a Options,
    indent: usize,
    in_doc: bool,
    elements: Vec<Element>,
    runtime_imports: BTreeMap<String, BTreeSet<Ident>>,
    type_imports: BTreeMap<String, BTreeSet<Ident>>,
}

impl<'a> File<'a> {
    pub fn new(
        path: String,
        module: String,
        files_to_generate: &'a [String],
        options: &'a Options,
    ) -> Self {
        Self {
            path,
            module,
            files_to_generate,
            options,
            indent: 0,
            in_doc: false,
            elements: Vec::new(),
            runtime_imports: BTreeMap::new(),
            type_imports: BTreeMap::new(),
        }
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    /// `print`: a line of `parts`, indented, or an empty line when they're all empty.
    pub fn print(&mut self, parts: &[Part<'_>]) {
        let elements: Vec<Element> = parts.iter().map(|part| self.element(part)).collect();
        if elements
            .iter()
            .all(|element| matches!(element, Element::Text(text) if text.is_empty()))
        {
            self.elements.push(Element::Text("\n".to_owned()));
            return;
        }
        self.elements
            .push(Element::Text(INDENT.repeat(self.indent)));
        self.elements.extend(elements);
        self.elements.push(Element::Text("\n".to_owned()));
    }

    /// Prints one line of text.
    pub fn line(&mut self, text: &str) {
        self.print(&[Part::Text(text)]);
    }

    /// `scope`: prints `parts` as a header, then indents what `body` prints.
    pub fn scope(&mut self, parts: &[Part<'_>], body: impl FnOnce(&mut Self)) {
        self.print(parts);
        self.indent = self.indent.saturating_add(1);
        body(self);
        self.indent = self.indent.saturating_sub(1);
    }

    /// `doc`: a docstring of what `body` prints, whose text it escapes.
    pub fn doc(&mut self, body: impl FnOnce(&mut Self)) {
        self.in_doc = true;
        self.elements
            .push(Element::Text(INDENT.repeat(self.indent)));
        self.elements.push(Element::Text("\"\"\"".to_owned()));
        self.elements.push(Element::Text("\n".to_owned()));
        let count = self.elements.len();
        body(self);
        self.in_doc = false;
        if self.elements.len() == count {
            if let Some(last) = self.elements.last_mut() {
                *last = Element::Text("\"\"\"\n".to_owned());
            }
        } else {
            self.elements
                .push(Element::Text(INDENT.repeat(self.indent)));
            self.elements.push(Element::Text("\"\"\"".to_owned()));
            self.elements.push(Element::Text("\n".to_owned()));
        }
    }

    /// `_to_el`: the element of `part`, recording the import an identifier needs.
    fn element(&mut self, part: &Part<'_>) -> Element {
        let (ident, type_only, file) = match part {
            Part::Text(text) => {
                return Element::Text(if self.in_doc {
                    text.replace('\\', "\\\\").replace("\"\"\"", "\\\"\\\"\\\"")
                } else {
                    (*text).to_owned()
                });
            }
            Part::Runtime {
                module,
                name,
                type_only,
            } => (Ident::new(module, name), *type_only, None),
            Part::Message(message) => match self.well_known_module(message.file) {
                // _desc_ident: a well-known type not being generated comes from protobuf.wkt,
                // and is no longer a descriptor's, so no mapping applies to it.
                Some(module) => (
                    Ident {
                        name: message.ident.name.clone(),
                        module,
                    },
                    false,
                    None,
                ),
                None => (message.ident.clone(), false, Some(message.file)),
            },
        };
        let ident = self.relativize(self.map_import(ident, file));
        let imports = if type_only {
            &mut self.type_imports
        } else {
            &mut self.runtime_imports
        };
        imports
            .entry(ident.module.clone())
            .or_default()
            .insert(ident.clone());
        Element::Ident(ident)
    }

    /// `_wkt_module`: the module of `protobuf.wkt` that holds the messages of `file`, a well-known
    /// type's proto file that isn't being generated.
    fn well_known_module(&self, file: &str) -> Option<String> {
        if self.files_to_generate.iter().any(|name| name == file) {
            return None;
        }
        let stem = file.strip_suffix(".proto")?;
        WELL_KNOWN_TYPES
            .contains(&stem)
            .then(|| format!("protobuf.wkt.{}_pb", stem.replace('/', ".")))
    }

    /// `_map_import`: the identifier, imported from the package `map_imports` maps the module of
    /// `file` into.
    fn map_import(&self, ident: Ident, file: Option<&str>) -> Ident {
        let Some(file) = file else {
            return ident;
        };
        if self.options.map_imports.is_empty()
            || !ident.module.starts_with('.')
            || segments(&ident.module) == segments(&self.module)
        {
            return ident;
        }
        let Some(target) = self.options.map_import_target(file) else {
            return ident;
        };
        let dotted = ident.module.strip_prefix('.').unwrap_or(&ident.module);
        let module = if target.is_empty() {
            dotted.to_owned()
        } else {
            format!("{target}.{dotted}")
        };
        Ident {
            name: ident.name,
            module,
        }
    }

    /// `_relativize`: the identifier, imported relative to this file's module when its own is
    /// relative to the generation root.
    fn relativize(&self, ident: Ident) -> Ident {
        if !ident.module.starts_with('.') {
            return ident;
        }
        let own = segments(&self.module);
        let import = segments(&ident.module);
        let module = if own == import {
            String::new()
        } else {
            // This file's package: its module's, as no generated file is an __init__.py.
            let package = own.split_last().map_or(&[][..], |(_, package)| package);
            let shared = package
                .iter()
                .zip(&import)
                .take_while(|(left, right)| left == right)
                .count();
            let dots = package.len().saturating_sub(shared).saturating_add(1);
            format!(
                "{}{}",
                ".".repeat(dots),
                import.get(shared..).unwrap_or_default().join(".")
            )
        };
        Ident {
            name: ident.name,
            module,
        }
    }

    /// `write`: the file's content, with its preamble and imports.
    pub fn write(&self, preamble: &str) -> String {
        // Each module's names in order, but this file's own.
        let mut runtime: BTreeMap<String, Vec<Ident>> = self
            .runtime_imports
            .iter()
            .filter(|(module, _)| !module.is_empty())
            .map(|(module, idents)| (module.clone(), idents.iter().cloned().collect()))
            .collect();
        let mut type_only: BTreeMap<String, Vec<Ident>> = BTreeMap::new();
        for (module, idents) in &self.type_imports {
            if module.is_empty() {
                continue;
            }
            let unique: Vec<Ident> = idents
                .iter()
                .filter(|ident| {
                    !runtime
                        .get(module)
                        .is_some_and(|known| known.contains(ident))
                })
                .cloned()
                .collect();
            if !unique.is_empty() {
                type_only.insert(module.clone(), unique);
            }
        }
        let type_checking = Ident::new(TYPING, "TYPE_CHECKING");
        if !type_only.is_empty() {
            let typing = runtime.entry(TYPING.to_owned()).or_default();
            if !typing.contains(&type_checking) {
                typing.sort();
                typing.insert(0, type_checking.clone());
            }
        }

        let mut aliases = Aliases::default();
        // A file whose path ends in .py, as every file this generator writes does, starts with the
        // __future__ import.
        let mut header: Vec<String> = vec![
            preamble.to_owned(),
            String::new(),
            "from __future__ import annotations".to_owned(),
            String::new(),
        ];
        write_imports(&mut header, &mut aliases, &runtime, "");
        if !type_only.is_empty() {
            header.push(format!("if {}:", aliases.resolve(&type_checking)));
            write_imports(&mut header, &mut aliases, &type_only, INDENT);
        }

        let mut result = header.join("\n");
        result.push_str("\n\n");
        for element in &self.elements {
            match element {
                Element::Text(text) => result.push_str(text),
                Element::Ident(ident) => result.push_str(&aliases.resolve(ident)),
            }
        }
        let mut content = python_rstrip(&result).to_owned();
        content.push('\n');
        content
    }
}

/// The well-known types' proto files, without `.proto`, whose messages protobuf-py carries in
/// `protobuf.wkt`.
const WELL_KNOWN_TYPES: [&str; 20] = [
    "google/protobuf/any",
    "google/protobuf/api",
    "google/protobuf/c_sharp_features",
    "google/protobuf/compiler/plugin",
    "google/protobuf/cpp_features",
    "google/protobuf/cpp_file_options",
    "google/protobuf/cpp_options",
    "google/protobuf/descriptor",
    "google/protobuf/duration",
    "google/protobuf/empty",
    "google/protobuf/field_mask",
    "google/protobuf/go_features",
    "google/protobuf/java_features",
    "google/protobuf/json_enumvalue_options",
    "google/protobuf/json_options",
    "google/protobuf/source_context",
    "google/protobuf/struct",
    "google/protobuf/timestamp",
    "google/protobuf/type",
    "google/protobuf/wrappers",
];

/// `_module_segments`: the components of a module path, without the leading `.`.
fn segments(module: &str) -> Vec<&str> {
    let path = module.strip_prefix('.').unwrap_or(module);
    if path.is_empty() {
        Vec::new()
    } else {
        path.split('.').collect()
    }
}

/// `_write_imports`: the import lines of `imports`, grouped into the standard library's, the
/// others' and the relative ones, each group followed by an empty line.
fn write_imports(
    lines: &mut Vec<String>,
    aliases: &mut Aliases,
    imports: &BTreeMap<String, Vec<Ident>>,
    indent: &str,
) {
    // 0 for the standard library, 1 for the others, 2 for relative imports.
    let group = |module: &str| -> u8 {
        if module.starts_with('.') {
            2
        } else {
            u8::from(!is_stdlib_module(
                module.split('.').next().unwrap_or_default(),
            ))
        }
    };
    for kind in 0..3 {
        let mut any = false;
        for (module, idents) in imports.iter().filter(|(module, _)| group(module) == kind) {
            any = true;
            let names: BTreeSet<String> = idents
                .iter()
                .map(|ident| aliases.resolve_import(ident))
                .collect();
            if !names.is_empty() {
                lines.push(format!(
                    "{indent}from {module} import {}",
                    names.into_iter().collect::<Vec<_>>().join(", ")
                ));
            }
        }
        if any {
            lines.push(String::new());
        }
    }
}

/// `_AliasResolver`: the name each identifier takes in the file. The first module to use a name
/// keeps it; the nth after it gets n underscores more, unless that name is taken too.
#[derive(Default)]
struct Aliases {
    seen: HashMap<String, Vec<Ident>>,
}

impl Aliases {
    /// `resolve`: the name to print for `ident`, whose first component is the imported one.
    fn resolve(&mut self, ident: &Ident) -> String {
        match ident.name.split_once('.') {
            Some((root, suffix)) => {
                let root = Ident::new(&ident.module, root);
                format!("{}.{suffix}", self.resolve_name(&root))
            }
            None => self.resolve_name(ident),
        }
    }

    /// `resolve_import`: what the import statement names for `ident`.
    fn resolve_import(&mut self, ident: &Ident) -> String {
        let root = match ident.name.split_once('.') {
            Some((root, _)) => Ident::new(&ident.module, root),
            None => ident.clone(),
        };
        let alias = self.alias(&root);
        if alias.is_empty() {
            root.name
        } else {
            format!("{} as {alias}", root.name)
        }
    }

    fn resolve_name(&mut self, ident: &Ident) -> String {
        let alias = self.alias(ident);
        if alias.is_empty() {
            ident.name.clone()
        } else {
            alias
        }
    }

    /// `_resolve`: the alias of `ident`, or an empty string when it keeps its name.
    fn alias(&mut self, ident: &Ident) -> String {
        let users = self.seen.entry(ident.name.clone()).or_default();
        let index = users
            .iter()
            .position(|user| user == ident)
            .unwrap_or_else(|| {
                users.push(ident.clone());
                users.len().saturating_sub(1)
            });
        if index == 0 {
            return String::new();
        }
        let candidate = format!("{}{}", ident.name, "_".repeat(index));
        let alias = self.alias(&Ident::new(&ident.module, &candidate));
        if alias.is_empty() { candidate } else { alias }
    }
}

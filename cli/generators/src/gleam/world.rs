//! Everything about every message and enum of a request that the Gleam files need, as
//! `trevrpc_gen_gleam:world/2` gathers it: each file's Gleam module, the Gleam names of its types
//! and constructors, checked to be unique, each message's fields as gpb's record lays them out,
//! and which messages need converting between Gleam and gpb.

use std::collections::{BTreeMap, HashMap};

use super::names::{
    KEYWORDS, TAKEN_CONSTRUCTORS, TAKEN_TYPES, gleam_snake, is_lower_name, label, upper_camel,
};
use crate::erlang::gpb::{Defs, Field, Scalar, Type, Value};
use crate::erlang::names::snake;

/// A field's type in Gleam, as gpb's record holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Slot {
    Int,
    Float,
    Bool,
    String,
    Bytes,
    Enum(String),
    Msg(String),
    List(Box<Self>),
    Dict(Box<Self>, Box<Self>),
    Option(Box<Self>),
    /// A oneof of a message: `Option` of its type, a constructor per field.
    Oneof {
        message: String,
        oneof: String,
        members: Vec<(String, Self)>,
    },
}

impl Slot {
    /// The slot and every slot within it.
    pub fn walk<'a>(&'a self, out: &mut Vec<&'a Self>) {
        out.push(self);
        match self {
            Self::List(inner) | Self::Option(inner) => inner.walk(out),
            Self::Dict(key, value) => {
                key.walk(out);
                value.walk(out);
            }
            Self::Oneof { members, .. } => {
                for (_, member) in members {
                    member.walk(out);
                }
            }
            _ => {}
        }
    }
}

/// A field of a message's record: its label, its place in the record, and its type.
#[derive(Clone, Debug)]
pub struct RecordField {
    pub name: String,
    pub position: usize,
    pub slot: Slot,
}

/// A proto file's Gleam module: its path without `.proto`, and the Erlang name it shares with the
/// gpb and shim modules beside it.
#[derive(Clone, Debug)]
pub struct Module {
    pub path: String,
    pub erlang: String,
    pub last: String,
}

/// The Gleam names of every file's types and constructors.
#[derive(Debug, Default)]
pub struct Names {
    /// The type of each message and enum, by full name.
    pub types: HashMap<String, String>,
    /// The type of each oneof, by message and oneof.
    pub oneofs: HashMap<(String, String), String>,
    /// The constructor of each enum value, by enum and value.
    pub enum_constructors: HashMap<(String, String), String>,
    /// The constructor of each enum's unrecognized values.
    pub unrecognized: HashMap<String, String>,
    /// The constructor of each oneof's field, by message, oneof and field.
    pub oneof_constructors: HashMap<(String, String, String), String>,
}

/// The module of no file, which no index of a file lacks.
static NO_MODULE: Module = Module {
    path: String::new(),
    erlang: String::new(),
    last: String::new(),
};

/// Everything the files of a request are generated from.
pub struct World<'a> {
    pub defs: &'a Defs,
    /// The file each message and enum is in, by full name.
    pub owners: HashMap<&'a str, usize>,
    /// Each file's gpb key, its base name without its extension, which orders files as the plugin's
    /// maps of them do.
    pub keys: Vec<String>,
    pub modules: Vec<Module>,
    pub names: Names,
    /// Which messages need converting each way: to gpb, and from it.
    pub needs: HashMap<String, (bool, bool)>,
}

impl<'a> World<'a> {
    /// The world of `defs`, checked: no groups, a Gleam module per file, and unique Gleam names.
    ///
    /// # Errors
    ///
    /// The first of: a group, a file whose path is no Gleam module, and a name Gleam takes or two
    /// things share.
    pub fn new(defs: &'a Defs) -> Result<Self, String> {
        let mut owners = HashMap::new();
        for (index, file) in defs.files.iter().enumerate() {
            for name in &file.contains {
                owners.insert(name.as_str(), index);
            }
        }
        let keys = defs.files.iter().map(|file| key(&file.name)).collect();
        let mut world = Self {
            defs,
            owners,
            keys,
            modules: Vec::new(),
            names: Names::default(),
            needs: HashMap::new(),
        };
        if let Some((group, _)) = defs.groups.first() {
            return Err(format!("{group}: groups are not supported"));
        }
        world.modules = world.modules()?;
        world.names()?;
        world.needs = world.compute_needs();
        Ok(world)
    }

    /// The files' indexes in the order of their keys, which the plugin's maps of files keep.
    pub fn by_key(&self) -> Vec<usize> {
        let mut order: Vec<usize> = (0..self.keys.len()).collect();
        order.sort_by(|a, b| self.key(*a).cmp(self.key(*b)));
        order
    }

    /// A file's gpb key.
    pub fn key(&self, file: usize) -> &str {
        self.keys.get(file).map_or("", String::as_str)
    }

    /// A file's Gleam module.
    pub fn module(&self, file: usize) -> &Module {
        self.modules.get(file).unwrap_or(&NO_MODULE)
    }

    /// A message's fields, as gpb has them.
    pub fn fields(&self, message: &str) -> &'a [Field] {
        self.defs.messages.get(message).map_or(&[], Vec::as_slice)
    }

    /// An enum's values.
    pub fn values(&self, name: &str) -> &'a [Value] {
        self.defs.enums.get(name).map_or(&[], Vec::as_slice)
    }

    /// The constructor of an enum's unrecognized values.
    pub fn unrecognized(&self, name: &str) -> &str {
        self.names.unrecognized.get(name).map_or("", String::as_str)
    }

    /// The messages and enums file `file` contains, sorted by name.
    pub fn own(&self, file: usize) -> Vec<&'a str> {
        let mut own: Vec<&str> = self
            .defs
            .files
            .get(file)
            .into_iter()
            .flat_map(|file| &file.contains)
            .map(String::as_str)
            .collect();
        own.sort_unstable();
        own
    }

    fn modules(&self) -> Result<Vec<Module>, String> {
        let mut modules: Vec<Option<Module>> = vec![None; self.defs.files.len()];
        for index in self.by_key() {
            let Some(file) = self.defs.files.get(index) else {
                continue;
            };
            let name = &file.name;
            let path = name.strip_suffix(".proto").unwrap_or(name);
            let parts: Vec<&str> = path.split('/').collect();
            if !parts
                .iter()
                .all(|part| is_lower_name(part) && !KEYWORDS.contains(part))
            {
                return Err(format!(
                    "{name}: a Gleam module needs a path of lower-case letters, digits and \
                     underscores, each part starting with a letter"
                ));
            }
            if let Some(module) = modules.get_mut(index) {
                *module = Some(Module {
                    path: path.to_owned(),
                    erlang: parts.join("@"),
                    last: parts.last().copied().unwrap_or_default().to_owned(),
                });
            }
        }
        Ok(modules.into_iter().flatten().collect())
    }

    /// A message's or enum's name in Gleam: its name within its package, nested names joined, in
    /// upper camel case: `example.v1.Shape.Style` is `ShapeStyle`.
    fn type_name(&self, name: &str) -> String {
        let package = self
            .owners
            .get(name)
            .and_then(|file| self.defs.files.get(*file))
            .map_or("", |file| file.package.as_str());
        let local = if package.is_empty() {
            name
        } else {
            name.get(package.len().saturating_add(1)..)
                .unwrap_or_default()
        };
        upper_camel(&local.replace('.', "_"))
    }

    fn names(&mut self) -> Result<(), String> {
        for file in self.by_key() {
            self.file_names(file)?;
        }
        Ok(())
    }

    fn file_names(&mut self, file: usize) -> Result<(), String> {
        let own = self.own(file);
        let defs = self.defs;
        let messages: Vec<(&str, String)> = own
            .iter()
            .filter(|name| defs.messages.contains_key(**name))
            .map(|name| (*name, self.type_name(name)))
            .collect();
        let enums: Vec<(&str, String)> = own
            .iter()
            .filter(|name| defs.enums.contains_key(**name))
            .map(|name| (*name, self.type_name(name)))
            .collect();
        let mut oneofs: Vec<((&str, &str), String)> = Vec::new();
        for (message, ty) in &messages {
            for field in self.fields(message) {
                if let Field::Oneof { name, .. } = field {
                    oneofs.push((
                        (message, name.as_str()),
                        format!("{ty}{}", upper_camel(name)),
                    ));
                }
            }
        }
        let types: Vec<&str> = messages
            .iter()
            .chain(&enums)
            .map(|(_, ty)| ty.as_str())
            .chain(oneofs.iter().map(|(_, ty)| ty.as_str()))
            .collect();
        let mut enum_constructors: Vec<(&str, &str, String)> = Vec::new();
        for (name, ty) in &enums {
            for value in self.values(name) {
                enum_constructors.push((name, &value.name, enum_constructor(ty, &value.name)));
            }
        }
        let unrecognized: Vec<(&str, String)> = enums
            .iter()
            .map(|(name, ty)| (*name, format!("{ty}Unrecognized")))
            .collect();
        let fixed: Vec<&str> = messages
            .iter()
            .map(|(_, ty)| ty.as_str())
            .chain(enum_constructors.iter().map(|(_, _, c)| c.as_str()))
            .chain(unrecognized.iter().map(|(_, c)| c.as_str()))
            .collect();
        let oneof_constructors = oneof_constructors(defs, &oneofs, &fixed);
        let constructors: Vec<&str> = fixed
            .iter()
            .copied()
            .chain(oneof_constructors.iter().map(|(_, _, _, c)| c.as_str()))
            .collect();
        unique("type", &types, &TAKEN_TYPES)?;
        unique("constructor", &constructors, &TAKEN_CONSTRUCTORS)?;
        let functions: Vec<String> = messages
            .iter()
            .flat_map(|(_, ty)| message_functions(ty))
            .collect();
        let functions: Vec<&str> = functions.iter().map(String::as_str).collect();
        unique("function", &functions, &[])?;
        for (message, _) in &messages {
            self.labels(message)?;
        }
        let names = &mut self.names;
        for (name, ty) in messages.iter().chain(&enums) {
            names.types.insert((*name).to_owned(), ty.clone());
        }
        for ((message, oneof), ty) in &oneofs {
            names
                .oneofs
                .insert(((*message).to_owned(), (*oneof).to_owned()), ty.clone());
        }
        for (name, value, constructor) in enum_constructors {
            names
                .enum_constructors
                .insert((name.to_owned(), value.to_owned()), constructor);
        }
        for (name, constructor) in unrecognized {
            names.unrecognized.insert(name.to_owned(), constructor);
        }
        for (message, oneof, field, constructor) in oneof_constructors {
            names.oneof_constructors.insert(
                (message.to_owned(), oneof.to_owned(), field.to_owned()),
                constructor,
            );
        }
        Ok(())
    }

    /// A message's fields need labels Gleam takes, one each.
    fn labels(&self, message: &str) -> Result<(), String> {
        let labels: Vec<String> = self
            .record(message)
            .iter()
            .map(|field| label(&field.name))
            .collect();
        if let Some(invalid) = labels.iter().find(|label| !is_lower_name(label)) {
            return Err(format!(
                "{message}: field {invalid} cannot be a Gleam label"
            ));
        }
        if let Some(duplicate) = first_duplicate(&labels) {
            return Err(format!(
                "{message}: two fields are labelled {duplicate} in Gleam"
            ));
        }
        Ok(())
    }

    /// A message's fields as gpb's record lays them out, in order.
    pub fn record(&self, message: &str) -> Vec<RecordField> {
        self.defs
            .messages
            .get(message)
            .map_or_else(Vec::new, |fields| {
                fields
                    .iter()
                    .enumerate()
                    .map(|(index, field)| RecordField {
                        name: field.name().to_owned(),
                        position: index.saturating_add(2),
                        slot: match field {
                            Field::Field { ty, occurrence, .. } => occurrence_slot(*occurrence, ty),
                            Field::Oneof { name, fields } => Slot::Oneof {
                                message: message.to_owned(),
                                oneof: name.clone(),
                                members: fields
                                    .iter()
                                    .map(|(field, ty)| (field.clone(), base(ty)))
                                    .collect(),
                            },
                        },
                    })
                    .collect()
            })
    }

    /// Which messages need converting between Gleam and gpb, each way, found as a fixed point, as
    /// messages can refer to themselves.
    fn compute_needs(&self) -> HashMap<String, (bool, bool)> {
        let records: BTreeMap<&str, Vec<RecordField>> = self
            .defs
            .messages
            .keys()
            .map(|name| (name.as_str(), self.record(name)))
            .collect();
        let mut needs: HashMap<String, (bool, bool)> = records
            .keys()
            .map(|name| ((*name).to_owned(), (false, false)))
            .collect();
        loop {
            let next: HashMap<String, (bool, bool)> = records
                .iter()
                .map(|(name, record)| {
                    let need = if record.is_empty() {
                        (true, true)
                    } else {
                        (
                            record.iter().any(|field| needs_to(&field.slot, &needs)),
                            record.iter().any(|field| needs_from(&field.slot, &needs)),
                        )
                    };
                    ((*name).to_owned(), need)
                })
                .collect();
            if next == needs {
                return needs;
            }
            needs = next;
        }
    }

    /// A message's or enum's Gleam type name.
    pub fn type_name_of(&self, name: &str) -> &str {
        self.names.types.get(name).map_or("", String::as_str)
    }

    /// How a module refers to another file's module: by the last part of its path, or its whole
    /// path with underscores where that part is ambiguous or taken.
    pub fn alias(&self, file: usize) -> String {
        let module = self.module(file);
        let ambiguous = super::names::TAKEN_ALIASES.contains(&module.last.as_str())
            || self
                .modules
                .iter()
                .filter(|other| other.last == module.last)
                .count()
                > 1;
        if ambiguous {
            module.path.replace('/', "_")
        } else {
            module.last.clone()
        }
    }

    /// The atom of a message's record: its Gleam constructor's.
    pub fn record_name(&self, message: &str) -> String {
        gleam_snake(self.type_name_of(message))
    }
}

/// Whether converting a slot to gpb's representation changes it.
pub fn needs_to(slot: &Slot, needs: &HashMap<String, (bool, bool)>) -> bool {
    match slot {
        Slot::Int | Slot::Float | Slot::Bool | Slot::String | Slot::Bytes => false,
        Slot::Enum(_) | Slot::Option(_) | Slot::Oneof { .. } => true,
        Slot::Msg(name) => needs.get(name).is_some_and(|need| need.0),
        Slot::List(inner) | Slot::Dict(_, inner) => needs_to(inner, needs),
    }
}

/// Whether converting a slot from gpb's representation changes or checks it.
pub fn needs_from(slot: &Slot, needs: &HashMap<String, (bool, bool)>) -> bool {
    match slot {
        Slot::Int | Slot::Bool | Slot::Bytes => false,
        Slot::Float | Slot::String | Slot::Enum(_) | Slot::Option(_) | Slot::Oneof { .. } => true,
        Slot::Msg(name) => needs.get(name).is_some_and(|need| need.1),
        Slot::List(inner) => needs_from(inner, needs),
        Slot::Dict(key, value) => needs_from(key, needs) || needs_from(value, needs),
    }
}

fn base(ty: &Type) -> Slot {
    match ty {
        Type::Scalar(Scalar::Double | Scalar::Float) => Slot::Float,
        Type::Scalar(Scalar::Bool) => Slot::Bool,
        Type::Scalar(Scalar::String) => Slot::String,
        Type::Scalar(Scalar::Bytes) => Slot::Bytes,
        Type::Scalar(_) => Slot::Int,
        Type::Enum(name) => Slot::Enum(name.clone()),
        // Groups are refused first.
        Type::Msg(name) | Type::Group(name) => Slot::Msg(name.clone()),
        Type::Map(key, value) => Slot::Dict(Box::new(base(key)), Box::new(base(value))),
    }
}

fn occurrence_slot(occurrence: crate::erlang::gpb::Occurrence, ty: &Type) -> Slot {
    use crate::erlang::gpb::Occurrence;
    let base = base(ty);
    match (occurrence, base) {
        (_, dict @ Slot::Dict(..)) => dict,
        (Occurrence::Repeated, base) => Slot::List(Box::new(base)),
        (Occurrence::Optional, base) => Slot::Option(Box::new(base)),
        (Occurrence::Defaulty, msg @ Slot::Msg(_)) => Slot::Option(Box::new(msg)),
        (_, base) => base,
    }
}

/// A file's gpb key: its base name without its extension, as `filename:extension/1` has it.
fn key(name: &str) -> String {
    let base = crate::erlang::gpb::base_name(name);
    match base.rfind('.') {
        Some(dot) if dot > 0 => base.get(..dot).unwrap_or(base).to_owned(),
        _ => base.to_owned(),
    }
}

/// An enum value's constructor: the value's name in upper camel case, `COLOR_RED` `ColorRed`, with
/// the enum's name before it unless it starts with it already, as proto style has it.
fn enum_constructor(ty: &str, value: &str) -> String {
    let lower = value.to_lowercase();
    let prefix = format!("{}_", snake(ty));
    let name = upper_camel(&lower);
    if lower.starts_with(&prefix) {
        name
    } else {
        format!("{ty}{name}")
    }
}

/// A file's oneofs' constructors: the field's name in upper camel case, or the oneof type's name
/// and that where the short one is taken.
fn oneof_constructors<'a>(
    defs: &'a Defs,
    oneofs: &[((&'a str, &'a str), String)],
    fixed: &[&str],
) -> Vec<(&'a str, &'a str, &'a str, String)> {
    let mut candidates: Vec<(&str, &str, &str, String, String)> = Vec::new();
    for ((message, oneof), ty) in oneofs {
        for field in defs.messages.get(*message).into_iter().flatten() {
            if let Field::Oneof { name, fields } = field
                && name == oneof
            {
                for (member, _) in fields {
                    let short = upper_camel(member);
                    let long = format!("{ty}{short}");
                    candidates.push((message, oneof, member, short, long));
                }
            }
        }
    }
    let shorts: Vec<&str> = candidates
        .iter()
        .map(|(_, _, _, s, _)| s.as_str())
        .collect();
    candidates
        .iter()
        .map(|(message, oneof, field, short, long)| {
            let taken = fixed.contains(&short.as_str())
                || TAKEN_CONSTRUCTORS.contains(&short.as_str())
                || shorts.iter().filter(|other| **other == short).count() > 1;
            let constructor = if taken { long.clone() } else { short.clone() };
            (*message, *oneof, *field, constructor)
        })
        .collect()
}

/// A message's `new_*`, `encode_*` and `decode_*`.
pub fn message_functions(ty: &str) -> [String; 3] {
    let snake = gleam_snake(ty);
    [
        format!("new_{snake}"),
        format!("encode_{snake}"),
        format!("decode_{snake}"),
    ]
}

fn unique(what: &str, names: &[&str], taken: &[&str]) -> Result<(), String> {
    if let Some(name) = names.iter().find(|name| taken.contains(name)) {
        return Err(format!("Gleam {what} {name} is taken by Gleam itself"));
    }
    if let Some(name) = first_duplicate(names) {
        return Err(format!("two Gleam {what}s are named {name}"));
    }
    Ok(())
}

/// The first element of `names` that an earlier one equals, as `Names -- lists:usort(Names)`
/// leaves it first.
pub fn first_duplicate<T: AsRef<str>>(names: &[T]) -> Option<&str> {
    let mut seen = std::collections::HashSet::new();
    names
        .iter()
        .map(AsRef::as_ref)
        .find(|name| !seen.insert(*name))
}

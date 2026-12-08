//! The plugin's `validateDeclarations`: rejects two protobuf symbols that need the same Kotlin or
//! JVM declaration, or the same output file. Every file of the request reserves the classes
//! protobuf-java generates for it; each file generated reserves its output file, its JVM file
//! facade, and each service's client class, path constants and client methods, as Kotlin source
//! and as the JVM methods they compile to.

use std::collections::{HashMap, HashSet};

use prost_types::compiler::CodeGeneratorRequest;
use prost_types::{DescriptorProto, EnumDescriptorProto, FileDescriptorProto};

use super::names::{
    compare_utf16, dotted_parts, file_facade_name, java_multiple_files, java_outer_class_name,
    java_package, kotlin_ident, quote,
};
use super::types::TypeIndex;
use super::{Method, Options, Paths, Service, describe_service, output_file_name};
use crate::schema::Marks;

/// A declaration that a protobuf symbol needs.
struct Reservation {
    /// What two reservations of one declaration share.
    key: String,
    /// The declaration, as the error names it.
    declaration: String,
    symbol: String,
}

/// The Java package of a file, raw, and as the start of a qualified Kotlin name.
struct Package<'a> {
    name: &'a str,
    /// The package's parts as Kotlin identifiers, joined with dots, then a dot; empty without a
    /// package.
    prefix: String,
}

impl<'a> Package<'a> {
    fn new(file: &'a FileDescriptorProto) -> Self {
        let name = java_package(file);
        let rendered = rendered_package(name);
        let prefix = if rendered.is_empty() {
            rendered
        } else {
            format!("{rendered}.")
        };
        Self { name, prefix }
    }
}

/// The parts of the Java package `name` that aren't empty, as Kotlin identifiers, joined with
/// dots.
fn rendered_package(name: &str) -> String {
    dotted_parts(name)
        .map(kotlin_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// The reservations of a request, in the order the plugin makes them.
#[derive(Default)]
struct Reservations(Vec<Reservation>);

impl Reservations {
    fn reserve(&mut self, key: String, declaration: String, symbol: impl Into<String>) {
        self.0.push(Reservation {
            key,
            declaration,
            symbol: symbol.into(),
        });
    }

    /// A class `name` of `package`.
    fn class(&mut self, package: &Package<'_>, name: &str, symbol: impl Into<String>) {
        self.reserve(
            format!("type:{}:{name}", package.name),
            format!("class {}{}", package.prefix, kotlin_ident(name)),
            symbol,
        );
    }

    /// The client method of `method`, as Kotlin source, as the JVM method it compiles to, and as
    /// the bridge the JVM method of its default argument takes.
    fn method_family(
        &mut self,
        package: &Package<'_>,
        runtime_package: &str,
        service: &Service<'_>,
        method: &Method<'_>,
        symbol: &str,
    ) {
        let owner = [
            rendered_package(package.name),
            kotlin_ident(&service.client_name),
        ]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(".");
        let call_options = format!("{runtime_package}.CallOptions");
        let configure = format!("{call_options}.() -> {call_options}");
        let flow = "kotlinx.coroutines.flow.Flow";
        let configure_erased = "kotlin.jvm.functions.Function1";
        let input = &method.input.kotlin_type;
        let (parameters, mut erased) = if method.client_streaming {
            (
                [format!("{flow}<{input}>"), configure],
                vec![flow.to_owned(), configure_erased.to_owned()],
            )
        } else {
            (
                [input.clone(), configure],
                vec![input.clone(), configure_erased.to_owned()],
            )
        };
        // Unary and client-streaming calls suspend for their response, which takes a continuation
        // on the JVM; the others return a flow.
        if !method.server_streaming {
            erased.push("Continuation".to_owned());
        }
        let name = &method.name;
        let rendered = kotlin_ident(name);
        self.reserve(
            format!("member-0-source:{owner}:{name}:{}", parameters.join(",")),
            format!("fun {owner}.{rendered}({})", parameters.join(", ")),
            symbol,
        );
        self.reserve(
            format!("member-1-jvm:{owner}:{name}:{}", erased.join(",")),
            format!("JVM method {owner}.{rendered}({})", erased.join(", ")),
            symbol,
        );
        erased.extend(["Int".to_owned(), "Object".to_owned()]);
        self.reserve(
            format!(
                "member-2-default-jvm:{owner}:{name}$default:{}",
                erased.join(",")
            ),
            format!(
                "JVM default bridge {owner}.{rendered}$default({})",
                erased.join(", ")
            ),
            symbol,
        );
    }
}

/// The full protobuf name of the top-level `name` of `file`.
fn proto_symbol(file: &FileDescriptorProto, name: &str) -> String {
    match file.package() {
        "" => name.to_owned(),
        package => format!("{package}.{name}"),
    }
}

/// Rejects the first declaration, in the order of the reservations' keys, that two protobuf
/// symbols need, and errors in the generated files' methods and options as they are found.
pub(super) fn validate(
    request: &CodeGeneratorRequest,
    generated: &HashSet<&str>,
    types: &TypeIndex<'_>,
    marks: &Marks,
    options: &Options,
) -> Result<(), String> {
    let mut reservations = Reservations::default();
    for (file_index, file) in request.proto_file.iter().enumerate() {
        let package = Package::new(file);
        let outer_class = java_outer_class_name(file)?;
        reservations.class(
            &package,
            &outer_class,
            format!("protobuf descriptor for file {}", file.name()),
        );
        if java_multiple_files(file) {
            let names = file
                .message_type
                .iter()
                .map(DescriptorProto::name)
                .chain(file.enum_type.iter().map(EnumDescriptorProto::name));
            for name in names {
                reservations.class(&package, name, proto_symbol(file, name));
            }
        }

        if !generated.contains(file.name()) || file.service.is_empty() {
            continue;
        }
        let output = output_file_name(file, options);
        let symbol = format!("protobuf file {}", file.name());
        reservations.reserve(
            format!("output:{output}"),
            format!("output file {output}"),
            symbol.clone(),
        );
        let facade = file_facade_name(file.name());
        reservations.reserve(
            format!("type:{}:{facade}", package.name),
            format!("JVM file facade {}{facade}", package.prefix),
            symbol,
        );

        for (service_index, descriptor) in file.service.iter().enumerate() {
            let service =
                describe_service(file_index, file, service_index, descriptor, types, marks)?;
            let service_symbol = &service.full_proto_name;
            reservations.class(&package, &service.client_name, service_symbol.as_str());
            for method in &service.methods {
                let method_symbol = format!("{service_symbol}.{}", method.proto_name);
                let constant = method.path_constant(&service);
                reservations.reserve(
                    format!("property:{}:{constant}", package.name),
                    format!("val {}{}", package.prefix, kotlin_ident(&constant)),
                    method_symbol.as_str(),
                );
                reservations.method_family(
                    &package,
                    &options.runtime_package,
                    &service,
                    method,
                    &method_symbol,
                );
            }
        }
    }
    match first_conflict(&reservations.0) {
        Some((first, second)) => {
            // Two proto files of one package in different directories share a name only under the
            // package's directory, so the layout of paths=source_relative tells them apart.
            let hint = if first.key.starts_with("output:") && options.paths == Paths::Import {
                "; rename one of the files or pass paths=source_relative"
            } else {
                ""
            };
            Err(format!(
                "generated Kotlin declaration {} conflicts between protobuf symbols {} and {}{hint}",
                quote(&first.declaration),
                quote(&first.symbol),
                quote(&second.symbol)
            ))
        }
        None => Ok(()),
    }
}

/// The first two reservations of distinct symbols that share a key, in the order of the keys as
/// JVM strings, each key's reservations in the order of their symbols.
fn first_conflict(reservations: &[Reservation]) -> Option<(&Reservation, &Reservation)> {
    let mut groups: HashMap<&str, Vec<&Reservation>> = HashMap::new();
    for reservation in reservations {
        let group = groups.entry(reservation.key.as_str()).or_default();
        // The first of each symbol stays.
        if group.iter().all(|other| other.symbol != reservation.symbol) {
            group.push(reservation);
        }
    }
    let mut groups: Vec<(&str, Vec<&Reservation>)> = groups.into_iter().collect();
    groups.sort_by(|(a, _), (b, _)| compare_utf16(a, b));
    groups.into_iter().find_map(|(_, mut group)| {
        group.sort_by(|a, b| compare_utf16(&a.symbol, &b.symbol));
        match group.as_slice() {
            [first, second, ..] => Some((*first, *second)),
            _ => None,
        }
    })
}

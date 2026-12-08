//! The languages: the generators each runs, the files each of those generates, and which of
//! them gets each of the language's options, since most generators refuse options they don't know.

use crate::plugin::{self, Runner};
use crate::scope::Scope;

/// A generator of a language.
#[derive(Clone, Copy)]
pub struct Plugin {
    /// Its name, which `--plugin-opt` and `--plugin-path` take.
    pub name: &'static str,
    /// The `<executable>` of `protoc-gen-<executable>`, its name but for the half of a plugin (see
    /// `completes`).
    pub executable: &'static str,
    pub runner: Runner,
    pub scope: Scope,
    /// How to install it, for the error when it can't be found.
    pub install: Option<&'static str>,
    /// The built-in generator whose output this one completes: a plugin that runs in a mode that
    /// writes what the built-in generator, a port of its other half, doesn't. It runs only when
    /// that generator is built in, as the whole plugin in its place writes everything, and gets
    /// its options too.
    pub completes: Option<&'static str>,
}

const fn external(name: &'static str, scope: Scope, install: &'static str) -> Plugin {
    Plugin {
        name,
        executable: name,
        runner: Runner::External,
        scope,
        install: Some(install),
        completes: None,
    }
}

const fn builtin(builtin: plugin::Builtin, scope: Scope) -> Plugin {
    Plugin {
        name: builtin.name,
        executable: builtin.name,
        runner: Runner::Builtin(builtin),
        scope,
        install: None,
        completes: None,
    }
}

/// The half of the plugin `protoc-gen-<executable>` that the built-in generator `completes`, a
/// port of its other half, leaves to it, named `<completes>-messages`: the plugin with the option
/// `messages_only` (see [`messages_only`]).
const fn messages(
    name: &'static str,
    executable: &'static str,
    completes: &'static str,
    scope: Scope,
    install: &'static str,
) -> Plugin {
    Plugin {
        name,
        executable,
        runner: Runner::External,
        scope,
        install: Some(install),
        completes: Some(completes),
    }
}

// Go: protobuf-go code for the files given only; that of imported files, trevrpc/options.proto
// included, ships in its own Go packages.
const GO: Plugin = external(
    "go",
    Scope::Own,
    "install it with `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`, or pin it \
     in go.mod with `go get -tool google.golang.org/protobuf/cmd/protoc-gen-go`",
);
const TREVRPC_GO: Plugin = builtin(plugin::TREVRPC_GO, Scope::Own);
// Rust: the messages of every file whose messages the services use.
const PROST: Plugin = builtin(plugin::PROST, Scope::Used);
const BUFFA: Plugin = builtin(plugin::BUFFA, Scope::Used);
const TREVRPC_RUST: Plugin = builtin(plugin::TREVRPC_RUST, Scope::Own);
// JavaScript: protobuf-es files import the files of every import, trevrpc/options_pb included.
const ES: Plugin = external(
    "es",
    Scope::Imports,
    "install it with `npm install --save-dev @bufbuild/protoc-gen-es`",
);
const TREVRPC_JS: Plugin = builtin(plugin::TREVRPC_JS, Scope::Imports);
// Kotlin: protobuf-java code refers to the descriptors of every import.
const JAVA: Plugin = Plugin {
    name: "java",
    executable: "java",
    runner: Runner::Protoc,
    scope: Scope::Imports,
    install: None,
    completes: None,
};
const TREVRPC_KOTLIN: Plugin = builtin(plugin::TREVRPC_KOTLIN, Scope::Own);
// Python: protobuf-py modules import the modules of the messages they use.
const PY: Plugin = external(
    "py",
    Scope::Used,
    "install it with `pip install protoc-gen-py` or `uv tool install protoc-gen-py`",
);
const TREVRPC_PY: Plugin = builtin(plugin::TREVRPC_PY, Scope::Own);
// Swift: a module needs the messages its files use.
const SWIFT: Plugin = external(
    "swift",
    Scope::Used,
    "install swift-protobuf's protoc-gen-swift, for example with `brew install swift-protobuf`",
);
const TREVRPC_SWIFT: Plugin = builtin(plugin::TREVRPC_SWIFT, Scope::Own);
const ERLANG_INSTALL: &str = "`nix build git+https://trev.zip/llc/TrevRPC.git#trevrpc-erlang` \
     builds it into result/bin, or `rebar3 escriptize` in its directory of trevrpc-erlang";
// Erlang and Elixir: the message modules carry the messages they use from imported files. The
// services are built in, and gpb's message modules come from protoc-gen-trevrpc-erlang.
const TREVRPC_ERLANG: Plugin = builtin(plugin::TREVRPC_ERLANG, Scope::Own);
const TREVRPC_ERLANG_MESSAGES: Plugin = messages(
    "trevrpc-erlang-messages",
    "trevrpc-erlang",
    "trevrpc-erlang",
    Scope::Own,
    ERLANG_INSTALL,
);
// Elixir's services are built in too, and its message modules come from
// protoc-gen-trevrpc-elixir.
const TREVRPC_ELIXIR: Plugin = builtin(plugin::TREVRPC_ELIXIR, Scope::Own);
const TREVRPC_ELIXIR_MESSAGES: Plugin = messages(
    "trevrpc-elixir-messages",
    "trevrpc-elixir",
    "trevrpc-elixir",
    Scope::Own,
    ERLANG_INSTALL,
);
// Gleam: the types of every imported file, the well-known types included. The Gleam modules, shims
// and services are built in, and gpb's modules come from protoc-gen-trevrpc-gleam.
const TREVRPC_GLEAM: Plugin = builtin(plugin::TREVRPC_GLEAM, Scope::All);
const TREVRPC_GLEAM_MESSAGES: Plugin = messages(
    "trevrpc-gleam-messages",
    "trevrpc-gleam",
    "trevrpc-gleam",
    Scope::All,
    ERLANG_INSTALL,
);

/// The half of a plugin that completes the built-in generator `name`, which ports the plugin's
/// other half: what writes gpb's message modules beside `trevrpc-erlang`, `trevrpc-gleam` and
/// `trevrpc-elixir`.
pub fn half_completing(name: &str) -> Option<Plugin> {
    [
        TREVRPC_ERLANG_MESSAGES,
        TREVRPC_GLEAM_MESSAGES,
        TREVRPC_ELIXIR_MESSAGES,
    ]
    .into_iter()
    .find(|half| half.completes == Some(name))
}

/// The generators of a language, each with its options.
pub type Plan = Vec<(Plugin, Vec<String>)>;

/// A language, which `--<name> DIR` generates.
pub struct Language {
    pub name: &'static str,
    pub alias: Option<&'static str>,
    /// The flag of its options, `<name>-opt`.
    pub opt_flag: &'static str,
    pub help: &'static str,
    pub opt_help: &'static str,
    plan: fn(&[String]) -> Result<Plan, String>,
}

impl Language {
    /// The generators to run, given the options of `--<name>-opt`, each `key` or `key=value`.
    pub fn plan(&self, options: &[String]) -> Result<Plan, String> {
        (self.plan)(options)
    }
}

pub const LANGUAGES: [Language; 9] = [
    Language {
        name: "go",
        alias: None,
        opt_flag: "go-opt",
        help: "Go: messages with protoc-gen-go and services with trevrpc-go, built in",
        opt_help: "Go option: paths (source_relative unless module is given), module and \
                   M<file> go to both generators, runtime_import, file_suffix and service_prefix \
                   to trevrpc-go, and the others to protoc-gen-go",
        plan: |options| Ok(plan_go(options)),
    },
    Language {
        name: "rust",
        alias: None,
        opt_flag: "rust-opt",
        help: "Rust: prost or buffa messages and TrevRPC services, built in",
        opt_help: "Rust option: codec=buffa generates buffa messages instead of prost ones, \
                   extern_path goes to both generators, and the others, such as runtime_path, \
                   to the services'",
        plan: plan_rust,
    },
    Language {
        name: "js",
        alias: None,
        opt_flag: "js-opt",
        help: "JavaScript and TypeScript: messages and service descriptors with protoc-gen-es",
        opt_help: "JavaScript option, such as target=ts, which goes to every generator but \
                   json_types, valid_types and erasable_syntax, which go to protoc-gen-es; codecs \
                   also generates TrevRPC's message codecs with trevrpc-js, built in",
        plan: plan_js,
    },
    Language {
        name: "kotlin",
        alias: None,
        opt_flag: "kotlin-opt",
        help: "Kotlin: messages with protoc's Java generator and a client with trevrpc-kotlin, \
               built in",
        opt_help: "Kotlin option: runtime_package, file_suffix and paths go to trevrpc-kotlin, \
                   and the others, such as lite, to protoc's Java generator",
        plan: |options| Ok(plan_kotlin(options)),
    },
    Language {
        name: "python",
        alias: Some("py"),
        opt_flag: "python-opt",
        help: "Python: messages with protoc-gen-py and a client with trevrpc-py, built in",
        opt_help: "Python option: no_fmt_off, escape_module_with_hash and map_imports go to both \
                   generators, and the others to protoc-gen-py",
        plan: |options| Ok(plan_python(options)),
    },
    Language {
        name: "swift",
        alias: None,
        opt_flag: "swift-opt",
        help: "Swift: messages with protoc-gen-swift and a client with trevrpc-swift, built in",
        opt_help: "Swift option: Visibility and ProtoPathModuleMappings go to both generators, and \
                   the others to protoc-gen-swift",
        plan: |options| Ok(plan_swift(options)),
    },
    Language {
        name: "erlang",
        alias: None,
        opt_flag: "erlang-opt",
        help: "Erlang: services with trevrpc-erlang, built in, and gpb's messages with \
               protoc-gen-trevrpc-erlang",
        opt_help: "Erlang option, such as msg_format=records, which goes to both generators",
        plan: |options| Ok(plan_erlang(options)),
    },
    Language {
        name: "gleam",
        alias: None,
        opt_flag: "gleam-opt",
        help: "Gleam: types, shims and services with trevrpc-gleam, built in, and gpb's modules \
               with protoc-gen-trevrpc-gleam",
        opt_help: "Gleam option, which goes to both generators; they take none",
        plan: |options| Ok(plan_gleam(options)),
    },
    Language {
        name: "elixir",
        alias: None,
        opt_flag: "elixir-opt",
        help: "Elixir: services with trevrpc-elixir, built in, and gpb's messages with \
               protoc-gen-trevrpc-elixir",
        opt_help: "Elixir option, such as module_prefix=MyApp.Rpc, which goes to both \
                   generators",
        plan: |options| Ok(plan_elixir(options)),
    },
];

/// The key of an option, before its `=`.
fn key(option: &str) -> &str {
    option.split_once('=').map_or(option, |(key, _)| key)
}

/// Splits `options` between two generators: `shared` keys go to both, `second` keys to the
/// second, and the others to the first.
fn split(
    options: &[String],
    shared: impl Fn(&str) -> bool,
    second: impl Fn(&str) -> bool,
) -> (Vec<String>, Vec<String>) {
    let (mut first_options, mut second_options) = (Vec::new(), Vec::new());
    for option in options {
        let key = key(option);
        if shared(key) {
            first_options.push(option.clone());
            second_options.push(option.clone());
        } else if second(key) {
            second_options.push(option.clone());
        } else {
            first_options.push(option.clone());
        }
    }
    (first_options, second_options)
}

fn plan_go(options: &[String]) -> Plan {
    // protogen, which both generators build on, takes these: they place the output, which must
    // agree.
    let (mut messages, mut services) = split(
        options,
        |key| matches!(key, "paths" | "module") || key.starts_with('M'),
        |key| matches!(key, "runtime_import" | "file_suffix" | "service_prefix"),
    );
    // protoc-gen-trevrpc-go writes files beside their protos without paths or module, and
    // protoc-gen-go under their import paths, so both get protoc-gen-trevrpc-go's default.
    if !options
        .iter()
        .any(|option| matches!(key(option), "paths" | "module"))
    {
        messages.insert(0, "paths=source_relative".to_owned());
        services.insert(0, "paths=source_relative".to_owned());
    }
    vec![(GO, messages), (TREVRPC_GO, services)]
}

fn plan_rust(options: &[String]) -> Result<Plan, String> {
    let mut messages_plugin = PROST;
    for option in options {
        if key(option) == "codec" {
            messages_plugin = match option.split_once('=').map(|(_, value)| value) {
                Some("prost") => PROST,
                Some("buffa") => BUFFA,
                _ => {
                    return Err(format!(
                        "unknown Rust option {option:?}: expected codec=prost or codec=buffa"
                    ));
                }
            };
        }
    }
    // The services' generator takes every option but extern_path's, which both take.
    let (messages, services) = split(options, |key| key == "extern_path", |_| true);
    Ok(vec![(messages_plugin, messages), (TREVRPC_RUST, services)])
}

fn plan_js(options: &[String]) -> Result<Plan, String> {
    let mut codecs = false;
    let mut messages = Vec::new();
    let mut shared = Vec::new();
    for option in options {
        match option.as_str() {
            "codecs" | "codecs=true" => codecs = true,
            "codecs=false" => codecs = false,
            _ if key(option) == "codecs" => {
                return Err(format!(
                    "unknown JavaScript option {option:?}: expected codecs, codecs=true or \
                     codecs=false"
                ));
            }
            // protoc-gen-es's own options, which trevrpc-js refuses.
            _ if matches!(
                key(option),
                "json_types" | "valid_types" | "erasable_syntax"
            ) =>
            {
                messages.push(option.clone());
            }
            // trevrpc-js takes protoplugin's options, which protoc-gen-es takes too, and which
            // must match.
            _ => {
                messages.push(option.clone());
                shared.push(option.clone());
            }
        }
    }
    let mut plan = vec![(ES, messages)];
    if codecs {
        plan.push((TREVRPC_JS, shared));
    }
    Ok(plan)
}

fn plan_kotlin(options: &[String]) -> Plan {
    let (messages, client) = split(
        options,
        |_| false,
        |key| matches!(key, "runtime_package" | "file_suffix" | "paths"),
    );
    vec![(JAVA, messages), (TREVRPC_KOTLIN, client)]
}

fn plan_python(options: &[String]) -> Plan {
    // trevrpc-py takes only the options of protobuf-py's plugin framework, which protoc-gen-py
    // takes too: escape_module_with_hash and map_imports name the messages' modules, which must
    // agree, and no_fmt_off the files' preamble.
    let (messages, client) = split(
        options,
        |key| {
            matches!(
                key,
                "escape_module_with_hash" | "map_imports" | "no_fmt_off"
            )
        },
        |_| false,
    );
    vec![(PY, messages), (TREVRPC_PY, client)]
}

fn plan_swift(options: &[String]) -> Plan {
    // trevrpc-swift names message types, and imports their modules, as protoc-gen-swift does.
    let (messages, client) = split(
        options,
        |key| matches!(key, "Visibility" | "ProtoPathModuleMappings"),
        |_| false,
    );
    vec![(SWIFT, messages), (TREVRPC_SWIFT, client)]
}

/// The generators of a language whose plugin writes services and gpb's message modules: the
/// generator of its services, then the plugin's half that writes the messages, which takes the
/// same options and `messages_only`. Both run the same checks, so either fails alike; the
/// services' generator runs first, whose error `trevrpc` reports alone (see
/// [`Plugin::completes`]).
fn messages_only(services: Plugin, messages: Plugin, options: &[String]) -> Plan {
    vec![
        (services, options.to_vec()),
        (messages, messages_only_options(options)),
    ]
}

/// The options of the half of a plugin that writes gpb's message modules: those of the built-in
/// generator it completes, and `messages_only`.
pub fn messages_only_options(options: &[String]) -> Vec<String> {
    let mut messages_options = options.to_vec();
    messages_options.push("messages_only".to_owned());
    messages_options
}

fn plan_erlang(options: &[String]) -> Plan {
    messages_only(TREVRPC_ERLANG, TREVRPC_ERLANG_MESSAGES, options)
}

fn plan_gleam(options: &[String]) -> Plan {
    messages_only(TREVRPC_GLEAM, TREVRPC_GLEAM_MESSAGES, options)
}

fn plan_elixir(options: &[String]) -> Plan {
    messages_only(TREVRPC_ELIXIR, TREVRPC_ELIXIR_MESSAGES, options)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(language: &str, options: &[&str]) -> Vec<(&'static str, Vec<String>)> {
        let options: Vec<String> = options.iter().map(|option| (*option).to_owned()).collect();
        LANGUAGES
            .iter()
            .find(|candidate| candidate.name == language)
            .unwrap()
            .plan(&options)
            .unwrap()
            .into_iter()
            .map(|(plugin, options)| (plugin.name, options))
            .collect()
    }

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    #[test]
    fn go_options_go_to_the_generators_that_take_them() {
        assert_eq!(
            plan(
                "go",
                &[
                    "paths=source_relative",
                    "Mfoo.proto=example.com/foo",
                    "service_prefix=X",
                    "annotate_code"
                ]
            ),
            [
                (
                    "go",
                    strings(&[
                        "paths=source_relative",
                        "Mfoo.proto=example.com/foo",
                        "annotate_code"
                    ])
                ),
                (
                    "trevrpc-go",
                    strings(&[
                        "paths=source_relative",
                        "Mfoo.proto=example.com/foo",
                        "service_prefix=X"
                    ])
                ),
            ]
        );
    }

    /// protoc-gen-go's old `import_path`, which neither generator takes any more, goes to
    /// protoc-gen-go alone, which reports it, rather than to trevrpc-go as a protogen option.
    #[test]
    fn go_import_path_goes_to_the_messages_generator_only() {
        assert_eq!(
            plan("go", &["paths=import", "import_path=example.com/x"]),
            [
                (
                    "go",
                    strings(&["paths=import", "import_path=example.com/x"])
                ),
                ("trevrpc-go", strings(&["paths=import"])),
            ]
        );
    }

    #[test]
    fn go_files_go_beside_their_protos_unless_told_otherwise() {
        assert_eq!(
            plan("go", &[]),
            [
                ("go", strings(&["paths=source_relative"])),
                ("trevrpc-go", strings(&["paths=source_relative"]))
            ]
        );
        assert_eq!(
            plan("go", &["module=example.com/app"]),
            [
                ("go", strings(&["module=example.com/app"])),
                ("trevrpc-go", strings(&["module=example.com/app"]))
            ]
        );
    }

    #[test]
    fn rust_codec_picks_the_messages_generator() {
        assert_eq!(
            plan(
                "rust",
                &["codec=buffa", "extern_path=.a=::a", "runtime_path=::t"]
            ),
            [
                ("buffa", strings(&["extern_path=.a=::a"])),
                (
                    "trevrpc-rust",
                    strings(&["codec=buffa", "extern_path=.a=::a", "runtime_path=::t"])
                ),
            ]
        );
        assert_eq!(
            plan("rust", &[]).first().map(|(name, _)| *name),
            Some("prost")
        );
        assert!(LANGUAGES[1].plan(&strings(&["codec=json"])).is_err());
    }

    #[test]
    fn js_codecs_are_opt_in_and_share_the_options() {
        assert_eq!(
            plan("js", &["target=ts"]),
            [("es", strings(&["target=ts"]))]
        );
        assert_eq!(
            plan("js", &["codecs", "target=ts"]),
            [
                ("es", strings(&["target=ts"])),
                ("trevrpc-js", strings(&["target=ts"]))
            ]
        );
        // protoc-gen-es's own options go to it alone.
        assert_eq!(
            plan(
                "js",
                &[
                    "codecs",
                    "json_types=true",
                    "valid_types=legacy_required",
                    "target=ts"
                ]
            ),
            [
                (
                    "es",
                    strings(&[
                        "json_types=true",
                        "valid_types=legacy_required",
                        "target=ts"
                    ])
                ),
                ("trevrpc-js", strings(&["target=ts"]))
            ]
        );
    }

    /// The options of protobuf-py's plugin framework go to both generators, so that the client
    /// imports the messages from the modules protoc-gen-py writes them to.
    #[test]
    fn python_framework_options_go_to_both_generators() {
        assert_eq!(
            plan(
                "python",
                &[
                    "init_files=false",
                    "map_imports=lib/**:vendor",
                    "escape_module_with_hash"
                ]
            ),
            [
                (
                    "py",
                    strings(&[
                        "init_files=false",
                        "map_imports=lib/**:vendor",
                        "escape_module_with_hash"
                    ])
                ),
                (
                    "trevrpc-py",
                    strings(&["map_imports=lib/**:vendor", "escape_module_with_hash"])
                )
            ]
        );
    }

    #[test]
    fn kotlin_lite_goes_to_java() {
        assert_eq!(
            plan("kotlin", &["lite", "paths=source_relative"]),
            [
                ("java", strings(&["lite"])),
                ("trevrpc-kotlin", strings(&["paths=source_relative"]))
            ]
        );
    }

    #[test]
    fn swift_module_mappings_and_visibility_go_to_both_generators() {
        assert_eq!(
            plan(
                "swift",
                &[
                    "Visibility=Public",
                    "ProtoPathModuleMappings=mappings.txt",
                    "FileNaming=DropPath"
                ]
            ),
            [
                (
                    "swift",
                    strings(&[
                        "Visibility=Public",
                        "ProtoPathModuleMappings=mappings.txt",
                        "FileNaming=DropPath"
                    ])
                ),
                (
                    "trevrpc-swift",
                    strings(&["Visibility=Public", "ProtoPathModuleMappings=mappings.txt"])
                )
            ]
        );
    }

    /// The built-in services' generator, then the plugin's half that writes gpb's messages, with
    /// the same options and `messages_only`.
    #[test]
    fn erlang_options_go_to_both_halves() {
        assert_eq!(
            plan("erlang", &["msg_format=records"]),
            [
                ("trevrpc-erlang", strings(&["msg_format=records"])),
                (
                    "trevrpc-erlang-messages",
                    strings(&["msg_format=records", "messages_only"])
                )
            ]
        );
        assert_eq!(
            plan("gleam", &[]),
            [
                ("trevrpc-gleam", strings(&[])),
                ("trevrpc-gleam-messages", strings(&["messages_only"]))
            ]
        );
    }
}

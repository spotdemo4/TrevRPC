use std::fs;
use std::path::Path;

use super::*;
use crate::config;

/// The schema, compiled to check files with.
pub fn validator() -> jsonschema::Validator {
    jsonschema::validator_for(&schema()).unwrap()
}

/// Whether the schema accepts the `trevrpc.toml` text `source`.
pub fn accepts(validator: &jsonschema::Validator, source: &str) -> bool {
    let table: toml::Table = source.parse().unwrap();
    validator.is_valid(&serde_json::to_value(&table).unwrap())
}

/// `cli/trevrpc.schema.json`, which editors fetch from the main branch, is the schema the code
/// makes, however `nix fmt` lays it out. `TREVRPC_BLESS=1` writes it again.
#[test]
fn the_committed_schema_is_the_one_the_code_makes() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("trevrpc.schema.json");
    if std::env::var_os("TREVRPC_BLESS").is_some() {
        fs::write(&path, text()).unwrap();
    }
    let committed: Option<serde_json::Value> = fs::read_to_string(&path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok());
    assert!(
        committed.as_ref() == Some(&schema()),
        "{} differs from the schema the code makes: run the test again with TREVRPC_BLESS=1, \
         then nix fmt",
        path.display()
    );
    assert!(URL.ends_with("/cli/trevrpc.schema.json"));
}

/// The schema accepts what the file's reader does: every setting, and every key of every
/// language.
#[test]
fn the_schema_accepts_what_the_file_takes() {
    let validator = validator();
    let mut sources = vec![
        r#"
version = "v1.14.1"
inputs = ["proto"]
includes = ["vendor"]
descriptor_set_out = "gen/schema.binpb"
protoc = "bin/protoc"
deps = [
  "buf.build/googleapis/googleapis",
  { git = "https://github.com/acme/schemas", ref = "v1.0.0", path = "proto" },
]

[go]
out = "gen/go"
module = "example.com/app/gen"
opt = ["annotate_code", "default_api_level=API_OPAQUE"]

[go.import_paths]
"foo.proto" = "example.com/foo"

[go.trevrpc-go]
opt = ["file_suffix=.rpc.go"]
path = "bin/protoc-gen-trevrpc-go"

[py]
out = "gen/py"

[[plugin]]
name = "cpp"
out = "gen/cpp"
opt = ["lite"]
path = "bin/protoc-gen-cpp"
scope = "imports"
"#
        .to_owned(),
    ];
    for language in &LANGUAGES {
        let mut table = toml::Table::new();
        table.insert("out".to_owned(), toml::Value::String("gen".to_owned()));
        for key in language.keys {
            let value = match key.value {
                Value::Text | Value::Path => toml::Value::String("x".to_owned()),
                Value::Flag => toml::Value::Boolean(true),
                Value::Choice(choices) => {
                    toml::Value::String((*choices.last().unwrap()).to_owned())
                }
                Value::List => toml::Value::Array(vec![toml::Value::String("a".to_owned())]),
                Value::Map => toml::Value::Table(toml::Table::from_iter([(
                    "a.proto".to_owned(),
                    toml::Value::String("b".to_owned()),
                )])),
            };
            table.insert(key.name.to_owned(), value);
        }
        for generator in language.generators {
            table.insert(
                generator.name.to_owned(),
                toml::Value::Table(toml::Table::from_iter([(
                    "path".to_owned(),
                    toml::Value::String("bin/x".to_owned()),
                )])),
            );
        }
        let file = toml::Table::from_iter([(language.name.to_owned(), toml::Value::Table(table))]);
        sources.push(toml::to_string(&file).unwrap());
    }
    for source in &sources {
        assert!(
            config::parse(source, Path::new("/p")).is_ok(),
            "the file refuses:\n{source}"
        );
        assert!(accepts(&validator, source), "the schema refuses:\n{source}");
    }
}

/// The schema refuses the mistakes the file's reader does that a schema can tell.
#[test]
fn the_schema_refuses_what_the_file_refuses() {
    let validator = validator();
    for source in [
        "inptus = [\"proto\"]",
        "version = \"latest\"",
        "[generators.trevrpc-go]\nopt = []",
        "[go]\nouts = \"gen\"",
        "[go.trevrpc-rust]\nopt = []",
        "[go.trevrpc-go]\nopts = []",
        "[js]\ncodecs = \"yes\"",
        "[rust]\ncodec = \"protobuf\"",
        "[go]\nmodule = \"a,b\"",
        "[go.import_paths]\n\"a.proto\" = 1",
        "[go]\nopt = [\"paths=import\"]",
        "[go]\nopt = [\"annotate_code,paths=import\"]",
        "[go]\nopt = [\"Ma.proto=x\"]",
        "[rust]\nopt = [\"extern_path=.a=::a\"]",
        "[[plugin]]\nname = \"cpp\"\nout = \"x\"\nscope = \"every\"",
        "[[plugin]]\nname = \"cpp\"\nout = \"x\"\nouts = \"y\"",
        "[[plugin]]\nname = \"cpp\"",
        "deps = [{ git = \"x\" }]",
        "deps = [1]",
    ] {
        assert!(
            config::parse(source, Path::new("/p")).is_err(),
            "the file takes:\n{source}"
        );
        assert!(!accepts(&validator, source), "the schema takes:\n{source}");
    }
}

#[test]
fn the_directive_names_the_schema() {
    assert_eq!(directive(), format!("#:schema {URL}"));
}

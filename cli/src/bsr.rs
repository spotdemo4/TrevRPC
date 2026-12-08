//! A client of the buf Schema Registry's module API (`buf.registry.module.v1`), over the Connect
//! protocol's JSON encoding: the dependency graphs of modules, their names, and their files.
//!
//! Requests carry `BUF_TOKEN`, as buf's do: `token@registry` entries separated by commas, or a
//! token alone, which is `buf.build`'s only. The registry of a module comes from `trevrpc.toml` and
//! `trevrpc.lock`, which a change to a repository can point anywhere, so a token is only ever sent
//! to the registry it names. `TREVRPC_BSR_URL` replaces `https://<registry>` for every registry,
//! with `{registry}` in it replaced by the registry, which the tests point at a local server.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::output::relative_path;

/// A reference to a module: `registry/owner/module`, and a label or commit after a `:`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModuleRef {
    pub registry: String,
    pub owner: String,
    pub module: String,
    pub reference: Option<String>,
}

impl ModuleRef {
    pub fn parse(value: &str) -> Result<Self, String> {
        let (name, reference) = match value.split_once(':') {
            Some((name, reference)) if !reference.is_empty() => (name, Some(reference.to_owned())),
            Some(_) => {
                return Err(format!(
                    "invalid dependency {value:?}: nothing after its ':'"
                ));
            }
            None => (value, None),
        };
        let parts: Vec<&str> = name.split('/').collect();
        match parts.as_slice() {
            [registry, owner, module]
                if is_registry(registry) && !owner.is_empty() && !module.is_empty() =>
            {
                Ok(Self {
                    registry: (*registry).to_owned(),
                    owner: (*owner).to_owned(),
                    module: (*module).to_owned(),
                    reference,
                })
            }
            _ => Err(format!(
                "invalid dependency {value:?}: expected registry/owner/module, such as \
                 buf.build/googleapis/googleapis, with an optional :label or :commit"
            )),
        }
    }

    /// `registry/owner/module`.
    pub fn name(&self) -> String {
        format!("{}/{}/{}", self.registry, self.owner, self.module)
    }
}

/// A commit of a module.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Commit {
    pub id: String,
    pub owner_id: String,
    pub module_id: String,
    digest: Digest,
}

#[derive(Debug, Clone, Deserialize)]
struct Digest {
    #[serde(rename = "type")]
    kind: String,
    value: String,
}

impl Commit {
    /// The commit's b5 digest, as `b5:<hex>`.
    pub fn b5(&self) -> Result<String, String> {
        if self.digest.kind != "DIGEST_TYPE_B5" {
            return Err(format!(
                "commit {} has a {} digest, not a b5 one",
                self.id, self.digest.kind
            ));
        }
        let value = base64::engine::general_purpose::STANDARD
            .decode(&self.digest.value)
            .map_err(|error| format!("commit {} has an invalid digest: {error}", self.id))?;
        Ok(format!("b5:{}", crate::digest::hex(&value)))
    }
}

/// A dependency graph: a commit per module.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Graph {
    #[serde(default)]
    pub commits: Vec<Commit>,
    /// The registries of the commits of other registries, which federation adds.
    #[serde(default)]
    registry_commit_ids: Vec<RegistryCommitId>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RegistryCommitId {
    commit_id: String,
    registry: String,
}

impl Graph {
    /// The registry of `commit`: `queried`, which returned the graph, unless federation names
    /// another, which must be a host name, as it goes into URLs, module names and the cache.
    pub fn registry_of<'a>(&'a self, commit: &str, queried: &'a str) -> Result<&'a str, String> {
        match self
            .registry_commit_ids
            .iter()
            .find(|entry| entry.commit_id == commit)
        {
            None => Ok(queried),
            Some(entry) if is_registry(&entry.registry) => Ok(&entry.registry),
            Some(entry) => Err(format!(
                "{queried}: commit {commit} is of an invalid registry {:?}",
                entry.registry
            )),
        }
    }
}

/// The most a response other than a download may be.
const RESPONSE_LIMIT: u64 = 16 << 20;
/// The most a download, a module's files in base64, may be.
const DOWNLOAD_LIMIT: u64 = 256 << 20;

/// A client of the registries' APIs.
pub struct Client {
    agent: ureq::Agent,
    /// The token of each registry.
    tokens: BTreeMap<String, String>,
    base_url: Option<String>,
}

impl Client {
    pub fn new() -> Self {
        let tls = ureq::tls::TlsConfig::builder()
            .provider(ureq::tls::TlsProvider::Rustls)
            .root_certs(ureq::tls::RootCerts::WebPki)
            .unversioned_rustls_crypto_provider(Arc::new(rind_rustls::default_provider()))
            .build();
        let agent = ureq::Agent::config_builder()
            .tls_config(tls)
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(120)))
            .user_agent(concat!("trevrpc/", env!("CARGO_PKG_VERSION")))
            .build()
            .new_agent();
        let tokens = parse_tokens(std::env::var("BUF_TOKEN").ok().as_deref());
        Self {
            agent,
            tokens,
            base_url: std::env::var("TREVRPC_BSR_URL").ok(),
        }
    }

    /// Calls `method` of `service` of `registry` with the JSON `request`, reading at most `limit`
    /// bytes of its response.
    fn call<T: DeserializeOwned>(
        &self,
        registry: &str,
        (service, method): (&str, &str),
        request: &Value,
        limit: u64,
    ) -> Result<T, String> {
        let base = self.base_url.as_ref().map_or_else(
            || format!("https://{registry}"),
            |url| url.replace("{registry}", registry),
        );
        let url = format!("{}/{service}/{method}", base.trim_end_matches('/'));
        let mut call = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Connect-Protocol-Version", "1");
        if let Some(token) = self.tokens.get(registry) {
            call = call.header("Authorization", &format!("Bearer {token}"));
        }
        let mut response = call
            .send(request.to_string())
            .map_err(|error| format!("{registry}: {method}: {error}"))?;
        let status = response.status();
        let body = response
            .body_mut()
            .with_config()
            .limit(limit)
            .read_to_vec()
            .map_err(|error| format!("{registry}: {method}: {error}"))?;
        if !status.is_success() {
            // A Connect error: {"code": ..., "message": ...}.
            let error: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let field = |name: &str| error.get(name).and_then(Value::as_str);
            let code = field("code").unwrap_or("unknown");
            let message = field("message").unwrap_or_default();
            let hint = if code == "unauthenticated" || code == "permission_denied" {
                "; set BUF_TOKEN to a token of the registry"
            } else {
                ""
            };
            return Err(format!(
                "{registry}: {method}: {status} {code}: {message}{hint}"
            ));
        }
        serde_json::from_slice(&body)
            .map_err(|error| format!("{registry}: {method}: invalid response: {error}"))
    }

    /// The graph of `modules` of `registry` and of everything they depend on, with one commit per
    /// module: that of each reference, or of its module's default label.
    pub fn graph(&self, registry: &str, modules: &[ModuleRef]) -> Result<Graph, String> {
        let refs: Vec<Value> = modules
            .iter()
            .map(|module| {
                let name = match &module.reference {
                    Some(reference) => {
                        json!({"owner": module.owner, "module": module.module, "ref": reference})
                    }
                    None => json!({"owner": module.owner, "module": module.module}),
                };
                json!({ "name": name })
            })
            .collect();
        self.get_graph(registry, &refs)
    }

    /// The graph of `commit` and of everything it was pushed with.
    pub fn commit_graph(&self, registry: &str, commit: &str) -> Result<Graph, String> {
        self.get_graph(registry, &[json!({ "id": commit })])
    }

    fn get_graph(&self, registry: &str, refs: &[Value]) -> Result<Graph, String> {
        #[derive(Deserialize)]
        struct Response {
            graph: Graph,
        }
        let graph = self
            .call::<Response>(
                registry,
                ("buf.registry.module.v1.GraphService", "GetGraph"),
                &json!({ "resourceRefs": refs }),
                RESPONSE_LIMIT,
            )?
            .graph;
        Ok(graph)
    }

    /// The names, `registry/owner/module`, of the modules of `commits`, which are `registry`'s,
    /// by module ID.
    pub fn module_names(
        &self,
        registry: &str,
        commits: &[&Commit],
    ) -> Result<HashMap<String, String>, String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Module {
            id: String,
            name: String,
            owner_id: String,
        }
        #[derive(Deserialize)]
        struct Modules {
            modules: Vec<Module>,
        }
        #[derive(Deserialize)]
        struct Named {
            id: String,
            name: String,
        }
        #[derive(Deserialize)]
        struct Owner {
            user: Option<Named>,
            organization: Option<Named>,
        }
        #[derive(Deserialize)]
        struct Owners {
            owners: Vec<Owner>,
        }

        let mut module_ids: Vec<&str> = commits
            .iter()
            .map(|commit| commit.module_id.as_str())
            .collect();
        module_ids.sort_unstable();
        module_ids.dedup();
        let mut owner_ids: Vec<&str> = commits
            .iter()
            .map(|commit| commit.owner_id.as_str())
            .collect();
        owner_ids.sort_unstable();
        owner_ids.dedup();
        let ids = |ids: &[&str]| ids.iter().map(|id| json!({ "id": id })).collect::<Vec<_>>();

        let modules = self.call::<Modules>(
            registry,
            ("buf.registry.module.v1.ModuleService", "GetModules"),
            &json!({ "moduleRefs": ids(&module_ids) }),
            RESPONSE_LIMIT,
        )?;
        let owners: HashMap<String, String> = self
            .call::<Owners>(
                registry,
                ("buf.registry.owner.v1.OwnerService", "GetOwners"),
                &json!({ "ownerRefs": ids(&owner_ids) }),
                RESPONSE_LIMIT,
            )?
            .owners
            .into_iter()
            .filter_map(|owner| owner.user.or(owner.organization))
            .map(|owner| (owner.id, owner.name))
            .collect();
        modules
            .modules
            .into_iter()
            .map(|module| {
                let owner = owners.get(&module.owner_id).ok_or_else(|| {
                    format!(
                        "{registry}: no owner {} of module {}",
                        module.owner_id, module.id
                    )
                })?;
                Ok((module.id, format!("{registry}/{owner}/{}", module.name)))
            })
            .collect()
    }

    /// The files of `commit`: its `.proto` files, license and documentation, by path.
    pub fn download(&self, registry: &str, commit: &str) -> Result<Vec<(String, Vec<u8>)>, String> {
        #[derive(Deserialize)]
        struct File {
            path: String,
            #[serde(default)]
            content: String,
        }
        #[derive(Deserialize)]
        struct Content {
            #[serde(default)]
            files: Vec<File>,
        }
        #[derive(Deserialize)]
        struct Response {
            contents: Vec<Content>,
        }
        let response = self.call::<Response>(
            registry,
            ("buf.registry.module.v1.DownloadService", "Download"),
            &json!({ "values": [{ "resourceRef": { "id": commit } }] }),
            DOWNLOAD_LIMIT,
        )?;
        let content = response
            .contents
            .into_iter()
            .next()
            .ok_or_else(|| format!("{registry}: Download: no content for commit {commit}"))?;
        content
            .files
            .into_iter()
            .map(|file| {
                // A path from the registry must stay in the module's directory.
                relative_path(&file.path)
                    .map_err(|error| format!("{registry}: commit {commit}: {error}"))?;
                let content = base64::engine::general_purpose::STANDARD
                    .decode(&file.content)
                    .map_err(|error| {
                        format!("{registry}: commit {commit}: {}: {error}", file.path)
                    })?;
                Ok((file.path, content))
            })
            .collect()
    }
}

/// Whether `registry` is a host name, with an optional port: what goes into
/// `https://<registry>`.
fn is_registry(registry: &str) -> bool {
    let (host, port) = match registry.rsplit_once(':') {
        Some((host, port)) => (host, Some(port)),
        None => (registry, None),
    };
    let valid_port = port.is_none_or(|port| {
        !port.is_empty() && port.len() <= 5 && port.bytes().all(|byte| byte.is_ascii_digit())
    });
    let valid_label = |label: &str| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            && !label.starts_with('-')
            && !label.ends_with('-')
    };
    valid_port && !host.is_empty() && host.len() <= 253 && host.split('.').all(valid_label)
}

/// `BUF_TOKEN`: `token@registry` entries separated by commas, or a token alone, which is
/// `buf.build`'s.
fn parse_tokens(value: Option<&str>) -> BTreeMap<String, String> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return BTreeMap::new();
    };
    if !value.contains('@') {
        return BTreeMap::from([("buf.build".to_owned(), value.to_owned())]);
    }
    value
        .split(',')
        .filter_map(|entry| entry.trim().rsplit_once('@'))
        .map(|(token, registry)| (registry.to_owned(), token.to_owned()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_references_name_a_registry_owner_module_and_ref() {
        assert_eq!(
            ModuleRef::parse("buf.build/bufbuild/protovalidate:v1.1.0").unwrap(),
            ModuleRef {
                registry: "buf.build".to_owned(),
                owner: "bufbuild".to_owned(),
                module: "protovalidate".to_owned(),
                reference: Some("v1.1.0".to_owned()),
            }
        );
        assert_eq!(
            ModuleRef::parse("buf.build/googleapis/googleapis")
                .unwrap()
                .name(),
            "buf.build/googleapis/googleapis"
        );
        for invalid in [
            "buf.build@evil/a/b",
            "host?x/a/b",
            "googleapis/googleapis",
            "buf.build/a/b/c",
            "buf.build//b",
            "buf.build/a/b:",
        ] {
            assert!(ModuleRef::parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn registries_are_host_names_with_an_optional_port() {
        for valid in ["buf.build", "buf.example.com", "localhost:8080", "a-b.c"] {
            assert!(is_registry(valid), "{valid}");
        }
        for invalid in [
            "",
            "host@evil",
            "host?x",
            "host/x",
            "-a.b",
            "a..b",
            "host:",
            "host:123456",
        ] {
            assert!(!is_registry(invalid), "{invalid}");
        }
    }

    #[test]
    fn a_token_goes_only_to_the_registry_it_names() {
        assert_eq!(parse_tokens(None), BTreeMap::new());
        // A token alone is buf.build's, and no other registry's: a dependency on another
        // registry, which anyone can add to trevrpc.toml, must not receive it.
        let tokens = parse_tokens(Some("abc"));
        assert_eq!(tokens.get("buf.build").map(String::as_str), Some("abc"));
        assert_eq!(tokens.get("evil.example"), None);
        assert_eq!(
            parse_tokens(Some("a@buf.build, b@buf.example.com")),
            BTreeMap::from([
                ("buf.build".to_owned(), "a".to_owned()),
                ("buf.example.com".to_owned(), "b".to_owned())
            ])
        );
    }

    #[test]
    fn commits_give_their_b5_digest_in_hex() {
        let commit: Commit = serde_json::from_value(json!({
            "id": "c", "ownerId": "o", "moduleId": "m",
            "digest": {"type": "DIGEST_TYPE_B5", "value": "AAH/"}
        }))
        .unwrap();
        assert_eq!(commit.b5().unwrap(), "b5:0001ff");
    }
}

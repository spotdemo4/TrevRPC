//! The request the validation scenarios send, and the `ValidationBench` methods each
//! `--validation` value calls; see `bench/README.md`. The validation microbenchmarks share it.

use trevrpc::client::RequestCheck;
use trevrpc_protovalidate::Validator;

use crate::proto::{BenchRequest, DESCRIPTOR_SET, validation_bench_paths};

/// Which rules the request type of the `ValidationBench` methods a validation scenario calls
/// carries. Every request type has `BenchRequest`'s encoding, so each sends a `BenchRequest`,
/// and only the server's work differs between them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Validation {
    /// `BenchRequest`, which has no rules.
    None,
    /// `StandardBenchRequest`, which has standard rules only.
    Standard,
    /// `CelBenchRequest`, which has the same standard rules and CEL rules.
    Cel,
}

impl Validation {
    pub const ALL: [Self; 3] = [Self::None, Self::Standard, Self::Cel];

    pub fn parse(name: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|validation| validation.name() == name)
            .ok_or_else(|| format!("unknown --validation {name:?}, want none, standard or cel"))
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Standard => "standard",
            Self::Cel => "cel",
        }
    }

    pub const fn unary_path(self) -> &'static str {
        match self {
            Self::None => validation_bench_paths::UNARY,
            Self::Standard => validation_bench_paths::STANDARD_UNARY,
            Self::Cel => validation_bench_paths::CEL_UNARY,
        }
    }

    pub const fn client_stream_path(self) -> &'static str {
        match self {
            Self::None => validation_bench_paths::CLIENT_STREAM,
            Self::Standard => validation_bench_paths::STANDARD_CLIENT_STREAM,
            Self::Cel => validation_bench_paths::CEL_CLIENT_STREAM,
        }
    }

    /// The full name of the request type of the rule set's methods, whose rules a client checks
    /// with `--client-validation on`, or `None` for a type without rules: as in a generated
    /// client with `with_validation()`, a method whose request type has no rules is not checked.
    const fn rules_type(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Standard => Some("trevrpc.interop.v1.StandardBenchRequest"),
            Self::Cel => Some("trevrpc.interop.v1.CelBenchRequest"),
        }
    }

    /// The check of the requests of this rule set's methods that a client with request validation
    /// makes before it sends them, which `with_validation()` of a generated client passes to
    /// `Call::request_check`: the encoded request against the rules of the rule set's own request
    /// type, with the engine and rules of the server's check. The requests are `BenchRequest`s
    /// with the same encoding. `None` when the request type has no rules.
    ///
    /// Compiles the rules, which a run does once, so it shares the check between its workers.
    pub fn request_check(self) -> Option<RequestCheck> {
        let rules_type = self.rules_type()?;
        Some(
            Validator::from_descriptor_set(DESCRIPTOR_SET)
                .message(rules_type)
                .request_check(),
        )
    }
}

/// Whether the validation scenarios check each request before sending it, with
/// `--client-validation`; see `bench/README.md`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClientValidation {
    /// The requests go out unchecked, and the server alone checks them.
    #[default]
    Off,
    /// The client checks each request against the rules of its rule set first.
    On,
}

impl ClientValidation {
    pub fn parse(name: &str) -> Result<Self, String> {
        match name {
            "off" => Ok(Self::Off),
            "on" => Ok(Self::On),
            _ => Err(format!(
                "unknown --client-validation {name:?}, want off or on"
            )),
        }
    }

    pub const fn name(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::On => "on",
        }
    }

    pub const fn is_on(self) -> bool {
        matches!(self, Self::On)
    }
}

/// The request the validation scenarios send: values that keep every rule of
/// `StandardBenchRequest` and `CelBenchRequest`, and the payload in `message`. The Go client
/// sends the same values.
pub fn bench_request(message: String) -> BenchRequest {
    BenchRequest {
        request_id: "0b6e8f3c-2d4a-4e7b-9c1f-5a8d7e6b3c20".to_owned(),
        email: "alice@example.com".to_owned(),
        region: "eu-west-1".to_owned(),
        quantity: 3,
        tags: vec![
            "checkout".to_owned(),
            "mobile".to_owned(),
            "beta".to_owned(),
        ],
        start_ms: 1_790_000_000_000,
        end_ms: 1_790_000_060_000,
        message,
    }
}

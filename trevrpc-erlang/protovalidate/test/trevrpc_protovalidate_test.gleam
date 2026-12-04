import gleam/dynamic
import gleam/option.{None, Some}
import trevrpc/protovalidate
import trevrpc/status
import trevrpc/violations

/// Runs this module's tests. gleeunit.main() would run every module in test/,
/// the package's eunit tests too, which rebar3 runs.
pub fn main() -> Nil {
  run_tests()
}

@external(erlang, "trevrpc_protovalidate_test_ffi", "run_tests")
fn run_tests() -> Nil

@external(erlang, "trevrpc_protovalidate_test_ffi", "descriptor_set")
fn descriptor_set(proto: String) -> BitArray

pub fn check_test() {
  let assert Ok(validator) = protovalidate.new([descriptor_set("rules.proto")])
  let assert Some(check) = validator("test.v1.Validated")
  let assert Ok(Nil) = check(dynamic.nil(), <<10, 2, "ok":utf8>>)

  let assert Error(invalid) = check(dynamic.nil(), <<>>)
  assert invalid.code == status.InvalidArgument
  let assert Ok([violation]) = violations.from_status(invalid)
  assert violation.rule_id == "string.min_len"
  assert violations.to_string(violation)
    == "message: must be at least 1 characters"

  let assert Error(forbidden) =
    check(dynamic.nil(), <<10, 9, "forbidden":utf8>>)
  let assert Ok([violation]) = violations.from_status(forbidden)
  assert violation.rule_id == "message.not_forbidden"
  assert violation.field == []
}

/// A message that does not decode cannot be checked.
pub fn malformed_message_test() {
  let assert Ok(validator) = protovalidate.new([descriptor_set("rules.proto")])
  let assert Some(check) = validator("test.v1.Validated")
  let assert Error(failed) = check(dynamic.nil(), <<10, 5, "a":utf8>>)
  assert failed.code == status.Internal
}

/// A type without rules, directly or in a message it holds, is not checked.
pub fn plain_test() {
  let assert Ok(validator) = protovalidate.new([descriptor_set("rules.proto")])
  let assert None = validator("test.v1.Plain")
  let assert None = validator("test.v1.PlainHolder")
  let assert Some(_) = validator("test.v1.Holder")
}

/// A type the descriptor sets do not have is not checked.
pub fn unknown_type_test() {
  let assert Ok(validator) = protovalidate.new([descriptor_set("rules.proto")])
  let assert None = validator("test.v1.Missing")
}

pub fn bad_descriptor_set_test() {
  let assert Error(_) = protovalidate.new([<<"garbage":utf8>>])
}

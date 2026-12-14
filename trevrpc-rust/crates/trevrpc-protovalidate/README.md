# trevrpc-protovalidate

[protovalidate](https://github.com/bufbuild/protovalidate) request validation for [TrevRPC](https://trev.zip/llc/TrevRPC) servers: requests that break their [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules fail before the handler runs. It is a separate crate so that `trevrpc` itself does not depend on protovalidate or CEL.

> **Versioning:** this package has a version of its own. Each release depends on the `trevrpc` release it was built
> with, and every `trevrpc` release is followed by one of this package. The TrevRPC runtimes share one version, and
> runtimes of the same version are compatible with each other; compatibility across different versions isn't
> guaranteed yet, a milestone for 2.0.

Generate the services with `protoc-gen-trevrpc-rust`'s `validate=true` option, with `buf/validate/validate.proto` on the include path, and depend on this crate:

```toml
[dependencies]
trevrpc-protovalidate = "1.14.1"
```

- The generated registration checks each request message of the methods whose request type carries rules, directly or in a message it holds. The other methods are generated as without the option and cost nothing.
- A request that breaks its rules fails with `InvalidArgument` and a `buf.validate.Violations` status detail, which every client runtime can decode field by field. The detail lists at most `MAX_DETAIL_VIOLATIONS` (100) violations, and the message names the first and counts the rest, so a request that breaks a rule on each of many items still gets a status that fits a frame. On a streaming route, the request message that breaks them fails the stream's item.
- Validation runs on the request's encoded bytes with prost-protovalidate's runtime engine, which enforces CEL rules as protovalidate does in every language, so the request types need no `prost-reflect` support. The generated code embeds the descriptors it needs. Validation runs inline on the task serving the call, as decoding does, so keep rules cheap to evaluate.
- Rules are compiled when the services are registered: registration panics on a rule that cannot compile. A rule that only fails to evaluate for some values, such as a division by a field that is 0 by default, fails only the requests it cannot evaluate, with `Internal`. A rule that names a field the message lacks does not compile, since prost-protovalidate type-checks rules, unless it names the field through an operand whose type it does not check, such as `dyn(this)`: prost-protovalidate reports that rule only when it evaluates it, so it fails every request of its type. To make it visible at startup, registration logs a `tracing` warning once for each request type whose rules cannot be evaluated for an empty message; for a rule that only fails on default values, the warning is expected.
- Generated clients check the requests they send the same way, without a round trip, when they opt in: `NumberServiceClient::new(channel).with_validation()`. A request that breaks its rules fails locally with the same status; a streamed message fails its `send()` and leaves the call open.
- `MessageValidator::validate_message(&message)` checks one message as the server checks a request of its type, for handler tests.

See [Request Validation](https://trev.zip/llc/TrevRPC/wiki/Rust-Guide#request-validation).

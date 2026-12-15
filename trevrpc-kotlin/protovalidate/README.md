# zip.trev.trevrpc:protovalidate

[protovalidate](https://github.com/bufbuild/protovalidate) request validation for the [TrevRPC Kotlin client](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin): requests that break their [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules fail before they are sent. It is a separate module so that `zip.trev.trevrpc:core` itself does not depend on protovalidate or CEL.

> **protobuf-java only:** it validates with [protovalidate-java](https://github.com/bufbuild/protovalidate-java), which reads messages through their descriptors. Only protobuf-java's messages have descriptors, so this module depends on `com.google.protobuf:protobuf-java`, and it can't validate the protobuf-javalite messages Android apps usually generate: the two runtimes hold the same classes and clash on one classpath. For protobuf-javalite, use [`zip.trev.trevrpc:protovalidate-javalite`](../protovalidate-javalite), which has the same API.

> **Versioning:** this module has a version of its own, and releases only when it changes. Each release depends on the `zip.trev.trevrpc:core` release it was built with; an application that asks for a newer core gets it, since Gradle resolves the newest version requested. The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; compatibility across different versions isn't guaranteed yet, a milestone for 2.0.

```kotlin
implementation("zip.trev.trevrpc:protovalidate:<version>")
```

Generate the messages for protobuf-java (`--java_out` without `lite:`) with `buf/validate/validate.proto` on the include path (or a `buf.build/bufbuild/protovalidate` dependency in `buf.yaml`). protovalidate-java ships the Java classes of `buf/validate/validate.proto`, so don't generate them yourself. Then pass a `ProtovalidateValidator` to the channel:

```kotlin
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import zip.trev.trevrpc.protovalidate.violations

val channel = CronetRpcChannel.create(engine, origin, executor, CronetTransportOptions(validator = ProtovalidateValidator()))
val users = UsersClient(channel)

try {
    users.create(CreateUserRequest.newBuilder().setName("").setEmail("ada@example.com").build())
} catch (error: TrevRpcException) {
    // Code.INVALID_ARGUMENT, whether the client or a validating server rejected it.
    for (violation in error.violations()) println("${violation.field} ${violation.message}")
}
```

- A request message that breaks its rules is not sent. It fails with `INVALID_ARGUMENT` and a `buf.validate.Violations` status detail, as the servers report it, so one error handler serves both. The message names the first violation and counts the rest, and the detail lists at most 100 (`MAX_DETAIL_VIOLATIONS`).
- The request of a unary or server-streaming call fails the call before anything is sent. A message passed to `send()` of a client-streaming or bidirectional call makes that `send()` throw, and the call goes on. The generated methods for those calls send the whole flow for you, so they fail with it.
- A rule that can't be evaluated for a message fails it with `INTERNAL`. When a request type is first sent, its rules are compiled by checking its empty message. If that check can't be evaluated, a warning goes to the `zip.trev.trevrpc.protovalidate` `java.util.logging` logger. For a rule that only fails on default values, such as a division by a field that is 0 by default, the warning is expected.
- A request type whose rules don't compile fails every call sending it with `INTERNAL`. protovalidate-java type-checks rules when it compiles them, so this covers a rule that names a field the message lacks.
- Request types without rules, directly or in a message they hold, are not checked and cost nothing. The same goes for codecs that don't send protobuf messages. A protobuf-javalite message fails with `INTERNAL`, since it has no descriptor to read rules from; `protovalidate-javalite` checks those.
- `ProtovalidateValidator(validator)` takes a protovalidate-java `Validator`, by default one from `ValidatorFactory.newBuilder().build()`. Build it with a `Config` to stop at the first violation (`setFailFast(true)`), or to enforce predefined rules (`setExtensionRegistry` with a registry that holds their extensions).

`violations()` reads the `buf.validate.Violations` details of any `TrevRpcException` or `Status`, so it works without a validator too. To check one message as the client would, for a test, call `validate(message)`, which throws the `TrevRpcException` the call would fail with. To use another validator, wrap a `ProtovalidateValidator` in `zip.trev.trevrpc.MessageValidator`.

Checking requests on the client saves a round trip and shows the violations at once. It doesn't replace checking them on the server, with [`protovalidatetrevrpc`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-go/protovalidatetrevrpc), [`trevrpc-protovalidate`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-protovalidate) or [`trevrpc_protovalidate`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/protovalidate), since clients can skip it.

See [Request Validation](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide#request-validation).

## Development

The module is part of the `trevrpc-kotlin` Gradle build:

```sh
cd trevrpc-kotlin
./gradlew :protovalidate:test
```

The tests generate their messages and client from `../protovalidate-shared/src/test/proto/rules.proto` with `protoc` from `PATH` and the build's `protoc-gen-trevrpc-kotlin`, and call that client over an in-memory transport. `../protovalidate-shared` holds the violations API and the tests of what both modules' validators do, which this module and `protovalidate-javalite` each compile against their protobuf runtime. The runtime's release publishes every module from `trevrpc-kotlin/` except this one and `protovalidate-javalite`, which flake-release publishes from their directories at their own versions.

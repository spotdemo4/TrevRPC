# zip.trev.trevrpc:protovalidate-javalite

[protovalidate](https://github.com/bufbuild/protovalidate) request validation for the [TrevRPC Kotlin client](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-kotlin) on protobuf-javalite, the protobuf runtime Android apps use: requests that break their [`buf.validate`](https://buf.build/bufbuild/protovalidate) rules fail before they are sent. It validates with [protovalidate-javalite](https://trev.zip/llc/protovalidate-javalite), and is a separate module so that `zip.trev.trevrpc:core` itself does not depend on protovalidate or CEL. [`zip.trev.trevrpc:protovalidate`](../protovalidate) is the same API for protobuf-java messages.

> **Versioning:** this module has a version of its own, and releases only when it changes. Each release depends on the `zip.trev.trevrpc:core` release it was built with; an application that asks for a newer core gets it, since Gradle resolves the newest version requested. The TrevRPC runtimes share one version, and runtimes of the same version are compatible with each other; compatibility across different versions isn't guaranteed yet, a milestone for 2.0.

```kotlin
implementation("zip.trev.trevrpc:protovalidate-javalite:<version>")
```

protobuf-javalite messages carry no descriptors, so their rules are compiled where their code is generated, by `protoc-gen-protovalidate-javalite`. For each `.proto` file with message types it writes a Java class beside the messages, such as `UsersValidationRules` for `users.proto`, whose `encoded()` holds the compiled rules of the file's message types. Run it with the messages and the TrevRPC client, from the release of protovalidate-javalite this module depends on (see [`libs.versions.toml`](../gradle/libs.versions.toml)), since the runtime only reads the compiled rules of its own release. With [protobuf-gradle-plugin](https://github.com/google/protobuf-gradle-plugin):

```kotlin
protobuf {
    plugins {
        create("protovalidate") {
            artifact = "zip.trev.llc:protovalidate-javalite-protoc-plugin:<protovalidate-javalite version>:jdk17@jar"
        }
    }
    generateProtoTasks {
        all().configureEach {
            builtins.named("java") { option("lite") }
            plugins { create("protovalidate") }
        }
    }
}
```

Put `buf/validate/validate.proto` on the include path (or a `buf.build/bufbuild/protovalidate` dependency in `buf.yaml`) without generating it: protovalidate-javalite's runtime ships its classes. See [protovalidate-javalite's README](https://trev.zip/llc/protovalidate-javalite#using) for buf and plain protoc. Then pass a `ProtovalidateValidator`, with the rules of every file whose messages the channel sends, to the channel:

```kotlin
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import zip.trev.trevrpc.protovalidate.violations

val validator = ProtovalidateValidator(Validator.fromEncoded(listOf(UsersValidationRules.encoded())))
val channel = CronetRpcChannel.create(engine, origin, executor, CronetTransportOptions(validator = validator))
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
- A rule that can't be evaluated for a message, such as a division by a field that is 0, fails it with `INTERNAL`.
- A request type whose rules weren't compiled, because its file was left out of `protoc-gen-protovalidate-javalite` or of the `Validator`, fails every call sending it with `INTERNAL`, so a request is never sent unchecked by mistake. So does a type whose rules don't compile, when the plugin was given `allow_compilation_errors`; without it, such rules fail generation. protobuf's well-known types, such as `google.protobuf.Empty`, have no rules and are never checked.
- Request types without rules, directly or in a message they hold, are not checked and cost nothing. The same goes for codecs that don't send protobuf messages. The others are encoded once more to be checked, since protovalidate-javalite reads messages from their encoding.
- Build the `Validator` with `failFast = true` (`Validator.fromEncoded(rules, failFast = true)`) to stop at a message's first violation.

`violations()` reads the `buf.validate.Violations` details of any `TrevRpcException` or `Status`, so it works without a validator too. To check one message as the client would, for a test, call `MessageValidator(validator).validate(message)`, which throws the `TrevRpcException` the call would fail with.

On Android, protovalidate-javalite supports API 24 and later, and below API 26 needs [core library desugaring](https://developer.android.com/studio/write/java8-support#library-desugaring) for the `java.time` classes it and cel-java use. Its JAR carries the R8 rules it needs, which keep the names of protobuf-javalite message classes, since it finds a message's rules by its class. It depends on `kotlin-stdlib` 2.5, so the application's Kotlin compiler must read Kotlin 2.5 metadata.

Checking requests on the client saves a round trip and shows the violations at once. It doesn't replace checking them on the server, with [`protovalidatetrevrpc`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-go/protovalidatetrevrpc), [`trevrpc-protovalidate`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-rust/crates/trevrpc-protovalidate) or [`trevrpc_protovalidate`](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-erlang/protovalidate), since clients can skip it.

See [Request Validation](https://trev.zip/llc/TrevRPC/wiki/Kotlin-Guide#request-validation).

## Development

The module is part of the `trevrpc-kotlin` Gradle build:

```sh
cd trevrpc-kotlin
./gradlew :protovalidate-javalite:test
```

The tests generate the protobuf-javalite messages, client and compiled rules of `../protovalidate-shared/src/test/proto/rules.proto` with `protoc` from `PATH`, the build's `protoc-gen-trevrpc-kotlin` and `protoc-gen-protovalidate-javalite` from Maven Central, and call that client over an in-memory transport. `../protovalidate-shared` holds the violations API and the tests of what both modules' validators do, which this module and `protovalidate` each compile against their protobuf runtime. The runtime's release publishes every module from `trevrpc-kotlin/` except this one and `protovalidate`, which flake-release publishes from their directories at their own versions.

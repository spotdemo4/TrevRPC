// The generator is the trevrpc code generator's Kotlin generator (cli/generators/src/kotlin), which
// this plugin runs as WebAssembly: trevrpc-kotlin.wasm, compiled to JVM classes at build time by
// Chicory (GeneratorModule, see build.gradle.kts). A change to what the plugin generates is a change
// there.
package zip.trev.trevrpc.generator

import com.dylibso.chicory.runtime.Instance
import java.io.InputStream
import java.io.OutputStream
import kotlin.system.exitProcess

public fun main() {
    try {
        runPlugin(System.`in`, System.out)
    } catch (error: GeneratorException) {
        System.err.println("protoc-gen-trevrpc-kotlin: ${error.message}")
        exitProcess(1)
    }
}

/** Answers the encoded `CodeGeneratorRequest` on [input] with the `CodeGeneratorResponse` on [output]. */
internal fun runPlugin(
    input: InputStream,
    output: OutputStream,
) {
    output.write(generate(input.readBytes()))
    output.flush()
}

/** The generator failed before it could answer: the request couldn't be decoded, or the module trapped. */
internal class GeneratorException(
    message: String,
    cause: Throwable? = null,
) : Exception(message, cause)

/**
 * The encoded `CodeGeneratorResponse` to the encoded `CodeGeneratorRequest` [request], from a fresh
 * instance of the generator module. The module exports `input(length)`, which sizes its request
 * buffer and returns its address, `generate()`, which returns 0 when its output is the response and
 * 1 when it is an error message, and `output()` and `output_length()`; a panic traps `generate()`
 * with its message in the output (cli/generators/wasm/src/lib.rs). Errors the generator reports, as
 * protoc expects, are in the response's `error`.
 *
 * @throws GeneratorException when the request couldn't be decoded or the module trapped.
 */
internal fun generate(request: ByteArray): ByteArray =
    generate(
        request,
        Instance
            .builder(GeneratorModule.load())
            .withMachineFactory(GeneratorModule::create)
            .build(),
    )

/** [generate] with the module [instance], which exports what the generator module does. */
internal fun generate(
    request: ByteArray,
    instance: Instance,
): ByteArray {
    val status =
        try {
            val address =
                instance
                    .export("input")
                    .apply(request.size.toLong())
                    .single()
                    .toInt()
            instance.memory().write(address, request)
            instance.export("generate").apply().single()
        } catch (trap: RuntimeException) {
            // A panic's message, when the module wrote one before it trapped.
            val message = runCatching { output(instance).decodeToString() }.getOrDefault("")
            throw GeneratorException(message.ifEmpty { "the generator trapped: $trap" }, trap)
        } catch (overflow: StackOverflowError) {
            throw GeneratorException("the generator overflowed the stack", overflow)
        }
    return when (status) {
        0L -> output(instance)
        else -> throw GeneratorException(output(instance).decodeToString())
    }
}

/** The module's output buffer. */
private fun output(instance: Instance): ByteArray {
    val address =
        instance
            .export("output")
            .apply()
            .single()
            .toInt()
    val length =
        instance
            .export("output_length")
            .apply()
            .single()
            .toInt()
    return instance.memory().readBytes(address, length)
}

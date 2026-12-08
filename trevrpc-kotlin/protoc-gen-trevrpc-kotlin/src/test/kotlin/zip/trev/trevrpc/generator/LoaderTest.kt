package zip.trev.trevrpc.generator

import com.dylibso.chicory.runtime.Instance
import com.dylibso.chicory.wasm.Parser
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

/** How the plugin reports what the generator module does besides answering: its errors and traps. */
class LoaderTest {
    @Test
    fun `answers with the module's output`() {
        assertArrayEquals("response".encodeToByteArray(), generate(REQUEST, instance(STATUS_OK, "response")))
    }

    @Test
    fun `reports the module's error message`() {
        val error = assertThrows<GeneratorException> { generate(REQUEST, instance(STATUS_ERROR, "bad request")) }
        assertEquals("bad request", error.message)
    }

    @Test
    fun `reports the panic message the module wrote before it trapped`() {
        val error = assertThrows<GeneratorException> { generate(REQUEST, instance(TRAP, "the generator panicked: boom")) }
        assertEquals("the generator panicked: boom", error.message)
    }

    @Test
    fun `reports a trap without a message`() {
        val error = assertThrows<GeneratorException> { generate(REQUEST, instance(TRAP, "")) }
        assertEquals(true, error.message!!.startsWith("the generator trapped: "), error.message)
    }

    @Test
    fun `the test modules export what the generator module does`() {
        val exports = Parser.parse(module(STATUS_OK, "")).exportSection()
        val names = (0 until exports.exportCount()).map { exports.getExport(it).name() }
        assertEquals(listOf("memory", "input", "generate", "output", "output_length"), names)
    }

    private companion object {
        val REQUEST = "request".encodeToByteArray()

        // The body of `generate()`: return 0, return 1, or trap.
        val STATUS_OK = byteArrayOf(0x41, 0x00)
        val STATUS_ERROR = byteArrayOf(0x41, 0x01)
        val TRAP = byteArrayOf(0x00)

        /** Where the test modules keep their output. */
        const val OUTPUT_ADDRESS: Byte = 16

        fun instance(
            generate: ByteArray,
            output: String,
        ): Instance = Instance.builder(Parser.parse(module(generate, output))).build()

        /**
         * A WebAssembly module with the generator module's exports: `input(length)` returns address 0,
         * whose request it ignores, `generate()` runs [generate], and `output()` and `output_length()`
         * give [output], which a data segment puts at [OUTPUT_ADDRESS].
         */
        fun module(
            generate: ByteArray,
            output: String,
        ): ByteArray {
            val i32: Byte = 0x7f
            val types = vector(listOf(byteArrayOf(0x60, 1, i32, 1, i32), byteArrayOf(0x60, 0, 1, i32)))
            val functions = vector(listOf(byteArrayOf(0), byteArrayOf(1), byteArrayOf(1), byteArrayOf(1)))
            val memory = vector(listOf(byteArrayOf(0x00, 1)))
            val exports =
                vector(
                    listOf(
                        name("memory") + byteArrayOf(0x02, 0),
                        name("input") + byteArrayOf(0x00, 0),
                        name("generate") + byteArrayOf(0x00, 1),
                        name("output") + byteArrayOf(0x00, 2),
                        name("output_length") + byteArrayOf(0x00, 3),
                    ),
                )
            val data = output.encodeToByteArray()
            val code =
                vector(
                    listOf(
                        body(byteArrayOf(0x41, 0x00)),
                        body(generate),
                        body(byteArrayOf(0x41, OUTPUT_ADDRESS)),
                        body(byteArrayOf(0x41) + leb(data.size)),
                    ),
                )
            val segments = vector(listOf(byteArrayOf(0x00, 0x41, OUTPUT_ADDRESS, 0x0b) + leb(data.size) + data))
            return byteArrayOf(0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00) +
                section(1, types) + section(3, functions) + section(5, memory) + section(7, exports) +
                section(10, code) + section(11, segments)
        }

        /** A function body without locals, ended. */
        fun body(instructions: ByteArray): ByteArray {
            val content = byteArrayOf(0) + instructions + byteArrayOf(0x0b)
            return leb(content.size) + content
        }

        fun section(
            id: Int,
            content: ByteArray,
        ): ByteArray = byteArrayOf(id.toByte()) + leb(content.size) + content

        fun vector(items: List<ByteArray>): ByteArray = items.fold(leb(items.size)) { all, item -> all + item }

        fun name(text: String): ByteArray = text.encodeToByteArray().let { leb(it.size) + it }

        /** An unsigned LEB128 number. */
        fun leb(value: Int): ByteArray {
            val bytes = mutableListOf<Byte>()
            var rest = value
            do {
                var byte = rest and 0x7f
                rest = rest ushr 7
                if (rest != 0) byte = byte or 0x80
                bytes += byte.toByte()
            } while (rest != 0)
            return bytes.toByteArray()
        }
    }
}

package zip.trev.trevrpc.generator

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.io.File
import java.util.concurrent.TimeUnit

/** `--version`, which the trevrpc CLI runs to check an installed plugin against the version a project pins. */
class VersionTest {
    private val version = checkNotNull(System.getProperty("trevrpc.version"))

    @Test
    fun `the installed plugin prints the project's version`() {
        assertVersion(listOf(checkNotNull(System.getProperty("trevrpc.kotlin.plugin")), "--version"))
    }

    @Test
    fun `the executable JAR prints the project's version`() {
        val java = File(System.getProperty("java.home"), "bin/java").path
        assertVersion(listOf(java, "-jar", checkNotNull(System.getProperty("trevrpc.kotlin.jar")), "--version"))
    }

    private fun assertVersion(command: List<String>) {
        // Stdin stays open and empty until the plugin exits: reading it would block until the wait
        // gives up.
        val process = ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.INHERIT).start()
        try {
            assertTrue(process.waitFor(60, TimeUnit.SECONDS), "--version did not exit")
            assertEquals(0, process.exitValue())
            val output = process.inputStream.bufferedReader().readText()
            assertTrue(Regex("""protoc-gen-trevrpc-\S+ \S+\n""").matches(output), "not one name and version line: $output")
            assertEquals("protoc-gen-trevrpc-kotlin $version\n", output)
        } finally {
            process.destroyForcibly()
            process.outputStream.close()
        }
    }
}

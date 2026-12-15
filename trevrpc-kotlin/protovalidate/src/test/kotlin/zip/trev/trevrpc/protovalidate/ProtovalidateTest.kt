package zip.trev.trevrpc.protovalidate

import build.buf.protovalidate.Config
import build.buf.protovalidate.ValidatorFactory
import build.buf.protovalidate.exceptions.CompilationException
import com.google.protobuf.GeneratedMessageLite
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.protovalidate.test.BrokenRequest
import zip.trev.trevrpc.protovalidate.test.CreateUserRequest
import zip.trev.trevrpc.protovalidate.test.DivisorRequest
import zip.trev.trevrpc.protovalidate.test.SyntaxErrorRequest
import java.util.logging.Handler
import java.util.logging.LogRecord
import java.util.logging.Logger

class ProtovalidateTest : ValidatorContract() {
    override fun validator(failFast: Boolean): RequestValidator =
        if (failFast) {
            ProtovalidateValidator(ValidatorFactory.newBuilder().withConfig(Config.newBuilder().setFailFast(true).build()).build())
        } else {
            ProtovalidateValidator()
        }

    @Test
    fun `validate checks a message as a channel with the default validator does`() {
        validate(
            CreateUserRequest
                .newBuilder()
                .setName("ada")
                .setEmail("ada@example.com")
                .build(),
        )
        val error = assertThrows(TrevRpcException::class.java) { validate(CreateUserRequest.getDefaultInstance()) }
        assertEquals(Code.INVALID_ARGUMENT, error.status.code)
        assertEquals(2, error.violations().size)
    }

    @Test
    fun `rules that cannot compile throw protovalidate-java's CompilationException`() {
        val validator = ProtovalidateValidator()
        assertThrows(CompilationException::class.java) { validator.validateFunc(SyntaxErrorRequest::class.java) }
        assertThrows(CompilationException::class.java) { validator.validateFunc(BrokenRequest::class.java) }
    }

    @Test
    fun `a rule that cannot be evaluated for the empty message warns once`() {
        val warnings = WarningCapture()
        try {
            val validator = ProtovalidateValidator()
            validator.validateFunc(DivisorRequest::class.java)
            validator.validateFunc(DivisorRequest::class.java)
            assertEquals(1, warnings.messages.size)
            assertTrue(warnings.messages.single().contains("protovalidate.v1.DivisorRequest"), warnings.messages.single())
        } finally {
            warnings.close()
        }
    }

    @Test
    fun `a protobuf-javalite message, which has no descriptor, cannot be validated`() {
        val error =
            assertThrows(IllegalArgumentException::class.java) {
                ProtovalidateValidator().validateFunc(GeneratedMessageLite::class.java)
            }
        assertTrue(error.message!!.contains("protobuf-javalite"), error.message)
    }
}

/** Collects the warnings of the `zip.trev.trevrpc.protovalidate` logger until [close]. */
private class WarningCapture : Handler() {
    private val logger = Logger.getLogger("zip.trev.trevrpc.protovalidate")
    val messages = mutableListOf<String>()

    init {
        logger.addHandler(this)
    }

    override fun publish(record: LogRecord) {
        synchronized(messages) { messages += record.message }
    }

    override fun flush() = Unit

    override fun close() {
        logger.removeHandler(this)
    }
}

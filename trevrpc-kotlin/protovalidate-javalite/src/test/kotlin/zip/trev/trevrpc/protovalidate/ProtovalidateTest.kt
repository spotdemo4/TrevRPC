package zip.trev.trevrpc.protovalidate

import com.google.protobuf.Empty
import com.google.protobuf.Timestamp
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import zip.trev.llc.protovalidatejavalite.CompilationError
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.MessageValidator
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.protovalidate.test.BrokenRequest
import zip.trev.trevrpc.protovalidate.test.CreateUserRequest
import zip.trev.trevrpc.protovalidate.test.LookupRequest
import zip.trev.trevrpc.protovalidate.test.RulesValidationRules
import zip.trev.trevrpc.protovalidate.test.SyntaxErrorRequest

class ProtovalidateTest : ValidatorContract() {
    override fun validator(failFast: Boolean): RequestValidator =
        ProtovalidateValidator(Validator.fromEncoded(listOf(RulesValidationRules.encoded()), failFast))

    @Test
    fun `rules that cannot compile throw protovalidate-javalite's CompilationError`() {
        val validator = validator()
        assertThrows(CompilationError::class.java) { validator.validateFunc(SyntaxErrorRequest::class.java) }
        assertThrows(CompilationError::class.java) { validator.validateFunc(BrokenRequest::class.java) }
    }

    @Test
    fun `a type whose rules were not compiled fails every request of it with INTERNAL, even without rules`() {
        val validator = MessageValidator(ProtovalidateValidator(Validator(emptyList())))
        for (message in listOf(CreateUserRequest.getDefaultInstance(), LookupRequest.getDefaultInstance())) {
            val error = assertThrows(TrevRpcException::class.java) { validator.validate(message) }
            assertEquals(Code.INTERNAL, error.status.code)
            assertTrue(error.status.message.startsWith("cannot validate ${message.javaClass.name}: "), error.status.message)
            assertTrue(error.status.message.contains("protoc-gen-protovalidate-javalite"), error.status.message)
        }
    }

    @Test
    fun `well-known types are not checked, whether or not their rules were compiled`() {
        for (validator in listOf(validator(), ProtovalidateValidator(Validator(emptyList())))) {
            assertNull(validator.validateFunc(Empty::class.java))
            assertNull(validator.validateFunc(Timestamp::class.java))
        }
    }
}

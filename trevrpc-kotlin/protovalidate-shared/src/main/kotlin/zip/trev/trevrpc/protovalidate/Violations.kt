@file:JvmName("Protovalidate")
@file:JvmMultifileClass

// Both zip.trev.trevrpc:protovalidate and zip.trev.trevrpc:protovalidate-javalite compile this file:
// the buf.validate classes it uses are protobuf-java's in the first and protobuf-javalite's in the
// second, which have the same API but can't share a classpath, so neither module can depend on a
// compiled copy of it.

package zip.trev.trevrpc.protovalidate

import build.buf.validate.FieldPath
import build.buf.validate.FieldPathElement
import build.buf.validate.Violation
import build.buf.validate.Violations
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.Status
import zip.trev.trevrpc.StatusDetail
import zip.trev.trevrpc.TrevRpcException

/**
 * How many violations the `buf.validate.Violations` detail of a broken request lists at most, so that
 * a request breaking a rule on each of many items still fails with a status that fits a frame. Its
 * message names the first violation and counts the rest.
 */
const val MAX_DETAIL_VIOLATIONS: Int = 100

/** `buf.validate.Violations`, the type of the status detail that lists a request's violations. */
val VIOLATIONS_TYPE: String = "buf.validate.Violations"

/** The violations that the `buf.validate.Violations` details of this status list, in order; empty when it has none. */
fun Status.violations(): List<Violation> = findDetails(VIOLATIONS_TYPE, Violations.parser()).flatMap { it.violationsList }

/** The violations that the `buf.validate.Violations` details of this error's status list; see [Status.violations]. */
fun TrevRpcException.violations(): List<Violation> = status.violations()

/**
 * The error a request with the violations [found], of which there is at least one, fails with:
 * [Code.INVALID_ARGUMENT] with a `buf.validate.Violations` detail, as the servers report it.
 */
internal fun violationsError(found: List<Violation>): TrevRpcException {
    var message = "validation error: ${describe(found[0])}"
    if (found.size > 1) message += " (and ${found.size - 1} more)"
    val listed = Violations.newBuilder().addAllViolations(found.take(MAX_DETAIL_VIOLATIONS)).build()
    return TrevRpcException(Status(Code.INVALID_ARGUMENT, message, details = listOf(StatusDetail(VIOLATIONS_TYPE, listed.toByteArray()))))
}

/** [violation] as protovalidate writes it: `field.path: message`. */
private fun describe(violation: Violation): String {
    val text =
        violation.message.ifEmpty { if (violation.ruleId.isNotEmpty()) "[${violation.ruleId}]" else "[unknown]" }
    val path = if (violation.hasField()) fieldPath(violation.field) else ""
    return if (path.isEmpty()) text else "$path: $text"
}

/** [path] as protovalidate-java's `FieldPathUtils.fieldPathString` writes it, such as `users["ada"].name`. */
private fun fieldPath(path: FieldPath): String =
    path.elementsList.joinToString(".") { element ->
        val subscript =
            when (element.subscriptCase) {
                FieldPathElement.SubscriptCase.INDEX -> "[${java.lang.Long.toUnsignedString(element.index)}]"
                FieldPathElement.SubscriptCase.BOOL_KEY -> "[${element.boolKey}]"
                FieldPathElement.SubscriptCase.INT_KEY -> "[${element.intKey}]"
                FieldPathElement.SubscriptCase.UINT_KEY -> "[${java.lang.Long.toUnsignedString(element.uintKey)}]"
                FieldPathElement.SubscriptCase.STRING_KEY -> "[\"${element.stringKey.replace("\\", "\\\\").replace("\"", "\\\"")}\"]"
                FieldPathElement.SubscriptCase.SUBSCRIPT_NOT_SET, null -> ""
            }
        element.fieldName + subscript
    }

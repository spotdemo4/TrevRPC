package zip.trev.trevrpc.interop

import androidx.test.platform.app.InstrumentationRegistry
import build.buf.validate.Violations
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.consumeAsFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.chromium.net.CronetEngine
import org.junit.AfterClass
import org.junit.Assume.assumeTrue
import org.junit.BeforeClass
import org.junit.Test
import org.junit.runner.RunWith
import org.junit.runners.Parameterized
import trevrpc.interop.v1.ClosedLevel
import trevrpc.interop.v1.Compressed.PlainMessage
import trevrpc.interop.v1.CompressedEchoClient
import trevrpc.interop.v1.DroppableEchoClient
import trevrpc.interop.v1.EarlyDataEchoClient
import trevrpc.interop.v1.EchoClient
import trevrpc.interop.v1.EditionsEchoClient
import trevrpc.interop.v1.EditionsPoint
import trevrpc.interop.v1.EditionsRequest
import trevrpc.interop.v1.EditionsResponse
import trevrpc.interop.v1.Interop.EchoRequest
import trevrpc.interop.v1.Interop.EchoResponse
import trevrpc.interop.v1.OpenLevel
import trevrpc.interop.v1.RefusingEchoClient
import trevrpc.interop.v1.UnreliableEchoClient
import trevrpc.interop.v1.Validated.ValidatedRequest
import trevrpc.interop.v1.ValidatedEchoClient
import trevrpc.interop.v1.ValidatedValidationRules
import zip.trev.llc.protovalidatejavalite.Validator
import zip.trev.trevrpc.CallOptions
import zip.trev.trevrpc.Code
import zip.trev.trevrpc.Compression
import zip.trev.trevrpc.Dictionary
import zip.trev.trevrpc.HttpProtocol
import zip.trev.trevrpc.Metadata
import zip.trev.trevrpc.Priority
import zip.trev.trevrpc.RequestValidator
import zip.trev.trevrpc.RpcChannel
import zip.trev.trevrpc.TrevRpcException
import zip.trev.trevrpc.cronet.CronetChannel
import zip.trev.trevrpc.cronet.CronetRpcChannel
import zip.trev.trevrpc.cronet.CronetTransportOptions
import zip.trev.trevrpc.cronet.addTrevRpcQuicHint
import zip.trev.trevrpc.protovalidate.ProtovalidateValidator
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Runs the scenarios from interop/README.md against the host's interop server over ordinary
 * HTTP/3. Each scenario is one test case named `scenario[<name>]`, which the runner reports as
 * `ok <name>` or `fail <name>: <reason>`. With the `scenarios` argument, the comma-separated
 * scenarios a server supports, the others are skipped as failed assumptions, which the runner
 * reports as `skip <name>: <reason>`.
 */
@RunWith(Parameterized::class)
class EchoScenarioTest(
    private val name: String,
) {
    @Test(timeout = 60_000)
    fun scenario() {
        val listed = InstrumentationRegistry.getArguments().getString("scenarios")?.split(',')
        assumeTrue("not in --scenarios", listed == null || name in listed)
        val body = checkNotNull(SCENARIOS[name]) { "unknown scenario $name" }
        val options = CallOptions(timeout = 10.seconds)
        runBlocking {
            withTimeout(30.seconds) {
                body(
                    Clients(
                        EchoClient(channel, options),
                        UnreliableEchoClient(channel, options),
                        CompressedEchoClient(channel, options),
                        RefusingEchoClient(channel, options),
                        ValidatedEchoClient(channel, options),
                        ValidatedEchoClient(validatingChannel, options),
                        { connectionMetadata -> newChannel(connectionMetadata) },
                        channel,
                        DroppableEchoClient(channel, options),
                        EditionsEchoClient(channel, options),
                        EarlyDataEchoClient(channel, options),
                    ),
                )
            }
        }
    }

    companion object {
        private lateinit var engine: CronetEngine
        private lateinit var executor: ExecutorService
        private lateinit var channel: CronetChannel

        /** Checks requests with [checked] before sending them, as an app with protovalidate-javalite does. */
        private lateinit var validatingChannel: CronetChannel
        private lateinit var origin: String

        @JvmStatic
        @Parameterized.Parameters(name = "{0}")
        fun names(): List<String> = SCENARIOS.keys.toList()

        @JvmStatic
        @BeforeClass
        fun connect() {
            val arguments = InstrumentationRegistry.getArguments()
            val host = requireNotNull(arguments.getString("host")) { "the host argument is required" }
            val port = requireNotNull(arguments.getString("port")?.toIntOrNull()) { "the port argument is required" }
            // "http2" disables QUIC, as on a network that blocks UDP, so Cronet uses the server's
            // TCP listener; otherwise a QUIC hint makes it use HTTP/3 from the first request.
            val http3 = arguments.getString("transport", "http3") != "http2"
            origin = "https://$host:$port"
            val builder =
                CronetEngine
                    .Builder(InstrumentationRegistry.getInstrumentation().targetContext)
                    .enableQuic(http3)
            if (http3) {
                builder.addTrevRpcQuicHint(origin)
            }
            engine = builder.build()
            executor = Executors.newFixedThreadPool(2)
            channel = newChannel()
            validatingChannel =
                CronetRpcChannel.create(engine, origin, executor, CronetTransportOptions(validator = checked))
        }

        /** A channel to the interop server on the shared engine; the caller closes it. */
        private fun newChannel(connectionMetadata: Metadata = Metadata.EMPTY): CronetChannel =
            CronetRpcChannel.create(
                engine,
                origin,
                executor,
                CronetTransportOptions(compression = interopCompression(), connectionMetadata = connectionMetadata),
            )

        @JvmStatic
        @AfterClass
        fun disconnect() {
            // Close the channel before releasing the engine and executor it borrows.
            runBlocking {
                withTimeout(10.seconds) {
                    channel.close()
                    validatingChannel.close()
                }
            }
            engine.shutdown()
            executor.shutdown()
            check(executor.awaitTermination(10, TimeUnit.SECONDS)) { "Cronet callback executor did not terminate" }
        }
    }
}

/**
 * Compression with the interop dictionary, `dict.d1` of the compression golden vectors, which the
 * runner hands the server too. It compresses the Echo messages.
 */
private fun interopCompression(): Compression {
    val dictionary = goldenVector("dict.d1.dictionary")
    return Compression(
        listOf(Dictionary(dictionary, listOf("trevrpc.interop.v1.EchoRequest", "trevrpc.interop.v1.EchoResponse"))),
    )
}

/** The value of entry [name] of the compression golden vectors. */
private fun goldenVector(name: String): ByteArray {
    val prefix = "$name = "
    val vectors = checkNotNull(Clients::class.java.classLoader?.getResourceAsStream("zstd-golden-vectors.txt"))
    val hex = vectors.bufferedReader().useLines { lines -> lines.first { it.startsWith(prefix) }.removePrefix(prefix) }
    return hex.chunked(2).map { it.toInt(16).toByte() }.toByteArray()
}

/** The text of `compressed-plain`: the `plain.records` JSON record, twice over. */
private val plainText = goldenVector("plain.records.message").decodeToString().repeat(2)

/** The generated clients a scenario can call; scenarios destructure the ones they use. */
private data class Clients(
    val echo: EchoClient,
    val unreliable: UnreliableEchoClient,
    val compressed: CompressedEchoClient,
    val refusing: RefusingEchoClient,
    val validated: ValidatedEchoClient,
    /** ValidatedEcho on a channel that checks requests on the client, with [checked]. */
    val checkedValidated: ValidatedEchoClient,
    /** Opens a channel of its own, with the given connection metadata, which the scenario closes. */
    val newChannel: (Metadata) -> RpcChannel,
    /** The shared channel the clients above call through, which tells the protocol of its latest response. */
    val channel: CronetChannel,
    val droppable: DroppableEchoClient,
    val editions: EditionsEchoClient,
    val earlyData: EarlyDataEchoClient,
)

/** The i-th message of the compressed scenarios: like the documents the interop dictionary was trained on. */
private fun compressedMessage(index: Int) = """{"service":"search","region":"us-east-1","status":404,"latency_ms":${100 + index}}"""

private val SCENARIOS: Map<String, suspend (Clients) -> Unit> =
    linkedMapOf(
        "unary" to { (client) ->
            expectEcho(client.unary(request("hello")), "hello", 0)
        },
        "unary-metadata" to { (client) ->
            val response = client.unary(request("hello")) { copy(metadata = Metadata.of("interop-suffix" to "!".encodeToByteArray())) }
            expectEcho(response, "hello!", 0)
        },
        "connection-metadata" to { clients ->
            val channel = clients.newChannel(suffix("!"))
            try {
                val echo = EchoClient(channel, CallOptions(timeout = 10.seconds))
                // Cronet hides which calls share a connection, so every call offers the whole set.
                for (message in listOf("a", "b", "c")) expectEcho(echo.unary(request(message)), "$message!", 0)
                // The call's own entry wins over the connection metadata's.
                expectEcho(echo.unary(request("d")) { copy(metadata = suffix("?")) }, "d?", 0)
                channel.setConnectionMetadata(suffix("#"))
                expectEcho(echo.unary(request("e")), "e#", 0)
            } finally {
                channel.close()
            }
        },
        // ValidatedEcho calls that keep and break its standard and CEL rules.
        "validation" to { clients ->
            val validated = clients.validated
            expectEcho(validated.unary(validatedRequest("hello")), "hello", 0)
            expectViolation("empty message", "string.min_len", "message") { validated.unary(validatedRequest("")) }
            expectViolation("forbidden message", "message.not_forbidden", "") { validated.unary(validatedRequest("forbidden")) }
            expectViolation("streamed empty message", "string.min_len", "message") {
                validated.clientStream(flowOf(validatedRequest("a"), validatedRequest("")))
            }

            // The same calls on a channel that checks requests with protovalidate-javalite: each
            // request that breaks a rule fails on the client, with the violation the server reports.
            val checkedValidated = clients.checkedValidated
            val rejected = checked.rejected.get()
            expectEcho(checkedValidated.unary(validatedRequest("hello")), "hello", 0)
            expectViolation("checked empty message", "string.min_len", "message") { checkedValidated.unary(validatedRequest("")) }
            expectViolation("checked forbidden message", "message.not_forbidden", "") {
                checkedValidated.unary(validatedRequest("forbidden"))
            }
            expectViolation("checked streamed empty message", "string.min_len", "message") {
                checkedValidated.clientStream(flowOf(validatedRequest("a"), validatedRequest("")))
            }
            val checkedHere = checked.rejected.get() - rejected
            expect(checkedHere == 3) { "expected the client to reject 3 requests, it rejected $checkedHere" }
        },
        // The server names the transport the call arrived over in its trailing metadata: for this
        // client http3 or http2, which is what the call and the channel report too.
        "transport" to { clients ->
            val response = ResponseMetadata()
            val metadata = Metadata.of("interop-transport" to "1".encodeToByteArray())
            expectEcho(clients.echo.unary(request("t")) { response.capture(copy(metadata = metadata)) }, "t", 0)
            val protocol = response.protocol
            expectCounter(response.trailers, "interop-transport", protocol.transportName)
            expect(clients.channel.protocol == protocol) { "expected the channel to report $protocol, got ${clients.channel.protocol}" }
        },
        // The server reads back the priority each call carries, from its REQUEST, and none for a
        // call without one.
        "priority" to { clients ->
            val metadata = Metadata.of("interop-priority" to "1".encodeToByteArray())
            for ((priority, expected) in listOf(Priority(6, incremental = true) to "u=6, i", Priority(1) to "u=1", null to "none")) {
                val response = ResponseMetadata()
                expectEcho(
                    clients.echo.unary(request("p")) { response.capture(copy(metadata = metadata, priority = priority)) },
                    "p",
                    0,
                )
                expectCounter(response.trailers, "interop-priority", expected)
            }
        },
        // Cronet speaks the ordinary HTTP mapping, where clients send no priority updates: the
        // client asks the server to wait for the priority it started with, and gets it back in
        // every response, of the server-streaming call and of the bidirectional one.
        "priority-update" to { clients ->
            val expected = "u=6, i"
            val metadata = Metadata.of("interop-priority-update" to expected.encodeToByteArray())
            val priority = Priority(6, incremental = true)
            val streamed = clients.echo.serverStream(request("u")) { copy(metadata = metadata, priority = priority) }.toList()
            expect(streamed.size == 2) { "expected 2 server-streaming responses, got ${streamed.size}" }
            streamed.forEachIndexed { index, response -> expectEcho(response, expected, index) }
            val answered =
                clients.echo.bidi(listOf(request("a"), request("b")).asFlow()) { copy(metadata = metadata, priority = priority) }.toList()
            expect(answered.size == 2) { "expected 2 bidirectional responses, got ${answered.size}" }
            answered.forEachIndexed { index, response -> expectEcho(response, expected, index) }
        },
        "unary-error" to { (client) ->
            expectStatus(Code.NOT_FOUND, "missing") { client.unary(request("", failCode = 5, failMessage = "missing")) }
        },
        // A ResourceExhausted failure carries a google.rpc.RetryInfo of 1.5 seconds, a NotFound one none.
        "unary-retry-delay" to { (client) ->
            val exhausted =
                expectStatus(Code.RESOURCE_EXHAUSTED, "slow down") { client.unary(request("", failCode = 8, failMessage = "slow down")) }
            expect(exhausted.retryDelay == 1500.milliseconds) { "expected retry delay 1.5s, got ${exhausted.retryDelay}" }
            val missing = expectStatus(Code.NOT_FOUND, "missing") { client.unary(request("", failCode = 5, failMessage = "missing")) }
            expect(missing.retryDelay == null) { "a NOT_FOUND failure has retry delay ${missing.retryDelay}" }
        },
        "unary-large" to { (client) ->
            val message = "x".repeat(1 shl 20)
            expectEcho(client.unary(request(message)), message, 0)
        },
        "client-stream" to { (client) ->
            expectEcho(client.clientStream(flowOf(request("a"), request("b"), request("c"))), "abc", 3)
        },
        "server-stream" to { (client) ->
            val responses = client.serverStream(request("s", count = 3)).toList()
            expect(responses.size == 3) { "expected 3 responses, got ${responses.size}" }
            responses.forEachIndexed { index, response -> expectEcho(response, "s", index) }
        },
        "server-stream-error" to { (client) ->
            val received = mutableListOf<EchoResponse>()
            expectStatus(Code.FAILED_PRECONDITION, "stop") {
                client.serverStream(request("s", count = 2, failCode = 9, failMessage = "stop")).collect { received += it }
            }
            expect(received.size == 2) { "expected 2 responses before the status, got ${received.size}" }
            received.forEachIndexed { index, response -> expectEcho(response, "s", index) }
        },
        "bidi" to { (client) ->
            // Each request is sent once the echo of the one before arrived.
            val messages = listOf("1", "2", "3")
            val requests = Channel<EchoRequest>(Channel.UNLIMITED)
            requests.send(request(messages[0]))
            var echoed = 0
            client.bidi(requests.consumeAsFlow()).collect { response ->
                expectEcho(response, messages[echoed], echoed)
                echoed++
                if (echoed < messages.size) requests.send(request(messages[echoed])) else requests.close()
            }
            expect(echoed == messages.size) { "expected ${messages.size} echoes, got $echoed" }
        },
        "bidi-error" to { (client) ->
            val requests = Channel<EchoRequest>(Channel.UNLIMITED)
            requests.send(request("1"))
            var echoed = 0
            expectStatus(Code.ABORTED, "abort") {
                client.bidi(requests.consumeAsFlow()).collect { response ->
                    expectEcho(response, "1", echoed)
                    echoed++
                    requests.send(request("", failCode = 10, failMessage = "abort"))
                }
            }
            expect(echoed == 1) { "expected 1 echo before the status, got $echoed" }
        },
        "unary-headers" to { (client) ->
            val response = ResponseMetadata()
            expectEcho(client.unary(request("hello")) { response.capture(withHeaderRequest()) }, "hello", 0)
            expectMetadata("headers", response.headers, "interop-header")
            expectMetadata("trailing metadata", response.trailers, "interop-trailer")
        },
        "server-stream-headers" to { (client) ->
            val response = ResponseMetadata()
            var index = 0
            client.serverStream(request("s", count = 2)) { response.capture(withHeaderRequest()) }.collect { echo ->
                // The headers arrive before the first message.
                expectMetadata("headers", response.headers, "interop-header")
                expectEcho(echo, "s", index++)
            }
            expect(index == 2) { "expected 2 responses, got $index" }
            expectMetadata("trailing metadata", response.trailers, "interop-trailer")
        },
        "compressed" to { (client) ->
            for (index in 0 until 2) expectEcho(client.unary(request(compressedMessage(index))), compressedMessage(index), 0)
            val sent = (0 until 3).map(::compressedMessage)
            val responses = client.bidi(sent.map { request(it) }.asFlow()).toList()
            expect(responses.size == sent.size) { "expected ${sent.size} responses, got ${responses.size}" }
            responses.forEachIndexed { index, response -> expectEcho(response, sent[index], index) }
        },
        "unreliable" to { (_, client) ->
            // Cronet has no datagram API, so the schema's unreliable marking changes nothing: HTTP/3
            // and HTTP/2 deliver every message on the stream and the server sees no datagrams.
            val sent = (0 until 50).map { "$it" } + "x".repeat(4096)
            val response = ResponseMetadata()
            val received =
                client
                    .bidi(sent.map { request(it, count = 1) }.asFlow()) { response.capture(this) }
                    .toList()
                    .map { echo ->
                        expect(echo.index == 0) { "expected response index 0, got ${echo.index}" }
                        echo.message
                    }
            expect(received.toSet().size == received.size) { "a response was delivered more than once" }
            expect(sent.containsAll(received)) { "a response was not one that was sent" }
            expect(received.size == sent.size) { "expected ${sent.size} responses, got ${received.size}" }
            expect(sent.last() in received) { "the 4096-byte echo is missing" }
            expectCounter(response.trailers, "interop-received", sent.size.toString())
            expectCounter(response.trailers, "interop-datagrams-received", "0")
        },
        "droppable" to { clients ->
            // Cronet has no unidirectional streams, so the schema's droppable marking changes nothing:
            // HTTP/3 and HTTP/2 keep every message on the call's stream, which is a reliable transport
            // for this scenario. Nothing is lost and the server sees no message stream. This client has
            // no way to supersede its requests (there is no supersede API), so the step is left out;
            // the `last` request still asks the server to supersede its responses, which does nothing
            // to a call whose responses are all on the stream.
            droppable(clients, tagged = false)
        },
        // droppable with message options: this client has none to send its requests with, which a
        // transport without message streams would ignore anyway, so it sends the requests' fields
        // alone, and the server's tagged supersede, like droppable's, finds nothing to abandon.
        "droppable-tagged" to { clients -> droppable(clients, tagged = true) },
        // EditionsEcho, an edition 2024 schema, whose wire format the generated Java messages read
        // and write: presence of a string (present when empty), of messages and of enums, delimited
        // (group) fields, packed and expanded repeated fields, and a closed enum.
        "editions" to { clients ->
            val everything =
                EditionsRequest
                    .newBuilder()
                    .setText("")
                    .setCount(41)
                    .setPoint(point(-1, 2))
                    .addAllPacked(listOf(1, 2, 300))
                    .addAllExpanded(listOf(4, 5, 70000))
                    .setOpenLevel(OpenLevel.OPEN_LEVEL_HIGH)
                    .setClosedLevel(ClosedLevel.CLOSED_LEVEL_HIGH)
                    .addPoints(point(1, 2))
                    .addPoints(point(3, 4))
                    .build()
            expectEditions(
                "a request with every field",
                clients.editions.unary(everything),
                ExpectedEditions(
                    textPresent = true,
                    text = "",
                    count = 42,
                    point = point(2, -1),
                    packed = listOf(4, 5, 70000),
                    expanded = listOf(1, 2, 300),
                    openLevel = OpenLevel.OPEN_LEVEL_HIGH,
                    closedLevel = ClosedLevel.CLOSED_LEVEL_HIGH,
                    points = listOf(point(3, 4), point(1, 2)),
                ),
            )
            // Nothing set: the fields with presence stay absent, and the repeated ones empty.
            expectEditions("an empty request", clients.editions.unary(EditionsRequest.getDefaultInstance()), ExpectedEditions(count = 1))
        },
        "compressed-stream" to { (_, _, client) ->
            // Requests compress optimistically from the third message, without waiting for the answer,
            // and the handler still sends its headers. Field compression is never optimistic: the bidi
            // call waits for each echo, so every request after the first goes after the server's answer.
            val trailers = compressedBidi(client, headers = true)
            expectStreamCompressed("bidi", trailers, 6)
            expectFieldCompressed("bidi", trailers, compressedMessages.size - 1)
            expectStreamCompressed("client-stream", upload { requests, options -> client.clientStream(requests) { options(this) } }, 6)
        },
        "refused-stream" to { (_, _, client, refusing) ->
            // The server refuses the optimistic call and the client replays it, so each message
            // arrives once.
            upload { requests, options -> refusing.clientStream(requests) { options(this) } }
            // After the refusal the bidi call waits for the answer, which the server's ANSWER at
            // dispatch brings before its third message; that answer makes the client optimistic again.
            expectStreamCompressed("bidi", compressedBidi(client), 1)
            expectStreamCompressed("client-stream", upload { requests, options -> client.clientStream(requests) { options(this) } }, 6)
        },
        "compressed-plain" to { (_, _, client) ->
            repeat(2) { call ->
                val response = ResponseMetadata()
                val echo = client.plain(PlainMessage.newBuilder().setText(plainText).build()) { response.capture(this) }
                expect(echo.text == plainText) { "call $call: expected the ${plainText.length}-character text echoed" }
                // This client never compresses unary requests; the server may compress its response.
                expectCounter(response.trailers, "interop-plain-compressed-received", "0")
            }
        },
        // The call goes out on the scenarios' channel, after its handshake: Cronet manages its own
        // TLS state and this client never sends 0-RTT early data (see the TLS Resumption and 0-RTT
        // section of wiki/Connection-Lifecycle.md), so the server must report that it did not run
        // from it. Like the other runtimes' scenario, it runs last.
        "early-data" to { clients ->
            val response = ResponseMetadata()
            expectEcho(clients.earlyData.unary(request("late")) { response.capture(this) }, "late", 0)
            val expected = Metadata.of("interop-early-data" to "0".encodeToByteArray())
            expect(response.trailers == expected) { "expected trailing metadata {interop-early-data: 0}, got ${response.trailers}" }
        },
    )

private fun point(
    x: Int,
    y: Int,
): EditionsPoint =
    EditionsPoint
        .newBuilder()
        .setX(x)
        .setY(y)
        .build()

/**
 * What an `EditionsEcho.Unary` response holds. A field with presence, `text`, `point`, `open_level`
 * or `closed_level`, is null when the response must leave it absent.
 */
private data class ExpectedEditions(
    val textPresent: Boolean = false,
    val text: String? = null,
    val count: Int = 0,
    val point: EditionsPoint? = null,
    val packed: List<Int> = emptyList(),
    val expanded: List<Int> = emptyList(),
    val openLevel: OpenLevel? = null,
    val closedLevel: ClosedLevel? = null,
    val points: List<EditionsPoint> = emptyList(),
)

/** Checks every field of [response], and the presence of each field that has it, against [expected]. */
private fun expectEditions(
    what: String,
    response: EditionsResponse,
    expected: ExpectedEditions,
) {
    fun <T> field(
        name: String,
        want: T,
        got: T,
    ) = expect(got == want) { "$what: expected $name ${describe(want)}, got ${describe(got)}" }
    field("text_present", expected.textPresent, response.textPresent)
    field("text", expected.text, response.text.takeIf { response.hasText() })
    field("count", expected.count, response.count)
    field("point", expected.point, response.point.takeIf { response.hasPoint() })
    field("packed", expected.packed, response.packedList)
    field("expanded", expected.expanded, response.expandedList)
    field("open_level", expected.openLevel, response.openLevel.takeIf { response.hasOpenLevel() })
    field("closed_level", expected.closedLevel, response.closedLevel.takeIf { response.hasClosedLevel() })
    field("points", expected.points, response.pointsList)
}

/** [value] as a failure message shows it: absent when null, and a string in quotes. */
private fun describe(value: Any?): String =
    when (value) {
        null -> "absent"
        is String -> "\"$value\""
        else -> value.toString().trim().replace('\n', ' ')
    }

/** The response headers, trailing metadata and protocol of one call, reported through its options. */
private class ResponseMetadata {
    @Volatile
    private var headersOrNull: Metadata? = null

    @Volatile
    private var trailersOrNull: Metadata? = null

    @Volatile
    private var protocolOrNull: HttpProtocol? = null

    val headers: Metadata
        get() = headersOrNull ?: throw AssertionError("no response headers were reported")

    val trailers: Metadata
        get() = trailersOrNull ?: throw AssertionError("no trailing metadata was reported")

    val protocol: HttpProtocol
        get() = protocolOrNull ?: throw AssertionError("no response protocol was reported")

    fun capture(options: CallOptions): CallOptions =
        options.copy(
            onResponseHeaders = { headersOrNull = it },
            onResponseMetadata = { trailersOrNull = it },
            onProtocol = { protocolOrNull = it },
        )
}

/** The eight messages of the stream compression scenarios. */
private val compressedMessages = (0 until 8).map(::compressedMessage)

/**
 * `CompressedEcho.Bidi` sending [compressedMessages], each after the echo of the one before; returns
 * the trailing metadata. With [headers] the call asks for response headers and checks them, before
 * the first message, and the trailer that comes with them.
 */
private suspend fun compressedBidi(
    client: CompressedEchoClient,
    headers: Boolean = false,
): Metadata {
    val requests = Channel<EchoRequest>(Channel.UNLIMITED)
    requests.send(request(compressedMessages[0]))
    val response = ResponseMetadata()
    var echoed = 0
    client.bidi(requests.consumeAsFlow()) { response.capture(if (headers) withHeaderRequest() else this) }.collect { echo ->
        if (headers && echoed == 0) expectMetadata("headers", response.headers, "interop-header")
        expectEcho(echo, compressedMessages[echoed], echoed)
        echoed++
        if (echoed < compressedMessages.size) requests.send(request(compressedMessages[echoed])) else requests.close()
    }
    expect(echoed == compressedMessages.size) { "expected ${compressedMessages.size} echoes, got $echoed" }
    if (headers) expectCounter(response.trailers, "interop-trailer", "h")
    return response.trailers
}

/**
 * A client-streaming echo of [compressedMessages], sent without waiting through [call], which gets
 * the requests and the call options to apply; checks the echo and returns the trailing metadata.
 */
private suspend fun upload(call: suspend (Flow<EchoRequest>, (CallOptions) -> CallOptions) -> EchoResponse): Metadata {
    val response = ResponseMetadata()
    val echo = call(compressedMessages.map(::request).asFlow()) { response.capture(it) }
    expectEcho(echo, compressedMessages.joinToString(""), compressedMessages.size)
    return response.trailers
}

/**
 * Checks that a server that reports field-compressed requests, as one that implements field
 * compression does, received at least [minimum] of the call's requests so: more than zstd alone,
 * which starts from the third message, could have compressed. Servers without the report are not
 * checked.
 */
private fun expectFieldCompressed(
    what: String,
    trailers: Metadata,
    minimum: Int,
) {
    val value = trailers["interop-field-compressed-received"] ?: return
    val received = value.decodeToString().toIntOrNull()
    expect(received != null && received >= minimum) {
        "$what: expected trailing metadata interop-field-compressed-received of at least $minimum, got ${value.decodeToString()}"
    }
}

/**
 * Checks that the server received at least [minimum] requests of the call stream-compressed. The
 * server counts field-compressed requests too, so this holds whichever of them the call used.
 */
private fun expectStreamCompressed(
    what: String,
    trailers: Metadata,
    minimum: Int,
) {
    val compressed = trailers["interop-stream-compressed-received"]?.decodeToString()?.toIntOrNull()
    expect(compressed != null && compressed >= minimum) {
        "$what: expected trailing metadata interop-stream-compressed-received of at least $minimum, got $compressed"
    }
}

private fun expectCounter(
    metadata: Metadata,
    key: String,
    expected: String,
) {
    val actual = metadata[key]?.decodeToString()
    expect(actual == expected) { "expected trailing metadata $key=$expected, got $actual" }
}

private fun suffix(value: String): Metadata = Metadata.of("interop-suffix" to value.encodeToByteArray())

private fun CallOptions.withHeaderRequest(): CallOptions = copy(metadata = Metadata.of("interop-header" to "h".encodeToByteArray()))

private fun expectMetadata(
    what: String,
    actual: Metadata,
    key: String,
) {
    expect(actual == Metadata.of(key to "h".encodeToByteArray())) { "expected $what {$key: h}, got $actual" }
}

/**
 * The droppable scenario, or droppable-tagged when [tagged] is set: then the large requests are of
 * group 1 and layer 1, a key of group 2 and a `late` request of group 1 follow them, and the `last`
 * request supersedes layer 1 only.
 * The large messages are distinct (the index as two digits, padded with 'x'), so that every response
 * can be matched to its request.
 */
private suspend fun droppable(
    clients: Clients,
    tagged: Boolean,
) {
    val large = (0 until 20).map { "%02d".format(it).padEnd(16384, 'x') }
    val key = "20".padEnd(16384, 'x')
    // Cronet has no message streams, so the `late` request, of a group superseded before it, arrives too.
    val counts = mapOf("first" to 1, "last" to 3) + large.associateWith { 1 } + (if (tagged) mapOf(key to 1, "late" to 1) else emptyMap())
    val requests = Channel<EchoRequest>(Channel.UNLIMITED)
    requests.send(request("first", count = 1))
    val response = ResponseMetadata()
    val received = mutableListOf<EchoResponse>()
    clients.droppable.bidi(requests.consumeAsFlow()) { response.capture(this) }.collect { echo ->
        received += echo
        // The large requests go out without waiting for their echoes, once the first one came back.
        if (received.size == 1) {
            if (tagged) {
                for (message in large) requests.send(request(message, count = 1, group = 1, layer = 1))
                // The key asks for its response with an urgency of its own, which the Cronet transport,
                // without message streams, has nowhere to apply.
                requests.send(request(key, count = 1, group = 2, urgency = 0))
                requests.send(request("late", count = 1, group = 1, layer = 1))
                requests.send(request("last", count = 3, supersede = true, group = 2, supersedeFromLayer = 1))
            } else {
                for (message in large) requests.send(request(message, count = 1))
                requests.send(request("last", count = 3, supersede = true))
            }
            requests.close()
        }
    }
    val seen = mutableSetOf<Pair<String, Int>>()
    for (echo in received) {
        val count = counts[echo.message]
        expect(
            count != null && echo.index < count,
        ) { "received a response that was never requested: ${echo.message.take(16)} ${echo.index}" }
        expect(seen.add(echo.message to echo.index)) { "received the response ${echo.message.take(16)} ${echo.index} twice" }
    }
    for ((message, index) in listOf("first" to 0, "last" to 0, "last" to 1, "last" to 2)) {
        expect((message to index) in seen) { "the response ($message, $index) is missing" }
    }
    if (tagged) {
        expect((key to 0) in seen) { "the key's response is missing" }
        expect(("late" to 0) in seen) { "the late request's response is missing on a transport without message streams" }
    }
    // A reliable transport: every request arrives, every response comes back, and none of
    // them on a message stream.
    val total = counts.values.sum()
    expect(received.size == total) { "expected $total responses, got ${received.size}" }
    expectCounter(response.trailers, "interop-received", (counts.size).toString())
    expectCounter(response.trailers, "interop-message-streams-received", "0")
}

private fun request(
    message: String,
    count: Int = 0,
    failCode: Int = 0,
    failMessage: String = "",
    supersede: Boolean = false,
    group: Long = 0,
    layer: Int = 0,
    supersedeFromLayer: Int = 0,
    urgency: Int? = null,
): EchoRequest =
    EchoRequest
        .newBuilder()
        .apply { if (urgency != null) setUrgency(urgency) }
        .setMessage(message)
        .setCount(count)
        .setFailCode(failCode)
        .setFailMessage(failMessage)
        .setSupersede(supersede)
        .setGroup(group)
        .setLayer(layer)
        .setSupersedeFromLayer(supersedeFromLayer)
        .build()

private fun expect(
    condition: Boolean,
    message: () -> String,
) {
    if (!condition) throw AssertionError(message())
}

private fun expectEcho(
    response: EchoResponse,
    message: String,
    index: Int,
) {
    expect(response.message == message && response.index == index) {
        "expected (${message.take(32)}, $index), got (${response.message.take(32)}, ${response.index})"
    }
}

private suspend fun expectStatus(
    code: Code,
    message: String,
    call: suspend () -> Unit,
): TrevRpcException {
    val failure =
        try {
            call()
            null
        } catch (error: TrevRpcException) {
            error
        } ?: throw AssertionError("expected status $code \"$message\", but the call succeeded")
    expect(failure.status.code == code && failure.status.message == message) {
        "expected status $code \"$message\", got ${failure.status.code} \"${failure.status.message}\""
    }
    return failure
}

private fun validatedRequest(message: String): ValidatedRequest = ValidatedRequest.newBuilder().setMessage(message).build()

/**
 * The validation scenario's client-side check: protovalidate-javalite with the rules of
 * `validated.proto`, which protoc-gen-protovalidate-javalite compiled with the interop client. It
 * counts the requests it rejects, so the scenario can tell its rejections from the server's.
 */
private val checked = RejectionCounter(ProtovalidateValidator(Validator.fromEncoded(ValidatedValidationRules.encoded())))

/** [validator], counting the requests it rejects in [rejected]. */
private class RejectionCounter(
    private val validator: RequestValidator,
) : RequestValidator {
    val rejected = AtomicInteger()

    override fun <T : Any> validateFunc(messageClass: Class<T>): ((T) -> Unit)? {
        val validate = validator.validateFunc(messageClass) ?: return null
        return { message ->
            try {
                validate(message)
            } catch (error: TrevRpcException) {
                rejected.incrementAndGet()
                throw error
            }
        }
    }
}

/**
 * Runs a call that must fail with `INVALID_ARGUMENT` and a `buf.validate.Violations` detail
 * holding one violation of [rule], on the field named [field], or on the message itself when
 * [field] is empty.
 */
private suspend fun expectViolation(
    what: String,
    rule: String,
    field: String,
    call: suspend () -> Unit,
) {
    val failure =
        try {
            call()
            null
        } catch (error: TrevRpcException) {
            error
        } ?: throw AssertionError("$what: expected INVALID_ARGUMENT, but the call succeeded")
    expect(failure.status.code == Code.INVALID_ARGUMENT) {
        "$what: expected INVALID_ARGUMENT, got ${failure.status.code} \"${failure.status.message}\""
    }
    val violations = failure.status.findDetails("buf.validate.Violations", Violations.parser()).flatMap { it.violationsList }
    expect(violations.size == 1) { "$what: expected one violation, got ${violations.size} in ${failure.status.details}" }
    val violation = violations.single()
    val path = violation.field.elementsList.joinToString(".") { it.fieldName }
    expect(violation.ruleId == rule && path == field) {
        "$what: got rule \"${violation.ruleId}\" on field \"$path\", want \"$rule\" on \"$field\""
    }
}

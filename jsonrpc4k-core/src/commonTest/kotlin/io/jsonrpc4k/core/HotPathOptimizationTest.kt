package io.jsonrpc4k.core

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertSame
import kotlin.test.assertTrue

@OptIn(ExperimentalSerializationApi::class)
class HotPathOptimizationTest {
    private val codec = JsonRpcCodec.Default

    // ===== Cursor-based JsonRpcMessageDecoder Tests =====

    @Test
    fun `pipelined fifty frames in a single feed decode cleanly across window boundaries`() {
        val expected =
            (1..50).map { index ->
                when (index % 3) {
                    0 ->
                        RequestMessage(
                            id = RequestId.of(index.toLong()),
                            method = "method/$index",
                            params =
                                buildJsonObject {
                                    put("text", "payload-$index-世界-".repeat(80))
                                },
                        )
                    1 ->
                        NotificationMessage(
                            method = "notify/$index",
                            params = JsonPrimitive("note-$index-🌍".repeat(60)),
                        )
                    else ->
                        ResponseMessage.success(
                            id = RequestId.of("req-$index"),
                            result = JsonPrimitive("ok-$index"),
                        )
                }
            }
        val combined = expected.fold(ByteArray(0)) { acc, msg -> acc + codec.encode(msg) }
        assertTrue(combined.size > JsonRpcCodec.MAX_HEADER_LENGTH * 2)

        val decoder = JsonRpcMessageDecoder(codec, InboundResourceLimits(128 * 1024, 16, 128 * 1024))
        val decoded = decoder.feed(combined).messages()
        assertEquals(expected, decoded)
        assertTrue(decoder.bufferCapacity <= 64 * 1024)
    }

    @Test
    fun `byte by byte feeding across header delimiter and body boundaries decodes identically`() {
        val messages =
            listOf(
                RequestMessage(RequestId.of(1), "alpha", JsonPrimitive("hello 世界")),
                NotificationMessage("beta", JsonPrimitive("emoji 🌍")),
                ResponseMessage.success(RequestId.of(1), JsonPrimitive("done")),
            )
        val wire = messages.fold(ByteArray(0)) { acc, msg -> acc + codec.encode(msg) }
        val decoder = JsonRpcMessageDecoder(codec, InboundResourceLimits(4096, 8, 4096))
        val actual = mutableListOf<Message>()
        for (byte in wire) {
            actual.addAll(decoder.feed(byteArrayOf(byte)).messages())
        }
        assertEquals(messages, actual)
    }

    @Test
    fun `decoder shrinks oversized buffer after draining a large frame`() {
        val decoder = JsonRpcMessageDecoder(codec)
        val largeBody = "a".repeat(80 * 1024)
        val largeMessage = NotificationMessage("textDocument/didOpen", JsonPrimitive(largeBody))
        val smallMessage = NotificationMessage("textDocument/didSave", JsonPrimitive("ok"))

        val largeDecoded = decoder.feed(codec.encode(largeMessage)).messages()
        assertEquals(listOf<Message>(largeMessage), largeDecoded)
        assertEquals(0, decoder.bufferCapacity)

        val smallDecoded = decoder.feed(codec.encode(smallMessage)).messages()
        assertEquals(listOf<Message>(smallMessage), smallDecoded)
        assertEquals(1024, decoder.bufferCapacity)
    }

    @Test
    fun `decoder handles coalesced large and small frames in both orders`() {
        val largeMessage = NotificationMessage("large", JsonPrimitive("z".repeat(72 * 1024)))
        val smallMessage = NotificationMessage("small", JsonPrimitive("tiny"))
        val largeFrame = codec.encode(largeMessage)
        val smallFrame = codec.encode(smallMessage)

        val decoderA = JsonRpcMessageDecoder(codec)
        assertEquals(listOf<Message>(largeMessage, smallMessage), decoderA.feed(largeFrame + smallFrame).messages())
        assertEquals(1024, decoderA.bufferCapacity)

        val decoderB = JsonRpcMessageDecoder(codec)
        assertEquals(listOf<Message>(smallMessage, largeMessage), decoderB.feed(smallFrame + largeFrame).messages())
        assertEquals(0, decoderB.bufferCapacity)
    }

    @Test
    fun `decoder compacts unread tail bytes in place without losing partial header search state`() {
        val decoder = JsonRpcMessageDecoder(codec)
        val first = NotificationMessage("first", JsonPrimitive("x".repeat(600)))
        val second = NotificationMessage("second", JsonPrimitive("y".repeat(600)))
        val firstFrame = codec.encode(first)
        val secondFrame = codec.encode(second)
        val splitAt = secondFrame.indexOfDelimiter() - 1

        val part1 = firstFrame + secondFrame.copyOfRange(0, splitAt)
        val part2 = secondFrame.copyOfRange(splitAt, secondFrame.size)

        assertEquals(listOf<Message>(first), decoder.feed(part1).messages())
        assertEquals(listOf<Message>(second), decoder.feed(part2).messages())
    }

    // ===== Slice-based JsonNestingGuard Tests =====

    @Test
    fun `nesting guard ignores bytes before startIndex and after endIndex`() {
        val prefix = "[[[[[[[[[[[[[[[[[[[["
        val body = """{"jsonrpc":"2.0","method":"ok","params":[1,2,3]}"""
        val suffix = "{{{{{{{{{{{{{{{{{{{{"
        val combined = (prefix + body + suffix).encodeToByteArray()
        val start = prefix.length
        val end = start + body.length

        JsonNestingGuard(maximum = 2, allowComments = false).check(combined, startIndex = start, endIndex = end)
        assertFailsWith<JsonRpcProtocolException> {
            JsonNestingGuard(maximum = 1, allowComments = false).check(combined, startIndex = start, endIndex = end)
        }
    }

    @Test
    fun `nesting guard does not read past endIndex for two character comment tokens`() {
        val withTrailingSlash = """{"a":1}/*[[[""".encodeToByteArray()
        val sliceEnd = """{"a":1}/""".length
        JsonNestingGuard(maximum = 1, allowComments = true).check(withTrailingSlash, startIndex = 0, endIndex = sliceEnd)

        val unclosedComment = """{"a":/*x*/[[[]]]""".encodeToByteArray()
        val beforeSlash = """{"a":/*x*""".length
        JsonNestingGuard(maximum = 1, allowComments = true).check(unclosedComment, startIndex = 0, endIndex = beforeSlash)
    }

    @Test
    fun `nesting guard rejects invalid slice bounds`() {
        val bytes = "{}".encodeToByteArray()
        assertFailsWith<IllegalArgumentException> { JsonNestingGuard(2, false).check(bytes, startIndex = -1, endIndex = 2) }
        assertFailsWith<IllegalArgumentException> { JsonNestingGuard(2, false).check(bytes, startIndex = 2, endIndex = 1) }
        assertFailsWith<IllegalArgumentException> { JsonNestingGuard(2, false).check(bytes, startIndex = 0, endIndex = 3) }
    }

    // ===== decodePayload Fast-Path and Fallback Tests =====

    @Test
    fun `decodePayload distinguishes parse error and invalid request for objects and batches`() {
        assertEquals(Payload.Invalid.PARSE_ERROR, codec.decodePayload(""))
        assertEquals(Payload.Invalid.PARSE_ERROR, codec.decodePayload("   \t\r\n  "))
        assertEquals(Payload.Invalid.PARSE_ERROR, codec.decodePayload("""{"jsonrpc":"2.0","method":"""))
        assertEquals(Payload.Invalid.PARSE_ERROR, codec.decodePayload("""{"jsonrpc":"2.0","method":"a"} trailing"""))
        assertEquals(Payload.Invalid.PARSE_ERROR, codec.decodePayload("""  {"jsonrpc":"2.0","method":"a"} {"b":1}"""))

        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("{}"))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("""{"foo":"bar"}"""))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("""{"jsonrpc":"1.0","method":"a"}"""))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("""{"jsonrpc":"2.0","id":1}"""))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("""{"jsonrpc":"2.0","method":123}"""))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("""{"jsonrpc":"2.0","id":1.5,"method":"a"}"""))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("[]"))
        assertEquals(Payload.Invalid.INVALID_REQUEST, codec.decodePayload("true"))

        val single = codec.decodePayload(" \r\n\t {\"jsonrpc\":\"2.0\",\"method\":\"ping\"}")
        assertEquals(Payload.Single(NotificationMessage("ping")), single)

        val batch = codec.decodePayload("""[{"jsonrpc":"2.0","method":"a"},{"bad":1}]""")
        assertEquals(Payload.Batch(listOf(NotificationMessage("a"), null)), batch)
    }

    @Test
    fun `decodePayload preserves comment handling when allowComments is enabled`() {
        val commentCodec =
            JsonRpcCodec(
                Json {
                    ignoreUnknownKeys = true
                    isLenient = true
                    allowComments = true
                },
            )
        val lineCommented = "// leading comment\n{\"jsonrpc\":\"2.0\",\"method\":\"ok\"}"
        assertEquals(Payload.Single(NotificationMessage("ok")), commentCodec.decodePayload(lineCommented))

        val blockCommented = "/* block */ [{\"jsonrpc\":\"2.0\",\"method\":\"batch\"}]"
        assertEquals(Payload.Batch(listOf(NotificationMessage("batch"))), commentCodec.decodePayload(blockCommented))

        assertEquals(Payload.Invalid.INVALID_REQUEST, commentCodec.decodePayload("/* c */ {\"foo\":1}"))
        assertEquals(Payload.Invalid.PARSE_ERROR, commentCodec.decodePayload("/* c */ {\"foo\":"))
    }

    // ===== Single-Allocation Framing and Surrogate Fast-Path Tests =====

    @Test
    fun `frameWireBytes writes exact ASCII Content-Length headers across digit boundaries`() {
        for (size in listOf(0, 1, 9, 10, 99, 100, 999, 1_000, 10_000, 100_000)) {
            val body = ByteArray(size) { ('a'.code + (it % 26)).toByte() }
            val expected = "Content-Length: $size\r\n\r\n".encodeToByteArray() + body
            val actual = frameWireBytes(body)
            assertContentEquals(expected, actual, "Mismatch for payload size $size")
            assertEquals(expected.size - size, wireHeaderSize(size))
        }
    }

    @Test
    fun `codec encode matches exact wire bytes for utf8 and lone surrogates`() {
        val loneSurrogates = "${0xD800.toChar()}-mid-${0xDC00.toChar()}"
        val messages =
            listOf(
                NotificationMessage("ascii"),
                NotificationMessage("utf8", JsonPrimitive("Hello 世界 🌍")),
                NotificationMessage("surrogate", JsonPrimitive(loneSurrogates)),
            )
        for (message in messages) {
            val encoded = codec.encode(message)
            val wire = encoded.decodeToString(throwOnInvalidSequence = true)
            val header = wire.substringBefore("\r\n\r\n")
            val body = wire.substringAfter("\r\n\r\n")
            assertEquals("Content-Length: ${body.encodeToByteArray().size}", header)
            val decoded = JsonRpcMessageDecoder(codec).feed(encoded).messages().single()
            assertEquals(message, decoded)
        }
    }

    @Test
    fun `escapeLoneJsonSurrogates returns same string instance when no surrogates exist`() {
        val ascii = """{"jsonrpc":"2.0","method":"textDocument/hover","params":{"line":42}}"""
        assertSame(ascii, ascii.escapeLoneJsonSurrogates())

        val utf8Bmp = """{"jsonrpc":"2.0","method":"test","params":{"text":"Hello 世界"}}"""
        assertSame(utf8Bmp, utf8Bmp.escapeLoneJsonSurrogates())

        assertFailsWith<JsonRpcProtocolException> {
            ascii.escapeLoneJsonSurrogates(maxCharacters = ascii.length - 1)
        }
    }

    // ===== Lock-Free Dispatcher Copy-on-Write Concurrency Tests =====

    @Test
    fun `dispatcher supports concurrent lookups while registering request and notification handlers`() =
        runTest {
            val dispatcher = Dispatcher()
            val peer = dispatcher.newPeer()
            dispatcher.onRequest("stable/req") { _: JsonElement? -> JsonPrimitive("stable") }
            dispatcher.onNotification("stable/note") { _: JsonElement? -> }

            withContext(Dispatchers.Default) {
                val writer =
                    launch {
                        repeat(100) { i ->
                            dispatcher.onRequest("dynamic/req/$i") { _: JsonElement? -> JsonPrimitive(i) }
                            dispatcher.onNotification("dynamic/note/$i") { _: JsonElement? -> }
                        }
                    }

                val readers =
                    (0 until 4).map { worker ->
                        async {
                            repeat(200) { step ->
                                val stableResponse =
                                    peer.dispatch(
                                        RequestMessage(
                                            id = RequestId.of((worker * 1000 + step).toLong()),
                                            method = "stable/req",
                                        ),
                                    )
                                assertEquals(JsonPrimitive("stable"), stableResponse?.result)

                                val dynamicIndex = step % 100
                                val dynamicResponse =
                                    peer.dispatch(
                                        RequestMessage(
                                            id = RequestId.of((worker * 1000 + step + 500).toLong()),
                                            method = "dynamic/req/$dynamicIndex",
                                        ),
                                    )
                                val error = dynamicResponse?.error
                                if (error != null) {
                                    assertEquals(ResponseError.METHOD_NOT_FOUND, error.code)
                                } else {
                                    assertEquals(JsonPrimitive(dynamicIndex), dynamicResponse?.result)
                                }

                                peer.dispatch(NotificationMessage("stable/note"))
                                peer.dispatch(NotificationMessage("dynamic/note/$dynamicIndex"))
                            }
                        }
                    }

                listOf(writer).joinAll()
                readers.awaitAll()
            }

            // Every dynamically registered handler is visible after registration completes.
            repeat(100) { i ->
                val response = peer.dispatch(RequestMessage(id = RequestId.of(i.toLong()), method = "dynamic/req/$i"))
                assertEquals(JsonPrimitive(i), assertIs<ResponseMessage>(response).result)
            }
        }

    private fun ByteArray.indexOfDelimiter(): Int {
        val needle = "\r\n\r\n".encodeToByteArray()
        for (i in 0..(size - needle.size)) {
            if ((0 until needle.size).all { j -> this[i + j] == needle[j] }) return i
        }
        error("Header delimiter not found")
    }
}

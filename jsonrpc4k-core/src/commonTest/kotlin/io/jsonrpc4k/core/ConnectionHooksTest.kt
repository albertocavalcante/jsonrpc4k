package io.jsonrpc4k.core

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@Serializable
private data class EchoIdParams(
    val text: String,
)

@Serializable
private data class EchoIdResult(
    val idText: String,
    val text: String,
)

private class FatalHookError : Error("fatal hook error")

private data class ObservedEvent(
    val direction: MessageDirection,
    val message: Message,
)

class ConnectionHooksTest {
    private val policy = BoundedDispatchPolicy(maxConcurrentRequests = 4, maxQueuedMessages = 8)
    private val inboundLimits =
        InboundResourceLimits(
            maxFrameBodyBytes = 65_536,
            maxJsonNesting = 32,
            maxApplicationBodyBytes = 65_536,
        )
    private val outboundLimits =
        OutboundResourceLimits(
            maxFrameWireBytes = 65_536,
            maxRetainedWireBytes = 65_536,
            maxOutstandingFrames = 8,
            maxPendingProducers = 8,
            controlReserveBytes = 65_536,
            controlReserveFrames = 4,
            maxNodes = 10_000,
            maxJsonNesting = 32,
        )

    private fun allModes(
        scope: CoroutineScope,
        hooks: ConnectionHooks = ConnectionHooks.None,
    ): List<Connection> =
        listOf(
            Connection(scope = scope, hooks = hooks),
            Connection(policy = policy, scope = scope, hooks = hooks),
            Connection(policy = policy, limits = inboundLimits, scope = scope, hooks = hooks),
            Connection(
                policy = policy,
                inboundLimits = inboundLimits,
                outboundLimits = outboundLimits,
                scope = scope,
                hooks = hooks,
            ),
        )

    // ===== RequestErrorHandler Tests =====

    @Test
    fun `onRequestError maps uncaught exception to custom ResponseError with data`() =
        runTest {
            val calls = mutableListOf<Triple<String, RequestId, Throwable>>()
            val customData = buildJsonObject { put("kind", "domain") }
            val hooks =
                ConnectionHooks(
                    onRequestError = { method, id, error ->
                        calls.add(Triple(method, id, error))
                        ResponseError(code = -32042, message = "Mapped: $method", data = customData)
                    },
                )
            val dispatcher = Dispatcher(hooks = hooks)
            val peer = dispatcher.newPeer()

            dispatcher.onRequest("work/fail") { _: JsonElement? ->
                throw IllegalStateException("internal secret")
            }

            val numericResponse = peer.dispatch(RequestMessage(id = RequestId.of(7), method = "work/fail"))
            val stringResponse = peer.dispatch(RequestMessage(id = RequestId.of("req-a"), method = "work/fail"))

            val numericError = assertNotNull(numericResponse?.error)
            assertEquals(-32042, numericError.code)
            assertEquals("Mapped: work/fail", numericError.message)
            assertEquals(customData, numericError.data)

            val stringError = assertNotNull(stringResponse?.error)
            assertEquals(-32042, stringError.code)
            assertEquals(customData, stringError.data)

            assertEquals(2, calls.size)
            assertEquals("work/fail", calls[0].first)
            assertEquals(RequestId.of(7), calls[0].second)
            assertIs<IllegalStateException>(calls[0].third)
            assertEquals(RequestId.of("req-a"), calls[1].second)
        }

    @Test
    fun `onRequestError returning null falls back to generic internal error without leaking message`() =
        runTest {
            var called = false
            val hooks =
                ConnectionHooks(
                    onRequestError = { _, _, _ ->
                        called = true
                        null
                    },
                )
            val dispatcher = Dispatcher(hooks = hooks)
            val peer = dispatcher.newPeer()

            dispatcher.onRequest("secret/fail") { _: JsonElement? ->
                throw IllegalArgumentException("db-password-12345")
            }

            val response = peer.dispatch(RequestMessage(id = RequestId.of(1), method = "secret/fail"))
            val error = assertNotNull(response?.error)
            assertTrue(called)
            assertEquals(ResponseError.INTERNAL_ERROR, error.code)
            assertEquals("Internal error", error.message)
            assertNull(error.data)
            assertFalse(error.message.contains("db-password"))
        }

    @Test
    fun `onRequestError throwing Exception falls back safely to generic internal error`() =
        runTest {
            val hooks =
                ConnectionHooks(
                    onRequestError = { _, _, _ ->
                        error("hook-secret-crash")
                    },
                )
            val dispatcher = Dispatcher(hooks = hooks)
            val peer = dispatcher.newPeer()

            dispatcher.onRequest("double/fail") { _: JsonElement? ->
                throw IllegalStateException("handler-secret-crash")
            }

            val response = peer.dispatch(RequestMessage(id = RequestId.of(9), method = "double/fail"))
            val error = assertNotNull(response?.error)
            assertEquals(ResponseError.INTERNAL_ERROR, error.code)
            assertEquals("Internal error", error.message)
            assertNull(error.data)
        }

    @Test
    fun `onRequestError is not invoked for JsonRpcException`() =
        runTest {
            var called = false
            val hooks =
                ConnectionHooks(
                    onRequestError = { _, _, _ ->
                        called = true
                        ResponseError(-32099, "should not happen")
                    },
                )
            val dispatcher = Dispatcher(hooks = hooks)
            val peer = dispatcher.newPeer()
            val detail = JsonPrimitive("missing field")

            dispatcher.onRequest("explicit/error") { _: JsonElement? ->
                throw JsonRpcException(ResponseError.INVALID_PARAMS, "Bad input", detail)
            }

            val response = peer.dispatch(RequestMessage(id = RequestId.of(3), method = "explicit/error"))
            val error = assertNotNull(response?.error)
            assertFalse(called)
            assertEquals(ResponseError.INVALID_PARAMS, error.code)
            assertEquals("Bad input", error.message)
            assertEquals(detail, error.data)
        }

    @Test
    fun `onRequestError is not invoked for direct CancellationException`() =
        runTest {
            var called = false
            val hooks =
                ConnectionHooks(
                    onRequestError = { _, _, _ ->
                        called = true
                        ResponseError(-32099, "should not happen")
                    },
                )
            val dispatcher = Dispatcher(hooks = hooks)
            val peer = dispatcher.newPeer()

            dispatcher.onRequest("cancel/direct") { _: JsonElement? ->
                throw CancellationException("caller cancelled")
            }

            assertFailsWith<CancellationException> {
                peer.dispatch(RequestMessage(id = RequestId.of(4), method = "cancel/direct"))
            }
            assertFalse(called)
        }

    @Test
    fun `onRequestError is not invoked on cancelRequest and peer receives RequestCancelled`() =
        runTest {
            var called = false
            val hooks =
                ConnectionHooks(
                    onRequestError = { _, _, _ ->
                        called = true
                        ResponseError(-32099, "should not happen")
                    },
                )
            val connection =
                Connection(
                    policy = policy,
                    inboundLimits = inboundLimits,
                    outboundLimits = outboundLimits,
                    scope = backgroundScope,
                    hooks = hooks,
                )
            val frames = backgroundScope.outgoingFrames(connection)
            val entered = CompletableDeferred<Unit>()
            val never = CompletableDeferred<Unit>()

            connection.onRequest("slow") { _: JsonElement? ->
                entered.complete(Unit)
                never.await()
                JsonPrimitive("done")
            }

            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":11,"method":"slow"}"""))
            entered.await()
            connection.receive(wireFrame("""{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":11}}"""))

            val reply = assertIs<JsonObject>(wireJson(frames.nextFrame()))
            assertEquals(11, reply["id"]?.jsonPrimitive?.int)
            assertEquals(
                ResponseError.REQUEST_CANCELLED,
                reply["error"]
                    ?.jsonObject
                    ?.get("code")
                    ?.jsonPrimitive
                    ?.int,
            )
            assertFalse(called)
            connection.close()
        }

    @Test
    fun `onRequestError works end to end across all connection dispatch modes`() =
        runTest {
            val hooks =
                ConnectionHooks(
                    onRequestError = { method, id, _ ->
                        ResponseError(code = -32010, message = "$method:$id")
                    },
                )
            for (connection in allModes(backgroundScope, hooks)) {
                val frames = backgroundScope.outgoingFrames(connection)
                connection.onRequest("boom") { _: JsonElement? ->
                    throw IllegalStateException("unhandled")
                }
                connection.receive(wireFrame("""{"jsonrpc":"2.0","id":"err-1","method":"boom"}"""))
                val reply = assertIs<JsonObject>(wireJson(frames.nextFrame()))
                val error = reply["error"]?.jsonObject
                assertNotNull(error)
                assertEquals(-32010, error["code"]?.jsonPrimitive?.int)
                assertEquals("boom:err-1", error["message"]?.jsonPrimitive?.content)
                connection.close()
            }
        }

    // ===== NotificationErrorHandler Tests =====

    @Test
    fun `onNotificationError receives exception and isolates throwing hook across modes`() =
        runTest {
            for (throwFromHook in listOf(false, true)) {
                val recorded = mutableListOf<Pair<String, String?>>()
                val hooks =
                    ConnectionHooks(
                        onNotificationError = { method, exception ->
                            recorded.add(method to exception.message)
                            if (throwFromHook) error("hook exploded")
                        },
                    )
                for (connection in allModes(backgroundScope, hooks)) {
                    val frames = backgroundScope.outgoingFrames(connection)
                    connection.onNotification("bad/note") { _: JsonElement? ->
                        throw IllegalStateException("note failure")
                    }
                    connection.onRequest("ping") { _: JsonElement? -> JsonPrimitive("pong") }

                    connection.receive(wireFrame("""{"jsonrpc":"2.0","method":"bad/note"}"""))
                    connection.receive(wireFrame("""{"jsonrpc":"2.0","id":1,"method":"ping"}"""))

                    val reply = assertIs<JsonObject>(wireJson(frames.nextFrame()))
                    assertEquals(JsonPrimitive("pong"), reply["result"])
                    assertEquals(ConnectionState.Open, connection.state.value)
                    connection.close()
                }
                assertEquals(4, recorded.size)
                assertTrue(recorded.all { it == ("bad/note" to "note failure") })
            }
        }

    @Test
    fun `onNotificationError is not invoked for CancellationException`() =
        runTest {
            var called = false
            val dispatcher =
                Dispatcher(
                    hooks =
                        ConnectionHooks(
                            onNotificationError = { _, _ -> called = true },
                        ),
                )
            val peer = dispatcher.newPeer()

            dispatcher.onNotification("cancel/note") { _: JsonElement? ->
                throw CancellationException("cancelled")
            }

            assertFailsWith<CancellationException> {
                peer.dispatch(NotificationMessage("cancel/note"))
            }
            assertFalse(called)
        }

    // ===== onRequestWithId Tests =====

    @Test
    fun `onRequestWithId delivers exact numeric and string request ids on single requests`() =
        runTest {
            val connection = Connection(scope = backgroundScope)
            val frames = backgroundScope.outgoingFrames(connection)
            val seenIds = mutableListOf<RequestId>()

            connection.onRequestWithId("inspect") { id, params ->
                seenIds.add(id)
                buildJsonObject {
                    put("id", id.toString())
                    put("kind", if (id is RequestId.NumberId) "number" else "string")
                    put("params", params?.jsonPrimitive?.content ?: "none")
                }
            }

            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":42,"method":"inspect","params":"first"}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":"abc-9","method":"inspect","params":"second"}"""))

            val first = assertIs<JsonObject>(wireJson(frames.nextFrame()))
            val second = assertIs<JsonObject>(wireJson(frames.nextFrame()))

            assertEquals(
                "42",
                first["result"]
                    ?.jsonObject
                    ?.get("id")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(
                "number",
                first["result"]
                    ?.jsonObject
                    ?.get("kind")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(
                "abc-9",
                second["result"]
                    ?.jsonObject
                    ?.get("id")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(
                "string",
                second["result"]
                    ?.jsonObject
                    ?.get("kind")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(listOf(RequestId.of(42), RequestId.of("abc-9")), seenIds)
            connection.close()
        }

    @Test
    fun `onRequestWithId delivers exact request ids on concurrent requests in bounded mode`() =
        runTest {
            val connection =
                Connection(
                    policy = policy,
                    inboundLimits = inboundLimits,
                    outboundLimits = outboundLimits,
                    scope = backgroundScope,
                )
            val frames = backgroundScope.outgoingFrames(connection)
            val allEntered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            var enteredCount = 0

            connection.onRequestWithId("parallel") { id, _ ->
                enteredCount += 1
                if (enteredCount == 3) allEntered.complete(Unit)
                release.await()
                JsonPrimitive("reply:$id")
            }

            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":100,"method":"parallel"}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":"two","method":"parallel"}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":300,"method":"parallel"}"""))

            allEntered.await()
            release.complete(Unit)

            val replies = List(3) { assertIs<JsonObject>(wireJson(frames.nextFrame())) }
            val byId = replies.associate { it.getValue("id").jsonPrimitive.content to it.getValue("result").jsonPrimitive.content }
            assertEquals(
                mapOf(
                    "100" to "reply:100",
                    "two" to "reply:two",
                    "300" to "reply:300",
                ),
                byId,
            )
            connection.close()
        }

    @Test
    fun `onRequestWithId delivers exact request ids on batch requests across modes`() =
        runTest {
            for (connection in allModes(backgroundScope)) {
                val frames = backgroundScope.outgoingFrames(connection)
                connection.onRequestWithId("batchId") { id, _ -> JsonPrimitive("seen:$id") }

                connection.receive(
                    wireFrame(
                        """[{"jsonrpc":"2.0","id":1,"method":"batchId"},""" +
                            """{"jsonrpc":"2.0","id":"str-2","method":"batchId"}]""",
                    ),
                )

                val reply = assertIs<JsonArray>(wireJson(frames.nextFrame()))
                val byId =
                    reply.associate { entry ->
                        val obj = entry.jsonObject
                        obj.getValue("id").jsonPrimitive.content to obj.getValue("result").jsonPrimitive.content
                    }
                assertEquals(mapOf("1" to "seen:1", "str-2" to "seen:str-2"), byId)
                connection.close()
            }
        }

    @Test
    fun `onRequestWithId coexists with onRequest and typed handlers`() =
        runTest {
            val connection = Connection(scope = backgroundScope)
            val frames = backgroundScope.outgoingFrames(connection)

            connection.onRequest("plain") { params: JsonElement? -> params }
            connection.onRequestWithId<EchoIdParams, EchoIdResult>("typed") { id, params ->
                EchoIdResult(idText = id.toString(), text = params.text)
            }
            connection.onRequest("replace") { _: JsonElement? -> JsonPrimitive("old") }
            connection.onRequestWithId("replace") { id, _ -> JsonPrimitive("new:$id") }

            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":1,"method":"plain","params":"ok"}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":"t-2","method":"typed","params":{"text":"hi"}}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":3,"method":"replace"}"""))

            val r1 = assertIs<JsonObject>(wireJson(frames.nextFrame()))
            val r2 = assertIs<JsonObject>(wireJson(frames.nextFrame()))
            val r3 = assertIs<JsonObject>(wireJson(frames.nextFrame()))

            assertEquals(JsonPrimitive("ok"), r1["result"])
            assertEquals(
                "t-2",
                r2["result"]
                    ?.jsonObject
                    ?.get("idText")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(
                "hi",
                r2["result"]
                    ?.jsonObject
                    ?.get("text")
                    ?.jsonPrimitive
                    ?.content,
            )
            assertEquals(JsonPrimitive("new:3"), r3["result"])
            connection.close()
        }

    // ===== MessageObserver Tests =====

    @Test
    fun `MessageObserver observes inbound and outbound messages across all dispatch modes`() =
        runTest {
            val codec = JsonRpcCodec.Default
            for (connectionFactory in listOf<(CoroutineScope, ConnectionHooks) -> Connection>(
                { scope, hooks -> Connection(scope = scope, hooks = hooks) },
                { scope, hooks -> Connection(policy = policy, scope = scope, hooks = hooks) },
                { scope, hooks -> Connection(policy = policy, limits = inboundLimits, scope = scope, hooks = hooks) },
                { scope, hooks ->
                    Connection(
                        policy = policy,
                        inboundLimits = inboundLimits,
                        outboundLimits = outboundLimits,
                        scope = scope,
                        hooks = hooks,
                    )
                },
            )) {
                val events = mutableListOf<ObservedEvent>()
                val hooks =
                    ConnectionHooks(
                        onMessage = { direction, message ->
                            events.add(ObservedEvent(direction, message))
                        },
                    )
                val connection = connectionFactory(backgroundScope, hooks)
                val frames = backgroundScope.outgoingFrames(connection)

                connection.onRequest("ok") { params: JsonElement? -> params }
                connection.onRequest("err") { _: JsonElement? ->
                    throw JsonRpcException(ResponseError.INVALID_PARAMS, "bad")
                }
                connection.onNotification("ping") { _: JsonElement? -> }

                // 1. Outbound request + inbound response
                val pending = async { connection.request<JsonElement>("remote", JsonPrimitive("req")) }
                val outboundRequestFrame = frames.nextFrame()
                val outboundRequest =
                    assertIs<Payload.Single>(
                        codec.decodePayload(outboundRequestFrame.decodeToString().substringAfter("\r\n\r\n")),
                    ).message
                assertIs<RequestMessage>(outboundRequest)
                connection.receive(codec.encode(ResponseMessage.success(outboundRequest.id, JsonPrimitive("res"))))
                assertEquals(JsonPrimitive("res"), pending.await())

                // 2. Outbound notification
                connection.notify("out/note", JsonPrimitive(1))
                frames.nextFrame()

                // 3. Inbound notification
                connection.receive(wireFrame("""{"jsonrpc":"2.0","method":"ping","params":"hi"}"""))

                // 4. Inbound request + outbound success response
                connection.receive(wireFrame("""{"jsonrpc":"2.0","id":10,"method":"ok","params":"v"}"""))
                frames.nextFrame()

                // 5. Inbound request + outbound error response
                connection.receive(wireFrame("""{"jsonrpc":"2.0","id":11,"method":"err"}"""))
                frames.nextFrame()

                // 6. Invalid frame -> outbound parse error response (control reserve in bounded+outbound)
                connection.receive(wireFrame("{not json"))
                frames.nextFrame()

                assertEquals(
                    listOf(
                        ObservedEvent(MessageDirection.Outbound, RequestMessage(RequestId.of(1), "remote", JsonPrimitive("req"))),
                        ObservedEvent(MessageDirection.Inbound, ResponseMessage.success(RequestId.of(1), JsonPrimitive("res"))),
                        ObservedEvent(MessageDirection.Outbound, NotificationMessage("out/note", JsonPrimitive(1))),
                        ObservedEvent(MessageDirection.Inbound, NotificationMessage("ping", JsonPrimitive("hi"))),
                        ObservedEvent(MessageDirection.Inbound, RequestMessage(RequestId.of(10), "ok", JsonPrimitive("v"))),
                        ObservedEvent(MessageDirection.Outbound, ResponseMessage.success(RequestId.of(10), JsonPrimitive("v"))),
                        ObservedEvent(MessageDirection.Inbound, RequestMessage(RequestId.of(11), "err")),
                        ObservedEvent(
                            MessageDirection.Outbound,
                            ResponseMessage.error(RequestId.of(11), ResponseError.invalidParams("bad")),
                        ),
                        ObservedEvent(MessageDirection.Outbound, Payload.Invalid.PARSE_ERROR.response),
                    ),
                    events,
                )
                connection.close()
            }
        }

    @OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
    @Test
    fun `MessageObserver observes outbound and inbound cancelRequest in unbounded and bounded modes`() =
        runTest {
            for (bounded in listOf(false, true)) {
                val events = mutableListOf<ObservedEvent>()
                val hooks =
                    ConnectionHooks(
                        onMessage = { direction, message ->
                            events.add(ObservedEvent(direction, message))
                        },
                    )
                val connection =
                    if (bounded) {
                        Connection(
                            policy = policy,
                            inboundLimits = inboundLimits,
                            outboundLimits = outboundLimits,
                            scope = backgroundScope,
                            hooks = hooks,
                        )
                    } else {
                        Connection(scope = backgroundScope, hooks = hooks)
                    }
                val frames = backgroundScope.outgoingFrames(connection)

                // Outbound request cancelled by caller -> outbound $/cancelRequest
                val job = launch { connection.request<JsonElement>("hang", null) }
                frames.nextFrame()
                runCurrent()
                job.cancelAndJoin()
                frames.nextFrame()

                val expectedCancel =
                    NotificationMessage(
                        Dispatcher.CANCEL_REQUEST_METHOD,
                        buildJsonObject { put("id", 1L) },
                    )
                assertEquals(
                    listOf(
                        ObservedEvent(MessageDirection.Outbound, RequestMessage(RequestId.of(1), "hang")),
                        ObservedEvent(MessageDirection.Outbound, expectedCancel),
                    ),
                    events,
                )

                // Inbound $/cancelRequest in bounded mode cancels handler and emits RequestCancelled
                if (bounded) {
                    events.clear()
                    val entered = CompletableDeferred<Unit>()
                    val never = CompletableDeferred<Unit>()
                    connection.onRequest("block") { _: JsonElement? ->
                        entered.complete(Unit)
                        never.await()
                        null
                    }
                    connection.receive(wireFrame("""{"jsonrpc":"2.0","id":77,"method":"block"}"""))
                    entered.await()
                    connection.receive(wireFrame("""{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":77}}"""))
                    frames.nextFrame()

                    assertEquals(
                        listOf(
                            ObservedEvent(MessageDirection.Inbound, RequestMessage(RequestId.of(77), "block")),
                            ObservedEvent(
                                MessageDirection.Inbound,
                                NotificationMessage(Dispatcher.CANCEL_REQUEST_METHOD, buildJsonObject { put("id", 77L) }),
                            ),
                            ObservedEvent(
                                MessageDirection.Outbound,
                                ResponseMessage.error(RequestId.of(77), ResponseError.requestCancelled()),
                            ),
                        ),
                        events,
                    )
                }
                connection.close()
            }
        }

    @Test
    fun `MessageObserver observes batch inbound before dispatch and all outbound responses across modes`() =
        runTest {
            for (connectionFactory in listOf<(CoroutineScope, ConnectionHooks) -> Connection>(
                { scope, hooks -> Connection(scope = scope, hooks = hooks) },
                { scope, hooks -> Connection(policy = policy, scope = scope, hooks = hooks) },
                { scope, hooks ->
                    Connection(
                        policy = policy,
                        inboundLimits = inboundLimits,
                        outboundLimits = outboundLimits,
                        scope = scope,
                        hooks = hooks,
                    )
                },
            )) {
                val timeline = mutableListOf<String>()
                val events = mutableListOf<ObservedEvent>()
                val hooks =
                    ConnectionHooks(
                        onMessage = { direction, message ->
                            events.add(ObservedEvent(direction, message))
                            timeline.add("$direction:${message::class.simpleName}")
                        },
                    )
                val connection = connectionFactory(backgroundScope, hooks)
                val frames = backgroundScope.outgoingFrames(connection)

                connection.onRequest("a") { _: JsonElement? ->
                    timeline.add("handle:a")
                    JsonPrimitive("ra")
                }
                connection.onNotification("n") { _: JsonElement? ->
                    timeline.add("handle:n")
                }

                connection.receive(
                    wireFrame(
                        """[{"jsonrpc":"2.0","id":1,"method":"a"},""" +
                            """{"jsonrpc":"2.0","method":"n"},""" +
                            """42,""" +
                            """{"jsonrpc":"2.0","id":"b","method":"missing"},""" +
                            """{"jsonrpc":"2.0","id":9,"result":"stray"},""" +
                            """{"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":99}}]""",
                    ),
                )
                frames.nextFrame()

                val inbound = events.filter { it.direction == MessageDirection.Inbound }.map { it.message }
                val outbound = events.filter { it.direction == MessageDirection.Outbound }.map { it.message }

                assertEquals(
                    listOf<Message>(
                        RequestMessage(RequestId.of(1), "a"),
                        NotificationMessage("n"),
                        RequestMessage(RequestId.of("b"), "missing"),
                        ResponseMessage.success(RequestId.of(9), JsonPrimitive("stray")),
                        NotificationMessage(Dispatcher.CANCEL_REQUEST_METHOD, buildJsonObject { put("id", 99L) }),
                    ),
                    inbound,
                )
                assertEquals(
                    listOf<Message>(
                        ResponseMessage.success(RequestId.of(1), JsonPrimitive("ra")),
                        Payload.Invalid.INVALID_REQUEST.response,
                        ResponseMessage.error(RequestId.of("b"), ResponseError.methodNotFound("missing")),
                    ),
                    outbound,
                )
                // All 5 decoded inbound batch elements must be observed before any handler executes.
                val firstHandleIndex = timeline.indexOfFirst { it.startsWith("handle:") }
                assertTrue(firstHandleIndex >= 5, "Expected all inbound batch entries before handlers, timeline=$timeline")
                connection.close()
            }
        }

    @Test
    fun `MessageObserver observes server busy control response in bounded outbound mode`() =
        runTest {
            val tightPolicy = BoundedDispatchPolicy(maxConcurrentRequests = 1, maxQueuedMessages = 1)
            val events = mutableListOf<ObservedEvent>()
            val connection =
                Connection(
                    policy = tightPolicy,
                    inboundLimits = inboundLimits,
                    outboundLimits = outboundLimits,
                    scope = backgroundScope,
                    hooks = ConnectionHooks(onMessage = { d, m -> events.add(ObservedEvent(d, m)) }),
                )
            val frames = backgroundScope.outgoingFrames(connection)
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()

            connection.onRequest("hold") { _: JsonElement? ->
                entered.complete(Unit)
                release.await()
                JsonPrimitive("ok")
            }

            // Fill active worker (1), fill queue (1), then third request triggers SERVER_BUSY control offer.
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":1,"method":"hold"}"""))
            entered.await()
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":2,"method":"hold"}"""))
            connection.receive(wireFrame("""{"jsonrpc":"2.0","id":3,"method":"hold"}"""))

            val busyReply = assertIs<JsonObject>(wireJson(frames.nextFrame()))
            assertEquals(3, busyReply["id"]?.jsonPrimitive?.int)
            assertEquals(
                -32000,
                busyReply["error"]
                    ?.jsonObject
                    ?.get("code")
                    ?.jsonPrimitive
                    ?.int,
            )

            release.complete(Unit)
            frames.nextFrame()
            frames.nextFrame()

            val outboundResponses =
                events
                    .filter { it.direction == MessageDirection.Outbound }
                    .map { assertIs<ResponseMessage>(it.message) }
            assertEquals(3, outboundResponses.size)
            assertTrue(outboundResponses.any { it.id == RequestId.of(3) && it.error?.code == -32000 })
            connection.close()
        }

    @Test
    fun `MessageObserver throwing Exception does not break framing delivery or connection health`() =
        runTest {
            var observedCount = 0
            val hooks =
                ConnectionHooks(
                    onMessage = { _, _ ->
                        observedCount += 1
                        error("observer crash")
                    },
                )
            for (connection in allModes(backgroundScope, hooks)) {
                val frames = backgroundScope.outgoingFrames(connection)
                connection.onRequest("echo") { params: JsonElement? -> params }

                connection.receive(wireFrame("""{"jsonrpc":"2.0","id":1,"method":"echo","params":"a"}"""))
                val single = assertIs<JsonObject>(wireJson(frames.nextFrame()))
                assertEquals(JsonPrimitive("a"), single["result"])

                connection.receive(
                    wireFrame(
                        """[{"jsonrpc":"2.0","id":2,"method":"echo","params":"b"},""" +
                            """{"jsonrpc":"2.0","id":3,"method":"echo","params":"c"}]""",
                    ),
                )
                val batch = assertIs<JsonArray>(wireJson(frames.nextFrame()))
                assertEquals(2, batch.size)

                connection.notify("after", JsonPrimitive("still alive"))
                val note = assertIs<JsonObject>(wireJson(frames.nextFrame()))
                assertEquals(JsonPrimitive("after"), note["method"])

                assertEquals(ConnectionState.Open, connection.state.value)
                connection.close()
            }
            assertTrue(observedCount > 0)
        }

    @Test
    fun `ConnectionHooks None preserves default SEC 001 and silent notification error behavior`() =
        runTest {
            assertNull(ConnectionHooks.None.onRequestError)
            assertNull(ConnectionHooks.None.onNotificationError)
            assertNull(ConnectionHooks.None.onMessage)

            for (connection in allModes(backgroundScope, ConnectionHooks.None)) {
                val frames = backgroundScope.outgoingFrames(connection)
                connection.onRequest("fail") { _: JsonElement? ->
                    throw IllegalStateException("top-secret-details")
                }
                connection.onNotification("noteFail") { _: JsonElement? ->
                    throw IllegalStateException("ignored-note-error")
                }

                connection.receive(wireFrame("""{"jsonrpc":"2.0","method":"noteFail"}"""))
                connection.receive(wireFrame("""{"jsonrpc":"2.0","id":1,"method":"fail"}"""))

                val reply = assertIs<JsonObject>(wireJson(frames.nextFrame()))
                val error = assertNotNull(reply["error"]?.jsonObject)
                assertEquals(ResponseError.INTERNAL_ERROR, error["code"]?.jsonPrimitive?.int)
                assertEquals("Internal error", error["message"]?.jsonPrimitive?.content)
                assertNull(error["data"])
                assertEquals(ConnectionState.Open, connection.state.value)
                connection.close()
            }
        }

    @Test
    fun `Error and CancellationException from hooks are not swallowed`() =
        runTest {
            val requestFatalDispatcher =
                Dispatcher(
                    hooks = ConnectionHooks(onRequestError = { _, _, _ -> throw FatalHookError() }),
                )
            requestFatalDispatcher.onRequest("boom") { _: JsonElement? -> error("fail") }
            assertFailsWith<FatalHookError> {
                requestFatalDispatcher.newPeer().dispatch(RequestMessage(id = RequestId.of(1), method = "boom"))
            }

            val requestCancelDispatcher =
                Dispatcher(
                    hooks = ConnectionHooks(onRequestError = { _, _, _ -> throw CancellationException("stop") }),
                )
            requestCancelDispatcher.onRequest("boom") { _: JsonElement? -> error("fail") }
            assertFailsWith<CancellationException> {
                requestCancelDispatcher.newPeer().dispatch(RequestMessage(id = RequestId.of(1), method = "boom"))
            }

            val notifyFatalDispatcher =
                Dispatcher(
                    hooks = ConnectionHooks(onNotificationError = { _, _ -> throw FatalHookError() }),
                )
            notifyFatalDispatcher.onNotification("note") { _: JsonElement? -> error("fail") }
            assertFailsWith<FatalHookError> {
                notifyFatalDispatcher.newPeer().dispatch(NotificationMessage("note"))
            }

            val notifyCancelDispatcher =
                Dispatcher(
                    hooks = ConnectionHooks(onNotificationError = { _, _ -> throw CancellationException("stop") }),
                )
            notifyCancelDispatcher.onNotification("note") { _: JsonElement? -> error("fail") }
            assertFailsWith<CancellationException> {
                notifyCancelDispatcher.newPeer().dispatch(NotificationMessage("note"))
            }

            val observerFatalConnection =
                Connection(
                    scope = backgroundScope,
                    hooks = ConnectionHooks(onMessage = { _, _ -> throw FatalHookError() }),
                )
            assertFailsWith<FatalHookError> {
                observerFatalConnection.receive(wireFrame("""{"jsonrpc":"2.0","method":"ping"}"""))
            }
            observerFatalConnection.close()
        }
}

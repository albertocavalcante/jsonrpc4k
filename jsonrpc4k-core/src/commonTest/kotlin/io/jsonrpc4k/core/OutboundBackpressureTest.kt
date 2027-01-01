package io.jsonrpc4k.core

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertSame
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

class OutboundBackpressureTest {
    private fun connection() =
        Connection(
            BoundedDispatchPolicy(1, 2),
            InboundResourceLimits(65536, 32, 65536),
            OutboundResourceLimits(65536, 65536, 1, 8, 65536, 2, 10000, 32),
        )

    @Test
    fun `writer holds capacity until emit returns and producers resume in order`() =
        runTest {
            val connection = connection()
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val frames = mutableListOf<String>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect {
                        frames.add(it.decodeToString())
                        entered.complete(Unit)
                        release.await()
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            val second = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { connection.notify("second", null) }
            val third = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { connection.notify("third", null) }
            assertFalse(second.isCompleted)
            assertFalse(third.isCompleted)
            release.complete(Unit)
            withTimeout(1000) {
                second.await()
                third.await()
            }
            runCurrent()
            assertEquals(3, frames.size)
            assertTrue(frames[0].contains("first"))
            assertTrue(frames[1].contains("second"))
            assertTrue(frames[2].contains("third"))
            connection.close()
            writer.cancel()
        }

    @Test
    fun `closing releases active byte waiter and queued mutex waiters`() =
        runTest {
            val connection = connection()
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect {
                        entered.complete(Unit)
                        release.await()
                    }
                }
            connection.notify("first", JsonPrimitive("payload"))
            withTimeout(1000) { entered.await() }
            val waiters =
                (1..4).map { n ->
                    backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                        runCatching { connection.notify("waiter$n", null) }
                    }
                }
            assertTrue(waiters.none { it.isCompleted })
            connection.close()
            withTimeout(1000) { waiters.forEach { assertTrue(it.await().isFailure) } }
            release.complete(Unit)
            writer.cancel()
        }

    @Test
    fun `cancelled waiter does not block later admission or flush`() =
        runTest {
            val connection = connection()
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect {
                        entered.complete(Unit)
                        release.await()
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            val cancelled = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { connection.notify("cancelled", null) }
            val next = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { connection.notify("next", null) }
            val flush = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { connection.flushOutgoing() }
            cancelled.cancel()
            release.complete(Unit)
            withTimeout(1000) {
                next.await()
                flush.await()
            }
            connection.close()
            writer.cancel()
        }

    @Test
    fun `oversized public message fails without closing connection`() =
        runTest {
            val connection = connection()
            val result = runCatching { connection.notify("large", JsonPrimitive("a".repeat(70000))) }
            assertTrue(result.isFailure)
            assertEquals(ConnectionState.Open, connection.state.value)
            connection.close()
        }

    @Test
    fun `reserved control frame bypasses full ordinary capacity and saturation fails`() =
        runTest {
            var failure: Throwable? = null
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits) { failure = it }
            queue.send(NotificationMessage("ordinary"))
            val response = ResponseMessage.error(RequestId.of(1), ResponseError.requestCancelled())
            assertEquals(OfferResult.ACCEPTED, queue.offer(response, null))
            assertEquals(OfferResult.REJECTED, queue.offer(response, null))
            assertTrue(failure is IllegalStateException)
            val first = queue.items.receive()
            val second = queue.items.receive()
            assertTrue(first is BoundedOutgoing.Item.Frame)
            assertTrue(second is BoundedOutgoing.Item.Frame)
            assertTrue(first.bytes.decodeToString().contains("ordinary"))
            first.lease.release()
            second.lease.release()
            queue.close(IllegalStateException("closed"))
        }

    @Test
    fun `request timeout includes outbound admission`() =
        runTest {
            val connection = connection()
            connection.notify("first", null)
            assertFailsWith<JsonRpcException> {
                connection.request<JsonElement>("blocked", null, 100.milliseconds)
            }
            assertEquals(ConnectionState.Open, connection.state.value)
            connection.close()
        }

    @Test
    fun `control accepted before waiting barrier is delivered first`() =
        runTest {
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits) { throw it }
            val drain = OutgoingDrain()
            queue.send(NotificationMessage("ordinary"))
            val marker = CompletableDeferred<Unit>()
            val barrier = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { queue.barrier(marker, drain) }
            assertFalse(barrier.isCompleted)
            assertEquals(OfferResult.ACCEPTED, queue.offer(ResponseMessage.error(RequestId.of(1), ResponseError.requestCancelled()), null))
            val first = queue.items.receive()
            first.lease.release()
            barrier.await()
            val control = queue.items.receive()
            assertTrue(control is BoundedOutgoing.Item.Frame)
            control.lease.release()
            val last = queue.items.receive()
            assertTrue(last is BoundedOutgoing.Item.Barrier)
            last.lease.release()
            drain.unregister(marker)
            queue.close(IllegalStateException("closed"))
        }

    @Test
    fun `parent cancellation wakes byte and mutex waiters`() =
        runTest {
            val parent = Job()
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 2, 10000, 32),
                    scope = CoroutineScope(parent + StandardTestDispatcher(testScheduler)),
                )
            connection.notify("first", null)
            val waiters =
                (1..4).map { n ->
                    backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                        runCatching { connection.notify("waiter$n", null) }
                    }
                }
            parent.cancel()
            withTimeout(1000) { waiters.forEach { assertTrue(it.await().isFailure) } }
            assertEquals(ConnectionState.Closed, connection.state.value)
        }

    @Test
    fun `large valid frame is admitted at exact wire ceiling`() =
        runTest {
            val message = NotificationMessage("large", JsonPrimitive("é\\\"".repeat(8192)))
            val expected = JsonRpcCodec.Default.encode(message)
            val limits = OutboundResourceLimits(expected.size, expected.size, 1, 1, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits) { throw it }
            queue.send(message)
            val frame = queue.items.receive()
            assertTrue(frame is BoundedOutgoing.Item.Frame)
            assertTrue(expected.contentEquals(frame.bytes))
            frame.lease.release()
            queue.close(IllegalStateException("closed"))
        }

    @Test
    fun `already cancelled parent prevents admission`() =
        runTest {
            val parent = Job().apply { cancel() }
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 2, 10000, 32),
                    scope = CoroutineScope(parent + StandardTestDispatcher(testScheduler)),
                )
            assertTrue(runCatching { connection.notify("late", null) }.isFailure)
            assertEquals(ConnectionState.Closed, connection.state.value)
        }

    @Test
    fun `writer failure wakes all admissions and preserves original cause`() =
        runTest {
            val connection = connection()
            val entered = CompletableDeferred<Unit>()
            val failWriter = CompletableDeferred<Unit>()
            val original = IllegalStateException("transport failed")
            val writer =
                backgroundScope.async {
                    runCatching {
                        connection.outgoing.collect {
                            entered.complete(Unit)
                            failWriter.await()
                            throw original
                        }
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            val waiters =
                (1..4).map { n ->
                    backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                        runCatching { connection.notify("waiter$n", null) }
                    }
                }
            failWriter.complete(Unit)
            withTimeout(1000) {
                writer.await()
                waiters.forEach { assertTrue(it.await().isFailure) }
            }
            val failed = connection.state.value
            assertTrue(failed is ConnectionState.Failed)
            assertSame(original, failed.cause)
        }

    @Test
    fun `cancelled assigned receive blocks new admission until terminal cause`() =
        runTest {
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits) { throw it }
            val receiver = backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) { queue.items.receive() }
            queue.send(NotificationMessage("assigned"))
            receiver.cancel()
            val waiter =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { queue.send(NotificationMessage("later")) }
                }
            runCurrent()
            assertFalse(waiter.isCompleted)
            val control = ResponseMessage.error(RequestId.of(7), ResponseError.requestCancelled())
            assertEquals(OfferResult.TERMINAL_TRANSITION, queue.offer(control, null))
            assertTrue(queue.items.tryReceive().isFailure)
            queue.close(IllegalStateException("collector interrupted"))
            assertTrue(withTimeout(1000) { waiter.await() }.isFailure)
        }

    @Test
    fun `lost delivery wins control arbitration and preserves collector cause`() =
        runTest {
            var halted = false
            var failure: Throwable? = null
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits, haltIngress = { halted = true }, fail = { failure = it })
            val receiver = backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) { queue.items.receive() }
            queue.send(NotificationMessage("assigned"))
            receiver.cancel()
            runCurrent()
            assertTrue(halted)
            assertEquals(0, queue.outstandingCount)
            assertEquals(0, queue.outstandingBytes)
            val control = ResponseMessage.error(RequestId.of(8), ResponseError.requestCancelled())
            assertEquals(OfferResult.TERMINAL_TRANSITION, queue.offer(control, null))
            assertEquals(null, failure)
            val original = IllegalStateException("collector")
            queue.resolveCollectorLoss(original)
            assertTrue(queue.claimFailure(original))
            assertFalse(queue.claimFailure(IllegalStateException("other")))
            queue.close(original)
        }

    @Test
    fun `control saturation wins before assigned receiver is cancelled`() =
        runTest {
            var halted = false
            var failure: Throwable? = null
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits, haltIngress = { halted = true }, fail = { failure = it })
            val response = ResponseMessage.error(RequestId.of(9), ResponseError.requestCancelled())
            val receiver = backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) { queue.items.receive() }
            assertEquals(OfferResult.ACCEPTED, queue.offer(response, null))
            assertEquals(OfferResult.REJECTED, queue.offer(response, null))
            val winner = requireNotNull(failure)
            assertTrue(halted)
            halted = false
            receiver.cancel()
            runCurrent()
            assertFalse(halted)
            assertEquals(0, queue.outstandingCount)
            assertEquals(0, queue.outstandingBytes)
            assertTrue(queue.claimFailure(winner))
            assertFalse(queue.claimFailure(IllegalStateException("collector")))
            queue.close(winner)
        }

    @Test
    fun `cancelled writer with assigned frame closes public connection`() =
        runTest {
            val connection = connection()
            val writer =
                backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) {
                    connection.outgoing.collect { error("assigned frame must not be delivered") }
                }
            connection.notify("assigned", null)
            writer.cancel()
            runCurrent()
            assertTrue(connection.state.value is ConnectionState.Failed)
            assertTrue(runCatching { connection.notify("later", null) }.isFailure)
            connection.close()
        }

    @Test
    fun `flush waiter closing on failure cannot overwrite writer cause`() =
        runTest {
            val connection = connection()
            val entered = CompletableDeferred<Unit>()
            val failWriter = CompletableDeferred<Unit>()
            val original = IllegalStateException("writer failed")
            val writer =
                backgroundScope.async {
                    runCatching {
                        connection.outgoing.collect {
                            entered.complete(Unit)
                            failWriter.await()
                            throw original
                        }
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            val flush =
                backgroundScope.async(Dispatchers.Unconfined) {
                    try {
                        runCatching { connection.flushOutgoing() }
                    } finally {
                        connection.close()
                    }
                }
            failWriter.complete(Unit)
            withTimeout(1000) {
                writer.await()
                flush.await()
            }
            val failed = connection.state.value
            assertTrue(failed is ConnectionState.Failed)
            assertSame(original, failed.cause)
        }

    @Test
    fun `reentrant close observes an already claimed control failure`() =
        runTest {
            var selected: Throwable? = null
            var reported: Throwable? = null
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            lateinit var queue: BoundedOutgoing
            queue =
                BoundedOutgoing(
                    limits,
                    haltIngress = {
                        assertFalse(queue.claimFailure(IllegalStateException("later collector failure")))
                        selected = queue.closeNormally()
                    },
                    fail = { reported = it },
                )
            val response = ResponseMessage.error(RequestId.of(10), ResponseError.requestCancelled())
            assertEquals(OfferResult.ACCEPTED, queue.offer(response, null))
            assertEquals(OfferResult.REJECTED, queue.offer(response, null))
            assertSame(reported, selected)
            assertTrue(selected is IllegalStateException)
            assertEquals(0, queue.outstandingCount)
        }

    @Test
    fun `normal close resolves pending delivery loss without a failure claim`() =
        runTest {
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            val queue = BoundedOutgoing(limits) { throw it }
            val receiver = backgroundScope.launch(start = CoroutineStart.UNDISPATCHED) { queue.items.receive() }
            queue.send(NotificationMessage("assigned"))
            receiver.cancel()
            runCurrent()
            assertEquals(null, queue.closeNormally())
            assertFalse(queue.claimFailure(IllegalStateException("late collector failure")))
        }

    @Test
    fun `producer limit applies before pending request registration`() =
        runTest {
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 1, 65536, 2, 10000, 32),
                )
            connection.notify("first", null)
            val waiting =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    connection.request<JsonElement>("waiting", null)
                }
            assertEquals(1, connection.peer.pending.count)
            assertTrue(runCatching { connection.request<JsonElement>("excess", null) }.isFailure)
            assertEquals(1, connection.peer.pending.count)
            waiting.cancel()
            runCurrent()
            assertEquals(0, connection.peer.pending.count)
            connection.close()
        }

    @Test
    fun `parent first control failure resolves as normal close`() =
        runTest {
            var active = true
            var reported: Throwable? = null
            var selected: Throwable? = IllegalStateException("not closed")
            lateinit var queue: BoundedOutgoing
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            queue =
                BoundedOutgoing(
                    limits,
                    parentActive = { active },
                    parentInactive = { selected = queue.closeNormally() },
                    fail = { reported = it },
                )
            val response = ResponseMessage.error(RequestId.of(11), ResponseError.requestCancelled())
            assertEquals(OfferResult.ACCEPTED, queue.offer(response, null))
            active = false
            assertEquals(OfferResult.TERMINAL_TRANSITION, queue.offer(response, null))
            assertEquals(null, selected)
            assertEquals(null, reported)
            assertEquals(0, queue.outstandingCount)
        }

    @Test
    fun `control failure first survives later parent cancellation`() =
        runTest {
            var active = true
            var selected: Throwable? = null
            var reported: Throwable? = null
            lateinit var queue: BoundedOutgoing
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 1, 1000, 32)
            queue =
                BoundedOutgoing(
                    limits,
                    haltIngress = {
                        active = false
                        selected = queue.closeNormally()
                    },
                    parentActive = { active },
                    parentInactive = { queue.closeNormally() },
                    fail = { reported = it },
                )
            val response = ResponseMessage.error(RequestId.of(12), ResponseError.requestCancelled())
            assertEquals(OfferResult.ACCEPTED, queue.offer(response, null))
            assertEquals(OfferResult.REJECTED, queue.offer(response, null))
            assertTrue(selected is IllegalStateException)
            assertSame(selected, reported)
            assertEquals(0, queue.outstandingCount)
        }

    @Test
    fun `parent first writer interruption remains a normal close`() =
        runTest {
            val parent = Job()
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 2, 10000, 32),
                    scope = CoroutineScope(parent + StandardTestDispatcher(testScheduler)),
                )
            val entered = CompletableDeferred<Unit>()
            val failWriter = CompletableDeferred<Unit>()
            val writer =
                backgroundScope.async {
                    runCatching {
                        connection.outgoing.collect {
                            entered.complete(Unit)
                            failWriter.await()
                            error("late writer failure")
                        }
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            parent.cancel()
            failWriter.complete(Unit)
            withTimeout(1000) { writer.await() }
            assertEquals(ConnectionState.Closed, connection.state.value)
            assertTrue(runCatching { connection.notify("late", null) }.isFailure)
        }

    @Test
    fun `writer failure first remains failed after parent cancellation`() =
        runTest {
            val parent = Job()
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 2, 10000, 32),
                    scope = CoroutineScope(parent + StandardTestDispatcher(testScheduler)),
                )
            val original = IllegalStateException("first writer failure")
            val writer =
                backgroundScope.async {
                    runCatching { connection.outgoing.collect { throw original } }
                }
            connection.notify("first", null)
            withTimeout(1000) { writer.await() }
            parent.cancel()
            val failed = connection.state.value
            assertTrue(failed is ConnectionState.Failed)
            assertSame(original, failed.cause)
        }

    @Test
    fun `reentrant control encoding fails without waiting or accepting another frame`() =
        runTest {
            val limits = OutboundResourceLimits(1024, 1024, 1, 4, 1024, 2, 1000, 32)
            var failure: Throwable? = null
            var nested: OfferResult? = null
            lateinit var queue: BoundedOutgoing
            queue =
                BoundedOutgoing(limits) { cause ->
                    failure = cause
                    queue.close(cause)
                }
            val backing = mapOf<String, JsonElement>("value" to JsonPrimitive(1))
            val reentrant =
                object : Map<String, JsonElement> by backing {
                    override val entries: Set<Map.Entry<String, JsonElement>>
                        get() {
                            nested = queue.offer(ResponseMessage.error(RequestId.of(14), ResponseError.requestCancelled()), null)
                            return backing.entries
                        }
                }
            val outer = ResponseMessage.error(RequestId.of(13), ResponseError(1, "error", JsonObject(reentrant)))
            assertEquals(OfferResult.TERMINAL_TRANSITION, queue.offer(outer, null))
            assertEquals(OfferResult.REJECTED, nested)
            assertTrue(failure is IllegalStateException)
            assertEquals(0, queue.outstandingCount)
            assertEquals(0, queue.outstandingBytes)
        }

    @Test
    fun `public control saturation fails connection and wakes all waiters`() =
        runTest {
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    InboundResourceLimits(65536, 32, 65536),
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 1, 10000, 32),
                    scope = backgroundScope,
                )
            val writerEntered = CompletableDeferred<Unit>()
            val releaseWriter = CompletableDeferred<Unit>()
            val handlerEntered = CompletableDeferred<Unit>()
            val handlerRelease = CompletableDeferred<Unit>()
            val frames = mutableListOf<ByteArray>()
            val writer =
                backgroundScope.async {
                    runCatching {
                        connection.outgoing.collect {
                            frames.add(it)
                            writerEntered.complete(Unit)
                            releaseWriter.await()
                        }
                    }
                }
            connection.onRequest("hold") { _: JsonElement? ->
                handlerEntered.complete(Unit)
                handlerRelease.await()
                null
            }
            connection.notify("first", null)
            withTimeout(1000) { writerEntered.await() }
            val pending =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { connection.request<JsonElement>("pending", null) }
                }
            val blocked =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { connection.notify("blocked", null) }
                }
            val flush =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { connection.flushOutgoing() }
                }
            val codec = JsonRpcCodec.Default
            connection.receive(codec.encode(RequestMessage(RequestId.of(1), "hold")))
            withTimeout(1000) { handlerEntered.await() }
            connection.receive(codec.encode(RequestMessage(RequestId.of(2), "hold")))
            runCurrent()
            connection.receive(codec.encode(RequestMessage(RequestId.of(3), "hold")))
            connection.receive(codec.encode(RequestMessage(RequestId.of(4), "hold")))
            runCatching { connection.receive(codec.encode(RequestMessage(RequestId.of(5), "hold"))) }
            val failed = connection.state.value
            assertTrue(failed is ConnectionState.Failed)
            assertTrue(
                failed.cause.message
                    .orEmpty()
                    .contains("control capacity"),
            )
            withTimeout(1000) {
                assertTrue(pending.await().isFailure)
                assertTrue(blocked.await().isFailure)
                assertTrue(flush.await().isFailure)
            }
            releaseWriter.complete(Unit)
            handlerRelease.complete(Unit)
            withTimeout(1000) { writer.await() }
            assertEquals(1, frames.size)
            assertTrue(runCatching { connection.notify("later", null) }.isFailure)
            connection.close()
        }

    @Test
    fun `wire byte budget enforces exact boundary independently of frame count`() =
        runTest {
            val message = NotificationMessage("byte-budget", JsonPrimitive("é".repeat(128)))
            val size = JsonRpcCodec.Default.encode(message).size
            val exact = BoundedOutgoing(OutboundResourceLimits(size, size * 2, 4, 4, size, 1, 1000, 32)) { throw it }
            exact.send(message)
            exact.send(message)
            assertEquals(size * 2, exact.outstandingBytes)
            assertEquals(2, exact.outstandingCount)
            exact.close(IllegalStateException("closed"))
            assertEquals(0, exact.outstandingBytes)

            val short = BoundedOutgoing(OutboundResourceLimits(size, size * 2 - 1, 4, 4, size, 1, 1000, 32)) { throw it }
            short.send(message)
            val second = backgroundScope.async(start = CoroutineStart.UNDISPATCHED) { short.send(message) }
            assertFalse(second.isCompleted)
            val first = short.items.receive()
            first.lease.release()
            withTimeout(1000) { second.await() }
            assertEquals(size, short.outstandingBytes)
            short.close(IllegalStateException("closed"))
            assertEquals(0, short.outstandingBytes)
        }

    @Test
    fun `outbound frame and byte limits apply when inbound limits are null`() =
        runTest {
            val payload = NotificationMessage("byte-budget", JsonPrimitive("é".repeat(64)))
            val frameSize = JsonRpcCodec.Default.encode(payload).size
            val connection =
                Connection(
                    policy = BoundedDispatchPolicy(1, 2),
                    inboundLimits = null,
                    outboundLimits =
                        OutboundResourceLimits(
                            maxFrameWireBytes = frameSize,
                            maxRetainedWireBytes = frameSize * 2 - 1,
                            maxOutstandingFrames = 4,
                            maxPendingProducers = 4,
                            controlReserveBytes = frameSize,
                            controlReserveFrames = 1,
                            maxNodes = 1000,
                            maxJsonNesting = 32,
                        ),
                    scope = backgroundScope,
                )
            assertTrue(runCatching { connection.notify("too-large", JsonPrimitive("a".repeat(frameSize))) }.isFailure)
            assertEquals(ConnectionState.Open, connection.state.value)

            val firstEntered = CompletableDeferred<Unit>()
            val releaseFirst = CompletableDeferred<Unit>()
            val frames = mutableListOf<ByteArray>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect { frame ->
                        frames.add(frame)
                        if (frames.size == 1) {
                            firstEntered.complete(Unit)
                            releaseFirst.await()
                        }
                    }
                }
            connection.notify("byte-budget", JsonPrimitive("é".repeat(64)))
            withTimeout(1000) { firstEntered.await() }
            val second =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    connection.notify("byte-budget", JsonPrimitive("é".repeat(64)))
                }
            runCurrent()
            assertFalse(second.isCompleted)
            releaseFirst.complete(Unit)
            withTimeout(1000) { second.await() }
            connection.flushOutgoing()
            assertEquals(2, frames.size)
            connection.close()
            writer.cancel()
        }

    @Test
    fun `outbound outstanding frame limit applies when inbound limits are null`() =
        runTest {
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    null,
                    OutboundResourceLimits(
                        maxFrameWireBytes = 65536,
                        maxRetainedWireBytes = 65536,
                        maxOutstandingFrames = 1,
                        maxPendingProducers = 4,
                        controlReserveBytes = 65536,
                        controlReserveFrames = 1,
                        maxNodes = 1000,
                        maxJsonNesting = 32,
                    ),
                    scope = backgroundScope,
                )
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val frames = mutableListOf<String>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect { frame ->
                        frames.add(frame.decodeToString())
                        if (frames.size == 1) {
                            entered.complete(Unit)
                            release.await()
                        }
                    }
                }
            connection.notify("first", null)
            withTimeout(1000) { entered.await() }
            val second =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    connection.notify("second", null)
                }
            runCurrent()
            assertFalse(second.isCompleted)
            release.complete(Unit)
            withTimeout(1000) { second.await() }
            connection.flushOutgoing()
            assertEquals(2, frames.size)
            assertTrue(frames[0].contains("first"))
            assertTrue(frames[1].contains("second"))
            connection.close()
            writer.cancel()
        }

    @Test
    fun `outbound control reserve is enforced when inbound limits are null`() =
        runTest {
            val connection =
                Connection(
                    BoundedDispatchPolicy(1, 2),
                    null,
                    OutboundResourceLimits(65536, 65536, 1, 8, 65536, 1, 10000, 32),
                    scope = backgroundScope,
                )
            val writerEntered = CompletableDeferred<Unit>()
            val releaseWriter = CompletableDeferred<Unit>()
            val handlerEntered = CompletableDeferred<Unit>()
            val handlerRelease = CompletableDeferred<Unit>()
            val writer =
                backgroundScope.async {
                    runCatching {
                        connection.outgoing.collect {
                            writerEntered.complete(Unit)
                            releaseWriter.await()
                        }
                    }
                }
            connection.onRequest("hold") { _: JsonElement? ->
                handlerEntered.complete(Unit)
                handlerRelease.await()
                null
            }
            connection.notify("first", null)
            withTimeout(1000) { writerEntered.await() }
            val blocked =
                backgroundScope.async(start = CoroutineStart.UNDISPATCHED) {
                    runCatching { connection.notify("blocked", null) }
                }
            val codec = JsonRpcCodec.Default
            connection.receive(codec.encode(RequestMessage(RequestId.of(1), "hold")))
            withTimeout(1000) { handlerEntered.await() }
            connection.receive(codec.encode(RequestMessage(RequestId.of(2), "hold")))
            runCurrent()
            connection.receive(codec.encode(RequestMessage(RequestId.of(3), "hold")))
            connection.receive(codec.encode(RequestMessage(RequestId.of(4), "hold")))
            runCatching { connection.receive(codec.encode(RequestMessage(RequestId.of(5), "hold"))) }
            val failed = connection.state.value
            assertTrue(failed is ConnectionState.Failed)
            assertTrue(
                failed.cause.message
                    .orEmpty()
                    .contains("control capacity"),
            )
            withTimeout(1000) { assertTrue(blocked.await().isFailure) }
            releaseWriter.complete(Unit)
            handlerRelease.complete(Unit)
            withTimeout(1000) { writer.await() }
            connection.close()
        }

    @Test
    fun `inbound frames remain unbounded when only outbound limits are configured`() =
        runTest {
            val connection =
                Connection(
                    policy = BoundedDispatchPolicy(1, 2),
                    inboundLimits = null,
                    outboundLimits =
                        OutboundResourceLimits(
                            maxFrameWireBytes = 256,
                            maxRetainedWireBytes = 256,
                            maxOutstandingFrames = 2,
                            maxPendingProducers = 2,
                            controlReserveBytes = 256,
                            controlReserveFrames = 1,
                            maxNodes = 64,
                            maxJsonNesting = 4,
                        ),
                    scope = backgroundScope,
                )
            val receivedFrames = mutableListOf<ByteArray>()
            val writer =
                backgroundScope.launch {
                    connection.outgoing.collect { receivedFrames.add(it) }
                }
            val receivedNotification = CompletableDeferred<JsonElement?>()
            connection.onNotification("large") { params: JsonElement? ->
                receivedNotification.complete(params)
            }
            connection.onRequest("nested") { _: JsonElement? ->
                JsonPrimitive("ok")
            }

            val largePayload = JsonPrimitive("x".repeat(4096))
            val largeFrame = JsonRpcCodec.Default.encode(NotificationMessage("large", largePayload))
            assertTrue(largeFrame.size > 256)
            connection.receive(largeFrame)
            assertEquals(largePayload, withTimeout(1000) { receivedNotification.await() })
            assertEquals(0, connection.retainedApplicationBytes)

            val deepParams =
                (1..10).fold<Int, JsonElement>(JsonPrimitive("leaf")) { acc, _ ->
                    JsonObject(mapOf("nested" to acc))
                }
            val nestedRequest = JsonRpcCodec.Default.encode(RequestMessage(RequestId.of(1), "nested", deepParams))
            connection.receive(nestedRequest)
            connection.endInput()
            connection.flushOutgoing()
            assertEquals(ConnectionState.Open, connection.state.value)
            assertEquals(1, receivedFrames.size)
            assertTrue(receivedFrames.single().decodeToString().contains("\"ok\""))

            connection.close()
            writer.cancel()
        }
}

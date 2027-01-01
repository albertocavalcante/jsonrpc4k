package io.jsonrpc4k.transport

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.coroutines.resume
import kotlin.coroutines.suspendCoroutine
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

private val SAMPLE_PAYLOAD = byteArrayOf(1, 2, 3)

private fun newPassThrough(): dynamic = nodeRequire("stream").PassThrough()

private fun emitStreamError(
    emitter: dynamic,
    message: String,
) {
    val error: dynamic = js("new Error()")
    error.message = message
    emitter.emit("error", error)
}

private fun errorListenerCount(emitter: dynamic): Int = emitter.listenerCount("error").unsafeCast<Int>()

private suspend fun flushProcessWarnings() {
    suspendCoroutine<Unit> { continuation ->
        NodeProcess.raw.nextTick { continuation.resume(Unit) }
    }
    suspendCoroutine<Unit> { continuation ->
        NodeProcess.raw.nextTick { continuation.resume(Unit) }
    }
}

private suspend fun collectProcessWarnings(block: suspend () -> Unit): List<String> {
    val warnings = mutableListOf<String>()
    val warningListener: (dynamic) -> Unit = { warning: dynamic ->
        val name = warning?.name?.toString() ?: ""
        val message = warning?.message?.toString() ?: warning.toString()
        warnings.add("$name: $message")
    }
    val proc: dynamic = NodeProcess.raw
    proc.on("warning", warningListener)
    return try {
        block()
        flushProcessWarnings()
        warnings.toList()
    } finally {
        proc.removeListener("warning", warningListener)
    }
}

class StdioErrorListenerTest {
    @Test
    fun `constructing twenty stdio transports shares one error listener per stream without warning`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = newPassThrough()
                val stdout = newPassThrough()
                val transports = mutableListOf<StdioTransport>()
                val warnings =
                    collectProcessWarnings {
                        repeat(20) {
                            transports.add(StdioTransport(stdin, stdout))
                        }
                    }

                assertEquals(1, errorListenerCount(stdin))
                assertEquals(1, errorListenerCount(stdout))
                assertEquals(20, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(20, SharedNodeStreamErrors.subscriberCount(stdout))
                assertTrue(
                    warnings.none { it.contains("MaxListenersExceededWarning") },
                    "Unexpected warnings: $warnings",
                )

                for (transport in transports) {
                    transport.close()
                }
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdout))
                assertEquals(1, errorListenerCount(stdin))
                assertEquals(1, errorListenerCount(stdout))

                // Errors emitted after all instances closed must be swallowed without crashing Node.
                emitStreamError(stdin, "late stdin error after all closed")
                emitStreamError(stdout, "late stdout error after all closed")
            }
        }

    @Test
    fun `constructing twenty default stdio transports keeps process error listener count bounded without warning`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = NodeProcess.stdin
                val stdout = NodeProcess.stdout
                val stdinBefore = errorListenerCount(stdin)
                val stdoutBefore = errorListenerCount(stdout)
                val warnings =
                    collectProcessWarnings {
                        val first = StdioTransport()
                        val stdinAfterFirst = errorListenerCount(stdin)
                        val stdoutAfterFirst = errorListenerCount(stdout)
                        assertTrue(stdinAfterFirst <= stdinBefore + 1, "stdin listeners grew from $stdinBefore to $stdinAfterFirst")
                        assertTrue(
                            stdoutAfterFirst <= stdoutBefore + 1,
                            "stdout listeners grew from $stdoutBefore to $stdoutAfterFirst",
                        )

                        val rest = List(19) { StdioTransport() }
                        assertEquals(stdinAfterFirst, errorListenerCount(stdin))
                        assertEquals(stdoutAfterFirst, errorListenerCount(stdout))
                        assertTrue(first.isConnected && rest.all { it.isConnected })
                    }

                assertTrue(
                    warnings.none { it.contains("MaxListenersExceededWarning") },
                    "Unexpected warnings: $warnings",
                )
            }
        }

    @Test
    fun `stdio error notifies active instances and unregisters them`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = newPassThrough()
                val stdout = newPassThrough()
                val first = StdioTransport(stdin, stdout)
                val second = StdioTransport(stdin, stdout)

                emitStreamError(stdout, "stdout broken pipe")

                assertFalse(first.isConnected)
                assertFalse(second.isConnected)
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdout))
                assertEquals(1, errorListenerCount(stdin))
                assertEquals(1, errorListenerCount(stdout))

                val firstFailure = assertFailsWith<TransportException> { first.send(SAMPLE_PAYLOAD) }
                val secondFailure = assertFailsWith<TransportException> { second.send(SAMPLE_PAYLOAD) }
                assertTrue(firstFailure.message!!.contains("stdout broken pipe"), "failure was $firstFailure")
                assertTrue(secondFailure.message!!.contains("stdout broken pipe"), "failure was $secondFailure")

                // Further errors after failure must be swallowed cleanly.
                emitStreamError(stdin, "follow up stdin error")
                emitStreamError(stdout, "follow up stdout error")
            }
        }

    @Test
    fun `stdio error ends active incoming collection with transport exception`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = newPassThrough()
                val stdout = newPassThrough()
                val transport = StdioTransport(stdin, stdout)
                try {
                    val collected = async { runCatching { transport.incoming.toList() } }
                    delay(50)
                    emitStreamError(stdin, "stdin boom while collecting")
                    val failure = withTimeout(10.seconds) { collected.await() }.exceptionOrNull()
                    assertTrue(failure is TransportException, "incoming ended with $failure")
                    assertTrue(failure.message!!.contains("stdin boom while collecting"), "failure was $failure")
                } finally {
                    transport.close()
                }
            }
        }

    @Test
    fun `stdio close unregisters instance while keeping active peer notified and late errors safe`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = newPassThrough()
                val stdout = newPassThrough()
                val closedTransport = StdioTransport(stdin, stdout)
                val activeTransport = StdioTransport(stdin, stdout)

                closedTransport.close()
                assertEquals(1, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(1, SharedNodeStreamErrors.subscriberCount(stdout))

                emitStreamError(stdin, "error after first closed")

                val closedFailure = assertFailsWith<TransportException> { closedTransport.send(SAMPLE_PAYLOAD) }
                assertTrue(closedFailure.message!!.contains("closed"), "failure was $closedFailure")
                assertFalse(closedFailure.message!!.contains("error after first closed"), "failure was $closedFailure")

                assertFalse(activeTransport.isConnected)
                val activeFailure = assertFailsWith<TransportException> { activeTransport.send(SAMPLE_PAYLOAD) }
                assertTrue(activeFailure.message!!.contains("error after first closed"), "failure was $activeFailure")

                // Stream still has its permanent listener even with zero active subscribers.
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(1, errorListenerCount(stdin))
                emitStreamError(stdin, "error with no active transports")
            }
        }

    @Test
    fun `stdio close after eof unregisters instance cleanly`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdin = newPassThrough()
                val stdout = newPassThrough()
                val transport = StdioTransport(stdin, stdout)

                val collected = async { transport.incoming.toList() }
                delay(50)
                stdin.end()
                assertTrue(withTimeout(10.seconds) { collected.await() }.isEmpty())
                assertFalse(transport.isConnected)
                assertEquals(1, SharedNodeStreamErrors.subscriberCount(stdin))

                transport.close()
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdin))
                assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdout))
                emitStreamError(stdin, "late error after eof close")
                val failure = assertFailsWith<TransportException> { transport.send(SAMPLE_PAYLOAD) }
                assertTrue(failure.message!!.contains("closed"), "failure was $failure")
            }
        }

    @Test
    fun `stdio error dispatch isolates distinct stream pairs`() =
        runTest(timeout = 30.seconds) {
            withContext(Dispatchers.Default) {
                val stdinA = newPassThrough()
                val stdoutA = newPassThrough()
                val stdinB = newPassThrough()
                val stdoutB = newPassThrough()
                val transportA = StdioTransport(stdinA, stdoutA)
                val transportB = StdioTransport(stdinB, stdoutB)
                try {
                    emitStreamError(stdinA, "only pair A failed")
                    assertFalse(transportA.isConnected)
                    assertTrue(transportB.isConnected)
                    assertEquals(0, SharedNodeStreamErrors.subscriberCount(stdinA))
                    assertEquals(1, SharedNodeStreamErrors.subscriberCount(stdinB))
                } finally {
                    transportA.close()
                    transportB.close()
                }
            }
        }
}

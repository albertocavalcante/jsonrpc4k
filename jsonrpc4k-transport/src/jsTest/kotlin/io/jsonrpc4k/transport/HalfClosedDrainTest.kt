package io.jsonrpc4k.transport

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.khronos.webgl.Uint8Array
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.time.Duration.Companion.seconds

private val TIMEOUT = 30.seconds

private fun passThrough(): dynamic = nodeRequire("stream").PassThrough()

private fun List<ByteArray>.concat(): ByteArray = fold(ByteArray(0)) { acc, chunk -> acc + chunk }

// runTest skips delays in virtual time; real streams and sockets need the real clock.
class HalfClosedDrainTest {
    @Test
    fun `stdio transport sends after stdin end until closed`() =
        runTest(timeout = TIMEOUT) {
            withContext(Dispatchers.Default) {
                val request = "request".encodeToByteArray()
                val response = "response".encodeToByteArray()
                val stdin = passThrough()
                val stdout = passThrough()
                val written = mutableListOf<ByteArray>()
                val stdoutEnded = CompletableDeferred<Unit>()
                stdout.on("data") { chunk: dynamic ->
                    written.add(bufferToByteArray(chunk.unsafeCast<Uint8Array>()))
                }
                stdout.once("end") {
                    stdoutEnded.complete(Unit)
                }

                val transport = StdioTransport(stdin, stdout)
                try {
                    val collected = async { transport.incoming.toList() }
                    stdin.write(byteArrayToBuffer(request))
                    stdin.end()

                    val received = withTimeout(TIMEOUT) { collected.await() }.concat()
                    assertContentEquals(request, received)
                    assertFalse(transport.isConnected)

                    transport.send(response)
                    transport.close()
                    withTimeout(TIMEOUT) { stdoutEnded.await() }

                    assertContentEquals(response, written.concat())
                    assertFailsWith<TransportException> { transport.send(byteArrayOf(1)) }
                } finally {
                    transport.close()
                }
            }
        }

    @Test
    fun `socket transport sends response after peer half closes`() =
        runTest(timeout = TIMEOUT) {
            withContext(Dispatchers.Default) {
                val request = "request".encodeToByteArray()
                val response = "response".encodeToByteArray()
                val listener = TcpListener.bind("127.0.0.1", 0)
                try {
                    val accepted = async { listener.accept() }
                    val options: dynamic = js("({})")
                    options.port = listener.port
                    options.host = "127.0.0.1"
                    options.allowHalfOpen = true
                    val peer: dynamic = Net.raw().createConnection(options)
                    val peerReply = mutableListOf<ByteArray>()
                    val peerEnded = CompletableDeferred<Unit>()
                    peer.on("error") { _: dynamic -> }
                    peer.on("data") { chunk: dynamic ->
                        peerReply.add(bufferToByteArray(chunk.unsafeCast<Uint8Array>()))
                    }
                    peer.once("end") {
                        peerEnded.complete(Unit)
                    }

                    val server = withTimeout(TIMEOUT) { accepted.await() }
                    try {
                        val collected = async { server.incoming.toList() }
                        peer.write(byteArrayToBuffer(request))
                        peer.end()

                        val received = withTimeout(TIMEOUT) { collected.await() }.concat()
                        assertContentEquals(request, received)
                        assertFalse(server.isConnected)

                        server.send(response)
                        server.close()

                        withTimeout(TIMEOUT) { peerEnded.await() }
                        assertContentEquals(response, peerReply.concat())
                        assertFailsWith<TransportException> { server.send(byteArrayOf(1)) }
                    } finally {
                        server.close()
                        peer.destroy()
                    }
                } finally {
                    listener.close()
                }
            }
        }
}

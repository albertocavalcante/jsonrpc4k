package io.jsonrpc4k.transport

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.net.Socket
import java.net.StandardProtocolFamily
import java.net.UnixDomainSocketAddress
import java.nio.ByteBuffer
import java.nio.channels.SocketChannel
import java.nio.file.Files
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.deleteRecursively
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.time.Duration.Companion.seconds

private val TIMEOUT = 10.seconds

class HalfClosedDrainTest {
    @Test
    fun `stream transport sends after input EOF until closed`(): Unit =
        runBlocking(Dispatchers.Default) {
            val request = "request".encodeToByteArray()
            val response = "response".encodeToByteArray()
            val input = ByteArrayInputStream(request)
            val output = ByteArrayOutputStream()
            val transport = StreamTransport(input, output)
            try {
                val received = withTimeout(TIMEOUT) { transport.incoming.toList() }.concat()
                assertContentEquals(request, received)
                assertFalse(transport.isConnected)

                transport.send(response)
                assertContentEquals(response, output.toByteArray())

                transport.close()
                assertFailsWith<TransportException> { transport.send(byteArrayOf(1)) }
            } finally {
                transport.close()
            }
        }

    @Test
    fun `socket transport sends response after peer shutdownOutput`(): Unit =
        runBlocking(Dispatchers.Default) {
            val request = "request".encodeToByteArray()
            val response = "response".encodeToByteArray()
            val listener = TcpListener.bind("127.0.0.1", 0)
            try {
                val accepted = async(Dispatchers.IO) { listener.accept() }
                Socket("127.0.0.1", listener.port).use { peer ->
                    peer.soTimeout = 5_000
                    val server = withTimeout(TIMEOUT) { accepted.await() }
                    try {
                        withContext(Dispatchers.IO) {
                            peer.getOutputStream().write(request)
                            peer.getOutputStream().flush()
                            peer.shutdownOutput()
                        }

                        val received = withTimeout(TIMEOUT) { server.incoming.toList() }.concat()
                        assertContentEquals(request, received)
                        assertFalse(server.isConnected)

                        server.send(response)
                        server.close()

                        val reply = withContext(Dispatchers.IO) { peer.getInputStream().readAllBytes() }
                        assertContentEquals(response, reply)
                        assertFailsWith<TransportException> { server.send(byteArrayOf(1)) }
                    } finally {
                        server.close()
                    }
                }
            } finally {
                listener.close()
            }
        }

    @OptIn(ExperimentalPathApi::class)
    @Test
    fun `unix socket transport sends response after peer shutdownOutput`(): Unit =
        runBlocking(Dispatchers.Default) {
            val dir = Files.createTempDirectory("jrpc-eof-")
            val socketPath = dir.resolve("drain.sock")
            val request = "request".encodeToByteArray()
            val response = "response".encodeToByteArray()
            val listener = UnixSocket.bind(socketPath.toString())
            try {
                val accepted = async(Dispatchers.IO) { listener.accept() }
                SocketChannel.open(StandardProtocolFamily.UNIX).use { peer ->
                    withContext(Dispatchers.IO) {
                        peer.connect(UnixDomainSocketAddress.of(socketPath))
                    }
                    val server = withTimeout(TIMEOUT) { accepted.await() }
                    try {
                        withContext(Dispatchers.IO) {
                            val out = ByteBuffer.wrap(request)
                            while (out.hasRemaining()) peer.write(out)
                            peer.shutdownOutput()
                        }

                        val received = withTimeout(TIMEOUT) { server.incoming.toList() }.concat()
                        assertContentEquals(request, received)
                        assertFalse(server.isConnected)

                        server.send(response)
                        server.close()

                        val reply =
                            withContext(Dispatchers.IO) {
                                val out = ByteArrayOutputStream()
                                val buf = ByteBuffer.allocate(1024)
                                while (true) {
                                    buf.clear()
                                    val count = peer.read(buf)
                                    if (count < 0) break
                                    out.write(buf.array(), 0, count)
                                }
                                out.toByteArray()
                            }
                        assertEquals("response", reply.decodeToString())
                        assertFailsWith<TransportException> { server.send(byteArrayOf(1)) }
                    } finally {
                        server.close()
                    }
                }
            } finally {
                listener.close()
                dir.deleteRecursively()
            }
        }
}

private fun List<ByteArray>.concat(): ByteArray = fold(ByteArray(0)) { acc, chunk -> acc + chunk }

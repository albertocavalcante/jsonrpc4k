package io.jsonrpc4k.transport

import kotlinx.cinterop.ByteVar
import kotlinx.cinterop.CPointerVar
import kotlinx.cinterop.ExperimentalForeignApi
import kotlinx.cinterop.addressOf
import kotlinx.cinterop.alloc
import kotlinx.cinterop.allocArray
import kotlinx.cinterop.convert
import kotlinx.cinterop.get
import kotlinx.cinterop.memScoped
import kotlinx.cinterop.pointed
import kotlinx.cinterop.ptr
import kotlinx.cinterop.usePinned
import kotlinx.cinterop.value
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import platform.posix.AF_INET
import platform.posix.EINTR
import platform.posix.SHUT_WR
import platform.posix.SOCK_STREAM
import platform.posix.addrinfo
import platform.posix.close
import platform.posix.connect
import platform.posix.errno
import platform.posix.freeaddrinfo
import platform.posix.getaddrinfo
import platform.posix.read
import platform.posix.shutdown
import platform.posix.socket
import platform.posix.write
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.time.Duration.Companion.seconds

private val TIMEOUT = 30.seconds

@OptIn(ExperimentalForeignApi::class)
class PosixHalfClosedDrainTest {
    @Test
    fun `socket transport sends response after peer shutdown write`(): Unit =
        runBlocking(Dispatchers.Default) {
            val request = "request".encodeToByteArray()
            val response = "response".encodeToByteArray()
            val listener = TcpListener.bind("127.0.0.1", 0)
            val peer = connectHalfClosePeer(listener.port)
            var accepted: Transport? = null
            try {
                val server = withTimeout(TIMEOUT) { listener.accept() }
                accepted = server

                val collected = async { server.incoming.toList() }
                writeAll(peer, request)
                check(shutdown(peer, SHUT_WR) == 0) { "shutdown(SHUT_WR) failed" }

                val received = withTimeout(TIMEOUT) { collected.await() }.fold(ByteArray(0)) { acc, chunk -> acc + chunk }
                assertContentEquals(request, received)
                assertFalse(server.isConnected)

                server.send(response)
                server.close()

                val reply = readAll(peer)
                assertContentEquals(response, reply)
                assertFailsWith<TransportException> { server.send(byteArrayOf(1)) }
            } finally {
                accepted?.close()
                close(peer)
                listener.close()
            }
        }
}

@OptIn(ExperimentalForeignApi::class)
private fun connectHalfClosePeer(port: Int): Int =
    memScoped {
        val hints = alloc<addrinfo>()
        hints.ai_family = AF_INET
        hints.ai_socktype = SOCK_STREAM
        val result = alloc<CPointerVar<addrinfo>>()
        check(getaddrinfo("127.0.0.1", port.toString(), hints.ptr, result.ptr) == 0) { "getaddrinfo failed" }
        val info = checkNotNull(result.value)
        try {
            val fd = socket(info.pointed.ai_family, info.pointed.ai_socktype, info.pointed.ai_protocol)
            check(fd >= 0) { "socket failed" }
            check(connect(fd, info.pointed.ai_addr, info.pointed.ai_addrlen) == 0) { "connect failed" }
            fd
        } finally {
            freeaddrinfo(info)
        }
    }

@OptIn(ExperimentalForeignApi::class)
private fun writeAll(
    fd: Int,
    data: ByteArray,
) {
    data.usePinned { pinned ->
        var offset = 0
        while (offset < data.size) {
            val count = write(fd, pinned.addressOf(offset), (data.size - offset).convert())
            if (count < 0) {
                if (errno == EINTR) continue
                error("write failed: errno=$errno")
            }
            offset += count.toInt()
        }
    }
}

@OptIn(ExperimentalForeignApi::class)
private fun readAll(fd: Int): ByteArray =
    memScoped {
        val buffer = allocArray<ByteVar>(1024)
        var out = ByteArray(0)
        while (true) {
            val count = read(fd, buffer, 1024.convert())
            when {
                count > 0 -> out += ByteArray(count.toInt()) { buffer[it] }
                count == 0L -> break
                errno == EINTR -> continue
                else -> error("read failed: errno=$errno")
            }
        }
        out
    }

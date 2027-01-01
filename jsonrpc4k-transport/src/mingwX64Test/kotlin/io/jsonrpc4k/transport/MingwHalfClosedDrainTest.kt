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
import platform.posix.SD_SEND
import platform.posix.WSAEINTR
import platform.posix.WSAGetLastError
import platform.posix.closesocket
import platform.posix.recv
import platform.posix.send
import platform.posix.shutdown
import platform.windows.ADDRINFOA
import platform.windows.AF_INET
import platform.windows.SOCK_STREAM
import platform.windows.connect
import platform.windows.freeaddrinfo
import platform.windows.getaddrinfo
import platform.windows.socket
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.time.Duration.Companion.seconds

private val TIMEOUT = 30.seconds

@OptIn(ExperimentalForeignApi::class)
class MingwHalfClosedDrainTest {
    @Test
    fun `socket transport sends response after peer shutdown send`(): Unit =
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
                sendAll(peer, request)
                check(shutdown(peer, SD_SEND) != SOCKET_ERROR_VALUE) { "shutdown(SD_SEND) failed" }

                val received = withTimeout(TIMEOUT) { collected.await() }.fold(ByteArray(0)) { acc, chunk -> acc + chunk }
                assertContentEquals(request, received)
                assertFalse(server.isConnected)

                server.send(response)
                server.close()

                val reply = recvAll(peer)
                assertContentEquals(response, reply)
                assertFailsWith<TransportException> { server.send(byteArrayOf(1)) }
            } finally {
                accepted?.close()
                closesocket(peer)
                listener.close()
            }
        }
}

@OptIn(ExperimentalForeignApi::class)
private fun connectHalfClosePeer(port: Int): ULong =
    memScoped {
        val hints = alloc<ADDRINFOA>()
        hints.ai_family = AF_INET
        hints.ai_socktype = SOCK_STREAM
        val result = alloc<CPointerVar<ADDRINFOA>>()
        check(getaddrinfo("127.0.0.1", port.toString(), hints.ptr, result.ptr) == 0) { "getaddrinfo failed" }
        val info = checkNotNull(result.value)
        try {
            val handle = socket(info.pointed.ai_family, info.pointed.ai_socktype, info.pointed.ai_protocol)
            check(handle != INVALID_SOCKET_VALUE) { "socket failed" }
            check(connect(handle, info.pointed.ai_addr, info.pointed.ai_addrlen.convert()) != SOCKET_ERROR_VALUE) { "connect failed" }
            handle
        } finally {
            freeaddrinfo(info)
        }
    }

@OptIn(ExperimentalForeignApi::class)
private fun sendAll(
    handle: ULong,
    data: ByteArray,
) {
    data.usePinned { pinned ->
        var offset = 0
        while (offset < data.size) {
            val count = send(handle, pinned.addressOf(offset), data.size - offset, 0)
            if (count == SOCKET_ERROR_VALUE) {
                val err = WSAGetLastError()
                if (err == WSAEINTR) continue
                error("send failed: error=$err")
            }
            offset += count
        }
    }
}

@OptIn(ExperimentalForeignApi::class)
private fun recvAll(handle: ULong): ByteArray =
    memScoped {
        val buffer = allocArray<ByteVar>(1024)
        var out = ByteArray(0)
        while (true) {
            val count = recv(handle, buffer, 1024, 0)
            when {
                count > 0 -> out += ByteArray(count) { buffer[it] }
                count == 0 -> break
                WSAGetLastError() == WSAEINTR -> continue
                else -> error("recv failed: error=${WSAGetLastError()}")
            }
        }
        out
    }

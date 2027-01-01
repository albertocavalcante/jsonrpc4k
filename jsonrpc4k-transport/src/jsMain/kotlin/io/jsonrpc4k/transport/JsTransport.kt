package io.jsonrpc4k.transport

import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import org.khronos.webgl.Int8Array
import org.khronos.webgl.Uint8Array
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.coroutines.suspendCoroutine

/**
 * Loads a Node.js built-in module on first use.
 *
 * The modules are deliberately not declared with a module annotation: that form makes the Kotlin/JS
 * output import them when the file loads, which breaks a browser bundle that only uses the core APIs.
 * Resolving them here, behind a runtime check and through a call a bundler cannot follow statically,
 * keeps the import lazy. It relies on the default Kotlin/JS module kind (UMD), where `require` is in scope.
 */
internal fun nodeRequire(name: String): dynamic {
    if (!isNodeRuntime()) {
        throw UnsupportedTransportException("The '$name' module requires Node.js; it is not available in a browser")
    }
    val require: dynamic = js("require")
    return require(name)
}

/** The Node.js process object, resolved on first access. */
internal object NodeProcess {
    val raw: dynamic get() = nodeRequire("process")
    val stdin: dynamic get() = raw.stdin
    val stdout: dynamic get() = raw.stdout
    val env: dynamic get() = raw.env
    val execPath: String get() = raw.execPath.unsafeCast<String>()
}

/** The Node.js fs module, resolved on first access. */
internal object Fs {
    fun lstatSync(path: String): dynamic = nodeRequire("fs").lstatSync(path)

    fun unlinkSync(path: String) {
        nodeRequire("fs").unlinkSync(path)
    }
}

/** The Node.js buffer module, resolved on first access. */
internal object BufferModule {
    val Buffer: dynamic get() = nodeRequire("buffer").Buffer
}

/** The Node.js net module, resolved on first access. */
internal object Net {
    fun raw(): dynamic = nodeRequire("net")

    fun createConnection(
        port: Int,
        host: String,
        callback: () -> Unit,
    ): dynamic {
        val options: dynamic = js("({})")
        options.port = port
        options.host = host
        options.allowHalfOpen = true
        return nodeRequire("net").createConnection(options, callback)
    }

    fun createServer(): dynamic {
        val options: dynamic = js("({})")
        options.allowHalfOpen = true
        return nodeRequire("net").createServer(options)
    }
}

/**
 * Process-wide `"error"` event dispatcher keyed by Node.js stream identity.
 *
 * Shared process-wide streams such as `process.stdin` and `process.stdout` outlive any single
 * [StdioTransport] instance. Attaching a fresh `"error"` listener per transport would accumulate
 * listeners across instances, leak closures, and trigger Node's `MaxListenersExceededWarning`.
 *
 * This registry attaches at most one permanent `"error"` listener per stream object and fans
 * events out to currently subscribed handlers. When all handlers unsubscribe, the underlying
 * listener remains attached so late errors are still swallowed instead of crashing Node.
 */
internal object SharedNodeStreamErrors {
    private val dispatchers: dynamic = js("new WeakMap()")

    /**
     * Subscribes [handler] to `"error"` events on [stream] and returns a function that removes
     * only this subscription from the shared dispatcher.
     */
    fun subscribe(
        stream: dynamic,
        handler: (dynamic) -> Unit,
    ): () -> Unit {
        val dispatcher = dispatcherFor(stream)
        val entry = HandlerEntry(handler)
        dispatcher.entries.add(entry)
        return { dispatcher.entries.remove(entry) }
    }

    /** Number of active subscribers currently registered for [stream]. */
    fun subscriberCount(stream: dynamic): Int {
        val existing: dynamic = dispatchers.get(stream)
        if (existing == undefined || existing == null) return 0
        return existing.unsafeCast<StreamErrorDispatcher>().entries.size
    }

    private fun dispatcherFor(stream: dynamic): StreamErrorDispatcher {
        val existing: dynamic = dispatchers.get(stream)
        if (existing != undefined && existing != null) {
            return existing.unsafeCast<StreamErrorDispatcher>()
        }
        val created = StreamErrorDispatcher()
        dispatchers.set(stream, created)
        stream.on("error") { error: dynamic -> created.dispatch(error) }
        return created
    }

    private class HandlerEntry(
        val handler: (dynamic) -> Unit,
    )

    private class StreamErrorDispatcher {
        val entries = mutableListOf<HandlerEntry>()

        fun dispatch(error: dynamic) {
            for (entry in entries.toList()) {
                entry.handler(error)
            }
        }
    }
}

/**
 * Keeps an "error" listener on every Node.js stream in [streams] for as long as the streams live.
 *
 * A Node.js EventEmitter that emits "error" with no listener throws, which ends the whole process. A
 * listener tied to one `incoming` collection leaves gaps: before collection starts, after it ends,
 * and after a once-listener fired. On Windows, closing a socket that holds unread data sends a reset,
 * so the peer gets ECONNRESET at a moment nobody listens. This sink attaches at construction and
 * keeps the stream protected against unhandled errors. It records the first failure, runs
 * [onFirstFailure] and the active observers, and swallows every later error.
 *
 * When [shared] is true, streams are observed via [SharedNodeStreamErrors] so long-lived shared
 * streams (such as `process.stdin` and `process.stdout`) hold a single permanent listener while
 * individual transports unsubscribe on failure or [markClosed].
 */
internal class NodeStreamErrors(
    private val kind: String,
    streams: List<dynamic>,
    shared: Boolean = false,
    private val onFirstFailure: (() -> Unit)? = null,
) {
    /** The first error any stream raised, or null while all are healthy. */
    var failure: TransportException? = null
        private set

    private val observers = mutableListOf<(TransportException) -> Unit>()
    private val unsubscribers = mutableListOf<() -> Unit>()
    private var closedDeliberately = false

    init {
        for (stream in streams) {
            if (shared) {
                unsubscribers.add(SharedNodeStreamErrors.subscribe(stream) { error: dynamic -> record(error) })
            } else {
                stream.on("error") { error: dynamic -> record(error) }
            }
        }
    }

    /**
     * Call when the owner closes the streams itself: later errors are swallowed without becoming
     * the send failure, and any shared stream subscriptions are released.
     */
    fun markClosed() {
        closedDeliberately = true
        detach()
    }

    private fun detach() {
        for (unsubscribe in unsubscribers) {
            unsubscribe()
        }
        unsubscribers.clear()
    }

    private fun record(error: dynamic) {
        if (failure != null || closedDeliberately) return
        val recorded = TransportException("$kind error: ${error?.message ?: error}")
        failure = recorded
        detach()
        onFirstFailure?.invoke()
        for (observer in observers.toList()) observer(recorded)
    }

    /** Calls [observer] on the first failure, at once when one already happened. Returns a function that stops it. */
    fun observe(observer: (TransportException) -> Unit): () -> Unit {
        failure?.let(observer)
        observers.add(observer)
        return { observers.remove(observer) }
    }

    /** The exception a send fails with once the transport is unusable. */
    fun closedException(): TransportException = failure ?: TransportException("Transport is closed")
}

/**
 * Stdio transport for JS/Node.js.
 * Uses process.stdin for reading and process.stdout for writing.
 *
 * After stdin reaches EOF, [isConnected] becomes `false` while [send] continues writing to stdout
 * until [close] is called or a stream error occurs.
 */
public class StdioTransport internal constructor(
    private val stdin: dynamic,
    private val stdout: dynamic,
) : Transport {
    public constructor() : this(NodeProcess.stdin, NodeProcess.stdout)

    private var closed = false
    private var inputEof = false
    private val errors = NodeStreamErrors("Stream", listOf(stdin, stdout), shared = true)

    private val isOutputOpen: Boolean
        get() = stdout.destroyed != true && stdout.writableEnded != true

    private val canWrite: Boolean
        get() = !closed && errors.failure == null && isOutputOpen

    override val incoming: Flow<ByteArray> =
        callbackFlow {
            val existingFailure = errors.failure
            if (existingFailure != null) {
                close(existingFailure)
                awaitClose()
                return@callbackFlow
            }
            if (closed || inputEof) {
                close()
                awaitClose()
                return@callbackFlow
            }
            val dataCallback: (dynamic) -> Unit = { data: dynamic ->
                if (isConnected) {
                    // No setEncoding: Node delivers raw Buffer chunks, never strings.
                    val bytes = bufferToByteArray(data.unsafeCast<Uint8Array>())
                    trySend(bytes)
                }
            }

            val endCallback: (dynamic) -> Unit = {
                inputEof = true
                close()
            }

            val closeCallback: (dynamic) -> Unit = {
                if (!closed) inputEof = true
                close()
            }

            stdin.on("data", dataCallback)
            stdin.once("end", endCallback)
            stdin.once("close", closeCallback)
            val stopObserving = errors.observe { failure -> close(failure) }
            stdin.resume()

            awaitClose {
                stdin.removeListener("data", dataCallback)
                stdin.removeListener("end", endCallback)
                stdin.removeListener("close", closeCallback)
                stopObserving()
            }
        }.buffer(Channel.UNLIMITED)

    override suspend fun send(data: ByteArray) {
        if (!canWrite) {
            throw errors.closedException()
        }
        suspendCoroutine { continuation ->
            val buffer = byteArrayToBuffer(data)
            stdout.write(buffer) { error: dynamic ->
                if (error != null && error != undefined) {
                    continuation.resumeWithException(
                        TransportException("Write failed: ${error.message ?: error}"),
                    )
                } else {
                    continuation.resume(Unit)
                }
            }
        }
    }

    override suspend fun close() {
        errors.markClosed()
        if (!closed) {
            closed = true
            stdin.destroy()
            stdout.end()
        }
    }

    override val isConnected: Boolean
        get() = !closed && !inputEof && errors.failure == null
}

/**
 * Socket transport for JS/Node.js.
 *
 * Sockets are opened with `allowHalfOpen: true` so a remote half-close (`end`) sets [isConnected]
 * to `false` and completes [incoming] while [send] continues writing to the open outbound half
 * until [close] is called or the socket fails.
 */
public class SocketTransport internal constructor(
    private val socket: dynamic,
) : Transport {
    private var closed = false
    private var inputEof = false
    private var socketClosed = false
    private val errors =
        NodeStreamErrors("Socket", listOf(socket)) {
            socket.destroy()
        }

    private val isSocketOpen: Boolean
        get() = !closed && !socketClosed && !(socket.destroyed as Boolean)

    private val canRead: Boolean
        get() = isSocketOpen && !inputEof && socket.readableEnded != true

    private val canWrite: Boolean
        get() = isSocketOpen && errors.failure == null && socket.writableEnded != true

    override val incoming: Flow<ByteArray> =
        callbackFlow {
            val existingFailure = errors.failure
            if (existingFailure != null) {
                close(existingFailure)
                awaitClose()
                return@callbackFlow
            }
            if (!canRead) {
                if (socket.readableEnded == true) inputEof = true
                close()
                awaitClose()
                return@callbackFlow
            }
            val dataCallback: (dynamic) -> Unit = { data: dynamic ->
                if (isConnected) {
                    // No setEncoding: Node delivers raw Buffer chunks, never strings.
                    val bytes = bufferToByteArray(data.unsafeCast<Uint8Array>())
                    trySend(bytes)
                }
            }

            val endCallback: (dynamic) -> Unit = {
                inputEof = true
                close()
            }

            val closeCallback: (dynamic) -> Unit = {
                socketClosed = true
                close()
            }

            socket.on("data", dataCallback)
            socket.once("end", endCallback)
            socket.once("close", closeCallback)
            val stopObserving = errors.observe { failure -> close(failure) }

            awaitClose {
                socket.removeListener("data", dataCallback)
                socket.removeListener("end", endCallback)
                socket.removeListener("close", closeCallback)
                stopObserving()
            }
        }.buffer(Channel.UNLIMITED)

    override suspend fun send(data: ByteArray) {
        if (!canWrite) {
            throw errors.closedException()
        }
        suspendCoroutine { continuation ->
            val buffer = byteArrayToBuffer(data)
            socket.write(buffer) { error: dynamic ->
                if (error != null && error != undefined) {
                    continuation.resumeWithException(
                        TransportException("Write failed: ${error.message ?: error}"),
                    )
                } else {
                    continuation.resume(Unit)
                }
            }
        }
    }

    override suspend fun close() {
        if (!closed) {
            closed = true
            errors.markClosed()
            socket.destroy()
        }
    }

    override val isConnected: Boolean
        get() = isSocketOpen && !inputEof && errors.failure == null

    public companion object {
        /**
         * Connect to a socket server.
         */
        public suspend fun connect(
            host: String,
            port: Int,
        ): SocketTransport = connectNodeSocket("$host:$port") { onConnect -> Net.createConnection(port, host, onConnect) }
    }
}

/**
 * Create a Node.js socket with [create], which receives the connect callback, and wait for it to connect.
 * [target] only names the endpoint in the failure message.
 */
internal suspend fun connectNodeSocket(
    target: String,
    create: (onConnect: () -> Unit) -> dynamic,
): SocketTransport =
    suspendCoroutine { continuation ->
        var resolved = false
        var socketRef: dynamic = null

        socketRef =
            create {
                if (!resolved) {
                    resolved = true
                    continuation.resume(SocketTransport(socketRef))
                }
            }

        // Permanent, not once: a socket that fails again after this point must not throw. Once it
        // connected, the SocketTransport has its own listener; this one only reports connect failures.
        socketRef.on("error") { error: dynamic ->
            if (!resolved) {
                resolved = true
                continuation.resumeWithException(
                    TransportException("Failed to connect to $target: ${error?.message ?: error}"),
                )
            }
        }
    }

/**
 * Copy the bytes of a Node.js Buffer chunk (a Uint8Array) into a new ByteArray.
 *
 * The chunk may be a slice of a shared, pooled ArrayBuffer, so the view honours its byteOffset and
 * the result is a fresh copy that never aliases Node's memory. A Kotlin/JS ByteArray is an Int8Array.
 */
internal fun bufferToByteArray(chunk: Uint8Array): ByteArray {
    val view = Int8Array(chunk.buffer, chunk.byteOffset, chunk.length)
    return Int8Array(view).unsafeCast<ByteArray>()
}

/**
 * Copy a Kotlin ByteArray into a new Node.js Buffer holding the same bytes (0..255).
 */
internal fun byteArrayToBuffer(bytes: ByteArray): dynamic {
    val view = bytes.unsafeCast<Int8Array>()
    return BufferModule.Buffer.from(Uint8Array(view.buffer, view.byteOffset, view.length))
}

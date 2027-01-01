package io.jsonrpc4k.core

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.serializer
import kotlin.concurrent.Volatile
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * A handler for JSON-RPC requests.
 */
public fun interface RequestHandler {
    /**
     * Handle a request and return a result.
     * @param params The request parameters (may be null)
     * @return The result to send back (may be null for void methods)
     * @throws Exception If an error occurs, it will be converted to a ResponseError
     */
    public suspend fun handle(params: JsonElement?): JsonElement?
}

/**
 * A handler for JSON-RPC requests that also receives the incoming [RequestId].
 */
public fun interface RequestWithIdHandler {
    /**
     * Handle a request and return a result.
     * @param id The incoming JSON-RPC request ID
     * @param params The request parameters (may be null)
     * @return The result to send back (may be null for void methods)
     * @throws Exception If an error occurs, it will be converted to a ResponseError
     */
    public suspend fun handle(
        id: RequestId,
        params: JsonElement?,
    ): JsonElement?
}

/**
 * A handler for JSON-RPC notifications.
 */
public fun interface NotificationHandler {
    /**
     * Handle a notification.
     * @param params The notification parameters (may be null)
     */
    public suspend fun handle(params: JsonElement?)
}

/**
 * The routing table of a JSON-RPC endpoint: the request and notification handlers, by method.
 *
 * A dispatcher holds no per-peer state, so one instance may serve any number of connections. Request
 * ids, `$/cancelRequest` and the waiters of outbound requests are scoped to one peer and live in a
 * [PeerDispatcher], which [newPeer] creates for each connection. A cancellation from one peer
 * therefore never reaches a request of another peer that has the same id.
 *
 * @param json The JSON configuration used for serialization/deserialization.
 * @param hooks Optional lifecycle hooks. [ConnectionHooks.onRequestError] and
 *   [ConnectionHooks.onNotificationError] are invoked on uncaught handler exceptions;
 *   [ConnectionHooks.onMessage] is observed at the [Connection] layer.
 */
public class Dispatcher(
    @PublishedApi internal val json: Json = JsonRpcCodec.defaultJson,
    hooks: ConnectionHooks = ConnectionHooks.None,
) {
    private val requestErrorHandler: RequestErrorHandler? = hooks.onRequestError
    private val notificationErrorHandler: NotificationErrorHandler? = hooks.onNotificationError
    private val mutex = Mutex()

    @Volatile
    private var requestHandlers: Map<String, RequestWithIdHandler> = emptyMap()

    @Volatile
    private var notificationHandlers: Map<String, NotificationHandler> = emptyMap()

    /** Creates the dispatch state of one peer, which routes its messages to this table. */
    public fun newPeer(): PeerDispatcher = PeerDispatcher(this)

    /**
     * Register a request handler for a method.
     */
    public suspend fun onRequest(
        method: String,
        handler: RequestHandler,
    ) {
        onRequestWithId(method) { _, params -> handler.handle(params) }
    }

    /**
     * Register a request handler for a method that also receives the incoming [RequestId].
     */
    public suspend fun onRequestWithId(
        method: String,
        handler: RequestWithIdHandler,
    ) {
        mutex.withLock {
            requestHandlers = requestHandlers + (method to handler)
        }
    }

    /**
     * Register a notification handler for a method.
     */
    public suspend fun onNotification(
        method: String,
        handler: NotificationHandler,
    ) {
        mutex.withLock {
            notificationHandlers = notificationHandlers + (method to handler)
        }
    }

    /**
     * Register a typed request handler.
     */
    public suspend inline fun <reified P, reified R> onRequest(
        method: String,
        crossinline handler: suspend (P) -> R,
    ) {
        onRequestWithId(
            method = method,
            paramSerializer = serializer<P>(),
            resultSerializer = serializer<R>(),
            acceptsNullParams = null is P,
        ) { _, params ->
            handler(params)
        }
    }

    /**
     * Register a typed request handler that also receives the incoming [RequestId].
     */
    public suspend inline fun <reified P, reified R> onRequestWithId(
        method: String,
        crossinline handler: suspend (RequestId, P) -> R,
    ) {
        onRequestWithId(
            method = method,
            paramSerializer = serializer<P>(),
            resultSerializer = serializer<R>(),
            acceptsNullParams = null is P,
        ) { id, params ->
            handler(id, params)
        }
    }

    @PublishedApi
    internal suspend fun <P, R> onRequestWithId(
        method: String,
        paramSerializer: KSerializer<P>,
        resultSerializer: KSerializer<R>,
        acceptsNullParams: Boolean,
        handler: suspend (RequestId, P) -> R,
    ) {
        onRequestWithId(method) { id, params ->
            val typedParams: P =
                if (params != null) {
                    json.decodeFromJsonElement(paramSerializer, params)
                } else if (acceptsNullParams) {
                    @Suppress("UNCHECKED_CAST")
                    null as P
                } else {
                    throw JsonRpcException(ResponseError.INVALID_PARAMS, "Missing required params for method")
                }
            val result = handler(id, typedParams)
            if (result != null) {
                json.encodeToJsonElement(resultSerializer, result)
            } else {
                null
            }
        }
    }

    /**
     * Register a typed notification handler.
     */
    public suspend inline fun <reified P> onNotification(
        method: String,
        crossinline handler: suspend (P) -> Unit,
    ) {
        onNotification(
            method = method,
            paramSerializer = serializer<P>(),
            acceptsNullParams = null is P,
        ) { params ->
            handler(params)
        }
    }

    @PublishedApi
    internal suspend fun <P> onNotification(
        method: String,
        paramSerializer: KSerializer<P>,
        acceptsNullParams: Boolean,
        handler: suspend (P) -> Unit,
    ) {
        onNotification(method) { params ->
            val typedParams: P =
                if (params != null) {
                    json.decodeFromJsonElement(paramSerializer, params)
                } else if (acceptsNullParams) {
                    @Suppress("UNCHECKED_CAST")
                    null as P
                } else {
                    throw JsonRpcException(ResponseError.INVALID_PARAMS, "Missing required params for notification")
                }
            handler(typedParams)
        }
    }

    /**
     * Runs the handler of [request] and turns its outcome into the response. With [inbound] the
     * handler runs as a request that `$/cancelRequest` from that peer can cancel; without it the
     * caller tracks the handler itself.
     */
    internal suspend fun handleRequest(
        request: RequestMessage,
        inbound: InboundRequests?,
    ): ResponseMessage {
        val handler =
            requestHandlers[request.method]
                ?: return ResponseMessage.error(request.id, ResponseError.methodNotFound(request.method))

        return try {
            val result =
                if (inbound != null) {
                    inbound.runCancellable(request.id) { handler.handle(request.id, request.params) }
                } else {
                    handler.handle(request.id, request.params)
                }
            ResponseMessage.success(request.id, result)
        } catch (e: CancellationException) {
            throw e
        } catch (e: JsonRpcException) {
            ResponseMessage.error(request.id, e.toResponseError())
        } catch (e: Exception) {
            val mapped = requestErrorHandler.invokeSafely(request.method, request.id, e)
            // Don't expose exception details for security (SEC-001)
            ResponseMessage.error(
                request.id,
                mapped ?: ResponseError.internalError(),
            )
        }
    }

    /** Runs the handler of [notification]; a failure goes to the notification error handler. */
    internal suspend fun handleNotification(notification: NotificationMessage) {
        val handler = notificationHandlers[notification.method] ?: return
        try {
            handler.handle(notification.params)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            notificationErrorHandler.invokeSafely(notification.method, e)
        }
    }

    public companion object {
        /** Cancellation notification method used by LSP. */
        public const val CANCEL_REQUEST_METHOD: String = "$/cancelRequest"
    }
}

/**
 * Exception representing a JSON-RPC error that can be converted to a [ResponseError].
 *
 * Thrown by request handlers to signal a specific JSON-RPC error code back to the client.
 */
public class JsonRpcException(
    /** The JSON-RPC error code (see [ResponseError] companion constants). */
    public val code: Int,
    override val message: String,
    /** Optional structured data providing additional information about the error. */
    public val data: JsonElement? = null,
) : Exception(message) {
    /** Converts this exception to a [ResponseError] suitable for a JSON-RPC response. */
    public fun toResponseError(): ResponseError = ResponseError(code, message, data)

    public companion object {
        /**
         * Creates a [JsonRpcException] for an unknown method.
         * @param method The method name that was not found.
         */
        public fun methodNotFound(method: String): JsonRpcException =
            JsonRpcException(ResponseError.METHOD_NOT_FOUND, "Method not found: $method")

        /**
         * Creates a [JsonRpcException] for invalid parameters.
         * @param message Description of the parameter validation failure.
         */
        public fun invalidParams(message: String): JsonRpcException = JsonRpcException(ResponseError.INVALID_PARAMS, message)

        /**
         * Creates a [JsonRpcException] for an internal server error.
         * @param message Description of the internal error.
         */
        public fun internalError(message: String): JsonRpcException = JsonRpcException(ResponseError.INTERNAL_ERROR, message)
    }
}

/**
 * Utility to await a response with timeout.
 */
public suspend fun CompletableDeferred<JsonElement?>.awaitWithTimeout(timeout: Duration = 30.seconds): JsonElement? =
    withTimeout(timeout) {
        await()
    }

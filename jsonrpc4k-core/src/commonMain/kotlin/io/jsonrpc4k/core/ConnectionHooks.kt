package io.jsonrpc4k.core

import kotlin.coroutines.cancellation.CancellationException

/**
 * Direction of a JSON-RPC message observed on a [Connection].
 */
public enum class MessageDirection {
    /** A message decoded from inbound transport data. */
    Inbound,

    /** A message sent by the connection to the peer. */
    Outbound,
}

/**
 * Callback invoked for inbound and outbound JSON-RPC messages on a [Connection].
 *
 * Non-[CancellationException] [Exception]s thrown by an observer are caught and ignored so
 * observability hooks never break framing, delivery, or connection health.
 */
public fun interface MessageObserver {
    /**
     * Called when a message is decoded inbound or sent outbound.
     *
     * @param direction Whether the message was received or sent.
     * @param message The JSON-RPC message.
     */
    public fun onMessage(
        direction: MessageDirection,
        message: Message,
    )
}

/**
 * Callback invoked when a request handler throws an unexpected exception.
 *
 * Returning a non-null [ResponseError] sends that exact error back to the peer. Returning `null`
 * falls back to a generic [ResponseError.INTERNAL_ERROR] without leaking exception details
 * (SEC-001). Neither [CancellationException] nor [JsonRpcException] invokes this handler.
 */
public fun interface RequestErrorHandler {
    /**
     * Maps an unexpected request handler failure to a [ResponseError], or returns `null` to use
     * the default internal error response.
     *
     * @param method The JSON-RPC method name of the request that failed.
     * @param id The request ID of the request that failed.
     * @param error The exception thrown by the request handler.
     * @return The [ResponseError] to send to the peer, or `null` for the default internal error.
     */
    public fun onError(
        method: String,
        id: RequestId,
        error: Throwable,
    ): ResponseError?
}

/**
 * Callback invoked when a notification handler throws an exception.
 *
 * Since JSON-RPC notifications have no response, errors cannot be reported
 * to the sender. This callback allows the host to log or handle such errors.
 */
public fun interface NotificationErrorHandler {
    /**
     * Handles an exception thrown by a notification handler.
     *
     * @param method The notification method that failed.
     * @param exception The exception thrown by the handler.
     */
    public fun onError(
        method: String,
        exception: Exception,
    )
}

/**
 * Lifecycle and observability hooks for a [Connection] or [Dispatcher].
 *
 * @property onRequestError Optional handler for unexpected exceptions thrown by request handlers.
 * @property onNotificationError Optional handler for exceptions thrown by notification handlers.
 * @property onMessage Optional observer notified of decoded inbound and sent outbound messages on
 *   a [Connection].
 */
public data class ConnectionHooks(
    public val onRequestError: RequestErrorHandler? = null,
    public val onNotificationError: NotificationErrorHandler? = null,
    public val onMessage: MessageObserver? = null,
) {
    public companion object {
        /** Default no-op hooks with zero observation overhead. */
        public val None: ConnectionHooks = ConnectionHooks()
    }
}

internal fun RequestErrorHandler?.invokeSafely(
    method: String,
    id: RequestId,
    error: Throwable,
): ResponseError? {
    if (this == null) return null
    return try {
        onError(method, id, error)
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        null
    }
}

internal fun NotificationErrorHandler?.invokeSafely(
    method: String,
    error: Exception,
) {
    if (this == null) return
    try {
        onError(method, error)
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        // Isolate hook failures so notification error handling never breaks dispatch.
    }
}

internal fun MessageObserver?.observeSafely(
    direction: MessageDirection,
    message: Message,
) {
    if (this == null) return
    try {
        onMessage(direction, message)
    } catch (e: CancellationException) {
        throw e
    } catch (_: Exception) {
        // Isolate observer failures so observability hooks never break framing or delivery.
    }
}

internal fun MessageObserver?.observeBatchSafely(
    direction: MessageDirection,
    messages: List<Message>,
) {
    if (this == null) return
    for (message in messages) {
        observeSafely(direction, message)
    }
}

internal fun MessageObserver?.observeInboundBatchSafely(entries: List<Message?>) {
    if (this == null) return
    for (entry in entries) {
        if (entry != null) observeSafely(MessageDirection.Inbound, entry)
    }
}

internal fun MessageObserver?.observeBoundedFrame(
    message: Message?,
    batch: List<Message>?,
) {
    if (this == null) return
    if (message != null) {
        observeSafely(MessageDirection.Outbound, message)
    } else if (batch != null) {
        observeBatchSafely(MessageDirection.Outbound, batch)
    }
}

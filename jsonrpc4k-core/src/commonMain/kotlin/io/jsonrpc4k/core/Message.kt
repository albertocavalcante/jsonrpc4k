package io.jsonrpc4k.core

import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.EncodeDefault
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.buildClassSerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonContentPolymorphicSerializer
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonEncoder
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/**
 * JSON-RPC 2.0 protocol version constant.
 */
public const val JSONRPC_VERSION: String = "2.0"

/**
 * Request ID can be either a number or a string.
 * We use a sealed interface for type safety.
 */
@Serializable(with = RequestIdSerializer::class)
public sealed interface RequestId {
    @Serializable
    public data class NumberId(
        public val value: Long,
    ) : RequestId {
        override fun toString(): String = value.toString()
    }

    @Serializable
    public data class StringId(
        public val value: String,
    ) : RequestId {
        override fun toString(): String = value
    }

    public companion object {
        /** Creates a numeric request ID. */
        public fun of(value: Long): RequestId = NumberId(value)

        /** Creates a string request ID. */
        public fun of(value: String): RequestId = StringId(value)
    }
}

/**
 * Custom serializer for RequestId to handle both number and string IDs.
 * Serializes NumberId as a primitive number and StringId as a primitive string.
 */
public object RequestIdSerializer : KSerializer<RequestId> {
    override val descriptor: SerialDescriptor =
        buildClassSerialDescriptor("RequestId")

    override fun serialize(
        encoder: Encoder,
        value: RequestId,
    ) {
        val jsonEncoder = encoder as JsonEncoder
        when (value) {
            is RequestId.NumberId -> jsonEncoder.encodeJsonElement(JsonPrimitive(value.value))
            is RequestId.StringId -> jsonEncoder.encodeJsonElement(JsonPrimitive(value.value))
        }
    }

    override fun deserialize(decoder: Decoder): RequestId {
        val jsonDecoder = decoder as JsonDecoder
        val element = jsonDecoder.decodeJsonElement()
        return when {
            element.jsonPrimitive.isString -> RequestId.StringId(element.jsonPrimitive.content)
            else -> RequestId.NumberId(element.jsonPrimitive.content.toLong())
        }
    }
}

/**
 * Base sealed interface for all JSON-RPC 2.0 messages.
 */
@Serializable(with = MessageSerializer::class)
public sealed interface Message {
    public val jsonrpc: String get() = JSONRPC_VERSION
}

/**
 * A JSON-RPC 2.0 request message.
 */
@OptIn(ExperimentalSerializationApi::class)
@Serializable
public data class RequestMessage(
    /**
     * The request id.
     */
    val id: RequestId,
    /**
     * The method to be invoked.
     */
    val method: String,
    /**
     * The method's params.
     */
    val params: JsonElement? = null,
    /**
     * The JSON-RPC protocol version.
     */
    @EncodeDefault
    override val jsonrpc: String = JSONRPC_VERSION,
) : Message

/**
 * A JSON-RPC 2.0 response message.
 */
@OptIn(ExperimentalSerializationApi::class)
@Serializable(with = ResponseMessageSerializer::class)
public data class ResponseMessage(
    /**
     * The request id.
     */
    val id: RequestId?,
    /**
     * The result of a request. This member is REQUIRED on success.
     * This member MUST NOT exist if there was an error invoking the method.
     */
    val result: JsonElement? = null,
    /**
     * The error object in case a request fails.
     */
    val error: ResponseError? = null,
    /**
     * The JSON-RPC protocol version.
     */
    @EncodeDefault
    override val jsonrpc: String = JSONRPC_VERSION,
) : Message {
    public companion object {
        /**
         * Creates a successful response message.
         * @param id The request ID this response corresponds to.
         * @param result The result payload, or `null` for void methods.
         */
        public fun success(
            id: RequestId,
            result: JsonElement?,
        ): ResponseMessage = ResponseMessage(id = id, result = result)

        /**
         * Creates an error response message.
         * @param id The request ID this response corresponds to, or `null` for parse errors.
         * @param error The error details.
         */
        public fun error(
            id: RequestId?,
            error: ResponseError,
        ): ResponseMessage = ResponseMessage(id = id, error = error)
    }
}

@Serializable
private data class ResponseFields(
    val id: RequestId?,
    val result: JsonElement? = null,
    val error: ResponseError? = null,
    val jsonrpc: String = JSONRPC_VERSION,
)

/** Serializes the mutually exclusive success and error response shapes. */
public object ResponseMessageSerializer : KSerializer<ResponseMessage> {
    override val descriptor: SerialDescriptor = ResponseFields.serializer().descriptor

    override fun serialize(
        encoder: Encoder,
        value: ResponseMessage,
    ) {
        require(value.error == null || value.result == null) { "Response cannot have both result and error" }
        val jsonEncoder = encoder as JsonEncoder
        val fields = mutableMapOf<String, JsonElement>()
        fields["jsonrpc"] = JsonPrimitive(value.jsonrpc)
        fields["id"] = value.id?.let { jsonEncoder.json.encodeToJsonElement(RequestIdSerializer, it) } ?: JsonNull
        if (value.error == null) {
            fields["result"] = value.result ?: JsonNull
        } else {
            fields["error"] = jsonEncoder.json.encodeToJsonElement(ResponseError.serializer(), value.error)
        }
        jsonEncoder.encodeJsonElement(JsonObject(fields))
    }

    override fun deserialize(decoder: Decoder): ResponseMessage {
        val jsonDecoder = decoder as JsonDecoder
        val element = jsonDecoder.decodeJsonElement()
        val obj = element.jsonObject
        require("id" in obj) { "Response must have an id" }
        require(("result" in obj) xor ("error" in obj)) { "Response must have exactly one of result and error" }
        require(obj["error"] != JsonNull) { "Response error cannot be null" }
        require("method" !in obj) { "Response cannot have a method" }
        require(obj["jsonrpc"] == JsonPrimitive(JSONRPC_VERSION)) { "Invalid or missing jsonrpc version" }
        val fields = jsonDecoder.json.decodeFromJsonElement(ResponseFields.serializer(), element)
        return ResponseMessage(fields.id, fields.result, fields.error, fields.jsonrpc)
    }
}

/**
 * A JSON-RPC 2.0 notification message.
 * A notification is a request without an id - no response is expected.
 */
@OptIn(ExperimentalSerializationApi::class)
@Serializable
public data class NotificationMessage(
    /**
     * The method to be invoked.
     */
    val method: String,
    /**
     * The notification's params.
     */
    val params: JsonElement? = null,
    /**
     * The JSON-RPC protocol version.
     */
    @EncodeDefault
    override val jsonrpc: String = JSONRPC_VERSION,
) : Message

/**
 * JSON-RPC 2.0 error object.
 */
@Serializable
public data class ResponseError(
    /**
     * A number indicating the error type that occurred.
     */
    val code: Int,
    /**
     * A string providing a short description of the error.
     */
    val message: String,
    /**
     * A primitive or structured value that contains additional information about the error.
     */
    val data: JsonElement? = null,
) {
    public companion object {
        // -- JSON-RPC 2.0 defined error codes --

        /** JSON-RPC parse error (-32700). The JSON sent is not valid. */
        public const val PARSE_ERROR: Int = -32700

        /** JSON-RPC invalid request (-32600). The JSON sent is not a valid request object. */
        public const val INVALID_REQUEST: Int = -32600

        /** JSON-RPC method not found (-32601). The method does not exist or is not available. */
        public const val METHOD_NOT_FOUND: Int = -32601

        /** JSON-RPC invalid params (-32602). Invalid method parameters. */
        public const val INVALID_PARAMS: Int = -32602

        /** JSON-RPC internal error (-32603). An internal JSON-RPC error. */
        public const val INTERNAL_ERROR: Int = -32603

        // -- JSON-RPC server error codes (reserved range -32000 to -32099) --

        /** Server not initialized (-32002). The server has not been initialized. */
        public const val SERVER_NOT_INITIALIZED: Int = -32002

        /** Unknown error code (-32001). Catch-all for errors not covered by other codes. */
        public const val UNKNOWN_ERROR_CODE: Int = -32001

        // -- Extended error codes (reserved range -32800 to -32899) --

        /** Request failed (-32803). A generic request failure when no more specific code applies. */
        public const val REQUEST_FAILED: Int = -32803

        /** Server cancelled (-32802). The server detected that the result would be stale. */
        public const val SERVER_CANCELLED: Int = -32802

        /** Content modified (-32801). The content the request operates on was modified. */
        public const val CONTENT_MODIFIED: Int = -32801

        /** Request cancelled (-32800). The client cancelled a request and the server has detected it. */
        public const val REQUEST_CANCELLED: Int = -32800

        /**
         * Creates a parse error response.
         * @param message Description of the parse error.
         * @param data Optional additional error data.
         */
        public fun parseError(
            message: String,
            data: JsonElement? = null,
        ): ResponseError = ResponseError(PARSE_ERROR, message, data)

        /**
         * Creates an invalid request error response.
         * @param message Description of why the request is invalid.
         * @param data Optional additional error data.
         */
        public fun invalidRequest(
            message: String,
            data: JsonElement? = null,
        ): ResponseError = ResponseError(INVALID_REQUEST, message, data)

        /**
         * Creates a method-not-found error response.
         * @param method The method name that was not found.
         */
        public fun methodNotFound(method: String): ResponseError = ResponseError(METHOD_NOT_FOUND, "Method not found: $method")

        /**
         * Creates an invalid params error response.
         * @param message Description of the parameter validation failure.
         * @param data Optional additional error data.
         */
        public fun invalidParams(
            message: String,
            data: JsonElement? = null,
        ): ResponseError = ResponseError(INVALID_PARAMS, message, data)

        /**
         * Creates an internal error response.
         * @param message Description of the internal error.
         * @param data Optional additional error data.
         */
        public fun internalError(
            message: String = "Internal error",
            data: JsonElement? = null,
        ): ResponseError = ResponseError(INTERNAL_ERROR, message, data)

        /** Creates a server-not-initialized error response. */
        public fun serverNotInitialized(): ResponseError = ResponseError(SERVER_NOT_INITIALIZED, "Server not initialized")

        /** Creates a request-cancelled error response. */
        public fun requestCancelled(): ResponseError = ResponseError(REQUEST_CANCELLED, "Request cancelled")

        /** Creates a content-modified error response. */
        public fun contentModified(): ResponseError = ResponseError(CONTENT_MODIFIED, "Content modified")
    }
}

/**
 * Polymorphic serializer for Message that determines the concrete type
 * based on the presence of id/method/result/error fields.
 */
public object MessageSerializer : JsonContentPolymorphicSerializer<Message>(Message::class) {
    override fun selectDeserializer(element: JsonElement): DeserializationStrategy<Message> {
        val jsonObject = element.jsonObject

        // Validate jsonrpc version: exactly the string "2.0".
        val jsonrpcVersion = jsonObject["jsonrpc"].stringContentOrNull()
        require(jsonrpcVersion != null) { "Missing required jsonrpc string field" }
        require(jsonrpcVersion == JSONRPC_VERSION) { "Invalid jsonrpc version: $jsonrpcVersion (expected $JSONRPC_VERSION)" }
        require("method" !in jsonObject || jsonObject["method"].stringContentOrNull() != null) { "Method must be a string" }

        // Validate response members before selecting the request or response serializer.
        require(!("result" in jsonObject && "error" in jsonObject)) {
            "Response cannot have both result and error"
        }
        require(!("method" in jsonObject && ("result" in jsonObject || "error" in jsonObject))) {
            "Request cannot have response members"
        }

        return when {
            // Has "id" field
            "id" in jsonObject -> {
                // Has "method" field -> Request
                if ("method" in jsonObject) {
                    RequestMessage.serializer()
                } else {
                    // Has "result" or "error" field -> Response
                    ResponseMessage.serializer()
                }
            }
            // No "id" but has "method" -> Notification
            "method" in jsonObject -> NotificationMessage.serializer()
            // Response with null id (error response to notification)
            "result" in jsonObject || "error" in jsonObject -> ResponseMessage.serializer()
            else -> throw IllegalArgumentException("Cannot determine message type from: $element")
        }
    }
}

/** JSON literals that are not strings, as a lenient codec reads them when they are unquoted. */
private val JSON_NON_STRING_LITERAL = Regex("true|false|null|-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?")

/**
 * Returns the text of a JSON string member, or null when it is absent or not a string. A lenient
 * codec reads unquoted text as a non-string literal, which counts as a string unless it is a JSON
 * number, boolean or null.
 */
private fun JsonElement?.stringContentOrNull(): String? {
    val primitive = this as? JsonPrimitive ?: return null
    return primitive.content.takeIf { primitive.isString || !JSON_NON_STRING_LITERAL.matches(it) }
}

/**
 * One decoded frame body: a single message, a batch, or text that is not a valid JSON-RPC 2.0
 * payload (specification sections 4, 5.1 and 6).
 */
public sealed interface Payload {
    /** A single message object. */
    public data class Single(
        public val message: Message,
    ) : Payload

    /**
     * A non-empty JSON array of message objects, in wire order. A `null` entry marks an element that
     * is not a valid message object; a receiver answers it with an Invalid Request error whose id is
     * null, inside the batch's response array.
     */
    public data class Batch(
        public val entries: List<Message?>,
    ) : Payload {
        init {
            require(entries.isNotEmpty()) { "A batch must contain at least one entry" }
        }
    }

    /**
     * Text that is not valid JSON, an empty array, or a value that is not a message object. A
     * receiver answers it with [response], a single response object rather than an array.
     */
    public data class Invalid(
        public val error: ResponseError,
    ) : Payload {
        /** The single error response owed for this payload; its id is null because none can be trusted. */
        public val response: ResponseMessage get() = ResponseMessage.error(id = null, error = error)

        public companion object {
            /** The payload is not valid JSON (-32700). */
            public val PARSE_ERROR: Invalid = Invalid(ResponseError.parseError("Parse error"))

            /** The payload is neither a valid message object nor a non-empty batch (-32600). */
            public val INVALID_REQUEST: Invalid = Invalid(ResponseError.invalidRequest("Invalid Request"))
        }
    }
}

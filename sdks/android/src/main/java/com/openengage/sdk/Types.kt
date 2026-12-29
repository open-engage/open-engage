package com.openengage.sdk

/** Open-Engage Android SDK types (CARD-013). Behaviour per docs/specs/05 §2/§3.2. */

const val LIBRARY_NAME = "openengage-android"
const val LIBRARY_VERSION = "0.1.0"

data class FieldError(
    val field: String = "",
    val code: String = "",
    val message: String = "",
)

/** RFC 9457 Problem Details + Open-Engage extensions (01 §2.1). */
data class Problem(
    val type: String = "about:blank",
    val title: String = "",
    val status: Int = 0,
    val detail: String = "",
    val instance: String = "",
    val code: String = "",
    val requestId: String = "",
    val errors: List<FieldError> = emptyList(),
) {
    companion object {
        fun synthetic(status: Int, code: String, title: String, detail: String) = Problem(
            type = "https://docs.openengage.dev/problems/$code",
            title = title,
            status = status,
            detail = detail,
            code = code,
        )
    }
}

data class BatchErrorEntry(
    val index: Int,
    val messageId: String? = null,
    val field: String = "",
    val code: String = "",
    val message: String = "",
)

data class FlushResult(
    val sent: Int = 0,
    val duplicates: Int = 0,
    val rejected: Int = 0,
    val errors: List<BatchErrorEntry> = emptyList(),
)

typealias QueuedEnvelope = Map<String, Any?>

sealed interface QueuedAck {
    data class Queued(val messageId: String) : QueuedAck
    data class NotQueued(val reason: String) : QueuedAck
}

data class ConsentGrant(
    val channel: String,
    val purpose: String,
    val status: String,
)

data class ConsentInput(val grants: List<ConsentGrant>)

data class ConsentResult(val queued: Boolean, val reason: String? = null)

data class CallOptions(
    val messageId: String? = null,
    val timestamp: String? = null,
    val context: Map<String, Any?> = emptyMap(),
    val integrations: Map<String, Any?> = emptyMap(),
)

data class OpenEngageConfig(
    val writeKey: String,
    val apiHost: String = "http://localhost:8080",
    val flushIntervalMs: Long = 30_000,
    val flushAt: Int = 20,
    val maxQueueEvents: Int = 5_000,
    val maxQueueBytes: Int = 4_194_304,
    /** Called (main thread) on non-retryable failures. Envelope may contain host traits. */
    val onError: (Problem, QueuedEnvelope?) -> Unit = { _, _ -> },
    /** Called (main thread) when a cap/TTL drop occurs. Envelope may contain host traits. */
    val onQueueDrop: (QueuedEnvelope) -> Unit = {},
)

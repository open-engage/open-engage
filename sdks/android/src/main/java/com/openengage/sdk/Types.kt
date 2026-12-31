package com.openengage.sdk

/** Open-Engage Android SDK types (05 §2/§3.2, 0.2 durable queue). */

const val LIBRARY_NAME = "openengage-android"
const val LIBRARY_VERSION = "0.2.0"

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
    /** Records blocked locally by consent revocation; never sent. */
    val blocked: Int = 0,
    /** Records still queued after this flush (boundary, retry wait, pause). */
    val deferred: Int = 0,
    /** Records whose outcome is ambiguous and keep their original messageId. */
    val ambiguous: Int = 0,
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

/**
 * Local consent is persisted and authoritative for queueing. Server-side
 * consent synchronization is a customer-backend operation; a client SDK never
 * calls the admin consent endpoint and reports [serverSync] as
 * `requires_backend`.
 */
data class ConsentResult(
    val queued: Boolean,
    val reason: String? = null,
    val local: Boolean = false,
    val serverSync: String? = null,
)

data class ForgetLocalResult(
    val cleared: Boolean,
    val reason: String? = null,
    /** Server-side erasure is an authenticated customer-backend operation. */
    val serverDeletion: String = "requires_backend",
)

data class CallOptions(
    val messageId: String? = null,
    val timestamp: String? = null,
    val context: Map<String, Any?> = emptyMap(),
    val integrations: Map<String, Any?> = emptyMap(),
    /** Consent purpose for the event; event-producing calls default to `analytics`. */
    val purpose: String? = null,
    /** Consent channel for the purpose, when the host uses channel-scoped grants. */
    val channel: String? = null,
)

data class OpenEngageConfig(
    val writeKey: String,
    val apiHost: String = "http://localhost:8080",
    val flushIntervalMs: Long = 30_000,
    val flushAt: Int = 20,
    val maxQueueEvents: Int = 5_000,
    val maxQueueBytes: Int = 4_194_304,
    /** Local TTL for never-attempted rows (default 30 d). */
    val unattemptedTtlMs: Long = 30L * 24 * 60 * 60 * 1000,
    /** Same-ID retry budget after a first network attempt (default 24 h). */
    val retryBudgetMs: Long = 24L * 60 * 60 * 1000,
    /** Safety margin subtracted from [retryBudgetMs] (default 5 min). */
    val retrySafetyMarginMs: Long = 5L * 60 * 1000,
    /** `drop_oldest` (05 default) or `reject` (new reliable mode, no silent drop). */
    val queueFullPolicy: String = "drop_oldest",
    /**
     * Local queue namespace bound to the target source/environment. Defaults
     * to the normalized [apiHost]. Rows never move to a different namespace,
     * and the write key itself is never persisted.
     */
    val sourceNamespace: String? = null,
    /** Called (main thread) on failures. Envelope may contain host traits. */
    val onError: (Problem, QueuedEnvelope?) -> Unit = { _, _ -> },
    /** Called (main thread) when a cap/TTL drop occurs. Envelope may contain host traits. */
    val onQueueDrop: (QueuedEnvelope) -> Unit = {},
    /**
     * Safe background diagnostics: code and count only, never raw payloads or
     * envelopes. Used by timer/connectivity/WorkManager flush triggers.
     */
    val onDiagnostic: (code: String, count: Int) -> Unit = { _, _ -> },
)

package com.openengage.sdk

import org.json.JSONArray
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL

/** Raw HTTP result; transport failures throw [java.io.IOException] (retryable). */
data class RawResponse(
    val status: Int,
    val bodyText: String,
    val retryAfterSeconds: Long?,
)

data class HttpRequest(
    val method: String,
    val apiHost: String,
    val path: String,
    val bodyJson: String?,
    val headers: Map<String, String>,
)

data class BatchBodyResult(
    val requestId: String = "",
    val received: Int = 0,
    val accepted: Int = 0,
    val duplicates: Int = 0,
    val rejected: Int = 0,
    val errors: List<BatchErrorEntry> = emptyList(),
)

/** Injectable HTTP boundary used by tests and the platform transport. */
interface HttpTransport {
    fun execute(request: HttpRequest): RawResponse
}

/**
 * Platform HTTP transport (HttpURLConnection, 10 s timeouts, no redirect
 * following). Auth: Authorization Bearer with the write key. No payload is
 * ever logged.
 */
object Transport : HttpTransport {
    const val TIMEOUT_MS = 10_000

    fun postJson(apiHost: String, path: String, bodyJson: String, writeKey: String): RawResponse =
        requestJson(apiHost, "POST", path, bodyJson, writeKey)

    fun requestJson(apiHost: String, method: String, path: String, bodyJson: String?, writeKey: String): RawResponse =
        execute(
            HttpRequest(
                method = method,
                apiHost = apiHost,
                path = path,
                bodyJson = bodyJson,
                headers = mapOf(
                    "Content-Type" to "application/json",
                    "Authorization" to "Bearer $writeKey",
                ),
            ),
        )

    override fun execute(request: HttpRequest): RawResponse {
        val conn = (URL(request.apiHost.trimEnd('/') + request.path).openConnection() as HttpURLConnection).apply {
            requestMethod = request.method.uppercase()
            connectTimeout = TIMEOUT_MS
            readTimeout = TIMEOUT_MS
            doOutput = request.bodyJson != null
            request.headers.forEach { (k, v) -> setRequestProperty(k, v) }
            instanceFollowRedirects = false
        }
        try {
            if (request.bodyJson != null) {
                conn.outputStream.use { it.write(request.bodyJson.toByteArray(Charsets.UTF_8)) }
            }
            val status = conn.responseCode
            val stream = if (status in 200..299) conn.inputStream else conn.errorStream
            val text = stream?.bufferedReader(Charsets.UTF_8)?.use { it.readText() } ?: ""
            val retryAfter = Backoff.parseRetryAfterSeconds(conn.getHeaderField("Retry-After"))
            return RawResponse(status, text, retryAfter)
        } finally {
            conn.disconnect()
        }
    }

    /** Legacy lenient parser retained for callers/tests that only inspect totals. */
    fun parseBatchBody(text: String): BatchBodyResult? {
        if (text.isBlank()) return null
        return try {
            val obj = JSONObject(text)
            val received = obj.opt("received") as? Int ?: return null
            val accepted = obj.opt("accepted") as? Int ?: return null
            val duplicates = obj.opt("duplicates") as? Int ?: return null
            val rejected = obj.opt("rejected") as? Int ?: return null
            if (accepted < 0 || duplicates < 0 || rejected < 0 ||
                accepted.toLong() + duplicates + rejected != received.toLong()
            ) return null
            val errors = mutableListOf<BatchErrorEntry>()
            val arr: JSONArray = obj.optJSONArray("errors") ?: JSONArray()
            for (i in 0 until arr.length()) {
                val e = arr.optJSONObject(i) ?: continue
                errors.add(
                    BatchErrorEntry(
                        index = e.optInt("index", -1),
                        messageId = e.optString("messageId").ifEmpty { null },
                        field = e.optString("field"),
                        code = e.optString("code"),
                        message = e.optString("message"),
                    ),
                )
            }
            BatchBodyResult(
                requestId = obj.optString("request_id"),
                received = received,
                accepted = accepted,
                duplicates = duplicates,
                rejected = rejected,
                errors = errors,
            )
        } catch (t: Throwable) {
            null
        }
    }

    fun parseProblem(text: String, status: Int): Problem {
        if (text.isNotBlank()) {
            try {
                val o = JSONObject(text)
                val errs = mutableListOf<FieldError>()
                val arr: JSONArray = o.optJSONArray("errors") ?: JSONArray()
                for (i in 0 until arr.length()) {
                    val e = arr.optJSONObject(i) ?: continue
                    errs.add(FieldError(e.optString("field"), e.optString("code"), e.optString("message")))
                }
                return Problem(
                    type = o.optString("type").ifEmpty { "about:blank" },
                    title = o.optString("title").ifEmpty { "HTTP $status" },
                    status = o.optInt("status", status),
                    detail = o.optString("detail"),
                    instance = o.optString("instance"),
                    code = o.optString("code").ifEmpty { codeForStatus(status) },
                    requestId = o.optString("request_id"),
                    errors = errs,
                )
            } catch (t: Throwable) {
                // fall through to synthetic
            }
        }
        val code = codeForStatus(status)
        return Problem.synthetic(status, code, "HTTP $status", "")
    }

    fun codeForStatus(status: Int): String = when (status) {
        400 -> "invalid_payload"
        401 -> "invalid_api_key"
        403 -> "insufficient_scope"
        404 -> "not_found"
        408 -> "timeout"
        409 -> "duplicate_event"
        410 -> "user_erased"
        413 -> "payload_too_large"
        415 -> "unsupported_media_type"
        422 -> "invalid_payload"
        429 -> "rate_limited"
        in 500..599 -> "internal_error"
        else -> "error"
    }
}

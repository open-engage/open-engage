package com.openengage.sdk

import org.json.JSONArray
import org.json.JSONObject

/** Per-index outcome of a validated v2 receipt. */
data class ReceiptItemResult(
    val index: Int,
    val messageId: String?,
    val status: String,
    val code: String?,
)

data class ValidReceipt(
    val version: Int,
    val requestId: String = "",
    val received: Int,
    val accepted: Int,
    val duplicates: Int,
    val rejected: Int,
    val errors: List<BatchErrorEntry>,
    val results: List<ReceiptItemResult>? = null,
)

sealed interface ReceiptValidation {
    data class Valid(val receipt: ValidReceipt) : ReceiptValidation
    data object Invalid : ReceiptValidation
}

/**
 * Strict batch receipt validation (A01/A05, frozen v1/v2 agreement). Any
 * malformed or ambiguous 2xx receipt returns [ReceiptValidation.Invalid] so the
 * caller deletes nothing. Never throws.
 */
object Receipts {
    private val WARNING_CODES = setOf("duplicate_event", "identity_quarantined")

    fun validate(responseText: String, sentMessageIds: List<String>): ReceiptValidation {
        return try {
            val obj = parseObject(responseText) ?: return ReceiptValidation.Invalid
            val n = sentMessageIds.size
            val received = strictInt(obj, "received") ?: return ReceiptValidation.Invalid
            val accepted = strictInt(obj, "accepted") ?: return ReceiptValidation.Invalid
            val duplicates = strictInt(obj, "duplicates") ?: return ReceiptValidation.Invalid
            val rejected = strictInt(obj, "rejected") ?: return ReceiptValidation.Invalid
            if (received < 0 || accepted < 0 || duplicates < 0 || rejected < 0) return ReceiptValidation.Invalid
            val total = accepted.toLong() + duplicates.toLong() + rejected.toLong()
            if (received != n || total != n.toLong()) return ReceiptValidation.Invalid
            val errors = parseErrors(obj, n, sentMessageIds) ?: return ReceiptValidation.Invalid
            val isV2 = obj.has("receipt_version") || obj.has("results")
            if (!isV2) {
                val rejIdx = errors
                    .filter { it.code !in WARNING_CODES }
                    .map { it.index }
                    .toSet()
                if (rejIdx.size != rejected) return ReceiptValidation.Invalid
                for ((_, entries) in errors.groupBy { it.index }) {
                    val rejectionCodes = entries.filter { it.code !in WARNING_CODES }.map { it.code }.toSet()
                    val warningCodes = entries.filter { it.code in WARNING_CODES }.map { it.code }.toSet()
                    if (rejectionCodes.size > 1 || warningCodes.size > 1) return ReceiptValidation.Invalid
                    if (rejectionCodes.isNotEmpty() && warningCodes.isNotEmpty()) return ReceiptValidation.Invalid
                }
                val quarantined = errors.filter { it.code == "identity_quarantined" }.map { it.index }.toSet().size
                val duplicateWarnings = errors.filter { it.code == "duplicate_event" }.map { it.index }.toSet().size
                if (quarantined > accepted || duplicateWarnings > duplicates) return ReceiptValidation.Invalid
                return ReceiptValidation.Valid(
                    ValidReceipt(
                        version = 1,
                        requestId = obj.optString("request_id"),
                        received = received,
                        accepted = accepted,
                        duplicates = duplicates,
                        rejected = rejected,
                        errors = errors,
                    ),
                )
            }
            val version = strictInt(obj, "receipt_version") ?: return ReceiptValidation.Invalid
            if (version != 2) return ReceiptValidation.Invalid
            val resultsArr = obj.opt("results") as? JSONArray ?: return ReceiptValidation.Invalid
            if (resultsArr.length() != n) return ReceiptValidation.Invalid
            val seen = HashSet<Int>()
            val results = ArrayList<ReceiptItemResult>(n)
            var cAccepted = 0
            var cDuplicates = 0
            var cRejected = 0
            for (i in 0 until resultsArr.length()) {
                val r = resultsArr.opt(i) as? JSONObject ?: return ReceiptValidation.Invalid
                val index = strictInt(r, "index") ?: return ReceiptValidation.Invalid
                if (index < 0 || index >= n || !seen.add(index)) return ReceiptValidation.Invalid
                if (!r.has("messageId")) return ReceiptValidation.Invalid
                val msgRaw = r.opt("messageId")
                val messageId = when (msgRaw) {
                    JSONObject.NULL -> null
                    is String -> msgRaw
                    else -> return ReceiptValidation.Invalid
                }
                if (messageId != sentMessageIds[index]) return ReceiptValidation.Invalid
                val status = r.opt("status") as? String ?: return ReceiptValidation.Invalid
                if (!r.has("code")) return ReceiptValidation.Invalid
                val codeRaw = r.opt("code")
                val code = when (codeRaw) {
                    null, JSONObject.NULL -> null
                    is String -> codeRaw
                    else -> return ReceiptValidation.Invalid
                }
                when (status) {
                    "accepted" -> {
                        if (code != null && code != "identity_quarantined") return ReceiptValidation.Invalid
                        cAccepted++
                    }
                    "duplicate" -> {
                        if (code != "duplicate_event") return ReceiptValidation.Invalid
                        cDuplicates++
                    }
                    "rejected" -> {
                        if (code.isNullOrEmpty() || code in WARNING_CODES) return ReceiptValidation.Invalid
                        cRejected++
                    }
                    else -> return ReceiptValidation.Invalid
                }
                results.add(ReceiptItemResult(index, messageId, status, code))
            }
            if (seen.size != n) return ReceiptValidation.Invalid
            if (cAccepted != accepted || cDuplicates != duplicates || cRejected != rejected) {
                return ReceiptValidation.Invalid
            }
            val errorsByIndex = errors.groupBy { it.index }
            for (r in results) {
                val entries = errorsByIndex[r.index].orEmpty()
                when (r.status) {
                    "accepted" -> {
                        if (r.code == null) {
                            if (entries.isNotEmpty()) return ReceiptValidation.Invalid
                        } else if (entries.any { it.code != "identity_quarantined" }) {
                            return ReceiptValidation.Invalid
                        }
                    }
                    "duplicate" -> {
                        if (entries.any { it.code != "duplicate_event" }) return ReceiptValidation.Invalid
                    }
                    "rejected" -> {
                        if (entries.isEmpty() || entries.any { it.code != r.code }) return ReceiptValidation.Invalid
                    }
                    else -> return ReceiptValidation.Invalid
                }
            }
            results.sortBy { it.index }
            ReceiptValidation.Valid(
                ValidReceipt(
                    version = 2,
                    requestId = obj.optString("request_id"),
                    received = received,
                    accepted = accepted,
                    duplicates = duplicates,
                    rejected = rejected,
                    errors = errors,
                    results = results,
                ),
            )
        } catch (t: Throwable) {
            ReceiptValidation.Invalid
        }
    }

    private fun parseObject(text: String): JSONObject? {
        if (text.isBlank()) return null
        return try {
            JSONObject(text)
        } catch (t: Throwable) {
            null
        }
    }

    private fun strictInt(obj: JSONObject, key: String): Int? {
        if (!obj.has(key)) return null
        val raw = obj.opt(key) ?: return null
        if (raw !is Number) return null
        val d = raw.toDouble()
        if (!d.isFinite() || d % 1.0 != 0.0) return null
        if (d < Int.MIN_VALUE.toDouble() || d > Int.MAX_VALUE.toDouble()) return null
        return d.toInt()
    }

    private fun parseErrors(obj: JSONObject, n: Int, sentMessageIds: List<String>): List<BatchErrorEntry>? {
        if (!obj.has("errors")) return null
        val arr = obj.opt("errors") as? JSONArray ?: return null
        val out = ArrayList<BatchErrorEntry>(arr.length())
        for (i in 0 until arr.length()) {
            val e = arr.opt(i) as? JSONObject ?: return null
            val index = strictInt(e, "index") ?: return null
            if (index < 0 || index >= n) return null
            val code = e.opt("code") as? String
            if (code.isNullOrEmpty()) return null
            val msgRaw = if (e.has("messageId")) e.opt("messageId") else null
            val messageId = when (msgRaw) {
                null, JSONObject.NULL -> null
                is String -> msgRaw
                else -> return null
            }
            if (messageId != null && messageId != sentMessageIds[index]) return null
            val field = if (e.has("field")) {
                when (val f = e.opt("field")) {
                    null, JSONObject.NULL -> ""
                    is String -> f
                    else -> return null
                }
            } else ""
            val message = if (e.has("message")) {
                when (val m = e.opt("message")) {
                    null, JSONObject.NULL -> ""
                    is String -> m
                    else -> return null
                }
            } else ""
            out.add(BatchErrorEntry(index, messageId, field, code, message))
        }
        return out
    }
}

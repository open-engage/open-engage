package com.openengage.sdk

import org.json.JSONArray
import org.json.JSONObject
import java.security.SecureRandom
import java.text.SimpleDateFormat
import java.util.Date
import java.util.IdentityHashMap
import java.util.Locale
import java.util.TimeZone

/**
 * Minimal JSON helpers over org.json (platform). Stringify rejects circular
 * structures and unsupported types with [IllegalArgumentException] so callers
 * can surface `invalid_payload` instead of crashing (05 §2.3/§5).
 */
object Jsons {

    fun stringify(value: Any?): String {
        val sb = StringBuilder()
        writeValue(value, sb, IdentityHashMap<Any, Boolean>())
        return sb.toString()
    }

    private fun writeValue(value: Any?, sb: StringBuilder, seen: IdentityHashMap<Any, Boolean>) {
        when (value) {
            null -> sb.append("null")
            is String -> writeString(value, sb)
            is Boolean -> sb.append(if (value) "true" else "false")
            is Number -> {
                // JSON has no NaN/Infinity.
                val d = value.toDouble()
                require(d.isFinite()) { "non-finite number" }
                sb.append(value.toString())
            }
            is Map<*, *> -> {
                require(seen.put(value, true) == null) { "circular structure" }
                sb.append('{')
                var first = true
                for ((k, v) in value) {
                    require(k is String) { "JSON object keys must be strings" }
                    if (!first) sb.append(',')
                    first = false
                    writeString(k, sb)
                    sb.append(':')
                    writeValue(v, sb, seen)
                }
                sb.append('}')
                seen.remove(value)
            }
            is List<*> -> {
                require(seen.put(value, true) == null) { "circular structure" }
                sb.append('[')
                value.forEachIndexed { i, v ->
                    if (i > 0) sb.append(',')
                    writeValue(v, sb, seen)
                }
                sb.append(']')
                seen.remove(value)
            }
            else -> throw IllegalArgumentException("unsupported JSON value type: ${value.javaClass.name}")
        }
    }

    private fun writeString(value: String, sb: StringBuilder) {
        sb.append('"')
        for (c in value) {
            when (c) {
                '"' -> sb.append("\\\"")
                '\\' -> sb.append("\\\\")
                '\n' -> sb.append("\\n")
                '\r' -> sb.append("\\r")
                '\t' -> sb.append("\\t")
                '\b' -> sb.append("\\b")
                '' -> sb.append("\\f")
                else -> {
                    if (c.code < 0x20) sb.append(String.format(Locale.US, "\\u%04x", c.code))
                    else sb.append(c)
                }
            }
        }
        sb.append('"')
    }

    /** Parse a JSON object into plain Maps/Lists; null on any corruption (never throws). */
    fun parseObject(json: String): Map<String, Any?>? = try {
        JSONObject(json).toMap()
    } catch (t: Throwable) {
        null
    }

    fun JSONObject.toMap(): Map<String, Any?> {
        val out = LinkedHashMap<String, Any?>()
        val keys = keys()
        while (keys.hasNext()) {
            val k = keys.next()
            out[k] = optToPlain(opt(k))
        }
        return out
    }

    private fun optToPlain(v: Any?): Any? = when (v) {
        null, JSONObject.NULL -> null
        is JSONObject -> v.toMap()
        is JSONArray -> (0 until v.length()).map { optToPlain(v.opt(it)) }
        else -> v
    }

    fun utf8Bytes(text: String): Int = text.toByteArray(Charsets.UTF_8).size

    private val isoFormat = object : ThreadLocal<SimpleDateFormat>() {
        override fun initialValue() = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).apply {
            timeZone = TimeZone.getTimeZone("UTC")
            isLenient = false
        }
    }

    fun nowIsoZ(): String = nowIsoZ(System.currentTimeMillis())

    fun nowIsoZ(nowMs: Long): String = checkNotNull(isoFormat.get()).format(Date(nowMs))

    fun parseIsoMillis(text: String?): Long? {
        if (text.isNullOrEmpty()) return null
        return try {
            checkNotNull(isoFormat.get()).parse(text)?.time
        } catch (t: Throwable) {
            null
        }
    }
}

object Uuids {
    private val random = SecureRandom()

    /** UUIDv7 (48-bit ms timestamp + random), hyphenated lowercase. */
    fun uuidv7(): String {
        val bytes = ByteArray(16)
        random.nextBytes(bytes)
        var ts = System.currentTimeMillis()
        for (i in 5 downTo 0) {
            bytes[i] = (ts and 0xFF).toByte()
            ts = ts ushr 8
        }
        bytes[6] = ((bytes[6].toInt() and 0x0F) or 0x70).toByte()
        bytes[8] = ((bytes[8].toInt() and 0x3F) or 0x80).toByte()
        val hex = bytes.joinToString("") { "%02x".format(it.toInt() and 0xFF) }
        return "${hex.substring(0, 8)}-${hex.substring(8, 12)}-${hex.substring(12, 16)}-${
            hex.substring(16, 20)
        }-${hex.substring(20)}"
    }

    fun anonymousId(): String = "anon_" + uuidv7().replace("-", "")
}

/** Backoff floor per 05 §2.6: min(60000, 1000 * 2^attempt) + uniform(0,200). */
object Backoff {
    fun delayMs(attempt: Int, jitter: Long = kotlin.random.Random.nextLong(0, 201)): Long {
        val base = if (attempt >= 6) 60_000L else 1000L shl attempt.coerceAtLeast(0)
        return minOf(60_000L, base) + jitter.coerceIn(0, 200)
    }

    /** Parses Retry-After numeric seconds; null when missing/unparseable. */
    fun parseRetryAfterSeconds(raw: String?): Long? = raw?.trim()?.toLongOrNull()

    /** Retry-After delay: default 1 s, clamped to 1..3600 s. */
    fun retryAfterSeconds(parsed: Long?): Long = (parsed ?: 1L).coerceIn(1L, 3600L)
}

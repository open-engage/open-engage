package com.openengage.sdk

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

/**
 * Pure-logic unit tests (Robolectric PR-gate candidates, SDK-020/021).
 * NOT RUN in the authoring environment (no Gradle/Android SDK — see README).
 */
class PureLogicTest {

    @Test
    fun uuidv7_format_and_anon_prefix() {
        val id = Uuids.uuidv7()
        assertEquals(36, id.length)
        assertEquals('7', id[14])
        assertTrue(Uuids.anonymousId().startsWith("anon_"))
        assertEquals(37, Uuids.anonymousId().length)
    }

    @Test
    fun backoff_formula_floor_and_cap() {
        assertEquals(1000L, Backoff.delayMs(0, jitter = 0))
        assertEquals(2000L, Backoff.delayMs(1, jitter = 0))
        assertEquals(60_000L, Backoff.delayMs(20, jitter = 0))
        assertEquals(60_200L, Backoff.delayMs(20, jitter = 200))
    }

    @Test
    fun json_stringify_escapes_and_rejects_circular() {
        assertEquals("{\"a\":\"x\\\"y\"}", Jsons.stringify(mapOf("a" to "x\"y")))
        val circular = mutableMapOf<String, Any?>()
        circular["self"] = circular
        var threw = false
        try {
            Jsons.stringify(circular)
        } catch (e: IllegalArgumentException) {
            threw = true
        }
        assertTrue(threw)
    }

    @Test
    fun parse_corrupt_returns_null_not_throw() {
        assertEquals(null, Jsons.parseObject("{not json"))
        assertEquals(null, Jsons.parseObject(""))
    }
}

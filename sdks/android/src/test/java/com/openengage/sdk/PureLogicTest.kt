package com.openengage.sdk

import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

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
    @Test
    fun sharedWireFixtureReceiptTotals() {
        val file = listOf(
            java.io.File("../../crates/contracts/fixtures/wire.json"),
            java.io.File("crates/contracts/fixtures/wire.json"),
        ).firstOrNull { it.exists() } ?: error("wire fixture not found")
        val text = file.readText()
        assertTrue(text.contains("\"ingest:write\""))
        assertTrue(text.contains("\"schema_violation\""))
        fun field(block: String, name: String): Int? {
            return Regex("\"$name\"\\s*:\\s*(\\d+)").find(block)?.groupValues?.get(1)?.toInt()
        }
        val partial = text.substringAfter("\"partial\"").substringBefore("\"invalid_total\"")
        val received = field(partial, "received") ?: -1
        val partialTotal = (field(partial, "accepted") ?: -1) +
            (field(partial, "duplicates") ?: -1) + (field(partial, "rejected") ?: -1)
        assertEquals(3, received)
        assertEquals(received, partialTotal)
        val invalid = text.substringAfter("\"invalid_total\"")
        val invalidReceived = field(invalid, "received") ?: -1
        val invalidTotal = (field(invalid, "accepted") ?: 0) +
            (field(invalid, "duplicates") ?: 0) + (field(invalid, "rejected") ?: 0)
        assertTrue(invalidReceived != invalidTotal)
    }

}

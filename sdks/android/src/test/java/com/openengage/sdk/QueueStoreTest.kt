package com.openengage.sdk

import android.database.sqlite.SQLiteDatabase
import androidx.room.Room
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34], manifest = Config.NONE)
class QueueStoreTest {
    @Test
    fun unacknowledgedRowsSurviveReopenInOrder() = runBlocking {
        val context = RuntimeEnvironment.getApplication()
        val name = "test-queue.db"
        fun open() = Room.databaseBuilder(context, OpenEngageDatabase::class.java, name)
            .addMigrations(MIGRATION_1_2)
            .build()
        suspend fun withDatabase(block: suspend (OpenEngageDatabase) -> Unit) {
            val db = open()
            try {
                block(db)
            } finally {
                db.close()
            }
        }
        try {
            withDatabase { db ->
                val queue = db.queueDao()
                val ids = listOf("one", "two", "three").map {
                    queue.insert(QueueEntity(
                        messageId = it,
                        envelopeJson = "{\"type\":\"track\",\"messageId\":\"$it\"}",
                        enqueuedAtMs = 1,
                        sourceNamespace = "ns",
                    ))
                }
                queue.deleteBySeq(listOf(ids.first()))
            }
            withDatabase { db ->
                assertEquals(listOf("two", "three"), db.queueDao().allForNamespace("ns").map { it.messageId })
            }
        } finally {
            context.deleteDatabase(name)
        }
    }

    @Test
    fun legacyV1DatabaseMigratesSafelyAndQuarantinesConflicts() = runBlocking {
        val context = RuntimeEnvironment.getApplication()
        val name = "legacy-v1.db"
        context.deleteDatabase(name)
        val file = context.getDatabasePath(name)
        file.parentFile?.mkdirs()
        val raw = SQLiteDatabase.openOrCreateDatabase(file, null)
        raw.execSQL(
            "CREATE TABLE oe_queue (seq INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, messageId TEXT NOT NULL, envelopeJson TEXT NOT NULL, enqueuedAtMs INTEGER NOT NULL)",
        )
        raw.execSQL("INSERT INTO oe_queue (messageId, envelopeJson, enqueuedAtMs) VALUES ('a', '{\"type\":\"track\",\"messageId\":\"a\"}', 1)")
        raw.execSQL("INSERT INTO oe_queue (messageId, envelopeJson, enqueuedAtMs) VALUES ('a', '{\"type\":\"track\",\"messageId\":\"a\"}', 2)")
        raw.execSQL("INSERT INTO oe_queue (messageId, envelopeJson, enqueuedAtMs) VALUES ('a', '{\"type\":\"track\",\"messageId\":\"a\",\"x\":1}', 3)")
        raw.execSQL("INSERT INTO oe_queue (messageId, envelopeJson, enqueuedAtMs) VALUES ('b', '{\"type\":\"identify\",\"messageId\":\"b\"}', 4)")
        raw.version = 1
        raw.close()

        val db = Room.databaseBuilder(context, OpenEngageDatabase::class.java, name)
            .addMigrations(MIGRATION_1_2)
            .build()
        try {
            val rows = db.queueDao().allForNamespace("")
            assertEquals(listOf("a", "b"), rows.map { it.messageId })
            assertEquals("track", rows[0].eventType)
            assertTrue(rows[0].byteLen > 0)
            assertEquals("identify", rows[1].eventType)
            val quarantine = db.queueDao().quarantine()
            assertEquals(1, quarantine.size)
            assertEquals("id_conflict", quarantine.single().reason)
            assertEquals("a", quarantine.single().messageId)
        } finally {
            db.close()
            context.deleteDatabase(name)
        }
    }

    @Test
    fun distinguishesMalformedAndPartiallyRejectedBatches() {
        assertNull(Transport.parseBatchBody("{"))
        assertNull(Transport.parseBatchBody("{}"))
        assertNull(Transport.parseBatchBody(
            """{"received":2,"accepted":1,"duplicates":0,"rejected":0}"""
        ))
        val response = Transport.parseBatchBody(
            """{"received":2,"accepted":1,"duplicates":0,"rejected":1,"errors":[{"index":1,"code":"invalid_payload"}]}"""
        )
        assertEquals(1, response?.accepted)
        assertEquals(1, response?.errors?.single()?.index)
    }

    @Test
    fun strictReceiptValidationMatchesSharedFixtures() {
        val file = listOf(
            java.io.File("../../crates/contracts/fixtures/wire.json"),
            java.io.File("crates/contracts/fixtures/wire.json"),
        ).firstOrNull { it.exists() } ?: error("wire fixture not found")
        val wire = Jsons.parseObject(file.readText())!!
        val v1 = wire["receipts"] as Map<*, *>
        val partialV1 = Jsons.stringify(v1["partial"])
        val invalidV1 = Jsons.stringify(v1["invalid_total"])
        val sentV1 = listOf("p0", "p1", "p2")
        assertTrue(Receipts.validate(partialV1, sentV1) is ReceiptValidation.Valid)
        assertTrue(Receipts.validate(invalidV1, listOf("x", "y")) is ReceiptValidation.Invalid)

        val v2 = wire["receipts_v2"] as Map<*, *>
        val ids = (v2["message_ids"] as List<*>).map { it as String }
        val partial = Receipts.validate(Jsons.stringify(v2["partial"]), ids)
        assertTrue(partial is ReceiptValidation.Valid)
        val valid = (partial as ReceiptValidation.Valid).receipt
        assertEquals(2, valid.version)
        assertEquals(2, valid.accepted)
        assertEquals(1, valid.duplicates)
        assertEquals(1, valid.rejected)
        assertEquals("accepted", valid.results!!.first { it.index == 1 }.status)
        assertEquals("identity_quarantined", valid.results!!.first { it.index == 1 }.code)
        assertTrue(Receipts.validate(Jsons.stringify(v2["invalid_index"]), listOf("m-100", "m-101", "m-102")) is ReceiptValidation.Invalid)
        assertTrue(Receipts.validate(Jsons.stringify(v2["invalid_id"]), listOf("m-100", "m-101", "m-102")) is ReceiptValidation.Invalid)
        assertTrue(Receipts.validate("{\"receipt_version\":2}", ids) is ReceiptValidation.Invalid)
        assertNotNull(Receipts.validate(partialV1, sentV1))
    }

    @Test
    fun rejectsNullIdsNullDuplicateCodesContradictionsAndOverflow() {
        val ids = listOf("m-1")
        val valid = """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":null}],"errors":[]}"""
        assertTrue(Receipts.validate(valid, ids) is ReceiptValidation.Valid)

        val nullId = """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":null,"status":"accepted","code":null}],"errors":[]}"""
        assertTrue(Receipts.validate(nullId, ids) is ReceiptValidation.Invalid)

        val duplicateNullCode = """{"request_id":"r","received":1,"accepted":0,"duplicates":1,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"duplicate","code":null}],"errors":[]}"""
        assertTrue(Receipts.validate(duplicateNullCode, ids) is ReceiptValidation.Invalid)

        val acceptedWithError = """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":null}],"errors":[{"index":0,"messageId":"m-1","code":"schema_violation"}]}"""
        assertTrue(Receipts.validate(acceptedWithError, ids) is ReceiptValidation.Invalid)

        val mismatchedRejectCode = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","code":"invalid_payload"}]}"""
        assertTrue(Receipts.validate(mismatchedRejectCode, ids) is ReceiptValidation.Invalid)

        val rejectedWarning = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"identity_quarantined"}],"errors":[{"index":0,"messageId":"m-1","code":"identity_quarantined"}]}"""
        assertTrue(Receipts.validate(rejectedWarning, ids) is ReceiptValidation.Invalid)

        val contradictoryDuplicateErrors = """{"request_id":"r","received":1,"accepted":0,"duplicates":1,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"duplicate","code":"duplicate_event"}],"errors":[{"index":0,"code":"duplicate_event"},{"index":0,"code":"schema_violation"}]}"""
        assertTrue(Receipts.validate(contradictoryDuplicateErrors, ids) is ReceiptValidation.Invalid)

        val overflowV1 = """{"request_id":"r","received":2,"accepted":2147483647,"duplicates":2147483647,"rejected":2,"errors":[{"index":0,"code":"invalid_payload"},{"index":1,"code":"invalid_payload"}]}"""
        assertTrue(Receipts.validate(overflowV1, listOf("a", "b")) is ReceiptValidation.Invalid)

        val idConflictRejected = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"id_conflict"}],"errors":[{"index":0,"messageId":"m-1","code":"id_conflict"}]}"""
        assertTrue(Receipts.validate(idConflictRejected, ids) is ReceiptValidation.Valid)
    }

    @Test
    fun acceptsMultiFieldRejectionsAndValidatesEveryErrorEntry() {
        val v2 = """{"request_id":"r","received":2,"accepted":1,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"},{"index":1,"messageId":"m-2","status":"accepted","code":null}],"errors":[{"index":0,"messageId":"m-1","field":"properties.order_id","code":"schema_violation","message":"expected string"},{"index":0,"messageId":"m-1","field":"properties.total","code":"schema_violation","message":"expected number"}]}"""
        val v2Valid = Receipts.validate(v2, listOf("m-1", "m-2"))
        assertTrue(v2Valid is ReceiptValidation.Valid)
        val receipt = (v2Valid as ReceiptValidation.Valid).receipt
        assertEquals(1, receipt.rejected)
        assertEquals(2, receipt.errors.size)
        assertEquals(listOf("properties.order_id", "properties.total"), receipt.errors.map { it.field })

        val v1 = """{"request_id":"r","received":2,"accepted":1,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"m-1","field":"properties.order_id","code":"schema_violation","message":"expected string"},{"index":0,"messageId":"m-1","field":"properties.total","code":"schema_violation","message":"expected number"}]}"""
        val v1Valid = Receipts.validate(v1, listOf("m-1", "m-2"))
        assertTrue(v1Valid is ReceiptValidation.Valid)
        val v1Receipt = (v1Valid as ReceiptValidation.Valid).receipt
        assertEquals(1, v1Receipt.rejected)
        assertEquals(2, v1Receipt.errors.size)
        assertEquals(listOf("properties.order_id", "properties.total"), v1Receipt.errors.map { it.field })

        val v2WrongSecondCode = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","field":"a","code":"schema_violation"},{"index":0,"messageId":"m-1","field":"b","code":"invalid_payload"}]}"""
        assertTrue(Receipts.validate(v2WrongSecondCode, listOf("m-1")) is ReceiptValidation.Invalid)

        val v2WrongSecondId = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","field":"a","code":"schema_violation"},{"index":0,"messageId":"m-other","field":"b","code":"schema_violation"}]}"""
        assertTrue(Receipts.validate(v2WrongSecondId, listOf("m-1")) is ReceiptValidation.Invalid)

        val v1WrongSecondCode = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"m-1","field":"a","code":"schema_violation"},{"index":0,"messageId":"m-1","field":"b","code":"invalid_payload"}]}"""
        assertTrue(Receipts.validate(v1WrongSecondCode, listOf("m-1")) is ReceiptValidation.Invalid)

        val v1WrongSecondId = """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"m-1","field":"a","code":"schema_violation"},{"index":0,"messageId":"m-other","field":"b","code":"schema_violation"}]}"""
        assertTrue(Receipts.validate(v1WrongSecondId, listOf("m-1")) is ReceiptValidation.Invalid)
    }

    private fun conformance(name: String): Map<String, Any?> {
        val file = listOf(
            java.io.File("../conformance/$name"),
            java.io.File("sdks/conformance/$name"),
        ).firstOrNull { it.exists() } ?: error("conformance vector $name not found")
        return Jsons.parseObject(file.readText()) ?: error("invalid conformance vector $name")
    }

    private fun num(value: Any?): Long = (value as Number).toLong()

    @Test
    fun conformanceBackoffRetryAfterAndBudgetsMatchVectors() {
        val v = conformance("backoff.json")
        val jitterMax = num((v["jitterMs"] as Map<*, *>)["max"])
        assertEquals(200L, jitterMax)
        for (raw in v["delay"] as List<*>) {
            val c = raw as Map<*, *>
            val attempt = num(c["attempt"]).toInt()
            val min = num(c["minMs"])
            val max = num(c["maxMs"])
            assertEquals(min, num(c["baseMs"]))
            assertEquals(min, Backoff.delayMs(attempt, 0))
            assertEquals(max, Backoff.delayMs(attempt, jitterMax))
            assertEquals(max, Backoff.delayMs(attempt, 9999))
        }
        for (raw in v["jitterCases"] as List<*>) {
            val c = raw as Map<*, *>
            assertEquals(
                num(c["delayMs"]),
                Backoff.delayMs(num(c["attempt"]).toInt(), num(c["jitterMs"])),
            )
        }
        for (raw in v["retryAfter"] as List<*>) {
            val c = raw as Map<*, *>
            val parsed = Backoff.parseRetryAfterSeconds(c["header"] as String?)
            assertEquals(num(c["delaySeconds"]), Backoff.retryAfterSeconds(parsed))
        }
        val budgets = v["budgets"] as Map<*, *>
        val cfg = OpenEngageConfig(writeKey = "k")
        assertEquals(num(budgets["dedupeWindowMs"]), cfg.retryBudgetMs)
        assertEquals(num(budgets["safetyMarginMs"]), cfg.retrySafetyMarginMs)
        assertEquals(num(budgets["ambiguousWindowMs"]), cfg.retryBudgetMs - cfg.retrySafetyMarginMs)
        assertEquals(num(budgets["unattemptedTtlMs"]), cfg.unattemptedTtlMs)

        val defaults = conformance("durability.json")["defaults"] as Map<*, *>
        assertEquals(num(defaults["maxQueueEvents"]).toInt(), cfg.maxQueueEvents)
        assertEquals(num(defaults["maxQueueBytes"]).toInt(), cfg.maxQueueBytes)
        assertEquals(num(defaults["retryBudgetMs"]), cfg.retryBudgetMs)
        assertEquals(num(defaults["retrySafetyMarginMs"]), cfg.retrySafetyMarginMs)
        assertEquals(num(defaults["unattemptedTtlMs"]), cfg.unattemptedTtlMs)
    }

    @Test
    fun conformanceReceiptVectors() {
        val v = conformance("receipts.json")
        val cases = v["cases"] as List<*>
        assertTrue(cases.isNotEmpty())
        for (raw in cases) {
            val c = raw as Map<*, *>
            val name = c["name"] as String
            val submitted = (c["submitted"] as List<*>).map { it as String }
            val verdict = Receipts.validate(Jsons.stringify(c["response"]), submitted)
            if (!(c["valid"] as Boolean)) {
                assertTrue("$name: expected invalid receipt", verdict is ReceiptValidation.Invalid)
                continue
            }
            assertTrue("$name: expected valid receipt", verdict is ReceiptValidation.Valid)
            val r = (verdict as ReceiptValidation.Valid).receipt
            assertEquals(name, num(c["version"]).toInt(), r.version)
            assertEquals(name, num(c["accepted"]).toInt(), r.accepted)
            assertEquals(name, num(c["duplicates"]).toInt(), r.duplicates)
            assertEquals(name, num(c["rejected"]).toInt(), r.rejected)
            val statuses = c["statuses"] as List<*>?
            if (statuses != null) {
                val results = r.results!!
                assertEquals("$name: status count", statuses.size, results.size)
                statuses.forEachIndexed { i, expectedRaw ->
                    val expected = expectedRaw as Map<*, *>
                    val item = results.first { it.index == i }
                    assertEquals("$name status $i", expected["status"], item.status)
                    assertEquals("$name code $i", expected["code"], item.code)
                }
            }
        }
    }
}

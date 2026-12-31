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
}

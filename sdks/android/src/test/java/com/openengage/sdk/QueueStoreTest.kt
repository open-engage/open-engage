package com.openengage.sdk

import androidx.room.Room
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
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
        fun open() = Room.databaseBuilder(context, OpenEngageDatabase::class.java, name).build()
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
                    queue.insert(QueueEntity(messageId = it, envelopeJson = "{}", enqueuedAtMs = 1))
                }
                queue.deleteBySeq(listOf(ids.first()))
            }
            withDatabase { db ->
                assertEquals(listOf("two", "three"), db.queueDao().all().map { it.messageId })
            }
        } finally {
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
}

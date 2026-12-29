package com.openengage.sdk

import android.content.Context
import androidx.room.Dao
import androidx.room.Database
import androidx.room.Entity
import androidx.room.Insert
import androidx.room.PrimaryKey
import androidx.room.Query
import androidx.room.Room
import androidx.room.RoomDatabase

/**
 * Room queue (05 §3.2): behavioural schema
 * `oe_queue(seq PK AUTOINCREMENT, message_id UNIQUE, envelope_json, enqueued_at_ms)`.
 * Drains delete by seq only after acceptance; unacked envelopes keep their
 * messageIds, so process death mid-batch redelivers dedupe-safely.
 * Room open failure is handled by the client (in-memory fallback + onError).
 */
@Entity(tableName = "oe_queue")
data class QueueEntity(
    @PrimaryKey(autoGenerate = true) val seq: Long = 0,
    val messageId: String,
    val envelopeJson: String,
    val enqueuedAtMs: Long,
)

@Dao
interface QueueDao {
    @Insert
    suspend fun insert(entity: QueueEntity): Long

    @Query("SELECT * FROM oe_queue ORDER BY seq ASC")
    suspend fun all(): List<QueueEntity>

    @Query("DELETE FROM oe_queue WHERE seq IN (:seqs)")
    suspend fun deleteBySeq(seqs: List<Long>)

    @Query("DELETE FROM oe_queue")
    suspend fun deleteAll()

    @Query("SELECT COUNT(*) FROM oe_queue")
    suspend fun count(): Int
}

@Database(entities = [QueueEntity::class], version = 1, exportSchema = false)
abstract class OpenEngageDatabase : RoomDatabase() {
    abstract fun queueDao(): QueueDao

    companion object {
        @Volatile
        private var instance: OpenEngageDatabase? = null

        fun get(context: Context): OpenEngageDatabase =
            instance ?: synchronized(this) {
                instance ?: Room.databaseBuilder(
                    context.applicationContext,
                    OpenEngageDatabase::class.java,
                    "openengage-queue.db",
                ).build().also { instance = it }
            }
    }
}

/**
 * App-private identity/consent store (SharedPreferences, MODE_PRIVATE).
 * Every read is corruption-tolerant: unparseable records return null and the
 * client reports one storage_corrupt error; init never crashes the host app.
 */
class IdentityStore(context: Context) {
    private val prefs = context.applicationContext.getSharedPreferences(
        "openengage_identity", Context.MODE_PRIVATE,
    )

    var anonymousId: String?
        get() = prefs.getString(KEY_ANON, null)
        set(value) {
            prefs.edit().apply {
                if (value == null) remove(KEY_ANON) else putString(KEY_ANON, value)
            }.apply()
        }

    var userId: String?
        get() = prefs.getString(KEY_USER, null)
        set(value) {
            prefs.edit().apply {
                if (value == null) remove(KEY_USER) else putString(KEY_USER, value)
            }.apply()
        }

    var traitsJson: String?
        get() = prefs.getString(KEY_TRAITS, null)
        set(value) {
            prefs.edit().apply {
                if (value == null) remove(KEY_TRAITS) else putString(KEY_TRAITS, value)
            }.apply()
        }

    /** JSON array of {channel,purpose,status}; null when never set or corrupt. */
    fun loadConsentGrants(): List<ConsentGrant>? {
        val raw = prefs.getString(KEY_CONSENT, null) ?: return null
        val parsed = Jsons.parseObject("{\"grants\":$raw}") ?: return null
        val list = parsed["grants"] as? List<*> ?: return null
        val grants = list.mapNotNull { item ->
            val m = item as? Map<*, *> ?: return@mapNotNull null
            val channel = m["channel"] as? String ?: return@mapNotNull null
            val purpose = m["purpose"] as? String ?: return@mapNotNull null
            val status = m["status"] as? String ?: return@mapNotNull null
            ConsentGrant(channel, purpose, status)
        }
        return if (grants.size == list.size) grants else null
    }

    fun hasConsentRaw(): Boolean = prefs.contains(KEY_CONSENT)

    fun saveConsentGrants(grants: List<ConsentGrant>) {
        val value = grants.map { mapOf("channel" to it.channel, "purpose" to it.purpose, "status" to it.status) }
        prefs.edit().putString(KEY_CONSENT, Jsons.stringify(value)).apply()
    }

    private companion object {
        const val KEY_ANON = "anonymous_id"
        const val KEY_USER = "user_id"
        const val KEY_TRAITS = "traits_json"
        const val KEY_CONSENT = "consent_grants_json"
    }
}

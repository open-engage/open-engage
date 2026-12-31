package com.openengage.sdk

import android.content.Context
import androidx.room.ColumnInfo
import androidx.room.Dao
import androidx.room.Database
import androidx.room.Entity
import androidx.room.Index
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.PrimaryKey
import androidx.room.Query
import androidx.room.Room
import androidx.room.RoomDatabase
import androidx.room.Update
import androidx.room.migration.Migration
import androidx.sqlite.db.SupportSQLiteDatabase

/**
 * Room v2 queue (A05): one immutable row per `(sourceNamespace, messageId)`,
 * durable attempt/retry/lease metadata, identity era, consent purpose and
 * barrier sequence. No memory fallback exists: storage failures are surfaced
 * as `storage_failed` (or `storage_corrupt`) instead of pretending to queue.
 */
@Entity(
    tableName = "oe_queue",
    indices = [
        Index(value = ["sourceNamespace", "messageId"], unique = true),
        Index(value = ["state", "sourceNamespace", "seq"]),
        Index(value = ["firstAttemptAtMs"]),
        Index(value = ["enqueuedAtMs"]),
    ],
)
data class QueueEntity(
    @PrimaryKey(autoGenerate = true) val seq: Long = 0,
    val messageId: String,
    val envelopeJson: String,
    val enqueuedAtMs: Long,
    @ColumnInfo(defaultValue = "") val sourceNamespace: String = "",
    @ColumnInfo(defaultValue = "") val eventType: String = "",
    @ColumnInfo(defaultValue = "0") val byteLen: Int = 0,
    @ColumnInfo(defaultValue = "0") val identityEra: Long = 0,
    @ColumnInfo(defaultValue = "0") val consentVersion: Long = 0,
    @ColumnInfo(defaultValue = "analytics") val purpose: String = "analytics",
    @ColumnInfo(defaultValue = "") val channel: String = "",
    @ColumnInfo(defaultValue = "0") val barrierSeq: Long = 0,
    val firstAttemptAtMs: Long? = null,
    @ColumnInfo(defaultValue = "0") val attemptCount: Int = 0,
    @ColumnInfo(defaultValue = "0") val nextRetryAtMs: Long = 0,
    @ColumnInfo(defaultValue = "") val leaseOwner: String = "",
    @ColumnInfo(defaultValue = "0") val leaseToken: Long = 0,
    @ColumnInfo(defaultValue = "0") val leaseExpiresAtMs: Long = 0,
    @ColumnInfo(defaultValue = "ready") val state: String = "ready",
)

@Entity(tableName = "oe_meta")
data class MetaEntity(
    @PrimaryKey val key: String,
    val value: String,
)

@Entity(tableName = "oe_identity")
data class IdentityEntity(
    @PrimaryKey val id: Int = 1,
    val anonymousId: String,
    val userId: String? = null,
    val traitsJson: String? = null,
    val identityEra: Long = 0,
)

@Entity(
    tableName = "oe_consent_grant",
    primaryKeys = ["channel", "purpose"],
)
data class ConsentGrantEntity(
    val channel: String,
    val purpose: String,
    val status: String,
)

@Entity(
    tableName = "oe_consent_sync",
    indices = [Index(value = ["version"], unique = true)],
)
data class ConsentSyncEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val version: Long,
    val state: String,
    val payloadJson: String,
    val createdAtMs: Long,
)

@Entity(
    tableName = "oe_quarantine",
    indices = [Index(value = ["sourceNamespace", "messageId"])],
)
data class QuarantineEntity(
    @PrimaryKey(autoGenerate = true) val id: Long = 0,
    val sourceNamespace: String,
    val messageId: String,
    val envelopeJson: String,
    val reason: String,
    val createdAtMs: Long,
)

@Entity(tableName = "oe_counters")
data class CounterEntity(
    @PrimaryKey val key: String,
    val value: Long,
)

@Dao
interface QueueDao {
    @Insert(onConflict = OnConflictStrategy.ABORT)
    suspend fun insert(entity: QueueEntity): Long

    @Update
    suspend fun update(entity: QueueEntity)

    @Query("SELECT * FROM oe_queue ORDER BY seq ASC")
    suspend fun all(): List<QueueEntity>

    @Query("SELECT * FROM oe_queue WHERE sourceNamespace = :ns ORDER BY seq ASC")
    suspend fun allForNamespace(ns: String): List<QueueEntity>

    @Query("SELECT * FROM oe_queue WHERE sourceNamespace = :ns AND state = 'ready' AND nextRetryAtMs <= :now AND seq <= :maxSeq ORDER BY seq ASC LIMIT :limit")
    suspend fun readyUpTo(ns: String, now: Long, maxSeq: Long, limit: Int): List<QueueEntity>

    @Query("SELECT * FROM oe_queue WHERE sourceNamespace = :ns AND messageId = :messageId LIMIT 1")
    suspend fun findByMessageId(ns: String, messageId: String): QueueEntity?

    @Query("SELECT * FROM oe_queue WHERE sourceNamespace = :ns AND seq = :seq LIMIT 1")
    suspend fun findBySeq(ns: String, seq: Long): QueueEntity?

    @Query("SELECT MAX(seq) FROM oe_queue")
    suspend fun maxSeq(): Long?

    @Query("SELECT COUNT(*) FROM oe_queue WHERE sourceNamespace = :ns")
    suspend fun countForNamespace(ns: String): Int

    @Query("SELECT COALESCE(SUM(byteLen), 0) FROM oe_queue WHERE sourceNamespace = :ns")
    suspend fun bytesForNamespace(ns: String): Long

    @Query("SELECT * FROM oe_queue WHERE sourceNamespace = :ns ORDER BY seq ASC LIMIT :limit")
    suspend fun oldestForNamespace(ns: String, limit: Int): List<QueueEntity>

    @Query("SELECT MAX(seq) FROM oe_queue WHERE eventType = 'identify' AND state != 'blocked_consent' AND sourceNamespace = :ns AND identityEra = :era")
    suspend fun latestIdentifySeq(ns: String, era: Long): Long?

    @Query("SELECT COUNT(*) FROM oe_queue WHERE sourceNamespace = :ns AND barrierSeq = :seq")
    suspend fun countDependents(ns: String, seq: Long): Int

    @Query("DELETE FROM oe_queue WHERE seq IN (:seqs)")
    suspend fun deleteBySeq(seqs: List<Long>)

    @Query("DELETE FROM oe_queue WHERE seq = :seq AND leaseToken = :leaseToken AND state = 'in_flight'")
    suspend fun deleteLeased(seq: Long, leaseToken: Long): Int

    @Query("UPDATE oe_queue SET state = 'ready', leaseOwner = '', leaseExpiresAtMs = 0 WHERE leaseToken = :leaseToken AND state = 'in_flight'")
    suspend fun releaseLease(leaseToken: Long)

    @Query("UPDATE oe_queue SET state = :state, leaseOwner = '', leaseExpiresAtMs = 0 WHERE leaseToken = :leaseToken")
    suspend fun setLeaseState(leaseToken: Long, state: String)

    @Query("UPDATE oe_queue SET state = 'ready', leaseOwner = '', leaseExpiresAtMs = 0 WHERE state = 'in_flight' AND leaseExpiresAtMs <= :now")
    suspend fun reclaimExpiredLeases(now: Long)

    @Query("UPDATE oe_queue SET state = 'blocked_consent' WHERE state = 'ready' AND purpose = :purpose AND (channel = :channel OR channel = '' OR channel = '*')")
    suspend fun blockReadyByPurpose(purpose: String, channel: String)

    @Query("UPDATE oe_queue SET state = 'blocked_consent' WHERE state = 'ready'")
    suspend fun blockAllReady()

    @Query("DELETE FROM oe_queue")
    suspend fun deleteAll()

    @Query("SELECT COUNT(*) FROM oe_queue")
    suspend fun count(): Int

    @Query("SELECT * FROM oe_queue ORDER BY seq ASC LIMIT :limit")
    suspend fun page(limit: Int): List<QueueEntity>

    @Query("SELECT * FROM oe_meta WHERE key = :key LIMIT 1")
    suspend fun getMeta(key: String): MetaEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun putMeta(meta: MetaEntity)

    @Query("SELECT * FROM oe_identity WHERE id = 1 LIMIT 1")
    suspend fun getIdentity(): IdentityEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun putIdentity(identity: IdentityEntity)

    @Query("SELECT * FROM oe_consent_grant")
    suspend fun consentGrants(): List<ConsentGrantEntity>

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun putConsentGrant(grant: ConsentGrantEntity)

    @Query("DELETE FROM oe_consent_grant WHERE status = 'granted'")
    suspend fun deleteGrantedConsents()

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun putConsentSync(sync: ConsentSyncEntity)

    @Query("SELECT * FROM oe_consent_sync ORDER BY version ASC")
    suspend fun consentSyncs(): List<ConsentSyncEntity>

    @Query("DELETE FROM oe_consent_sync")
    suspend fun deleteConsentSyncs()

    @Query("DELETE FROM oe_consent_grant")
    suspend fun deleteConsentGrants()

    @Insert
    suspend fun insertQuarantine(entity: QuarantineEntity)

    @Query("SELECT * FROM oe_quarantine ORDER BY id ASC")
    suspend fun quarantine(): List<QuarantineEntity>

    @Query("DELETE FROM oe_quarantine")
    suspend fun deleteQuarantine()

    @Query("SELECT * FROM oe_counters WHERE key = :key LIMIT 1")
    suspend fun getCounter(key: String): CounterEntity?

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun putCounter(counter: CounterEntity)
}

@Database(
    entities = [
        QueueEntity::class,
        MetaEntity::class,
        IdentityEntity::class,
        ConsentGrantEntity::class,
        ConsentSyncEntity::class,
        QuarantineEntity::class,
        CounterEntity::class,
    ],
    version = 2,
    exportSchema = false,
)
abstract class OpenEngageDatabase : RoomDatabase() {
    abstract fun queueDao(): QueueDao

    companion object {
        const val DB_NAME = "openengage-queue.db"

        @Volatile
        private var instance: OpenEngageDatabase? = null

        fun get(context: Context, name: String = DB_NAME): OpenEngageDatabase {
            if (name != DB_NAME) {
                return Room.databaseBuilder(context.applicationContext, OpenEngageDatabase::class.java, name)
                    .addMigrations(MIGRATION_1_2)
                    .build()
            }
            return instance ?: synchronized(this) {
                instance ?: Room.databaseBuilder(
                    context.applicationContext,
                    OpenEngageDatabase::class.java,
                    DB_NAME,
                ).addMigrations(MIGRATION_1_2).build().also { instance = it }
            }
        }

        fun resetInstanceForTests() {
            synchronized(this) {
                instance?.close()
                instance = null
            }
        }
    }
}

/** Safe v1→v2 migration: never destructive, dedupes identical rows, quarantines conflicts. */
val MIGRATION_1_2 = object : Migration(1, 2) {
    override fun migrate(db: SupportSQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_meta (key TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(key))
            """.trimIndent(),
        )
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_identity (
                id INTEGER NOT NULL,
                anonymousId TEXT NOT NULL,
                userId TEXT,
                traitsJson TEXT,
                identityEra INTEGER NOT NULL,
                PRIMARY KEY(id)
            )
            """.trimIndent(),
        )
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_consent_grant (
                channel TEXT NOT NULL,
                purpose TEXT NOT NULL,
                status TEXT NOT NULL,
                PRIMARY KEY(channel, purpose)
            )
            """.trimIndent(),
        )
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_consent_sync (
                id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                version INTEGER NOT NULL,
                state TEXT NOT NULL,
                payloadJson TEXT NOT NULL,
                createdAtMs INTEGER NOT NULL
            )
            """.trimIndent(),
        )
        db.execSQL("CREATE UNIQUE INDEX IF NOT EXISTS index_oe_consent_sync_version ON oe_consent_sync(version)")
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_quarantine (
                id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL,
                sourceNamespace TEXT NOT NULL,
                messageId TEXT NOT NULL,
                envelopeJson TEXT NOT NULL,
                reason TEXT NOT NULL,
                createdAtMs INTEGER NOT NULL
            )
            """.trimIndent(),
        )
        db.execSQL("CREATE INDEX IF NOT EXISTS index_oe_quarantine_sourceNamespace_messageId ON oe_quarantine(sourceNamespace, messageId)")
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS oe_counters (
                key TEXT NOT NULL,
                value INTEGER NOT NULL,
                PRIMARY KEY(key)
            )
            """.trimIndent(),
        )

        // Add v2 columns to existing queue rows.
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN sourceNamespace TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN eventType TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN byteLen INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN identityEra INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN consentVersion INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN purpose TEXT NOT NULL DEFAULT 'analytics'")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN channel TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN barrierSeq INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN firstAttemptAtMs INTEGER")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN attemptCount INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN nextRetryAtMs INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN leaseOwner TEXT NOT NULL DEFAULT ''")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN leaseToken INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN leaseExpiresAtMs INTEGER NOT NULL DEFAULT 0")
        db.execSQL("ALTER TABLE oe_queue ADD COLUMN state TEXT NOT NULL DEFAULT 'ready'")

        // Deduplicate legacy rows: identical content keeps the lowest seq; conflicting
        // same-ID rows with different content go to quarantine rather than being lost.
        val legacyRows = ArrayList<Triple<Long, String, String>>()
        db.query("SELECT seq, messageId, envelopeJson FROM oe_queue ORDER BY seq ASC").use { cursor ->
            while (cursor.moveToNext()) {
                legacyRows.add(Triple(cursor.getLong(0), cursor.getString(1), cursor.getString(2)))
            }
        }
        val seen = HashMap<String, String>()
        val duplicateSeqs = ArrayList<Long>()
        for ((seq, messageId, json) in legacyRows) {
            val prev = seen[messageId]
            when {
                prev == null -> seen[messageId] = json
                prev == json -> duplicateSeqs.add(seq)
                else -> {
                    duplicateSeqs.add(seq)
                    db.execSQL(
                        "INSERT INTO oe_quarantine (sourceNamespace, messageId, envelopeJson, reason, createdAtMs) VALUES ('', ?, ?, 'id_conflict', 0)",
                        arrayOf<Any?>(messageId, json),
                    )
                }
            }
            val type = Jsons.parseObject(json)?.get("type") as? String ?: ""
            db.execSQL(
                "UPDATE oe_queue SET eventType = ?, byteLen = ? WHERE seq = ?",
                arrayOf<Any?>(type, Jsons.utf8Bytes(json), seq),
            )
        }
        if (duplicateSeqs.isNotEmpty()) {
            for (seq in duplicateSeqs) db.execSQL("DELETE FROM oe_queue WHERE seq = ?", arrayOf<Any?>(seq))
        }
        db.execSQL("CREATE UNIQUE INDEX IF NOT EXISTS index_oe_queue_sourceNamespace_messageId ON oe_queue(sourceNamespace, messageId)")
        db.execSQL("CREATE INDEX IF NOT EXISTS index_oe_queue_state_sourceNamespace_seq ON oe_queue(state, sourceNamespace, seq)")
        db.execSQL("CREATE INDEX IF NOT EXISTS index_oe_queue_firstAttemptAtMs ON oe_queue(firstAttemptAtMs)")
        db.execSQL("CREATE INDEX IF NOT EXISTS index_oe_queue_enqueuedAtMs ON oe_queue(enqueuedAtMs)")
    }
}

/** Read-only legacy SharedPreferences identity/consent state used for one-time migration. */
class LegacyIdentityStore(context: Context) {
    private val prefs = context.applicationContext.getSharedPreferences("openengage_identity", Context.MODE_PRIVATE)

    fun rawAnonymousId(): String? = prefs.getString(KEY_ANON, null)
    fun rawUserId(): String? = prefs.getString(KEY_USER, null)
    fun rawTraitsJson(): String? = prefs.getString(KEY_TRAITS, null)
    fun rawConsentJson(): String? = prefs.getString(KEY_CONSENT, null)
    fun hasAny(): Boolean = prefs.all.isNotEmpty()

    /** Returns parsed grants, or null when never set or corrupt. */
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

    /** Clear legacy keys only after Room transaction committed. */
    fun clearAfterMigration() {
        prefs.edit().clear().commit()
    }

    private companion object {
        const val KEY_ANON = "anonymous_id"
        const val KEY_USER = "user_id"
        const val KEY_TRAITS = "traits_json"
        const val KEY_CONSENT = "consent_grants_json"
    }
}

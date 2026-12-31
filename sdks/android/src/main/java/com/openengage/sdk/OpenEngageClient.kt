package com.openengage.sdk

import android.app.Application
import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.os.Handler
import android.os.Looper
import androidx.room.withTransaction
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.IOException
import java.security.MessageDigest
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.atomic.AtomicLong

/**
 * Android SDK client (A01/A03/A05, 05 §2/§3.2). Room v2 is the single durable
 * source of truth: queue, identity, local consent, sync notes, quarantine,
 * counters and retry/pause metadata. There is no in-memory queue fallback —
 * storage failures are reported as `storage_failed` and calls are not queued.
 * `onError`/`onQueueDrop` fire on the main thread; background triggers only
 * report safe code/count diagnostics.
 */
class OpenEngageClient internal constructor(
    context: Context,
    private val config: OpenEngageConfig,
    private val transport: HttpTransport = Transport,
    private val clock: () -> Long = { System.currentTimeMillis() },
    private val databaseProvider: (Context) -> OpenEngageDatabase = { OpenEngageDatabase.get(it) },
) {
    private val appContext: Context = context.applicationContext
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val mutex = Mutex()
    private val flushMutex = Mutex()
    private val mainHandler = Handler(Looper.getMainLooper())
    private val legacyStore = LegacyIdentityStore(appContext)

    private val ns: String = normalizeNamespace(config.sourceNamespace ?: config.apiHost)
    private val keyFingerprint: String = sha256(config.writeKey)

    private val db: OpenEngageDatabase? = try {
        databaseProvider(appContext)
    } catch (t: Throwable) {
        reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", t.javaClass.simpleName), null, foreground = true)
        null
    }
    private val dao: QueueDao? get() = db?.queueDao()
    private var storageReady: Boolean = db != null

    private val dropped = AtomicLong(0)
    val droppedCount: Long get() = dropped.get()

    // Cached durable state, loaded at init and refreshed under mutex.
    private var userId: String? = null
    private var traits: Map<String, Any?> = emptyMap()
    private var anonymousId: String = ""
    private var identityEra: Long = 0
    private var consentConfigured: Boolean = false
    private var consentVersion: Long = 0
    private var grants: List<ConsentGrant> = emptyList()
    @Volatile private var consentUnreadable: Boolean = false

    @Volatile private var pauseUntilMs: Long = 0
    @Volatile private var nextRetryAtMs: Long = 0
    private var attempt: Int = 0
    @Volatile private var batchLimit: Int = MAX_BATCH_EVENTS
    @Volatile private var authPausedFingerprint: String = ""
    @Volatile private var shuttingDown: Boolean = false
    @Volatile private var sourceMismatch: Boolean = false

    init {
        try {
            runBlocking { withContext(Dispatchers.IO) { initialize() } }
        } catch (t: Throwable) {
            storageReady = false
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", t.javaClass.simpleName), null, foreground = true)
        }
        scope.launch {
            try {
                sweep(background = true)
            } catch (t: Throwable) {
                // sweep failure is surfaced by the next storage operation
            }
            while (isActive) {
                delay(config.flushIntervalMs.coerceIn(1_000, 600_000))
                try {
                    flushForBackground()
                } catch (t: Throwable) {
                    // background timer never crashes the host
                }
            }
        }
        registerConnectivityCallback()
    }

    // ------------------------------------------------------------------ API

    suspend fun identify(
        userId: String,
        traits: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (userId.isEmpty() || userId.length > 256) return@withLock rejectInvalid(null)
        val purpose = purposeOf(options)
        val channel = options?.channel ?: ""
        if (!consentAllows(purpose, channel)) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("identify", options)
        env["userId"] = userId
        env["traits"] = traits
        enqueueLocked(
            env = env,
            type = "identify",
            purpose = purpose,
            channel = channel,
            persistIdentity = { userId to traits },
        )
    }

    suspend fun track(
        event: String,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (event.isEmpty()) return@withLock rejectInvalid(null)
        val purpose = purposeOf(options)
        val channel = options?.channel ?: ""
        if (!consentAllows(purpose, channel)) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("track", options)
        env["event"] = event
        env["properties"] = properties
        enqueueLocked(env, "track", purpose, channel)
    }

    suspend fun page(
        name: String? = null,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        val purpose = purposeOf(options)
        val channel = options?.channel ?: ""
        if (!consentAllows(purpose, channel)) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("page", options)
        if (!name.isNullOrEmpty()) env["name"] = name
        env["properties"] = properties
        enqueueLocked(env, "page", purpose, channel)
    }

    suspend fun screen(
        name: String? = null,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        val purpose = purposeOf(options)
        val channel = options?.channel ?: ""
        if (!consentAllows(purpose, channel)) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("screen", options)
        if (!name.isNullOrEmpty()) env["name"] = name
        env["properties"] = properties
        enqueueLocked(env, "screen", purpose, channel)
    }

    suspend fun group(
        groupId: String,
        traits: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (groupId.isEmpty()) return@withLock rejectInvalid(null)
        val purpose = purposeOf(options)
        val channel = options?.channel ?: ""
        if (!consentAllows(purpose, channel)) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("group", options)
        env["groupId"] = groupId
        env["traits"] = traits
        enqueueLocked(env, "group", purpose, channel)
    }

    suspend fun alias(
        previousId: String,
        newId: String,
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (previousId.isEmpty() || newId.isEmpty()) return@withLock rejectInvalid(null)
        val env = baseEnvelope("alias", options)
        env.remove("anonymousId")
        env.remove("userId")
        env["userId"] = newId
        env["previousId"] = previousId
        enqueueLocked(env, "alias", "analytics", options?.channel ?: "")
    }

    /**
     * Persist local consent only. Server-side consent sync requires the admin
     * scope and is never called by the client SDK: it is reported as
     * `requires_backend`, distinct from the local authoritative state.
     */
    suspend fun consent(input: ConsentInput): ConsentResult {
        if (sourceMismatch) {
            reportSourceMismatch(foreground = true)
            return ConsentResult(false, "source_mismatch", local = false, serverSync = "requires_backend")
        }
        if (input.grants.isEmpty()) {
            return ConsentResult(queued = true, local = true, serverSync = "requires_backend")
        }
        val result = mutex.withLock {
            if (dao == null) {
                consentUnreadable = true
                return@withLock ConsentResult(false, "storage_failed", local = false, serverSync = "requires_backend")
            }
            try {
                withContext(Dispatchers.IO) {
                    db!!.withTransaction {
                        val d = db!!.queueDao()
                        val now = clock()
                        val version = ((d.getMeta("consent_version")?.value?.toLongOrNull() ?: consentVersion) + 1)
                        for (g in input.grants) {
                            d.putConsentGrant(ConsentGrantEntity(g.channel, g.purpose, g.status))
                            if (g.status != "granted") {
                                if (g.purpose == "*" || g.channel == "*") d.blockAllReady()
                                else d.blockReadyByPurpose(g.purpose, g.channel)
                            }
                        }
                        d.putMeta(MetaEntity("consent_configured", "1"))
                        d.putMeta(MetaEntity("consent_version", version.toString()))
                        val payload = Jsons.stringify(input.grants.map {
                            mapOf("channel" to it.channel, "purpose" to it.purpose, "status" to it.status)
                        })
                        d.putConsentSync(ConsentSyncEntity(version = version, state = "requires_backend", payloadJson = payload, createdAtMs = now))
                    }
                }
                val loaded = withContext(Dispatchers.IO) {
                    val d = db!!.queueDao()
                    val list = d.consentGrants().map { ConsentGrant(it.channel, it.purpose, it.status) }
                    val v = d.getMeta("consent_version")?.value?.toLongOrNull() ?: consentVersion
                    list to v
                }
                grants = loaded.first
                consentVersion = loaded.second
                consentConfigured = true
                consentUnreadable = false
                ConsentResult(queued = true, local = true, serverSync = "requires_backend")
            } catch (t: Throwable) {
                consentUnreadable = true
                ConsentResult(false, "storage_failed", local = false, serverSync = "requires_backend")
            }
        }
        if (result.queued) {
            reportError(
                Problem.synthetic(0, "requires_backend", "Server consent sync requires backend", "server consent sync is a customer-backend operation"),
                null,
                foreground = true,
            )
        } else {
            reportError(Problem.synthetic(0, result.reason ?: "storage_failed", "Consent not persisted", "local consent write failed"), null, foreground = true)
        }
        return result
    }

    private suspend fun apiCall(method: String, path: String, body: Map<String, Any?>? = null): JSONObject {
        return try {
            val resp = withContext(Dispatchers.IO) {
                transport.execute(
                    HttpRequest(
                        method = method,
                        apiHost = config.apiHost,
                        path = path,
                        bodyJson = body?.let { Jsons.stringify(it) },
                        headers = mapOf(
                            "Content-Type" to "application/json",
                            "Authorization" to "Bearer ${config.writeKey}",
                        ),
                    ),
                )
            }
            if (resp.status !in 200..299) {
                reportError(Transport.parseProblem(resp.bodyText, resp.status), null, foreground = true)
                JSONObject()
            } else {
                try { JSONObject(resp.bodyText) } catch (t: Throwable) { JSONObject() }
            }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "network_error", "Network error", "request failed"), null, foreground = true)
            JSONObject()
        }
    }

    suspend fun registerDevice(token: String, platform: String = "android", provider: String? = null, locale: String? = null, userIdOverride: String? = null): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        val body = mutableMapOf<String, Any?>(
            "user_id" to uid, "token" to token, "platform" to platform,
            "provider" to provider, "locale" to locale,
        )
        return apiCall("POST", "/v1/devices", body)
    }

    suspend fun unregisterDevice(token: String, userIdOverride: String? = null): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        return apiCall("POST", "/v1/devices/unregister", mapOf("user_id" to uid, "token" to token))
    }

    suspend fun deleteDevice(deviceId: String, userIdOverride: String? = null): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        val body: Map<String, Any?> = if (uid != null) mapOf("user_id" to uid) else emptyMap()
        return apiCall("DELETE", "/v1/devices/$deviceId", body)
    }

    suspend fun listInAppMessages(userIdOverride: String? = null, limit: Int? = null): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        val q = mutableListOf("user_id=" + java.net.URLEncoder.encode(uid ?: "", "UTF-8"))
        if (limit != null) q.add("limit=$limit")
        return apiCall("GET", "/v1/in-app/messages?" + q.joinToString("&"))
    }

    suspend fun markInAppRead(messageId: String, userIdOverride: String? = null, status: String = "read"): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        return apiCall("POST", "/v1/in-app/messages/$messageId/read", mapOf("user_id" to uid, "status" to status))
    }

    suspend fun trackEngagement(
        eventType: String,
        userIdOverride: String? = null,
        messageId: String? = null,
        channel: String = "email",
        occurredAt: String? = null,
        dedupeKey: String? = null,
        metadata: Map<String, Any?> = emptyMap(),
    ): JSONObject {
        val uid = userIdOverride ?: mutex.withLock { userId }
        val body = mutableMapOf<String, Any?>(
            "event_type" to eventType, "user_id" to uid, "channel" to channel,
            "message_id" to messageId, "occurred_at" to occurredAt,
            "dedupe_key" to dedupeKey, "metadata" to metadata,
        )
        return apiCall("POST", "/v1/engagement", body)
    }

    suspend fun engagementSummary(days: Int? = null): JSONObject =
        apiCall("GET", if (days != null) "/v1/engagement/summary?days=$days" else "/v1/engagement/summary")

    /** Logout/reset: best-effort flush, rotate identity era/anonymousId, drop stored user. */
    suspend fun reset() {
        if (sourceMismatch) {
            reportSourceMismatch(foreground = true)
            return
        }
        try {
            flush()
        } catch (t: Throwable) {
            // best-effort flush only
        }
        mutex.withLock {
            if (sourceMismatch) return@withLock
            if (dao == null) return@withLock
            try {
                withContext(Dispatchers.IO) {
                    db!!.withTransaction {
                        val d = db!!.queueDao()
                        val id = currentIdentity(d)
                        val newAnon = Uuids.anonymousId()
                        d.putIdentity(IdentityEntity(1, newAnon, null, null, id.identityEra + 1))
                        if (consentConfigured || (d.getMeta("consent_configured")?.value == "1")) {
                            d.deleteGrantedConsents()
                            val remaining = d.consentGrants()
                            if (remaining.isEmpty()) {
                                d.putConsentGrant(ConsentGrantEntity("*", "*", "revoked"))
                            }
                            val version = ((d.getMeta("consent_version")?.value?.toLongOrNull() ?: consentVersion) + 1)
                            d.putMeta(MetaEntity("consent_version", version.toString()))
                            d.putConsentSync(ConsentSyncEntity(version = version, state = "requires_backend", payloadJson = "[]", createdAtMs = clock()))
                            d.putMeta(MetaEntity("consent_configured", "1"))
                        }
                    }
                }
                withContext(Dispatchers.IO) { reloadCache() }
            } catch (t: Throwable) {
                reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "reset failed"), null, foreground = true)
            }
        }
    }

    /**
     * Local erasure: clear identity, queue, quarantine, consent, sync records
     * and counters. Server-side erasure requires an authenticated backend.
     */
    suspend fun forgetLocal(): ForgetLocalResult = mutex.withLock {
        if (dao == null) return@withLock ForgetLocalResult(false, "storage_failed")
        try {
            withContext(Dispatchers.IO) {
                db!!.withTransaction {
                    val d = db!!.queueDao()
                    d.deleteAll()
                    d.deleteQuarantine()
                    d.deleteConsentGrants()
                    d.deleteConsentSyncs()
                    val id = currentIdentity(d)
                    d.putIdentity(IdentityEntity(1, Uuids.anonymousId(), null, null, id.identityEra + 1))
                    d.putMeta(MetaEntity("attempt", "0"))
                    d.putMeta(MetaEntity("next_retry_at_ms", "0"))
                    d.putMeta(MetaEntity("pause_until_ms", "0"))
                    d.putMeta(MetaEntity("auth_pause_fingerprint", ""))
                    d.putMeta(MetaEntity("batch_limit", MAX_BATCH_EVENTS.toString()))
                    d.putMeta(MetaEntity("consent_configured", "0"))
                    d.putMeta(MetaEntity("bound_source", ns))
                    d.putCounter(CounterEntity("dropped_count", 0))
                }
            }
            legacyStore.clearAfterMigration()
            sourceMismatch = false
            consentUnreadable = false
            withContext(Dispatchers.IO) { reloadCache() }
            pauseUntilMs = 0
            nextRetryAtMs = 0
            attempt = 0
            batchLimit = MAX_BATCH_EVENTS
            authPausedFingerprint = ""
            dropped.set(0)
            ForgetLocalResult(cleared = true)
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "forgetLocal failed"), null, foreground = true)
            ForgetLocalResult(false, "storage_failed")
        }
    }

    /**
     * Stop accepting new events and best-effort flush within [deadlineMs].
     * Anything not acknowledged remains durable in Room for the next start.
     */
    suspend fun shutdown(deadlineMs: Long = 5_000) {
        shuttingDown = true
        if (deadlineMs > 0) {
            try {
                kotlinx.coroutines.withTimeoutOrNull(deadlineMs) { flush() }
            } catch (t: Throwable) {
                // pending rows stay durable
            }
        }
    }

    suspend fun flush(): FlushResult = flushMutex.withLock { drainLoop(background = false) }

    /** Alias of [flush]. */
    suspend fun flushNow(): FlushResult = flush()

    /** Background-trigger flush: diagnostics only (code/count), no raw envelopes. */
    internal suspend fun flushForBackground(): FlushResult = flushMutex.withLock { drainLoop(background = true) }

    internal suspend fun queuedCount(): Int = try {
        withContext(Dispatchers.IO) { dao?.countForNamespace(ns) ?: 0 }
    } catch (t: Throwable) {
        0
    }

    /** Host hook: call on app-background to attempt a drain + enqueue WorkManager flush. */
    fun notifyBackground() {
        FlushScheduler.enqueue(appContext)
        scope.launch { try { flushForBackground() } catch (t: Throwable) {} }
    }

    /** Host hook: register ActivityLifecycleCallbacks counting foreground activities. */
    fun installBackgroundFlush(application: Application) {
        var started = 0
        application.registerActivityLifecycleCallbacks(object : Application.ActivityLifecycleCallbacks {
            override fun onActivityStarted(activity: android.app.Activity) { started++ }
            override fun onActivityResumed(activity: android.app.Activity) {
                scope.launch { try { flush() } catch (t: Throwable) {} }
            }
            override fun onActivityPaused(activity: android.app.Activity) {}
            override fun onActivityStopped(activity: android.app.Activity) {
                started--
                if (started <= 0) notifyBackground()
            }
            override fun onActivityCreated(activity: android.app.Activity, savedInstanceState: android.os.Bundle?) {}
            override fun onActivityDestroyed(activity: android.app.Activity) {}
            override fun onActivitySaveInstanceState(activity: android.app.Activity, outState: android.os.Bundle) {}
        })
    }

    // ------------------------------------------------------------- initialize

    private suspend fun initialize() {
        val database = db ?: run {
            storageReady = false
            return
        }
        val d = database.queueDao()
        var corruptFlags = emptyList<String>()
        var migratedLegacy = false
        var mismatch = false
        database.withTransaction {
            val bound = d.getMeta("bound_source")?.value?.takeIf { it.isNotEmpty() }
            if (bound != null && bound != ns) {
                mismatch = true
                return@withTransaction
            }
            if (bound == null) d.putMeta(MetaEntity("bound_source", ns))
            val meta = d.getMeta("legacy_prefs_migrated")
            if (meta == null) {
                var flags = emptyList<String>()
                val legacyHasAny = legacyStore.hasAny()
                val existingIdentity = d.getIdentity()
                val legacyAnon = legacyStore.rawAnonymousId()?.takeIf { it.isNotEmpty() }
                val legacyUser = legacyStore.rawUserId()
                val legacyTraits = legacyStore.rawTraitsJson()
                val identity = if (existingIdentity != null) {
                    existingIdentity
                } else {
                    val traitsJson = if (legacyTraits != null) {
                        if (Jsons.parseObject(legacyTraits) == null) {
                            flags = flags + "identity traits discarded"
                            null
                        } else legacyTraits
                    } else null
                    IdentityEntity(
                        id = 1,
                        anonymousId = legacyAnon ?: Uuids.anonymousId(),
                        userId = legacyUser,
                        traitsJson = traitsJson,
                        identityEra = 0,
                    )
                }
                d.putIdentity(identity)
                if (legacyStore.hasConsentRaw()) {
                    val legacyGrants = legacyStore.loadConsentGrants()
                    if (legacyGrants == null) {
                        flags = flags + "consent state discarded"
                        // Fail closed: corrupt local consent never opens event capture.
                        d.putConsentGrant(ConsentGrantEntity("*", "*", "revoked"))
                        d.putMeta(MetaEntity("consent_configured", "1"))
                        d.putMeta(MetaEntity("consent_version", "1"))
                    } else {
                        for (g in legacyGrants) {
                            d.putConsentGrant(ConsentGrantEntity(g.channel, g.purpose, g.status))
                        }
                        d.putMeta(MetaEntity("consent_configured", "1"))
                        d.putMeta(MetaEntity("consent_version", "1"))
                    }
                }
                d.putMeta(MetaEntity("legacy_prefs_migrated", "1"))
                corruptFlags = flags
                migratedLegacy = legacyHasAny
            } else {
                if (d.getIdentity() == null) {
                    d.putIdentity(IdentityEntity(1, Uuids.anonymousId(), null, null, 0))
                }
            }
            // Ensure legacy rows are bound to the current source namespace.
            val unbound = d.allForNamespace("")
            for (row in unbound) {
                d.update(row.copy(
                    sourceNamespace = ns,
                    byteLen = if (row.byteLen > 0) row.byteLen else Jsons.utf8Bytes(row.envelopeJson),
                    eventType = row.eventType.ifEmpty {
                        Jsons.parseObject(row.envelopeJson)?.get("type") as? String ?: ""
                    },
                ))
            }
        }
        if (mismatch) {
            sourceMismatch = true
            reportSourceMismatch(foreground = true)
            return
        }
        if (migratedLegacy) legacyStore.clearAfterMigration()
        corruptFlags.forEach {
            reportError(Problem.synthetic(0, "storage_corrupt", "Stored state corrupt", it), null, foreground = true)
        }
        reloadCache()
        // Load persisted retry/pause state and sweep expiry using high-water clock.
        withContext(Dispatchers.IO) {
            val d2 = database.queueDao()
            attempt = d2.getMeta("attempt")?.value?.toIntOrNull() ?: 0
            nextRetryAtMs = d2.getMeta("next_retry_at_ms")?.value?.toLongOrNull() ?: 0
            pauseUntilMs = d2.getMeta("pause_until_ms")?.value?.toLongOrNull() ?: 0
            batchLimit = (d2.getMeta("batch_limit")?.value?.toIntOrNull() ?: MAX_BATCH_EVENTS).coerceIn(1, MAX_BATCH_EVENTS)
            authPausedFingerprint = d2.getMeta("auth_pause_fingerprint")?.value ?: ""
            dropped.set(d2.getCounter("dropped_count")?.value ?: 0)
        }
        storageReady = true
    }

    private suspend fun reloadCache() {
        val database = db ?: return
        val d = database.queueDao()
        val identity = currentIdentity(d)
        anonymousId = identity.anonymousId
        userId = identity.userId
        identityEra = identity.identityEra
        val traitsRaw = identity.traitsJson
        traits = if (traitsRaw == null) emptyMap() else (Jsons.parseObject(traitsRaw) ?: emptyMap())
        consentConfigured = d.getMeta("consent_configured")?.value == "1"
        consentVersion = d.getMeta("consent_version")?.value?.toLongOrNull() ?: 0
        grants = d.consentGrants().map { ConsentGrant(it.channel, it.purpose, it.status) }
        dropped.set(d.getCounter("dropped_count")?.value ?: dropped.get())
    }

    private suspend fun currentIdentity(d: QueueDao): IdentityEntity {
        val existing = d.getIdentity()
        if (existing != null) return existing
        val created = IdentityEntity(1, Uuids.anonymousId(), null, null, 0)
        d.putIdentity(created)
        return created
    }

    // ------------------------------------------------------------- enqueue

    private suspend fun enqueueLocked(
        env: MutableMap<String, Any?>,
        type: String,
        purpose: String,
        channel: String,
        persistIdentity: (() -> Pair<String, Map<String, Any?>>)? = null,
    ): QueuedAck {
        if (sourceMismatch) {
            reportSourceMismatch(foreground = true)
            return QueuedAck.NotQueued("source_mismatch")
        }
        if (shuttingDown) return QueuedAck.NotQueued("shutdown")
        if (dao == null || !storageReady) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "queue storage unavailable"), null, foreground = true, count = 1)
            return QueuedAck.NotQueued("storage_failed")
        }
        val json = try {
            Jsons.stringify(env)
        } catch (t: Throwable) {
            return rejectInvalid(env)
        }
        val byteLen = Jsons.utf8Bytes(json)
        if (byteLen > MAX_EVENT_BYTES) {
            reportError(
                Problem.synthetic(413, "payload_too_large", "Payload too large", "event exceeds $MAX_EVENT_BYTES bytes"),
                env,
                foreground = true,
            )
            return QueuedAck.NotQueued("payload_too_large")
        }
        val messageId = env["messageId"] as String
        val now = clock()
        return try {
            val outcome = withContext(Dispatchers.IO) {
                db!!.withTransaction {
                    val d = db!!.queueDao()
                    val existing = d.findByMessageId(ns, messageId)
                    if (existing != null) {
                        if (existing.envelopeJson == json) {
                            return@withTransaction EnqueueOutcome.Existing(messageId, emptyList(), 0)
                        }
                        return@withTransaction EnqueueOutcome.Conflict
                    }
                    val hwm = touchHwm(d, now)
                    val pruned = sweepRows(d, hwm)
                    val barrier = if (type == "identify") 0L else (d.latestIdentifySeq(ns, identityEra) ?: 0L)
                    val row = QueueEntity(
                        messageId = messageId,
                        envelopeJson = json,
                        enqueuedAtMs = now,
                        sourceNamespace = ns,
                        eventType = type,
                        byteLen = byteLen,
                        identityEra = identityEra,
                        consentVersion = consentVersion,
                        purpose = purpose,
                        channel = channel,
                        barrierSeq = barrier,
                        state = "ready",
                    )
                    // Capacity enforcement inside the same transaction.
                    var count = d.countForNamespace(ns)
                    var bytes = d.bytesForNamespace(ns)
                    val drops = ArrayList<DropRecord>()
                    if (count + 1 > config.maxQueueEvents || bytes + byteLen > config.maxQueueBytes) {
                        if (config.queueFullPolicy == "reject") {
                            return@withTransaction EnqueueOutcome.Full
                        }
                        val candidates = d.oldestForNamespace(ns, 1000)
                        for (old in candidates) {
                            if (count + 1 <= config.maxQueueEvents && bytes + byteLen <= config.maxQueueBytes) break
                            // Never silently drop in-flight, consent-blocked or identifying barrier rows.
                            if (old.state != "ready") continue
                            if (old.eventType == "identify" && d.countDependents(ns, old.seq) > 0) continue
                            d.deleteBySeq(listOf(old.seq))
                            count--
                            bytes -= old.byteLen
                            drops.add(DropRecord(old.envelopeJson, old.firstAttemptAtMs != null, "capacity"))
                        }
                        if (count + 1 > config.maxQueueEvents || bytes + byteLen > config.maxQueueBytes) {
                            return@withTransaction EnqueueOutcome.Full
                        }
                    }
                    d.insert(row)
                    if (persistIdentity != null) {
                        val (uid, tr) = persistIdentity.invoke()
                        val traitsJson = try { Jsons.stringify(tr) } catch (t: Throwable) { "{}" }
                        d.putIdentity(IdentityEntity(1, anonymousId, uid, traitsJson, identityEra))
                    }
                    if (pruned.isNotEmpty() || drops.isNotEmpty()) {
                        val newDropped = (d.getCounter("dropped_count")?.value ?: 0) + pruned.size + drops.size
                        d.putCounter(CounterEntity("dropped_count", newDropped))
                    }
                    EnqueueOutcome.Inserted(messageId, drops + pruned, 0)
                }
            }
            when (outcome) {
                is EnqueueOutcome.Existing -> {
                    persistIdentity?.let {
                        val (uid, tr) = it.invoke()
                        userId = uid
                        traits = tr
                    }
                    QueuedAck.Queued(messageId)
                }
                EnqueueOutcome.Conflict -> {
                    reportError(Problem.synthetic(409, "id_conflict", "Message ID conflict", "different envelope content for existing messageId"), null, foreground = true)
                    QueuedAck.NotQueued("id_conflict")
                }
                EnqueueOutcome.Full -> {
                    reportError(Problem.synthetic(0, "queue_full", "Queue full", "queue capacity reached"), null, foreground = true)
                    QueuedAck.NotQueued("queue_full")
                }
                is EnqueueOutcome.Inserted -> {
                    if (outcome.drops.isNotEmpty()) {
                        dropped.addAndGet(outcome.drops.size.toLong())
                        reportQueueDrops(outcome.drops, background = false)
                    }
                    persistIdentity?.let {
                        val (uid, tr) = it.invoke()
                        userId = uid
                        traits = tr
                    }
                    val size = queuedCount()
                    if (size >= config.flushAt) scope.launch { try { flushForBackground() } catch (t: Throwable) {} }
                    QueuedAck.Queued(messageId)
                }
            }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "queue insert failed"), env, foreground = true)
            QueuedAck.NotQueued("storage_failed")
        }
    }

    private sealed interface EnqueueOutcome {
        data class Existing(val messageId: String, val drops: List<DropRecord>, val extra: Int) : EnqueueOutcome
        data class Inserted(val messageId: String, val drops: List<DropRecord>, val extra: Int) : EnqueueOutcome
        data object Conflict : EnqueueOutcome
        data object Full : EnqueueOutcome
    }

    private data class DropRecord(val envelopeJson: String, val attempted: Boolean, val code: String = "")

    private fun rejectInvalid(env: QueuedEnvelope?): QueuedAck.NotQueued {
        reportError(
            Problem.synthetic(422, "invalid_payload", "Invalid payload", "payload is not JSON-serialisable"),
            env,
            foreground = true,
        )
        return QueuedAck.NotQueued("invalid_payload")
    }

    private fun baseEnvelope(type: String, options: CallOptions?): MutableMap<String, Any?> {
        val env = LinkedHashMap<String, Any?>()
        env["type"] = type
        if (type != "alias") {
            env["anonymousId"] = anonymousId
            userId?.let { env["userId"] = it }
        }
        env["messageId"] = options?.messageId?.takeIf { it.isNotEmpty() } ?: Uuids.uuidv7()
        env["timestamp"] = options?.timestamp?.takeIf { it.isNotEmpty() } ?: Jsons.nowIsoZ(clock())
        val context = LinkedHashMap<String, Any?>()
        context["locale"] = Locale.getDefault().toLanguageTag()
        context["timezone"] = TimeZone.getDefault().id
        options?.context?.let { context.putAll(it) }
        context["library"] = mapOf("name" to LIBRARY_NAME, "version" to LIBRARY_VERSION)
        env["context"] = context
        options?.integrations?.takeIf { it.isNotEmpty() }?.let { env["integrations"] = it }
        return env
    }

    private fun purposeOf(options: CallOptions?): String =
        options?.purpose?.takeIf { it.isNotEmpty() } ?: "analytics"

    private fun consentAllows(purpose: String, channel: String): Boolean {
        if (consentUnreadable) return false
        return consentAllowsWith(consentConfigured, grants, purpose, channel)
    }

    private fun consentAllowsWith(
        configured: Boolean,
        currentGrants: List<ConsentGrant>,
        purpose: String,
        channel: String,
    ): Boolean {
        if (purpose !in KNOWN_PURPOSES) return false
        if (!configured) return true
        val relevant = currentGrants.filter { it.purpose == purpose || it.purpose == "*" }
        if (relevant.isEmpty()) return false
        val pool = if (channel.isEmpty()) relevant else relevant.filter {
            it.channel == channel || it.channel == "*" || it.channel.isEmpty()
        }
        return pool.any { it.status == "granted" }
    }

    // ------------------------------------------------------------- drain

    private suspend fun drainLoop(background: Boolean): FlushResult {
        if (sourceMismatch) {
            reportSourceMismatch(foreground = !background)
            return FlushResult(deferred = 0, ambiguous = 0)
        }
        var sent = 0
        var duplicates = 0
        var rejected = 0
        var ambiguous = 0
        val errors = mutableListOf<BatchErrorEntry>()
        if (dao == null || !storageReady) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "flush storage unavailable"), null, foreground = !background, count = 1)
            return FlushResult(deferred = 0, ambiguous = 0)
        }
        try {
            sweep(background)
            val snapshotMaxSeq = withContext(Dispatchers.IO) { dao!!.maxSeq() ?: 0L }
            while (true) {
                val now = clock()
                val state = withContext(Dispatchers.IO) {
                    val d = dao!!
                    DrainMeta(
                        pauseUntil = d.getMeta("pause_until_ms")?.value?.toLongOrNull() ?: 0,
                        nextRetryAt = d.getMeta("next_retry_at_ms")?.value?.toLongOrNull() ?: 0,
                        authFp = d.getMeta("auth_pause_fingerprint")?.value ?: "",
                        limit = (d.getMeta("batch_limit")?.value?.toIntOrNull() ?: MAX_BATCH_EVENTS).coerceIn(1, MAX_BATCH_EVENTS),
                    )
                }
                pauseUntilMs = state.pauseUntil
                nextRetryAtMs = state.nextRetryAt
                batchLimit = state.limit
                authPausedFingerprint = state.authFp
                if (state.authFp.isNotEmpty() && state.authFp != keyFingerprint) {
                    withContext(Dispatchers.IO) {
                        db!!.withTransaction { dao!!.putMeta(MetaEntity("auth_pause_fingerprint", "")) }
                    }
                    authPausedFingerprint = ""
                } else if (state.authFp.isNotEmpty() && state.authFp == keyFingerprint) {
                    break
                }
                if (state.pauseUntil > now || state.nextRetryAt > now) break

                val claimed = claimBatch(snapshotMaxSeq, now, background) ?: break
                val batch = claimed.rows
                if (batch.isEmpty()) break

                // Recheck consent after claim, before network; fail closed if unreadable.
                val allowed = ArrayList<QueueEntity>()
                var recheckFailed = false
                try {
                    val fresh = withContext(Dispatchers.IO) {
                        val d = dao!!
                        val cfg = d.getMeta("consent_configured")?.value == "1"
                        val gs = d.consentGrants().map { ConsentGrant(it.channel, it.purpose, it.status) }
                        cfg to gs
                    }
                    for (row in batch) {
                        if (consentAllowsWith(fresh.first, fresh.second, row.purpose, row.channel)) {
                            allowed.add(row)
                        } else {
                            withContext(Dispatchers.IO) {
                                db!!.withTransaction {
                                    val d = dao!!
                                    val cur = d.findBySeq(ns, row.seq)
                                    if (cur != null && cur.leaseToken == claimed.leaseToken) {
                                        d.update(cur.copy(state = "blocked_consent", leaseOwner = "", leaseToken = 0, leaseExpiresAtMs = 0))
                                    }
                                }
                            }
                            reportError(
                                Problem.synthetic(0, "consent_revoked", "Consent revoked", "queued event blocked by local consent"),
                                if (background) null else Jsons.parseObject(row.envelopeJson),
                                foreground = !background,
                                count = 1,
                            )
                        }
                    }
                } catch (t: Throwable) {
                    recheckFailed = true
                    consentUnreadable = true
                    withContext(Dispatchers.IO) {
                        db!!.withTransaction {
                            val d = dao!!
                            for (row in batch) {
                                val cur = d.findBySeq(ns, row.seq)
                                if (cur != null && cur.leaseToken == claimed.leaseToken) {
                                    d.update(cur.copy(state = "blocked_consent", leaseOwner = "", leaseToken = 0, leaseExpiresAtMs = 0))
                                }
                            }
                        }
                    }
                    reportError(Problem.synthetic(0, "storage_failed", "Consent unreadable", "consent recheck failed closed"), null, foreground = !background, count = batch.size)
                }
                if (allowed.isEmpty()) {
                    if (recheckFailed) break
                    continue
                }
                val useBatch = allowed
                val bodyJson = "{\"batch\":[${useBatch.joinToString(",") { it.envelopeJson }}]}"
                val resp = try {
                    withContext(Dispatchers.IO) {
                        transport.execute(
                            HttpRequest(
                                method = "POST",
                                apiHost = config.apiHost,
                                path = "/v1/batch",
                                bodyJson = bodyJson,
                                headers = mapOf(
                                    "Content-Type" to "application/json",
                                    "Authorization" to "Bearer ${config.writeKey}",
                                    "X-OpenEngage-Receipt-Version" to "2",
                                ),
                            ),
                        )
                    }
                } catch (e: IOException) {
                    ambiguous += useBatch.size
                    releaseWithBackoff(claimed, clock(), background)
                    break
                } catch (t: Throwable) {
                    ambiguous += useBatch.size
                    releaseWithBackoff(claimed, clock(), background)
                    break
                }

                when {
                    resp.status == 202 -> {
                        val validation = Receipts.validate(resp.bodyText, useBatch.map { it.messageId })
                        when (validation) {
                            is ReceiptValidation.Invalid -> {
                                // Malformed/ambiguous 202 receipt closes nothing; same IDs retry under budget.
                                releaseWithBackoff(claimed, clock(), background)
                                ambiguous += useBatch.size
                                reportError(
                                    Problem.synthetic(resp.status, "invalid_response", "Invalid response", "malformed or ambiguous batch receipt"),
                                    null,
                                    foreground = !background,
                                    count = useBatch.size,
                                )
                                break
                            }
                            is ReceiptValidation.Valid -> {
                                val receipt = validation.receipt
                                sent += receipt.accepted
                                duplicates += receipt.duplicates
                                rejected += receipt.rejected
                                errors.addAll(receipt.errors)
                                var identifyRejectedProblem: Pair<Long, Long>? = null
                                if (receipt.version == 2 && receipt.results != null) {
                                    withContext(Dispatchers.IO) {
                                        db!!.withTransaction {
                                            val d = db!!.queueDao()
                                            for (r in receipt.results) {
                                                val row = useBatch.getOrNull(r.index) ?: continue
                                                val deleted = d.deleteLeased(row.seq, claimed.leaseToken)
                                                if (deleted == 0) continue // stale lease: never delete new owner's row
                                                if (r.status == "rejected" && row.eventType == "identify") {
                                                    identifyRejectedProblem = row.identityEra to row.seq
                                                }
                                            }
                                        }
                                    }
                                    for (r in receipt.results) {
                                        val row = useBatch.getOrNull(r.index) ?: continue
                                        val env = if (background) null else Jsons.parseObject(row.envelopeJson)
                                        if (r.status == "rejected") {
                                            val entries = receipt.errors.filter { it.index == r.index }
                                            val code = entries.firstOrNull()?.code?.takeIf { it.isNotEmpty() } ?: r.code ?: "rejected"
                                            reportError(
                                                problemForEntries(resp.status, entries, code),
                                                env,
                                                foreground = !background,
                                                count = 1,
                                            )
                                        } else if (r.status == "accepted" && r.code == "identity_quarantined") {
                                            reportError(
                                                Problem.synthetic(resp.status, "identity_quarantined", "Identity quarantined", "record accepted under its own profile"),
                                                env,
                                                foreground = !background,
                                                count = 1,
                                            )
                                        }
                                    }
                                } else {
                                    withContext(Dispatchers.IO) {
                                        db!!.withTransaction {
                                            val d = db!!.queueDao()
                                            for (row in useBatch) {
                                                val cur = d.findBySeq(ns, row.seq)
                                                if (cur != null && cur.leaseToken == claimed.leaseToken) {
                                                    d.update(cur)
                                                }
                                                d.deleteLeased(row.seq, claimed.leaseToken)
                                            }
                                        }
                                    }
                                    val ident = useBatch.firstOrNull { it.eventType == "identify" }
                                    if (ident != null) {
                                        val idx = useBatch.indexOf(ident)
                                        val identErr = receipt.errors.firstOrNull { it.index == idx && it.code !in WARNING_CODES }
                                        if (identErr != null) identifyRejectedProblem = ident.identityEra to ident.seq
                                    }
                                    for ((idx, entries) in receipt.errors.groupBy { it.index }) {
                                        val row = useBatch.getOrNull(idx)
                                        val rejection = entries.filter { it.code !in WARNING_CODES }
                                        val relevant = when {
                                            rejection.isNotEmpty() -> rejection
                                            entries.any { it.code == "identity_quarantined" } ->
                                                entries.filter { it.code == "identity_quarantined" }
                                            else -> emptyList()
                                        }
                                        if (relevant.isEmpty()) continue
                                        reportError(
                                            problemForEntries(resp.status, relevant, relevant.first().code),
                                            if (background) null else row?.let { Jsons.parseObject(it.envelopeJson) },
                                            foreground = !background,
                                            count = 1,
                                        )
                                    }
                                }
                                if (identifyRejectedProblem != null) {
                                    val droppedCount = dropIdentifyDependents(
                                        identifyRejectedProblem!!.first,
                                        identifyRejectedProblem!!.second,
                                        responseStatus = resp.status,
                                        error = receipt.errors.firstOrNull { it.code !in WARNING_CODES }
                                            ?: BatchErrorEntry(0, code = "rejected"),
                                        background = background,
                                    )
                                    rejected += droppedCount
                                }
                                withContext(Dispatchers.IO) {
                                    db!!.withTransaction {
                                        val d = dao!!
                                        d.putMeta(MetaEntity("attempt", "0"))
                                        d.putMeta(MetaEntity("next_retry_at_ms", "0"))
                                        d.putMeta(MetaEntity("auth_pause_fingerprint", ""))
                                    }
                                }
                                attempt = 0
                                nextRetryAtMs = 0
                            }
                        }
                    }
                    resp.status in 200..299 || resp.status == 409 -> {
                        // Only a validated HTTP 202 receipt can settle a batch. Non-202 2xx and
                        // all whole-batch 409s (including duplicate_event) are ambiguous: retain
                        // rows with original IDs and bounded backoff, and emit a safe diagnostic.
                        releaseWithBackoff(claimed, clock(), background)
                        ambiguous += useBatch.size
                        reportError(
                            Problem.synthetic(
                                resp.status,
                                "invalid_response",
                                "Ambiguous batch response",
                                "batch response was not a valid HTTP 202 receipt; records retained",
                            ),
                            null,
                            foreground = !background,
                            count = useBatch.size,
                        )
                        break
                    }
                    resp.status == 429 -> {
                        pauseWithRetryAfter(claimed, resp.retryAfterSeconds, clock())
                        break
                    }
                    resp.status == 401 || resp.status == 403 -> {
                        releaseWithBackoff(claimed, clock(), background, incrementAttempt = false, scheduleRetry = false)
                        withContext(Dispatchers.IO) {
                            db!!.withTransaction {
                                dao!!.putMeta(MetaEntity("auth_pause_fingerprint", keyFingerprint))
                            }
                        }
                        authPausedFingerprint = keyFingerprint
                        reportError(Transport.parseProblem(resp.bodyText, resp.status), null, foreground = !background, count = useBatch.size)
                        break
                    }
                    resp.status == 413 -> {
                        if (useBatch.size > 1) {
                            val newLimit = maxOf(1, minOf(batchLimit, useBatch.size / 2))
                            withContext(Dispatchers.IO) {
                                db!!.withTransaction {
                                    dao!!.putMeta(MetaEntity("batch_limit", newLimit.toString()))
                                    releaseLeaseRows(dao!!, useBatch, claimed.leaseToken)
                                }
                            }
                            batchLimit = newLimit
                            continue
                        } else {
                            val problem = Transport.parseProblem(resp.bodyText, resp.status)
                            rejected += 1
                            deleteRejectedBatch(claimed, useBatch, background, problem)
                            if (useBatch[0].eventType == "identify") {
                                rejected += dropIdentifyDependents(
                                    useBatch[0].identityEra, useBatch[0].seq, resp.status,
                                    BatchErrorEntry(0, code = problem.code, message = problem.detail),
                                    background,
                                )
                            }
                        }
                    }
                    resp.status == 408 || resp.status >= 500 -> {
                        ambiguous += useBatch.size
                        releaseWithBackoff(claimed, clock(), background)
                        break
                    }
                    else -> {
                        val problem = Transport.parseProblem(resp.bodyText, resp.status)
                        rejected += useBatch.size
                        deleteRejectedBatch(claimed, useBatch, background, problem)
                        val ident = useBatch.firstOrNull { it.eventType == "identify" }
                        if (ident != null) {
                            rejected += dropIdentifyDependents(
                                ident.identityEra, ident.seq, resp.status,
                                BatchErrorEntry(0, code = problem.code, message = problem.detail),
                                background,
                            )
                        }
                    }
                }
            }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "flush failed"), null, foreground = !background, count = 1)
        }
        val (blocked, deferred) = try {
            withContext(Dispatchers.IO) {
                val rows = dao?.allForNamespace(ns) ?: emptyList()
                val b = rows.count { it.state == "blocked_consent" }
                val deferredCount = rows.count { it.state == "ready" || it.state == "in_flight" }
                b to deferredCount
            }
        } catch (t: Throwable) {
            0 to 0
        }
        return FlushResult(sent, duplicates, rejected, blocked, deferred, ambiguous, errors)
    }

    private data class DrainMeta(
        val pauseUntil: Long,
        val nextRetryAt: Long,
        val authFp: String,
        val limit: Int,
    )

    private data class ClaimedBatch(
        val leaseToken: Long,
        val rows: List<QueueEntity>,
    )

    private suspend fun claimBatch(maxSeq: Long, now: Long, background: Boolean): ClaimedBatch? {
        return withContext(Dispatchers.IO) {
            db!!.withTransaction {
                val d = db!!.queueDao()
                val ready = d.readyUpTo(ns, now, maxSeq, MAX_BATCH_EVENTS + 1)
                val rows = ArrayList<QueueEntity>()
                var bodyBytes = "{\"batch\":[]}".toByteArray(Charsets.UTF_8).size
                var selectedBytes = 0
                for (row in ready) {
                    if (rows.size >= batchLimit) break
                    if (row.barrierSeq != 0L) {
                        val barrier = d.findBySeq(ns, row.barrierSeq)
                        if (barrier != null) break
                    }
                    val extra = row.byteLen + if (rows.isEmpty()) 0 else 1
                    if (rows.isNotEmpty() && bodyBytes + extra > MAX_BATCH_BYTES) break
                    if (rows.isEmpty() && row.byteLen > MAX_BATCH_BYTES) break
                    rows.add(row)
                    bodyBytes += extra
                    selectedBytes += row.byteLen
                    if (row.eventType == "identify") break
                }
                if (rows.isEmpty()) return@withTransaction null
                val token = (d.getMeta("lease_counter")?.value?.toLongOrNull() ?: 0L) + 1
                d.putMeta(MetaEntity("lease_counter", token.toString()))
                val claimed = ArrayList<QueueEntity>(rows.size)
                for (row in rows) {
                    val updated = row.copy(
                        state = "in_flight",
                        leaseToken = token,
                        leaseOwner = "client",
                        leaseExpiresAtMs = now + LEASE_MS,
                        firstAttemptAtMs = row.firstAttemptAtMs ?: now,
                        attemptCount = row.attemptCount + 1,
                        nextRetryAtMs = 0,
                    )
                    d.update(updated)
                    claimed.add(updated)
                }
                ClaimedBatch(token, claimed)
            }
        }
    }

    private suspend fun releaseWithBackoff(
        claimed: ClaimedBatch,
        now: Long,
        background: Boolean,
        incrementAttempt: Boolean = true,
        scheduleRetry: Boolean = true,
    ) {
        val delayMs = Backoff.delayMs(if (incrementAttempt) attempt else 0)
        if (incrementAttempt) attempt++
        val next = if (scheduleRetry) now + delayMs else 0L
        withContext(Dispatchers.IO) {
            db!!.withTransaction {
                val d = db!!.queueDao()
                for (row in claimed.rows) {
                    val cur = d.findBySeq(ns, row.seq) ?: continue
                    if (cur.leaseToken != claimed.leaseToken || cur.state != "in_flight") continue
                    d.update(cur.copy(
                        state = "ready",
                        leaseOwner = "",
                        leaseExpiresAtMs = 0,
                        nextRetryAtMs = next,
                    ))
                }
                val meta = dao!!
                if (incrementAttempt) meta.putMeta(MetaEntity("attempt", attempt.toString()))
                meta.putMeta(MetaEntity("next_retry_at_ms", next.toString()))
            }
        }
        nextRetryAtMs = next
        if (incrementAttempt && scheduleRetry) {
            scope.launch {
                delay(delayMs.coerceAtLeast(1000))
                try { flushForBackground() } catch (t: Throwable) {}
            }
        }
    }

    private suspend fun pauseWithRetryAfter(claimed: ClaimedBatch, retryAfterSeconds: Long?, now: Long) {
        val secs = (retryAfterSeconds ?: 1L).coerceIn(1L, 3600L)
        val until = now + secs * 1000L
        withContext(Dispatchers.IO) {
            db!!.withTransaction {
                val d = db!!.queueDao()
                releaseLeaseRows(d, claimed.rows, claimed.leaseToken)
                d.putMeta(MetaEntity("pause_until_ms", until.toString()))
            }
        }
        pauseUntilMs = until
    }

    private suspend fun releaseLeaseRows(d: QueueDao, rows: List<QueueEntity>, token: Long) {
        for (row in rows) {
            val cur = d.findBySeq(ns, row.seq) ?: continue
            if (cur.leaseToken == token && cur.state == "in_flight") {
                d.update(cur.copy(state = "ready", leaseOwner = "", leaseExpiresAtMs = 0))
            }
        }
    }

    private suspend fun deleteRejectedBatch(
        claimed: ClaimedBatch,
        rows: List<QueueEntity>,
        background: Boolean,
        problem: Problem,
    ) {
        withContext(Dispatchers.IO) {
            db!!.withTransaction {
                val d = db!!.queueDao()
                for (row in rows) d.deleteLeased(row.seq, claimed.leaseToken)
            }
        }
        for (row in rows) {
            reportError(
                problem,
                if (background) null else Jsons.parseObject(row.envelopeJson),
                foreground = !background,
                count = 1,
            )
        }
    }

    private suspend fun dropIdentifyDependents(
        era: Long,
        identifySeq: Long,
        responseStatus: Int,
        error: BatchErrorEntry,
        background: Boolean,
    ): Int {
        val dependents = withContext(Dispatchers.IO) {
            db!!.withTransaction {
                val d = db!!.queueDao()
                val list = d.allForNamespace(ns).filter {
                    it.identityEra == era && it.barrierSeq == identifySeq
                }
                if (list.isNotEmpty()) {
                    d.deleteBySeq(list.map { it.seq })
                    val newDropped = (d.getCounter("dropped_count")?.value ?: 0) + list.size
                    d.putCounter(CounterEntity("dropped_count", newDropped))
                }
                list
            }
        }
        if (dependents.isNotEmpty()) {
            dropped.addAndGet(dependents.size.toLong())
            val code = error.code.ifEmpty { "identify_failed" }
            val problem = Problem.synthetic(responseStatus, code, "Identify rejected", "held envelopes dropped with failed same-era identify")
            if (background) {
                reportError(problem, null, foreground = false, count = dependents.size)
            } else {
                for (dep in dependents) {
                    reportError(problem, Jsons.parseObject(dep.envelopeJson), foreground = true)
                }
            }
        }
        return dependents.size
    }

    private fun problemForEntries(status: Int, entries: List<BatchErrorEntry>, code: String): Problem = Problem(
        type = "https://docs.openengage.dev/problems/$code",
        title = code,
        status = status,
        detail = entries.firstOrNull { it.message.isNotEmpty() }?.message ?: "",
        code = code,
        errors = entries.map { FieldError(it.field, it.code, it.message) },
    )

    // ------------------------------------------------------------- sweep/storage

    internal suspend fun sweep(background: Boolean = false) {
        if (sourceMismatch) {
            reportSourceMismatch(foreground = !background)
            return
        }
        if (dao == null || !storageReady) return
        val now = clock()
        val result = try {
            withContext(Dispatchers.IO) {
                db!!.withTransaction {
                    val d = db!!.queueDao()
                    val hwm = touchHwm(d, now, clock())
                    d.reclaimExpiredLeases(hwm)
                    val drops = sweepRows(d, hwm)
                    if (drops.isNotEmpty()) {
                        val newDropped = (d.getCounter("dropped_count")?.value ?: 0) + drops.size
                        d.putCounter(CounterEntity("dropped_count", newDropped))
                    }
                    drops
                }
            }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "storage_failed", "Storage unavailable", "queue sweep failed"), null, foreground = !background, count = 1)
            return
        }
        if (result.isNotEmpty()) {
            dropped.addAndGet(result.size.toLong())
            reportQueueDrops(result, background)
        }
    }

    /** Must run inside a transaction with fresh [hwm]. Returns dropped queue rows. */
    private suspend fun sweepRows(d: QueueDao, hwm: Long): List<DropRecord> {
        val rows = d.allForNamespace(ns)
        if (rows.isEmpty()) return emptyList()
        val dropSeqs = ArrayList<Long>()
        val drops = ArrayList<DropRecord>()
        val budgetCutoff = (config.retryBudgetMs - config.retrySafetyMarginMs).coerceAtLeast(0)
        for (row in rows) {
            val map = Jsons.parseObject(row.envelopeJson)
            if (map == null || map["type"] !is String || map["messageId"] !is String ||
                map["messageId"] != row.messageId
            ) {
                // Isolate a single corrupt row; valid rows behind it remain recoverable.
                d.insertQuarantine(
                    QuarantineEntity(
                        sourceNamespace = ns,
                        messageId = row.messageId,
                        envelopeJson = row.envelopeJson,
                        reason = "storage_corrupt",
                        createdAtMs = hwm,
                    ),
                )
                dropSeqs.add(row.seq)
                drops.add(DropRecord(row.envelopeJson, false, "storage_corrupt"))
                continue
            }
            if (row.firstAttemptAtMs != null) {
                // Clock moving backwards never extends the retry deadline: use hwm.
                val deadline = row.firstAttemptAtMs + budgetCutoff
                if (hwm >= deadline) {
                    dropSeqs.add(row.seq)
                    drops.add(DropRecord(row.envelopeJson, true, "retry_budget_exhausted"))
                }
            } else {
                val ts = Jsons.parseIsoMillis(map["timestamp"] as? String)
                val base = ts ?: row.enqueuedAtMs
                if (hwm - base >= config.unattemptedTtlMs) {
                    dropSeqs.add(row.seq)
                    drops.add(DropRecord(row.envelopeJson, false, "queue_expired"))
                }
            }
        }
        if (dropSeqs.isNotEmpty()) d.deleteBySeq(dropSeqs)
        return drops
    }

    private fun reportQueueDrops(drops: List<DropRecord>, background: Boolean) {
        val corrupt = drops.count { it.code == "storage_corrupt" }
        if (corrupt > 0) {
            reportError(
                Problem.synthetic(0, "storage_corrupt", "Stored queue corrupt", "invalid queue entry isolated"),
                null,
                foreground = !background,
                count = corrupt,
            )
        }
        if (background) {
            val budget = drops.count { it.code == "retry_budget_exhausted" }
            val expired = drops.count { it.code == "queue_expired" }
            if (budget > 0) {
                reportError(
                    Problem.synthetic(0, "retry_budget_exhausted", "Retry budget exhausted", "ambiguous retry deadline passed"),
                    null,
                    foreground = false,
                    count = budget,
                )
            }
            if (expired > 0) {
                mainHandler.post {
                    try { config.onDiagnostic("queue_expired", expired) } catch (t: Throwable) {}
                }
            }
        } else {
            for (d in drops) {
                if (d.code == "storage_corrupt") continue
                if (d.code == "retry_budget_exhausted") {
                    reportError(
                        Problem.synthetic(0, "retry_budget_exhausted", "Retry budget exhausted", "ambiguous retry deadline passed"),
                        null,
                        foreground = true,
                        count = 1,
                    )
                }
                reportDrop(d.envelopeJson, foreground = true)
            }
        }
    }

    private suspend fun touchHwm(d: QueueDao, now: Long, fallbackNow: Long = now): Long {
        val old = d.getMeta("max_now_ms")?.value?.toLongOrNull() ?: 0
        val hwm = maxOf(old, now, fallbackNow)
        if (hwm != old) d.putMeta(MetaEntity("max_now_ms", hwm.toString()))
        return hwm
    }

    // ------------------------------------------------------------- background/init

    private fun registerConnectivityCallback() {
        try {
            val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
                ?: return
            cm.registerDefaultNetworkCallback(object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    scope.launch { try { flushForBackground() } catch (t: Throwable) {} }
                }
            })
        } catch (t: Throwable) {
            // Connectivity callback is best-effort; timer/WorkManager still flush.
        }
    }

    private fun reportSourceMismatch(foreground: Boolean, count: Int = 1) {
        reportError(
            Problem.synthetic(
                0,
                "source_mismatch",
                "Source namespace mismatch",
                "local state is bound to a different source; call forgetLocal() to purge",
            ),
            null,
            foreground = foreground,
            count = count,
        )
    }

    private fun reportError(
        problem: Problem,
        envelope: QueuedEnvelope?,
        foreground: Boolean,
        count: Int = 1,
    ) {
        mainHandler.post {
            try {
                if (foreground) {
                    config.onError(problem, envelope)
                } else {
                    config.onDiagnostic(problem.code, count)
                }
            } catch (t: Throwable) {
                // host callback must never crash SDK internals
            }
        }
    }

    private fun reportDrop(envelopeJson: String, foreground: Boolean) {
        if (!foreground) {
            mainHandler.post {
                try {
                    config.onDiagnostic("queue_expired", 1)
                } catch (t: Throwable) {}
            }
            return
        }
        val env = Jsons.parseObject(envelopeJson) ?: return
        mainHandler.post {
            try {
                config.onQueueDrop(env)
            } catch (t: Throwable) {}
        }
    }

    private fun normalizeNamespace(raw: String): String =
        raw.trim().trimEnd('/').lowercase(Locale.US).ifEmpty { "default" }

    private fun sha256(text: String): String =
        MessageDigest.getInstance("SHA-256")
            .digest(text.toByteArray(Charsets.UTF_8))
            .joinToString("") { "%02x".format(it.toInt() and 0xFF) }

    companion object {
        private const val MAX_BATCH_EVENTS = 250
        private const val MAX_BATCH_BYTES = 400_000
        private const val MAX_EVENT_BYTES = 32_768
        private const val LEASE_MS = 60_000L
        private val KNOWN_PURPOSES = setOf("analytics", "marketing", "functional", "service")
        private val WARNING_CODES = setOf("duplicate_event", "identity_quarantined")
    }
}

/** Process-wide singleton entry point (05 §2.10): `OpenEngage.init(context, config)`. */
object OpenEngage {
    @Volatile
    private var instance: OpenEngageClient? = null
    @Volatile
    private var configProvider: OpenEngageConfigProvider? = null
    private val lock = Any()

    fun init(context: Context, config: OpenEngageConfig): OpenEngageClient =
        register(context, config, null)

    fun init(context: Context, config: OpenEngageConfig, provider: OpenEngageConfigProvider): OpenEngageClient =
        register(context, config, provider)

    private fun register(context: Context, config: OpenEngageConfig, provider: OpenEngageConfigProvider?): OpenEngageClient {
        if (provider != null) configProvider = provider
        return instance ?: synchronized(lock) {
            instance ?: OpenEngageClient(context.applicationContext, config).also { instance = it }
        }
    }

    /**
     * Rebuild a client from the host-provided safe configuration when a
     * WorkManager job starts in a fresh process (no in-memory singleton).
     */
    fun ensureInitialized(context: Context): OpenEngageClient? {
        instance?.let { return it }
        val provider = configProvider ?: return null
        val cfg = try {
            provider.configForBackground(context.applicationContext)
        } catch (t: Throwable) {
            null
        } ?: return null
        return synchronized(lock) {
            instance ?: OpenEngageClient(context.applicationContext, cfg).also { instance = it }
        }
    }

    fun clientOrNull(): OpenEngageClient? = instance

    fun resetForTests() {
        synchronized(lock) {
            instance = null
            configProvider = null
        }
    }
}

/** Host-provided safe background configuration (callbacks are not persisted). */
interface OpenEngageConfigProvider {
    fun configForBackground(context: Context): OpenEngageConfig?
}

/** Convenience provider for hosts that can always rebuild their safe config. */
class LambdaConfigProvider(private val block: (Context) -> OpenEngageConfig?) : OpenEngageConfigProvider {
    override fun configForBackground(context: Context): OpenEngageConfig? = block(context)
}

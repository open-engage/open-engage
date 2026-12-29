package com.openengage.sdk

import android.app.Application
import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.os.Handler
import android.os.Looper
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.IOException
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.atomic.AtomicLong

/**
 * Android SDK client (CARD-013, 05 §3.2). Durable Room FIFO queue, WorkManager
 * + connectivity + foreground flush, identity-ack ordering, consent gate.
 * Public suspend functions may be called from any thread; `onError` /
 * `onQueueDrop` are dispatched on the main thread. Errors never crash the
 * host app: corrupt storage is recovered (valid entries kept, one error).
 */
class OpenEngageClient internal constructor(
    context: Context,
    private val config: OpenEngageConfig,
) {
    private val appContext: Context = context.applicationContext
    private val identityStore = IdentityStore(appContext)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val mutex = Mutex()
    private val flushMutex = Mutex()
    private val mainHandler = Handler(Looper.getMainLooper())

    private val dropped = AtomicLong(0)
    val droppedCount: Long get() = dropped.get()

    // Identity/consent state, guarded by mutex for mutation after init load.
    private var userId: String? = null
    private var traits: Map<String, Any?> = emptyMap()
    private var anonymousId: String = ""
    private var consentGrants: List<ConsentGrant>? = null

    private var attempt = 0
    @Volatile private var pauseUntilMs = 0L
    @Volatile private var nextRetryAtMs = 0L

    private val dao: QueueDao? = try {
        OpenEngageDatabase.get(appContext).queueDao()
    } catch (t: Throwable) {
        reportError(
            Problem.synthetic(0, "storage_corrupt", "Queue store unavailable", t.javaClass.simpleName),
            null,
        )
        null
    }
    private val memoryQueue = mutableListOf<QueueEntity>()
    private var memorySeq = 0L

    init {
        loadIdentity()
        scope.launch {
            pruneExpiredAndCaps()
            while (isActive) {
                delay(config.flushIntervalMs.coerceIn(1_000, 600_000))
                flush()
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
        if (consentDenied()) return@withLock QueuedAck.NotQueued("consent_denied")
        if (userId.isEmpty() || userId.length > 256) return@withLock rejectInvalid(null)
        val env = baseEnvelope("identify", options)
        env["userId"] = userId
        env["traits"] = traits
        // Precheck before persisting identity so a rejected payload leaves no state.
        val json = try {
            Jsons.stringify(env)
        } catch (t: Throwable) {
            return@withLock rejectInvalid(env)
        }
        if (Jsons.utf8Bytes(json) > MAX_EVENT_BYTES) {
            reportError(
                Problem.synthetic(413, "payload_too_large", "Payload too large", "event exceeds $MAX_EVENT_BYTES bytes"),
                env,
            )
            return@withLock QueuedAck.NotQueued("payload_too_large")
        }
        this.userId = userId
        this.traits = traits
        identityStore.userId = userId
        identityStore.traitsJson = try { Jsons.stringify(traits) } catch (t: Throwable) { "{}" }
        enqueue(env)
    }

    suspend fun track(
        event: String,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (consentDenied()) return@withLock QueuedAck.NotQueued("consent_denied")
        if (event.isEmpty()) return@withLock rejectInvalid(null)
        val env = baseEnvelope("track", options)
        env["event"] = event
        env["properties"] = properties
        enqueue(env)
    }

    suspend fun page(
        name: String? = null,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (consentDenied()) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("page", options)
        if (!name.isNullOrEmpty()) env["name"] = name
        env["properties"] = properties
        enqueue(env)
    }

    suspend fun screen(
        name: String? = null,
        properties: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (consentDenied()) return@withLock QueuedAck.NotQueued("consent_denied")
        val env = baseEnvelope("screen", options)
        if (!name.isNullOrEmpty()) env["name"] = name
        env["properties"] = properties
        enqueue(env)
    }

    suspend fun group(
        groupId: String,
        traits: Map<String, Any?> = emptyMap(),
        options: CallOptions? = null,
    ): QueuedAck = mutex.withLock {
        if (consentDenied()) return@withLock QueuedAck.NotQueued("consent_denied")
        if (groupId.isEmpty()) return@withLock rejectInvalid(null)
        val env = baseEnvelope("group", options)
        env["groupId"] = groupId
        env["traits"] = traits
        enqueue(env)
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
        enqueue(env)
    }

    suspend fun consent(input: ConsentInput): ConsentResult {
        if (input.grants.isEmpty()) return ConsentResult(queued = true)
        mutex.withLock {
            consentGrants = input.grants
            identityStore.saveConsentGrants(input.grants)
        }
        val knownUser = mutex.withLock { userId }
        if (knownUser != null) {
            for (grant in input.grants) {
                val body = mapOf(
                    "channel" to grant.channel,
                    "purpose" to grant.purpose,
                    "status" to grant.status,
                    "source" to "api",
                )
                try {
                    val resp = withContext(Dispatchers.IO) {
                        Transport.postJson(
                            config.apiHost,
                            "/v1/profiles/${knownUser}/consents",
                            Jsons.stringify(body),
                            config.writeKey,
                        )
                    }
                    if (resp.status !in 200..299) {
                        reportError(Transport.parseProblem(resp.bodyText, resp.status), null)
                    }
                } catch (e: IOException) {
                    reportError(Problem.synthetic(0, "network_error", "Network error", "consent request failed"), null)
                } catch (t: Throwable) {
                    reportError(Problem.synthetic(0, "network_error", "Network error", "consent request failed"), null)
                }
            }
        }
        return ConsentResult(queued = true)
    }

    private suspend fun apiCall(method: String, path: String, body: Map<String, Any?>? = null): JSONObject {
        return try {
            val resp = withContext(Dispatchers.IO) {
                Transport.requestJson(
                    config.apiHost,
                    method,
                    path,
                    body?.let { Jsons.stringify(it) },
                    config.writeKey,
                )
            }
            if (resp.status !in 200..299) {
                reportError(Transport.parseProblem(resp.bodyText, resp.status), null)
                JSONObject()
            } else {
                try { JSONObject(resp.bodyText) } catch (t: Throwable) { JSONObject() }
            }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "network_error", "Network error", "request failed"), null)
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

    suspend fun reset() {
        try {
            flush()
        } catch (t: Throwable) {
            // best-effort flush only
        }
        mutex.withLock {
            userId = null
            traits = emptyMap()
            identityStore.userId = null
            identityStore.traitsJson = null
            anonymousId = Uuids.anonymousId()
            identityStore.anonymousId = anonymousId
        }
    }

    suspend fun flush(): FlushResult = flushMutex.withLock { drainLoop() }

    /** Alias of [flush] (CARD-013 naming). */
    suspend fun flushNow(): FlushResult = flush()

    internal suspend fun queuedCount(): Int = readRows().size

    /** Host hook: call on app-background to attempt a drain + enqueue WorkManager flush. */
    fun notifyBackground() {
        FlushScheduler.enqueue(appContext)
        scope.launch { flush() }
    }

    /** Host hook: register ActivityLifecycleCallbacks counting foreground activities. */
    fun installBackgroundFlush(application: Application) {
        var started = 0
        application.registerActivityLifecycleCallbacks(object : Application.ActivityLifecycleCallbacks {
            override fun onActivityStarted(activity: android.app.Activity) { started++ }
            override fun onActivityResumed(activity: android.app.Activity) {
                scope.launch { flush() }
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

    // ------------------------------------------------------------- enqueue

    private suspend fun enqueue(env: MutableMap<String, Any?>): QueuedAck {
        val json = try {
            Jsons.stringify(env)
        } catch (t: Throwable) {
            return rejectInvalid(env)
        }
        if (Jsons.utf8Bytes(json) > MAX_EVENT_BYTES) {
            reportError(
                Problem.synthetic(413, "payload_too_large", "Payload too large", "event exceeds $MAX_EVENT_BYTES bytes"),
                env,
            )
            return QueuedAck.NotQueued("payload_too_large")
        }
        val messageId = env["messageId"] as String
        val row = QueueEntity(messageId = messageId, envelopeJson = json, enqueuedAtMs = System.currentTimeMillis())
        try {
            if (dao != null) dao.insert(row)
            else synchronized(memoryQueue) { memoryQueue.add(row.copy(seq = ++memorySeq)) }
        } catch (t: Throwable) {
            reportError(Problem.synthetic(0, "storage_unavailable", "Storage unavailable", "queue insert failed"), env)
            return QueuedAck.NotQueued("storage_unavailable")
        }
        pruneExpiredAndCapsLocked()
        val size = queuedCount()
        if (size >= config.flushAt) scope.launch { flush() }
        return QueuedAck.Queued(messageId)
    }

    private fun rejectInvalid(env: QueuedEnvelope?): QueuedAck.NotQueued {
        reportError(
            Problem.synthetic(422, "invalid_payload", "Invalid payload", "payload is not JSON-serialisable"),
            env,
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
        env["timestamp"] = options?.timestamp?.takeIf { it.isNotEmpty() } ?: Jsons.nowIsoZ()
        val context = LinkedHashMap<String, Any?>()
        context["locale"] = Locale.getDefault().toLanguageTag()
        context["timezone"] = TimeZone.getDefault().id
        options?.context?.let { context.putAll(it) }
        context["library"] = mapOf("name" to LIBRARY_NAME, "version" to LIBRARY_VERSION)
        env["context"] = context
        options?.integrations?.takeIf { it.isNotEmpty() }?.let { env["integrations"] = it }
        return env
    }

    private fun consentDenied(): Boolean {
        val grants = consentGrants ?: return false
        return grants.isNotEmpty() && grants.none { it.status == "granted" }
    }

    // ------------------------------------------------------------- drain

    private suspend fun drainLoop(): FlushResult {
        var sent = 0
        var duplicates = 0
        var rejected = 0
        val errors = mutableListOf<BatchErrorEntry>()
        while (true) {
            val now = System.currentTimeMillis()
            if (pauseUntilMs > now || nextRetryAtMs > now) break
            val rows = readRows()
            if (rows.isEmpty()) break

            // Parse rows; corrupt rows are dropped with one error per drain.
            var corruptReported = false
            val parsed = mutableListOf<Pair<QueueEntity, Map<String, Any?>>>()
            val corruptSeqs = mutableListOf<Long>()
            for (row in rows) {
                val map = Jsons.parseObject(row.envelopeJson)
                if (map == null || map["type"] !is String || map["messageId"] !is String) {
                    corruptSeqs.add(row.seq)
                    if (!corruptReported) {
                        corruptReported = true
                        reportError(
                            Problem.synthetic(0, "storage_corrupt", "Stored queue corrupt", "invalid queue entry dropped"),
                            null,
                        )
                    }
                } else {
                    parsed.add(row to map)
                }
            }
            if (corruptSeqs.isNotEmpty()) deleteRows(corruptSeqs)
            if (parsed.isEmpty()) continue

            // Batch prefix: ≤250, ≤400000B, ends after first identify (ack ordering).
            val batch = mutableListOf<Pair<QueueEntity, Map<String, Any?>>>()
            var bodyBytes = "{\"batch\":[]}".length
            for (pair in parsed) {
                if (batch.size >= MAX_BATCH_EVENTS) break
                val extra = Jsons.utf8Bytes(pair.first.envelopeJson) + if (batch.isEmpty()) 0 else 1
                if (batch.isNotEmpty() && bodyBytes + extra > MAX_BATCH_BYTES) break
                batch.add(pair)
                bodyBytes += extra
                if (pair.second["type"] == "identify") break
            }
            if (batch.isEmpty()) break
            val bodyJson = "{\"batch\":[${batch.joinToString(",") { it.first.envelopeJson }}]}"

            val resp = try {
                withContext(Dispatchers.IO) {
                    Transport.postJson(config.apiHost, "/v1/batch", bodyJson, config.writeKey)
                }
            } catch (e: IOException) {
                scheduleBackoff()
                break
            } catch (t: Throwable) {
                scheduleBackoff()
                break
            }

            when {
                resp.status in 200..299 -> {
                    val body = Transport.parseBatchBody(resp.bodyText)
                    if (body == null || body.received != batch.size) {
                        scheduleBackoff()
                        break
                    }
                    attempt = 0
                    var identifyProblem: Problem? = null
                    sent += body.accepted
                    duplicates += body.duplicates
                    rejected += body.rejected
                    errors.addAll(body.errors)
                    for (entry in body.errors) {
                        if (entry.code == "duplicate_event" || entry.code == "identity_quarantined") continue
                        val target = batch.getOrNull(entry.index)?.second
                        val problem = Problem(
                            type = "https://docs.openengage.dev/problems/${entry.code}",
                            title = entry.code,
                            status = resp.status,
                            detail = entry.message,
                            code = entry.code,
                            errors = listOf(FieldError(entry.field, entry.code, entry.message)),
                        )
                        reportError(problem, target)
                        if (target?.get("type") == "identify") identifyProblem = problem
                    }
                    deleteRows(batch.map { it.first.seq })
                    if (identifyProblem != null) {
                        val held = readRows()
                        deleteRows(held.map { it.seq })
                        for (row in held) {
                            rejected++
                            reportError(identifyProblem, Jsons.parseObject(row.envelopeJson))
                        }
                        break
                    }
                }
                resp.status == 409 -> {
                    val problem = Transport.parseProblem(resp.bodyText, resp.status)
                    if (problem.code == "duplicate_event") {
                        attempt = 0
                        duplicates += batch.size
                        deleteRows(batch.map { it.first.seq })
                    } else if (resp.retryAfterSeconds != null) {
                        val secs = resp.retryAfterSeconds.coerceIn(1, 3600)
                        pauseUntilMs = System.currentTimeMillis() + secs * 1000
                        break
                    } else {
                        rejected += batch.size
                        deleteRows(batch.map { it.first.seq })
                        batch.forEach { reportError(problem, it.second) }
                        if (batch.any { it.second["type"] == "identify" }) {
                            val held = readRows()
                            deleteRows(held.map { it.seq })
                            held.forEach { rejected++; reportError(problem, Jsons.parseObject(it.envelopeJson)) }
                            break
                        }
                    }
                }
                resp.status == 429 -> {
                    val secs = (resp.retryAfterSeconds ?: 1).coerceIn(1, 3600)
                    pauseUntilMs = System.currentTimeMillis() + secs * 1000
                    break
                }
                resp.status == 408 || resp.status >= 500 -> {
                    scheduleBackoff()
                    break
                }
                else -> {
                    val problem = Transport.parseProblem(resp.bodyText, resp.status)
                    rejected += batch.size
                    val hadIdentify = batch.any { it.second["type"] == "identify" }
                    deleteRows(batch.map { it.first.seq })
                    batch.forEach { reportError(problem, it.second) }
                    if (hadIdentify) {
                        val held = readRows()
                        deleteRows(held.map { it.seq })
                        held.forEach { rejected++; reportError(problem, Jsons.parseObject(it.envelopeJson)) }
                        break
                    }
                }
            }
        }
        return FlushResult(sent, duplicates, rejected, errors)
    }

    private fun scheduleBackoff() {
        val delayMs = Backoff.delayMs(attempt)
        attempt++
        nextRetryAtMs = System.currentTimeMillis() + delayMs
        scope.launch {
            delay(delayMs)
            flush()
        }
    }

    // ------------------------------------------------------------- storage

    private suspend fun readRows(): List<QueueEntity> {
        val d = dao
        return if (d != null) {
            try {
                d.all()
            } catch (t: Throwable) {
                synchronized(memoryQueue) { memoryQueue.toList() }
            }
        } else {
            synchronized(memoryQueue) { memoryQueue.toList() }
        }
    }

    private suspend fun deleteRows(seqs: List<Long>) {
        if (seqs.isEmpty()) return
        val d = dao
        if (d != null) {
            try {
                d.deleteBySeq(seqs)
                return
            } catch (t: Throwable) {
                // fall through to memory cleanup
            }
        }
        synchronized(memoryQueue) { memoryQueue.removeAll { it.seq in seqs } }
    }

    private suspend fun pruneExpiredAndCaps() {
        mutex.withLock { pruneExpiredAndCapsLocked() }
    }

    private suspend fun pruneExpiredAndCapsLocked() {
        val rows = readRows()
        if (rows.isEmpty()) return
        val cutoff = System.currentTimeMillis() - QUEUE_TTL_MS
        val keep = mutableListOf<QueueEntity>()
        for (row in rows) {
            val map = Jsons.parseObject(row.envelopeJson)
            val ts = map?.get("timestamp") as? String
            val ms = Jsons.parseIsoMillis(ts)
            if (ms != null && ms < cutoff) {
                dropped.incrementAndGet()
                if (map != null) reportDrop(map)
            } else {
                keep.add(row)
            }
        }
        var totalBytes = keep.sumOf { Jsons.utf8Bytes(it.envelopeJson) }
        val dropSeqs = mutableListOf<Long>()
        var idx = 0
        while (idx < keep.size && (keep.size - dropSeqs.size > config.maxQueueEvents || totalBytes > config.maxQueueBytes)) {
            val row = keep[idx++]
            dropSeqs.add(row.seq)
            totalBytes -= Jsons.utf8Bytes(row.envelopeJson)
            dropped.incrementAndGet()
            Jsons.parseObject(row.envelopeJson)?.let { reportDrop(it) }
            // loop condition uses remaining counts; dropSeqs grows monotonically
        }
        if (dropSeqs.isNotEmpty()) deleteRows(dropSeqs)
    }

    // ------------------------------------------------------------- identity

    private fun loadIdentity() {
        anonymousId = identityStore.anonymousId?.takeIf { it.isNotEmpty() } ?: Uuids.anonymousId()
        if (identityStore.anonymousId.isNullOrEmpty()) identityStore.anonymousId = anonymousId
        userId = identityStore.userId
        val traitsRaw = identityStore.traitsJson
        if (traitsRaw != null) {
            val parsed = Jsons.parseObject(traitsRaw)
            if (parsed == null) {
                reportError(Problem.synthetic(0, "storage_corrupt", "Stored state corrupt", "identity traits discarded"), null)
            } else {
                traits = parsed
            }
        }
        val grants = identityStore.loadConsentGrants()
        if (grants == null && identityStore.hasConsentRaw()) {
            reportError(Problem.synthetic(0, "storage_corrupt", "Stored state corrupt", "consent state discarded"), null)
        }
        consentGrants = grants
    }

    private fun registerConnectivityCallback() {
        try {
            val cm = appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
                ?: return
            cm.registerDefaultNetworkCallback(object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    scope.launch { flush() }
                }
            })
        } catch (t: Throwable) {
            // Connectivity callback is best-effort; timer/WorkManager still flush.
        }
    }

    private fun reportError(problem: Problem, envelope: QueuedEnvelope?) {
        mainHandler.post {
            try {
                config.onError(problem, envelope)
            } catch (t: Throwable) {
                // host callback must never crash SDK internals
            }
        }
    }

    private fun reportDrop(envelope: QueuedEnvelope) {
        mainHandler.post {
            try {
                config.onQueueDrop(envelope)
            } catch (t: Throwable) {
            }
        }
    }

    companion object {
        private const val MAX_BATCH_EVENTS = 250
        private const val MAX_BATCH_BYTES = 400_000
        private const val MAX_EVENT_BYTES = 32_768
        private const val QUEUE_TTL_MS = 30L * 24 * 60 * 60 * 1000
    }
}

/**
 * Process-wide singleton entry point (05 §2.10):
 * `OpenEngage.init(context, config)`. init from Application.onCreate.
 */
object OpenEngage {
    @Volatile
    private var instance: OpenEngageClient? = null
    private val lock = Any()

    fun init(context: Context, config: OpenEngageConfig): OpenEngageClient =
        instance ?: synchronized(lock) {
            instance ?: OpenEngageClient(context, config).also { instance = it }
        }

    fun clientOrNull(): OpenEngageClient? = instance
}

package com.openengage.sdk

import android.os.Looper
import androidx.room.Room
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.RuntimeEnvironment
import org.robolectric.Shadows
import org.robolectric.annotation.Config
import java.io.IOException

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [34], manifest = Config.NONE)
class ClientReliabilityTest {
    private val context = RuntimeEnvironment.getApplication()
    private var db: OpenEngageDatabase? = null

    @After
    fun tearDown() {
        db?.close()
        db = null
        OpenEngage.resetForTests()
    }

    private class Clock(var now: Long = 1_000_000L)

    private class FakeTransport(
        var handler: (HttpRequest) -> RawResponse = { RawResponse(202, "{}", null) },
    ) : HttpTransport {
        val requests = ArrayList<HttpRequest>()
        var throwIo = false
        override fun execute(request: HttpRequest): RawResponse {
            requests.add(request)
            if (throwIo) throw IOException("offline")
            return handler(request)
        }
    }

    private fun client(
        transport: HttpTransport,
        clock: Clock,
        writeKey: String = "wk_test",
        databaseProvider: (android.content.Context) -> OpenEngageDatabase = {
            Room.inMemoryDatabaseBuilder(context, OpenEngageDatabase::class.java).build()
                .also { created -> db = created }
        },
        configure: OpenEngageConfig.() -> OpenEngageConfig = { this },
    ): OpenEngageClient {
        val config = OpenEngageConfig(writeKey = writeKey, apiHost = "http://example.invalid", flushAt = 100, flushIntervalMs = 600_000, sourceNamespace = "test")
            .configure()
        return OpenEngageClient(context, config, transport, { clock.now }, databaseProvider)
    }

    private fun idle() = Shadows.shadowOf(Looper.getMainLooper()).idle()

    private fun conformance(name: String): Map<String, Any?> {
        val file = listOf(
            java.io.File("../conformance/$name"),
            java.io.File("sdks/conformance/$name"),
        ).firstOrNull { it.exists() } ?: error("conformance vector $name not found")
        return Jsons.parseObject(file.readText()) ?: error("invalid conformance vector $name")
    }

    private fun num(value: Any?): Long = (value as Number).toLong()

    private fun objMap(value: Any?): Map<String, Any?> =
        (value as Map<*, *>).entries.associate { it.key as String to it.value }

    private fun wireMessageIds(request: HttpRequest): List<String> {
        val body = Jsons.parseObject(request.bodyJson!!) ?: error("invalid request body")
        return (body["batch"] as List<*>).map { (it as Map<*, *>)["messageId"] as String }
    }

    @Test
    fun storageFailureIsTruthfulAndNeverFallsBackToMemory() = runBlocking {
        val errors = ArrayList<Problem>()
        val transport = FakeTransport()
        val clock = Clock()
        val client = OpenEngageClient(
            context,
            OpenEngageConfig(
                writeKey = "wk",
                flushAt = 100,
                flushIntervalMs = 600_000,
                sourceNamespace = "test",
                onError = { p, _ -> errors.add(p) },
            ),
            transport,
            { clock.now },
            databaseProvider = { throw IllegalStateException("disk full") },
        )
        val ack = client.track("event")
        assertEquals(QueuedAck.NotQueued("storage_failed"), ack)
        assertEquals(0, client.queuedCount())
        idle()
        assertTrue(errors.any { it.code == "storage_failed" })
    }

    @Test
    fun sameIdSameContentIsIdempotentAndDifferentContentConflicts() = runBlocking {
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock)
        val opts = CallOptions(messageId = "m-1", timestamp = "2026-12-30T00:00:00Z")
        assertEquals(QueuedAck.Queued("m-1"), client.track("evt", mapOf("a" to 1), opts))
        assertEquals(QueuedAck.Queued("m-1"), client.track("evt", mapOf("a" to 1), opts))
        assertEquals(1, client.queuedCount())
        val conflict = client.track("evt", mapOf("a" to 2), opts)
        assertEquals(QueuedAck.NotQueued("id_conflict"), conflict)
        assertEquals(1, client.queuedCount())
        assertEquals(0, transport.requests.size)
    }

    @Test
    fun localConsentIsPurposeScopedAndNeverCallsAdminConsentEndpoint() = runBlocking {
        val errors = ArrayList<Problem>()
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock) {
            copy(onError = { p, _ -> errors.add(p) })
        }
        val deniedUnknown = client.track("x", options = CallOptions(purpose = "ads"))
        assertEquals(QueuedAck.NotQueued("consent_denied"), deniedUnknown)

        val first = client.consent(ConsentInput(listOf(ConsentGrant("app", "analytics", "granted"))))
        assertTrue(first.queued)
        assertTrue(first.local)
        assertEquals("requires_backend", first.serverSync)
        assertTrue(client.track("ok") is QueuedAck.Queued)
        assertEquals(1, client.queuedCount())

        val revoke = client.consent(ConsentInput(listOf(ConsentGrant("app", "analytics", "revoked"))))
        assertTrue(revoke.queued)
        assertEquals("requires_backend", revoke.serverSync)
        assertEquals(QueuedAck.NotQueued("consent_denied"), client.track("blocked"))
        val result = client.flush()
        assertEquals(1, result.blocked)
        assertEquals(0, result.sent)
        assertTrue(transport.requests.none { it.path.contains("/consents") })
        idle()
        assertTrue(errors.any { it.code == "requires_backend" })
    }

    @Test
    fun resetRotatesIdentityIsolatesQueueAndDoesNotInheritGrant() = runBlocking {
        val transport = FakeTransport().apply { throwIo = true }
        val clock = Clock()
        val client = client(transport, clock)
        client.consent(ConsentInput(listOf(ConsentGrant("app", "analytics", "granted"))))
        assertTrue(client.identify("u-old", mapOf("plan" to "pro"), CallOptions(messageId = "id-1")) is QueuedAck.Queued)
        val oldRow = db!!.queueDao().findByMessageId("test", "id-1")!!
        val oldAnon = Jsons.parseObject(oldRow.envelopeJson)!!["anonymousId"] as String

        client.reset()
        assertEquals(QueuedAck.NotQueued("consent_denied"), client.track("after-reset"))

        // Forget local consent then verify identity isolation for a new user.
        client.forgetLocal()
        idle()
        val forget = client.forgetLocal()
        assertTrue(forget.cleared)
        assertEquals("requires_backend", forget.serverDeletion)
        assertEquals(0, client.queuedCount())
        val ack = client.track("new", options = CallOptions(messageId = "new-1"))
        assertEquals(QueuedAck.Queued("new-1"), ack)
        val newRow = db!!.queueDao().findByMessageId("test", "new-1")!!
        val newEnv = Jsons.parseObject(newRow.envelopeJson)!!
        assertNotEquals(oldAnon, newEnv["anonymousId"])
        assertNull(newEnv["userId"])
        assertFalse(client.droppedCount > 0)
    }

    @Test
    fun malformedReceiptClosesNothingAndRaisesSafeInvalidResponse() = runBlocking {
        val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val diagnostics = ArrayList<Pair<String, Int>>()
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock) {
            copy(
                onError = { p, e -> errors.add(p to e) },
                onDiagnostic = { c, n -> diagnostics.add(c to n) },
            )
        }
        val ack = client.track("evt", options = CallOptions(messageId = "m-1", timestamp = "2026-12-30T00:00:00Z"))
        assertEquals(QueuedAck.Queued("m-1"), ack)
        transport.handler = {
            RawResponse(202, """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2}""", null)
        }
        val first = client.flush()
        assertEquals(0, first.sent)
        assertEquals(1, first.ambiguous)
        assertEquals(1, client.queuedCount())
        assertEquals("2", transport.requests.single().headers["X-OpenEngage-Receipt-Version"])
        assertEquals(1, first.deferred)
        idle()
        val invalid = errors.single { it.first.code == "invalid_response" }
        assertNull(invalid.second)

        // After backoff, a valid v2 receipt closes the row with the original messageId.
        clock.now += 5_000
        transport.handler = {
            RawResponse(
                202,
                """{"request_id":"r2","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":null}],"errors":[]}""",
                null,
            )
        }
        val second = client.flush()
        assertEquals(1, second.sent)
        assertEquals(0, client.queuedCount())
        assertTrue(transport.requests.last().bodyJson!!.contains("\"messageId\":\"m-1\""))
    }

    @Test
    fun validV1FallbackReceiptIsAccepted() = runBlocking {
        val transport = FakeTransport { RawResponse(
            202,
            """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"errors":[{"index":0,"code":"invalid_payload","message":"bad"}]}""",
            null,
        ) }
        val clock = Clock()
        val client = client(transport, clock)
        client.track("evt", options = CallOptions(messageId = "m-v1"))
        val result = client.flush()
        assertEquals(1, result.rejected)
        assertEquals(0, client.queuedCount())
    }

    @Test
    fun backgroundFlushReportsCodeAndCountOnly() = runBlocking {
        val errors = ArrayList<Problem>()
        val diagnostics = ArrayList<Pair<String, Int>>()
        val transport = FakeTransport { RawResponse(202, "{}", null) }
        val clock = Clock()
        val client = client(transport, clock) {
            copy(
                onError = { p, _ -> errors.add(p) },
                onDiagnostic = { c, n -> diagnostics.add(c to n) },
            )
        }
        client.track("evt", options = CallOptions(messageId = "m-bg"))
        val result = client.flushForBackground()
        assertEquals(1, result.ambiguous)
        idle()
        assertTrue(errors.isEmpty())
        assertTrue(diagnostics.any { it.first == "invalid_response" && it.second == 1 })
    }

    @Test
    fun attemptedRowExpiresAtRetryBudgetAndNeverRenumbers() = runBlocking {
        val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val dropped = ArrayList<QueuedEnvelope>()
        val transport = FakeTransport().apply { throwIo = true }
        val clock = Clock(1_000_000L)
        val client = client(transport, clock) {
            copy(
                retryBudgetMs = 1_000,
                retrySafetyMarginMs = 0,
                onError = { p, e -> errors.add(p to e) },
                onQueueDrop = { e -> dropped.add(e) },
            )
        }
        client.track("evt", options = CallOptions(messageId = "m-budget", timestamp = "2026-12-30T00:00:00Z"))
        val first = client.flush()
        assertEquals(1, first.ambiguous)
        assertEquals(1, client.queuedCount())
        val row = db!!.queueDao().findByMessageId("test", "m-budget")!!
        assertEquals(1_000_000L, row.firstAttemptAtMs)
        assertEquals(1, row.attemptCount)

        // Clock moves backwards: deadline is not extended and same attempt metadata remains.
        clock.now = 900_000L
        client.sweep()
        assertEquals(1, client.queuedCount())

        clock.now = 1_001_000L
        client.sweep()
        assertEquals(0, client.queuedCount())
        assertEquals(1, client.droppedCount)
        idle()
        assertTrue(errors.any { it.first.code == "retry_budget_exhausted" && it.second == null })
        assertTrue(dropped.any { it["messageId"] == "m-budget" })
    }

    @Test
    fun workerDecisionHandlesPartialProgressAndRetry() {
        assertEquals(FlushWorkerOutcome.SUCCESS, FlushWorkerDecision.decide(0, 0))
        assertEquals(FlushWorkerOutcome.SUCCESS, FlushWorkerDecision.decide(3, 0))
        assertEquals(FlushWorkerOutcome.FOLLOW_UP, FlushWorkerDecision.decide(3, 1))
        assertEquals(FlushWorkerOutcome.RETRY, FlushWorkerDecision.decide(3, 3))
    }

    @Test
    fun migrateLegacySharedPreferencesOnceAndClearAfterCommit() = runBlocking {
        val prefs = context.getSharedPreferences("openengage_identity", android.content.Context.MODE_PRIVATE)
        prefs.edit()
            .putString("anonymous_id", "anon_legacy")
            .putString("user_id", "legacy-user")
            .putString("traits_json", """{"plan":"gold"}""")
            .putString("consent_grants_json", """[{"channel":"app","purpose":"analytics","status":"granted"}]""")
            .commit()
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock)
        assertTrue(client.track("evt", options = CallOptions(messageId = "m-legacy")) is QueuedAck.Queued)
        val row = db!!.queueDao().findByMessageId("test", "m-legacy")!!
        val env = Jsons.parseObject(row.envelopeJson)!!
        assertEquals("anon_legacy", env["anonymousId"])
        assertEquals("legacy-user", env["userId"])
        assertTrue(prefs.all.isEmpty())
        assertEquals("test", db!!.queueDao().all().single().sourceNamespace)
    }

    @Test
    fun corruptLegacyConsentFailsClosedAtInit() = runBlocking {
        val prefs = context.getSharedPreferences("openengage_identity", android.content.Context.MODE_PRIVATE)
        prefs.edit().putString("consent_grants_json", "not-json").commit()
        val errors = ArrayList<Problem>()
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, _ -> errors.add(p) }) }
        assertEquals(QueuedAck.NotQueued("consent_denied"), client.track("evt"))
        idle()
        assertTrue(errors.any { it.code == "storage_corrupt" })
    }

    @Test
    fun corruptRowIsIsolatedAndValidRowsBehindStillDeliver() = runBlocking {
        val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val transport = FakeTransport()
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, e -> errors.add(p to e) }) }
        db!!.queueDao().insert(QueueEntity(
            messageId = "bad",
            envelopeJson = "{broken",
            enqueuedAtMs = clock.now,
            sourceNamespace = "test",
        ))
        client.track("evt", options = CallOptions(messageId = "m-good", timestamp = "2026-12-30T00:00:00Z"))
        transport.handler = {
            RawResponse(
                202,
                """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-good","status":"accepted","code":null}],"errors":[]}""",
                null,
            )
        }
        val result = client.flush()
        assertEquals(1, result.sent)
        assertEquals(0, client.queuedCount())
        assertEquals("storage_corrupt", db!!.queueDao().quarantine().single().reason)
        assertEquals(1, client.droppedCount)
        idle()
        assertTrue(errors.any { it.first.code == "storage_corrupt" && it.second == null })
    }

    @Test
    fun authPauseIsDurableAndClearsWhenCredentialChanges() = runBlocking {
        val clock = Clock()
        val transport1 = FakeTransport { RawResponse(401, """{"code":"invalid_api_key"}""", null) }
        val client1 = client(transport1, clock, writeKey = "key-one")
        client1.track("evt", options = CallOptions(messageId = "m-auth"))
        client1.flush()
        assertEquals(1, client1.queuedCount())
        assertEquals(1, transport1.requests.size)
        val fp = db!!.queueDao().getMeta("auth_pause_fingerprint")!!.value
        assertTrue(fp.length == 64)
        assertFalse(fp.contains("key-one"))
        // Same credential remains paused with no network request.
        client1.flush()
        assertEquals(1, transport1.requests.size)

        val transport2 = FakeTransport {
            RawResponse(
                202,
                """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-auth","status":"accepted","code":null}],"errors":[]}""",
                null,
            )
        }
        val client2 = client(transport2, clock, writeKey = "key-two", databaseProvider = { db!! })
        val result = client2.flush()
        assertEquals(1, result.sent)
        assertEquals(1, transport2.requests.size)
        assertEquals(0, client2.queuedCount())
    }

    @Test
    fun retryAfterPauseIsDurableAcrossClients() = runBlocking {
        val clock = Clock()
        val transport1 = FakeTransport { RawResponse(429, """{"code":"rate_limited"}""", 2) }
        val client1 = client(transport1, clock)
        client1.track("evt", options = CallOptions(messageId = "m-429"))
        client1.flush()
        assertEquals(1, client1.queuedCount())
        assertEquals(1, transport1.requests.size)
        client1.flush()
        assertEquals(1, transport1.requests.size)

        val transport2 = FakeTransport {
            RawResponse(
                202,
                """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-429","status":"accepted","code":null}],"errors":[]}""",
                null,
            )
        }
        val client2 = client(transport2, clock, databaseProvider = { db!! })
        client2.flush()
        assertEquals(0, transport2.requests.size)
        clock.now += 3_000
        val result = client2.flush()
        assertEquals(1, result.sent)
        assertEquals(1, transport2.requests.size)
    }

    @Test
    fun payloadTooLargeSplitsBatchAndPersistsSmallerLimit() = runBlocking {
        val clock = Clock()
        val transport = FakeTransport { req ->
            val body = req.bodyJson ?: ""
            if (body.contains("m-1") && body.contains("m-2")) {
                RawResponse(413, """{"code":"payload_too_large"}""", null)
            } else {
                val id = if (body.contains("m-1")) "m-1" else "m-2"
                RawResponse(
                    202,
                    """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"$id","status":"accepted","code":null}],"errors":[]}""",
                    null,
                )
            }
        }
        val client = client(transport, clock)
        client.track("a", options = CallOptions(messageId = "m-1", timestamp = "2026-12-30T00:00:00Z"))
        client.track("b", options = CallOptions(messageId = "m-2", timestamp = "2026-12-30T00:00:00Z"))
        val result = client.flush()
        assertEquals(2, result.sent)
        assertEquals(0, client.queuedCount())
        assertEquals("1", db!!.queueDao().getMeta("batch_limit")!!.value)
        assertEquals(3, transport.requests.size)
    }

    @Test
    fun malformedAcksKeepQueuedRows() = runBlocking {
        val cases = listOf(
            """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":null,"status":"accepted","code":null}],"errors":[]}""",
            """{"request_id":"r","received":1,"accepted":0,"duplicates":1,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"duplicate","code":null}],"errors":[]}""",
            """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"accepted","code":null}],"errors":[{"index":0,"messageId":"m-1","code":"schema_violation"}]}""",
            """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","code":"invalid_payload"}]}""",
            """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-1","status":"rejected","code":"schema_violation"}],"errors":[{"index":0,"messageId":"m-1","field":"a","code":"schema_violation"},{"index":0,"messageId":"m-1","field":"b","code":"invalid_payload"}]}"""
        )
        for (body in cases) {
            val errors = ArrayList<Problem>()
            val transport = FakeTransport { RawResponse(202, body, null) }
            val clock = Clock()
            val client = client(transport, clock) { copy(onError = { p, _ -> errors.add(p) }) }
            client.track("evt", options = CallOptions(messageId = "m-1", timestamp = "2026-12-30T00:00:00Z"))
            val result = client.flush()
            assertEquals(0, result.sent)
            assertEquals(1, result.ambiguous)
            assertEquals(1, client.queuedCount())
            idle()
            assertTrue(errors.any { it.code == "invalid_response" })
            db?.close()
            db = null
        }
    }

    @Test
    fun v2IdConflictIsARejectedItem() = runBlocking {
        val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val transport = FakeTransport {
            RawResponse(
                202,
                """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-idc","status":"rejected","code":"id_conflict"}],"errors":[{"index":0,"messageId":"m-idc","field":"messageId","code":"id_conflict","message":"conflict"}]}""",
                null,
            )
        }
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, e -> errors.add(p to e) }) }
        client.track("evt", options = CallOptions(messageId = "m-idc"))
        val result = client.flush()
        assertEquals(1, result.rejected)
        assertEquals(0, result.sent)
        assertEquals("id_conflict", result.errors.single().code)
        assertEquals(0, client.queuedCount())
        idle()
        val problem = errors.single { it.first.code == "id_conflict" }
        assertTrue(problem.second != null)
    }

    @Test
    fun sourceNamespaceChangeFailsClosedUntilForgetLocalPurges() = runBlocking {
        val errors = ArrayList<Problem>()
        val transport = FakeTransport()
        val clock = Clock()
        val client1 = client(transport, clock) { copy(onError = { p, _ -> errors.add(p) }) }
        assertTrue(client1.identify("u-old", mapOf("plan" to "pro"), CallOptions(messageId = "id-old")) is QueuedAck.Queued)
        client1.consent(ConsentInput(listOf(ConsentGrant("app", "analytics", "revoked"))))
        val oldRow = db!!.queueDao().findByMessageId("test", "id-old")!!
        val oldAnon = Jsons.parseObject(oldRow.envelopeJson)!!["anonymousId"] as String

        val client2 = client(transport, clock, databaseProvider = { db!! }) {
            copy(sourceNamespace = "other", onError = { p, _ -> errors.add(p) })
        }
        assertEquals(QueuedAck.NotQueued("source_mismatch"), client2.track("evt", options = CallOptions(messageId = "m-other")))
        val deniedConsent = client2.consent(ConsentInput(listOf(ConsentGrant("app", "analytics", "granted"))))
        assertFalse(deniedConsent.queued)
        assertEquals("source_mismatch", deniedConsent.reason)
        val flush = client2.flush()
        assertEquals(0, flush.sent)
        assertEquals(0, transport.requests.size)
        client2.reset()
        val stillOld = db!!.queueDao().getIdentity()!!
        assertEquals("u-old", stillOld.userId)
        assertEquals(oldAnon, stillOld.anonymousId)
        assertTrue(db!!.queueDao().allForNamespace("other").isEmpty())
        idle()
        assertTrue(errors.any { it.code == "source_mismatch" })

        val forget = client2.forgetLocal()
        assertTrue(forget.cleared)
        assertEquals("other", db!!.queueDao().getMeta("bound_source")!!.value)
        assertNull(db!!.queueDao().getIdentity()!!.userId)
        assertNotEquals(oldAnon, db!!.queueDao().getIdentity()!!.anonymousId)

        val ack = client2.track("new", options = CallOptions(messageId = "m-other"))
        assertEquals(QueuedAck.Queued("m-other"), ack)
        val newRow = db!!.queueDao().findByMessageId("other", "m-other")!!
        val newEnv = Jsons.parseObject(newRow.envelopeJson)!!
        assertNotEquals(oldAnon, newEnv["anonymousId"])
        assertNull(newEnv["userId"])
    }

    @Test
    fun v2MultiFieldRejectionPreservesFieldErrorsAndSettlesOnce() = runBlocking {
        val reported = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val transport = FakeTransport {
            RawResponse(
                202,
                """{"request_id":"r","received":2,"accepted":1,"duplicates":0,"rejected":1,"receipt_version":2,"results":[{"index":0,"messageId":"m-s1","status":"rejected","code":"schema_violation"},{"index":1,"messageId":"m-s2","status":"accepted","code":null}],"errors":[{"index":0,"messageId":"m-s1","field":"properties.order_id","code":"schema_violation","message":"expected string"},{"index":0,"messageId":"m-s1","field":"properties.total","code":"schema_violation","message":"expected number"}]}""",
                null,
            )
        }
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, e -> reported.add(p to e) }) }
        client.track("order_completed", mapOf("order_id" to 42), CallOptions(messageId = "m-s1"))
        client.track("order_completed", mapOf("order_id" to "o_1", "total" to 3), CallOptions(messageId = "m-s2"))
        val result = client.flush()
        assertEquals(1, result.sent)
        assertEquals(1, result.rejected)
        assertEquals(0, client.queuedCount())
        assertEquals(2, result.errors.size)
        assertEquals(listOf("properties.order_id", "properties.total"), result.errors.map { it.field })
        assertEquals(1, transport.requests.size)
        idle()
        val problem = reported.single().first
        assertEquals("schema_violation", problem.code)
        assertEquals(listOf("properties.order_id", "properties.total"), problem.errors.map { it.field })
        assertTrue(problem.errors.all { it.code == "schema_violation" })
        val retry = client.flush()
        assertEquals(0, retry.sent)
        assertEquals(0, client.queuedCount())
        assertEquals(1, transport.requests.size)
    }

    @Test
    fun v1MultiFieldRejectionPreservesFieldErrorsAndSettlesOnce() = runBlocking {
        val reported = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val transport = FakeTransport {
            RawResponse(
                202,
                """{"request_id":"r","received":1,"accepted":0,"duplicates":0,"rejected":1,"errors":[{"index":0,"messageId":"m-v1","field":"properties.order_id","code":"schema_violation","message":"expected string"},{"index":0,"messageId":"m-v1","field":"properties.total","code":"schema_violation","message":"expected number"}]}""",
                null,
            )
        }
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, e -> reported.add(p to e) }) }
        client.track("order_completed", mapOf("order_id" to 42), CallOptions(messageId = "m-v1"))
        val result = client.flush()
        assertEquals(0, result.sent)
        assertEquals(1, result.rejected)
        assertEquals(2, result.errors.size)
        assertEquals(0, client.queuedCount())
        assertEquals(1, transport.requests.size)
        idle()
        val problem = reported.single().first
        assertEquals("schema_violation", problem.code)
        assertEquals(listOf("properties.order_id", "properties.total"), problem.errors.map { it.field })
        val retry = client.flush()
        assertEquals(0, retry.rejected)
        assertEquals(0, client.queuedCount())
        assertEquals(1, transport.requests.size)
    }

    @Test
    fun wholeBatch409IsAmbiguousAndRetainsRowsWithOriginalIds() = runBlocking {
        val duplicateProblem = """{"type":"https://docs.openengage.dev/problems/duplicate_event","title":"duplicate_event","status":409,"code":"duplicate_event","detail":"already accepted"}"""
        val cases = listOf(
            Triple("single duplicate", duplicateProblem, listOf("m-409-s")),
            Triple("multi duplicate", duplicateProblem, listOf("m-409-a", "m-409-b")),
            Triple("empty body", "", listOf("m-409-empty")),
            Triple("malformed body", "{not-json", listOf("m-409-bad-a", "m-409-bad-b")),
            Triple("other conflict", """{"status":409,"code":"other_conflict","title":"conflict"}""", listOf("m-409-other")),
        )
        for ((label, body, ids) in cases) {
            val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
            val transport = FakeTransport { RawResponse(409, body, 3600) }
            val clock = Clock()
            val client = client(transport, clock) { copy(onError = { p, e -> errors.add(p to e) }) }
            for (id in ids) {
                client.track("evt", options = CallOptions(messageId = id, timestamp = "2026-12-30T00:00:00Z"))
            }
            val result = client.flush()
            assertEquals("$label: sent", 0, result.sent)
            assertEquals("$label: duplicates", 0, result.duplicates)
            assertEquals("$label: rejected", 0, result.rejected)
            assertEquals("$label: ambiguous", ids.size, result.ambiguous)
            assertTrue("$label: no batch errors", result.errors.isEmpty())
            assertEquals("$label: rows retained", ids.size, client.queuedCount())
            val rows = db!!.queueDao().allForNamespace("test")
            assertEquals("$label: same messageIds", ids.sorted(), rows.map { it.messageId }.sorted())
            val next = rows.first().nextRetryAtMs
            assertTrue("$label: bounded backoff", next > clock.now && next <= clock.now + 1_200)
            assertEquals("$label: one request", 1, transport.requests.size)
            for (id in ids) {
                assertTrue("$label: request keeps $id", transport.requests.single().bodyJson!!.contains("\"messageId\":\"$id\""))
            }
            idle()
            val problem = errors.single()
            assertEquals("$label: safe code", "invalid_response", problem.first.code)
            assertNull("$label: no envelope", problem.second)
            val again = client.flush()
            assertEquals("$label: backoff blocks retry", 0, again.ambiguous)
            assertEquals("$label: no extra request", 1, transport.requests.size)
            db?.close()
            db = null
        }
    }

    @Test
    fun ambiguousBatch409RecoversViaValid202WithSameMessageIds() = runBlocking {
        val transport = FakeTransport()
        var calls = 0
        transport.handler = {
            calls++
            if (calls == 1) {
                RawResponse(409, """{"status":409,"code":"duplicate_event","title":"duplicate"}""", null)
            } else {
                RawResponse(
                    202,
                    """{"request_id":"r","received":2,"accepted":2,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-rec-1","status":"accepted","code":null},{"index":1,"messageId":"m-rec-2","status":"accepted","code":null}],"errors":[]}""",
                    null,
                )
            }
        }
        val clock = Clock()
        val client = client(transport, clock)
        client.track("evt", options = CallOptions(messageId = "m-rec-1", timestamp = "2026-12-30T00:00:00Z"))
        client.track("evt", options = CallOptions(messageId = "m-rec-2", timestamp = "2026-12-30T00:00:00Z"))
        val first = client.flush()
        assertEquals(0, first.sent)
        assertEquals(2, first.ambiguous)
        assertEquals(2, client.queuedCount())
        assertEquals(listOf("m-rec-1", "m-rec-2"), db!!.queueDao().allForNamespace("test").sortedBy { it.seq }.map { it.messageId })

        clock.now += 2_000
        val second = client.flush()
        assertEquals(2, second.sent)
        assertEquals(0, second.ambiguous)
        assertEquals(0, client.queuedCount())
        assertEquals(2, transport.requests.size)
        val firstBody = transport.requests[0].bodyJson!!
        val secondBody = transport.requests[1].bodyJson!!
        for (id in listOf("m-rec-1", "m-rec-2")) {
            assertTrue(firstBody.contains("\"messageId\":\"$id\""))
            assertTrue(secondBody.contains("\"messageId\":\"$id\""))
        }
        assertEquals("0", db!!.queueDao().getMeta("attempt")!!.value)
    }

    @Test
    fun http200WithValidShapedReceiptIsAmbiguousAndRecoversVia202() = runBlocking {
        val errors = ArrayList<Pair<Problem, QueuedEnvelope?>>()
        val transport = FakeTransport()
        var calls = 0
        transport.handler = {
            calls++
            if (calls == 1) {
                RawResponse(
                    200,
                    """{"request_id":"r","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-200","status":"accepted","code":null}],"errors":[]}""",
                    null,
                )
            } else {
                RawResponse(
                    202,
                    """{"request_id":"r2","received":1,"accepted":1,"duplicates":0,"rejected":0,"receipt_version":2,"results":[{"index":0,"messageId":"m-200","status":"accepted","code":null}],"errors":[]}""",
                    null,
                )
            }
        }
        val clock = Clock()
        val client = client(transport, clock) { copy(onError = { p, e -> errors.add(p to e) }) }
        client.track("evt", options = CallOptions(messageId = "m-200", timestamp = "2026-12-30T00:00:00Z"))
        val first = client.flush()
        assertEquals(0, first.sent)
        assertEquals(0, first.duplicates)
        assertEquals(0, first.rejected)
        assertEquals(1, first.ambiguous)
        assertEquals(1, client.queuedCount())
        assertEquals(listOf("m-200"), db!!.queueDao().allForNamespace("test").map { it.messageId })
        idle()
        val problem = errors.single()
        assertEquals("invalid_response", problem.first.code)
        assertNull(problem.second)

        clock.now += 2_000
        val second = client.flush()
        assertEquals(1, second.sent)
        assertEquals(0, client.queuedCount())
        assertEquals(2, transport.requests.size)
        assertTrue(transport.requests.last().bodyJson!!.contains("\"messageId\":\"m-200\""))
    }

    @Test
    fun conformanceStableMessageIdsAcrossRetryAndRestart() = runBlocking {
        val ids = conformance("ids.json")
        val retries = ids["retries"] as Map<*, *>
        val messageId = retries["messageId"] as String
        val transient = retries["transientResponse"] as Map<*, *>
        val transport = FakeTransport()
        var calls = 0
        transport.handler = {
            calls++
            if (calls == 1) {
                RawResponse(num(transient["status"]).toInt(), Jsons.stringify(transient["body"]), null)
            } else {
                RawResponse(
                    num(retries["receiptStatus"]).toInt(),
                    Jsons.stringify(retries["receipt"]),
                    null,
                )
            }
        }
        val clock = Clock()
        val retryClient = client(transport, clock)
        assertEquals(
            QueuedAck.Queued(messageId),
            retryClient.track(
                retries["event"] as String,
                objMap(retries["properties"]),
                CallOptions(messageId = messageId),
            ),
        )
        val first = retryClient.flush()
        assertEquals(0, first.sent)
        assertEquals(1, first.ambiguous)
        clock.now += num(retries["retryAfterMs"])
        val second = retryClient.flush()
        assertEquals(num(retries["expectedSent"]).toInt(), second.sent)
        val expectedRetryIds = (retries["expectedWireMessageIds"] as List<*>).map { it as String }
        assertEquals(expectedRetryIds, transport.requests.flatMap { wireMessageIds(it) })
        assertEquals(0, retryClient.queuedCount())

        db?.close()
        db = null
        val restart = ids["restart"] as Map<*, *>
        val restartId = restart["messageId"] as String
        val restartClock = Clock()
        val down = FakeTransport().apply { throwIo = true }
        val c1 = client(down, restartClock)
        assertEquals(
            QueuedAck.Queued(restartId),
            c1.track(
                restart["event"] as String,
                objMap(restart["properties"]),
                CallOptions(messageId = restartId),
            ),
        )
        assertEquals(0, c1.flush().sent)
        assertEquals(1, c1.queuedCount())
        c1.shutdown()
        assertEquals(listOf(restartId), db!!.queueDao().allForNamespace("test").map { it.messageId })

        restartClock.now += num(restart["retryAfterMs"])
        val up = FakeTransport {
            RawResponse(
                num(restart["receiptStatus"]).toInt(),
                Jsons.stringify(restart["receipt"]),
                null,
            )
        }
        val c2 = client(up, restartClock, databaseProvider = { db!! })
        val upResult = c2.flush()
        assertEquals(num(restart["expectedSent"]).toInt(), upResult.sent)
        val expectedRestartIds = (restart["expectedWireMessageIds"] as List<*>).map { it as String }
        assertEquals(expectedRestartIds, up.requests.flatMap { wireMessageIds(it) })
        assertEquals(0, c2.queuedCount())
        c2.shutdown()
    }

    @Test
    fun conformanceBufferDurabilityVectors() = runBlocking {
        val v = conformance("durability.json")
        val eviction = v["eviction"] as Map<*, *>
        val dropped = ArrayList<String>()
        val clock = Clock()
        val evictTransport = FakeTransport {
            RawResponse(
                num(eviction["receiptStatus"]).toInt(),
                Jsons.stringify(eviction["receipt"]),
                null,
            )
        }
        val evictClient = client(evictTransport, clock) {
            copy(
                maxQueueEvents = num(eviction["maxEvents"]).toInt(),
                maxQueueBytes = num(eviction["maxBytes"]).toInt(),
                queueFullPolicy = v["policy"] as String,
                onQueueDrop = { env -> dropped.add(env["messageId"] as String? ?: "") },
            )
        }
        for (rawId in eviction["enqueue"] as List<*>) {
            val id = rawId as String
            assertEquals(
                QueuedAck.Queued(id),
                evictClient.track("cap_event", options = CallOptions(messageId = id)),
            )
        }
        idle()
        assertEquals((eviction["dropped"] as List<*>).map { it as String }, dropped)
        val surviving = (eviction["surviving"] as List<*>).map { it as String }
        assertEquals(surviving, db!!.queueDao().allForNamespace("test").map { it.messageId })
        val evictResult = evictClient.flush()
        assertEquals(surviving.size, evictResult.sent)
        assertEquals(surviving, wireMessageIds(evictTransport.requests.single()))

        db?.close()
        db = null
        val shutdown = v["shutdown"] as Map<*, *>
        val shutdownId = shutdown["messageId"] as String
        val sclock = Clock()
        val down = FakeTransport().apply { throwIo = true }
        val s1 = client(down, sclock)
        assertEquals(
            QueuedAck.Queued(shutdownId),
            s1.track(
                shutdown["event"] as String,
                objMap(shutdown["properties"]),
                CallOptions(messageId = shutdownId),
            ),
        )
        assertEquals(0, s1.flush().sent)
        s1.shutdown()
        assertEquals(
            QueuedAck.NotQueued(shutdown["blockedReason"] as String),
            s1.track(shutdown["event"] as String, options = CallOptions(messageId = "after-shutdown")),
        )
        assertEquals(listOf(shutdownId), db!!.queueDao().allForNamespace("test").map { it.messageId })

        sclock.now += 2000
        val up = FakeTransport {
            RawResponse(
                num(shutdown["receiptStatus"]).toInt(),
                Jsons.stringify(shutdown["receipt"]),
                null,
            )
        }
        val s2 = client(up, sclock, databaseProvider = { db!! })
        val result = s2.flush()
        val expectedIds = (shutdown["expectedWireMessageIds"] as List<*>).map { it as String }
        assertEquals(expectedIds.size, result.sent)
        assertEquals(expectedIds, up.requests.flatMap { wireMessageIds(it) })
        assertEquals(0, s2.queuedCount())
        s2.shutdown()
    }

    @Test
    fun backgroundBatch409ReportsSafeCodeAndCountOnly() = runBlocking {
        val errors = ArrayList<Problem>()
        val diagnostics = ArrayList<Pair<String, Int>>()
        val transport = FakeTransport {
            RawResponse(409, """{"status":409,"code":"duplicate_event","title":"duplicate"}""", null)
        }
        val clock = Clock()
        val client = client(transport, clock) {
            copy(
                onError = { p, _ -> errors.add(p) },
                onDiagnostic = { c, n -> diagnostics.add(c to n) },
            )
        }
        client.track("evt", options = CallOptions(messageId = "m-bg-1", timestamp = "2026-12-30T00:00:00Z"))
        client.track("evt", options = CallOptions(messageId = "m-bg-2", timestamp = "2026-12-30T00:00:00Z"))
        val result = client.flushForBackground()
        assertEquals(0, result.sent)
        assertEquals(2, result.ambiguous)
        assertEquals(2, client.queuedCount())
        idle()
        assertTrue(errors.isEmpty())
        assertTrue(diagnostics.contains("invalid_response" to 2))
    }
}

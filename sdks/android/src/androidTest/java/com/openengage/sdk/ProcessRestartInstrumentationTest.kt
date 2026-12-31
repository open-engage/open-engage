package com.openengage.sdk

import android.content.Context
import android.os.Process
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import kotlinx.coroutines.runBlocking
import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

/**
 * A05 device verification: durable Room queue across real process death.
 *
 * Run the three phases as separate instrumentation processes, with
 * `adb shell am force-stop <test package>` on this disposable test app only
 * between phases (see `sdks/android/scripts/verify-disposable-emulator.sh`).
 * Every phase uses a fake transport and synthetic data; no network or live API.
 */
@RunWith(AndroidJUnit4::class)
class ProcessRestartInstrumentationTest {
    private val context: Context = InstrumentationRegistry.getInstrumentation().targetContext
    private val ns = "android-device-test"
    private val identifyId = "a05-identify-1"
    private val orderId = "a05-order-2"
    private val marketingId = "a05-marketing-3"
    private val checkoutId = "a05-checkout-4"
    private val deniedId = "a05-denied-marketing-5"
    private val timestamp = "2026-12-30T00:00:00Z"
    private val manifestFile: File get() = File(context.filesDir, "a05-manifest.json")
    private val requestLogFile: File get() = File(context.filesDir, "a05-delivered-requests.jsonl")

    private fun config() = OpenEngageConfig(
        writeKey = "wk_synthetic_a05",
        apiHost = "http://127.0.0.1:9",
        flushIntervalMs = 600_000,
        flushAt = 100,
        sourceNamespace = ns,
    )

    private class OfflineTransport : HttpTransport {
        val attempts = AtomicInteger(0)
        override fun execute(request: HttpRequest): RawResponse {
            attempts.incrementAndGet()
            throw IOException("synthetic offline")
        }
    }

    private class RecordedRequest(
        val method: String,
        val path: String,
        val receiptVersion: String?,
        val messageIds: List<String>,
    )

    private inner class RecordingTransport(private val logFile: File) : HttpTransport {
        private val counter = AtomicInteger(0)

        override fun execute(request: HttpRequest): RawResponse = synchronized(this) {
            val batch = JSONObject(request.bodyJson ?: "{}").getJSONArray("batch")
            val ids = (0 until batch.length()).map { batch.getJSONObject(it).getString("messageId") }
            val record = JSONObject()
                .put("method", request.method)
                .put("path", request.path)
                .put("receiptVersion", request.headers["X-OpenEngage-Receipt-Version"])
                .put("messageIds", JSONArray(ids))
            appendLine(logFile, record.toString())
            RawResponse(202, acceptedReceipt(ids), null)
        }

        private fun acceptedReceipt(ids: List<String>): String {
            val obj = JSONObject()
            obj.put("request_id", "synthetic-${counter.incrementAndGet()}")
            obj.put("received", ids.size)
            obj.put("accepted", ids.size)
            obj.put("duplicates", 0)
            obj.put("rejected", 0)
            obj.put("receipt_version", 2)
            val results = JSONArray()
            ids.forEachIndexed { index, id ->
                results.put(
                    JSONObject()
                        .put("index", index)
                        .put("messageId", id)
                        .put("status", "accepted")
                        .put("code", JSONObject.NULL),
                )
            }
            obj.put("results", results)
            obj.put("errors", JSONArray())
            return obj.toString()
        }
    }

    private fun resetPriorState() {
        OpenEngage.resetForTests()
        OpenEngageDatabase.resetInstanceForTests()
        context.deleteDatabase(OpenEngageDatabase.DB_NAME)
        context.getSharedPreferences("openengage_identity", Context.MODE_PRIVATE).edit().clear().commit()
        manifestFile.delete()
        requestLogFile.delete()
    }

    private fun writeText(file: File, text: String) {
        FileOutputStream(file, false).use { out ->
            out.write(text.toByteArray(Charsets.UTF_8))
            out.flush()
            out.fd.sync()
        }
    }

    private fun appendLine(file: File, line: String) {
        FileOutputStream(file, true).use { out ->
            out.write((line + "\n").toByteArray(Charsets.UTF_8))
            out.flush()
            out.fd.sync()
        }
    }

    private fun readRequests(): List<RecordedRequest> {
        if (!requestLogFile.exists()) return emptyList()
        return requestLogFile.readLines().filter { it.isNotBlank() }.map { line ->
            val obj = JSONObject(line)
            val arr = obj.getJSONArray("messageIds")
            RecordedRequest(
                method = obj.getString("method"),
                path = obj.getString("path"),
                receiptVersion = obj.optString("receiptVersion").ifEmpty { null },
                messageIds = (0 until arr.length()).map { arr.getString(it) },
            )
        }
    }

    private fun stringList(obj: JSONObject, key: String): List<String> {
        val arr = obj.getJSONArray(key)
        return (0 until arr.length()).map { arr.getString(it) }
    }

    private fun loadManifest(): JSONObject = JSONObject(manifestFile.readText(Charsets.UTF_8))

    @Test
    fun phase1EnqueueOfflineAndRevoke() = runBlocking {
        resetPriorState()
        OpenEngageDatabase.resetInstanceForTests()
        val offline = OfflineTransport()
        val client = OpenEngageClient(context, config(), offline)

        val grant = client.consent(
            ConsentInput(
                listOf(
                    ConsentGrant("app", "analytics", "granted"),
                    ConsentGrant("email", "marketing", "granted"),
                ),
            ),
        )
        assertTrue("consent must persist locally", grant.queued && grant.local)
        assertEquals("requires_backend", grant.serverSync)

        assertEquals(
            QueuedAck.Queued(identifyId),
            client.identify(
                "user_a05_synthetic",
                mapOf("tier" to "synthetic"),
                CallOptions(messageId = identifyId, timestamp = timestamp),
            ),
        )
        assertEquals(
            QueuedAck.Queued(orderId),
            client.track(
                "order_completed",
                mapOf("order" to "synthetic-order-1"),
                CallOptions(messageId = orderId, timestamp = timestamp),
            ),
        )
        assertEquals(
            QueuedAck.Queued(marketingId),
            client.track(
                "campaign_opened",
                mapOf("campaign" to "synthetic"),
                CallOptions(messageId = marketingId, purpose = "marketing", channel = "email", timestamp = timestamp),
            ),
        )

        val revoke = client.consent(ConsentInput(listOf(ConsentGrant("email", "marketing", "revoked"))))
        assertTrue("revocation must persist locally", revoke.queued && revoke.local)
        assertEquals(
            QueuedAck.NotQueued("consent_denied"),
            client.track(
                "promo_clicked",
                options = CallOptions(messageId = deniedId, purpose = "marketing", channel = "email", timestamp = timestamp),
            ),
        )
        assertEquals(
            QueuedAck.Queued(checkoutId),
            client.track(
                "checkout_started",
                mapOf("cart" to "synthetic-cart"),
                CallOptions(messageId = checkoutId, timestamp = timestamp),
            ),
        )

        val offlineFlush = client.flush()
        assertEquals(0, offlineFlush.sent)
        assertEquals(0, offlineFlush.rejected)
        assertEquals(0, offlineFlush.duplicates)
        assertEquals(1, offlineFlush.blocked)
        assertEquals(3, offlineFlush.deferred)
        assertTrue("offline transport must be attempted", offline.attempts.get() >= 1)

        val rows = OpenEngageDatabase.get(context).queueDao().allForNamespace(ns)
        assertEquals(listOf(identifyId, orderId, marketingId, checkoutId), rows.map { it.messageId })
        assertEquals("blocked_consent", rows.first { it.messageId == marketingId }.state)
        assertEquals(
            setOf(identifyId, orderId, checkoutId),
            rows.filter { it.state == "ready" }.map { it.messageId }.toSet(),
        )

        val manifest = JSONObject()
            .put("version", 1)
            .put("phase1Pid", Process.myPid())
            .put("deliveredExpected", JSONArray(listOf(identifyId, orderId, checkoutId)))
            .put("blockedExpected", JSONArray(listOf(marketingId)))
            .put("deniedNotQueued", JSONArray(listOf(deniedId)))
        writeText(manifestFile, manifest.toString())
    }

    @Test
    fun phase2RelaunchFlushesSameIdsOnceInOrder() = runBlocking {
        val manifest = loadManifest()
        assertNotEquals("relaunch must be a new process", manifest.getInt("phase1Pid"), Process.myPid())
        val expected = stringList(manifest, "deliveredExpected")
        val blocked = stringList(manifest, "blockedExpected")
        val denied = stringList(manifest, "deniedNotQueued")

        val client = OpenEngageClient(context, config(), RecordingTransport(requestLogFile))

        // Prior revocation survives process death.
        assertEquals(
            QueuedAck.NotQueued("consent_denied"),
            client.track(
                "promo_after_restart",
                options = CallOptions(messageId = deniedId, purpose = "marketing", channel = "email", timestamp = timestamp),
            ),
        )

        var result = client.flush()
        val deadline = System.currentTimeMillis() + 30_000L
        while (result.deferred > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(500)
            result = client.flush()
        }
        assertEquals(0, result.ambiguous)
        assertEquals(0, result.rejected)
        assertTrue(result.errors.isEmpty())

        val rows = OpenEngageDatabase.get(context).queueDao().allForNamespace(ns)
        assertEquals(blocked.sorted(), rows.map { it.messageId }.sorted())
        assertTrue("only revoked-purpose row may remain", rows.all { it.state == "blocked_consent" })

        val requests = readRequests()
        assertEquals("expected identify batch + analytics batch", 2, requests.size)
        assertEquals(listOf(identifyId), requests[0].messageIds)
        assertEquals(listOf(orderId, checkoutId), requests[1].messageIds)
        requests.forEach { request ->
            assertEquals("POST", request.method)
            assertEquals("/v1/batch", request.path)
            assertEquals("2", request.receiptVersion)
        }
        val delivered = requests.flatMap { it.messageIds }
        assertEquals("same IDs once in order", expected, delivered)
        assertEquals("no duplicate sends", delivered.size, delivered.toSet().size)
        assertTrue("revoked marketing row never sent", delivered.none { it in blocked || it in denied })

        val logLength = requestLogFile.length()
        val again = client.flush()
        assertEquals(0, again.sent)
        assertEquals(1, again.blocked)
        assertEquals("blocked row must stay queued and unsent", logLength, requestLogFile.length())

        manifest.put("phase2Pid", Process.myPid())
        writeText(manifestFile, manifest.toString())
    }

    @Test
    fun phase3RelaunchKeepsRevocationBlockedAndSendsNothing() = runBlocking {
        val manifest = loadManifest()
        assertNotEquals("phase 3 must be a new process", manifest.getInt("phase1Pid"), Process.myPid())
        assertNotEquals("phase 3 must be a new process after phase 2", manifest.getInt("phase2Pid"), Process.myPid())
        val expected = stringList(manifest, "deliveredExpected")
        val blocked = stringList(manifest, "blockedExpected")

        val before = readRequests()
        assertEquals(expected, before.flatMap { it.messageIds })

        val client = OpenEngageClient(context, config(), RecordingTransport(requestLogFile))
        assertEquals(
            QueuedAck.NotQueued("consent_denied"),
            client.track(
                "promo_after_second_restart",
                options = CallOptions(messageId = "a05-denied-marketing-6", purpose = "marketing", channel = "email", timestamp = timestamp),
            ),
        )

        val result = client.flush()
        assertEquals(0, result.sent)
        assertEquals(0, result.rejected)
        assertEquals(1, result.blocked)
        assertEquals("no new network request after restart", 2, readRequests().size)

        val rows = OpenEngageDatabase.get(context).queueDao().allForNamespace(ns)
        assertEquals(blocked.sorted(), rows.map { it.messageId }.sorted())
        assertTrue(rows.all { it.state == "blocked_consent" })
    }
}

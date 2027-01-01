import XCTest
@testable import OpenEngageSDK

struct OfflineError: Error {}

func makeEntry(messageId: String, type: String = "track", seq: Int = 0,
               nowMs: Int64 = 1_000) -> StoredEntry {
    let envelope: [String: Any] = [
        "type": type,
        "event": "ev_" + messageId,
        "properties": [String: Any](),
        "messageId": messageId,
        "anonymousId": "anon_legacy",
        "timestamp": "2026-01-01T00:00:00Z",
        "context": ["library": ["name": "openengage-ios", "version": "0.2.0"]],
    ]
    let json = (try? Jsons.stringify(envelope)) ?? "{}"
    return StoredEntry(
        seq: seq, messageId: messageId, type: type, envelope: envelope, json: json,
        byteLen: json.utf8.count, enqueuedAtMs: nowMs, occurredAtMs: nowMs,
        firstAttemptAtMs: nil, attempts: 0, nextRetryAtMs: 0, state: "persisted",
        blockedReason: nil, leaseOwner: nil, leaseToken: nil, leaseExpiresAtMs: 0,
        epoch: 0, userId: nil, purpose: nil, channel: nil, consentVersion: 0, migrated: false
    )
}

func v2Response(ids: [String], statuses: [(String, String?)],
                errors: [[String: Any]] = []) -> RawResponse {
    var results: [[String: Any]] = []
    var accepted = 0, duplicates = 0, rejected = 0
    for (i, id) in ids.enumerated() {
        let st = statuses[i]
        results.append([
            "index": i, "messageId": id, "status": st.0,
            "code": st.1.map { $0 as Any } ?? NSNull(),
        ])
        switch st.0 {
        case "accepted": accepted += 1
        case "duplicate": duplicates += 1
        default: rejected += 1
        }
    }
    let body: [String: Any] = [
        "request_id": "r1", "received": ids.count, "accepted": accepted,
        "duplicates": duplicates, "rejected": rejected, "receipt_version": 2,
        "results": results, "errors": errors,
    ]
    let data = try! JSONSerialization.data(withJSONObject: body)
    return RawResponse(status: 202, bodyText: String(data: data, encoding: .utf8)!)
}

func v1Response(ids: Int, accepted: Int, duplicates: Int, rejected: Int,
                errors: [[String: Any]] = []) -> RawResponse {
    let body: [String: Any] = [
        "request_id": "r1", "received": ids, "accepted": accepted,
        "duplicates": duplicates, "rejected": rejected, "errors": errors,
    ]
    let data = try! JSONSerialization.data(withJSONObject: body)
    return RawResponse(status: 202, bodyText: String(data: data, encoding: .utf8)!)
}

final class FakeTransport: HTTPTransport, @unchecked Sendable {
    struct Request {
        let path: String
        let method: String
        let body: Data
        let useBackground: Bool
        let headers: [String: String]
        let taskToken: String?
    }

    private let lock = NSLock()
    private var script: [Result<RawResponse, Error>]
    private var recorded: [Request] = []
    private var bgResults: [TransportBackgroundResult] = []
    private var bgActiveTokens: Set<String> = []
    private var bgHandler: (() -> Void)?
    private var bgHandlerCalls = 0

    init(script: [Result<RawResponse, Error>] = []) { self.script = script }

    var requests: [Request] { lock.withLock { recorded } }

    var backgroundHandlerCalls: Int { lock.withLock { bgHandlerCalls } }

    func setBackgroundResults(_ results: [TransportBackgroundResult]) {
        lock.withLock { bgResults = results }
    }

    func setActiveBackgroundTokens(_ tokens: Set<String>) {
        lock.withLock { bgActiveTokens = tokens }
    }

    func fireBackgroundEvents() {
        let handler = lock.withLock { () -> (() -> Void)? in
            let h = bgHandler
            bgHandler = nil
            return h
        }
        handler?()
    }

    private func defaultResponseLocked(_ body: Data) -> RawResponse {
        if let obj = Jsons.parseObject(data: body),
           let batch = obj["batch"] as? [[String: Any]] {
            let ids = batch.compactMap { $0["messageId"] as? String }
            return v2Response(ids: ids, statuses: Array(repeating: ("accepted", nil), count: ids.count))
        }
        return RawResponse(status: 200, bodyText: "{}")
    }

    private func nextLocked(_ req: Request) throws -> RawResponse {
        recorded.append(req)
        if script.isEmpty { return defaultResponseLocked(req.body) }
        return try script.removeFirst().get()
    }

    func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse {
        try await post(path: path, body: body, headers: [:], useBackground: useBackground, taskToken: nil)
    }

    func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse {
        let req = Request(path: path, method: method, body: body ?? Data(),
                          useBackground: useBackground, headers: [:], taskToken: nil)
        return try lock.withLock { try nextLocked(req) }
    }

    func post(path: String, body: Data, headers: [String: String],
              useBackground: Bool, taskToken: String?) async throws -> RawResponse {
        let req = Request(path: path, method: "POST", body: body,
                          useBackground: useBackground, headers: headers, taskToken: taskToken)
        return try lock.withLock { try nextLocked(req) }
    }

    func prepareBackgroundRecovery() async -> Set<String> {
        lock.withLock { bgActiveTokens }
    }

    func takeCompletedBackgroundResults() -> [TransportBackgroundResult] {
        lock.withLock {
            let r = bgResults
            bgResults = []
            return r
        }
    }

    func handleBackgroundEvents(completionHandler: @escaping () -> Void) {
        lock.withLock {
            bgHandler = completionHandler
            bgHandlerCalls += 1
        }
    }

    func bodyJSON(_ index: Int) -> [String: Any] {
        let reqs = requests
        guard reqs.indices.contains(index) else { return [:] }
        return Jsons.parseObject(data: reqs[index].body) ?? [:]
    }

    func batchEnvelopes(_ index: Int) -> [[String: Any]] {
        (bodyJSON(index)["batch"] as? [[String: Any]]) ?? []
    }
}

@MainActor
final class OpenEngageSDKTests: XCTestCase {
    var tempDir: URL!
    var clock = Date(timeIntervalSince1970: 1_767_225_600)

    override func setUp() {
        super.setUp()
        tempDir = FileManager.default.temporaryDirectory
            .appendingPathComponent("OpenEngageTests-\(UUID().uuidString)", isDirectory: true)
        clock = Date(timeIntervalSince1970: 1_767_225_600)
    }

    override func tearDown() {
        try? FileManager.default.removeItem(at: tempDir)
        super.tearDown()
    }

    private func baseConfig() -> OpenEngageConfig {
        var config = OpenEngageConfig(writeKey: "oe_test_secret")
        config.flushAt = 250
        config.flushIntervalMs = 600_000
        return config
    }

    private func makeClient(transport: HTTPTransport, config: OpenEngageConfig? = nil,
                            directory: URL? = nil, store: QueueStore? = nil) -> OpenEngageClient {
        let cfg = config ?? baseConfig()
        return OpenEngageClient(
            config: cfg, directoryURL: directory ?? tempDir, transport: transport,
            now: { [weak self] in self?.clock ?? Date(timeIntervalSince1970: 1_767_225_600) },
            storeOverride: store)
    }

    private func wireFixture() throws -> [String: Any] {
        let root = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let data = try Data(contentsOf: root.appendingPathComponent("crates/contracts/fixtures/wire.json"))
        return try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
    }

    private func fixtureText(_ object: [String: Any]) throws -> String {
        try Jsons.stringify(object)
    }

    private func conformanceFixture(_ name: String) throws -> [String: Any] {
        let root = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let data = try Data(contentsOf: root.appendingPathComponent("sdks/conformance/\(name)"))
        return try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
    }

    // ------------------------------------------------------------ core

    func testPureLogic() {
        let id = Uuids.uuidv7(now: clock)
        XCTAssertEqual(id.count, 36)
        XCTAssertEqual(String(id[id.index(id.startIndex, offsetBy: 14)]), "7")
        XCTAssertTrue(Uuids.anonymousId(now: clock).hasPrefix("anon_"))
        XCTAssertEqual(Backoff.delayMs(attempt: 0, jitter: 0), 1000)
        XCTAssertEqual(Backoff.delayMs(attempt: 1, jitter: 0), 2000)
        XCTAssertEqual(Backoff.delayMs(attempt: 20, jitter: 200), 60_200)
    }

    func testOfflinePersistenceSurvivesRelaunchFIFOWithV2Header() async {
        let down = FakeTransport(script: [.failure(OfflineError())])
        let c1 = makeClient(transport: down)
        _ = await c1.track(event: "ev_one", options: CallOptions(messageId: "r1"))
        _ = await c1.track(event: "ev_two", options: CallOptions(messageId: "r2"))
        _ = await c1.track(event: "ev_three", options: CallOptions(messageId: "r3"))
        let downResult = await c1.flush()
        XCTAssertEqual(downResult.sent, 0)
        await c1.shutdown()

        clock = clock.addingTimeInterval(2)
        let up = FakeTransport()
        let c2 = makeClient(transport: up)
        let result = await c2.flush()
        XCTAssertEqual(result.sent, 3)
        XCTAssertEqual(up.requests.count, 1)
        XCTAssertEqual(up.requests[0].headers["X-OpenEngage-Receipt-Version"], "2")
        let batch = up.batchEnvelopes(0)
        XCTAssertEqual(batch.compactMap { $0["messageId"] as? String }, ["r1", "r2", "r3"])
        let library = ((batch.first?["context"] as? [String: Any])?["library"] as? [String: Any]) ?? [:]
        XCTAssertEqual(library["name"] as? String, "openengage-ios")
        XCTAssertEqual(library["version"] as? String, "0.2.0")
        _ = await c2.flush()
        XCTAssertEqual(up.requests.count, 1)
        await c2.shutdown()
    }

    func testMigrationFromLegacyJSONLAndIdentity() async throws {
        try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
        let env1: [String: Any] = [
            "type": "track", "event": "legacy1", "properties": [String: Any](),
            "anonymousId": "anon_legacy", "messageId": "good1",
            "timestamp": Jsons.nowIsoZ(clock),
            "context": ["library": ["name": "openengage-ios", "version": "0.1.0"]],
        ]
        let env2: [String: Any] = [
            "type": "track", "event": "legacy2", "properties": [String: Any](),
            "anonymousId": "anon_legacy", "messageId": "good2",
            "timestamp": Jsons.nowIsoZ(clock),
            "context": ["library": ["name": "openengage-ios", "version": "0.1.0"]],
        ]
        var legacy = try Jsons.stringify(["seq": 1, "envelope": env1]) + "\n"
        legacy += try Jsons.stringify(["seq": 2, "envelope": env2]) + "\n"
        legacy += "{\"seq\":99,\"envelope\":{\"type\":\"trunc"
        let queueURL = tempDir.appendingPathComponent("queue-v1.jsonl")
        let identityURL = tempDir.appendingPathComponent("identity-v1.json")
        try legacy.write(to: queueURL, atomically: true, encoding: .utf8)
        let identity: [String: Any] = [
            "userId": "u_legacy", "traits": ["plan": "pro"],
            "anonymousId": "anon_legacy",
            "consentGrants": [[
                "channel": "email", "purpose": "marketing", "status": "granted",
            ]],
        ]
        try Jsons.stringify(identity).write(to: identityURL, atomically: true, encoding: .utf8)

        var codes: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in codes.append(p.code) }
        let transport = FakeTransport()
        let c = makeClient(transport: transport, config: config)
        XCTAssertEqual(codes, ["storage_corrupt"])
        XCTAssertFalse(FileManager.default.fileExists(atPath: queueURL.path))
        XCTAssertFalse(FileManager.default.fileExists(atPath: identityURL.path))
        XCTAssertTrue(FileManager.default.fileExists(atPath: tempDir.appendingPathComponent("openengage-v2.sqlite").path))

        // Migrated consent gates new events by purpose.
        let denied = await c.track(event: "blocked", options: CallOptions(messageId: "new0", purpose: "analytics", channel: "email"))
        XCTAssertEqual(denied, .notQueued(reason: "consent_denied"))
        let newAck = await c.track(event: "new", options: CallOptions(messageId: "new1", purpose: "marketing", channel: "email"))
        XCTAssertEqual(newAck, .queued(messageId: "new1"))

        let result = await c.flush()
        XCTAssertEqual(result.sent, 3)
        let batch = transport.batchEnvelopes(0)
        XCTAssertEqual(batch.compactMap { $0["messageId"] as? String }, ["good1", "good2", "new1"])
        let newEnv = batch.first { ($0["messageId"] as? String) == "new1" }
        XCTAssertEqual(newEnv?["userId"] as? String, "u_legacy")
        XCTAssertEqual(newEnv?["anonymousId"] as? String, "anon_legacy")
        await c.shutdown()
    }

    func testFailedMigrationLeavesLegacyFileUntouched() async throws {
        try FileManager.default.createDirectory(at: tempDir, withIntermediateDirectories: true)
        // Existing row at seq 1 makes the legacy seq-1 insert fail verification.
        let seed = QueueStore(directory: tempDir)
        try seed.open()
        _ = try seed.append(entry: makeEntry(messageId: "existing", seq: 1,
                                             nowMs: Int64(clock.timeIntervalSince1970 * 1000)),
                            identityUpdate: nil, policy: "drop-oldest",
                            maxEvents: 100, maxBytes: 1_000_000)
        seed.close()

        let env: [String: Any] = [
            "type": "track", "event": "legacy", "properties": [String: Any](),
            "anonymousId": "anon_legacy", "messageId": "legacy1",
            "timestamp": Jsons.nowIsoZ(clock),
        ]
        let queueURL = tempDir.appendingPathComponent("queue-v1.jsonl")
        let line = try Jsons.stringify(["seq": 1, "envelope": env]) + "\n"
        try line.write(to: queueURL, atomically: true, encoding: .utf8)

        var codes: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in codes.append(p.code) }
        let c = makeClient(transport: FakeTransport(), config: config)
        XCTAssertTrue(codes.contains("storage_corrupt"))
        XCTAssertTrue(FileManager.default.fileExists(atPath: queueURL.path))
        let snapshot = try QueueStore(directory: tempDir).loadSnapshot()
        XCTAssertEqual(snapshot.entries.map { $0.messageId }, ["existing"])
        await c.shutdown()
    }

    func testTruthfulStorageFailureRollbackAndAmbiguousAfterCommit() async throws {
        let store = QueueStore(directory: tempDir)
        var errors: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in errors.append(p.code) }
        let client = makeClient(transport: FakeTransport(), config: config, store: store)

        store.simulateBeforeCommitError = { throw StorageError.query("disk full") }
        let failed = await client.track(event: "lost", options: CallOptions(messageId: "m1"))
        XCTAssertEqual(failed, .notQueued(reason: "storage_failed"))
        XCTAssertEqual(try store.countEntries(), 0)
        XCTAssertTrue(errors.contains("storage_failed"))

        store.simulateBeforeCommitError = nil
        let ok = await client.track(event: "ok", options: CallOptions(messageId: "m1"))
        XCTAssertEqual(ok, .queued(messageId: "m1"))
        XCTAssertEqual(try store.countEntries(), 1)

        store.simulateAfterCommitError = { throw StorageError.query("ambiguous") }
        let ambiguous = await client.track(event: "after", options: CallOptions(messageId: "m2"))
        XCTAssertEqual(ambiguous, .queued(messageId: "m2"))
        XCTAssertEqual(try store.countEntries(), 2)
        store.simulateAfterCommitError = nil
        await client.shutdown()
    }

    func testStorageUnavailableAtInitFailsClosed() async throws {
        let store = QueueStore(directory: tempDir)
        store.simulateOpenFailure = true
        var errors: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in errors.append(p.code) }
        let client = makeClient(transport: FakeTransport(), config: config, store: store)
        let ack = await client.track(event: "ev", options: CallOptions(messageId: "m1"))
        XCTAssertEqual(ack, .notQueued(reason: "storage_failed"))
        XCTAssertTrue(errors.contains("storage_unavailable"))
        let result = await client.flush()
        XCTAssertEqual(result.sent, 0)
        await client.shutdown()
    }

    func testIdConflictAndDuplicateSamePayload() async throws {
        var errors: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in errors.append(p.code) }
        let store = QueueStore(directory: tempDir)
        let client = makeClient(transport: FakeTransport(), config: config, store: store)
        let first = await client.track(event: "same", options: CallOptions(messageId: "id1"))
        XCTAssertEqual(first, .queued(messageId: "id1"))
        let duplicate = await client.track(event: "same", options: CallOptions(messageId: "id1"))
        XCTAssertEqual(duplicate, .queued(messageId: "id1"))
        XCTAssertEqual(try store.countEntries(), 1)
        let conflict = await client.track(event: "other", options: CallOptions(messageId: "id1"))
        XCTAssertEqual(conflict, .notQueued(reason: "id_conflict"))
        XCTAssertEqual(try store.countEntries(), 1)
        XCTAssertTrue(errors.contains("id_conflict"))
        await client.shutdown()
    }

    func testQueuePoliciesAndPayloadLimit() async throws {
        var rejectsConfig = baseConfig()
        rejectsConfig.maxQueueEvents = 2
        rejectsConfig.queueFullPolicy = "reject"
        let rejectClient = makeClient(transport: FakeTransport(), config: rejectsConfig)
        _ = await rejectClient.track(event: "a", options: CallOptions(messageId: "a"))
        _ = await rejectClient.track(event: "b", options: CallOptions(messageId: "b"))
        let full = await rejectClient.track(event: "c", options: CallOptions(messageId: "c"))
        XCTAssertEqual(full, .notQueued(reason: "queue_full"))
        await rejectClient.shutdown()

        let dropDir = tempDir.appendingPathComponent("drop", isDirectory: true)
        var dropConfig = baseConfig()
        dropConfig.maxQueueEvents = 2
        dropConfig.queueFullPolicy = "drop-oldest"
        var dropped: [String] = []
        dropConfig.onQueueDrop = { env in dropped.append(env["messageId"] as? String ?? "") }
        let dropClient = makeClient(transport: FakeTransport(), config: dropConfig, directory: dropDir)
        _ = await dropClient.track(event: "a", options: CallOptions(messageId: "a"))
        _ = await dropClient.track(event: "b", options: CallOptions(messageId: "b"))
        _ = await dropClient.track(event: "c", options: CallOptions(messageId: "c"))
        XCTAssertEqual(dropped, ["a"])
        XCTAssertEqual(dropClient.droppedCount, 1)
        let snap = try QueueStore(directory: dropDir).loadSnapshot()
        XCTAssertEqual(snap.entries.map { $0.messageId }, ["b", "c"])

        let big = String(repeating: "x", count: 40_000)
        var bigErrors: [String] = []
        dropConfig.onError = { p, _ in bigErrors.append(p.code) }
        let bigClient = makeClient(transport: FakeTransport(), config: dropConfig,
                                   directory: tempDir.appendingPathComponent("big", isDirectory: true))
        let tooLarge = await bigClient.track(event: "big", properties: ["x": big],
                                             options: CallOptions(messageId: "big"))
        XCTAssertEqual(tooLarge, .notQueued(reason: "payload_too_large"))
        XCTAssertTrue(bigErrors.contains("payload_too_large"))
        await dropClient.shutdown()
        await bigClient.shutdown()
    }

    func testShutdownStopsNewAcceptanceAndKeepsPending() async {
        let client = makeClient(transport: FakeTransport())
        _ = await client.track(event: "before", options: CallOptions(messageId: "p1"))
        await client.shutdown()
        let after = await client.track(event: "after", options: CallOptions(messageId: "p2"))
        XCTAssertEqual(after, .notQueued(reason: "shutdown"))
        let up = FakeTransport()
        let relaunch = makeClient(transport: up)
        let result = await relaunch.flush()
        XCTAssertEqual(result.sent, 1)
        XCTAssertEqual(up.batchEnvelopes(0).compactMap { $0["messageId"] as? String }, ["p1"])
        await relaunch.shutdown()
    }

    // --------------------------------------------------------- leases

    func testLeaseExpiryCrashRecoveryAndOldLeaseCannotDelete() throws {
        let store = QueueStore(directory: tempDir)
        try store.open()
        _ = try store.append(entry: makeEntry(messageId: "lease1"), identityUpdate: nil,
                             policy: "drop-oldest", maxEvents: 100, maxBytes: 1_000_000)
        let first = try store.claimBatch(now: 1_000, leaseOwner: "old", leaseToken: "tok-old",
                                         leaseMs: 1_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 10)
        XCTAssertEqual(first.count, 1)
        XCTAssertEqual(first[0].firstAttemptAtMs, 1_000)

        let early = try store.claimBatch(now: 1_500, leaseOwner: "new", leaseToken: "tok-new",
                                         leaseMs: 1_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 10)
        XCTAssertTrue(early.isEmpty)

        let reclaimed = try store.claimBatch(now: 2_001, leaseOwner: "new", leaseToken: "tok-new",
                                             leaseMs: 1_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 10)
        XCTAssertEqual(reclaimed.count, 1)
        XCTAssertEqual(reclaimed[0].messageId, "lease1")
        XCTAssertEqual(reclaimed[0].firstAttemptAtMs, 1_000)
        XCTAssertEqual(reclaimed[0].attempts, 2)

        let oldDelete = try store.complete(token: "tok-old", entries: reclaimed)
        XCTAssertEqual(oldDelete, 0)
        XCTAssertEqual(try store.countEntries(), 1)
        // Exact IDs and exact active token are both required; mismatch never
        // deletes or releases the newer lease.
        XCTAssertEqual(try store.complete(token: "tok-new", messageIds: ["wrong-id"]), 0)
        XCTAssertEqual(try store.complete(token: "tok-old", messageIds: ["lease1"]), 0)
        XCTAssertEqual(try store.release(token: "tok-old", messageIds: ["lease1"], nextRetryAtMs: 0), 0)
        XCTAssertEqual(try store.release(token: "tok-new", entries: [makeEntry(messageId: "lease1", seq: reclaimed[0].seq + 99)],
                                         nextRetryAtMs: 0), 0)
        XCTAssertEqual(try store.countEntries(), 1)
        XCTAssertEqual(try store.allEntries().first?.state, "in_flight")
        XCTAssertEqual(try store.complete(token: "tok-new", messageIds: ["lease1"]), 1)
        XCTAssertEqual(try store.countEntries(), 0)

        // Active background tokens keep their lease; stale owners are released.
        _ = try store.append(entry: makeEntry(messageId: "active"), identityUpdate: nil,
                             policy: "drop-oldest", maxEvents: 100, maxBytes: 1_000_000)
        _ = try store.append(entry: makeEntry(messageId: "stale"), identityUpdate: nil,
                             policy: "drop-oldest", maxEvents: 100, maxBytes: 1_000_000)
        let claimed = try store.claimBatch(now: 5_000, leaseOwner: "old", leaseToken: "keep",
                                           leaseMs: 10_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 100)
        XCTAssertEqual(claimed.count, 2)
        XCTAssertEqual(try store.releaseStaleLeases(currentOwner: "other", activeTokens: ["keep"]), 0)
        XCTAssertEqual(try store.complete(token: "keep", entries: claimed), 2)

        _ = try store.append(entry: makeEntry(messageId: "stale2"), identityUpdate: nil,
                             policy: "drop-oldest", maxEvents: 100, maxBytes: 1_000_000)
        _ = try store.claimBatch(now: 6_000, leaseOwner: "old", leaseToken: "old2",
                                 leaseMs: 10_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 100)
        XCTAssertEqual(try store.releaseStaleLeases(currentOwner: "other", activeTokens: []), 1)
        let retried = try store.claimBatch(now: 6_001, leaseOwner: "other", leaseToken: "new2",
                                           leaseMs: 10_000, maxEvents: 10, maxBytes: 1_000_000, maxSeq: 100)
        XCTAssertEqual(retried.map { $0.messageId }, ["stale2"])
    }

    // -------------------------------------------------------- receipts

    func testReceiptValidatorSharedFixturesAndStrictCases() throws {
        let fixture = try wireFixture()
        let receiptsV2 = try XCTUnwrap(fixture["receipts_v2"] as? [String: Any])
        let messageIds = try XCTUnwrap(receiptsV2["message_ids"] as? [String])
        let partial = try XCTUnwrap(receiptsV2["partial"] as? [String: Any])
        let verdict = try XCTUnwrap(ReceiptValidator.validate(
            bodyText: try fixtureText(partial), submittedMessageIds: messageIds))
        XCTAssertTrue(verdict.isV2)
        XCTAssertEqual(verdict.accepted, 2)
        XCTAssertEqual(verdict.duplicates, 1)
        XCTAssertEqual(verdict.rejected, 1)
        XCTAssertEqual(verdict.statuses.count, 4)
        XCTAssertEqual(verdict.statuses[1].status, "accepted")
        XCTAssertEqual(verdict.statuses[1].code, "identity_quarantined")
        XCTAssertEqual(verdict.statuses[2].status, "duplicate")
        XCTAssertEqual(verdict.statuses[2].code, "duplicate_event")
        XCTAssertEqual(verdict.statuses[3].status, "rejected")
        XCTAssertEqual(verdict.statuses[3].code, "schema_violation")

        let invalidIndex = try XCTUnwrap(receiptsV2["invalid_index"] as? [String: Any])
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(invalidIndex), submittedMessageIds: messageIds))
        let invalidId = try XCTUnwrap(receiptsV2["invalid_id"] as? [String: Any])
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(invalidId), submittedMessageIds: messageIds))

        let receiptsV1 = try XCTUnwrap(fixture["receipts"] as? [String: Any])
        let v1Partial = try XCTUnwrap(receiptsV1["partial"] as? [String: Any])
        let v1Verdict = try XCTUnwrap(ReceiptValidator.validate(
            bodyText: try fixtureText(v1Partial), submittedMessageIds: ["p0", "p1", "p2"]))
        XCTAssertFalse(v1Verdict.isV2)
        XCTAssertEqual(v1Verdict.accepted, 1)
        XCTAssertEqual(v1Verdict.duplicates, 1)
        XCTAssertEqual(v1Verdict.rejected, 1)
        let v1Invalid = try XCTUnwrap(receiptsV1["invalid_total"] as? [String: Any])
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(v1Invalid), submittedMessageIds: ["p0", "p1"]))

        // Strict v2 mutations.
        let ids = ["a", "b"]
        let validV2: [String: Any] = [
            "received": 2, "accepted": 1, "duplicates": 0, "rejected": 1,
            "receipt_version": 2, "errors": [[
                "index": 1, "messageId": "b", "code": "schema_violation",
                "field": "properties.price", "message": "bad",
            ]],
            "results": [
                ["index": 0, "messageId": "a", "status": "accepted", "code": NSNull()],
                ["index": 1, "messageId": "b", "status": "rejected", "code": "schema_violation"],
            ],
        ]
        XCTAssertNotNil(ReceiptValidator.validate(bodyText: try fixtureText(validV2), submittedMessageIds: ids))

        func mutated(_ change: (inout [String: Any]) -> Void) throws -> [String: Any] {
            var copy = validV2
            change(&copy)
            return copy
        }
        // null result ID, missing code key, wrong duplicate code, wrong version type
        let nullId = try mutated { obj in
            var results = obj["results"] as! [[String: Any]]
            results[0]["messageId"] = NSNull()
            obj["results"] = results
        }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(nullId), submittedMessageIds: ids))
        let missingCode = try mutated { obj in
            var results = obj["results"] as! [[String: Any]]
            results[0].removeValue(forKey: "code")
            obj["results"] = results
        }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(missingCode), submittedMessageIds: ids))
        let duplicateReceipt: [String: Any] = [
            "received": 2, "accepted": 1, "duplicates": 1, "rejected": 0,
            "receipt_version": 2, "errors": [["index": 1, "messageId": "b", "code": "duplicate_event"]],
            "results": [
                ["index": 0, "messageId": "a", "status": "accepted", "code": NSNull()],
                ["index": 1, "messageId": "b", "status": "duplicate", "code": "duplicate_event"],
            ],
        ]
        XCTAssertNotNil(ReceiptValidator.validate(bodyText: try fixtureText(duplicateReceipt), submittedMessageIds: ids))
        let badDuplicate = try mutated { obj in
            var results = obj["results"] as! [[String: Any]]
            results[1] = ["index": 1, "messageId": "b", "status": "duplicate", "code": NSNull()]
            obj["results"] = results
            obj["accepted"] = 1; obj["duplicates"] = 1; obj["rejected"] = 0
            obj["errors"] = []
        }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(badDuplicate), submittedMessageIds: ids))
        let stringVersion = try mutated { obj in obj["receipt_version"] = "2" }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(stringVersion), submittedMessageIds: ids))
        let wrongErrorMessageId = try mutated { obj in
            var errors = obj["errors"] as! [[String: Any]]
            errors[0]["messageId"] = "wrong"
            obj["errors"] = errors
        }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(wrongErrorMessageId), submittedMessageIds: ids))
        let contradictoryAcceptedError = try mutated { obj in
            var results = obj["results"] as! [[String: Any]]
            results[0]["status"] = "accepted"
            results[1] = ["index": 1, "messageId": "b", "status": "accepted", "code": NSNull()]
            obj["results"] = results
            obj["accepted"] = 2; obj["rejected"] = 0
            obj["errors"] = [["index": 0, "messageId": "a", "code": "schema_violation"]]
        }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(contradictoryAcceptedError), submittedMessageIds: ids))
        let extraVersion = try mutated { obj in obj["receipt_version"] = 1 }
        XCTAssertNil(ReceiptValidator.validate(bodyText: try fixtureText(extraVersion), submittedMessageIds: ids))
    }

    func testMultiFieldRejectionSettlesOnceBothVersions() async throws {
        // v2: two field errors share one rejected index/code.
        let errors: [[String: Any]] = [
            ["index": 1, "messageId": "b", "code": "schema_violation",
             "field": "properties.price", "message": "expected number"],
            ["index": 1, "messageId": "b", "code": "schema_violation",
             "field": "properties.currency", "message": "required"],
        ]
        let verdict = try XCTUnwrap(ReceiptValidator.validate(
            bodyText: try fixtureText([
                "received": 2, "accepted": 1, "duplicates": 0, "rejected": 1,
                "receipt_version": 2, "errors": errors,
                "results": [
                    ["index": 0, "messageId": "a", "status": "accepted", "code": NSNull()],
                    ["index": 1, "messageId": "b", "status": "rejected", "code": "schema_violation"],
                ],
            ]), submittedMessageIds: ["a", "b"]))
        XCTAssertEqual(verdict.errors.count, 2)
        XCTAssertEqual(verdict.errors.map { $0.field }, ["properties.price", "properties.currency"])

        var reported: [(String, [FieldError])] = []
        var config = baseConfig()
        config.onError = { p, env in
            reported.append((env?["messageId"] as? String ?? "", p.errors))
        }
        let t2 = FakeTransport(script: [.success(v2Response(
            ids: ["a", "b"], statuses: [("accepted", nil), ("rejected", "schema_violation")], errors: errors))])
        let c2 = makeClient(transport: t2, config: config)
        _ = await c2.track(event: "a", options: CallOptions(messageId: "a"))
        _ = await c2.track(event: "b", options: CallOptions(messageId: "b"))
        let r2 = await c2.flush()
        XCTAssertEqual(r2.sent, 1)
        XCTAssertEqual(r2.rejected, 1)
        XCTAssertEqual(t2.requests.count, 1)
        XCTAssertEqual(reported.count, 1)
        XCTAssertEqual(reported[0].0, "b")
        XCTAssertEqual(reported[0].1.map { $0.field }, ["properties.price", "properties.currency"])
        let left2 = try QueueStore(directory: tempDir).countEntries()
        XCTAssertEqual(left2, 0)
        await c2.shutdown()

        // v1: same multi-field shape is valid and settled once.
        let v1Dir = tempDir.appendingPathComponent("v1", isDirectory: true)
        let v1Errors: [[String: Any]] = [
            ["index": 1, "messageId": "b", "code": "schema_violation",
             "field": "properties.price", "message": "expected number"],
            ["index": 1, "messageId": "b", "code": "schema_violation",
             "field": "properties.currency", "message": "required"],
        ]
        let v1Verdict = try XCTUnwrap(ReceiptValidator.validate(
            bodyText: try fixtureText(["received": 2, "accepted": 1, "duplicates": 0,
                                      "rejected": 1, "errors": v1Errors]),
            submittedMessageIds: ["a", "b"]))
        XCTAssertFalse(v1Verdict.isV2)
        XCTAssertEqual(v1Verdict.errors.count, 2)
        var v1Reported: [(String, [FieldError])] = []
        config.onError = { p, env in
            v1Reported.append((env?["messageId"] as? String ?? "", p.errors))
        }
        let t1 = FakeTransport(script: [.success(RawResponse(
            status: 202,
            bodyText: try Jsons.stringify(["request_id": "r", "received": 2, "accepted": 1,
                                           "duplicates": 0, "rejected": 1, "errors": v1Errors])))])
        let c1 = makeClient(transport: t1, config: config, directory: v1Dir)
        _ = await c1.track(event: "a", options: CallOptions(messageId: "a"))
        _ = await c1.track(event: "b", options: CallOptions(messageId: "b"))
        let r1 = await c1.flush()
        XCTAssertEqual(r1.sent, 1)
        XCTAssertEqual(r1.rejected, 1)
        XCTAssertEqual(t1.requests.count, 1)
        XCTAssertEqual(v1Reported.count, 1)
        XCTAssertEqual(v1Reported[0].0, "b")
        XCTAssertEqual(v1Reported[0].1.map { $0.field }, ["properties.price", "properties.currency"])
        XCTAssertEqual(try QueueStore(directory: v1Dir).countEntries(), 0)
        await c1.shutdown()
    }

    func testInvalidReceiptRetainsRowsSameIdsAndCodeOnlyError() async throws {
        var errors: [(String, QueuedEnvelope?)] = []
        var config = baseConfig()
        config.onError = { p, env in errors.append((p.code, env)) }
        let t = FakeTransport(script: [
            .success(RawResponse(status: 202, bodyText: "{}")),
            .success(RawResponse(status: 202, bodyText: try Jsons.stringify([
                "received": 1, "accepted": 1, "duplicates": 0, "rejected": 0,
                "receipt_version": 2, "errors": [],
                "results": [["index": 0, "messageId": "wrong", "status": "accepted", "code": NSNull()]],
            ]))),
        ])
        let c = makeClient(transport: t, config: config)
        _ = await c.track(event: "ev", options: CallOptions(messageId: "keep"))
        let first = await c.flush()
        XCTAssertEqual(first.sent, 0)
        XCTAssertEqual(first.deferred, 1)
        XCTAssertTrue(errors.contains { $0.0 == "invalid_response" && $0.1 == nil })

        clock = clock.addingTimeInterval(3)
        let second = await c.flush()
        XCTAssertEqual(second.sent, 0)
        clock = clock.addingTimeInterval(5)
        let third = await c.flush()
        XCTAssertEqual(third.sent, 1)
        XCTAssertEqual(t.requests.count, 3)
        for i in 0..<3 {
            XCTAssertEqual(t.batchEnvelopes(i).compactMap { $0["messageId"] as? String }, ["keep"])
            XCTAssertEqual(t.requests[i].headers["X-OpenEngage-Receipt-Version"], "2")
        }
        await c.shutdown()
    }

    func testV1FallbackValidAcceptedInvalidTotalsRetained() async throws {
        let t = FakeTransport(script: [
            .success(RawResponse(status: 202, bodyText: try Jsons.stringify([
                "request_id": "r", "received": 2, "accepted": 1, "duplicates": 0,
                "rejected": 0, "errors": [],
            ]))),
            .success(RawResponse(status: 202, bodyText: try Jsons.stringify([
                "request_id": "r", "received": 2, "accepted": 1, "duplicates": 1,
                "rejected": 0, "errors": [],
            ]))),
        ])
        let c = makeClient(transport: t)
        _ = await c.track(event: "e1", options: CallOptions(messageId: "p0"))
        _ = await c.track(event: "e2", options: CallOptions(messageId: "p1"))
        let bad = await c.flush()
        XCTAssertEqual(bad.sent, 0)
        XCTAssertEqual(bad.deferred, 2)
        clock = clock.addingTimeInterval(3)
        let good = await c.flush()
        XCTAssertEqual(good.sent, 1)
        XCTAssertEqual(good.duplicates, 1)
        XCTAssertEqual(t.requests.count, 2)
        XCTAssertEqual(t.batchEnvelopes(1).compactMap { $0["messageId"] as? String }, ["p0", "p1"])
        await c.shutdown()
    }

    func testV2PartialIdentityQuarantinedAcceptedWarning() async throws {
        var codes: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in codes.append(p.code) }
        let errors: [[String: Any]] = [
            ["index": 0, "messageId": "q1", "code": "identity_quarantined",
             "field": "", "message": "quarantined"],
            ["index": 1, "messageId": "q2", "code": "duplicate_event",
             "field": "messageId", "message": "dup"],
        ]
        let t = FakeTransport(script: [.success(v2Response(
            ids: ["q1", "q2"],
            statuses: [("accepted", "identity_quarantined"), ("duplicate", "duplicate_event")],
            errors: errors))])
        let c = makeClient(transport: t, config: config)
        _ = await c.track(event: "e1", options: CallOptions(messageId: "q1"))
        _ = await c.track(event: "e2", options: CallOptions(messageId: "q2"))
        let result = await c.flush()
        XCTAssertEqual(result.sent, 1)
        XCTAssertEqual(result.duplicates, 1)
        XCTAssertEqual(result.rejected, 0)
        XCTAssertTrue(codes.contains("identity_quarantined"))
        XCTAssertEqual(try QueueStore(directory: tempDir).countEntries(), 0)
        await c.shutdown()
    }

    func testBatch409NeverConfirmsMultiItemBatch() async throws {
        let baseClock = clock
        let idsMulti = ["a", "b"]
        let idsSingle = ["only"]
        let conflictBody = try Jsons.stringify([
            "code": "duplicate_event", "status": 409, "title": "duplicate",
            "detail": "", "type": "t", "instance": "", "request_id": "", "errors": [],
        ])
        let receipt200 = v2Response(ids: idsMulti,
                                    statuses: [("accepted", nil), ("accepted", nil)])
        let cases: [(String, [String], RawResponse)] = [
            ("single-409-duplicate", idsSingle,
             RawResponse(status: 409, bodyText: conflictBody)),
            ("multi-409-duplicate", idsMulti,
             RawResponse(status: 409, bodyText: conflictBody)),
            ("empty-409", idsMulti, RawResponse(status: 409, bodyText: "")),
            ("malformed-409", idsMulti, RawResponse(status: 409, bodyText: "not-json")),
            ("other-conflict-409", idsMulti,
             RawResponse(status: 409, bodyText: try Jsons.stringify(["code": "idempotency_in_progress"]))),
            ("200-valid-shaped-receipt", idsMulti,
             RawResponse(status: 200, bodyText: receipt200.bodyText)),
            ("204-empty", idsSingle, RawResponse(status: 204, bodyText: "")),
        ]
        for (name, ids, response) in cases {
            clock = baseClock
            let dir = tempDir.appendingPathComponent("ambiguous-\(name)", isDirectory: true)
            var errors: [(Problem, QueuedEnvelope?)] = []
            var config = baseConfig()
            config.onError = { p, env in errors.append((p, env)) }
            let t = FakeTransport(script: [
                .success(response),
                .success(v2Response(ids: ids,
                                    statuses: Array(repeating: ("accepted", nil), count: ids.count))),
            ])
            let c = makeClient(transport: t, config: config, directory: dir)
            for id in ids {
                _ = await c.track(event: "ev", options: CallOptions(messageId: id))
            }
            let first = await c.flush()
            XCTAssertEqual(first.sent, 0, name)
            XCTAssertEqual(first.duplicates, 0, name)
            XCTAssertEqual(first.rejected, 0, name)
            XCTAssertEqual(first.deferred, ids.count, name)
            XCTAssertEqual(t.requests.count, 1, name)
            let diagnostic = errors.filter { $0.0.code == "invalid_response" }
            XCTAssertEqual(diagnostic.count, 1, name)
            XCTAssertEqual(diagnostic.first?.0.status, response.status, name)
            XCTAssertNil(diagnostic.first?.1, name)
            XCTAssertFalse(errors.contains { $0.0.code == "duplicate_event" }, name)
            let snap = try QueueStore(directory: dir, apiHost: config.apiHost).loadSnapshot()
            XCTAssertEqual(snap.entries.map { $0.messageId }, ids, name)
            XCTAssertTrue(snap.entries.allSatisfy { $0.state == "retry_wait" }, name)

            let immediate = await c.flush()
            XCTAssertEqual(immediate.sent, 0, name)
            XCTAssertEqual(t.requests.count, 1, name)
            clock = clock.addingTimeInterval(4)
            let recovered = await c.flush()
            XCTAssertEqual(recovered.sent, ids.count, name)
            XCTAssertEqual(t.requests.count, 2, name)
            XCTAssertEqual(t.batchEnvelopes(1).compactMap { $0["messageId"] as? String }, ids, name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config.apiHost).countEntries(), 0, name)
            await c.shutdown()
        }
    }

    // ---------------------------------------------------------- budgets

    func testRetryBudgetExhaustionVsUnattemptedTTLAndClockBackwards() async throws {
        var errors: [(String, QueuedEnvelope?)] = []
        var dropped: [String] = []
        var config = baseConfig()
        config.retryBudgetMs = 60_000
        config.retrySafetyMarginMs = 5_000
        config.unattemptedTtlMs = 3_600_000
        config.onError = { p, env in errors.append((p.code, env)) }
        config.onQueueDrop = { env in dropped.append(env["messageId"] as? String ?? "") }
        let t = FakeTransport(script: [
            .failure(OfflineError()),
            .failure(OfflineError()),
        ])
        let store = QueueStore(directory: tempDir)
        let c = makeClient(transport: t, config: config, store: store)
        _ = await c.track(event: "budget", options: CallOptions(messageId: "b1"))
        let r1 = await c.flush()
        XCTAssertEqual(r1.sent, 0)
        XCTAssertEqual(t.requests.count, 1)

        // Clock moving backwards does not reset firstAttemptAt.
        clock = clock.addingTimeInterval(-0.3)
        clock = clock.addingTimeInterval(2.0)
        let r2 = await c.flush()
        XCTAssertEqual(r2.sent, 0)
        let entries = try store.allEntries()
        XCTAssertEqual(entries.count, 1)
        XCTAssertEqual(entries[0].attempts, 2)
        let firstAttempt = try XCTUnwrap(entries[0].firstAttemptAtMs)
        XCTAssertEqual(firstAttempt, 1_767_225_600_000)

        // Deadline = firstAttempt + 60s - 5s.
        clock = Date(timeIntervalSince1970: TimeInterval(firstAttempt) / 1000 + 55)
        let r3 = await c.flush()
        XCTAssertEqual(r3.sent, 0)
        XCTAssertEqual(t.requests.count, 2) // no request after budget exhaustion
        XCTAssertTrue(errors.contains { $0.0 == "retry_budget_exhausted" && $0.1 == nil })
        XCTAssertTrue(dropped.contains("b1"))
        XCTAssertEqual(c.droppedCount, 1)
        XCTAssertEqual(try store.countEntries(), 0)
        await c.shutdown()

        // Unattempted TTL is distinct: attempted row older than TTL survives.
        let ttlDir = tempDir.appendingPathComponent("ttl", isDirectory: true)
        var ttlConfig = baseConfig()
        ttlConfig.unattemptedTtlMs = 3_600_000
        ttlConfig.retryBudgetMs = 24 * 3_600_000
        ttlConfig.retrySafetyMarginMs = 0
        var ttlErrors: [String] = []
        ttlConfig.onError = { p, _ in ttlErrors.append(p.code) }
        let ttlTransport = FakeTransport(script: [.failure(OfflineError())])
        let cTtl = makeClient(transport: ttlTransport, config: ttlConfig, directory: ttlDir)
        _ = await cTtl.track(event: "attempted", options: CallOptions(messageId: "ttl1"))
        _ = await cTtl.flush()
        clock = clock.addingTimeInterval(7_200) // > TTL, same attempt budget
        let ttlResult = await cTtl.flush()
        XCTAssertEqual(ttlResult.sent, 1)
        XCTAssertFalse(ttlErrors.contains("queue_expired"))
        await cTtl.shutdown()

        // Never-attempted stale row expires with queue_expired.
        let staleDir = tempDir.appendingPathComponent("stale", isDirectory: true)
        var staleConfig = baseConfig()
        staleConfig.unattemptedTtlMs = 3_600_000
        var staleErrors: [(String, QueuedEnvelope?)] = []
        staleConfig.onError = { p, env in staleErrors.append((p.code, env)) }
        let cStale = makeClient(transport: FakeTransport(), config: staleConfig, directory: staleDir)
        let old = Jsons.nowIsoZ(clock.addingTimeInterval(-7_200))
        _ = await cStale.track(event: "old", options: CallOptions(messageId: "old1", timestamp: old))
        _ = await cStale.track(event: "new", options: CallOptions(messageId: "new1"))
        XCTAssertTrue(staleErrors.contains { $0.0 == "queue_expired" && $0.1 == nil })
        let snap = try QueueStore(directory: staleDir).loadSnapshot()
        XCTAssertEqual(snap.entries.map { $0.messageId }, ["new1"])
        await cStale.shutdown()
    }

    // --------------------------------------------------- conformance

    func testConformanceBackoffRetryAfterAndBudgets() throws {
        let v = try conformanceFixture("backoff.json")
        let jitterMax = try XCTUnwrap((v["jitterMs"] as? [String: Any])?["max"] as? Int)
        XCTAssertEqual(jitterMax, 200)
        for item in try XCTUnwrap(v["delay"] as? [[String: Any]]) {
            let attempt = try XCTUnwrap(item["attempt"] as? Int)
            let minMs = try XCTUnwrap(item["minMs"] as? Int)
            let maxMs = try XCTUnwrap(item["maxMs"] as? Int)
            XCTAssertEqual(item["baseMs"] as? Int, minMs)
            XCTAssertEqual(Backoff.delayMs(attempt: attempt, jitter: 0), minMs)
            XCTAssertEqual(Backoff.delayMs(attempt: attempt, jitter: jitterMax), maxMs)
            XCTAssertEqual(Backoff.delayMs(attempt: attempt, jitter: 9_999), maxMs)
        }
        for item in try XCTUnwrap(v["jitterCases"] as? [[String: Any]]) {
            let attempt = try XCTUnwrap(item["attempt"] as? Int)
            let jitter = try XCTUnwrap(item["jitterMs"] as? Int)
            XCTAssertEqual(Backoff.delayMs(attempt: attempt, jitter: jitter),
                           try XCTUnwrap(item["delayMs"] as? Int))
        }
        for item in try XCTUnwrap(v["retryAfter"] as? [[String: Any]]) {
            let header = item["header"] as? String
            let parsed = header.flatMap { URLSessionTransport.parseRetryAfter($0) }
            let expected = Int64(try XCTUnwrap(item["delaySeconds"] as? Int))
            XCTAssertEqual(Backoff.retryAfterSeconds(parsed: parsed), expected,
                           "header \(String(describing: header))")
        }
        let budgets = try XCTUnwrap(v["budgets"] as? [String: Any])
        let cfg = baseConfig()
        XCTAssertEqual(cfg.retryBudgetMs, Int64(try XCTUnwrap(budgets["dedupeWindowMs"] as? Int)))
        XCTAssertEqual(cfg.retrySafetyMarginMs, Int64(try XCTUnwrap(budgets["safetyMarginMs"] as? Int)))
        XCTAssertEqual(cfg.retryBudgetMs - cfg.retrySafetyMarginMs,
                       Int64(try XCTUnwrap(budgets["ambiguousWindowMs"] as? Int)))
        XCTAssertEqual(cfg.unattemptedTtlMs, Int64(try XCTUnwrap(budgets["unattemptedTtlMs"] as? Int)))

        let durability = try conformanceFixture("durability.json")
        let defaults = try XCTUnwrap(durability["defaults"] as? [String: Any])
        let defaultConfig = OpenEngageConfig(writeKey: "k")
        XCTAssertEqual(defaultConfig.maxQueueEvents, defaults["maxQueueEvents"] as? Int)
        XCTAssertEqual(defaultConfig.maxQueueBytes, defaults["maxQueueBytes"] as? Int)
        XCTAssertEqual(defaultConfig.retryBudgetMs, Int64(try XCTUnwrap(defaults["retryBudgetMs"] as? Int)))
        XCTAssertEqual(defaultConfig.retrySafetyMarginMs,
                       Int64(try XCTUnwrap(defaults["retrySafetyMarginMs"] as? Int)))
        XCTAssertEqual(defaultConfig.unattemptedTtlMs,
                       Int64(try XCTUnwrap(defaults["unattemptedTtlMs"] as? Int)))
    }

    func testConformanceReceiptVectors() throws {
        let v = try conformanceFixture("receipts.json")
        for item in try XCTUnwrap(v["cases"] as? [[String: Any]]) {
            let name = try XCTUnwrap(item["name"] as? String)
            let submitted = try XCTUnwrap(item["submitted"] as? [String])
            let response = try XCTUnwrap(item["response"] as? [String: Any])
            let bodyText = try fixtureText(response)
            let verdict = ReceiptValidator.validate(bodyText: bodyText, submittedMessageIds: submitted)
            if !(item["valid"] as? Bool ?? false) {
                XCTAssertNil(verdict, name)
                continue
            }
            let valid = try XCTUnwrap(verdict, name)
            XCTAssertEqual(valid.isV2, (item["version"] as? Int) == 2, name)
            XCTAssertEqual(valid.accepted, item["accepted"] as? Int, name)
            XCTAssertEqual(valid.duplicates, item["duplicates"] as? Int, name)
            XCTAssertEqual(valid.rejected, item["rejected"] as? Int, name)
            if let statuses = item["statuses"] as? [[String: Any]] {
                XCTAssertEqual(valid.statuses.count, statuses.count, name)
                for (i, expected) in statuses.enumerated() {
                    XCTAssertEqual(valid.statuses[i].status, expected["status"] as? String,
                                   "\(name) status \(i)")
                    XCTAssertEqual(valid.statuses[i].code, expected["code"] as? String,
                                   "\(name) code \(i)")
                }
            }
        }
    }

    func testConformanceStableMessageIdsAcrossRetryAndRestart() async throws {
        let ids = try conformanceFixture("ids.json")
        let retries = try XCTUnwrap(ids["retries"] as? [String: Any])
        let messageId = try XCTUnwrap(retries["messageId"] as? String)
        let transient = try XCTUnwrap(retries["transientResponse"] as? [String: Any])
        let transientBody = try fixtureText(try XCTUnwrap(transient["body"] as? [String: Any]))
        let retryTransport = FakeTransport(script: [
            .success(RawResponse(status: transient["status"] as? Int ?? 0, bodyText: transientBody)),
            .success(RawResponse(status: retries["receiptStatus"] as? Int ?? 0,
                                 bodyText: try fixtureText(try XCTUnwrap(retries["receipt"] as? [String: Any])))),
        ])
        let retryClient = makeClient(transport: retryTransport)
        _ = await retryClient.track(event: retries["event"] as? String ?? "event",
                                    properties: retries["properties"] as? [String: Any] ?? [:],
                                    options: CallOptions(messageId: messageId))
        let first = await retryClient.flush()
        XCTAssertEqual(first.sent, 0)
        clock = clock.addingTimeInterval(TimeInterval(retries["retryAfterMs"] as? Int ?? 0) / 1000)
        let second = await retryClient.flush()
        XCTAssertEqual(second.sent, retries["expectedSent"] as? Int)
        let retryExpected = try XCTUnwrap(retries["expectedWireMessageIds"] as? [String])
        XCTAssertEqual(retryTransport.requests.count, retryExpected.count)
        for (i, expected) in retryExpected.enumerated() {
            XCTAssertEqual(retryTransport.batchEnvelopes(i).compactMap { $0["messageId"] as? String },
                           [expected])
        }
        await retryClient.shutdown()

        let restart = try XCTUnwrap(ids["restart"] as? [String: Any])
        let restartId = try XCTUnwrap(restart["messageId"] as? String)
        let restartDir = tempDir.appendingPathComponent("conformance-restart", isDirectory: true)
        let down = FakeTransport(script: [.failure(OfflineError())])
        let c1 = makeClient(transport: down, directory: restartDir)
        _ = await c1.track(event: restart["event"] as? String ?? "event",
                           properties: restart["properties"] as? [String: Any] ?? [:],
                           options: CallOptions(messageId: restartId))
        let downResult = await c1.flush()
        XCTAssertEqual(downResult.sent, 0)
        await c1.shutdown()

        clock = clock.addingTimeInterval(TimeInterval(restart["retryAfterMs"] as? Int ?? 0) / 1000)
        let up = FakeTransport(script: [
            .success(RawResponse(status: restart["receiptStatus"] as? Int ?? 0,
                                 bodyText: try fixtureText(try XCTUnwrap(restart["receipt"] as? [String: Any])))),
        ])
        let c2 = makeClient(transport: up, directory: restartDir)
        let upResult = await c2.flush()
        XCTAssertEqual(upResult.sent, restart["expectedSent"] as? Int)
        XCTAssertEqual(up.batchEnvelopes(0).compactMap { $0["messageId"] as? String },
                       try XCTUnwrap(restart["expectedWireMessageIds"] as? [String]))
        _ = await c2.flush()
        XCTAssertEqual(up.requests.count, 1)
        await c2.shutdown()
    }

    func testConformanceBufferDurabilityVectors() async throws {
        let v = try conformanceFixture("durability.json")
        let eviction = try XCTUnwrap(v["eviction"] as? [String: Any])
        var evictConfig = baseConfig()
        evictConfig.maxQueueEvents = try XCTUnwrap(eviction["maxEvents"] as? Int)
        evictConfig.maxQueueBytes = try XCTUnwrap(eviction["maxBytes"] as? Int)
        let policy = try XCTUnwrap(v["policy"] as? String)
        evictConfig.queueFullPolicy = policy.replacingOccurrences(of: "_", with: "-")
        var dropped: [String] = []
        evictConfig.onQueueDrop = { env in dropped.append(env["messageId"] as? String ?? "") }
        let evictDir = tempDir.appendingPathComponent("conformance-evict", isDirectory: true)
        let evictTransport = FakeTransport(script: [
            .success(RawResponse(status: eviction["receiptStatus"] as? Int ?? 0,
                                 bodyText: try fixtureText(try XCTUnwrap(eviction["receipt"] as? [String: Any])))),
        ])
        let evictClient = makeClient(transport: evictTransport, config: evictConfig, directory: evictDir)
        for id in try XCTUnwrap(eviction["enqueue"] as? [String]) {
            _ = await evictClient.track(event: "cap_event", options: CallOptions(messageId: id))
        }
        XCTAssertEqual(dropped, try XCTUnwrap(eviction["dropped"] as? [String]))
        let surviving = try XCTUnwrap(eviction["surviving"] as? [String])
        let flushed = await evictClient.flush()
        XCTAssertEqual(flushed.sent, surviving.count)
        XCTAssertEqual(evictTransport.batchEnvelopes(0).compactMap { $0["messageId"] as? String },
                       surviving)
        await evictClient.shutdown()

        let shutdown = try XCTUnwrap(v["shutdown"] as? [String: Any])
        let shutdownDir = tempDir.appendingPathComponent("conformance-shutdown", isDirectory: true)
        let offline = FakeTransport(script: [.failure(OfflineError())])
        let s1 = makeClient(transport: offline, directory: shutdownDir)
        _ = await s1.track(event: shutdown["event"] as? String ?? "event",
                           properties: shutdown["properties"] as? [String: Any] ?? [:],
                           options: CallOptions(messageId: try XCTUnwrap(shutdown["messageId"] as? String)))
        _ = await s1.flush()
        await s1.shutdown()
        let refused = await s1.track(event: "after", options: CallOptions(messageId: "after-shutdown"))
        XCTAssertEqual(refused, .notQueued(reason: shutdown["blockedReason"] as? String ?? ""))
        clock = clock.addingTimeInterval(2)
        let up = FakeTransport(script: [
            .success(RawResponse(status: shutdown["receiptStatus"] as? Int ?? 0,
                                 bodyText: try fixtureText(try XCTUnwrap(shutdown["receipt"] as? [String: Any])))),
        ])
        let s2 = makeClient(transport: up, directory: shutdownDir)
        let result = await s2.flush()
        let expected = try XCTUnwrap(shutdown["expectedWireMessageIds"] as? [String])
        XCTAssertEqual(result.sent, expected.count)
        XCTAssertEqual(up.batchEnvelopes(0).compactMap { $0["messageId"] as? String }, expected)
        await s2.shutdown()
    }

    // --------------------------------------------------------- consent

    func testConsentLocalOnlyRequiresBackendPersistenceAndRevocation() async throws {
        var errors: [(String, QueuedEnvelope?)] = []
        var dropped: [String] = []
        var config = baseConfig()
        config.onError = { p, env in errors.append((p.code, env)) }
        config.onQueueDrop = { env in dropped.append(env["messageId"] as? String ?? "") }
        let t = FakeTransport()
        let c = makeClient(transport: t, config: config)
        let result = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        XCTAssertTrue(result.queued)
        XCTAssertEqual(result.local, true)
        XCTAssertEqual(result.serverSync, "requires_backend")
        XCTAssertTrue(t.requests.isEmpty)

        let marketing = await c.track(event: "m", options: CallOptions(messageId: "c1", purpose: "marketing", channel: "email"))
        XCTAssertEqual(marketing, .queued(messageId: "c1"))
        let analytics = await c.track(event: "a", options: CallOptions(messageId: "c2", purpose: "analytics", channel: "email"))
        XCTAssertEqual(analytics, .notQueued(reason: "consent_denied"))
        let unknownPurpose = await c.track(event: "u", options: CallOptions(messageId: "c3"))
        XCTAssertEqual(unknownPurpose, .notQueued(reason: "consent_denied"))

        // Persisted across relaunch; still local only.
        await c.shutdown()
        let t2 = FakeTransport()
        let c2 = makeClient(transport: t2, config: config)
        let persisted = await c2.track(event: "m2", options: CallOptions(messageId: "c4", purpose: "marketing", channel: "email"))
        XCTAssertEqual(persisted, .queued(messageId: "c4"))

        // Purpose-specific revocation blocks pending rows before any wire call.
        let revoke = await c2.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "revoked"),
        ]))
        XCTAssertTrue(revoke.queued)
        XCTAssertEqual(revoke.local, true)
        XCTAssertEqual(revoke.serverSync, "requires_backend")
        let after = await c2.track(event: "m3", options: CallOptions(messageId: "c5", purpose: "marketing", channel: "email"))
        XCTAssertEqual(after, .notQueued(reason: "consent_denied"))
        let flush = await c2.flush()
        XCTAssertEqual(flush.sent, 0)
        XCTAssertEqual(flush.blocked, 2)
        XCTAssertTrue(t2.requests.isEmpty)
        XCTAssertTrue(errors.contains { $0.0 == "consent_revoked" && $0.1 == nil })
        XCTAssertTrue(dropped.contains("c1"))
        XCTAssertTrue(dropped.contains("c4"))
        XCTAssertEqual(try QueueStore(directory: tempDir).countEntries(), 0)
        await c2.shutdown()
    }

    func testConsentWriteFailureFailsClosedAndEmptyConsentDoesNotConfigure() async throws {
        let store = QueueStore(directory: tempDir)
        let t = FakeTransport()
        let c = makeClient(transport: t, store: store)
        _ = await c.track(event: "pending", options: CallOptions(messageId: "p1"))
        store.simulateConsentWriteFailure = true
        let failed = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        XCTAssertFalse(failed.queued)
        XCTAssertEqual(failed.reason, "storage_failed")
        XCTAssertEqual(failed.local, false)
        XCTAssertEqual(failed.serverSync, "requires_backend")
        let denied = await c.track(event: "x", options: CallOptions(messageId: "p2", purpose: "marketing", channel: "email"))
        XCTAssertEqual(denied, .notQueued(reason: "consent_denied"))
        let flush = await c.flush()
        XCTAssertEqual(flush.blocked, 1)
        XCTAssertTrue(t.requests.isEmpty)
        await c.shutdown()

        let emptyDir = tempDir.appendingPathComponent("empty", isDirectory: true)
        let cEmpty = makeClient(transport: FakeTransport(), directory: emptyDir)
        let empty = await cEmpty.consent(ConsentInput(grants: []))
        XCTAssertTrue(empty.queued)
        XCTAssertEqual(empty.local, true)
        let allowed = await cEmpty.track(event: "ok", options: CallOptions(messageId: "e1"))
        XCTAssertEqual(allowed, .queued(messageId: "e1"))
        await cEmpty.shutdown()
    }

    // --------------------------------------------------------- identity

    func testResetIsolatesOldQueuedIdentityAndDoesNotInheritGrants() async throws {
        var errors: [String] = []
        var config = baseConfig()
        config.onError = { p, _ in errors.append(p.code) }
        let t = FakeTransport(script: [.failure(OfflineError()), .failure(OfflineError())])
        var sent: [String: [String: Any]] = [:]
        let c = makeClient(transport: t, config: config)
        _ = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        _ = await c.identify(userId: "u1", options: CallOptions(messageId: "id1", purpose: "marketing", channel: "email"))
        _ = await c.track(event: "old", options: CallOptions(messageId: "old-ev", purpose: "marketing", channel: "email"))
        let before = try QueueStore(directory: tempDir).loadSnapshot()
        let oldAnon = try XCTUnwrap(before.identity.anonymousId)

        _ = await c.flush() // id1 fails network
        await c.reset() // best-effort flush fails old-ev; rotates identity
        let afterReset = try QueueStore(directory: tempDir).loadSnapshot()
        XCTAssertNotEqual(afterReset.identity.anonymousId, oldAnon)
        XCTAssertNil(afterReset.identity.userId)
        XCTAssertEqual(afterReset.identity.consentGrants?.contains { ($0["status"] as? String) == "granted" }, false)

        let noInherit = await c.track(event: "n", options: CallOptions(messageId: "new-denied", purpose: "marketing", channel: "email"))
        XCTAssertEqual(noInherit, .notQueued(reason: "consent_denied"))
        _ = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        _ = await c.identify(userId: "u2", options: CallOptions(messageId: "id2", purpose: "marketing", channel: "email"))
        _ = await c.track(event: "new", options: CallOptions(messageId: "new-ev", purpose: "marketing", channel: "email"))
        clock = clock.addingTimeInterval(4)
        let flushed = await c.flush()
        XCTAssertEqual(flushed.sent, 4)
        for batch in t.requests {
            let envelopes = (Jsons.parseObject(data: batch.body)?["batch"] as? [[String: Any]]) ?? []
            for env in envelopes {
                if let id = env["messageId"] as? String { sent[id] = env }
            }
        }
        XCTAssertEqual(sent["old-ev"]?["userId"] as? String, "u1")
        XCTAssertEqual(sent["old-ev"]?["anonymousId"] as? String, oldAnon)
        XCTAssertEqual(sent["new-ev"]?["userId"] as? String, "u2")
        XCTAssertNotEqual(sent["new-ev"]?["anonymousId"] as? String, oldAnon)
        XCTAssertEqual(sent["id1"]?["userId"] as? String, "u1")
        XCTAssertEqual(sent["id2"]?["userId"] as? String, "u2")
        await c.shutdown()
    }

    func testResetRetainsRevocationAndForgetLocalClearsArtifacts() async throws {
        let t = FakeTransport()
        var dropped: [String] = []
        var config = baseConfig()
        config.onQueueDrop = { env in dropped.append(env["messageId"] as? String ?? "") }
        let c = makeClient(transport: t, config: config)
        _ = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        _ = await c.track(event: "old", options: CallOptions(messageId: "old1", purpose: "marketing", channel: "email"))
        _ = await c.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "revoked"),
        ]))
        await c.reset()
        let flush = await c.flush()
        XCTAssertEqual(flush.sent, 0)
        XCTAssertEqual(flush.blocked, 0)
        XCTAssertTrue(t.requests.isEmpty)
        XCTAssertTrue(dropped.contains("old1"))
        XCTAssertEqual(try QueueStore(directory: tempDir).countEntries(), 0)
        await c.shutdown()

        // forgetLocal clears local queue, identity, consent and background artifacts.
        let forgetDir = tempDir.appendingPathComponent("forget", isDirectory: true)
        try FileManager.default.createDirectory(at: forgetDir, withIntermediateDirectories: true)
        let cForget = makeClient(transport: FakeTransport(), directory: forgetDir)
        _ = await cForget.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        _ = await cForget.identify(userId: "u9", options: CallOptions(messageId: "f1"))
        let before = try QueueStore(directory: forgetDir).loadSnapshot()
        let beforeAnon = try XCTUnwrap(before.identity.anonymousId)
        let artifacts = [("background-registry-v1.json", false),
                         ("background-responses/old.json", true),
                         ("background-uploads/old.json", true)]
        for (path, isDir) in artifacts {
            let url = forgetDir.appendingPathComponent(path)
            if isDir {
                try FileManager.default.createDirectory(at: url.deletingLastPathComponent(), withIntermediateDirectories: true)
            }
            try Data("x".utf8).write(to: url)
        }
        let cleared = await cForget.forgetLocal()
        XCTAssertTrue(cleared)
        let after = try QueueStore(directory: forgetDir).loadSnapshot()
        XCTAssertTrue(after.entries.isEmpty)
        XCTAssertNil(after.identity.userId)
        XCTAssertNil(after.identity.consentGrants)
        XCTAssertNotEqual(after.identity.anonymousId, beforeAnon)
        for (path, _) in artifacts {
            XCTAssertFalse(FileManager.default.fileExists(atPath: forgetDir.appendingPathComponent(path).path))
        }
        let allowed = await cForget.track(event: "after", options: CallOptions(messageId: "f2"))
        XCTAssertEqual(allowed, .queued(messageId: "f2"))
        await cForget.shutdown()
    }

    // ------------------------------------------------------- background

    private func nowMs() -> Int64 { Int64(clock.timeIntervalSince1970 * 1000) }

    private func claimForBackground(_ store: QueueStore, token: String,
                                    owner: String = "bg-owner") throws -> [StoredEntry] {
        try store.claimBatch(now: nowMs(), leaseOwner: owner, leaseToken: token,
                             leaseMs: 60_000, maxEvents: 10, maxBytes: 1_000_000,
                             maxSeq: store.maxSeq())
    }

    func testBackgroundRegistryPersistedMappingResponsesAndOrphans() throws {
        let bgDir = tempDir.appendingPathComponent("bg", isDirectory: true)
        let registry = BackgroundTaskRegistry(directory: bgDir)
        let body = try Jsons.data(["batch": [
            ["type": "track", "messageId": "m1", "event": "e"],
            ["type": "track", "messageId": "m2", "event": "e"],
        ]])
        let bodyURL = try registry.writeBody(token: "t1", body: body)
        XCTAssertEqual(registry.messageIds(fromBatchBody: body), ["m1", "m2"])
        try registry.register(token: "t1", messageIds: ["m1", "m2"], bodyPath: bodyURL.path, nowMs: 1)
        registry.setTaskIdentifier(token: "t1", taskIdentifier: 7)
        XCTAssertEqual(registry.reconcile(activeTokens: [], activeTaskIdentifiers: [7]), ["t1"])
        XCTAssertEqual(registry.reconcile(activeTokens: [], activeTaskIdentifiers: []), [])
        let orphan = registry.takeCompletedResult(token: "t1")
        XCTAssertEqual(orphan?.messageIds, ["m1", "m2"])
        XCTAssertEqual(orphan?.error, "background_task_lost")
        XCTAssertNil(registry.takeCompletedResult(token: "t1"))
        XCTAssertFalse(FileManager.default.fileExists(atPath: bodyURL.path))

        // Response persisted before relaunch is recovered by messageIds.
        let body2 = try registry.writeBody(token: "t2", body: try Jsons.data(["batch": [
            ["type": "track", "messageId": "m3", "event": "e"],
        ]]))
        try registry.register(token: "t2", messageIds: ["m3"], bodyPath: body2.path, nowMs: 2)
        registry.storeResponse(token: "t2", response: BackgroundResponseRecord(
            status: 202, bodyText: v2Response(ids: ["m3"], statuses: [("accepted", nil)]).bodyText,
            retryAfterSeconds: nil, error: nil))
        let relaunched = BackgroundTaskRegistry(directory: bgDir)
        let hit = relaunched.takeCompletedResult(token: "t2")
        XCTAssertEqual(hit?.status, 202)
        XCTAssertTrue(hit?.bodyText?.contains("\"receipt_version\"") == true)
        XCTAssertNil(relaunched.takeCompletedResult(token: "t2"))
    }

    func testClientBackgroundEventsRecoveryAndMalformedRetention() async throws {
        let baseClock = clock
        // A valid persisted background 202 settles only rows still leased by
        // the matching token and exact messageIds.
        let bgDir = tempDir.appendingPathComponent("clientbg", isDirectory: true)
        let bgStore = QueueStore(directory: bgDir)
        let t = FakeTransport()
        let c = makeClient(transport: t, directory: bgDir, store: bgStore)
        _ = await c.track(event: "bg", options: CallOptions(messageId: "bg1"))
        let bgToken = "tok-bg"
        let claimed = try claimForBackground(bgStore, token: bgToken)
        XCTAssertEqual(claimed.map { $0.messageId }, ["bg1"])
        t.setActiveBackgroundTokens([bgToken])
        t.setBackgroundResults([TransportBackgroundResult(
            token: bgToken, messageIds: ["bg1"], status: 202,
            bodyText: v2Response(ids: ["bg1"], statuses: [("accepted", nil)]).bodyText)])
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            c.handleBackgroundEvents { continuation.resume() }
            XCTAssertEqual(t.backgroundHandlerCalls, 1)
            t.fireBackgroundEvents()
        }
        XCTAssertEqual(try bgStore.countEntries(), 0)
        XCTAssertTrue(t.requests.isEmpty)
        await c.shutdown()

        // Malformed 202, single/multi 409, empty 409 and 200 with a receipt-shaped
        // body are ambiguous in the background too: retain rows/IDs, back off,
        // emit one safe invalid_response, recover only via a later valid 202.
        let conflictBody = try Jsons.stringify([
            "code": "duplicate_event", "status": 409, "title": "duplicate",
            "detail": "", "type": "t", "instance": "", "request_id": "", "errors": [],
        ])
        let idsMulti = ["b1", "b2"]
        let receipt200 = v2Response(ids: idsMulti,
                                    statuses: [("accepted", nil), ("accepted", nil)])
        let cases: [(String, [String], TransportBackgroundResult)] = [
            ("malformed-202", ["m1"], TransportBackgroundResult(
                token: "tok-malformed", messageIds: ["m1"], status: 202, bodyText: "{}")),
            ("single-409", ["m1"], TransportBackgroundResult(
                token: "tok-single409", messageIds: ["m1"], status: 409, bodyText: conflictBody)),
            ("multi-409", idsMulti, TransportBackgroundResult(
                token: "tok-multi409", messageIds: idsMulti, status: 409, bodyText: conflictBody)),
            ("empty-409", idsMulti, TransportBackgroundResult(
                token: "tok-empty409", messageIds: idsMulti, status: 409, bodyText: "")),
            ("200-valid-shaped", idsMulti, TransportBackgroundResult(
                token: "tok-200", messageIds: idsMulti, status: 200, bodyText: receipt200.bodyText)),
        ]
        for (name, ids, result) in cases {
            clock = baseClock
            let dir = tempDir.appendingPathComponent("badbg-\(name)", isDirectory: true)
            let store = QueueStore(directory: dir)
            var errors: [(Problem, QueuedEnvelope?)] = []
            var config = baseConfig()
            config.onError = { p, env in errors.append((p, env)) }
            let badTransport = FakeTransport()
            let cBad = makeClient(transport: badTransport, config: config,
                                  directory: dir, store: store)
            for id in ids {
                _ = await cBad.track(event: "e", options: CallOptions(messageId: id))
            }
            let claimedRows = try claimForBackground(store, token: result.token)
            XCTAssertEqual(claimedRows.map { $0.messageId }, ids, name)
            badTransport.setActiveBackgroundTokens([result.token])
            badTransport.setBackgroundResults([result])

            let first = await cBad.flush()
            XCTAssertEqual(first.sent, 0, name)
            XCTAssertEqual(first.duplicates, 0, name)
            XCTAssertEqual(first.rejected, 0, name)
            XCTAssertEqual(first.deferred, ids.count, name)
            XCTAssertTrue(badTransport.requests.isEmpty, name)
            let diagnostic = errors.filter { $0.0.code == "invalid_response" }
            XCTAssertEqual(diagnostic.count, 1, name)
            XCTAssertEqual(diagnostic.first?.0.status, result.status, name)
            XCTAssertNil(diagnostic.first?.1, name)
            XCTAssertFalse(errors.contains { $0.0.code == "duplicate_event" }, name)
            let snap = try store.loadSnapshot()
            XCTAssertEqual(snap.entries.map { $0.messageId }, ids, name)
            XCTAssertTrue(snap.entries.allSatisfy { $0.state == "retry_wait" }, name)

            let immediate = await cBad.flush()
            XCTAssertEqual(immediate.sent, 0, name)
            XCTAssertTrue(badTransport.requests.isEmpty, name)
            clock = clock.addingTimeInterval(4)
            let recovered = await cBad.flush()
            XCTAssertEqual(recovered.sent, ids.count, name)
            XCTAssertEqual(badTransport.requests.count, 1, name)
            XCTAssertEqual(badTransport.batchEnvelopes(0).compactMap { $0["messageId"] as? String },
                           ids, name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config.apiHost).countEntries(), 0, name)
            await cBad.shutdown()
        }
    }

    func testStaleBackgroundCallbacksCannotDeleteOrReleaseReplacedOrReenqueuedRows() async throws {
        let baseClock = clock
        // Lease replacement: old-token callbacks cannot delete/release rows now
        // held by a newer active lease, nor emit diagnostics/counters.
        let dir1 = tempDir.appendingPathComponent("stale-replaced", isDirectory: true)
        let store1 = QueueStore(directory: dir1)
        var errors1: [(Problem, QueuedEnvelope?)] = []
        var config1 = baseConfig()
        config1.onError = { p, env in errors1.append((p, env)) }
        let t1 = FakeTransport()
        let c1 = makeClient(transport: t1, config: config1, directory: dir1, store: store1)
        _ = await c1.track(event: "e", options: CallOptions(messageId: "m1"))
        let newToken = "tok-new"
        let claimed1 = try claimForBackground(store1, token: newToken)
        XCTAssertEqual(claimed1.map { $0.messageId }, ["m1"])
        t1.setActiveBackgroundTokens([newToken])

        t1.setBackgroundResults([TransportBackgroundResult(
            token: "tok-old", messageIds: ["m1"], status: 202,
            bodyText: v2Response(ids: ["m1"], statuses: [("accepted", nil)]).bodyText)])
        let staleComplete = await c1.flush()
        XCTAssertEqual(staleComplete.sent, 0)
        XCTAssertEqual(staleComplete.duplicates, 0)
        XCTAssertEqual(staleComplete.rejected, 0)
        XCTAssertEqual(staleComplete.deferred, 1)
        XCTAssertTrue(t1.requests.isEmpty)
        XCTAssertTrue(errors1.isEmpty)
        var rows = try store1.allEntries()
        XCTAssertEqual(rows.count, 1)
        XCTAssertEqual(rows[0].state, "in_flight")
        XCTAssertEqual(rows[0].leaseToken, newToken)

        t1.setBackgroundResults([TransportBackgroundResult(
            token: "tok-old", messageIds: ["m1"], status: 409, bodyText: "{}")])
        let staleRelease = await c1.flush()
        XCTAssertEqual(staleRelease.sent, 0)
        XCTAssertEqual(staleRelease.deferred, 1)
        XCTAssertTrue(t1.requests.isEmpty)
        XCTAssertTrue(errors1.isEmpty)
        rows = try store1.allEntries()
        XCTAssertEqual(rows[0].state, "in_flight")
        XCTAssertEqual(rows[0].leaseToken, newToken)

        t1.setBackgroundResults([TransportBackgroundResult(
            token: "tok-old", messageIds: ["m1"], error: "old failure")])
        let staleError = await c1.flush()
        XCTAssertEqual(staleError.sent, 0)
        XCTAssertEqual(staleError.deferred, 1)
        XCTAssertTrue(errors1.isEmpty)
        rows = try store1.allEntries()
        XCTAssertEqual(rows[0].state, "in_flight")
        XCTAssertEqual(rows[0].leaseToken, newToken)
        await c1.shutdown()

        // Forget + re-enqueue under the same messageId: a stale callback from
        // the old lease must not delete the new row.
        clock = baseClock
        let dir2 = tempDir.appendingPathComponent("stale-reenqueue", isDirectory: true)
        let store2 = QueueStore(directory: dir2)
        var errors2: [Problem] = []
        var config2 = baseConfig()
        config2.onError = { p, _ in errors2.append(p) }
        let t2 = FakeTransport()
        let c2 = makeClient(transport: t2, config: config2, directory: dir2, store: store2)
        _ = await c2.track(event: "e", options: CallOptions(messageId: "same-id"))
        _ = try claimForBackground(store2, token: "tok-old")
        _ = await c2.forgetLocal()
        _ = await c2.track(event: "e2", options: CallOptions(messageId: "same-id"))
        let newToken2 = "tok-new2"
        let claimed2 = try claimForBackground(store2, token: newToken2)
        XCTAssertEqual(claimed2.map { $0.messageId }, ["same-id"])
        t2.setActiveBackgroundTokens([newToken2])
        t2.setBackgroundResults([TransportBackgroundResult(
            token: "tok-old", messageIds: ["same-id"], status: 202,
            bodyText: v2Response(ids: ["same-id"], statuses: [("accepted", nil)]).bodyText)])
        let staleAfterReenqueue = await c2.flush()
        XCTAssertEqual(staleAfterReenqueue.sent, 0)
        XCTAssertEqual(staleAfterReenqueue.deferred, 1)
        XCTAssertTrue(t2.requests.isEmpty)
        XCTAssertTrue(errors2.isEmpty)
        let rows2 = try store2.allEntries()
        XCTAssertEqual(rows2.count, 1)
        XCTAssertEqual(rows2[0].messageId, "same-id")
        XCTAssertEqual(rows2[0].state, "in_flight")
        XCTAssertEqual(rows2[0].leaseToken, newToken2)
        await c2.shutdown()
    }

    // ------------------------------------------------------- auth pause

    func testAuthPause401And403ForegroundDurableResume() async throws {
        let baseClock = clock
        for (status, expectedCode) in [(401, "invalid_api_key"), (403, "insufficient_scope")] {
            clock = baseClock
            let name = "fg-\(status)"
            let dir = tempDir.appendingPathComponent(name, isDirectory: true)
            var errors: [(Problem, QueuedEnvelope?)] = []
            var config = baseConfig()
            config.writeKey = "key-one"
            config.onError = { p, env in errors.append((p, env)) }
            let body = try Jsons.stringify([
                "code": expectedCode, "title": "auth", "detail": "sensitive detail",
                "status": status,
            ])
            let t1 = FakeTransport(script: [
                .success(RawResponse(status: status, bodyText: body)),
            ])
            let c1 = makeClient(transport: t1, config: config, directory: dir)
            _ = await c1.track(event: "a", options: CallOptions(messageId: "m1"))
            _ = await c1.track(event: "b", options: CallOptions(messageId: "m2"))
            let first = await c1.flush()
            XCTAssertEqual(first.sent, 0, name)
            XCTAssertEqual(first.rejected, 0, name)
            XCTAssertEqual(first.deferred, 2, name)
            XCTAssertEqual(t1.requests.count, 1, name)
            XCTAssertEqual(c1.droppedCount, 0, name)
            let authErrors = errors.filter { $0.0.status == status }
            XCTAssertEqual(authErrors.count, 1, name)
            XCTAssertEqual(authErrors.first?.0.code, expectedCode, name)
            XCTAssertTrue(authErrors.first?.0.detail.isEmpty == true, name)
            XCTAssertTrue(authErrors.first?.0.errors.isEmpty == true, name)
            XCTAssertNil(authErrors.first?.1, name)
            let store = QueueStore(directory: dir, apiHost: config.apiHost)
            let rows = try store.allEntries()
            XCTAssertEqual(rows.map { $0.messageId }, ["m1", "m2"], name)
            XCTAssertTrue(rows.allSatisfy {
                $0.state == "retry_wait" && $0.nextRetryAtMs == 0
            }, name)
            let fp = try store.loadMeta().authPauseFingerprint
            XCTAssertEqual(fp.count, 64, name)
            XCTAssertFalse(fp.contains("key-one"), name)
            XCTAssertEqual(fp, sha256Hex("key-one"), name)

            // Same client/key stays paused with no requests and no repeat report.
            let second = await c1.flush()
            XCTAssertEqual(second.sent, 0, name)
            XCTAssertEqual(second.deferred, 2, name)
            XCTAssertEqual(t1.requests.count, 1, name)
            XCTAssertEqual(errors.filter { $0.0.status == status }.count, 1, name)
            await c1.shutdown()

            // Reload with unchanged key stays paused (no hot-loop retry).
            let tReload = FakeTransport()
            var configReload = config
            configReload.onError = { p, env in errors.append((p, env)) }
            let cReload = makeClient(transport: tReload, config: configReload, directory: dir)
            let reloaded = await cReload.flush()
            XCTAssertEqual(reloaded.sent, 0, name)
            XCTAssertEqual(reloaded.deferred, 2, name)
            XCTAssertTrue(tReload.requests.isEmpty, name)
            XCTAssertEqual(errors.filter { $0.0.status == status }.count, 1, name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config.apiHost)
                .loadMeta().authPauseFingerprint, sha256Hex("key-one"), name)
            await cReload.shutdown()

            // Changed key clears the pause and resumes the same messageIds.
            let t2 = FakeTransport()
            var config2 = baseConfig()
            config2.writeKey = "key-two"
            config2.onError = { p, env in errors.append((p, env)) }
            let c2 = makeClient(transport: t2, config: config2, directory: dir)
            let resumed = await c2.flush()
            XCTAssertEqual(resumed.sent, 2, name)
            XCTAssertEqual(t2.requests.count, 1, name)
            XCTAssertEqual(t2.batchEnvelopes(0).compactMap { $0["messageId"] as? String },
                           ["m1", "m2"], name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config2.apiHost).countEntries(), 0, name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config2.apiHost)
                .loadMeta().authPauseFingerprint, "", name)
            await c2.shutdown()
        }
    }

    func testAuthPause401And403BackgroundDurableResumeAndNonRetryableRemoval() async throws {
        let baseClock = clock
        for (status, expectedCode) in [(401, "invalid_api_key"), (403, "insufficient_scope")] {
            clock = baseClock
            let name = "bg-\(status)"
            let dir = tempDir.appendingPathComponent(name, isDirectory: true)
            let store = QueueStore(directory: dir)
            var errors: [(Problem, QueuedEnvelope?)] = []
            var config = baseConfig()
            config.writeKey = "key-one"
            config.onError = { p, env in errors.append((p, env)) }
            let t = FakeTransport()
            let c = makeClient(transport: t, config: config, directory: dir, store: store)
            _ = await c.track(event: "a", options: CallOptions(messageId: "m1"))
            _ = await c.track(event: "b", options: CallOptions(messageId: "m2"))
            let token = "tok-\(name)"
            let claimed = try claimForBackground(store, token: token)
            XCTAssertEqual(claimed.map { $0.messageId }, ["m1", "m2"], name)
            t.setActiveBackgroundTokens([token])
            let body = try Jsons.stringify([
                "code": expectedCode, "detail": "sensitive detail", "status": status,
            ])
            t.setBackgroundResults([TransportBackgroundResult(
                token: token, messageIds: ["m1", "m2"], status: status, bodyText: body)])
            let first = await c.flush()
            XCTAssertEqual(first.sent, 0, name)
            XCTAssertEqual(first.deferred, 2, name)
            XCTAssertTrue(t.requests.isEmpty, name)
            XCTAssertEqual(c.droppedCount, 0, name)
            let authErrors = errors.filter { $0.0.status == status }
            XCTAssertEqual(authErrors.count, 1, name)
            XCTAssertEqual(authErrors.first?.0.code, expectedCode, name)
            XCTAssertTrue(authErrors.first?.0.detail.isEmpty == true, name)
            XCTAssertTrue(authErrors.first?.0.errors.isEmpty == true, name)
            XCTAssertNil(authErrors.first?.1, name)
            let rows = try store.allEntries()
            XCTAssertEqual(rows.map { $0.messageId }, ["m1", "m2"], name)
            XCTAssertTrue(rows.allSatisfy {
                $0.state == "retry_wait" && $0.nextRetryAtMs == 0
            }, name)
            XCTAssertEqual(try store.loadMeta().authPauseFingerprint, sha256Hex("key-one"), name)
            await c.shutdown()

            // Reload same key stays paused with no request.
            let tReload = FakeTransport()
            let cReload = makeClient(transport: tReload, config: config, directory: dir)
            let reloaded = await cReload.flush()
            XCTAssertEqual(reloaded.sent, 0, name)
            XCTAssertTrue(tReload.requests.isEmpty, name)
            await cReload.shutdown()

            // Changed key clears pause and resumes same messageIds.
            var config2 = baseConfig()
            config2.writeKey = "key-two"
            let t2 = FakeTransport()
            let c2 = makeClient(transport: t2, config: config2, directory: dir)
            let resumed = await c2.flush()
            XCTAssertEqual(resumed.sent, 2, name)
            XCTAssertEqual(t2.requests.count, 1, name)
            XCTAssertEqual(t2.batchEnvelopes(0).compactMap { $0["messageId"] as? String },
                           ["m1", "m2"], name)
            XCTAssertEqual(try QueueStore(directory: dir, apiHost: config2.apiHost).countEntries(), 0, name)
            await c2.shutdown()
        }

        // 400/422 remain non-retryable removal in foreground and background.
        for status in [400, 422] {
            clock = baseClock
            let fgDir = tempDir.appendingPathComponent("fg-nonretry-\(status)", isDirectory: true)
            var fgErrors: [(Problem, QueuedEnvelope?)] = []
            var fgConfig = baseConfig()
            fgConfig.onError = { p, env in fgErrors.append((p, env)) }
            let fgBody = try Jsons.stringify([
                "code": "invalid_payload", "detail": "bad", "status": status,
            ])
            let fgTransport = FakeTransport(script: [
                .success(RawResponse(status: status, bodyText: fgBody)),
            ])
            let fg = makeClient(transport: fgTransport, config: fgConfig, directory: fgDir)
            _ = await fg.track(event: "a", options: CallOptions(messageId: "f1"))
            _ = await fg.track(event: "b", options: CallOptions(messageId: "f2"))
            let fgResult = await fg.flush()
            XCTAssertEqual(fgResult.rejected, 2, "fg-\(status)")
            XCTAssertEqual(fgResult.deferred, 0, "fg-\(status)")
            XCTAssertEqual(fgErrors.count, 2, "fg-\(status)")
            XCTAssertTrue(fgErrors.allSatisfy {
                $0.0.code == "invalid_payload" && $0.1 != nil
            }, "fg-\(status)")
            XCTAssertEqual(try QueueStore(directory: fgDir, apiHost: fgConfig.apiHost).countEntries(),
                           0, "fg-\(status)")
            XCTAssertEqual(try QueueStore(directory: fgDir, apiHost: fgConfig.apiHost)
                .loadMeta().authPauseFingerprint, "", "fg-\(status)")
            await fg.shutdown()

            let bgDir = tempDir.appendingPathComponent("bg-nonretry-\(status)", isDirectory: true)
            let bgStore = QueueStore(directory: bgDir)
            var bgErrors: [(Problem, QueuedEnvelope?)] = []
            var bgConfig = baseConfig()
            bgConfig.onError = { p, env in bgErrors.append((p, env)) }
            let bgTransport = FakeTransport()
            let bg = makeClient(transport: bgTransport, config: bgConfig,
                                directory: bgDir, store: bgStore)
            _ = await bg.track(event: "a", options: CallOptions(messageId: "g1"))
            _ = await bg.track(event: "b", options: CallOptions(messageId: "g2"))
            let bgToken = "tok-nonretry-\(status)"
            let bgClaimed = try claimForBackground(bgStore, token: bgToken)
            XCTAssertEqual(bgClaimed.map { $0.messageId }, ["g1", "g2"])
            bgTransport.setActiveBackgroundTokens([bgToken])
            let bgBody = try Jsons.stringify([
                "code": "invalid_payload", "detail": "bad", "status": status,
            ])
            bgTransport.setBackgroundResults([TransportBackgroundResult(
                token: bgToken, messageIds: ["g1", "g2"], status: status, bodyText: bgBody)])
            let bgResult = await bg.flush()
            XCTAssertEqual(bgResult.rejected, 2, "bg-\(status)")
            XCTAssertEqual(bgResult.deferred, 0, "bg-\(status)")
            XCTAssertTrue(bgTransport.requests.isEmpty, "bg-\(status)")
            XCTAssertEqual(bgErrors.count, 1, "bg-\(status)")
            XCTAssertEqual(bgErrors.first?.0.code, "invalid_payload", "bg-\(status)")
            XCTAssertNil(bgErrors.first?.1, "bg-\(status)")
            XCTAssertEqual(try bgStore.countEntries(), 0, "bg-\(status)")
            XCTAssertEqual(try bgStore.loadMeta().authPauseFingerprint, "", "bg-\(status)")
            await bg.shutdown()
        }
    }

    // ---------------------------------------------------- host isolation

    func testApiHostScopesQueueIdentityConsentAndBackgroundArtifacts() async throws {
        let base = tempDir.appendingPathComponent("host-base", isDirectory: true)
        let hostA = "https://a.example.test/"
        let hostB = "https://b.example.test"
        let storeA = QueueStore(directory: base, apiHost: hostA)
        let storeANormalized = QueueStore(directory: base, apiHost: "  https://a.example.test  ")
        let storeB = QueueStore(directory: base, apiHost: hostB)
        XCTAssertNotEqual(storeA.directory, base)
        XCTAssertEqual(storeA.directory, storeANormalized.directory)
        XCTAssertNotEqual(storeA.directory, storeB.directory)
        XCTAssertEqual(QueueStore(directory: base, apiHost: "http://localhost:8080/").directory, base)
        XCTAssertEqual(QueueStore(directory: base, apiHost: "  http://localhost:8080// ").directory, base)

        let transportA = URLSessionTransport(apiHost: hostA, writeKey: "key-a", directory: base)
        let transportB = URLSessionTransport(apiHost: hostB, writeKey: "key-b", directory: base)
        XCTAssertEqual(transportA.backgroundDirectory, storeA.directory)
        XCTAssertEqual(transportB.backgroundDirectory, storeB.directory)
        let idBase = URLSessionTransport.backgroundSessionIdentifier
        XCTAssertNotEqual(
            HostScope.scopedBackgroundIdentifier(base: idBase, apiHost: hostA),
            HostScope.scopedBackgroundIdentifier(base: idBase, apiHost: hostB))
        XCTAssertEqual(
            HostScope.scopedBackgroundIdentifier(base: idBase, apiHost: "http://localhost:8080/"),
            idBase)

        var configA = baseConfig()
        configA.apiHost = hostA
        configA.writeKey = "key-a"
        let tA = FakeTransport(script: [.failure(OfflineError())])
        let cA = makeClient(transport: tA, config: configA, directory: base)
        let consent = await cA.consent(ConsentInput(grants: [
            ConsentGrant(channel: "email", purpose: "marketing", status: "granted"),
        ]))
        XCTAssertTrue(consent.queued)
        _ = await cA.identify(userId: "user-a",
                              options: CallOptions(messageId: "a1", purpose: "marketing", channel: "email"))
        _ = await cA.track(event: "a",
                           options: CallOptions(messageId: "a2", purpose: "marketing", channel: "email"))
        _ = await cA.flush()
        XCTAssertEqual(tA.batchEnvelopes(0).compactMap { $0["messageId"] as? String }, ["a1"])

        var configB = baseConfig()
        configB.apiHost = hostB
        configB.writeKey = "key-b"
        let tB = FakeTransport()
        let cB = makeClient(transport: tB, config: configB, directory: base)
        let snapB = try QueueStore(directory: base, apiHost: hostB).loadSnapshot()
        XCTAssertTrue(snapB.entries.isEmpty)
        XCTAssertNil(snapB.identity.userId)
        XCTAssertNil(snapB.identity.consentGrants)
        _ = await cB.track(event: "b", options: CallOptions(messageId: "b1"))
        let resultB = await cB.flush()
        XCTAssertEqual(resultB.sent, 1)
        XCTAssertEqual(tB.requests.count, 1)
        XCTAssertEqual(tB.batchEnvelopes(0).compactMap { $0["messageId"] as? String }, ["b1"])

        // Background artifacts are isolated per host; forgetLocal on B leaves
        // A rows/identity/consent/background responses intact.
        let registryA = BackgroundTaskRegistry(directory: storeA.directory)
        let body = try Jsons.data(["batch": [["type": "track", "messageId": "a1", "event": "e"]]])
        let bodyURL = try registryA.writeBody(token: "tok-a", body: body)
        try registryA.register(token: "tok-a", messageIds: ["a1"], bodyPath: bodyURL.path, nowMs: 1)
        registryA.storeResponse(token: "tok-a", response: BackgroundResponseRecord(
            status: 202, bodyText: v2Response(ids: ["a1"], statuses: [("accepted", nil)]).bodyText,
            retryAfterSeconds: nil, error: nil))
        let registryB = BackgroundTaskRegistry(directory: storeB.directory)
        XCTAssertTrue(registryB.consumeCompletedResults().isEmpty)
        XCTAssertFalse(FileManager.default.fileExists(
            atPath: storeB.directory.appendingPathComponent("background-registry-v1.json").path))
        _ = await cB.forgetLocal()
        let snapAAfterForgetB = try QueueStore(directory: base, apiHost: hostA).loadSnapshot()
        XCTAssertEqual(snapAAfterForgetB.entries.map { $0.messageId }, ["a1", "a2"])
        XCTAssertEqual(snapAAfterForgetB.identity.userId, "user-a")
        XCTAssertNotNil(snapAAfterForgetB.identity.consentGrants)
        XCTAssertEqual(registryA.consumeCompletedResults().count, 1)
        await cB.shutdown()

        // A resumes with only its own rows/IDs, never B's.
        clock = clock.addingTimeInterval(4)
        let tA2 = FakeTransport()
        let cA2 = makeClient(transport: tA2, config: configA, directory: base)
        let resultA = await cA2.flush()
        XCTAssertEqual(resultA.sent, 2)
        let sentAIds = tA2.requests.flatMap { req -> [String] in
            let envelopes = (Jsons.parseObject(data: req.body)?["batch"] as? [[String: Any]]) ?? []
            return envelopes.compactMap { $0["messageId"] as? String }
        }
        XCTAssertEqual(sentAIds, ["a1", "a2"])
        XCTAssertEqual(try QueueStore(directory: base, apiHost: hostA).countEntries(), 0)
        await cA.shutdown()
        await cA2.shutdown()
    }

    // ------------------------------------------------ devices / privacy

    func testAPNsDefaultRequiresBackendAndTransportHeaders() async throws {
        let t = FakeTransport(script: [
            .success(RawResponse(status: 200, bodyText: "{}")),
            .success(RawResponse(status: 200, bodyText: "{}")),
            .success(RawResponse(status: 200, bodyText: "{}")),
        ])
        let c = makeClient(transport: t)
        _ = await c.registerDevice(userId: "u1", token: "tok-ios", platform: "ios")
        let body1 = Jsons.parseObject(data: t.requests[0].body) ?? [:]
        XCTAssertEqual(t.requests[0].path, "/v1/devices")
        XCTAssertEqual(body1["provider"] as? String, "apns")

        _ = await c.registerDevice(userId: "u1", token: "tok-fcm", platform: "ios", provider: "fcm")
        let body2 = Jsons.parseObject(data: t.requests[1].body) ?? [:]
        XCTAssertEqual(body2["provider"] as? String, "fcm")

        _ = await c.registerDevice(userId: "u1", token: "tok-android", platform: "android")
        let body3 = Jsons.parseObject(data: t.requests[2].body) ?? [:]
        XCTAssertNil(body3["provider"])

        let erasure = await c.requestErasure(userId: "u1")
        XCTAssertEqual(erasure["requires_backend"] as? Bool, true)
        XCTAssertEqual(erasure["code"] as? String, "requires_backend")
        let export = await c.requestProfileExport(userId: "u1")
        XCTAssertEqual(export["requires_backend"] as? Bool, true)
        XCTAssertEqual(export["code"] as? String, "requires_backend")
        XCTAssertEqual(t.requests.count, 3)

        let transport = URLSessionTransport(apiHost: "https://example.test/", writeKey: "oe_write_secret",
                                            directory: tempDir.appendingPathComponent("transport", isDirectory: true))
        let request = transport.makeRequest(
            url: URL(string: "https://example.test/v1/batch")!, method: "POST",
            body: Data("{}".utf8), headers: ["X-OpenEngage-Receipt-Version": "2"])
        XCTAssertEqual(request.value(forHTTPHeaderField: "Authorization"), "Bearer oe_write_secret")
        XCTAssertEqual(request.value(forHTTPHeaderField: "Content-Type"), "application/json")
        XCTAssertEqual(request.value(forHTTPHeaderField: "X-OpenEngage-Receipt-Version"), "2")
        await c.shutdown()
    }
}

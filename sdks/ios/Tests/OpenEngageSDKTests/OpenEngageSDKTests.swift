import XCTest
@testable import OpenEngageSDK

struct OfflineError: Error {}

final class FakeTransport: HTTPTransport, @unchecked Sendable {
    private let lock = NSLock()
    private var script: [Result<RawResponse, Error>]
    typealias Request = (path: String, body: Data, useBackground: Bool)
    private var recorded: [Request] = []
    var requests: [Request] { lock.withLock { recorded } }

    init(script: [Result<RawResponse, Error>]) { self.script = script }

    func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse {
        try lock.withLock {
            recorded.append((path, body, useBackground))
            if script.isEmpty {
                return batch202(accepted: 1)
            }
            return try script.removeFirst().get()
        }
    }

    func bodyJSON(_ index: Int) -> [String: Any] {
        Jsons.parseObject(String(data: requests[index].body, encoding: .utf8) ?? "") ?? [:]
    }
}

func batch202(accepted: Int) -> RawResponse {
    RawResponse(status: 202, bodyText: """
    {"request_id":"r1","received":\(accepted),"accepted":\(accepted),"duplicates":0,"rejected":0,"errors":[]}
    """)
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

    private func makeClient(transport: HTTPTransport) -> OpenEngageClient {
        var config = OpenEngageConfig(writeKey: "oe_test_secret")
        config.flushAt = 250
        config.flushIntervalMs = 600_000
        return OpenEngageClient(config: config, directoryURL: tempDir, transport: transport, now: { [weak self] in
            self?.clock ?? Date(timeIntervalSince1970: 1_767_225_600)
        })
    }

    func testPureLogic() {
        let id = Uuids.uuidv7(now: clock)
        XCTAssertEqual(id.count, 36)
        XCTAssertEqual(String(id[id.index(id.startIndex, offsetBy: 14)]), "7")
        XCTAssertTrue(Uuids.anonymousId(now: clock).hasPrefix("anon_"))
        XCTAssertEqual(Backoff.delayMs(attempt: 0, jitter: 0), 1000)
        XCTAssertEqual(Backoff.delayMs(attempt: 1, jitter: 0), 2000)
        XCTAssertEqual(Backoff.delayMs(attempt: 20, jitter: 200), 60_200)
    }

    func testOfflinePersistenceSurvivesRelaunchFIFO() async {
        let down = FakeTransport(script: [.failure(OfflineError())])
        let c1 = makeClient(transport: down)
        _ = await c1.track(event: "ev_one", options: CallOptions(messageId: "r1"))
        _ = await c1.track(event: "ev_two", options: CallOptions(messageId: "r2"))
        _ = await c1.track(event: "ev_three", options: CallOptions(messageId: "r3"))
        let downResult = await c1.flush()
        XCTAssertEqual(downResult.sent, 0)

        // "Relaunch": fresh client, same directory, server back up.
        let up = FakeTransport(script: [.success(batch202(accepted: 3))])
        let c2 = makeClient(transport: up)
        let result = await c2.flush()
        XCTAssertEqual(result.sent, 3)
        XCTAssertEqual(up.requests.count, 1)
        let batch = (up.bodyJSON(0)["batch"] as? [[String: Any]]) ?? []
        XCTAssertEqual(batch.compactMap { $0["messageId"] as? String }, ["r1", "r2", "r3"])
        let library = ((batch.first?["context"] as? [String: Any])?["library"] as? [String: Any]) ?? [:]
        XCTAssertEqual(library["name"] as? String, "openengage-ios")
        XCTAssertEqual(library["version"] as? String, "0.1.0")
        // Queue empty after ack: a second flush sends nothing.
        _ = await c2.flush()
        XCTAssertEqual(up.requests.count, 1)
    }

    func testCorruptTailRecoveryKeepsValidLines() async {
        let down = FakeTransport(script: [])
        let c1 = makeClient(transport: down)
        _ = await c1.track(event: "ev", options: CallOptions(messageId: "good1"))
        let queueURL = tempDir.appendingPathComponent("queue-v1.jsonl")
        var text = (try? String(contentsOf: queueURL, encoding: .utf8)) ?? ""
        text += "{\"seq\":99,\"envelope\":{\"type\":\"trunc"
        try? text.write(to: queueURL, atomically: false, encoding: .utf8)

        var codes: [String] = []
        let up = FakeTransport(script: [.success(batch202(accepted: 1))])
        var config = OpenEngageConfig(writeKey: "oe_test_secret")
        config.flushAt = 250; config.flushIntervalMs = 600_000
        config.onError = { p, _ in codes.append(p.code) }
        let c2 = OpenEngageClient(config: config, directoryURL: tempDir, transport: up, now: { self.clock })
        XCTAssertEqual(codes, ["storage_corrupt"])
        let result = await c2.flush()
        XCTAssertEqual(result.sent, 1)
        let batch = (up.bodyJSON(0)["batch"] as? [[String: Any]]) ?? []
        XCTAssertEqual(batch.first?["messageId"] as? String, "good1")
    }

    func testConsentDenialGatesEverything() async {
        let t = FakeTransport(script: [])
        let c = makeClient(transport: t)
        _ = await c.consent(ConsentInput(grants: [ConsentGrant(channel: "email", purpose: "marketing", status: "denied")]))
        let ack = await c.track(event: "ev")
        XCTAssertEqual(ack, .notQueued(reason: "consent_denied"))
        let idAck = await c.identify(userId: "u_1")
        XCTAssertEqual(idAck, .notQueued(reason: "consent_denied"))
        let screenAck = await c.screen(name: "Home")
        XCTAssertEqual(screenAck, .notQueued(reason: "consent_denied"))
        let result = await c.flush()
        XCTAssertEqual(result.sent, 0)
        XCTAssertTrue(t.requests.isEmpty)
        // alias is never gated
        let aliasAck = await c.alias(previousId: "prev", newId: "u_1", options: CallOptions(messageId: "al1"))
        XCTAssertEqual(aliasAck, .queued(messageId: "al1"))
    }

    func testMissingReceiptKeepsEventForRetry() async {
        let t = FakeTransport(script: [
            .success(RawResponse(status: 202, bodyText: "{}")),
            .success(batch202(accepted: 1)),
        ])
        let c = makeClient(transport: t)
        _ = await c.track(event: "pending", options: CallOptions(messageId: "pending1"))
        let first = await c.flush()
        XCTAssertEqual(first.sent, 0)
        clock = clock.addingTimeInterval(10)
        let second = await c.flush()
        XCTAssertEqual(second.sent, 1)
        let batch = t.bodyJSON(1)["batch"] as? [[String: Any]]
        XCTAssertEqual(batch?.first?["messageId"] as? String, "pending1")
    }

    func testIdentityAckOrdering() async {
        let t = FakeTransport(script: [
            .success(RawResponse(status: 500, bodyText: #"{"code":"internal_error","status":500,"title":"x","detail":"","type":"t","instance":"","request_id":"","errors":[]}"#)),
            .success(batch202(accepted: 1)),
            .success(batch202(accepted: 1)),
        ])
        let c = makeClient(transport: t)
        _ = await c.identify(userId: "u_5", options: CallOptions(messageId: "id5"))
        _ = await c.track(event: "after", options: CallOptions(messageId: "t5"))
        _ = await c.flush() // 500: identify retryable-fails, track held
        XCTAssertEqual(t.requests.count, 1)
        let firstBatch = (t.bodyJSON(0)["batch"] as? [[String: Any]]) ?? []
        XCTAssertEqual(firstBatch.compactMap { $0["messageId"] as? String }, ["id5"])

        clock = clock.addingTimeInterval(10) // past backoff (now closure captured value-at-init issue: see makeClient)
        let r = await c.flush()
        XCTAssertEqual(r.sent, 2)
        XCTAssertEqual(t.requests.count, 3)
    }

    func testEnvelopeShapes() async {
        let t = FakeTransport(script: [.success(batch202(accepted: 1)), .success(batch202(accepted: 2))])
        let c = makeClient(transport: t)
        _ = await c.identify(userId: "u_1", traits: ["plan": "pro"], options: CallOptions(messageId: "m1"))
        _ = await c.group(groupId: "g_1", traits: ["name": "Initech"], options: CallOptions(messageId: "m2"))
        _ = await c.alias(previousId: "anon_old", newId: "u_1", options: CallOptions(messageId: "m3"))
        _ = await c.flush()
        let sent = t.requests.flatMap { req -> [[String: Any]] in
            (Jsons.parseObject(String(data: req.body, encoding: .utf8) ?? "")?["batch"] as? [[String: Any]]) ?? []
        }
        XCTAssertEqual(sent.compactMap { $0["messageId"] as? String }, ["m1", "m2", "m3"])
        let byId = Dictionary(uniqueKeysWithValues: sent.map { ($0["messageId"] as? String ?? "", $0) })
        XCTAssertEqual(((byId["m1"]?["traits"] as? [String: Any]) ?? [:])["plan"] as? String, "pro")
        XCTAssertEqual(byId["m2"]?["groupId"] as? String, "g_1")
        XCTAssertEqual(byId["m3"]?["userId"] as? String, "u_1")
        XCTAssertEqual(byId["m3"]?["previousId"] as? String, "anon_old")
    }
    func testSharedWireFixtureReceiptTotals() throws {
        let root = URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
            .deletingLastPathComponent()
        let data = try Data(contentsOf: root.appendingPathComponent("crates/contracts/fixtures/wire.json"))
        let fixture = try XCTUnwrap(JSONSerialization.jsonObject(with: data) as? [String: Any])
        XCTAssertEqual((fixture["scopes"] as? [String])?.count, 5)
        let errorCodes = try XCTUnwrap(fixture["error_codes"] as? [String])
        XCTAssertTrue(errorCodes.contains("schema_violation"))
        let receipts = try XCTUnwrap(fixture["receipts"] as? [String: Any])
        let partial = try XCTUnwrap(receipts["partial"] as? [String: Any])
        let accepted = partial["accepted"] as? Int ?? -1
        let duplicates = partial["duplicates"] as? Int ?? -1
        let rejected = partial["rejected"] as? Int ?? -1
        XCTAssertEqual(partial["received"] as? Int, accepted + duplicates + rejected)
        let invalid = try XCTUnwrap(receipts["invalid_total"] as? [String: Any])
        let invalidTotal = (invalid["accepted"] as? Int ?? 0) + (invalid["duplicates"] as? Int ?? 0) + (invalid["rejected"] as? Int ?? 0)
        XCTAssertNotEqual(invalid["received"] as? Int, invalidTotal)
    }

}

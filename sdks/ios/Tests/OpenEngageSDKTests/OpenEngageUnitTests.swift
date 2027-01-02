import XCTest
@testable import OpenEngageSDK

final class OpenEngageUnitTests: XCTestCase {
    func testUuidAndAnonymousIdShapes() {
        let now = Date(timeIntervalSince1970: 1_767_225_600)
        let id = Uuids.uuidv7(now: now)
        let anonymousId = Uuids.anonymousId(now: now)

        XCTAssertEqual(id.count, 36)
        XCTAssertEqual(String(id[id.index(id.startIndex, offsetBy: 14)]), "7")
        XCTAssertTrue(anonymousId.hasPrefix("anon_"))
        XCTAssertEqual(anonymousId.count, 37)
    }

    func testBackoffAndRetryAfterBoundsAreDeterministic() {
        XCTAssertEqual(Backoff.delayMs(attempt: 0, jitter: 0), 1_000)
        XCTAssertEqual(Backoff.delayMs(attempt: 1, jitter: 0), 2_000)
        XCTAssertEqual(Backoff.delayMs(attempt: 20, jitter: 0), 60_000)
        XCTAssertEqual(Backoff.delayMs(attempt: 20, jitter: 200), 60_200)
        XCTAssertEqual(Backoff.retryAfterSeconds(parsed: nil), 1)
        XCTAssertEqual(Backoff.retryAfterSeconds(parsed: 0), 1)
        XCTAssertEqual(Backoff.retryAfterSeconds(parsed: 4_000), 3_600)
    }

    func testReceiptValidationRejectsInconsistentTotals() throws {
        let valid = try Jsons.stringify([
            "received": 1,
            "accepted": 1,
            "duplicates": 0,
            "rejected": 0,
            "receipt_version": 2,
            "results": [[
                "index": 0,
                "messageId": "m1",
                "status": "accepted",
                "code": NSNull(),
            ]],
            "errors": [],
        ])
        XCTAssertNotNil(ReceiptValidator.validate(bodyText: valid, submittedMessageIds: ["m1"]))

        let invalid = try Jsons.stringify([
            "received": 2,
            "accepted": 1,
            "duplicates": 0,
            "rejected": 0,
            "receipt_version": 2,
            "results": [[
                "index": 0,
                "messageId": "m1",
                "status": "accepted",
                "code": NSNull(),
            ]],
            "errors": [],
        ])
        XCTAssertNil(ReceiptValidator.validate(bodyText: invalid, submittedMessageIds: ["m1"]))
    }

    func testCorruptJsonReturnsNoReceipt() {
        XCTAssertNil(ReceiptValidator.validate(bodyText: "{not json", submittedMessageIds: ["m1"]))
        XCTAssertNil(Jsons.parseObject(""))
    }
}

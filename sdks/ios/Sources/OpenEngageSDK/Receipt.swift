import Foundation
import CoreFoundation

struct ReceiptStatus: Equatable {
    var status: String
    var code: String?
    var messageId: String
}

struct ReceiptVerdict: Equatable {
    var isV2: Bool
    var accepted: Int
    var duplicates: Int
    var rejected: Int
    var statuses: [ReceiptStatus]
    var errors: [BatchErrorEntry]
}

/// Strict batch receipt validation for `200`/`202` (05 §2.6, frozen v2
/// negotiation). Returns nil for any malformed or ambiguous receipt; callers
/// must remove nothing and retry with original messageIds.
enum ReceiptValidator {
    static func validate(bodyText: String, submittedMessageIds: [String]) -> ReceiptVerdict? {
        guard let obj = Jsons.parseObject(bodyText) else { return nil }
        let n = submittedMessageIds.count
        guard let received = int(obj["received"]), received >= 0,
              let accepted = int(obj["accepted"]), accepted >= 0,
              let duplicates = int(obj["duplicates"]), duplicates >= 0,
              let rejected = int(obj["rejected"]), rejected >= 0
        else { return nil }
        guard received == n, accepted + duplicates + rejected == n else { return nil }
        guard let rawErrors = obj["errors"] as? [Any] else { return nil }
        var errors: [BatchErrorEntry] = []
        for raw in rawErrors {
            guard let e = raw as? [String: Any],
                  let index = int(e["index"]), index >= 0, index < n,
                  let code = e["code"] as? String, !code.isEmpty
            else { return nil }
            let errorMessageId: String?
            if let rawMid = e["messageId"], !(rawMid is NSNull) {
                guard let mid = rawMid as? String, mid == submittedMessageIds[index] else { return nil }
                errorMessageId = mid
            } else {
                errorMessageId = nil
            }
            errors.append(BatchErrorEntry(
                index: index,
                messageId: errorMessageId,
                field: e["field"] as? String ?? "",
                code: code,
                message: e["message"] as? String ?? ""
            ))
        }

        let hasV2Fields = obj["receipt_version"] != nil || obj["results"] != nil
        if !hasV2Fields {
            // Unnegotiated v1 fallback: totals and errors must be consistent.
            let rejectedIndexes = Set(errors.filter {
                $0.code != "duplicate_event" && $0.code != "identity_quarantined"
            }.map { $0.index })
            guard rejectedIndexes.count == rejected else { return nil }
            return ReceiptVerdict(isV2: false, accepted: accepted, duplicates: duplicates,
                                  rejected: rejected, statuses: [], errors: errors)
        }

        guard let version = int(obj["receipt_version"]), version == 2 else { return nil }
        guard let rawResults = obj["results"] as? [Any], rawResults.count == n else { return nil }
        var statuses = [ReceiptStatus?](repeating: nil, count: n)
        var seen = Set<Int>()
        var countAccepted = 0, countDuplicates = 0, countRejected = 0
        for raw in rawResults {
            guard let r = raw as? [String: Any],
                  let index = int(r["index"]), index >= 0, index < n, !seen.contains(index),
                  let messageId = r["messageId"] as? String,
                  messageId == submittedMessageIds[index],
                  let status = r["status"] as? String
            else { return nil }
            seen.insert(index)
            // `code` is a required key: string or null. Missing is malformed.
            guard r.keys.contains("code") else { return nil }
            let rawCode = r["code"]
            let code: String?
            if rawCode is NSNull {
                code = nil
            } else if let s = rawCode as? String {
                code = s
            } else {
                return nil
            }
            switch status {
            case "accepted":
                guard code == nil || code == "identity_quarantined" else { return nil }
                countAccepted += 1
            case "duplicate":
                guard code == "duplicate_event" else { return nil }
                countDuplicates += 1
            case "rejected":
                guard let code, !code.isEmpty,
                      code != "duplicate_event", code != "identity_quarantined" else { return nil }
                countRejected += 1
            default:
                return nil
            }
            statuses[index] = ReceiptStatus(status: status, code: code, messageId: messageId)
        }
        guard seen.count == n,
              countAccepted == accepted, countDuplicates == duplicates, countRejected == rejected
        else { return nil }
        let resolved = statuses.compactMap { $0 }
        guard resolved.count == n else { return nil }
        for (i, st) in resolved.enumerated() where st.status == "rejected" {
            guard errors.contains(where: { $0.index == i && $0.code == st.code }) else { return nil }
        }
        // Multiple error entries may share one rejected index (different
        // fields), but every entry must agree with the per-index result.
        for err in errors {
            let st = resolved[err.index]
            switch st.status {
            case "rejected":
                guard st.code == err.code else { return nil }
            case "duplicate":
                guard err.code == "duplicate_event" else { return nil }
            case "accepted":
                guard st.code == "identity_quarantined", err.code == "identity_quarantined"
                else { return nil }
            default:
                return nil
            }
        }
        return ReceiptVerdict(isV2: true, accepted: accepted, duplicates: duplicates,
                              rejected: rejected, statuses: resolved, errors: errors)
    }

    private static func isBool(_ value: Any) -> Bool {
        guard let number = value as? NSNumber else { return false }
        return CFGetTypeID(number) == CFBooleanGetTypeID()
    }

    private static func int(_ value: Any?) -> Int? {
        guard let value, !isBool(value), let number = value as? NSNumber else { return nil }
        let d = number.doubleValue
        guard d.isFinite, d.rounded() == d, d >= Double(Int.min), d <= Double(Int.max) else { return nil }
        return number.intValue
    }

    private static func stringOrNil(_ value: Any?) -> String? {
        if value == nil || value is NSNull { return nil }
        return value as? String
    }
}

import Foundation

/// JSON helpers over Foundation's JSONSerialization. Serialisation failures
/// (e.g. non-JSON values) throw so callers surface `invalid_payload`.
enum Jsons {
    static func stringify(_ value: Any) throws -> String {
        let data = try JSONSerialization.data(withJSONObject: value, options: [])
        return String(data: data, encoding: .utf8) ?? ""
    }

    static func data(_ value: Any) throws -> Data {
        try JSONSerialization.data(withJSONObject: value, options: [])
    }

    /// Parse a JSON object; nil on any corruption (never throws).
    static func parseObject(_ text: String) -> [String: Any]? {
        guard let data = text.data(using: .utf8),
              let obj = try? JSONSerialization.jsonObject(with: data),
              let dict = obj as? [String: Any] else { return nil }
        return dict
    }

    static func parseObject(data: Data) -> [String: Any]? {
        guard let obj = try? JSONSerialization.jsonObject(with: data),
              let dict = obj as? [String: Any] else { return nil }
        return dict
    }

    static func utf8Bytes(_ text: String) -> Int { text.utf8.count }

    private static let isoFormatter: ISO8601DateFormatter = {
        let f = ISO8601DateFormatter()
        f.formatOptions = [.withInternetDateTime]
        f.timeZone = TimeZone.utc
        return f
    }()

    static func nowIsoZ(_ date: Date = Date()) -> String {
        // Seconds precision with Z, matching web/android envelopes.
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime]
        formatter.timeZone = TimeZone.utc
        return formatter.string(from: date)
    }

    static func parseIsoMillis(_ text: String?) -> TimeInterval? {
        guard let text, !text.isEmpty else { return nil }
        let withFrac = ISO8601DateFormatter()
        withFrac.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        withFrac.timeZone = TimeZone.utc
        if let d = withFrac.date(from: text) { return d.timeIntervalSince1970 * 1000 }
        return isoFormatter.date(from: text).map { $0.timeIntervalSince1970 * 1000 }
    }
}

extension TimeZone {
    static var utc: TimeZone { TimeZone(secondsFromGMT: 0) ?? .current }
}

enum Uuids {
    /// UUIDv7 (48-bit ms timestamp + random), hyphenated lowercase.
    static func uuidv7(now: Date = Date()) -> String {
        var bytes = [UInt8](repeating: 0, count: 16)
        for i in 0..<16 {
            bytes[i] = UInt8.random(in: 0...255)
        }
        var ts = UInt64(max(0, Int64(now.timeIntervalSince1970 * 1000)))
        for i in stride(from: 5, through: 0, by: -1) {
            bytes[i] = UInt8(ts & 0xFF)
            ts >>= 8
        }
        bytes[6] = (bytes[6] & 0x0F) | 0x70
        bytes[8] = (bytes[8] & 0x3F) | 0x80
        let hex = bytes.map { String(format: "%02x", $0) }.joined()
        return "\(hex.prefix(8))-\(hex.dropFirst(8).prefix(4))-\(hex.dropFirst(12).prefix(4))-\(hex.dropFirst(16).prefix(4))-\(hex.dropFirst(20))"
    }

    static func anonymousId(now: Date = Date()) -> String {
        "anon_" + uuidv7(now: now).replacingOccurrences(of: "-", with: "")
    }
}

/// Backoff floor per 05 §2.6: min(60000, 1000 * 2^attempt) + uniform(0,200).
enum Backoff {
    static func delayMs(attempt: Int, jitter: Int = Int.random(in: 0...200)) -> Int {
        let clamped = max(0, attempt)
        let base = clamped >= 6 ? 60_000 : (1000 << clamped)
        return min(60_000, base) + max(0, min(200, jitter))
    }

    /// Parsed Retry-After seconds (nil = missing/unparseable), default 1 s,
    /// clamped to 1...3600 s.
    static func retryAfterSeconds(parsed: Int?) -> Int64 {
        Int64(min(3600, max(1, parsed ?? 1)))
    }
}

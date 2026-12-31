import Foundation
import CryptoKit

/// Open-Engage iOS SDK types (CARD-014). Behaviour per docs/specs/05 §2/§3.3,
/// A01 receipt-v2 negotiation and A03 first-stage identity/consent isolation.

func sha256Hex(_ value: String) -> String {
    SHA256.hash(data: Data(value.utf8)).map { String(format: "%02x", $0) }.joined()
}

public let libraryName = "openengage-ios"
public let libraryVersion = "0.2.0"

public struct FieldError: Codable, Equatable {
    public var field: String = ""
    public var code: String = ""
    public var message: String = ""
    public init(field: String = "", code: String = "", message: String = "") {
        self.field = field; self.code = code; self.message = message
    }
}

/// RFC 9457 Problem Details + Open-Engage extensions (01 §2.1).
public struct Problem: Codable, Equatable {
    public var `type`: String = "about:blank"
    public var title: String = ""
    public var status: Int = 0
    public var detail: String = ""
    public var instance: String = ""
    public var code: String = ""
    public var request_id: String = ""
    public var errors: [FieldError] = []

    public init(type: String = "about:blank", title: String = "", status: Int = 0,
                detail: String = "", instance: String = "", code: String = "",
                request_id: String = "", errors: [FieldError] = []) {
        self.type = type; self.title = title; self.status = status
        self.detail = detail; self.instance = instance; self.code = code
        self.request_id = request_id; self.errors = errors
    }

    public static func synthetic(status: Int, code: String, title: String, detail: String) -> Problem {
        Problem(type: "https://docs.openengage.dev/problems/\(code)",
                title: title, status: status, detail: detail, code: code)
    }
}

public struct BatchErrorEntry: Equatable, Decodable {
    public var index: Int
    public var messageId: String?
    public var field: String = ""
    public var code: String = ""
    public var message: String = ""
    public init(index: Int, messageId: String? = nil, field: String = "",
                code: String = "", message: String = "") {
        self.index = index; self.messageId = messageId
        self.field = field; self.code = code; self.message = message
    }
}

public struct FlushResult: Equatable {
    public var sent: Int = 0
    public var duplicates: Int = 0
    public var rejected: Int = 0
    public var blocked: Int = 0
    public var deferred: Int = 0
    public var errors: [BatchErrorEntry] = []
    public init(sent: Int = 0, duplicates: Int = 0, rejected: Int = 0,
                blocked: Int = 0, deferred: Int = 0, errors: [BatchErrorEntry] = []) {
        self.sent = sent; self.duplicates = duplicates; self.rejected = rejected
        self.blocked = blocked; self.deferred = deferred; self.errors = errors
    }
}

public enum QueuedAck: Equatable {
    case queued(messageId: String)
    case notQueued(reason: String)
}

public typealias QueuedEnvelope = [String: Any]

public struct CallOptions {
    public var messageId: String?
    public var timestamp: String?
    public var context: [String: Any] = [:]
    public var integrations: [String: Any] = [:]
    /// Consent purpose/channel stamped on the record for revocation checks
    /// (05 §2.7, A03). Optional for compatibility; unknown purposes fail closed
    /// whenever local consent has been configured.
    public var purpose: String?
    public var channel: String?
    public init(messageId: String? = nil, timestamp: String? = nil,
                context: [String: Any] = [:], integrations: [String: Any] = [:],
                purpose: String? = nil, channel: String? = nil) {
        self.messageId = messageId; self.timestamp = timestamp
        self.context = context; self.integrations = integrations
        self.purpose = purpose; self.channel = channel
    }
}

public struct ConsentGrant: Equatable {
    public var channel: String
    public var purpose: String
    public var status: String
    public init(channel: String, purpose: String, status: String) {
        self.channel = channel; self.purpose = purpose; self.status = status
    }
}

public struct ConsentInput {
    public var grants: [ConsentGrant]
    public init(grants: [ConsentGrant]) { self.grants = grants }
}

public struct ConsentResult: Equatable {
    public var queued: Bool
    public var reason: String?
    /// True when the decision was persisted locally (local gate is authoritative).
    public var local: Bool?
    /// Always "requires_backend" until a user-bound backend operation exists;
    /// local consent is never silently presented as server-side sync.
    public var serverSync: String?
    public init(queued: Bool, reason: String? = nil, local: Bool? = nil, serverSync: String? = nil) {
        self.queued = queued; self.reason = reason
        self.local = local; self.serverSync = serverSync
    }
}

public struct OpenEngageConfig {
    public var writeKey: String
    public var apiHost: String = "http://localhost:8080"
    public var flushIntervalMs: Int = 30_000
    public var flushAt: Int = 20
    public var maxQueueEvents: Int = 5_000
    public var maxQueueBytes: Int = 4_194_304
    /// Never-attempted local row TTL (distinct from the ambiguous retry budget).
    public var unattemptedTtlMs: Int64 = 30 * 24 * 60 * 60 * 1000
    /// Attempted rows may retry the same messageId until firstAttemptAt +
    /// retryBudgetMs - retrySafetyMarginMs (dedupe window safety).
    public var retryBudgetMs: Int64 = 24 * 60 * 60 * 1000
    public var retrySafetyMarginMs: Int64 = 5 * 60 * 1000
    /// Durable in-flight lease; expired leases are reclaimed with the same IDs.
    public var leaseMs: Int64 = 60_000
    /// "drop-oldest" (legacy, always reported) or "reject" (truthful full refusal).
    public var queueFullPolicy: String = "drop-oldest"
    /// Called on non-retryable failures. Envelope may contain host trait values.
    public var onError: ((Problem, QueuedEnvelope?) -> Void)?
    /// Called when a cap/TTL drop occurs. Envelope may contain host trait values.
    public var onQueueDrop: ((QueuedEnvelope) -> Void)?

    public init(writeKey: String) {
        self.writeKey = writeKey
    }
}

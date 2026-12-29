import Foundation

/// Open-Engage iOS SDK types (CARD-014). Behaviour per docs/specs/05 §2/§3.3.

public let libraryName = "openengage-ios"
public let libraryVersion = "0.1.0"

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
    public var errors: [BatchErrorEntry] = []
    public init(sent: Int = 0, duplicates: Int = 0, rejected: Int = 0, errors: [BatchErrorEntry] = []) {
        self.sent = sent; self.duplicates = duplicates; self.rejected = rejected; self.errors = errors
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
    public init(messageId: String? = nil, timestamp: String? = nil,
                context: [String: Any] = [:], integrations: [String: Any] = [:]) {
        self.messageId = messageId; self.timestamp = timestamp
        self.context = context; self.integrations = integrations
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
    public init(queued: Bool, reason: String? = nil) { self.queued = queued; self.reason = reason }
}

public struct OpenEngageConfig {
    public var writeKey: String
    public var apiHost: String = "http://localhost:8080"
    public var flushIntervalMs: Int = 30_000
    public var flushAt: Int = 20
    public var maxQueueEvents: Int = 5_000
    public var maxQueueBytes: Int = 4_194_304
    /// Called on non-retryable failures. Envelope may contain host trait values.
    public var onError: ((Problem, QueuedEnvelope?) -> Void)?
    /// Called when a cap/TTL drop occurs. Envelope may contain host trait values.
    public var onQueueDrop: ((QueuedEnvelope) -> Void)?

    public init(writeKey: String) {
        self.writeKey = writeKey
    }
}

import Foundation

public struct RawResponse {
    public var status: Int
    public var bodyText: String
    public var retryAfterSeconds: Int?
    public init(status: Int, bodyText: String, retryAfterSeconds: Int? = nil) {
        self.status = status; self.bodyText = bodyText; self.retryAfterSeconds = retryAfterSeconds
    }
}

/// Transport seam (tests inject a fake). `useBackground` selects the
/// background URLSession configuration for the single in-flight drain batch.
public protocol HTTPTransport: Sendable {
    func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse
    func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse
}

public extension HTTPTransport {
    func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse {
        guard method.uppercased() == "POST", let body else {
            throw URLError(.badURL)
        }
        return try await post(path: path, body: body, useBackground: useBackground)
    }
}

/// URLSession transport: default session for foreground drains, a
/// `background(withIdentifier:)` session for background drains (05 §3.3).
/// Auth: `Authorization: Bearer <writeKey>` (01 §5.1). 10 s timeouts.
/// The background session identifier is stable so the system can relaunch
/// the app with `application(_:handleEventsForBackgroundURLSession:)`; the
/// recreated session re-sends unacked batches with preserved messageIds.
public final class URLSessionTransport: HTTPTransport, @unchecked Sendable {
    private let apiHost: String
    private let writeKey: String
    private let foregroundSession: URLSession
    private static let backgroundSession: URLSession = {
        let config = URLSessionConfiguration.background(withIdentifier: "dev.openengage.sdk.flush")
        config.timeoutIntervalForRequest = 10
        config.timeoutIntervalForResource = 30
        return URLSession(configuration: config)
    }()

    public init(apiHost: String, writeKey: String) {
        self.apiHost = apiHost.hasSuffix("/") ? String(apiHost.dropLast()) : apiHost
        self.writeKey = writeKey
        let config = URLSessionConfiguration.default
        config.timeoutIntervalForRequest = 10
        config.timeoutIntervalForResource = 30
        self.foregroundSession = URLSession(configuration: config)
    }

    public func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse {
        try await request(method: "POST", path: path, body: body, useBackground: useBackground)
    }

    public func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse {
        guard let url = URL(string: apiHost + path) else {
            throw URLError(.badURL)
        }
        var request = URLRequest(url: url, timeoutInterval: 10)
        request.httpMethod = method.uppercased()
        request.httpBody = body
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(writeKey)", forHTTPHeaderField: "Authorization")
        let session = useBackground ? Self.backgroundSession : foregroundSession
        let (data, response) = try await session.data(for: request)
        let http = response as? HTTPURLResponse
        let status = http?.statusCode ?? 0
        let retryAfter = http?.value(forHTTPHeaderField: "Retry-After").flatMap { Int($0.trimmingCharacters(in: .whitespaces)) }
        return RawResponse(
            status: status,
            bodyText: String(data: data, encoding: .utf8) ?? "",
            retryAfterSeconds: retryAfter
        )
    }
}

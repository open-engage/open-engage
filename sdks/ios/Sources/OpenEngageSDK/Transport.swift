import Foundation

public struct RawResponse {
    public var status: Int
    public var bodyText: String
    public var retryAfterSeconds: Int?
    public init(status: Int, bodyText: String, retryAfterSeconds: Int? = nil) {
        self.status = status; self.bodyText = bodyText; self.retryAfterSeconds = retryAfterSeconds
    }
}

/// Result of a background URLSession task persisted across process relaunch.
public struct TransportBackgroundResult: Equatable {
    public var token: String
    public var messageIds: [String]
    public var status: Int?
    public var bodyText: String?
    public var retryAfterSeconds: Int?
    public var error: String?
    public init(token: String, messageIds: [String], status: Int? = nil,
                bodyText: String? = nil, retryAfterSeconds: Int? = nil, error: String? = nil) {
        self.token = token; self.messageIds = messageIds; self.status = status
        self.bodyText = bodyText; self.retryAfterSeconds = retryAfterSeconds; self.error = error
    }
}

/// Transport seam (tests inject a fake). `useBackground` selects the
/// background URLSession configuration. Batch drains pass
/// `X-OpenEngage-Receipt-Version: 2` via `headers`; single API calls stay v1.
public protocol HTTPTransport: Sendable {
    func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse
    func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse
    func post(path: String, body: Data, headers: [String: String], useBackground: Bool, taskToken: String?) async throws -> RawResponse
    func prepareBackgroundRecovery() async -> Set<String>
    func takeCompletedBackgroundResults() -> [TransportBackgroundResult]
    func handleBackgroundEvents(completionHandler: @escaping () -> Void)
}

public extension HTTPTransport {
    func post(path: String, body: Data, headers: [String: String], useBackground: Bool, taskToken: String?) async throws -> RawResponse {
        try await post(path: path, body: body, useBackground: useBackground)
    }
    func prepareBackgroundRecovery() async -> Set<String> { [] }
    func takeCompletedBackgroundResults() -> [TransportBackgroundResult] { [] }
    func handleBackgroundEvents(completionHandler: @escaping () -> Void) { completionHandler() }

    func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse {
        guard method.uppercased() == "POST", let body else {
            throw URLError(.badURL)
        }
        return try await post(path: path, body: body, useBackground: useBackground)
    }
}

// MARK: - Background task registry (persisted mapping + response files)

struct BackgroundTaskRecord: Codable {
    var token: String
    var taskIdentifier: Int?
    var messageIds: [String]
    var bodyPath: String?
    var createdAtMs: Int64
}

struct BackgroundResponseRecord: Codable {
    var status: Int?
    var bodyText: String?
    var retryAfterSeconds: Int?
    var error: String?
}

/// Persists background upload task -> batch mapping and responses so a task
/// completed after app relaunch can be reconciled; orphaned mappings become
/// ambiguous outcomes (rows retry with the same messageIds).
final class BackgroundTaskRegistry {
    let directory: URL
    let registryURL: URL
    let responsesDirectory: URL
    let uploadsDirectory: URL
    private let lock = NSRecursiveLock()

    private static let encoder = JSONEncoder()
    private static let decoder = JSONDecoder()

    init(directory: URL) {
        self.directory = directory
        self.registryURL = directory.appendingPathComponent("background-registry-v1.json")
        self.responsesDirectory = directory.appendingPathComponent("background-responses", isDirectory: true)
        self.uploadsDirectory = directory.appendingPathComponent("background-uploads", isDirectory: true)
    }

    private func ensureDirectories() throws {
        let fm = FileManager.default
        try fm.createDirectory(at: directory, withIntermediateDirectories: true)
        try fm.createDirectory(at: responsesDirectory, withIntermediateDirectories: true)
        try fm.createDirectory(at: uploadsDirectory, withIntermediateDirectories: true)
        protectDirectory(directory)
        for url in [directory, responsesDirectory, uploadsDirectory] {
            var values = URLResourceValues()
            values.isExcludedFromBackup = true
            var u = url
            try? u.setResourceValues(values)
        }
    }

    private func protectDirectory(_ url: URL) {
        #if os(iOS)
        try? FileManager.default.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: url.path
        )
        #endif
    }

    private func protectFile(_ url: URL) {
        #if os(iOS)
        try? FileManager.default.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: url.path
        )
        #endif
    }

    private func responseURL(_ token: String) -> URL {
        let safe = token.replacingOccurrences(of: "/", with: "_")
        return responsesDirectory.appendingPathComponent("\(safe).json")
    }

    private func loadRegistryLocked() -> [String: BackgroundTaskRecord] {
        guard let data = try? Data(contentsOf: registryURL),
              let records = try? Self.decoder.decode([BackgroundTaskRecord].self, from: data)
        else { return [:] }
        var map: [String: BackgroundTaskRecord] = [:]
        for r in records { map[r.token] = r }
        return map
    }

    private func saveRegistryLocked(_ map: [String: BackgroundTaskRecord]) throws {
        try ensureDirectories()
        let records = map.values.sorted { $0.createdAtMs < $1.createdAtMs }
        let data = try Self.encoder.encode(records)
        try data.write(to: registryURL, options: [.atomic])
        protectFile(registryURL)
    }

    func register(token: String, messageIds: [String], bodyPath: String, nowMs: Int64) throws {
        lock.lock(); defer { lock.unlock() }
        try ensureDirectories()
        var map = loadRegistryLocked()
        map[token] = BackgroundTaskRecord(token: token, taskIdentifier: nil,
                                          messageIds: messageIds, bodyPath: bodyPath,
                                          createdAtMs: nowMs)
        try saveRegistryLocked(map)
    }

    func setTaskIdentifier(token: String, taskIdentifier: Int) {
        lock.lock(); defer { lock.unlock() }
        var map = loadRegistryLocked()
        guard var record = map[token] else { return }
        record.taskIdentifier = taskIdentifier
        map[token] = record
        try? saveRegistryLocked(map)
    }

    func writeBody(token: String, body: Data) throws -> URL {
        lock.lock(); defer { lock.unlock() }
        try ensureDirectories()
        let safe = token.replacingOccurrences(of: "/", with: "_")
        let url = uploadsDirectory.appendingPathComponent("\(safe).json")
        try body.write(to: url, options: [.atomic])
        protectFile(url)
        return url
    }

    func messageIds(fromBatchBody body: Data) -> [String] {
        guard let obj = Jsons.parseObject(data: body),
              let batch = obj["batch"] as? [[String: Any]] else { return [] }
        return batch.compactMap { $0["messageId"] as? String }
    }

    func storeResponse(token: String, response: BackgroundResponseRecord) {
        lock.lock(); defer { lock.unlock() }
        try? ensureDirectories()
        if let data = try? Self.encoder.encode(response) {
            let url = responseURL(token)
            try? data.write(to: url, options: [.atomic])
            protectFile(url)
        }
        removeBodyFileLocked(token: token)
    }

    private func removeBodyFileLocked(token: String) {
        let map = loadRegistryLocked()
        if let record = map[token], let path = record.bodyPath {
            try? FileManager.default.removeItem(atPath: path)
        }
    }

    /// Loads and removes one completed response for a specific token, if any.
    func takeCompletedResult(token: String) -> TransportBackgroundResult? {
        lock.lock(); defer { lock.unlock() }
        var map = loadRegistryLocked()
        guard let record = map[token] else { return nil }
        let url = responseURL(token)
        guard let data = try? Data(contentsOf: url),
              let response = try? Self.decoder.decode(BackgroundResponseRecord.self, from: data)
        else { return nil }
        try? FileManager.default.removeItem(at: url)
        if let path = record.bodyPath { try? FileManager.default.removeItem(atPath: path) }
        map.removeValue(forKey: token)
        try? saveRegistryLocked(map)
        return TransportBackgroundResult(
            token: token, messageIds: record.messageIds,
            status: response.status, bodyText: response.bodyText,
            retryAfterSeconds: response.retryAfterSeconds, error: response.error
        )
    }

    /// Loads and removes completed background responses (including orphaned
    /// task markers written by `reconcile`).
    func consumeCompletedResults() -> [TransportBackgroundResult] {
        lock.lock(); defer { lock.unlock() }
        var map = loadRegistryLocked()
        var results: [TransportBackgroundResult] = []
        var changed = false
        for (token, record) in map {
            let url = responseURL(token)
            guard let data = try? Data(contentsOf: url),
                  let response = try? Self.decoder.decode(BackgroundResponseRecord.self, from: data)
            else { continue }
            results.append(TransportBackgroundResult(
                token: token, messageIds: record.messageIds,
                status: response.status, bodyText: response.bodyText,
                retryAfterSeconds: response.retryAfterSeconds, error: response.error
            ))
            try? FileManager.default.removeItem(at: url)
            if let path = record.bodyPath { try? FileManager.default.removeItem(atPath: path) }
            map.removeValue(forKey: token)
            changed = true
        }
        if changed { try? saveRegistryLocked(map) }
        return results.sorted { $0.token < $1.token }
    }

    /// Reconciles persisted mappings with currently active OS tasks. Mappings
    /// without a live task and without a response are marked ambiguous: the
    /// server may or may not have committed the batch, so rows keep original
    /// IDs and retry under the normal budget.
    func reconcile(activeTokens: Set<String>, activeTaskIdentifiers: Set<Int>) -> Set<String> {
        lock.lock(); defer { lock.unlock() }
        let map = loadRegistryLocked()
        var keptActive = Set<String>()
        for (token, record) in map {
            let responseExists = FileManager.default.fileExists(atPath: responseURL(token).path)
            if responseExists { continue }
            let active = activeTokens.contains(token) ||
                (record.taskIdentifier.map { activeTaskIdentifiers.contains($0) } ?? false)
            if active {
                keptActive.insert(token)
            } else {
                storeResponse(token: token, response: BackgroundResponseRecord(
                    status: nil, bodyText: nil, retryAfterSeconds: nil,
                    error: "background_task_lost"
                ))
            }
        }
        return keptActive
    }
}

// MARK: - URLSession transport

/// URLSession transport: default session for foreground drains, a background
/// `uploadTask(with:fromFile:)` session with persisted task->batch mapping and
/// delegate for background drains (05 §3.3, A06). Auth uses
/// `Authorization: Bearer <writeKey>`; write key is never logged/persisted.
public final class URLSessionTransport: HTTPTransport, @unchecked Sendable {
    public static let backgroundSessionIdentifier = "dev.openengage.sdk.flush"

    private let apiHost: String
    private let writeKey: String
    private let foregroundSession: URLSession
    private let coordinator: BackgroundCoordinator
    let backgroundDirectory: URL

    public init(apiHost: String, writeKey: String, directory: URL? = nil) {
        self.apiHost = HostScope.normalize(apiHost)
        self.writeKey = writeKey
        let config = URLSessionConfiguration.default
        config.timeoutIntervalForRequest = 10
        config.timeoutIntervalForResource = 30
        self.foregroundSession = URLSession(configuration: config)
        let scoped = HostScope.scopedDirectory(
            base: directory ?? QueueStore.defaultDirectory(), apiHost: apiHost)
        self.backgroundDirectory = scoped
        self.coordinator = BackgroundCoordinator(
            identifier: HostScope.scopedBackgroundIdentifier(
                base: Self.backgroundSessionIdentifier, apiHost: apiHost),
            directory: scoped
        )
    }

    public func post(path: String, body: Data, useBackground: Bool) async throws -> RawResponse {
        try await post(path: path, body: body, headers: [:], useBackground: useBackground, taskToken: nil)
    }

    public func request(method: String, path: String, body: Data?, useBackground: Bool) async throws -> RawResponse {
        try await post(path: path, body: body ?? Data(), headers: [:], useBackground: useBackground, taskToken: nil,
                       method: method)
    }

    public func post(path: String, body: Data, headers: [String: String],
                     useBackground: Bool, taskToken: String?) async throws -> RawResponse {
        try await post(path: path, body: body, headers: headers,
                       useBackground: useBackground, taskToken: taskToken, method: "POST")
    }

    private func post(path: String, body: Data, headers: [String: String],
                      useBackground: Bool, taskToken: String?, method: String) async throws -> RawResponse {
        guard let url = URL(string: apiHost + path) else {
            throw URLError(.badURL)
        }
        let request = makeRequest(url: url, method: method, body: body, headers: headers)
        if useBackground {
            return try await coordinator.upload(request: request, body: body, taskToken: taskToken)
        }
        let (data, response) = try await foregroundSession.data(for: request)
        let http = response as? HTTPURLResponse
        let status = http?.statusCode ?? 0
        let retryAfter = http?.value(forHTTPHeaderField: "Retry-After").flatMap(Self.parseRetryAfter)
        return RawResponse(
            status: status,
            bodyText: String(data: data, encoding: .utf8) ?? "",
            retryAfterSeconds: retryAfter
        )
    }

    func makeRequest(url: URL, method: String, body: Data?, headers: [String: String]) -> URLRequest {
        var request = URLRequest(url: url, timeoutInterval: 10)
        request.httpMethod = method.uppercased()
        request.httpBody = body
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(writeKey)", forHTTPHeaderField: "Authorization")
        for (name, value) in headers {
            request.setValue(value, forHTTPHeaderField: name)
        }
        return request
    }

    public func prepareBackgroundRecovery() async -> Set<String> {
        await coordinator.prepareRecovery()
    }

    public func takeCompletedBackgroundResults() -> [TransportBackgroundResult] {
        coordinator.takeCompletedResults()
    }

    public func handleBackgroundEvents(completionHandler: @escaping () -> Void) {
        coordinator.addCompletionHandler(completionHandler)
    }

    static func parseRetryAfter(_ value: String) -> Int? {
        if let seconds = Int(value.trimmingCharacters(in: .whitespaces)) { return seconds }
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.timeZone = TimeZone(secondsFromGMT: 0)
        formatter.dateFormat = "EEE, dd MMM yyyy HH:mm:ss zzz"
        if let date = formatter.date(from: value.trimmingCharacters(in: .whitespaces)) {
            return Int(max(1, date.timeIntervalSinceNow.rounded(.up)))
        }
        return nil
    }
}

final class BackgroundCoordinator: NSObject, URLSessionDataDelegate, URLSessionTaskDelegate, @unchecked Sendable {
    private let registry: BackgroundTaskRegistry
    private let identifier: String
    private let lock = NSLock()
    private var continuations: [String: CheckedContinuation<RawResponse, Error>] = [:]
    private var taskData: [Int: Data] = [:]
    private var completionHandlers: [() -> Void] = []
    private var activeTokens: Set<String> = []
    private var session: URLSession?

    init(identifier: String, directory: URL) {
        self.identifier = identifier
        self.registry = BackgroundTaskRegistry(directory: directory)
        super.init()
    }

    private func getSession() -> URLSession {
        lock.lock(); defer { lock.unlock() }
        if let session { return session }
        let config = URLSessionConfiguration.background(withIdentifier: identifier)
        config.timeoutIntervalForRequest = 10
        config.timeoutIntervalForResource = 30
        config.sessionSendsLaunchEvents = true
        config.isDiscretionary = false
        let created = URLSession(configuration: config, delegate: self, delegateQueue: nil)
        session = created
        return created
    }

    func addCompletionHandler(_ handler: @escaping () -> Void) {
        lock.lock()
        completionHandlers.append(handler)
        lock.unlock()
    }

    func prepareRecovery() async -> Set<String> {
        let session = getSession()
        let tasks = await session.allTasks
        var tokens = Set<String>()
        var ids = Set<Int>()
        for task in tasks {
            ids.insert(task.taskIdentifier)
            if let desc = task.taskDescription, !desc.isEmpty { tokens.insert(desc) }
        }
        let active = registry.reconcile(activeTokens: tokens, activeTaskIdentifiers: ids)
        lock.withLock { activeTokens = active.union(tokens) }
        return active
    }

    func takeCompletedResults() -> [TransportBackgroundResult] {
        registry.consumeCompletedResults()
    }

    func upload(request: URLRequest, body: Data, taskToken: String?) async throws -> RawResponse {
        let token = taskToken ?? Uuids.uuidv7()
        // A response already persisted for this batch token (relaunch) is
        // returned without re-uploading.
        if let hit = registry.takeCompletedResult(token: token) {
            if hit.error != nil { throw URLError(.cannotConnectToHost) }
            return RawResponse(status: hit.status ?? 0, bodyText: hit.bodyText ?? "",
                               retryAfterSeconds: hit.retryAfterSeconds)
        }
        let bodyURL = try registry.writeBody(token: token, body: body)
        let messageIds = registry.messageIds(fromBatchBody: body)
        try registry.register(token: token, messageIds: messageIds,
                              bodyPath: bodyURL.path, nowMs: Int64(Date().timeIntervalSince1970 * 1000))
        var uploadRequest = request
        uploadRequest.httpBody = nil
        let session = getSession()
        let task = session.uploadTask(with: uploadRequest, fromFile: bodyURL)
        task.taskDescription = token
        registry.setTaskIdentifier(token: token, taskIdentifier: task.taskIdentifier)
        return try await withCheckedThrowingContinuation { continuation in
            lock.lock()
            continuations[token] = continuation
            activeTokens.insert(token)
            lock.unlock()
            task.resume()
        }
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        lock.lock()
        taskData[dataTask.taskIdentifier, default: Data()].append(data)
        lock.unlock()
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        let token = task.taskDescription ?? ""
        let id = task.taskIdentifier
        lock.lock()
        let data = taskData.removeValue(forKey: id) ?? Data()
        let continuation = continuations.removeValue(forKey: token)
        activeTokens.remove(token)
        lock.unlock()
        guard !token.isEmpty else { return }
        if let error {
            let record = BackgroundResponseRecord(status: nil, bodyText: nil,
                                                  retryAfterSeconds: nil,
                                                  error: error.localizedDescription)
            registry.storeResponse(token: token, response: record)
            continuation?.resume(throwing: error)
            return
        }
        let http = task.response as? HTTPURLResponse
        let status = http?.statusCode ?? 0
        let retryAfter = http?.value(forHTTPHeaderField: "Retry-After").flatMap(URLSessionTransport.parseRetryAfter)
        let text = String(data: data, encoding: .utf8) ?? ""
        let record = BackgroundResponseRecord(status: status, bodyText: text,
                                              retryAfterSeconds: retryAfter, error: nil)
        registry.storeResponse(token: token, response: record)
        continuation?.resume(returning: RawResponse(status: status, bodyText: text,
                                                    retryAfterSeconds: retryAfter))
    }

    func urlSessionDidFinishEvents(forBackgroundURLSession session: URLSession) {
        lock.lock()
        let handlers = completionHandlers
        completionHandlers.removeAll()
        lock.unlock()
        DispatchQueue.main.async {
            for handler in handlers { handler() }
        }
    }
}

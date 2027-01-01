import Foundation

/**
 * iOS SDK client (CARD-014, 05 §3.3, A01/A03/A06). Durable SQLite queue
 * (records + identity + consent + meta in one transaction store), strict
 * v1/v2 batch receipt validation, lease-based crash recovery, local-only
 * consent with explicit `requires_backend` server-sync marker, identity epoch
 * isolation, background URLSession upload/recovery. Public API is `@MainActor`;
 * store I/O is serialized on an internal queue.
 */
@MainActor
public final class OpenEngageClient {
    public private(set) var droppedCount: Int = 0
    public static let receiptHeader = "X-OpenEngage-Receipt-Version"

    private let config: OpenEngageConfig
    private let store: QueueStore
    private let keyFingerprint: String
    private let transport: HTTPTransport
    private let now: () -> Date
    private let ioQueue = DispatchQueue(label: "dev.openengage.sdk.queue")
    private let ownerId = "ios_\(Uuids.uuidv7().replacingOccurrences(of: "-", with: ""))"

    private var storeUnavailable = false
    private var closed = false
    private var userId: String?
    private var traits: [String: Any] = [:]
    private var anonymousId = ""
    private var consentGrants: [[String: Any]]? // nil = never configured; [] = configured/no grants (fail closed)
    private var consentVersion = 0
    private var epoch = 0
    private var pauseUntilMs: Int64 = 0
    private var authPausedFingerprint = ""
    private var nowHwmMs: Int64 = 0
    private var batchLimit = 250

    private var attempt = 0
    private var flushTask: Task<FlushResult, Never>?
    private var preferBackgroundTransport = false
    private var timerItem: DispatchWorkItem?
    private var wakeItem: DispatchWorkItem?
    private var lifecycleObserver: LifecycleObserver?

    public convenience init(
        config: OpenEngageConfig,
        directoryURL: URL? = nil,
        transport: HTTPTransport? = nil,
        now: @escaping () -> Date = { Date() }
    ) {
        let dir = directoryURL ?? QueueStore.defaultDirectory()
        let resolvedTransport = transport ?? URLSessionTransport(
            apiHost: config.apiHost, writeKey: config.writeKey, directory: dir)
        self.init(config: config, directoryURL: dir, transport: resolvedTransport,
                  now: now, storeOverride: nil)
    }

    /// Internal seam for tests to inject a store with fault hooks. Not public API.
    init(
        config: OpenEngageConfig,
        directoryURL: URL?,
        transport: HTTPTransport,
        now: @escaping () -> Date,
        storeOverride: QueueStore?
    ) {
        self.config = config
        self.keyFingerprint = sha256Hex(config.writeKey)
        let dir = directoryURL ?? QueueStore.defaultDirectory()
        self.store = storeOverride ?? QueueStore(directory: dir, apiHost: config.apiHost)
        self.transport = transport
        self.now = now

        var initError: Problem?
        ioQueue.sync {
            do {
                try store.open()
            } catch {
                storeUnavailable = true
                initError = Problem.synthetic(status: 0, code: "storage_unavailable",
                                              title: "Storage unavailable",
                                              detail: "Local queue store could not be opened")
            }
            if !storeUnavailable {
                do {
                    let migration = try store.migrateLegacy(nowMs: nowMs())
                    if migration.corruptLines > 0 || migration.identityCorrupt || migration.failed {
                        reportError(Problem.synthetic(
                            status: 0, code: "storage_corrupt", title: "Stored queue corrupt",
                            detail: migration.failed
                                ? "Legacy migration failed verification; legacy file left untouched"
                                : "\(migration.entriesMigrated) valid envelopes recovered"), nil)
                    }
                    let snapshot = try store.loadSnapshot()
                    userId = snapshot.identity.userId
                    traits = snapshot.identity.traits
                    anonymousId = snapshot.identity.anonymousId ?? ""
                    consentGrants = snapshot.identity.consentGrants
                    consentVersion = snapshot.meta.consentVersion
                    epoch = snapshot.meta.epoch
                    pauseUntilMs = snapshot.meta.pauseUntilMs
                    authPausedFingerprint = snapshot.meta.authPauseFingerprint
                    nowHwmMs = snapshot.meta.nowHwmMs
                    batchLimit = snapshot.meta.batchLimit
                    if snapshot.corruptState {
                        reportError(Problem.synthetic(
                            status: 0, code: "storage_corrupt", title: "Stored state corrupt",
                            detail: "identity/consent record discarded"), nil)
                    }
                } catch {
                    storeUnavailable = true
                    initError = Problem.synthetic(status: 0, code: "storage_unavailable",
                                                  title: "Storage unavailable",
                                                  detail: "Local queue load failed")
                }
            }
            if anonymousId.isEmpty {
                anonymousId = Uuids.anonymousId(now: now())
                if !storeUnavailable {
                    persistIdentityLocked()
                }
            }
            if !storeUnavailable {
                var ignored = FlushResult()
                sweepLocked(result: &ignored)
            }
        }
        if let initError { reportError(initError, nil) }
        lifecycleObserver = LifecycleObserver(client: self)
        scheduleTimer()
        let eff = effectiveNowMs()
        if pauseUntilMs > eff {
            scheduleWake(afterMs: pauseUntilMs - eff)
        }
    }

    // ------------------------------------------------------------------ API

    public func identify(userId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        if consentDenied(purpose: options?.purpose, channel: options?.channel) {
            return .notQueued(reason: "consent_denied")
        }
        guard !userId.isEmpty, userId.count <= 256 else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "identify", options: options)
        env["userId"] = userId
        env["anonymousId"] = anonymousId
        env["traits"] = traits
        if let rejection = precheck(env) { return rejection }
        guard let clonedTraits = jsonClone(traits) else { return rejectInvalid(env) }
        let nextIdentity = IdentityState(userId: userId, traits: clonedTraits,
                                         anonymousId: anonymousId,
                                         consentGrants: consentGrants,
                                         consentVersion: consentVersion, epoch: epoch)
        let ack = enqueue(env, options: options, identityUpdate: nextIdentity)
        if case .queued = ack {
            ioQueue.sync {
                self.userId = userId
                self.traits = clonedTraits
            }
        }
        return ack
    }

    public func track(event: String, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        if consentDenied(purpose: options?.purpose, channel: options?.channel) {
            return .notQueued(reason: "consent_denied")
        }
        guard !event.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "track", options: options)
        env["event"] = event
        env["properties"] = properties
        return enqueue(env, options: options)
    }

    public func page(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        if consentDenied(purpose: options?.purpose, channel: options?.channel) {
            return .notQueued(reason: "consent_denied")
        }
        var env = baseEnvelope(type: "page", options: options)
        if let name, !name.isEmpty { env["name"] = name }
        env["properties"] = properties
        return enqueue(env, options: options)
    }

    public func screen(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        if consentDenied(purpose: options?.purpose, channel: options?.channel) {
            return .notQueued(reason: "consent_denied")
        }
        var env = baseEnvelope(type: "screen", options: options)
        if let name, !name.isEmpty { env["name"] = name }
        env["properties"] = properties
        return enqueue(env, options: options)
    }

    public func group(groupId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        if consentDenied(purpose: options?.purpose, channel: options?.channel) {
            return .notQueued(reason: "consent_denied")
        }
        guard !groupId.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "group", options: options)
        env["groupId"] = groupId
        env["traits"] = traits
        return enqueue(env, options: options)
    }

    public func alias(previousId: String, newId: String, options: CallOptions? = nil) async -> QueuedAck {
        if closed { return .notQueued(reason: "shutdown") }
        guard !previousId.isEmpty, !newId.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "alias", options: options)
        env.removeValue(forKey: "anonymousId")
        env["userId"] = newId
        env["previousId"] = previousId
        return enqueue(env, options: nil)
    }

    /// Persists local consent only (authoritative for the local queue gate).
    /// Server-side consent sync needs the customer's authenticated backend
    /// (`requires_backend`); this SDK never calls the admin consents endpoint.
    public func consent(_ input: ConsentInput) async -> ConsentResult {
        if input.grants.isEmpty {
            return ConsentResult(queued: true, local: true, serverSync: "requires_backend")
        }
        let valid = input.grants.filter {
            !$0.channel.isEmpty && !$0.purpose.isEmpty &&
                ["granted", "denied", "revoked"].contains($0.status)
        }
        guard !valid.isEmpty else {
            reportError(Problem.synthetic(status: 422, code: "invalid_payload",
                                          title: "Invalid consent input",
                                          detail: "no valid consent grants"), nil)
            return ConsentResult(queued: false, reason: "invalid_payload",
                                 local: false, serverSync: "requires_backend")
        }
        let grants = valid.map {
            ["channel": $0.channel, "purpose": $0.purpose, "status": $0.status] as [String: Any]
        }
        let result: ConsentResult = ioQueue.sync {
            if storeUnavailable {
                failClosedConsentLocked()
                reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                              title: "Storage unavailable",
                                              detail: "local consent not persisted"), nil)
                return ConsentResult(queued: false, reason: "storage_failed",
                                     local: false, serverSync: "requires_backend")
            }
            do {
                let version = try store.persistConsent(grants: grants, minimumVersion: consentVersion)
                _ = try? store.markBlockedForConsent(grants: grants)
                self.consentGrants = grants
                self.consentVersion = version
                return ConsentResult(queued: true, local: true, serverSync: "requires_backend")
            } catch {
                failClosedConsentLocked()
                reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                              title: "Storage unavailable",
                                              detail: "local consent not persisted"), nil)
                return ConsentResult(queued: false, reason: "storage_failed",
                                     local: false, serverSync: "requires_backend")
            }
        }
        return result
    }

    private func failClosedConsentLocked() {
        consentVersion += 1
        consentGrants = [["channel": "*", "purpose": "*", "status": "denied"]]
    }

    /// Server-side privacy operations require the authenticated customer
    /// backend; client SDKs hold only an ingest write key.
    public func requestErasure(userId: String? = nil) async -> [String: Any] {
        ["requires_backend": true, "code": "requires_backend"]
    }

    public func requestProfileExport(userId: String? = nil) async -> [String: Any] {
        ["requires_backend": true, "code": "requires_backend"]
    }

    private func apiCall(method: String, path: String, body: [String: Any]? = nil) async -> [String: Any] {
        do {
            let data = body != nil ? try Jsons.data(body!) : nil
            let resp = try await transport.request(method: method, path: path, body: data, useBackground: false)
            if !(200..<300).contains(resp.status) {
                reportError(parseProblem(resp.bodyText, status: resp.status), nil)
                return [:]
            }
            return Jsons.parseObject(resp.bodyText) ?? [:]
        } catch {
            reportError(Problem.synthetic(status: 0, code: "network_error", title: "Network error", detail: "request failed"), nil)
            return [:]
        }
    }

    public func registerDevice(userId: String? = nil, token: String, platform: String = "ios",
                               provider: String? = nil, locale: String? = nil) async -> [String: Any] {
        guard !token.isEmpty else {
            return ["queued": false, "reason": "invalid_payload"]
        }
        let resolvedProvider: String? = provider ?? (platform.lowercased() == "ios" ? "apns" : nil)
        var body: [String: Any] = ["user_id": userId ?? self.userId ?? "", "token": token, "platform": platform]
        if let resolvedProvider { body["provider"] = resolvedProvider }
        if let locale { body["locale"] = locale }
        return await apiCall(method: "POST", path: "/v1/devices", body: body)
    }

    public func unregisterDevice(userId: String? = nil, token: String) async -> [String: Any] {
        await apiCall(method: "POST", path: "/v1/devices/unregister",
                      body: ["user_id": userId ?? self.userId ?? "", "token": token])
    }

    public func deleteDevice(deviceId: String, userId: String? = nil) async -> [String: Any] {
        var body: [String: Any] = [:]
        if let uid = userId ?? self.userId { body["user_id"] = uid }
        return await apiCall(method: "DELETE", path: "/v1/devices/\(deviceId)", body: body)
    }

    public func listInAppMessages(userId: String? = nil, limit: Int? = nil) async -> [String: Any] {
        var path = "/v1/in-app/messages?user_id=\((userId ?? self.userId ?? "").addingPercentEncoding(withAllowedCharacters: .urlQueryAllowed) ?? "")"
        if let limit { path += "&limit=\(limit)" }
        return await apiCall(method: "GET", path: path)
    }

    public func markInAppRead(messageId: String, userId: String? = nil, status: String = "read") async -> [String: Any] {
        await apiCall(method: "POST", path: "/v1/in-app/messages/\(messageId)/read",
                      body: ["user_id": userId ?? self.userId ?? "", "status": status])
    }

    public func trackEngagement(eventType: String, userId: String? = nil, messageId: String? = nil,
                                channel: String = "email", occurredAt: String? = nil,
                                dedupeKey: String? = nil, metadata: [String: Any] = [:]) async -> [String: Any] {
        var body: [String: Any] = ["event_type": eventType, "user_id": userId ?? self.userId ?? "",
                                   "channel": channel, "metadata": metadata]
        if let messageId { body["message_id"] = messageId }
        if let occurredAt { body["occurred_at"] = occurredAt }
        if let dedupeKey { body["dedupe_key"] = dedupeKey }
        return await apiCall(method: "POST", path: "/v1/engagement", body: body)
    }

    public func engagementSummary(days: Int? = nil) async -> [String: Any] {
        let path = days != nil ? "/v1/engagement/summary?days=\(days!)" : "/v1/engagement/summary"
        return await apiCall(method: "GET", path: path)
    }

    /// Best-effort flush, then rotates identity epoch/anonymousId and clears
    /// granted consent (denials/revocations remain; a new identity needs its
    /// own explicit grant). Queued rows keep their creation-time identity and
    /// are never rewritten with the new user.
    public func reset() async {
        _ = await flush()
        let newAnon = Uuids.anonymousId(now: now())
        ioQueue.sync {
            let configured = consentGrants != nil
            let retained = consentGrants?.filter { ($0["status"] as? String) != "granted" }
            if !storeUnavailable {
                do {
                    let res = try store.resetIdentity(
                        anonymousId: newAnon, retainedGrants: retained,
                        consentConfigured: configured)
                    self.epoch = res.epoch
                    self.consentVersion = res.consentVersion
                    self.consentGrants = configured ? (retained ?? []) : nil
                    self.userId = nil
                    self.traits = [:]
                    self.anonymousId = newAnon
                    return
                } catch {
                    reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                                  title: "Storage unavailable",
                                                  detail: "identity reset not persisted"), nil)
                }
            }
            self.epoch += 1
            self.consentVersion += 1
            if configured { self.consentGrants = retained ?? [] }
            self.userId = nil
            self.traits = [:]
            self.anonymousId = newAnon
        }
    }

    /// Clears local identity, queue, consent and background artifacts. Server
    /// erasure is a separate authenticated backend operation.
    @discardableResult
    public func forgetLocal() async -> Bool {
        var ok = true
        ioQueue.sync {
            if storeUnavailable {
                ok = false
            } else {
                do {
                    try store.forgetAll()
                    let fm = FileManager.default
                    for artifact in ["background-registry-v1.json", "background-responses", "background-uploads"] {
                        try? fm.removeItem(at: store.directory.appendingPathComponent(artifact))
                    }
                    userId = nil
                    traits = [:]
                    consentGrants = nil
                    consentVersion = 0
                    epoch = 0
                    anonymousId = Uuids.anonymousId(now: now())
                    persistIdentityLocked()
                } catch {
                    ok = false
                    reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                                  title: "Storage unavailable",
                                                  detail: "local forget failed"), nil)
                }
            }
        }
        return ok
    }

    /// Stops accepting new calls; pending rows remain durable. Timers stop.
    public func shutdown(deadline: TimeInterval? = nil) async {
        closed = true
        timerItem?.cancel()
        timerItem = nil
        wakeItem?.cancel()
        wakeItem = nil
    }

    public func flush() async -> FlushResult {
        if let flushTask { return await flushTask.value }
        let task = Task { await self.drainLoop() }
        flushTask = task
        let result = await task.value
        flushTask = nil
        return result
    }

    /// Host/lifecycle hook: background flush via background URLSession.
    public func notifyBackground() {
        preferBackgroundTransport = true
        Task { _ = await self.flush() }
    }

    /// Host/lifecycle hook: foreground resume.
    public func notifyForeground() {
        preferBackgroundTransport = false
        Task { _ = await self.flush() }
    }

    /// Host calls this from `application(_:handleEventsForBackgroundURLSession:)`
    /// after recreating the client with the same directory. The completion
    /// handler is invoked after background events are reconciled and a flush
    /// applies any persisted receipts.
    public func handleBackgroundEvents(completionHandler: @escaping () -> Void) {
        transport.handleBackgroundEvents { [weak self] in
            Task { @MainActor [weak self] in
                _ = await self?.flush()
                completionHandler()
            }
        }
    }

    // -------------------------------------------------------------- enqueue

    private func consentDenied(purpose: String?, channel: String?) -> Bool {
        guard let grants = consentGrants else { return false }
        guard let purpose else {
            // Unknown purpose fails closed once consent has been configured.
            return true
        }
        if channel != nil {
            let matching = grants.filter { g in
                (g["purpose"] as? String) == purpose &&
                    (g["channel"] as? String) == channel
            }
            if matching.isEmpty { return true } // unknown purpose/channel fails closed
            return !matching.contains { ($0["status"] as? String) == "granted" }
        }
        let matching = grants.filter { g in
            (g["purpose"] as? String) == purpose ||
                (g["purpose"] as? String) == "*"
        }
        if matching.isEmpty { return true } // unknown purpose fails closed
        return !matching.contains { ($0["status"] as? String) == "granted" }
    }

    private func revokedForEntry(_ entry: StoredEntry) -> Bool {
        if entry.type == "alias" { return false }
        if entry.epoch < epoch {
            guard let grants = consentGrants else { return false }
            // Old identity rows keep their creation-time identity. They are
            // blocked only by explicit denials/revocations or by a configured
            // state with no grants and non-empty retained restrictions.
            if let purpose = entry.purpose {
                return grants.contains { g in
                    let p = g["purpose"] as? String
                    let c = g["channel"] as? String
                    let s = g["status"] as? String
                    let purposeMatch = p == purpose || p == "*"
                    let channelMatch = entry.channel == nil || c == entry.channel || c == "*"
                    return purposeMatch && channelMatch && (s == "denied" || s == "revoked")
                }
            }
            if grants.isEmpty { return false }
            return !grants.contains { ($0["status"] as? String) == "granted" }
        }
        // Legacy/pre-consent rows have no purpose; they are never newly queued
        // while consent is configured (enqueue fails closed), so only a
        // configured state with no granted consent revokes them in flight.
        if entry.purpose == nil {
            guard let grants = consentGrants else { return false }
            return !grants.contains { ($0["status"] as? String) == "granted" }
        }
        return consentDenied(purpose: entry.purpose, channel: entry.channel)
    }

    private func baseEnvelope(type: String, options: CallOptions?) -> [String: Any] {
        var env: [String: Any] = [:]
        env["type"] = type
        if type != "alias" {
            env["anonymousId"] = anonymousId
            if let userId { env["userId"] = userId }
        }
        if let mid = options?.messageId, !mid.isEmpty {
            env["messageId"] = mid
        } else {
            env["messageId"] = Uuids.uuidv7(now: now())
        }
        env["timestamp"] = (options?.timestamp?.isEmpty == false) ? options!.timestamp! : Jsons.nowIsoZ(now())
        var context: [String: Any] = [
            "library": ["name": libraryName, "version": libraryVersion],
            "locale": Locale.current.identifier,
            "timezone": TimeZone.current.identifier,
        ]
        if let caller = options?.context { context.merge(caller) { _, new in new } }
        context["library"] = ["name": libraryName, "version": libraryVersion]
        env["context"] = context
        if let integrations = options?.integrations, !integrations.isEmpty {
            env["integrations"] = integrations
        }
        return env
    }

    private func precheck(_ env: [String: Any]) -> QueuedAck? {
        let json: String
        do {
            json = try Jsons.stringify(env)
        } catch {
            return rejectInvalid(env)
        }
        if Jsons.utf8Bytes(json) > 32_768 {
            reportError(Problem.synthetic(status: 413, code: "payload_too_large",
                                          title: "Payload too large",
                                          detail: "event exceeds 32768 bytes"), env)
            return .notQueued(reason: "payload_too_large")
        }
        return nil
    }

    private func rejectInvalid(_ env: [String: Any]?) -> QueuedAck {
        reportError(Problem.synthetic(status: 422, code: "invalid_payload",
                                      title: "Invalid payload",
                                      detail: "payload is not JSON-serialisable"), env)
        return .notQueued(reason: "invalid_payload")
    }

    private func jsonClone(_ obj: [String: Any]) -> [String: Any]? {
        guard let data = try? Jsons.data(obj) else { return nil }
        return Jsons.parseObject(data: data)
    }

    private func enqueue(_ env: [String: Any], options: CallOptions?, identityUpdate: IdentityState? = nil) -> QueuedAck {
        if let rejection = precheck(env) { return rejection }
        guard let json = try? Jsons.stringify(env) else { return rejectInvalid(env) }
        let messageId = env["messageId"] as? String ?? ""
        let type = env["type"] as? String ?? ""
        let nowValue = nowMs()
        let occurred = Jsons.parseIsoMillis(env["timestamp"] as? String).map { Int64($0) } ?? nowValue
        var resultAck: QueuedAck = .notQueued(reason: "storage_failed")
        var shouldFlush = false
        ioQueue.sync {
            if storeUnavailable {
                reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                              title: "Storage unavailable",
                                              detail: "queue unavailable; record was not queued"), nil)
                resultAck = .notQueued(reason: "storage_failed")
                return
            }
            var ignored = FlushResult()
            sweepLocked(result: &ignored)
            let entry = StoredEntry(
                seq: 0, messageId: messageId, type: type, envelope: env, json: json,
                byteLen: json.utf8.count, enqueuedAtMs: nowValue, occurredAtMs: occurred,
                firstAttemptAtMs: nil, attempts: 0, nextRetryAtMs: 0,
                state: "persisted", blockedReason: nil, leaseOwner: nil, leaseToken: nil,
                leaseExpiresAtMs: 0, epoch: epoch, userId: env["userId"] as? String,
                purpose: options?.purpose, channel: options?.channel,
                consentVersion: consentVersion, migrated: false
            )
            do {
                let outcome = try store.append(
                    entry: entry, identityUpdate: identityUpdate,
                    policy: config.queueFullPolicy,
                    maxEvents: config.maxQueueEvents,
                    maxBytes: config.maxQueueBytes)
                switch outcome {
                case let .inserted(stored, count, evicted):
                    for victim in evicted {
                        droppedCount += 1
                        config.onQueueDrop?(victim.envelope)
                        reportError(Problem.synthetic(status: 0, code: "queue_evicted",
                                                      title: "Queue capacity eviction",
                                                      detail: "oldest queued record removed"), nil)
                    }
                    resultAck = .queued(messageId: stored.messageId)
                    shouldFlush = count >= max(1, config.flushAt)
                case .duplicateExisting:
                    resultAck = .queued(messageId: messageId)
                case .idConflict:
                    reportError(Problem.synthetic(status: 409, code: "id_conflict",
                                                  title: "Message ID conflict",
                                                  detail: "different payload for existing messageId"), nil)
                    resultAck = .notQueued(reason: "id_conflict")
                case .full:
                    reportError(Problem.synthetic(status: 0, code: "queue_full",
                                                  title: "Queue full",
                                                  detail: "queue capacity reached; record was not queued"), nil)
                    resultAck = .notQueued(reason: "queue_full")
                }
            } catch {
                // Disk/transaction outcome ambiguous: re-read by messageId
                // before reporting failure. If our exact row persisted, accept.
                if let existing = try? store.findByMessageId(messageId) {
                    if QueueStore.sameEnvelope(existing.json, env) {
                        resultAck = .queued(messageId: messageId)
                        return
                    }
                    resultAck = .notQueued(reason: "id_conflict")
                    return
                }
                let code = (error as? StorageError).map { err -> String in
                    if case .unavailable = err { return "storage_unavailable" }
                    return "storage_failed"
                } ?? "storage_failed"
                reportError(Problem.synthetic(status: 0, code: code,
                                              title: "Storage write failed",
                                              detail: "queue append failed; record was not queued"), nil)
                resultAck = .notQueued(reason: "storage_failed")
            }
        }
        if shouldFlush {
            Task { _ = await self.flush() }
        }
        return resultAck
    }

    // ---------------------------------------------------------------- drain

    private func drainLoop() async -> FlushResult {
        var result = FlushResult()
        defer { preferBackgroundTransport = false }
        let useBackground = preferBackgroundTransport
        let activeTokens = await transport.prepareBackgroundRecovery()
        applyBackgroundResults(into: &result)
        ioQueue.sync {
            if !storeUnavailable {
                _ = try? store.releaseStaleLeases(currentOwner: ownerId, activeTokens: activeTokens)
                sweepLocked(result: &result)
            }
        }
        if storeUnavailable {
            result.deferred = 0
            return result
        }
        let maxSeq: Int = ioQueue.sync {
            guard !storeUnavailable else { return 0 }
            return (try? store.maxSeq()) ?? 0
        }
        var guardCount = 0
        while guardCount < 10_000 {
            guardCount += 1
            // Credential/source pause is durable: an unchanged key fingerprint
            // stops all claims/requests (no hot loop); a changed key clears it
            // and resumes the same rows/messageIds.
            var authPaused = false
            ioQueue.sync {
                guard !storeUnavailable else { return }
                let persisted = (try? store.loadMeta().authPauseFingerprint) ?? ""
                if persisted.isEmpty {
                    authPaused = authPausedFingerprint == keyFingerprint
                } else if persisted == keyFingerprint {
                    authPausedFingerprint = persisted
                    authPaused = true
                } else {
                    try? store.setAuthPauseFingerprint("")
                    authPausedFingerprint = ""
                }
            }
            if authPaused { break }
            let eff = effectiveNowMs()
            if pauseUntilMs > eff { break }

            let leaseToken = Uuids.uuidv7()
            let claim: (entries: [StoredEntry], failed: Bool) = ioQueue.sync {
                var lockedResult = FlushResult()
                sweepLocked(result: &lockedResult)
                result.blocked += lockedResult.blocked
                if pauseUntilMs > eff { return ([], false) }
                do {
                    let entries = try store.claimBatch(
                        now: eff, leaseOwner: ownerId, leaseToken: leaseToken,
                        leaseMs: max(1_000, config.leaseMs), maxEvents: batchLimit,
                        maxBytes: 400_000, maxSeq: maxSeq)
                    return (entries, false)
                } catch {
                    reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                                  title: "Storage unavailable",
                                                  detail: "queue claim failed; records retained"), nil)
                    return ([], true)
                }
            }
            if claim.failed { break }
            if claim.entries.isEmpty { break }

            // Revocation and identity-epoch re-check before any wire call.
            var sendable: [StoredEntry] = []
            var blocked: [StoredEntry] = []
            for entry in claim.entries {
                if revokedForEntry(entry) {
                    blocked.append(entry)
                } else {
                    sendable.append(entry)
                }
            }
            if !blocked.isEmpty {
                ioQueue.sync {
                    let deleted = (try? store.complete(token: leaseToken, entries: blocked)) ?? 0
                    guard deleted == blocked.count else { return }
                    for entry in blocked {
                        droppedCount += 1
                        result.blocked += 1
                        config.onQueueDrop?(entry.envelope)
                        reportError(Problem.synthetic(status: 0, code: "consent_revoked",
                                                      title: "Consent revoked",
                                                      detail: "record removed locally before send"), nil)
                    }
                    if let idEntry = blocked.first(where: { $0.type == "identify" }) {
                        dropDependentsLocked(afterSeq: idEntry.seq, epoch: idEntry.epoch,
                                             problem: Problem.synthetic(status: 0, code: "consent_revoked",
                                                                        title: "Consent revoked",
                                                                        detail: "dependent records removed"),
                                             result: &result, asBlocked: true)
                    }
                }
            }
            if sendable.isEmpty { continue }

            // Parse from the persisted immutable JSON, not mutable references.
            var envelopes: [[String: Any]] = []
            var parseFailed = false
            for entry in sendable {
                if let parsed = Jsons.parseObject(entry.json) {
                    envelopes.append(parsed)
                } else {
                    parseFailed = true
                    break
                }
            }
            if parseFailed {
                let bad = sendable[envelopes.count]
                var completedBad = false
                ioQueue.sync {
                    completedBad = ((try? store.complete(token: leaseToken, entries: [bad])) ?? 0) == 1
                    guard completedBad else { return }
                    droppedCount += 1
                    result.rejected += 1
                    reportError(Problem.synthetic(status: 0, code: "storage_corrupt",
                                                  title: "Stored record corrupt",
                                                  detail: "record isolated"), nil)
                }
                if bad.type == "identify" {
                    if completedBad {
                        ioQueue.sync {
                            dropDependentsLocked(afterSeq: bad.seq, epoch: bad.epoch,
                                                 problem: Problem.synthetic(status: 0, code: "storage_corrupt",
                                                                            title: "Stored record corrupt",
                                                                            detail: "dependent records removed"),
                                                 result: &result, asBlocked: false)
                        }
                    }
                    break
                }
                if !completedBad { break }
                continue
            }

            let bodyData: Data
            do {
                bodyData = try Jsons.data(["batch": envelopes])
            } catch {
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            let resp: RawResponse
            do {
                resp = try await transport.post(
                    path: "/v1/batch", body: bodyData,
                    headers: [Self.receiptHeader: "2"],
                    useBackground: useBackground, taskToken: leaseToken)
            } catch {
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            if resp.status == 202 {
                guard let verdict = ReceiptValidator.validate(
                    bodyText: resp.bodyText,
                    submittedMessageIds: sendable.map { $0.messageId })
                else {
                    reportError(Problem.synthetic(
                        status: resp.status, code: "invalid_response",
                        title: "Invalid batch receipt",
                        detail: "receipt failed validation; records retained"), nil)
                    releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                    break
                }
                let deleted = ioQueue.sync {
                    (try? store.complete(token: leaseToken, entries: sendable)) ?? 0
                }
                guard deleted == sendable.count else {
                    reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                                  title: "Storage unavailable",
                                                  detail: "ACK not persisted; records retained for retry"), nil)
                    releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                    break
                }
                attempt = 0
                result.errors.append(contentsOf: verdict.errors)
                var rejectedIdentify: StoredEntry?
                if verdict.isV2 {
                    for (i, entryStatus) in verdict.statuses.enumerated() {
                        let entry = sendable[i]
                        switch entryStatus.status {
                        case "accepted":
                            result.sent += 1
                            if entryStatus.code == "identity_quarantined" {
                                let related = verdict.errors.filter { $0.index == i }
                                reportError(Problem.synthetic(
                                    status: resp.status, code: "identity_quarantined",
                                    title: "Identity quarantined",
                                    detail: related.first?.message ?? "identifier conflict quarantined; event accepted"),
                                    entry.envelope)
                            }
                        case "duplicate":
                            result.duplicates += 1
                        default:
                            result.rejected += 1
                            let related = verdict.errors.filter { $0.index == i }
                            let code = entryStatus.code ?? related.first?.code ?? "invalid_payload"
                            let problem = Problem(
                                type: "https://docs.openengage.dev/problems/\(code)",
                                title: code, status: resp.status,
                                detail: related.first?.message ?? "",
                                code: code,
                                errors: related.map {
                                    FieldError(field: $0.field, code: $0.code, message: $0.message)
                                })
                            reportError(problem, entry.envelope)
                            if entry.type == "identify" { rejectedIdentify = entry }
                        }
                    }
                } else {
                    result.sent += verdict.accepted
                    result.duplicates += verdict.duplicates
                    result.rejected += verdict.rejected
                    let grouped = Dictionary(grouping: verdict.errors.filter { $0.code != "duplicate_event" },
                                             by: { $0.index })
                    for index in grouped.keys.sorted() {
                        let group = grouped[index] ?? []
                        guard let first = group.first else { continue }
                        let target = sendable.indices.contains(index) ? sendable[index] : nil
                        let fieldErrors = group.map {
                            FieldError(field: $0.field, code: $0.code, message: $0.message)
                        }
                        if first.code == "identity_quarantined" {
                            reportError(Problem.synthetic(
                                status: resp.status, code: "identity_quarantined",
                                title: "Identity quarantined",
                                detail: first.message.isEmpty ? "identifier conflict quarantined; event accepted" : first.message),
                                target?.envelope)
                            continue
                        }
                        let problem = Problem(
                            type: "https://docs.openengage.dev/problems/\(first.code)",
                            title: first.code, status: resp.status, detail: first.message,
                            code: first.code, errors: fieldErrors)
                        reportError(problem, target?.envelope)
                        if target?.type == "identify" { rejectedIdentify = target }
                    }
                }
                if let rejectedIdentify {
                    ioQueue.sync {
                        dropDependentsLocked(
                            afterSeq: rejectedIdentify.seq, epoch: rejectedIdentify.epoch,
                            problem: Problem.synthetic(status: resp.status, code: "identify_rejected",
                                                       title: "Identify rejected",
                                                       detail: "dependent records removed"),
                            result: &result, asBlocked: false)
                    }
                    break
                }
                continue
            }

            if resp.status == 409 {
                // Whole-batch 409 (including duplicate_event, single-item, or
                // empty/malformed bodies) never confirms any record.
                reportError(Problem.synthetic(
                    status: 409, code: "invalid_response",
                    title: "Invalid batch response",
                    detail: "batch-level 409 is ambiguous; records retained"), nil)
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            if (200..<300).contains(resp.status) {
                reportError(Problem.synthetic(
                    status: resp.status, code: "invalid_response",
                    title: "Invalid batch response",
                    detail: "non-202 batch success is ambiguous; records retained"), nil)
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            if resp.status == 429 {
                let secs = Backoff.retryAfterSeconds(parsed: resp.retryAfterSeconds)
                let until = effectiveNowMs() + secs * 1000
                ioQueue.sync {
                    pauseUntilMs = until
                    try? store.setPauseUntil(until)
                    _ = try? store.release(token: leaseToken, entries: sendable, nextRetryAtMs: 0)
                }
                scheduleWake(afterMs: secs * 1000)
                break
            }

            if resp.status == 401 || resp.status == 403 {
                // Credential/source policy: pause the queue, preserve every row
                // and messageId, release without attempt/backoff scheduling,
                // persist the key fingerprint, and report one code-only Problem.
                let released = ioQueue.sync {
                    (try? store.release(token: leaseToken, entries: sendable, nextRetryAtMs: 0)) ?? 0
                }
                guard released == sendable.count else { break }
                let shouldReport = authPausedFingerprint != keyFingerprint
                ioQueue.sync {
                    try? store.setAuthPauseFingerprint(keyFingerprint)
                    authPausedFingerprint = keyFingerprint
                }
                if shouldReport {
                    reportError(safeAuthProblem(resp.bodyText, status: resp.status), nil)
                }
                break
            }

            if resp.status == 413 && sendable.count > 1 {
                let halved = max(1, sendable.count / 2)
                ioQueue.sync {
                    batchLimit = min(batchLimit, halved)
                    try? store.setBatchLimit(batchLimit)
                }
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            if resp.status == 408 || resp.status >= 500 || !(400..<500).contains(resp.status) {
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }

            // Non-retryable 4xx: reject and report each envelope only if the
            // exact leased rows are still ours.
            let problem = parseProblem(resp.bodyText, status: resp.status)
            let deleted = ioQueue.sync {
                (try? store.complete(token: leaseToken, entries: sendable)) ?? 0
            }
            guard deleted == sendable.count else {
                reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                              title: "Storage unavailable",
                                              detail: "rejection not persisted; records retained for retry"), nil)
                releaseWithBackoff(sendable, token: leaseToken, nextRetryAtMs: nil)
                break
            }
            result.rejected += sendable.count
            for e in sendable { reportError(problem, e.envelope) }
            if let idEntry = sendable.first(where: { $0.type == "identify" }) {
                ioQueue.sync {
                    dropDependentsLocked(afterSeq: idEntry.seq, epoch: idEntry.epoch,
                                         problem: problem, result: &result, asBlocked: false)
                }
                break
            }
        }
        result.deferred = ioQueue.sync {
            guard !storeUnavailable else { return 0 }
            return (try? store.countWithin(maxSeq: maxSeq)) ?? 0
        }
        return result
    }

    private func applyBackgroundResults(into result: inout FlushResult) {
        let completed = transport.takeCompletedBackgroundResults()
        guard !completed.isEmpty else { return }
        for item in completed {
            ioQueue.sync {
                if item.error != nil {
                    _ = releaseBackgroundLocked(token: item.token, messageIds: item.messageIds)
                    return
                }
                guard let status = item.status, let body = item.bodyText else {
                    _ = releaseBackgroundLocked(token: item.token, messageIds: item.messageIds)
                    return
                }
                if status == 202 {
                    guard let verdict = ReceiptValidator.validate(
                        bodyText: body, submittedMessageIds: item.messageIds)
                    else {
                        if releaseBackgroundLocked(token: item.token, messageIds: item.messageIds) {
                            reportError(Problem.synthetic(
                                status: status, code: "invalid_response",
                                title: "Invalid batch receipt",
                                detail: "background receipt failed validation; records retained"), nil)
                        }
                        return
                    }
                    let entries = (try? store.entriesByMessageIds(item.messageIds)) ?? []
                    guard entries.count == item.messageIds.count,
                          entries.map({ $0.messageId }) == item.messageIds
                    else { return }
                    let deleted = (try? store.complete(token: item.token, messageIds: item.messageIds)) ?? 0
                    guard deleted == item.messageIds.count else { return }
                    result.sent += verdict.accepted
                    result.duplicates += verdict.duplicates
                    result.rejected += verdict.rejected
                    result.errors.append(contentsOf: verdict.errors)
                    if !verdict.isV2 {
                        let grouped = Dictionary(grouping: verdict.errors.filter { $0.code != "duplicate_event" },
                                                 by: { $0.index })
                        for index in grouped.keys.sorted() {
                            let group = grouped[index] ?? []
                            guard let first = group.first else { continue }
                            let target = entries.indices.contains(index) ? entries[index] : nil
                            let fieldErrors = group.map {
                                FieldError(field: $0.field, code: $0.code, message: $0.message)
                            }
                            reportError(Problem(
                                type: "https://docs.openengage.dev/problems/\(first.code)",
                                title: first.code, status: status, detail: first.message,
                                code: first.code, errors: fieldErrors), target?.envelope)
                        }
                    } else {
                        for (i, st) in verdict.statuses.enumerated() where st.status == "rejected" {
                            let target = entries.indices.contains(i) ? entries[i] : nil
                            let code = st.code ?? "invalid_payload"
                            let related = verdict.errors.filter { $0.index == i }
                            reportError(Problem(
                                type: "https://docs.openengage.dev/problems/\(code)",
                                title: code, status: status,
                                detail: related.first?.message ?? "rejected",
                                code: code,
                                errors: related.map {
                                    FieldError(field: $0.field, code: $0.code, message: $0.message)
                                }), target?.envelope)
                        }
                    }
                    return
                }
                if status == 409 {
                    if releaseBackgroundLocked(token: item.token, messageIds: item.messageIds) {
                        reportError(Problem.synthetic(
                            status: 409, code: "invalid_response",
                            title: "Invalid batch response",
                            detail: "background batch-level 409 is ambiguous; records retained"), nil)
                    }
                    return
                }
                if (200..<300).contains(status) {
                    if releaseBackgroundLocked(token: item.token, messageIds: item.messageIds) {
                        reportError(Problem.synthetic(
                            status: status, code: "invalid_response",
                            title: "Invalid batch response",
                            detail: "non-202 background batch success is ambiguous; records retained"), nil)
                    }
                    return
                }
                if status == 401 || status == 403 {
                    let released = (try? store.release(
                        token: item.token, messageIds: item.messageIds,
                        nextRetryAtMs: 0)) ?? 0
                    guard released == item.messageIds.count, !item.messageIds.isEmpty else { return }
                    let shouldReport = authPausedFingerprint != keyFingerprint
                    try? store.setAuthPauseFingerprint(keyFingerprint)
                    authPausedFingerprint = keyFingerprint
                    if shouldReport {
                        reportError(safeAuthProblem(body, status: status), nil)
                    }
                    return
                }
                if [400, 410, 415, 422].contains(status) ||
                    (status == 413 && item.messageIds.count == 1) {
                    let deleted = (try? store.complete(
                        token: item.token, messageIds: item.messageIds)) ?? 0
                    guard deleted == item.messageIds.count, !item.messageIds.isEmpty else { return }
                    result.rejected += item.messageIds.count
                    reportError(parseProblem(body, status: status), nil)
                    return
                }
                _ = releaseBackgroundLocked(token: item.token, messageIds: item.messageIds)
            }
        }
    }

    /// Releases a background result only when the exact rows are still leased
    /// by its token; returns false for stale callbacks (no diagnostics/counts).
    private func releaseBackgroundLocked(token: String, messageIds: [String]) -> Bool {
        let delay = Int64(Backoff.delayMs(attempt: attempt))
        let retryAt = effectiveNowMs() + delay
        let released = (try? store.release(token: token, messageIds: messageIds,
                                           nextRetryAtMs: retryAt)) ?? 0
        guard released == messageIds.count, !messageIds.isEmpty else { return false }
        attempt += 1
        return true
    }

    private func dropDependentsLocked(afterSeq: Int, epoch: Int, problem: Problem,
                                      result: inout FlushResult, asBlocked: Bool) {
        let removed = (try? store.dropDependents(afterSeq: afterSeq, epoch: epoch)) ?? []
        for entry in removed {
            if asBlocked {
                result.blocked += 1
                droppedCount += 1
                config.onQueueDrop?(entry.envelope)
                reportError(problem, nil)
            } else {
                result.rejected += 1
                droppedCount += 1
                config.onQueueDrop?(entry.envelope)
                reportError(problem, entry.envelope)
            }
        }
    }

    private func releaseWithBackoff(_ entries: [StoredEntry], token: String, nextRetryAtMs: Int64?) {
        let delay = Int64(Backoff.delayMs(attempt: attempt))
        attempt += 1
        let retryAt = nextRetryAtMs ?? (effectiveNowMs() + delay)
        ioQueue.sync {
            _ = try? store.release(token: token, entries: entries, nextRetryAtMs: retryAt)
        }
        if nextRetryAtMs == nil {
            scheduleWake(afterMs: delay)
        }
    }

    private func sweepLocked(result: inout FlushResult) {
        let eff = effectiveNowMs()
        let removed = (try? store.sweep(
            now: eff, ttlMs: config.unattemptedTtlMs,
            budgetMs: config.retryBudgetMs, safetyMarginMs: config.retrySafetyMarginMs)) ?? []
        for rec in removed {
            droppedCount += 1
            config.onQueueDrop?(rec.entry.envelope)
            switch rec.code {
            case "retry_budget_exhausted":
                reportError(Problem.synthetic(
                    status: 0, code: "retry_budget_exhausted",
                    title: "Retry budget exhausted",
                    detail: "ambiguous-outcome retry window elapsed; record not resent under a new ID"), nil)
            case "consent_revoked":
                result.blocked += 1
                reportError(Problem.synthetic(
                    status: 0, code: "consent_revoked", title: "Consent revoked",
                    detail: "record removed locally without server acceptance"), nil)
            default:
                reportError(Problem.synthetic(
                    status: 0, code: "queue_expired", title: "Queue record expired",
                    detail: "unattempted record exceeded local TTL"), nil)
            }
        }
    }

    private func scheduleWake(afterMs: Int64) {
        wakeItem?.cancel()
        let seconds = Double(max(0, afterMs)) / 1000
        let item = DispatchWorkItem { [weak self] in
            Task { @MainActor [weak self] in _ = await self?.flush() }
        }
        wakeItem = item
        ioQueue.asyncAfter(deadline: .now() + seconds, execute: item)
    }

    private func scheduleTimer() {
        timerItem?.cancel()
        let interval = Double(min(600_000, max(1_000, config.flushIntervalMs))) / 1000
        let item = DispatchWorkItem { [weak self] in
            Task { @MainActor [weak self] in
                guard let self, !self.closed else { return }
                _ = await self.flush()
                self.scheduleTimer()
            }
        }
        timerItem = item
        ioQueue.asyncAfter(deadline: .now() + interval, execute: item)
    }

    // --------------------------------------------------------------- time

    private func nowMs() -> Int64 {
        Int64(now().timeIntervalSince1970 * 1000)
    }

    /// Effective monotonic-enough clock: persisted high-water mark means a
    /// clock moving backwards never extends retry/TTL deadlines.
    private func effectiveNowMs() -> Int64 {
        let t = nowMs()
        if t > nowHwmMs { nowHwmMs = t }
        return nowHwmMs
    }

    // --------------------------------------------------------------- storage

    private func persistIdentityLocked() {
        let state = IdentityState(userId: userId, traits: traits, anonymousId: anonymousId,
                                  consentGrants: consentGrants,
                                  consentVersion: consentVersion, epoch: epoch)
        do {
            try store.saveIdentity(state)
        } catch {
            reportError(Problem.synthetic(status: 0, code: "storage_unavailable",
                                          title: "Storage unavailable",
                                          detail: "identity save failed"), nil)
        }
    }

    // --------------------------------------------------------------- parsing

    /// Safe credential/source-policy diagnostic: parsed code only, no detail,
    /// field errors or envelope values.
    private func safeAuthProblem(_ text: String, status: Int) -> Problem {
        let parsed = parseProblem(text, status: status)
        let code = parsed.code.isEmpty ? codeForStatus(status) : parsed.code
        return Problem.synthetic(status: status, code: code,
                                 title: "HTTP \(status)", detail: "")
    }

    private func parseProblem(_ text: String, status: Int) -> Problem {
        guard let obj = Jsons.parseObject(text) else {
            return Problem.synthetic(status: status, code: codeForStatus(status),
                                     title: "HTTP \(status)", detail: "")
        }
        var errors: [FieldError] = []
        if let errs = obj["errors"] as? [[String: Any]] {
            errors = errs.map {
                FieldError(field: $0["field"] as? String ?? "",
                           code: $0["code"] as? String ?? "",
                           message: $0["message"] as? String ?? "")
            }
        }
        return Problem(
            type: (obj["type"] as? String) ?? "about:blank",
            title: (obj["title"] as? String) ?? "HTTP \(status)",
            status: (obj["status"] as? NSNumber)?.intValue ?? status,
            detail: obj["detail"] as? String ?? "",
            instance: obj["instance"] as? String ?? "",
            code: (obj["code"] as? String) ?? codeForStatus(status),
            request_id: obj["request_id"] as? String ?? "",
            errors: errors
        )
    }

    private func codeForStatus(_ status: Int) -> String {
        switch status {
        case 400: return "invalid_payload"
        case 401: return "invalid_api_key"
        case 403: return "insufficient_scope"
        case 404: return "not_found"
        case 408: return "timeout"
        case 409: return "duplicate_event"
        case 410: return "user_erased"
        case 413: return "payload_too_large"
        case 415: return "unsupported_media_type"
        case 422: return "invalid_payload"
        case 429: return "rate_limited"
        case 500...599: return "internal_error"
        default: return "error"
        }
    }

    private func reportError(_ problem: Problem, _ envelope: QueuedEnvelope?) {
        config.onError?(problem, envelope)
    }
}

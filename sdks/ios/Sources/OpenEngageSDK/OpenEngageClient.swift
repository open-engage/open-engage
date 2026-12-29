import Foundation

/**
 * iOS SDK client (CARD-014, 05 §3.3). Durable JSONL file queue surviving
 * termination, foreground + background URLSession flush, identity-ack
 * ordering, consent gate. Public API is `@MainActor`; queue file I/O runs
 * on an internal serial queue. Errors surface via callbacks/results and
 * never crash the host app (corrupt lines are skipped, valid lines kept,
 * one error reported).
 */
@MainActor
public final class OpenEngageClient {
    public private(set) var droppedCount: Int = 0

    private let config: OpenEngageConfig
    private let store: QueueStore
    private let transport: HTTPTransport
    private let now: () -> Date
    private let ioQueue = DispatchQueue(label: "dev.openengage.sdk.queue")

    private var entries: [StoredEntry] = []
    private var nextSeq = 1
    private var loadDeferred = false
    private var pendingRewrite = false

    private var userId: String?
    private var traits: [String: Any] = [:]
    private var anonymousId: String = ""
    private var consentGrants: [[String: Any]]?

    private var attempt = 0
    private var pauseUntil: Date?
    private var nextRetryAt: Date?
    private var flushTask: Task<FlushResult, Never>?
    private var preferBackgroundTransport = false
    private var timerItem: DispatchWorkItem?
    private var lifecycleObserver: LifecycleObserver?

    public init(
        config: OpenEngageConfig,
        directoryURL: URL? = nil,
        transport: HTTPTransport? = nil,
        now: @escaping () -> Date = { Date() }
    ) {
        self.config = config
        self.store = QueueStore(directory: directoryURL ?? QueueStore.defaultDirectory())
        self.transport = transport ?? URLSessionTransport(apiHost: config.apiHost, writeKey: config.writeKey)
        self.now = now

        ioQueue.sync {
            loadLocked()
            // Deferred-load merge happens inside ensureLoadedLocked() on first use.
            if anonymousId.isEmpty {
                anonymousId = Uuids.anonymousId(now: now())
                saveIdentityLocked()
            }
            pruneExpiredLocked()
            enforceCapsLocked()
        }
        lifecycleObserver = LifecycleObserver(client: self)
        scheduleTimer()
    }

    // ------------------------------------------------------------------ API

    public func identify(userId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if consentDenied() { return .notQueued(reason: "consent_denied") }
        guard !userId.isEmpty, userId.count <= 256 else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "identify", options: options)
        env["userId"] = userId
        env["anonymousId"] = anonymousId
        env["traits"] = traits
        if let rejection = precheck(env) { return rejection }
        ioQueue.sync {
            self.userId = userId
            self.traits = traits
            saveIdentityLocked()
        }
        return enqueue(env)
    }

    public func track(event: String, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if consentDenied() { return .notQueued(reason: "consent_denied") }
        guard !event.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "track", options: options)
        env["event"] = event
        env["properties"] = properties
        return enqueue(env)
    }

    public func page(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if consentDenied() { return .notQueued(reason: "consent_denied") }
        var env = baseEnvelope(type: "page", options: options)
        if let name, !name.isEmpty { env["name"] = name }
        env["properties"] = properties
        return enqueue(env)
    }

    public func screen(name: String? = nil, properties: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if consentDenied() { return .notQueued(reason: "consent_denied") }
        var env = baseEnvelope(type: "screen", options: options)
        if let name, !name.isEmpty { env["name"] = name }
        env["properties"] = properties
        return enqueue(env)
    }

    public func group(groupId: String, traits: [String: Any] = [:], options: CallOptions? = nil) async -> QueuedAck {
        if consentDenied() { return .notQueued(reason: "consent_denied") }
        guard !groupId.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "group", options: options)
        env["groupId"] = groupId
        env["traits"] = traits
        return enqueue(env)
    }

    public func alias(previousId: String, newId: String, options: CallOptions? = nil) async -> QueuedAck {
        guard !previousId.isEmpty, !newId.isEmpty else { return rejectInvalid(nil) }
        var env = baseEnvelope(type: "alias", options: options)
        env.removeValue(forKey: "anonymousId")
        env["userId"] = newId
        env["previousId"] = previousId
        return enqueue(env)
    }

    public func consent(_ input: ConsentInput) async -> ConsentResult {
        guard !input.grants.isEmpty else { return ConsentResult(queued: true) }
        let grants = input.grants.map { ["channel": $0.channel, "purpose": $0.purpose, "status": $0.status] as [String: Any] }
        ioQueue.sync {
            self.consentGrants = grants
            saveIdentityLocked()
        }
        if let userId {
            let encoded = userId.addingPercentEncoding(withAllowedCharacters: .urlPathAllowed) ?? userId
            for grant in input.grants {
                let body: [String: Any] = [
                    "channel": grant.channel, "purpose": grant.purpose,
                    "status": grant.status, "source": "api",
                ]
                do {
                    let data = try Jsons.data(body)
                    let resp = try await transport.post(
                        path: "/v1/profiles/\(encoded)/consents", body: data, useBackground: false)
                    if !(200..<300).contains(resp.status) {
                        reportError(parseProblem(resp.bodyText, status: resp.status), nil)
                    }
                } catch {
                    reportError(Problem.synthetic(status: 0, code: "network_error", title: "Network error", detail: "consent request failed"), nil)
                }
            }
        }
        return ConsentResult(queued: true)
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

    public func registerDevice(userId: String? = nil, token: String, platform: String = "ios", provider: String? = nil, locale: String? = nil) async -> [String: Any] {
        var body: [String: Any] = ["user_id": userId ?? self.userId ?? "", "token": token, "platform": platform]
        if let provider { body["provider"] = provider }
        if let locale { body["locale"] = locale }
        return await apiCall(method: "POST", path: "/v1/devices", body: body)
    }

    public func unregisterDevice(userId: String? = nil, token: String) async -> [String: Any] {
        await apiCall(method: "POST", path: "/v1/devices/unregister", body: ["user_id": userId ?? self.userId ?? "", "token": token])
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
        await apiCall(method: "POST", path: "/v1/in-app/messages/\(messageId)/read", body: ["user_id": userId ?? self.userId ?? "", "status": status])
    }

    public func trackEngagement(eventType: String, userId: String? = nil, messageId: String? = nil, channel: String = "email", occurredAt: String? = nil, dedupeKey: String? = nil, metadata: [String: Any] = [:]) async -> [String: Any] {
        var body: [String: Any] = ["event_type": eventType, "user_id": userId ?? self.userId ?? "", "channel": channel, "metadata": metadata]
        if let messageId { body["message_id"] = messageId }
        if let occurredAt { body["occurred_at"] = occurredAt }
        if let dedupeKey { body["dedupe_key"] = dedupeKey }
        return await apiCall(method: "POST", path: "/v1/engagement", body: body)
    }

    public func engagementSummary(days: Int? = nil) async -> [String: Any] {
        let path = days != nil ? "/v1/engagement/summary?days=\(days!)" : "/v1/engagement/summary"
        return await apiCall(method: "GET", path: path)
    }

    public func reset() async {
        _ = await flush()
        ioQueue.sync {
            self.userId = nil
            self.traits = [:]
            self.anonymousId = Uuids.anonymousId(now: now())
            saveIdentityLocked()
        }
        // Queue and consent intentionally untouched (05 §2.4).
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

    // -------------------------------------------------------------- enqueue

    private func consentDenied() -> Bool {
        guard let grants = consentGrants, !grants.isEmpty else { return false }
        return !grants.contains { ($0["status"] as? String) == "granted" }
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

    /// Returns a rejection ack (and fires onError) when the envelope is
    /// unserialisable or over the 32,768 B per-event cap (05 §2.5).
    private func precheck(_ env: [String: Any]) -> QueuedAck? {
        let json: String
        do {
            json = try Jsons.stringify(env)
        } catch {
            return rejectInvalid(env)
        }
        if Jsons.utf8Bytes(json) > 32_768 {
            reportError(Problem.synthetic(status: 413, code: "payload_too_large", title: "Payload too large", detail: "event exceeds 32768 bytes"), env)
            return .notQueued(reason: "payload_too_large")
        }
        return nil
    }

    private func rejectInvalid(_ env: [String: Any]?) -> QueuedAck {
        reportError(Problem.synthetic(status: 422, code: "invalid_payload", title: "Invalid payload", detail: "payload is not JSON-serialisable"), env)
        return .notQueued(reason: "invalid_payload")
    }

    private func enqueue(_ env: [String: Any]) -> QueuedAck {
        if let rejection = precheck(env) { return rejection }
        let messageId = env["messageId"] as? String ?? ""
        var queuedCount = 0
        ioQueue.sync {
            ensureLoadedLocked()
            let entry = StoredEntry(seq: nextSeq, envelope: env, json: (try? Jsons.stringify(env)) ?? "{}")
            nextSeq += 1
            entries.append(entry)
            do {
                try store.append(entry)
            } catch {
                pendingRewrite = true
                reportError(Problem.synthetic(status: 0, code: "storage_unavailable", title: "Storage unavailable", detail: "queue append failed"), env)
            }
            pruneExpiredLocked()
            enforceCapsLocked()
            queuedCount = entries.count
        }
        if queuedCount >= max(1, config.flushAt) {
            Task { _ = await self.flush() }
        }
        return .queued(messageId: messageId)
    }

    // ---------------------------------------------------------------- drain

    private func drainLoop() async -> FlushResult {
        var result = FlushResult()
        defer { preferBackgroundTransport = false }
        let useBackground = preferBackgroundTransport
        while true {
            if let pauseUntil, pauseUntil > now() { break }
            if let nextRetryAt, nextRetryAt > now() { break }

            let snapshot: [StoredEntry] = ioQueue.sync {
                ensureLoadedLocked()
                return entries
            }
            if snapshot.isEmpty { break }

            // Batch prefix: ≤250, ≤400,000 B, ends after first identify (ack ordering).
            var batch: [StoredEntry] = []
            var bodyBytes = "{\"batch\":[]}".utf8.count
            for entry in snapshot {
                if batch.count >= 250 { break }
                let extra = entry.json.utf8.count + (batch.isEmpty ? 0 : 1)
                if !batch.isEmpty && bodyBytes + extra > 400_000 { break }
                batch.append(entry)
                bodyBytes += extra
                if (entry.envelope["type"] as? String) == "identify" { break }
            }
            if batch.isEmpty { break }

            let bodyData: Data
            do {
                bodyData = try Jsons.data(["batch": batch.map { $0.envelope }])
            } catch {
                scheduleBackoff()
                break
            }
            let resp: RawResponse
            do {
                resp = try await transport.post(path: "/v1/batch", body: bodyData, useBackground: useBackground)
            } catch {
                scheduleBackoff()
                break
            }

            if (200..<300).contains(resp.status) {
                guard let body = try? JSONDecoder().decode(BatchBody.self, from: Data(resp.bodyText.utf8)),
                      body.acknowledges(batch.count) else {
                    scheduleBackoff()
                    break
                }
                attempt = 0
                var identifyProblem: Problem?
                result.sent += body.accepted
                result.duplicates += body.duplicates
                result.rejected += body.rejected
                result.errors.append(contentsOf: body.errors)
                for entry in body.errors {
                    if entry.code == "duplicate_event" || entry.code == "identity_quarantined" { continue }
                    let target = batch.indices.contains(entry.index) ? batch[entry.index].envelope : nil
                    let problem = Problem(
                        type: "https://docs.openengage.dev/problems/\(entry.code)",
                        title: entry.code, status: resp.status, detail: entry.message,
                        code: entry.code,
                        errors: [FieldError(field: entry.field, code: entry.code, message: entry.message)]
                    )
                    reportError(problem, target)
                    if (target?["type"] as? String) == "identify" { identifyProblem = problem }
                }
                removeEntries(seqs: Set(batch.map { $0.seq }))
                if let identifyProblem {
                    dropHeld(problem: identifyProblem, result: &result)
                    break
                }
                continue
            }
            if resp.status == 409 {
                let problem = parseProblem(resp.bodyText, status: resp.status)
                if problem.code == "duplicate_event" {
                    attempt = 0
                    result.duplicates += batch.count
                    removeEntries(seqs: Set(batch.map { $0.seq }))
                    continue
                }
                if let ra = resp.retryAfterSeconds {
                    pauseUntil = now().addingTimeInterval(TimeInterval(min(3600, max(1, ra))))
                    scheduleWake(afterSeconds: TimeInterval(min(3600, max(1, ra))))
                    break
                }
                result.rejected += batch.count
                removeEntries(seqs: Set(batch.map { $0.seq }))
                for e in batch { reportError(problem, e.envelope) }
                if batch.contains(where: { ($0.envelope["type"] as? String) == "identify" }) {
                    dropHeld(problem: problem, result: &result)
                    break
                }
                continue
            }
            if resp.status == 429 {
                let secs = min(3600, max(1, resp.retryAfterSeconds ?? 1))
                pauseUntil = now().addingTimeInterval(TimeInterval(secs))
                scheduleWake(afterSeconds: TimeInterval(secs))
                break
            }
            if resp.status == 408 || resp.status >= 500 {
                scheduleBackoff()
                break
            }
            // Non-retryable 4xx: drop batch, report each envelope.
            let problem = parseProblem(resp.bodyText, status: resp.status)
            result.rejected += batch.count
            let hadIdentify = batch.contains { ($0.envelope["type"] as? String) == "identify" }
            removeEntries(seqs: Set(batch.map { $0.seq }))
            for e in batch { reportError(problem, e.envelope) }
            if hadIdentify {
                dropHeld(problem: problem, result: &result)
                break
            }
        }
        return result
    }

    private func removeEntries(seqs: Set<Int>) {
        ioQueue.sync {
            entries.removeAll { seqs.contains($0.seq) }
            rewriteLocked()
        }
    }

    private func dropHeld(problem: Problem, result: inout FlushResult) {
        let held: [StoredEntry] = ioQueue.sync {
            let all = entries
            entries = []
            rewriteLocked()
            return all
        }
        for entry in held {
            result.rejected += 1
            reportError(problem, entry.envelope)
        }
    }

    private func scheduleBackoff() {
        let delayMs = Backoff.delayMs(attempt: attempt)
        attempt += 1
        nextRetryAt = now().addingTimeInterval(TimeInterval(delayMs) / 1000)
        scheduleWake(afterSeconds: TimeInterval(delayMs) / 1000)
    }

    private func scheduleWake(afterSeconds: TimeInterval) {
        let item = DispatchWorkItem { [weak self] in
            Task { @MainActor [weak self] in _ = await self?.flush() }
        }
        ioQueue.asyncAfter(deadline: .now() + max(0, afterSeconds), execute: item)
    }

    private func scheduleTimer() {
        timerItem?.cancel()
        let interval = Double(min(600_000, max(1_000, config.flushIntervalMs))) / 1000
        let item = DispatchWorkItem { [weak self] in
            Task { @MainActor [weak self] in
                _ = await self?.flush()
                self?.scheduleTimer()
            }
        }
        timerItem = item
        ioQueue.asyncAfter(deadline: .now() + interval, execute: item)
    }

    // --------------------------------------------------------------- storage
    // All *Locked helpers run on ioQueue.

    private func loadLocked() {
        // Identity (corrupt file -> defaults + one error, never crash).
        if store.identityFileExists() {
            if let state = store.loadIdentity() {
                userId = state.userId
                traits = state.traits
                anonymousId = state.anonymousId ?? ""
                consentGrants = state.consentGrants
            } else {
                reportError(Problem.synthetic(status: 0, code: "storage_corrupt", title: "Stored state corrupt", detail: "identity record discarded"), nil)
            }
        }
        do {
            let (loaded, corrupt) = try store.loadEntries()
            entries = loaded
            nextSeq = (loaded.map { $0.seq }.max() ?? 0) + 1
            loadDeferred = false
            if corrupt > 0 {
                reportError(Problem.synthetic(status: 0, code: "storage_corrupt", title: "Stored queue corrupt", detail: "\(loaded.count) valid envelopes recovered"), nil)
            }
        } catch {
            // Deferred load: queue in memory and merge on first successful load.
            entries = []
            nextSeq = 1
            loadDeferred = true
            reportError(Problem.synthetic(status: 0, code: "storage_corrupt", title: "Stored queue unavailable", detail: "queue load deferred; events held in memory"), nil)
        }
    }

    private func ensureLoadedLocked() {
        guard loadDeferred || pendingRewrite else { return }
        do {
            let (loaded, corrupt) = try store.loadEntries()
            if loadDeferred {
                // Memory entries were created while the file was unreadable;
                // renumber after the loaded prefix and persist the merge.
                var merged = loaded
                var seq = (loaded.map { $0.seq }.max() ?? 0) + 1
                for entry in entries {
                    merged.append(StoredEntry(seq: seq, envelope: entry.envelope, json: entry.json))
                    seq += 1
                }
                nextSeq = seq
                entries = merged
                loadDeferred = false
                if corrupt > 0 {
                    reportError(Problem.synthetic(status: 0, code: "storage_corrupt", title: "Stored queue corrupt", detail: "corrupt lines discarded on merge"), nil)
                }
            }
            pendingRewrite = false
            rewriteLocked()
        } catch {
            // Still deferred; keep in-memory queue.
        }
    }

    private func rewriteLocked() {
        do {
            try store.rewriteAll(entries)
            pendingRewrite = false
        } catch {
            pendingRewrite = true
        }
    }

    private func saveIdentityLocked() {
        let state = IdentityState(userId: userId, traits: traits, anonymousId: anonymousId, consentGrants: consentGrants)
        do {
            try store.saveIdentity(state)
        } catch {
            reportError(Problem.synthetic(status: 0, code: "storage_unavailable", title: "Storage unavailable", detail: "identity save failed"), nil)
        }
    }

    private func pruneExpiredLocked() {
        let cutoffMs = now().timeIntervalSince1970 * 1000 - 30 * 24 * 60 * 60 * 1000
        var kept: [StoredEntry] = []
        var droppedAny = false
        for entry in entries {
            let ts = entry.envelope["timestamp"] as? String
            if let ms = Jsons.parseIsoMillis(ts), ms < cutoffMs {
                droppedCount += 1
                droppedAny = true
                config.onQueueDrop?(entry.envelope)
            } else {
                kept.append(entry)
            }
        }
        if droppedAny {
            entries = kept
            rewriteLocked()
        }
    }

    private func enforceCapsLocked() {
        var droppedAny = false
        while entries.count > max(1, config.maxQueueEvents) {
            let removed = entries.removeFirst()
            droppedCount += 1
            droppedAny = true
            config.onQueueDrop?(removed.envelope)
        }
        var total = entries.reduce(0) { $0 + $1.json.utf8.count }
        while !entries.isEmpty && total > max(65_536, config.maxQueueBytes) {
            let removed = entries.removeFirst()
            total -= removed.json.utf8.count
            droppedCount += 1
            droppedAny = true
            config.onQueueDrop?(removed.envelope)
        }
        if droppedAny { rewriteLocked() }
    }

    // --------------------------------------------------------------- parsing

    private struct BatchBody: Decodable {
        let received, accepted, duplicates, rejected: Int
        let errors: [BatchErrorEntry]

        func acknowledges(_ count: Int) -> Bool {
            received == count &&
                [accepted, duplicates, rejected].allSatisfy { (0...count).contains($0) } &&
                accepted + duplicates + rejected == count
        }
    }

    private func parseProblem(_ text: String, status: Int) -> Problem {
        guard let obj = Jsons.parseObject(text) else {
            return Problem.synthetic(status: status, code: codeForStatus(status), title: "HTTP \(status)", detail: "")
        }
        var errors: [FieldError] = []
        if let errs = obj["errors"] as? [[String: Any]] {
            errors = errs.map {
                FieldError(field: $0["field"] as? String ?? "", code: $0["code"] as? String ?? "", message: $0["message"] as? String ?? "")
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

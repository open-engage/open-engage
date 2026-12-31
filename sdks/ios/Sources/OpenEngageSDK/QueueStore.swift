import Foundation
import SQLite3

private let SQLITE_TRANSIENT = unsafeBitCast(-1, to: sqlite3_destructor_type.self)

enum StorageError: Error {
    case open(String)
    case query(String)
    case unavailable(String)
}

struct StoredEntry {
    var seq: Int
    var messageId: String
    var type: String
    var envelope: [String: Any]
    var json: String
    var byteLen: Int
    var enqueuedAtMs: Int64
    var occurredAtMs: Int64
    var firstAttemptAtMs: Int64?
    var attempts: Int
    var nextRetryAtMs: Int64
    var state: String
    var blockedReason: String?
    var leaseOwner: String?
    var leaseToken: String?
    var leaseExpiresAtMs: Int64
    var epoch: Int
    var userId: String?
    var purpose: String?
    var channel: String?
    var consentVersion: Int
    var migrated: Bool
}

struct IdentityState {
    var userId: String?
    var traits: [String: Any] = [:]
    var anonymousId: String?
    /// nil = consent never configured (legacy/compatible default allow).
    /// []  = configured but no grants remain (fail closed after reset/revoke).
    var consentGrants: [[String: Any]]?
    var consentVersion: Int = 0
    var epoch: Int = 0
}

struct StoreMeta {
    var epoch: Int = 0
    var consentVersion: Int = 0
    var pauseUntilMs: Int64 = 0
    var nowHwmMs: Int64 = 0
    var batchLimit: Int = 250
    /// SHA-256 hex of the write key that received 401/403; non-empty means
    /// the queue stays paused until the credential fingerprint changes.
    var authPauseFingerprint: String = ""
}

struct Snapshot {
    var entries: [StoredEntry]
    var identity: IdentityState
    var meta: StoreMeta
    var corruptState: Bool
}

struct RemovedRecord {
    let entry: StoredEntry
    let code: String
}

enum AppendOutcome {
    case inserted(entry: StoredEntry, count: Int, evicted: [StoredEntry])
    case duplicateExisting(StoredEntry)
    case idConflict
    case full
}

struct LegacyMigrationReport {
    var entriesMigrated: Int = 0
    var corruptLines: Int = 0
    var identityCorrupt: Bool = false
    var failed: Bool = false
}

/// Local storage is isolated per normalized `apiHost`; the default host keeps
/// the legacy/root location for migration compatibility, other hosts get a
/// stable hashed subdirectory so queue, identity, consent and background
/// artifacts never cross-replay when config points at another host.
enum HostScope {
    static let defaultApiHost = "http://localhost:8080"

    static func normalize(_ raw: String) -> String {
        var value = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        while value.hasSuffix("/") { value.removeLast() }
        return value.isEmpty ? defaultApiHost : value
    }

    static func scopedDirectory(base: URL, apiHost: String) -> URL {
        let normalized = normalize(apiHost)
        guard normalized != defaultApiHost else { return base }
        return base
            .appendingPathComponent("hosts", isDirectory: true)
            .appendingPathComponent("host-\(String(hostHash(normalized), radix: 16))", isDirectory: true)
    }

    private static func hostHash(_ normalized: String) -> UInt64 {
        var hash: UInt64 = 0xcbf29ce484222325
        for byte in normalized.utf8 {
            hash ^= UInt64(byte)
            hash = hash &* 0x100000001b3
        }
        return hash
    }

    /// Background URLSession identifiers are process-global; non-default hosts
    /// get a distinct identifier so tasks/results cannot cross-replay.
    static func scopedBackgroundIdentifier(base: String, apiHost: String) -> String {
        let normalized = normalize(apiHost)
        guard normalized != defaultApiHost else { return base }
        return "\(base).host-\(String(hostHash(normalized), radix: 16))"
    }
}

/// Durable local store for queue records, identity, consent and metadata in a
/// single SQLite database (05 §3.3, A06). Every state transition that the SDK
/// relies on for crash recovery (append, claim/in-flight lease, ACK deletion,
/// release with retry deadline, consent/identity writes) is one transaction.
/// Legacy `queue-v1.jsonl` / `identity-v1.json` are migrated line-by-line,
/// verified by read-back, and only then removed.
final class QueueStore {
    let directory: URL
    let databaseURL: URL
    let legacyQueueURL: URL
    let legacyIdentityURL: URL

    private var db: OpaquePointer?
    private let lock = NSRecursiveLock()

    // Internal fault-injection seams for regression tests (never used by app code).
    var simulateBeforeCommitError: (() throws -> Void)?
    var simulateAfterCommitError: (() throws -> Void)?
    var simulateCompleteBeforeError: (() throws -> Void)?
    var simulateOpenFailure = false
    var simulateConsentWriteFailure = false

    init(directory: URL, apiHost: String = HostScope.defaultApiHost) {
        let scoped = HostScope.scopedDirectory(base: directory, apiHost: apiHost)
        self.directory = scoped
        self.databaseURL = scoped.appendingPathComponent("openengage-v2.sqlite")
        self.legacyQueueURL = scoped.appendingPathComponent("queue-v1.jsonl")
        self.legacyIdentityURL = scoped.appendingPathComponent("identity-v1.json")
    }

    deinit {
        sqlite3_close(db)
    }

    static func defaultDirectory() -> URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first
            ?? FileManager.default.temporaryDirectory
        return base.appendingPathComponent("OpenEngage", isDirectory: true)
    }

    // ------------------------------------------------------------ lifecycle

    func open() throws {
        lock.lock()
        defer { lock.unlock() }
        if db != nil { return }
        if simulateOpenFailure { throw StorageError.unavailable("storage open simulation") }
        do {
            try ensureDirectory()
        } catch {
            throw StorageError.unavailable("directory unavailable: \(error.localizedDescription)")
        }
        var handle: OpaquePointer?
        let flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX
        let rc = sqlite3_open_v2(databaseURL.path, &handle, flags, nil)
        guard rc == SQLITE_OK, let handle else {
            let message = handle.flatMap { String(cString: sqlite3_errmsg($0)) } ?? "open failed"
            sqlite3_close(handle)
            throw StorageError.open(message)
        }
        db = handle
        do {
            try execLocked("PRAGMA journal_mode=WAL;")
            try execLocked("PRAGMA synchronous=FULL;")
            try execLocked("PRAGMA busy_timeout=1000;")
            try execLocked("""
            CREATE TABLE IF NOT EXISTS records (
              seq INTEGER PRIMARY KEY,
              message_id TEXT NOT NULL UNIQUE,
              type TEXT NOT NULL,
              envelope_json TEXT NOT NULL,
              byte_len INTEGER NOT NULL,
              enqueued_at INTEGER NOT NULL,
              occurred_at INTEGER NOT NULL,
              first_attempt_at INTEGER,
              attempts INTEGER NOT NULL DEFAULT 0,
              next_retry_at INTEGER NOT NULL DEFAULT 0,
              state TEXT NOT NULL DEFAULT 'persisted',
              blocked_reason TEXT,
              lease_owner TEXT,
              lease_token TEXT,
              lease_expires_at INTEGER NOT NULL DEFAULT 0,
              epoch INTEGER NOT NULL DEFAULT 0,
              user_id TEXT,
              purpose TEXT,
              channel TEXT,
              consent_version INTEGER NOT NULL DEFAULT 0,
              migrated INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_records_ready ON records(state, next_retry_at, seq);
            CREATE INDEX IF NOT EXISTS idx_records_lease ON records(lease_token);
            CREATE INDEX IF NOT EXISTS idx_records_epoch ON records(epoch, seq);
            CREATE TABLE IF NOT EXISTS kv (
              key TEXT PRIMARY KEY,
              value_json TEXT NOT NULL
            );
            """)
            protectDatabaseFiles()
            excludeFromBackup()
        } catch {
            sqlite3_close(handle)
            db = nil
            throw error
        }
    }

    func close() {
        lock.lock()
        defer { lock.unlock() }
        sqlite3_close(db)
        db = nil
    }

    private func ensureOpenLocked() throws {
        if db == nil { try open() }
        guard db != nil else { throw StorageError.unavailable("database unavailable") }
    }

    private func ensureDirectory() throws {
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        #if os(iOS)
        try? FileManager.default.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: directory.path
        )
        #endif
        var values = URLResourceValues()
        values.isExcludedFromBackup = true
        var dir = directory
        try? dir.setResourceValues(values)
    }

    private func protectDatabaseFiles() {
        #if os(iOS)
        for suffix in ["", "-wal", "-shm"] {
            let path = databaseURL.path + suffix
            try? FileManager.default.setAttributes(
                [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
                ofItemAtPath: path
            )
        }
        #endif
    }

    private func excludeFromBackup() {
        var values = URLResourceValues()
        values.isExcludedFromBackup = true
        var dbURL = databaseURL
        try? dbURL.setResourceValues(values)
    }

    // ------------------------------------------------------------- SQL utils

    private func execLocked(_ sql: String) throws {
        guard let db else { throw StorageError.unavailable("database unavailable") }
        var errorMessage: UnsafeMutablePointer<CChar>?
        let rc = sqlite3_exec(db, sql, nil, nil, &errorMessage)
        if rc != SQLITE_OK {
            let message = errorMessage.map { String(cString: $0) } ?? String(cString: sqlite3_errmsg(db))
            sqlite3_free(errorMessage)
            throw StorageError.query(message)
        }
    }

    private func prepareLocked(_ sql: String, _ args: [Any?] = []) throws -> OpaquePointer {
        guard let db else { throw StorageError.unavailable("database unavailable") }
        var stmt: OpaquePointer?
        guard sqlite3_prepare_v2(db, sql, -1, &stmt, nil) == SQLITE_OK, let stmt else {
            throw StorageError.query(String(cString: sqlite3_errmsg(db)))
        }
        for (offset, value) in args.enumerated() {
            let idx = Int32(offset + 1)
            switch value {
            case nil:
                sqlite3_bind_null(stmt, idx)
            case let text as String:
                sqlite3_bind_text(stmt, idx, text, -1, SQLITE_TRANSIENT)
            case let int as Int:
                sqlite3_bind_int64(stmt, idx, Int64(int))
            case let int as Int64:
                sqlite3_bind_int64(stmt, idx, int)
            case let double as Double:
                sqlite3_bind_double(stmt, idx, double)
            default:
                sqlite3_bind_text(stmt, idx, "\(value!)", -1, SQLITE_TRANSIENT)
            }
        }
        return stmt
    }

    private func text(_ stmt: OpaquePointer, _ col: Int32) -> String? {
        guard let ptr = sqlite3_column_text(stmt, col) else { return nil }
        return String(cString: ptr)
    }

    private func int64OrNil(_ stmt: OpaquePointer, _ col: Int32) -> Int64? {
        sqlite3_column_type(stmt, col) == SQLITE_NULL ? nil : sqlite3_column_int64(stmt, col)
    }

    private func transactionLocked<T>(_ body: () throws -> T) throws -> T {
        try execLocked("BEGIN IMMEDIATE;")
        do {
            let value = try body()
            try execLocked("COMMIT;")
            return value
        } catch {
            try? execLocked("ROLLBACK;")
            throw error
        }
    }

    private func kvGetLocked(_ key: String) throws -> String? {
        let stmt = try prepareLocked("SELECT value_json FROM kv WHERE key = ?;", [key])
        defer { sqlite3_finalize(stmt) }
        guard sqlite3_step(stmt) == SQLITE_ROW else { return nil }
        return text(stmt, 0)
    }

    private func kvSetLocked(_ key: String, _ value: String?) throws {
        if let value {
            let stmt = try prepareLocked(
                "INSERT INTO kv(key, value_json) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json;",
                [key, value])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
        } else {
            let stmt = try prepareLocked("DELETE FROM kv WHERE key = ?;", [key])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
        }
    }

    private func metaIntLocked(_ key: String, default fallback: Int) throws -> Int {
        guard let raw = try kvGetLocked("meta:\(key)"), let n = Int(raw) else { return fallback }
        return n
    }

    private func metaInt64Locked(_ key: String, default fallback: Int64) throws -> Int64 {
        guard let raw = try kvGetLocked("meta:\(key)"), let n = Int64(raw) else { return fallback }
        return n
    }

    private func setMetaLocked(_ key: String, _ value: Int64) throws {
        try kvSetLocked("meta:\(key)", String(value))
    }

    static func encodeIdentity(_ state: IdentityState) -> String? {
        var obj: [String: Any] = ["traits": state.traits]
        if let userId = state.userId { obj["userId"] = userId }
        if let anon = state.anonymousId { obj["anonId"] = anon }
        guard let data = try? Jsons.data(obj) else { return nil }
        return String(data: data, encoding: .utf8)
    }

    static func encodeGrants(_ grants: [[String: Any]]) -> String? {
        guard let data = try? Jsons.data(["grants": grants]) else { return nil }
        return String(data: data, encoding: .utf8)
    }

    private func makeEntryLocked(from stmt: OpaquePointer) -> StoredEntry? {
        guard let messageId = text(stmt, 1), let type = text(stmt, 2),
              let json = text(stmt, 3),
              let envelope = Jsons.parseObject(json)
        else { return nil }
        return StoredEntry(
            seq: Int(sqlite3_column_int64(stmt, 0)),
            messageId: messageId,
            type: type,
            envelope: envelope,
            json: json,
            byteLen: Int(sqlite3_column_int64(stmt, 4)),
            enqueuedAtMs: sqlite3_column_int64(stmt, 5),
            occurredAtMs: sqlite3_column_int64(stmt, 6),
            firstAttemptAtMs: int64OrNil(stmt, 7),
            attempts: Int(sqlite3_column_int64(stmt, 8)),
            nextRetryAtMs: sqlite3_column_int64(stmt, 9),
            state: text(stmt, 10) ?? "persisted",
            blockedReason: text(stmt, 11),
            leaseOwner: text(stmt, 12),
            leaseToken: text(stmt, 13),
            leaseExpiresAtMs: sqlite3_column_int64(stmt, 14),
            epoch: Int(sqlite3_column_int64(stmt, 15)),
            userId: text(stmt, 16),
            purpose: text(stmt, 17),
            channel: text(stmt, 18),
            consentVersion: Int(sqlite3_column_int64(stmt, 19)),
            migrated: sqlite3_column_int64(stmt, 20) != 0
        )
    }

    private static let selectColumns = """
    SELECT seq, message_id, type, envelope_json, byte_len, enqueued_at, occurred_at,
           first_attempt_at, attempts, next_retry_at, state, blocked_reason,
           lease_owner, lease_token, lease_expires_at, epoch, user_id, purpose,
           channel, consent_version, migrated FROM records
    """

    // --------------------------------------------------------------- state

    func loadMeta() throws -> StoreMeta {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try loadMetaLocked()
    }

    private func loadMetaLocked() throws -> StoreMeta {
        var meta = StoreMeta()
        meta.epoch = try metaIntLocked("epoch", default: 0)
        meta.consentVersion = try metaIntLocked("consentVersion", default: 0)
        meta.pauseUntilMs = try metaInt64Locked("pauseUntilMs", default: 0)
        meta.nowHwmMs = try metaInt64Locked("nowHwmMs", default: 0)
        let limit = try metaIntLocked("batchLimit", default: 250)
        meta.batchLimit = max(1, min(250, limit))
        meta.authPauseFingerprint = try kvGetLocked("meta:authPauseFingerprint") ?? ""
        return meta
    }

    func loadSnapshot() throws -> Snapshot {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        let meta = try loadMetaLocked()
        var identity = IdentityState()
        identity.consentVersion = meta.consentVersion
        identity.epoch = meta.epoch
        var corrupt = false
        if let raw = try kvGetLocked("identity") {
            if let obj = Jsons.parseObject(raw) {
                identity.userId = obj["userId"] as? String
                identity.traits = obj["traits"] as? [String: Any] ?? [:]
                identity.anonymousId = obj["anonId"] as? String
            } else {
                corrupt = true
            }
        }
        if let raw = try kvGetLocked("consent") {
            if let obj = Jsons.parseObject(raw),
               let grants = obj["grants"] as? [[String: Any]],
               grants.allSatisfy({ $0["channel"] is String && $0["purpose"] is String && $0["status"] is String }) {
                identity.consentGrants = grants
            } else {
                // Unverifiable stored consent must fail closed, never reopen capture.
                identity.consentGrants = []
                corrupt = true
            }
        }
        let stmt = try prepareLocked("\(Self.selectColumns) ORDER BY seq ASC;")
        defer { sqlite3_finalize(stmt) }
        var entries: [StoredEntry] = []
        while sqlite3_step(stmt) == SQLITE_ROW {
            if let entry = makeEntryLocked(from: stmt) { entries.append(entry) }
        }
        return Snapshot(entries: entries, identity: identity, meta: meta, corruptState: corrupt)
    }

    func allEntries() throws -> [StoredEntry] {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try allEntriesLocked()
    }

    private func allEntriesLocked() throws -> [StoredEntry] {
        let stmt = try prepareLocked("\(Self.selectColumns) ORDER BY seq ASC;")
        defer { sqlite3_finalize(stmt) }
        var entries: [StoredEntry] = []
        while sqlite3_step(stmt) == SQLITE_ROW {
            if let entry = makeEntryLocked(from: stmt) { entries.append(entry) }
        }
        return entries
    }

    func findByMessageId(_ messageId: String) throws -> StoredEntry? {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        let stmt = try prepareLocked("\(Self.selectColumns) WHERE message_id = ?;", [messageId])
        defer { sqlite3_finalize(stmt) }
        guard sqlite3_step(stmt) == SQLITE_ROW else { return nil }
        return makeEntryLocked(from: stmt)
    }

    func entriesByMessageIds(_ messageIds: [String]) throws -> [StoredEntry] {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        var result: [StoredEntry] = []
        for id in messageIds {
            let stmt = try prepareLocked("\(Self.selectColumns) WHERE message_id = ?;", [id])
            defer { sqlite3_finalize(stmt) }
            if sqlite3_step(stmt) == SQLITE_ROW, let entry = makeEntryLocked(from: stmt) {
                result.append(entry)
            }
        }
        return result
    }

    func countEntries() throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try countEntriesLocked()
    }

    private func countEntriesLocked() throws -> Int {
        let stmt = try prepareLocked("SELECT COUNT(*) FROM records;")
        defer { sqlite3_finalize(stmt) }
        return sqlite3_step(stmt) == SQLITE_ROW ? Int(sqlite3_column_int64(stmt, 0)) : 0
    }

    func countWithin(maxSeq: Int) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        let stmt = try prepareLocked("SELECT COUNT(*) FROM records WHERE seq <= ?;", [maxSeq])
        defer { sqlite3_finalize(stmt) }
        return sqlite3_step(stmt) == SQLITE_ROW ? Int(sqlite3_column_int64(stmt, 0)) : 0
    }

    func maxSeq() throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try maxSeqLocked()
    }

    private func maxSeqLocked() throws -> Int {
        let stmt = try prepareLocked("SELECT COALESCE(MAX(seq), 0) FROM records;")
        defer { sqlite3_finalize(stmt) }
        return sqlite3_step(stmt) == SQLITE_ROW ? Int(sqlite3_column_int64(stmt, 0)) : 0
    }

    // -------------------------------------------------------------- enqueue

    func append(
        entry: StoredEntry,
        identityUpdate: IdentityState?,
        policy: String,
        maxEvents: Int,
        maxBytes: Int
    ) throws -> AppendOutcome {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        let outcome = try transactionLocked { () -> AppendOutcome in
            try simulateBeforeCommitError?()
            let epoch = try metaIntLocked("epoch", default: 0)
            let consentVersion = try metaIntLocked("consentVersion", default: 0)
            let existing = try prepareLocked("SELECT seq, envelope_json FROM records WHERE message_id = ?;", [entry.messageId])
            defer { sqlite3_finalize(existing) }
            if sqlite3_step(existing) == SQLITE_ROW {
                let existingJSON = text(existing, 1) ?? ""
                let existingSeq = Int(sqlite3_column_int64(existing, 0))
                if Self.sameEnvelope(existingJSON, entry.envelope) {
                    return .duplicateExisting(try entryBySeqLocked(existingSeq) ?? entry)
                }
                return .idConflict
            }

            var count = try countEntriesLocked()
            let bytesStmt = try prepareLocked("SELECT COALESCE(SUM(byte_len), 0) FROM records;")
            defer { sqlite3_finalize(bytesStmt) }
            var totalBytes = sqlite3_step(bytesStmt) == SQLITE_ROW ? Int(sqlite3_column_int64(bytesStmt, 0)) : 0
            var evicted: [StoredEntry] = []
            let overEvents = count + 1 > max(1, maxEvents)
            let overBytes = totalBytes + entry.byteLen > max(65_536, maxBytes)
            if overEvents || overBytes {
                if policy == "reject" { return .full }
                let victims = try prepareLocked(
                    "\(Self.selectColumns) WHERE state IN ('persisted','retry_wait') ORDER BY seq ASC;")
                defer { sqlite3_finalize(victims) }
                var toDelete: [Int] = []
                while sqlite3_step(victims) == SQLITE_ROW {
                    guard let victim = makeEntryLocked(from: victims) else { continue }
                    if count + 1 <= max(1, maxEvents) && totalBytes + entry.byteLen <= max(65_536, maxBytes) {
                        break
                    }
                    toDelete.append(victim.seq)
                    evicted.append(victim)
                    count -= 1
                    totalBytes -= victim.byteLen
                }
                if count + 1 > max(1, maxEvents) || totalBytes + entry.byteLen > max(65_536, maxBytes) {
                    return .full
                }
                for seq in toDelete {
                    let del = try prepareLocked("DELETE FROM records WHERE seq = ?;", [seq])
                    defer { sqlite3_finalize(del) }
                    guard sqlite3_step(del) == SQLITE_DONE else {
                        throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                    }
                }
            }

            let nextSeq = try maxSeqLocked() + 1
            var stored = entry
            stored.seq = nextSeq
            stored.epoch = epoch
            stored.consentVersion = consentVersion
            stored.userId = entry.envelope["userId"] as? String
            let insert = try prepareLocked("""
            INSERT INTO records(seq, message_id, type, envelope_json, byte_len, enqueued_at,
              occurred_at, first_attempt_at, attempts, next_retry_at, state, blocked_reason,
              lease_owner, lease_token, lease_expires_at, epoch, user_id, purpose,
              channel, consent_version, migrated)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?);
            """, [
                stored.seq, stored.messageId, stored.type, stored.json, stored.byteLen,
                stored.enqueuedAtMs, stored.occurredAtMs, stored.firstAttemptAtMs,
                stored.attempts, stored.nextRetryAtMs, stored.state, stored.blockedReason,
                stored.leaseOwner, stored.leaseToken, stored.leaseExpiresAtMs, stored.epoch,
                stored.userId, stored.purpose, stored.channel, stored.consentVersion,
                stored.migrated ? 1 : 0,
            ])
            defer { sqlite3_finalize(insert) }
            guard sqlite3_step(insert) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
            if let update = identityUpdate {
                if let encoded = Self.encodeIdentity(update) {
                    try kvSetLocked("identity", encoded)
                } else {
                    throw StorageError.query("identity encode failed")
                }
            }
            return .inserted(entry: stored, count: count + 1, evicted: evicted)
        }
        try simulateAfterCommitError?()
        return outcome
    }

    static func sameEnvelope(_ lhsJSON: String, _ rhs: Any) -> Bool {
        guard let lhs = Jsons.parseObject(lhsJSON), let rhs = rhs as? [String: Any] else { return false }
        return NSDictionary(dictionary: lhs).isEqual(to: rhs)
    }

    private func entryBySeqLocked(_ seq: Int) throws -> StoredEntry? {
        let stmt = try prepareLocked("\(Self.selectColumns) WHERE seq = ?;", [seq])
        defer { sqlite3_finalize(stmt) }
        guard sqlite3_step(stmt) == SQLITE_ROW else { return nil }
        return makeEntryLocked(from: stmt)
    }

    // ------------------------------------------------------------- drains

    func claimBatch(
        now: Int64,
        leaseOwner: String,
        leaseToken: String,
        leaseMs: Int64,
        maxEvents: Int,
        maxBytes: Int,
        maxSeq: Int
    ) throws -> [StoredEntry] {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            // Expired leases are reclaimed with the same IDs; firstAttemptAt
            // and attempts are preserved.
            let expire = try prepareLocked("""
            UPDATE records SET state = 'retry_wait', lease_owner = NULL, lease_token = NULL,
              lease_expires_at = 0, next_retry_at = 0
            WHERE state = 'in_flight' AND lease_expires_at <= ?;
            """, [now])
            defer { sqlite3_finalize(expire) }
            guard sqlite3_step(expire) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
            let stmt = try prepareLocked("""
            \(Self.selectColumns)
            WHERE state IN ('persisted','retry_wait') AND next_retry_at <= ? AND seq <= ?
            ORDER BY seq ASC;
            """, [now, maxSeq])
            defer { sqlite3_finalize(stmt) }
            var chosen: [StoredEntry] = []
            var bytes = "{\"batch\":[]}".utf8.count
            while sqlite3_step(stmt) == SQLITE_ROW {
                guard let entry = makeEntryLocked(from: stmt) else { continue }
                if chosen.count >= maxEvents { break }
                let extra = entry.byteLen + (chosen.isEmpty ? 0 : 1)
                if !chosen.isEmpty && bytes + extra > maxBytes { break }
                chosen.append(entry)
                bytes += extra
                if entry.type == "identify" { break }
            }
            guard !chosen.isEmpty else { return [] }
            var updated: [StoredEntry] = []
            for var entry in chosen {
                let firstAttempt = entry.firstAttemptAtMs ?? now
                let attempts = entry.attempts + 1
                let leaseExpires = now + leaseMs
                let upd = try prepareLocked("""
                UPDATE records SET state = 'in_flight', lease_owner = ?, lease_token = ?,
                  lease_expires_at = ?, first_attempt_at = ?, attempts = ?, next_retry_at = 0
                WHERE seq = ? AND state IN ('persisted','retry_wait');
                """, [leaseOwner, leaseToken, leaseExpires, firstAttempt, attempts, entry.seq])
                defer { sqlite3_finalize(upd) }
                guard sqlite3_step(upd) == SQLITE_DONE else {
                    throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                }
                entry.state = "in_flight"
                entry.leaseOwner = leaseOwner
                entry.leaseToken = leaseToken
                entry.leaseExpiresAtMs = leaseExpires
                entry.firstAttemptAtMs = firstAttempt
                entry.attempts = attempts
                entry.nextRetryAtMs = 0
                updated.append(entry)
            }
            return updated
        }
    }

    private struct LeaseTarget {
        let seq: Int
        let messageId: String
    }

    func complete(token: String, entries: [StoredEntry]) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        guard !entries.isEmpty else { return 0 }
        try simulateCompleteBeforeError?()
        return try transactionLocked {
            guard let targets = try leasedTargetsLocked(token: token, entries: entries) else { return 0 }
            return try deleteLeasedLocked(token: token, targets: targets)
        }
    }

    /// Applies a receipt/result for a background URLSession task. Requires the
    /// exact ordered messageIds to still be leased by the same token; stale
    /// callbacks delete nothing.
    func complete(token: String, messageIds: [String]) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        guard !messageIds.isEmpty else { return 0 }
        try simulateCompleteBeforeError?()
        return try transactionLocked {
            guard let targets = try leasedTargetsLocked(token: token, messageIds: messageIds) else { return 0 }
            return try deleteLeasedLocked(token: token, targets: targets)
        }
    }

    func release(token: String, entries: [StoredEntry], nextRetryAtMs: Int64) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        guard !entries.isEmpty else { return 0 }
        return try transactionLocked {
            guard let targets = try leasedTargetsLocked(token: token, entries: entries) else { return 0 }
            return try releaseLeasedLocked(token: token, targets: targets, nextRetryAtMs: nextRetryAtMs)
        }
    }

    func release(token: String, messageIds: [String], nextRetryAtMs: Int64) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        guard !messageIds.isEmpty else { return 0 }
        return try transactionLocked {
            guard let targets = try leasedTargetsLocked(token: token, messageIds: messageIds) else { return 0 }
            return try releaseLeasedLocked(token: token, targets: targets, nextRetryAtMs: nextRetryAtMs)
        }
    }

    private func leasedTargetsLocked(token: String, entries: [StoredEntry]) throws -> [LeaseTarget]? {
        guard !token.isEmpty else { return nil }
        var seenSeq = Set<Int>()
        var seenId = Set<String>()
        var targets: [LeaseTarget] = []
        for entry in entries {
            guard seenSeq.insert(entry.seq).inserted,
                  seenId.insert(entry.messageId).inserted else { return nil }
            let stmt = try prepareLocked(
                "SELECT message_id, lease_token, state FROM records WHERE seq = ?;", [entry.seq])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_ROW,
                  text(stmt, 0) == entry.messageId,
                  text(stmt, 1) == token,
                  text(stmt, 2) == "in_flight"
            else { return nil }
            targets.append(LeaseTarget(seq: entry.seq, messageId: entry.messageId))
        }
        return targets
    }

    private func leasedTargetsLocked(token: String, messageIds: [String]) throws -> [LeaseTarget]? {
        guard !token.isEmpty else { return nil }
        var seenId = Set<String>()
        var targets: [LeaseTarget] = []
        for messageId in messageIds {
            guard seenId.insert(messageId).inserted else { return nil }
            let stmt = try prepareLocked(
                "SELECT seq, message_id, lease_token, state FROM records WHERE message_id = ?;", [messageId])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_ROW,
                  text(stmt, 1) == messageId,
                  text(stmt, 2) == token,
                  text(stmt, 3) == "in_flight"
            else { return nil }
            targets.append(LeaseTarget(seq: Int(sqlite3_column_int64(stmt, 0)), messageId: messageId))
        }
        return targets
    }

    private func deleteLeasedLocked(token: String, targets: [LeaseTarget]) throws -> Int {
        var deleted = 0
        for target in targets {
            let stmt = try prepareLocked("""
            DELETE FROM records
            WHERE seq = ? AND message_id = ? AND lease_token = ? AND state = 'in_flight';
            """, [target.seq, target.messageId, token])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
            guard sqlite3_changes(db) == 1 else {
                throw StorageError.query("lease changed during completion")
            }
            deleted += 1
        }
        return deleted
    }

    private func releaseLeasedLocked(token: String, targets: [LeaseTarget], nextRetryAtMs: Int64) throws -> Int {
        var released = 0
        for target in targets {
            let stmt = try prepareLocked("""
            UPDATE records SET state = 'retry_wait', lease_owner = NULL, lease_token = NULL,
              lease_expires_at = 0, next_retry_at = ?
            WHERE seq = ? AND message_id = ? AND lease_token = ? AND state = 'in_flight';
            """, [nextRetryAtMs, target.seq, target.messageId, token])
            defer { sqlite3_finalize(stmt) }
            guard sqlite3_step(stmt) == SQLITE_DONE else {
                throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
            }
            guard sqlite3_changes(db) == 1 else {
                throw StorageError.query("lease changed during release")
            }
            released += 1
        }
        return released
    }

    /// Releases leases owned by a previous process (or stale token) so a
    /// relaunch continues immediately. Active background task tokens are kept.
    func releaseStaleLeases(currentOwner: String, activeTokens: Set<String>) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            let select = try prepareLocked("""
            SELECT seq, lease_token FROM records WHERE state = 'in_flight';
            """)
            defer { sqlite3_finalize(select) }
            var staleSeqs: [Int] = []
            while sqlite3_step(select) == SQLITE_ROW {
                let seq = Int(sqlite3_column_int64(select, 0))
                let token = text(select, 1)
                let owner = try leaseOwnerLocked(seq)
                if owner != currentOwner, !(token.map { activeTokens.contains($0) } ?? false) {
                    staleSeqs.append(seq)
                }
            }
            var released = 0
            for seq in staleSeqs {
                let upd = try prepareLocked("""
                UPDATE records SET state = 'retry_wait', lease_owner = NULL, lease_token = NULL,
                  lease_expires_at = 0, next_retry_at = 0
                WHERE seq = ? AND state = 'in_flight';
                """, [seq])
                defer { sqlite3_finalize(upd) }
                guard sqlite3_step(upd) == SQLITE_DONE else {
                    throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                }
                released += Int(sqlite3_changes(db))
            }
            return released
        }
    }

    private func leaseOwnerLocked(_ seq: Int) throws -> String? {
        let stmt = try prepareLocked("SELECT lease_owner FROM records WHERE seq = ?;", [seq])
        defer { sqlite3_finalize(stmt) }
        guard sqlite3_step(stmt) == SQLITE_ROW else { return nil }
        return text(stmt, 0)
    }

    func dropDependents(afterSeq: Int, epoch: Int) throws -> [StoredEntry] {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            let select = try prepareLocked("""
            \(Self.selectColumns)
            WHERE seq > ? AND epoch = ? AND state IN ('persisted','retry_wait')
            ORDER BY seq ASC;
            """, [afterSeq, epoch])
            defer { sqlite3_finalize(select) }
            var removed: [StoredEntry] = []
            while sqlite3_step(select) == SQLITE_ROW {
                if let entry = makeEntryLocked(from: select) { removed.append(entry) }
            }
            for entry in removed {
                let del = try prepareLocked("DELETE FROM records WHERE seq = ?;", [entry.seq])
                defer { sqlite3_finalize(del) }
                guard sqlite3_step(del) == SQLITE_DONE else {
                    throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                }
            }
            return removed
        }
    }

    // ------------------------------------------------------- consent / sweep

    func persistConsent(grants: [[String: Any]], minimumVersion: Int = 0) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        if simulateConsentWriteFailure { throw StorageError.unavailable("consent write simulation") }
        return try transactionLocked {
            let current = try metaIntLocked("consentVersion", default: 0)
            let version = max(current, minimumVersion) + 1
            guard let encoded = Self.encodeGrants(grants) else {
                throw StorageError.query("consent encode failed")
            }
            try kvSetLocked("consent", encoded)
            try setMetaLocked("consentVersion", Int64(version))
            return version
        }
    }

    /// Marks pending rows affected by a denial/revocation as blocked so a
    /// later grant/new identity cannot silently send them. Returns count.
    func markBlockedForConsent(grants: [[String: Any]]) throws -> Int {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            var marked = 0
            let hasGranted = grants.contains { ($0["status"] as? String) == "granted" }
            if !hasGranted {
                let stmt = try prepareLocked("""
                UPDATE records SET state = 'blocked', blocked_reason = 'consent_revoked'
                WHERE state IN ('persisted','retry_wait');
                """)
                defer { sqlite3_finalize(stmt) }
                guard sqlite3_step(stmt) == SQLITE_DONE else {
                    throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                }
                marked += Int(sqlite3_changes(db))
            }
            for grant in grants {
                guard let purpose = grant["purpose"] as? String,
                      let channel = grant["channel"] as? String,
                      let status = grant["status"] as? String,
                      status == "denied" || status == "revoked"
                else { continue }
                let stmt = try prepareLocked("""
                UPDATE records SET state = 'blocked', blocked_reason = 'consent_revoked'
                WHERE state IN ('persisted','retry_wait') AND purpose = ?
                  AND (channel IS NULL OR channel = ?);
                """, [purpose, channel])
                defer { sqlite3_finalize(stmt) }
                guard sqlite3_step(stmt) == SQLITE_DONE else {
                    throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                }
                marked += Int(sqlite3_changes(db))
            }
            return marked
        }
    }

    func sweep(now: Int64, ttlMs: Int64, budgetMs: Int64, safetyMarginMs: Int64) throws -> [RemovedRecord] {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            // Do not clear expired lease tokens here: an unreclaimed lease may
            // still be settled by its persisted background result. claimBatch
            // reclaims expired leases with the same IDs when a new send starts.
            var removed: [RemovedRecord] = []
            let allStmt = try prepareLocked("\(Self.selectColumns) ORDER BY seq ASC;")
            defer { sqlite3_finalize(allStmt) }
            var all: [StoredEntry] = []
            while sqlite3_step(allStmt) == SQLITE_ROW {
                if let entry = makeEntryLocked(from: allStmt) { all.append(entry) }
            }
            let unattemptedCutoff = now - ttlMs
            let budgetMargin = max(0, safetyMarginMs)
            for entry in all {
                let leaseExpired = entry.state == "in_flight" && entry.leaseExpiresAtMs <= now
                if entry.state == "in_flight" && !leaseExpired { continue }
                var code: String?
                if entry.state == "blocked" {
                    code = entry.blockedReason ?? "consent_revoked"
                } else if entry.firstAttemptAtMs == nil {
                    if entry.occurredAtMs < unattemptedCutoff { code = "queue_expired" }
                } else if let first = entry.firstAttemptAtMs,
                          first + budgetMs - budgetMargin <= now {
                    code = "retry_budget_exhausted"
                }
                if let code {
                    let del = try prepareLocked("DELETE FROM records WHERE seq = ?;", [entry.seq])
                    defer { sqlite3_finalize(del) }
                    guard sqlite3_step(del) == SQLITE_DONE else {
                        throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                    }
                    removed.append(RemovedRecord(entry: entry, code: code))
                }
            }
            let hwm = try metaInt64Locked("nowHwmMs", default: 0)
            if now > hwm { try setMetaLocked("nowHwmMs", now) }
            return removed
        }
    }

    func advanceHighWatermark(_ now: Int64) throws -> Int64 {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            let hwm = try metaInt64Locked("nowHwmMs", default: 0)
            if now > hwm {
                try setMetaLocked("nowHwmMs", now)
                return now
            }
            return hwm
        }
    }

    func setPauseUntil(_ ms: Int64) throws {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        try transactionLocked { try setMetaLocked("pauseUntilMs", ms) }
    }

    /// Empty string clears the credential pause (changed key or forget).
    func setAuthPauseFingerprint(_ fingerprint: String) throws {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        try transactionLocked {
            try kvSetLocked("meta:authPauseFingerprint", fingerprint.isEmpty ? nil : fingerprint)
        }
    }

    func setBatchLimit(_ limit: Int) throws {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        try transactionLocked { try setMetaLocked("batchLimit", Int64(max(1, min(250, limit)))) }
    }

    /// Atomically clears identity, rotates anonymousId, advances epoch and
    /// strips granted consent while retaining denials/revocations.
    func resetIdentity(
        anonymousId: String,
        retainedGrants: [[String: Any]]?,
        consentConfigured: Bool
    ) throws -> (epoch: Int, consentVersion: Int) {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        return try transactionLocked {
            let epoch = try metaIntLocked("epoch", default: 0) + 1
            let consentVersion = try metaIntLocked("consentVersion", default: 0) + 1
            let identity = IdentityState(userId: nil, traits: [:], anonymousId: anonymousId,
                                         consentGrants: retainedGrants,
                                         consentVersion: consentVersion, epoch: epoch)
            guard let encodedIdentity = Self.encodeIdentity(identity) else {
                throw StorageError.query("identity encode failed")
            }
            try kvSetLocked("identity", encodedIdentity)
            try setMetaLocked("epoch", Int64(epoch))
            try setMetaLocked("consentVersion", Int64(consentVersion))
            if consentConfigured {
                let grants = retainedGrants ?? []
                guard let encoded = Self.encodeGrants(grants) else {
                    throw StorageError.query("consent encode failed")
                }
                try kvSetLocked("consent", encoded)
            } else {
                try kvSetLocked("consent", nil)
            }
            return (epoch, consentVersion)
        }
    }

    func saveIdentity(_ state: IdentityState) throws {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        guard let encoded = Self.encodeIdentity(state) else {
            throw StorageError.query("identity encode failed")
        }
        try transactionLocked { try kvSetLocked("identity", encoded) }
    }

    func forgetAll() throws {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        try transactionLocked {
            try execLocked("DELETE FROM records; DELETE FROM kv;")
        }
        protectDatabaseFiles()
    }

    // ------------------------------------------------------------ migration

    /// Migrates the v1 JSONL queue + identity JSON line by line (preserving
    /// seq/messageId), verifies by read-back, and only removes the legacy file
    /// after verification. A half/corrupt last line is reported, valid lines kept.
    func migrateLegacy(nowMs: Int64) throws -> LegacyMigrationReport {
        lock.lock(); defer { lock.unlock() }
        try ensureOpenLocked()
        var report = LegacyMigrationReport()
        let fm = FileManager.default

        if fm.fileExists(atPath: legacyQueueURL.path),
           try kvGetLocked("meta:migratedQueueV1") == nil {
            let text: String
            do {
                text = try String(contentsOf: legacyQueueURL, encoding: .utf8)
            } catch {
                throw StorageError.unavailable("legacy queue unreadable")
            }
            let rawLines = text.components(separatedBy: "\n")
            let hasTrailingNewline = text.hasSuffix("\n")
            var lines: [String] = []
            for (index, line) in rawLines.enumerated() {
                if line.isEmpty && index == rawLines.count - 1 && hasTrailingNewline { continue }
                if !line.isEmpty { lines.append(line) }
            }
            var valid: [StoredEntry] = []
            var seenSeq = Set<Int>()
            var seenId = Set<String>()
            for line in lines {
                guard let obj = Jsons.parseObject(line),
                      let seq = (obj["seq"] as? NSNumber)?.intValue, seq > 0,
                      let envelope = obj["envelope"] as? [String: Any],
                      let type = envelope["type"] as? String,
                      ["identify", "track", "page", "screen", "group", "alias"].contains(type),
                      let messageId = envelope["messageId"] as? String, !messageId.isEmpty,
                      let json = try? Jsons.stringify(envelope)
                else {
                    report.corruptLines += 1
                    continue
                }
                if seenSeq.contains(seq) || seenId.contains(messageId) {
                    report.corruptLines += 1
                    continue
                }
                seenSeq.insert(seq)
                seenId.insert(messageId)
                let occurred = Jsons.parseIsoMillis(envelope["timestamp"] as? String).map { Int64($0) } ?? nowMs
                let entry = StoredEntry(
                    seq: seq, messageId: messageId, type: type, envelope: envelope,
                    json: json, byteLen: json.utf8.count, enqueuedAtMs: occurred,
                    occurredAtMs: occurred, firstAttemptAtMs: nil, attempts: 0,
                    nextRetryAtMs: 0, state: "persisted", blockedReason: nil,
                    leaseOwner: nil, leaseToken: nil, leaseExpiresAtMs: 0,
                    epoch: 0, userId: envelope["userId"] as? String,
                    purpose: nil, channel: nil, consentVersion: 0, migrated: true
                )
                valid.append(entry)
            }
            var migratedOK = true
            do {
                try transactionLocked {
                    let epoch = try metaIntLocked("epoch", default: 0)
                    for var entry in valid {
                        entry.epoch = epoch
                        let insert = try prepareLocked("""
                        INSERT INTO records(seq, message_id, type, envelope_json, byte_len, enqueued_at,
                          occurred_at, first_attempt_at, attempts, next_retry_at, state, blocked_reason,
                          lease_owner, lease_token, lease_expires_at, epoch, user_id, purpose,
                          channel, consent_version, migrated)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?);
                        """, [
                            entry.seq, entry.messageId, entry.type, entry.json, entry.byteLen,
                            entry.enqueuedAtMs, entry.occurredAtMs, entry.firstAttemptAtMs,
                            entry.attempts, entry.nextRetryAtMs, entry.state, entry.blockedReason,
                            entry.leaseOwner, entry.leaseToken, entry.leaseExpiresAtMs, entry.epoch,
                            entry.userId, entry.purpose, entry.channel, entry.consentVersion,
                            1,
                        ])
                        defer { sqlite3_finalize(insert) }
                        guard sqlite3_step(insert) == SQLITE_DONE else {
                            throw StorageError.query(String(cString: sqlite3_errmsg(db!)))
                        }
                    }
                }
                // Verify by read-back before removing legacy.
                for entry in valid {
                    let readBack = try findByMessageId(entry.messageId)
                    guard let readBack, readBack.seq == entry.seq,
                          readBack.json == entry.json else {
                        migratedOK = false
                        break
                    }
                }
            } catch {
                migratedOK = false
            }
            if migratedOK {
                // Remove any rows inserted from a partially failed attempt? When
                // verified they are the exact legacy rows, so keep them.
                try? fm.removeItem(at: legacyQueueURL)
                try? transactionLocked {
                    try setMetaLocked("migratedQueueV1", Int64(valid.count))
                }
                report.entriesMigrated = valid.count
            } else {
                // Verification failed: leave the legacy file untouched and
                // remove the unverified imported rows so we never drop/dup.
                for entry in valid {
                    if let existing = try findByMessageId(entry.messageId), existing.migrated {
                        let del = try prepareLocked("DELETE FROM records WHERE message_id = ? AND migrated = 1;", [entry.messageId])
                        defer { sqlite3_finalize(del) }
                        _ = sqlite3_step(del)
                    }
                }
                report.failed = true
            }
        }

        if fm.fileExists(atPath: legacyIdentityURL.path),
           try kvGetLocked("meta:migratedIdentityV1") == nil {
            guard let text = try? String(contentsOf: legacyIdentityURL, encoding: .utf8),
                  let obj = Jsons.parseObject(text) else {
                report.identityCorrupt = true
                return report
            }
            var state = IdentityState()
            state.userId = obj["userId"] as? String
            state.traits = obj["traits"] as? [String: Any] ?? [:]
            state.anonymousId = obj["anonymousId"] as? String
            if let grants = obj["consentGrants"] as? [[String: Any]],
               grants.allSatisfy({ $0["channel"] is String && $0["purpose"] is String && $0["status"] is String }) {
                state.consentGrants = grants
            }
            guard let encoded = Self.encodeIdentity(state) else {
                report.identityCorrupt = true
                return report
            }
            do {
                try transactionLocked {
                    try kvSetLocked("identity", encoded)
                    if let grants = state.consentGrants, let encodedConsent = Self.encodeGrants(grants) {
                        try kvSetLocked("consent", encodedConsent)
                    }
                    try setMetaLocked("migratedIdentityV1", 1)
                }
                let readBack = try loadSnapshot().identity
                if readBack.userId == state.userId, readBack.anonymousId == state.anonymousId {
                    try? fm.removeItem(at: legacyIdentityURL)
                } else {
                    report.identityCorrupt = true
                }
            } catch {
                report.identityCorrupt = true
            }
        }
        return report
    }
}

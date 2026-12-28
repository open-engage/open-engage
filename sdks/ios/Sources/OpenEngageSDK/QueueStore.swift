import Foundation

struct StoredEntry {
    var seq: Int
    var envelope: [String: Any]
    var json: String
}

struct IdentityState {
    var userId: String?
    var traits: [String: Any] = [:]
    var anonymousId: String?
    var consentGrants: [[String: Any]]? // nil = never set
}

/// Persistent queue + identity files in Application Support (05 §3.3):
/// `queue-v1.jsonl` — one `{"seq":n,"envelope":{...}}` JSON line per envelope,
/// append-per-enqueue with synchronise; drain rewrites via temp-file + atomic
/// rename. A corrupt/truncated line on load is skipped (valid lines kept) and
/// reported by the caller as one `storage_corrupt` error. `identity-v1.json`
/// holds userId/traits/anonymousId/consent.
final class QueueStore {
    let directory: URL
    let queueURL: URL
    let identityURL: URL

    init(directory: URL) {
        self.directory = directory
        self.queueURL = directory.appendingPathComponent("queue-v1.jsonl")
        self.identityURL = directory.appendingPathComponent("identity-v1.json")
    }

    static func defaultDirectory() -> URL {
        let base = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first
            ?? FileManager.default.temporaryDirectory
        return base.appendingPathComponent("OpenEngage", isDirectory: true)
    }

    func ensureDirectory() throws {
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        protect(queueURL)
        protect(identityURL)
    }

    private func protect(_ url: URL) {
        #if os(iOS)
        try? FileManager.default.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: url.path
        )
        #endif
    }

    /// Returns (entries, corruptLineCount). Throws only on unreadable file
    /// (deferred-load path in the client); corrupt lines are counted, not fatal.
    func loadEntries() throws -> (entries: [StoredEntry], corruptLines: Int) {
        guard FileManager.default.fileExists(atPath: queueURL.path) else { return ([], 0) }
        let text = try String(contentsOf: queueURL, encoding: .utf8)
        var entries: [StoredEntry] = []
        var corrupt = 0
        for line in text.components(separatedBy: "\n") where !line.isEmpty {
            guard let obj = Jsons.parseObject(line),
                  let seq = (obj["seq"] as? NSNumber)?.intValue,
                  let envelope = obj["envelope"] as? [String: Any],
                  envelope["type"] is String,
                  envelope["messageId"] is String,
                  let json = try? Jsons.stringify(envelope)
            else {
                corrupt += 1
                continue
            }
            entries.append(StoredEntry(seq: seq, envelope: envelope, json: json))
        }
        entries.sort { $0.seq < $1.seq }
        return (entries, corrupt)
    }

    func append(_ entry: StoredEntry) throws {
        try ensureDirectory()
        let lineObject: [String: Any] = ["seq": entry.seq, "envelope": entry.envelope]
        var line = try Jsons.stringify(lineObject)
        line += "\n"
        if !FileManager.default.fileExists(atPath: queueURL.path) {
            try Data(line.utf8).write(to: queueURL, options: [.atomic])
        } else {
            let handle = try FileHandle(forWritingTo: queueURL)
            defer { try? handle.close() }
            try handle.seekToEnd()
            try handle.write(contentsOf: Data(line.utf8))
            try handle.synchronize()
        }
        protect(queueURL)
    }

    /// Rewrite the whole queue file via temp-file + atomic rename.
    func rewriteAll(_ entries: [StoredEntry]) throws {
        try ensureDirectory()
        let text = entries.map { entry -> String in
            let lineObject: [String: Any] = ["seq": entry.seq, "envelope": entry.envelope]
            return (try? Jsons.stringify(lineObject)) ?? ""
        }.joined(separator: "\n")
        let body = text.isEmpty ? "" : text + "\n"
        let tmp = directory.appendingPathComponent("queue-v1.jsonl.tmp")
        try Data(body.utf8).write(to: tmp)
        try FileManager.default.replaceItem(at: queueURL, withItemAt: tmp, backupItemName: nil, options: [], resultingItemURL: nil)
        protect(queueURL)
    }

    func loadIdentity() -> IdentityState? {
        guard FileManager.default.fileExists(atPath: identityURL.path),
              let text = try? String(contentsOf: identityURL, encoding: .utf8),
              let obj = Jsons.parseObject(text) else { return nil }
        var state = IdentityState()
        state.userId = obj["userId"] as? String
        state.traits = obj["traits"] as? [String: Any] ?? [:]
        state.anonymousId = obj["anonymousId"] as? String
        if let grants = obj["consentGrants"] as? [[String: Any]] {
            state.consentGrants = grants
        }
        return state
    }

    func identityFileExists() -> Bool {
        FileManager.default.fileExists(atPath: identityURL.path)
    }

    func saveIdentity(_ state: IdentityState) throws {
        try ensureDirectory()
        var obj: [String: Any] = ["traits": state.traits]
        if let userId = state.userId { obj["userId"] = userId }
        if let anon = state.anonymousId { obj["anonymousId"] = anon }
        if let grants = state.consentGrants { obj["consentGrants"] = grants }
        let text = try Jsons.stringify(obj)
        try Data(text.utf8).write(to: identityURL, options: [.atomic])
        protect(identityURL)
    }
}

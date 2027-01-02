/**
 * @openengage/web-js — Open-Engage browser SDK (v0.2, CARD-012).
 *
 * Wire contract: docs/specs/01-api-contracts.md §4/§5.1 as amended by
 * docs/specs/05-ui-ux-and-sdks.md §2/§3.1 and the receipt-v2 negotiation
 * (X-OpenEngage-Receipt-Version: 2 on POST /v1/batch; single API stays v1).
 * Plain ESM + index.d.ts, no deps.
 *
 * Durability model (v0.2):
 * - Every accepted envelope is persisted BEFORE its call resolves. The ack
 *   is honest: storage failure yields {queued:false, reason:"storage_failed"}
 *   and rolls memory back; nothing claims durability it does not have.
 * - Preferred backend is IndexedDB: one transaction per enqueue (record +
 *   dedupe + caps + identity/consent kv writes), lease-based multi-tab
 *   claiming, conditional completion by lease token. localStorage (records
 *   v2, whole-array writes) is the fallback when IndexedDB is absent;
 *   persist:false is explicit memory-only (ack carries durable:false).
 * - A legacy v1 localStorage queue is migrated only when explicitly opted
 *   in (sourceNamespace + migrateLegacy:true or matching string), and only
 *   after verified import (read back count/ids/payload) before legacy keys
 *   are removed; a persistent marker prevents re-import. Migration is off
 *   by default.
 * - Consent is local-only. There is NO public admin consent sync in this
 *   SDK: consent() returns serverSync:"requires_backend" and the app's
 *   authenticated backend owns server-side privacy operations.
 * - Only HTTP 202 with a strictly valid receipt (v2 results when negotiated,
 *   or valid v1 fallback) settles batch rows. Malformed 202, non-202 2xx
 *   responses and ALL whole-batch 409 responses are ambiguous: rows,
 *   messageIds and leases are retained, released with bounded backoff, and
 *   surfaced as a safe invalid_response diagnostic.
 * - firstAttemptAt is stamped durably in the claim transaction, before any
 *   network call. Ambiguous-outcome retries stop at retryBudgetMs minus a
 *   safety margin (default 24h - 5min); never-attempted records have a
 *   distinct local TTL (default 30d). No new ID is ever generated on retry.
 * - HTTP 401/403 pauses the queue durably for the current writeKey
 *   fingerprint: rows, messageIds and attempt/retry budgets are preserved,
 *   one safe code/count Problem is reported, and sending resumes only when
 *   the credential fingerprint changes (then paused time is excluded from
 *   TTL/retry-budget deadlines).
 */

export const VERSION = "0.2.0";
const LIBRARY_NAME = "openengage-web-js";

const LEGACY_QUEUE_KEY = "openengage:queue:v1";
const IDENTITY_KEY = "openengage:identity:v1";
const ANON_KEY = "openengage:anonymous_id:v1";
const CONSENT_KEY = "openengage:consent:v1";

const ALL_TYPES = new Set(["identify", "track", "page", "screen", "group", "alias"]);
const MAX_BATCH_EVENTS = 250;
const MAX_BATCH_BYTES = 400000;
const MAX_EVENT_BYTES = 32768;
const DEFAULT_UNATTEMPTED_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const DEFAULT_RETRY_BUDGET_MS = 24 * 60 * 60 * 1000;
const DEFAULT_SAFETY_MARGIN_MS = 5 * 60 * 1000;
const DEFAULT_LEASE_MS = 30000;
const REQUEST_TIMEOUT_MS = 10000;
const RECEIPT_HEADER = "X-OpenEngage-Receipt-Version";

const encoder = typeof TextEncoder !== "undefined" ? new TextEncoder() : null;
function byteLen(text) {
  if (encoder) return encoder.encode(text).length;
  return unescape(encodeURIComponent(text)).length;
}
function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}
function clamp(n, lo, hi, fallback) {
  const v = typeof n === "number" && Number.isFinite(n) ? n : fallback;
  return Math.min(hi, Math.max(lo, v));
}
function randomBytes(env, n) {
  const arr = new Uint8Array(n);
  if (env && env.crypto && typeof env.crypto.getRandomValues === "function") {
    env.crypto.getRandomValues(arr);
  } else {
    for (let i = 0; i < n; i++) arr[i] = Math.floor(Math.random() * 256);
  }
  return arr;
}
function formatUuid(b) {
  const h = [...b].map((x) => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
export function uuidv7(env) {
  const b = randomBytes(env, 16);
  let ts = BigInt(Math.floor(env && env.now ? env.now() : Date.now())) & ((1n << 48n) - 1n);
  for (let i = 5; i >= 0; i--) {
    b[i] = Number(ts & 0xffn);
    ts >>= 8n;
  }
  b[6] = (b[6] & 0x0f) | 0x70;
  b[8] = (b[8] & 0x3f) | 0x80;
  return formatUuid(b);
}
function uuid(env) {
  if (env && env.crypto && typeof env.crypto.randomUUID === "function") return env.crypto.randomUUID();
  return uuidv7(env);
}
function makeProblem(fields) {
  return {
    type: fields.type || "about:blank",
    title: fields.title || fields.code || "Error",
    status: fields.status ?? 0,
    detail: fields.detail || "",
    instance: fields.instance || "",
    code: fields.code || "error",
    request_id: fields.request_id || "",
    errors: Array.isArray(fields.errors) ? fields.errors : [],
  };
}
function codeForStatus(status) {
  const map = { 400: "invalid_payload", 401: "invalid_api_key", 403: "insufficient_scope", 404: "not_found", 408: "timeout", 410: "user_erased", 413: "payload_too_large", 415: "unsupported_media_type", 422: "invalid_payload", 429: "rate_limited" };
  return map[status] || (status >= 500 ? "internal_error" : "error");
}
export function backoffDelayMs(attempt, jitterMs = 0) {
  const jitter = typeof jitterMs === "number" && Number.isFinite(jitterMs)
    ? Math.min(200, Math.max(0, Math.floor(jitterMs)))
    : 0;
  return Math.min(60000, 1000 * 2 ** Math.max(0, attempt)) + jitter;
}
function backoffMs(attempt, random) {
  return backoffDelayMs(attempt, Math.floor(random() * 201));
}
export function parseRetryAfterSeconds(value, nowMs = Date.now()) {
  if (value == null) return 1;
  const secs = Number(value);
  if (Number.isFinite(secs)) return clamp(Math.ceil(secs), 1, 3600);
  const when = Date.parse(value);
  if (Number.isFinite(when)) return clamp(Math.ceil((when - nowMs) / 1000), 1, 3600);
  return 1;
}
function getHeader(headers, name) {
  if (!headers) return null;
  if (typeof headers.get === "function") {
    try { return headers.get(name); } catch { return null; }
  }
  return headers[name] ?? headers[name.toLowerCase()] ?? null;
}
function sanitizeNs(v) {
  const s = String(v || "").replace(/[^A-Za-z0-9_-]/g, "").slice(0, 32);
  return s.length > 0 ? s : null;
}
function hashString(s) {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h.toString(16).padStart(8, "0");
}
// Never persist the raw write key; only this credential fingerprint.
function credentialFingerprint(key) {
  return hashString(`openengage:web-js:writeKey:v1:${key}`);
}
// Recover complete JSON objects from a corrupt persisted queue string (valid
// prefix/entries kept, never throw).
function salvageObjects(text) {
  const out = [];
  let depth = 0, start = -1, inStr = false, esc = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inStr) {
      if (esc) esc = false;
      else if (ch === "\\") esc = true;
      else if (ch === '"') inStr = false;
      continue;
    }
    if (ch === '"') inStr = true;
    else if (ch === "[") { if (depth === 0) { depth = 1; } else depth++; }
    else if (ch === "{") { if (depth === 1 && start === -1) start = i; else if (depth >= 1) depth++; }
    else if (ch === "}") {
      if (depth <= 1 && start !== -1) { try { out.push(JSON.parse(text.slice(start, i + 1))); } catch { /* skip */ } start = -1; depth = 0; }
      else if (depth > 1) depth--;
    } else if (ch === "]" && depth === 1) { depth = 0; start = -1; }
  }
  return out;
}
function isValidEnvelope(v) {
  return isPlainObject(v) && ALL_TYPES.has(v.type) && typeof v.messageId === "string" && v.messageId.length > 0;
}
function isValidRecord(r) {
  return isPlainObject(r) && typeof r.messageId === "string" && r.messageId.length > 0 &&
    typeof r.envelopeJson === "string" && r.envelopeJson.length > 0 && Number.isSafeInteger(r.seq);
}
function cloneRec(r) { return JSON.parse(JSON.stringify(r)); }
function sortedBySeq(all) { return [...all].sort((a, b) => a.seq - b.seq); }
function leasedByOther(r, owner, now) {
  return !!r.leaseToken && r.leaseOwner !== owner && r.leaseExpiresAt > now;
}
function leasedAtAll(r, now) {
  return !!r.leaseToken && r.leaseExpiresAt > now;
}

// ---- Pure queue operations over a records array (shared by all backends) ----

function applyEnqueue(all, record, opts) {
  const now = opts.now;
  const existing = all.find((r) => r.messageId === record.messageId);
  if (existing) {
    if (existing.envelopeJson === record.envelopeJson) {
      return { action: "duplicate_same", existing: cloneRec(existing), deleteSeqs: [], putRecords: [], evicted: [] };
    }
    return { action: "conflict", existing: cloneRec(existing), deleteSeqs: [], putRecords: [], evicted: [] };
  }
  let count = all.length;
  let bytes = all.reduce((s, r) => s + r.byteLen, 0);
  if (opts.policy === "reject" && (count + 1 > opts.maxEvents || bytes + record.byteLen > opts.maxBytes)) {
    return { action: "full", deleteSeqs: [], putRecords: [], evicted: [] };
  }
  const deleteSeqs = [];
  const evicted = [];
  const sorted = sortedBySeq(all);
  const evictable = (r) => !deleteSeqs.includes(r.seq) && !leasedAtAll(r, now);
  const evict = (r) => {
    deleteSeqs.push(r.seq);
    evicted.push(cloneRec(r));
    count -= 1;
    bytes -= r.byteLen;
  };
  while (count + 1 > opts.maxEvents || bytes + record.byteLen > opts.maxBytes) {
    const cand = sorted.find(evictable);
    if (!cand) return { action: "full", deleteSeqs: [], putRecords: [], evicted: [] };
    evict(cand);
    if (cand.type === "identify") {
      // Dependents held behind an evicted identify must not outlive it silently.
      for (const r of sorted) {
        if (r.seq > cand.seq && r.epoch === cand.epoch && evictable(r)) evict(r);
      }
    }
  }
  return { action: "insert", newRecord: record, deleteSeqs, putRecords: [], evicted };
}

function applyClaim(all, p) {
  if (p.pauseUntil > p.now) return { records: [], putRecords: [] };
  const claimed = [];
  const puts = [];
  let bytes = 0;
  for (const r of sortedBySeq(all)) {
    if (p.maxSeq != null && r.seq > p.maxSeq) break;
    // Strict FIFO: an unsettled head row (leased elsewhere or waiting to
    // retry) blocks later rows instead of letting them overtake it.
    if (leasedByOther(r, p.owner, p.now)) break;
    if (r.nextRetryAt > p.now) break;
    if (claimed.length >= p.maxEvents) break;
    if (claimed.length > 0 && bytes + r.byteLen > p.maxBytes) break;
    const c = cloneRec(r);
    c.leaseOwner = p.owner;
    c.leaseToken = p.token;
    c.leaseExpiresAt = p.now + p.leaseMs;
    c.state = "leased";
    if (c.firstAttemptAt == null) c.firstAttemptAt = p.now;
    c.attempts = (c.attempts || 0) + 1;
    claimed.push(c);
    puts.push(c);
    bytes += r.byteLen;
    if (r.type === "identify") break; // batch ends at identify (identity-ack ordering)
  }
  return { records: claimed, putRecords: puts };
}

function applyComplete(all, token, messageIds) {
  const ids = new Set(messageIds);
  const deleteSeqs = all.filter((r) => r.leaseToken === token && ids.has(r.messageId)).map((r) => r.seq);
  return { deleteSeqs, putRecords: [] };
}

function applyRelease(all, token, messageIds, nextRetryAt, rollbackAttempt = false) {
  const ids = new Set(messageIds);
  const puts = [];
  for (const r of all) {
    if (r.leaseToken !== token || !ids.has(r.messageId)) continue;
    const c = cloneRec(r);
    c.leaseOwner = null;
    c.leaseToken = null;
    c.leaseExpiresAt = 0;
    if (rollbackAttempt) {
      // 401/403 never consumed an ingest attempt or ambiguous budget.
      c.attempts = Math.max(0, (c.attempts || 0) - 1);
      if (c.attempts === 0) c.firstAttemptAt = null;
      c.nextRetryAt = 0;
    } else if (nextRetryAt != null) c.nextRetryAt = nextRetryAt;
    c.state = c.nextRetryAt > 0 ? "retry_wait" : "persisted";
    puts.push(c);
  }
  return { deleteSeqs: [], putRecords: puts };
}

function applySweep(all, now, opts) {
  const removed = [];
  for (const r of all) {
    if (leasedAtAll(r, now)) continue;
    const unattemptedDeadline = (r.enqueuedAt || now) + opts.unattemptedTtlMs;
    const budgetDeadline = r.firstAttemptAt != null ? r.firstAttemptAt + opts.retryBudgetMs - opts.safetyMarginMs : Infinity;
    if ((r.firstAttemptAt == null && now >= unattemptedDeadline) || (r.firstAttemptAt != null && now >= budgetDeadline)) {
      removed.push(cloneRec(r));
    }
  }
  return { removed, deleteSeqs: removed.map((r) => r.seq), putRecords: [] };
}

function applyShiftDeadlines(all, delta) {
  if (!(delta > 0)) return { deleteSeqs: [], putRecords: [] };
  return {
    deleteSeqs: [],
    putRecords: all.map((r) => {
      const c = cloneRec(r);
      if (typeof c.enqueuedAt === "number" && Number.isFinite(c.enqueuedAt)) c.enqueuedAt += delta;
      if (typeof c.firstAttemptAt === "number" && Number.isFinite(c.firstAttemptAt)) c.firstAttemptAt += delta;
      return c;
    }),
  };
}

function applyDropHeld(all, afterSeq, epoch, now) {
  const removed = [];
  for (const r of all) {
    if (r.seq <= afterSeq || r.epoch !== epoch) continue;
    if (leasedAtAll(r, now)) continue;
    removed.push(cloneRec(r));
  }
  return { removed, deleteSeqs: removed.map((r) => r.seq), putRecords: [] };
}

function applyImport(all, records) {
  const seen = new Set(all.map((r) => r.messageId));
  const toInsert = [];
  for (const r of records) {
    if (seen.has(r.messageId)) continue;
    seen.add(r.messageId);
    toInsert.push(r);
  }
  return { toInsert, deleteSeqs: [], putRecords: [] };
}

function computeStats(all, maxSeq) {
  let max = 0;
  let within = 0;
  let nextWakeAt = 0;
  for (const r of all) {
    if (r.seq > max) max = r.seq;
    if (maxSeq == null || r.seq <= maxSeq) within += 1;
    if (!r.leaseToken && r.nextRetryAt > 0 && (nextWakeAt === 0 || r.nextRetryAt < nextWakeAt)) {
      nextWakeAt = r.nextRetryAt;
    }
  }
  return { count: all.length, maxSeq: max, countWithin: within, nextWakeAt };
}

function mutateArray(all, outcome, insertedRecord) {
  const del = new Set(outcome.deleteSeqs || []);
  let out = all.filter((r) => !del.has(r.seq));
  for (const p of outcome.putRecords || []) {
    const i = out.findIndex((r) => r.seq === p.seq);
    if (i >= 0) out[i] = p;
  }
  if (insertedRecord) out.push(insertedRecord);
  return out;
}

// ---- Backend: array store (localStorage records-v2 or explicit memory) ----

class ArrayStore {
  constructor({ localStorage, queueKey, metaKey, kvKeys, memory, onCorrupt }) {
    this.kind = memory ? "memory" : "localstorage";
    this._ls = memory ? null : localStorage;
    this._queueKey = queueKey;
    this._metaKey = metaKey;
    this._kvKeys = kvKeys || { identity: IDENTITY_KEY, consent: CONSENT_KEY, anonId: ANON_KEY };
    this._records = [];
    this._meta = {};
    this._kv = new Map();
    this._onCorrupt = typeof onCorrupt === "function" ? onCorrupt : () => {};
    this._lastCorruptRaw = null;
  }
  async init() {
    if (!this._ls) return;
    this._reload(true);
    this._reloadMeta(true);
  }
  _reloadMeta(force) {
    if (!this._ls) return;
    let raw = null;
    try { raw = this._ls.getItem(this._metaKey); } catch (e) { if (force) throw new Error("storage_unavailable"); return; }
    if (raw == null || raw === "") { this._meta = {}; return; }
    try {
      const m = JSON.parse(raw);
      if (isPlainObject(m)) this._meta = m;
    } catch { /* meta is reconstructible; keep last valid */ }
  }
  _reload(force) {
    if (!this._ls) return;
    let raw = null;
    try { raw = this._ls.getItem(this._queueKey); } catch (e) { if (force) throw new Error("storage_unavailable"); return; }
    if (raw == null || raw === "") { if (force) this._records = []; return; }
    let parsed = null;
    try { parsed = JSON.parse(raw); } catch { parsed = null; }
    if (!Array.isArray(parsed)) {
      if (raw !== this._lastCorruptRaw) {
        this._lastCorruptRaw = raw;
        const salvagedObjs = salvageObjects(raw);
        const salvaged = [];
        for (const o of salvagedObjs) {
          if (isValidRecord(o)) {
            try { const e = JSON.parse(o.envelopeJson); if (isValidEnvelope(e)) salvaged.push(e); } catch { /* skip */ }
          } else if (isValidEnvelope(o)) salvaged.push(o);
        }
        this._onCorrupt({ raw, salvaged });
      }
      if (force) this._records = [];
      return;
    }
    const valid = parsed.filter(isValidRecord);
    if (valid.length !== parsed.length && raw !== this._lastCorruptRaw) {
      this._lastCorruptRaw = raw;
      this._onCorrupt({ raw, salvaged: valid.map((r) => { try { return JSON.parse(r.envelopeJson); } catch { return null; } }).filter(isValidEnvelope) });
    }
    this._records = valid.map(cloneRec);
  }
  _saveRecords() {
    if (!this._ls) return true;
    try { this._ls.setItem(this._queueKey, JSON.stringify(this._records)); return true; }
    catch { return false; }
  }
  _saveMeta() {
    if (!this._ls) return true;
    try { this._ls.setItem(this._metaKey, JSON.stringify(this._meta)); return true; }
    catch { return false; }
  }
  _rawKv(name) {
    if (this._ls) {
      try { return { ok: true, raw: this._ls.getItem(this._kvKeys[name]) }; }
      catch { return { ok: false, raw: null }; }
    }
    if (!this._kv.has(name)) return { ok: true, raw: undefined };
    return { ok: true, raw: this._kv.get(name) };
  }
  _writeKvRaw(name, raw) {
    if (this._ls) {
      try {
        if (raw == null) this._ls.removeItem(this._kvKeys[name]);
        else this._ls.setItem(this._kvKeys[name], raw);
        return true;
      } catch { return false; }
    }
    if (raw == null) this._kv.delete(name);
    else this._kv.set(name, raw);
    return true;
  }
  _packKv(name, value) {
    if (value == null) return null;
    return name === "anonId" ? String(value) : JSON.stringify(value);
  }
  async kvRead(name) {
    const r = this._rawKv(name);
    if (!r.ok) return { ok: false, found: false, value: null, reason: "storage_unavailable" };
    if (r.raw == null) return { ok: true, found: false, value: null };
    if (name === "anonId") {
      const s = String(r.raw);
      return s.length > 0 ? { ok: true, found: true, value: s } : { ok: true, found: true, corrupt: true, value: null };
    }
    try {
      const v = JSON.parse(r.raw);
      return { ok: true, found: true, value: v };
    } catch {
      return { ok: true, found: true, corrupt: true, value: null };
    }
  }
  async kvGet(name) {
    const r = await this.kvRead(name);
    return r.ok && !r.corrupt ? r.value : null;
  }
  async kvSet(name, value) {
    const prev = this._rawKv(name);
    const packed = this._packKv(name, value);
    if (!this._writeKvRaw(name, packed)) {
      if (prev.ok) this._writeKvRaw(name, prev.raw);
      return false;
    }
    return true;
  }
  async kvRemove(name) { return this.kvSet(name, null); }
  async putConsent(value, metaVersion, expectedVersion, expectedEpoch) {
    if (this._ls) {
      try { this._reloadMeta(true); } catch { return { ok: false, reason: "storage_failed" }; }
    }
    const actualVersion = Number.isSafeInteger(this._meta.consentVersion) ? this._meta.consentVersion : 0;
    if (expectedVersion != null && actualVersion !== expectedVersion) {
      return { ok: false, conflict: true, version: actualVersion };
    }
    if (expectedEpoch != null) {
      const actualEpoch = Number.isSafeInteger(this._meta.epoch) ? this._meta.epoch : 0;
      if (actualEpoch !== expectedEpoch) return { ok: false, conflict: true, reason: "stale_epoch", version: actualVersion };
    }
    let prevMetaRaw = null;
    if (this._ls) { try { prevMetaRaw = this._ls.getItem(this._metaKey); } catch { return { ok: false, reason: "storage_failed" }; } }
    const prevKv = this._rawKv("consent");
    this._meta.consentVersion = metaVersion;
    if (!this._saveMeta()) {
      if (prevMetaRaw == null) { try { this._ls.removeItem(this._metaKey); } catch { /* ignore */ } }
      else { try { this._ls.setItem(this._metaKey, prevMetaRaw); } catch { /* ignore */ } }
      return { ok: false, reason: "storage_failed" };
    }
    if (!this._writeKvRaw("consent", this._packKv("consent", value))) {
      if (prevKv.ok) this._writeKvRaw("consent", prevKv.raw);
      if (prevMetaRaw == null) { try { this._ls.removeItem(this._metaKey); } catch { /* ignore */ } }
      else { try { this._ls.setItem(this._metaKey, prevMetaRaw); } catch { /* ignore */ } }
      try { this._reloadMeta(true); } catch { /* ignore */ }
      return { ok: false, reason: "storage_failed" };
    }
    return { ok: true, version: metaVersion };
  }
  async resetState(p) {
    let prevMetaRaw = null;
    if (this._ls) {
      try { prevMetaRaw = this._ls.getItem(this._metaKey); } catch { return { ok: false, reason: "storage_failed" }; }
      try { this._reloadMeta(true); } catch { return { ok: false, reason: "storage_failed" }; }
    }
    const actualVersion = Number.isSafeInteger(this._meta.consentVersion) ? this._meta.consentVersion : 0;
    if (p.expectedConsentVersion != null && actualVersion !== p.expectedConsentVersion) {
      return { ok: false, conflict: true, version: actualVersion };
    }
    const prevs = {
      identity: this._rawKv("identity"),
      anonId: this._rawKv("anonId"),
      consent: this._rawKv("consent"),
    };
    const restore = () => {
      if (this._ls && prevMetaRaw == null) { try { this._ls.removeItem(this._metaKey); } catch { /* ignore */ } }
      else if (this._ls) { try { this._ls.setItem(this._metaKey, prevMetaRaw); } catch { /* ignore */ } }
      for (const k of Object.keys(prevs)) if (prevs[k].ok) this._writeKvRaw(k, prevs[k].raw);
      if (this._ls) { try { this._reloadMeta(true); } catch { /* ignore */ } }
    };
    this._meta.epoch = p.epoch;
    this._meta.consentVersion = p.consentVersion;
    let ok = this._saveMeta();
    if (ok) ok = this._writeKvRaw("identity", this._packKv("identity", p.identity));
    if (ok) ok = this._writeKvRaw("anonId", this._packKv("anonId", p.anonId));
    if (ok) ok = this._writeKvRaw("consent", this._packKv("consent", p.consent));
    if (!ok) { restore(); return { ok: false, reason: "storage_failed" }; }
    return { ok: true, version: p.consentVersion };
  }
  async getAllRaw() { return null; } // unused
  _snapshot() { return JSON.stringify(this._records); }
  _restore(snap) { this._records = JSON.parse(snap); this._saveRecords(); }
  _nextSeq() { return this._records.reduce((m, r) => Math.max(m, r.seq), 0) + 1; }
  async getMeta(name) {
    if (this._ls) this._reloadMeta(true);
    return this._meta[name] ?? null;
  }
  async setMeta(name, value) {
    if (this._ls) {
      try { this._reloadMeta(true); } catch { return false; }
    }
    const prev = this._meta[name];
    if (value == null) delete this._meta[name]; else this._meta[name] = value;
    if (!this._saveMeta()) {
      if (prev === undefined) delete this._meta[name]; else this._meta[name] = prev;
      return false;
    }
    return true;
  }
  async enqueue(record, kvWrites, opts) {
    this._reload(false);
    const snap = this._snapshot();
    const outcome = applyEnqueue(this._records, record, opts);
    if (outcome.action === "conflict") return { ok: false, reason: "id_conflict" };
    if (outcome.action === "full") return { ok: false, reason: "queue_full", evicted: [] };
    let inserted = null;
    let seq = outcome.existing ? outcome.existing.seq : null;
    if (outcome.action === "insert") {
      inserted = cloneRec(outcome.newRecord);
      inserted.seq = this._nextSeq();
      seq = inserted.seq;
    }
    const kvSnap = (kvWrites || []).map((w) => ({ name: w.name, prev: this._rawKv(w.name) }));
    this._records = mutateArray(this._records, outcome, inserted);
    if (!this._saveRecords()) { this._restore(snap); return { ok: false, reason: "storage_failed" }; }
    for (const w of kvWrites || []) {
      if (!this._writeKvRaw(w.name, this._packKv(w.name, w.value))) {
        for (const s of kvSnap) if (s.prev.ok) this._writeKvRaw(s.name, s.prev.raw);
        this._restore(snap);
        return { ok: false, reason: "storage_failed" };
      }
    }
    return { ok: true, action: outcome.action, seq, count: this._records.length, evicted: outcome.evicted || [] };
  }
  async importRecords(records) {
    this._reload(false);
    const snap = this._snapshot();
    const outcome = applyImport(this._records, records);
    let next = this._nextSeq();
    const inserted = outcome.toInsert.map((r) => { const c = cloneRec(r); c.seq = next++; return c; });
    this._records = mutateArray(this._records, outcome, null).concat(inserted);
    if (!this._saveRecords()) { this._restore(snap); return { ok: false, reason: "storage_failed", inserted: 0, insertedIds: [] }; }
    return { ok: true, inserted: inserted.length, insertedIds: inserted.map((r) => r.messageId) };
  }
  _applyOutcome(outcome) {
    this._reload(false);
    const snap = this._snapshot();
    this._records = mutateArray(this._records, outcome, null);
    if (!this._saveRecords()) { this._restore(snap); return { ok: false, reason: "storage_failed", count: 0 }; }
    return { ok: true, count: (outcome.deleteSeqs || []).length + (outcome.putRecords || []).length };
  }
  async getRecord(messageId) {
    this._reload(false);
    const r = this._records.find((x) => x.messageId === messageId);
    return r ? cloneRec(r) : null;
  }
  async listRecords() {
    try { this._reload(true); } catch { return { ok: false, records: [] }; }
    return { ok: true, records: sortedBySeq(this._records.map(cloneRec)) };
  }
  async claimBatch(p) {
    this._reload(false);
    const snap = this._snapshot();
    const outcome = applyClaim(this._records, p);
    if (outcome.putRecords.length > 0) {
      this._records = mutateArray(this._records, outcome, null);
      if (!this._saveRecords()) { this._restore(snap); return { ok: false, reason: "storage_failed", records: [] }; }
    }
    return { ok: true, records: outcome.records };
  }
  async complete(token, messageIds) {
    this._reload(false);
    const outcome = applyComplete(this._records, token, messageIds);
    const res = this._applyOutcomeOutcome(outcome);
    return { ...res, count: outcome.deleteSeqs.length };
  }
  _applyOutcomeOutcome(outcome) {
    const snap = this._snapshot();
    this._records = mutateArray(this._records, outcome, null);
    if (!this._saveRecords()) { this._restore(snap); return { ok: false, reason: "storage_failed" }; }
    return { ok: true };
  }
  async release(token, messageIds, nextRetryAt, opts) {
    this._reload(false);
    const outcome = applyRelease(this._records, token, messageIds, nextRetryAt, !!(opts && opts.rollbackAttempt));
    const res = this._applyOutcomeOutcome(outcome);
    return { ...res, count: outcome.putRecords.length };
  }
  async shiftDeadlines(delta) {
    if (!(delta > 0)) return { ok: true, count: 0 };
    this._reload(false);
    const outcome = applyShiftDeadlines(this._records, delta);
    if (outcome.putRecords.length === 0) return { ok: true, count: 0 };
    const res = this._applyOutcomeOutcome(outcome);
    return { ...res, count: outcome.putRecords.length };
  }
  async sweep(now, opts) {
    this._reload(false);
    const outcome = applySweep(this._records, now, opts);
    if (outcome.removed.length === 0) return { ok: true, removed: [] };
    const r = await this._applyOutcome(outcome);
    return r.ok ? { ok: true, removed: outcome.removed } : { ok: false, removed: [] };
  }
  async dropHeldAfter(seq, epoch, now) {
    this._reload(false);
    const outcome = applyDropHeld(this._records, seq, epoch, now);
    if (outcome.removed.length === 0) return { ok: true, removed: [] };
    const r = await this._applyOutcome(outcome);
    return r.ok ? { ok: true, removed: outcome.removed } : { ok: false, removed: [] };
  }
  async removeRecords(messageIds) {
    this._reload(false);
    const ids = new Set(messageIds);
    const outcome = { deleteSeqs: this._records.filter((r) => ids.has(r.messageId)).map((r) => r.seq), putRecords: [] };
    const res = this._applyOutcomeOutcome(outcome);
    return { ...res, count: outcome.deleteSeqs.length };
  }
  async clearAll() {
    this._reload(false);
    const snap = this._snapshot();
    this._records = [];
    if (!this._saveRecords()) { this._restore(snap); return { ok: false }; }
    return { ok: true };
  }
  async forgetAll(p) {
    let prevMetaRaw = null;
    const prevRecords = this._snapshot();
    if (this._ls) {
      try { prevMetaRaw = this._ls.getItem(this._metaKey); } catch { return { ok: false, reason: "storage_failed" }; }
      try { this._reloadMeta(true); } catch { return { ok: false, reason: "storage_failed" }; }
    }
    const prevs = {
      identity: this._rawKv("identity"),
      anonId: this._rawKv("anonId"),
      consent: this._rawKv("consent"),
    };
    this._records = [];
    this._meta = { epoch: p.epoch, consentVersion: p.consentVersion, pauseUntil: 0 };
    const restore = () => {
      this._records = JSON.parse(prevRecords);
      this._saveRecords();
      if (this._ls && prevMetaRaw == null) { try { this._ls.removeItem(this._metaKey); } catch { /* ignore */ } }
      else if (this._ls) { try { this._ls.setItem(this._metaKey, prevMetaRaw); } catch { /* ignore */ } }
      for (const k of Object.keys(prevs)) if (prevs[k].ok) this._writeKvRaw(k, prevs[k].raw);
      if (this._ls) { try { this._reloadMeta(true); } catch { /* ignore */ } }
    };
    let ok = this._saveMeta() && this._saveRecords();
    if (ok) ok = this._writeKvRaw("identity", this._packKv("identity", p.identity));
    if (ok) ok = this._writeKvRaw("anonId", this._packKv("anonId", p.anonId));
    if (ok) ok = this._writeKvRaw("consent", this._packKv("consent", p.consent));
    if (!ok) { restore(); return { ok: false, reason: "storage_failed" }; }
    return { ok: true };
  }
  async claimMigration(owner, now, leaseMs) {
    if (this._ls) { try { this._reloadMeta(true); } catch { return { ok: false, reason: "storage_failed" }; } }
    if (this._meta.migratedV1) return { ok: false, reason: "already_migrated" };
    const claim = this._meta.migrationV1Claim;
    if (isPlainObject(claim) && claim.owner !== owner && Number.isFinite(claim.expiresAt) && claim.expiresAt > now) {
      return { ok: false, reason: "claimed" };
    }
    this._meta.migrationV1Claim = { owner, expiresAt: now + leaseMs };
    if (!this._saveMeta()) return { ok: false, reason: "storage_failed" };
    return { ok: true };
  }
  async releaseMigration(owner) {
    if (this._ls) { try { this._reloadMeta(true); } catch { return false; } }
    const claim = this._meta.migrationV1Claim;
    if (isPlainObject(claim) && claim.owner === owner) {
      delete this._meta.migrationV1Claim;
      return this._saveMeta();
    }
    return true;
  }
  async completeMigration(owner, marker) {
    if (this._ls) { try { this._reloadMeta(true); } catch { return { ok: false, reason: "storage_failed" }; } }
    const claim = this._meta.migrationV1Claim;
    if (!isPlainObject(claim) || claim.owner !== owner) return { ok: false, reason: "claim_lost" };
    this._meta.migratedV1 = marker;
    delete this._meta.migrationV1Claim;
    if (!this._saveMeta()) return { ok: false, reason: "storage_failed" };
    return { ok: true };
  }
  async stats(maxSeq) {
    this._reload(false);
    return { ok: true, ...computeStats(this._records, maxSeq) };
  }
}

// ---- Backend: IndexedDB (transactional, multi-tab lease-safe) ----

class IdbStore {
  constructor(factory, dbName) {
    this.kind = "indexeddb";
    this._factory = factory;
    this._name = dbName;
    this._db = null;
    this._broken = false;
    this._failureReason = null;
    this._lastFailure = null;
  }
  _markBroken(err) {
    this._broken = true;
    if (!this._failureReason) {
      const msg = err && typeof err.message === "string" && err.message ? err.message : "storage_unavailable";
      this._failureReason = msg;
    }
    this._lastFailure = this._failureReason;
  }
  _recordFailure(err) {
    const msg = err && typeof err.message === "string" && err.message ? err.message : "storage_failed";
    // A failed transaction rolls back on its own; the database handle stays
    // usable (quota can free up, a transient abort can retry). Only open
    // failure and versionchange poison the handle.
    this._lastFailure = this._broken ? (this._failureReason || msg) : msg;
  }
  async init() {
    const factory = this._factory;
    try {
      this._db = await new Promise((resolve, reject) => {
        let settled = false;
        const done = (v) => { if (!settled) { settled = true; resolve(v); } };
        const fail = (e) => { if (!settled) { settled = true; reject(e || new Error("idb_open_failed")); } };
        let req;
        try { req = factory.open(this._name, 1); } catch (e) { fail(e); return; }
        req.onupgradeneeded = () => {
          try {
            const db = req.result;
            if (!db.objectStoreNames.contains("records")) {
              const records = db.createObjectStore("records", { keyPath: "seq", autoIncrement: true });
              records.createIndex("messageId", "messageId", { unique: true });
            }
            if (!db.objectStoreNames.contains("meta")) {
              db.createObjectStore("meta", { keyPath: "k" });
            }
          } catch (e) { fail(e); }
        };
        req.onblocked = () => fail(new Error("idb_blocked"));
        req.onerror = () => fail(req.error || new Error("idb_open_failed"));
        req.onsuccess = () => done(req.result);
      });
    } catch (e) {
      this._markBroken(e);
      throw e;
    }
    this._db.onversionchange = () => {
      this._markBroken(new Error("versionchange"));
      try { this._db.close(); } catch { /* ignore */ }
    };
  }
  _tx(mode, storeNames, fn) {
    return new Promise((resolve, reject) => {
      if (!this._db || this._broken) { reject(new Error(this._failureReason || "storage_unavailable")); return; }
      let tx;
      try { tx = this._db.transaction(storeNames, mode); } catch (e) { reject(e); return; }
      let settled = false;
      let result;
      const finishOk = (v) => { if (!settled) { settled = true; resolve(v); } };
      const finishFail = (e) => {
        if (!settled) { settled = true; reject(e || new Error("idb_tx_failed")); }
        try { tx.abort(); } catch { /* ignore */ }
      };
      tx.oncomplete = () => { this._lastFailure = null; finishOk(result); };
      tx.onerror = () => finishFail(tx.error || new Error("idb_tx_failed"));
      tx.onabort = () => finishFail(tx.error || new Error("idb_tx_aborted"));
      try { result = fn(tx, finishFail); }
      catch (e) { finishFail(e); }
    });
  }
  async _scanOp(mode, apply) {
    let outcome;
    await this._tx(mode, ["records", "meta"], (tx, fail) => {
      const rs = tx.objectStore("records");
      const ms = tx.objectStore("meta");
      const all = [];
      const cur = rs.openCursor();
      cur.onerror = () => fail(cur.error || new Error("idb_cursor_failed"));
      cur.onsuccess = () => {
        try {
          const c = cur.result;
          if (c) { all.push(c.value); c.continue(); return; }
          outcome = apply(all, rs, ms);
        } catch (e) { fail(e); }
      };
    });
    return outcome;
  }
  _applyMutations(rs, outcome, insertedRecord) {
    for (const s of outcome.deleteSeqs || []) rs.delete(s);
    for (const p of outcome.putRecords || []) rs.put(p);
    if (insertedRecord) {
      const rec = cloneRec(insertedRecord);
      delete rec.seq;
      rs.add(rec);
    }
  }
  async getMeta(name) {
    try {
      let row = null;
      await this._tx("readonly", ["meta"], (tx, fail) => {
        const req = tx.objectStore("meta").get("meta:" + name);
        req.onerror = () => fail(req.error);
        req.onsuccess = () => { row = req.result || null; };
      });
      return row ? row.v : null;
    } catch (e) { this._recordFailure(e); throw e; }
  }
  async setMeta(name, value) {
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        if (value == null) ms.delete("meta:" + name);
        else ms.put({ k: "meta:" + name, v: value });
      });
      return true;
    } catch (e) { this._recordFailure(e); return false; }
  }
  async kvRead(name) {
    try {
      let row = null;
      await this._tx("readonly", ["meta"], (tx, fail) => {
        const req = tx.objectStore("meta").get("kv:" + name);
        req.onerror = () => fail(req.error);
        req.onsuccess = () => { row = req.result || null; };
      });
      return { ok: true, found: !!row, value: row ? row.v : null };
    } catch (e) { this._recordFailure(e); return { ok: false, found: false, value: null, reason: this._failureReason || "storage_unavailable" }; }
  }
  async kvGet(name) {
    const r = await this.kvRead(name);
    return r.ok ? r.value : null;
  }
  async kvSet(name, value) {
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        if (value == null) ms.delete("kv:" + name);
        else ms.put({ k: "kv:" + name, v: value });
      });
      return true;
    } catch (e) { this._recordFailure(e); return false; }
  }
  async kvRemove(name) { return this.kvSet(name, null); }
  async putConsent(value, metaVersion, expectedVersion, expectedEpoch) {
    let outcome = { ok: false, reason: "storage_failed" };
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        const req = ms.get("meta:consentVersion");
        req.onerror = () => fail(req.error);
        req.onsuccess = () => {
          try {
            const actualVersion = req.result && Number.isSafeInteger(req.result.v) ? req.result.v : 0;
            if (expectedVersion != null && actualVersion !== expectedVersion) {
              outcome = { ok: false, conflict: true, version: actualVersion };
              return;
            }
            const epochReq = ms.get("meta:epoch");
            epochReq.onerror = () => fail(epochReq.error);
            epochReq.onsuccess = () => {
              try {
                const actualEpoch = epochReq.result && Number.isSafeInteger(epochReq.result.v) ? epochReq.result.v : 0;
                if (expectedEpoch != null && actualEpoch !== expectedEpoch) {
                  outcome = { ok: false, conflict: true, reason: "stale_epoch", version: actualVersion };
                  return;
                }
                if (value == null) ms.delete("kv:consent");
                else ms.put({ k: "kv:consent", v: value });
                ms.put({ k: "meta:consentVersion", v: metaVersion });
                outcome = { ok: true, version: metaVersion };
              } catch (e) { fail(e); }
            };
          } catch (e) { fail(e); }
        };
      });
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
    return outcome;
  }
  async resetState(p) {
    let outcome = { ok: false, reason: "storage_failed" };
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        const req = ms.get("meta:consentVersion");
        req.onerror = () => fail(req.error);
        req.onsuccess = () => {
          try {
            const actualVersion = req.result && Number.isSafeInteger(req.result.v) ? req.result.v : 0;
            if (p.expectedConsentVersion != null && actualVersion !== p.expectedConsentVersion) {
              outcome = { ok: false, conflict: true, version: actualVersion };
              return;
            }
            ms.put({ k: "meta:epoch", v: p.epoch });
            ms.put({ k: "meta:consentVersion", v: p.consentVersion });
            ms.put({ k: "kv:identity", v: p.identity });
            ms.put({ k: "kv:anonId", v: p.anonId });
            if (p.consent == null) ms.delete("kv:consent");
            else ms.put({ k: "kv:consent", v: p.consent });
            outcome = { ok: true, version: p.consentVersion };
          } catch (e) { fail(e); }
        };
      });
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
    return outcome;
  }
  async forgetAll(p) {
    try {
      await this._tx("readwrite", ["records", "meta"], (tx, fail) => {
        const rs = tx.objectStore("records");
        const ms = tx.objectStore("meta");
        rs.clear();
        ms.clear();
        ms.put({ k: "meta:epoch", v: p.epoch });
        ms.put({ k: "meta:consentVersion", v: p.consentVersion });
        ms.put({ k: "meta:pauseUntil", v: 0 });
        ms.put({ k: "kv:identity", v: p.identity });
        ms.put({ k: "kv:anonId", v: p.anonId });
        if (p.consent == null) ms.delete("kv:consent");
        else ms.put({ k: "kv:consent", v: p.consent });
      });
      return { ok: true };
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
  }
  async enqueue(record, kvWrites, opts) {
    try {
      const outcome = await this._scanOp("readwrite", (all, rs, ms) => {
        const o = applyEnqueue(all, record, opts);
        if (o.action === "insert") {
          this._applyMutations(rs, o, o.newRecord);
        }
        if (o.action === "insert" || o.action === "duplicate_same") {
          for (const w of kvWrites || []) ms.put({ k: "kv:" + w.name, v: w.value });
          o.count = all.length + (o.action === "insert" ? 1 : 0) - (o.deleteSeqs || []).length;
        }
        return o;
      });
      if (!outcome) return { ok: false, reason: "storage_failed" };
      if (outcome.action === "conflict") return { ok: false, reason: "id_conflict" };
      if (outcome.action === "full") return { ok: false, reason: "queue_full", evicted: [] };
      return { ok: true, action: outcome.action, seq: null, count: outcome.count, evicted: outcome.evicted || [] };
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
  }
  async importRecords(records) {
    try {
      const outcome = await this._scanOp("readwrite", (all, rs) => {
        const o = applyImport(all, records);
        for (const r of o.toInsert) {
          const rec = cloneRec(r);
          delete rec.seq;
          rs.add(rec);
        }
        return o;
      });
      if (!outcome) return { ok: false, reason: "storage_failed", inserted: 0, insertedIds: [] };
      return { ok: true, inserted: outcome.toInsert.length, insertedIds: outcome.toInsert.map((r) => r.messageId) };
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed", inserted: 0, insertedIds: [] }; }
  }
  async getRecord(messageId) {
    try {
      let found = null;
      await this._scanOp("readonly", (all) => {
        const r = all.find((x) => x.messageId === messageId);
        found = r ? cloneRec(r) : null;
        return {};
      });
      return found;
    } catch { return null; }
  }
  async listRecords() {
    try {
      let records = [];
      await this._scanOp("readonly", (all) => {
        records = sortedBySeq(all.map(cloneRec));
        return {};
      });
      return { ok: true, records };
    } catch (e) { this._recordFailure(e); return { ok: false, records: [] }; }
  }
  async claimBatch(p) {
    try {
      const outcome = await this._scanOp("readwrite", (all, rs) => {
        const o = applyClaim(all, p);
        for (const put of o.putRecords) rs.put(put);
        return o;
      });
      if (!outcome) return { ok: false, reason: "storage_failed", records: [] };
      return { ok: true, records: outcome.records };
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed", records: [] }; }
  }
  async _mutateOp(pure, countKind) {
    try {
      let count = 0;
      await this._scanOp("readwrite", (all, rs) => {
        const o = pure(all);
        this._applyMutations(rs, o, null);
        count = countKind === "put" ? (o.putRecords || []).length : (o.deleteSeqs || []).length;
        return o;
      });
      return { ok: true, count };
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed", count: 0 }; }
  }
  async complete(token, messageIds) { return this._mutateOp((all) => applyComplete(all, token, messageIds), "delete"); }
  async release(token, messageIds, nextRetryAt, opts) {
    return this._mutateOp((all) => applyRelease(all, token, messageIds, nextRetryAt, !!(opts && opts.rollbackAttempt)), "put");
  }
  async shiftDeadlines(delta) {
    if (!(delta > 0)) return { ok: true, count: 0 };
    return this._mutateOp((all) => applyShiftDeadlines(all, delta), "put");
  }
  async sweep(now, opts) {
    try {
      let removed = [];
      await this._scanOp("readwrite", (all, rs) => {
        const o = applySweep(all, now, opts);
        removed = o.removed;
        this._applyMutations(rs, o, null);
        return o;
      });
      return { ok: true, removed };
    } catch (e) { this._recordFailure(e); return { ok: false, removed: [] }; }
  }
  async dropHeldAfter(seq, epoch, now) {
    try {
      let removed = [];
      await this._scanOp("readwrite", (all, rs) => {
        const o = applyDropHeld(all, seq, epoch, now);
        removed = o.removed;
        this._applyMutations(rs, o, null);
        return o;
      });
      return { ok: true, removed };
    } catch (e) { this._recordFailure(e); return { ok: false, removed: [] }; }
  }
  async removeRecords(messageIds) {
    const ids = new Set(messageIds);
    return this._mutateOp((all) => ({ deleteSeqs: all.filter((r) => ids.has(r.messageId)).map((r) => r.seq), putRecords: [] }), "delete");
  }
  async clearAll() {
    try {
      await this._tx("readwrite", ["records"], (tx, fail) => {
        const req = tx.objectStore("records").clear();
        req.onerror = () => fail(req.error);
      });
      return { ok: true };
    } catch (e) { this._recordFailure(e); return { ok: false }; }
  }
  async claimMigration(owner, now, leaseMs) {
    let outcome = { ok: false, reason: "storage_failed" };
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        const markerReq = ms.get("meta:migratedV1");
        markerReq.onerror = () => fail(markerReq.error);
        markerReq.onsuccess = () => {
          try {
            if (markerReq.result) { outcome = { ok: false, reason: "already_migrated" }; return; }
            const claimReq = ms.get("meta:migrationV1Claim");
            claimReq.onerror = () => fail(claimReq.error);
            claimReq.onsuccess = () => {
              try {
                const c = claimReq.result ? claimReq.result.v : null;
                if (isPlainObject(c) && c.owner !== owner && Number.isFinite(c.expiresAt) && c.expiresAt > now) {
                  outcome = { ok: false, reason: "claimed" };
                  return;
                }
                ms.put({ k: "meta:migrationV1Claim", v: { owner, expiresAt: now + leaseMs } });
                outcome = { ok: true };
              } catch (e) { fail(e); }
            };
          } catch (e) { fail(e); }
        };
      });
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
    return outcome;
  }
  async releaseMigration(owner) {
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        const req = ms.get("meta:migrationV1Claim");
        req.onerror = () => fail(req.error);
        req.onsuccess = () => {
          try {
            const c = req.result ? req.result.v : null;
            if (isPlainObject(c) && c.owner === owner) ms.delete("meta:migrationV1Claim");
          } catch (e) { fail(e); }
        };
      });
      return true;
    } catch (e) { this._recordFailure(e); return false; }
  }
  async completeMigration(owner, marker) {
    let outcome = { ok: false, reason: "storage_failed" };
    try {
      await this._tx("readwrite", ["meta"], (tx, fail) => {
        const ms = tx.objectStore("meta");
        const req = ms.get("meta:migrationV1Claim");
        req.onerror = () => fail(req.error);
        req.onsuccess = () => {
          try {
            const c = req.result ? req.result.v : null;
            if (!isPlainObject(c) || c.owner !== owner) { outcome = { ok: false, reason: "claim_lost" }; return; }
            ms.put({ k: "meta:migratedV1", v: marker });
            ms.delete("meta:migrationV1Claim");
            outcome = { ok: true };
          } catch (e) { fail(e); }
        };
      });
    } catch (e) { this._recordFailure(e); return { ok: false, reason: "storage_failed" }; }
    return outcome;
  }
  async stats(maxSeq) {
    try {
      let s = null;
      await this._scanOp("readonly", (all) => { s = computeStats(all, maxSeq); return {}; });
      return { ok: true, ...(s || computeStats([], maxSeq)) };
    } catch (e) { this._recordFailure(e); return { ok: false, count: 0, maxSeq: 0, countWithin: 0, nextWakeAt: 0 }; }
  }
}

class InertClient {
  constructor(reason) {
    this._reason = reason;
    this.droppedCount = 0;
  }
  get storageState() { return { backend: "none", available: false, reason: this._reason }; }
  async identify() { return { queued: false, reason: this._reason }; }
  async track() { return { queued: false, reason: this._reason }; }
  async page() { return { queued: false, reason: this._reason }; }
  async screen() { return { queued: false, reason: this._reason }; }
  async group() { return { queued: false, reason: this._reason }; }
  async alias() { return { queued: false, reason: this._reason }; }
  async consent() { return { queued: false, reason: this._reason, serverSync: "requires_backend" }; }
  async registerDevice() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async unregisterDevice() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async deleteDevice() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async listInAppMessages() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async markInAppRead() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async trackEngagement() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async engagementSummary() { return { queued: false, ok: false, reason: this._reason, requires_backend: true }; }
  async reset() { return undefined; }
  async forgetLocal() { return { cleared: false, reason: this._reason }; }
  async shutdown() { return undefined; }
  async flush() { return emptyFlushResult(); }
}

function emptyFlushResult() {
  return { sent: 0, duplicates: 0, rejected: 0, blocked: 0, deferred: 0, ambiguous: 0, errors: [] };
}

// Strict receipt validation. Returns {ok:true, v2, statuses?:[...], errors:[...]}
// or {ok:false}. Never throws. Follows the production POST /v1/batch contract.
function mapErrorDetails(entries) {
  return entries.map((e) => ({
    field: typeof e.field === "string" ? e.field : "",
    code: e.code,
    message: typeof e.message === "string" ? e.message : "",
  }));
}

export function validateReceipt202(body, batchEnvelopes) {
  const n = batchEnvelopes.length;
  if (!isPlainObject(body)) return { ok: false };
  const countsOk = [body.received, body.accepted, body.duplicates, body.rejected]
    .every((v) => Number.isSafeInteger(v) && v >= 0);
  if (!countsOk) return { ok: false };
  if (body.received !== n || body.accepted + body.duplicates + body.rejected !== n) return { ok: false };
  if (!Array.isArray(body.errors)) return { ok: false };
  const errorsByIdx = new Map();
  for (const e of body.errors) {
    if (!isPlainObject(e)) return { ok: false };
    if (!Number.isSafeInteger(e.index) || e.index < 0 || e.index >= n) return { ok: false };
    if (typeof e.code !== "string" || e.code.length === 0) return { ok: false };
    const sent = batchEnvelopes[e.index];
    if (!sent || typeof sent.messageId !== "string") return { ok: false };
    if (e.messageId !== sent.messageId) return { ok: false };
    if (!errorsByIdx.has(e.index)) errorsByIdx.set(e.index, []);
    errorsByIdx.get(e.index).push(e);
  }
  const codesAt = (idx) => new Set((errorsByIdx.get(idx) || []).map((e) => e.code));
  const hasV2Fields = body.receipt_version !== undefined || body.results !== undefined;
  if (!hasV2Fields) {
    // v1 fallback (old server): totals and errors must still be internally
    // consistent. Multiple field errors may share one rejected index; count
    // distinct rejected indexes.
    let rejectedIndexes = 0;
    for (const [idx] of errorsByIdx) {
      const codes = codesAt(idx);
      const onlyDuplicate = codes.size === 1 && codes.has("duplicate_event");
      const onlyQuarantine = codes.size === 1 && codes.has("identity_quarantined");
      if ((codes.has("duplicate_event") || codes.has("identity_quarantined")) && !onlyDuplicate && !onlyQuarantine) return { ok: false };
      if (!onlyDuplicate && !onlyQuarantine) rejectedIndexes += 1;
    }
    if (rejectedIndexes !== body.rejected) return { ok: false };
    return { ok: true, v2: false, errors: body.errors, errorGroups: errorsByIdx };
  }
  if (body.receipt_version !== 2) return { ok: false };
  if (!Array.isArray(body.results) || body.results.length !== n) return { ok: false };
  const seen = new Set();
  const statuses = new Array(n);
  let accepted = 0, duplicates = 0, rejected = 0;
  for (const r of body.results) {
    if (!isPlainObject(r)) return { ok: false };
    if (!Number.isSafeInteger(r.index) || r.index < 0 || r.index >= n || seen.has(r.index)) return { ok: false };
    seen.add(r.index);
    const sent = batchEnvelopes[r.index];
    // Every submitted envelope has a messageId; null or a different id is a malformed receipt.
    if (typeof r.messageId !== "string" || !sent || r.messageId !== sent.messageId) return { ok: false };
    const entries = errorsByIdx.get(r.index) || [];
    // Each error entry must reference the submitted item's ID.
    if (entries.some((e) => e.messageId !== sent.messageId)) return { ok: false };
    const codes = codesAt(r.index);
    if (r.status === "accepted") {
      if (r.code === null) {
        if (codes.size !== 0) return { ok: false };
      } else if (r.code === "identity_quarantined") {
        // Quarantine is an accepted-with-warning result; all error entries
        // for this index must be that warning (multiple fields allowed).
        if (codes.size !== 1 || !codes.has("identity_quarantined")) return { ok: false };
      } else return { ok: false };
      accepted += 1;
    } else if (r.status === "duplicate") {
      if (r.code !== "duplicate_event") return { ok: false };
      if (codes.size !== 1 || !codes.has("duplicate_event")) return { ok: false };
      duplicates += 1;
    } else if (r.status === "rejected") {
      if (typeof r.code !== "string" || r.code.length === 0 || r.code === "duplicate_event" || r.code === "identity_quarantined") return { ok: false };
      if (codes.size !== 1 || !codes.has(r.code)) return { ok: false };
      rejected += 1;
    } else return { ok: false };
    statuses[r.index] = { status: r.status, code: r.code, messageId: r.messageId };
  }
  if (seen.size !== n) return { ok: false };
  if (accepted !== body.accepted || duplicates !== body.duplicates || rejected !== body.rejected) return { ok: false };
  return { ok: true, v2: true, statuses, errors: body.errors, errorGroups: errorsByIdx };
}

function normalizeConsentValue(v) {
  if (!isPlainObject(v) || !Array.isArray(v.grants)) return null;
  if (!v.grants.every((g) => isPlainObject(g) && typeof g.channel === "string" && typeof g.purpose === "string" && typeof g.status === "string")) return null;
  return {
    v: Number.isSafeInteger(v.v) && v.v >= 0 ? v.v : 0,
    grants: v.grants.map((g) => ({ channel: g.channel, purpose: g.purpose, status: g.status })),
  };
}
function normalizeIdentityValue(v) {
  if (!isPlainObject(v)) return null;
  if (!(v.userId === null || typeof v.userId === "string")) return null;
  return { userId: v.userId, traits: isPlainObject(v.traits) ? v.traits : {} };
}
const DEFAULT_API_HOST = "http://localhost:8080";

class Client {
  constructor(options, env) {
    this.env = env;
    this.options = options;
    this.writeKey = String(options.writeKey || "");
    this.apiHost = String(options.apiHost || DEFAULT_API_HOST).replace(/\/+$/, "");
    this.flushIntervalMs = clamp(options.flushIntervalMs, 1000, 600000, 10000);
    this.flushAt = Math.floor(clamp(options.flushAt, 1, 250, 20));
    this.maxQueueEvents = Math.floor(clamp(options.maxQueueEvents, 1, Number.MAX_SAFE_INTEGER, 5000));
    this.maxQueueBytes = Math.floor(clamp(options.maxQueueBytes, 65536, Number.MAX_SAFE_INTEGER, 4194304));
    this.persist = options.persist !== false;
    this.queueFullPolicy = options.queueFullPolicy === "reject" ? "reject" : "drop-oldest";
    this.unattemptedTtlMs = clamp(options.unattemptedTtlMs, 1000, Number.MAX_SAFE_INTEGER, DEFAULT_UNATTEMPTED_TTL_MS);
    this.retryBudgetMs = clamp(options.retryBudgetMs, 1000, Number.MAX_SAFE_INTEGER, DEFAULT_RETRY_BUDGET_MS);
    this.safetyMarginMs = clamp(options.retrySafetyMarginMs, 0, 86400000, DEFAULT_SAFETY_MARGIN_MS);
    this.leaseMs = clamp(options.leaseMs, 1000, 300000, DEFAULT_LEASE_MS);
    this.onError = typeof options.onError === "function" ? options.onError : () => {};
    this.onQueueDrop = typeof options.onQueueDrop === "function" ? options.onQueueDrop : () => {};
    this._sourceNamespace = sanitizeNs(options.sourceNamespace);
    const ml = options.migrateLegacy;
    this._legacyMigrationSource = null;
    if (ml === true && this._sourceNamespace) this._legacyMigrationSource = this._sourceNamespace;
    else if (typeof ml === "string") {
      const mapped = sanitizeNs(ml);
      if (mapped && this._sourceNamespace && mapped === this._sourceNamespace) this._legacyMigrationSource = mapped;
    }
    const hostSuffix = this.apiHost !== DEFAULT_API_HOST ? `:${hashString(this.apiHost)}` : "";
    this._prefix = `${this._sourceNamespace ? `openengage:${this._sourceNamespace}` : "openengage"}${hostSuffix}`;
    this._queueKey = `${this._prefix}:queue:v2`;
    this._metaKey = `${this._prefix}:meta:v2`;
    this._kvKeys = {
      identity: `${this._prefix}:identity:v2`,
      consent: `${this._prefix}:consent:v2`,
      anonId: `${this._prefix}:anonymous_id:v2`,
    };
    this._scopeKey = `${this._sourceNamespace || ""}|${this.apiHost}`;
    this._identity = { userId: null, traits: {} };
    this._anonymousId = null;
    this._consent = null; // null = never set; otherwise {v, grants:[...]}
    this._consentFailClosed = false;
    this._dropped = 0;
    this._pauseUntil = 0;
    this._authPause = null;
    this._batchLimit = MAX_BATCH_EVENTS;
    this._epoch = 0;
    this._hwm = 0;
    this._owner = `tab_${uuidv7(env).replace(/-/g, "")}`;
    this._claimCounter = 0;
    this._wakeTimer = null;
    this._intervalId = null;
    this._closed = false;
    this._storeBroken = false;
    this._storageFailureReason = null;
    this._anonPersistPending = false;
    this._store = null;
    this._pendingSalvage = null;
    this._flushTail = Promise.resolve({ snapshot: -1, result: emptyFlushResult() });
    this._activeFlush = null;
    this._lastSnapshot = -1;
    this._ready = this._init().catch((e) => {
      this._setBroken((e && e.message) || "storage_unavailable");
      if (!this._anonymousId) this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      this._startTimers();
    });
  }
  get droppedCount() { return this._dropped; }
  get storageState() {
    const backend = this._store ? this._store.kind : "none";
    const brokenReason = this._storageFailureReason || (this._store && this._store._failureReason) || "storage_unavailable";
    const available = !!this._store && !this._storeBroken && !this._store._broken;
    const lastError = (this._store && this._store._lastFailure) || null;
    return { backend, available, reason: available ? null : brokenReason, lastError };
  }
  _setBroken(reason) {
    this._storeBroken = true;
    if (!this._storageFailureReason) this._storageFailureReason = reason || "storage_unavailable";
    this._storageError();
  }
  _now() { return this.env.now ? this.env.now() : Date.now(); }
  _credentialFingerprint() { return credentialFingerprint(this.writeKey); }
  async _refreshAuthPause() {
    const fp = this._credentialFingerprint();
    let stored = null;
    try { stored = await this._store.getMeta("authPause"); } catch { stored = null; }
    const storedValid = isPlainObject(stored) && typeof stored.fingerprint === "string";
    const memValid = isPlainObject(this._authPause) && typeof this._authPause.fingerprint === "string";
    const current = storedValid ? stored : (memValid ? this._authPause : null);
    if (!current) { this._authPause = null; return { paused: false, cleared: false }; }
    if (current.fingerprint === fp) { this._authPause = current; return { paused: true, cleared: false }; }
    this._authPause = null;
    if (storedValid) {
      const now = this._nowEff();
      const pausedAt = Number.isFinite(current.at) ? current.at : now;
      const delta = Math.max(0, now - pausedAt);
      if (delta > 0) await this._store.shiftDeadlines(delta).catch(() => ({ ok: false }));
      await this._store.setMeta("authPause", null).catch(() => false);
    }
    return { paused: false, cleared: true };
  }
  _nowEff() {
    const t = this._now();
    if (t > this._hwm) this._hwm = t;
    return Math.max(t, this._hwm);
  }
  _random() { const r = this.env.random; return typeof r === "function" ? r() : Math.random(); }
  _safe(fn) { try { fn(); } catch { /* host callbacks must never crash the SDK */ } }
  _reportError(problem, envelope) { this._safe(() => this.onError(problem, envelope)); }
  _parseEnvelope(record) {
    try { return JSON.parse(record.envelopeJson); } catch { return null; }
  }
  _reportDropped(records, code, title, safeEnvelope) {
    for (const rec of records) {
      const env = this._parseEnvelope(rec);
      this._dropped += 1;
      if (env) this._safe(() => this.onQueueDrop(env));
      if (code) {
        this._reportError(makeProblem({ code, status: 0, title: title || code, detail: "Record removed locally without server acceptance" }), safeEnvelope ? null : env);
      }
    }
  }
  _storageError() {
    this._reportError(makeProblem({ code: "storage_unavailable", status: 0, title: "Storage unavailable", detail: "Local persistence failed; record was not queued" }), null);
  }

  _createStore() {
    const onCorrupt = ({ salvaged }) => { this._pendingSalvage = salvaged; };
    if (!this.persist) return new ArrayStore({ memory: true, queueKey: this._queueKey, metaKey: this._metaKey, kvKeys: this._kvKeys, onCorrupt });
    if (this.env.indexedDB) {
      return new IdbStore(this.env.indexedDB, `openengage:${hashString(this._scopeKey)}:v2`);
    }
    if (this.env.localStorage) {
      return new ArrayStore({ localStorage: this.env.localStorage, queueKey: this._queueKey, metaKey: this._metaKey, kvKeys: this._kvKeys, onCorrupt });
    }
    return new ArrayStore({ memory: true, queueKey: this._queueKey, metaKey: this._metaKey, kvKeys: this._kvKeys, onCorrupt });
  }

  async _readKv(name) {
    try {
      const r = await this._store.kvRead(name);
      return r || { ok: false, found: false, value: null, reason: "storage_unavailable" };
    } catch (e) {
      return { ok: false, found: false, value: null, reason: (e && e.message) || "storage_unavailable" };
    }
  }

  async _forceFailClosedConsent() {
    this._consentFailClosed = true;
    const metaV = await this._store.getMeta("consentVersion").catch(() => null);
    const base = Number.isSafeInteger(metaV) ? metaV : 0;
    const version = base + 1;
    const next = { v: version, grants: [{ channel: "*", purpose: "*", status: "denied" }] };
    const res = await this._store.putConsent(next, version, base).catch(() => ({ ok: false }));
    this._consent = next;
    if (!res || !res.ok) this._storageError();
    return next;
  }

  async _init() {
    this._store = this._createStore();
    try {
      await this._store.init();
    } catch (e) {
      this._setBroken((e && e.message) || "storage_unavailable");
      if (!this._anonymousId) this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      this._startTimers();
      return;
    }
    try {
      const hwm = await this._store.getMeta("nowHwm");
      this._hwm = Number.isFinite(hwm) ? hwm : 0;
      const epoch = await this._store.getMeta("epoch");
      this._epoch = Number.isSafeInteger(epoch) && epoch >= 0 ? epoch : 0;
      const pause = await this._store.getMeta("pauseUntil");
      this._pauseUntil = Number.isFinite(pause) ? pause : 0;
      const bl = await this._store.getMeta("batchLimit");
      this._batchLimit = Number.isSafeInteger(bl) && bl >= 1 ? bl : MAX_BATCH_EVENTS;
    } catch (e) {
      this._setBroken((e && e.message) || "storage_unavailable");
      this._startTimers();
      return;
    }
    if (this._pendingSalvage) {
      const salvaged = this._pendingSalvage;
      this._pendingSalvage = null;
      const valid = salvaged.filter(isValidEnvelope);
      this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored queue corrupt", detail: `${valid.length} valid envelopes recovered` }), null);
      if (valid.length > 0) {
        const recs = valid.map((e) => this._makeRecord(e, {}));
        const res = await this._store.importRecords(recs).catch(() => ({ ok: false }));
        if (!res.ok) this._storageError();
      }
    }
    if (this.persist && this._legacyMigrationSource) await this._migrateLegacy();

    const idRead = await this._readKv("identity");
    if (!idRead.ok) { this._setBroken(idRead.reason || "storage_unavailable"); this._startTimers(); return; }
    if (idRead.found) {
      const norm = normalizeIdentityValue(idRead.value);
      if (idRead.corrupt || !norm) {
        this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored identity corrupt", detail: "Identity reset locally" }), null);
        this._identity = { userId: null, traits: {} };
        await this._store.kvSet("identity", this._identity).catch(() => false);
      } else {
        this._identity = norm;
      }
    }
    const consentMetaV = await this._store.getMeta("consentVersion").catch(() => null);
    const cRead = await this._readKv("consent");
    if (!cRead.ok) { this._setBroken(cRead.reason || "storage_unavailable"); this._startTimers(); return; }
    if (cRead.corrupt || (cRead.found && !normalizeConsentValue(cRead.value))) {
      this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored consent corrupt", detail: "Consent fails closed for this session" }), null);
      await this._forceFailClosedConsent();
    } else if (cRead.found && cRead.value != null) {
      const norm = normalizeConsentValue(cRead.value);
      const metaV = Number.isSafeInteger(consentMetaV) ? consentMetaV : 0;
      this._consent = { v: Math.max(metaV, norm.v), grants: norm.grants };
    }
    const aRead = await this._readKv("anonId");
    if (!aRead.ok) { this._setBroken(aRead.reason || "storage_unavailable"); this._startTimers(); return; }
    if (aRead.found && !aRead.corrupt && typeof aRead.value === "string" && aRead.value.length > 0) {
      this._anonymousId = aRead.value;
    } else {
      this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      const ok = await this._store.kvSet("anonId", this._anonymousId).catch(() => false);
      // A transient write failure must not poison the handle; keep the id in
      // memory and retry persisting it on the next enqueue.
      if (!ok) this._anonPersistPending = true;
    }
    await this._sweepNow();
    const stats = await this._store.stats().catch(() => null);
    if (stats && stats.ok) {
      const wakeAt = Math.max(this._pauseUntil || 0, stats.nextWakeAt || 0);
      if (wakeAt > this._nowEff()) this._scheduleWake(wakeAt - this._nowEff());
    }
    await this._persistHwm();
    this._startTimers();
  }

  async _persistHwm() {
    if (!this._store || this._storeBroken) return;
    const stored = await this._store.getMeta("nowHwm").catch(() => null);
    if (this._hwm > (Number.isFinite(stored) ? stored : 0)) {
      await this._store.setMeta("nowHwm", this._hwm).catch(() => false);
    }
  }

  async _migrateLegacyKv(ls, rawId, rawAnon, rawConsent) {
    const written = [];
    let priorConsentVersion = null;
    const cleanupKeys = [];
    const rollback = async () => {
      for (const name of written) await this._store.kvRemove(name).catch(() => false);
      if (priorConsentVersion !== null) await this._store.setMeta("consentVersion", priorConsentVersion).catch(() => false);
    };
    const fail = async (storageFailed) => {
      await rollback();
      return { ok: false, storageFailed: !!storageFailed, rollback: async () => {}, cleanup: () => {} };
    };
    if (rawId != null && rawId !== "") {
      let parsed = null;
      try { parsed = JSON.parse(rawId); } catch { parsed = null; }
      if (normalizeIdentityValue(parsed)) {
        const target = await this._readKv("identity");
        if (!target.ok) return fail(true);
        if (!target.found) {
          const value = normalizeIdentityValue(parsed);
          const ok = await this._store.kvSet("identity", value).catch(() => false);
          if (!ok) return fail(true);
          written.push("identity");
          const check = await this._readKv("identity");
          if (!check.ok || !check.found || !normalizeIdentityValue(check.value) || check.value.userId !== value.userId || JSON.stringify(check.value.traits || {}) !== JSON.stringify(value.traits)) return fail(false);
          cleanupKeys.push(IDENTITY_KEY);
        }
      }
    }
    if (typeof rawAnon === "string" && rawAnon.length > 0) {
      const target = await this._readKv("anonId");
      if (!target.ok) return fail(true);
      if (!target.found) {
        const ok = await this._store.kvSet("anonId", rawAnon).catch(() => false);
        if (!ok) return fail(true);
        written.push("anonId");
        const check = await this._readKv("anonId");
        if (!check.ok || !check.found || check.value !== rawAnon) return fail(false);
        cleanupKeys.push(ANON_KEY);
      }
    }
    if (rawConsent != null && rawConsent !== "") {
      let parsed = null;
      try { parsed = JSON.parse(rawConsent); } catch { parsed = null; }
      const norm = normalizeConsentValue(parsed);
      if (norm) {
        const target = await this._readKv("consent");
        if (!target.ok) return fail(true);
        if (!target.found) {
          const metaV = await this._store.getMeta("consentVersion").catch(() => 0);
          const expected = Number.isSafeInteger(metaV) ? metaV : 0;
          const version = expected + 1;
          const next = { v: version, grants: norm.grants };
          const res = await this._store.putConsent(next, version, expected).catch(() => ({ ok: false }));
          if (!res || !res.ok) return fail(true);
          written.push("consent");
          priorConsentVersion = expected;
          const check = await this._readKv("consent");
          const checkNorm = check.ok && check.found ? normalizeConsentValue(check.value) : null;
          if (!checkNorm || JSON.stringify(checkNorm.grants) !== JSON.stringify(norm.grants)) return fail(false);
          cleanupKeys.push(CONSENT_KEY);
        }
      }
    }
    return {
      ok: true,
      rollback,
      cleanup: () => { for (const key of cleanupKeys) { try { ls.removeItem(key); } catch { /* ignore */ } } },
    };
  }

  async _migrateLegacy() {
    const ls = this.env.localStorage;
    const source = this._legacyMigrationSource;
    if (!ls || !source) return;
    let marker = await this._store.getMeta("migratedV1").catch(() => null);
    if (marker) return;
    const owner = `${this._owner}:mig`;
    const claim = await this._store.claimMigration(owner, this._nowEff(), Math.max(30000, this.leaseMs)).catch(() => null);
    if (!claim || !claim.ok) {
      if (claim && claim.reason === "storage_failed") this._storageError();
      return;
    }
    let released = false;
    const release = async () => {
      if (released) return;
      released = true;
      await this._store.releaseMigration(owner).catch(() => false);
    };
    try {
      marker = await this._store.getMeta("migratedV1").catch(() => null);
      if (marker) { await release(); return; }
      let raw = null;
      try { raw = ls.getItem(LEGACY_QUEUE_KEY); } catch { await release(); return; }
      let rawId = null, rawAnon = null, rawConsent = null;
      try { rawId = ls.getItem(IDENTITY_KEY); rawAnon = ls.getItem(ANON_KEY); rawConsent = ls.getItem(CONSENT_KEY); } catch { /* ignore */ }
      const kvMig = await this._migrateLegacyKv(ls, rawId, rawAnon, rawConsent);
      if (!kvMig.ok) {
        if (kvMig.storageFailed) this._storageError();
        await release();
        return;
      }
      if (raw == null || raw === "") {
        const done = await this._store.completeMigration(owner, { at: this._nowEff(), count: 0, sourceNamespace: source }).catch(() => ({ ok: false }));
        if (!done || !done.ok) { await kvMig.rollback(); await release(); return; }
        released = true;
        kvMig.cleanup();
        return;
      }
      let entries = null;
      try { const parsed = JSON.parse(raw); if (Array.isArray(parsed)) entries = parsed; } catch { entries = null; }
      let corrupt = false;
      if (entries === null) { entries = salvageObjects(raw); corrupt = true; }
      const seen = new Set();
      const valid = [];
      for (const e of entries) {
        if (!isValidEnvelope(e) || seen.has(e.messageId)) { corrupt = true; continue; }
        seen.add(e.messageId);
        valid.push(e);
      }
      if (corrupt) {
        this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored queue corrupt", detail: `${valid.length} valid envelopes recovered from legacy v1 queue` }), null);
      }
      const records = valid.map((e) => this._makeRecord(e, { migrated: true }));
      const imp = await this._store.importRecords(records).catch(() => ({ ok: false, insertedIds: [] }));
      if (!imp || !imp.ok) {
        this._storageError();
        await kvMig.rollback();
        await release();
        return;
      }
      const insertedIds = Array.isArray(imp.insertedIds) ? imp.insertedIds : [];
      const rollbackQueue = async () => { if (insertedIds.length > 0) await this._store.removeRecords(insertedIds).catch(() => false); };
      let verified = false;
      const listed = await this._store.listRecords().catch(() => ({ ok: false, records: [] }));
      if (listed.ok) {
        const validIds = new Set(valid.map((e) => e.messageId));
        const byId = new Map();
        let matchingCount = 0;
        let duplicateId = false;
        for (const r of listed.records) {
          if (!validIds.has(r.messageId)) continue;
          matchingCount += 1;
          if (byId.has(r.messageId)) duplicateId = true;
          else byId.set(r.messageId, r);
        }
        verified = !duplicateId && matchingCount === valid.length;
        let prevSeq = -Infinity;
        for (const e of valid) {
          const r = byId.get(e.messageId);
          if (!r || r.envelopeJson !== JSON.stringify(e) || !(r.seq > prevSeq)) { verified = false; break; }
          prevSeq = r.seq;
        }
      }
      if (!verified) {
        await rollbackQueue();
        await kvMig.rollback();
        this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Legacy migration failed verification", detail: "Legacy v1 queue left untouched" }), null);
        await release();
        return;
      }
      let rawNow = null;
      try { rawNow = ls.getItem(LEGACY_QUEUE_KEY); } catch { rawNow = raw; }
      if (rawNow !== raw) {
        await rollbackQueue();
        await kvMig.rollback();
        await release();
        return;
      }
      const done = await this._store.completeMigration(owner, { at: this._nowEff(), count: valid.length, sourceNamespace: source }).catch(() => ({ ok: false }));
      if (!done || !done.ok) {
        await rollbackQueue();
        await kvMig.rollback();
        await release();
        return;
      }
      released = true;
      try { ls.removeItem(LEGACY_QUEUE_KEY); } catch { /* marker prevents re-import */ }
      kvMig.cleanup();
    } catch {
      await release();
    }
  }

  async _sweepNow() {
    if (!this._store || this._storeBroken) return;
    const auth = await this._refreshAuthPause();
    if (auth.paused) return;
    const now = this._nowEff();
    const res = await this._store.sweep(now, {
      unattemptedTtlMs: this.unattemptedTtlMs,
      retryBudgetMs: this.retryBudgetMs,
      safetyMarginMs: this.safetyMarginMs,
    }).catch(() => ({ ok: false, removed: [] }));
    if (!res.ok) return;
    for (const rec of res.removed) {
      const budget = rec.firstAttemptAt != null;
      const code = budget ? "retry_budget_exhausted" : "queue_expired";
      const title = budget ? "Retry budget exhausted" : "Queue record expired";
      // Ambiguous-budget expiry is surfaced safely: code/count only, never the envelope.
      this._reportDropped([rec], code, title, budget);
    }
    await this._persistHwm();
  }

  _startTimers() {
    if (this._closed) return;
    const env = this.env;
    const kick = () => { if (!this._closed) this.flush().catch(() => {}); };
    if (typeof env.setInterval === "function") {
      this._intervalId = env.setInterval(() => kick(), this.flushIntervalMs);
      if (this._intervalId && typeof this._intervalId.unref === "function") this._intervalId.unref();
    }
    const onHidden = () => { if (!this._closed && this.env.document?.visibilityState === "hidden") kick(); };
    const onLifecycle = () => kick();
    try { env.document?.addEventListener?.("visibilitychange", onHidden); } catch { /* ignore */ }
    try { env.window?.addEventListener?.("pagehide", onLifecycle); } catch { /* ignore */ }
    try { env.document?.addEventListener?.("pagehide", onLifecycle); } catch { /* ignore */ }
    try { env.window?.addEventListener?.("online", onLifecycle); } catch { /* ignore */ }
    try { env.window?.addEventListener?.("pageshow", onLifecycle); } catch { /* ignore */ }
  }

  _consentDenied(purpose, channel) {
    if (this._consentFailClosed) return true;
    const c = this._consent;
    if (!c || !Array.isArray(c.grants) || c.grants.length === 0) return false;
    const isGranted = (g) => g.status === "granted";
    if (purpose) {
      return !c.grants.some((g) => g.purpose === purpose && (!channel || g.channel === channel) && isGranted(g));
    }
    if (channel) return !c.grants.some((g) => g.channel === channel && isGranted(g));
    return !c.grants.some(isGranted);
  }
  _consentRevokedFor(record) {
    if (record.type === "alias") return false; // alias is never consent-gated
    return this._consentDenied(record.purpose || null, record.channel || null);
  }
  _setConsentFailClosedLocal() {
    this._consentFailClosed = true;
    this._consent = { v: this._consent?.v || 0, grants: [{ channel: "*", purpose: "*", status: "denied" }] };
  }
  async _readFreshConsent() {
    if (!this._store || this._storeBroken) return { ok: false, reason: this._storageFailureReason || "storage_unavailable" };
    let metaV;
    try { metaV = await this._store.getMeta("consentVersion"); }
    catch (e) { return { ok: false, reason: (e && e.message) || "storage_unavailable" }; }
    const read = await this._readKv("consent");
    if (!read.ok) return { ok: false, reason: read.reason || "storage_unavailable" };
    const metaVersion = Number.isSafeInteger(metaV) ? metaV : 0;
    if (read.corrupt) return { ok: true, corrupt: true, version: metaVersion, consent: null };
    if (!read.found || read.value == null) return { ok: true, corrupt: false, version: metaVersion, consent: null };
    const norm = normalizeConsentValue(read.value);
    if (!norm) return { ok: true, corrupt: true, version: Math.max(metaVersion, Number.isSafeInteger(read.value?.v) ? read.value.v : 0), consent: null };
    return { ok: true, corrupt: false, version: Math.max(metaVersion, norm.v), consent: norm };
  }
  async _refreshConsent() {
    if (this._consentFailClosed) return { ok: true };
    const fresh = await this._readFreshConsent();
    if (!fresh.ok) {
      this._setConsentFailClosedLocal();
      this._storageError();
      return { ok: false, reason: fresh.reason || "storage_unavailable" };
    }
    if (fresh.corrupt) {
      this._setConsentFailClosedLocal();
      this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored consent corrupt", detail: "Consent fails closed for this session" }), null);
      return { ok: true };
    }
    const localV = this._consent?.v || 0;
    if (fresh.version > localV || (!this._consent && fresh.consent)) {
      this._consent = fresh.consent ? { v: fresh.version, grants: fresh.consent.grants } : null;
    } else if (fresh.version === localV && fresh.consent) {
      if (!this._consent || JSON.stringify(fresh.consent.grants) !== JSON.stringify(this._consent.grants)) {
        this._consent = { v: fresh.version, grants: fresh.consent.grants };
      }
    }
    return { ok: true };
  }
  async _commitConsent(mutator, { expectedEpoch = null, allowCorrupt = false } = {}) {
    const fresh = await this._readFreshConsent();
    if (!fresh.ok) return { ok: false, reason: "storage_failed" };
    if (fresh.corrupt && !allowCorrupt) return { ok: false, reason: "storage_corrupt" };
    const expected = fresh.version;
    const nextV = expected + 1;
    const next = mutator(fresh.consent, nextV, fresh);
    const value = next ? { v: nextV, grants: next.grants } : null;
    const res = await this._store.putConsent(value, nextV, expected, expectedEpoch).catch(() => ({ ok: false, reason: "storage_failed" }));
    if (res && res.ok) {
      this._consent = value ? { v: value.v, grants: value.grants } : null;
      return { ok: true, consent: this._consent };
    }
    if (res && res.conflict) {
      if (res.reason === "stale_epoch") return { ok: false, reason: "stale_identity" };
      // A concurrent tab changed consent after our read. Never replay a stale
      // grant over a newer revocation; surface the conflict instead.
      return { ok: false, reason: "stale_consent" };
    }
    return { ok: false, reason: (res && res.reason) || "storage_failed" };
  }
  _reportServerSyncRequiresBackend() {
    this._reportError(makeProblem({
      code: "requires_backend", status: 0, title: "Server consent sync requires backend",
      detail: "Consent persisted locally; server sync requires the authenticated application backend",
    }), null);
  }
  async _gate(options) {
    await this._ready;
    if (this._storeBroken || !this._store) {
      this._storageError();
      return { queued: false, reason: "storage_failed" };
    }
    const refreshed = await this._refreshConsent();
    if (!refreshed.ok) return { queued: false, reason: "storage_failed" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    return null;
  }
  _context(options) {
    const env = this.env;
    const ctx = { library: { name: LIBRARY_NAME, version: VERSION } };
    const loc = env.location || env.window?.location;
    const doc = env.document;
    if (loc || doc) {
      ctx.page = { path: loc?.pathname || "", referrer: doc?.referrer || "", title: doc?.title || "", url: loc?.href || "" };
    }
    const nav = env.navigator || env.window?.navigator;
    if (nav?.userAgent) ctx.userAgent = nav.userAgent;
    const locale = nav?.language || env.locale;
    if (locale) ctx.locale = locale;
    try {
      const tz = env.timezone || Intl.DateTimeFormat().resolvedOptions().timeZone;
      if (tz) ctx.timezone = tz;
    } catch { /* ignore */ }
    if (isPlainObject(options?.context)) Object.assign(ctx, options.context);
    ctx.library = { name: LIBRARY_NAME, version: VERSION };
    return ctx;
  }
  _baseEnvelope(type, options) {
    const env = {
      type,
      messageId: typeof options?.messageId === "string" && options.messageId ? options.messageId : uuid(this.env),
      timestamp: typeof options?.timestamp === "string" && options.timestamp ? options.timestamp : new Date(this._now()).toISOString(),
      context: this._context(options || {}),
    };
    if (isPlainObject(options?.integrations) && Object.keys(options.integrations).length > 0) env.integrations = options.integrations;
    return env;
  }
  _checkOptions(options) {
    if (options == null) return true;
    if (!isPlainObject(options)) return false;
    for (const k of ["context", "integrations"]) {
      if (options[k] !== undefined && !isPlainObject(options[k])) return false;
    }
    for (const k of ["purpose", "channel"]) {
      if (options[k] !== undefined && (typeof options[k] !== "string" || options[k].length === 0 || options[k].length > 64)) return false;
    }
    return true;
  }
  _prepareCall(type, options, payloads) {
    if (!this._checkOptions(options)) return { ok: false, reason: "invalid_payload" };
    const cloned = [];
    const cloneObject = (v) => {
      if (!isPlainObject(v)) return null;
      try {
        const c = JSON.parse(JSON.stringify(v));
        return isPlainObject(c) ? c : null;
      } catch { return null; }
    };
    for (const p of payloads) {
      const c = cloneObject(p ?? {});
      if (!c) return { ok: false, reason: "invalid_payload" };
      cloned.push(c);
    }
    // Snapshot caller options synchronously so later mutation cannot change
    // the stored envelope or timestamp/messageId.
    const opts = options ? { ...options } : {};
    if (options?.context !== undefined) {
      const c = cloneObject(options.context);
      if (!c && !(isPlainObject(options.context) && Object.keys(options.context).length === 0)) {
        return { ok: false, reason: "invalid_payload" };
      }
      opts.context = c || {};
    }
    if (options?.integrations !== undefined) {
      const c = cloneObject(options.integrations);
      if (!c && !(isPlainObject(options.integrations) && Object.keys(options.integrations).length === 0)) {
        return { ok: false, reason: "invalid_payload" };
      }
      opts.integrations = c || {};
    }
    return {
      ok: true,
      cloned,
      envelope: this._baseEnvelope(type, opts),
      purpose: opts.purpose ?? null,
      channel: opts.channel ?? null,
    };
  }
  _precheck(envelope, payloads) {
    for (const p of payloads) {
      if (p !== undefined && !isPlainObject(p)) return { ok: false, reason: "invalid_payload" };
    }
    let serialized;
    try { serialized = JSON.stringify(envelope); } catch { return { ok: false, reason: "invalid_payload" }; }
    if (serialized === undefined) return { ok: false, reason: "invalid_payload" };
    if (byteLen(serialized) > MAX_EVENT_BYTES) return { ok: false, reason: "payload_too_large" };
    return { ok: true };
  }
  _reject(envelope, reason) {
    this._reportError(makeProblem({
      code: reason === "payload_too_large" ? "payload_too_large" : "invalid_payload",
      status: reason === "payload_too_large" ? 413 : 422,
      title: reason === "payload_too_large" ? "Payload too large" : "Invalid payload",
      detail: reason === "payload_too_large" ? `Envelope exceeds ${MAX_EVENT_BYTES} bytes` : "Payload is not JSON-serialisable or not an object",
    }), envelope);
    return { queued: false, reason };
  }
  _makeRecord(envelope, extra = {}) {
    const envelopeJson = extra.envelopeJson !== undefined ? extra.envelopeJson : JSON.stringify(envelope);
    let parsedTs = Date.parse(envelope?.timestamp || "");
    const enqueuedAt = extra.enqueuedAt != null ? extra.enqueuedAt : (Number.isFinite(parsedTs) && extra.migrated ? parsedTs : this._nowEff());
    return {
      v: 2,
      seq: null,
      messageId: envelope.messageId,
      type: envelope.type,
      envelopeJson,
      byteLen: byteLen(envelopeJson),
      enqueuedAt,
      firstAttemptAt: null,
      attempts: 0,
      nextRetryAt: 0,
      state: "persisted",
      leaseOwner: null,
      leaseToken: null,
      leaseExpiresAt: 0,
      epoch: this._epoch,
      userId: typeof envelope.userId === "string" ? envelope.userId : null,
      purpose: extra.purpose ?? null,
      channel: extra.channel ?? null,
      migrated: !!extra.migrated,
    };
  }
  async _enqueueRecord(record, kvWrites) {
    if (this._anonPersistPending && this._store && !this._storeBroken) {
      const ok = await this._store.kvSet("anonId", this._anonymousId).catch(() => false);
      if (ok) this._anonPersistPending = false;
    }
    await this._sweepNow();
    const res = await this._store.enqueue(record, kvWrites || [], {
      maxEvents: this.maxQueueEvents,
      maxBytes: this.maxQueueBytes,
      policy: this.queueFullPolicy,
      now: this._nowEff(),
    }).catch(() => ({ ok: false, reason: "storage_failed" }));
    if (res.ok && res.evicted && res.evicted.length > 0) {
      this._reportDropped(res.evicted, "queue_evicted", "Queue capacity eviction");
    }
    if (res.ok && res.action === "insert" && typeof res.count === "number" && res.count >= this.flushAt) {
      this.flush().catch(() => {});
    }
    return res;
  }
  _ackFor(envelope, res) {
    if (!res.ok) {
      if (res.reason === "storage_failed") this._storageError();
      return { queued: false, reason: res.reason || "storage_failed", messageId: envelope.messageId };
    }
    const ack = { queued: true, messageId: envelope.messageId };
    if (this._store && this._store.kind === "memory") ack.durable = false;
    return ack;
  }
  _identityFields() {
    const fields = { anonymousId: this._anonymousId };
    if (this._identity.userId) fields.userId = this._identity.userId;
    return fields;
  }

  async identify(userId, traits = {}, options = {}) {
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    if (typeof userId !== "string" || userId.length === 0 || userId.length > 256) {
      return this._reject(null, "invalid_payload");
    }
    const prep = this._prepareCall("identify", options, [traits]);
    if (!prep.ok) return this._reject(null, prep.reason);
    const blocked = await this._gate(options);
    if (blocked) return blocked;
    const traitCopy = prep.cloned[0];
    const envelope = { ...prep.envelope, userId, anonymousId: this._anonymousId, traits: traitCopy };
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const prevIdentity = this._identity;
    this._identity = { userId, traits: traitCopy };
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    const res = await this._enqueueRecord(record, [{ name: "identity", value: this._identity }]);
    if (!res.ok) this._identity = prevIdentity;
    return this._ackFor(envelope, res);
  }
  async track(event, properties = {}, options = {}) {
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    if (typeof event !== "string" || event.length === 0) return this._reject(null, "invalid_payload");
    const prep = this._prepareCall("track", options, [properties]);
    if (!prep.ok) return this._reject(null, prep.reason);
    const blocked = await this._gate(options);
    if (blocked) return blocked;
    const envelope = { ...prep.envelope, ...this._identityFields(), event, properties: prep.cloned[0] };
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    return this._ackFor(envelope, await this._enqueueRecord(record, []));
  }
  async page(name, properties = {}, options = {}) {
    if (isPlainObject(name) && arguments.length === 1) { properties = name; name = undefined; }
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    const prep = this._prepareCall("page", options, [properties]);
    if (!prep.ok) return this._reject(null, prep.reason);
    const blocked = await this._gate(options);
    if (blocked) return blocked;
    const envelope = { ...prep.envelope, ...this._identityFields(), properties: prep.cloned[0] };
    if (typeof name === "string" && name) envelope.name = name;
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    return this._ackFor(envelope, await this._enqueueRecord(record, []));
  }
  async screen(name, properties = {}, options = {}) {
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    const prep = this._prepareCall("screen", options, [properties]);
    if (!prep.ok) return this._reject(null, prep.reason);
    const blocked = await this._gate(options);
    if (blocked) return blocked;
    const envelope = { ...prep.envelope, ...this._identityFields(), properties: prep.cloned[0] };
    if (typeof name === "string" && name) envelope.name = name;
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    return this._ackFor(envelope, await this._enqueueRecord(record, []));
  }
  async group(groupId, traits = {}, options = {}) {
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (this._consentDenied(options?.purpose, options?.channel)) return { queued: false, reason: "consent_denied" };
    if (typeof groupId !== "string" || !groupId) return this._reject(null, "invalid_payload");
    const prep = this._prepareCall("group", options, [traits]);
    if (!prep.ok) return this._reject(null, prep.reason);
    const blocked = await this._gate(options);
    if (blocked) return blocked;
    const envelope = { ...prep.envelope, ...this._identityFields(), groupId, traits: prep.cloned[0] };
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    return this._ackFor(envelope, await this._enqueueRecord(record, []));
  }
  async alias(previousId, newId, options = {}) {
    if (this._closed) return { queued: false, reason: "shutdown" };
    if (typeof previousId !== "string" || !previousId || typeof newId !== "string" || !newId) return this._reject(null, "invalid_payload");
    const prep = this._prepareCall("alias", options, []);
    if (!prep.ok) return this._reject(null, prep.reason);
    await this._ready;
    if (this._storeBroken || !this._store) {
      this._storageError();
      return { queued: false, reason: "storage_failed" };
    }
    const envelope = { ...prep.envelope, userId: newId, previousId };
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    const record = this._makeRecord(envelope, { purpose: prep.purpose, channel: prep.channel });
    return this._ackFor(envelope, await this._enqueueRecord(record, []));
  }
  async consent(input) {
    if (this._closed) return { queued: false, reason: "shutdown", serverSync: "requires_backend" };
    const grants = input?.grants;
    if (!Array.isArray(grants)) {
      this._reportError(makeProblem({ code: "invalid_payload", status: 422, title: "Invalid payload", detail: "consent input must be { grants: [...] }" }), null);
      return { queued: false, reason: "invalid_payload", serverSync: "requires_backend" };
    }
    if (grants.length === 0) return { queued: true, local: true, serverSync: "requires_backend" };
    const valid = grants.filter((g) => isPlainObject(g) && typeof g.channel === "string" && typeof g.purpose === "string" && typeof g.status === "string");
    if (valid.length === 0) {
      this._reportError(makeProblem({ code: "invalid_payload", status: 422, title: "Invalid payload", detail: "No valid consent grants" }), null);
      return { queued: false, reason: "invalid_payload", serverSync: "requires_backend" };
    }
    await this._ready;
    if (this._consentFailClosed) {
      return { queued: false, reason: "storage_failed", serverSync: "requires_backend" };
    }
    if (!this._store || this._storeBroken) {
      this._setConsentFailClosedLocal();
      this._storageError();
      return { queued: false, reason: "storage_failed", serverSync: "requires_backend" };
    }
    const normalized = valid.map((g) => ({ channel: g.channel, purpose: g.purpose, status: g.status }));
    const res = await this._commitConsent(() => ({ grants: normalized }), { expectedEpoch: this._epoch, allowCorrupt: true });
    if (!res.ok) {
      if (res.reason === "stale_identity") return { queued: false, reason: "stale_identity", serverSync: "requires_backend" };
      if (res.reason === "stale_consent") {
        await this._refreshConsent();
        return { queued: false, reason: "stale_consent", serverSync: "requires_backend" };
      }
      this._setConsentFailClosedLocal();
      this._storageError();
      return { queued: false, reason: "storage_failed", serverSync: "requires_backend" };
    }
    this._reportServerSyncRequiresBackend();
    return { queued: true, local: true, serverSync: "requires_backend" };
  }
  _unsupported() {
    return { queued: false, ok: false, reason: "requires_backend", requires_backend: true };
  }
  async registerDevice() { return this._unsupported(); }
  async unregisterDevice() { return this._unsupported(); }
  async deleteDevice() { return this._unsupported(); }
  async listInAppMessages() { return this._unsupported(); }
  async markInAppRead() { return this._unsupported(); }
  async trackEngagement() { return this._unsupported(); }
  async engagementSummary() { return this._unsupported(); }
  async reset() {
    await this._ready;
    try { await this.flush(); } catch { /* best-effort */ }
    const failReset = () => {
      this._identity = { userId: null, traits: {} };
      this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      this._setConsentFailClosedLocal();
      this._epoch += 1;
      this._setBroken(this._storageFailureReason || "storage_failed");
    };
    if (!this._store || this._storeBroken) {
      failReset();
      return;
    }
    for (let attempt = 0; attempt < 8; attempt++) {
      const fresh = await this._readFreshConsent();
      if (!fresh.ok) { failReset(); return; }
      const expected = fresh.version;
      const version = expected + 1;
      let kept;
      let nextConsent;
      let forceClosed = !!this._consentFailClosed;
      if (fresh.corrupt) {
        forceClosed = true;
        nextConsent = { v: version, grants: [{ channel: "*", purpose: "*", status: "denied" }] };
      } else {
        kept = (fresh.consent?.grants || []).filter((g) => g.status !== "granted");
        nextConsent = kept.length > 0 ? { v: version, grants: kept } : null;
      }
      let storedEpoch = this._epoch;
      try {
        const e = await this._store.getMeta("epoch");
        if (Number.isSafeInteger(e) && e >= storedEpoch) storedEpoch = e;
      } catch { failReset(); return; }
      const nextEpoch = storedEpoch + 1;
      const newAnon = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      const identity = { userId: null, traits: {} };
      const res = await this._store.resetState({
        epoch: nextEpoch, identity, anonId: newAnon, consent: nextConsent,
        consentVersion: version, expectedConsentVersion: expected,
      }).catch(() => ({ ok: false, reason: "storage_failed" }));
      if (res && res.ok) {
        this._epoch = nextEpoch;
        this._identity = identity;
        this._anonymousId = newAnon;
        this._consent = nextConsent ? { v: version, grants: nextConsent.grants } : null;
        this._consentFailClosed = forceClosed;
        this._pauseUntil = 0;
        return;
      }
      if (res && res.conflict) continue;
      failReset();
      return;
    }
    failReset();
  }
  async forgetLocal() {
    await this._ready;
    if (!this._store || this._storeBroken) {
      this._storageError();
      return { cleared: false, reason: "storage_failed" };
    }
    const fresh = await this._readFreshConsent();
    if (!fresh.ok) {
      this._storageError();
      return { cleared: false, reason: "storage_failed" };
    }
    let storedEpoch = this._epoch;
    try {
      const e = await this._store.getMeta("epoch");
      if (Number.isSafeInteger(e) && e >= storedEpoch) storedEpoch = e;
    } catch { this._storageError(); return { cleared: false, reason: "storage_failed" }; }
    const nextEpoch = storedEpoch + 1;
    const version = fresh.version + 1;
    const identity = { userId: null, traits: {} };
    const newAnon = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
    const res = await this._store.forgetAll({
      epoch: nextEpoch, identity, anonId: newAnon, consent: null, consentVersion: version,
    }).catch(() => ({ ok: false, reason: "storage_failed" }));
    if (!res || !res.ok) {
      this._setBroken("storage_failed");
      return { cleared: false, reason: "storage_failed" };
    }
    this._epoch = nextEpoch;
    this._identity = identity;
    this._anonymousId = newAnon;
    this._consent = null;
    this._consentFailClosed = false;
    this._pauseUntil = 0;
    this._pendingSalvage = null;
    const ls = this.env.localStorage;
    if (ls) {
      for (const key of [LEGACY_QUEUE_KEY, IDENTITY_KEY, ANON_KEY, CONSENT_KEY]) {
        try { ls.removeItem(key); } catch { /* ignore */ }
      }
    }
    return { cleared: true };
  }
  async shutdown(_deadlineMs) {
    this._closed = true;
    if (this._intervalId != null && typeof this.env.clearInterval === "function") {
      try { this.env.clearInterval(this._intervalId); } catch { /* ignore */ }
      this._intervalId = null;
    }
    if (this._wakeTimer != null && typeof this.env.clearTimeout === "function") {
      try { this.env.clearTimeout(this._wakeTimer); } catch { /* ignore */ }
      this._wakeTimer = null;
    }
  }

  flush() {
    const snapP = (async () => {
      await this._ready;
      if (this._storeBroken || !this._store) return -1;
      const stats = await this._store.stats().catch(() => null);
      return stats && stats.ok ? stats.maxSeq : -1;
    })();
    const prevTail = this._flushTail;
    const turn = (async () => {
      const snap = await snapP;
      if (snap >= 0 && this._activeFlush && this._activeFlush.snapshot >= snap) {
        return await this._activeFlush.result;
      }
      await prevTail;
      if (snap >= 0 && this._activeFlush && this._activeFlush.snapshot >= snap) {
        return await this._activeFlush.result;
      }
      if (snap < 0) return { snapshot: this._lastSnapshot ?? -1, result: emptyFlushResult() };
      const activeEntry = { snapshot: snap, result: null };
      this._activeFlush = activeEntry;
      const runP = (async () => {
        let result;
        try { result = await this._drain(snap); }
        catch { result = emptyFlushResult(); }
        finally {
          if (this._activeFlush === activeEntry) this._activeFlush = null;
          this._lastSnapshot = snap;
        }
        return { snapshot: snap, result };
      })();
      activeEntry.result = runP;
      return await runP;
    })();
    this._flushTail = turn.catch(() => ({ snapshot: -1, result: emptyFlushResult() }));
    return turn.then((x) => x.result, () => emptyFlushResult());
  }
  _scheduleWake(delayMs) {
    if (this._closed) return;
    if (typeof this.env.setTimeout !== "function") return;
    if (this._wakeTimer != null && typeof this.env.clearTimeout === "function") this.env.clearTimeout(this._wakeTimer);
    this._wakeTimer = this.env.setTimeout(() => { this._wakeTimer = null; this.flush().catch(() => {}); }, Math.max(0, delayMs));
    if (this._wakeTimer && typeof this._wakeTimer.unref === "function") this._wakeTimer.unref();
  }
  _parseProblem(text, status, headers) {
    let body = null;
    try { body = text ? JSON.parse(text) : null; } catch { body = null; }
    if (isPlainObject(body)) {
      return makeProblem({
        type: body.type, title: body.title, status: typeof body.status === "number" ? body.status : status,
        detail: body.detail || "", instance: body.instance,
        code: body.code || codeForStatus(status),
        request_id: body.request_id || getHeader(headers, "x-request-id") || "",
        errors: body.errors,
      });
    }
    return makeProblem({ status, code: codeForStatus(status), title: `HTTP ${status}`, detail: "", request_id: getHeader(headers, "x-request-id") || "" });
  }
  async _request(method, path, bodyObj, bearer, extraHeaders) {
    const url = `${this.apiHost}${path}`;
    const headers = { "Content-Type": "application/json", Authorization: `Bearer ${this.writeKey}`, ...(extraHeaders || {}) };
    const init = { method, headers, body: bodyObj === undefined ? undefined : JSON.stringify(bodyObj) };
    const fetchFn = this.env.fetch;
    if (typeof fetchFn !== "function") throw new Error("fetch unavailable");
    let timer = null;
    if (typeof AbortController !== "undefined") {
      const controller = new AbortController();
      init.signal = controller.signal;
      const setT = this.env.setTimeout || setTimeout;
      timer = setT(() => { try { controller.abort(); } catch { /* ignore */ } }, REQUEST_TIMEOUT_MS);
      if (timer && typeof timer.unref === "function") timer.unref();
    }
    try {
      const resp = await fetchFn(url, init);
      const text = resp && typeof resp.text === "function" ? await resp.text() : "";
      return { status: resp.status, headers: resp.headers, text };
    } finally {
      if (timer != null && typeof this.env.clearTimeout === "function") this.env.clearTimeout(timer);
      else if (timer != null) clearTimeout(timer);
    }
  }

  async _releaseWithBackoff(records, token) {
    const now = this._nowEff();
    let minDelay = Infinity;
    const nextById = new Map();
    for (const rec of records) {
      const delay = backoffMs(Math.max(0, (rec.attempts || 1) - 1), () => this._random());
      nextById.set(rec.messageId, now + delay);
      if (delay < minDelay) minDelay = delay;
    }
    for (const rec of records) {
      await this._store.release(token, [rec.messageId], nextById.get(rec.messageId)).catch(() => ({ ok: false }));
    }
    if (minDelay !== Infinity) this._scheduleWake(minDelay);
    return minDelay;
  }

  async _dropHeldBehind(identifyRecord, result, problem, counter = "rejected") {
    const res = await this._store.dropHeldAfter(identifyRecord.seq, identifyRecord.epoch, this._nowEff()).catch(() => ({ ok: false, removed: [] }));
    if (!res.ok || !res.removed) return;
    for (const rec of res.removed) {
      const env = this._parseEnvelope(rec);
      result[counter] = (result[counter] || 0) + 1;
      this._dropped += 1;
      if (env) this._safe(() => this.onQueueDrop(env));
      this._reportError(problem, env);
    }
  }

  async _drain(snapshotMaxSeq) {
    const result = emptyFlushResult();
    const refreshedStart = await this._refreshConsent();
    if (!refreshedStart.ok && this._storeBroken) return result;
    const authStart = await this._refreshAuthPause();
    if (authStart.paused) {
      const pausedStats = await this._store.stats(snapshotMaxSeq).catch(() => null);
      result.deferred = pausedStats && pausedStats.ok ? pausedStats.countWithin : 0;
      await this._persistHwm();
      return result;
    }
    await this._sweepNow();
    let guard = 0;
    while (guard++ < 10000) {
      if (this._storeBroken || !this._store) break;
      const authNow = await this._refreshAuthPause();
      if (authNow.paused) break;
      const now = this._nowEff();
      if (this._pauseUntil > now) break;
      const token = `${this._owner}:${++this._claimCounter}`;
      const claim = await this._store.claimBatch({
        owner: this._owner,
        token,
        now,
        leaseMs: this.leaseMs,
        maxSeq: snapshotMaxSeq,
        maxEvents: Math.min(MAX_BATCH_EVENTS, this._batchLimit || MAX_BATCH_EVENTS),
        maxBytes: MAX_BATCH_BYTES,
        pauseUntil: this._pauseUntil,
      }).catch(() => ({ ok: false, records: [] }));
      if (!claim.ok) break;
      if (!claim.records || claim.records.length === 0) break;
      const refreshed = await this._refreshConsent();
      if (!refreshed.ok) {
        await this._store.release(token, claim.records.map((r) => r.messageId), null).catch(() => ({ ok: false }));
        break;
      }
      const sendable = [];
      let revokedIdentify = null;
      for (const rec of claim.records) {
        if (this._consentRevokedFor(rec)) {
          await this._store.complete(token, [rec.messageId]).catch(() => ({ ok: false }));
          result.blocked += 1;
          this._reportDropped([rec], "consent_revoked", "Consent revoked");
          if (rec.type === "identify") revokedIdentify = rec;
        } else {
          sendable.push(rec);
        }
      }
      if (revokedIdentify) {
        await this._dropHeldBehind(revokedIdentify, result, makeProblem({
          code: "consent_revoked", status: 0, title: "Consent revoked",
          detail: "Held records removed after revoked identify",
        }), "blocked");
      }
      if (sendable.length === 0) continue;
      const batchEnvelopes = [];
      let parseFailed = false;
      for (const rec of sendable) {
        const env = this._parseEnvelope(rec);
        if (!env) { parseFailed = true; break; }
        batchEnvelopes.push(env);
      }
      if (parseFailed) {
        const bad = sendable[batchEnvelopes.length];
        await this._store.complete(token, [bad.messageId]).catch(() => ({ ok: false }));
        this._reportDropped([bad], "storage_corrupt", "Stored record corrupt");
        result.rejected += 1;
        continue;
      }
      const ids = sendable.map((r) => r.messageId);
      let resp;
      try {
        resp = await this._request("POST", "/v1/batch", { batch: batchEnvelopes }, false, { [RECEIPT_HEADER]: "2" });
      } catch {
        result.ambiguous += sendable.length;
        await this._releaseWithBackoff(sendable, token);
        break;
      }
      const { status } = resp;
      if (status === 202) {
        let body = null;
        try { body = JSON.parse(resp.text); } catch { body = null; }
        const verdict = validateReceipt202(body, batchEnvelopes);
        if (!verdict.ok) {
          this._reportError(makeProblem({
            code: "invalid_response", status, title: "Invalid batch receipt",
            detail: "Receipt failed validation; records retained",
          }), null);
          result.ambiguous += sendable.length;
          await this._releaseWithBackoff(sendable, token);
          break;
        }
        const done = await this._store.complete(token, ids).catch(() => ({ ok: false }));
        if (!done || !done.ok || (typeof done.count === "number" && done.count < ids.length)) {
          result.ambiguous += sendable.length;
          break;
        }
        if (this._batchLimit < MAX_BATCH_EVENTS) {
          this._batchLimit = MAX_BATCH_EVENTS;
          await this._store.setMeta("batchLimit", MAX_BATCH_EVENTS).catch(() => false);
        }
        result.errors.push(...verdict.errors);
        let identifyRejected = null;
        if (verdict.v2) {
          for (let i = 0; i < sendable.length; i++) {
            const st = verdict.statuses[i];
            const env = batchEnvelopes[i];
            const entries = verdict.errorGroups.get(i) || [];
            if (st.status === "accepted") {
              result.sent += 1;
              if (st.code === "identity_quarantined") {
                this._reportError(makeProblem({
                  code: "identity_quarantined", status, title: "Identity quarantined",
                  detail: entries[0]?.message || "Identifier conflict quarantined; event accepted",
                  errors: mapErrorDetails(entries),
                }), env);
              }
            } else if (st.status === "duplicate") {
              result.duplicates += 1;
            } else {
              result.rejected += 1;
              const problem = makeProblem({
                code: st.code || entries[0]?.code || "invalid_payload", status,
                title: st.code || "Rejected", detail: entries[0]?.message || "",
                errors: mapErrorDetails(entries),
              });
              this._reportError(problem, env);
              if (env.type === "identify") identifyRejected = sendable[i];
            }
          }
        } else {
          result.sent += body.accepted;
          result.duplicates += body.duplicates;
          result.rejected += body.rejected;
          for (const [idx, entries] of verdict.errorGroups) {
            const target = batchEnvelopes[idx] ?? null;
            const codes = new Set(entries.map((e) => e.code));
            if (codes.size === 1 && codes.has("duplicate_event")) continue;
            if (codes.size === 1 && codes.has("identity_quarantined")) {
              this._reportError(makeProblem({
                code: "identity_quarantined", status, title: "Identity quarantined",
                detail: entries[0].message || "Identifier conflict quarantined; event accepted",
                errors: mapErrorDetails(entries),
              }), target);
              continue;
            }
            const first = entries.find((e) => e.code !== "duplicate_event" && e.code !== "identity_quarantined") || entries[0];
            const problem = makeProblem({
              code: first.code || "invalid_payload", status, title: first.code || "Rejected",
              detail: first.message || "",
              errors: mapErrorDetails(entries),
            });
            this._reportError(problem, target);
            if (target && target.type === "identify") identifyRejected = sendable[idx];
          }
        }
        if (identifyRejected) {
          const problem = makeProblem({
            code: "identify_rejected", status, title: "Identify rejected",
            detail: "Dependent records removed",
          });
          await this._dropHeldBehind(identifyRejected, result, problem, "rejected");
          break;
        }
        continue;
      }
      if (status >= 200 && status < 300) {
        this._reportError(makeProblem({
          code: "invalid_response", status, title: "Ambiguous batch response",
          detail: "Batch settles only on HTTP 202 with a valid receipt; records retained",
        }), null);
        result.ambiguous += sendable.length;
        await this._releaseWithBackoff(sendable, token);
        break;
      }
      if (status === 409) {
        this._reportError(makeProblem({
          code: "invalid_response", status, title: "Ambiguous batch response",
          detail: "Whole-batch 409 is ambiguous; records retained",
        }), null);
        result.ambiguous += sendable.length;
        await this._releaseWithBackoff(sendable, token);
        break;
      }
      if (status === 401 || status === 403) {
        await this._store.release(token, ids, null, { rollbackAttempt: true }).catch(() => ({ ok: false }));
        const parsed = this._parseProblem(resp.text, status, resp.headers);
        const fp = this._credentialFingerprint();
        let prior = null;
        try { prior = await this._store.getMeta("authPause"); } catch { prior = this._authPause; }
        const alreadyPaused = isPlainObject(prior) && prior.fingerprint === fp;
        const stats = await this._store.stats().catch(() => null);
        const count = stats && stats.ok ? stats.count : ids.length;
        const pause = { fingerprint: fp, status, code: parsed.code, count, at: this._nowEff() };
        await this._store.setMeta("authPause", pause).catch(() => false);
        this._authPause = pause;
        if (!alreadyPaused) {
          this._reportError(makeProblem({
            type: parsed.type, title: parsed.title, status,
            detail: `Queue paused; ${count} record(s) preserved until credentials change`,
            instance: parsed.instance, code: parsed.code, request_id: parsed.request_id, errors: [],
          }), null);
        }
        break;
      }
      if (status === 429) {
        const secs = parseRetryAfterSeconds(getHeader(resp.headers, "retry-after"), this._nowEff());
        this._pauseUntil = this._nowEff() + secs * 1000;
        await this._store.setMeta("pauseUntil", this._pauseUntil).catch(() => false);
        await this._store.release(token, ids, null).catch(() => ({ ok: false }));
        this._scheduleWake(secs * 1000);
        break;
      }
      if (status === 413) {
        if (sendable.length <= 1) {
          const problem = this._parseProblem(resp.text, status, resp.headers);
          await this._store.complete(token, ids).catch(() => ({ ok: false }));
          result.rejected += sendable.length;
          for (const env of batchEnvelopes) this._reportError(problem, env);
          const idRec = sendable.find((r) => r.type === "identify");
          if (idRec) { await this._dropHeldBehind(idRec, result, problem, "rejected"); break; }
          continue;
        }
        const halved = Math.max(1, Math.floor(sendable.length / 2));
        this._batchLimit = halved;
        await this._store.setMeta("batchLimit", halved).catch(() => false);
        await this._store.release(token, ids, null).catch(() => ({ ok: false }));
        continue;
      }
      if (status === 408 || status >= 500) {
        result.ambiguous += sendable.length;
        await this._releaseWithBackoff(sendable, token);
        break;
      }
      if (status >= 400 && status < 500) {
        const problem = this._parseProblem(resp.text, status, resp.headers);
        await this._store.complete(token, ids).catch(() => ({ ok: false }));
        result.rejected += sendable.length;
        for (const env of batchEnvelopes) this._reportError(problem, env);
        const idRec = sendable.find((r) => r.type === "identify");
        if (idRec) { await this._dropHeldBehind(idRec, result, problem, "rejected"); break; }
        continue;
      }
      result.ambiguous += sendable.length;
      await this._releaseWithBackoff(sendable, token);
      break;
    }
    const stats = await this._store.stats(snapshotMaxSeq).catch(() => null);
    result.deferred = stats && stats.ok ? stats.countWithin : 0;
    await this._persistHwm();
    return result;
  }
}

function browserEnv() {
  const g = globalThis;
  let hasStorage = false;
  try { hasStorage = !!g.localStorage && typeof g.localStorage.getItem === "function"; } catch { hasStorage = false; }
  const hasIdb = !!g.indexedDB;
  if (typeof g.window === "undefined" || typeof g.document === "undefined" || (!hasStorage && !hasIdb)) return null;
  return {
    window: g.window, document: g.document, localStorage: g.localStorage,
    indexedDB: g.indexedDB,
    location: g.location, navigator: g.navigator, crypto: g.crypto,
    fetch: typeof g.fetch === "function" ? g.fetch.bind(g) : undefined,
    now: () => Date.now(), random: () => Math.random(),
    setTimeout: (fn, ms) => setTimeout(fn, ms), clearTimeout: (id) => clearTimeout(id),
    setInterval: (fn, ms) => setInterval(fn, ms), clearInterval: (id) => clearInterval(id),
  };
}

export function createClient(options = {}, env) {
  const resolved = env !== undefined ? env : browserEnv();
  if (!resolved) {
    try { console.warn("[openengage] SSR/no-DOM environment: SDK is inert"); } catch { /* ignore */ }
    return new InertClient("ssr");
  }
  if (!options || typeof options.writeKey !== "string" || !options.writeKey) {
    try { console.warn("[openengage] writeKey is required: SDK is inert"); } catch { /* ignore */ }
    return new InertClient("ssr");
  }
  return new Client(options, resolved);
}

let singleton = null;
export function init(options) {
  if (singleton) return singleton;
  singleton = createClient(options);
  return singleton;
}
function active() {
  return singleton || new InertClient("not_initialized");
}
export async function identify(...args) { return active().identify(...args); }
export async function track(...args) { return active().track(...args); }
export async function page(...args) { return active().page(...args); }
export async function screen(...args) { return active().screen(...args); }
export async function group(...args) { return active().group(...args); }
export async function alias(...args) { return active().alias(...args); }
export async function consent(...args) { return active().consent(...args); }
export async function registerDevice(...args) { return active().registerDevice(...args); }
export async function unregisterDevice(...args) { return active().unregisterDevice(...args); }
export async function deleteDevice(...args) { return active().deleteDevice(...args); }
export async function listInAppMessages(...args) { return active().listInAppMessages(...args); }
export async function markInAppRead(...args) { return active().markInAppRead(...args); }
export async function trackEngagement(...args) { return active().trackEngagement(...args); }
export async function engagementSummary(...args) { return active().engagementSummary(...args); }
export async function reset() { return active().reset(); }
export async function forgetLocal() { return active().forgetLocal(); }
export async function shutdown() { return active().shutdown(); }
export async function flush() { return active().flush(); }

const openengage = { init, createClient, identify, track, page, screen, group, alias, consent, registerDevice, unregisterDevice, deleteDevice, listInAppMessages, markInAppRead, trackEngagement, engagementSummary, reset, forgetLocal, shutdown, flush, VERSION };
export default openengage;

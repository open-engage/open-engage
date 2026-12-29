/**
 * @openengage/web-js — Open-Engage browser SDK (v0.1, CARD-012).
 *
 * Wire contract: docs/specs/01-api-contracts.md §4/§5.1 as amended by
 * docs/specs/05-ui-ux-and-sdks.md §2/§3.1. Plain ESM + index.d.ts, no deps.
 * Durability comes from persist-before-resolve in localStorage; sendBeacon is
 * deliberately not used (it cannot set auth headers or apply retry semantics).
 */

export const VERSION = "0.1.0";
const LIBRARY_NAME = "openengage-web-js";

const QUEUE_KEY = "openengage:queue:v1";
const IDENTITY_KEY = "openengage:identity:v1";
const ANON_KEY = "openengage:anonymous_id:v1";
const CONSENT_KEY = "openengage:consent:v1";

const ALL_TYPES = new Set(["identify", "track", "page", "screen", "group", "alias"]);
const NON_RETRYABLE = new Set([400, 401, 403, 404, 410, 413, 415, 422]);
const MAX_BATCH_EVENTS = 250;
const MAX_BATCH_BYTES = 400000;
const MAX_EVENT_BYTES = 32768;
const QUEUE_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const REQUEST_TIMEOUT_MS = 10000;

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
  const map = { 400: "invalid_payload", 401: "invalid_api_key", 403: "insufficient_scope", 404: "not_found", 408: "timeout", 409: "duplicate_event", 410: "user_erased", 413: "payload_too_large", 415: "unsupported_media_type", 422: "invalid_payload", 429: "rate_limited" };
  return map[status] || (status >= 500 ? "internal_error" : "error");
}
function backoffMs(attempt, random) {
  return Math.min(60000, 1000 * 2 ** attempt) + Math.floor(random() * 201);
}
function parseRetryAfterSeconds(value, nowMs) {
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

class InertClient {
  constructor(reason) {
    this._reason = reason;
    this.droppedCount = 0;
  }
  async identify() { return { queued: false, reason: this._reason }; }
  async track() { return { queued: false, reason: this._reason }; }
  async page() { return { queued: false, reason: this._reason }; }
  async screen() { return { queued: false, reason: this._reason }; }
  async group() { return { queued: false, reason: this._reason }; }
  async alias() { return { queued: false, reason: this._reason }; }
  async consent() { return { queued: false, reason: this._reason }; }
  async registerDevice() { return { queued: false, reason: this._reason }; }
  async unregisterDevice() { return { queued: false, reason: this._reason }; }
  async deleteDevice() { return { queued: false, reason: this._reason }; }
  async listInAppMessages() { return { queued: false, reason: this._reason }; }
  async markInAppRead() { return { queued: false, reason: this._reason }; }
  async trackEngagement() { return { queued: false, reason: this._reason }; }
  async engagementSummary() { return { queued: false, reason: this._reason }; }
  async reset() { return undefined; }
  async flush() { return { sent: 0, duplicates: 0, rejected: 0, errors: [] }; }
}

class Client {
  constructor(options, env) {
    this.env = env;
    this.writeKey = String(options.writeKey || "");
    this.apiHost = String(options.apiHost || "http://localhost:8080").replace(/\/+$/, "");
    this.flushIntervalMs = clamp(options.flushIntervalMs, 1000, 600000, 10000);
    this.flushAt = Math.floor(clamp(options.flushAt, 1, 250, 20));
    this.maxQueueEvents = Math.floor(clamp(options.maxQueueEvents, 1, Number.MAX_SAFE_INTEGER, 5000));
    this.maxQueueBytes = Math.floor(clamp(options.maxQueueBytes, 65536, Number.MAX_SAFE_INTEGER, 4194304));
    this.persist = options.persist !== false;
    this.onError = typeof options.onError === "function" ? options.onError : () => {};
    this.onQueueDrop = typeof options.onQueueDrop === "function" ? options.onQueueDrop : () => {};
    this._queue = [];
    this._identity = { userId: null, traits: {} };
    this._anonymousId = null;
    this._consent = null; // null = never set; otherwise { grants: [...] }
    this._dropped = 0;
    this._attempt = 0;
    this._pauseUntil = 0;
    this._nextRetryAt = 0;
    this._inFlight = null;
    this._wakeTimer = null;
    this._intervalId = null;
    this._load();
    this._startTimers();
  }
  get droppedCount() { return this._dropped; }
  _now() { return this.env.now ? this.env.now() : Date.now(); }
  _random() { const r = this.env.random; return typeof r === "function" ? r() : Math.random(); }
  _safe(fn) { try { fn(); } catch { /* host callbacks must never crash the SDK */ } }
  _reportError(problem, envelope) { this._safe(() => this.onError(problem, envelope)); }
  _storage() { return this.persist && this.env.localStorage ? this.env.localStorage : null; }

  _load() {
    const store = this._storage();
    if (store) {
      // anonymous id
      try {
        const anon = store.getItem(ANON_KEY);
        this._anonymousId = typeof anon === "string" && anon.length > 0 ? anon : null;
      } catch { this._anonymousId = null; }
      // identity / consent (tolerant parse; one error per corrupt record)
      this._identity = this._loadJson(store, IDENTITY_KEY, { userId: null, traits: {} }, "identity");
      if (!isPlainObject(this._identity) || (this._identity.userId !== null && typeof this._identity.userId !== "string")) {
        this._identity = { userId: null, traits: {} };
      }
      const consent = this._loadJson(store, CONSENT_KEY, null, "consent");
      if (Array.isArray(consent?.grants) && consent.grants.every((g) => isPlainObject(g) && typeof g.status === "string")) {
        this._consent = { grants: consent.grants };
      }
      // queue (valid entries kept; corrupt run reported once, never throws)
      let raw = null;
      try { raw = store.getItem(QUEUE_KEY); } catch { raw = null; }
      if (raw != null && raw !== "") {
        let entries = null;
        try {
          const parsed = JSON.parse(raw);
          if (Array.isArray(parsed)) entries = parsed;
        } catch { entries = null; }
        if (entries === null) {
          entries = salvageObjects(raw);
          this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored queue corrupt", detail: `${entries.length} valid envelopes recovered` }), null);
        }
        for (const e of entries) {
          if (isValidEnvelope(e)) this._queue.push(e);
        }
        if (this._queue.length !== entries.length && entries.length > 0) {
          this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored queue corrupt", detail: "Invalid queue entries dropped" }), null);
        }
      }
    }
    if (!this._anonymousId) {
      this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
      if (store) this._safeStore(ANON_KEY, this._anonymousId);
    }
    this._pruneExpired();
    this._enforceCaps();
    if (store) this._persistQueue();
  }
  _loadJson(store, key, fallback, label) {
    let raw = null;
    try { raw = store.getItem(key); } catch { return fallback; }
    if (raw == null || raw === "") return fallback;
    try { return JSON.parse(raw); } catch {
      this._reportError(makeProblem({ code: "storage_corrupt", status: 0, title: "Stored state corrupt", detail: `Discarded corrupt ${label} record` }), null);
      return fallback;
    }
  }
  _safeStore(key, value) {
    const store = this._storage();
    if (!store) return;
    try { store.setItem(key, value); } catch {
      this._reportError(makeProblem({ code: "storage_unavailable", status: 0, title: "Storage unavailable", detail: `Could not persist ${key}` }), null);
    }
  }
  _persistQueue() { if (this._storage()) this._safeStore(QUEUE_KEY, JSON.stringify(this._queue)); }
  _persistIdentity() { if (this._storage()) this._safeStore(IDENTITY_KEY, JSON.stringify(this._identity)); }
  _persistConsent() { if (this._storage()) this._safeStore(CONSENT_KEY, JSON.stringify(this._consent)); }
  _persistAnon() { if (this._storage()) this._safeStore(ANON_KEY, this._anonymousId); }

  _dropOldest() {
    const env = this._queue.shift();
    if (env) { this._dropped++; this._safe(() => this.onQueueDrop(env)); }
    return env;
  }
  _enforceCaps() {
    while (this._queue.length > this.maxQueueEvents) this._dropOldest();
    if (this._queue.length > 0) {
      let total = this._queue.reduce((s, e) => s + byteLen(JSON.stringify(e)), 0);
      while (this._queue.length > 0 && total > this.maxQueueBytes) {
        const removed = this._queue.shift();
        total -= byteLen(JSON.stringify(removed));
        this._dropped++; this._safe(() => this.onQueueDrop(removed));
      }
    }
  }
  _pruneExpired() {
    const cutoff = this._now() - QUEUE_TTL_MS;
    const kept = [];
    for (const e of this._queue) {
      const t = Date.parse(e.timestamp || "");
      if (Number.isFinite(t) && t < cutoff) { this._dropped++; this._safe(() => this.onQueueDrop(e)); }
      else kept.push(e);
    }
    this._queue = kept;
  }

  _startTimers() {
    const env = this.env;
    if (typeof env.setInterval === "function") {
      this._intervalId = env.setInterval(() => { this.flush().catch(() => {}); }, this.flushIntervalMs);
      if (this._intervalId && typeof this._intervalId.unref === "function") this._intervalId.unref();
    }
    const onHidden = () => { this._persistQueue(); this.flush().catch(() => {}); };
    try { env.document?.addEventListener?.("visibilitychange", onHidden); } catch { /* ignore */ }
    try { env.window?.addEventListener?.("pagehide", onHidden); } catch { /* ignore */ }
    try { env.document?.addEventListener?.("pagehide", onHidden); } catch { /* ignore */ }
  }

  _consentDenied() {
    return !!this._consent && this._consent.grants.length > 0 && !this._consent.grants.some((g) => g.status === "granted");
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
    return true;
  }
  // Returns {ok} or {result} ; performs size/serialisability guard (05 §2.5).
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
  _enqueue(envelope) {
    this._pruneExpired();
    this._queue.push(envelope);
    this._enforceCaps();
    this._persistQueue(); // persist-before-resolve
    if (this._queue.length >= this.flushAt) this.flush().catch(() => {});
    return { queued: true, messageId: envelope.messageId };
  }
  _identityFields() {
    const fields = { anonymousId: this._anonymousId };
    if (this._identity.userId) fields.userId = this._identity.userId;
    return fields;
  }

  async identify(userId, traits = {}, options = {}) {
    if (this._consentDenied()) return { queued: false, reason: "consent_denied" };
    if (typeof userId !== "string" || userId.length === 0 || userId.length > 256) {
      return this._reject(null, "invalid_payload");
    }
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const traitsObj = traits ?? {};
    const envelope = { ...this._baseEnvelope("identify", options), userId, anonymousId: this._anonymousId, traits: traitsObj };
    const check = this._precheck(envelope, [traitsObj]);
    if (!check.ok) return this._reject(envelope, check.reason);
    this._identity = { userId, traits: traitsObj };
    this._persistIdentity();
    return this._enqueue(envelope);
  }
  async track(event, properties = {}, options = {}) {
    if (this._consentDenied()) return { queued: false, reason: "consent_denied" };
    if (typeof event !== "string" || event.length === 0) return this._reject(null, "invalid_payload");
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const props = properties ?? {};
    const envelope = { ...this._baseEnvelope("track", options), ...this._identityFields(), event, properties: props };
    const check = this._precheck(envelope, [props]);
    if (!check.ok) return this._reject(envelope, check.reason);
    return this._enqueue(envelope);
  }
  async page(name, properties = {}, options = {}) {
    // page(properties) shorthand when a single object argument is passed.
    if (isPlainObject(name) && arguments.length === 1) { properties = name; name = undefined; }
    if (this._consentDenied()) return { queued: false, reason: "consent_denied" };
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const props = properties ?? {};
    const envelope = { ...this._baseEnvelope("page", options), ...this._identityFields(), properties: props };
    if (typeof name === "string" && name) envelope.name = name;
    const check = this._precheck(envelope, [props]);
    if (!check.ok) return this._reject(envelope, check.reason);
    return this._enqueue(envelope);
  }
  async screen(name, properties = {}, options = {}) {
    if (this._consentDenied()) return { queued: false, reason: "consent_denied" };
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const props = properties ?? {};
    const envelope = { ...this._baseEnvelope("screen", options), ...this._identityFields(), properties: props };
    if (typeof name === "string" && name) envelope.name = name;
    const check = this._precheck(envelope, [props]);
    if (!check.ok) return this._reject(envelope, check.reason);
    return this._enqueue(envelope);
  }
  async group(groupId, traits = {}, options = {}) {
    if (this._consentDenied()) return { queued: false, reason: "consent_denied" };
    if (typeof groupId !== "string" || !groupId) return this._reject(null, "invalid_payload");
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const traitsObj = traits ?? {};
    const envelope = { ...this._baseEnvelope("group", options), ...this._identityFields(), groupId, traits: traitsObj };
    const check = this._precheck(envelope, [traitsObj]);
    if (!check.ok) return this._reject(envelope, check.reason);
    return this._enqueue(envelope);
  }
  async alias(previousId, newId, options = {}) {
    if (typeof previousId !== "string" || !previousId || typeof newId !== "string" || !newId) return this._reject(null, "invalid_payload");
    if (!this._checkOptions(options)) return this._reject(null, "invalid_payload");
    const envelope = { ...this._baseEnvelope("alias", options), userId: newId, previousId };
    const check = this._precheck(envelope, []);
    if (!check.ok) return this._reject(envelope, check.reason);
    return this._enqueue(envelope);
  }
  async consent(input) {
    const grants = input?.grants;
    if (!Array.isArray(grants)) {
      this._reportError(makeProblem({ code: "invalid_payload", status: 422, title: "Invalid payload", detail: "consent input must be { grants: [...] }" }), null);
      return { queued: false, reason: "invalid_payload" };
    }
    if (grants.length === 0) return { queued: true };
    const valid = grants.filter((g) => isPlainObject(g) && typeof g.channel === "string" && typeof g.purpose === "string" && typeof g.status === "string");
    if (valid.length === 0) {
      this._reportError(makeProblem({ code: "invalid_payload", status: 422, title: "Invalid payload", detail: "No valid consent grants" }), null);
      return { queued: false, reason: "invalid_payload" };
    }
    this._consent = { grants: valid.map((g) => ({ channel: g.channel, purpose: g.purpose, status: g.status })) };
    this._persistConsent();
    const userId = this._identity.userId;
    if (userId) {
      for (const g of this._consent.grants) {
        try {
          const resp = await this._request("POST", `/v1/profiles/${encodeURIComponent(userId)}/consents`, { channel: g.channel, purpose: g.purpose, status: g.status, source: "api" }, true);
          if (resp.status < 200 || resp.status >= 300) {
            this._reportError(this._parseProblem(resp.text, resp.status, resp.headers), null);
          }
        } catch {
          this._reportError(makeProblem({ code: "network_error", status: 0, title: "Network error", detail: "Consent request failed" }), null);
        }
      }
    }
    return { queued: true };
  }
  async _apiCall(method, path, bodyObj) {
    const resp = await this._request(method, path, bodyObj, true);
    if (resp.status < 200 || resp.status >= 300) {
      throw this._parseProblem(resp.text, resp.status, resp.headers);
    }
    try { return resp.text ? JSON.parse(resp.text) : {}; } catch { return {}; }
  }
  async registerDevice(input) {
    const userId = input?.userId ?? this._identity.userId;
    return this._apiCall("POST", "/v1/devices", {
      user_id: userId, token: input?.token, platform: input?.platform ?? "web",
      provider: input?.provider ?? null, locale: input?.locale ?? null,
    });
  }
  async unregisterDevice(input) {
    return this._apiCall("POST", "/v1/devices/unregister", { user_id: input?.userId ?? this._identity.userId, token: input?.token });
  }
  async deleteDevice(deviceId, userId) {
    return this._apiCall("DELETE", `/v1/devices/${encodeURIComponent(deviceId)}`, userId ? { user_id: userId } : {});
  }
  async listInAppMessages(userId, limit) {
    const uid = userId ?? this._identity.userId;
    const q = new URLSearchParams({ user_id: String(uid) });
    if (limit != null) q.set("limit", String(limit));
    return this._apiCall("GET", `/v1/in-app/messages?${q.toString()}`);
  }
  async markInAppRead(messageId, userId, status) {
    return this._apiCall("POST", `/v1/in-app/messages/${encodeURIComponent(messageId)}/read`, {
      user_id: userId ?? this._identity.userId, status: status ?? "read",
    });
  }
  async trackEngagement(input) {
    return this._apiCall("POST", "/v1/engagement", {
      event_type: input?.eventType, user_id: input?.userId ?? this._identity.userId,
      message_id: input?.messageId ?? null, channel: input?.channel ?? "email",
      occurred_at: input?.occurredAt ?? null, dedupe_key: input?.dedupeKey ?? null,
      metadata: input?.metadata ?? {},
    });
  }
  async engagementSummary(days) {
    const q = days != null ? `?days=${encodeURIComponent(days)}` : "";
    return this._apiCall("GET", `/v1/engagement/summary${q}`);
  }
  async reset() {
    try { await this.flush(); } catch { /* best-effort */ }
    this._identity = { userId: null, traits: {} };
    this._anonymousId = `anon_${uuidv7(this.env).replace(/-/g, "")}`;
    this._persistIdentity();
    this._persistAnon();
    // Queue and consent intentionally untouched (05 §2.4).
  }

  flush() {
    if (this._inFlight) return this._inFlight;
    const now = this._now();
    if (this._pauseUntil > now || this._nextRetryAt > now) {
      return Promise.resolve({ sent: 0, duplicates: 0, rejected: 0, errors: [] });
    }
    this._inFlight = this._drain().finally(() => { this._inFlight = null; });
    return this._inFlight;
  }

  _scheduleWake(delayMs) {
    if (typeof this.env.setTimeout !== "function") return;
    if (this._wakeTimer != null && typeof this.env.clearTimeout === "function") this.env.clearTimeout(this._wakeTimer);
    this._wakeTimer = this.env.setTimeout(() => { this._wakeTimer = null; this.flush().catch(() => {}); }, Math.max(0, delayMs));
    if (this._wakeTimer && typeof this._wakeTimer.unref === "function") this._wakeTimer.unref();
  }
  _buildBatch() {
    const batch = [];
    let bytes = byteLen('{"batch":[]}');
    for (const env of this._queue) {
      if (batch.length >= MAX_BATCH_EVENTS) break;
      const s = byteLen(JSON.stringify(env));
      const extra = s + (batch.length > 0 ? 1 : 0);
      if (batch.length > 0 && bytes + extra > MAX_BATCH_BYTES) break;
      batch.push(env); bytes += extra;
      if (env.type === "identify") break; // identity-ack ordering: batch ends at identify
    }
    return batch;
  }
  _removeBatch(batch) {
    const ids = new Set(batch.map((e) => e.messageId));
    this._queue = this._queue.filter((e) => !ids.has(e.messageId));
  }
  _dropHeld(problem, result) {
    // Held envelopes behind a rejected identify are reported and removed (05 §2.4).
    const held = this._queue.slice();
    this._queue = [];
    for (const e of held) { result.rejected++; this._reportError(problem, e); }
    this._persistQueue();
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
  async _request(method, path, bodyObj, bearer) {
    const url = `${this.apiHost}${path}`;
    const headers = { "Content-Type": "application/json", Authorization: `Bearer ${this.writeKey}` };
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

  _scheduleBackoff() {
    const delay = backoffMs(this._attempt++, () => this._random());
    this._nextRetryAt = this._now() + delay;
    this._scheduleWake(delay);
  }

  async _drain() {
    const result = { sent: 0, duplicates: 0, rejected: 0, errors: [] };
    while (this._queue.length > 0) {
      const now = this._now();
      if (this._pauseUntil > now || this._nextRetryAt > now) break;
      const batch = this._buildBatch();
      if (batch.length === 0) break;
      let resp;
      try {
        resp = await this._request("POST", "/v1/batch", { batch }, false);
      } catch {
        this._scheduleBackoff();
        break;
      }
      const { status } = resp;
      if (status >= 200 && status < 300) {
        let body;
        try { body = JSON.parse(resp.text); } catch { body = null; }
        if (!isPlainObject(body) || body.received !== batch.length ||
            ![body.accepted, body.duplicates, body.rejected].every((n) => Number.isSafeInteger(n) && n >= 0) ||
            body.accepted + body.duplicates + body.rejected !== batch.length) {
          this._scheduleBackoff();
          break;
        }
        this._attempt = 0;
        let identifyProblem = null;
        result.sent += body.accepted;
        result.duplicates += body.duplicates;
        result.rejected += body.rejected;
        const errs = Array.isArray(body.errors) ? body.errors : [];
        result.errors.push(...errs);
        for (const entry of errs) {
          if (entry.code === "duplicate_event" || entry.code === "identity_quarantined") continue;
          const target = batch[entry.index] ?? null;
          const problem = makeProblem({ code: entry.code || "invalid_payload", status, title: entry.code || "Rejected", detail: entry.message || "", errors: [{ field: entry.field || "", code: entry.code || "", message: entry.message || "" }] });
          this._reportError(problem, target);
          if (target && target.type === "identify") identifyProblem = problem;
        }
        this._removeBatch(batch);
        this._persistQueue();
        if (identifyProblem) { this._dropHeld(identifyProblem, result); break; }
        if (this._queue.length === 0) break;
        continue;
      }
      if (status === 409) {
        const problem = this._parseProblem(resp.text, status, resp.headers);
        if (problem.code === "duplicate_event") {
          this._attempt = 0;
          result.duplicates += batch.length;
          this._removeBatch(batch);
          this._persistQueue();
          continue;
        }
        // other 409: non-retryable drop (unless Retry-After present)
        const ra = getHeader(resp.headers, "retry-after");
        if (ra != null) {
          const secs = parseRetryAfterSeconds(ra, this._now());
          this._pauseUntil = this._now() + secs * 1000;
          this._scheduleWake(secs * 1000);
          break;
        }
        result.rejected += batch.length;
        this._removeBatch(batch);
        for (const e of batch) this._reportError(problem, e);
        this._persistQueue();
        if (batch.some((e) => e.type === "identify")) { this._dropHeld(problem, result); break; }
        continue;
      }
      if (status === 429) {
        const secs = parseRetryAfterSeconds(getHeader(resp.headers, "retry-after"), this._now());
        this._pauseUntil = this._now() + secs * 1000;
        this._scheduleWake(secs * 1000);
        break;
      }
      if (status === 408 || status >= 500) {
        this._scheduleBackoff();
        break;
      }
      // Non-retryable 4xx (and any other 4xx): drop batch, report each envelope.
      const problem = this._parseProblem(resp.text, status, resp.headers);
      result.rejected += batch.length;
      const hadIdentify = batch.some((e) => e.type === "identify");
      this._removeBatch(batch);
      for (const e of batch) this._reportError(problem, e);
      this._persistQueue();
      if (hadIdentify) { this._dropHeld(problem, result); break; }
    }
    return result;
  }
}

function browserEnv() {
  const g = globalThis;
  let hasStorage = false;
  try { hasStorage = !!g.localStorage && typeof g.localStorage.getItem === "function"; } catch { hasStorage = false; }
  if (typeof g.window === "undefined" || typeof g.document === "undefined" || !hasStorage) return null;
  return {
    window: g.window, document: g.document, localStorage: g.localStorage,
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
export async function flush() { return active().flush(); }

const openengage = { init, createClient, identify, track, page, screen, group, alias, consent, registerDevice, unregisterDevice, deleteDevice, listInAppMessages, markInAppRead, trackEngagement, engagementSummary, reset, flush, VERSION };
export default openengage;

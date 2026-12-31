// Test doubles for web-js: in-memory localStorage, scripted fetch, fake clock/timers.
// No npm installs; run with `node --test test/`.

export class MemoryStorage {
  constructor() { this.m = new Map(); }
  getItem(k) { return this.m.has(k) ? this.m.get(k) : null; }
  setItem(k, v) { this.m.set(k, String(v)); }
  removeItem(k) { this.m.delete(k); }
  keys() { return [...this.m.keys()]; }
}

export function problemBody(code, status = 400, detail = "bad") {
  return {
    type: `https://docs.openengage.dev/problems/${code}`,
    title: code, status, detail,
    instance: "urn:openengage:request:req-1", code, request_id: "req-1", errors: [],
  };
}

export function batch202({ accepted = 0, duplicates = 0, rejected = 0, errors = [] } = {}) {
  return {
    status: 202,
    body: { request_id: "req-1", received: accepted + duplicates + rejected, accepted, duplicates, rejected, errors },
  };
}

// script: array of responses ({status, body, headers}) or Error (network throw),
// or function(call, index) returning either.
export function fakeFetch(script) {
  const calls = [];
  let i = 0;
  async function fetchFn(url, init) {
    const call = {
      url, method: init?.method,
      headers: init?.headers || {},
      body: init?.body ? JSON.parse(init.body) : undefined,
      rawBody: init?.body,
    };
    calls.push(call);
    const step = typeof script === "function" ? script(call, calls.length - 1) : script[Math.min(i++, script.length - 1)];
    if (step instanceof Error) throw step;
    if (!step) throw new Error("fakeFetch: no scripted response");
    return {
      status: step.status,
      headers: new Headers(step.headers || {}),
      text: async () => (typeof step.body === "string" ? step.body : JSON.stringify(step.body ?? {})),
    };
  }
  return { fetchFn, calls };
}

export function fakeEnv({ storage = new MemoryStorage(), fetchFn, nowRef = { t: 1767225600000 }, indexedDB, extraEnv } = {}) {
  const timers = { timeouts: [], intervals: [], docListeners: {}, winListeners: {} };
  const env = {
    localStorage: storage,
    fetch: fetchFn,
    ...(indexedDB !== undefined ? { indexedDB } : {}),
    ...(extraEnv || {}),
    crypto: globalThis.crypto,
    now: () => nowRef.t,
    random: () => 0, // deterministic jitter = 0 in backoff assertions
    setTimeout: (fn, ms) => { const h = { fn, ms }; timers.timeouts.push(h); return h; },
    clearTimeout: (h) => { const i = timers.timeouts.indexOf(h); if (i >= 0) timers.timeouts.splice(i, 1); },
    setInterval: (fn, ms) => { const h = { fn, ms, unref() {} }; timers.intervals.push(h); return h; },
    clearInterval: () => {},
    location: { pathname: "/products/1", href: "http://localhost:8080/products/1" },
    document: {
      title: "Product", referrer: "http://localhost:8080/", visibilityState: "visible",
      addEventListener: (name, fn) => { (timers.docListeners[name] ||= []).push(fn); },
    },
    window: { addEventListener: (name, fn) => { (timers.winListeners[name] ||= []).push(fn); } },
    navigator: { userAgent: "test-agent", language: "en-US" },
  };
  return { env, timers, storage, nowRef };
}

export function makeOptions(extra = {}) {
  return { writeKey: "oe_test_secret", apiHost: "http://localhost:8080", flushAt: 250, flushIntervalMs: 10000, ...extra };
}

export function batch202v2({ ids, statuses, errors, requestId = "req-v2" } = {}) {
  const results = ids.map((id, index) => ({
    index,
    messageId: id,
    status: statuses?.[index]?.status || "accepted",
    code: statuses?.[index]?.code ?? null,
  }));
  const accepted = results.filter((r) => r.status === "accepted").length;
  const duplicates = results.filter((r) => r.status === "duplicate").length;
  const rejected = results.filter((r) => r.status === "rejected").length;
  return {
    status: 202,
    body: {
      request_id: requestId,
      received: ids.length,
      accepted,
      duplicates,
      rejected,
      receipt_version: 2,
      results,
      errors: errors || [],
    },
  };
}

export const tick = () => new Promise((r) => setImmediate(r));

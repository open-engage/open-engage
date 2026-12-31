// Real-browser IndexedDB evidence for web-js. Starts a local HTTP server,
// loads the SDK in headless Chrome, and checks persistence, multi-tab leases,
// explicit v1 migration and receipt v2 handling against the real IndexedDB.
// No npm dependencies, no external network.
//
//   node sdks/web-js/scripts/browser-idb.mjs

import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const sdkSource = resolve(here, "../src/index.js");
const CHROME = process.env.CHROME_PATH
  || "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";

const page = String.raw`<!doctype html>
<html><body><pre id="out">PENDING</pre>
<script type="module">
import { createClient } from "/src/index.js";
const out = document.getElementById("out");
const log = [];
const assert = (cond, msg) => { if (!cond) throw new Error("assert: " + msg); };
const T0 = 1767225600000;

class MemoryStorage {
  constructor() { this.m = new Map(); }
  getItem(k) { return this.m.has(k) ? this.m.get(k) : null; }
  setItem(k, v) { this.m.set(k, String(v)); }
  removeItem(k) { this.m.delete(k); }
}

function makeEnv(opts) {
  const nowRef = opts.nowRef;
  return {
    localStorage: opts.storage || new MemoryStorage(),
    fetch: opts.fetchFn,
    indexedDB: globalThis.indexedDB,
    crypto: globalThis.crypto,
    now: () => nowRef.t,
    random: () => 0,
    setTimeout: (fn, ms) => ({ fn, ms, unref() {} }),
    clearTimeout: () => {},
    setInterval: (fn, ms) => ({ fn, ms, unref() {} }),
    clearInterval: () => {},
    location: { pathname: "/p", href: "http://localhost/p" },
    document: { title: "T", referrer: "", visibilityState: "visible", addEventListener: () => {} },
    window: { addEventListener: () => {} },
    navigator: { userAgent: "chrome-idb-evidence", language: "en-US" },
  };
}

function v2Receipt(ids) {
  const body = {
    request_id: "req-chrome",
    received: ids.length,
    accepted: ids.length,
    duplicates: 0,
    rejected: 0,
    receipt_version: 2,
    results: ids.map((messageId, index) => ({ index, messageId, status: "accepted", code: null })),
    errors: [],
  };
  return {
    status: 202,
    headers: new Headers(),
    text: async () => JSON.stringify(body),
  };
}

function deferredFetch() {
  const calls = [];
  const pending = [];
  async function fetchFn(url, init) {
    const body = JSON.parse(init.body);
    calls.push({ url, headers: init.headers || {}, body });
    return await new Promise((resolve) => { pending.push(resolve); });
  }
  function respond(i, ids) {
    const step = v2Receipt(ids);
    pending[i](step);
  }
  return { fetchFn, calls, pending, respond };
}

const tick = () => new Promise((r) => setTimeout(r, 0));
async function waitFor(fn, tries = 500) {
  for (let i = 0; i < tries; i++) {
    if (fn()) return;
    await tick();
  }
  throw new Error("waitFor timed out");
}

async function scenarioPersistence() {
  const nowRef = { t: T0 };
  const storage = new MemoryStorage();
  const apiHost = "http://persist.test";
  const opts = { writeKey: "oe_chrome_key", apiHost, flushAt: 250, flushIntervalMs: 600000 };
  const offlineEnv = makeEnv({
    nowRef, storage,
    fetchFn: async () => { throw new Error("offline"); },
  });
  const a = createClient(opts, offlineEnv);
  const ack = await a.track("ev", { n: 1 }, { messageId: "chrome-persist-1" });
  assert(ack.queued === true, "durable enqueue ack");
  assert(a.storageState.backend === "indexeddb", "real IndexedDB backend: " + a.storageState.backend);
  assert(a.storageState.available === true, "IndexedDB available");
  const r1 = await a.flush();
  assert(r1.ambiguous === 1, "offline flush ambiguous");

  const calls = [];
  const nowRef2 = { t: T0 + 1000 };
  const onlineEnv = makeEnv({
    nowRef: nowRef2, storage,
    fetchFn: async (url, init) => {
      const body = JSON.parse(init.body);
      calls.push({ url, headers: init.headers || {}, body });
      return v2Receipt(body.batch.map((e) => e.messageId));
    },
  });
  const b = createClient(opts, onlineEnv);
  const r2 = await b.flush();
  assert(r2.sent === 1, "reopened client sent persisted row");
  assert(calls.length === 1, "one batch after reopen");
  assert(calls[0].headers["X-OpenEngage-Receipt-Version"] === "2", "receipt v2 header");
  assert(calls[0].body.batch[0].messageId === "chrome-persist-1", "same messageId after reload");
  const r3 = await b.flush();
  assert(r3.sent === 0, "no replay after settle");
  log.push("persistence+reload+v2");
}

async function scenarioLease() {
  const nowRef = { t: T0 };
  const storage = new MemoryStorage();
  const apiHost = "http://lease.test";
  const opts = { writeKey: "oe_chrome_key", apiHost, leaseMs: 1000, flushAt: 250, flushIntervalMs: 600000 };
  const netA = deferredFetch();
  const netB = deferredFetch();
  const a = createClient(opts, makeEnv({ nowRef, storage, fetchFn: netA.fetchFn }));
  const b = createClient(opts, makeEnv({ nowRef, storage, fetchFn: netB.fetchFn }));
  await b.flush();
  assert((await a.track("ev", {}, { messageId: "chrome-lease-1" })).queued === true, "lease row queued");

  const flushA = a.flush();
  await waitFor(() => netA.pending.length === 1);
  const blocked = await b.flush();
  assert(blocked.deferred === 1, "active lease defers other tab");
  assert(netB.calls.length === 0, "other tab must not send active lease");

  nowRef.t += 1500;
  const flushB = b.flush();
  await waitFor(() => netB.pending.length === 1);
  assert(netB.calls[0].body.batch[0].messageId === "chrome-lease-1", "expired lease reclaimed");

  netA.respond(0, ["chrome-lease-1"]);
  const resA = await flushA;
  assert(resA.sent === 0 && resA.ambiguous === 1, "stale lease completion is ambiguous");
  netB.respond(0, ["chrome-lease-1"]);
  const resB = await flushB;
  assert(resB.sent === 1, "new owner completes");

  const callsC = [];
  const c = createClient(opts, makeEnv({
    nowRef: { t: nowRef.t + 1000 }, storage,
    fetchFn: async (url, init) => { callsC.push(init); return v2Receipt([]); },
  }));
  const resC = await c.flush();
  assert(resC.sent === 0 && callsC.length === 0, "row removed exactly once");
  log.push("multitab-lease+stale-ack");
}

async function scenarioMigration() {
  const nowRef = { t: T0 };
  const storage = new MemoryStorage();
  const legacy = {
    type: "track",
    messageId: "chrome-legacy-1",
    timestamp: new Date(T0).toISOString(),
    anonymousId: "anon_legacy",
    event: "legacy_event",
    properties: { id: "chrome-legacy-1" },
    context: { library: { name: "openengage-web-js", version: "0.1.0" } },
  };
  storage.setItem("openengage:queue:v1", JSON.stringify([legacy]));
  storage.setItem("openengage:anonymous_id:v1", "anon_legacy");
  storage.setItem("openengage:identity:v1", JSON.stringify({ userId: "legacy_user", traits: {} }));
  storage.setItem("openengage:consent:v1", JSON.stringify({
    v: 1, grants: [{ channel: "email", purpose: "marketing", status: "granted" }],
  }));
  const calls = [];
  const opts = {
    writeKey: "oe_chrome_key", apiHost: "http://migrate.test",
    sourceNamespace: "app", migrateLegacy: "app",
    flushAt: 250, flushIntervalMs: 600000,
  };
  const c = createClient(opts, makeEnv({
    nowRef, storage,
    fetchFn: async (url, init) => {
      const body = JSON.parse(init.body);
      calls.push({ url, headers: init.headers || {}, body });
      return v2Receipt(body.batch.map((e) => e.messageId));
    },
  }));
  const r = await c.flush();
  assert(r.sent === 1, "migrated legacy row sent");
  assert(calls.length === 1, "one migrated batch");
  assert(calls[0].body.batch[0].messageId === "chrome-legacy-1", "legacy id preserved");
  assert(calls[0].body.batch[0].anonymousId === "anon_legacy", "legacy anon preserved");
  assert(storage.getItem("openengage:queue:v1") === null, "legacy v1 queue removed after verified import");
  log.push("explicit-v1-migration");
}

async function scenarioAuthPause() {
  const nowRef = { t: T0 };
  const storage = new MemoryStorage();
  const apiHost = "http://authpause.test";
  let allow = false;
  const calls = [];
  const errs = [];
  const fetchFn = async (url, init) => {
    const body = JSON.parse(init.body);
    calls.push(body.batch.map((e) => e.messageId));
    if (!allow) {
      const problem = {
        type: "https://docs.openengage.dev/problems/insufficient_scope",
        title: "insufficient_scope", status: 403, detail: "missing ingest:write",
        instance: "urn:openengage:request:req-auth", code: "insufficient_scope",
        request_id: "req-auth", errors: [],
      };
      return { status: 403, headers: new Headers(), text: async () => JSON.stringify(problem) };
    }
    return v2Receipt(body.batch.map((e) => e.messageId));
  };
  const opts = {
    writeKey: "oe_chrome_key_a", apiHost, flushAt: 250, flushIntervalMs: 600000,
    onError: (problem, env) => errs.push([problem, env]),
  };
  const a = createClient(opts, makeEnv({ nowRef, storage, fetchFn }));
  await a.track("ev", { secret: "no-pii" }, { messageId: "chrome-auth-1" });
  const r1 = await a.flush();
  assert(r1.rejected === 0 && r1.deferred === 1, "auth pause keeps row deferred");
  assert(errs.length === 1 && errs[0][1] === null && errs[0][0].code === "insufficient_scope", "safe problem once");
  assert(!JSON.stringify(errs[0][0]).includes("chrome-auth-1"), "no envelope in problem");
  const before = calls.length;
  const r2 = await a.flush();
  assert(calls.length === before && r2.rejected === 0 && r2.deferred === 1, "no hot-loop while paused");
  const b = createClient(opts, makeEnv({ nowRef, storage, fetchFn }));
  const r3 = await b.flush();
  assert(calls.length === before && r3.deferred === 1, "reload same key stays paused");
  allow = true;
  const c = createClient({ ...opts, writeKey: "oe_chrome_key_b" }, makeEnv({ nowRef, storage, fetchFn }));
  const r4 = await c.flush();
  assert(r4.sent === 1 && calls[calls.length - 1][0] === "chrome-auth-1", "rotated key resumes same messageId");
  log.push("auth-pause-reload-rotate");
}

async function run() {
  await scenarioPersistence();
  await scenarioLease();
  await scenarioMigration();
  await scenarioAuthPause();
  out.textContent = "RESULT: PASS " + log.join(",");
  document.title = "PASS";
}

run().catch((e) => {
  out.textContent = "RESULT: FAIL " + (e && e.stack ? e.stack : String(e));
  document.title = "FAIL";
});
</script></body></html>`;

const server = createServer(async (req, res) => {
  try {
    if (req.url === "/" || req.url === "/index.html") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      res.end(page);
      return;
    }
    if (req.url === "/src/index.js") {
      res.writeHead(200, { "content-type": "text/javascript; charset=utf-8" });
      res.end(await readFile(sdkSource, "utf8"));
      return;
    }
    res.writeHead(404);
    res.end("not found");
  } catch (e) {
    res.writeHead(500);
    res.end(String(e));
  }
});

await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
const { port } = server.address();
const profile = await mkdtemp(join(tmpdir(), "oe-web-js-chrome-"));
let child;
let ws;
try {
  const args = [
    "--headless=new",
    "--disable-gpu",
    "--no-first-run",
    "--no-default-browser-check",
    "--user-data-dir=" + profile,
    "--remote-debugging-port=0",
    "http://127.0.0.1:" + port + "/",
  ];
  child = spawn(CHROME, args, { stdio: ["ignore", "pipe", "pipe"] });
  const wsUrl = await new Promise((resolve, reject) => {
    let stderr = "";
    const timer = setTimeout(() => reject(new Error("chrome did not expose DevTools: " + stderr.slice(-1000))), 20000);
    child.stderr.on("data", (d) => {
      stderr += d;
      const m = stderr.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) { clearTimeout(timer); resolve(m[1]); }
    });
    child.on("error", (e) => { clearTimeout(timer); reject(e); });
    child.on("close", (c) => { clearTimeout(timer); reject(new Error("chrome exited early: " + c)); });
  });
  const debugPort = new URL(wsUrl).port;
  let target = null;
  for (let i = 0; i < 100 && !target; i++) {
    try {
      const list = await (await fetch("http://127.0.0.1:" + debugPort + "/json/list")).json();
      target = list.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
      if (!target) await new Promise((r) => setTimeout(r, 100));
    } catch {
      await new Promise((r) => setTimeout(r, 100));
    }
  }
  if (!target) throw new Error("no page target in Chrome");

  ws = new WebSocket(target.webSocketDebuggerUrl);
  const pending = new Map();
  let nextId = 1;
  const exceptions = [];
  ws.onmessage = (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) reject(new Error(JSON.stringify(msg.error)));
      else resolve(msg.result);
    } else if (msg.method === "Runtime.exceptionThrown") {
      exceptions.push(msg.params?.exceptionDetails?.exception?.description || msg.params?.exceptionDetails?.text);
    }
  };
  await new Promise((resolve, reject) => {
    ws.onopen = resolve;
    ws.onerror = () => reject(new Error("DevTools socket failed"));
  });
  function send(method, params = {}) {
    const id = nextId++;
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      ws.send(JSON.stringify({ id, method, params }));
    });
  }
  await send("Runtime.enable");
  let text = null;
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    try {
      const res = await send("Runtime.evaluate", {
        expression: "(() => { const el = document.getElementById('out'); return el ? el.textContent : null; })()",
        returnByValue: true,
      });
      text = res?.result?.value ?? null;
      if (typeof text === "string" && text.startsWith("RESULT:")) break;
    } catch { /* page may still be navigating */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  if (!text || !text.startsWith("RESULT: PASS")) {
    console.error("browser-idb: failed", { result: text, exceptions });
    process.exitCode = 1;
  } else {
    console.log("browser-idb: " + text);
  }
} catch (e) {
  console.error("browser-idb: error", e && e.stack ? e.stack : e);
  process.exitCode = 1;
} finally {
  try { ws?.close(); } catch { /* ignore */ }
  if (child && !child.killed) {
    try { child.kill("SIGKILL"); } catch { /* ignore */ }
  }
  await new Promise((resolve) => server.close(resolve));
  await rm(profile, { recursive: true, force: true }).catch(() => {});
}

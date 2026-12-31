// Opt-in genuine web-SDK smoke for V01 (not part of the standard cargo run).
//
// Produces identify/track envelopes with the REAL sdks/web-js client against
// a fake env (in-memory storage + capturing fetch), then asserts the wire
// shape the Rust baseline replicates. No server, no network in default mode.
//
//   node apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs
//
// Optional live mode (explicit opt-in, test server only — never production):
//   OE_SDK_SMOKE_LIVE=1 OE_SMOKE_BASE_URL=http://127.0.0.1:<port> \
//   OE_SMOKE_WRITE_KEY=<ingest:write key of a disposable TestDb> \
//     node apps/openengage/tests/sdk_pipeline/web_sdk_smoke.mjs
// Live mode flushes the same fixed-ID envelopes to that disposable server.

import assert from "node:assert/strict";
import { createClient } from "../../../../sdks/web-js/src/index.js";

class MemoryStorage {
  constructor() { this.m = new Map(); }
  getItem(k) { return this.m.has(k) ? this.m.get(k) : null; }
  setItem(k, v) { this.m.set(k, String(v)); }
  removeItem(k) { this.m.delete(k); }
}

function batch202v2(body) {
  const ids = (body?.batch ?? []).map((e) => e.messageId);
  return {
    status: 202,
    headers: new Headers({}),
    text: async () => JSON.stringify({
      request_id: "req-smoke",
      received: ids.length,
      accepted: ids.length,
      duplicates: 0,
      rejected: 0,
      receipt_version: 2,
      results: ids.map((messageId, index) => ({
        index, messageId, status: "accepted", code: null,
      })),
      errors: [],
    }),
  };
}

const LIVE = process.env.OE_SDK_SMOKE_LIVE === "1";
const FIXED_NOW_MS = 1767225600000; // 2026-01-01T00:00:00Z (capture mode only)
let nowMs = LIVE ? Date.now() : FIXED_NOW_MS;
const baseMs = nowMs;
const iso = (offsetSec) => new Date(baseMs + offsetSec * 1000).toISOString();

let dropNextBatchAck = false;
const liveReceipts = [];
function assertLiveReceipt(text, body) {
  const receipt = JSON.parse(text);
  assert.equal(receipt.receipt_version, 2, "negotiated response must be receipt v2");
  const ids = body.batch.map((e) => e.messageId);
  assert.equal(receipt.received, ids.length);
  const results = receipt.results;
  assert.ok(Array.isArray(results), "v2 receipt must carry results");
  assert.equal(results.length, ids.length);
  const sorted = [...results].sort((a, b) => a.index - b.index);
  sorted.forEach((r, i) => {
    assert.deepEqual(Object.keys(r).sort(), ["code", "index", "messageId", "status"]);
    assert.equal(r.index, i);
    assert.equal(r.messageId, ids[i]);
    assert.ok(["accepted", "duplicate", "rejected"].includes(r.status));
  });
  assert.equal(text.includes("buyer_v01_001"), false, "receipt must not echo external user id");
  assert.equal(text.includes("@"), false, "receipt must not echo email");
  assert.equal(text.includes("anon_"), false, "receipt must not echo anonymous id");
  liveReceipts.push(receipt);
  return receipt;
}

const calls = [];
async function capturingFetch(url, init) {
  const body = init?.body ? JSON.parse(init.body) : undefined;
  calls.push({ url, method: init?.method, headers: init?.headers || {}, body });
  if (!LIVE) return batch202v2(body);
  const resp = await fetch(url, init);
  if (String(url).endsWith("/v1/batch")) {
    const text = await resp.clone().text();
    assert.equal(resp.status, 202, `live batch status ${resp.status}: ${text}`);
    assertLiveReceipt(text, body);
    if (dropNextBatchAck) {
      dropNextBatchAck = false;
      throw new Error("simulated dropped ACK after server commit");
    }
  }
  return resp;
}

const storage = new MemoryStorage();
const env = {
  localStorage: storage,
  fetch: capturingFetch,
  crypto: globalThis.crypto,
  now: () => nowMs,
  random: () => 0,
  setTimeout: (fn, ms) => ({ fn, ms, unref() {} }),
  clearTimeout: () => {},
  setInterval: (fn, ms) => ({ fn, ms, unref() {} }),
  clearInterval: () => {},
  location: { pathname: "/products/1", href: "http://localhost:8080/products/1" },
  document: {
    title: "Product", referrer: "http://localhost:8080/", visibilityState: "visible",
    addEventListener: () => {},
  },
  window: { addEventListener: () => {} },
  navigator: { userAgent: "v01-smoke", language: "en-US" },
};

const clientOptions = {
  writeKey: process.env.OE_SMOKE_WRITE_KEY || "oe_smoke_only",
  apiHost: process.env.OE_SMOKE_BASE_URL || "http://localhost:8080",
  flushAt: 250, flushIntervalMs: 600000, persist: true,
};
const client = createClient(clientOptions, env);

const ID_IDENTIFY = "019b0000-0000-7000-8000-000000000001";
const ID_ORDER_1 = "019b0000-0000-7000-8000-000000000002";
const ID_ORDER_2 = "019b0000-0000-7000-8000-000000000003";
const ID_PROBE = "019b0000-0000-7000-8000-000000000004";

if (LIVE) {
  const ID_ANON_TRACK = "019b0000-0000-7000-8000-000000000011";
  const ID_IDENTIFY_LIVE = "019b0000-0000-7000-8000-000000000012";
  const ID_CHECKOUT = "019b0000-0000-7000-8000-000000000013";

  // Anonymous visit, then identify: the batch boundary stops at identify so
  // the first POST carries the anonymous-only track followed by identify.
  await client.track("checkout_started", { step: "cart" },
    { messageId: ID_ANON_TRACK, timestamp: iso(-5) });
  await client.identify("buyer_v01_001", { plan: "pro" },
    { messageId: ID_IDENTIFY_LIVE, timestamp: iso(-4) });
  const first = await client.flush();
  const batchCalls = () => calls.filter((c) => String(c.url).endsWith("/v1/batch"));
  assert.equal(first.sent, 2, `first flush: ${JSON.stringify(first)}`);
  assert.equal(batchCalls().length, 1);
  const firstBatch = batchCalls()[0].body.batch;
  assert.deepEqual(firstBatch.map((e) => e.messageId), [ID_ANON_TRACK, ID_IDENTIFY_LIVE]);
  assert.equal("userId" in firstBatch[0], false, "anonymous track must not carry userId");
  const anon = firstBatch[0].anonymousId;
  assert.match(anon, /^anon_[0-9a-f]{32}$/);
  assert.equal(firstBatch[1].userId, "buyer_v01_001");
  assert.equal(firstBatch[1].anonymousId, anon, "identify keeps the anonymous id");
  assert.equal(firstBatch[0].event, "checkout_started");

  // Identified checkout: real server commits and the response is a valid v2
  // receipt, but the client loses it (network error after commit).
  await client.track("checkout_started", { step: "payment" },
    { messageId: ID_CHECKOUT, timestamp: iso(-3) });
  dropNextBatchAck = true;
  const dropped = await client.flush();
  assert.equal(dropped.sent, 0, `dropped ACK flush: ${JSON.stringify(dropped)}`);
  assert.equal(dropped.ambiguous, 1, `dropped ACK must stay ambiguous: ${JSON.stringify(dropped)}`);
  assert.equal(batchCalls().length, 2);
  const droppedBatch = batchCalls()[1].body.batch;
  assert.deepEqual(droppedBatch.map((e) => e.messageId), [ID_CHECKOUT]);
  assert.equal(droppedBatch[0].userId, "buyer_v01_001");
  assert.equal(droppedBatch[0].anonymousId, anon);
  assert.equal(liveReceipts[1].results[0].status, "accepted");

  // After retry backoff the SDK replays the same envelope (same messageId).
  nowMs += 5000;
  const replay = await client.flush();
  assert.equal(replay.duplicates, 1, `replay flush: ${JSON.stringify(replay)}`);
  assert.equal(replay.sent, 0, `replay must not resend as new: ${JSON.stringify(replay)}`);
  assert.equal(batchCalls().length, 3);
  assert.deepEqual(batchCalls()[2].body, batchCalls()[1].body, "replay must be byte-identical");
  assert.equal(liveReceipts[2].results[0].messageId, ID_CHECKOUT);
  assert.equal(liveReceipts[2].results[0].status, "duplicate");

  console.log(
    `web_sdk_smoke: ok mode=live sent=${first.sent} dropped_ack_ambiguous=${dropped.ambiguous} ` +
    `replayed_duplicates=${replay.duplicates} v2_receipts=${liveReceipts.length} anon_first=true`,
  );
} else {
await client.identify("buyer_v01_001", { plan: "pro" }, { messageId: ID_IDENTIFY, timestamp: iso(0) });
await client.track("order_completed",
  { order_id: "ord_v01_001", total: 4999, currency: "USD" },
  { messageId: ID_ORDER_1, timestamp: iso(5) });
await client.track("order_completed",
  { order_id: "ord_v01_002", total: 1299, currency: "USD" },
  { messageId: ID_ORDER_2, timestamp: iso(10) });
const result = await client.flush();

const batchCalls = calls.filter((c) => String(c.url).endsWith("/v1/batch"));
assert.equal(batchCalls.length >= 1, true, "SDK must POST /v1/batch");
assert.ok(batchCalls.every((c) => c.headers["X-OpenEngage-Receipt-Version"] === "2"),
  "every batch POST advertises receipt v2");
const sent = batchCalls.flatMap((c) => c.body.batch);
assert.deepEqual(sent.map((e) => e.messageId), [ID_IDENTIFY, ID_ORDER_1, ID_ORDER_2]);
assert.deepEqual(sent.map((e) => e.type), ["identify", "track", "track"]);
const anon = sent[0].anonymousId;
assert.match(anon, /^anon_[0-9a-f]{32}$/);
assert.equal(sent[0].userId, "buyer_v01_001");
assert.deepEqual(sent[0].traits, { plan: "pro" });
for (const e of sent) {
  assert.equal(e.context.library.name, "openengage-web-js");
  assert.equal(typeof e.context.library.version, "string");
  assert.match(e.timestamp, /^\d{4}-\d{2}-\d{2}T/);
  assert.equal(e.anonymousId, anon);
}
assert.deepEqual(sent[1].properties, { order_id: "ord_v01_001", total: 4999, currency: "USD" });
assert.equal(sent[1].event, "order_completed");
assert.equal(sent[1].userId, "buyer_v01_001");
assert.equal(result.sent, 3);

// Re-open against the same persisted storage. A flush must not replay settled
// envelopes; a new event must carry the SAME anonymous identity via the wire.
const reopenCalls = [];
async function reopenFetch(url, init) {
  const body = init?.body ? JSON.parse(init.body) : undefined;
  reopenCalls.push({ url, method: init?.method, headers: init?.headers || {}, body });
  return batch202v2(body);
}
const reopened = createClient(clientOptions, { ...env, fetch: reopenFetch });
const noReplay = await reopened.flush();
assert.equal(noReplay.sent, 0, "reopened client must not replay settled envelopes");
assert.equal(reopenCalls.length, 0, "no outgoing batch when queue is already settled");

const probeAck = await reopened.track("sdk_identity_probe", {}, { messageId: ID_PROBE, timestamp: iso(15) });
assert.equal(probeAck.queued, true);
const probeFlush = await reopened.flush();
assert.equal(probeFlush.sent, 1);
assert.equal(reopenCalls.length, 1);
assert.equal(reopenCalls[0].headers["X-OpenEngage-Receipt-Version"], "2");
const probeSent = reopenCalls[0].body.batch;
assert.deepEqual(probeSent.map((e) => e.messageId), [ID_PROBE]);
assert.equal(probeSent[0].anonymousId, anon, "anonymous identity persists across reopen");
assert.equal(probeSent[0].userId, "buyer_v01_001", "identity persists across reopen");

console.log(`web_sdk_smoke: ok mode=capture sent=${result.sent} reopened_no_replay=true anon_stable=true`);
}

import { test } from "node:test";
import assert from "node:assert/strict";
import { createClient } from "../src/index.js";
import { fakeEnv, fakeFetch, batch202, problemBody, makeOptions, MemoryStorage, tick } from "./helpers.mjs";

const storedQueue = (storage) => JSON.parse(storage.getItem("openengage:queue:v2") || "[]").map((r) => JSON.parse(r.envelopeJson));

test("envelope parity: all six types, library, anon id, auth, caller messageId", async () => {
  const { fetchFn, calls } = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  const a1 = await c.identify("u_1", { plan: "pro" }, { messageId: "m-identify" });
  assert.deepEqual(a1, { queued: true, messageId: "m-identify" });
  await c.track("cart_item_added", { sku: "S1" }, { messageId: "m-track" });
  await c.page("Product", { path: "/p" }, { messageId: "m-page" });
  await c.screen("Home", {}, { messageId: "m-screen" });
  await c.group("g_1", { name: "Initech" }, { messageId: "m-group" });
  await c.alias("anon_old", "u_1", { messageId: "m-alias" });

  const anon = storage.getItem("openengage:anonymous_id:v2");
  assert.match(anon, /^anon_[0-9a-f]{32}$/);
  const res = await c.flush();
  assert.equal(res.sent, 6);
  assert.equal(calls[0].url, "http://localhost:8080/v1/batch");
  assert.equal(calls[0].headers.Authorization, "Bearer oe_test_secret");
  const all = calls.flatMap((x) => x.body.batch);
  assert.deepEqual(all.map((e) => e.type), ["identify", "track", "page", "screen", "group", "alias"]);
  assert.equal(all[0].userId, "u_1");
  assert.equal(all[0].anonymousId, anon);
  assert.deepEqual(all[0].traits, { plan: "pro" });
  for (const e of all) {
    assert.equal(e.context.library.name, "openengage-web-js");
    assert.equal(e.context.library.version, "0.2.0");
    assert.match(e.timestamp, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/);
    assert.match(e.messageId, /^m-/);
  }
  assert.deepEqual(storedQueue(storage), []);
});

test("six envelopes send FIFO across identify boundary with correct fields", async () => {
  const { fetchFn, calls } = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const { env } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  await c.track("first_event", {}, { messageId: "m1" });
  await c.identify("u_9", {}, { messageId: "m2" });
  await c.track("second_event", {}, { messageId: "m3" });
  await c.page("P", {}, { messageId: "m4" });
  await c.screen("S", {}, { messageId: "m5" });
  await c.group("g1", { plan: "ent" }, { messageId: "m6" });
  await c.alias("prev_1", "u_9", { messageId: "m7" });
  await c.flush();
  const sent = calls.flatMap((x) => x.body.batch);
  assert.deepEqual(sent.map((e) => e.messageId), ["m1", "m2", "m3", "m4", "m5", "m6", "m7"]);
  const byId = Object.fromEntries(sent.map((e) => [e.messageId, e]));
  assert.equal(byId.m3.userId, "u_9");
  assert.equal(byId.m4.name, "P");
  assert.equal(byId.m5.type, "screen");
  assert.equal(byId.m6.groupId, "g1");
  assert.deepEqual(byId.m6.traits, { plan: "ent" });
  assert.equal(byId.m7.userId, "u_9");
  assert.equal(byId.m7.previousId, "prev_1");
});

test("offline persistence + reload: 3 events survive, FIFO once, same ids", async () => {
  const storage = new MemoryStorage();
  const down = fakeFetch([new Error("offline")]);
  const a = fakeEnv({ storage, fetchFn: down.fetchFn });
  const c1 = createClient(makeOptions(), a.env);
  await c1.track("ev_one", {}, { messageId: "r1" });
  await c1.track("ev_two", {}, { messageId: "r2" });
  await c1.track("ev_three", {}, { messageId: "r3" });
  const resDown = await c1.flush();
  assert.equal(resDown.sent, 0);
  assert.deepEqual(storedQueue(storage).map((e) => e.messageId), ["r1", "r2", "r3"]);

  // "reload": fresh client over same storage, server back up. The persisted
  // retry schedule still applies until its backoff has elapsed.
  const up = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const b = fakeEnv({ storage, fetchFn: up.fetchFn, nowRef: { t: a.nowRef.t + 1000 } });
  const c2 = createClient(makeOptions(), b.env);
  const res = await c2.flush();
  assert.equal(res.sent, 3);
  assert.deepEqual(up.calls[0].body.batch.map((e) => e.messageId), ["r1", "r2", "r3"]);
  assert.deepEqual(storedQueue(storage), []);
});

test("ordered retry with backoff: 500 keeps queue, no send before backoff elapses", async () => {
  let n = 0;
  const { fetchFn, calls } = fakeFetch(() => (++n === 1 ? { status: 500, body: problemBody("internal_error", 500) } : batch202({ accepted: 1 })));
  const { env, timers, nowRef } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  await c.track("ev", {}, { messageId: "b1" });
  const r1 = await c.flush();
  assert.equal(r1.sent, 0);
  assert.equal(calls.length, 1);
  // backoff attempt 0 with jitter stubbed to 0 => exactly 1000ms
  const wake = timers.timeouts.find((t) => t.ms === 1000);
  assert.ok(wake, "expected a 1000ms backoff wake-up");
  const rEarly = await c.flush();
  assert.equal(rEarly.sent, 0);
  assert.equal(calls.length, 1, "must not resend before backoff elapses");
  nowRef.t += 1000;
  const r2 = await c.flush();
  assert.equal(r2.sent, 1);
  assert.equal(calls[1].body.batch[0].messageId, "b1", "same messageId on retry");
});

test("429 pause honours Retry-After (clamped), zero drops, same ids", async () => {
  let n = 0;
  const { fetchFn, calls } = fakeFetch(() => (++n === 1
    ? { status: 429, headers: { "Retry-After": "2" }, body: problemBody("rate_limited", 429) }
    : batch202({ accepted: 1 })));
  const { env, nowRef } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  await c.track("ev", {}, { messageId: "q1" });
  await c.flush();
  assert.equal(calls.length, 1);
  nowRef.t += 1999;
  await c.flush();
  assert.equal(calls.length, 1, "paused until Retry-After");
  nowRef.t += 1;
  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.equal(calls[1].body.batch[0].messageId, "q1");
  assert.equal(c.droppedCount, 0);
});

test("duplicate handling: 202 duplicate_event counted, no onError; whole-request 409 is ambiguous and retried", async () => {
  const errors = [];
  const f1 = fakeFetch([batch202({ duplicates: 1, errors: [{ index: 0, messageId: "d1", field: "messageId", code: "duplicate_event", message: "dup" }] })]);
  const e1 = fakeEnv({ fetchFn: f1.fetchFn });
  const c1 = createClient(makeOptions({ onError: (p, env) => errors.push([p, env]) }), e1.env);
  await c1.track("ev", {}, { messageId: "d1" });
  const r1 = await c1.flush();
  assert.equal(r1.duplicates, 1);
  assert.equal(errors.length, 0);
  assert.deepEqual(storedQueue(e1.storage), []);

  const diag = [];
  const f2 = fakeFetch([
    { status: 409, body: problemBody("duplicate_event", 409) },
    batch202({ accepted: 1 }),
  ]);
  const e2 = fakeEnv({ fetchFn: f2.fetchFn, nowRef: { t: 1767225600000 } });
  const c2 = createClient(makeOptions({ onError: (p, env) => diag.push([p, env]) }), e2.env);
  await c2.track("ev", {}, { messageId: "d2" });
  const r2 = await c2.flush();
  assert.equal(r2.duplicates, 0, "409 whole-request duplicate_event never confirms");
  assert.equal(r2.ambiguous, 1);
  assert.deepEqual(storedQueue(e2.storage).map((e) => e.messageId), ["d2"], "row retained with same id");
  assert.ok(diag.some(([p, env]) => p.code === "invalid_response" && env === null), "safe diagnostic");
  const early = await c2.flush();
  assert.equal(early.sent, 0);
  e2.nowRef.t += 1000;
  const r3 = await c2.flush();
  assert.equal(r3.sent, 1, "valid 202 recovers");
  assert.equal(f2.calls[1].body.batch[0].messageId, "d2");
  assert.deepEqual(storedQueue(e2.storage), []);
});

test("ambiguous success keeps queued items and retries with the same messageId", async () => {
  for (const response of [{ status: 202, body: {} }, batch202({ accepted: 2 }), { status: 204 }]) {
    const { fetchFn, calls } = fakeFetch([response, batch202({ accepted: 1 })]);
    const { env, nowRef, storage } = fakeEnv({ fetchFn });
    const c = createClient(makeOptions(), env);
    await c.track("ev", {}, { messageId: "pending" });
    assert.equal((await c.flush()).sent, 0);
    assert.equal(storedQueue(storage)[0].messageId, "pending");
    nowRef.t += 1000;
    assert.equal((await c.flush()).sent, 1);
    assert.equal(calls[1].body.batch[0].messageId, "pending");
    assert.deepEqual(storedQueue(storage), []);
  }
});

test("queue caps drop-oldest with onQueueDrop + droppedCount", async () => {
  const dropped = [];
  const { fetchFn } = fakeFetch([batch202({ accepted: 3 })]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ maxQueueEvents: 3, onQueueDrop: (e) => dropped.push(e.messageId) }), env);
  for (const id of ["c1", "c2", "c3", "c4", "c5"]) await c.track("ev", {}, { messageId: id });
  assert.equal(c.droppedCount, 2);
  assert.deepEqual(dropped, ["c1", "c2"]);
  assert.deepEqual(storedQueue(storage).map((e) => e.messageId), ["c3", "c4", "c5"]);
});

test("consent denial gates event calls locally, persists nothing; grant re-enables with no server POST", async () => {
  const { fetchFn, calls } = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const errors = [];
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ onError: (p) => errors.push(p.code) }), env);

  const denied = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "denied" }] });
  assert.deepEqual(denied, { queued: true, local: true, serverSync: "requires_backend" });
  assert.deepEqual(await c.track("ev", {}), { queued: false, reason: "consent_denied" });
  assert.deepEqual(await c.identify("u_1", {}), { queued: false, reason: "consent_denied" });
  assert.deepEqual(await c.page("P", {}), { queued: false, reason: "consent_denied" });
  assert.deepEqual(await c.screen("S", {}), { queued: false, reason: "consent_denied" });
  assert.deepEqual(await c.group("g", {}), { queued: false, reason: "consent_denied" });
  assert.deepEqual(storedQueue(storage), [], "nothing queued while denied");
  // alias is never gated
  assert.equal((await c.alias("prev", "u_1", { messageId: "al1" })).queued, true);

  await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
  assert.equal((await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }, { channel: "sms", purpose: "marketing", status: "denied" }] })).queued, true);
  assert.equal(calls.filter((x) => x.url.includes("/consents")).length, 0, "no direct admin consent POST");
  assert.ok(errors.includes("requires_backend"), "server sync is reported explicitly as requires_backend");
  assert.equal((await c.identify("u_1", {}, { messageId: "id1" })).queued, true);
  assert.equal((await c.track("ev2", {}, { purpose: "marketing", messageId: "t2" })).queued, true, "gate lifted with a granted grant");
  assert.equal((await c.track("ev3", {}, { purpose: "analytics", messageId: "t3" })).queued, false, "ungranted purpose stays gated");
  assert.equal((await c.track("ev4", {}, { purpose: "analytics" })).queued, false);
  assert.equal((await c.consent({ grants: [] })).queued, true, "empty grant list is no change");
  assert.equal((await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "revoked" }] })).queued, true);
  assert.equal((await c.track("ev5", {})).queued, false);
});

test("identity-ack ordering: track held behind identify until ack; retryable failure keeps held", async () => {
  let n = 0;
  const { fetchFn, calls } = fakeFetch(() => {
    const i = ++n;
    if (i === 1) return { status: 500, body: problemBody("internal_error", 500) }; // identify retryable-fails
    return batch202({ accepted: 1 });
  });
  const { env, storage, nowRef } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  await c.identify("u_5", {}, { messageId: "id5" });
  await c.track("after_identify", {}, { messageId: "t5" });
  await c.flush();
  assert.equal(calls.length, 1, "only the identify batch was attempted");
  assert.deepEqual(calls[0].body.batch.map((e) => e.messageId), ["id5"]);
  assert.deepEqual(storedQueue(storage).map((e) => e.messageId), ["id5", "t5"], "held track stays queued, same ids");

  nowRef.t += 5000; // past backoff
  const r = await c.flush();
  assert.equal(r.sent, 2);
  const sentIds = calls.slice(1).flatMap((x) => x.body.batch.map((e) => e.messageId));
  assert.deepEqual(sentIds, ["id5", "t5"], "identify goes out (and is acked) before track");
});

test("non-retryable identify rejection: identify + held reported via onError and removed (05 §2.4)", async () => {
  const errs = [];
  const { fetchFn, calls } = fakeFetch([{ status: 400, body: problemBody("invalid_payload", 400) }]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ onError: (p, e) => errs.push([p.code, e?.messageId]) }), env);
  await c.identify("u_6", {}, { messageId: "id6" });
  await c.track("held_ev", {}, { messageId: "t6" });
  const r = await c.flush();
  assert.equal(r.rejected, 2);
  assert.deepEqual(errs, [["invalid_payload", "id6"], ["invalid_payload", "t6"]]);
  assert.deepEqual(storedQueue(storage), []);
  assert.equal(calls.length, 1, "held track never put on the wire");
});

test("202 per-record rejection removes only that record, onError per error", async () => {
  const errs = [];
  const { fetchFn } = fakeFetch([batch202({
    accepted: 1, rejected: 1,
    errors: [{ index: 1, messageId: "p2", field: "properties.price", code: "schema_violation", message: "expected number" }],
  })]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ onError: (p, e) => errs.push([p.code, e?.messageId]) }), env);
  await c.track("ev_a", {}, { messageId: "p1" });
  await c.track("ev_b", {}, { messageId: "p2" });
  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.equal(r.rejected, 1);
  assert.deepEqual(errs, [["schema_violation", "p2"]]);
  assert.deepEqual(storedQueue(storage), []);
});

test("non-retryable 400/422 drops batch with onError per envelope", async () => {
  for (const status of [400, 422]) {
    const errs = [];
    const { fetchFn, calls } = fakeFetch([{ status, body: problemBody("invalid_payload", status, `bad-${status}`) }]);
    const { env, storage } = fakeEnv({ fetchFn });
    const c = createClient(makeOptions({ onError: (p, e) => errs.push([p.code, p.detail, e?.messageId]) }), env);
    await c.track("ev", {}, { messageId: "x1" });
    await c.track("ev", {}, { messageId: "x2" });
    const r = await c.flush();
    assert.equal(r.rejected, 2, `${status}: rejected count`);
    assert.equal(calls.length, 1, `${status}: no retry`);
    assert.deepEqual(errs, [
      ["invalid_payload", `bad-${status}`, "x1"],
      ["invalid_payload", `bad-${status}`, "x2"],
    ]);
    assert.deepEqual(storedQueue(storage), [], `${status}: dropped`);
  }
});

test("oversized event rejected client-side, nothing queued", async () => {
  const errs = [];
  const { fetchFn } = fakeFetch([batch202({ accepted: 0 })]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ onError: (p) => errs.push(p.code) }), env);
  const r = await c.track("ev", { blob: "x".repeat(40000) });
  assert.deepEqual(r, { queued: false, reason: "payload_too_large" });
  assert.deepEqual(errs, ["payload_too_large"]);
  assert.deepEqual(storedQueue(storage), []);
});

test("reset: flushes best-effort, clears identity, rotates anon, keeps queue + consent", async () => {
  const { fetchFn } = fakeFetch([new Error("offline")]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  await c.identify("u_7", { plan: "free" }, { messageId: "id7" });
  await c.track("before_reset", {}, { messageId: "t7" });
  const anonBefore = storage.getItem("openengage:anonymous_id:v2");
  await c.reset();
  const anonAfter = storage.getItem("openengage:anonymous_id:v2");
  assert.notEqual(anonAfter, anonBefore);
  const q = storedQueue(storage);
  assert.deepEqual(q.map((e) => e.messageId), ["id7", "t7"], "queue not cleared by reset");
  assert.equal(q[1].anonymousId, anonBefore, "queued envelopes keep creation identity");
  assert.equal(q[1].userId, "u_7");
  await c.track("after_reset", {}, { messageId: "t8" });
  const q2 = storedQueue(storage);
  const last = q2[q2.length - 1];
  assert.equal(last.anonymousId, anonAfter);
  assert.equal(last.userId, undefined);
});

test("persist:false writes no storage keys and loses queue on reload", async () => {
  const storage = new MemoryStorage();
  const { fetchFn } = fakeFetch([batch202({ accepted: 1 })]);
  const a = fakeEnv({ storage, fetchFn });
  const c1 = createClient(makeOptions({ persist: false }), a.env);
  await c1.track("ev", {}, { messageId: "n1" });
  assert.deepEqual(storage.keys(), []);
  const b = fakeEnv({ storage, fetchFn });
  const c2 = createClient(makeOptions({ persist: false }), b.env);
  const r = await c2.flush();
  assert.equal(r.sent, 0, "nothing survived reload (documented persist:false loss)");
});

test("corrupt queue storage: valid prefix recovered, one onError, init never throws", async () => {
  const storage = new MemoryStorage();
  const good = { type: "track", messageId: "good1", timestamp: "2026-01-01T00:00:00.000Z", anonymousId: "anon_x", event: "ev", properties: {}, context: { library: { name: "openengage-web-js", version: "0.1.0" } } };
  storage.setItem("openengage:queue:v2", `[${JSON.stringify(good)},{"type":"track","messageId":"trunc`);
  const errs = [];
  const { fetchFn, calls } = fakeFetch([batch202({ accepted: 1 })]);
  const { env } = fakeEnv({ storage, fetchFn });
  const c = createClient(makeOptions({ onError: (p) => errs.push(p.code) }), env);
  await tick();
  assert.deepEqual(errs, ["storage_corrupt"]);
  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.equal(calls[0].body.batch[0].messageId, "good1");
});

test("flushAt triggers drain; interval callback drains queue", async () => {
  const { fetchFn, calls } = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const { env, timers } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ flushAt: 2 }), env);
  await c.track("ev1", {}, { messageId: "f1" });
  await tick();
  assert.equal(calls.length, 0, "below flushAt: nothing sent");
  await c.track("ev2", {}, { messageId: "f2" });
  await c.flush(); // joins in-flight auto-drain
  assert.equal(calls.length, 1);
  assert.equal(calls[0].body.batch.length, 2);

  await c.track("ev3", {}, { messageId: "f3" });
  assert.equal(timers.intervals.length, 1);
  timers.intervals[0].fn();
  await c.flush();
  assert.equal(calls.length, 2);
  assert.equal(calls[1].body.batch[0].messageId, "f3");
});

test("batch splits at 250 events", async () => {
  const { fetchFn, calls } = fakeFetch((call) => batch202({ accepted: call.body.batch.length }));
  const { env } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions(), env);
  for (let i = 0; i < 260; i++) await c.track("ev", { i }, { messageId: `s${i}` });
  await c.flush();
  // flushAt=250 auto-kicks a drain mid-enqueue, so later batches may be smaller;
  // the invariant is: no batch >250, FIFO order, every id exactly once.
  const sent = calls.flatMap((x) => x.body.batch.map((e) => e.messageId));
  assert.equal(sent.length, 260);
  assert.equal(new Set(sent).size, 260);
  assert.deepEqual(sent, Array.from({ length: 260 }, (_, i) => `s${i}`));
  assert.ok(calls.every((x) => x.body.batch.length <= 250));
  assert.equal(calls[0].body.batch.length, 250);
});

test("invalid payload (circular properties) rejected, not queued, no crash", async () => {
  const errs = [];
  const { fetchFn } = fakeFetch([batch202({ accepted: 0 })]);
  const { env, storage } = fakeEnv({ fetchFn });
  const c = createClient(makeOptions({ onError: (p) => errs.push(p.code) }), env);
  const circular = {}; circular.self = circular;
  const r = await c.track("ev", circular);
  assert.deepEqual(r, { queued: false, reason: "invalid_payload" });
  assert.deepEqual(errs, ["invalid_payload"]);
  assert.deepEqual(storedQueue(storage), []);
});

import { readFileSync } from "node:fs";
const wireFixture = JSON.parse(
    readFileSync(new URL("../../../crates/contracts/fixtures/wire.json", import.meta.url), "utf8"),
);

test("shared wire fixture: partial receipt is consumed", async () => {
    const partial = wireFixture.receipts.partial;
    const { fetchFn } = fakeFetch([{ status: 202, body: partial }]);
    const errors = [];
    const { env, storage } = fakeEnv({ fetchFn });
    const c = createClient(makeOptions({ onError: (problem) => errors.push(problem.code) }), env);
    for (let i = 0; i < 3; i += 1) {
        await c.track("ev", {}, { messageId: `p${i}` });
    }
    const result = await c.flush();
    assert.equal(result.sent, partial.accepted);
    assert.equal(result.rejected, partial.rejected);
    assert.deepEqual(errors, ["schema_violation"]);
    assert.deepEqual(storedQueue(storage), []);
});

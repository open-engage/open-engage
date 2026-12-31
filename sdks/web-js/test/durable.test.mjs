import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createClient, validateReceipt202 } from "../src/index.js";
import { FakeIndexedDBFactory } from "./fake-idb.mjs";
import {
  fakeEnv, fakeFetch, batch202, batch202v2, problemBody, makeOptions,
  MemoryStorage, tick,
} from "./helpers.mjs";

const T0 = 1767225600000;
const LEGACY_QUEUE_KEY = "openengage:queue:v1";
const IDENTITY_KEY = "openengage:identity:v1";
const ANON_KEY = "openengage:anonymous_id:v1";
const CONSENT_KEY = "openengage:consent:v1";

const storedQueueV2 = (storage, prefix = "openengage") =>
  JSON.parse(storage.getItem(`${prefix}:queue:v2`) || "[]");
const wireFixture = JSON.parse(
  readFileSync(new URL("../../../crates/contracts/fixtures/wire.json", import.meta.url), "utf8"),
);

async function waitFor(fn, tries = 200) {
  for (let i = 0; i < tries; i++) {
    if (fn()) return;
    await tick();
  }
  throw new Error("waitFor timed out");
}

function deferredFetch() {
  const calls = [];
  const pending = [];
  async function fetchFn(url, init) {
    const body = JSON.parse(init.body);
    calls.push({ url, headers: init.headers || {}, body });
    return await new Promise((resolve) => { pending.push(resolve); });
  }
  function respond(i, step) {
    const resolve = pending[i];
    resolve({
      status: step.status,
      headers: new Headers(step.headers || {}),
      text: async () => (typeof step.body === "string" ? step.body : JSON.stringify(step.body ?? {})),
    });
  }
  return { fetchFn, calls, pending, respond };
}

function legacyEnvelope(id, extra = {}) {
  return {
    type: "track",
    messageId: id,
    timestamp: new Date(T0).toISOString(),
    anonymousId: "anon_legacy",
    event: "legacy_event",
    properties: { id },
    context: { library: { name: "openengage-web-js", version: "0.1.0" } },
    ...extra,
  };
}

function idbRecords(factory) {
  for (const name of factory.dbNames()) {
    const records = factory.rawStore(name, "records");
    if (records) return [...records.values()];
  }
  return [];
}

function idbMeta(factory) {
  for (const name of factory.dbNames()) {
    const meta = factory.rawStore(name, "meta");
    if (meta) {
      const out = {};
      for (const row of meta.values()) out[row.k] = row.v;
      return out;
    }
  }
  return {};
}

test("IndexedDB: persisted enqueue, explicit storageState, reload FIFO with same ids", async () => {
  const factory = new FakeIndexedDBFactory();
  const nowRef = { t: T0 };
  const down = fakeFetch([new Error("offline")]);
  const a = createClient(makeOptions(), fakeEnv({ fetchFn: down.fetchFn, indexedDB: factory, nowRef }).env);
  await tick();
  await tick();
  assert.equal(a.storageState.backend, "indexeddb");
  assert.equal(a.storageState.available, true);
  assert.equal(a.storageState.reason, null);

  for (const id of ["d1", "d2", "d3"]) {
    assert.deepEqual(await a.track("ev", { id }, { messageId: id }), { queued: true, messageId: id });
  }
  assert.equal(idbRecords(factory).length, 3);
  const r1 = await a.flush();
  assert.equal(r1.sent, 0);
  assert.equal(r1.ambiguous, 3);
  assert.equal(idbRecords(factory).length, 3, "ambiguous outcome keeps rows");

  const up = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
  const b = createClient(makeOptions(), fakeEnv({ fetchFn: up.fetchFn, indexedDB: factory, nowRef: { t: nowRef.t + 1000 } }).env);
  const r2 = await b.flush();
  assert.equal(r2.sent, 3);
  assert.deepEqual(up.calls[0].body.batch.map((e) => e.messageId), ["d1", "d2", "d3"]);
  assert.equal(up.calls[0].headers["X-OpenEngage-Receipt-Version"], "2");
  assert.equal(idbRecords(factory).length, 0);
});

test("IndexedDB: transient write failure rolls back, reports state, and recovers on next op", async () => {
  const factory = new FakeIndexedDBFactory();
  factory.failWrites = (op) => (op.type === "put" || op.type === "add" ? "QuotaExceededError" : false);
  const ev = fakeEnv({ indexedDB: factory, fetchFn: fakeFetch([]).fetchFn });
  const c = createClient(makeOptions(), ev.env);
  await tick();

  const ack = await c.track("failed", {}, { messageId: "f1" });
  assert.equal(ack.queued, false);
  assert.equal(ack.reason, "storage_failed");
  assert.equal(ack.messageId, "f1");
  assert.equal(idbRecords(factory).length, 0, "failed transaction rolled back");
  assert.equal(c.storageState.available, true, "a failed tx does not poison the handle");
  assert.match(c.storageState.lastError || "", /QuotaExceededError/);

  const idAck = await c.identify("u_failed", {}, { messageId: "f2" });
  assert.equal(idAck.queued, false);
  assert.equal(idAck.reason, "storage_failed");

  factory.failWrites = () => false;
  const ok1 = await c.track("recovered", {}, { messageId: "f3" });
  assert.equal(ok1.queued, true);
  assert.equal(c.storageState.lastError, null, "successful transaction clears transient error");
  const up = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
  c.env.fetch = up.fetchFn;
  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.equal(up.calls[0].body.batch[0].messageId, "f3");
  assert.equal(up.calls[0].body.batch[0].userId, undefined, "failed identify did not mutate identity");
});

test("IndexedDB: blocked open and versionchange are explicit fail-closed storage states", async () => {
  const blocked = new FakeIndexedDBFactory();
  blocked.blockOpen = true;
  const c1 = createClient(makeOptions(), fakeEnv({ indexedDB: blocked, fetchFn: fakeFetch([]).fetchFn }).env);
  await tick();
  await tick();
  assert.equal(c1.storageState.available, false);
  assert.match(c1.storageState.reason || "", /idb_blocked/);
  assert.equal((await c1.track("x", {})).reason, "storage_failed");
  assert.equal((await c1.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] })).reason, "storage_failed");
  assert.deepEqual(await c1.flush(), { sent: 0, duplicates: 0, rejected: 0, blocked: 0, deferred: 0, ambiguous: 0, errors: [] });

  const factory = new FakeIndexedDBFactory();
  const c2 = createClient(makeOptions(), fakeEnv({ indexedDB: factory, fetchFn: fakeFetch([]).fetchFn }).env);
  await tick();
  await tick();
  assert.equal(c2.storageState.available, true);
  factory.triggerVersionChange();
  assert.equal(c2.storageState.available, false);
  assert.equal(c2.storageState.reason, "versionchange");
  assert.equal((await c2.track("x", {})).reason, "storage_failed");
});

test("multi-tab lease: active lease defers, expired lease reclaims, stale ACK cannot delete", async () => {
  const factory = new FakeIndexedDBFactory();
  const nowRef = { t: T0 };
  const netA = deferredFetch();
  const netB = deferredFetch();
  const cA = createClient(makeOptions({ leaseMs: 1000 }), fakeEnv({ indexedDB: factory, fetchFn: netA.fetchFn, nowRef }).env);
  const cB = createClient(makeOptions({ leaseMs: 1000 }), fakeEnv({ indexedDB: factory, fetchFn: netB.fetchFn, nowRef }).env);
  await tick();
  await tick();

  assert.equal((await cA.track("ev", {}, { messageId: "lease1" })).queued, true);
  const flushA = cA.flush();
  await waitFor(() => netA.pending.length === 1);

  const blockedB = await cB.flush();
  assert.equal(blockedB.deferred, 1, "row leased by another tab is deferred");
  assert.equal(netB.calls.length, 0, "other tab must not send an active lease");

  nowRef.t += 1500; // lease expired
  const flushB = cB.flush();
  await waitFor(() => netB.pending.length === 1);
  assert.equal(netB.calls[0].body.batch[0].messageId, "lease1");
  assert.equal(idbRecords(factory).length, 1);
  assert.ok(idbRecords(factory)[0].leaseOwner, "B holds the new lease");

  netA.respond(0, batch202v2({ ids: ["lease1"] }));
  const resA = await flushA;
  assert.equal(resA.sent, 0);
  assert.equal(resA.ambiguous, 1, "stale lease completion is ambiguous");
  assert.equal(idbRecords(factory).length, 1, "stale ACK must not delete the new owner's row");
  assert.ok(idbRecords(factory)[0].leaseOwner);

  netB.respond(0, batch202v2({ ids: ["lease1"] }));
  const resB = await flushB;
  assert.equal(resB.sent, 1);
  assert.equal(idbRecords(factory).length, 0);
});

test("flush snapshot, deferred and summary counts are explicit", async () => {
  let n = 0;
  const f = fakeFetch(() => (++n === 1 ? { status: 500, body: problemBody("internal_error", 500) } : batch202v2({ ids: ["m1"] })));
  const nowRef = { t: T0 };
  const envA = fakeEnv({ fetchFn: f.fetchFn, nowRef });
  const c = createClient(makeOptions(), envA.env);
  await c.track("ev", {}, { messageId: "m1" });
  const r1 = await c.flush();
  assert.equal(r1.ambiguous, 1);
  assert.deepEqual(Object.keys(r1).sort(), ["ambiguous", "blocked", "deferred", "duplicates", "errors", "rejected", "sent"]);
  const early = await c.flush();
  assert.equal(early.sent, 0);
  assert.equal(early.deferred, 1, "retry-wait head row is deferred within snapshot");
  nowRef.t += 1000;
  const done = await c.flush();
  assert.equal(done.sent, 1);

  const net = deferredFetch();
  const envB = fakeEnv({ fetchFn: net.fetchFn, nowRef: { t: T0 } });
  const c2 = createClient(makeOptions(), envB.env);
  await c2.track("ev", {}, { messageId: "s1" });
  await c2.track("ev", {}, { messageId: "s2" });
  const first = c2.flush();
  await waitFor(() => net.pending.length === 1);
  await c2.track("ev", {}, { messageId: "s3" });
  net.respond(0, batch202v2({ ids: ["s1", "s2"] }));
  const firstRes = await first;
  assert.equal(firstRes.sent, 2);
  assert.deepEqual(storedQueueV2(envB.storage).map((r) => r.messageId), ["s3"], "later event waits for next flush");
  const second = c2.flush();
  await waitFor(() => net.pending.length === 2);
  assert.deepEqual(net.calls[1].body.batch.map((e) => e.messageId), ["s3"]);
  net.respond(1, batch202v2({ ids: ["s3"] }));
  const secondRes = await second;
  assert.equal(secondRes.sent, 1);
});

test("receipt validation against frozen wire fixtures (v1 + v2)", () => {
  const v2ids = wireFixture.receipts_v2.message_ids;
  const v2env = v2ids.map((id) => ({ type: "track", messageId: id }));
  const ok = validateReceipt202(wireFixture.receipts_v2.partial, v2env);
  assert.equal(ok.ok, true);
  assert.equal(ok.v2, true);
  assert.equal(ok.statuses[1].code, "identity_quarantined");
  assert.equal(ok.statuses[2].status, "duplicate");
  assert.equal(ok.statuses[3].status, "rejected");

  const invIdx = validateReceipt202(wireFixture.receipts_v2.invalid_index, v2env);
  assert.equal(invIdx.ok, false);
  const invId = validateReceipt202(wireFixture.receipts_v2.invalid_id, v2env);
  assert.equal(invId.ok, false);

  const v1env = ["p0", "p1", "p2"].map((id) => ({ type: "track", messageId: id }));
  assert.equal(validateReceipt202(wireFixture.receipts.partial, v1env).ok, true);
  const badTotal = validateReceipt202(wireFixture.receipts.invalid_total, v1env.slice(0, 2));
  assert.equal(badTotal.ok, false);

  // v2 field presence forbids pure v1 fallback; wrong version type is invalid.
  const ids = ["a", "b"];
  const envs = ids.map((id) => ({ type: "track", messageId: id }));
  assert.equal(validateReceipt202({ received: 2, accepted: 2, duplicates: 0, rejected: 0, errors: [] }, envs).ok, true, "pure v1 fallback");
  assert.equal(validateReceipt202({ receipt_version: 2, received: 2, accepted: 2, duplicates: 0, rejected: 0, errors: [] }, envs).ok, false);
  assert.equal(validateReceipt202({ receipt_version: "2", results: [], received: 2, accepted: 2, duplicates: 0, rejected: 0, errors: [] }, envs).ok, false);
});

test("malformed/ambiguous ACKs never drop rows; non-202 2xx and all batch 409s stay ambiguous", async () => {
  const cases = [
    ["empty 202", (ids) => ({ body: {} })],
    ["204 no content", () => ({ status: 204 })],
    ["v2 total mismatch", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 1, receipt_version: 2, results: [{ index: 0, messageId: ids[0], status: "accepted", code: null }, { index: 1, messageId: ids[1], status: "accepted", code: null }], errors: [] } })],
    ["v2 duplicate wrong code", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 1, rejected: 0, receipt_version: 2, results: [{ index: 0, messageId: ids[0], status: "accepted", code: null }, { index: 1, messageId: ids[1], status: "duplicate", code: null }], errors: [{ index: 1, messageId: ids[1], field: "", code: "duplicate_event", message: "dup" }] } })],
    ["v2 quarantine missing error", (ids) => ({ body: { received: 2, accepted: 2, duplicates: 0, rejected: 0, receipt_version: 2, results: [{ index: 0, messageId: ids[0], status: "accepted", code: "identity_quarantined" }, { index: 1, messageId: ids[1], status: "accepted", code: null }], errors: [] } })],
    ["v2 contradictory error code", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 1, receipt_version: 2, results: [{ index: 0, messageId: ids[0], status: "accepted", code: null }, { index: 1, messageId: ids[1], status: "rejected", code: "schema_violation" }], errors: [{ index: 1, messageId: ids[1], field: "x", code: "missing_identity", message: "bad" }] } })],
    ["v2 error id mismatch", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 1, receipt_version: 2, results: [{ index: 0, messageId: ids[0], status: "accepted", code: null }, { index: 1, messageId: ids[1], status: "rejected", code: "schema_violation" }], errors: [{ index: 1, messageId: "other", field: "x", code: "schema_violation", message: "bad" }] } })],
    ["v1 invalid totals", () => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 0, errors: [] } })],
    ["v1 out of range index", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 1, errors: [{ index: 5, messageId: ids[0], field: "x", code: "schema_violation", message: "bad" }] } })],
    ["v1 contradictory codes", (ids) => ({ body: { received: 2, accepted: 1, duplicates: 0, rejected: 1, errors: [{ index: 1, messageId: ids[1], field: "messageId", code: "duplicate_event", message: "dup" }, { index: 1, messageId: ids[1], field: "x", code: "schema_violation", message: "bad" }] } })],
    ["200 with valid-shaped receipt", (ids) => ({ status: 200, body: batch202v2({ ids }).body })],
  ];
  for (const [name, make] of cases) {
    const ids = ["bad1", "bad2"];
    const errors = [];
    const first = make(ids);
    const up = fakeFetch([
      { status: first.status || 202, body: first.body },
      batch202v2({ ids }),
    ]);
    const envBox = fakeEnv({ fetchFn: up.fetchFn, nowRef: { t: T0 } });
    const c = createClient(makeOptions({ onError: (p, env) => errors.push([p.code, env]) }), envBox.env);
    await c.track("ev", {}, { messageId: ids[0] });
    await c.track("ev", {}, { messageId: ids[1] });
    const r1 = await c.flush();
    assert.equal(r1.sent, 0, `${name}: malformed ACK cannot confirm`);
    assert.equal(r1.ambiguous, 2, `${name}: whole batch ambiguous`);
    assert.deepEqual(storedQueueV2(envBox.storage).map((x) => x.messageId), ids, `${name}: rows retained`);
    assert.equal(up.calls.length, 1);
    assert.ok(errors.some(([code, env]) => code === "invalid_response" && !env), `${name}: safe invalid_response`);
    envBox.nowRef.t += 1000;
    const r2 = await c.flush();
    assert.equal(r2.sent, 2, `${name}: retries same batch`);
    assert.deepEqual(up.calls[1].body.batch.map((e) => e.messageId), ids, `${name}: same ids on retry`);
    assert.equal(up.calls[1].headers["X-OpenEngage-Receipt-Version"], "2");
    assert.deepEqual(storedQueueV2(envBox.storage), []);
  }

  // ALL whole-batch 409s are ambiguous: never settle/delete, even for a
  // single-item batch, explicit duplicate_event, or empty/malformed bodies.
  const resp409 = [
    ["409 duplicate_event", () => ({ status: 409, body: problemBody("duplicate_event", 409) })],
    ["409 empty body", () => ({ status: 409, body: {} })],
    ["409 malformed body", () => ({ status: 409, body: "not json" })],
  ];
  for (const [name, make] of resp409) {
    for (const ids of [["solo"], ["m1", "m2"]]) {
      const errors = [];
      const first = make();
      const up = fakeFetch([first, batch202v2({ ids })]);
      const envBox = fakeEnv({ fetchFn: up.fetchFn, nowRef: { t: T0 } });
      const c = createClient(makeOptions({ onError: (p, env) => errors.push([p, env]) }), envBox.env);
      for (const id of ids) await c.track("ev", {}, { messageId: id });
      const r1 = await c.flush();
      assert.equal(r1.sent, 0, `${name}/${ids.length}: not accepted`);
      assert.equal(r1.duplicates, 0, `${name}/${ids.length}: not duplicate-confirmed`);
      assert.equal(r1.rejected, 0, `${name}/${ids.length}: not dropped`);
      assert.equal(r1.ambiguous, ids.length, `${name}/${ids.length}: whole batch ambiguous`);
      assert.deepEqual(storedQueueV2(envBox.storage).map((x) => x.messageId), ids, `${name}/${ids.length}: rows retained same ids`);
      assert.equal(up.calls.length, 1);
      assert.ok(errors.some(([p, env]) => p.code === "invalid_response" && env === null && p.status === 409), `${name}/${ids.length}: safe diagnostic`);
      const early = await c.flush();
      assert.equal(early.sent, 0, `${name}/${ids.length}: bounded backoff holds`);
      assert.equal(up.calls.length, 1);
      envBox.nowRef.t += 1000;
      const r2 = await c.flush();
      assert.equal(r2.sent, ids.length, `${name}/${ids.length}: valid 202 recovers`);
      assert.deepEqual(up.calls[1].body.batch.map((e) => e.messageId), ids);
      assert.equal(up.calls[1].headers["X-OpenEngage-Receipt-Version"], "2");
      assert.deepEqual(storedQueueV2(envBox.storage), []);
    }
  }
});

test("v2 quarantine is an accepted warning and rejected id_conflict is terminal per item", async () => {
  const warnErrors = [];
  const warnBody = batch202v2({
    ids: ["q1"],
    statuses: [{ status: "accepted", code: "identity_quarantined" }],
    errors: [{ index: 0, messageId: "q1", field: "", code: "identity_quarantined", message: "identifier conflict quarantined" }],
  });
  const f1 = fakeFetch([warnBody]);
  const e1 = fakeEnv({ fetchFn: f1.fetchFn });
  const c1 = createClient(makeOptions({ onError: (p, env) => warnErrors.push([p, env]) }), e1.env);
  await c1.track("ev", {}, { messageId: "q1" });
  const r1 = await c1.flush();
  assert.equal(r1.sent, 1);
  assert.equal(r1.rejected, 0);
  assert.equal(warnErrors.length, 1);
  assert.equal(warnErrors[0][0].code, "identity_quarantined");
  assert.equal(warnErrors[0][1].messageId, "q1");
  assert.deepEqual(storedQueueV2(e1.storage), []);

  let n = 0;
  const f2 = fakeFetch((call) => {
    if (++n > 1) throw new Error("no retry expected");
    const ids = call.body.batch.map((e) => e.messageId);
    return batch202v2({
      ids,
      statuses: [{ status: "accepted", code: null }, { status: "rejected", code: "id_conflict" }],
      errors: [{ index: 1, messageId: ids[1], field: "messageId", code: "id_conflict", message: "ID conflict" }],
    });
  });
  const errs2 = [];
  const e2 = fakeEnv({ fetchFn: f2.fetchFn });
  const c2 = createClient(makeOptions({ onError: (p, env) => errs2.push([p.code, env?.messageId]) }), e2.env);
  await c2.track("ev", {}, { messageId: "c1" });
  await c2.track("ev", {}, { messageId: "c2" });
  const r2 = await c2.flush();
  assert.equal(r2.sent, 1);
  assert.equal(r2.rejected, 1);
  assert.deepEqual(errs2, [["id_conflict", "c2"]]);
  assert.deepEqual(storedQueueV2(e2.storage), [], "rejected item is terminal, not retried");
  const again = await c2.flush();
  assert.equal(again.ambiguous, 0);
  assert.equal(f2.calls.length, 1, "no retry of terminal rejection");
});

test("multi-field schema rejection is valid for v1 and v2, settles once with all field errors", async () => {
  const ids = ["m-s1", "m-s2", "m-s3"];
  const errors = [
    { index: 0, messageId: "m-s1", field: "properties.order_id", code: "schema_violation", message: "expected string" },
    { index: 0, messageId: "m-s1", field: "properties.total", code: "schema_violation", message: "expected number" },
  ];
  const v2body = {
    request_id: "req-multi", received: 3, accepted: 2, duplicates: 0, rejected: 1,
    receipt_version: 2,
    results: [
      { index: 0, messageId: "m-s1", status: "rejected", code: "schema_violation" },
      { index: 1, messageId: "m-s2", status: "accepted", code: null },
      { index: 2, messageId: "m-s3", status: "accepted", code: null },
    ],
    errors,
  };
  const v1body = { request_id: "req-multi", received: 3, accepted: 2, duplicates: 0, rejected: 1, errors };
  const envelopes = ids.map((id) => ({ type: "track", messageId: id }));
  assert.equal(validateReceipt202(v2body, envelopes).ok, true);
  assert.equal(validateReceipt202(v1body, envelopes).ok, true);

  for (const [label, body] of [["v1", v1body], ["v2", v2body]]) {
    const seen = [];
    const f = fakeFetch([{ status: 202, body }]);
    const box = fakeEnv({ fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ onError: (p, env) => seen.push([p, env]) }), box.env);
    for (const id of ids) await c.track("order_completed", {}, { messageId: id });
    const r = await c.flush();
    assert.equal(r.sent, 2, `${label}: accepted count`);
    assert.equal(r.rejected, 1, `${label}: one rejected item`);
    assert.equal(r.errors.length, 2, `${label}: field errors preserved`);
    assert.equal(f.calls.length, 1, `${label}: batch not retried`);
    assert.deepEqual(storedQueueV2(box.storage), [], `${label}: settled`);
    assert.equal(seen.length, 1, `${label}: reported once for the item`);
    assert.equal(seen[0][0].code, "schema_violation");
    assert.equal(seen[0][1].messageId, "m-s1");
    assert.deepEqual(seen[0][0].errors, [
      { field: "properties.order_id", code: "schema_violation", message: "expected string" },
      { field: "properties.total", code: "schema_violation", message: "expected number" },
    ]);
    const again = await c.flush();
    assert.equal(again.ambiguous, 0, `${label}: no retry after settlement`);
    assert.equal(f.calls.length, 1);
  }
});

test("retry TTL vs ambiguous budget, persisted HWM, and clock rollback", async () => {
  // Unattempted rows expire at the local TTL without ever hitting the network.
  {
    const drops = [];
    const errs = [];
    const f = fakeFetch([]);
    const box = fakeEnv({ fetchFn: f.fetchFn, nowRef: { t: T0 } });
    const c = createClient(makeOptions({ unattemptedTtlMs: 5000, onQueueDrop: (e) => drops.push(e.messageId), onError: (p, e) => errs.push([p.code, e?.messageId]) }), box.env);
    await c.track("ev", {}, { messageId: "ttl1" });
    box.nowRef.t += 5000;
    const r = await c.flush();
    assert.equal(r.sent, 0);
    assert.equal(r.ambiguous, 0);
    assert.equal(f.calls.length, 0);
    assert.equal(c.droppedCount, 1);
    assert.deepEqual(drops, ["ttl1"]);
    assert.deepEqual(errs, [["queue_expired", "ttl1"]]);
    assert.deepEqual(storedQueueV2(box.storage), []);
  }

  // Attempted rows are governed by the ambiguous budget, not TTL.
  {
    let n = 0;
    const f = fakeFetch(() => (++n === 1 ? new Error("offline") : batch202v2({ ids: ["bud1"] })));
    const box = fakeEnv({ fetchFn: f.fetchFn, nowRef: { t: T0 } });
    const c = createClient(makeOptions({ unattemptedTtlMs: 5000, retryBudgetMs: 20000, retrySafetyMarginMs: 0 }), box.env);
    await c.track("ev", {}, { messageId: "bud1" });
    const r1 = await c.flush();
    assert.equal(r1.ambiguous, 1);
    box.nowRef.t += 6000; // past TTL, within budget and backoff
    const r2 = await c.flush();
    assert.equal(r2.sent, 1, "attempted row must not expire at unattempted TTL");
  }

  // Budget deadline, clock rollback and operator-visible expiry on IDB.
  {
    const factory = new FakeIndexedDBFactory();
    const box = fakeEnv({ indexedDB: factory, fetchFn: fakeFetch([new Error("offline")]).fetchFn, nowRef: { t: T0 } });
    const drops = [];
    const errs = [];
    const c = createClient(makeOptions({
      retryBudgetMs: 10000, retrySafetyMarginMs: 2000,
      onQueueDrop: (e) => drops.push(e.messageId), onError: (p, e) => errs.push([p.code, e]),
    }), box.env);
    await tick();
    await tick();
    await c.track("ev", {}, { messageId: "exp1" });
    const r1 = await c.flush();
    assert.equal(r1.ambiguous, 1);
    const rec = idbRecords(factory).find((r) => r.messageId === "exp1");
    assert.equal(rec.firstAttemptAt, T0, "firstAttemptAt stamped before network");
    assert.equal(rec.attempts, 1);

    box.nowRef.t = T0 - 60000; // clock rollback must not extend the deadline
    const rolled = await c.flush();
    assert.equal(rolled.ambiguous, 0);
    assert.equal(rolled.deferred, 1);
    assert.equal(idbRecords(factory).find((r) => r.messageId === "exp1").firstAttemptAt, T0);

    box.nowRef.t = T0 + 8000; // exactly firstAttemptAt + budget - margin
    const expired = await c.flush();
    assert.equal(expired.sent, 0);
    assert.equal(expired.ambiguous, 0);
    assert.equal(idbRecords(factory).length, 0);
    assert.equal(c.droppedCount, 1);
    assert.deepEqual(drops, ["exp1"]);
    assert.ok(errs.some(([code, env]) => code === "retry_budget_exhausted" && !env), "budget expiry surfaced without raw envelope");
  }

  // Clock HWM is persisted so reload with a rolled-back clock does not defer/retry early.
  {
    const factory = new FakeIndexedDBFactory();
    const nowRef = { t: T0 };
    const down = fakeFetch([new Error("offline")]);
    const boxA = fakeEnv({ indexedDB: factory, fetchFn: down.fetchFn, nowRef });
    const a = createClient(makeOptions(), boxA.env);
    await tick();
    await tick();
    await a.track("ev", {}, { messageId: "hwm1" });
    await a.flush(); // first attempt at T0, nextRetryAt T0+1000, hwm T0
    nowRef.t = T0 + 10000;
    await a.track("ev", {}, { messageId: "hwm2" }); // persists nowHwm > T0
    assert.equal(idbMeta(factory)["meta:nowHwm"], T0 + 10000);

    const up = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
    const boxB = fakeEnv({ indexedDB: factory, fetchFn: up.fetchFn, nowRef: { t: T0 + 500 } });
    const b = createClient(makeOptions(), boxB.env);
    const r = await b.flush();
    assert.equal(r.sent, 2, "persisted HWM keeps retry schedule valid after clock rollback");
    assert.deepEqual(up.calls[0].body.batch.map((e) => e.messageId), ["hwm1", "hwm2"]);
  }
});

test("consent revocation at flush blocks matching queued rows and identify dependents", async () => {
  const f = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
  const errs = [];
  const box = fakeEnv({ fetchFn: f.fetchFn });
  const c = createClient(makeOptions({ onError: (p, env) => errs.push([p.code, env?.messageId]) }), box.env);
  await c.consent({ grants: [
    { channel: "email", purpose: "marketing", status: "granted" },
    { channel: "email", purpose: "analytics", status: "granted" },
  ] });
  await c.track("kept", {}, { messageId: "k1", purpose: "analytics" });
  await c.track("revoked", {}, { messageId: "k2", purpose: "marketing" });
  await c.consent({ grants: [
    { channel: "email", purpose: "analytics", status: "granted" },
    { channel: "email", purpose: "marketing", status: "revoked" },
  ] });
  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.equal(r.blocked, 1);
  assert.deepEqual(f.calls[0].body.batch.map((e) => e.messageId), ["k1"]);
  assert.ok(errs.some(([code, id]) => code === "consent_revoked" && id === "k2"));
  assert.deepEqual(storedQueueV2(box.storage), []);
  assert.equal((await c.track("new", {}, { messageId: "k3", purpose: "marketing" })).reason, "consent_denied");
  assert.equal((await c.track("new", {}, { messageId: "k4", purpose: "analytics" })).queued, true);

  // Revoked identify removes held dependents and never puts them on the wire.
  const f2 = fakeFetch([]);
  const box2 = fakeEnv({ fetchFn: f2.fetchFn });
  const c2 = createClient(makeOptions(), box2.env);
  await c2.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
  await c2.identify("u_gone", {}, { messageId: "id_gone", purpose: "marketing" });
  await c2.track("held_after_identify", {}, { messageId: "held1" });
  await c2.consent({ grants: [{ channel: "email", purpose: "marketing", status: "revoked" }] });
  const r2 = await c2.flush();
  assert.equal(r2.sent, 0);
  assert.equal(r2.blocked, 2);
  assert.equal(f2.calls.length, 0);
  assert.deepEqual(storedQueueV2(box2.storage), []);
});

test("consent storage failure/corruption fails closed; concurrent revocation is not overwritten", async () => {
  // Persistence failure: negative result and session stays closed.
  {
    const factory = new FakeIndexedDBFactory();
    factory.failWrites = (op, store, args) => (op.type === "put" && args?.value?.k === "kv:consent" ? "QuotaExceededError" : false);
    const errs = [];
    const box = fakeEnv({ indexedDB: factory, fetchFn: fakeFetch([]).fetchFn });
    const c = createClient(makeOptions({ onError: (p) => errs.push(p.code) }), box.env);
    await tick();
    await tick();
    const res = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    assert.equal(res.queued, false);
    assert.equal(res.reason, "storage_failed");
    assert.equal(res.serverSync, "requires_backend");
    assert.equal((await c.track("ev", {})).reason, "consent_denied", "gate stays closed after policy write failure");
    factory.failWrites = () => false;
    const again = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    assert.equal(again.queued, false, "session fail-closed is not lifted by a later write");
    assert.equal(again.reason, "storage_failed");
  }

  // Corrupt stored consent is reported and blocks this session.
  {
    const storage = new MemoryStorage();
    storage.setItem("openengage:consent:v2", "{not json");
    const errs = [];
    const box = fakeEnv({ storage, fetchFn: fakeFetch([]).fetchFn });
    const c = createClient(makeOptions({ onError: (p) => errs.push(p.code) }), box.env);
    await tick();
    assert.ok(errs.includes("storage_corrupt"));
    assert.equal((await c.track("ev", {})).reason, "consent_denied");
    const res = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    assert.equal(res.reason, "storage_failed");
  }

  // Concurrent tab revocation between read and write: stale grant is rejected.
  {
    const storage = new MemoryStorage();
    const origGet = storage.getItem.bind(storage);
    let armed = false;
    let sawConsentRead = false;
    storage.getItem = (k) => {
      if (armed && k === "openengage:consent:v2") {
        sawConsentRead = true;
        return origGet(k);
      }
      if (armed && sawConsentRead && k === "openengage:meta:v2") {
        armed = false;
        sawConsentRead = false;
        const meta = JSON.parse(origGet(k) || "{}");
        meta.consentVersion = 2;
        storage.setItem(k, JSON.stringify(meta));
        storage.setItem("openengage:consent:v2", JSON.stringify({
          v: 2,
          grants: [{ channel: "email", purpose: "marketing", status: "revoked" }],
        }));
        return storage.setItem ? origGet(k) : null;
      }
      return origGet(k);
    };
    const box = fakeEnv({ storage, fetchFn: fakeFetch([]).fetchFn });
    const c = createClient(makeOptions(), box.env);
    await tick();
    const first = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    assert.equal(first.queued, true);
    armed = true;
    const stale = await c.consent({ grants: [
      { channel: "email", purpose: "marketing", status: "granted" },
      { channel: "email", purpose: "analytics", status: "granted" },
    ] });
    assert.equal(stale.queued, false);
    assert.equal(stale.reason, "stale_consent");
    const kept = JSON.parse(storage.getItem("openengage:consent:v2"));
    assert.deepEqual(kept, { v: 2, grants: [{ channel: "email", purpose: "marketing", status: "revoked" }] });
    assert.equal((await c.track("ev", {}, { purpose: "marketing" })).reason, "consent_denied");
  }
});

test("reset isolates identity/epoch, preserves revocations, and old identify rejection cannot drop new user rows", async () => {
  {
    const f = fakeFetch([new Error("offline")]);
    const box = fakeEnv({ fetchFn: f.fetchFn });
    const c = createClient(makeOptions(), box.env);
    await c.consent({ grants: [
      { channel: "email", purpose: "marketing", status: "granted" },
      { channel: "email", purpose: "analytics", status: "revoked" },
    ] });
    await c.identify("old_user", {}, { messageId: "o_id" });
    await c.track("old_ev", {}, { messageId: "o_t" });
    const oldAnon = box.storage.getItem("openengage:anonymous_id:v2");
    await c.reset();
    const storedConsent = JSON.parse(box.storage.getItem("openengage:consent:v2"));
    assert.deepEqual(storedConsent.grants, [{ channel: "email", purpose: "analytics", status: "revoked" }], "grant dropped, revocation kept");
    assert.equal((await c.track("new_ev", {}, { messageId: "n_t" })).reason, "consent_denied");
    await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    const qOld = storedQueueV2(box.storage);
    assert.deepEqual(qOld.map((r) => r.messageId), ["o_id", "o_t"]);
    assert.equal(qOld[1].userId, "old_user");
    assert.equal(qOld[1].epoch, 0);
    const newAnon = box.storage.getItem("openengage:anonymous_id:v2");
    assert.notEqual(newAnon, oldAnon);
    await c.identify("new_user", {}, { messageId: "n_id" });
    await c.track("new_ev", {}, { messageId: "n_t2" });
    const qNew = storedQueueV2(box.storage);
    const byId = Object.fromEntries(qNew.map((r) => [r.messageId, JSON.parse(r.envelopeJson)]));
    assert.equal(byId.o_t.userId, "old_user");
    assert.equal(byId.o_t.anonymousId, oldAnon);
    assert.equal(byId.n_t2.userId, "new_user");
    assert.equal(byId.n_t2.anonymousId, newAnon);
    assert.equal(qNew.find((r) => r.messageId === "n_t2").epoch, 1);
  }

  {
    let n = 0;
    const f = fakeFetch((call) => {
      n += 1;
      if (n === 1) throw new Error("offline during reset flush");
      if (n === 2) return { status: 400, body: problemBody("invalid_payload", 400) };
      const ids = call.body.batch.map((e) => e.messageId);
      return batch202v2({ ids });
    });
    const box = fakeEnv({ fetchFn: f.fetchFn, nowRef: { t: T0 } });
    const c = createClient(makeOptions(), box.env);
    await c.identify("old_user", {}, { messageId: "old_id" });
    await c.track("old_ev", {}, { messageId: "old_t" });
    await c.reset(); // offline best-effort flush leaves old rows
    await c.identify("new_user", {}, { messageId: "new_id" });
    await c.track("new_ev", {}, { messageId: "new_t" });
    box.nowRef.t += 1000;
    const r1 = await c.flush(); // old identify rejected 400, old held track dropped
    assert.equal(r1.rejected, 2);
    const remaining = storedQueueV2(box.storage);
    assert.deepEqual(remaining.map((r) => r.messageId), ["new_id", "new_t"], "old failure must not drop new epoch rows");
    for (let i = 0; i < 3 && storedQueueV2(box.storage).length > 0; i++) await c.flush();
    const sent = f.calls.slice(2).flatMap((call) => call.body.batch);
    assert.deepEqual(sent.map((e) => e.messageId), ["new_id", "new_t"]);
    assert.equal(sent[0].userId, "new_user");
    assert.equal(sent[1].userId, "new_user");
    assert.ok(sent.every((e) => e.messageId !== "old_t"), "old held record never went on the wire");
  }
});

test("legacy v1 migration: off by default/ambiguous, explicit mapping verifies before removal, marker prevents re-import", async () => {
  // Default off and ambiguous target never touch legacy keys.
  for (const opts of [{}, { migrateLegacy: true }, { sourceNamespace: "app", migrateLegacy: "other" }]) {
    const storage = new MemoryStorage();
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([legacyEnvelope("leg1")]));
    storage.setItem(IDENTITY_KEY, JSON.stringify({ userId: "legacy_user", traits: {} }));
    storage.setItem(ANON_KEY, "anon_legacy");
    storage.setItem(CONSENT_KEY, JSON.stringify({ v: 1, grants: [{ channel: "email", purpose: "marketing", status: "granted" }] }));
    const f = fakeFetch([]);
    const box = fakeEnv({ storage, fetchFn: f.fetchFn });
    const c = createClient(makeOptions(opts), box.env);
    await tick();
    const r = await c.flush();
    assert.equal(r.sent, 0);
    assert.equal(f.calls.length, 0, "ambiguous legacy target must not auto-send");
    assert.ok(storage.getItem(LEGACY_QUEUE_KEY), "legacy key untouched");
  }

  // Explicit namespace mapping migrates on IndexedDB, verifies, removes old queue, keeps marker.
  {
    const factory = new FakeIndexedDBFactory();
    const storage = new MemoryStorage();
    const env1 = legacyEnvelope("leg1");
    const env2 = legacyEnvelope("leg2", { type: "identify", userId: "legacy_user", traits: { plan: "old" }, event: undefined, properties: undefined });
    delete env2.event; delete env2.properties;
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([env1, env2]));
    storage.setItem(IDENTITY_KEY, JSON.stringify({ userId: "legacy_user", traits: { plan: "old" } }));
    storage.setItem(ANON_KEY, "anon_legacy");
    storage.setItem(CONSENT_KEY, JSON.stringify({ v: 1, grants: [{ channel: "email", purpose: "marketing", status: "granted" }] }));
    const f = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
    const box = fakeEnv({ storage, indexedDB: factory, fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: "app" }), box.env);
    await c.flush();
    assert.equal(storage.getItem(LEGACY_QUEUE_KEY), null, "legacy queue removed after verified import");
    assert.equal(storage.getItem(IDENTITY_KEY), null);
    assert.equal(storage.getItem(ANON_KEY), null);
    assert.equal(storage.getItem(CONSENT_KEY), null);
    assert.equal(idbMeta(factory)["meta:migratedV1"].count, 2);
    assert.equal(idbMeta(factory)["meta:migratedV1"].sourceNamespace, "app");
    assert.deepEqual(f.calls[0].body.batch.map((e) => e.messageId), ["leg1", "leg2"]);
    assert.deepEqual(f.calls[0].body.batch[0].properties, { id: "leg1" });
    assert.equal(f.calls[0].body.batch[0].anonymousId, "anon_legacy");
    assert.equal(f.calls[0].body.batch[1].userId, "legacy_user");

    // A later legacy v1 writer is not re-imported because the marker persists.
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([legacyEnvelope("leg3")]));
    const f2 = fakeFetch([]);
    const box2 = fakeEnv({ storage, indexedDB: factory, fetchFn: f2.fetchFn });
    const c2 = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true }), box2.env);
    const r2 = await c2.flush();
    assert.equal(r2.sent, 0);
    assert.equal(f2.calls.length, 0);
    assert.ok(storage.getItem(LEGACY_QUEUE_KEY), "v1 key stays for old writer but is not re-imported");
  }

  // Another carrier's active claim blocks migration; expiry allows it.
  {
    const factory = new FakeIndexedDBFactory();
    const storage = new MemoryStorage();
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([legacyEnvelope("claim1")]));
    const seed = createClient(makeOptions({ sourceNamespace: "app" }), fakeEnv({ storage, indexedDB: factory, fetchFn: fakeFetch([]).fetchFn, nowRef: { t: T0 } }).env);
    await tick();
    await tick();
    await seed._store.setMeta("migrationV1Claim", { owner: "other_tab:mig", expiresAt: T0 + 10000 });
    const f = fakeFetch([batch202v2({ ids: ["claim1"] })]);
    const box = fakeEnv({ storage, indexedDB: factory, fetchFn: f.fetchFn, nowRef: { t: T0 } });
    const blocked = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true }), box.env);
    await blocked.flush();
    assert.equal(f.calls.length, 0, "claimed migration is not double-carried");
    assert.ok(storage.getItem(LEGACY_QUEUE_KEY));
    const f2 = fakeFetch([batch202v2({ ids: ["claim1"] })]);
    const box2 = fakeEnv({ storage, indexedDB: factory, fetchFn: f2.fetchFn, nowRef: { t: T0 + 11000 } });
    const later = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true }), box2.env);
    const r = await later.flush();
    assert.equal(r.sent, 1);
    assert.deepEqual(f2.calls[0].body.batch.map((e) => e.messageId), ["claim1"]);
  }
});

test("legacy migration rolls back on verification failure, old-writer change, and salvages corrupt entries", async () => {
  // Old writer changes the legacy key during import -> no partial migration, key untouched.
  {
    const storage = new MemoryStorage();
    const origGet = storage.getItem.bind(storage);
    let reads = 0;
    storage.getItem = (k) => {
      if (k === LEGACY_QUEUE_KEY) {
        reads += 1;
        if (reads === 1) return origGet(k);
        if (reads === 2) {
          const parsed = JSON.parse(origGet(k));
          parsed.push(legacyEnvelope("late"));
          const changed = JSON.stringify(parsed);
          storage.setItem(k, changed);
          return changed; // simulate old writer changing storage under us
        }
        return origGet(k);
      }
      return origGet(k);
    };
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([legacyEnvelope("old")]));
    const errs = [];
    const f = fakeFetch([]);
    const box = fakeEnv({ storage, fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true, onError: (p) => errs.push(p.code) }), box.env);
    await tick();
    await tick();
    assert.deepEqual(storedQueueV2(storage, "openengage:app"), [], "no queue rows on failed migration");
    assert.equal(storage.getItem("openengage:app:identity:v2"), null, "kv rolled back");
    assert.ok(storage.getItem(LEGACY_QUEUE_KEY), "legacy queue left for retry");
    const metaAfter = JSON.parse(storage.getItem("openengage:app:meta:v2") || "{}");
    assert.equal(metaAfter.migratedV1, undefined);
    assert.equal(metaAfter.migrationV1Claim, undefined);
    assert.equal(f.calls.length, 0);
  }

  // Verification mismatch (storage dropped a row) rolls back and reports storage_corrupt.
  {
    const storage = new MemoryStorage();
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([legacyEnvelope("v1"), legacyEnvelope("v2")]));
    const origSet = storage.setItem.bind(storage);
    let tampered = false;
    storage.setItem = (k, v) => {
      if (k === "openengage:app:queue:v2" && !tampered) {
        tampered = true;
        const rows = JSON.parse(v);
        return origSet(k, JSON.stringify(rows.slice(0, 1)));
      }
      return origSet(k, v);
    };
    const errs = [];
    const f = fakeFetch([]);
    const box = fakeEnv({ storage, fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true, onError: (p) => errs.push(p.code) }), box.env);
    await c.flush();
    assert.ok(errs.includes("storage_corrupt"), "verification failure reported");
    assert.ok(storage.getItem(LEGACY_QUEUE_KEY), "legacy queue left untouched");
    assert.equal(JSON.parse(storage.getItem("openengage:app:queue:v2") || "[]").length, 0, "partial v2 rows removed");
    assert.equal(f.calls.length, 0);
  }

  // Corrupt/duplicate legacy entries salvage valid ones and report once; verified count updates marker.
  {
    const storage = new MemoryStorage();
    storage.setItem(LEGACY_QUEUE_KEY, JSON.stringify([
      legacyEnvelope("sal1"),
      { type: "bogus", messageId: "bogus" },
      legacyEnvelope("sal1"),
      legacyEnvelope("sal2"),
    ]));
    const errs = [];
    const f = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
    const box = fakeEnv({ storage, fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ sourceNamespace: "app", migrateLegacy: true, onError: (p) => errs.push(p.code) }), box.env);
    const r = await c.flush();
    assert.ok(errs.includes("storage_corrupt"));
    assert.equal(r.sent, 2);
    assert.deepEqual(f.calls[0].body.batch.map((e) => e.messageId), ["sal1", "sal2"]);
    assert.equal(storage.getItem(LEGACY_QUEUE_KEY), null);
  }
});

test("immutable envelope snapshot, idempotent same-ID ack, id_conflict, callbacks throwing, reject policy", async () => {
  const f = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
  const errs = [];
  const box = fakeEnv({ fetchFn: f.fetchFn });
  const c = createClient(makeOptions({ onError: () => { throw new Error("host onError"); } }), box.env);

  const props = { nested: { a: 1 } };
  const ctx = { custom: { n: 1 } };
  const p = c.track("ev", props, { messageId: "imm1", context: ctx });
  props.nested.a = 2;
  ctx.custom.n = 2;
  const ack = await p;
  assert.equal(ack.queued, true);

  const dup = await c.track("ev", { nested: { a: 1 } }, { messageId: "imm1", context: { custom: { n: 1 } }, timestamp: JSON.parse(storedQueueV2(box.storage)[0].envelopeJson).timestamp });
  assert.equal(dup.queued, true, "same ID + same envelope returns existing ack");
  const conflict = await c.track("ev", { nested: { a: 9 } }, { messageId: "imm1" });
  assert.equal(conflict.queued, false);
  assert.equal(conflict.reason, "id_conflict");
  assert.equal(storedQueueV2(box.storage).length, 1);

  const r = await c.flush();
  assert.equal(r.sent, 1);
  assert.deepEqual(f.calls[0].body.batch[0].properties, { nested: { a: 1 } }, "stored payload is call-time snapshot");
  assert.equal(f.calls[0].body.batch[0].context.custom.n, 1, "context is call-time snapshot");

  // Throwing onQueueDrop does not corrupt caps/droppedCount.
  const f2 = fakeFetch([]);
  const dropped = [];
  const box2 = fakeEnv({ fetchFn: f2.fetchFn });
  const c2 = createClient(makeOptions({
    maxQueueEvents: 2,
    onQueueDrop: (e) => { dropped.push(e.messageId); throw new Error("host onQueueDrop"); },
  }), box2.env);
  for (const id of ["x1", "x2", "x3"]) await c2.track("ev", {}, { messageId: id });
  assert.equal(c2.droppedCount, 1);
  assert.deepEqual(storedQueueV2(box2.storage).map((r) => r.messageId), ["x2", "x3"]);

  // queueFullPolicy reject: explicit queue_full, no eviction.
  const box3 = fakeEnv({ fetchFn: fakeFetch([]).fetchFn });
  const evict = [];
  const c3 = createClient(makeOptions({ maxQueueEvents: 1, queueFullPolicy: "reject", onQueueDrop: (e) => evict.push(e.messageId) }), box3.env);
  await c3.track("ev", {}, { messageId: "q1" });
  const full = await c3.track("ev", {}, { messageId: "q2" });
  assert.equal(full.queued, false);
  assert.equal(full.reason, "queue_full");
  assert.deepEqual(evict, []);
  assert.deepEqual(storedQueueV2(box3.storage).map((r) => r.messageId), ["q1"]);
});

test("persist:false, shutdown, unsupported backend operations, and consent serverSync contract", async () => {
  // persist:false memory-only ack is explicit and lost on reload.
  {
    const storage = new MemoryStorage();
    const f = fakeFetch([batch202v2({ ids: ["mem1"] })]);
    const box = fakeEnv({ storage, fetchFn: f.fetchFn });
    const c = createClient(makeOptions({ persist: false }), box.env);
    await tick();
    const ack = await c.track("ev", {}, { messageId: "mem1" });
    assert.deepEqual(ack, { queued: true, messageId: "mem1", durable: false });
    assert.equal(c.storageState.backend, "memory");
    const f2 = fakeFetch([]);
    const c2 = createClient(makeOptions({ persist: false }), fakeEnv({ storage, fetchFn: f2.fetchFn }).env);
    assert.equal((await c2.flush()).sent, 0);
  }

  // shutdown stops acceptance and leaves the queue durable for the next client.
  {
    const storage = new MemoryStorage();
    const down = fakeFetch([]);
    const box = fakeEnv({ storage, fetchFn: down.fetchFn });
    const c = createClient(makeOptions(), box.env);
    await c.track("ev", {}, { messageId: "sd1" });
    await c.shutdown(100);
    assert.equal((await c.track("ev", {}, { messageId: "sd2" })).reason, "shutdown");
    assert.equal((await c.consent({ grants: [] })).reason, "shutdown");
    assert.equal(storedQueueV2(storage).length, 1);
    const up = fakeFetch((call) => batch202v2({ ids: call.body.batch.map((e) => e.messageId) }));
    const c2 = createClient(makeOptions(), fakeEnv({ storage, fetchFn: up.fetchFn }).env);
    const r = await c2.flush();
    assert.equal(r.sent, 1);
  }

  // Unsupported user-bound/admin operations never hit the network.
  {
    const f = fakeFetch([]);
    const box = fakeEnv({ fetchFn: f.fetchFn });
    const c = createClient(makeOptions(), box.env);
    for (const method of ["registerDevice", "unregisterDevice", "deleteDevice", "listInAppMessages", "markInAppRead", "trackEngagement", "engagementSummary"]) {
      const res = await c[method]();
      assert.deepEqual(res, { queued: false, ok: false, reason: "requires_backend", requires_backend: true }, method);
    }
    const grant = await c.consent({ grants: [{ channel: "email", purpose: "marketing", status: "granted" }] });
    assert.deepEqual(grant, { queued: true, local: true, serverSync: "requires_backend" });
    assert.equal(f.calls.length, 0, "no direct privileged endpoints called");
  }
});

test("401/403 auth pause preserves rows/messageIds, reports safe Problem once, resumes only on credential change", async () => {
  for (const status of [401, 403]) {
    for (const backend of ["localstorage", "memory", "indexeddb"]) {
      const storage = new MemoryStorage();
      const factory = backend === "indexeddb" ? new FakeIndexedDBFactory() : undefined;
      const nowRef = { t: T0 };
      let allow = false;
      const callIds = [];
      async function fetchFn(url, init) {
        const body = JSON.parse(init.body);
        callIds.push(body.batch.map((e) => e.messageId));
        if (!allow) {
          const code = status === 401 ? "invalid_api_key" : "insufficient_scope";
          return {
            status, headers: new Headers(),
            text: async () => JSON.stringify(problemBody(code, status, "server-detail-must-not-leak")),
          };
        }
        const ids = body.batch.map((e) => e.messageId);
        return { status: 202, headers: new Headers(), text: async () => JSON.stringify(batch202v2({ ids }).body) };
      }
      const errs = [];
      const opts = makeOptions({
        writeKey: "oe_old_key", persist: backend !== "memory",
        retryBudgetMs: 5000, retrySafetyMarginMs: 0,
        onError: (p, env) => errs.push([p, env]),
      });
      const env = fakeEnv({ storage, indexedDB: factory, fetchFn, nowRef }).env;
      const c = createClient(opts, env);
      await c.track("ev", {}, { messageId: "ap1" });
      await c.track("ev", {}, { messageId: "ap2" });
      const r1 = await c.flush();
      assert.equal(r1.sent, 0, `${backend}/${status}: not sent`);
      assert.equal(r1.rejected, 0, `${backend}/${status}: not rejected`);
      assert.equal(r1.ambiguous, 0, `${backend}/${status}: not ambiguous`);
      assert.equal(r1.deferred, 2, `${backend}/${status}: deferred count honest`);
      assert.equal(errs.length, 1, `${backend}/${status}: one safe problem`);
      const [prob, probEnv] = errs[0];
      assert.equal(probEnv, null, `${backend}/${status}: no envelope passed`);
      assert.equal(prob.status, status);
      assert.equal(prob.code, status === 401 ? "invalid_api_key" : "insufficient_scope");
      const problemText = JSON.stringify(prob);
      assert.ok(!problemText.includes("ap1") && !problemText.includes("ap2") && !problemText.includes("server-detail-must-not-leak"), `${backend}/${status}: code/count only problem`);

      const rows = () => (backend === "indexeddb" ? idbRecords(factory) : backend === "localstorage" ? storedQueueV2(storage) : null);
      const queueRows = rows();
      if (queueRows) {
        assert.deepEqual(queueRows.map((r) => r.messageId), ["ap1", "ap2"], `${backend}/${status}: rows and ids preserved`);
        assert.ok(queueRows.every((r) => r.firstAttemptAt == null && (r.attempts || 0) === 0), `${backend}/${status}: attempt/budget not consumed`);
      }

      const callsAtPause = callIds.length;
      nowRef.t += 60000; // beyond retryBudgetMs: paused rows must not expire or hot-loop
      const r2 = await c.flush();
      assert.equal(callIds.length, callsAtPause, `${backend}/${status}: repeated flush sends nothing`);
      assert.equal(r2.rejected, 0);
      assert.equal(r2.deferred, 2);
      assert.equal(errs.length, 1, `${backend}/${status}: still reported once`);

      if (backend !== "memory") {
        const reloadErrs = [];
        const cReload = createClient(makeOptions({
          writeKey: "oe_old_key", retryBudgetMs: 5000, retrySafetyMarginMs: 0,
          onError: (p, env) => reloadErrs.push([p, env]),
        }), fakeEnv({ storage, indexedDB: factory, fetchFn, nowRef }).env);
        const rReload = await cReload.flush();
        assert.equal(callIds.length, callsAtPause, `${backend}/${status}: reloaded same fingerprint stays paused`);
        assert.equal(rReload.deferred, 2);
        assert.equal(reloadErrs.length, 0, `${backend}/${status}: persisted pause not re-reported`);
        if (rows()) assert.deepEqual(rows().map((r) => r.messageId), ["ap1", "ap2"], `${backend}/${status}: rows survive reload`);
      }

      allow = true;
      let resumed;
      if (backend === "memory") {
        c.writeKey = "oe_new_key";
        resumed = c;
      } else {
        resumed = createClient(makeOptions({ writeKey: "oe_new_key", retryBudgetMs: 5000, retrySafetyMarginMs: 0 }), fakeEnv({ storage, indexedDB: factory, fetchFn, nowRef }).env);
      }
      const r3 = await resumed.flush();
      assert.equal(r3.sent, 2, `${backend}/${status}: changed fingerprint resumes paused rows`);
      assert.deepEqual(callIds[callIds.length - 1], ["ap1", "ap2"], `${backend}/${status}: same messageIds resent`);
      assert.equal(r3.rejected, 0);
      if (rows()) assert.deepEqual(rows(), [], `${backend}/${status}: settled after accepted receipt`);
    }
  }
});

test("auth pause metadata is shared across tabs and cleared for a rotated credential", async () => {
  const storage = new MemoryStorage();
  const nowRef = { t: T0 };
  let allow = false;
  const calls = [];
  async function fetchFn(url, init) {
    const body = JSON.parse(init.body);
    calls.push(body.batch.map((e) => e.messageId));
    if (!allow) {
      return { status: 401, headers: new Headers(), text: async () => JSON.stringify(problemBody("invalid_api_key", 401)) };
    }
    return { status: 202, headers: new Headers(), text: async () => JSON.stringify(batch202v2({ ids: body.batch.map((e) => e.messageId) }).body) };
  }
  const opts = makeOptions({ writeKey: "oe_tab_key" });
  const a = createClient(opts, fakeEnv({ storage, fetchFn, nowRef }).env);
  const b = createClient(opts, fakeEnv({ storage, fetchFn, nowRef }).env);
  await a.track("ev", {}, { messageId: "mt1" });
  const rA = await a.flush();
  assert.equal(rA.deferred, 1);
  const before = calls.length;
  const rB = await b.flush();
  assert.equal(calls.length, before, "second tab sees persisted auth pause");
  assert.equal(rB.deferred, 1);
  assert.equal(rB.rejected, 0);
  allow = true;
  b.writeKey = "oe_tab_key_rotated";
  const rB2 = await b.flush();
  assert.equal(rB2.sent, 1);
  assert.deepEqual(calls[calls.length - 1], ["mt1"]);
});

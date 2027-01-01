import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  backoffDelayMs, createClient, parseRetryAfterSeconds, validateReceipt202,
} from "../src/index.js";
import { fakeEnv, fakeFetch, makeOptions, MemoryStorage } from "./helpers.mjs";

const vector = (name) => JSON.parse(
  readFileSync(new URL(`../../conformance/${name}`, import.meta.url), "utf8"),
);
const queueIds = (storage) => JSON.parse(storage.getItem("openengage:queue:v2") || "[]")
  .map((r) => r.messageId);

test("conformance: retry/backoff/jitter and Retry-After vectors", () => {
  const v = vector("backoff.json");
  for (const c of v.delay) {
    assert.equal(backoffDelayMs(c.attempt, 0), c.minMs, `attempt ${c.attempt} floor`);
    assert.equal(backoffDelayMs(c.attempt, v.jitterMs.max), c.maxMs, `attempt ${c.attempt} cap`);
    assert.ok(backoffDelayMs(c.attempt, 50) >= c.minMs && backoffDelayMs(c.attempt, 50) <= c.maxMs);
  }
  for (const c of v.jitterCases) {
    assert.equal(backoffDelayMs(c.attempt, c.jitterMs), c.delayMs);
  }
  for (const c of v.retryAfter) {
    assert.equal(parseRetryAfterSeconds(c.header), c.delaySeconds, `header ${c.header}`);
  }
});

test("conformance: receipt validation vectors", () => {
  const v = vector("receipts.json");
  for (const c of v.cases) {
    const envelopes = c.submitted.map((id) => ({ type: "track", messageId: id }));
    const result = validateReceipt202(c.response, envelopes);
    assert.equal(result.ok, c.valid, c.name);
    if (!c.valid) continue;
    assert.equal(result.v2, c.version === 2, c.name);
    if (c.version !== 2) continue;
    if (c.statuses) {
      assert.equal(result.statuses.length, c.statuses.length, c.name);
      c.statuses.forEach((expected, i) => {
        assert.equal(result.statuses[i].status, expected.status, `${c.name} status ${i}`);
        assert.equal(result.statuses[i].code, expected.code, `${c.name} code ${i}`);
      });
    }
  }
});

test("conformance: stable messageId across retry and restart", async () => {
  const v = vector("ids.json");
  const { retries, restart } = v;

  let n = 0;
  const retryFetch = fakeFetch(() => (++n === 1
    ? retries.transientResponse
    : { status: retries.receiptStatus, body: retries.receipt }));
  const retryEnv = fakeEnv({ fetchFn: retryFetch.fetchFn });
  const retryClient = createClient(makeOptions(), retryEnv.env);
  await retryClient.track(retries.event, retries.properties, { messageId: retries.messageId });
  const first = await retryClient.flush();
  assert.equal(first.sent, 0);
  retryEnv.nowRef.t += retries.retryAfterMs;
  const second = await retryClient.flush();
  assert.equal(second.sent, retries.expectedSent);
  assert.deepEqual(
    retryFetch.calls.map((c) => c.body.batch[0].messageId),
    retries.expectedWireMessageIds,
  );
  assert.deepEqual(queueIds(retryEnv.storage), []);

  const storage = new MemoryStorage();
  const offline = fakeFetch([new Error("offline")]);
  const down = fakeEnv({ storage, fetchFn: offline.fetchFn });
  const c1 = createClient(makeOptions(), down.env);
  await c1.track(restart.event, restart.properties, { messageId: restart.messageId });
  const downResult = await c1.flush();
  assert.equal(downResult.sent, 0);
  await c1.shutdown();
  assert.deepEqual(queueIds(storage), [restart.messageId]);

  const up = fakeFetch([{ status: restart.receiptStatus, body: restart.receipt }]);
  const back = fakeEnv({ storage, fetchFn: up.fetchFn, nowRef: { t: down.nowRef.t + restart.retryAfterMs } });
  const c2 = createClient(makeOptions(), back.env);
  const upResult = await c2.flush();
  assert.equal(upResult.sent, restart.expectedSent);
  assert.deepEqual(
    up.calls.map((c) => c.body.batch.map((e) => e.messageId)),
    [restart.expectedWireMessageIds],
  );
  assert.deepEqual(queueIds(storage), []);
});

test("conformance: buffer eviction and shutdown durability vectors", async () => {
  const v = vector("durability.json");
  const { eviction, shutdown } = v;
  const dropped = [];
  const evictFetch = fakeFetch([{ status: eviction.receiptStatus, body: eviction.receipt }]);
  const evictEnv = fakeEnv({ fetchFn: evictFetch.fetchFn });
  const evictClient = createClient(makeOptions({
    maxQueueEvents: eviction.maxEvents,
    maxQueueBytes: eviction.maxBytes,
    queueFullPolicy: v.policy.replace("_", "-"),
    onQueueDrop: (e) => dropped.push(e.messageId),
  }), evictEnv.env);
  for (const messageId of eviction.enqueue) {
    await evictClient.track("cap_event", {}, { messageId });
  }
  assert.deepEqual(dropped, eviction.dropped);
  assert.deepEqual(queueIds(evictEnv.storage), eviction.surviving);
  const evictResult = await evictClient.flush();
  assert.equal(evictResult.sent, eviction.surviving.length);
  assert.deepEqual(evictFetch.calls[0].body.batch.map((e) => e.messageId), eviction.surviving);

  const storage = new MemoryStorage();
  const downEnv = fakeEnv({ storage, fetchFn: fakeFetch([new Error("offline")]).fetchFn });
  const c1 = createClient(makeOptions(), downEnv.env);
  await c1.track(shutdown.event, shutdown.properties, { messageId: shutdown.messageId });
  await c1.flush();
  await c1.shutdown();
  const refused = await c1.track(shutdown.event, {}, { messageId: "after-shutdown" });
  assert.equal(refused.queued, false);
  assert.equal(refused.reason, shutdown.blockedReason);

  const upFetch = fakeFetch([{ status: shutdown.receiptStatus, body: shutdown.receipt }]);
  const upEnv = fakeEnv({ storage, fetchFn: upFetch.fetchFn, nowRef: { t: downEnv.nowRef.t + 2000 } });
  const c2 = createClient(makeOptions(), upEnv.env);
  const result = await c2.flush();
  assert.equal(result.sent, shutdown.expectedWireMessageIds.length);
  assert.deepEqual(
    upFetch.calls[0].body.batch.map((e) => e.messageId),
    shutdown.expectedWireMessageIds,
  );
});

import { test } from "node:test";
import assert from "node:assert/strict";
import { createClient } from "../src/index.js";
import * as sdk from "../src/index.js";
import { makeOptions } from "./helpers.mjs";

test("SSR inert: createClient with no DOM env resolves ssr ack, no throw", async () => {
  const c = createClient(makeOptions(), null);
  assert.deepEqual(await c.track("ev", {}), { queued: false, reason: "ssr" });
  assert.deepEqual(await c.identify("u_1", {}), { queued: false, reason: "ssr" });
  assert.deepEqual(await c.page("P", {}), { queued: false, reason: "ssr" });
  assert.deepEqual(await c.consent({ grants: [] }), { queued: false, reason: "ssr", serverSync: "requires_backend" });
  assert.deepEqual(await c.flush(), { sent: 0, duplicates: 0, rejected: 0, blocked: 0, deferred: 0, ambiguous: 0, errors: [] });
  assert.equal(c.droppedCount, 0);
  await c.reset();
});

test("module surface before init is inert (not_initialized), init in Node is SSR-inert", async () => {
  assert.deepEqual(await sdk.track("ev", {}), { queued: false, reason: "not_initialized" });
  const client = sdk.init(makeOptions());
  assert.deepEqual(await client.track("ev", {}), { queued: false, reason: "ssr" });
  assert.equal(sdk.init(makeOptions()), client, "init is idempotent, returns same client");
});

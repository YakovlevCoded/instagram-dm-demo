import assert from "node:assert/strict";
import { test } from "node:test";

test("driver smoke checks one reply one expiry and a duplicate without a burst", {
  timeout: 25000,
}, async () => {
  const { probe } = await import("../scripts/load.ts");
  const result = await probe();
  assert.equal(result.correct, true);
  assert.ok(result.maxSampleGapMs > 0);
  assert.ok(result.walBytes > 0);
  assert.ok(result.ackP95 !== null && result.ackP50 !== null && result.ackP50 <= result.ackP95);
  assert.ok(result.runP95 !== null && result.runP50 !== null && result.runP50 <= result.runP95);
  assert.equal(result.duplicates, 1);
  assert.deepEqual(
    result.accounts.map((a) => a.accepted),
    [2, 3],
  );
  assert.equal(result.started, 2);
  assert.equal(result.calls, 5);
  assert.equal(result.accepted, 5);
  assert.equal(result.successfulACKs, 4);
  assert.equal(result.errors, 0);
  assert.equal(result.remaining, 0);
  assert.equal(result.complete, 1);
  assert.equal(result.expired, 1);
});

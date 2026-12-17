import assert from "node:assert/strict";
import { test } from "node:test";
import { quantile, schedule, workers } from "../scripts/plan.ts";

test("load plan accepts only bounded local profiles", () => {
  for (const args of [
    [],
    ["--fake", "8"],
    ["--fake", "0"],
    ["--fake", "1", "https://example.org"],
    ["--remote", "4"],
  ])
    assert.throws(() => workers(args));
  assert.deepEqual(workers(["--fake", "all"]), [1, 2, 4]);
  assert.deepEqual(workers(["--fake", "2"]), [2]);
});
test("fixed load schedule counts bursts, duplicates, waiters and the hot account", () => {
  const plan = schedule();
  assert.equal(plan.length, 40);
  assert.equal(plan.filter((p) => p.duplicate).length, 8);
  assert.equal(plan.filter((p) => p.answer).length, 20);
  assert.equal(plan.filter((p) => p.at === 2000).length, 16);
  assert.ok(plan.filter((p) => p.account === "hot").length >= 24);
  assert.equal(quantile([9, 5, 1, 19], 0.95), 19);
  assert.equal(quantile([], 0.99), null);
});

test("short profile requires both expirations and completions before drain", async () => {
  const { drained } = await import("../scripts/plan.ts");
  assert.equal(drained({ acks: 68, pending: 0, complete: 20, expired: 0 }), false);
  assert.equal(drained({ acks: 68, pending: 1, complete: 20, expired: 20 }), false);
  assert.equal(drained({ acks: 68, pending: 0, complete: 20, expired: 20 }), true);
});

test("generator detects missing repeated and delayed launches", async () => {
  const { launches } = await import("../scripts/plan.ts");
  const plan = schedule().map(({ id, at }) => ({ id, at }));
  assert.deepEqual(launches(plan), {
    missed: 0,
    repeated: 0,
    first: 8,
    second: 16,
    burst: 16,
    valid: true,
  });
  assert.equal(launches(plan.slice(1)).missed, 1);
  assert.equal(launches([...plan, plan[0]]).valid, false);
  assert.equal(launches([...plan.slice(1), plan[1]]).repeated, 1);
  assert.equal(launches([...plan.slice(1), { id: plan[0].id, at: 251 }]).valid, false);
});

test("driver checks every account step and recipient even with matching totals", async () => {
  const { routes } = await import("../scripts/plan.ts");
  const expected = schedule().flatMap(({ id, account, person, answer }) =>
    (answer ? ["public", "prompt", "link"] : ["public", "prompt"]).map((step) => ({
      id,
      account,
      person,
      step,
    })),
  );
  assert.equal(routes(expected), true);
  assert.equal(routes([expected[1], ...expected.slice(1)]), false);
  for (const key of ["id", "account", "person", "step"])
    assert.equal(routes([{ ...expected[0], [key]: "switched" }, ...expected.slice(1)]), false);
});

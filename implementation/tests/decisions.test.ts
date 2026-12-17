import assert from "node:assert/strict";
import { test } from "node:test";
import { admit, kill } from "../src/engine.ts";
import { history } from "../src/history.ts";
import { local } from "../src/local.ts";
import { claim, sweep, tick } from "../src/worker.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";
import { effects, pool, release, rows, run, start, wait } from "./harness.ts";

test("publishing rejects duplicate aliases and unsupported routing fields", async () => {
  await assert.rejects(configure(pool, scope, 1, { ...config, variants: ["price", "price"] }));
  for (const extra of [{ post: "any" }, { catchAll: true }, { code: "run" }]) {
    await assert.rejects(configure(pool, scope, 1, { ...config, ...extra }));
  }
  assert.equal((await rows("select version from recipes")).length, 1);
  await configure(pool, scope, 1, { ...config, variants: ["prcing"] });
  const input = { ...comment(), text: "prcing" };
  assert.equal(await admit(pool, scope, input), "started");
  assert.equal(await admit(pool, scope, input), "duplicate");
  assert.equal((await effects()).length, 1);
});

test("history scopes the run and separates unknown from acceptance without private fields", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const event = comment();
  await admit(pool, scope, event);
  await admit(pool, scope, event);
  await tick(pool, fake.send);
  await release();
  fake.modes.push("lost");
  await tick(pool, fake.send);
  await admit(
    pool,
    scope,
    dm(undefined, "alice", fake.accepted.get(fake.calls[1].attemptId)?.message),
  );
  const { id } = await run();
  assert.equal(await history(pool, { ...scope, tenant: "other" }, id), undefined);
  assert.equal(await history(pool, { ...scope, account: "other" }, id), undefined);
  assert.deepEqual(await history(pool, scope, id), {
    version: 1,
    state: "prompt",
    events: [
      { kind: "comment", decision: "started" },
      { kind: "dm", decision: "parked" },
    ],
    steps: [
      { step: "public", state: "accepted", attempts: 1 },
      { step: "prompt", state: "unknown", attempts: 1 },
    ],
  });
  assert.equal(fake.calls.length, 2);
  assert.equal(fake.accepted.size, 2);
});

test("a quiet account sends while a hot account waits past its deadline", async (t) => {
  const quiet = { account: "quiet", tenant: "other" };
  await configure(pool, quiet, 0, config);
  const hotFake = await local(pool, scope, true);
  t.after(() => hotFake.close());
  const quietFake = await local(pool, quiet, true);
  t.after(() => quietFake.close());
  await start();
  hotFake.modes.push("429");
  await tick(pool, hotFake.send);
  await admit(pool, scope, comment("bob", "more"));
  await pool.query("update runs set deadline=0 where account=$1", [scope.account]);
  await admit(pool, quiet, comment());
  await tick(pool, quietFake.send);
  await sweep(pool);
  assert.equal(hotFake.calls.length, 1);
  assert.equal(hotFake.accepted.size, 0);
  assert.equal(quietFake.calls.length, 1);
  assert.equal(quietFake.accepted.size, 1);
  assert.equal((await rows("select * from runs where state='expired'")).length, 2);
  assert.equal((await rows("select * from runs where account='quiet'"))[0].state, "prompt");
  assert.equal((await rows("select * from effects where state='cancelled'")).length, 2);
});

for (const change of ["edit", "STOP", "disable"]) {
  test(`waiting run keeps its original link subject to ${change}`, async (t) => {
    const fake = await local(pool, scope, true);
    t.after(() => fake.close());
    await wait();
    await configure(pool, scope, 1, { ...config, link: "https://shop.example/plans" });
    await admit(pool, scope, dm(undefined, "alice", "msg"));
    await release();
    if (change === "STOP") await admit(pool, scope, dm("STOP"));
    if (change === "disable") await kill(pool, scope);
    await tick(pool, fake.send);
    const result = await run();
    assert.equal(result.version, 1);
    assert.equal(
      result.state,
      change === "edit" ? "complete" : change === "STOP" ? "stopped" : "killed",
    );
    assert.equal(fake.calls.length, change === "edit" ? 1 : 0);
    assert.equal(fake.accepted.size, change === "edit" ? 1 : 0);
    if (change === "edit") assert.ok(fake.calls[0].text === config.link);
    assert.equal(await claim(pool), undefined);
  });
}

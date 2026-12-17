import assert from "node:assert/strict";
import { test } from "node:test";
import { admit } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { authorize, claim, settle, tick } from "../src/worker.ts";
import { comment, dm, scope } from "./fixtures.ts";
import { effects, next, pool, release, rows, run, start } from "./harness.ts";

test("confirmed 429 honors seconds and HTTP dates without shortening the account pause", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await start();
  const until = new Date(Date.now() + 120000).toUTCString();
  for (const [i, header] of ["90000", until, "invalid", null].entries()) {
    if (i) await admit(pool, scope, comment(`visitor${i}`, `origin${i}`));
    const action = await next();
    fake.modes.push("429");
    fake.retryAfter.push(header);
    const before = Date.now();
    const reply = await fake.send(action);
    assert.equal(reply.kind, "retry");
    if (i === 0) assert.equal(reply.retryMs, 90000000);
    if (i === 1) assert.ok(reply.retryMs >= Date.parse(until) - Date.now());
    if (i >= 2) assert.equal(reply.retryMs, 0);
    if (i === 1) await pool.query("update connections set next_ms=$1", [before + 180000]);
    await settle(pool, action, reply);
    const due = Number((await rows("select next_ms from connections"))[0].next_ms);
    assert.ok(due >= before + [90000000, 180000, 250, 250][i]);
    if (i >= 2) assert.ok(due <= Date.now() + 349);
    if (i === 0) assert.equal((await run()).state, "failed");
    assert.equal(await claim(pool), undefined);
  }
  assert.equal(fake.calls.length, 4);
  assert.equal(fake.accepted.size, 0);
  assert.equal((await rows("select * from attempts where outcome='retry'")).length, 4);
});

test("an unproven 429 stays unknown and STOP cancels a confirmed retry", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await start();
  fake.modes.push("unproven", "429");
  await tick(pool, fake.send);
  assert.equal((await effects())[0].state, "unknown");
  await admit(pool, scope, comment("bob", "next"));
  await release();
  await tick(pool, fake.send);
  assert.equal(await admit(pool, scope, dm("STOP", "bob")), "stopped");
  await pool.query("update effects set due=0");
  await release();
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 2);
  assert.equal(fake.accepted.size, 0);
  assert.deepEqual((await effects()).map((r) => r.state).sort(), ["cancelled", "unknown"]);
  assert.equal((await rows("select * from attempts")).length, 2);
});

test("two blocked authorizations compete for the last account slot", {
  timeout: 8000,
}, async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await start();
  await admit(pool, scope, comment("bob", "next"));
  const a = await claim(pool),
    b = await claim(pool);
  assert.ok(a && b);
  const guard = await pool.connect();
  await guard.query("begin");
  await guard.query("select * from connections for update");
  const race = Promise.all([authorize(pool, a), authorize(pool, b)]);
  try {
    const until = Date.now() + 3000;
    while ((await rows("select pid from pg_stat_activity where wait_event_type='Lock'")).length < 2)
      assert.ok(Date.now() < until);
  } finally {
    await guard.query("commit");
    guard.release();
  }
  const results = await race;
  const action = results.find((r) => r);
  assert.ok(action);
  assert.equal(results.filter(Boolean).length, 1);
  await settle(pool, action, await fake.send(action));
  assert.equal(fake.calls.length, 1);
  assert.equal(fake.accepted.size, 1);
  assert.deepEqual(await rows("select outcome from attempts"), [{ outcome: "accepted" }]);
  assert.equal((await effects()).filter((row) => row.state === "accepted").length, 1);
});

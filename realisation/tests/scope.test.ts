import assert from "node:assert/strict";
import { test } from "node:test";
import { beginTransport } from "../src/dispatch.ts";
import { admit, kill } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { cleanup } from "../src/retention.ts";
import { authorize, claim, tick } from "../src/worker.ts";
import { comment, config, configure, scope } from "./fixtures.ts";
import { next, pool, rows, run, start } from "./harness.ts";

const other = { tenant: "second", account: "beta" };

async function blocked<T>(operation: () => Promise<T>, change: () => void) {
  const guard = await pool.connect();
  await guard.query("begin");
  await guard.query("select * from connections where account=$1 for update", [scope.account]);
  const result = operation();
  try {
    const end = Date.now() + 3000;
    while (!(await rows("select pid from pg_stat_activity where wait_event_type='Lock'")).length)
      assert.ok(Date.now() < end);
    change();
  } finally {
    await guard.query("commit");
    guard.release();
  }
  return result;
}

test("reusing an account object cannot authorize another tenant's comment", async (t) => {
  await configure(pool, other, 0, config);
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const shared = { ...scope, tenant: other.tenant };
  const pending = admit(pool, shared, comment());
  Object.assign(shared, other);
  await assert.rejects(pending, /Unknown connection/);
  await tick(pool, fake.send);
  assert.equal((await rows("select 1 from inbox")).length, 0);
  assert.equal((await rows("select 1 from effects")).length, 0);
  assert.equal(fake.calls.length, 0);
  assert.equal(fake.accepted.size, 0);
});

test("publication compares the original account version", async () => {
  await configure(pool, other, 0, config);
  await configure(pool, other, 1, config);
  const shared = { ...scope };
  const pending = configure(pool, shared, 2, config);
  Object.assign(shared, other);
  await assert.rejects(pending, /Version conflict/);
  assert.equal((await rows("select 1 from recipes")).length, 3);
});

test("revocation keeps the account locked at entry", async () => {
  await configure(pool, other, 0, config);
  await start();
  await admit(pool, other, comment());
  const shared = { ...scope };
  await blocked(
    () => kill(pool, shared),
    () => Object.assign(shared, other),
  );
  assert.deepEqual(
    await rows(
      "select account,enabled,state from connections join runs using(account) order by account",
    ),
    [
      { account: scope.account, enabled: false, state: "killed" },
      { account: other.account, enabled: true, state: "public" },
    ],
  );
});

test("cleanup cannot switch accounts while waiting for a lock", async () => {
  await configure(pool, other, 0, config);
  for (const owner of [scope, other]) await admit(pool, owner, { ...comment(), text: "" });
  await pool.query("update replay_keys set check_at=0");
  const shared = { ...scope };
  const result = await blocked(
    () => cleanup(pool, shared),
    () => Object.assign(shared, other),
  );
  assert.equal(result.history, 1);
  assert.deepEqual(await rows("select account from inbox"), [{ account: other.account }]);
});

test("a reassigned claim cannot redirect a pending authorization", async () => {
  await configure(pool, other, 0, config);
  await start();
  const first = await claim(pool);
  await admit(pool, other, comment());
  const second = await claim(pool);
  assert.ok(first && second);
  const action = await blocked(
    () => authorize(pool, first),
    () => Object.assign(first, second),
  );
  assert.equal(action?.account, scope.account);
  assert.deepEqual(await rows("select account from effects where state='sending'"), [
    { account: scope.account },
  ]);
});

test("handoff retains the original attempt during lock contention", async () => {
  await configure(pool, other, 0, config);
  await start();
  const first = await next();
  const original = first.attemptId;
  await admit(pool, other, comment());
  const second = await next();
  assert.equal(
    await blocked(
      () => beginTransport(pool, first),
      () => Object.assign(first, second),
    ),
    true,
  );
  assert.deepEqual(await rows("select id from attempts where handed_at is not null"), [
    { id: original },
  ]);
});

test("a loopback adapter keeps its initial account", async (t) => {
  await configure(pool, other, 0, config);
  const shared = { ...scope };
  const fake = await local(pool, shared, true);
  t.after(() => fake.close());
  Object.assign(shared, other);
  await fake.event(comment());
  await tick(pool, fake.send);
  assert.equal((await run()).account, scope.account);
  assert.equal((await run()).state, "prompt");
  assert.equal(fake.calls.length, 1);
  assert.equal(fake.accepted.size, 1);
});

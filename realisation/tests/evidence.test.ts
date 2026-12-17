import assert from "node:assert/strict";
import { test } from "node:test";
import { admit } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { settle, sweep } from "../src/worker.ts";
import { comment, dm, scope } from "./fixtures.ts";
import { next, pool, prompt, rows, run } from "./harness.ts";

test("prompt handed off in time can reconcile during a bounded grace period", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await fake.event(comment());
  const pub = await next();
  await settle(pool, pub, await fake.send(pub));
  const req = await next();
  const proof = await fake.send(req);
  assert.equal(proof.kind, "accepted");
  const before = await run();
  assert.equal(Number(before.evidence_until) - Number(before.deadline), 120000);
  await pool.query("update runs set deadline=$1", [proof.at + 1]);
  await pool.query("select pg_sleep(0.005)");
  await settle(pool, req, { kind: "unknown" });
  await sweep(pool);
  assert.equal((await run()).state, "prompt");
  await admit(pool, scope, dm(undefined, "alice", proof.message));
  await settle(pool, req, proof);
  assert.equal((await run()).state, "link");
});
test("a same-person conflicting STOP still suppresses future delivery", async () => {
  await prompt();
  const event = dm("hello");
  await admit(pool, scope, event);
  assert.equal(await admit(pool, scope, { ...event, text: "buyer@example.org" }), "conflict");
  assert.equal(await admit(pool, scope, { ...event, echo: true }), "conflict");
  assert.equal(await admit(pool, scope, { ...event, text: "STOP" }), "conflict");
  assert.equal((await run()).state, "stopped");
  assert.equal((await rows("select * from suppressed")).length, 1);
  assert.equal((await rows("select * from inbox where kind='dm'")).length, 1);
});

test("bounded sweep chooses the oldest deadline within an account", async () => {
  await pool.query(
    "insert into runs(account,person,origin,version,state,deadline) select 'alpha','p'||i,'c'||i,1,'waiting',1000-i from generate_series(1,101) i",
  );
  await sweep(pool);
  const left = await rows("select person from runs where closed is null");
  assert.deepEqual(left, [{ person: "p1" }]);
  await sweep(pool);
  assert.equal((await rows("select * from runs where closed is null")).length, 0);
});
test("one account cannot monopolize a bounded timer batch", async () => {
  await pool.query("insert into connections(account,tenant,version) values ('beta','two',1)");
  await pool.query(
    "insert into recipes select 'beta',version,config from recipes where account='alpha'",
  );
  await pool.query(
    "insert into runs(account,person,origin,version,state,deadline) values ('alpha','a','a',1,'waiting',900),('beta','b','b',1,'waiting',100)",
  );
  await sweep(pool, 1);
  assert.deepEqual(await rows("select account from runs where closed is null"), [
    { account: "alpha" },
  ]);
  await sweep(pool, 1);
  assert.equal((await rows("select * from runs where closed is null")).length, 0);
});

test("a parked reply cannot advance when the prompt receipt arrives after wait expiry", async () => {
  const { config, configure, ok } = await import("./fixtures.ts");
  await configure(pool, scope, 1, { ...config, waitSeconds: 1 });
  const req = await prompt();
  const proof = ok("alice", "late");
  await admit(pool, scope, dm(undefined, "alice", "late"));
  await pool.query("select pg_sleep(1.01)");
  await settle(pool, req, proof);
  assert.equal((await run()).state, "expired");
  assert.equal((await rows("select * from effects where step='link'")).length, 0);
});

import assert from "node:assert/strict";
import { test } from "node:test";
import { Pool } from "pg";
import { admit, kill } from "../src/engine.ts";
import { authorize, claim, settle, sweep } from "../src/worker.ts";
import { comment, config, configure, dm, ok, scope } from "./fixtures.ts";
import { db, effects, handed, pool, prompt, rows, run, start, wait } from "./harness.ts";

test("storm, overlap and pinned revision", async () => {
  const original = comment();
  await Promise.all(Array.from({ length: 100 }, () => admit(pool, scope, original)));
  assert.equal((await rows("select * from inbox")).length, 1);
  await Promise.all([
    admit(pool, scope, comment("alice", "other")),
    admit(pool, scope, comment("alice", "third")),
  ]);
  assert.equal((await effects()).length, 1);
  await configure(pool, scope, 1, {
    ...config,
    publicText: "updated",
    link: "https://shop.example/plans",
  });
  await assert.rejects(configure(pool, scope, 1, config));
  await admit(pool, scope, original);
  const first = await handed();
  assert.equal(first.text, config.publicText);
  await settle(pool, first, ok());
  const second = await handed();
  await settle(pool, second, ok("alice", "msg"));
  await admit(pool, scope, dm(undefined, "alice", "msg"));
  assert.equal((await handed()).text, config.link);
});
test("two workers fence stale leases and reserve one account budget", async () => {
  await start();
  await admit(pool, scope, comment("bob", "second"));
  const old = await claim(pool);
  assert.ok(old);
  await pool.query("update effects set lease=0 where id=$1", [old.id]);
  const fresh = await claim(pool);
  assert.ok(fresh);
  assert.equal(old.id, fresh.id);
  assert.ok(old.fence < fresh.fence);
  assert.equal(await authorize(pool, old), undefined);
  const other = await claim(pool);
  assert.ok(other);
  const sent = await Promise.all([authorize(pool, fresh), authorize(pool, other)]);
  assert.equal(sent.filter(Boolean).length, 1);
  assert.equal((await rows("select * from attempts")).length, 1);
});
test("early DM survives reconnect and concurrent receipt replay", async () => {
  const req = await prompt();
  const receipt = ok("alice", "expected");
  await admit(pool, scope, dm(undefined, "alice", "wrong"));
  await admit(pool, scope, dm(undefined, "alice", "expected"));
  assert.equal((await effects()).length, 2);
  const restart = new Pool(db.settings);
  try {
    await Promise.all([settle(restart, req, receipt), settle(pool, req, receipt)]);
    assert.equal((await run()).state, "link");
    assert.equal((await rows("select * from effects where step='link'")).length, 1);
  } finally {
    await restart.end();
  }
});
test("invalid, unrelated and stale messages never release a link", async () => {
  await admit(pool, scope, dm());
  await admit(pool, scope, { ...comment("alice", "echo"), echo: true });
  await admit(pool, scope, { ...comment("alice", "stale"), at: Date.now() - 901000 });
  await admit(pool, scope, { ...comment("alice", "public-email"), text: "canary@example.org" });
  assert.equal((await effects()).length, 0);
  await wait();
  for (const event of [
    dm("\u041e\u041a"),
    dm("OK"),
    dm(undefined, "bob"),
    dm(undefined, "alice", "wrong"),
    { ...dm(), at: 1 },
    { ...dm(), at: Date.now() + 100000 },
    { ...dm(), echo: true },
  ])
    await admit(pool, scope, event);
  assert.equal((await run()).state, "waiting");
  assert.doesNotMatch(JSON.stringify(await rows("select * from inbox")), /canary|@/);
  await Promise.all([
    admit(pool, scope, dm(undefined, "alice", "msg")),
    admit(pool, scope, dm(undefined, "alice", "msg")),
  ]);
  assert.equal((await effects()).length, 3);
});
test("plain DM strictly after confirmed prompt", async () => {
  await wait();
  const stamp = Number((await run()).prompt_at);
  await admit(pool, scope, { ...dm(), at: stamp });
  assert.equal((await run()).state, "waiting");
  await pool.query("update runs set prompt_at=prompt_at-1");
  await admit(pool, scope, { ...dm(), at: stamp });
  assert.equal((await run()).state, "link");
});
test("wrong recipient, rejected attempt and stale evidence", async () => {
  const req = await prompt();
  await admit(pool, scope, dm(undefined, "alice", "msg"));
  await settle(pool, req, ok("mallory", "msg"));
  assert.equal((await run()).state, "prompt");
  assert.equal((await rows("select * from effects where state='unknown'")).length, 1);
  await settle(pool, req, { kind: "retry", retryMs: 1 });
  await pool.query("update effects set due=0");
  const retry = await handed();
  await settle(pool, req, ok("alice", "msg"));
  await settle(pool, retry, ok("alice", "other"));
  assert.equal((await run()).state, "waiting");
});
test("trusted scope rejects reassignment and isolates matching IDs", async () => {
  const other = { tenant: "second", account: "beta" };
  await configure(pool, other, 0, config);
  await assert.rejects(configure(pool, { ...scope, tenant: "second" }, 1, config));
  await assert.rejects(admit(pool, { ...scope, tenant: "second" }, comment()));
  await wait();
  await admit(pool, other, dm(undefined, "alice", "msg"));
  assert.equal((await run()).state, "waiting");
  await admit(pool, other, comment());
  assert.equal((await rows("select * from runs")).length, 2);
  const action = await handed();
  assert.equal(action.account, "beta");
  assert.equal(action.tenant, "second");
  assert.equal(action.step, "public");
});
test("STOP before authorization and replay after suppression", async () => {
  await start();
  const job = await claim(pool);
  assert.ok(job);
  await admit(pool, scope, dm(" stop "));
  assert.equal(await authorize(pool, job), undefined);
  await admit(pool, scope, comment("alice", "again"));
  assert.equal((await run()).state, "stopped");
  assert.equal((await effects()).length, 1);
});
test("revocation in flight audits receipt without advancing", async () => {
  const req = await prompt();
  await kill(pool, scope);
  await settle(pool, req, ok());
  await assert.rejects(configure(pool, scope, 1, config));
  assert.equal((await run()).state, "killed");
  assert.equal((await rows("select * from attempts where outcome='accepted'")).length, 2);
  assert.equal(await claim(pool), undefined);
});

test("an unresolved previous prompt requires an explicit reply", async () => {
  const first = await prompt();
  await settle(pool, first, { kind: "unknown" });
  await pool.query("update runs set deadline=0,evidence_until=null");
  await sweep(pool);
  await pool.query("update runs set closed=closed-100 where closed is not null");
  await admit(pool, scope, comment("alice", "retry-request"));
  const pub = await handed();
  await settle(pool, pub, ok());
  const second = await handed();
  await settle(pool, second, ok("alice", "recent"));
  await pool.query("update runs set prompt_at=prompt_at-1 where closed is null");
  await admit(pool, scope, dm());
  assert.equal((await rows("select state from runs where closed is null"))[0].state, "waiting");
  await admit(pool, scope, dm(undefined, "alice", "recent"));
  assert.equal((await rows("select state from runs where closed is null"))[0].state, "link");
});

import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { kill } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { authorize, claim, settle, tick } from "../src/worker.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";

let db: Awaited<ReturnType<typeof sandbox>>;
before(async () => {
  db = await sandbox();
});
after(async () => {
  await db?.close();
});
test("HTTP journey with replay and immutable routing", async (t) => {
  const { pool } = db;
  await configure(pool, scope, 0, config);
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const event = comment();
  assert.equal((await fake.event(event)).status, 202);
  assert.equal((await fake.event(event)).status, 202);
  async function next(total: number) {
    for (let i = 0; i < 50 && fake.calls.length < total; i++) {
      await tick(pool, fake.send);
      await delay(10);
    }
    assert.equal(fake.calls.length, total);
  }
  await next(2);
  const prompt = fake.accepted.get(fake.calls[1].attemptId);
  assert.ok(prompt);
  assert.deepEqual(
    fake.calls.map((c) => c.target),
    [{ comment_id: event.id }, { comment_id: event.id }],
  );
  assert.equal((await fake.event({ ...dm(), account: "spoof" })).status, 400);
  assert.equal((await fake.event({ ...dm(), text: "x".repeat(18000) })).status, 413);
  await fake.event(dm("\u041e\u041a"));
  await pool.query("update connections set next_ms=0");
  assert.equal((await pool.query("select state from runs")).rows[0].state, "waiting");
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 2);
  const reply = dm(undefined, "alice", prompt.message);
  await fake.event(reply);
  await fake.event(reply);
  await next(3);
  assert.deepEqual(
    fake.calls.map((c) => c.step),
    ["public", "prompt", "link"],
  );
  assert.deepEqual(fake.calls[2].target, { id: "alice" });
  assert.equal(fake.calls[2].text, config.link);
  assert.equal(fake.accepted.size, 3);
  assert.deepEqual(fake.responses, [200, 200, 200]);
  assert.doesNotMatch(JSON.stringify(fake.logs), /canary|@|https:|alice/);
});
test("lost HTTP ACK needs authoritative evidence", async (t) => {
  const { pool } = db;
  const connection = { ...scope, account: "lost" };
  await configure(pool, connection, 0, config);
  const fake = await local(pool, connection, true);
  t.after(() => fake.close());
  await fake.event(comment());
  fake.modes.push("lost");
  await tick(pool, fake.send);
  assert.equal(fake.accepted.size, 1);
  assert.equal(fake.responses.length, 0);
  await delay(70);
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 1);
  const id = fake.calls[0].attemptId;
  const proof = fake.accepted.get(id);
  assert.ok(proof);
  await settle(pool, fake.authority(id), proof);
  await settle(pool, fake.authority(id), proof);
  await tick(pool, fake.send);
  assert.deepEqual(
    fake.calls.map((c) => c.step),
    ["public", "prompt"],
  );
});
test("adapter fail closed and classify provider failures", async (t) => {
  const { pool } = db;
  await assert.rejects(local(pool, scope, false));
  const fake = await local(pool, scope, true, 150);
  t.after(() => fake.close());
  const action = {
    ...scope,
    step: "link" as const,
    comment: "origin",
    person: "alice",
    text: config.link,
    attemptId: "try",
    permit: "invalid",
  };
  assert.equal((await fake.send({ ...action, tenant: "other" })).kind, "permanent");
  assert.equal(fake.calls.length, 0);
  for (const mode of ["500", "malformed", "redirect", "hang", "lost", "deny", "429"] as const) {
    fake.modes.push(mode);
    await fake.event(comment(`sender${mode}`, `comment${mode}`));
    await pool.query("update connections set next_ms=0");
    const job = await claim(pool);
    assert.ok(job);
    const live = await authorize(pool, job);
    assert.ok(live);
    const result = await fake.send(live);
    assert.equal(
      result.kind,
      mode === "deny" ? "permanent" : mode === "429" ? "retry" : "unknown",
      mode,
    );
  }
  assert.equal(fake.calls.length, 7);
  assert.equal(fake.accepted.size, 3);
});

test("public success survives denied private reply and access revocation", async (t) => {
  const { pool } = db;
  const owner = { ...scope, account: "denied" };
  await configure(pool, owner, 0, config);
  const fake = await local(pool, owner, true);
  t.after(() => fake.close());
  await fake.event(comment());
  await tick(pool, fake.send);
  await pool.query("update connections set next_ms=0");
  fake.modes.push("deny");
  await tick(pool, fake.send);
  assert.equal(
    (await pool.query("select state from runs where account='denied'")).rows[0].state,
    "failed",
  );
  await kill(pool, owner);
  await fake.event(dm());
  await tick(pool, fake.send);
  assert.deepEqual(fake.responses, [200, 403]);
  assert.equal(fake.accepted.size, 1);
  assert.equal(fake.calls.length, 2);
});
test("inbound DM permission withdrawn while waiting", async (t) => {
  const { pool } = db;
  const owner = { ...scope, account: "revoked" };
  await configure(pool, owner, 0, config);
  const fake = await local(pool, owner, true);
  t.after(() => fake.close());
  await fake.event(comment());
  await tick(pool, fake.send);
  await pool.query("update connections set next_ms=0");
  await tick(pool, fake.send);
  assert.equal(
    (await pool.query("select state from runs where account='revoked'")).rows[0].state,
    "waiting",
  );
  await kill(pool, owner);
  await fake.event(dm(undefined, "alice", fake.accepted.get(fake.calls[1].attemptId)?.message));
  await pool.query("update connections set next_ms=0");
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 2);
  assert.equal(
    (await pool.query("select state from runs where account='revoked'")).rows[0].state,
    "killed",
  );
});

test("private reply lost ACK parks a DM until recovery", async (t) => {
  const { pool } = db;
  const owner = { ...scope, account: "early" };
  await configure(pool, owner, 0, config);
  const fake = await local(pool, owner, true);
  t.after(() => fake.close());
  await fake.event(comment());
  await tick(pool, fake.send);
  await pool.query("update connections set next_ms=0");
  fake.modes.push("lost");
  await tick(pool, fake.send);
  const id = fake.calls[1].attemptId;
  const evidence = fake.accepted.get(id);
  assert.ok(evidence);
  await fake.event(dm(undefined, "alice", evidence.message));
  await pool.query("update connections set next_ms=0");
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 2);
  assert.deepEqual(fake.responses, [200]);
  await settle(pool, fake.authority(id), evidence);
  await tick(pool, fake.send);
  assert.equal(fake.calls[2].step, "link");
  assert.equal(
    (await pool.query("select state from runs where account='early'")).rows[0].state,
    "complete",
  );
  assert.equal(fake.accepted.size, 3);
});

test("external events cannot forge internal evidence", async (t) => {
  const owner = { ...scope, account: "bound" };
  await configure(db.pool, owner, 0, config);
  const fake = await local(db.pool, owner, true);
  t.after(() => fake.close());
  for (const bad of [
    { ...dm(), kind: "accepted" },
    { ...dm(), attemptId: "other" },
    { ...dm(), recipient: "bob" },
    { ...dm(), tenant: "other" },
  ]) {
    assert.equal((await fake.event(bad)).status, 400);
  }
  assert.equal((await db.pool.query("select * from inbox where account='bound'")).rowCount, 0);
});

test("unsupported event versions and conflicting redeliveries stay isolated", async (t) => {
  const owner = { ...scope, account: "versions" };
  await configure(db.pool, owner, 0, config);
  const fake = await local(db.pool, owner, true);
  t.after(() => fake.close());
  const event = { ...comment(), version: 1 };
  assert.equal((await fake.event({ ...event, version: 2 })).status, 400);
  assert.equal((await fake.event(event)).status, 202);
  assert.deepEqual((await fake.event({ ...event, person: "mallory" })).body, {
    decision: "conflict",
  });
  await tick(db.pool, fake.send);
  assert.equal(fake.accepted.size, 1);
  assert.equal(fake.accepted.get(fake.calls[0].attemptId)?.recipient, "alice");
});

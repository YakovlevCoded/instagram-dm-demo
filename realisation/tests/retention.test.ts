import assert from "node:assert/strict";
import { test } from "node:test";
import { Pool } from "pg";
import { admit, kill } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { claim, settle } from "../src/worker.ts";
import { comment, config, configure, dm, ok, scope } from "./fixtures.ts";
import { db, effects, handed, next, pool, prompt, rows, run, start } from "./harness.ts";

async function clean(batch = 100) {
  const { cleanup } = await import("../src/retention.ts");
  return cleanup(pool, scope, batch);
}
const keys = () => rows("select * from replay_keys");
const inbox = () => rows("select * from inbox");
const due = () => pool.query("update replay_keys set check_at=0");
const old = () => pool.query("update replay_keys set check_at=0,retain_until=0");

test("history removal preserves HTTP verdict and scope without another action", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const event = comment();
  const first = await fake.event(event);
  assert.deepEqual(first.body, { decision: "started" });
  const request = await next();
  await settle(pool, request, { kind: "permanent" });
  await due();
  await clean();
  assert.equal((await inbox()).length, 0);
  assert.equal((await keys()).length, 1);
  assert.deepEqual(await fake.event(event), first);
  assert.equal(await admit(pool, scope, { ...event, person: "other" }), "conflict");
  assert.equal((await inbox()).length, 0);
  assert.equal((await effects()).length, 1);
  assert.equal(fake.calls.length, 0);
  const other = { tenant: "other", account: "other" };
  await configure(pool, other, 0, config);
  assert.equal(await admit(pool, other, event), "started");
  assert.equal((await keys()).length, 2);
});
test("invalid and stale timestamps cannot poison admission or bypass retirement", async () => {
  const event = comment();
  for (const at of [Date.now() + 100000, Date.now() - 86400000]) {
    assert.equal(await admit(pool, scope, { ...event, at }), "stale");
  }
  assert.equal((await inbox()).length, 0);
  const { fresh } = await import("../src/retention.ts");
  assert.equal(fresh(1, 86400000, 0), true);
  assert.equal(fresh(1, 86400001, 0), false);
  assert.equal(fresh(1, 1, 1), false);
  assert.equal(fresh(2, 1, 0), false);
  assert.equal(await admit(pool, scope, event), "started");
});
test("retirement rejects an exact late duplicate even after clock rollback", async () => {
  const event = { ...comment(), at: Date.now() - 604800001 };
  await pool.query(
    "insert into replay_keys values ('alpha','comment','origin',null,replay_digest('alice',$1,'comment',null),'ignored',$2,0)",
    [event.at, event.at + 604800000],
  );
  await clean();
  assert.equal((await keys()).length, 0);
  const watermark = Number(
    (await rows("select retired_before from connections"))[0].retired_before,
  );
  assert.ok(watermark >= event.at);
  const { fresh } = await import("../src/retention.ts");
  assert.equal(fresh(event.at, event.at, watermark), false);
  assert.equal(await admit(pool, scope, event), "stale");
  assert.equal((await inbox()).length, 0);
  assert.equal((await effects()).length, 0);
});
test("unconfirmed replay bounds disable admission dispatch and pruning but allow STOP", async () => {
  await start();
  const req = await next();
  const fake = await local(pool, scope, true);
  try {
    await old();
    await pool.query("update connections set confirmed=false");
    await assert.rejects(clean(), /contract/i);
    assert.equal((await keys()).length, 1);
    assert.equal((await fake.event(comment("second", "two"))).status, 503);
    assert.equal((await fake.send(req)).kind, "unknown");
    assert.equal(fake.calls.length, 0);
    assert.equal(await admit(pool, scope, dm("STOP")), "stopped");
    assert.equal((await run()).state, "stopped");
  } finally {
    await fake.close();
  }
});
test("open runs parked replies and unresolved sends hold both ledgers", async () => {
  const req = await prompt();
  await admit(pool, scope, dm(undefined, "alice", "msg"));
  await old();
  await clean();
  assert.equal((await inbox()).length, 2);
  assert.equal((await keys()).length, 2);
  await settle(pool, req, { kind: "unknown" });
  await kill(pool, scope);
  await due();
  await clean();
  assert.equal((await inbox()).length, 2);
  assert.equal((await keys()).length, 2);
  await settle(pool, req, ok("alice", "msg"));
  await due();
  await clean();
  assert.equal((await inbox()).length, 0);
  assert.equal((await keys()).length, 0);
  assert.equal(await claim(pool), undefined);
});
test("bounded maintenance survives rollback and concurrent intake on restart", async () => {
  const event = { ...comment(), text: "other" };
  await admit(pool, scope, event);
  await admit(pool, scope, { ...event, id: "two" });
  await due();
  await assert.rejects(clean(101), /batch/);
  await pool.query(
    "create function abort_cleanup() returns trigger language plpgsql as $$ begin raise exception 'fault'; end $$;create trigger abort_cleanup before delete on inbox for each row execute function abort_cleanup()",
  );
  try {
    await assert.rejects(clean(1), /fault/);
  } finally {
    await pool.query("drop trigger abort_cleanup on inbox;drop function abort_cleanup()");
  }
  assert.equal((await inbox()).length, 2);
  const guard = await pool.connect();
  const restarted = new Pool(db.settings);
  try {
    await guard.query("begin");
    await guard.query("select * from connections for update");
    const { cleanup } = await import("../src/retention.ts");
    const both = Promise.all([cleanup(restarted, scope, 1), admit(pool, scope, event)]);
    try {
      const end = Date.now() + 3000;
      while (
        (
          await rows(
            "select pid from pg_stat_activity where wait_event_type='Lock' and datname=current_database()",
          )
        ).length < 2
      )
        assert.ok(Date.now() < end);
    } finally {
      await guard.query("commit");
    }
    const [report, result] = await both;
    assert.equal(result, "duplicate");
    assert.equal(report.history, 1);
    assert.equal((await inbox()).length, 1);
    assert.equal((await keys()).length, 2);
    assert.ok(report.lagMs > 0);
    await clean();
    assert.equal((await inbox()).length, 0);
    assert.equal((await effects()).length, 0);
  } finally {
    await guard.query("rollback");
    guard.release();
    await restarted.end();
  }
});

test("stale HTTP input is rejected without an acknowledgment or key", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  for (const at of [1, Date.now() + 60000]) {
    assert.equal((await fake.event({ ...comment(), at })).status, 422);
  }
  assert.equal((await keys()).length, 0);
  assert.equal((await inbox()).length, 0);
});
test("parked outcome remains immutable after consumption and history pruning", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const req = await prompt();
  const receipt = ok("alice", "reply");
  const event = dm(undefined, "alice", "reply");
  assert.deepEqual((await fake.event(event)).body, { decision: "parked" });
  await settle(pool, req, receipt);
  await settle(pool, await handed(), ok());
  assert.equal((await run()).state, "complete");
  await due();
  await clean();
  assert.equal((await inbox()).length, 0);
  assert.deepEqual((await fake.event(event)).body, { decision: "parked" });
  assert.equal(await admit(pool, scope, { ...event, person: "mallory", text: "STOP" }), "conflict");
  assert.equal((await rows("select * from suppressed")).length, 0);
  assert.equal(await admit(pool, scope, { ...event, text: "STOP" }), "conflict");
  assert.deepEqual(await rows("select person from suppressed"), [{ person: "alice" }]);
  assert.equal((await effects()).length, 3);
});

test("a comment after expiry starts the same run before or after the sweep", async () => {
  const { sweep } = await import("../src/worker.ts");
  for (const sweepFirst of [true, false]) {
    await pool.query("truncate connections cascade");
    await configure(pool, scope, 0, config);
    await start();
    const at = Date.now();
    await pool.query("update runs set deadline=$1", [at - 100]);
    if (sweepFirst) await sweep(pool);
    assert.equal(await admit(pool, scope, { ...comment("alice", "after"), at }), "started");
    await sweep(pool);
    assert.deepEqual(await rows("select state,origin from runs order by origin"), [
      { state: "public", origin: "after" },
      { state: "expired", origin: "origin" },
    ]);
    assert.equal((await rows("select * from effects where state='ready'")).length, 1);
  }
});
test("a delayed comment on the expiry boundary cannot open a new run", async () => {
  const { sweep } = await import("../src/worker.ts");
  await start();
  const at = Date.now();
  await pool.query("update runs set deadline=$1", [at]);
  await sweep(pool);
  assert.equal(await admit(pool, scope, { ...comment("alice", "delayed"), at }), "overlap");
  assert.equal((await effects()).length, 1);
});

test("a conflicting STOP cannot suppress another active person", async () => {
  const original = dm("hi");
  await admit(pool, scope, original);
  await admit(pool, scope, comment("mallory", "other"));
  assert.equal(
    await admit(pool, scope, { ...original, person: "mallory", text: "STOP" }),
    "conflict",
  );
  assert.equal((await rows("select * from suppressed")).length, 0);
  assert.equal((await run()).state, "public");
});
test("a restarted loopback provider resolves the committed comment author", async (t) => {
  const first = await local(pool, scope, true);
  const event = comment();
  await first.event(event);
  await first.close();
  const second = await local(pool, scope, true);
  t.after(() => second.close());
  await second.event(event);
  const req = await next();
  const proof = await second.send(req);
  assert.equal(proof.kind, "accepted");
  assert.equal(proof.recipient, event.person);
  assert.equal(second.accepted.size, 1);
});

test("a refused handoff after STOP does not pin history forever", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await fake.event(comment());
  const req = await next();
  await admit(pool, scope, dm("STOP"));
  await settle(pool, req, await fake.send(req));
  await old();
  await clean();
  assert.equal((await keys()).length, 0);
  assert.equal(fake.calls.length, 0);
  assert.equal((await effects())[0].state, "failed");
});

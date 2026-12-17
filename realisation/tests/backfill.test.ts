import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { admit } from "../src/engine.ts";
import { comment, scope } from "./fixtures.ts";
import { pool, rows } from "./harness.ts";

test("offline migration backfills legacy events twice without changing decisions", async () => {
  const event = comment();
  await pool.query("drop table if exists replay_keys cascade");
  await pool.query(
    "insert into inbox(account,kind,source,person,occurred,admitted,decision,classification) values ('alpha','comment','origin','alice',$1::bigint,$1::bigint+100,'ignored','comment')",
    [event.at],
  );
  const sql = readFileSync("migrations/002_replay.sql", "utf8");
  await pool.query(sql);
  const original = await rows("select * from replay_keys");
  assert.equal(original.length, 1);
  assert.equal(original[0].person, null);
  assert.equal(original[0].decision, "ignored");
  assert.equal(Number(original[0].retain_until), event.at + 604800100);
  await pool.query(sql);
  assert.deepEqual(await rows("select * from replay_keys"), original);
  assert.equal(await admit(pool, scope, event), "duplicate");
  assert.equal((await rows("select * from runs")).length, 0);
  await assert.rejects(pool.query("delete from replay_keys"), /foreign key/);
  await pool.query("update replay_keys set digest='bad'");
  await assert.rejects(pool.query(sql), /mismatch/);
});

test("both sides of the replay horizon survive cleanup and another migration", async () => {
  const { cleanup } = await import("../src/retention.ts");
  const early = Date.now() - 604800001;
  const later = early + 6000000;
  await pool.query("drop table replay_keys cascade");
  await pool.query(
    `insert into inbox(account,kind,source,person,occurred,admitted,decision,classification) values
 ('alpha','comment','early','alice',$1,$1,'ignored','comment'),
 ('alpha','comment','later','alice',$2,$2,'ignored','comment')`,
    [early, later],
  );
  const sql = readFileSync("migrations/002_replay.sql", "utf8");
  await pool.query(sql);
  const first = await cleanup(pool, scope, 1);
  assert.equal(first.retired, 1);
  assert.ok(first.lagMs > 0);
  const second = await cleanup(pool, scope, 1);
  assert.equal(second.retired, 0);
  assert.equal(second.lagMs, 0);
  assert.equal((await rows("select * from inbox")).length, 0);
  await pool.query(sql);
  assert.deepEqual(await rows("select source from replay_keys"), [{ source: "later" }]);
  assert.equal(await admit(pool, scope, { ...comment("alice", "early"), at: early }), "stale");
  assert.equal(await admit(pool, scope, { ...comment("alice", "later"), at: later }), "duplicate");
  assert.equal((await rows("select * from effects")).length, 0);
});

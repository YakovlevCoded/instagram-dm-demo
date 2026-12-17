import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { encodeInput, ingest, project, relayOne } from "../src/kafka.ts";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { settle, tick } from "../src/worker.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";

test("Kafka keys isolate tenants and people and private answers omit text", () => {
  const answer = encodeInput(scope, dm());
  assert.equal(answer.key, encodeInput(scope, comment()).key);
  assert.notEqual(answer.key, encodeInput(scope, comment("bob")).key);
  assert.notEqual(answer.key, encodeInput({ ...scope, tenant: "other" }, comment()).key);
  assert.notEqual(answer.key, encodeInput({ ...scope, account: "other" }, comment()).key);
  assert.doesNotMatch(answer.value, /@|text|canary/);
  assert.equal(JSON.parse(answer.value).answer, "email");
});

test("outbox insertion rolls back with settlement and only a verified receipt emits a fact", async (t) => {
  const db = await sandbox();
  const { pool } = db;
  t.after(() => db.close());
  await pool.query(readFileSync(new URL("../migrations/003_facts.sql", import.meta.url), "utf8"));
  await configure(pool, scope, 0, config);
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const wire = encodeInput(scope, comment());
  const pos = { partition: 0, offset: "0" };
  await ingest(pool, scope, {
    ...pos,
    ...wire,
    key: encodeInput({ ...scope, account: "other" }, comment()).key,
  });
  await ingest(pool, scope, { ...pos, offset: "1", ...wire, value: '{"version":2}' });
  assert.equal((await pool.query("select * from kafka_rejections")).rowCount, 2);
  assert.equal((await pool.query("select * from inbox")).rowCount, 0);
  await ingest(pool, scope, { ...pos, offset: "2", ...wire });
  await pool.query("alter table fact_outbox add constraint no_insert check (false)");
  await assert.rejects(tick(pool, fake.send), { code: "23514" });
  assert.equal((await pool.query("select state from effects")).rows[0].state, "sending");
  assert.equal((await pool.query("select * from fact_outbox")).rowCount, 0);
  assert.equal(fake.calls.length, 1);
  assert.equal(fake.accepted.size, 1);
  await pool.query("alter table fact_outbox drop constraint no_insert");
  const id = fake.calls[0].attemptId;
  const proof = fake.accepted.get(id);
  assert.ok(proof);
  await settle(pool, fake.authority(id), proof);
  assert.equal(
    await relayOne(pool, async (msg) => {
      assert.doesNotMatch(msg.value, /alice|brand|alpha|origin|@|permit|text/);
      await project(pool, { ...pos, ...msg, key: "invalid" });
      assert.equal((await pool.query("select * from report_steps")).rowCount, 0);
      await project(pool, { ...pos, ...msg, offset: "1" });
      await project(pool, { ...pos, ...msg });
    }),
    true,
  );
  assert.equal((await pool.query("select * from report_steps")).rowCount, 1);
  assert.equal(fake.calls.length, 1);
  assert.equal(await relayOne(pool, async () => assert.fail()), false);
});

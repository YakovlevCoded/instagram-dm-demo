import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import type { Consumer } from "kafkajs";
import {
  encodeInput,
  factTopic,
  ingest,
  inputTopic,
  project,
  readTopic,
  relayOne,
} from "../src/kafka.ts";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { settle, tick } from "../src/worker.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";
import { kraft } from "./kraft.ts";

async function until(check: () => boolean | Promise<boolean>) {
  const end = Date.now() + 25000;
  while (!(await check())) {
    assert.ok(Date.now() < end, "observation timeout");
    await delay(40);
  }
}

test("KRaft group restart, rebalance, HTTP loss, relay recovery and analytics replay", {
  timeout: 125000,
}, async (t) => {
  const broker = await kraft();
  const db = await sandbox().catch(async (e) => {
    await broker.close();
    throw e;
  });
  const { pool } = db;
  const clients: Consumer[] = [];
  const admin = broker.kafka.admin();
  const producer = broker.kafka.producer({ allowAutoTopicCreation: false });
  const fake = await local(pool, scope, true);
  t.after(async () => {
    await Promise.allSettled(clients.map((c) => c.disconnect()));
    await Promise.allSettled([producer.disconnect(), admin.disconnect(), fake.close()]);
    await db.close().finally(broker.close);
  });
  await pool.query(readFileSync(new URL("../migrations/003_facts.sql", import.meta.url), "utf8"));
  await configure(pool, scope, 0, config);
  await admin.connect();
  await admin.createTopics({
    topics: [inputTopic, factTopic].map((topic) => ({
      topic,
      numPartitions: 2,
      replicationFactor: 1,
    })),
  });
  await producer.connect();
  const groupId = "pricing.workflow.v1";
  const crashes: string[] = [];
  function member(group = groupId) {
    const c = broker.kafka.consumer({
      groupId: group,
      allowAutoTopicCreation: false,
      heartbeatInterval: 500,
      sessionTimeout: 8000,
      maxWaitTimeInMs: 200,
    });
    c.on(c.events.CRASH, (e) => crashes.push(e.payload.error.message));
    clients.push(c);
    return c;
  }
  const first = member();
  const input = encodeInput(scope, comment());
  const send = async (msg: typeof input, topic = inputTopic) =>
    (await producer.send({ topic, acks: -1, messages: [msg] }))[0];
  const committed = async (partition: number) => {
    const [row] = await admin.fetchOffsets({ groupId, topics: [inputTopic] });
    const entry = row.partitions.find((p) => p.partition === partition);
    assert.ok(entry);
    return BigInt(entry.offset);
  };
  await readTopic(first, inputTopic, async (record) => {
    await ingest(pool, scope, record);
    throw Error("after admission");
  });
  const origin = await send(input);
  await until(() => crashes.length > 0);
  assert.deepEqual(crashes, ["after admission"]);
  assert.ok((await committed(origin.partition)) <= 0n);
  assert.equal((await pool.query("select * from effects")).rowCount, 1);
  await first.disconnect();
  t.diagnostic("Admission survived a consumer failure with no offset commit.");
  const readers = [member(), member()];
  const partitions = [new Set<number>(), new Set<number>()];
  const seen = [0, 0];
  let duplicates = 0;
  for (const [i, c] of readers.entries()) {
    c.on(c.events.GROUP_JOIN, (e) => {
      partitions[i] = new Set(e.payload.memberAssignment[inputTopic] ?? []);
    });
    await readTopic(c, inputTopic, async (record) => {
      const r = await ingest(pool, scope, record);
      if (r?.replayed) duplicates++;
      seen[i]++;
    });
  }
  await until(
    () =>
      partitions.every((p) => p.size === 1) &&
      new Set(partitions.flatMap((p) => [...p])).size === 2,
  );
  const duplicate = await send(input);
  await until(
    async () => (await committed(duplicate.partition)) > BigInt(String(duplicate.baseOffset)),
  );
  assert.ok(duplicates >= 2);
  assert.equal((await pool.query("select * from runs")).rowCount, 1);
  assert.equal((await pool.query("select * from effects")).rowCount, 1);
  for (let i = 0; i < 32 && seen.includes(0); i++) {
    const marker = await send(
      encodeInput(scope, { ...comment(`probe${i}`, `skip${i}`), text: "unrelated" }),
    );
    await until(
      async () => (await committed(marker.partition)) > BigInt(String(marker.baseOffset)),
    );
  }
  assert.ok(seen.every((n) => n > 0));
  t.diagnostic(
    "Two members owned distinct partitions and both handled records. Replay kept one run and one command.",
  );
  const invalid = await send({ ...input, value: "{" });
  await until(
    async () => (await committed(invalid.partition)) > BigInt(String(invalid.baseOffset)),
  );
  assert.equal((await pool.query("select * from kafka_rejections")).rowCount, 1);
  await tick(pool, fake.send);
  await delay(60);
  fake.modes.push("lost");
  await tick(pool, fake.send);
  const prompt = fake.calls[1].attemptId;
  const proof = fake.accepted.get(prompt);
  assert.ok(proof);
  const reply = encodeInput(scope, dm(undefined, "alice", proof.message));
  await send(reply);
  const repeated = await send(reply);
  await until(
    async () => (await committed(repeated.partition)) > BigInt(String(repeated.baseOffset)),
  );
  assert.equal(
    (await pool.query("select state from effects where step='prompt'")).rows[0].state,
    "unknown",
  );
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 2);
  assert.equal(fake.accepted.size, 2);
  assert.equal(fake.responses.length, 1);
  await settle(pool, fake.authority(prompt), proof);
  await delay(60);
  await tick(pool, fake.send);
  assert.deepEqual(
    fake.calls.map((c) => c.step),
    ["public", "prompt", "link"],
  );
  assert.equal(fake.accepted.size, 3);
  assert.equal((await pool.query("select state from runs")).rows[0].state, "complete");
  assert.equal(
    (await pool.query("select * from fact_outbox where published_at is null")).rowCount,
    3,
  );
  t.diagnostic(
    "Lost prompt receipt blocked the link until reconciliation. The simulator accepted three calls.",
  );
  const publish = async (msg: typeof input) => {
    await send(msg, factTopic);
  };
  await assert.rejects(
    relayOne(pool, async (msg) => {
      await publish(msg);
      throw Error("after publish");
    }),
    /after publish/,
  );
  assert.equal(
    (await pool.query("select * from fact_outbox where published_at is null")).rowCount,
    3,
  );
  for (let i = 0; i < 3; i++) assert.equal(await relayOne(pool, publish), true);
  assert.equal(await relayOne(pool, publish), false);
  for (const group of ["pricing.analytics.v1", "pricing.audit.v1"]) {
    const reader = member(group);
    const ids: string[] = [];
    await readTopic(reader, factTopic, async (record) => {
      await project(pool, record);
      assert.ok(record.value);
      ids.push(JSON.parse(record.value).id);
    });
    await until(() => ids.length === 4);
    assert.equal(ids[0], ids[1]);
    assert.equal(new Set(ids).size, 3);
    assert.equal((await pool.query("select * from report_steps")).rowCount, 3);
    await reader.disconnect();
  }
  await tick(pool, fake.send);
  assert.equal(fake.calls.length, 3);
  assert.equal(fake.accepted.size, 3);
  assert.equal((await pool.query("select * from attempts")).rowCount, 3);
  assert.deepEqual(crashes, ["after admission"]);
  t.diagnostic(
    "Relay replay produced four records with three distinct facts. Both groups read all four. No additional send.",
  );
  const start = await send(encodeInput(scope, comment("jamie", "second")));
  await until(async () => (await committed(start.partition)) > BigInt(String(start.baseOffset)));
  await delay(60);
  await tick(pool, fake.send);
  await delay(60);
  await tick(pool, fake.send);
  const response = fake.accepted.get(fake.calls[4].attemptId);
  assert.ok(response);
  const answer = await send(encodeInput(scope, dm(undefined, "jamie", response.message)));
  assert.equal(start.partition, answer.partition);
  await until(async () => (await committed(answer.partition)) > BigInt(String(answer.baseOffset)));
  await delay(60);
  await tick(pool, fake.send);
  assert.deepEqual(
    fake.calls.slice(3).map((c) => c.target),
    [{ comment_id: "second" }, { comment_id: "second" }, { id: "jamie" }],
  );
  assert.equal(fake.calls.length, 6);
  assert.equal(fake.accepted.size, 6);
  assert.equal((await pool.query("select * from runs where state='complete'")).rowCount, 2);
  for (let i = 0; i < 3; i++) assert.equal(await relayOne(pool, publish), true);
  assert.equal(await relayOne(pool, publish), false);
  const resume = member("pricing.analytics.v1");
  let fresh = 0;
  await readTopic(resume, factTopic, async (record) => {
    await project(pool, record);
    fresh++;
  });
  await until(() => fresh >= 3);
  await resume.disconnect();
  assert.equal(fresh, 3);
  assert.equal((await pool.query("select * from report_steps")).rowCount, 6);
  assert.deepEqual(crashes, ["after admission"]);
  t.diagnostic(
    "A second visitor completed all three steps without faults. Analytics resumed at its committed offsets and read three new facts.",
  );
});

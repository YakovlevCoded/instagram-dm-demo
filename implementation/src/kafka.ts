import { createHash } from "node:crypto";
import type { Consumer } from "kafkajs";
import type { Pool } from "pg";
import { z } from "zod";
import type { Scope } from "./db.ts";
import { admitClassified, classified, classify, type inbound } from "./engine.ts";

export const inputTopic = "pricing.inbound.v1";
export const factTopic = "pricing.accepted.v1";
type Wire = { key: string; value: string };
type RecordAt = { partition: number; offset: string; key: string | null; value: string | null };
const accepted = z.strictObject({
  version: z.literal(1),
  id: z.uuid(),
  step: z.enum(["public", "prompt", "link"]),
});

function keyFor(scope: Scope, person: string) {
  return createHash("sha256")
    .update(JSON.stringify([scope.tenant, scope.account, person]))
    .digest("hex");
}

export function encodeInput(scope: Scope, event: z.input<typeof inbound>): Wire {
  const value = classify(event);
  return { key: keyFor(scope, value.person), value: JSON.stringify(value) };
}

function parse(value: string | null): unknown {
  try {
    return value === null ? null : JSON.parse(value);
  } catch {
    return null;
  }
}

async function reject(pool: Pool, topic: string, row: RecordAt) {
  await pool.query("insert into kafka_rejections values($1,$2,$3) on conflict do nothing", [
    topic,
    row.partition,
    row.offset,
  ]);
}

export async function ingest(pool: Pool, scope: Scope, row: RecordAt) {
  const event = classified.safeParse(parse(row.value));
  if (!event.success || row.key !== keyFor(scope, event.data.person)) {
    await reject(pool, inputTopic, row);
    return;
  }
  return admitClassified(pool, scope, event.data);
}

export async function readTopic(
  consumer: Consumer,
  topic: typeof inputTopic | typeof factTopic,
  apply: (record: RecordAt) => Promise<unknown>,
) {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ partition, message }) => {
      const { offset } = message;
      await apply({
        partition,
        offset,
        key: message.key?.toString() ?? null,
        value: message.value?.toString() ?? null,
      });
      await consumer.commitOffsets([
        { topic, partition, offset: (BigInt(offset) + 1n).toString() },
      ]);
    },
  });
}

export async function relayOne(pool: Pool, publish: (msg: Wire) => Promise<void>) {
  const {
    rows: [row],
  } = await pool.query(
    "select event_id,run,step from fact_outbox where published_at is null order by seq limit 1",
  );
  if (!row) return false;
  const value = accepted.parse({ version: 1, id: row.event_id, step: row.step });
  await publish({ key: row.run, value: JSON.stringify(value) });
  await pool.query(
    "update fact_outbox set published_at=clock_timestamp() where event_id=$1 and published_at is null",
    [row.event_id],
  );
  return true;
}

export async function project(pool: Pool, row: RecordAt) {
  const fact = accepted.safeParse(parse(row.value));
  if (!fact.success || !z.uuid().safeParse(row.key).success) return reject(pool, factTopic, row);
  await pool.query("insert into report_steps values($1,$2) on conflict do nothing", [
    fact.data.id,
    fact.data.step,
  ]);
}

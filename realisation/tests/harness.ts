import assert from "node:assert/strict";
import { after, before, beforeEach } from "node:test";
import type { Pool } from "pg";
import { admit } from "../src/engine.ts";
import { sandbox } from "../src/sandbox.ts";
import { authorize, claim, settle } from "../src/worker.ts";
import { comment, config, configure, ok, scope } from "./fixtures.ts";

let db: Awaited<ReturnType<typeof sandbox>>;
let pool: Pool;
before(async () => {
  db = await sandbox();
  pool = db.pool;
});
after(async () => {
  await db?.close();
});
beforeEach(async () => {
  await pool.query("truncate connections cascade");
  await configure(pool, scope, 0, config);
});
async function rows(sql: string) {
  return (await pool.query(sql)).rows;
}
const run = async () => (await rows("select * from runs"))[0];
const effects = async () => rows("select * from effects order by step");
const release = () => pool.query("update connections set next_ms=0");
const start = () => admit(pool, scope, comment());
async function next() {
  await release();
  const job = await claim(pool);
  assert.ok(job);
  const req = await authorize(pool, job);
  assert.ok(req);
  return req;
}
async function handed() {
  const req = await next();
  assert.ok(await (await import("../src/dispatch.ts")).beginTransport(pool, req));
  return req;
}
async function prompt() {
  await start();
  const first = await handed();
  await settle(pool, first, ok());
  return handed();
}
async function wait() {
  const request = await prompt();
  await settle(pool, request, ok("alice", "msg"));
}

export { db, effects, handed, next, pool, prompt, release, rows, run, start, wait };

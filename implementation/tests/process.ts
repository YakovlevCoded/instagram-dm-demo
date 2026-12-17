import { Pool, type PoolConfig } from "pg";
import { dispatch, finish, receive, stopping } from "../scripts/ipc.ts";
import type { Scope } from "../src/db.ts";
import { admit } from "../src/engine.ts";
import { type Authority, authorize, claim, type Result, settle, sweep } from "../src/worker.ts";

const { settings, scope, task, event, receipt, attempt } = await receive<{
  settings: PoolConfig;
  scope: Scope;
  task: string;
  event: Parameters<typeof admit>[2];
  receipt: Result;
  attempt: Authority;
}>("init");
const pool = new Pool({ ...settings, max: 1, statement_timeout: 5000 });
const { rows } = await pool.query("select pg_backend_pid() as pid");
process.send?.({ phase: "ready", pid: rows[0].pid });
await receive("start");
async function execute() {
  if (stopping) process.exit(1);
  if (task === "admit") return admit(pool, scope, event);
  if (task === "sweep") return sweep(pool);
  if (task === "settle") return settle(pool, attempt, receipt);
  if (task !== "dispatch" && task !== "pause") process.exit(1);
  const job = await claim(pool);
  if (!job) return "empty";
  if (task === "pause") {
    process.send?.({ phase: "claimed", job });
    await receive("resume");
    if (stopping) process.exit(1);
  }
  const action = await authorize(pool, job);
  if (!action) return "not authorized";
  await settle(pool, action, await dispatch(action));
  const row = await pool.query("select outcome from attempts where id=$1", [action.attemptId]);
  return row.rows[0].outcome;
}
const result = await execute();
await pool.end();
finish({ phase: "done", result });

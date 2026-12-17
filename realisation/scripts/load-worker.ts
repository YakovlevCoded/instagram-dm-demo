import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";
import { tick } from "../src/worker.ts";
import { dispatch, finish, receive, stopping } from "./ipc.ts";

const { settings } = await receive("init");
const pool = new Pool({ ...settings, max: 1, statement_timeout: 3000 });
await pool.query("select 1");
process.send?.({ phase: "ready" });
await receive("start");
const until = Date.now() + 15000;
while (!stopping && Date.now() < until) {
  let worked = false;
  await tick(pool, (action) => {
    worked = true;
    return dispatch(action);
  });
  if (!worked) await delay(12);
}
await pool.end();
finish({ phase: "usage", usage: process.resourceUsage() });

import { setTimeout as delay } from "node:timers/promises";
import type { Pool, PoolClient } from "pg";
import { type Event, transition } from "./domain.ts";

export type Scope = { tenant: string; account: string };
export async function tx<T>(pool: Pool, fn: (c: PoolClient) => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await transaction(pool, fn);
    } catch (error) {
      const code = (error as { code?: string })?.code;
      if (attempt >= 3 || (code !== "40001" && code !== "40P01")) throw error;
      await delay(5 * attempt + Math.floor(Math.random() * 10));
    }
  }
}
async function transaction<T>(pool: Pool, fn: (c: PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect();
  try {
    await c.query("begin");
    const result = await fn(c);
    await c.query("commit");
    return result;
  } catch (error) {
    await c.query("rollback");
    throw error;
  } finally {
    c.release();
  }
}
export async function now(c: PoolClient): Promise<number> {
  return (await c.query("select floor(extract(epoch from clock_timestamp())*1000)::float8 as ms"))
    .rows[0].ms;
}
export async function lock(c: PoolClient, { account, tenant }: Scope) {
  const row = (
    await c.query("select * from connections where account=$1 and tenant=$2 for update", [
      account,
      tenant,
    ])
  ).rows[0];
  if (!row) throw Error("Unknown connection");
  return row;
}
export async function closeRun(
  c: PoolClient,
  run: string,
  state: "complete" | "stopped" | "expired" | "failed" | "killed",
  ms: number,
) {
  const row = (await c.query("select state from runs where id=$1 and closed is null", [run]))
    .rows[0];
  if (!row) return;
  const event: Event = state === "complete" ? { type: "accepted", step: "link" } : { type: state };
  if (transition(row.state, event) !== state) throw Error("Invalid closure");
  await c.query("update runs set closed=$2,state=$3 where id=$1 and closed is null", [
    run,
    ms,
    state,
  ]);
  await c.query(
    "update effects set state='cancelled' where run=$1 and state in ('ready','claimed')",
    [run],
  );
}
export async function enqueue(
  c: PoolClient,
  account: string,
  run: string,
  step: string,
  ms: number,
) {
  await c.query("insert into effects(account,run,step,due) values($1,$2,$3,$4)", [
    account,
    run,
    step,
    ms,
  ]);
}

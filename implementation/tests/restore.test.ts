import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { test } from "node:test";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { claim, tick } from "../src/worker.ts";
import { comment, scope } from "./fixtures.ts";
import { db, pool } from "./harness.ts";

test("quarantined snapshot cannot repeat a send accepted after the backup", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  const event = comment();
  await fake.event(event);
  const restored = await restore(async () => {
    await tick(pool, fake.send);
    assert.equal(fake.accepted.size, 1);
  });
  t.after(() => restored.close());
  const other = await local(restored.pool, scope, true);
  t.after(() => other.close());
  assert.equal((await restored.pool.query("select state from effects")).rows[0].state, "ready");
  assert.equal((await restored.pool.query("select count(*)::int n from replay_keys")).rows[0].n, 1);
  assert.equal(await claim(restored.pool), undefined);
  await tick(restored.pool, other.send);
  assert.equal((await other.event(comment("bob", "two"))).status, 503);
  assert.equal(other.calls.length, 0);
  assert.equal(other.accepted.size, 0);
  assert.equal(fake.calls.length, 1);
});

test("a permit from before the snapshot cannot settle during quarantine", async (t) => {
  const { authorize, settle } = await import("../src/worker.ts");
  const { ok } = await import("./fixtures.ts");
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await fake.event(comment());
  const job = await claim(pool);
  assert.ok(job);
  const req = await authorize(pool, job);
  assert.ok(req);
  const restored = await restore();
  t.after(() => restored.close());
  await settle(restored.pool, req, ok());
  assert.equal((await restored.pool.query("select state from runs")).rows[0].state, "public");
  assert.equal(
    (await restored.pool.query("select outcome from attempts")).rows[0].outcome,
    "sending",
  );
  assert.equal((await restored.pool.query("select * from effects")).rowCount, 1);
  assert.equal(fake.calls.length, 0);
});

async function restore(afterSnapshot?: () => Promise<void>) {
  const args = (s: typeof db.settings) => [
    "-h",
    s.host,
    "-p",
    String(s.port),
    "-U",
    s.user,
    "-d",
    s.database,
  ];
  const env = { PATH: process.env.PATH, LC_ALL: "C" };
  const data = execFileSync(
    "pg_dump",
    [...args(db.settings), "--data-only", "--no-owner", "--no-acl"],
    { env },
  );
  await afterSnapshot?.();
  const restored = await sandbox();
  try {
    execFileSync(
      "psql",
      [
        ...args(restored.settings),
        "-X",
        "-v",
        "ON_ERROR_STOP=1",
        "-1",
        "-f",
        "-",
        "-c",
        "update public.connections set confirmed=false",
      ],
      { env, input: data },
    );
    return restored;
  } catch (error) {
    await restored.close();
    throw error;
  }
}

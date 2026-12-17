import assert from "node:assert/strict";
import { test } from "node:test";
import { tx } from "../src/db.ts";
import { admit } from "../src/engine.ts";
import { settle, tick } from "../src/worker.ts";
import { dm, ok, scope } from "./fixtures.ts";
import { effects, handed, pool, rows, run, start, wait } from "./harness.ts";

test("serialization failure while settling repeats only the database transaction", async () => {
  await start();
  await pool.query(`create sequence fail_once;
 create function disrupt() returns trigger language plpgsql as $$ begin
 if nextval('fail_once')=1 then raise exception 'conflict' using errcode='40001'; end if;
 return new; end $$;
 create trigger disrupt before update of outcome on attempts for each row execute function disrupt()`);
  let calls = 0;
  try {
    await tick(pool, async (req) => {
      assert.ok(await (await import("../src/dispatch.ts")).beginTransport(pool, req));
      calls++;
      return ok();
    });
    assert.equal((await run()).state, "prompt");
    assert.equal(calls, 1);
    assert.equal((await rows("select * from attempts")).length, 1);
    assert.equal(Number((await rows("select last_value from fail_once"))[0].last_value), 2);
  } finally {
    await pool.query(
      "drop trigger disrupt on attempts;drop function disrupt();drop sequence fail_once",
    );
  }
});
test("deadlock retries stop after three transactions", async () => {
  let tries = 0;
  await assert.rejects(
    tx(pool, async (c) => {
      tries++;
      await c.query("do $$ begin raise exception 'conflict' using errcode='40P01'; end $$");
    }),
    /conflict/,
  );
  assert.equal(tries, 3);
});
test("deadline clock is read after a blocking account lock", async () => {
  await wait();
  const guard = await pool.connect();
  await guard.query("begin");
  await guard.query("select * from connections for update");
  const answer = admit(pool, scope, dm(undefined, "alice", "msg"));
  try {
    const end = Date.now() + 2000;
    while (true) {
      assert.ok(Date.now() < end);
      const [blocked] = await rows(
        "select ceil(extract(epoch from xact_start)*1000)+1 as cut,extract(epoch from clock_timestamp())*1000 as current_ms from pg_stat_activity where wait_event_type='Lock'",
      );
      if (blocked && Number(blocked.cut) < Number(blocked.current_ms)) {
        await guard.query("update runs set deadline=$1", [blocked.cut]);
        break;
      }
    }
  } finally {
    await guard.query("commit");
    guard.release();
  }
  await answer;
  assert.equal((await run()).state, "expired");
  assert.equal((await effects()).length, 2);
});
test("late rejection cannot downgrade a recorded acceptance", async () => {
  await start();
  const req = await handed();
  await settle(pool, req, ok());
  await settle(pool, req, { kind: "permanent" });
  await settle(pool, req, { kind: "unknown" });
  assert.equal((await rows("select outcome from attempts"))[0].outcome, "accepted");
  assert.equal((await run()).state, "prompt");
});

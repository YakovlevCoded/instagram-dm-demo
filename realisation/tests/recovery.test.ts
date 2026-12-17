import assert from "node:assert/strict";
import { test } from "node:test";
import { Pool } from "pg";
import { admit, kill, configure as publish } from "../src/engine.ts";
import { authorize, claim, type Request, type Result, settle, sweep, tick } from "../src/worker.ts";
import { comment, config, configure, dm, ok, scope } from "./fixtures.ts";
import { db, effects, handed, next, pool, release, rows, run, start, wait } from "./harness.ts";

test("crash before commit rolls back inbox and run, lost intake ACK deduplicates", async () => {
  const event = comment();
  await pool.query(`create function fail_intent() returns trigger language plpgsql as $$ begin raise exception 'fault'; end $$;
 create trigger inject before insert on effects for each row execute function fail_intent()`);
  try {
    await assert.rejects(admit(pool, scope, event), /fault/);
  } finally {
    await pool.query("drop trigger inject on effects;drop function fail_intent()");
  }
  assert.equal((await rows("select * from inbox")).length, 0);
  assert.equal(await run(), undefined);
  await admit(pool, scope, event);
  const restart = new Pool(db.settings);
  try {
    await admit(restart, scope, event);
  } finally {
    await restart.end();
  }
  assert.equal((await effects()).length, 1);
});
test("abandoned sending lease is unknown and late receipt after expiry is audit only", async () => {
  await start();
  const req = await next();
  assert.ok(await (await import("../src/dispatch.ts")).beginTransport(pool, req));
  await pool.query("update effects set lease=0");
  await sweep(pool);
  await release();
  assert.equal(await claim(pool), undefined);
  assert.equal((await effects())[0].state, "unknown");
  await pool.query("update runs set deadline=0");
  await sweep(pool);
  await settle(pool, req, ok());
  assert.equal((await run()).state, "expired");
  assert.equal((await effects())[0].state, "accepted");
  assert.equal((await effects()).length, 1);
});
test("hot account throttle allows another tenant and caps attempts", async () => {
  await start();
  await admit(pool, scope, comment("bob", "two"));
  const req = await handed();
  const throttle = { kind: "retry" as const, retryMs: 10000 };
  await settle(pool, req, throttle);
  assert.equal(await claim(pool), undefined);
  assert.ok(
    Number((await rows("select next_ms from connections"))[0].next_ms) >= Date.now() + 9000,
  );
  const quiet = { tenant: "other", account: "quiet" };
  await configure(pool, quiet, 0, config);
  await admit(pool, quiet, comment());
  const job = await claim(pool);
  assert.ok(job);
  assert.equal(job.account, "quiet");
  await kill(pool, quiet);
  await pool.query("update effects set due=0 where tries>0");
  const second = await handed();
  assert.equal(second.person, req.person);
  await settle(pool, second, throttle);
  await pool.query("update effects set due=0 where tries>0");
  const third = await handed();
  await settle(pool, third, throttle);
  assert.equal((await rows("select * from effects where state='failed' and tries=3")).length, 1);
  assert.equal((await rows("select distinct id from attempts")).length, 3);
});
test("link authorization cannot extend provider window", async () => {
  await wait();
  const answer = dm(undefined, "alice", "msg");
  await admit(pool, scope, answer);
  assert.equal(Number((await run()).deadline), answer.at + 23 * 3600000);
  await release();
  const job = await claim(pool);
  assert.ok(job);
  await pool.query("update runs set deadline=0");
  assert.equal(await authorize(pool, job), undefined);
  assert.equal((await run()).state, "expired");
});
test("two workers at a sender barrier, then STOP", async () => {
  await start();
  const reached = Promise.withResolvers<Request>();
  const resume = Promise.withResolvers<Result>();
  const sending = tick(pool, async (action) => {
    reached.resolve(action);
    return resume.promise;
  });
  const request = await reached.promise;
  try {
    assert.equal(request.step, "public");
    await release();
    await tick(pool, async () => assert.fail("duplicate"));
    await admit(pool, scope, dm("STOP"));
  } finally {
    resume.resolve(ok());
    await sending;
  }
  assert.equal((await run()).state, "stopped");
  assert.equal((await effects()).length, 1);
});

test("DM and timeout serialize at the account lock in both orders", async () => {
  for (const expired of [false, true]) {
    await pool.query("truncate connections cascade");
    await configure(pool, scope, 0, config);
    await wait();
    const barrier = await pool.connect();
    await barrier.query("begin");
    await barrier.query("select * from connections for update");
    await pool.query("update runs set deadline=0");
    const answer = admit(pool, scope, dm(undefined, "alice", "msg"));
    const timer = sweep(pool);
    try {
      const end = Date.now() + 3000;
      while (
        (
          await rows(
            "select pid from pg_stat_activity where wait_event_type='Lock' and datname=current_database()",
          )
        ).length < 2
      ) {
        assert.ok(Date.now() < end, "two independent connections should block");
      }
      if (!expired)
        await barrier.query(
          "update runs set deadline=floor(extract(epoch from clock_timestamp())*1000)+60000",
        );
    } finally {
      await barrier.query("commit");
      barrier.release();
    }
    await Promise.all([answer, timer]);
    assert.equal((await run()).state, expired ? "expired" : "link");
  }
});

test("delayed overlapping comment and ambiguous plain DM cannot reach a new run", async () => {
  await wait();
  const delayed = comment("alice", "overlap");
  await admit(pool, scope, dm(undefined, "alice", "msg"));
  const link = await handed();
  await settle(pool, link, ok());
  await admit(pool, scope, delayed);
  assert.equal((await rows("select * from runs")).length, 1);
  await pool.query("update runs set closed=closed-100");
  await admit(pool, scope, comment("alice", "fresh"));
  const pub = await handed();
  await settle(pool, pub, ok());
  const prompt = await handed();
  await settle(pool, prompt, ok("alice", "second"));
  await pool.query("update runs set prompt_at=prompt_at-1 where closed is null");
  await admit(pool, scope, dm());
  assert.equal((await rows("select state from runs where closed is null"))[0].state, "waiting");
  await admit(pool, scope, dm(undefined, "alice", "second"));
  assert.equal((await rows("select state from runs where closed is null"))[0].state, "link");
});
test("receipt commit failure never replays a provider call", async () => {
  await start();
  await pool.query(`create function fail_receipt() returns trigger language plpgsql as $$ begin raise exception 'fault'; end $$;
 create trigger inject before update of outcome on attempts for each row execute function fail_receipt()`);
  let count = 0;
  let authority: Request | undefined;
  const receipt = ok();
  try {
    await assert.rejects(
      tick(pool, async (req) => {
        count++;
        authority = req;
        assert.ok(await (await import("../src/dispatch.ts")).beginTransport(pool, req));
        receipt.at = Date.now();
        return receipt;
      }),
      /fault/,
    );
  } finally {
    await pool.query("drop trigger inject on attempts;drop function fail_receipt()");
  }
  assert.equal((await effects())[0].state, "sending");
  await pool.query("update effects set lease=0");
  await sweep(pool);
  await release();
  await tick(pool, async () => {
    count++;
    return ok();
  });
  assert.equal(count, 1);
  assert.ok(authority);
  await settle(pool, authority, receipt);
  assert.equal((await run()).state, "prompt");
});
test("silent loss of inbound events expires without a reminder", async () => {
  await wait();
  await pool.query("update runs set deadline=0");
  await sweep(pool);
  assert.equal((await run()).state, "expired");
  assert.equal((await effects()).length, 2);
});

test("missing account capabilities fail before publication", async () => {
  const access = { ...scope, privateReply: true, inboundDM: true };
  for (const missing of [{ inboundDM: false }, { privateReply: false }, { account: "other" }]) {
    await assert.rejects(publish(pool, scope, 1, config, { ...access, ...missing }), /capability/);
  }
  assert.equal((await rows("select * from recipes")).length, 1);
});

test("worker process exits after durable authorization", async () => {
  await start();
  const { spawnSync } = await import("node:child_process");
  const child = spawnSync(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `
 import {Pool} from 'pg'
 import {tick} from './src/worker.ts'
 const db = new Pool(JSON.parse(process.argv[1]))
 await tick(db,async()=>process.exit(71))
 process.exit(72)
 `,
      JSON.stringify(db.settings),
    ],
    { env: {}, timeout: 5000 },
  );
  assert.equal(child.status, 71);
  assert.equal((await effects())[0].state, "sending");
  await pool.query("update effects set lease=0");
  await sweep(pool);
  await release();
  await tick(pool, async () => assert.fail("must not send again"));
  assert.equal((await effects())[0].state, "failed");
  assert.equal((await rows("select * from attempts")).length, 1);
});
test("ready quiet account wins while hot backlog is still eligible", async () => {
  const quiet = { tenant: "quiet", account: "quiet" };
  await configure(pool, quiet, 0, config);
  for (let n = 0; n < 10; n++) await admit(pool, scope, comment(`person${n}`, `comment${n}`));
  const first = await claim(pool);
  assert.equal(first?.account, scope.account);
  await admit(pool, quiet, comment());
  assert.equal((await claim(pool))?.account, quiet.account);
});
test("no automatic send after ambiguous exception", async () => {
  await start();
  let calls = 0;
  const broken = async (req: Request) => {
    assert.ok(await (await import("../src/dispatch.ts")).beginTransport(pool, req));
    calls++;
    throw Error("canary@example.org");
  };
  await tick(pool, broken);
  await release();
  await tick(pool, broken);
  assert.equal(calls, 1);
  assert.equal((await effects())[0].state, "unknown");
  assert.doesNotMatch(JSON.stringify(await rows("select * from attempts")), /canary|@/);
});

test("failure before the handoff commit cannot leave a permanent unknown", async () => {
  await start();
  await pool.query(`create function block_handoff() returns trigger language plpgsql as $$ begin raise exception 'fault'; end $$;
 create trigger before_send before update of handed_at on attempts for each row execute function block_handoff()`);
  const { local } = await import("../src/local.ts");
  const fake = await local(pool, scope, true);
  try {
    await tick(pool, fake.send);
    assert.equal(fake.calls.length, 0);
    assert.equal((await effects())[0].state, "failed");
    assert.equal((await rows("select outcome from attempts"))[0].outcome, "permanent");
  } finally {
    await fake.close();
    await pool.query("drop trigger before_send on attempts;drop function block_handoff()");
  }
});

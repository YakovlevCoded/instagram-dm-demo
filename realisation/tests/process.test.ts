import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { type TestContext, test } from "node:test";
import { admit, kill } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { cleanup } from "../src/retention.ts";
import { claim, sweep, tick } from "../src/worker.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";
import { db, effects, pool, release, rows, run, start } from "./harness.ts";

type Fake = Awaited<ReturnType<typeof local>>;
async function boot(t: TestContext, task: string, params: object = {}) {
  const child = fork(new URL("./process.ts", import.meta.url), [], {
    env: {},
    execArgv: [],
    timeout: 8000,
  });
  const exit = once(child, "exit");
  async function stop() {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exit;
  }
  t.after(stop);
  let phase = "start";
  function exchange(value: object = { phase }) {
    return new Promise<Record<string, unknown>>((resolve, reject) => {
      const failed = () => reject(Error("premature worker exit"));
      child.once("exit", failed);
      child.once("message", (reply: Record<string, unknown>) => {
        child.off("exit", failed);
        if (reply.phase === "claimed") phase = "resume";
        resolve(reply);
      });
      child.send(value);
    });
  }
  const ready = await exchange({ phase: "init", settings: db.settings, task, scope, ...params });
  assert.equal(ready.phase, "ready");
  async function send(fake: Fake) {
    const result = await exchange();
    if (result.phase === "done") return result.result;
    assert.equal(result.phase, "authorized");
    const action = result.action as Parameters<Fake["send"]>[0];
    const receipt = await fake.send(action);
    const done = await exchange({ phase: "result", attemptId: action.attemptId, result: receipt });
    assert.equal(done.phase, "done");
    return done.result;
  }
  return { pid: ready.pid, exchange, stop, send };
}
async function fixture(t: TestContext) {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  return fake;
}
test("three processes deduplicate, fence a revived claimant and deliver through one HTTP provider", {
  timeout: 15000,
}, async (t) => {
  const fake = await fixture(t);
  const event = comment();

  const group = await Promise.all(
    [event, event, comment("alice", "second")].map((event) => boot(t, "admit", { event })),
  );
  assert.equal(new Set(group.map((g) => g.pid)).size, 3);
  const results = await Promise.all(group.map((g) => g.exchange()));
  assert.equal(results.filter((r) => r.result === "started").length, 1);
  assert.equal((await rows("select * from inbox")).length, 2);
  assert.equal((await effects()).length, 1);
  const old = await boot(t, "pause");
  assert.equal((await old.exchange()).phase, "claimed");
  await pool.query("update effects set lease=0");
  const workers = await Promise.all([boot(t, "dispatch"), boot(t, "dispatch")]);
  const sent = await Promise.all(workers.map((w) => w.send(fake)));
  assert.equal(sent.filter((s) => s === "accepted").length, 1);
  assert.equal((await old.exchange()).result, "not authorized");
  assert.equal(fake.calls.length, 1);
  assert.equal(fake.accepted.size, 1);
  assert.equal((await run()).state, "prompt");
});
test("kill worker after provider acceptance, reconcile out of order and race timeout", {
  timeout: 20000,
}, async (t) => {
  const fake = await fixture(t);
  await fake.event(comment());
  const first = await boot(t, "dispatch");
  await first.send(fake);
  await release();
  const second = await boot(t, "dispatch");
  const action = await second.exchange();
  assert.equal(action.phase, "authorized");
  const proof = await fake.send(action.action as Parameters<Fake["send"]>[0]);
  assert.equal(proof.kind, "accepted");
  await second.stop();
  assert.equal((await rows("select * from attempts where outcome='sending'")).length, 1);
  await pool.query("update effects set lease=0");
  const reaper = await boot(t, "sweep");
  await reaper.exchange();
  await release();
  assert.equal(await (await boot(t, "dispatch")).send(fake), "empty");
  assert.equal(fake.calls.length, 2);
  assert.equal(fake.accepted.size, 2);
  const replay = await Promise.all(
    [1, 0, 1].map((index) => {
      const attempt = fake.calls[index].attemptId;
      return boot(t, "settle", {
        attempt: fake.authority(attempt),
        receipt: fake.accepted.get(attempt),
      });
    }),
  );
  await Promise.all(replay.map((w) => w.exchange()));
  assert.equal((await run()).state, "waiting");
  const answer = await boot(t, "admit", { event: dm(undefined, "alice", proof.message) });
  const timeout = await boot(t, "sweep");
  const guard = await pool.connect();
  await guard.query("begin");
  await guard.query("select * from connections for update");
  await pool.query("update runs set deadline=0");
  const raced = Promise.all([answer.exchange(), timeout.exchange()]);
  try {
    const end = Date.now() + 3000;
    while ((await rows("select pid from pg_stat_activity where wait_event_type='Lock'")).length < 2)
      assert.ok(Date.now() < end);
    await guard.query(
      "update runs set deadline=floor(extract(epoch from clock_timestamp())*1000)+60000",
    );
  } finally {
    await guard.query("commit");
    guard.release();
  }
  await raced;
  assert.equal((await run()).state, "link");
  await (await boot(t, "dispatch")).send(fake);
  assert.equal((await run()).state, "complete");
  assert.equal(fake.calls.length, 3);
  assert.equal(fake.accepted.size, 3);
});
test("different processes observe one shared cooldown and another account progresses", {
  timeout: 15000,
}, async (t) => {
  const hot = await fixture(t);
  await hot.event(comment());
  await hot.event(comment("bob", "two"));
  hot.modes.push("429");
  await (await boot(t, "dispatch")).send(hot);
  assert.equal(await (await boot(t, "dispatch")).send(hot), "empty");
  const other = { tenant: "other", account: "quiet" };
  await configure(pool, other, 0, config);
  const quiet = await local(pool, other, true);
  t.after(() => quiet.close());
  await quiet.event(comment());
  await (await boot(t, "dispatch")).send(quiet);
  assert.equal(quiet.accepted.size, 1);
  assert.equal(hot.calls.length, 1);
  assert.equal(hot.accepted.size, 0);
});

test("kill before handoff leaves zero calls and a definitive failure", {
  timeout: 10000,
}, async (t) => {
  const fake = await fixture(t);
  await fake.event(comment());
  const worker = await boot(t, "dispatch");
  assert.equal((await worker.exchange()).phase, "authorized");
  await worker.stop();
  await pool.query("update effects set lease=0");
  await (await boot(t, "sweep")).exchange();
  await release();
  assert.equal(await (await boot(t, "dispatch")).send(fake), "empty");
  assert.equal(fake.calls.length, 0);
  assert.equal(fake.accepted.size, 0);
  assert.equal((await rows("select outcome from attempts"))[0].outcome, "permanent");
});

for (const event of ["STOP", "kill"]) {
  test(`claimed action is cancelled before authorization by ${event}`, {
    timeout: 15000,
  }, async (t) => {
    const fake = await fixture(t);
    await start();
    const worker = await boot(t, "pause");
    const barrier = await worker.exchange();
    assert.equal(barrier.phase, "claimed");
    const [job] = await effects();
    assert.equal(job.state, "claimed");
    assert.equal(job.fence, 1);
    assert.notEqual((await rows("select pg_backend_pid() as pid"))[0].pid, worker.pid);

    if (event === "STOP") assert.equal(await admit(pool, scope, dm("STOP")), "stopped");
    else await kill(pool, scope);
    assert.equal((await run()).state, event === "STOP" ? "stopped" : "killed");
    assert.equal((await effects())[0].state, "cancelled");
    assert.equal(await worker.send(fake), "not authorized");

    await pool.query("update effects set lease=0 where id=$1", [job.id]);
    await sweep(pool);
    assert.equal(await claim(pool), undefined);
    await tick(pool, fake.send);
    const remaining = await effects();
    assert.equal(remaining.length, 1);
    assert.equal(remaining[0].id, job.id);
    assert.equal(remaining[0].state, "cancelled");
    assert.equal(remaining[0].fence, job.fence);
    assert.equal((await rows("select id from attempts")).length, 0);
    assert.equal(fake.calls.length, 0);
    assert.equal(fake.accepted.size, 0);

    await pool.query("update replay_keys set check_at=0");
    const stats = await cleanup(pool, scope);
    assert.equal(stats.held, 0);
    assert.equal(stats.history, event === "STOP" ? 2 : 1);
    assert.equal(stats.retired, 0);
    assert.equal((await rows("select 1 from inbox")).length, 0);
  });
}

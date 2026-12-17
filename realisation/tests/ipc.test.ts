import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { type TestContext, test } from "node:test";
import { local } from "../src/local.ts";
import { type Request, sweep, tick } from "../src/worker.ts";
import { scope } from "./fixtures.ts";
import { db, effects, pool, release, rows, run, start } from "./harness.ts";

async function pending(t: TestContext, load: boolean) {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await start();
  const file = load ? "../scripts/load-worker.ts" : "./process.ts";
  const child = fork(new URL(file, import.meta.url), [], {
    env: {},
    execArgv: [],
    timeout: 5000,
    killSignal: "SIGKILL",
  });
  const exit = once(child, "exit");
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exit;
  });
  const phases: string[] = [];
  child.on("message", (msg: { phase: string }) => phases.push(msg.phase));
  async function exchange(data: object) {
    const next = once(child, "message");
    child.send(data);
    const [message] = await Promise.race([next, exit]);
    return message;
  }
  const ready = await exchange({ phase: "init", settings: db.settings, scope, task: "dispatch" });
  assert.equal(ready?.phase, "ready");
  const request = await exchange({ phase: "start" });
  assert.equal(request?.phase, "authorized");
  const action: Request = request.action;
  const result = await fake.send(action);
  assert.equal(result.kind, "accepted");
  const reply = { phase: "result", attemptId: action.attemptId, result };
  return { child, exit, phases, fake, reply };
}

for (const order of ["stop first", "result first", "stale first"]) {
  test(`IPC drains one accepted call with ${order}`, async (t) => {
    const load = order !== "stale first";
    const { child, exit, phases, fake, reply } = await pending(t, load);
    if (order === "stop first") child.send({ phase: "stop" });
    if (!load) {
      child.send({ phase: "resume" });
      child.send({ ...reply, attemptId: "other", result: { kind: "permanent" } });
    }
    child.send(reply);
    if (order === "result first") child.send({ phase: "stop" });
    assert.deepEqual(await exit, [0, null]);
    assert.deepEqual(phases, ["ready", "authorized", load ? "usage" : "done"]);
    assert.equal(fake.calls.length, 1);
    assert.equal(fake.accepted.size, 1);
    assert.deepEqual(await rows("select outcome from attempts"), [{ outcome: "accepted" }]);
    assert.equal((await run()).state, "prompt");
  });
}

for (const mode of ["missing", "disconnect"]) {
  test(`IPC fails closed on ${mode} after handoff`, async (t) => {
    const { child, exit, phases, fake, reply } = await pending(t, mode === "missing");
    if (mode === "disconnect") child.disconnect();
    else {
      child.send({ phase: "stop" });
      child.send({ ...reply, attemptId: "other" });
    }
    assert.deepEqual(await exit, [1, null]);
    assert.deepEqual(phases, ["ready", "authorized"]);
    assert.deepEqual(await rows("select outcome from attempts"), [{ outcome: "sending" }]);
    await pool.query("update effects set lease=0");
    await sweep(pool);
    await release();
    await tick(pool, fake.send);
    assert.equal(fake.calls.length, 1);
    assert.equal(fake.accepted.size, 1);
    assert.deepEqual(await rows("select outcome from attempts"), [{ outcome: "unknown" }]);
    assert.equal((await effects())[0].state, "unknown");
    assert.equal((await run()).state, "public");
  });
}

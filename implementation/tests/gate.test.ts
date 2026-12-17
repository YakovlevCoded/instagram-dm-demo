import assert from "node:assert/strict";
import { test } from "node:test";
import { admit, kill } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { comment, dm, scope } from "./fixtures.ts";
import { next, pool } from "./harness.ts";

for (const scenario of ["STOP", "revocation", "expiry", "lease"] as const) {
  test(`sender rejects authorization overtaken by ${scenario}`, async (t) => {
    const fake = await local(pool, scope, true);
    t.after(() => fake.close());
    await fake.event(comment());
    const req = await next();
    if (scenario === "STOP") await admit(pool, scope, dm("STOP"));
    if (scenario === "revocation") await kill(pool, scope);
    if (scenario === "expiry") await pool.query("update runs set deadline=0");
    if (scenario === "lease") await pool.query("update effects set lease=0");
    await fake.send(req);
    assert.equal(fake.calls.length, 0);
    assert.equal(fake.accepted.size, 0);
  });
}
test("sender binds request and consumes the transport permit once", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await fake.event(comment());
  const req = await next();
  await fake.send({ ...req, text: "modified" });
  await fake.send({ ...req, person: "other" });
  assert.equal(fake.calls.length, 0);
  await Promise.all([fake.send(req), fake.send(req)]);
  assert.equal(fake.calls.length, 1);
  assert.equal(fake.accepted.size, 1);
});

test("attempt ID alone cannot forge transport or settlement", async (t) => {
  const fake = await local(pool, scope, true);
  t.after(() => fake.close());
  await fake.event(comment());
  const req = await next();
  const { settle } = await import("../src/worker.ts");
  const evidence = {
    kind: "accepted" as const,
    at: Date.now(),
    recipient: "alice",
    message: "forged",
  };
  await Reflect.apply(settle, null, [pool, req.attemptId, evidence]);
  assert.equal((await pool.query("select outcome from attempts")).rows[0].outcome, "sending");
  const altered = { ...req, permit: "incorrect" };
  await fake.send(altered);
  assert.equal(fake.calls.length, 0);
  await settle(pool, altered, evidence);
  await settle(pool, { ...req, account: "wrong" }, evidence);
  assert.equal((await pool.query("select outcome from attempts")).rows[0].outcome, "sending");
  const receipt = await fake.send(req);
  await settle(pool, req, receipt);
  assert.equal(fake.calls.length, 1);
  assert.equal((await pool.query("select state from runs")).rows[0].state, "prompt");
  assert.ok(
    !JSON.stringify([
      fake.logs,
      fake.calls,
      (await pool.query("select * from attempts")).rows,
    ]).includes(req.permit),
  );
});

test("an authorized permit cannot prove acceptance before handoff", async () => {
  const { settle } = await import("../src/worker.ts");
  const { ok } = await import("./fixtures.ts");
  await admit(pool, scope, comment());
  const req = await next();
  await settle(pool, req, ok());
  assert.equal((await pool.query("select state from runs")).rows[0].state, "public");
  assert.equal((await pool.query("select * from effects")).rowCount, 1);
});
test("disabled accounts still store opt-outs", async () => {
  await kill(pool, scope);
  assert.equal(await admit(pool, scope, dm("STOP")), "stopped");
  assert.equal((await pool.query("select * from suppressed")).rowCount, 1);
});

test("only a rejection after handoff can pause other work past this deadline", async () => {
  const { settle, claim } = await import("../src/worker.ts");
  const { beginTransport } = await import("../src/dispatch.ts");
  await admit(pool, scope, comment());
  const req = await next();
  const quota = async () => (await pool.query("select next_ms from connections")).rows[0].next_ms;
  const before = await quota();
  const rejected = { kind: "retry" as const, retryMs: 60000 };
  await settle(pool, req, rejected);
  assert.equal(await quota(), before);
  assert.ok(await beginTransport(pool, req));
  await pool.query("update runs set deadline=$1", [Date.now() + 5000]);
  await admit(pool, scope, comment("bob", "two"));
  await settle(pool, req, rejected);
  assert.ok(Number(await quota()) >= Date.now() + 59000);
  assert.equal(
    (await pool.query("select state from runs where person='alice'")).rows[0].state,
    "failed",
  );
  assert.equal(await claim(pool), undefined);
});

import assert from "node:assert/strict";
import { test } from "node:test";
import { admit } from "../src/engine.ts";
import { recipe } from "../src/policy.ts";
import { comment, config, configure, dm, scope } from "./fixtures.ts";
import { effects, pool, run, wait } from "./harness.ts";

const variants = ["price", "pricing!", "prcing"] as const;
test("explicit variants require opt-in and never match substrings or negation", async () => {
  for (const [i, text] of [
    ...variants,
    "not pricing",
    "overpricing",
    "pricing now",
    "stop",
  ].entries()) {
    const event = { ...comment("alice", `miss${i}`), text };
    assert.notEqual(await admit(pool, scope, event), "started");
  }
  assert.equal((await effects()).length, 0);
  await configure(pool, scope, 1, { ...config, variants: [...variants] });
  for (const [i, text] of [
    "not pricing",
    "overpricing",
    "no price",
    "prcing now",
    "stop",
  ].entries()) {
    assert.notEqual(
      await admit(pool, scope, { ...comment("alice", `avoid${i}`), text }),
      "started",
    );
  }
  for (const [i, text] of [...variants, " PRICING "].entries()) {
    assert.equal(
      await admit(pool, scope, { ...comment(`person${i}`, `match${i}`), text }),
      "started",
    );
  }
  assert.equal((await effects()).length, 4);
});
test("uncertain keyword yields a hint without any send or run", async () => {
  assert.equal(await admit(pool, scope, { ...comment(), text: "pricin" }), "hint");
  assert.equal(await run(), undefined);
  assert.equal((await effects()).length, 0);
  for (const invalid of [
    { variants: ["stop"] },
    { keyword: "STOP" },
    { variants: ["not pricing"] },
    { keyword: "books", variants: ["price"] },
  ]) {
    assert.equal(recipe.safeParse({ ...config, ...invalid }).success, false);
  }
});
test("STOP overrides variants and malformed addresses remain uncorrected", async () => {
  await configure(pool, scope, 1, { ...config, variants: [...variants] });
  await wait();
  await admit(pool, scope, dm("reader@", "alice", "msg"));
  assert.equal((await run()).state, "waiting");
  await admit(pool, scope, dm(" stop "));
  assert.equal((await run()).state, "stopped");
  await admit(pool, scope, { ...comment("alice", "next"), text: "price" });
  assert.equal((await effects()).length, 2);
});

test("Pricng requires an explicit new comment with variants enabled", async (t) => {
  const { input } = await import("../web/input.ts");
  const { journey } = await import("../web/journey.ts");
  const lab = await journey();
  t.after(() => lab.close());
  const send = (sample: string, variants: boolean) =>
    lab.play(input.parse({ action: "comment", sample, variants }), new AbortController().signal);
  const strict = await send("missing", false);
  assert.ok(strict.chat[0].body === "Pricng");
  assert.equal(strict.state, "idle");
  assert.equal(strict.hint, true);
  assert.ok(strict.timeline.at(-1)?.label.includes("Hint"));
  assert.equal(strict.inbox, 1);
  assert.deepEqual(strict.effects, []);
  assert.equal(strict.attempts, 0);
  assert.equal(strict.calls, 0);
  assert.equal(strict.accepted, 0);
  const negative = await send("negative", true);
  assert.equal(negative.hint, false);
  assert.equal(negative.calls, 0);
  assert.deepEqual(negative.effects, []);
  const enabled = await send("missing", true);
  assert.equal(enabled.state, "waiting");
  assert.equal(enabled.hint, false);
  assert.equal(enabled.inbox, 3);
  assert.equal(enabled.calls, 2);
  assert.equal(enabled.accepted, 2);
  const stopped = await lab.play({ action: "reply", sample: "stop" }, new AbortController().signal);
  assert.equal(stopped.state, "stopped");
  assert.equal(stopped.calls, 2);
  assert.equal(stopped.accepted, 2);
});

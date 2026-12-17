import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import type { Input } from "../web/input.ts";
import { journey } from "../web/journey.ts";

type Frame = { route: string; packet: string; visible: number; title: string };
const script = "../web/replay.js";
test("recorded steps reveal only the messages available at each decision", async (t) => {
  const { frames } = await import(script);
  const lab = await journey();
  t.after(() => lab.close());
  async function trace(input: Input): Promise<Frame[]> {
    const view = await lab.play(input, new AbortController().signal);
    const copy = structuredClone(view);
    const result = frames(view);
    assert.deepEqual(frames(view), result);
    assert.deepEqual(view, copy);
    return result;
  }
  const hint = await trace({ action: "comment", sample: "missing" });
  assert.equal(hint.at(-1)?.packet, "Hint");
  assert.equal(lab.view.calls, 0);
  const wait = await trace({ action: "comment", sample: "missing", variants: true });
  assert.ok(wait.some((step) => step.packet === "Wait"));
  assert.equal(wait.at(-1)?.route, "read");
  assert.equal(wait.at(-1)?.visible, 4);
  const done = await trace({ action: "reply", sample: "email" });
  assert.deepEqual(done.slice(0, wait.length), wait);
  assert.equal(done.at(-1)?.visible, 6);
  assert.ok(done.some((step) => step.packet === "Link"));
  assert.equal(done.at(-1)?.route, "read");
  assert.equal(lab.view.accepted, 3);
  assert.ok(done.some((step) => step.packet === "DM" && step.visible === 5));
});

test("receipt replay shows a parked reply or lost proof before one link", async () => {
  const { frames } = await import(script);
  for (const action of ["early", "lost", "duplicate"] as const) {
    const lab = await journey();
    try {
      const signal = new AbortController().signal;
      const view = await lab.play({ action }, signal);
      const first: Frame[] = frames(view);
      const packets = first.map((row) => row.packet);
      if (action === "early") {
        assert.ok(packets.includes("Parked"));
        assert.ok(packets.indexOf("Parked") < packets.indexOf("Matched"));
      } else if (action === "lost") {
        assert.equal(packets.at(-1), "Unknown");
        assert.equal(first.at(-1)?.visible, 4);
        assert.equal(view.calls, 2);
        assert.ok(!packets.includes("Link"));
        await lab.play({ action: "reconcile" }, signal);
        assert.deepEqual(frames(view).slice(0, first.length), first);
      } else assert.ok(packets.includes("Duplicate"));
      assert.equal(frames(view).filter((step: Frame) => step.packet === "Link").length, 1);
      assert.equal(view.calls, 3);
      assert.equal(view.accepted, 3);
    } finally {
      await lab.close();
    }
  }
});

test("walkthrough provides a labelled map and motion controls", () => {
  const read = (name: string) => readFileSync(new URL(`../web/${name}`, import.meta.url), "utf8");
  const html = read("index.html");
  for (const id of ["map", "play", "prev", "next", "replay", "reset", "jump", "proof"])
    assert.ok(html.includes(`id="${id}"`), id);
  assert.match(html, /Play walkthrough/);
  assert.match(html, /One PostgreSQL transaction/);
  assert.match(read("screen.css"), /prefers-reduced-motion/);
  assert.doesNotMatch(read("replay.js"), /fetch\(/);
});

test("Kafka illustration follows committed decisions and never projects a lost prompt or STOP", async () => {
  const { frames } = await import(script);
  for (const action of ["run", "lost", "duplicate", "early", "comment"] as const) {
    const lab = await journey();
    try {
      const signal = new AbortController().signal;
      const view = await lab.play(
        action === "comment" ? { action, sample: "exact" } : { action },
        signal,
      );
      if (action === "comment") await lab.play({ action: "reply", sample: "stop" }, signal);
      const steps: Frame[] = frames(view);
      const routes = steps.map((s) => s.route);
      assert.deepEqual(routes.slice(0, 4), ["input", "consume", "commit", "offset"]);
      assert.equal(routes.filter((r) => r === "offset").length, action === "duplicate" ? 3 : 2);
      for (const [i, step] of steps.entries()) {
        if (step.route === "offset") assert.equal(steps[i - 1].route, "commit");
        if (step.route === "read")
          assert.deepEqual(routes.slice(i - 2, i + 1), ["outbox", "publish", "read"]);
      }
      assert.equal(
        routes.filter((r) => r === "read").length,
        action === "lost" ? 1 : action === "comment" ? 2 : 3,
      );
      if (action === "comment") assert.equal(steps.at(-1)?.packet, "STOP");
      assert.ok(!routes.includes("deliver"));
    } finally {
      await lab.close();
    }
  }
  const html = readFileSync(new URL("../web/index.html", import.meta.url), "utf8");
  assert.match(html, /Kafka.*illustrat.*no live broker/i);
  assert.match(html, /Analytics/);
});

import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { configure } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { settle, tick } from "../src/worker.ts";
import type { Input } from "./input.ts";

const comments = {
  exact: "pricing",
  price: "price",
  bang: "pricing!",
  typo: "prcing",
  near: "pricin",
  missing: "Pricng",
  negative: "not pricing",
  substring: "overpricing",
};
const answers = { ok: "OK", bad: "reader@", email: "reader@example.org", stop: "STOP" };
const variants = ["pricing!", "prcing", "price", "pricng"] as const;
const scope = { tenant: "studio", account: "demo" };
const person = "visitor";
const defaults = {
  keyword: "pricing",
  publicText: "Check your DMs for the next step.",
  prompt: "What email should I use for the pricing link?",
  link: "https://shop.example/pricing" as const,
  waitSeconds: 172800,
};
export function empty() {
  return {
    state: "idle",
    hint: false,
    inbox: 0,
    calls: 0,
    accepted: 0,
    attempts: 0,
    effects: [] as { step: string; state: string }[],
    timeline: [] as { label: string; state: string; count: number }[],
    chat: [] as { from: string; body: string; channel: string }[],
  };
}
export async function journey() {
  const db = await sandbox();
  const { pool } = db;
  const fake = await local(pool, scope, true).catch(async (error) => {
    await db.close();
    throw error;
  });
  const view = empty();
  let version = 0;
  async function snapshot(label: string) {
    const ledger = (
      await pool.query(
        `select (select state from runs limit 1) as state,(select count(*)::int from inbox) as inbox,(select count(*)::int from attempts) as attempts`,
      )
    ).rows[0];
    view.effects = (
      await pool.query(
        "select step,state from effects order by case step when 'public' then 1 when 'prompt' then 2 else 3 end",
      )
    ).rows;
    view.state = view.effects.some((row) => row.state === "unknown")
      ? "unknown"
      : (ledger.state ?? "idle");
    view.inbox = ledger.inbox;
    view.attempts = ledger.attempts;
    view.calls = fake.calls.length;
    view.accepted = fake.accepted.size;
    view.timeline.push({ label, state: view.state, count: view.accepted });
  }
  async function event(body: object) {
    const res = await fake.event(body);
    if (res.status !== 202) throw Error("Intake failed");
    return (res.body as { decision: string }).decision;
  }
  async function reply(text: string) {
    const prompt = fake.calls.find((c) => c.step === "prompt");
    if (!prompt) throw Error("Prompt required");
    view.chat.push({ from: "Visitor", body: text, channel: "Private" });
    const decision = await event({
      kind: "dm",
      person,
      id: randomUUID(),
      text,
      at: Date.now(),
      replyTo: fake.accepted.get(prompt.attemptId)?.message,
    });
    await snapshot(`Reply · ${decision}`);
  }
  async function send(signal: AbortSignal, mode = "normal") {
    signal.throwIfAborted();
    const gate = (await pool.query("select next_ms from connections")).rows[0];
    await delay(Math.max(1, Number(gate.next_ms) - Date.now() + 2), undefined, { signal });
    await tick(pool, async (action) => {
      signal.throwIfAborted();
      if (mode === "lost") fake.modes.push("lost");
      const proof = await fake.send(action);
      if (fake.accepted.has(action.attemptId))
        view.chat.push({
          from: "Studio",
          body: action.text,
          channel: action.step === "public" ? "Public" : "Private",
        });
      if (!signal.aborted && mode === "early") await reply(answers.email);
      return proof;
    });

    await snapshot(mode === "lost" ? "Receipt lost" : `${fake.calls.at(-1)?.step} · receipt`);
  }
  async function play(input: Input, signal: AbortSignal) {
    signal.throwIfAborted();
    const { action } = input;
    if (action === "reconcile" && view.state === "unknown") {
      const prompt = fake.calls.find((c) => c.step === "prompt");
      const proof = prompt && fake.accepted.get(prompt.attemptId);
      if (!proof) throw Error("Missing proof");
      await settle(pool, fake.authority(prompt.attemptId), proof);
      await snapshot("Receipt reconciled");
    } else if (action === "reply" && view.state === "waiting") {
      await reply(answers[input.sample]);
    } else if (view.state === "idle" && action !== "reply" && action !== "reconcile") {
      const text = action === "comment" ? comments[input.sample] : "pricing";
      version = await configure(
        pool,
        scope,
        version,
        { ...defaults, variants: input.variants ? [...variants] : [] },
        { ...scope, privateReply: true, inboundDM: true },
      );
      signal.throwIfAborted();
      const comment = { kind: "comment", person, id: randomUUID(), text, at: Date.now() };
      view.chat.push({ from: "Visitor", body: text, channel: "Public" });
      const verdict = await event(comment);
      view.hint = verdict === "hint";
      await snapshot(view.hint ? "Hint only · try pricing" : `Comment · ${verdict}`);
      if (verdict !== "started") return view;
      signal.throwIfAborted();
      if (action === "duplicate") {
        await event(comment);
        await snapshot("Duplicate · same decision");
      }
      await send(signal);
      await send(signal, action);
      signal.throwIfAborted();
      if (action !== "early" && action !== "comment") await reply(answers.email);
    }
    if (view.state === "link") await send(signal);
    return view;
  }
  async function close() {
    try {
      await fake.close();
    } finally {
      await db.close();
    }
  }
  return { play, close, view };
}

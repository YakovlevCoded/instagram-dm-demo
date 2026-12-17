import { fork } from "node:child_process";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { configure } from "../src/engine.ts";
import { local } from "../src/local.ts";
import { sandbox } from "../src/sandbox.ts";
import { type Request, sweep } from "../src/worker.ts";
import { breakdown, drained, launches, quantile, routes, schedule, workers } from "./plan.ts";

type Fake = Awaited<ReturnType<typeof local>>;
export function probe() {
  return profile(1, true);
}
async function profile(n: number, smoke = false) {
  const db = await sandbox();
  const { pool } = db;
  const providers = new Map<string, Fake>();
  const children = Array.from({ length: n }, () =>
    fork(new URL("./load-worker.ts", import.meta.url), [], {
      env: {},
      timeout: 20000,
      killSignal: "SIGKILL",
      execArgv: [],
    }),
  );
  const exits = children.map(
    (child) =>
      new Promise<boolean>((resolve) => {
        child.on("error", () => {
          errors++;
        });
        child.once("close", (code) => resolve(code === 0));
      }),
  );
  const plan = schedule(smoke);
  const actions = smoke ? 5 : 100;
  const latencies = new Map<Fake, number[]>();
  const ack: number[] = [],
    slip: number[] = [],
    cpu: number[] = [],
    rss: number[] = [];
  let errors = 0,
    peak = 0,
    oldest = 0;
  const actual: { id: string; at: number }[] = [];
  const posts: Promise<void>[] = [];
  async function post(fake: Fake, event: object) {
    const start = performance.now();
    try {
      const { status } = await fake.event(event);
      if (status !== 202) errors++;
      else {
        const latency = performance.now() - start;
        ack.push(latency);
        latencies.get(fake)?.push(latency);
      }
    } catch {
      errors++;
    }
  }
  try {
    for (const account of ["hot", "quiet"]) {
      const scope = { tenant: "fixture", account };
      await configure(
        pool,
        scope,
        0,
        {
          keyword: "pricing",
          publicText: "Check your inbox",
          prompt: "Reply with an email",
          link: "https://shop.example/pricing",
          waitSeconds: 1,
        },
        { ...scope, privateReply: true, inboundDM: true },
      );
      const fake = await local(pool, scope, true);
      providers.set(account, fake);
      latencies.set(fake, []);
    }
    await Promise.all(
      children.map(async (child, i) => {
        const ready = once(child, "message");
        child.send({ phase: "init", settings: db.settings });
        const [signal] = await Promise.race([ready, exits[i].then(() => [])]);
        if (signal?.phase !== "ready") throw Error("Startup");
        let reported = false;
        child.on(
          "message",
          (
            msg:
              | { phase: "usage"; usage: NodeJS.ResourceUsage }
              | { phase: "authorized"; action: Request },
          ) => {
            if (msg.phase === "usage" && !reported) {
              reported = true;
              rss.push(msg.usage.maxRSS);
              cpu.push(msg.usage.userCPUTime + msg.usage.systemCPUTime);
            } else if (msg.phase === "authorized" && !reported) {
              posts.push(
                relay(msg.action).catch(() => {
                  errors++;
                }),
              );
            } else errors++;
          },
        );
        async function relay(action: Request) {
          const fake = providers.get(action.account);
          if (!fake) throw Error("Scope");
          const result = await fake.send(action);
          if (!child.connected) throw Error("Disconnected");
          child.send({ phase: "result", attemptId: action.attemptId, result });
          if (
            result.kind === "accepted" &&
            action.step === "prompt" &&
            plan.some((p) => p.person === action.person && p.answer)
          ) {
            await delay(100);
            await post(fake, {
              kind: "dm",
              id: `answer${action.person}`,
              person: action.person,
              replyTo: result.message,
              at: Date.now(),
              text: "buyer@example.org",
            });
          }
        }
      }),
    );
    const walStart = (await pool.query("select pg_current_wal_insert_lsn() as lsn")).rows[0].lsn;
    const start = performance.now();
    for (const child of children) child.send({ phase: "start" });
    const generation = Promise.all(
      plan.map(async (item) => {
        await delay(Math.max(0, start + item.at - performance.now()));
        const launched = performance.now() - start;
        actual.push({ id: item.id, at: launched });
        slip.push(launched - item.at);
        const fake = providers.get(item.account);
        if (!fake) throw Error("Profile");
        const event = {
          kind: "comment",
          person: item.person,
          id: item.id,
          at: Date.now(),
          text: "pricing",
        };
        posts.push(post(fake, event));
        if (item.duplicate) posts.push(post(fake, event));
      }),
    );
    let observed = false,
      remaining = 1,
      sampled = start,
      maxSampleGapMs = 0;
    while (performance.now() - start < 12000) {
      await sweep(pool);
      const r = (
        await pool.query(`select count(*)::int as pending,
    (select count(*)::int from runs where state='expired') as expired,
    (select count(*)::int from runs where state='complete') as complete,
    count(*) filter(where state='ready')::int as ready,
    coalesce(max(extract(epoch from clock_timestamp())*1000-due) filter(where state='ready'),0)::float8 as age
    from effects where state<>'accepted'`)
      ).rows[0];
      const sample = performance.now();
      maxSampleGapMs = Math.max(maxSampleGapMs, sample - sampled);
      sampled = sample;
      peak = Math.max(peak, r.ready);
      oldest = Math.max(oldest, r.age);
      remaining = r.pending;
      if (
        drained(
          { acks: ack.length, pending: remaining, complete: r.complete, expired: r.expired },
          smoke,
        )
      ) {
        observed = sample - start <= 12000;
        break;
      }
      await delay(25);
    }
    await generation;
    const elapsed = performance.now() - start;
    for (const child of children) if (child.connected) child.send({ phase: "stop" });
    const clean = (await Promise.all(exits)).every(Boolean);
    await Promise.all(posts);
    const runs = (
      await pool.query(
        `select r.account,r.state,r.closed::float8-i.admitted::float8 as ms from runs r join inbox i on i.account=r.account and i.kind='comment' and i.source=r.origin`,
      )
    ).rows;
    const times = runs.filter((r) => r.state === "complete").map((r) => r.ms);
    const waiting = runs.filter((r) => r.state === "waiting").length;
    const expired = runs.filter((r) => r.state === "expired").length;
    const calls = [...providers.values()].reduce((sum, f) => sum + f.calls.length, 0);
    const accepted = [...providers.values()].reduce((sum, f) => sum + f.accepted.size, 0);
    const { effects, attempts, bytes } = (
      await pool.query(
        "select (select count(*)::int from effects) effects,(select count(*)::int from attempts) attempts,pg_database_size(current_database()) bytes",
      )
    ).rows[0];
    const generator = launches(actual, smoke);
    const routed = routes(
      [...providers].flatMap(([account, fake]) =>
        fake.calls.map((call) => {
          const person = fake.accepted.get(call.attemptId)?.recipient ?? "";
          const id =
            "comment_id" in call.target
              ? call.target.comment_id
              : (plan.find((p) => p.person === person)?.id ?? "");
          return { id, person, account, step: call.step };
        }),
      ),
      smoke,
    );
    const correct =
      clean &&
      observed &&
      routed &&
      generator.valid &&
      errors === 0 &&
      calls === actions &&
      accepted === actions &&
      effects === actions &&
      attempts === actions &&
      waiting === 0 &&
      drained({ acks: ack.length, pending: remaining, complete: times.length, expired }, smoke) &&
      cpu.length === n;
    const walBytes = (
      await pool.query("select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1)::float8 as bytes", [
        walStart,
      ])
    ).rows[0].bytes;
    const accounts = [...providers].map(([account, fake]) =>
      breakdown(account, fake.accepted.size, latencies.get(fake) ?? [], runs),
    );
    const summary = {
      walBytes,
      accounts,
      duplicates: plan.filter((item) => item.duplicate).length,
      ackP50: quantile(ack, 0.5),
      runP50: quantile(times, 0.5),
      workers: n,
      generator,
      routed,
      elapsedMs: elapsed,
      drainFromBurstMs: smoke ? null : elapsed - 2000,
      commentsScheduled: plan.length,
      started: slip.length,
      slipP99: quantile(slip, 0.99),
      successfulACKs: ack.length,
      errors,
      ackP95: quantile(ack, 0.95),
      ackP99: quantile(ack, 0.99),
      runP95: quantile(times, 0.95),
      runP99: quantile(times, 0.99),
      ackPerSec: (ack.length * 1000) / elapsed,
      completedPerSec: (times.length * 1000) / elapsed,
      acceptedPerSec: (accepted * 1000) / elapsed,
      peakReady: peak,
      maxSampleGapMs,
      oldestReadyMs: oldest,
      remaining,
      waiting,
      expired,
      complete: times.length,
      calls,
      accepted,
      effects,
      attempts,
      workerCpuMs: cpu.reduce((a, b) => a + b, 0) / 1000,
      workerPeakRSSKiB: rss,
      databaseBytes: bytes,
      correct,
    };
    if (!smoke) console.log(JSON.stringify(summary));
    if (!correct) throw Error("Profile failed");
    return summary;
  } finally {
    for (const child of children)
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await Promise.all(exits);
    await Promise.all(posts);
    for (const fake of providers.values()) await fake.close();
    await db.close();
  }
}
if (import.meta.main) for (const n of workers(process.argv.slice(2))) await profile(n);

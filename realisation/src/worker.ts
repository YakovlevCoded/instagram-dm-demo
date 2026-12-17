import { randomBytes } from "node:crypto";
import type { Pool } from "pg";
import { z } from "zod";
import { closeRun, enqueue, lock, now, type Scope, tx } from "./db.ts";
import { fingerprint } from "./dispatch.ts";
import { type Step, transition } from "./domain.ts";
import { consume } from "./engine.ts";
import { identifier } from "./policy.ts";

type Claim = Scope & { id: string; fence: number };
export type Request = Scope & {
  person: string;
  comment: string;
  step: Step;
  text: string;
  attemptId: string;
  permit: string;
};
export const resultSchema = z.discriminatedUnion("kind", [
  z.strictObject({
    kind: z.literal("accepted"),
    message: identifier,
    recipient: identifier,
    at: z.int().positive(),
  }),
  z.strictObject({ kind: z.literal("retry"), retryMs: z.int().nonnegative().max(8e15) }),
  z.strictObject({ kind: z.literal("permanent") }),
  z.strictObject({ kind: z.literal("unknown") }),
]);
export type Result = z.infer<typeof resultSchema>;

export async function claim(pool: Pool): Promise<Claim | undefined> {
  return tx(pool, async (c) => {
    const ms = await now(c);
    const pick = (
      await c.query(
        `
   select a.tenant,a.account,e.id from connections a
   join lateral (
     select id,due from effects where account=a.account
     and ((state='ready' and due<=$1) or (state='claimed' and lease<=$1))
     order by due,id limit 1
   ) e on true where a.enabled and a.confirmed and a.next_ms<=$1
   order by a.last_claim,e.due,e.id limit 1 for update of a skip locked`,
        [ms],
      )
    ).rows[0];
    if (!pick) return;
    const row = (
      await c.query(
        `update effects set state='claimed',fence=fence+1,lease=$2::bigint+5000
   where id=$1 and ((state='ready' and due<=$2) or (state='claimed' and lease<=$2)) returning fence`,
        [pick.id, ms],
      )
    ).rows[0];
    if (!row) return;
    await c.query("update connections set last_claim=nextval('claim_order') where account=$1", [
      pick.account,
    ]);
    return { ...pick, fence: row.fence };
  });
}

export async function authorize(pool: Pool, job: Claim): Promise<Request | undefined> {
  const claim = { ...job };
  return tx(pool, async (c) => {
    const owner = await lock(c, claim);
    const ms = await now(c);
    const e = (
      await c.query(
        `select e.step,e.run,r.person,r.origin,r.deadline,v.config
   from effects e join runs r on r.id=e.run join recipes v on v.account=r.account and v.version=r.version
   where e.id=$1 and e.account=$2 and e.state='claimed' and e.fence=$3 and e.lease>$4
   and r.closed is null and r.state=e.step
   and not exists(select 1 from suppressed s where s.account=e.account and s.person=r.person)`,
        [claim.id, claim.account, claim.fence, ms],
      )
    ).rows[0];
    if (!e || !owner.enabled || !owner.confirmed) return;
    if (ms >= Number(e.deadline)) return closeRun(c, e.run, "expired", ms).then(() => undefined);
    if (ms < Number(owner.next_ms)) {
      await c.query("update effects set state='ready',due=$2 where id=$1", [
        claim.id,
        owner.next_ms,
      ]);
      return;
    }
    const { tenant, account } = claim;
    await c.query("update connections set next_ms=$2 where account=$1", [account, ms + 50]);
    await c.query("update effects set state='sending',tries=tries+1,lease=$2 where id=$1", [
      claim.id,
      ms + 10000,
    ]);
    const permit = randomBytes(32).toString("hex");
    const attempt = (
      await c.query(
        "insert into attempts(effect,fence,started,permit_hash) values($1,$2,$3,$4) returning id",
        [claim.id, claim.fence, ms, fingerprint(permit)],
      )
    ).rows[0];
    return {
      tenant,
      account,
      comment: e.origin,
      person: e.person,
      step: e.step,
      attemptId: attempt.id,
      permit,
      text:
        e.step === "public"
          ? e.config.publicText
          : e.step === "prompt"
            ? e.config.prompt
            : e.config.link,
    };
  });
}

export type Authority = Pick<Request, "tenant" | "account" | "attemptId" | "permit">;
export async function settle(pool: Pool, authority: Authority, result: Result) {
  if (typeof authority?.permit !== "string") return;
  const { tenant, account, attemptId, permit } = authority;
  await tx(pool, async (c) => {
    const owner = (
      await c.query(
        `select a.* from connections a join effects e using(account)
   join attempts t on t.effect=e.id where t.id=$1 and t.permit_hash=$2 and a.account=$3 and a.tenant=$4 for update of a`,
        [attemptId, fingerprint(permit), account, tenant],
      )
    ).rows[0];
    if (!owner?.confirmed) return;
    const ms = await now(c);
    const e = (
      await c.query(
        `select e.*,r.person,r.closed,r.deadline,r.evidence_until,r.state as phase,t.started,t.handed_at,v.config
   from attempts t join effects e on e.id=t.effect join runs r on r.id=e.run
   join recipes v on v.account=r.account and v.version=r.version
   where t.id=$1 and t.fence=e.fence and t.outcome in ('sending','unknown')
   and e.state in ('sending','unknown')`,
        [attemptId],
      )
    ).rows[0];
    if (!e) return;
    const parsed = resultSchema.safeParse(result);
    let proof: Result = parsed.success ? parsed.data : { kind: "unknown" };
    if ((proof.kind === "accepted" || proof.kind === "retry") && e.handed_at === null) return;
    if (
      proof.kind === "accepted" &&
      (proof.recipient !== e.person || proof.at < Number(e.handed_at) || proof.at > ms)
    )
      proof = { kind: "unknown" };
    if (proof.kind === "unknown" && e.handed_at === null) proof = { kind: "permanent" };
    const active =
      owner.enabled &&
      e.closed === null &&
      e.phase === e.step &&
      (Number(e.deadline) > ms ||
        (Number(e.evidence_until) > ms &&
          (proof.kind === "unknown" ||
            (proof.kind === "accepted" && proof.at < Number(e.deadline)))));
    await c.query("update attempts set outcome=$2,evidence=$3 where id=$1", [
      attemptId,
      proof.kind,
      proof,
    ]);
    const update = (state: string, due = ms) =>
      c.query("update effects set state=$2,due=$3 where id=$1", [e.id, state, due]);
    if (!active && e.closed === null) await closeRun(c, e.run, "expired", ms);
    if (proof.kind === "unknown") {
      await update("unknown");
      return;
    }
    if (proof.kind === "retry") {
      const delay =
        Math.max(proof.retryMs, 250 * 2 ** (e.tries - 1)) + Math.floor(Math.random() * 100);
      await c.query("update connections set next_ms=greatest(next_ms,$2) where account=$1", [
        e.account,
        ms + delay,
      ]);
      if (active && e.tries < 3 && ms + delay < Number(e.deadline)) {
        await c.query("update runs set evidence_until=null where id=$1", [e.run]);
        await update("ready", ms + delay);
        return;
      }
    }
    if (proof.kind !== "accepted") {
      await update("failed");
      if (active) await closeRun(c, e.run, "failed", ms);
      return;
    }
    await update("accepted");
    if (!active) return;
    const next = transition(e.phase, { type: "accepted", step: e.step });
    if (next === "prompt") {
      await c.query("update runs set state='prompt' where id=$1", [e.run]);
      await enqueue(c, e.account, e.run, next, ms);
    } else if (next === "waiting") {
      const deadline = proof.at + e.config.waitSeconds * 1000;
      await c.query(
        `update runs set state='waiting',evidence_until=null,deadline=$2,recipient=$3,message=$4,prompt_at=$5 where id=$1`,
        [e.run, deadline, proof.recipient, proof.message, proof.at],
      );
      await consume(c, e.run, attemptId, ms);
      if (ms >= deadline)
        await c.query("update runs set state='expired',closed=$2 where id=$1 and state='waiting'", [
          e.run,
          ms,
        ]);
    } else if (next === "complete") await closeRun(c, e.run, next, ms);
    else throw Error("Invalid acceptance");
  });
}

export type Sender = (request: Request) => Promise<Result>;
export async function tick(pool: Pool, send: Sender) {
  const job = await claim(pool);
  if (!job) return;
  const action = await authorize(pool, job);
  if (!action) return;
  let result: Result;
  try {
    result = await send(action);
  } catch {
    result = { kind: "unknown" };
  }
  await settle(pool, action, result);
}

export async function sweep(pool: Pool, batch = 100) {
  if (!Number.isInteger(batch) || batch < 1 || batch > 100) throw Error("Invalid sweep batch");
  const accounts = await pool.query(
    `select a.account,a.tenant from connections a join (
    select account,coalesce(evidence_until,deadline) as due from runs where closed is null
    union all select account,lease as due from effects where state='sending'
 ) q using(account)
 where due<=floor(extract(epoch from statement_timestamp())*1000)::bigint
 group by a.account,a.tenant order by min(due),a.account limit $1`,
    [batch],
  );
  for (const scope of accounts.rows)
    await tx(pool, async (c) => {
      await lock(c, scope);
      const ms = await now(c);
      const lost = await c.query(
        `with due as (
        select e.id,t.handed_at from effects e join attempts t on t.effect=e.id and t.fence=e.fence
        where e.account=$1 and e.state='sending' and e.lease<=$2 order by e.lease,e.id limit 100
        ), retired as (
        update effects e set state=case when d.handed_at is null then 'failed' else 'unknown' end
        from due d where e.id=d.id returning e.id,e.fence,e.run,e.state)
        update attempts t set outcome=case when r.state='failed' then 'permanent' else 'unknown' end
        from retired r where t.effect=r.id and t.fence=r.fence returning r.run,r.state`,
        [scope.account, ms],
      );
      for (const r of lost.rows) if (r.state === "failed") await closeRun(c, r.run, "failed", ms);
      const expired = await c.query(
        "select id from runs where account=$1 and closed is null and coalesce(evidence_until,deadline)<=$2 order by coalesce(evidence_until,deadline),id limit 100",
        [scope.account, ms],
      );
      for (const r of expired.rows) await closeRun(c, r.id, "expired", ms);
    });
}

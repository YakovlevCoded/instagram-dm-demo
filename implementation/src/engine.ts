import type { Pool, PoolClient } from "pg";
import { z } from "zod";
import { closeRun, enqueue, lock, now, type Scope, tx } from "./db.ts";
import { linkDeadline, matchKeyword, qualifies, transition } from "./domain.ts";
import { identifier, isEmail, recipe } from "./policy.ts";
import { fresh } from "./retention.ts";

const identity = z.strictObject({ account: identifier, tenant: identifier });
export const inbound = z.strictObject({
  version: z.literal(1).default(1),
  kind: z.enum(["comment", "dm"]),
  id: identifier,
  person: identifier,
  text: z.string().max(2048),
  at: z.int().positive(),
  replyTo: identifier.optional(),
  echo: z.boolean().optional(),
});
export async function configure(
  pool: Pool,
  scope: Scope,
  expected: number,
  input: z.input<typeof recipe>,
  access: Scope & { privateReply: boolean; inboundDM: boolean },
) {
  const { account, tenant } = identity.parse(scope);
  if (
    access?.account !== account ||
    access.tenant !== tenant ||
    access.privateReply !== true ||
    access.inboundDM !== true
  ) {
    throw Error("Missing account capability");
  }
  const config = recipe.parse(input);
  return tx(pool, async (c) => {
    await c.query("insert into connections(account,tenant) values($1,$2) on conflict do nothing", [
      account,
      tenant,
    ]);
    const owner = await lock(c, { account, tenant });
    if (!owner.enabled || owner.version !== expected) throw Error("Version conflict or disabled");
    await c.query("insert into recipes(account,version,config) values($1,$2,$3)", [
      account,
      expected + 1,
      config,
    ]);
    await c.query("update connections set version=version+1 where account=$1", [account]);
    return expected + 1;
  });
}
export async function kill(pool: Pool, scope: Scope) {
  const owner = identity.parse(scope);
  await tx(pool, async (c) => {
    await lock(c, owner);
    const ms = await now(c);
    await c.query("update connections set enabled=false where account=$1", [owner.account]);
    const runs = await c.query("select id from runs where account=$1 and closed is null", [
      owner.account,
    ]);
    for (const r of runs.rows) await closeRun(c, r.id, "killed", ms);
  });
}
export async function admit(pool: Pool, scope: Scope, input: z.input<typeof inbound>) {
  const result = await admission(pool, scope, input);
  return result.replayed ? "duplicate" : result.decision;
}
export const classified = z.discriminatedUnion("kind", [
  inbound.extend({ version: z.literal(1), kind: z.literal("comment") }),
  inbound.omit({ text: true }).extend({
    version: z.literal(1),
    kind: z.literal("dm"),
    answer: z.enum(["stop", "email", "other"]),
  }),
]);

export function classify(input: z.input<typeof inbound>): z.infer<typeof classified> {
  const { text, ...event } = inbound.parse(input);
  if (event.kind === "comment") return { ...event, kind: "comment", text };
  const answer = text.trim().toUpperCase() === "STOP" ? "stop" : isEmail(text) ? "email" : "other";
  return { ...event, kind: "dm", answer };
}

export async function admission(pool: Pool, scope: Scope, input: z.input<typeof inbound>) {
  return admitClassified(pool, scope, classify(input));
}

export async function admitClassified(pool: Pool, scope: Scope, input: z.infer<typeof classified>) {
  const event = classified.parse(input);
  const { account, tenant } = identity.parse(scope);
  const { kind, id, person, at, replyTo } = event;
  return tx(pool, async (c) => {
    const owner = await lock(c, { account, tenant });
    const ms = await now(c);
    const classification = event.echo
      ? "echo"
      : event.kind === "comment"
        ? "comment"
        : event.answer;
    const stop = classification === "stop";
    if (!owner.confirmed && !stop) throw Error("Unconfirmed replay contract");
    const params = [account, kind, id, person, at, classification, replyTo];
    const prior = (
      await c.query(
        `select person=$4 as matches,digest=replay_digest($4,$5,$6,$7) as same,decision
       from replay_keys where account=$1 and kind=$2 and source=$3`,
        params,
      )
    ).rows[0];
    if (prior) {
      if (prior.same) return { decision: prior.decision as string, replayed: true };
      if (!prior.matches) return { decision: "conflict", replayed: false };
      if (!stop) return { decision: "conflict", replayed: false };
    } else {
      if (!stop && !fresh(at, ms, Number(owner.retired_before)))
        return { decision: "stale", replayed: false };
      await c.query(
        `insert into inbox(account,kind,source,person,occurred,classification,reply_to,admitted,decision)
        values($1,$2,$3,$4,$5,$6,$7,$8,'ignored')`,
        [...params, ms],
      );
    }
    const decision = await apply();
    if (!prior)
      await c.query(
        `insert into replay_keys(account,kind,source,person,digest,decision,retain_until,check_at)
       values($1,$2,$3,case when $2='dm' then $4 end,replay_digest($4,$5,$6,$7),$8,$9,$10)`,
        [...params, decision, Math.max(ms, at) + 604800000, ms + 21600000],
      );
    return { decision, replayed: false };
    async function apply(): Promise<string> {
      if ((!owner.enabled && !stop) || event.echo) return "ignored";
      const decide = async (decision: string, attempt?: string) => {
        await c.query(
          "update inbox set decision=$4,attempt=$5 where account=$1 and kind=$2 and source=$3",
          [account, kind, id, decision, attempt],
        );
        return decision;
      };
      let current = (
        await c.query("select * from runs where account=$1 and person=$2 and closed is null", [
          account,
          person,
        ])
      ).rows[0];
      if (classification === "stop") {
        await c.query("insert into suppressed values($1,$2) on conflict do nothing", [
          account,
          person,
        ]);
        if (current) await closeRun(c, current.id, "stopped", ms);
        return prior ? "conflict" : decide("stopped");
      }

      if (current && ms >= Number(current.evidence_until ?? current.deadline)) {
        await closeRun(c, current.id, "expired", ms);
        if (kind !== "comment") return decide("expired");
        current = undefined;
      }
      if (event.kind === "comment") {
        if (current || ms >= at + 900000) return "ignored";
        const overlap = await c.query(
          `select 1 from runs where account=$1 and person=$2 and closed >= $3
           and (state<>'expired' or coalesce(evidence_until,deadline)>=$3) limit 1`,
          [account, person, at],
        );
        if (overlap.rowCount) return decide("overlap");
        if (
          (
            await c.query("select 1 from suppressed where account=$1 and person=$2", [
              account,
              person,
            ])
          ).rowCount
        )
          return "ignored";
        const { config } = (
          await c.query("select config from recipes where account=$1 and version=$2", [
            account,
            owner.version,
          ])
        ).rows[0];
        const match = matchKeyword(event.text, config.keyword, config.variants);
        if (match !== "match") return decide(match);
        const first = transition("idle", { type: "matched" });
        if (first !== "public") throw Error("Invalid opening");
        const run = (
          await c.query(
            `insert into runs(account,person,origin,version,state,deadline)
   values($1,$2,$3,$4,$6,$5) returning id`,
            [account, person, id, owner.version, at + 900000, first],
          )
        ).rows[0];
        await enqueue(c, account, run.id, first, ms);
        return decide("started");
      }
      if (!current || !["prompt", "waiting"].includes(current.state) || classification !== "email")
        return "ignored";
      const attempt = (
        await c.query(
          `select t.id from effects e join attempts t on t.effect=e.id and t.fence=e.fence
  where e.run=$1 and e.step='prompt' and e.state in ('sending','unknown','accepted') and t.started<=$2`,
          [current.id, at],
        )
      ).rows[0];
      if (!attempt) return "ignored";
      await decide("parked", attempt.id);
      if (current.state === "waiting" && (await consume(c, current.id, attempt.id, ms)))
        return "consumed";
      return "parked";
    }
  });
}
export async function consume(c: PoolClient, runId: string, attemptId: string, ms: number) {
  const facts = await c.query(
    `select i.*, r.state, r.recipient, r.message, r.prompt_at,r.deadline,
 exists(select 1 from runs earlier join effects e on e.run=earlier.id
 where earlier.account=r.account and earlier.person=r.person and earlier.id<>r.id
 and earlier.closed>=i.occurred-172800000 and e.step='prompt'
 and e.state in ('sending','unknown','accepted')) as competing
 from inbox i join runs r on r.account=i.account and r.person=i.person
 where r.id=$1 and i.attempt=$2 and i.decision='parked' order by i.admitted,i.source`,
    [runId, attemptId],
  );
  const winner = facts.rows.find((f) =>
    qualifies(
      {
        recipient: f.recipient,
        message: f.message,
        promptAt: Number(f.prompt_at),
        deadline: Number(f.deadline),
      },
      {
        sender: f.person,
        replyTo: f.reply_to,
        occurred: Number(f.occurred),
        admitted: Number(f.admitted),
        competing: f.competing,
      },
      ms,
    ),
  );
  if (!winner) return false;
  const next = transition(winner.state, { type: "qualified" });
  if (next !== "link") return false;
  await c.query(
    "update inbox set decision='consumed' where account=$1 and kind='dm' and source=$2",
    [winner.account, winner.source],
  );
  await c.query("update runs set state=$3,deadline=$2 where id=$1", [
    runId,
    linkDeadline(Number(winner.occurred)),
    next,
  ]);
  await enqueue(c, winner.account, runId, next, ms);
  return true;
}

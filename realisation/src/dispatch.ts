import { createHash } from "node:crypto";
import type { Pool } from "pg";
import { lock, now, tx } from "./db.ts";
import type { Request } from "./worker.ts";

export function fingerprint(permit: string) {
  return createHash("sha256").update(permit).digest("hex");
}
export async function beginTransport(pool: Pool, request: Request) {
  const action = { ...request };
  return tx(pool, async (c) => {
    const owner = await lock(c, action);
    if (!owner.enabled || !owner.confirmed) return false;
    const ms = await now(c);
    const permit = await c.query(
      `update attempts t set handed_at=$1
   from effects e join runs r on r.id=e.run
   join recipes v on v.account=r.account and v.version=r.version
   where t.effect=e.id and t.id=$2 and t.permit_hash=$8 and t.handed_at is null
   and t.fence=e.fence and t.outcome='sending' and e.state='sending'
   and e.account=$3 and r.person=$4 and r.origin=$5 and e.step=$6
   and r.closed is null and r.state=e.step and r.deadline>$1 and e.lease>$1
   and case e.step when 'public' then v.config->>'publicText'
        when 'prompt' then v.config->>'prompt' else v.config->>'link' end=$7
   and not exists(select 1 from suppressed s where s.account=e.account and s.person=r.person) returning e.run`,
      [
        ms,
        action.attemptId,
        action.account,
        action.person,
        action.comment,
        action.step,
        action.text,
        fingerprint(action.permit),
      ],
    );
    if (permit.rowCount === 1 && action.step === "prompt")
      await c.query("update runs set evidence_until=deadline+120000 where id=$1", [
        permit.rows[0].run,
      ]);
    return permit.rowCount === 1;
  });
}

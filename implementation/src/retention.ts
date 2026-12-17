import type { Pool } from "pg";
import { lock, now, type Scope, tx } from "./db.ts";

const HOUR = 3600000;
const DAY = 86400000;

export function fresh(at: number, ms: number, retiredBefore: number): boolean {
  const age = ms - at;
  return age >= 0 && age < DAY && at > retiredBefore;
}

export async function cleanup(
  pool: Pool,
  { tenant, account }: Scope,
  batch = 100,
): Promise<{ history: number; retired: number; held: number; lagMs: number }> {
  if (!Number.isInteger(batch) || batch < 1 || batch > 100) throw new Error("batch");
  return tx(pool, async (c) => {
    const owner = await lock(c, { tenant, account });
    if (!owner.confirmed) throw Error("Unconfirmed replay contract");
    const ms = await now(c);
    const result = await c.query(
      `with due as materialized (
 select account,kind,source,retain_until from replay_keys
 where account=$1 and check_at<=$2 order by check_at limit $3
 ), candidates as materialized (
 select d.*,r.id is not null and (r.closed is null or exists(
 select 1 from effects x where x.run=r.id and x.state in ('sending','unknown','ready','claimed'))) as held
 from due d left join inbox i using(account,kind,source)
 left join runs origin on d.kind='comment' and origin.account=d.account and origin.origin=d.source
 left join attempts a on a.id=i.attempt
 left join effects e on e.id=a.effect
 left join runs r on r.id=coalesce(origin.id,e.run) and r.account=d.account
 ), history as (
 delete from inbox i using candidates d where (i.account,i.kind,i.source)=(d.account,d.kind,d.source)
 and not d.held returning 1
 ), retired as (
 delete from replay_keys k using candidates d where (k.account,k.kind,k.source)=(d.account,d.kind,d.source)
 and not d.held and d.retain_until<=$2 returning 1
 ), scheduled as (
 update replay_keys k set check_at=case when d.held then $4::bigint else d.retain_until end
 from candidates d where (k.account,k.kind,k.source)=(d.account,d.kind,d.source)
 and (d.held or d.retain_until>$2) returning d.held
 )
 select (select count(*)::int from history) history,(select count(*)::int from retired) retired,
 (select count(*)::int from scheduled where held) held`,
      [account, ms, batch, ms + HOUR],
    );
    const row = result.rows[0];
    const retired = Number(row.retired);
    if (retired > 0) {
      await c.query(
        `UPDATE connections
         SET retired_before = GREATEST(retired_before, $3::bigint)
         WHERE tenant = $1 AND account = $2`,
        [tenant, account, ms - DAY],
      );
    }
    const lag = await c.query(
      `SELECT COALESCE(GREATEST($2::bigint - MIN(check_at), 0::bigint), 0::bigint)::text AS lag
       FROM replay_keys
       WHERE account = $1`,
      [account, ms],
    );
    return {
      history: Number(row.history),
      retired,
      held: Number(row.held),
      lagMs: Number(lag.rows[0]?.lag ?? 0),
    };
  });
}

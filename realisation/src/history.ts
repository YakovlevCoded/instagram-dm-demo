import type { Pool } from "pg";
import type { Scope } from "./db.ts";

export async function history(pool: Pool, scope: Scope, id: string) {
  const { rows } = await pool.query<{
    version: number;
    state: string;
    events: { kind: string; decision: string }[];
    steps: { step: string; state: string; attempts: number }[];
  }>(
    `SELECT r.version, r.state,
      COALESCE((
        SELECT json_agg(json_build_object('kind', i.kind, 'decision', i.decision) ORDER BY i.admitted, i.kind, i.source)
        FROM inbox i
        WHERE i.account = r.account AND (
          (i.kind = 'comment' AND i.source = r.origin) OR
          (i.kind = 'dm' AND EXISTS (
            SELECT 1 FROM attempts a JOIN effects e ON e.id = a.effect
            WHERE a.id = i.attempt AND e.run = r.id
          ))
        )
      ), '[]'::json) AS events,
      COALESCE((
        SELECT json_agg(json_build_object('step', e.step, 'state', e.state, 'attempts', e.tries) ORDER BY CASE e.step WHEN 'public' THEN 1 WHEN 'prompt' THEN 2 ELSE 3 END)
        FROM effects e WHERE e.run = r.id
      ), '[]'::json) AS steps
    FROM runs r JOIN connections c ON c.account = r.account
    WHERE r.id = $1 AND c.tenant = $2 AND r.account = $3`,
    [id, scope.tenant, scope.account],
  );
  return rows.at(0);
}

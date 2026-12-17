import { readFileSync } from "node:fs";
import { cleanup } from "../src/retention.ts";
import { sandbox } from "../src/sandbox.ts";

if (process.argv.length !== 2) throw Error("No options allowed");
const db = await sandbox();
const scope = { tenant: "fixture", account: "fixture" };
try {
  const { pool } = db;
  await pool.query("insert into connections(tenant,account) values ('fixture','fixture')");
  await pool.query("drop table replay_keys cascade");
  await pool.query(`insert into inbox(account,kind,source,person,occurred,admitted,decision,classification)
select 'fixture','comment',md5(i::text),md5((i+10000)::text),ms,ms,'ignored','comment'
from generate_series(1,10000) i cross join (select floor(extract(epoch from statement_timestamp())*1000)::bigint-28800000 ms) stamp`);
  await pool.query(readFileSync("migrations/002_replay.sql", "utf8"));
  await pool.query("analyze replay_keys; analyze inbox");
  const sizes =
    await pool.query(`select relname,pg_relation_size(oid)::int heap,pg_indexes_size(oid)::int indexes,pg_total_relation_size(oid)::int total
from pg_class where oid in ('inbox'::regclass,'replay_keys'::regclass)`);
  const result = Object.fromEntries(sizes.rows.map(({ relname, ...sizes }) => [relname, sizes]));
  const plan = await pool.query(
    "explain (format json) select * from replay_keys where account=$1 and check_at<=$2 order by check_at limit 100",
    [scope.account, Date.now()],
  );
  const index = JSON.stringify(plan.rows).includes("replay_due") ? "replay_due" : null;
  const rows = (await pool.query("select count(*)::int n from replay_keys")).rows[0].n;
  const report = await cleanup(pool, scope);
  const remaining = (await pool.query("select count(*)::int n from inbox")).rows[0].n;
  console.log(JSON.stringify({ rows, ...result, index, ...report, remaining }));
} finally {
  await db.close();
}

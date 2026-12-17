import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { test } from "node:test";

test("bounded storage fixture reports both heaps indexes and the overdue queue", () => {
  const measurement = JSON.parse(
    execFileSync(process.execPath, ["scripts/storage.ts"], { encoding: "utf8", timeout: 20000 }),
  );
  assert.equal(measurement.rows, 10000);
  assert.equal(measurement.history, 100);
  assert.equal(measurement.remaining, 9900);
  assert.ok(measurement.lagMs > 0);
  assert.equal(measurement.retired, 0);
  assert.equal(measurement.index, "replay_due");
  assert.ok(measurement.replay_keys.indexes < measurement.inbox.indexes * 1.25);
  for (const table of ["inbox", "replay_keys"]) {
    const stats = measurement[table];
    assert.ok(stats.heap > 0);
    assert.ok(stats.indexes > 0);
    assert.ok(stats.total >= stats.heap + stats.indexes);
  }
});

test("temporary clusters bound PostgreSQL memory and connection slots", async () => {
  const { sandbox } = await import("../src/sandbox.ts");
  const db = await sandbox();
  try {
    const { rows } = await db.pool.query(
      "select pg_size_bytes(current_setting('shared_buffers'))::int as bytes,current_setting('max_connections')::int as slots",
    );
    assert.ok(rows[0].bytes <= 16777216);
    assert.equal(rows[0].slots, 24);
  } finally {
    await db.close();
  }
});

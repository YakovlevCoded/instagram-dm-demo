# Capacity planning and scaling

[Architecture](../README.md#architecture) · [Account limits and retention](decisions.md#load-and-operations) · [Local measurements](#local-workload-evidence)

## Workload hypothesis

Assume steady traffic of 100 unique comments/s across many accounts. Ten percent qualify. One in four participants answers after five minutes. The rest wait 48 hours. Assume no failures, overlapping runs or delays due to pacing.

| Quantity | Calculation | Demand |
|---|---|---|
| New runs | 100 × 0.10 | 10/s |
| Successful actions | 10 public + 10 private + 2.5 links | 22.5/s |
| Open waits by Little's law | 2.5 × 300 + 7.5 × 172,800 | 1,296,750 rows |
| Logical inputs | 100 comments + 2.5 DMs + 22.5 results + 7.5 expirations | 132.5/s |
| Inbox retention | 102.5 external events × 86,400 | 8,856,000 keys/day |
| Successful effect and attempt growth | 22.5 × 86,400 | 1,944,000 rows/day in each ledger |

Each send normally needs four transactions for the claim, authorization, handoff and settlement. That adds about 90 write transactions/s to 102.5 admissions/s before timers, empty polls and retries. Ten percent redelivery adds about 10.25 admission attempts/s without new effects. At 22.5 acceptances/s, budget for 22.5 fact inserts, publications and publication marks per second, plus reader writes.

Open waits use storage and index space but occupy no worker slots. With 50 ms between authorizations, one account can sustain at most 20 authorizations/s. More workers cannot raise that limit.

## Storage envelope

At 1 KiB per indexed event, storage would grow by 8.45 GiB/day. A [disposable fixture](../implementation/scripts/storage.ts) backfilled 10,000 eight-hour-old ignored comments on one connection with 32-character source and participant IDs. PostgreSQL 16.14 reported the following bytes before pruning. Totals include additional relation overhead.

| Relation | Heap | Indexes | Total | Total per row |
|---|---:|---:|---:|---:|
| inbox | 1,581,056 | 1,048,576 | 2,662,400 | 266.24 B |
| replay_keys | 1,417,216 | 1,122,304 | 2,572,288 | 257.23 B |

PostgreSQL used the replay_due index. One pass removed 100 history rows, left 9,900 and retired zero keys. The oldest pending check was about two hours late. Vacuum makes space available for reuse without necessarily shrinking files.

At the assumed 102.5 inputs/s, seven days give 61,992,000 keys (roughly 14.85 GiB at this fixture density). Six hours give 2,214,000 history rows (0.55 GiB) **before holds**. Another 7.5 nonresponders/s held from hour six through hour 48 add about 1,134,000 histories plus sweep lag. Two passes per input and hourly checks on those holds require about 205 + 315 candidate visits/s. Allow at least six full 100-row batches/s across accounts. Small accounts, delayed actions and UNKNOWN increase cost. Unresolved holds have no fixed upper bound.

Uniform timestamps improve index compression. DMs, scattered times, page splits and dead tuples change the estimates. The sample never purges runs, effects, attempts or suppressions automatically.

Before choosing retention periods, measure table and index growth per row, write-ahead log (WAL) bytes/s and dead tuples. Check vacuum pressure, checkpoint frequency and backup capacity. If you partition history by time, keep replay keys in one table. [PostgreSQL partitioned unique constraints](https://www.postgresql.org/docs/16/ddl-partitioning.html#DDL-PARTITIONING-DECLARATIVE-LIMITATIONS) must include the partition key. Adding a date to the replay key would admit cross-day duplicates.

## Scaling signals

For each stage estimate **replicas = ceil((arrival rate + ready backlog / drain target seconds) / (measured sustainable rate per worker × target utilization))**.

Assume 22.5 new actions/s and 300 queued actions to drain in 60 s. At a hypothetical 15 actions/s per worker and 65% utilization, you need three workers.

Compare 1, 2 and 4 workers on the same input. Measure again after each change. Account locks, provider quotas, WAL and pool waits can limit gains. Reserve connections for recovery and administration. Keep process count × pool cap plus maintenance connections below the primary's tested limit.

Track Kafka lag, the oldest unpublished fact and the oldest eligible command separately. A provider quota can delay sends even when the consumer keeps up.

If the team has no shared bus, reconsider Kafka when two consumers need independent replay. For a performance trial, check that the oldest ready work exceeds 30 seconds for five minutes despite spare provider quota. Confirm that reporting or polling still delays admission after tuning. Compare queue age and admission latency under the same load.

These thresholds are proposals for a pilot. The [incident playbook](../ARCHITECTURE.md#short-incident-playbook) covers service interruptions.

| Observe | Next action | When to stop |
|---|---|---|
| p95 admission exceeds 250 ms for five minutes | Inspect account lock and pool waits. Fix plans and indexes, then increase primary CPU or IOPS if saturated. | A single contended key needs shorter critical sections or conversation locking. Keep quota reservations atomic. |
| Quota locks dominate the same admission delay | Shorten transactions and batch reservations. | If several services share a quota, consider a Redis limiter. Plan for failover and block sends when the quota is uncertain. Keep attempts in PostgreSQL. |
| Oldest eligible work or timer lag exceeds 30 s for five minutes | Check locks, plans and quotas. Add one worker if primary utilization is below 65% and provider capacity remains. Batch bounded claims and timer updates if round trips dominate. | Stop if throughput gain is under 10%, error rate rises or a quota binds. If one account dominates lock waits, split locks by conversation. Remove one worker after 20 minutes below 35% utilization and 5 s lag. |
| History queries or reports consume over 20% of primary DB time for 15 minutes | Index by connection and time, use keyset pagination, then consider a [read replica](https://supabase.com/docs/guides/platform/read-replicas) with a 30 s freshness budget for history and 2 s for frequent reports. | Route decisions, deduplication and read-after-write to the primary. Mark stale reports or defer them when lag exceeds budget. HA and promotion drills are separate requirements. |
| Repeated reports exceed a two-second p95 for 15 minutes | Try a [materialized view](https://www.postgresql.org/docs/current/sql-refreshmaterializedview.html) if full refresh cost and lag fit. Otherwise project idempotently by tenant and time bucket with checkpoints, catch-up and backfill. | Do not precompute cold reports. Keep projections out of the decision path. |
| Oldest input exceeds 30 s for five minutes | Check partition skew, rebalances and database waits. If capacity permits, add consumers up to the partition count. | For a hot partition, drain the old topic before switching topics. Preserve conversation order. More readers cannot raise the send quota. |
| Oldest unpublished fact exceeds 30 s for five minutes | Check relay health and broker acknowledgments. Resume with the same event IDs. | Measure before batching by run. Keep one publisher per run. |
| Primary exceeds 75% of verified write capacity for 30 minutes after tuning and vertical growth | Partition cold history first. If sustained writes remain the bottleneck, shard by immutable connection and co-locate quota, dedup and conversation state. | Avoid sharding if one hot connection dominates. Require routing, migration and recovery drills first. |

## Local workload evidence

In [local HTTP runs](../implementation/BENCHMARK.md#execution-record), 1, 2 and 4 workers recorded 21.11, 21.72 and 20.64 simulated acceptances/s. Four workers used more CPU without improving throughput. These short runs exclude Kafka.

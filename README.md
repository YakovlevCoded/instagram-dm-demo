# Instagram DM Demo

A visitor comments `pricing` on an Instagram post. The shop replies in public, then asks for an email address by direct message (DM). Only a valid address from that visitor unlocks the private pricing link.

This design assumes the team already runs a shared, managed Kafka service. The actual stack is unknown. [ADR 1](docs/decisions.md#adr-1-kafka-and-postgresql) explains the tradeoff. Kafka carries events. PostgreSQL owns each conversation and decides what the worker may send.

**[Try the interactive demo](https://blotato-leo-demo.netlify.app/)** · Select **Play walkthrough**. The browser illustrates Kafka without a live broker. [Run Apache Kafka locally](realisation/README.md#run-the-kafka-profile) with PostgreSQL and the HTTP simulator.

The demo never contacts Instagram. A [separate API check](docs/evidence.md#instagram-api-check) confirmed one public reply. Instagram rejected the private reply (HTTP 403). No DM went out.

## Review guide

- Compare the [assignment](docs/specification.md) with the [evidence for each requirement](docs/evidence.md).
- See the [design decisions](docs/decisions.md) and [how I used AI](AI-USAGE.md).
- Check the [corner cases](CORNER-CASES.md), the [early reply race](REVIEW.md#early-reply-race) or the [full failure matrix](REVIEW.md#invariants-and-evidence).
- To run the example, see [setup and recovery](realisation/README.md), the [benchmark protocol](realisation/BENCHMARK.md) and [contributor rules](AGENTS.md).

## Architecture

The integration must verify the signature, account, sender and time. The [workflow consumer](realisation/src/kafka.ts) reads comments and classified DMs. Only the worker can call the sender.

![Kafka input goes through the consumer to PostgreSQL. The worker sends over HTTP. The relay publishes accepted steps to separate Kafka readers.](docs/architecture.png)

[Mermaid source](docs/architecture.mmd) · [Topics, replay and privacy](docs/decisions.md#event-contract) · [KRaft results](docs/evidence.md#local-kafka-check)

### Recognition comes first

Select **Customer typo**. The [matcher](realisation/src/domain.ts) flags `Pricng` and sends nothing. Select **Allow variants** and submit `Pricng` again. Only the new comment starts a run.

The matcher ignores case and surrounding spaces. Neither “not pricing” nor “overpricing” qualifies. A private STOP blocks future sends to that visitor on the account.

### What a commit guarantees

1. **Admit the event.** PostgreSQL commits the inbox, replay key, decision and any new command together. Only then does the consumer commit the next offset. A replay finds the original decision.
2. **Authorize one attempt.** The worker claims an action and checks the lease generation, account, recipient, permissions, deadline and quota. The sender records a single handoff before the HTTP call.
3. **Apply the receipt.** Once the provider accepts the [public reply](docs/specification.md#why-the-demo-uses-different-wording), the worker queues a private prompt against the original comment ID. The prompt receipt identifies the recipient and starts the wait. If a reply arrived first, the worker checks it against that receipt.
4. **Handle uncertainty.** If authorization expires before handoff, the worker knows the sender made no call. After handoff, a missing receipt leaves the attempt in `UNKNOWN`. The worker needs evidence for that attempt to continue.
5. **Publish the fact.** PostgreSQL saves each acceptance and an [outbox record](realisation/migrations/003_facts.sql) together. The relay publishes it to Kafka. Analytics and audit can replay facts without sending a DM.

Acceptance does not prove delivery. If the worker loses the HTTP acknowledgment, it stops to avoid a duplicate. The visitor may miss the link.

## Decisions and costs

| Pattern | Problem | Decision | Cost | Example test |
|---|---|---|---|---|
| Bounded retention | Late redelivery | [Independent replay keys](realisation/src/retention.ts) preserve decisions after cleanup | Extra index, maintenance and trusted timestamps | [History pruning](realisation/tests/retention.test.ts#L19) |
| Transactional inbox and idempotent consumer | Duplicate delivery or lost ACK | [Unique source key](realisation/migrations/002_replay.sql) and decision in one transaction | Retain deduplication keys | [Replay storm](realisation/tests/workflow.test.ts#L9) |
| Process manager | A reply may take days | [Typed transitions](realisation/src/domain.ts) and one open run per conversation | No overlapping campaigns | [Legal transitions](realisation/tests/domain.test.ts#L13) |
| Transactional outbox | Crash between state change and enqueue | [One intent per run and step](realisation/src/db.ts) | Database polling | [Rollback before commit](realisation/tests/recovery.test.ts#L9) |
| Account lock and fencing | Stale or concurrent worker | [Five-second lease and increasing fence](realisation/src/worker.ts) checked at authorization | Workers contend for busy accounts | [Stale lease](realisation/tests/workflow.test.ts#L33) |
| Sender adapter | Wrong recipient | [Trusted routing](realisation/src/local.ts) and bounded HTTP timeout | Provider-specific translation | [HTTP journey](realisation/tests/http.test.ts#L17) |
| Recovery by evidence | Missing receipt | [Ten-second sending lease](realisation/src/worker.ts), then UNKNOWN if handed off, otherwise fail closed | A visitor may miss the link | [Lost prompt receipt](realisation/tests/http.test.ts#L167) |

Each account has [one active recipe](docs/decisions.md#when-rules-overlap). [Existing runs keep their URL](docs/decisions.md#changing-a-running-workflow). See [how workers share capacity](docs/decisions.md#load-and-operations) and [how support reads a run](docs/evidence.md#how-support-reads-a-run).

## Local simulator

For a broker-free walkthrough, run `npm ci --ignore-scripts && npm run interactive` in `realisation/`. Open the [loopback demo](http://127.0.0.1:3417/). See the [prerequisites](realisation/README.md).

A [server restart](realisation/README.md#one-browser-server) ends all sessions. Visitors behind one proxy may share a rate limit.

## Verification checklist

- [x] The [local checks](realisation/README.md) cover lint, strict types, build and [failure tests](REVIEW.md).
- [x] Separate processes test [claim cancellation](realisation/tests/process.test.ts#L178). A second database tests [quarantine after restore](realisation/tests/restore.test.ts).
- [x] The [KRaft profile](realisation/tests/kafka.profile.ts) tests a consumer restart, a rebalance, relay failure and replay.
- [x] Two HTTPS sessions tested duplicate events, early replies, lost receipts, recovery, STOP and reset. The server rejected a foreign origin.
- [x] Two GET requests verified the [public reply](docs/evidence.md#instagram-api-check) on the owner’s post.
- [ ] Verify webhook signatures, permissions, recipient identity, delivery and reconciliation before rollout.
- [ ] Test hosted Supabase, rolling restarts, broker and database failover and production capacity. See [operational gaps](REVIEW.md#where-the-tests-stop).

## Capacity planning and scaling

### Workload hypothesis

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

### Storage envelope

At 1 KiB per indexed event, storage would grow by 8.45 GiB/day. A [disposable fixture](realisation/scripts/storage.ts) backfilled 10,000 eight-hour-old ignored comments on one connection with 32-character source and participant IDs. PostgreSQL 16.14 reported the following bytes before pruning. Totals include additional relation overhead.

| Relation | Heap | Indexes | Total | Total per row |
|---|---:|---:|---:|---:|
| inbox | 1,581,056 | 1,048,576 | 2,662,400 | 266.24 B |
| replay_keys | 1,417,216 | 1,122,304 | 2,572,288 | 257.23 B |

PostgreSQL used the replay_due index. One pass removed 100 history rows, left 9,900 and retired zero keys. The oldest pending check was about two hours late. Vacuum makes space available for reuse without necessarily shrinking files.

At the assumed 102.5 inputs/s, seven days give 61,992,000 keys (roughly 14.85 GiB at this fixture density). Six hours give 2,214,000 history rows (0.55 GiB) **before holds**. Another 7.5 nonresponders/s held from hour six through hour 48 add about 1,134,000 histories plus sweep lag. Two passes per input and hourly checks on those holds require about 205 + 315 candidate visits/s. Allow at least six full 100-row batches/s across accounts. Small accounts, delayed actions and UNKNOWN increase cost. Unresolved holds have no fixed upper bound.

Uniform timestamps improve index compression. DMs, scattered times, page splits and dead tuples change the estimates. The sample never purges runs, effects, attempts or suppressions automatically.

Before choosing retention periods, measure table and index growth per row, write-ahead log (WAL) bytes/s and dead tuples. Check vacuum pressure, checkpoint frequency and backup capacity. If you partition history by time, keep replay keys in one table. [PostgreSQL partitioned unique constraints](https://www.postgresql.org/docs/16/ddl-partitioning.html#DDL-PARTITIONING-DECLARATIVE-LIMITATIONS) must include the partition key. Adding a date to the replay key would admit cross-day duplicates.

### Scaling signals

For each stage estimate **replicas = ceil((arrival rate + ready backlog / drain target seconds) / (measured sustainable rate per worker × target utilization))**.

Assume 22.5 new actions/s and 300 queued actions to drain in 60 s. At a hypothetical 15 actions/s per worker and 65% utilization, you need three workers.

Compare 1, 2 and 4 workers on the same input. Measure again after each change. Account locks, provider quotas, WAL and pool waits can limit gains. Reserve connections for recovery and administration. Keep process count × pool cap plus maintenance connections below the primary's tested limit.

Track Kafka lag, the oldest unpublished fact and the oldest eligible command separately. The [scaling plan](docs/decisions.md#when-to-add-infrastructure) distinguishes consumer pressure from a sender at quota.

Treat these thresholds as starting points for a pilot.

| Observe | Next action | When to stop |
|---|---|---|
| p95 admission exceeds 250 ms for five minutes | Inspect account lock and pool waits. Fix plans and indexes, then increase primary CPU or IOPS if saturated. | A single contended key needs shorter critical sections or conversation locking. More CPU may not help. |
| Oldest eligible work or timer lag exceeds 30 s for five minutes | Add one worker if primary utilization is below 65% and provider capacity remains. Batch bounded claims and timer updates if round trips dominate. | Stop if throughput gain is under 10%, error rate rises or a quota binds. Remove one worker after 20 minutes below 35% utilization and 5 s lag. |
| History queries consume over 20% of primary DB time for 15 minutes | Index by connection and time, use keyset pagination, then consider a [read replica](https://supabase.com/docs/guides/platform/read-replicas) with a 30 s freshness budget. | Route decisions, deduplication and read-after-write to the primary. Mark stale reports or defer them when lag exceeds budget. HA and promotion drills are separate requirements. |
| Repeated reports exceed a two-second p95 for 15 minutes | Try a [materialized view](https://www.postgresql.org/docs/current/sql-refreshmaterializedview.html) if full refresh cost and lag fit. Otherwise project idempotently by tenant and time bucket with checkpoints, catch-up and backfill. | Do not precompute cold reports. Keep projections out of the decision path. |
| Oldest input exceeds 30 s for five minutes | Check partition skew and database capacity. Add consumers up to the partition count. | More readers cannot increase send quota. |
| Primary exceeds 75% of verified write capacity for 30 minutes after tuning and vertical growth | Partition cold history first. If sustained writes remain the bottleneck, shard by immutable connection and co-locate quota, dedup and conversation state. | Avoid sharding if one hot connection dominates. Require routing, migration and recovery drills first. |

### Local workload evidence

In [local HTTP runs](realisation/BENCHMARK.md#execution-record), 1, 2 and 4 workers recorded 21.11, 21.72 and 20.64 simulated acceptances/s. Four workers used more CPU without improving throughput. These short runs exclude Kafka.

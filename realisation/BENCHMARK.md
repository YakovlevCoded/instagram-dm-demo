# Bounded local capacity experiment

This benchmark measures the lightweight HTTP path. It excludes Kafka, the fact outbox and the relay. The [KRaft profile](README.md#run-the-kafka-profile) tests correctness separately. The driver uses a private database and a local simulator. It accepts only the fixed workload profiles. Run from this directory after the [functional setup](README.md). Installation needs registry access or a populated npm cache. After setup, the experiment runs locally. The execution record below covers one run per profile.

```sh
npm run check
npm run load -- --fake all
```

Use 1, 2 or 4 in place of all for one profile. The all mode executes profiles sequentially with fresh clusters. The [plan](scripts/plan.ts), [driver](scripts/load.ts), [worker](scripts/load-worker.ts) and [guard tests](tests/plan.test.ts) define the experiment.

## Workload and limits

| Phase | Scheduled unique comments per profile |
|---|---|
| First second | Eight, spaced 125 ms apart |
| From 1 to 2 seconds | Sixteen, spaced 62.5 ms apart |
| At two seconds | One burst of sixteen |
| Drain | Stop new comments, continue eligible replies, observe until completion or the 12 s observation budget |

The [open arrival model](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/) applies to comments. The driver schedules each comment once without waiting for acknowledgment. Timer lag can bunch delayed requests. Eight comments are also replayed. Twenty prompt acceptances trigger synthetic replies after a scheduled 100 ms delay. These are dependent arrivals. The remaining twenty waits expire after one second. The driver invokes the sweeper on each observation. These deliberately compressed intervals exercise expiry and drain only. They cannot validate 48-hour retention, a five-minute response distribution, steady-state capacity, WAL growth or vacuum pressure. The hot account gets 26 unique comments and the other 14. Both are paced independently at 50 ms between authorizations.

A profile creates at most four child processes with a one-connection pool each, a parent pool capped at twelve, and two Fastify fixtures. The parent relays sends to the appropriate loopback adapter. Each child has a 15 s work budget and a 20 s subprocess timeout. Startup, PostgreSQL setup, compilation and teardown are outside the measured interval. Admission and sender timeouts are one second. No live endpoints or shared PostgreSQL instances are used. Use a dedicated idle machine and compare the same runtime versions.

## Read the JSON output

- The generator cross-checks scheduled IDs, counts missed and repeated launches and rejects any scheduling deviation above 250 ms. It reports actual launch counts before 1 s, from 1 to 2 s and thereafter. slipP99 measures the generator's scheduling deviation in ms. The burst measures a single batch.
- ACK latency starts immediately before the HTTP call and ends at HTTP 202 after the decision commit. There should be 68 successful acknowledgments including replays and DMs. ACK throughput includes the drain interval.
- Processing latency runs from database admission of the original comment to the committed run's recorded close timestamp, before final commit returns. Only the twenty completed runs enter these quantiles. Nearest-rank p95 and p99 have little precision on this small sample.
- Acceptance throughput counts fake provider acceptances. Completion throughput counts completed runs. Each rate uses the same elapsed interval from starting workers through drain detection. Elapsed time includes generator and IPC overhead.
- The observer waits 25 ms between sweeps. The reported maxSampleGapMs includes sweep and query time. Short peaks can fall between samples. Drain is measured from the scheduled burst until the sample first sees all expected ACKs, no pending effects and twenty complete plus twenty expired runs. Sleeping waits are excluded. The workload includes no deliberate retries or future-due effects.
- Expect 20 expired and 20 complete runs. Check for 100 effects, 100 attempts, 100 calls and 100 acceptances. All workers must report. Intake errors must total zero. Each fake acceptance must also match its scheduled account, origin, recipient and step exactly once. A mismatch marks the profile failed. Worker CPU is summed user and system time including process startup. Peak RSS is per worker in KiB. Database bytes include the empty cluster database baseline. WAL bytes use the difference between cluster insert positions before start and after shutdown. They include other writes in that cluster.

## Execution record

The [root capacity section](../README.md#capacity-planning-and-scaling) distinguishes hypothetical production sizing from this local workload. Local functional checks used Node.js 24.22.3, npm 11.19.1, Fastify 5.12.10 and PostgreSQL 16.14 on macOS arm64.

On 17 December 2026, the driver ran each profile once in order on an Apple M4 with 10 cores and 16 GiB of memory. Each run used a fresh PostgreSQL cluster and two loopback simulators. The [functional probe](tests/probe.test.ts) ran separately. The [IPC tests](tests/ipc.test.ts) check stop order, stale receipts, timeout and disconnect. The parent requires a drain observation, one resource report per worker and clean exits.

All profiles launched 40 comments on schedule, including the burst of 16. Eight additional copies and 20 DMs brought the total to 68 ACKs. Each profile recorded 100 effects, attempts, calls and acceptances. Each finished with 20 completions, 20 expirations, zero errors and no pending work. All routes matched.

| Workers | Elapsed / drain (s) | ACK/s | Complete/s | Accepted/s | ACK p50 / p95 / p99 (ms) | Completed run p50 / p95 / p99 (ms) |
|---:|---:|---:|---:|---:|---|---|
| 1 | 4.737 / 2.737 | 14.36 | 4.22 | 21.11 | 7.29 / 36.49 / 39.24 | 802 / 2078 / 2130 |
| 2 | 4.604 / 2.604 | 14.77 | 4.34 | 21.72 | 6.49 / 35.04 / 36.64 | 727 / 1890 / 1938 |
| 4 | 4.846 / 2.846 | 14.03 | 4.13 | 20.64 | 6.27 / 31.57 / 33.47 | 711 / 1861 / 2075 |

| Workers | Peak ready | Oldest ready (ms) | Max sample gap (ms) | Launch slip p99 (ms) | Worker CPU (ms) | Peak RSS per worker (KiB) | WAL (bytes) |
|---:|---:|---:|---:|---:|---:|---|---:|
| 1 | 23 | 994.6 | 45.2 | 4.10 | 533.8 | 110480 | 423,696 |
| 2 | 21 | 840.2 | 45.7 | 3.29 | 987.1 | 110688, 110384 | 423,136 |
| 4 | 21 | 754.1 | 33.7 | 3.28 | 1921.4 | 106896, 107424, 107456, 108528 | 423,928 |

The hot account had 44 ACKs, 65 acceptances and 13 completions in each profile. The quiet account had 24, 35 and 7. Each pair below lists the hot account first.

| Workers | ACK p95 (ms) | Completed run p95 (ms) |
|---:|---:|---:|
| 1 | 36.76 / 28.02 | 2130 / 854 |
| 2 | 35.87 / 28.80 | 1938 / 823 |
| 4 | 31.75 / 24.17 | 2075 / 795 |

The hot account took longer in all three runs. Four workers used about 3.6 times the worker CPU of one without higher throughput. Account pacing, the fixed burst and expirations all affect these rates. The sample cannot isolate a bottleneck or establish sustained throughput. We did not measure host CPU, PostgreSQL memory, lock wait distributions or network utilization.

# Workflow decisions

[Overview](../README.md) · [Input](specification.md) · [Evidence](evidence.md)

## Trust and storage

In production, the integration must verify signatures over the original webhook bytes. It filters echoes, edits, Live media and unsupported posts. It supplies a stable person identifier across comments and private messages. If the mapping is ambiguous, the integration must withhold the event.

The customer can edit the message text and wait period. The sample allows two pricing URLs. Before publication, the service checks account ownership and the expected recipe version. The integration must confirm private reply and inbound messaging access separately.

A conversation belongs to a permanent account and one verified person. Each run pins a recipe version. An effect records an intended send. An attempt records one authorization of that effect. The database permits one open run per conversation and one effect per run and step.

Only the internal integration can submit a normalized comment or direct message (DM). The lightweight HTTP mode uses Fastify instead of Kafka. Fastify rejects malformed input with 400, oversized requests with 413 and invalid new timestamps with 422. Storage failures return 503. For a storage failure, the caller retries with the original source ID. A commit can succeed even if the caller loses the response.

External events cannot specify a tenant, recipient override, timer or receipt. The sender checks the scope and a random 256-bit permit at handoff and settlement. The receipt time must be at or after the recorded handoff.

PostgreSQL stores the SHA-256 digest. The simulator keeps the permit in memory and never sends it to the HTTP provider. Losing the permit can prevent reconciliation.

The [engine](../realisation/src/engine.ts) owns admission. The [worker](../realisation/src/worker.ts) claims and settles effects. The Kafka and HTTP adapters share the same admission logic. The [domain](../realisation/src/domain.ts) imports no adapters. The [transaction helper](../realisation/src/db.ts) uses one PostgreSQL client from BEGIN through COMMIT.

Local PostgreSQL 16 supports the required SQL. Hosted Supabase remains unverified. Use a private schema, restricted roles and a pooler that preserves transaction affinity. No service key is necessary. A separate sender would require authenticated service identity and secure evidence storage.

### Data and execution model

Each connection belongs to one tenant. The service checks both identifiers on admission, publication and cancellation. The API only adds recipe versions. PostgreSQL retains source IDs, person references, deadlines in epoch milliseconds and answer classifications across restarts. Attempts store normalized evidence. Suppression survives later comments.

| Committed input | Result |
|---|---|
| First exact, trimmed, case-insensitive keyword match on an idle conversation | Pin revision, enter `public`, enqueue a public reply. Duplicate and competing inputs cannot open another run. |
| Public acceptance | Enter `prompt`, enqueue one private reply against the original comment. |
| Prompt acceptance | Bind recipient, provider message and time. Enter `waiting`, set expiry from acceptance and reconsider parked replies. |
| Eligible private answer | Consume one fact, enter `link` and queue the pinned URL. No reminders or expiry extensions for invalid answers. |
| Link acceptance | Mark `complete`. Provider acceptance does not establish delivery, reading or email ownership. |
| Timeout, STOP, connection kill or definitive failure | Close, cancel unsent work and retain previous evidence. A later receipt cannot reopen the conversation. |

**Windows.** Check the rules for [regular post private replies](https://developers.facebook.com/documentation/instagram-platform/private-replies) on the target account. The design assumes one opening reply within seven days. It assumes that a follow-up requires a user response and a 24-hour window.

Both opening actions must be authorized within 15 minutes of the comment. A prompt handed off before that cutoff has two extra minutes to reconcile evidence of timely acceptance. This grace never authorizes another call. A wait lasts at most 48 hours from prompt acceptance. The link must be authorized within 23 hours of the DM's provider timestamp. If the wait expires before the receipt arrives, even a timely parked reply cannot advance. At the boundary, expiry wins. Admission uses database time after locking, so a reply stuck behind a lock may lose.

**Identity.** The integration must map comments and DMs to the same person. A quoted reply must identify the confirmed prompt. An unquoted email must have a later timestamp. If a prior run with an accepted or uncertain prompt closed within 48 hours before the DM, require a matching quoted reply.

A late comment from a closed interval cannot start a run. For an expired run, the interval ends at its effective deadline, even if the sweeper records closure later. Only a comment strictly after that deadline can start a new run.

The service cannot infer intent from an unrelated email. Use only public pricing URLs. Withhold events if the thread is ambiguous, the clock is unreliable or a person has taken over the conversation.

## Why these choices

### ADR 1. Kafka and PostgreSQL

Assume a shared, managed Kafka service already connects the integration to downstream teams. The assignment does not specify the company’s infrastructure. With this assumption, the integration can reuse its producer, monitoring and access controls. Analytics and audit can replay the same events independently. We still maintain schemas, offset handling, lag alerts and the relay.

An event records a fact. A send command asks the worker to act. PostgreSQL commits the inbox decision, workflow state and any new command together. The [`effects` table](../realisation/migrations/001_pricing.sql) holds one command per run and step. PostgreSQL also owns deadlines, leases and account quotas. Only the worker authorizes an attempt and hands it to the HTTP sender.

A [Kafka transaction](https://kafka.apache.org/41/design/design/) cannot include that HTTP call. If the provider accepts a DM but the acknowledgment gets lost, the worker records [`UNKNOWN`](#adr-4-prefer-a-missed-send-to-a-duplicate). It never retries that send automatically. Without proof the visitor may miss the link.

Without a shared bus, start with the PostgreSQL worker for this single recipe. Polling competes with admission. We maintain claim fairness, lease recovery, retries and timers. [pg-boss](https://github.com/timgit/pg-boss) could schedule jobs in the same transaction and reduce that work. Pass the effect key and recheck the ledger before sending. Neither queue gives separate teams a replayable event log by default.

With no bus, reconsider Kafka when two consumers need independent replay. For a performance trial, require ready age above 30 seconds for five minutes despite spare provider quota. Confirm that reporting or polling delays admission after [tuning](#when-to-add-infrastructure). Compare queue age and admission latency under the same load.

#### Event contract

![The consumer commits the offset after the database commit. If the relay repeats a fact, readers use the same event ID.](kafka.png)

[Mermaid source](kafka.mmd) · [KafkaJS consumer API](https://kafka.js.org/docs/consuming) · [Runnable profile](../realisation/tests/kafka.profile.ts)

| Topic | Partition key | Consumer and commit point |
|---|---|---|
| `pricing.inbound.v1` | SHA-256 of the JSON array of tenant, account and person | `pricing.workflow.v1` commits offset + 1 after [admission](../realisation/src/engine.ts) commits. |
| `pricing.accepted.v1` | Opaque run UUID | `pricing.analytics.v1` and `pricing.audit.v1` each commit after a report write. Both exercise the same sample table. |

The integration classifies a private reply as `email`, `stop` or `other` before publication. Only comment events contain text. Source IDs, person references, timestamps, hashes and public comments can still identify people. Restrict the input topic to trusted services. Limit retention to the verified replay period. Include broker copies in deletion procedures.

The profile binds one trusted account outside the payload. The key checks routing. It cannot authenticate a producer. A shared deployment needs authenticated routing from a connection registry and topic permissions. Never let the visitor select the tenant or supply an email classification.

The consumer reads each partition in order with automatic commits off. Keep the partition count and key encoding stable. There is no order across partitions. A rebalance can repeat work after a database commit. The next member finds the original inbox decision. Trust source time and prompt identity even if records arrive out of order.

For an invalid envelope, version or key, [the adapter](../realisation/src/kafka.ts) stores only the topic, partition and offset before advancing. Alert on any rejection. A malformed opt-out could leave a conversation active. In production, pause the affected scope until the integration resolves it. Database failures stop processing without a new offset. Supervise the consumer and restart from the last commit.

The [acceptance trigger](../realisation/migrations/003_facts.sql) inserts a fact in the settlement transaction. One relay publishes pending rows in sequence and marks each after broker acknowledgment. A crash in between can repeat the same fact. Its body contains only version, event UUID and step. Readers deduplicate by event UUID. Give them no access to send commands. The local fixture shares one database role and demonstrates logic only.

### ADR 2. Serialize transitions per account

One lock protects policy, deduplication and quota. It limits throughput on a busy account. If lock waits become a bottleneck, consider separate conversation locks with atomic quota reservations. Network calls stay outside the lock.

### ADR 3. Pin a small recipe

A run keeps its original recipe version so an edit cannot change the link during a wait. One wait state simplifies expiry. Multiple campaigns would require priority rules, cooldowns and stronger reply correlation. For longer workflows and migrations, consider a durable workflow engine. It would still need to handle uncertain sends.

### ADR 4. Prefer a missed send to a duplicate

Before handoff, the sender cannot call the provider. If authorization expires at this point, the attempt fails without retry and releases its hold on history. After handoff, a crash can look like a lost receipt. The worker never retries an ambiguous send automatically. Without authoritative evidence for that attempt, let the deadline close the run.

### ADR 5. Separate replay protection from history

Scope keys by immutable connection, event kind and source ID. A digest covers the sender, source time, classification and reply reference. Keep a DM sender ID for conflicting STOP checks. Replays return the original HTTP decision even after history removal. A parked input may later be consumed without rewriting that decision. A cache TTL or time-partitioned unique key could reopen a workflow.

### ADR 6. Treat email as a gate

Only a single syntactically valid address qualifies. Persist classification instead of raw inbound text. Collection, consent, retention and export would require a new contract. Customer templates and selected links are stored configuration.

### ADR 7. Recognize the comment before starting a run

The service trims the comment, normalizes case and compares the entire text with the keyword and approved variants. STOP is reserved. The pricing recipe ignores “not pricing” and “overpricing”.

For an ASCII keyword of six or more letters, one insertion, deletion or substitution can yield a hint. The input must contain at least five letters. The demo shows the hint to the reviewer.

This rule misses some genuine requests. To evaluate a change, have authorized reviewers label a consented sample of matches and misses by language and recipe. Weight each group by its sampling rate. Measure precision as correct triggers divided by all triggers. Measure recall as correct triggers divided by all true requests. Inspect false positives, missed requests and opt-outs before adding an alias.

A future trial could compare model predictions with those labels. Predictions must never authorize messages. The sample has no model calls or analytics pipeline.

## When rules overlap

Each account has one active recipe. The [schema](../realisation/src/policy.ts) rejects duplicate variants and unsupported fields. The [engine](../realisation/src/engine.ts) rejects stale edits. The pricing recipe accepts `Pricng` only if the customer enables that variant.

**Design for multiple recipes.** Require a verified post ID. Exclude stopped contacts, unsupported media and conversations under manual control before matching. Rank exact keywords above approved aliases, approved typos and the final catch-all, in that order. Within a rank, a post rule wins over an account rule. For example, an exact account keyword beats a post alias. Two exact matches favor the post.

Treat an unapproved near miss as a hint. Block catch-all on a hint, negation or ambiguous input. A catch-all needs explicit consent and only handles otherwise eligible comments. Never guess a recipient.

At save time, normalize case and whitespace. Reject equal-rank collisions in the same scope, duplicate fallbacks and stale revisions. Show the conflicting rule and a sample input. If a tie survives at runtime, record the conflict and send nothing. Under the account lock, save the winning rule and version with the source key and run. Keep the unique account and origin constraint. Never start one run per candidate.

## Changing a running workflow

A visitor starts on version 1. The customer changes the link while the visitor waits. [The worker](../realisation/src/worker.ts) reads version 1 for that run. New comments use version 2. STOP and revoked access still block unsent work on both versions. For an unsafe old link, disable sending before publishing a replacement. Editing a recipe alone cannot revoke a link.

**Deployment plan.** Keep recipe revisions separate from event schemas and worker releases. Add compatible columns first. Deploy readers that understand both formats before enabling new writers. Keep writers on the old format while old workers still claim work. Drain old workers and verify their leases before changing the format. Quarantine unsupported versions.

If a release fails, stop new writes and revert to a compatible reader. Keep both schemas and all pinned revisions. Drain or migrate newer runs before using older binaries. Never reset sending or unknown work to ready. Remove old fields only after the rollback window and all dependent waits end. The sample uses an offline migration. It does not implement mixed-version deployment.

## Configuration and manual control

A trusted application or agent can propose a keyword, approved variants, message templates, a permitted link and a wait. Validate that data against the strict schema. Bind the tenant, account, capabilities and expected version outside the proposal. Reject executable code, arbitrary destinations and recipient overrides.

For manual takeover, the integration must withhold ambiguous input. A future operator action should lock the conversation, pause automation and cancel unsent work. Reconcile any handoff before an operator replies. Require explicit authorization to resume. The sample has STOP and account revocation, without a per-run takeover control.

An internal settings API suffices while one application owns the editor. Consider MCP if several agent clients need the same authorized tools. Temporal becomes useful for many long waits, branching retries and workflow upgrades. Build a general graph editor only when customers need different paths with clear validation and migration rules.

## Load and operations

**API rate.** Workers skip locked accounts. Each authorization reserves a slot under the account lock. The simulator spaces authorizations 50 ms apart. A confirmed 429 delays new authorizations even if the run ends. An earlier reservation can still reach HTTP during the pause. A real adapter must establish which requests share a quota.

**Retries.** The [simulator](../realisation/src/local.ts) requires proof that the provider took no action. It accepts Retry-After in seconds or as a GMT HTTP date. The worker uses the longer of that delay and exponential backoff from 250 ms, then adds 0–99 ms of jitter. A missing or invalid header leaves the backoff in effect. A later pause always wins.

Workers release the lock before HTTP and never sleep under it. Each action has at most three attempts within its deadline. The sender checks STOP and access again. A bare 429 or lost receipt leaves the attempt in UNKNOWN.

**Contact budget (design only).** A product could count each contact once per connected account per month, starting with the public reply. For a hard cap, reserve capacity atomically before the first chargeable action. Use a unique account, month and contact key. A retry or later DM in that month uses the same reservation. Keep it on UNKNOWN until reconciliation. The demo has no billing. Its [session limits](../realisation/README.md#one-browser-server) protect the host independently of API rate and retry limits.

A viral post can keep one account busy while a quiet account has one eligible action. The [fairness test](../realisation/tests/recovery.test.ts#L239) gives the quiet account the next claim. A [quota test](../realisation/tests/decisions.test.ts#L57) lets it send while the busy account expires. Locked or paused accounts must wait. This policy offers no maximum latency guarantee.

**Proposed backpressure.** Limit intake per connection. Reserve capacity for STOP, receipts and deadlines. If the queue exceeds its age budget, reject excess comments before commit with a retry delay. Preserve the original source ID and timestamp. Reject stale work even when capacity returns. Monitor the oldest eligible action per account and the latency of quiet accounts separately.

**Adapter contract.** The simulator assumes immutable, authenticated IDs and timestamps, verified identity and a maximum redelivery period of seven days. Confirm these assumptions before use with Instagram. Never recycle IDs or refresh event time on replay. Check the key under the account lock first. Reject new ordinary events with future timestamps or an age of 24 hours or more. Shorter action windows still apply.

A retired timestamp remains ineligible after clock rollback. A verified STOP can only suppress sends, even on a disabled connection. Without confirmed bounds, the service blocks ordinary intake, claims, authorization, transport, settlement and deletion. Only the disposable fixture opts in automatically. If the horizon changes, migrate before rollout.

**Maintenance.** At six hours the [indexed sweep](../realisation/src/retention.ts) may drop inbox detail. Keep keys for at least seven days from the later of admission and occurrence. A linked open run, outstanding action or UNKNOWN holds both and is revisited hourly. In the retirement transaction advance an account watermark through database time minus 24 hours. Limit work to 100 candidates under the same connection lock as intake. [Backfill and restore](../realisation/README.md#retention-and-offline-recovery) require isolated writers, a consistent snapshot and quarantine before reconciliation. Never infer safe delivery from a restored ready row.

**Before production**, supervise bounded worker loops around `tick` and `sweep`. Monitor ready age, lock waits, overdue deadlines and unknown attempts. Retry aborted transactions separately from sending. Alert on any scope violation. Pause sends after a database restore until the attempt ledger is reconciled. Verify account-specific private reply and inbound messaging permissions at activation and propagate revocation through `kill`. An app-level API response cannot establish account access. Require tenant-scoped roles and row security for external reads, retention and erasure rules for opaque identifiers, and an operational reconciliation tool. The sample trusts its internal caller. It has no live credentials or admin API.

Monitor the oldest UNKNOWN hold per account. Restrict evidence to authorized support staff. Match the receipt to the original attempt before releasing a hold. Define deletion periods for each ledger and audit erasure separately. Loss of evidence never authorizes another send.

### When to add infrastructure

Use these proposed pilot thresholds alongside the [capacity estimates](../README.md#capacity-planning-and-scaling).

| Signal | Try first | If the problem persists |
|---|---|---|
| Ready age above 30 s for five minutes | Check quota, lock waits and plans. Add one worker with spare capacity. | If gains stay below 10% and one account dominates locks, split conversation locks. Keep quota reservations atomic. |
| Quota locks dominate p95 admission above 250 ms for five minutes | Shorten transactions and batch reservations. | Consider a shared Redis limiter across services. Budget for failover and deny sends when quota is uncertain. PostgreSQL still owns attempts. |
| Oldest unprocessed input exceeds 30 s for five minutes | Check lag by partition, rebalances and database waits. Add consumers up to the partition count if capacity permits. | For a hot partition, plan a drained cutover to a new topic. Preserve conversation order. |
| Oldest unpublished fact exceeds 30 s for five minutes | Check the relay and broker acknowledgments. Resume with the same event IDs. | Batch by run after measuring. Keep a single publisher per run. |
| Reports consume over 20% of primary database time for 15 minutes | Tune indexes and paginate. | For frequent reports, consider precomputed counts or a replica with a two-second lag budget. [History reads](../README.md#scaling-signals) can tolerate 30 seconds in this proposal. Stop stale reports. Keep decisions on the primary. |

## What to reuse

- **Postiz** [stores queued runs and wakes a Temporal workflow per channel](https://github.com/gitroomhq/postiz-app/blob/72275330d1c078915a29ef032efe56a0d34b6dc1/apps/orchestrator/src/workflows/automation.workflow.ts#L12-L76). Its [sender checkpoints public and private results separately](https://github.com/gitroomhq/postiz-app/blob/72275330d1c078915a29ef032efe56a0d34b6dc1/libraries/nestjs-libraries/src/database/prisma/automations/automation.service.ts#L1153-L1222). Adopt step receipts and account pacing. Keep human waits outside the account queue so one silent user never blocks another.
- **InstaDM** [records pending context before the private reply and filters message echoes](https://github.com/wantedvikas/instadm/blob/adcafc2c7785ed9648d5b360883f4fe67836fdcb/lib/bot.ts#L72-L110). Keep the early context, then require confirmed prompt identity and a valid email before sending a link.
- **pg-boss** [tests atomic handler writes and job completion](https://github.com/timgit/pg-boss/blob/2b1a42bde9d4c92a24946695398ef620bf6e9ca2/test/transactionalWorkTest.ts#L39-L90). Use [a job to wake the worker](#adr-1-kafka-and-postgresql). Keep the HTTP call outside the job transaction.

If the team already operates Temporal, a workflow per conversation with signals and timers is a reasonable alternative. [Activities still need safe retry semantics](https://docs.temporal.io/activity-definition#idempotency). For one linear recipe, the extra runtime would buy little unless it is already available.

### Concurrency precedents

- [Chatwoot's Instagram job](https://github.com/chatwoot/chatwoot/blob/e4021ad10aab7652119ca8ef2a76efe388ea18db/app/jobs/webhooks/instagram_events_job.rb#L1-L30) illustrates contention on the first event. Here the account already exists and the partial unique index remains mandatory even if workers race. [Mastodon's account-scoped key](https://github.com/mastodon/mastodon/blob/679fa6cd081097364a4db688358a1494c2bdad4c/app/services/post_status_service.rb#L226-L255) informs the durable inbox key. A cache expiry cannot authorize a replay.
- [River's claim query](https://github.com/riverqueue/river/blob/918d086112cb6fc25f2893ffb16aff09b4779994/riverdriver/riverpgxv5/internal/dbsqlc/river_job.sql#L203-L238) and [Sentry's outbox handling](https://github.com/getsentry/sentry/blob/ee19d9faed23031eb495c510faadd52cd39b0db7/src/sentry/hybridcloud/models/outbox.py#L151-L181) illustrate queue concurrency. SKIP LOCKED is not FIFO. The run phase enforces causal order. A [reported Sentry contention incident](https://github.com/getsentry/sentry/issues/105425) motivates the separate quiet-account test. The account lock lasts only for the database transaction.
- [Trigger.dev's replica lag test](https://github.com/triggerdotdev/trigger.dev/blob/33ff850594f22d5bb0303c45cc9a5be500c6e039/apps/webapp/test/waitpointCompleteRouteReplicaLag.guard.test.ts#L160-L206) motivates making all decisions, deduplication and evidence reads on the primary. A missing wait on a lagging replica is inconclusive. Reports of [failed intake](https://github.com/chatwoot/chatwoot/issues/16412) and [late status changes](https://github.com/chatwoot/chatwoot/issues/14529) motivate regression tests. These reports are examples of failure histories, not claims about current software.


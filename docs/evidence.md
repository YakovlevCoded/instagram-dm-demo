# Output and evidence

[Input specification](specification.md) · [Decision records](decisions.md) · [Failure matrix](../ARCHITECTURE.md#invariants-and-evidence)

The [architecture diagram](architecture.png) follows a comment through the workflow. The [Kafka sequence](kafka.png) shows both replay points. The [sequence diagram](early-reply.png) shows what happens when a visitor replies before the provider returns a receipt.

| Requirement | Decision | Code | Evidence | Limit |
|---|---|---|---|---|
| Configure the trigger | ADR 3 and 7 pin an exact keyword and aliases. | [Policy](../implementation/src/policy.ts) | [Examples and exclusions](../implementation/tests/keyword.test.ts) | Hints cover one edit in an ASCII word. |
| Process one comment once | ADR 1 and 2 serialize admission and create one intent. | [Engine](../implementation/src/engine.ts) | [Concurrent processes](../implementation/tests/process.test.ts) | A busy account can delay other comments on that account. |
| Reply in order | ADR 3 defines the steps. A receipt allows the next send. | [State transitions](../implementation/src/domain.ts) | [HTTP journey](../implementation/tests/http.test.ts) | Acceptance does not prove that the visitor read the message. |
| Wait for the same person | ADR 6 defines the email check. The engine also checks identity and time. | [Eligibility](../implementation/src/domain.ts) | [Races](../implementation/tests/workflow.test.ts) | Identity comes from the integration. |
| Recover the pricing link safely | ADR 4 requires evidence for the exact attempt. | [Handoff](../implementation/src/dispatch.ts) | [Lost receipt](../implementation/tests/evidence.test.ts) | Missing evidence can stop the run. |
| Keep replay protection | ADR 5 separates history from replay keys. | [Cleanup](../implementation/src/retention.ts) | [Retention](../implementation/tests/retention.test.ts), [migration](../implementation/tests/backfill.test.ts), [restore](../implementation/tests/restore.test.ts) | The adapter must verify the replay horizon. |
| Explore failure cases | The simulator uses the same worker. | [Browser driver](../implementation/web/journey.ts) | [Sessions](../implementation/tests/browser.test.ts), [replay](../implementation/tests/walkthrough.test.ts) | The provider and its evidence are synthetic. |
| Estimate capacity | Separate intake, attempts, waits and cleanup. | [Capacity model](scaling.md) and [driver](../implementation/scripts/load.ts) | [Storage](../implementation/tests/storage.test.ts), [results](../implementation/BENCHMARK.md#execution-record) | A short experiment cannot establish steady production capacity. |

See the [open-source examples](decisions.md#what-to-reuse) behind the design and the [gaps in test coverage](../ARCHITECTURE.md#where-the-tests-stop).

The sample handles one recipe per account. [Overlapping rules](decisions.md#when-rules-overlap) and [mixed worker versions](decisions.md#changing-a-running-workflow) remain design proposals. The checks exclude hosted Supabase, primary failover, sustained production load and screen reader speech. The [example funnel](#example-funnel) uses hypothetical counts. No analytics service reconciles them after cleanup.

## Local Kafka check

On 17 December 2026, the [KRaft profile](../implementation/README.md#run-the-kafka-profile) ran against Apache Kafka 4.1.2 and PostgreSQL 16.14. It used one broker, two partitions per topic, synthetic inputs and a loopback HTTP simulator.

- The consumer failed after admission and before the offset commit. A replacement read the event again. Another copy still left one run and one command.
- Two members of the workflow group each handled records on a separate partition. The consumer recorded a malformed input before advancing.
- The simulator accepted a prompt but dropped the response. A duplicate DM could not release the link. The original receipt allowed one link.
- The relay stopped after publication and before the database update. Analytics and audit each read four records with three distinct event IDs. The simulator still had three calls and three acceptances.
- A second visitor completed all three steps without faults. Analytics resumed at its saved offsets and read three new facts.

The [outbox test](../implementation/tests/kafka.test.ts) also forced a database failure during settlement. The fact and the receipt rolled back together. The [browser walkthrough](../implementation/web/replay.js) illustrates Kafka without a broker. Chrome checks at 390 and 1320 pixels covered duplicate input, typos, early replies, missing receipts, recovery and STOP. Keyboard navigation and replay sent no additional POST requests. The [capacity measurements](../implementation/BENCHMARK.md) exclude Kafka. This check did not measure production lag or test broker failover, topic permissions or replay beyond retention.

## Instagram API check

On 17 December 2026, the owner connected the account and authorized the check. An agent used Chrome to create a post and comment `pricing` on it. The agent then sent the following requests directly to the Instagram API (v21.0). The server recorded each response time in UTC.

- **13:04:53.075–13:04:53.583** · Four GETs returned HTTP 200. The profile, comment, post owner and keyword matched.
- **13:04:53.906** · `GET /{comment}/replies` returned HTTP 200 with no replies and no next page.
- **13:04:55.002** · One `POST /{comment}/replies` returned HTTP 200 with a reply reference.
- **13:04:55.234** · `GET /{comment}/replies` returned HTTP 200 with exactly one reply.
- **13:04:55.385** · `GET /{reply}` returned HTTP 200. The reference, parent comment, author and full text matched.
- **13:05:59.908–13:06:00.660** · Four GETs returned HTTP 200. The account owner was the only intended recipient.
- **13:06:00.821** · One `POST /{ig-user}/messages` with `recipient.comment_id` returned HTTP 403, `IGApiException` code 10. No retry.

Instagram denied permission. The exact cause remains unknown. No DM went out. This check bypassed the engine and the simulator. It used no webhook and involved no second recipient.

[Redacted log excerpt](api-redacted.txt) · [Screenshot of the same log](api-redacted.png)

## How support reads a run

A visitor replied but did not receive the link. Confirm the tenant, account and run ID. Call [history(pool, scope, id)](../implementation/src/history.ts) on the primary. A scope mismatch returns no result. Only internal callers can use this function.

In the [lost receipt test](../implementation/tests/decisions.test.ts#L23), support can explain why the worker stopped.

| Record | Result | What support can say |
|---|---|---|
| Run | Version 1, prompt | The worker still needs proof for the private reply. |
| Comment and DM | Started, parked | The answer arrived before the receipt. The worker retained it. |
| Public step | Accepted, one attempt | The provider accepted the request. Delivery remains unconfirmed. |
| Private step | Unknown, one attempt | Check the sender's evidence. Do not resend. |
| Link | No action | The run has not met the conditions for the link. |

The query includes the opening comment and replies tied to attempts. It omits unrelated messages, names, addresses, provider IDs, text, URLs and permits. After cleanup, missing events mean “history unavailable.” The step results can still explain why a run stopped.

For events without a run, use the scoped replay key to check the initial decision during retention. An ignored event may have several causes. The sample cannot reconstruct every rejection, STOP or override from a run ID. A production audit should record a reason code at each decision, including pre-admission failures. Restrict access, expire the records and keep raw inputs out of the audit.

### Example funnel

These hypothetical counts follow one cohort.

| Measure | Count | Interpretation |
|---|---:|---|
| Comment deliveries | 110 | Ten repeats leave 100 unique comments. |
| Runs started | 20 | 20% of unique comments. The other 80 start no run. |
| Public steps | 20 | 19 accepted and one failed. |
| Private prompts | 19 | 17 accepted, one failed and one unknown. |
| Incoming DMs | 12 | Eight runs qualify. Four additional replies do not advance a run. |
| Link steps | 8 | Seven accepted and one unknown. |
| Completed runs | 7 | 35% of starts. Actual delivery needs separate evidence. |

Count events by connection, kind and source ID. Count starts once per run and step results once per run and step. Count retries as attempts. When evidence resolves UNKNOWN, move that step to its new outcome without counting another send.

Proposed metrics include starts per unique comment, replies per accepted prompt, completion rate, oldest ready age, quota delay and unresolved attempts by age. Group by step, reason and recipe version. Keep participant and run IDs out of metric labels. Derive counters from committed records before cleanup. Do not multiply event counts by joining every attempt to every input.

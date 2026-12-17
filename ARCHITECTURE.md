# Architecture

[Workflow](#workflow) · [Corner cases](#corner-cases) · [Early reply](#early-reply-race) · [Failure matrix](#invariants-and-evidence) · [Drills](#process-and-transaction-drills) · [Limits](#where-the-tests-stop) · [Playbook](#short-incident-playbook)

## Workflow

A matching comment starts a run through [five states](implementation/src/domain.ts) on the successful path, from `public` to `prompt`, `waiting`, `link` and `complete`. PostgreSQL allows one open run per account and visitor. The run keeps the original comment ID and recipe version, so a shop edit cannot change the link halfway through.

1. **Public reply.** The worker replies to the comment. Only a confirmed acceptance allows the private prompt.
2. **Private prompt.** The sender uses the original comment ID to ask for an email by DM. The receipt identifies the recipient and message and starts the wait.
3. **Wait and send the link.** A DM containing a valid email address queues the link only if it matches the confirmed recipient and qualifies before the deadline. An [early reply](#early-reply-race) waits for the matching receipt. The worker sends it privately and closes the run on acceptance.

The workflow trusts the integration to verify the tenant, connected account and visitor. The integration classifies private replies before publication, keeping DM text off Kafka. In the [Kafka profile](implementation/README.md#run-the-kafka-profile), the consumer checks a hash of tenant, account and person against a trusted connection. The key routes events. It cannot authenticate the producer. The browser demo simulates the broker and provider.

### What PostgreSQL commits atomically

**Admission.** The [consumer](implementation/src/kafka.ts) reads `pricing.inbound.v1`. The [engine](implementation/src/engine.ts) commits the inbox decision, run changes and any send command together. Only then does the consumer advance the Kafka offset. If it crashes before committing the offset, an identical replay finds the stored decision by account, event kind and source ID during retention. A unique key on run and step allows one command in `effects`.

**Acceptance.** The [worker](implementation/src/worker.ts) records the receipt, updates the attempt and command, and advances an eligible run in one transaction. In the Kafka profile a [database trigger](implementation/migrations/003_facts.sql) inserts the acceptance event into `fact_outbox` in that transaction. A failed insert rolls back settlement. The relay publishes to `pricing.accepted.v1` before marking the row published. A crash between those operations can repeat the event, so analytics and audit readers deduplicate by event ID independently.

### Concurrency and delivery limits

Workers skip locked accounts. An account row lock serializes decisions and quota reservations. Each claim has a lease and a generation number that invalidates stale workers. The demo spaces authorizations by 50 ms per account. If the provider confirms a 429 had no effect, the worker respects `Retry-After` for the account. It allows up to three attempts per command within the deadline.

The [sender](implementation/src/dispatch.ts) rechecks the recipient, permissions, STOP status and deadline at a one-use handoff. HTTP runs outside the database transaction. After handoff, cancellation may come too late and a lost receipt can mean the provider already accepted the send. The worker records `UNKNOWN` and blocks automatic retries. Without proof for that attempt, the visitor may miss the link. A receipt proves provider acceptance. Delivery to the visitor remains unverified.

[Workflow diagram](README.md#architecture) · [Design decisions](docs/decisions.md#why-these-choices) · [Evidence](docs/evidence.md) · [Scaling](docs/scaling.md)

## Corner cases

[Overview](README.md) · [All failure drills](#invariants-and-evidence) · [Run the checks](implementation/README.md)

Each checked item links to a test with synthetic events.

- [x] [Near miss or negative comment](implementation/tests/keyword.test.ts) leaves the outbox empty. A hint cannot start a run.
- [x] [Duplicate or competing comment](implementation/tests/workflow.test.ts#L9) creates one run with one pinned recipe.
- [x] [Another account](implementation/tests/workflow.test.ts#L112) or [a different sender](implementation/tests/workflow.test.ts#L65) cannot release the link.
- [x] [Reusing an account object](implementation/tests/scope.test.ts) cannot redirect a pending operation to another tenant.
- [x] [Early reply](#early-reply-race) waits for proof tied to the original attempt.
- [x] [Lost receipt](implementation/tests/http.test.ts#L167) blocks automatic resend.
- [x] [STOP or disconnection after claim](implementation/tests/process.test.ts#L178) cancels work even after lease expiry. The simulator receives no calls.
- [x] [Reply at expiry](implementation/tests/recovery.test.ts#L106) cannot renew the wait.
- [x] [Replay after cleanup](implementation/tests/retention.test.ts#L19) returns the stored decision.
- [x] [A different web instance](implementation/tests/browser.test.ts#L251) rejects the session and has a separate opening budget.
- [x] [Customer typo](implementation/tests/keyword.test.ts#L66) shows a hint for `Pricng`. After approval, only a new comment can start a run.
- [x] [Duplicate aliases or unsupported rules](implementation/tests/decisions.test.ts#L10) fail before publication.
- [x] [Run history](implementation/tests/decisions.test.ts#L23) separates acceptance from uncertainty and excludes private fields.
- [x] [A throttled account](implementation/tests/decisions.test.ts#L57) cannot block a quiet account or extend its own deadline.
- [x] [A link edit during a wait](implementation/tests/decisions.test.ts#L82) preserves the original version. STOP and disconnection still prevent the send.
- [x] [A worker shutdown or IPC disconnect](implementation/tests/ipc.test.ts) cannot replace a receipt.
- [x] [Concurrent authorizations and Retry-After](implementation/tests/quota.test.ts) respect the account budget. Retries stop at [three attempts](implementation/tests/recovery.test.ts#L45) or [the deadline](implementation/tests/gate.test.ts#L84).
- [x] [Recorded steps](implementation/tests/walkthrough.test.ts) show early replies and missing receipts before the link.
- [x] A [consumer restart](implementation/tests/kafka.profile.ts) after admission repeats the event without another send command.
- [x] A [relay failure](docs/evidence.md#local-kafka-check) repeats an acceptance fact. Readers count one event ID once.
- [x] A [failed fact insert](implementation/tests/kafka.test.ts) rolls back settlement. Recovery uses the same receipt.

## Delivery review and failure drills

[Architecture](#workflow) · [Design decisions](docs/decisions.md) · [Corner cases](#corner-cases) · [Sequence source](docs/early-reply.mmd)

## Early reply race

![The prompt is visible before the matching response arrives. Store an attempt-specific fact, then join it with the receipt before creating a link intent.](docs/early-reply.png)

**DM first.** The sender commits attempt A before it contacts the provider. The visitor replies to message M before the provider returns the receipt. The inbox stores the email classification, sender and reply reference against A. It discards the DM text. The worker still needs proof that the provider accepted the prompt for that visitor.

**Receipt first.** The receipt starts the wait. In either order, the second transaction calls `consume` with both records. The account lock and unique effect key prevent a second link. A reply cannot qualify for an attempt that started later or replaced a failed attempt.

**Timer first.** If the timer closes the run first, a late receipt changes only the history. If a qualifying DM wins the lock during the wait, the same transaction queues the link. The timer then checks the new phase and deadline. A reply still waiting for the lock at expiry is too late.

## Invariants and evidence

The [setup guide](implementation/README.md) includes commands for the full suite and individual drills.

Tests can advance deadlines or release pacing limits in their private database. The timeout test holds the account row until PostgreSQL reports two sessions waiting for the lock. The sender barrier pauses an authorized call outside the transaction. Process tests stop a separate Node worker.

| Status | Failure or input | Observable behavior and invariant | Automated evidence |
|---|---|---|---|
| Passed · HTTP fake | Replayed comment and DM through HTTP | Public and prompt target the comment. A non-English OK does not unlock a link. A synthetic example.org address leads to one link for the original participant. Scope injection returns 400, oversize returns 413. Logs exclude address, URL and person. | [HTTP journey with replay and immutable routing](implementation/tests/http.test.ts#L17) |
| Passed · HTTP fake | Public accepted, permission for private step denied | Keep the public receipt, record definitive 403 failure, no link or automatic resend even after revocation. | [public success survives denied private reply and access revocation](implementation/tests/http.test.ts#L120) |
| Passed · PostgreSQL | No ability to reply privately or ingest DMs, or proof for another account | Reject publication, preserve current revision. Capability flags are trusted fixtures. | [missing account capabilities fail before publication](implementation/tests/recovery.test.ts#L203) |
| Passed · HTTP fake | Inbound access revoked while waiting | Kill active runs. A late DM cannot authorize a link. | [inbound DM permission withdrawn while waiting](implementation/tests/http.test.ts#L142) |
| Passed · PostgreSQL | Inbound messages silently disappear | No follow-up without evidence. Timer closes the wait. | [silent loss of inbound events expires without a reminder](implementation/tests/recovery.test.ts#L195) |
| Passed · HTTP fake | Lost receipt over HTTP | One acceptance, zero responses. No second call until trusted evidence advances the next step. Duplicate evidence is harmless. | [lost HTTP ACK needs authoritative evidence](implementation/tests/http.test.ts#L60) |
| Passed · HTTP fake | Private prompt accepted, network breaks and DM arrives | Hold the answer through the unknown period. Authoritative proof unlocks the same attempt and the run completes after link acceptance. | [private reply lost ACK parks a DM until recovery](implementation/tests/http.test.ts#L167) |
| Passed · HTTP fake | 500, malformed success, redirect, hang, disconnect, denial and throttle | First five outcomes are ambiguous. Only explicit no-effect proof allows retry. No redirect following or wrong-scope call. Disabled fake rejects startup. | [adapter fail closed and classify provider failures](implementation/tests/http.test.ts#L85) |
| Passed · Local | Multiple, malformed or long addresses, text beside address | No extraction, exactly one syntactically valid answer required. | [email is one entire private answer](implementation/tests/policy.test.ts#L6) |
| Passed · Local | Secret in URL, invalid destination, bad wait, extra recipient, oversized values | Reject settings or opaque IDs before persistence. | [reject misconfiguration and untrusted identifiers](implementation/tests/policy.test.ts#L19) |
| Passed · PostgreSQL | 100 concurrent deliveries, competing comments, stale editor and new recipe | One trigger, one open slot and stable copy and destination. Stale update fails. | [storm, overlap and pinned revision](implementation/tests/workflow.test.ts#L9) |
| Passed · PostgreSQL | Delayed overlap and a recent second prompt | Ignore comment from the occupied interval. Require an explicit reply when prompts compete. | [delayed overlapping comment and ambiguous plain DM cannot reach a new run](implementation/tests/recovery.test.ts#L141) |
| Passed · PostgreSQL | Old lease or simultaneous authorizations | Higher fence wins. One budget reservation for two workers in a pacing interval. | [two workers fence stale leases and reserve one account budget](implementation/tests/workflow.test.ts#L33) |
| Passed · PostgreSQL | DM beats receipt, reconnect, repeated receipt | No link before evidence. Correct early fact wins despite an unrelated reference. | [early DM survives reconnect and concurrent receipt replay](implementation/tests/workflow.test.ts#L50) |
| Passed · PostgreSQL | Echo, stale comment, public email, wrong person, bad reference, future or old time, simultaneous DMs | No raw inbound email in inbox. Only one qualifying answer advances. | [invalid, unrelated and stale messages never release a link](implementation/tests/workflow.test.ts#L65) |
| Passed · PostgreSQL | No quoted message | Timestamp tie is insufficient. Strictly later eligible DM advances. | [plain DM strictly after confirmed prompt](implementation/tests/workflow.test.ts#L90) |
| Passed · PostgreSQL | Recipient mismatch and superseded attempt | Quarantine the mismatch. A previous attempt's result and parked fact cannot advance the replacement. | [wrong recipient, rejected attempt and stale evidence](implementation/tests/workflow.test.ts#L99) |
| Passed · PostgreSQL | Same provider IDs on another account, wrong tenant | Reject scope switch. No cross-account lookup or recipient selection. | [trusted scope rejects reassignment and isolates matching IDs](implementation/tests/workflow.test.ts#L112) |
| Passed · PostgreSQL | STOP while claimed | Suppress future triggers, cancel claim and deny authorization. | [STOP before authorization and replay after suppression](implementation/tests/workflow.test.ts#L127) |
| Passed · PostgreSQL | Kill after authorization | Record acceptance without starting the wait. Publishing cannot reactivate the connection. | [revocation in flight audits receipt without advancing](implementation/tests/workflow.test.ts#L137) |
| Passed · PostgreSQL | Concurrent worker plus STOP during call | No second send. Already authorized work may finish. | [two workers at a sender barrier, then STOP](implementation/tests/recovery.test.ts#L84) |
| Passed · PostgreSQL | Abort on intent insert, replay after commit | Roll back admission and run together. Reconnect and replay leave one effect. | [crash before commit rolls back inbox and run, lost intake ACK deduplicates](implementation/tests/recovery.test.ts#L9) |
| Passed · PostgreSQL | Actual process exit before transport | Fail an unhanded authorization. No reauthorization. | [worker process exits after durable authorization](implementation/tests/recovery.test.ts#L211) |
| Passed · PostgreSQL | Provider accepted, database receipt write aborts | Roll back transition. Recover via same evidence after sweep without another call. | [receipt commit failure never replays a provider call](implementation/tests/recovery.test.ts#L161) |
| Passed · PostgreSQL | Throw containing sensitive text | Hold unknown, omit exception text from evidence. | [no automatic send after ambiguous exception](implementation/tests/recovery.test.ts#L248) |
| Passed · PostgreSQL | Late confirmation after expiration | Audit the acceptance. No resurrection. | [abandoned sending lease is unknown and late receipt after expiry is audit only](implementation/tests/recovery.test.ts#L29) |
| Passed · PostgreSQL | Throttle, repeated rejection | Honor shared cooldown, allow other accounts and stop after three distinct attempts. | [hot account throttle allows another tenant and caps attempts](implementation/tests/recovery.test.ts#L45) |
| Passed · PostgreSQL | Hot backlog remains eligible | Least recently claimed quiet account gets a turn. | [ready quiet account wins while hot backlog is still eligible](implementation/tests/recovery.test.ts#L239) |
| Passed · PostgreSQL | Link goes stale between claim and authorization | Deadline is derived from inbound time. Reject expired authorization. | [link authorization cannot extend provider window](implementation/tests/recovery.test.ts#L72) |
| Passed · PostgreSQL | Timeout races DM | Stale timer cannot cancel a valid link. Expired wait produces no intent. | [DM and timeout serialize at the account lock in both orders](implementation/tests/recovery.test.ts#L106) |
| Passed · Local | Domain dependencies | No clock, I/O or infrastructure import in the transition module. | [domain has no infrastructure dependencies](implementation/tests/domain.test.ts#L7) |
| Passed · Local | Stale or forged transition | Reject wrong phase and terminal state changes. | [only the current phase can accept its evidence](implementation/tests/domain.test.ts#L13) |
| Passed · Local | Exact deadline and sender binding | Equal deadline loses. Link window cannot be extended. | [email eligibility enforces strict deadline and verified binding](implementation/tests/domain.test.ts#L26) |
| Passed · Local | URL inserted into early copy | Reject explicit HTTP(S) or www links in public or prompt copy. This is a limited guard, not a general content policy. | [customer copy cannot bypass the pricing gate with an embedded URL](implementation/tests/policy.test.ts#L34) |
| Passed · Local | Empty lines or absent trailing newline | 300 lines accepted, 301 rejected. | [lint counts physical lines including blanks](implementation/tests/lint.test.ts#L22) |
| Passed · Local | Code comments and directives | Reject comments in JS, TS, SQL and config fixtures. | [lint rejects comments and suppression directives](implementation/tests/lint.test.ts#L28) |
| Passed · Local | URL or markers in string literals | Accept valid quoted text. | [lint accepts URL and quoted comment markers](implementation/tests/lint.test.ts#L44) |
| Passed · Processes | Duplicate and competing first events, paused claimant | Three independent clients produce two inbox facts, one effect, one call and one acceptance. The revived claimant loses its fence. | [three processes deduplicate, fence a revived claimant and deliver through one HTTP provider](implementation/tests/process.test.ts#L57) |
| Passed · Processes | Kill after prompt acceptance and before receipt commit | Exactly two opening calls remain after recovery. Reordered results and a racing timeout permit one link. | [kill worker after provider acceptance, reconcile out of order and race timeout](implementation/tests/process.test.ts#L82) |
| Passed · Processes | Shared account cooldown | A fresh worker observes the hot account throttle. A quiet account still has one acceptance. | [different processes observe one shared cooldown and another account progresses](implementation/tests/process.test.ts#L140) |
| Passed · Processes | Kill after authorization before HTTP | Zero calls and acceptances. Missing handoff proves no HTTP request. Fail without retry. | [kill before handoff leaves zero calls and a definitive failure](implementation/tests/process.test.ts#L160) |
| Passed · HTTP fake | Forged receipt, attempt or recipient | Reject before admission. No inbox row is written. | [external events cannot forge internal evidence](implementation/tests/http.test.ts#L196) |
| Passed · HTTP fake | Event schema and conflicting identity | Explicit v1 and legacy unversioned events accepted. Reject v2 and report conflicts in person, timestamp or reference without changing the original decision. DM classification and echo changes are compared. Raw text changes within one class are deliberately not retained. | [unsupported event versions and conflicting redeliveries stay isolated](implementation/tests/http.test.ts#L212) |
| Passed · PostgreSQL | Injected SQLSTATE 40001 | Retry the complete settlement transaction. One transport invocation and one durable attempt. | [serialization failure while settling repeats only the database transaction](implementation/tests/transaction.test.ts#L9) |
| Passed · PostgreSQL | Injected SQLSTATE 40P01 | Stop after three transactions. A real lock cycle is not injected. | [deadlock retries stop after three transactions](implementation/tests/transaction.test.ts#L33) |
| Passed · PostgreSQL | Transaction starts early and obtains the lock late | Use clock_timestamp after the lock. The wait expires without a link. | [deadline clock is read after a blocking account lock](implementation/tests/transaction.test.ts#L44) |
| Passed · PostgreSQL | Rejected or unknown after acceptance | The attempt and the run retain their accepted progress. | [late rejection cannot downgrade a recorded acceptance](implementation/tests/transaction.test.ts#L70) |
| Passed · Local | SQL line comment starts with a URL | Reject a comment immediately adjacent to an identifier while preserving quoted URLs. | [lint detects SQL comments adjacent to URL text](implementation/tests/lint.test.ts#L55) |
| Passed · Local | Changed payload, wrong recipient and racing calls | Only an unaltered request can consume the handoff, once. | [sender binds request and consumes the transport permit once](implementation/tests/gate.test.ts#L23) |
| Passed · Local | Benchmark controls | Accept only the fixed local profiles. Reject endpoints or other worker counts. | [load plan accepts only bounded local profiles](implementation/tests/plan.test.ts#L5) |
| Passed · Local | Workload accounting | Verify exact schedule, duplicate and answer counts, hot account share and quantile rules without applying load. | [fixed load schedule counts bursts, duplicates, waiters and the hot account](implementation/tests/plan.test.ts#L17) |
| Passed · Local | Prior unknown delivery | Keep an ambiguous plain DM parked. An explicit reply to the current prompt can advance. | [an unresolved previous prompt requires an explicit reply](implementation/tests/workflow.test.ts#L147) |
| Passed · HTTP fake | STOP after authorization | Final handoff refuses the call. Zero provider requests or acceptances. | [sender rejects authorization overtaken by STOP](implementation/tests/gate.test.ts#L9) |
| Passed · HTTP fake | revocation after authorization | Final handoff refuses the call. Zero provider requests or acceptances. | [sender rejects authorization overtaken by revocation](implementation/tests/gate.test.ts#L9) |
| Passed · HTTP fake | expiry after authorization | Final handoff refuses the call. Zero provider requests or acceptances. | [sender rejects authorization overtaken by expiry](implementation/tests/gate.test.ts#L9) |
| Passed · HTTP fake | lease after authorization | Final handoff refuses the call. Zero provider requests or acceptances. | [sender rejects authorization overtaken by lease](implementation/tests/gate.test.ts#L9) |
| Passed · PostgreSQL | Within-window prompt, evidence after cutoff | A 120-second reconciliation grace accepts evidence of timely acceptance without reopening dispatch. | [prompt handed off in time can reconcile during a bounded grace period](implementation/tests/evidence.test.ts#L9) |
| Passed · PostgreSQL | Conflicting STOP on an existing message ID | The original decision stays fixed. The same sender is suppressed even on conflicting replay. | [a same-person conflicting STOP still suppresses future delivery](implementation/tests/evidence.test.ts#L29) |
| Passed · PostgreSQL | One account has more than 100 expired runs | Oldest deadlines are processed first. The next scan drains the remainder. | [bounded sweep chooses the oldest deadline within an account](implementation/tests/evidence.test.ts#L41) |
| Passed · PostgreSQL | Two overdue accounts, batch size one | The older deadline wins and the second pass makes progress. | [one account cannot monopolize a bounded timer batch](implementation/tests/evidence.test.ts#L51) |
| Passed · Local | Forged internal evidence | An attempt ID alone, another account or a wrong permit cannot authorize transport or advance the run. Digests stay in SQL and permits never reach the HTTP payload or logs. | [attempt ID alone cannot forge transport or settlement](implementation/tests/gate.test.ts#L36) |
| Passed · Local | Incomplete benchmark drain | The short profile requires all expected ACKs, both terminal cohorts and zero outstanding actions. | [short profile requires both expirations and completions before drain](implementation/tests/plan.test.ts#L28) |
| Passed · PostgreSQL | Old inbox and lost migration ACK | A second offline pass keeps the key and original result. Reject a conflicting digest or dangling reference. | [offline migration backfills legacy events twice without changing decisions](implementation/tests/backfill.test.ts#L8) |
| Passed · PostgreSQL | History compacted, duplicate on two accounts | Return the original HTTP result without work. The other account still owns an independent key. | [history removal preserves HTTP verdict and scope without another action](implementation/tests/retention.test.ts#L19) |
| Passed · PostgreSQL | Future, boundary and watermark | Reject a new input at age 24 h, after a clock rollback or ahead of the primary. A corrected timestamp can still be admitted. | [invalid and stale timestamps cannot poison admission or bypass retirement](implementation/tests/retention.test.ts#L41) |
| Passed · PostgreSQL | Retired source | An exact redelivery after retirement cannot create new history or work. Simulate a rewound clock against the committed watermark. | [retirement rejects an exact late duplicate even after clock rollback](implementation/tests/retention.test.ts#L54) |
| Passed · PostgreSQL | Replay horizon unavailable | Keep keys, block intake and the outstanding sender, accept suppression. | [unconfirmed replay bounds disable admission dispatch and pruning but allow STOP](implementation/tests/retention.test.ts#L72) |
| Passed · PostgreSQL | Open wait or unresolved receipt | A parked DM and origin survive even when a closed run has an uncertain send. Late proof permits cleanup. | [open runs parked replies and unresolved sends hold both ledgers](implementation/tests/retention.test.ts#L90) |
| Passed · PostgreSQL | Cleanup rollback and intake race | Invalidate a deletion, reconnect and queue both writers behind the account lock. Limit the batch to one, observe lag, preserve both keys. | [bounded maintenance survives rollback and concurrent intake on restart](implementation/tests/retention.test.ts#L110) |
| Passed · PostgreSQL | Timestamp rejected at ingress | Return 422 without an admission record for unknown stale or future IDs. | [stale HTTP input is rejected without an acknowledgment or key](implementation/tests/retention.test.ts#L161) |
| Passed · PostgreSQL | Parked becomes consumed | Retain the initial HTTP decision after cleanup and still enforce sender identity on conflicting STOP. | [parked outcome remains immutable after consumption and history pruning](implementation/tests/retention.test.ts#L170) |
| Passed · PostgreSQL | Ready in backup, accepted afterward | A fresh cluster restores the data and resets the contract in one transaction. No second call or new intake. | [quarantined snapshot cannot repeat a send accepted after the backup](implementation/tests/restore.test.ts#L10) |
| Passed · PostgreSQL | History growth | Check heap, index and total bytes on 10,000 rows. The due lookup uses its index and one pass clears 100 history rows. | [bounded storage fixture reports both heaps indexes and the overdue queue](implementation/tests/storage.test.ts#L5) |
| Passed · Local | Generator falling behind | Count omissions, repeated IDs and launch skew independently of ACK success. | [generator detects missing repeated and delayed launches](implementation/tests/plan.test.ts#L35) |
| Passed · PostgreSQL | Restore with a sending attempt | An old permit cannot settle an attempt in quarantine. No new effect. | [a permit from before the snapshot cannot settle during quarantine](implementation/tests/restore.test.ts#L32) |
| Passed · PostgreSQL | Driver wiring | Two comments without a burst. Four ACKs, five accepted calls, one completion and one expiry. | [driver smoke checks one reply one expiry and a duplicate without a burst](implementation/tests/probe.test.ts#L4) |
| Passed · PostgreSQL | Sweep before or after a fresh comment | Both orders admit exactly one new run after logical expiry. | [a comment after expiry starts the same run before or after the sweep](implementation/tests/retention.test.ts#L191) |
| Passed · PostgreSQL | Comment exactly at expiry | A delayed input on the boundary still overlaps the previous run. | [a delayed comment on the expiry boundary cannot open a new run](implementation/tests/retention.test.ts#L209) |
| Passed · PostgreSQL | Replay horizon | A second migration after history cleanup preserves a younger key. Retired events cannot restart. | [both sides of the replay horizon survive cleanup and another migration](implementation/tests/backfill.test.ts#L31) |
| Passed · Local | Identity on replay | Keep a different sender active and leave suppressions untouched. | [a conflicting STOP cannot suppress another active person](implementation/tests/retention.test.ts#L219) |
| Passed · Local | Identity on replay | Resolve the scoped author from the committed run even after a duplicate and restart. | [a restarted loopback provider resolves the committed comment author](implementation/tests/retention.test.ts#L230) |
| Passed · Local | Session isolation | Reject mixed session credentials, foreign origins, unknown samples and recipient overrides. | [browser sessions reject cross-origin requests identity injection and unknown samples](implementation/tests/browser.test.ts#L33) |
| Passed · Local | Session isolation | Separate clusters and sinks keep each reviewer independent through replay, receipt loss and reset. | [two isolated reviewers can drive duplicate early and lost receipt paths](implementation/tests/browser.test.ts#L55) |
| Passed · Local | Session isolation | Limit the number of commands. Remove expired sessions and their clusters. | [browser TTL cleanup and rate budgets are enforced](implementation/tests/browser.test.ts#L90) |
| Passed · Local | Refused handoff | An explicit refusal before handoff cannot hold history after STOP. | [a refused handoff after STOP does not pin history forever](implementation/tests/retention.test.ts#L245) |
| Passed · Local | Browser files | Reject hidden browser comments. Ignore literal URL text in CSS strings. | [browser assets reject hidden comments and allow URLs in quoted CSS](implementation/tests/lint.test.ts#L61) |
| Passed · Local | Recognition | Only exact text and approved aliases create work. Negation and substrings cannot trigger the pricing recipe. | [explicit variants require opt-in and never match substrings or negation](implementation/tests/keyword.test.ts#L9) |
| Passed · Local | Recognition | A close match may show a hint. No run or effect starts. | [uncertain keyword yields a hint without any send or run](implementation/tests/keyword.test.ts#L42) |
| Passed · Local | Recognition | STOP closes the run. A malformed email leaves the wait open. | [STOP overrides variants and malformed addresses remain uncorrected](implementation/tests/keyword.test.ts#L55) |
| Passed · Local | Resource budget | Limit each cluster to 16 MiB of shared buffers and 24 connections. | [temporary clusters bound PostgreSQL memory and connection slots](implementation/tests/storage.test.ts#L24) |
| Passed · Local | Incorrect route | Check the exact account, origin, step and recipient of each accepted action. | [driver checks every account step and recipient even with matching totals](implementation/tests/plan.test.ts#L52) |
| Passed · Local | Settlement and opt-out | Ignore an acceptance before the handoff transaction commits. | [an authorized permit cannot prove acceptance before handoff](implementation/tests/gate.test.ts#L69) |
| Passed · Local | Settlement and opt-out | Store the suppression even if the account is disabled. | [disabled accounts still store opt-outs](implementation/tests/gate.test.ts#L78) |
| Passed · Local | Session isolation | An expired session cannot return its previous token during a command. | [opening with an expired busy cookie never returns the previous token](implementation/tests/browser.test.ts#L103) |
| Passed · Local | Session isolation | Limit all requests and valid operations separately. | [bad commands use the abuse limit without reducing the valid operation budget](implementation/tests/browser.test.ts#L115) |
| Passed · Local | Wait deadline | Require both the reply and prompt acceptance before wait expiry. | [a parked reply cannot advance when the prompt receipt arrives after wait expiry](implementation/tests/evidence.test.ts#L67) |
| Passed · Local | Handoff commit | Abort before handoff. No HTTP call or permanent unknown remains. | [failure before the handoff commit cannot leave a permanent unknown](implementation/tests/recovery.test.ts#L264) |
| Passed · Local | Settlement and opt-out | Ignore premature retries. Honor a confirmed account pause beyond the run deadline. | [only a rejection after handoff can pause other work past this deadline](implementation/tests/gate.test.ts#L84) |
| Passed · Local | Session isolation | Limit all session opens, including page renewals. | [open has a global request budget even with a valid cookie](implementation/tests/browser.test.ts#L127) |
| Passed · Local | Session isolation | Invalidate the timed-out command and release its slot. | [a slow play invalidates its own session and frees the slot](implementation/tests/browser.test.ts#L138) |
| Passed · Local | Session isolation | Return time left without extending the session. | [the client can schedule expiry from the remaining session lifetime](implementation/tests/browser.test.ts#L161) |
| Passed · Local | Session isolation | Wait for cancellation before closing the session resources. | [timeout waits for command cancellation before closing its resources](implementation/tests/browser.test.ts#L172) |
| Passed · Local | Session isolation | Limit each network source without trusting direct forwarding headers. | [one client cannot take all slots or exhaust the global open budget](implementation/tests/browser.test.ts#L209) |
| Passed · Processes | STOP after claim | Cancel before authorization. Expiring the lease cannot advance the fence. Zero attempts, calls, acceptances or holds. Cleanup removes two inbox rows. | [claimed action is cancelled before authorization by STOP](implementation/tests/process.test.ts#L178) |
| Passed · Processes | Disable after claim | Close as killed and cancel the claim. No reclaim, attempt, call, acceptance or hold. Cleanup removes one inbox row. | [claimed action is cancelled before authorization by kill](implementation/tests/process.test.ts#L178) |
| Passed · HTML | Keyboard access and announcements | One atomic status and two named, focusable histories. Actual screen reader speech still needs a listening test. | [one live status and two labelled keyboard histories explain the public step](implementation/tests/browser.test.ts#L231) |
| Passed · Local | Session routed to a different instance | Reject the session. Each instance admits its own visitors and enforces a separate budget. | [web instances have separate session maps and open budgets](implementation/tests/browser.test.ts#L251) |
| Passed · Local | Public copy before the private attempt | Show the public reply first, without claiming a send. Expect two acceptances and wait. | [the public reply precedes the prompt without claiming a completed send](implementation/tests/browser.test.ts#L270) |
| Passed · PostgreSQL | Conflicting settings | Reject duplicate aliases and unsupported rules. A replay starts no second run. | [publishing rejects duplicate aliases and unsupported routing fields](implementation/tests/decisions.test.ts#L10) |
| Passed · PostgreSQL | Support view | Show an unknown prompt and parked reply. Exclude private values and deny another tenant or account. | [history scopes the run and separates unknown from acceptance without private fields](implementation/tests/decisions.test.ts#L23) |
| Passed · PostgreSQL | Hot account at quota | The quiet account sends while two hot runs expire. No retry after expiry. | [a quiet account sends while a hot account waits past its deadline](implementation/tests/decisions.test.ts#L57) |
| Passed · PostgreSQL | Change the link | The run uses the version it started with. | [waiting run keeps its original link subject to edit](implementation/tests/decisions.test.ts#L82) |
| Passed · PostgreSQL | Change the link then STOP | The worker makes no link call. | [waiting run keeps its original link subject to STOP](implementation/tests/decisions.test.ts#L82) |
| Passed · PostgreSQL | Change the link then revoke access | The worker makes no link call. | [waiting run keeps its original link subject to disable](implementation/tests/decisions.test.ts#L82) |
| Passed · Simulator | Customer typo (`Pricng`) | A hint creates no effect. A new comment with variants enabled starts the run. STOP closes it. | [Pricng requires an explicit new comment with variants enabled](implementation/tests/keyword.test.ts#L66) |
| Passed · Local | Stop before receipt | Drain the matching receipt once before exit. | [IPC drains one accepted call with stop first](implementation/tests/ipc.test.ts#L46) |
| Passed · Local | Receipt before stop | Preserve one acceptance and close the worker. | [IPC drains one accepted call with result first](implementation/tests/ipc.test.ts#L46) |
| Passed · Local | Stale receipt | Ignore another phase and another attempt. | [IPC drains one accepted call with stale first](implementation/tests/ipc.test.ts#L46) |
| Passed · Local | Missing receipt | Fail the worker. Sweep the handoff to UNKNOWN without retry. | [IPC fails closed on missing after handoff](implementation/tests/ipc.test.ts#L66) |
| Passed · Local | IPC disconnect | Exit with failure. One acceptance remains uncertain. | [IPC fails closed on disconnect after handoff](implementation/tests/ipc.test.ts#L66) |
| Passed · Local | Shared cooldown | Respect the longer delay. Use backoff for a missing or invalid header. | [confirmed 429 honors seconds and HTTP dates without shortening the account pause](implementation/tests/quota.test.ts#L9) |
| Passed · Local | Rejection without proof | No blind retry. STOP cancels a pending retry. | [an unproven 429 stays unknown and STOP cancels a confirmed retry](implementation/tests/quota.test.ts#L38) |
| Passed · Local | Concurrent quota use | Only one authorization, call and acceptance. | [two blocked authorizations compete for the last account slot](implementation/tests/quota.test.ts#L58) |
| Passed · Local | Replay order | Reveal the conversation in order and keep the original record. | [recorded steps reveal only the messages available at each decision](implementation/tests/walkthrough.test.ts#L9) |
| Passed · Local | Receipt ordering | Separate duplicate, early and lost paths. One link follows proof. | [receipt replay shows a parked reply or lost proof before one link](implementation/tests/walkthrough.test.ts#L37) |
| Passed · Local | Walkthrough controls | Expose steps, pause and reduced motion. | [walkthrough provides a labelled map and motion controls](implementation/tests/walkthrough.test.ts#L66) |
| Passed · PostgreSQL | Account changes during admission | Reject the original scope mismatch. No event, effect, call or acceptance. | [reusing an account object cannot authorize another tenant's comment](implementation/tests/scope.test.ts#L30) |
| Passed · PostgreSQL | Another account has the expected version | Reject the edit and keep all three existing revisions. | [publication compares the original account version](implementation/tests/scope.test.ts#L45) |
| Passed · PostgreSQL | Account changes during revocation | Disable only the original account and close its run. | [revocation keeps the account locked at entry](implementation/tests/scope.test.ts#L55) |
| Passed · PostgreSQL | Account changes during cleanup | Delete only the original account's due history. | [cleanup cannot switch accounts while waiting for a lock](implementation/tests/scope.test.ts#L75) |
| Passed · PostgreSQL | Claim changes during authorization | Only the original effect enters the sending state. | [a reassigned claim cannot redirect a pending authorization](implementation/tests/scope.test.ts#L88) |
| Passed · PostgreSQL | Request changes during handoff | Record the handoff on the original attempt. | [handoff retains the original attempt during lock contention](implementation/tests/scope.test.ts#L105) |
| Passed · HTTP fake | Caller reuses the adapter's account object | One call and one acceptance for the original account. | [a loopback adapter keeps its initial account](implementation/tests/scope.test.ts#L124) |
| Passed · Local | Private text and cross-account keys | Remove DM text and use distinct keys for each tenant, account and person. | [Kafka keys isolate tenants and people and private answers omit text](implementation/tests/kafka.test.ts#L10) |
| Passed · PostgreSQL | Receipt without a fact | A failed insert aborts settlement. Reuse evidence without another send. Invalid keys and versions produce only rejection metadata. | [outbox insertion rolls back with settlement and only a verified receipt emits a fact](implementation/tests/kafka.test.ts#L20) |
| Passed · Browser model | Offset order and no speculative fact | Show the offset after the decision. Do not publish an unconfirmed step. | [Kafka illustration follows committed decisions and never projects a lost prompt or STOP](implementation/tests/walkthrough.test.ts#L77) |
| Passed · KRaft profile | Consumer crash, rebalance, lost prompt receipt and relay replay | A replay keeps one command per step. Two groups each read four facts with three IDs. A second visitor completes without faults. | [KRaft group restart, rebalance, HTTP loss, relay recovery and analytics replay](implementation/tests/kafka.profile.ts#L29) |
| Proposed | Mixed-version rolling restart | Stop claiming on SIGTERM, drain bounded calls, keep old readers compatible before emitting v2. Isolate unknown schemas. | Same-version process termination tested, no orchestrator or mixed binaries |
| Partial · direct API | Instagram replies | The public reply matched. Instagram denied the private reply. Webhooks, delivery and reconciliation remain unverified. | [HTTP record](docs/evidence.md#instagram-api-check) from a separate account check |
| Unverified | Failover and resumption | Reconcile accepted sends against independent evidence before dispatch. | Local snapshot quarantine only, no replica or automated recovery |
| Unverified | Large backlog | Measure lock waits, due scans and account fairness under load. | No sustained traffic or production volume |

## Process and transaction drills

Run `node --test --test-name-pattern="claimed action" tests/process.test.ts` from `implementation/`. The child reports a committed claim over IPC and waits. The parent commits STOP for the participant or disables the connection. Both paths call [closeRun](implementation/src/db.ts#L45) under the account lock. It cancels ready and claimed effects in the closing transaction. The child then resumes authorization on its own database session. The test forces the lease into the past, sweeps, tries a replacement worker and forces the history check due. The replay keys survive cleanup.

The [child process](implementation/tests/process.ts) opens its own pool and reports its PostgreSQL backend PID before the parent releases the barrier. The parent forwards requests to a shared HTTP simulator over loopback. It can kill the child before the request or withhold the receipt after acceptance. Both leave an open attempt until the lease expires. Only a missing handoff proves the sender made no request.

The load worker allows three seconds for shutdown. It waits up to two seconds for a result that matches the current attempt. A missing result makes the worker exit with an error. These tests run on one machine.

Writers lock the account before changing runs or effects. On SQLSTATE 40001 or 40P01, the database helper retries the full transaction up to twice with short randomized delays. Retries exclude the HTTP call. If the database connection fails during commit, check the durable key before recovery. Never repeat a possible send.

## Where the tests stop

- **Kafka.** The [KRaft profile](implementation/README.md#run-the-kafka-profile) uses one broker and one trusted connection. It tests a consumer failure and restart in one process. It does not exercise broker failover, access controls, retention loss or a multi-account router.
- **Live provider.** Only the simulator supplies the `noEffect` flag used in the retry tests. Verify account permissions, identity mapping and the provider’s receipt and retry rules before enabling sends.
- **Authorization gap.** The sender blocks a revoked, expired, stale or altered request at its one-use handoff. There is still a gap between that final commit and the external side effect. Revocation after handoff cannot guarantee cancellation. An independently deployed sender would need to enforce this same contract.
- **Durability.** Tests restart clients and a worker and quarantine a logical snapshot in a second disposable cluster. They do not simulate replica lag, point-in-time restore, out-of-disk or a network partition of PostgreSQL. Stop dispatch on restore and compare the ledger with independent provider evidence before resuming.
- **Privacy.** No raw email from inbound text is needed. Opaque participant IDs still require access and retention controls. Stored templates are trusted customer configuration. Add content moderation and redaction rules for customer-supplied copy before rollout. No lead export, full trace audit or database row security is demonstrated.
- **Scale.** Each account serializes work. Revocation cancels every open run in one transaction. Profile large backlogs and bound cancellation work before rollout. The fairness tests check claim order without a latency guarantee.
- **Operator policy.** Check for unresolved attempts before allowing replay after restoration. There is no manual retry button. The retention fixture uses a synthetic contract. Validate real redelivery guarantees and define separate archival rules for runs, attempts and suppressions before enabling production.

### Short incident playbook

These proposed incident thresholds apply to a pilot. Exclude sleeping waits and intentionally delayed retries from the ready backlog.

| Trigger | First action | Resume when |
|---|---|---|
| Oldest ready work >60 s for 5 min or timer lag >60 s | Check DB saturation, stale claims and per-provider throttling. Protect time-critical messages. | Oldest age trends down, deadlines remain safe, provider budget is available. |
| Unknown sends >1% over 10 min with at least 100 attempts | Pause the affected action type or account. Review attempt IDs and authoritative receipts. Even one unknown stays quarantined. | Determine whether any request can be proven safe. Canary before restoring traffic. |
| Any cross-tenant delivery or sensitive canary outside its allowed boundary | Halt affected dispatch, restrict access to evidence and notify the security owner. | Identify affected scope, remediate, rerun isolation and redaction tests, approve a limited restart. |


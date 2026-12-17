# Corner cases

[Overview](README.md) · [All failure drills](REVIEW.md) · [Run the checks](realisation/README.md)

Each checked item links to a test with synthetic events.

- [x] [Near miss or negative comment](realisation/tests/keyword.test.ts) leaves the outbox empty. A hint cannot start a run.
- [x] [Duplicate or competing comment](realisation/tests/workflow.test.ts#L9) creates one run with one pinned recipe.
- [x] [Another account](realisation/tests/workflow.test.ts#L112) or [a different sender](realisation/tests/workflow.test.ts#L65) cannot release the link.
- [x] [Reusing an account object](realisation/tests/scope.test.ts) cannot redirect a pending operation to another tenant.
- [x] [Early reply](REVIEW.md#early-reply-race) waits for proof tied to the original attempt.
- [x] [Lost receipt](realisation/tests/http.test.ts#L167) blocks automatic resend.
- [x] [STOP or disconnection after claim](realisation/tests/process.test.ts#L178) cancels work even after lease expiry. The simulator receives no calls.
- [x] [Reply at expiry](realisation/tests/recovery.test.ts#L106) cannot renew the wait.
- [x] [Replay after cleanup](realisation/tests/retention.test.ts#L19) returns the stored decision.
- [x] [A different web instance](realisation/tests/browser.test.ts#L251) rejects the session and has a separate opening budget.
- [x] [Customer typo](realisation/tests/keyword.test.ts#L66) shows a hint for `Pricng`. After approval, only a new comment can start a run.
- [x] [Duplicate aliases or unsupported rules](realisation/tests/decisions.test.ts#L10) fail before publication.
- [x] [Run history](realisation/tests/decisions.test.ts#L23) separates acceptance from uncertainty and excludes private fields.
- [x] [A throttled account](realisation/tests/decisions.test.ts#L57) cannot block a quiet account or extend its own deadline.
- [x] [A link edit during a wait](realisation/tests/decisions.test.ts#L82) preserves the original version. STOP and disconnection still prevent the send.
- [x] [A worker shutdown or IPC disconnect](realisation/tests/ipc.test.ts) cannot replace a receipt.
- [x] [Concurrent authorizations and Retry-After](realisation/tests/quota.test.ts) respect the account budget. Retries stop at [three attempts](realisation/tests/recovery.test.ts#L45) or [the deadline](realisation/tests/gate.test.ts#L84).
- [x] [Recorded steps](realisation/tests/walkthrough.test.ts) show early replies and missing receipts before the link.
- [x] A [consumer restart](realisation/tests/kafka.profile.ts) after admission repeats the event without another send command.
- [x] A [relay failure](docs/evidence.md#local-kafka-check) repeats an acceptance fact. Readers count one event ID once.
- [x] A [failed fact insert](realisation/tests/kafka.test.ts) rolls back settlement. Recovery uses the same receipt.

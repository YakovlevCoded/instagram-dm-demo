# Instagram DM Demo

A visitor comments `pricing` on an Instagram post. The shop replies in public, then asks for an email address by direct message (DM). Only a valid address from that visitor unlocks the private pricing link.

**[Try the interactive demo](https://blotato-leo-demo.netlify.app/)** · Select **Play walkthrough**. The simulator never contacts Instagram.

**My contribution** · I set the conditions for each send. I required a transactional outbox and tests with competing workers. I chose Kafka for independent replay, assuming the team already runs a shared service. For typos like `Pricng`, I required the shop to approve each spelling before it can trigger a reply.

**[AI assistance](AI-USAGE.md)** · ChatGPT helped with the design. Codex and DeepSeek Flash wrote and reviewed code and tests. Codex wrote the docs and ran the tests and benchmarks.

## Architecture

![The worker sends outside PostgreSQL. A relay publishes accepted steps from the transactional outbox.](docs/architecture.png)

The [consumer](realisation/src/kafka.ts) saves the inbox decision, run state and any new command in one transaction. It commits the Kafka offset next. A replay finds the original decision and adds no duplicate to `effects`.

The worker checks the account, recipient, deadline and quota before the HTTP call. PostgreSQL commits each acceptance receipt and its [outbox entry](realisation/migrations/003_facts.sql) together. If the relay publishes a fact twice, analytics and audit count it once. Neither sends DMs.

The [assignment](docs/specification.md) leaves the company’s stack open. The browser illustrates Kafka. The [local KRaft profile](realisation/README.md#run-the-kafka-profile) runs a real broker.

[Diagram source](docs/architecture.mmd) · [Design decisions](docs/decisions.md) · [Evidence](docs/evidence.md) · [Run locally](realisation/README.md)

## What can go wrong?

- **A busy account.** One [account lock](docs/decisions.md#adr-2-serialize-transitions-per-account) protects the quota but limits throughput on popular posts.
- **A missed request.** Try **Customer typo**, then **Allow variants**. The [new rule](docs/decisions.md#adr-7-recognize-the-comment-before-starting-a-run) won’t answer the original comment.
- **An early reply.** The worker requests a DM by comment ID only after the provider accepts the public reply. An [early answer](REVIEW.md#early-reply-race) waits for a receipt that confirms the recipient on that account.
- **A lost receipt.** After handoff, an uncertain attempt stays `UNKNOWN` until evidence resolves it. The worker never retries it automatically. The visitor may miss the link.

## Verification checklist

- [x] Lint, strict type checks, the build and [failure tests](CORNER-CASES.md) passed, including [cancellation](REVIEW.md#process-and-transaction-drills) and [restore](realisation/tests/restore.test.ts).
- [x] [Local Kafka tests](docs/evidence.md#local-kafka-check) covered restart, rebalance and relay replay without extra sends.
- [x] Two HTTPS sessions covered duplicates, early replies, lost receipts, recovery, STOP and reset. The server rejected a foreign origin.
- [x] Two GET requests confirmed one public reply in a [separate Instagram API check](docs/evidence.md#instagram-api-check).

## Scaling

The [local HTTP simulator](realisation/BENCHMARK.md#execution-record) recorded about **21 acceptances per second** without Kafka. More workers used more CPU with little gain. If the queue grows, [check quotas and database waits](docs/scaling.md) first.

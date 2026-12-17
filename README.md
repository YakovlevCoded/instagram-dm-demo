# Instagram DM Demo

A visitor comments `pricing` on an Instagram post. The shop replies in public, then asks for an email address by direct message (DM). Only a valid address from that visitor unlocks the private pricing link.

**[Try the interactive demo](https://blotato-leo-demo.netlify.app/)** · Select **Play walkthrough**. The simulator never contacts Instagram.

**My contribution** · I designed the initial architecture and reviewed the agents’ code and design proposals. I required a transactional outbox and tests for competing workers. I chose Kafka for independent replay, assuming the team already runs it. I also required shop approval for typos like `Pricng`.

**[AI assistance](AI-USAGE.md)** · I used Orca’s software development factory workflow. GPT-6.3 Astra helped design and review the architecture. DeepSeek V4.1 Flash implemented selected components and independently reviewed the initial design.

## Architecture

This resilient, event-driven architecture guards against lost events and duplicate sends while Kafka lets other services consume events independently.

**[Explore the architecture and delivery guarantees](ARCHITECTURE.md)**

```mermaid
---
config:
  flowchart:
    nodeSpacing: 20
    rankSpacing: 28
    padding: 6
---
flowchart TD
  accTitle: Message intake, HTTP send and independent event readers
  subgraph intake[Incoming messages]
    direction LR
    I("<b>Integration</b><br/>Verify sender"):::action --> K[Kafka input]:::bus --> C("<b>Consumer</b><br/>Check key"):::action
  end
  intake -->|Advance offset only<br/>after DB commit| pg
  subgraph pg[PostgreSQL]
    DB("<b>One commit</b><br/>Inbox + state<br/>+ command"):::store
    O["<b>Transactional Outbox Pattern</b><br/>One commit for<br/>receipt + event"]:::store
  end
  DB --> W("<b>Worker</b><br/>Claim command"):::action
  W --> H("External<br/>HTTP sender"):::action
  H --> D{Receipt?}:::store
  D -->|Missing| U("<b>UNKNOWN</b><br/>No automatic retry"):::warn
  D -->|Accepted| O
  O --> R("<b>Relay</b><br/>Publish event"):::action --> F[Kafka facts]:::bus
  F --> A(Analytics):::action
  F --> T(Audit):::action
  style intake fill:#f6f8fa,stroke:#a7b3c3,color:#324766
  style pg fill:#f6f8fa,stroke:#a7b3c3,color:#324766
  classDef bus fill:#edf0ff,stroke:#6976bd,color:#263570
  classDef action fill:#e3f6f0,stroke:#24826d,color:#0d5345
  classDef store fill:#e8f2fa,stroke:#32638a,color:#123a5b
  classDef warn fill:#fff2df,stroke:#b4701b,color:#7d4200
```

The [consumer](implementation/src/kafka.ts) saves the inbox decision, run state and any new command in one transaction. It then advances the Kafka offset. A replay adds no duplicate command to `effects`. The worker checks the recipient and deadline before calling the HTTP sender outside the transaction.

**Transactional Outbox Pattern** · PostgreSQL commits the acceptance receipt and its [`fact_outbox`](implementation/migrations/003_facts.sql) row together. The event survives a crash after commit, and readers use its stable ID to ignore duplicates.

The [assignment](docs/specification.md) leaves the company’s stack open. The browser illustrates Kafka. The [local KRaft profile](implementation/README.md#run-the-kafka-profile) runs a real broker.

[Diagram source](docs/architecture.mmd) · [Design decisions](docs/decisions.md) · [Evidence](docs/evidence.md) · [Run locally](implementation/README.md)

## Corner cases

✅ **Kafka replay** — A duplicate creates no second command.<br>
✅ **Competing workers** — Only one worker sends the reply.<br>
✅ **Typo** — `Pricng` triggers no reply without shop approval.<br>
✅ **Early reply** — A receipt must confirm the recipient.<br>
✅ **Lost acknowledgment** — `UNKNOWN` blocks automatic retries.<br>
✅ **STOP before authorization** — The pending send is canceled.<br>
✅ **Confirmed 429 rejection** — Retries honor `Retry-After`.

[All corner cases and tests](ARCHITECTURE.md#corner-cases) · [Early reply race](ARCHITECTURE.md#early-reply-race)

## Verification checklist

- [x] Lint, strict type checks, the build and 136 automated tests passed, including [cancellation](ARCHITECTURE.md#process-and-transaction-drills) and [restore](implementation/tests/restore.test.ts).
- [x] [Local Kafka tests](docs/evidence.md#local-kafka-check) passed with a real broker.
- [x] Two HTTPS sessions covered replay and recovery. The server rejected a foreign origin.
- [x] Two GET requests confirmed one public reply in a [separate Instagram API check](docs/evidence.md#instagram-api-check).

## Scaling

Each configuration completed 100 simulated sends in [one local HTTP run](implementation/BENCHMARK.md#execution-record) under five seconds, without Kafka or Instagram.

| Workers | Accepted/s | Input ACK p95 (ms) |
|---:|---:|---:|
| 1 | 21.11 | 36.49 |
| 2 | 21.72 | 35.04 |
| 4 | 20.64 | 31.57 |

Two workers improved throughput by 2.9%. Four workers delivered lower throughput than one and used 3.6× as much total worker CPU time. This workload didn’t justify more workers. Production capacity remains untested.

**Suggested pilot thresholds**

| Signal | Action |
|---|---|
| Oldest Kafka input >30 s for 5 min | Check partition skew and database waits. Add consumers up to the partition count. |
| Oldest eligible send >30 s for 5 min | Add one worker if primary utilization is below 65% and quota remains. Stop if throughput gains fall below 10%. |
| History or reports use >20% of primary DB time for 15 min | Index first, then consider a read replica for reads that tolerate lag. |
| Repeated reports exceed 2 s at p95 for 15 min | Evaluate a materialized view. |

[Capacity calculations and sharding](docs/scaling.md#scaling-signals)

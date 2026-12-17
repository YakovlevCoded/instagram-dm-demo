# How I used AI

<img src="docs/cloud.jpeg" width="165" alt="An old man raises his fist at a cloud">

*Man yells at agents in the cloud*

## My contribution

### Product and design

- [x] I designed the initial architecture and set the acceptance criteria for the [assignment](docs/specification.md#original-problem). Only a valid email from the same visitor can release the link. I kept the runnable prototype optional so reviewers could assess the design on its own.
- [x] I proposed normalizing comments so a typo would not cost the shop a customer. I used `Pricng` as the [test case](implementation/tests/keyword.test.ts#L66). It prompts a suggestion, and the shop decides which variants can trigger future replies.
- [x] I collected open-source examples and suggested Postiz. I asked the agents to [compare our design with working implementations](docs/decisions.md#what-to-reuse).
- [x] I weighed a PostgreSQL queue, a queue library and an event bus. I chose to [reuse Kafka](docs/decisions.md#adr-1-kafka-and-postgresql) if the team already runs it. Other services can then replay events independently.

### Reliability and review

- [x] I reviewed the agents’ code and design proposals by tracing what would happen if two workers claimed the same send. I required a [transactional outbox](implementation/migrations/003_facts.sql) so a crash cannot leave a committed acceptance without its event.
- [x] I specified [failure scenarios](ARCHITECTURE.md#invariants-and-evidence) for lock contention, duplicate events, early replies and lost acknowledgments. I also required checks for HTTP 429 and [account quotas](implementation/tests/quota.test.ts).
- [x] I organized the project skills and mapped each task to its [instructions and checks](AGENTS.md) in reading order. I required [tests before changes](.agent/rules/testing.md), [independent review](.agent/rules/review.md) by another agent and separate [checks for edge cases](.agent/rules/edge-cases.md).
- [x] I set a 300-line limit per handwritten file and ruled out code comments. I checked the code, docs and diagrams for readability.

### Demo and testing

- [x] I chose a demo without login. In the first version, I could see the counters change but couldn’t tell where events went. I asked the agents to rework the demo into a [step-by-step animation](implementation/README.md#try-the-interactive-demo) showing Kafka and the outbox, and to add a **Customer typo** scenario.
- [x] I set the scope for unit, integration and end-to-end tests. I requested a [real local broker](docs/evidence.md#local-kafka-check) to check restart and replay.
- [x] I requested [local runs with 1, 2 and 4 workers](implementation/BENCHMARK.md#execution-record) and [thresholds](docs/scaling.md#scaling-signals) for adding workers and deciding when to stop.
- [x] I connected my Instagram business account and authorized a [live check](docs/evidence.md#instagram-api-check) with myself as the only recipient. I reviewed the result and decided to stop at the confirmed public reply.

## What the agents did

I used Orca’s software development factory workflow. GPT-6.3 Astra in Codex helped research, refine and review my architecture. It wrote most of the implementation and tests, including the simulator and the later Kafka adapter, transactional outbox and local KRaft profile. Some early code came before its tests.

DeepSeek V4.1 Flash, through OpenCode Go, independently reviewed the initial architecture. It implemented validators, the matcher, the SQL scanner, replay cleanup and the history query, and wrote parts of the tests. Codex corrected and integrated those changes.

Flash reviewed masked code and found that shutdown could overwrite a pending receipt. Codex reproduced the race, matched replies to attempts, limited shutdown time and added [regression tests](implementation/tests/ipc.test.ts). Flash rechecked the fix for this interprocess communication (IPC) race. Codex also fixed an account switch when a caller reused an object and added [seven regression tests](implementation/tests/scope.test.ts).

Codex adapted Flash’s animation, published the [walkthrough](README.md) and checked it in Chrome. It built the project and ran the automated tests, local broker profile and benchmarks with synthetic inputs. It wrote the documentation, drew the diagrams and reviewed the release files. Production capacity remains unverified.

With my permission, an agent used Chrome to create a post and comment `pricing` on my account. The agent ran [direct API checks](docs/evidence.md#instagram-api-check) separately. They confirmed one public reply. Instagram denied the private message request. The agent did not retry.

## Sources

Codex checked the [specific code examples](docs/decisions.md#what-to-reuse) behind the design.

- Messaging examples came from [Postiz](https://github.com/gitroomhq/postiz-app), [InstaDM](https://github.com/wantedvikas/instadm) and [Chatwoot](https://github.com/chatwoot/chatwoot).
- [pg-boss](https://github.com/timgit/pg-boss), [River](https://github.com/riverqueue/river) and [Sentry](https://github.com/getsentry/sentry) informed the queue and transaction design.
- [Mastodon](https://github.com/mastodon/mastodon) and [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) informed the replay and replica checks.

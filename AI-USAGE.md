# How I used AI

<img src="docs/cloud.jpeg" width="165" alt="An old man raises his fist at a cloud">

*Man yells at agents in the cloud*

## My contribution

### Product and design

- [x] I turned the [assignment](docs/specification.md#original-problem) into a flow and acceptance criteria. Only a valid email from the same visitor can release the link. I kept the runnable prototype optional so reviewers could assess the design on its own.
- [x] I proposed normalizing comments so a typo would not cost the shop a customer. I used `Pricng` as the [test case](realisation/tests/keyword.test.ts#L66). It prompts a suggestion, and the shop decides which variants can trigger future replies.
- [x] I collected open-source examples and suggested Postiz. I asked the agents to [compare our design with working implementations](docs/decisions.md#what-to-reuse).
- [x] I weighed a PostgreSQL queue, a queue library and an event bus. I chose to [reuse Kafka](docs/decisions.md#adr-1-kafka-and-postgresql) if the team already runs it. Other services can then replay events independently.

### Reliability and review

- [x] At each design review, I checked what could happen if two workers claimed the same send. I required a [transactional outbox](realisation/migrations/003_facts.sql) so a crash cannot leave a committed acceptance without its event.
- [x] I specified [failure scenarios](REVIEW.md#invariants-and-evidence) for lock contention, duplicate events, early replies and lost acknowledgments. I also required checks for HTTP 429 and [account quotas](realisation/tests/quota.test.ts).
- [x] I organized the project skills and mapped each task to its [instructions and checks](AGENTS.md) in reading order. I required [tests before changes](.agent/rules/testing.md), [independent review](.agent/rules/review.md) by another agent and separate [checks for edge cases](.agent/rules/edge-cases.md).
- [x] I set a 300-line limit per handwritten file and ruled out code comments. I checked the code, docs and diagrams for readability.

### Demo and testing

- [x] I chose a demo without login. When I tried it, the counters did not explain where events went. I asked for a [step-by-step animation](realisation/README.md#try-the-interactive-demo) that shows Kafka and the outbox, plus a **Customer typo** scenario.
- [x] I set the scope for unit, integration and end-to-end tests. I requested a [real local broker](docs/evidence.md#local-kafka-check) to check restart and replay.
- [x] I requested [local runs with 1, 2 and 4 workers](realisation/BENCHMARK.md#execution-record) and [thresholds](docs/scaling.md#scaling-signals) for adding workers and deciding when to stop.
- [x] I connected my Instagram business account and authorized a [live check](docs/evidence.md#instagram-api-check) with myself as the only recipient. I reviewed the result and decided to stop at the confirmed public reply.

## What the agents did

ChatGPT and Codex helped research and design the workflow. Codex wrote most of the code and tests, including the simulator, Kafka adapter, transactional outbox and local KRaft profile. Some early code came before its tests.

DeepSeek V4.1 Flash through OpenCode Go drafted the validators, matcher, SQL scanner, replay cleanup, history query and parts of the tests. Codex corrected and integrated those drafts.

Flash reviewed masked code and found that shutdown could overwrite a pending receipt. Codex reproduced the race, matched replies to attempts, limited shutdown time and added [regression tests](realisation/tests/ipc.test.ts). Flash reviewed the fix. Codex also fixed an account switch when a caller reused an object and added [seven regression tests](realisation/tests/scope.test.ts).

Codex adapted Flash’s animation, published the [walkthrough](README.md) and checked it in Chrome. It ran the automated tests, the local broker profile and the workload benchmarks with synthetic inputs. It wrote the documentation, drew the diagrams and reviewed the release files. Production capacity remains unverified.

With my permission, an agent used Chrome to create a post and comment `pricing` on my account. The agent ran [direct API checks](docs/evidence.md#instagram-api-check) separately. They confirmed one public reply. Instagram denied the private message request. The agent did not retry.

## Sources

Codex checked the [specific code examples](docs/decisions.md#what-to-reuse) behind the design.

- Messaging examples came from [Postiz](https://github.com/gitroomhq/postiz-app), [InstaDM](https://github.com/wantedvikas/instadm) and [Chatwoot](https://github.com/chatwoot/chatwoot).
- [pg-boss](https://github.com/timgit/pg-boss), [River](https://github.com/riverqueue/river) and [Sentry](https://github.com/getsentry/sentry) informed the queue and transaction design.
- [Mastodon](https://github.com/mastodon/mastodon) and [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) informed the replay and replica checks.

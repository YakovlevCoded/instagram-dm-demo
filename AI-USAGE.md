# How I used AI

I set the scope and reviewed the work. I also asked AI to review the implementation independently.

## My contribution

- [x] I defined the problem, reviewed the architecture drafts and specified failure cases.
- [x] I collected open-source examples and shared them with the agents.
- [x] I organized the project skills, set the lint rules and reviewed the code for readability.
- [x] I set limits for tests on external services. I approved a bounded local test with a simulator.
- [x] I chose a demo without login and required explicit approval for spelling variants.
- [x] I tried the first demo. The chat and counters did not explain where each event went. I asked for a step-by-step diagram.

## Research and implementation

ChatGPT and Codex helped me find examples. Codex checked the links and source ranges in the [decision records](docs/decisions.md#what-to-reuse).

- [Postiz](https://github.com/gitroomhq/postiz-app), [InstaDM](https://github.com/wantedvikas/instadm) and [Chatwoot](https://github.com/chatwoot/chatwoot) informed the messaging examples.
- [pg-boss](https://github.com/timgit/pg-boss), [River](https://github.com/riverqueue/river) and [Sentry](https://github.com/getsentry/sentry) informed the transaction and queue examples.
- [Mastodon](https://github.com/mastodon/mastodon) and [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) informed the replay and replica checks.

ChatGPT and Codex helped draft the design. Codex wrote most of the workflow, simulator and tests. DeepSeek V4.1 Flash through OpenCode Go drafted validators, the matcher, the SQL scanner, replay cleanup, the history query and parts of the tests. Codex corrected and integrated the drafts. Some early code preceded its tests.

Flash reviewed masked sources and found a race in the test driver. A stop command could replace a pending receipt. Codex reproduced one accepted call with an unknown result and a successful process exit. Codex added [regression tests](realisation/tests/ipc.test.ts), matched replies to attempts and limited shutdown time. Flash reviewed that fix separately.

In a separate review, Codex reproduced an account switch when a caller reused an object during a database operation. It added [seven regression tests](realisation/tests/scope.test.ts) and fixed the local implementation to keep the original account throughout each operation.

Codex built and published the [walkthrough](README.md), adapted a packet animation from Flash and checked the hosted scenarios in Chrome. Codex also tested rate limits and the local workload, edited the English documentation and renamed the scenario to **Customer typo**. These checks used synthetic inputs. Production capacity remains unverified.

I chose the shared Kafka assumption for the main design. Codex wrote the Kafka adapter, acceptance outbox, KRaft fixture and tests. It ran the local broker profile and updated the static walkthrough on the existing site. The browser illustrates the Kafka steps without running a broker.

I entered the test comment on my own post in Chrome. Codex checked the supplied [API evidence](docs/evidence.md#instagram-api-check), updated the architecture diagrams and reviewed the release archive. The API requests ran separately from the workflow tests.

<details>
<summary>Man yells at agents in the cloud</summary>

~~~text
      .--------------------.
   .-(  Agents in the cloud  )-.
  (    We lost the receipt.     )
   '---------------------------'
                 |
       PLEASE DO NOT RETRY.
                 |
                me
~~~

</details>

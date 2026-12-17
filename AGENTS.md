# Working on the pricing workflow

## Reading order

1. Start with the [product overview and contract](README.md).
2. Find the original requirement in the [assignment](docs/specification.md#original-problem).
3. Read the relevant [design decision](docs/decisions.md). Use the [evidence index](docs/evidence.md) to find its tests and limits.
4. Follow the route for your task. Use other routes only when the change crosses their boundaries.

| Task | Guidance | Check |
|---|---|---|
| Design | [Decisions](docs/decisions.md#why-these-choices) | [Current workflow](ARCHITECTURE.md#workflow), [source](docs/architecture.mmd) and [event contract](docs/decisions.md#event-contract) |
| Implementation and tests | [Test first](.agent/rules/testing.md) | [Local setup](implementation/README.md#run-the-example) |
| Kafka | [Local KRaft](implementation/README.md#run-the-kafka-profile) | [Broker profile](implementation/tests/kafka.profile.ts) and [outbox tests](implementation/tests/kafka.test.ts) |
| Code review | [Review gate](.agent/rules/review.md) | [Failure matrix](ARCHITECTURE.md#invariants-and-evidence) |
| Delivery and security | [Security](.agent/rules/security.md), [adapter check](.agent/skills/adapter-check/SKILL.md) | [Handoff tests](implementation/tests/gate.test.ts) |
| Corner cases | [Edge cases](.agent/rules/edge-cases.md), [race review](.agent/skills/race-review/SKILL.md) | [Checklist](ARCHITECTURE.md#corner-cases), [process drills](ARCHITECTURE.md#process-and-transaction-drills) |
| Demo | [Walkthrough](implementation/README.md#try-the-interactive-demo) | [Replay](implementation/tests/walkthrough.test.ts), [sessions](implementation/tests/browser.test.ts) |
| Scaling | [Capacity model](docs/scaling.md) and [thresholds](docs/scaling.md#scaling-signals) | [Local protocol](implementation/BENCHMARK.md), [driver probe](implementation/tests/probe.test.ts) |
| Editing and AI disclosure | [Wording](docs/specification.md#why-the-demo-uses-different-wording) | Check links, [API evidence](docs/evidence.md#instagram-api-check) and [authorship](AI-USAGE.md). |

## Project rules

Keep the [failure matrix](ARCHITECTURE.md#invariants-and-evidence) and [corner cases](ARCHITECTURE.md#corner-cases) consistent with the tests. From `implementation/`, run `npm ci --ignore-scripts`, `npm run check` and `npm run demo` using the [setup guide](implementation/README.md). Run `npm run kafka` separately for broker changes. Keep all code, tests, dependencies and configuration inside that directory. Do not add code comments or suppression directives. Limit every handwritten file to 300 physical lines including blanks. Check files outside `implementation/` separately.

## Before a change

- State the customer-visible behavior, account boundary, invariant and one failure that could violate it. Name the affected files and a regression that would catch it.
- Review [race handling](.agent/skills/race-review/SKILL.md) when touching transitions, authorization or timers. Review [adapter safety](.agent/skills/adapter-check/SKILL.md) for identity, configuration and transport work.
- Preserve the integration boundary. No real credentials, external sends or shared test database. Never include message bodies, addresses or secrets in logs, traces or review prompts.

## Before handoff

- Inspect each change. Trace one replay, one ambiguous send and one cross-account input from admission through storage to the provider boundary.
- For concurrent behavior, use independent database sessions and an explicit barrier. Assert calls, accepted effects and committed state separately.
- Run the checks above, record failures and distinguish simulator evidence from production assumptions. Add a named test or list a gap for every new matrix row. Keep each Mermaid source beside its image.
- Report unresolved risks with severity, file and line, a concrete history and mitigation. Update the AI disclosure if authorship changes.

## How to review a change

1. Apply [test-first development](.agent/rules/testing.md) before implementing a new behavior.
2. Use [edge-case rules](.agent/rules/edge-cases.md) for state, retries, timing and concurrency.
3. Use [security rules](.agent/rules/security.md) for adapters, access, persistence and diagnostics.
4. Apply the [review gate](.agent/rules/review.md) before handoff.

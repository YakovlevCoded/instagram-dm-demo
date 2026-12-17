# Run Instagram DM Demo

[Architecture](../ARCHITECTURE.md) · [Race and failure tests](../ARCHITECTURE.md#invariants-and-evidence)

The [Kafka profile](#run-the-kafka-profile) runs the workflow with Apache Kafka, TypeScript, Node.js, Fastify and PostgreSQL. The browser and `npm run demo` use HTTP input without Kafka. Tests use separate database clients, a worker subprocess and a loopback HTTP server. The simulator has no connection to Instagram.

## Run the example

Open a shell in `implementation/`. On a private server, use a local account without root privileges. Keep the ports private. The simulator binds only to 127.0.0.1. You need no proxy or firewall changes.

Use Node.js 24, npm and PostgreSQL 16 server tools (`initdb` and `pg_ctl` on PATH) on macOS or Linux as a non-root user. Use a short writable path for the Unix socket. The full path to the temporary `.pg-*` directory must fit in 84 bytes. On macOS with Homebrew, install `postgresql@16` and add its `bin` directory to PATH. No running server, Docker, credentials or environment file required.

```sh
npm ci --ignore-scripts
npm run demo
npm run check
```

The demo starts an isolated database and a local Fastify server. It publishes the recipe and replays a comment. Expect `["public","prompt"]` with two acceptances. After the simulated DM, expect `["public","prompt","link"]` with three. The demo then exits. The link uses an example domain. Without the explicit fake switch, `node src/demo.ts` refuses to start.

Each database suite and demo creates a private `.pg-*` directory. It disables TCP and checks the data directory before it applies the schema. On normal exit, it stops the cluster and deletes the directory. An abrupt process kill can leave a disposable cluster behind. Inspect the directory and stop only its own server with `pg_ctl -D <that-directory>/data -m fast stop` before removal. Never point the tests at a shared database.

## Run the Kafka profile

Run the setup above first. Stop the interactive server before linting so the linter does not scan a temporary database. Install JDK 17 and set `JAVA_HOME` to its root. Use a directory without spaces for Kafka.

If you already have Apache Kafka 4.1.2, set `KAFKA_HOME` to the extracted distribution. Otherwise run these commands from `implementation/` in Bash or Zsh. They check the archive against the [Apache SHA-512 digest](https://downloads.apache.org/kafka/4.1.2/kafka_2.13-4.1.2.tgz.sha512) before extraction.

```sh
work=$(mktemp -d)
file=kafka_2.13-4.1.2.tgz
digest=78ac6e488b1071122f9608dfdb363f6fe50e1dbbc492347002c0398dfbf77e0d8caa5bf794c5937379721004dfe92025937d238b0faf4eb715529417fd43b491
curl -fSL "https://downloads.apache.org/kafka/4.1.2/$file" -o "$work/$file" &&
printf '%s  %s\n' "$digest" "$work/$file" | shasum -a 512 -c - &&
tar -xzf "$work/$file" -C "$work" &&
export KAFKA_HOME="$work/kafka_2.13-4.1.2"
```

Run `npm run kafka`. The [fixture](tests/kraft.ts) starts a new KRaft broker and controller on random loopback ports. It checks the cluster ID and advertised address. No Docker, existing cluster, account or credentials are necessary. The [profile](tests/kafka.profile.ts) creates a private database and adds [migration 003](migrations/003_facts.sql) after the two base migrations.

Expect one passing integration test and [five observations](../docs/evidence.md#local-kafka-check). The command fails if Kafka cannot start. Node.js 24 can report `TimeoutNegativeWarning` from the KafkaJS 2.2.4 request queue. Check the final test result. The fixture stops its broker and deletes its data on normal exit. You can reuse the extracted distribution.

The default `npm run check` includes the schema and outbox tests. It runs without a JVM. Run the broker profile separately. The lightweight modes omit migration 003, the relay and the Kafka consumers.

## Try the interactive demo

Run `npm run interactive` and open [the local demo](http://127.0.0.1:3417/). Select **Play walkthrough**. Several steps can describe one commit. The animation illustrates the Kafka route. This browser session uses no broker. Only the workflow and simulator results come from the local server. Replay and step controls make no requests.

Select **Customer typo**. Check that `Pricng` produces a hint and zero calls. Select **Allow variants** and press Enter in the field to submit a new comment. Try OK before the example address. The browser sends only predefined samples to the server.

Use Tab and Shift+Tab to move between controls and scrollable histories. Press Enter on **Lost ACK**. At the last step, select **Reconcile receipt**. After **Reset**, open **Try a sample** to test other replies. The status region announces the result. The timeline in **Technical details** shows the latest server result, even when you replay an earlier step.

### One browser server

Keep one instance of the browser demo. Each instance has its own session map, secret and request counters. A second instance cannot resume the session and can admit a separate set of visitors. A restart discards all sessions. Browser tabs that share a cookie can share the same simulation. Use separate profiles for isolation. Scaling the database worker pool does not change these limits.

The [browser adapter](web/server.ts) checks the exact origin, a host-only HTTP-only cookie and a separate request token. It stores a keyed digest of the source address. Each session lasts three minutes. The browser clears the view at expiry.

| Limit | Scope |
|---|---|
| 60 opens per fixed minute | One instance, including visits with an existing cookie |
| 12 opens per minute and two simultaneous sessions | One network source |
| Four sessions | One instance |
| 32 valid commands in 64 authenticated attempts | One session. Invalid and busy requests count only toward the larger limit. |

Each active simulation uses a disposable PostgreSQL cluster and an HTTP simulator. Reset closes both. The server checks for expired sessions every ten seconds and skips active commands. After six seconds of play, it requests cancellation and waits for the command to finish before closing resources. A supervisor must handle blocked startup, database calls or teardown.

The [driver](web/journey.ts) reads committed state after each step. It holds synthetic chat and timeline entries in memory. The simulator resolves comment authors from committed runs.

### Hosting

Use an unprivileged service with a private network namespace. Limit CPU and memory. Keep the application read-only. Set `APP` to the absolute path of `implementation/`. From a short writable runtime directory, run `node "$APP/web/server.ts" --fake https://your-dedicated-host.example`. This mode listens on `demo.sock`. Allow only the service and trusted proxy to traverse the parent directory.

Terminate HTTPS at the proxy. Serve index.html, screen.css, app.js, map.js and replay.js and proxy only `/open` and `/play`. For a separate static host, use same-origin rewrites for those two commands. Allow only the exact approved frontend origin for those POST requests. Preserve the direct origin. Never cache session responses.

Strip unrelated cookies and authorization headers. Replace client forwarding headers with the immediate peer address. The static host can share an outgoing address among visitors or use several addresses. The source limit cannot reliably identify a visitor. Separate browser cookies and request tokens still isolate sessions.

## Build and inspect

```sh
npm run build
node dist/demo.js --fake
npm run lint
npm run typecheck
npm test
node --test --test-name-pattern='lost HTTP ACK|worker process|DM and timeout' tests/*.test.ts
```

The linter checks files under `implementation/`, including JS, TypeScript, configuration files, SQL, HTML and CSS. It limits handwritten files to 300 physical lines including blank lines. The root dependency directory, generated dist and coverage outputs, package-lock.json and Git metadata are excluded. Run [the fixture tests](tests/lint.test.ts) to check both sides of the line limit and quoted URL cases. Biome then checks formatting and lint rules.

## Publish a recipe

Call this internal API from a trusted settings integration. The final argument represents verified connection capabilities. Demo values are fixtures.

```ts
await configure(pool, {tenant: "studio", account: "shop"}, 0, {
  keyword: "pricing",
  publicText: "Check your DMs for the next step.",
  prompt: "Reply with your email to get the pricing link here.",
  link: "https://shop.example/pricing",
  waitSeconds: 172800
}, {tenant: "studio", account: "shop", privateReply: true, inboundDM: true})
```

## Trace the boundary

- [Migration](migrations/001_pricing.sql) sets up a new isolated database. It is a one-time schema, with no production migration runner. PostgreSQL 16 was tested locally. Supabase Postgres compatibility is expected and unverified.
- [Engine](src/engine.ts) admits normalized events. [Worker](src/worker.ts) claims, authorizes and settles work. The caller drives tick and sweep. [Database helper](src/db.ts) pins one client for every transaction.
- [Fastify simulator](src/local.ts) binds only to a random loopback port with an ephemeral fixture guard. POST /events accepts kind, id, person, at (epoch ms), text and optional replyTo, echo or version (1 by default). Unknown fields fail validation. GET /health queries PostgreSQL. POST /send simulates the provider and distinguishes calls, acceptances and responses. This is an internal contract, not a Meta endpoint.
- [Demo](src/demo.ts) uses a reserved example domain and prints step counts. Real provider authorization, sends and cloud APIs are outside the demo. No .env is read. A fake is enabled explicitly by the demo flag or a test fixture.

## Retention and offline recovery

Use a matching PostgreSQL 16 client toolchain with `pg_dump` and `psql` on PATH for the [snapshot drill](tests/restore.test.ts). From this directory run

```sh
node --test --test-concurrency=1 tests/backfill.test.ts tests/retention.test.ts tests/restore.test.ts tests/storage.test.ts
node scripts/storage.ts
```

The sandbox applies both migrations automatically. For an existing schema, the [second migration](migrations/002_replay.sql) requires an offline cutover. Stop intake and all writers. Isolate outbound traffic. Back up the old schema and data. Run the whole migration in **one transaction** on the primary. Check for digest or person disagreements, compare the original inbox count with matched keys and verify the deferred foreign key.

A second pass keeps original decisions and previously compacted keys. Older inputs retain their last known decision at migration. The old schema could not distinguish an immediate consumption from a later one. Never reconstruct a missing historical key from a partial history.

A full backfill scans the inbox and builds indexes under maintenance locks. Rehearse time and space requirements on a copy. Online migration would require dual writes and a resumable catch-up pass.

The connection's `confirmed` flag defaults to false. Only the disposable sandbox opts new fixture connections into the synthetic contract. An operator must verify immutable event IDs and source timestamps, complete replay bounds, clock health and reconciled delivery state before enabling a real adapter. Never expose the flag to recipe editors. A disabled replay contract blocks ordinary intake, claims, authorization, transport, settlement and cleanup. STOP may still suppress. It can never authorize a send.

Run [cleanup](src/retention.ts) once per selected account in a bounded maintenance loop. Start at 100 candidates per call. Rotate accounts fairly and stop on persistent lock or WAL pressure. Track history deletions, key retirements, protected candidates and oldest overdue check in milliseconds. Report protected counts separately because a rescheduled hold is no longer overdue. Alert on growing holds, a skipped account or lag over five minutes for ten minutes. Size the loop for history, key and hold passes. Automatic scheduling, physical file compaction and production alerting are outside the sample.

On restore keep ingress, dispatch and egress physically isolated. Restore a consistent snapshot **including the keys, suppression list, receipts and retirement watermarks**. In the same transaction reset every restored connection to unconfirmed. The test restores a data-only dump into a fresh matching schema and attempts dispatch while quarantined. Never trust a restored ready row or a pre-backup permit. Fence old clients. Replay trusted logs through the recovery point. Check later suppressions and sends against independent evidence. Invalidate old permits and quarantine ambiguous attempts. Verify scoped key coverage and backfill consistency before any supervised restart. Missing evidence means stay offline. This drill checks quarantine. Automated replay and failover still need separate tests.

import assert from "node:assert/strict";
import { test } from "node:test";

async function fixture(ttl = 180000, maxOpens = 60) {
  const { browser } = await import("../web/server.ts");
  const demo = await browser({ port: 0, ttl, maxOpens });
  const origin = demo.origin;
  async function open(cookie = "") {
    const response = await fetch(`${origin}/open`, {
      method: "POST",
      headers: { origin, cookie, "x-demo": "open" },
    });
    assert.equal(response.status, 200);
    return {
      cookie: response.headers.get("set-cookie")?.split(";")[0] ?? "",
      token: (await response.json()).token,
    };
  }
  function post(user: { cookie: string; token: string }, data: object, site = origin) {
    return fetch(`${origin}/play`, {
      method: "POST",
      headers: {
        origin: site,
        cookie: user.cookie,
        "content-type": "application/json",
        "x-demo": user.token,
      },
      body: JSON.stringify(data),
    });
  }
  return { demo, open, post, origin };
}
test("browser sessions reject cross-origin requests identity injection and unknown samples", async (t) => {
  const { demo, open, post, origin } = await fixture();
  t.after(() => demo.close());
  const a = await open();
  const b = await open();
  assert.notEqual(a.cookie, b.cookie);
  assert.equal((await post({ ...a, token: b.token }, { action: "run" })).status, 403);
  assert.equal((await post(a, { action: "run" }, "https://evil.example")).status, 403);
  for (const data of [
    { action: "run", tenant: "a" },
    { action: "reply", person: "other" },
    { action: "reply", sample: "raw@example.org" },
    { action: "comment", url: "https://example.org" },
  ]) {
    assert.equal((await post(a, data)).status, 400);
  }
  assert.equal((await fetch(`${origin}/send`)).status, 404);
  assert.equal((await fetch(`${origin}/server.ts`)).status, 404);
  const html = await fetch(origin);
  assert.match(await html.text(), /Run example/);
  assert.match(html.headers.get("content-security-policy") ?? "", /default-src 'self'/);
});
test("two isolated reviewers can drive duplicate early and lost receipt paths", async (t) => {
  const { demo, open, post } = await fixture();
  t.after(() => demo.close());
  const a = await open(),
    b = await open();
  const play = async (user: typeof a, action: string, sample?: string, variants = false) => {
    const res = await post(user, { action, sample, variants });
    assert.equal(res.status, 200);
    return res.json();
  };
  const result = await play(a, "duplicate");
  assert.equal(result.state, "complete");
  assert.equal(result.accepted, 3);
  assert.equal(result.inbox, 2);
  assert.equal(result.calls, 3);
  assert.equal((await play(b, "state")).state, "idle");
  const early = await play(b, "early");
  assert.equal(early.state, "complete");
  assert.ok(early.timeline.some((item: { label: string }) => item.label.includes("parked")));
  assert.equal((await play(a, "reset")).calls, 0);
  const lost = await play(a, "lost");
  assert.equal(lost.state, "unknown");
  assert.equal(lost.accepted, 2);
  assert.equal((await play(a, "reconcile")).state, "complete");
  assert.equal((await play(a, "state")).calls, 3);
  assert.equal((await play(a, "reset")).state, "idle");
  assert.equal((await play(b, "state")).accepted, 3);
  assert.equal((await play(a, "comment", "near")).state, "idle");
  assert.equal((await play(a, "comment", "typo", true)).state, "waiting");
  assert.equal((await play(a, "reply", "bad")).state, "waiting");
  const stopped = await play(a, "reply", "stop");
  assert.equal(stopped.state, "stopped");
  assert.equal(stopped.accepted, 2);
  assert.doesNotMatch(JSON.stringify(stopped), /permit|tenant|attemptId|cookie/);
});
test("browser TTL cleanup and rate budgets are enforced", async (t) => {
  const { demo, open, post } = await fixture(1500);
  t.after(() => demo.close());
  const user = await open();
  assert.equal((await post(user, { action: "run" })).status, 200);
  for (let i = 0; i < 32; i++) await post(user, { action: "state" });
  assert.equal((await post(user, { action: "state" })).status, 429);
  await new Promise((resolve) => setTimeout(resolve, 1600));
  await demo.reap();
  assert.equal((await post(user, { action: "state" })).status, 403);
  assert.equal(demo.size(), 0);
});

test("opening with an expired busy cookie never returns the previous token", async (t) => {
  const { demo, open, post } = await fixture(100);
  t.after(() => demo.close());
  const user = await open();
  const command = post(user, { action: "run" });
  await new Promise((resolve) => setTimeout(resolve, 160));
  const other = await open(user.cookie);
  await command;
  assert.notEqual(user.token, other.token);
  assert.ok(other.cookie);
});

test("bad commands use the abuse limit without reducing the valid operation budget", async (t) => {
  const { demo, open, post } = await fixture();
  t.after(() => demo.close());
  const session = await open();
  for (let i = 0; i < 32; i++)
    assert.equal((await post(session, { action: "invalid" })).status, 400);
  assert.equal((await post(session, { action: "state" })).status, 200);
  for (let i = 0; i < 31; i++)
    assert.equal((await post(session, { action: "invalid" })).status, 400);
  assert.equal((await post(session, { action: "state" })).status, 429);
});

test("open has a global request budget even with a valid cookie", async (t) => {
  const { origin, demo, open } = await fixture(180000, 5);
  t.after(() => demo.close());
  const user = await open();
  const headers = { origin, cookie: user.cookie, "x-demo": "open" };
  const renew = () => fetch(`${origin}/open`, { method: "POST", headers });
  for (let n = 1; n < 5; n++) assert.equal((await renew()).status, 200);
  assert.equal((await renew()).status, 429);
  assert.equal(demo.size(), 1);
});

test("a slow play invalidates its own session and frees the slot", async (t) => {
  const { browser } = await import("../web/server.ts");
  const options = { port: 0, playTimeout: 1 };
  const demo = await browser(options);
  t.after(() => demo.close());
  const origin = demo.origin;
  const opening = await fetch(`${origin}/open`, {
    method: "POST",
    headers: { origin, "x-demo": "open" },
  });
  const { token } = await opening.json();
  const cookie = opening.headers.get("set-cookie")?.split(";")[0] ?? "";
  const run = () =>
    fetch(`${origin}/play`, {
      method: "POST",
      headers: { origin, cookie, "x-demo": token, "content-type": "application/json" },
      body: JSON.stringify({ action: "run" }),
    });
  assert.equal((await run()).status, 503);
  assert.equal(demo.size(), 0);
  assert.equal((await run()).status, 403);
});

test("the client can schedule expiry from the remaining session lifetime", async (t) => {
  const { demo, origin } = await fixture();
  t.after(() => demo.close());
  const response = await fetch(`${origin}/open`, {
    method: "POST",
    headers: { origin, "x-demo": "open" },
  });
  const { remainingMs } = await response.json();
  assert.ok(remainingMs > 0 && remainingMs <= 180000);
});

test("timeout waits for command cancellation before closing its resources", async (t) => {
  const { browser } = await import("../web/server.ts");
  const { empty } = await import("../web/journey.ts");
  const events: string[] = [];
  const options = {
    port: 0,
    playTimeout: 1,
    createLab: async () => ({
      view: empty(),
      play: async (_input: unknown, signal?: AbortSignal) => {
        await new Promise((resolve) => setTimeout(resolve, 35));
        events.push(signal?.aborted ? "cancelled" : "completed");
        return empty();
      },
      close: async () => {
        events.push("closed");
      },
    }),
  };
  const demo = await browser(options);
  t.after(() => demo.close());
  const origin = demo.origin;
  const opening = await fetch(`${origin}/open`, {
    method: "POST",
    headers: { origin, "x-demo": "open" },
  });
  const { token } = await opening.json();
  const cookie = opening.headers.get("set-cookie")?.split(";")[0] ?? "";
  const result = await fetch(`${origin}/play`, {
    method: "POST",
    headers: { origin, cookie, "x-demo": token, "content-type": "application/json" },
    body: JSON.stringify({ action: "run" }),
  });
  assert.equal(result.status, 503);
  assert.deepEqual(events, ["cancelled", "closed"]);
});

test("one client cannot take all slots or exhaust the global open budget", async (t) => {
  const { origin, demo, open } = await fixture();
  t.after(() => demo.close());
  const user = await open();
  await open();
  const headers = { origin, "x-demo": "open", "x-forwarded-for": "192.0.2.3" };
  const extra = await fetch(`${origin}/open`, { method: "POST", headers });
  assert.equal(extra.status, 429);
  for (let n = 3; n < 12; n++) {
    const renew = await fetch(`${origin}/open`, {
      method: "POST",
      headers: { ...headers, cookie: user.cookie },
    });
    assert.equal(renew.status, 200);
  }
  const limited = await fetch(`${origin}/open`, {
    method: "POST",
    headers: { ...headers, cookie: user.cookie },
  });
  assert.equal(limited.status, 429);
});

test("one live status and two labelled keyboard histories explain the public step", async (t) => {
  const { demo, origin } = await fixture();
  t.after(() => demo.close());
  const html = await (await fetch(origin)).text();
  const tags = html.match(/<[^>]+>/g) ?? [];
  const live = tags.filter((tag) => /role="status"|aria-live=/.test(tag));
  assert.equal(live.length, 1);
  assert.ok(live[0].includes('role="status"'));
  assert.ok(live[0].includes('aria-live="polite"'));
  assert.ok(live[0].includes('aria-atomic="true"'));
  for (const id of ["chat", "timeline"]) {
    const region = tags.find((tag) => tag.includes(`id="${id}"`));
    assert.ok(region?.includes('tabindex="0"'));
    assert.ok(region && /aria-label(ledby)?="[^"]+"/.test(region));
  }
  assert.ok(html.includes("before the private reply"));
  assert.ok(html.includes("<h1>Instagram DM Demo</h1>"));
  assert.ok(html.includes("Independent example"));
});

test("web instances have separate session maps and open budgets", async (t) => {
  const a = await fixture(180000, 1);
  t.after(() => a.demo.close());
  const b = await fixture(180000, 1);
  t.after(() => b.demo.close());
  const visitor = await a.open();
  assert.equal((await b.post(visitor, { action: "state" })).status, 403);
  assert.equal(b.demo.size(), 0);
  await b.open();
  for (const { origin } of [a, b]) {
    const extra = await fetch(`${origin}/open`, {
      method: "POST",
      headers: { origin, "x-demo": "open" },
    });
    assert.equal(extra.status, 429);
  }
  assert.equal((await a.post(visitor, { action: "state" })).status, 200);
});

test("the public reply precedes the prompt without claiming a completed send", async (t) => {
  const { demo, open, post } = await fixture();
  t.after(() => demo.close());
  const response = await post(await open(), { action: "comment", sample: "exact" });
  const view = await response.json();
  assert.equal(view.state, "waiting");
  assert.equal(view.calls, 2);
  assert.equal(view.accepted, 2);
  const studio = view.chat.filter((m: { from: string }) => m.from === "Studio");
  assert.deepEqual(
    studio.map((m: { channel: string }) => m.channel),
    ["Public", "Private"],
  );
  assert.ok(studio[0].body === "Check your DMs for the next step.");
});

import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { chmodSync, readFileSync } from "node:fs";
import Fastify from "fastify";
import { input } from "./input.ts";
import { empty, journey } from "./journey.ts";

type Session = {
  source: string;
  token: string;
  expires: number;
  left: number;
  requests: number;
  busy: boolean;
  lab?: Awaited<ReturnType<typeof journey>>;
};
export async function browser({
  port = 3417,
  playTimeout = 6000,
  createLab = journey,
  maxOpens = 60,
  ttl = 180000,
  site,
}: {
  port?: number;
  playTimeout?: number;
  createLab?: typeof journey;
  maxOpens?: number;
  ttl?: number;
  site?: string;
} = {}) {
  const app = Fastify({
    logger: false,
    bodyLimit: 512,
    forceCloseConnections: true,
    requestTimeout: 5000,
    connectionTimeout: 8000,
  });
  const sessions = new Map<string, Session>();
  let origin = "";
  const name = site ? "__Host-pricing" : "pricing-demo";
  const assets = [
    ["/", "index.html", "text/html"],
    ["/app.js", "app.js", "text/javascript"],
    ["/map.js", "map.js", "text/javascript"],
    ["/replay.js", "replay.js", "text/javascript"],
    ["/screen.css", "screen.css", "text/css"],
  ];
  for (const [path, file, type] of assets) {
    const bytes = readFileSync(new URL(file, import.meta.url));
    app.get(path, async (_, reply) => reply.type(`${type}; charset=utf-8`).send(bytes));
  }
  app.addHook("onRequest", async (req, reply) => {
    reply
      .header("cache-control", "no-store")
      .header("x-content-type-options", "nosniff")
      .header("referrer-policy", "no-referrer")
      .header(
        "content-security-policy",
        "default-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; object-src 'none'",
      );
    if (
      req.headers.host !== new URL(origin).host ||
      (req.method === "POST" && req.headers.origin !== origin)
    )
      return reply.code(403).send({ error: "Origin" });
  });
  app.setNotFoundHandler((_, reply) => reply.code(404).send({ error: "Missing" }));
  app.setErrorHandler((err, _, reply) =>
    reply
      .code((err as { statusCode?: number }).statusCode === 413 ? 413 : 400)
      .send({ error: "Request failed" }),
  );
  async function clear(s: Session) {
    const lab = s.lab;
    s.lab = undefined;
    await lab?.close();
  }
  async function reap() {
    for (const [id, s] of sessions)
      if (!s.busy && s.expires <= Date.now()) {
        sessions.delete(id);
        await clear(s);
      }
  }
  const cookie = (raw?: string) =>
    raw
      ?.split(";")
      .map((x) => x.trim())
      .find((x) => x.startsWith(`${name}=`))
      ?.slice(name.length + 1) ?? "";
  const seed = randomBytes(32);
  const counts = new Map<string, number>();
  let windowEnd = 0;
  let opens = 0;
  app.post("/open", async (req, reply) => {
    if (req.headers["x-demo"] !== "open") return reply.code(403).send({});
    if (Date.now() >= windowEnd) {
      windowEnd = Date.now() + 60000;
      opens = 0;
      counts.clear();
    }
    if (opens >= maxOpens) return reply.code(429).send({});
    const address = site
      ? String(req.headers["x-forwarded-for"] ?? "")
          .split(",")
          .at(-1)
          ?.trim()
      : req.ip;
    const source = createHmac("sha256", seed)
      .update(address || "local")
      .digest("hex");
    const used = counts.get(source) ?? 0;
    if (used >= 12) return reply.code(429).send({});
    counts.set(source, used + 1);
    opens++;
    await reap();
    const existing = sessions.get(cookie(req.headers.cookie));
    const now = Date.now();
    if (existing && existing.expires > now)
      return { token: existing.token, remainingMs: existing.expires - now };
    if (sessions.size >= 4 || [...sessions.values()].filter((s) => s.source === source).length >= 2)
      return reply.code(429).send({});
    const id = randomUUID();
    const token = randomUUID();
    sessions.set(id, {
      source,
      token,
      expires: Date.now() + ttl,
      left: 32,
      requests: 64,
      busy: false,
    });
    reply.header(
      "set-cookie",
      name +
        "=" +
        id +
        "; Path=/; HttpOnly; SameSite=Strict; Max-Age=" +
        Math.ceil(ttl / 1000) +
        (site ? "; Secure" : ""),
    );
    return { token, remainingMs: ttl };
  });
  app.post("/play", async (req, reply) => {
    const id = cookie(req.headers.cookie);
    const s = sessions.get(id);
    if (!s || s.token !== req.headers["x-demo"] || s.expires <= Date.now())
      return reply.code(403).send({});
    if (s.requests-- <= 0 || s.left <= 0 || s.busy) return reply.code(429).send({});
    const parsed = input.safeParse(req.body);
    if (!parsed.success) return reply.code(400).send({});
    s.left--;
    s.busy = true;
    let timer: NodeJS.Timeout | undefined;
    try {
      const command = parsed.data;
      if (command.action === "state") return s.lab?.view ?? empty();
      if (["reset", "run", "lost", "duplicate", "early"].includes(command.action)) await clear(s);
      if (command.action === "reset") return empty();
      s.lab ??= await createLab();
      const cancel = new AbortController();
      timer = setTimeout(() => cancel.abort(), playTimeout);
      const view = await s.lab.play(command, cancel.signal);
      cancel.signal.throwIfAborted();
      return view;
    } catch {
      sessions.delete(id);
      await clear(s);
      return reply.code(503).send({});
    } finally {
      clearTimeout(timer);
      s.busy = false;
    }
  });
  if (site) {
    if (!/^https:\/\/[a-z0-9.-]+$/.test(site)) throw Error("Invalid origin");
    origin = site;
    await app.listen({ path: "demo.sock" });
    chmodSync("demo.sock", 0o666);
  } else origin = await app.listen({ host: "127.0.0.1", port });
  const timer = setInterval(() => {
    void reap().catch(() => app.close());
  }, 10000);
  async function close() {
    clearInterval(timer);
    await app.close();
    await Promise.all([...sessions.values()].map(clear));
    sessions.clear();
  }
  return { origin, close, reap, size: () => sessions.size };
}
if (import.meta.main) {
  if (process.argv[2] !== "--fake" || process.argv.length > 4)
    throw Error("Explicit simulation required");
  const demo = await browser({ site: process.argv[3] });
  console.log(`Synthetic demo on ${demo.origin}`);
  for (const signal of ["SIGINT", "SIGTERM"] as const)
    process.once(signal, () => void demo.close());
}

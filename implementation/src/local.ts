import { randomUUID } from "node:crypto";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import Fastify from "fastify";
import type { Pool } from "pg";
import { z } from "zod";
import { beginTransport } from "./dispatch.ts";
import { admission, inbound } from "./engine.ts";
import type { Authority, Request, Result } from "./worker.ts";

type Mode = "ok" | "lost" | "429" | "unproven" | "500" | "malformed" | "hang" | "deny" | "redirect";
type Scope = { tenant: string; account: string };
type Receipt = Extract<Result, { kind: "accepted" }>;
type Wire = {
  step: string;
  target: { comment_id: string } | { id: string };
  text: string;
  attemptId: string;
  account: string;
};
const id = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);
const receipt = z.strictObject({
  message: id,
  recipient: id,
  at: z.int().positive(),
  kind: z.literal("accepted"),
});

function retryDelay(value: string | undefined) {
  if (!value) return 0;
  if (/^[0-9]+$/.test(value)) return Number(value) * 1000;
  const date = new Date(value);
  if (!Number.isFinite(date.getTime()) || date.toUTCString() !== value) return 0;
  return Math.max(0, date.getTime() - Date.now());
}

export async function local(pool: Pool, owner: Scope, enabled: boolean, timeout = 1000) {
  if (enabled !== true) throw Error("Fake disabled");
  const scope = { ...owner };
  const key = randomUUID();
  const calls: Wire[] = [];
  const grants = new Map<string, Authority>();
  const accepted = new Map<string, Receipt>();
  const responses: number[] = [];
  const modes: Mode[] = [];
  const retryAfter: (string | null)[] = [];
  const logs: string[] = [];
  const app = Fastify({ logger: false, bodyLimit: 16384, forceCloseConnections: true });
  app.setErrorHandler((error, _, reply) => {
    const status = (error as { statusCode?: number }).statusCode;
    reply.code(status === 413 ? 413 : status === 400 ? 400 : 503).send({ error: "intake" });
  });
  app.addHook("onRequest", async (req, reply) => {
    if (req.headers["x-fixture"] !== key) return reply.code(403).send({ error: "denied" });
  });
  app.get("/health", async () => {
    await pool.query("select 1");
    return { ok: true };
  });
  app.post("/events", async (req, reply) => {
    const parsed = inbound.safeParse(req.body);
    if (!parsed.success) return reply.code(400).send({ error: "event" });
    const event = parsed.data;
    const { decision: verdict } = await admission(pool, scope, event);
    logs.push(JSON.stringify({ event: event.kind, decision: verdict }));
    return reply.code(verdict === "stale" ? 422 : 202).send({ decision: verdict });
  });
  app.post<{ Body: Wire }>("/send", async (req, reply) => {
    const respond = (status: number, body: unknown) => {
      responses.push(status);
      return reply.code(status).send(body);
    };
    const call = req.body;
    calls.push(call);
    const recipient =
      "comment_id" in call.target
        ? (
            await pool.query("select person from runs where account=$1 and origin=$2", [
              scope.account,
              call.target.comment_id,
            ])
          ).rows[0]?.person
        : call.target.id;
    const mode = modes.shift() ?? "ok";
    if (!recipient || mode === "deny") return respond(403, { noEffect: true });
    if (mode === "429" || mode === "unproven") {
      const header = retryAfter.length ? retryAfter.shift() : "3";
      if (header) reply.header("Retry-After", header);
      return respond(429, mode === "429" ? { noEffect: true } : {});
    }
    if (mode === "500") return respond(500, {});
    if (mode === "redirect") {
      reply.header("location", "/send");
      return respond(307, {});
    }
    const evidence = {
      kind: "accepted" as const,
      recipient,
      message: randomUUID(),
      at: Date.now(),
    };
    accepted.set(call.attemptId, evidence);
    if (mode === "lost" || mode === "hang") {
      reply.hijack();
      if (mode === "lost") req.raw.socket.destroy();
      return;
    }
    return respond(200, mode === "malformed" ? { kind: "accepted" } : evidence);
  });
  await app.listen({ host: "127.0.0.1", port: 0 });
  const port = (app.server.address() as AddressInfo).port;
  function post(path: string, data: unknown) {
    return new Promise<{ status: number; body: unknown; retry?: string }>((resolve, reject) => {
      const req = request(
        {
          hostname: "127.0.0.1",
          port,
          method: "POST",
          path,
          agent: false,
          headers: { "x-fixture": key, "content-type": "application/json" },
          signal: AbortSignal.timeout(timeout),
        },
        (res) => {
          let raw = "";
          res.on("error", reject);
          res.on("data", (c) => {
            raw += c;
            if (raw.length > 16384) res.destroy(Error("size"));
          });
          res.on("end", () => {
            try {
              resolve({
                status: res.statusCode ?? 0,
                body: JSON.parse(raw),
                retry: res.headers["retry-after"],
              });
            } catch {
              reject(Error("invalid response"));
            }
          });
        },
      );
      req.on("error", reject);
      req.end(JSON.stringify(data));
    });
  }
  async function send(action: Request): Promise<Result> {
    if (action.tenant !== scope.tenant || action.account !== scope.account)
      return { kind: "permanent" };
    action = { ...action };
    if (!(await beginTransport(pool, action))) return { kind: "unknown" };
    const { step, text, account, attemptId } = action;
    grants.set(attemptId, { ...scope, attemptId, permit: action.permit });
    const target = step === "link" ? { id: action.person } : { comment_id: action.comment };
    try {
      const { status, body, retry } = await post("/send", {
        step,
        text,
        account,
        attemptId,
        target,
      });
      if (status === 429 && z.strictObject({ noEffect: z.literal(true) }).safeParse(body).success) {
        const retryMs = retryDelay(retry);
        if (retryMs <= 8e15) return { kind: "retry", retryMs };
        return { kind: "unknown" };
      }
      if (status === 403 && z.strictObject({ noEffect: z.literal(true) }).safeParse(body).success)
        return { kind: "permanent" };
      const parsed = receipt.safeParse(body);
      if (status === 200 && parsed.success) return parsed.data;
    } catch {
      return { kind: "unknown" };
    }
    return { kind: "unknown" };
  }
  function close() {
    return app.close();
  }
  return {
    send,
    authority: (id: string) => {
      const grant = grants.get(id);
      if (!grant) throw Error("Missing sender authorization");
      return grant;
    },
    event: (data: unknown) => post("/events", data),
    calls,
    accepted,
    responses,
    modes,
    retryAfter,
    logs,
    close,
  };
}

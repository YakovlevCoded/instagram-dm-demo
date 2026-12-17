import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import type { Scope } from "../src/db.ts";
import { configure as publish } from "../src/engine.ts";
export function configure(
  pool: Pool,
  scope: Scope,
  version: number,
  config: Parameters<typeof publish>[3],
) {
  return publish(pool, scope, version, config, { ...scope, privateReply: true, inboundDM: true });
}
export const scope = { tenant: "brand", account: "alpha" };
export const config = {
  keyword: "pricing",
  publicText: "Check your DMs",
  prompt: "Reply with an email",
  link: "https://shop.example/pricing" as const,
  waitSeconds: 172800,
};
export const comment = (person = "alice", id = "origin") => ({
  kind: "comment" as const,
  id,
  person,
  text: " PRICING ",
  at: Date.now(),
});
export const dm = (text = "canary@example.org", person = "alice", replyTo?: string) => ({
  kind: "dm" as const,
  id: randomUUID(),
  person,
  text,
  at: Date.now(),
  replyTo,
});
export const ok = (recipient = "alice", message = randomUUID() as string) => ({
  kind: "accepted" as const,
  recipient,
  message,
  at: Date.now(),
});

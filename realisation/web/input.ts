import { z } from "zod";

const flags = { variants: z.boolean().optional() };

export const input = z.discriminatedUnion("action", [
  z.strictObject({ action: z.literal("run"), ...flags }),
  z.strictObject({ action: z.literal("early"), ...flags }),
  z.strictObject({ action: z.literal("lost"), ...flags }),
  z.strictObject({ action: z.literal("duplicate"), ...flags }),
  z.strictObject({ action: z.literal("reset"), ...flags }),
  z.strictObject({ action: z.literal("reconcile"), ...flags }),
  z.strictObject({ action: z.literal("state"), ...flags }),
  z.strictObject({
    action: z.literal("comment"),
    ...flags,
    sample: z.enum(["exact", "price", "bang", "typo", "missing", "near", "negative", "substring"]),
  }),
  z.strictObject({
    action: z.literal("reply"),
    ...flags,
    sample: z.enum(["ok", "bad", "email", "stop"]),
  }),
]);

export type Input = z.infer<typeof input>;

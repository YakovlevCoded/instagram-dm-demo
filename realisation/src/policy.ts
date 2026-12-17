import { z } from "zod";

export const identifier = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);

const copy = z
  .string()
  .trim()
  .min(1)
  .max(500)
  .refine((value) => !/(?:https?:\/\/|www\.)/i.test(value));
export const recipe = z
  .strictObject({
    keyword: z
      .string()
      .trim()
      .min(1)
      .max(40)
      .refine((value) => value.toLowerCase() !== "stop"),
    variants: z
      .array(z.enum(["price", "pricing!", "prcing", "pricng"]))
      .max(4)
      .optional()
      .refine((v) => !v || v.length === new Set(v).size, "Duplicate variants"),
    publicText: copy,
    prompt: copy,
    link: z.enum(["https://shop.example/pricing", "https://shop.example/plans"]),
    waitSeconds: z.number().int().min(1).max(172800),
  })
  .refine((config) => !config.variants?.length || config.keyword.toLowerCase() === "pricing");

const email = z.email();

export function isEmail(text: string): boolean {
  const trimmed = text.trim();

  return trimmed.length <= 254 && email.safeParse(trimmed).success;
}

import assert from "node:assert/strict";
import { test } from "node:test";
import { identifier, isEmail, recipe } from "../src/policy.ts";
import { config } from "./fixtures.ts";

test("email is one entire private answer", () => {
  for (const value of [
    "OK",
    "\u041e\u041a",
    "name@localhost",
    "a@example.org b@example.org",
    "a@example.org please",
    `${"a".repeat(250)}@example.org`,
    "",
  ])
    assert.equal(isEmail(value), false);
  assert.ok(isEmail("  buyer+plan@example.org  "));
});
test("reject misconfiguration and untrusted identifiers", () => {
  for (const invalid of [
    { link: "http://shop.example/pricing" },
    { link: "https://shop.example/pricing?token=canary" },
    { waitSeconds: 0 },
    { waitSeconds: 172801 },
    { keyword: "  " },
    { prompt: "x".repeat(501) },
    { recipient: "bob" },
  ])
    assert.equal(recipe.safeParse({ ...config, ...invalid }).success, false);
  for (const bad of ["", "bad id", "buyer@example.org", "a".repeat(129)])
    assert.equal(identifier.safeParse(bad).success, false);
});

test("customer copy cannot bypass the pricing gate with an embedded URL", () => {
  for (const copy of [
    { publicText: "visit https://shop.example/pricing" },
    { prompt: "see www.example.org" },
  ])
    assert.equal(recipe.safeParse({ ...config, ...copy }).success, false);
});

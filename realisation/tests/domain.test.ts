import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { parse } from "@babel/parser";
import { qualifies, transition } from "../src/domain.ts";

test("domain has no infrastructure dependencies", () => {
  const source = readFileSync(new URL("../src/domain.ts", import.meta.url), "utf8");
  const tree = parse(source, { sourceType: "module", plugins: ["typescript"] });
  for (const node of tree.program.body) assert.notEqual(node.type, "ImportDeclaration");
  assert.doesNotMatch(source, /\b(?:require|import|fetch)\s*\(|Date\.now|process\./);
});
test("only the current phase can accept its evidence", () => {
  assert.equal(transition("idle", { type: "matched" }), "public");
  assert.equal(transition("public", { type: "accepted", step: "public" }), "prompt");
  assert.equal(transition("prompt", { type: "accepted", step: "prompt" }), "waiting");
  assert.equal(transition("waiting", { type: "qualified" }), "link");
  assert.equal(transition("link", { type: "accepted", step: "link" }), "complete");
  assert.equal(transition("waiting", { type: "expired" }), "expired");
  assert.equal(transition("expired", { type: "qualified" }), null);
  assert.equal(transition("prompt", { type: "qualified" }), null);
  assert.equal(transition("public", { type: "accepted", step: "link" }), null);
  assert.equal(transition("waiting", { type: "stopped" }), "stopped");
  assert.equal(transition("stopped", { type: "accepted", step: "prompt" }), null);
});
test("email eligibility enforces strict deadline and verified binding", () => {
  const wait = { recipient: "a", message: "m", promptAt: 2, deadline: 10 };
  const answer = { sender: "a", replyTo: "m", occurred: 2, admitted: 9, competing: false };
  assert.ok(qualifies(wait, answer, 9));
  assert.equal(qualifies(wait, answer, 10), false);
  assert.equal(qualifies(wait, answer, 12), false);
  for (const change of [
    { sender: "b" },
    { replyTo: "old" },
    { occurred: 1 },
    { admitted: 10 },
    { replyTo: null },
    { replyTo: null, occurred: 3, competing: true },
  ])
    assert.equal(qualifies(wait, { ...answer, ...change }, 9), false);
  assert.equal(qualifies(wait, answer, 2 + 23 * 3600000), false);
});

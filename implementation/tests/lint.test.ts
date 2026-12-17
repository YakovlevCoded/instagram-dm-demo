import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { test } from "node:test";

function check(file: string, text: string) {
  const dir = mkdtempSync(resolve("dist-lint-"));
  try {
    writeFileSync(join(dir, file), text);
    const result = spawnSync(process.execPath, [resolve("scripts/lint.ts")], {
      cwd: dir,
      encoding: "utf8",
      timeout: 5000,
    });
    assert.equal(result.error, undefined);
    return result;
  } finally {
    rmSync(dir, { recursive: true });
  }
}
test("lint counts physical lines including blanks", () => {
  assert.equal(check("a.ts", "\n".repeat(300)).status, 0);
  const result = check("a.sql", `${"\r\n".repeat(300)}select 1`);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /301 lines/);
});
test("lint rejects comments and suppression directives", () => {
  for (const [file, body] of [
    ["a.ts", "// biome-ignore lint: skip"],
    ["b.ts", "/** docs */"],
    ["c.js", "1 /* hidden */"],
    ["a.sql", "select 1 -- extra"],
    ["b.sql", "/* hidden */"],
    ["x.json", "{ /* x */ }"],
    [".env.example", "KEY=value # test"],
    [".gitignore", "# note"],
  ]) {
    const result = check(file, body);
    assert.equal(result.status, 1, file);
    assert.match(result.stderr, /comments forbidden/);
  }
});
test("lint accepts URL and quoted comment markers", () => {
  for (const [file, body] of [
    ["a.ts", 'const url = "https://example.org/*path*/"; const s = `//`'],
    ["b.sql", "select '--', $$ /* value */ $$, 'https://example.org'"],
    ["x.json", '{"url":"https://example.org"}'],
  ]) {
    const result = check(file, body);
    assert.equal(result.status, 0, result.stderr);
  }
});

test("lint detects SQL comments adjacent to URL text", () => {
  const result = check("query.sql", "select name--https://example.org\nfrom users");
  assert.equal(result.status, 1);
  assert.match(result.stderr, /comments forbidden/);
});

test("browser assets reject hidden comments and allow URLs in quoted CSS", () => {
  assert.equal(check("x.css", 'a {content:"https://example.org/*";}').status, 0);
  assert.equal(check("x.html", "<p>example</p>").status, 0);
  assert.equal(check("x.css", "a{} /* note */").status, 1);
  assert.equal(check("x.html", "<!-- note -->").status, 1);
});

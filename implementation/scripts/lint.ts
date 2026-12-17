import { readdirSync, readFileSync } from "node:fs";
import { basename, extname, join } from "node:path";
import { parse } from "@babel/parser";
import { sqlComment } from "./sql.ts";

const omit = new Set(["node_modules", "dist", "coverage", ".git", "package-lock.json"]);
function hasComment(path: string, source: string) {
  const ext = extname(path);
  if (/^[.](?:[mc]?[jt]s|[jt]sx|jsonc?)$/.test(ext)) {
    const json = ext.startsWith(".json");
    const tree = parse(json ? `(${source}\n)` : source, {
      sourceType: "unambiguous",
      plugins: ext.endsWith("x") ? ["typescript", "jsx"] : ["typescript"],
    });
    if (tree.comments?.length || tree.program.interpreter) return true;
    if (ext === ".json") JSON.parse(source);
    return false;
  }
  if (ext === ".sql") return sqlComment(source);
  if (ext === ".css")
    return source.replace(/"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'/gs, "").includes("/*");
  if (ext === ".html") return /<!--|<(?:script|style)\b(?![^>]*\bsrc=)/i.test(source);
  if (ext === ".md") return source.includes("<!--");
  if (basename(path) === ".gitignore") return /^\s*#/m.test(source);
  if (basename(path).startsWith(".env")) return /#/.test(source.replace(/"[^"]*"|'[^']*'/g, ""));
  throw Error("unsupported source type");
}
function scan(dir: string) {
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (dir === "." && omit.has(entry.name)) continue;
    if (entry.isDirectory()) {
      scan(path);
      continue;
    }
    try {
      if (!entry.isFile()) throw Error("regular files only");
      const source = readFileSync(path, "utf8");
      const lines = source.match(/\r\n|[\r\n]|[^\r\n]$/g)?.length ?? 0;
      if (lines > 300) throw Error(`${lines} lines (maximum 300)`);
      if (hasComment(path, source)) throw Error("comments forbidden");
    } catch (error) {
      const reason =
        error instanceof Error && error.constructor === Error ? error.message : "syntax error";
      console.error(path, reason);
      process.exitCode = 1;
    }
  }
}
scan(".");

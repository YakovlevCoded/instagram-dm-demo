import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { resolve } from "node:path";
import { Pool } from "pg";

export async function sandbox() {
  const root = mkdtempSync(resolve(".pg-"));
  const data = resolve(root, "data");
  const run = (bin: string, args: string[]) =>
    execFileSync(bin, args, {
      env: { PATH: process.env.PATH, LC_ALL: "C" },
      stdio: "pipe",
    });
  const settings = {
    host: root,
    port: 5432,
    database: "postgres",
    user: "pricing_test",
    ssl: false,
    max: 12,
    connectionTimeoutMillis: 5000,
  };
  const pool = new Pool(settings);
  let started = false;
  async function close() {
    await pool.end();
    if (started) run("pg_ctl", ["-D", data, "-m", "fast", "-w", "stop"]);
    rmSync(root, { recursive: true });
  }
  try {
    if (Buffer.byteLength(root) > 84 || /[\n\r']/.test(root))
      throw Error("Use a short project path without single quotes");
    run("initdb", [
      "-D",
      data,
      "-U",
      settings.user,
      "--auth-local=trust",
      "--auth-host=reject",
      "--encoding=UTF8",
      "--no-locale",
    ]);
    const { appendFileSync } = await import("node:fs");
    appendFileSync(
      resolve(data, "postgresql.conf"),
      "\nlisten_addresses = ''\nunix_socket_directories = '" +
        root.replaceAll("\\", "\\\\") +
        "'\nport=5432\nshared_buffers='16MB'\nmax_connections=24\n",
    );
    run("pg_ctl", ["-D", data, "-l", resolve(root, "server.log"), "-w", "start"]);
    started = true;
    const owned = await pool.query(
      "select current_setting('data_directory')=$1 and inet_server_addr() is null as ok",
      [data],
    );
    if (!owned.rows[0].ok) throw Error("Unowned database");
    await pool.query(
      readFileSync(new URL("../migrations/001_pricing.sql", import.meta.url), "utf8"),
    );
    await pool.query(
      readFileSync(new URL("../migrations/002_replay.sql", import.meta.url), "utf8"),
    );
    await pool.query("alter table connections alter column confirmed set default true");
    return { pool, close, settings };
  } catch (error) {
    await close();
    throw error;
  }
}

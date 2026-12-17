import type { PoolConfig } from "pg";
import { type Request, resultSchema } from "../src/worker.ts";

if (!process.send) throw Error("IPC required");
export let stopping = false;
function fail(): never {
  process.exit(1);
}
function stop() {
  if (stopping) return;
  stopping = true;
  setTimeout(fail, 3000);
}
process.on("disconnect", fail);
process.on("error", fail);
process.on("SIGTERM", stop);
process.on("message", (msg: { phase?: string }) => {
  if (msg?.phase === "stop") stop();
});

export function receive<T = { settings: PoolConfig }>(
  phase: "init" | "start" | "resume" | "result",
  attemptId?: string,
) {
  return new Promise<T>((resolve) => {
    const timer = setTimeout(fail, phase === "result" ? 2000 : 6000);
    function accept(msg: { phase: string; attemptId?: string }) {
      if (msg?.phase !== phase || msg.attemptId !== attemptId) return;
      clearTimeout(timer);
      process.off("message", accept);
      resolve(msg as T);
    }
    process.on("message", accept);
  });
}

export async function dispatch(action: Request) {
  const reply = receive<{ result: unknown }>("result", action.attemptId);
  process.send?.({ phase: "authorized", action });
  const parsed = resultSchema.safeParse((await reply).result);
  if (!parsed.success) fail();
  return parsed.data;
}

export function finish(message: object) {
  process.send?.(message, (error) => {
    if (error) fail();
    process.off("disconnect", fail);
    process.disconnect();
    process.exit(0);
  });
}

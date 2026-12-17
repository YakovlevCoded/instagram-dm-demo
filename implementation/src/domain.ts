export type Step = "public" | "prompt" | "link";
type Closed = "stopped" | "killed" | "expired" | "failed" | "complete";
export type Phase = Step | "idle" | "waiting" | Closed;
export type Event =
  | { type: "matched" }
  | { type: "accepted"; step: Step }
  | { type: "qualified" }
  | { type: Exclude<Closed, "complete"> };
export function transition(phase: Phase, event: Event): Phase | null {
  if (phase === "idle") return event.type === "matched" ? "public" : null;
  if (!["public", "prompt", "waiting", "link"].includes(phase)) return null;
  switch (event.type) {
    case "accepted": {
      if (event.step !== phase) return null;
      return ({ public: "prompt", prompt: "waiting", link: "complete" } as const)[event.step];
    }
    case "qualified":
      return phase === "waiting" ? "link" : null;
    case "matched":
      return null;
    default:
      return event.type;
  }
}
type Wait = { recipient: string; message: string; promptAt: number; deadline: number };
type Answer = {
  sender: string;
  replyTo: string | null;
  occurred: number;
  admitted: number;
  competing: boolean;
};
export const linkDeadline = (occurred: number) => occurred + 23 * 3600000;
export function qualifies(wait: Wait, answer: Answer, ms: number) {
  if (
    ms >= wait.deadline ||
    answer.sender !== wait.recipient ||
    answer.admitted >= wait.deadline ||
    answer.occurred < wait.promptAt ||
    linkDeadline(answer.occurred) <= ms
  )
    return false;
  return answer.replyTo === null
    ? !answer.competing && answer.occurred > wait.promptAt
    : answer.replyTo === wait.message;
}

export function matchKeyword(
  text: string,
  keyword: string,
  variants: readonly string[] = [],
): "match" | "hint" | "ignored" {
  const value = text.trim().toLowerCase();
  const key = keyword.trim().toLowerCase();
  if (value === "" || value === "stop") return "ignored";
  const allowed = variants
    .map((variant) => variant.trim().toLowerCase())
    .filter((variant) => variant !== "" && variant !== "stop");
  if (value === key || allowed.includes(value)) return "match";
  if (!/^[a-z]+$/.test(value) || !/^[a-z]+$/.test(key)) return "ignored";
  if (value.length < 5 || key.length < 6) return "ignored";
  const delta = value.length - key.length;
  if (Math.abs(delta) > 1) return "ignored";
  if (delta === 0) {
    let changes = 0;
    for (let index = 0; index < value.length; index += 1) {
      if (value[index] !== key[index]) changes += 1;
    }
    return changes === 1 ? "hint" : "ignored";
  }
  const short = delta < 0 ? value : key;
  const long = delta < 0 ? key : value;
  let index = 0;
  while (index < short.length && short[index] === long[index]) index += 1;
  return short.slice(index) === long.slice(index + 1) ? "hint" : "ignored";
}

export function workers(args: string[]) {
  const [mode, profile] = args;
  if (args.length !== 2 || mode !== "--fake" || !["1", "2", "4", "all"].includes(profile))
    throw Error("Use --fake with 1, 2, 4 or all");
  return profile === "all" ? [1, 2, 4] : [Number(profile)];
}
export function schedule(smoke = false) {
  return Array.from({ length: smoke ? 2 : 40 }, (_, i) => ({
    at: i < 8 ? i * 125 : i < 24 ? 1000 + (i - 8) * 62.5 : 2000,
    account: i % 3 === 0 ? "quiet" : "hot",
    person: `visitor${i}`,
    id: `origin${i}`,
    duplicate: i % 5 === 0,
    answer: i % 2 === 0,
  }));
}
export function quantile(values: number[], p: number) {
  return values.length ? [...values].sort((a, b) => a - b)[Math.ceil(p * values.length) - 1] : null;
}

export function drained(
  state: {
    acks: number;
    pending: number;
    complete: number;
    expired: number;
  },
  smoke = false,
) {
  const cohort = smoke ? 1 : 20;
  return (
    state.acks === (smoke ? 4 : 68) &&
    state.pending === 0 &&
    state.complete === cohort &&
    state.expired === cohort
  );
}

export function launches(actual: { id: string; at: number }[], smoke = false) {
  const plan = schedule(smoke);
  const seen = new Map(actual.map(({ id, at }) => [id, at]));
  const missed = plan.filter((item) => !seen.has(item.id)).length;
  const repeated = actual.length - seen.size;
  const valid =
    actual.length === plan.length &&
    !missed &&
    !repeated &&
    plan.every((item) => Math.abs((seen.get(item.id) ?? Infinity) - item.at) <= 250);
  return {
    missed,
    repeated,
    first: actual.filter((item) => item.at < 1000).length,
    second: actual.filter((item) => item.at >= 1000 && item.at < 2000).length,
    burst: actual.filter((item) => item.at >= 2000).length,
    valid,
  };
}

type Route = { id: string; account: string; person: string; step: string };
export function routes(actual: Route[], smoke = false) {
  const key = ({ id, account, person, step }: Route) => JSON.stringify([id, account, person, step]);
  const expected = new Set(
    schedule(smoke).flatMap((input) =>
      (input.answer ? ["public", "prompt", "link"] : ["public", "prompt"]).map((step) =>
        key({ ...input, step }),
      ),
    ),
  );
  return actual.length === expected.size && actual.every((row) => expected.delete(key(row)));
}

export function breakdown(
  account: string,
  accepted: number,
  lat: number[],
  runs: { account: string; state: string; ms: number }[],
) {
  const complete = runs
    .filter((r) => r.account === account && r.state === "complete")
    .map((r) => r.ms);
  return {
    account,
    accepted,
    complete: complete.length,
    acks: lat.length,
    ackP95: quantile(lat, 0.95),
    runP95: quantile(complete, 0.95),
  };
}

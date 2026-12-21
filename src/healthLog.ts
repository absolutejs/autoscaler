// What autoscalers saw while they ran, for the checks in
// `@absolutejs/autoscaler/health`: signal reads, actuator calls, audit
// appends, the app's hooks, and each autoscaler's latest view of its fleet.
//
// The log is per process and lives on `globalThis` under a registered symbol,
// so every bundled entry point shares one log. Signal names are kept to tell
// parts apart; instance ids, metadata and observed values never are.

export type AutoscalerHealthSeries = "actuator" | "audit" | "hooks" | "signals";

export type AutoscalerFailureKind =
  | "busy"
  | "credentials"
  | "down"
  | "error"
  | "quota"
  | "rejected"
  | "timeout";

export type AutoscalerHealthEvent = {
  at: number;
  key: string;
  kind: AutoscalerFailureKind | "success";
  ok: boolean;
};

export type AutoscalerHealthCounts = { failed: number; ok: number };

/** One autoscaler's latest view, without ids. */
export type AutoscalerSnapshot = {
  /** When an evaluation last finished, and whether the loop runs. */
  evaluatedAt: number;
  intervalMs: number;
  running: boolean;
  startedAt: number;
  /** The latest decision: pressure over target while at max. */
  atMaxUnderPressure: boolean;
  /** Oldest instance still pending, and oldest still draining. */
  oldestPendingSince?: number;
  oldestDrainingSince?: number;
  /** Signals configured, and how many could be read last time. */
  signals: number;
  signalsRead: number;
};

type AutoscalerHealthLog = {
  counts: Map<string, Map<number, AutoscalerHealthCounts>>;
  lastSuccess: Map<string, number>;
  series: Map<AutoscalerHealthSeries, AutoscalerHealthEvent[]>;
  snapshots: Map<number, AutoscalerSnapshot>;
  idCount: number;
};

const MINUTE = 60_000;
const RETENTION_MS = 60 * MINUTE;
const MAX_EVENTS = 500;
const MAX_KEYS = 1_000;
const SUCCESS_SPACING_MS = 1_000;
const STATE = Symbol.for("@absolutejs/autoscaler/health-log");

const isLog = (value: unknown): value is AutoscalerHealthLog =>
  value instanceof Object &&
  Reflect.get(value, "series") instanceof Map &&
  Reflect.get(value, "snapshots") instanceof Map;

const sharedLog = () => {
  const existing: unknown = Reflect.get(globalThis, STATE);
  if (isLog(existing)) return existing;
  const fresh: AutoscalerHealthLog = {
    counts: new Map(),
    idCount: 0,
    lastSuccess: new Map(),
    series: new Map(),
    snapshots: new Map(),
  };
  Reflect.set(globalThis, STATE, fresh);
  return fresh;
};

const log = sharedLog();

const capped = <Key>(entries: {
  size: number;
  delete: (key: Key) => boolean;
  keys: () => Iterable<Key>;
}) => {
  for (const key of entries.keys()) {
    if (entries.size <= MAX_KEYS) return;
    entries.delete(key);
  }
};

const count = (
  name: string,
  added: Partial<AutoscalerHealthCounts>,
  when: number,
) => {
  let minutes = log.counts.get(name);
  if (!minutes) {
    minutes = new Map();
    log.counts.set(name, minutes);
    capped(log.counts);
  }
  const minute = Math.floor(when / MINUTE) * MINUTE;
  let counts = minutes.get(minute);
  if (!counts) {
    counts = { failed: 0, ok: 0 };
    minutes.set(minute, counts);
    for (const at of minutes.keys())
      if (at < when - RETENTION_MS) minutes.delete(at);
  }
  counts.failed += added.failed ?? 0;
  counts.ok += added.ok ?? 0;
};

const append = (
  series: AutoscalerHealthSeries,
  event: AutoscalerHealthEvent,
) => {
  const events = log.series.get(series) ?? [];
  events.push(event);
  if (events.length >= MAX_EVENTS * 2) events.splice(0, MAX_EVENTS);
  log.series.set(series, events);
};

/** Success events are spaced a second apart, but the first one after a failure
 *  is always kept: "in a row" must mean nothing worked in between. */
export const recordAutoscalerSuccess = (
  series: AutoscalerHealthSeries,
  key: string,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { ok: 1 }, when);
  const last = log.lastSuccess.get(name);
  if (last !== undefined && when - last < SUCCESS_SPACING_MS) return;
  log.lastSuccess.set(name, when);
  capped(log.lastSuccess);
  append(series, { at: when, key, kind: "success", ok: true });
};

export const recordAutoscalerProblem = (
  series: AutoscalerHealthSeries,
  key: string,
  kind: AutoscalerFailureKind,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  count(name, { failed: 1 }, when);
  log.lastSuccess.delete(name);
  append(series, { at: when, key, kind, ok: false });
};

const read = (value: unknown, name: string): unknown =>
  value instanceof Object ? Reflect.get(value, name) : undefined;

const MAX_CAUSES = 5;
const causesOf = (error: unknown) => {
  const chain: unknown[] = [];
  for (
    let link = error;
    link instanceof Object &&
    chain.length < MAX_CAUSES &&
    !chain.includes(link);
    link = read(link, "cause")
  )
    chain.push(link);
  return chain;
};

const kindOf = (error: unknown): AutoscalerFailureKind => {
  const text = ["name", "code", "message"]
    .map((name) => read(error, name))
    .filter((part) => typeof part === "string")
    .join(" ");
  const status = Number(read(error, "status") ?? read(error, "statusCode"));
  if (
    /quota|limit exceeded|LimitExceeded|InsufficientInstanceCapacity|droplet limit|out of capacity/iu.test(
      text,
    )
  )
    return "quota";
  if (
    status === 401 ||
    status === 403 ||
    /unauthori[sz]ed|access.?denied|forbidden|permission denied|invalid token/iu.test(
      text,
    )
  )
    return "credentials";
  if (
    status === 429 ||
    /rate.?limit|throttl|slow.?down|too many requests/iu.test(text)
  )
    return "busy";
  if (
    status === 408 ||
    status === 504 ||
    /TimeoutError|ETIMEDOUT|timed? ?out/iu.test(text)
  )
    return "timeout";
  if (
    (status >= 500 && status < 600) ||
    /ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|EPIPE|fetch failed|unable to connect/iu.test(
      text,
    )
  )
    return "down";
  if (status >= 400 && status < 500) return "rejected";
  return "error";
};

/** The first cause that says more than "it failed". */
export const autoscalerFailureKind = (error: unknown): AutoscalerFailureKind =>
  causesOf(error)
    .map(kindOf)
    .find((kind) => kind !== "error") ?? "error";

export const recordAutoscalerFailure = (
  series: AutoscalerHealthSeries,
  key: string,
  error: unknown,
) => recordAutoscalerProblem(series, key, autoscalerFailureKind(error));

/** Run something and record how it went. */
export const watchAutoscaler = async <Result>(
  series: AutoscalerHealthSeries,
  key: string,
  run: () => Promise<Result> | Result,
): Promise<Result> => {
  try {
    const result = await run();
    recordAutoscalerSuccess(series, key);
    return result;
  } catch (error) {
    recordAutoscalerFailure(series, key, error);
    throw error;
  }
};

/** A new autoscaler's number, for its snapshot. */
export const autoscalerId = () => ++log.idCount;

export const updateAutoscalerSnapshot = (
  id: number,
  change: Partial<AutoscalerSnapshot>,
) => {
  const current = log.snapshots.get(id) ?? {
    atMaxUnderPressure: false,
    evaluatedAt: 0,
    intervalMs: 0,
    running: false,
    signals: 0,
    signalsRead: 0,
    startedAt: 0,
  };
  log.snapshots.delete(id);
  log.snapshots.set(id, { ...current, ...change });
  capped(log.snapshots);
};

export const autoscalerSnapshots = () => [...log.snapshots.values()];

export const autoscalerCounts = (
  series: AutoscalerHealthSeries,
  key: string,
  since: number,
) => {
  const total: AutoscalerHealthCounts = { failed: 0, ok: 0 };
  for (const [minute, counts] of log.counts.get(`${series}:${key}`) ?? []) {
    if (minute + MINUTE <= since) continue;
    total.failed += counts.failed;
    total.ok += counts.ok;
  }
  return total;
};

export const autoscalerHealthEvents = (series: AutoscalerHealthSeries) => {
  const oldest = Date.now() - RETENTION_MS;
  return (log.series.get(series) ?? []).filter((event) => event.at >= oldest);
};

/** Forget everything recorded, for tests. */
export const clearAutoscalerHealthLog = () => {
  log.counts.clear();
  log.lastSuccess.clear();
  log.series.clear();
  log.snapshots.clear();
  outstanding.clear();
};

const reviewKey = Symbol.for("@absolutejs/autoscaler/outstanding");
const outstanding: Set<string> =
  Reflect.get(globalThis, reviewKey) ?? new Set<string>();
Reflect.set(globalThis, reviewKey, outstanding);
export function trackOutstanding(fleet: string, pending: boolean) {
  if (pending) {
    outstanding.add(fleet);
    capped(outstanding);
  } else outstanding.delete(fleet);
}
export const outstandingCount = () => outstanding.size;

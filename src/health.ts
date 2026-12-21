/**
 * `@absolutejs/autoscaler/health` — the health checks of the autoscaler, for
 * `@absolutejs/health`. Each check is described, so a status page can import
 * it: what it is called, what a failure means, and whether the public sees it.
 * All of them are for the team.
 *
 *   const checker = createHealthChecker({ checks: createAutoscalerHealthChecks() });
 *
 * Nothing to wire, and quiet is never broken: an app with no autoscaler
 * passes. No message holds an instance id, metadata or an observed value.
 */
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import {
  autoscalerCounts,
  outstandingCount,
  autoscalerHealthEvents,
  autoscalerSnapshots,
  type AutoscalerFailureKind,
  type AutoscalerHealthEvent,
  type AutoscalerHealthSeries,
} from "./healthLog";

export {
  clearAutoscalerHealthLog,
  type AutoscalerHealthEvent,
} from "./healthLog";

export type AutoscalerHealthCheckName =
  | "autoscaler_signals"
  | "autoscaler_actuator"
  | "autoscaler_outstanding"
  | "autoscaler_loop"
  | "autoscaler_capacity"
  | "autoscaler_fleet"
  | "autoscaler_audit"
  | "autoscaler_hooks";

export type AutoscalerHealthOptions = {
  /** Suggested status page heading, for checks you make public. */
  group?: string;
  /** The window failures are counted over. Default 15 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check. Default 3.
   *  Refused credentials and a provider quota fail at once. */
  failAfter?: number;
  /** Share of calls to the app's hooks failing that warns. Default 0.01. */
  warnShare?: number;
  /** A running loop with no evaluation for this many intervals fails
   *  `autoscaler_loop`. Default 3. */
  stalledIntervals?: number;
  /** An instance pending this long warns. Default 15 min. */
  pendingAfterMs?: number;
  /** An instance left draining this long warns: it still runs. Default 30 min. */
  drainingAfterMs?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly AutoscalerHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<
    Record<AutoscalerHealthCheckName, Partial<HealthDescription>>
  >;
  /** Clock, for tests. */
  now?: () => number;
};

const SOURCE = "@absolutejs/autoscaler";
const MINUTE = 60_000;
const DEFAULT_WINDOW_MS = 15 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_FAIL_AFTER = 3;
const DEFAULT_WARN_SHARE = 0.01;
const DEFAULT_STALLED_INTERVALS = 3;
const DEFAULT_PENDING_MS = 15 * MINUTE;
const DEFAULT_DRAINING_MS = 30 * MINUTE;
/* Half of them failing is broken, even when others get through. */
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;

/* These stay until something changes, so one is enough. */
const LASTING: readonly AutoscalerHealthEvent["kind"][] = [
  "credentials",
  "quota",
];
const REASONS: Partial<Record<AutoscalerFailureKind, string>> = {
  busy: ": it is rate limiting the calls",
  credentials: ": the key or token is refused",
  down: ": it can't be reached",
  quota: ": the provider's quota or capacity is reached",
  rejected: ": it refuses what is sent",
  timeout: ": it doesn't answer in time",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly AutoscalerHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, one: string, many: string) =>
  `${count} ${count === 1 ? one : many}`;
const times = (count: number) => plural(count, "time", "times");
const minutes = (ms: number) => `${Math.round(ms / MINUTE)} min`;

const reason = (events: readonly AutoscalerHealthEvent[]) => {
  const [first] = events;
  return first &&
    first.kind !== "success" &&
    events.every((event) => event.kind === first.kind)
    ? (REASONS[first.kind] ?? "")
    : "";
};

/* For what people can do without: it never takes the status page down. */
const atMostWarn = (result: CheckResult): CheckResult =>
  result.status === "fail" ? { ...result, status: "warn" } : result;

export const createAutoscalerHealthChecks = (
  options: AutoscalerHealthOptions = {},
) => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const warnShare = options.warnShare ?? DEFAULT_WARN_SHARE;
  const stalledIntervals =
    options.stalledIntervals ?? DEFAULT_STALLED_INTERVALS;
  const pendingAfterMs = options.pendingAfterMs ?? DEFAULT_PENDING_MS;
  const drainingAfterMs = options.drainingAfterMs ?? DEFAULT_DRAINING_MS;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const excluded = new Set(options.exclude ?? []);
  const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: AutoscalerHealthCheckName,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    const audience =
      options.describe?.[name]?.audience ?? description.audience ?? "team";
    checks.push({
      check: async () => graced(await check()),
      describe: {
        impact: "degraded",
        ...(options.group && audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        audience,
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each part is judged by itself, so one that always fails can't hide behind
   * the others. */
  const judge = (
    series: AutoscalerHealthSeries,
    words: { failed: string; working: string },
    settings: { share?: number } = {},
  ) => {
    const since = now() - windowMs;
    const tolerated = settings.share ?? 0;
    const events = autoscalerHealthEvents(series).filter(
      (event) => event.at >= since,
    );
    const byPart = Map.groupBy(events, (event) => event.key);
    const parts = [...byPart].map(([key, own]) => {
      const counts = autoscalerCounts(series, key, since);
      return {
        counts,
        failures: own.filter((event) => !event.ok),
        key,
        row: failuresInRow(own),
        share: counts.failed / Math.max(1, counts.failed + counts.ok),
      };
    });
    const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
    const observed = {
      failing: parts
        .filter((part) => part.failures.length > 0)
        .map((part) => part.key),
      failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
      failuresInRow: worst[0]?.row.length ?? 0,
      successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
      windowMs,
    };
    const stays = worst.find(({ row }) => {
      const last = row.at(-1);
      return last !== undefined && LASTING.includes(last.kind);
    });
    if (stays)
      return verdict(
        "fail",
        `${words.failed}${reason(stays.row.slice(-1))}`,
        observed,
      );
    const [longest] = worst;
    if (longest && longest.row.length >= failAfter)
      return verdict(
        "fail",
        `${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`,
        observed,
      );
    const message = (part: (typeof parts)[number]) =>
      `${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`;
    const broken = parts.find(
      ({ counts, share }) =>
        counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE && share >= BROKEN_SHARE,
    );
    if (broken) return verdict("fail", message(broken), observed);
    const some = parts.find(
      ({ failures, share }) => failures.length > 0 && share >= tolerated,
    );
    if (some) return verdict("warn", message(some), observed);
    return verdict("pass", words.working, observed);
  };

  /* Snapshots of autoscalers that evaluated within the window. */
  const recent = () =>
    autoscalerSnapshots().filter(
      (snapshot) => snapshot.evaluatedAt >= now() - windowMs,
    );

  add(
    "autoscaler_signals",
    {
      impact: "partial_outage",
      summary:
        "Load can't be read, so the fleet doesn't grow or shrink with it. With no signal readable at all, the autoscaler enforces only the configured bounds. `observed.failing` names the signals.",
      title: "Reading load",
    },
    () => {
      const blind = recent().filter(
        (snapshot) => snapshot.signals > 0 && snapshot.signalsRead === 0,
      ).length;
      const result = judge("signals", {
        failed: "Reading a load signal failed",
        working: "Load signals are read",
      });
      const observed = { ...result.observed, blind };
      return blind > 0
        ? verdict(
            "fail",
            `No load signal can be read, so ${plural(blind, "autoscaler enforces", "autoscalers enforce")} only capacity bounds`,
            observed,
          )
        : { ...result, observed };
    },
  );

  add(
    "autoscaler_actuator",
    {
      impact: "partial_outage",
      summary:
        "Instances can't be listed, started, drained or removed, so the fleet can't follow load. A refused token or a reached provider quota fails at once.",
      title: "Changing the fleet",
    },
    () =>
      judge("actuator", {
        failed: "Changing the fleet failed",
        working: "The fleet can be changed",
      }),
  );

  add(
    "autoscaler_outstanding",
    {
      impact: "partial_outage",
      summary:
        "A fleet has an outstanding operation. Verify that the writer has stopped and reconcile provider effects before clearing a stranded operation.",
      title: "Outstanding fleet changes",
    },
    () => {
      const count = outstandingCount();
      return verdict(
        count ? "warn" : "pass",
        count ? "Fleet changes outstanding" : "No outstanding changes observed",
        { count },
      );
    },
  );
  add(
    "autoscaler_loop",
    {
      impact: "partial_outage",
      summary:
        "A started autoscaler has stopped evaluating, usually because a call to the provider hangs. The fleet stays as it is until it moves again.",
      title: "Autoscaler running",
    },
    () => {
      const stalled = autoscalerSnapshots().filter(
        (snapshot) =>
          snapshot.running &&
          now() - Math.max(snapshot.evaluatedAt, snapshot.startedAt) >
            stalledIntervals * snapshot.intervalMs,
      ).length;
      const observed = { stalled, stalledIntervals };
      return stalled > 0
        ? verdict(
            "fail",
            `${plural(stalled, "autoscaler hasn't", "autoscalers haven't")} evaluated in over ${stalledIntervals} intervals`,
            observed,
          )
        : verdict("pass", "Autoscalers evaluate on time", observed);
    },
  );

  add(
    "autoscaler_capacity",
    {
      summary:
        "Load is over the scale-up target, but the fleet is at its maximum, so it can't grow. Raise `policy.max` or expect slower answers.",
      title: "Room to grow",
    },
    () => {
      const full = recent().filter(
        (snapshot) => snapshot.atMaxUnderPressure,
      ).length;
      const observed = { atMax: full };
      return full > 0
        ? verdict(
            "warn",
            `${plural(full, "fleet is", "fleets are")} at its maximum with load over target`,
            observed,
          )
        : verdict("pass", "Fleets have room to grow", observed);
    },
  );

  add(
    "autoscaler_fleet",
    {
      summary:
        "An instance has been starting for too long, or was drained but never removed, so it still runs and costs money. Check it at the provider.",
      title: "Instances starting and leaving",
    },
    () => {
      const at = now();
      const snapshots = recent();
      const pending = snapshots.filter(
        (snapshot) =>
          snapshot.oldestPendingSince !== undefined &&
          at - snapshot.oldestPendingSince >= pendingAfterMs,
      ).length;
      const draining = snapshots.filter(
        (snapshot) =>
          snapshot.oldestDrainingSince !== undefined &&
          at - snapshot.oldestDrainingSince >= drainingAfterMs,
      ).length;
      const observed = { draining, pending };
      if (draining > 0)
        return verdict(
          "warn",
          `An instance has been draining for over ${minutes(drainingAfterMs)} and still runs`,
          observed,
        );
      if (pending > 0)
        return verdict(
          "warn",
          `An instance has been starting for over ${minutes(pendingAfterMs)}`,
          observed,
        );
      return verdict("pass", "Instances start and leave on time", observed);
    },
  );

  add(
    "autoscaler_audit",
    {
      summary:
        "Scaling decisions can't be written to the audit trail. Scaling still works.",
      title: "Recording scaling decisions",
    },
    () =>
      atMostWarn(
        judge("audit", {
          failed: "Recording a scaling decision failed",
          working: "Scaling decisions are recorded",
        }),
      ),
  );

  add(
    "autoscaler_hooks",
    {
      summary:
        "The app's `onDecision` or `onError` throws. A throwing `onDecision` fails the step it reports, after the fleet was changed.",
      title: "The app's autoscaler hooks",
    },
    () =>
      atMostWarn(
        judge(
          "hooks",
          {
            failed: "One of the app's autoscaler hooks failed",
            working: "The app's autoscaler hooks work",
          },
          { share: warnShare },
        ),
      ),
  );

  return checks;
};

/**
 * @absolutejs/autoscaler — horizontal-scaling policy substrate.
 *
 * The package contributes the **decision** half of a PaaS
 * autoscaler. The actuator half — actually provisioning a VM /
 * draining a pod / killing a process — lives in the control plane
 * via the `Actuator` interface, so the substrate stays cloud-
 * agnostic.
 *
 * Loop:
 *
 *   read signals → combine into a single score (0..1+) →
 *   compare against scaleUp / scaleDown thresholds →
 *   if past threshold and cooldown elapsed, ask actuator to
 *   spawn N / drain N / terminate N instances within min/max.
 *
 * Signals are pluggable: each returns a `score` and an `observed`
 * snapshot. Combine strategy defaults to `'max'` ("worst-pressure
 * wins" — the safe choice for elasticity), with `'avg'` and
 * a custom function as overrides.
 *
 * The substrate is intentionally narrow: no opinion on what a
 * "signal" really is, no opinion on what an "instance" really is.
 * That's why the same package fits a 10-VM fleet AND a 10000-isolate
 * fleet on one box AND a pod-per-tenant cluster — the actuator
 * defines what "instance" means.
 */

import {
  autoscalerId,
  trackOutstanding,
  recordAutoscalerFailure,
  recordAutoscalerSuccess,
  updateAutoscalerSnapshot,
  watchAutoscaler,
} from "./healthLog";

// =============================================================================
// Audit interface — narrow + optional
// =============================================================================

export type AutoscalerAuditLike = {
  append: (event: {
    kind: string;
    actor?: string;
    target?: string;
    metadata?: Record<string, unknown>;
  }) => Promise<void> | void;
};

// =============================================================================
// Signals
// =============================================================================

import type { FleetState, FleetStore, FleetOperation } from "./store";
export { createMemoryFleetStore } from "./store";
export type {
  FleetState,
  FleetStore,
  FleetOperation,
  FleetReview,
} from "./store";
type Maybe<T> = T | Promise<T>;
export type SignalReading = {
  score: number;
  observedAt: number;
  observed?: Record<string, unknown>;
};
export type Signal = {
  name: string;
  weight?: number;
  read: (signal: AbortSignal) => Maybe<SignalReading>;
};
const validName = (name: string) =>
  typeof name === "string" && name.trim().length > 0 && name === name.trim();
const nonnegative = (x: number) => Number.isFinite(x) && x >= 0;
const integer = (x: number) => Number.isSafeInteger(x) && x >= 0;
const positive = (x: number) => integer(x) && x > 0;
const duration = (x: number) => positive(x) && x <= 2_147_483_647;

const targets = new WeakMap<Signal, number>();
export const ratioSignal = (
  name: string,
  target: number,
  read: (signal: AbortSignal) => Maybe<{ value: number; observedAt: number }>,
  options: { weight?: number; observedKey?: string } = {},
): Signal => {
  if (
    !validName(name) ||
    !Number.isFinite(target) ||
    target <= 0 ||
    typeof read !== "function" ||
    (options.weight !== undefined && !nonnegative(options.weight))
  )
    throw new Error("autoscaler: invalid ratio signal or target");
  const result: Signal = {
    name,
    weight: options.weight,
    read: async (signal) => {
      const { value, observedAt } = await read(signal);
      if (
        !nonnegative(value) ||
        !integer(observedAt) ||
        !Number.isFinite(value / target)
      )
        throw new Error("autoscaler: invalid ratio observation");
      return {
        score: value / target,
        observedAt,
        observed: { [options.observedKey ?? name]: value, target },
      };
    },
  };
  targets.set(result, target);
  return result;
};

export type ScalingThreshold = {
  /** Pressure score that triggers the action. */
  threshold: number;
  /** Minimum ms between actions in this direction. Default 60_000. */
  cooldownMs?: number;
  /** Instances to add/remove per trigger. Default 1. */
  step?: number;
};

export type AutoscalerPolicy = {
  min: number;
  max: number;
  scaleUp: ScalingThreshold;
  scaleDown: ScalingThreshold;
};

export const createPolicy = (policy: AutoscalerPolicy): AutoscalerPolicy => {
  if (!Number.isSafeInteger(policy.min) || policy.min < 0) {
    throw new Error(
      `autoscaler: min must be a non-negative integer (got ${policy.min})`,
    );
  }
  if (!Number.isSafeInteger(policy.max) || policy.max < policy.min) {
    throw new Error(
      `autoscaler: max (${policy.max}) must be an integer >= min (${policy.min})`,
    );
  }
  if (policy.scaleDown.threshold >= policy.scaleUp.threshold) {
    throw new Error(
      `autoscaler: scaleDown threshold (${policy.scaleDown.threshold}) must be < scaleUp threshold (${policy.scaleUp.threshold}) — otherwise flapping`,
    );
  }
  if (policy.scaleUp.threshold <= 0) {
    throw new Error(`autoscaler: scaleUp threshold must be > 0`);
  }
  for (const band of [policy.scaleUp, policy.scaleDown]) {
    if (
      !nonnegative(band.threshold) ||
      (band.step !== undefined && !positive(band.step)) ||
      (band.cooldownMs !== undefined && !integer(band.cooldownMs))
    )
      throw new Error("autoscaler: invalid threshold, step or cooldown");
  }
  return {
    min: policy.min,
    max: policy.max,
    scaleUp: { ...policy.scaleUp },
    scaleDown: { ...policy.scaleDown },
  };
};

// =============================================================================
// Actuator
// =============================================================================

export type Instance = {
  id: string;
  state: "pending" | "ready" | "draining" | "terminated";
  /** `Date.now()` when the actuator first reported this instance. */
  createdAt?: number;
  /** Free-form actuator metadata (region, ip, etc.). */
  metadata?: Record<string, unknown>;
};

export type MutationContext = {
  signal: AbortSignal;
  fleetId: string;
  operationId: string;
  revision: number;
};
export type Actuator = {
  /** Return the current fleet. Only `'pending'` and `'ready'` count toward capacity. */
  list: (signal: AbortSignal) => Promise<Instance[]> | Instance[];
  /**
   * Provision one new instance. Returns the new record; the
   * substrate doesn't poll for readiness — that's an actuator
   * concern (block in `spawn` or accept that `list()` will surface
   * the `'pending'` state until ready).
   */
  spawn: (context: MutationContext) => Promise<Instance> | Instance;
  /**
   * Stop sending new work to this instance. Returns once the
   * instance is marked `'draining'`. Implementations typically
   * remove the instance from the load balancer.
   */
  drain: (id: string, context: MutationContext) => Promise<void> | void;
  /**
   * Permanently remove the instance. Called AFTER `drain` returns.
   * Implementations actually destroy the VM / kill the process.
   */
  terminate: (id: string, context: MutationContext) => Promise<void> | void;
};

// =============================================================================
// Engine — evaluation + decision
// =============================================================================

export type CombineStrategy =
  | "max"
  | "avg"
  | ((
      readings: Array<{ signal: string; score: number; weight: number }>,
    ) => number);

export type Action = "scale-up" | "scale-down" | "hold";

export type Member = Pick<Instance, "id" | "state" | "createdAt">;
export type Decision = {
  action: Action;
  score: number | null;
  currentCount: number;
  desiredCount: number;
  reason: string;
  at: number;
  fleetId: string;
  revision: number;
  policyKey: string;
  members: Member[];
  victims: string[];
  readings: Array<{
    signal: string;
    score: number | null;
    observedAt?: number;
    observed?: Record<string, unknown>;
    failed?: boolean;
    error?: string;
  }>;
};
export type AutoscalerOptions = {
  fleetId: string;
  store: FleetStore;
  maxSignalAgeMs: number;
  readTimeoutMs?: number;
  actuatorTimeoutMs?: number;
  policy: AutoscalerPolicy;
  signals: Signal[];
  actuator: Actuator;
  combine?: CombineStrategy;
  /**
   * Chooses what a scale-down removes, from the active members. Return at most
   * `count` of their IDs, or none to hold. Runs again when a saved decision is
   * applied, and a different answer makes that decision stale. Default: newest
   * first, breaking ties by ID.
   */
  selectVictims?: (
    candidates: Member[],
    count: number,
  ) => Maybe<readonly string[]>;
  /** Change this when the meaning of signals, victim selection or custom combination changes. */
  policyVersion?: string;
  audit?: AutoscalerAuditLike;
  actor?: string;
  intervalMs?: number;
  clock?: () => number;
  onError?: (error: unknown) => void;
  onDecision?: (decision: Decision) => void;
};
export type Reconciliation = {
  operationId: string;
  revision: number;
  reviewer: string;
  reason: string;
  /** Confirm the prior writer is fenced and all provider effects have settled. */
  confirmedSettled: true;
  expectedInstances: Instance[];
};
export type AutoscalerMetrics = {
  evaluations: number;
  scaleUps: number;
  scaleDowns: number;
  holds: number;
  errors: number;
  lastScore: number | null;
  lastAction: Action;
  lastAt: number;
};
export type Autoscaler = {
  evaluate: () => Promise<Decision>;
  applyDecision: (
    decision: Decision,
    options?: { maxAgeMs?: number },
  ) => Promise<Decision>;
  step: () => Promise<Decision>;
  start: () => void;
  stop: () => void;
  running: () => boolean;
  metrics: () => AutoscalerMetrics;
  state: () => Promise<FleetState>;
  reconcile: (review: Reconciliation) => Promise<FleetState>;
};
export class AutoscalerReviewRequiredError extends Error {
  /** `cause` is the failure that left the operation outstanding, when this
   *  process saw it. */
  constructor(
    readonly operation: FleetOperation,
    options?: ErrorOptions,
  ) {
    super(
      "autoscaler: reconcile the outstanding fleet operation before writing",
      options,
    );
    this.name = "AutoscalerReviewRequiredError";
  }
}
/**
 * Thrown by an actuator's `spawn` or `drain` when the call certainly had no
 * effect, such as a provider refusing the request. Nothing is outstanding, so
 * no review is needed. Never throw it for a timeout, a lost connection or any
 * other unknown outcome.
 */
export class AutoscalerOperationDeclinedError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "AutoscalerOperationDeclinedError";
  }
}
export class StaleAutoscalerDecisionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StaleAutoscalerDecisionError";
  }
}

const combineReadings = (
  strategy: CombineStrategy,
  readings: Array<{ signal: string; score: number; weight: number }>,
): number => {
  if (readings.length === 0) return 0;
  if (typeof strategy === "function") return strategy(readings);
  if (strategy === "max") {
    let max = -Infinity;
    for (const r of readings) if (r.score > max) max = r.score;
    return max === -Infinity ? 0 : max;
  }
  // 'avg' — weighted mean. Zero-weight rows are ignored.
  let sum = 0;
  let totalWeight = 0;
  for (const r of readings) {
    if (r.weight <= 0) continue;
    sum += r.score * r.weight;
    totalWeight += r.weight;
  }
  return totalWeight === 0 ? 0 : sum / totalWeight;
};

function stale(message: string): never {
  throw new StaleAutoscalerDecisionError("autoscaler: " + message);
}
function membersOf(instances: Instance[]): Member[] {
  if (!Array.isArray(instances)) throw new Error("Invalid fleet listing");
  const seen = new Set<string>();
  return Array.from(instances)
    .map(({ id, state, createdAt }) => {
      if (
        !validName(id) ||
        seen.has(id) ||
        !["ready", "pending", "draining", "terminated"].includes(state) ||
        (createdAt !== undefined && !integer(createdAt))
      )
        throw new Error("Invalid or duplicate fleet member");
      seen.add(id);
      return { id, state, createdAt };
    })
    .sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
}
const active = (item: Member) =>
  item.state === "pending" || item.state === "ready";
const sameMembers = (a: Member[], b: Member[]) =>
  a.length === b.length &&
  a.every(
    (item, i) =>
      item.id === b[i]?.id &&
      item.state === b[i]?.state &&
      item.createdAt === b[i]?.createdAt,
  );

// A deadline cannot cancel a remote write. Keep an outstanding intent until
// an operator has verified the provider outcome, even if the call later resolves.
async function bounded<T>(
  ms: number,
  run: (signal: AbortSignal) => Maybe<T>,
): Promise<T> {
  const controller = new AbortController();
  const started = performance.now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const error = new Error("autoscaler: timeout");
  try {
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        reject(error);
        controller.abort();
      }, ms);
    });
    const result = await Promise.race([
      timeout,
      Promise.resolve().then(() => run(controller.signal)),
    ]);
    if (performance.now() - started >= ms) {
      controller.abort();
      throw error;
    }
    return result;
  } finally {
    clearTimeout(timer);
  }
}
export const createAutoscaler = (options: AutoscalerOptions): Autoscaler => {
  const {
    fleetId,
    store,
    actuator,
    maxSignalAgeMs,
    clock = Date.now,
    readTimeoutMs = 5000,
    actuatorTimeoutMs = 60000,
    combine = "max",
    intervalMs = 30000,
    policyVersion = "",
  } = options;
  const policy = createPolicy(options.policy);
  const up = policy.scaleUp,
    down = policy.scaleDown;
  if (
    !validName(fleetId) ||
    typeof store?.read !== "function" ||
    typeof store.compareAndSet !== "function" ||
    !positive(maxSignalAgeMs) ||
    !duration(intervalMs) ||
    !duration(readTimeoutMs) ||
    !duration(actuatorTimeoutMs) ||
    typeof clock !== "function" ||
    (options.selectVictims !== undefined &&
      typeof options.selectVictims !== "function") ||
    !Array.isArray(options.signals) ||
    ![
      actuator?.list,
      actuator?.spawn,
      actuator?.drain,
      actuator?.terminate,
    ].every((x) => typeof x === "function")
  )
    throw new Error(
      "autoscaler: invalid fleet, store, actuator, signals or timing options",
    );
  if (
    typeof policyVersion !== "string" ||
    (typeof combine === "function"
      ? !validName(policyVersion)
      : combine !== "max" && combine !== "avg")
  )
    throw new Error(
      "autoscaler: invalid combine strategy or missing policyVersion",
    );
  const names = new Set<string>();
  const signals = Array.from(options.signals).map((s) => {
    if (
      !validName(s.name) ||
      names.has(s.name) ||
      typeof s.read !== "function" ||
      (s.weight !== undefined && !nonnegative(s.weight))
    )
      throw new Error("autoscaler: invalid or duplicate signal");
    names.add(s.name);
    return {
      target: targets.get(s),
      name: s.name,
      weight: s.weight ?? 1,
      read: s.read.bind(s),
    };
  });
  if (combine === "avg" && signals.length && !signals.some((s) => s.weight > 0))
    throw new Error("autoscaler: avg needs a positive weight");
  const band = (b: ScalingThreshold) => [
    b.threshold,
    b.step ?? 1,
    b.cooldownMs ?? 60000,
  ];
  const policyKey = JSON.stringify([
    policyVersion,
    policy.min,
    policy.max,
    band(up),
    band(down),
    maxSignalAgeMs,
    readTimeoutMs,
    actuatorTimeoutMs,
    typeof combine === "function" ? "custom" : combine,
    ...(options.selectVictims ? ["custom-victims"] : []),
    signals.map((s) => [s.name, s.weight, s.target]),
  ]);
  const now = () => {
    const t = clock();
    if (!integer(t)) throw new Error("Invalid autoscaler clock");
    return t;
  };
  const metrics: AutoscalerMetrics = {
    errors: 0,
    evaluations: 0,
    holds: 0,
    lastAction: "hold",
    lastAt: 0,
    lastScore: null,
    scaleDowns: 0,
    scaleUps: 0,
  };
  const healthId = autoscalerId();
  const snapshot = (change: Parameters<typeof updateAutoscalerSnapshot>[1]) =>
    updateAutoscalerSnapshot(healthId, change);
  snapshot({ intervalMs, signals: signals.length });
  const report = (e: unknown) => {
    metrics.errors++;
    if (options.onError)
      void watchAutoscaler("hooks", "onError", () =>
        options.onError?.(e),
      ).catch(() => {});
  };
  const audit = async (kind: string, metadata: Record<string, unknown>) => {
    const sink = options.audit;
    if (!sink) return;
    await watchAutoscaler("audit", "append", () =>
      bounded(actuatorTimeoutMs, () =>
        sink.append({
          kind: "autoscaler." + kind,
          actor: options.actor,
          target: fleetId,
          metadata,
        }),
      ),
    ).catch(report);
  };
  const state = async () => {
    const value = structuredClone(await store.read(fleetId));
    if (
      !integer(value.revision) ||
      [value.lastUp, value.lastDown].some(
        (t) => t !== undefined && !integer(t),
      ) ||
      (value.pending !== undefined && !validName(value.pending?.id))
    )
      throw new Error("Invalid fleet state");
    trackOutstanding(fleetId, !!value.pending);
    return value;
  };
  const save = async (current: FleetState, change: Partial<FleetState>) => {
    const next = { ...current, ...change, revision: current.revision + 1 };
    if (
      !positive(next.revision) ||
      (await store.compareAndSet(
        fleetId,
        current.revision,
        structuredClone(next),
      )) !== true
    )
      stale("fleet revision changed");
    if (!next.pending) trackOutstanding(fleetId, false);
    return next;
  };
  const list = () =>
    watchAutoscaler("actuator", "list", async () =>
      membersOf(
        await bounded(actuatorTimeoutMs, (signal) => actuator.list(signal)),
      ),
    );
  const fresh = (at: number, t: number) =>
    integer(at) && at <= t && t - at <= maxSignalAgeMs;
  const outstanding = new Set<string>();
  const sample = async (): Promise<Decision["readings"]> => {
    const results = await Promise.all(
      signals.map(async (s) => {
        try {
          if (outstanding.has(s.name))
            throw new Error("Previous signal still running");
          const reading = await bounded(readTimeoutMs, async (signal) => {
            if (outstanding.has(s.name))
              throw new Error("Signal already running");
            outstanding.add(s.name);
            try {
              return await s.read(signal);
            } finally {
              outstanding.delete(s.name);
            }
          });
          if (!nonnegative(reading.score) || !fresh(reading.observedAt, now()))
            throw new Error("Invalid or stale observation");
          return {
            signal: s.name,
            score: reading.score,
            observedAt: reading.observedAt,
            observed: reading.observed,
          };
        } catch (e) {
          recordAutoscalerFailure("signals", s.name, e);
          return {
            signal: s.name,
            score: null,
            failed: true,
            error: "Signal unavailable",
          };
        }
      }),
    );
    return results;
  };
  const chooseVictims = async (candidates: Member[], count: number) => {
    const select = options.selectVictims;
    if (!select)
      return candidates
        .sort((a, b) => (b.createdAt ?? 0) - (a.createdAt ?? 0))
        .slice(0, count)
        .map((i) => i.id);
    const ids = new Set(candidates.map((i) => i.id));
    const chosen = await bounded(readTimeoutMs, async () =>
      select(structuredClone(candidates), count),
    );
    if (
      !Array.isArray(chosen) ||
      chosen.length > count ||
      new Set(chosen).size !== chosen.length ||
      chosen.some((id) => !ids.has(id))
    )
      throw new Error("autoscaler: invalid victim selection");
    return [...chosen];
  };
  const evaluate = async (): Promise<Decision> => {
    const initial = await state();
    if (initial.pending)
      throw new AutoscalerReviewRequiredError(initial.pending);
    const readings = await sample();
    const members = await list();
    const at = now();
    const usable = readings.flatMap((r, index) => {
      if (r.failed) return [];
      if (!fresh(r.observedAt!, at)) {
        recordAutoscalerFailure(
          "signals",
          r.signal,
          new Error("Stale observation"),
        );
        readings[index] = {
          signal: r.signal,
          score: null,
          failed: true,
          error: "Stale observation",
        };
        return [];
      }
      recordAutoscalerSuccess("signals", r.signal);
      return [
        { score: r.score!, signal: r.signal, weight: signals[index]!.weight },
      ];
    });
    const currentCount = members.filter(active).length;
    const blind = !usable.length;
    let score: number | null = null;
    if (!blind && (combine !== "avg" || usable.some((r) => r.weight > 0))) {
      try {
        const combined = combineReadings(
          combine,
          usable.map((r) => ({ ...r })),
        );
        if (nonnegative(combined)) score = combined;
        else throw new Error("Invalid combined score");
      } catch {
        recordAutoscalerFailure(
          "signals",
          "combine",
          new Error("Invalid combination"),
        );
      }
    }
    let action: Action = "hold",
      desiredCount = currentCount,
      reason = "within bands";
    if (currentCount < policy.min) {
      action = "scale-up";
      desiredCount = policy.min;
      reason =
        "below min instances (" + currentCount + " < " + policy.min + ")";
    } else if (currentCount > policy.max) {
      action = "scale-down";
      desiredCount = policy.max;
      reason =
        "above max instances (" + currentCount + " > " + policy.max + ")";
    } else if (score === null) reason = "no signal could be read; holding";
    else if (score >= up.threshold) {
      if (at - (initial.lastUp ?? -Infinity) < (up.cooldownMs ?? 60000))
        reason = "scale-up cooldown";
      else if (currentCount >= policy.max)
        reason = "at max instances (" + policy.max + ")";
      else {
        action = "scale-up";
        desiredCount = Math.min(policy.max, currentCount + (up.step ?? 1));
        reason = "score " + score + " >= " + up.threshold;
      }
    } else if (score <= down.threshold) {
      if (usable.length !== signals.length)
        reason = "incomplete observations; holding";
      else if (
        at - (initial.lastDown ?? -Infinity) <
        (down.cooldownMs ?? 60000)
      )
        reason = "scale-down cooldown";
      else if (currentCount <= policy.min)
        reason = "at min instances (" + policy.min + ")";
      else {
        action = "scale-down";
        desiredCount = Math.max(policy.min, currentCount - (down.step ?? 1));
        reason = "score " + score + " <= " + down.threshold;
      }
    }
    const oldest = (state: Instance["state"]) =>
      members.reduce<number | undefined>(
        (min, m) =>
          m.state === state && m.createdAt !== undefined
            ? Math.min(min ?? Infinity, m.createdAt)
            : min,
        undefined,
      );
    snapshot({
      atMaxUnderPressure:
        score !== null && score >= up.threshold && currentCount >= policy.max,
      evaluatedAt: at,
      oldestDrainingSince: oldest("draining"),
      oldestPendingSince: oldest("pending"),
      signalsRead: usable.length,
    });
    let victims: string[] = [];
    if (action === "scale-down") {
      victims = await chooseVictims(
        members.filter(active),
        currentCount - desiredCount,
      );
      desiredCount = currentCount - victims.length;
      if (!victims.length) {
        action = "hold";
        reason += "; no instance can be removed";
      }
    }
    return {
      action,
      at,
      score,
      reason,
      currentCount,
      desiredCount,
      readings,
      victims,
      members,
      fleetId,
      policyKey,
      revision: initial.revision,
    };
  };
  const assertAge = (at: number, age: number) => {
    const t = now();
    if (!integer(at) || at > t || t - at > age)
      stale("decision is stale or dated in the future");
  };
  const execute = async (
    saved?: Decision,
    age = maxSignalAgeMs,
    scheduled?: number,
  ) => {
    if (!integer(age)) throw new Error("Invalid decision maxAgeMs");
    const limit = Math.min(age, maxSignalAgeMs);
    if (saved) assertAge(saved.at, limit);
    const plan = await evaluate();
    if (
      saved &&
      (saved.fleetId !== fleetId ||
        saved.policyKey !== policyKey ||
        saved.revision !== plan.revision ||
        saved.action !== plan.action ||
        saved.currentCount !== plan.currentCount ||
        saved.desiredCount !== plan.desiredCount ||
        !sameMembers(saved.members, plan.members) ||
        JSON.stringify(saved.victims) !== JSON.stringify(plan.victims))
    )
      stale("saved plan no longer matches evidence, policy or fleet");
    const { action, desiredCount, currentCount, score, reason } = plan;
    let row = await state();
    if (row.pending) throw new AutoscalerReviewRequiredError(row.pending);
    if (row.revision !== plan.revision) stale("fleet revision changed");
    const valid = () => {
      assertAge(saved?.at ?? plan.at, limit);
      if (
        currentCount >= policy.min &&
        currentCount <= policy.max &&
        action !== "hold"
      ) {
        const t = now();
        if (plan.readings.some((r) => !r.failed && !fresh(r.observedAt!, t)))
          stale("observation expired");
      }
    };
    if (scheduled !== undefined && scheduled !== generation)
      stale("loop stopped");
    valid();
    const summary = { action, currentCount, desiredCount, reason, score };
    metrics.evaluations++;
    metrics.lastScore = score;
    metrics.lastAt = plan.at;
    if (action === "hold") {
      row = await save(row, {});
      metrics.holds++;
    } else {
      const expected = new Set(plan.members.filter(active).map((m) => m.id));
      const id = crypto.randomUUID();
      const startedAt = now();
      const operation: FleetOperation = {
        id,
        action,
        currentCount,
        desiredCount,
        startedAt,
        phase: action === "scale-up" ? "spawn" : "drain",
        completed: [],
      };
      const reserve = async (
        phase: FleetOperation["phase"],
        victim?: string,
      ) => {
        operation.phase = phase;
        operation.victim = victim;
        row = await save(row, { pending: structuredClone(operation) });
      };
      const context = (signal: AbortSignal): MutationContext => ({
        signal,
        fleetId,
        operationId: id,
        revision: row.revision,
      });
      const confirm = async () => {
        const live = (await list()).filter(active);
        if (
          live.length !== expected.size ||
          live.some((i) => !expected.has(i.id))
        )
          throw new Error("Fleet confirmation mismatch");
      };
      // A lost acknowledgement of this write leaves a durable intent. No
      // mutation is attempted without owning the exact revision.
      await reserve(operation.phase, plan.victims[0]);
      try {
        valid();
        if (action === "scale-up") {
          while (expected.size < desiredCount) {
            if (operation.completed.length) {
              await reserve("spawn");
              valid();
            }
            const created = await watchAutoscaler(
              "actuator",
              "spawn",
              async () => {
                const result = await bounded(actuatorTimeoutMs, (signal) =>
                  actuator.spawn(context(signal)),
                );
                if (
                  !active(membersOf([result])[0]!) ||
                  expected.has(result.id) ||
                  plan.members.some((m) => m.id === result.id)
                )
                  throw new Error("Invalid spawn acknowledgement");
                return result;
              },
            );
            expected.add(created.id);
            operation.completed.push(created.id);
            await reserve("confirm");
            await confirm();
          }
        } else {
          for (const victim of plan.victims) {
            if (operation.completed.length) {
              await reserve("drain", victim);
              valid();
            }
            await watchAutoscaler("actuator", "drain", () =>
              bounded(actuatorTimeoutMs, (signal) =>
                actuator.drain(victim, context(signal)),
              ),
            );
            await reserve("terminate", victim);
            valid();
            const remaining = (await list()).filter(
              (m) => active(m) && m.id !== victim,
            );
            if (
              remaining.length !== expected.size - 1 ||
              remaining.some((m) => !expected.has(m.id))
            )
              throw new Error("Fleet changed during drain");
            valid();
            await watchAutoscaler("actuator", "terminate", () =>
              bounded(actuatorTimeoutMs, (signal) =>
                actuator.terminate(victim, context(signal)),
              ),
            );
            expected.delete(victim);
            operation.completed.push(victim);
            await reserve("confirm");
            await confirm();
          }
        }
        const completedAt = now();
        row = await save(row, {
          pending: undefined,
          ...(action === "scale-up"
            ? { lastUp: completedAt }
            : { lastDown: completedAt }),
        });
      } catch (cause) {
        if (
          cause instanceof AutoscalerOperationDeclinedError &&
          (operation.phase === "spawn" || operation.phase === "drain")
        ) {
          // Earlier changes in this step were each confirmed, so the fleet is
          // known. Only they start a cooldown.
          const changed = operation.completed.length > 0;
          row = await save(row, {
            pending: undefined,
            ...(!changed
              ? {}
              : action === "scale-up"
                ? { lastUp: now() }
                : { lastDown: now() }),
          });
          await audit("declined", {
            ...summary,
            operationId: id,
            phase: operation.phase,
            completed: operation.completed.length,
          });
          throw cause;
        }
        const error = new AutoscalerReviewRequiredError(
          structuredClone(operation),
          { cause },
        );
        trackOutstanding(fleetId, true);
        if (operation.phase === "confirm")
          recordAutoscalerFailure("actuator", "confirmation", error);
        await audit("review_required", {
          ...summary,
          operationId: id,
          phase: operation.phase,
          completed: operation.completed.length,
        });
        throw error;
      }
      if (action === "scale-up") metrics.scaleUps++;
      else metrics.scaleDowns++;
    }
    metrics.lastAction = action;
    await audit(action.replace("-", "."), summary);
    if (options.onDecision)
      await watchAutoscaler("hooks", "onDecision", () =>
        bounded(actuatorTimeoutMs, () =>
          options.onDecision?.(structuredClone(plan)),
        ),
      ).catch(report);
    return plan;
  };
  let writing = false;
  const exclusive = async <T>(task: () => Promise<T>) => {
    if (writing) stale("another operation is running");
    writing = true;
    try {
      return await task();
    } catch (error) {
      report(error);
      throw error;
    } finally {
      writing = false;
    }
  };
  const reconcile = (input: Reconciliation) =>
    exclusive(async () => {
      const review = structuredClone(input);
      const row = await state(),
        op = row.pending;
      if (
        !op ||
        op.id !== review.operationId ||
        review.revision !== row.revision ||
        review.confirmedSettled !== true ||
        !validName(review.reviewer) ||
        !validName(review.reason)
      )
        return stale(
          "review must identify a settled operation and its revision",
        );
      if (!sameMembers(membersOf(review.expectedInstances), await list()))
        stale("reviewed fleet changed");
      const at = now();
      const lastReview = {
        at,
        operationId: op.id,
        reviewer: review.reviewer,
        reason: review.reason,
      };
      const next = await save(row, {
        lastReview,
        pending: undefined,
        ...(op.action === "scale-up" ? { lastUp: at } : { lastDown: at }),
      });
      recordAutoscalerSuccess("actuator", "confirmation");
      await audit("reconciled", {
        ...lastReview,
        completed: op.completed.length,
      });
      return next;
    });
  const step = () => exclusive(() => execute());
  let generation = 0;
  let timer: ReturnType<typeof setInterval> | undefined;
  return {
    state,
    reconcile,
    evaluate,
    step,
    applyDecision: (decision, config) =>
      exclusive(async () => {
        if (
          !decision ||
          !Array.isArray(decision.members) ||
          !Array.isArray(decision.victims)
        )
          return stale("invalid saved decision");
        return execute(structuredClone(decision), config?.maxAgeMs);
      }),
    metrics: () => ({ ...metrics }),
    running: () => timer !== undefined,
    start() {
      if (timer !== undefined) return;
      snapshot({ running: true, startedAt: now() });
      const token = ++generation;
      timer = setInterval(() => {
        if (!writing)
          void exclusive(() => execute(undefined, maxSignalAgeMs, token)).catch(
            () => {},
          );
      }, intervalMs);
    },
    stop() {
      generation++;
      clearInterval(timer);
      timer = undefined;
      snapshot({ running: false });
    },
  };
};

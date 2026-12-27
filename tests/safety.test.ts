import { test, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import {
  createAutoscaler,
  createMemoryFleetStore,
  ratioSignal,
  AutoscalerOperationDeclinedError,
  AutoscalerReviewRequiredError,
  StaleAutoscalerDecisionError,
  type AutoscalerOptions,
  type Instance,
  type Signal,
} from "../src";
import { createSqliteFleetStore } from "../src/sqlite";
import {
  clearAutoscalerHealthLog,
  createAutoscalerHealthChecks,
} from "../src/health";
const sample = (score: number, observedAt = 100, name = "cpu"): Signal => ({
  name,
  read: () => ({ score, observedAt }),
});
function setup() {
  const members: Instance[] = [
    { id: "old", state: "ready", createdAt: 1 },
    { id: "new", state: "ready", createdAt: 2 },
  ];
  const calls: string[] = [];
  const options: AutoscalerOptions = {
    fleetId: "eu/worker",
    clock: () => 100,
    maxSignalAgeMs: 20,
    store: createMemoryFleetStore(),
    signals: [sample(2)],
    policy: {
      min: 1,
      max: 5,
      scaleUp: { threshold: 1 },
      scaleDown: { threshold: 0.4 },
    },
    actuator: {
      list: () => members,
      spawn: () => {
        const m: Instance = {
          id: "pending-" + members.length,
          state: "pending",
        };
        members.push(m);
        calls.push("spawn");
        return m;
      },
      drain: (id) => {
        calls.push("drain");
        members.find((m) => m.id === id)!.state = "draining";
      },
      terminate: (id) => {
        calls.push("terminate");
        members.splice(
          members.findIndex((m) => m.id === id),
          1,
        );
      },
    },
  };
  return {
    members,
    calls,
    options,
    build: (extra: Partial<AutoscalerOptions> = {}) =>
      createAutoscaler({ ...options, ...extra }),
  };
}
test("missing, malformed, stale and future data cannot cause contraction", async () => {
  const { build } = setup();
  for (const bad of [
    sample(0, 79),
    sample(0, 101),
    sample(-1),
    sample(NaN),
    sample(Infinity),
  ]) {
    const plan = await build({
      signals: [sample(0, 100, "quiet"), bad],
    }).evaluate();
    expect(plan.action).toBe("hold");
    expect(plan.readings[1]?.failed).toBe(true);
    expect(
      (await build({ signals: [sample(2, 100, "hot"), bad] }).evaluate())
        .action,
    ).toBe("scale-up");
  }
  expect((await build({ signals: [] }).step()).action).toBe("hold");
});
test("timeouts abort, suppress overlapping reads and preserve hard bounds", async () => {
  let count = 0,
    aborted = false;
  const { options, build } = setup();
  options.policy.max = 1;
  const scaler = build({
    readTimeoutMs: 10,
    signals: [
      {
        name: "slow",
        read: (signal) => {
          count++;
          signal.onabort = () => {
            aborted = true;
          };
          return new Promise<never>(() => {});
        },
      },
    ],
  });
  expect((await scaler.step()).desiredCount).toBe(1);
  expect(aborted).toBe(true);
  expect((await scaler.step()).action).toBe("hold");
  expect(count).toBe(1);
  options.policy.min = 3;
  options.policy.max = 3;
  expect((await build({ signals: [] }).step()).desiredCount).toBe(3);
});
test("reject malformed policy and timing before any calls", () => {
  const { build, options } = setup();
  for (const bad of [0, -1, Infinity, 1.1, NaN]) {
    expect(() => build({ maxSignalAgeMs: bad })).toThrow();
    expect(() => build({ readTimeoutMs: bad })).toThrow();
    expect(() =>
      build({
        policy: { ...options.policy, scaleUp: { threshold: 1, step: bad } },
      }),
    ).toThrow();
  }
  expect(() => build({ signals: [sample(1), sample(2)] })).toThrow();
  expect(() => build({ fleetId: " " })).toThrow();
  expect(() => build({ combine: () => 0 })).toThrow();
  expect(() =>
    ratioSignal("bad", 0, () => ({ value: 1, observedAt: 100 })),
  ).toThrow();
});
test("recheck observations after a slow list", async () => {
  const { build, options, members } = setup();
  let t = 100;
  options.actuator.list = () => {
    t += 30;
    return members;
  };
  expect(
    (await build({ clock: () => t, signals: [sample(0)] }).evaluate()).action,
  ).toBe("hold");
});
test("saved contraction requires an exact current policy, membership, target and victim", async () => {
  const { build, options, members, calls } = setup();
  options.signals = [sample(0)];
  const plan = JSON.parse(JSON.stringify(await build().evaluate()));
  expect(plan.victims).toEqual(["new"]);
  for (const change of [
    { signals: [sample(2)] },
    { fleetId: "another" },
    { policyVersion: "2" },
    { clock: () => 121 },
    { policy: { ...options.policy, max: 4 } },
  ]) {
    await expect(build(change).applyDecision(plan)).rejects.toBeInstanceOf(
      StaleAutoscalerDecisionError,
    );
  }
  for (const altered of [
    undefined,
    { ...plan, victims: ["old"] },
    { ...plan, desiredCount: 0 },
    { ...plan, at: 101 },
  ]) {
    await expect(build().applyDecision(altered)).rejects.toThrow();
  }
  members[0]!.id = "other";
  await expect(build().applyDecision(plan)).rejects.toThrow();
  expect(calls).toEqual([]);
  members[0]!.id = "old";
  await build().applyDecision(plan);
  expect(calls).toEqual(["drain", "terminate"]);
  await expect(build().applyDecision(plan)).rejects.toThrow();
});
test("two SQLite controllers race, recover a partial batch after reopening and share cooldown", async () => {
  const dir = mkdtempSync(tmpdir() + "/absolute-fleet-");
  const open = () => new Database(dir + "/fleet.db");
  const a = open(),
    b = open();
  try {
    const { build, options, members, calls } = setup();
    options.policy.scaleUp.step = 3;
    const spawn = options.actuator.spawn;
    options.actuator.spawn = (ctx) => {
      if (calls.length) throw new Error("provider uncertain");
      return spawn(ctx);
    };
    const first = build({ store: createSqliteFleetStore(a) }),
      second = build({ store: createSqliteFleetStore(b) });
    const plan = await first.evaluate();
    const results = await Promise.allSettled([
      first.applyDecision(plan),
      second.applyDecision(plan),
    ]);
    expect(results.every((r) => r.status === "rejected")).toBe(true);
    expect(calls).toEqual(["spawn"]);
    a.close();
    b.close();
    const c = open();
    try {
      const store = createSqliteFleetStore(c);
      const restarted = build({ store });
      clearAutoscalerHealthLog();
      await expect(restarted.step()).rejects.toBeInstanceOf(
        AutoscalerReviewRequiredError,
      );
      const row = await restarted.state();
      expect(row.pending?.completed).toEqual(["pending-2"]);
      expect(await store.read("another")).toEqual({ revision: 0 });
      const health = createAutoscalerHealthChecks({ graceMs: 0 }).find(
        (c) => c.name === "autoscaler_outstanding",
      )!;
      expect((await health.check()).status).toBe("warn");
      const review = {
        operationId: row.pending!.id,
        revision: row.revision,
        reviewer: "operator",
        reason: "provider confirmed only one",
        confirmedSettled: true as const,
        expectedInstances: members,
      };
      for (const bad of [
        { reason: "" },
        { revision: 0 },
        { operationId: "wrong" },
        { expectedInstances: [] },
      ])
        await expect(
          restarted.reconcile({ ...review, ...bad }),
        ).rejects.toThrow();
      await restarted.reconcile(review);
      await expect(restarted.reconcile(review)).rejects.toThrow();
      expect((await health.check()).status).toBe("pass");
      expect((await build({ store }).step()).reason).toContain("cooldown");
      expect(calls).toEqual(["spawn"]);
      expect(() => c.transaction(() => store.read("fleet"))()).toThrow();
    } finally {
      c.close();
    }
  } finally {
    a.close();
    b.close();
    rmSync(dir, { recursive: true });
  }
});
test("only one controller can claim a revision", async () => {
  const { build, calls } = setup();
  const a = build(),
    b = build();
  const results = await Promise.allSettled([a.step(), a.step(), b.step()]);
  expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
  expect(calls).toEqual(["spawn"]);
});
test("a lagging confirmation stops further writes even after accepted spawn", async () => {
  const { build, options, calls } = setup();
  options.policy.scaleUp.step = 2;
  options.actuator.spawn = () => {
    calls.push("spawn");
    return { id: "accepted", state: "pending" };
  };
  await expect(build().step()).rejects.toBeInstanceOf(
    AutoscalerReviewRequiredError,
  );
  expect((await build().state()).pending?.phase).toBe("confirm");
  await expect(build().step()).rejects.toThrow();
  expect(calls).toEqual(["spawn"]);
});
test("timeout after accepted write cannot auto retry", async () => {
  const { build, options, calls } = setup();
  let aborted = false;
  const original = options.actuator.spawn;
  options.actuator.spawn = async (ctx) => {
    await original(ctx);
    ctx.signal.onabort = () => {
      aborted = true;
    };
    return new Promise<never>(() => {});
  };
  await expect(build({ actuatorTimeoutMs: 15 }).step()).rejects.toBeInstanceOf(
    AutoscalerReviewRequiredError,
  );
  expect(aborted).toBe(true);
  await expect(build().step()).rejects.toThrow();
  expect(calls).toEqual(["spawn"]);
});
test("unexpected loss during drain prevents termination", async () => {
  const { build, options, members, calls } = setup();
  options.actuator.drain = () => {
    members.shift();
  };
  await expect(build({ signals: [sample(0)] }).step()).rejects.toBeInstanceOf(
    AutoscalerReviewRequiredError,
  );
  expect(calls).toEqual([]);
});
test("stop during scheduled evaluation prevents a new mutation", async () => {
  const { build, calls } = setup();
  const entered = Promise.withResolvers<void>(),
    release = Promise.withResolvers<void>();
  const scaler = build({
    intervalMs: 5,
    signals: [
      {
        name: "test",
        read: async () => {
          entered.resolve();
          await release.promise;
          return { score: 2, observedAt: 100 };
        },
      },
    ],
  });
  scaler.start();
  await entered.promise;
  scaler.stop();
  release.resolve();
  await Bun.sleep(15);
  expect(calls).toEqual([]);
});
test("ratio target changes invalidate a plan even if pressure still exceeds threshold", async () => {
  const { build } = setup();
  const make = (target: number) =>
    build({
      signals: [
        ratioSignal("cpu", target, () => ({ value: 50, observedAt: 100 })),
      ],
    });
  await expect(
    make(20).applyDecision(await make(10).evaluate()),
  ).rejects.toThrow();
});
test("a declined spawn leaves nothing outstanding and starts no cooldown", async () => {
  const { build, options, calls } = setup();
  const spawn = options.actuator.spawn;
  let refuse = true;
  options.actuator.spawn = (context) => {
    if (refuse) throw new AutoscalerOperationDeclinedError("at the limit");
    return spawn(context);
  };
  const kinds: string[] = [];
  const scaler = build({
    audit: {
      append: (event) => {
        kinds.push(event.kind);
      },
    },
  });
  await expect(scaler.step()).rejects.toThrow("at the limit");
  const state = await scaler.state();
  expect(state.pending).toBeUndefined();
  expect(state.lastUp).toBeUndefined();
  expect(kinds).toEqual(["autoscaler.declined"]);
  refuse = false;
  expect((await scaler.step()).action).toBe("scale-up");
  expect(calls).toEqual(["spawn"]);
});
test("a decline after a confirmed spawn keeps that spawn's cooldown", async () => {
  const { build, options, members } = setup();
  const spawn = options.actuator.spawn;
  options.policy.scaleUp = { threshold: 1, step: 2 };
  options.actuator.spawn = (context) => {
    if (members.length > 2) throw new AutoscalerOperationDeclinedError("full");
    return spawn(context);
  };
  const scaler = build();
  await expect(scaler.step()).rejects.toThrow("full");
  expect(members).toHaveLength(3);
  expect((await scaler.state()).lastUp).toBe(100);
  expect((await scaler.evaluate()).reason).toBe("scale-up cooldown");
});
test("only spawn and drain can be declined, and a lock keeps its cause", async () => {
  const { build, options } = setup();
  options.actuator.terminate = () => {
    throw new AutoscalerOperationDeclinedError("still in use");
  };
  const scaler = build({ signals: [sample(0)] });
  const error = await scaler.step().catch((e: unknown) => e);
  expect(error).toBeInstanceOf(AutoscalerReviewRequiredError);
  expect((error as Error).cause).toHaveProperty("message", "still in use");
  expect((await scaler.state()).pending?.phase).toBe("terminate");
});
test("a host chooses the victims, and a changed choice makes a plan stale", async () => {
  const { build, members } = setup();
  let idle = ["old"];
  const scaler = build({
    signals: [sample(0)],
    selectVictims: (candidates, count) =>
      candidates
        .filter((m) => idle.includes(m.id))
        .slice(0, count)
        .map((m) => m.id),
  });
  const plan = await scaler.evaluate();
  expect(plan.victims).toEqual(["old"]);
  idle = [];
  const none = await scaler.evaluate();
  expect(none.action).toBe("hold");
  expect(none.desiredCount).toBe(2);
  expect(none.reason).toContain("no instance can be removed");
  await expect(scaler.applyDecision(plan)).rejects.toBeInstanceOf(
    StaleAutoscalerDecisionError,
  );
  idle = ["old"];
  await scaler.step();
  expect(members.map((m) => m.id)).toEqual(["new"]);
  for (const bad of [["ghost"], ["old", "new"]])
    await expect(
      build({
        signals: [sample(0)],
        policy: {
          min: 0,
          max: 5,
          scaleUp: { threshold: 1 },
          scaleDown: { threshold: 0.4 },
        },
        store: createMemoryFleetStore(),
        selectVictims: () => bad,
      }).evaluate(),
    ).rejects.toThrow("invalid victim selection");
});

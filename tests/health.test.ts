import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import {
  createAutoscaler,
  createMemoryFleetStore,
  type Actuator,
  type AutoscalerOptions,
  type Instance,
} from "../src/index";
import {
  clearAutoscalerHealthLog,
  createAutoscalerHealthChecks,
  type AutoscalerHealthCheckName,
  type AutoscalerHealthOptions,
} from "../src/health";

beforeEach(() => clearAutoscalerHealthLog());
afterEach(() => clearAutoscalerHealthLog());

const fleet = (instances: Instance[]) => {
  let next = instances.length;
  const actuator: Actuator = {
    drain: (id) => {
      const instance = instances.find((entry) => entry.id === id);
      if (instance) instance.state = "draining";
    },
    list: () => instances.filter((entry) => entry.state !== "terminated"),
    spawn: () => {
      const instance: Instance = {
        createdAt: Date.now(),
        id: `i-${next++}`,
        state: "ready",
      };
      instances.push(instance);
      return instance;
    },
    terminate: (id) => {
      const instance = instances.find((entry) => entry.id === id);
      if (instance) instance.state = "terminated";
    },
  };
  return { actuator, instances };
};

const ready = (count: number): Instance[] =>
  Array.from({ length: count }, (_, index) => ({
    createdAt: Date.now(),
    id: `i-${index}`,
    state: "ready" as const,
  }));

const scaler = (options: Partial<AutoscalerOptions> = {}) =>
  createAutoscaler({
    fleetId: "test",
    store: createMemoryFleetStore(),
    maxSignalAgeMs: 60000,
    policyVersion: "test",
    actuator: fleet(ready(2)).actuator,
    onError: () => {},
    policy: {
      max: 4,
      min: 1,
      scaleDown: { cooldownMs: 0, threshold: 0.3 },
      scaleUp: { cooldownMs: 0, threshold: 0.8 },
    },
    signals: [
      { name: "cpu", read: () => ({ observedAt: Date.now(), score: 0.5 }) },
    ],
    ...options,
  });

const run = async (
  name: AutoscalerHealthCheckName,
  options: AutoscalerHealthOptions = {},
) => {
  const check = createAutoscalerHealthChecks({ graceMs: 0, ...options }).find(
    (entry) => entry.name === name,
  );
  if (!check) throw new Error(`no check ${name}`);
  return check.check();
};

describe("autoscaler health", () => {
  test("quiet is never broken: with no autoscaler, every check passes", async () => {
    const checks = createAutoscalerHealthChecks({ graceMs: 0 });
    expect(checks).toHaveLength(8);
    for (const check of checks) {
      const result = await check.check();
      expect([check.name, result.status]).toEqual([check.name, "pass"]);
      expect(check.describe?.source).toBe("@absolutejs/autoscaler");
    }
  });

  test("with every signal failing it holds instead of scaling down, and says so", async () => {
    const { actuator, instances } = fleet(ready(3));
    const autoscaler = scaler({
      actuator,
      signals: [
        {
          name: "cpu",
          read: () => {
            throw new Error("connect ECONNREFUSED metrics:9090");
          },
        },
      ],
    });
    const decision = await autoscaler.step();
    expect(decision.action).toBe("hold");
    expect(decision.reason).toBe("no signal could be read; holding");
    expect(instances.filter((entry) => entry.state === "ready")).toHaveLength(
      3,
    );
    const result = await run("autoscaler_signals");
    expect(result.status).toBe("fail");
    expect(result.message).toBe(
      "No load signal can be read, so 1 autoscaler enforces only capacity bounds",
    );
  });

  test("below its minimum it still scales up when signals are down", async () => {
    const { actuator } = fleet([]);
    const autoscaler = scaler({
      actuator,
      signals: [{ name: "cpu", read: () => Promise.reject(new Error("down")) }],
    });
    expect((await autoscaler.evaluate()).action).toBe("scale-up");
  });

  test("one signal failing among others warns and names it", async () => {
    const autoscaler = scaler({
      signals: [
        { name: "cpu", read: () => ({ observedAt: Date.now(), score: 0.5 }) },
        {
          name: "queue",
          read: () => {
            throw new Error("timed out");
          },
        },
      ],
    });
    await autoscaler.evaluate();
    const result = await run("autoscaler_signals");
    expect(result.status).toBe("warn");
    expect(result.observed?.failing).toEqual(["queue"]);
  });

  test("a provider quota fails the actuator check at once", async () => {
    const { actuator } = fleet(ready(1));
    actuator.spawn = () => {
      throw new Error("droplet limit exceeded");
    };
    const autoscaler = scaler({
      actuator,
      signals: [
        { name: "cpu", read: () => ({ observedAt: Date.now(), score: 2 }) },
      ],
    });
    await expect(autoscaler.step()).rejects.toThrow("reconcile");
    const result = await run("autoscaler_actuator");
    expect(result.status).toBe("fail");
    expect(result.message).toBe(
      "Changing the fleet failed: the provider's quota or capacity is reached",
    );
  });

  test("at its maximum with load over target warns", async () => {
    const autoscaler = scaler({
      actuator: fleet(ready(4)).actuator,
      signals: [
        { name: "cpu", read: () => ({ observedAt: Date.now(), score: 1.5 }) },
      ],
    });
    expect((await autoscaler.evaluate()).reason).toBe("at max instances (4)");
    const result = await run("autoscaler_capacity");
    expect(result.status).toBe("warn");
  });

  test("an instance left draining warns: it still runs", async () => {
    const instances = ready(2);
    instances.push({
      createdAt: Date.now() - 31 * 60_000,
      id: "old",
      state: "draining",
    });
    const autoscaler = scaler({ actuator: fleet(instances).actuator });
    await autoscaler.evaluate();
    const result = await run("autoscaler_fleet");
    expect(result.status).toBe("warn");
    expect(result.message).toBe(
      "An instance has been draining for over 30 min and still runs",
    );
  });

  test("a terminate that fails is recorded after the drain", async () => {
    const { actuator } = fleet(ready(3));
    actuator.terminate = () => {
      throw Object.assign(new Error("Unauthorized"), { status: 401 });
    };
    const autoscaler = scaler({
      actuator,
      signals: [
        { name: "cpu", read: () => ({ observedAt: Date.now(), score: 0.1 }) },
      ],
    });
    await expect(autoscaler.step()).rejects.toThrow("reconcile");
    const result = await run("autoscaler_actuator");
    expect(result.status).toBe("fail");
    expect(result.message).toContain("the key or token is refused");
    expect(result.observed?.failing).toEqual(["terminate"]);
  });

  test("a started loop that stops evaluating fails, and steps never overlap", async () => {
    let releaseList = () => {};
    let lists = 0;
    const { actuator } = fleet(ready(2));
    const list = actuator.list;
    actuator.list = () => {
      lists += 1;
      return new Promise<Instance[]>((resolve) => {
        releaseList = () =>
          resolve(list(new AbortController().signal) as Instance[]);
      });
    };
    const autoscaler = scaler({ actuator, intervalMs: 10 });
    autoscaler.start();
    try {
      await Bun.sleep(60);
      // One step hangs on list(); the loop doesn't start another on top.
      expect(lists).toBe(1);
      const later = Date.now() + 1_000;
      const result = await run("autoscaler_loop", { now: () => later });
      expect(result.status).toBe("fail");
      expect(result.observed?.stalled).toBe(1);
    } finally {
      autoscaler.stop();
      releaseList();
    }
    expect((await run("autoscaler_loop")).status).toBe("pass");
  });

  test("a throwing onDecision warns", async () => {
    const autoscaler = scaler({
      onDecision: () => {
        throw new Error("sink down");
      },
    });
    await autoscaler.step().catch(() => undefined);
    const result = await run("autoscaler_hooks");
    expect(result.status).toBe("warn");
    expect(result.observed?.failing).toEqual(["onDecision"]);
  });

  test("an audit trail that can't be written warns", async () => {
    const autoscaler = scaler({
      audit: {
        append: () => {
          throw new Error("connect ECONNREFUSED");
        },
      },
    });
    for (let index = 0; index < 3; index += 1) await autoscaler.step();
    const result = await run("autoscaler_audit");
    expect(result.status).toBe("warn");
    expect(result.message).toContain("it can't be reached");
  });
});

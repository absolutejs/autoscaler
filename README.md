# @absolutejs/autoscaler

Scale a fleet using timestamped pressure signals and a host actuator. One fleet can have several controllers sharing the same durable state.

## Migrating to 0.4

Stop old writers, settle provider requests, discard previously saved decisions and wait out any active cooldowns before enabling the new controller. Give each independently managed pool one stable, unique fleet ID across all processes. Never share a pool between independent stores.

```ts
import { Database } from "bun:sqlite";
import {
  createAutoscaler,
  ratioSignal,
  type Actuator,
} from "@absolutejs/autoscaler";
import { createSqliteFleetStore } from "@absolutejs/autoscaler/sqlite";

const db = new Database("capacity.sqlite");
db.run("PRAGMA busy_timeout = 5000");
const store = createSqliteFleetStore(db);

export function controller(
  actuator: Actuator,
  readDepth: (
    signal: AbortSignal,
  ) => Promise<{ value: number; observedAt: number }>,
) {
  return createAutoscaler({
    fleetId: "acme/east/builders",
    store,
    actuator,
    policyVersion: "depth-v1",
    policy: {
      min: 1,
      max: 12,
      scaleUp: { threshold: 1, step: 2 },
      scaleDown: { threshold: 0.3 },
    },
    signals: [ratioSignal("depth", 50, readDepth)],
    maxSignalAgeMs: 30_000,
    readTimeoutMs: 2_000,
  });
}
```

- Use the measurement's original Unix millisecond timestamp. Custom readers receive an AbortSignal and return `{ score, observedAt, observed? }`. Use plain JSON metadata suitable for storing with a decision. Reject unavailable metrics instead of inventing zeros.
- Scores must be finite and nonnegative. Default combination is max. Weighted avg uses readable signals. Custom combiners require a policyVersion. Bump it whenever signal semantics, actuator scope or custom code changes.
- High pressure can expand on partial evidence. Contraction inside bounds requires every configured signal to be fresh and readable. Empty or unusable signals enforce min and max only. Hard bounds override cooldowns and signal failures. Outstanding operations still block writes. Directional cooldowns default to 60 seconds.
- Read and actuator timeouts default to 5 and 60 seconds per call. Honor abort. A timed-out reader still running is skipped by that controller. Deadlines cannot interrupt synchronous work or undo provider effects. Supply bounded store calls and synchronize clocks.

## Planning and execution

Use `step()` for immediate decisions or `start()` for a loop (30 seconds by default). `stop()` prevents new scheduled work and lets claimed operations finish. To approve separately, persist the complete `await scaler.evaluate()` in trusted storage. Call `await scaler.applyDecision(plan, { maxAgeMs: 10000 })` on a controller for the same fleet. Age cannot exceed maxSignalAgeMs. Approval and authorization belong to the host.

Apply reads fresh evidence and rejects a different action, target, victim list, member identity/state/creation time, revision or policy. Replan on StaleAutoscalerDecisionError. A hold also advances the revision. Scale-down selects newest active members first, breaking ties by ID. Pass `selectVictims(candidates, count)` to choose them yourself, such as only idle instances. Returning fewer removes fewer, and none holds. It runs again on apply, so an instance that became busy makes a saved plan stale.

**Include accepted pending capacity in every list.** Merge provider listings with durable accepted requests by stable ID until visible. Pending and ready count toward capacity. Draining and terminated do not. Return the accepted instance from spawn. Drain must complete before termination. The controller verifies active IDs after each change and stops on disagreement.

## Recovery and storage

Use a dedicated autocommit connection to a persistent SQLite file on one machine. Across hosts implement FleetStore with strongly consistent reads and an atomic, committed compareAndSet. Start missing rows at revision zero. Reject revision conflicts and never reset revisions. Use createMemoryFleetStore() only for explicit single-process ephemeral use.

A durable intent precedes each mutation. Pass the fleet, operation ID and revision from the mutation context to provider fencing or deduplication where possible. Each phase has a separate revision. On AutoscalerReviewRequiredError, inspect `await scaler.state()` for pending phase, victim, acknowledged IDs and revision. A pending row may still have an active writer. Time alone never releases it. The error's `cause` is the failure that left it outstanding.

When `spawn` or `drain` certainly had no effect, such as a provider refusing the request, throw `AutoscalerOperationDeclinedError` from the actuator. Nothing stays outstanding, and the next evaluation may try again. Use it only for a definite answer, never for a timeout or a lost connection.

1. Fence or stop the old writer, including any in-flight requests. Independently verify outcomes and settle outstanding provider work. Check authoritative state after any database error.
2. Have an authorized reviewer record the observed instances, reason, revision and operation ID. Never automate confirmation from a timeout.
3. Call `await scaler.reconcile({ operationId, revision, reviewer, reason, confirmedSettled: true, expectedInstances })`. This compares a fresh listing and commits the review and cooldown against the same revision. Replan afterward.

The store retains the most recent review. Archive audit events separately for history. Audit and hooks are best effort. Counters from metrics() are process-local.

## Health checks

`@absolutejs/autoscaler/health` gives `@absolutejs/health` eight described checks. All are for the team.

```ts
import { createHealthChecker } from "@absolutejs/health";
import { createAutoscalerHealthChecks } from "@absolutejs/autoscaler/health";

const checker = createHealthChecker({ checks: createAutoscalerHealthChecks() });
```

Nothing to wire: every autoscaler in the process records its signal reads, actuator calls and latest view of its fleet.

| Check                    | Fails or warns when                                                                                                             |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------- |
| `autoscaler_signals`     | A signal can't be read (named in `observed.failing`); fails when none can, and only hard bounds apply.                          |
| `autoscaler_outstanding` | Warns when this process has observed an outstanding operation. Read state on restart and after external review.                 |
| `autoscaler_actuator`    | Listing, starting, draining or removing instances fails. A refused token or a reached provider quota fails at once.             |
| `autoscaler_loop`        | A started autoscaler hasn't evaluated in `stalledIntervals` (3) intervals, usually a hung provider call.                        |
| `autoscaler_capacity`    | Warns when load is over target but the fleet is at `policy.max`.                                                                |
| `autoscaler_fleet`       | Warns when an instance is pending over `pendingAfterMs` (15 min) or draining over `drainingAfterMs` (30 min), so it still runs. |
| `autoscaler_audit`       | Warns when the audit trail can't be written.                                                                                    |
| `autoscaler_hooks`       | Warns when `onDecision` or `onError` throws.                                                                                    |

Options: `windowMs` (15 min), `failAfter` (3), `warnShare`, `stalledIntervals`, `pendingAfterMs`, `drainingAfterMs`, `graceMs` (2 min), `exclude`, `describe` and `group`. `@absolutejs/health` is an optional peer.

## License

BSL-1.1 with named carveout against hosted autoscaling /
elasticity SaaS (Karpenter SaaS offerings, Spot.io, CAST AI,
PerfectScale, Densify, Granulate). See `LICENSE`. Change date:
**2030-05-31** → Apache 2.0.

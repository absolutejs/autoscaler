export type FleetOperation = {
  id: string;
  action: "scale-up" | "scale-down";
  phase: "spawn" | "drain" | "terminate" | "confirm";
  currentCount: number;
  desiredCount: number;
  completed: string[];
  victim?: string;
  startedAt: number;
};
export type FleetReview = {
  operationId: string;
  reason: string;
  reviewer: string;
  at: number;
};
export type FleetState = {
  revision: number;
  lastUp?: number;
  lastDown?: number;
  pending?: FleetOperation;
  lastReview?: FleetReview;
};
type Result<T> = T | Promise<T>;
/** Revision zero represents a missing row. The comparison and write must be atomic. */
export type FleetStore = {
  read: (fleetId: string) => Result<FleetState>;
  compareAndSet: (
    fleetId: string,
    expected: number,
    next: FleetState,
  ) => Result<boolean>;
};

export function checkRevision(expected: number, next: FleetState) {
  if (
    !Number.isSafeInteger(expected) ||
    expected < 0 ||
    next.revision !== expected + 1 ||
    !Number.isSafeInteger(next.revision)
  )
    throw new Error("Invalid fleet revision");
}
export function createMemoryFleetStore(): FleetStore {
  const states = new Map<string, FleetState>();
  return {
    read: (id) => structuredClone(states.get(id) ?? { revision: 0 }),
    compareAndSet(id, expected, next) {
      checkRevision(expected, next);
      if ((states.get(id)?.revision ?? 0) !== expected) return false;
      states.set(id, structuredClone(next));
      return true;
    },
  };
}

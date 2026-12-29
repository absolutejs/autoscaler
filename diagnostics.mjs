// Doctor supplies a read-only view of the caller. Never invoke a fleet adapter.
const pkg = "@absolutejs/autoscaler";
const storeMethods = ["read", "compareAndSet"];
const targets = [
  { from: pkg, name: "createPolicy" },
  { from: pkg, name: "ratioSignal", methods: ["read"] },
  {
    from: pkg,
    name: "createAutoscaler",
    methods: [
      "applyDecision",
      "reconcile",
      "evaluate",
      "step",
      "start",
      "stop",
      "running",
      "metrics",
      "state",
    ],
  },
  { from: pkg, name: "createMemoryFleetStore", methods: storeMethods },
  {
    from: pkg + "/sqlite",
    name: "createSqliteFleetStore",
    methods: storeMethods,
  },
  { from: pkg + "/health", name: "createAutoscalerHealthChecks" },
  { from: pkg + "/health", name: "clearAutoscalerHealthLog" },
];
const healthNames = [
  "signals",
  "actuator",
  "outstanding",
  "loop",
  "capacity",
  "fleet",
  "audit",
  "hooks",
].map((n) => "autoscaler_" + n);
const name = (v) => typeof v === "string" && !!v && v.trim() === v;
const count = (v) => Number.isSafeInteger(v) && v >= 0;
const positive = (v) => count(v) && v > 0;
const score = (v) => Number.isFinite(v) && v >= 0;

function inspectAutoscaler(r, { absent, unknown }) {
  const { call, get, errors, warnings, pending, prod } = r;
  const arg = (i, k) => call.argumentLiteral(i, k);
  function check(value, label, valid, optional = false) {
    if (value === unknown) pending.add(label);
    else if (!(optional && value === absent) && !valid(value))
      errors.add("Check " + label);
  }
  function option(key, valid, optional = false) {
    if (r.structured(key)) errors.add("Check " + key);
    else check(get(key), key, valid, optional);
  }
  function list(key) {
    const items = call.members(key, "list");
    if (!items) {
      if (
        get(key) === unknown &&
        !call.objectLiteral(key) &&
        call.callback(key) !== true
      )
        pending.add(key);
      else errors.add("Supply an array for " + key);
    }
    return items;
  }
  function policy(prefix) {
    const min = prefix + "min",
      max = prefix + "max";
    option(min, count);
    option(max, count);
    if (count(get(min)) && count(get(max)) && get(min) > get(max))
      errors.add("Set max at least as high as min");
    for (const direction of ["scaleUp", "scaleDown"]) {
      const band = prefix + direction;
      if (!r.object(band)) continue;
      option(
        band + ".threshold",
        (v) => score(v) && (direction === "scaleDown" || v > 0),
      );
      option(band + ".cooldownMs", count, true);
      option(band + ".step", positive, true);
    }
    const up = get(prefix + "scaleUp.threshold"),
      down = get(prefix + "scaleDown.threshold");
    if (score(up) && score(down) && down >= up)
      errors.add("Keep scaleDown.threshold below scaleUp.threshold");
  }
  // Only reject observable return fields. Complex callbacks run exclusively in the application.
  function reading(field, value) {
    if (value !== unknown)
      check(
        value,
        "observation " + field,
        field === "observedAt" ? count : score,
      );
  }
  function signals() {
    const items = list("signals");
    if (!items) return;
    const seen = new Set();
    let zeroOnly = items.length > 0;
    for (const item of items) {
      const ratio = item.factoryArgument(pkg, "ratioSignal", 0);
      const id = ratio === undefined ? item.literal("name") : ratio;
      const weight =
        ratio === undefined
          ? item.literal("weight")
          : item.factoryArgument(pkg, "ratioSignal", 3, "weight");
      check(id, "signal name", name);
      if (name(id) && seen.has(id))
        errors.add("Give every signal a distinct name");
      seen.add(id);
      check(weight, "signal weight", score, true);
      if (weight !== 0) zeroOnly = false;
      if (ratio === undefined) {
        if (item.literal("$self") !== unknown)
          errors.add("Supply signal objects");
        for (const key of ["score", "observedAt"])
          reading(key, item.returnedField("read", key));
        check(item.callback("read"), "signal read callback", (v) => v === true);
      }
    }
    if (zeroOnly && get("combine") === "avg")
      errors.add("Give at least one averaged signal a positive weight");
    if (prod && !items.length)
      warnings.add(
        "No load signals are configured. Review capacity-only operation",
      );
  }
  function members(key) {
    const seen = new Set();
    for (const item of list(key) ?? []) {
      const id = item.literal("id");
      check(id, key + " member id", name);
      if (name(id) && seen.has(id))
        errors.add("Remove duplicate fleet member IDs");
      seen.add(id);
      check(item.literal("state"), key + " member state", (v) =>
        ["ready", "pending", "draining", "terminated"].includes(v),
      );
      check(item.literal("createdAt"), key + " createdAt", count, true);
    }
  }
  if (call.method) {
    switch (call.method) {
      case "applyDecision": {
        check(arg(1, "maxAgeMs"), "maxAgeMs", count, true);
        if (!r.object("$self")) return;
        members("members");
        for (const victim of list("victims") ?? [])
          check(victim.literal("$self"), "victim id", name);
        for (const key of ["currentCount", "desiredCount", "revision", "at"])
          option(key, count);
        option("fleetId", name);
        option("policyKey", name);
        option("action", (v) => ["scale-up", "scale-down", "hold"].includes(v));
        const fleet = call.receiverLiteral("fleetId");
        if (name(fleet) && name(get("fleetId")) && fleet !== get("fleetId"))
          errors.add("Use a decision from this fleet");
        return;
      }
      case "reconcile":
        if (!r.object("$self")) return;
        for (const key of ["operationId", "reviewer", "reason"])
          option(key, name);
        option("revision", count);
        option("confirmedSettled", (v) => v === true);
        members("expectedInstances");
        return;
      case "read":
        if (call.name === "ratioSignal") r.required("$self");
        else check(arg(0), "fleet id", name);
        return;
      case "compareAndSet": {
        check(arg(0), "fleet id", name);
        const expected = arg(1),
          next = arg(2, "revision");
        check(
          expected,
          "expected revision",
          (v) => count(v) && v < Number.MAX_SAFE_INTEGER,
        );
        check(next, "next revision", positive);
        if (count(expected) && count(next) && next !== expected + 1)
          errors.add("Increment the fleet revision exactly once");
        return;
      }
      default:
        if (arg(0) !== absent)
          warnings.add(call.method + " takes no arguments");
        return;
    }
  }
  switch (call.name) {
    case "createPolicy":
      if (r.object("$self")) policy("");
      return;
    case "ratioSignal":
      for (const key of ["value", "observedAt"])
        reading(key, call.argumentOutput(2, key));
      check(arg(0), "signal name", name);
      check(
        arg(1),
        "positive ratio target",
        (v) => Number.isFinite(v) && v > 0,
      );
      check(call.argumentCallback(2), "ratio reader", (v) => v === true);
      check(arg(3, "weight"), "weight", score, true);
      check(
        arg(3, "observedKey"),
        "observedKey",
        (v) => typeof v === "string",
        true,
      );
      return;
    case "createMemoryFleetStore":
      if (prod)
        warnings.add(
          "Memory fleet revisions and pending operations are lost on restart. Use a durable shared store for live control",
        );
      if (arg(0) !== absent)
        warnings.add("The memory store takes no arguments");
      return;
    case "createSqliteFleetStore":
      if (r.object("$self")) {
        r.callback("run");
        r.callback("query");
        if (get("inTransaction") === true)
          errors.add(
            "Supply a dedicated SQLite connection outside any transaction",
          );
      }
      return;
    case "clearAutoscalerHealthLog":
      if (prod)
        warnings.add(
          "Clearing fleet health history can hide operational failures",
        );
      return;
    case "createAutoscalerHealthChecks": {
      if (arg(0) === absent || !r.object("$self")) return;
      for (const key of ["windowMs", "failAfter", "stalledIntervals"])
        option(key, positive, true);
      for (const key of ["graceMs", "pendingAfterMs", "drainingAfterMs"])
        option(key, count, true);
      option("warnShare", (v) => score(v) && v <= 1, true);
      option("group", (v) => typeof v === "string", true);
      r.callback("now", true);
      if (get("exclude") !== absent) {
        const excluded = new Set();
        for (const item of list("exclude") ?? []) {
          const value = item.literal("$self");
          check(value, "health check exclusion", (v) =>
            healthNames.includes(v),
          );
          excluded.add(value);
        }
        if (healthNames.every((k) => excluded.has(k)))
          warnings.add("All autoscaler readiness checks are excluded");
      }
      return;
    }
  }
  if (!r.object("$self")) return;
  option("fleetId", name);
  option("maxSignalAgeMs", positive);
  for (const key of ["readTimeoutMs", "actuatorTimeoutMs", "intervalMs"])
    option(key, (v) => positive(v) && v <= 2147483647, true);
  for (const key of ["clock", "onDecision", "onError", "selectVictims"])
    r.callback(key, true);
  for (const key of ["actor", "policyVersion"])
    option(key, (v) => typeof v === "string", true);
  if (call.callback("combine") === true) option("policyVersion", name);
  else if (get("combine") !== absent)
    option("combine", (v) => v === "max" || v === "avg");
  if (
    prod &&
    call.callback("selectVictims") === true &&
    !name(get("policyVersion")) &&
    get("policyVersion") !== unknown
  )
    warnings.add("Set policyVersion when custom victim selection changes");
  const known = (key, from, api) => {
    const ref = call.factory(key);
    return ref?.from === from && ref.name === api;
  };
  if (!known("policy", pkg, "createPolicy") && r.object("policy"))
    policy("policy.");
  if (
    !known("store", pkg, "createMemoryFleetStore") &&
    !known("store", pkg + "/sqlite", "createSqliteFleetStore") &&
    r.object("store")
  ) {
    r.callback("store.read");
    r.callback("store.compareAndSet");
  }
  if (r.object("actuator"))
    for (const method of ["list", "spawn", "drain", "terminate"])
      r.callback("actuator." + method);
  if (get("audit") !== absent && r.object("audit")) r.callback("audit.append");
  signals();
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "Autoscaler configuration",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for source checks.",
        },
      ];
    return context.reviewSource(targets, inspectAutoscaler);
  },
};

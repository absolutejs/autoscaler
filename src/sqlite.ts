import type { Database } from "bun:sqlite";
import { checkRevision, type FleetStore, type FleetState } from "./store";

/** Use a dedicated, autocommit connection. Every CAS is a single durable statement. */
export function createSqliteFleetStore(db: Database): FleetStore {
  const check = () => {
    if (db.inTransaction)
      throw new Error("Autoscaler cannot participate in a caller transaction");
  };
  check();
  db.run(
    "CREATE TABLE IF NOT EXISTS absolute_autoscaler (fleet TEXT PRIMARY KEY NOT NULL, revision INTEGER NOT NULL, state TEXT NOT NULL)",
  );
  const load = db.query<{ revision: number; state: string }, [string]>(
    "SELECT revision,state FROM absolute_autoscaler WHERE fleet=?",
  );
  const insert = db.query(
    "INSERT INTO absolute_autoscaler(fleet,revision,state) VALUES(?,?,?) ON CONFLICT(fleet) DO NOTHING",
  );
  const change = db.query(
    "UPDATE absolute_autoscaler SET revision=?,state=? WHERE fleet=? AND revision=?",
  );
  return {
    read(id) {
      check();
      const row = load.get(id);
      if (!row) return { revision: 0 };
      const state: FleetState = JSON.parse(row.state);
      if (row.revision !== state.revision || row.revision <= 0)
        throw new Error("Invalid stored fleet revision");
      return state;
    },
    compareAndSet(id, expected, next) {
      check();
      checkRevision(expected, next);
      const data = JSON.stringify(next);
      const result =
        expected === 0
          ? insert.run(id, next.revision, data)
          : change.run(next.revision, data, id, expected);
      return result.changes === 1;
    },
  };
}

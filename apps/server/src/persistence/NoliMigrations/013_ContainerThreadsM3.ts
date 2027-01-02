import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * M3 shared container schema extensions (Addendum §4): workspace volume & seed metadata,
 * dedicated OpenCode and Antigravity harness volumes, authoritative uncommitted-file counts,
 * and parked-retention scheduling columns (reusing M2's `revision`).
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`ALTER TABLE thread_containers ADD COLUMN workspace_volume TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN workspace_seeded_at TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN opencode_volume TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN antigravity_volume TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN uncommitted_files INTEGER`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN purge_after TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN retention_blocked_reason TEXT`;

  yield* sql`
    CREATE INDEX thread_containers_purge_due
    ON thread_containers (purge_after, thread_id)
    WHERE purge_after IS NOT NULL
      AND retention_blocked_reason IS NULL
      AND actual_state != 'deleted'
  `;
});

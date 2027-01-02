import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * Persists whether a real work container was ever admitted for a container thread so failed
 * initial seeds and retention-purged threads can be distinguished durably from exposed volumes.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    ALTER TABLE thread_containers
    ADD COLUMN work_container_admitted INTEGER NOT NULL DEFAULT 0
  `;

  yield* sql`
    UPDATE thread_containers
    SET work_container_admitted = 1
    WHERE container_id IS NOT NULL
       OR workspace_seeded_at IS NOT NULL
       OR generation > 1
       OR actual_state IN ('running', 'stopping', 'stopped', 'needs_rebuild', 'deleted')
  `;
});

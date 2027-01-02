import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * Leases that let an editor or SSH open a thread's container. Apart from `container_grants`, which
 * holds standing permissions: these expire, and a revoked one never comes back.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE container_editor_grants (
      id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      generation INTEGER NOT NULL,
      controller_instance_id TEXT NOT NULL,
      target_instance_id TEXT NOT NULL,
      direction TEXT NOT NULL CHECK (direction IN ('outbound', 'inbound', 'local')),
      pairing_identity TEXT,
      editor TEXT NOT NULL CHECK (editor IN ('vscode', 'cursor', 'ssh')),
      desired_state TEXT NOT NULL CHECK (desired_state IN ('pending', 'active', 'revoked', 'expired')),
      revision INTEGER NOT NULL DEFAULT 1,
      issued_at TEXT NOT NULL,
      hard_expires_at TEXT NOT NULL,
      last_disconnected_at TEXT,
      disconnect_expires_at TEXT,
      revoked_at TEXT,
      revocation_reason TEXT,
      updated_at TEXT NOT NULL,
      CHECK ((direction = 'local') = (pairing_identity IS NULL))
    ) WITHOUT ROWID
  `;

  // One live grant for each container an editor here or there can name, so its alias is never
  // ambiguous.
  yield* sql`
    CREATE UNIQUE INDEX container_editor_grants_live_binding
    ON container_editor_grants (controller_instance_id, target_instance_id, thread_id)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_editor_grants_hard_due
    ON container_editor_grants (hard_expires_at)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_editor_grants_disconnect_due
    ON container_editor_grants (disconnect_expires_at)
    WHERE desired_state IN ('pending', 'active') AND disconnect_expires_at IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX container_editor_grants_thread
    ON container_editor_grants (thread_id, generation)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_editor_grants_pairing
    ON container_editor_grants (pairing_identity)
    WHERE desired_state IN ('pending', 'active') AND pairing_identity IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX container_editor_grants_ended
    ON container_editor_grants (hard_expires_at)
    WHERE desired_state IN ('revoked', 'expired')
  `;
});

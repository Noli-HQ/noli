import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * M4-A container-to-container leased grants table with partial indexes for expiry,
 * local endpoint lookup, pairing invalidation, and pending reconciliation. Preserves
 * `thread_containers` from migration 010 while rebuilding `container_approvals` from 012
 * so its `kind` CHECK constraint accepts `'connection'`.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE container_c2c_grants (
      id TEXT NOT NULL PRIMARY KEY,
      direction TEXT NOT NULL CHECK (direction IN ('outbound', 'inbound', 'local')),
      source_environment_id TEXT NOT NULL,
      source_instance_id TEXT NOT NULL,
      source_thread_id TEXT NOT NULL,
      source_generation INTEGER NOT NULL,
      target_environment_id TEXT NOT NULL,
      target_instance_id TEXT NOT NULL,
      target_thread_id TEXT NOT NULL,
      target_generation INTEGER NOT NULL,
      target_port INTEGER NOT NULL,
      local_port INTEGER,
      pairing_identity TEXT,
      desired_state TEXT NOT NULL CHECK (desired_state IN ('pending', 'active', 'revoked', 'expired')),
      revision INTEGER NOT NULL DEFAULT 1,
      approved_at TEXT NOT NULL,
      expires_at TEXT NOT NULL,
      approved_ttl_ms INTEGER NOT NULL,
      peer_ack_revision INTEGER,
      peer_notification_pending INTEGER NOT NULL DEFAULT 0,
      revoked_at TEXT,
      revocation_reason TEXT,
      updated_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;

  yield* sql`
    CREATE INDEX container_c2c_grants_active_expiry
    ON container_c2c_grants (expires_at ASC, id ASC)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_source_thread
    ON container_c2c_grants (source_thread_id, source_generation)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_target_thread
    ON container_c2c_grants (target_thread_id, target_generation)
    WHERE desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_pairing
    ON container_c2c_grants (pairing_identity, desired_state)
    WHERE pairing_identity IS NOT NULL AND desired_state IN ('pending', 'active')
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_pending_reconcile
    ON container_c2c_grants (updated_at ASC, id ASC)
    WHERE desired_state IN ('pending', 'active') OR peer_notification_pending = 1
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_terminal_retention
    ON container_c2c_grants (updated_at ASC, id ASC)
    WHERE desired_state IN ('revoked', 'expired') AND peer_notification_pending = 0
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_terminal_count
    ON container_c2c_grants (id)
    WHERE desired_state IN ('revoked', 'expired')
  `;
  yield* sql`
    CREATE INDEX container_c2c_grants_peer_instances
    ON container_c2c_grants (source_instance_id, target_instance_id)
    WHERE direction != 'local' AND (desired_state IN ('pending', 'active') OR peer_notification_pending = 1)
  `;

  yield* sql`
    CREATE TABLE container_approvals_next (
      request_id TEXT NOT NULL PRIMARY KEY,
      thread_id TEXT NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('site', 'folder', 'connection')),
      target TEXT NOT NULL,
      requested_mode TEXT CHECK (requested_mode IN ('ro', 'rw')),
      detail_json TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'declined', 'cancelled', 'expired')),
      answer TEXT,
      created_at TEXT NOT NULL,
      expires_at TEXT NOT NULL,
      settled_at TEXT
    ) WITHOUT ROWID
  `;
  yield* sql`
    INSERT INTO container_approvals_next (
      request_id,
      thread_id,
      kind,
      target,
      requested_mode,
      detail_json,
      status,
      answer,
      created_at,
      expires_at,
      settled_at
    )
    SELECT
      request_id,
      thread_id,
      kind,
      target,
      requested_mode,
      detail_json,
      status,
      answer,
      created_at,
      expires_at,
      settled_at
    FROM container_approvals
  `;
  yield* sql`DROP TABLE container_approvals`;
  yield* sql`ALTER TABLE container_approvals_next RENAME TO container_approvals`;

  yield* sql`
    CREATE INDEX container_approvals_thread_status
    ON container_approvals (thread_id, status, created_at DESC)
  `;
  yield* sql`
    CREATE UNIQUE INDEX container_approvals_pending_unique
    ON container_approvals (thread_id, kind, target)
    WHERE status = 'pending'
  `;
  yield* sql`
    CREATE INDEX container_approvals_settled
    ON container_approvals (settled_at)
    WHERE settled_at IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX container_approvals_pending_expires
    ON container_approvals (expires_at)
    WHERE status = 'pending'
  `;
});

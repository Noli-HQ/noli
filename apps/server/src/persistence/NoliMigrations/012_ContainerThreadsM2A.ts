import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * M2-A container schema extensions: per-harness volumes, overlay digest tracking,
 * one-time Git seeding/branch metadata, clear-home crash safety, bounded blocked egress hits,
 * and durable container site/folder approval records.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`ALTER TABLE thread_containers ADD COLUMN claude_volume TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN codex_volume TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN volume_layout INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN gitdir_seeded_at TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN thread_branch TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN overlay_desired TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN overlay_mounted TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN clear_home_pending INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN blocked_overflow INTEGER NOT NULL DEFAULT 0`;

  // Bounded blocked egress hit log (cap 200 rows per thread + overflow count, 30d retention).
  yield* sql`
    CREATE TABLE container_blocked_hits (
      thread_id TEXT NOT NULL,
      host TEXT NOT NULL,
      port INTEGER NOT NULL,
      reason TEXT NOT NULL,
      hit_count INTEGER NOT NULL DEFAULT 1,
      last_seen_at TEXT NOT NULL,
      PRIMARY KEY (thread_id, host, port)
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE INDEX container_blocked_hits_thread_seen
    ON container_blocked_hits (thread_id, last_seen_at DESC, host ASC, port ASC)
  `;
  yield* sql`
    CREATE INDEX container_blocked_hits_last_seen
    ON container_blocked_hits (last_seen_at)
  `;

  // Durable container site/folder approvals (cap 1 pending per target, 3 per thread, 24h expiry, 30d retention).
  yield* sql`
    CREATE TABLE container_approvals (
      request_id TEXT NOT NULL PRIMARY KEY,
      thread_id TEXT NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('site', 'folder')),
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
  yield* sql`
    CREATE INDEX thread_containers_clear_home_pending
    ON thread_containers (updated_at ASC)
    WHERE clear_home_pending = 1 AND actual_state != 'deleted'
  `;
});

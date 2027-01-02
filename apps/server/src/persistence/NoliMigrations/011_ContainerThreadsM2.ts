import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * M2 container runtime schema extensions.
 * Preserves 010's `thread_containers.actual_state` CHECK intact (no table rebuild): wire
 * `"delete_pending_import"` is projected whenever `desired_state = 'deleted'`,
 * `actual_state != 'deleted'`, and `delete_blocked_reason IS NOT NULL`.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`ALTER TABLE thread_containers ADD COLUMN force_delete INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN delete_blocked_reason TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN revision INTEGER NOT NULL DEFAULT 1`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN desired_revision INTEGER NOT NULL DEFAULT 1`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN config_digest TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN worktree_removed_at TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN wait_reason TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN wait_stage TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN wait_run_id TEXT`;
  yield* sql`ALTER TABLE thread_containers ADD COLUMN wait_generation INTEGER`;

  // F5: guard worktrees until explicit removal is confirmed, even after actual_state = 'deleted'.
  yield* sql`
    CREATE INDEX thread_containers_guarded_worktree ON thread_containers (worktree_path)
    WHERE worktree_path IS NOT NULL AND execution_target = 'container' AND worktree_removed_at IS NULL
  `;

  // F14: deduplicate pre-existing active thread grants preferring least-privilege ('ro' over 'rw').
  yield* sql`
    UPDATE container_grants
    SET revoked_at = created_at
    WHERE scope = 'thread'
      AND revoked_at IS NULL
      AND thread_id IS NOT NULL
      AND id NOT IN (
        SELECT id FROM (
          SELECT id,
                 ROW_NUMBER() OVER (
                   PARTITION BY thread_id, kind, target
                   ORDER BY CASE WHEN mode = 'ro' THEN 0 WHEN mode IS NULL THEN 1 ELSE 2 END ASC,
                            created_at ASC,
                            id ASC
                 ) AS rn
          FROM container_grants
          WHERE scope = 'thread' AND revoked_at IS NULL AND thread_id IS NOT NULL
        )
        WHERE rn = 1
      )
  `;
  yield* sql`
    CREATE UNIQUE INDEX container_grants_active_thread_unique
    ON container_grants (thread_id, kind, target)
    WHERE scope = 'thread' AND revoked_at IS NULL AND thread_id IS NOT NULL
  `;

  // F7: authoritative runtime resource registry hidden from DockerInventory and refused by DockerProxy.
  yield* sql`
    CREATE TABLE container_runtime_resources (
      engine_id TEXT NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('container', 'volume', 'image')),
      name TEXT NOT NULL,
      role TEXT NOT NULL,
      thread_id TEXT,
      docker_id TEXT,
      created_at TEXT NOT NULL,
      PRIMARY KEY (engine_id, kind, name)
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE INDEX container_runtime_resources_docker_id
    ON container_runtime_resources (engine_id, kind, docker_id)
    WHERE docker_id IS NOT NULL
  `;

  // Confirmed upstream push ownership for container Git gateway authorization (A1).
  yield* sql`
    CREATE TABLE container_pushed_refs (
      thread_id TEXT NOT NULL,
      repository TEXT NOT NULL,
      ref_name TEXT NOT NULL,
      last_oid TEXT NOT NULL,
      confirmed_at TEXT NOT NULL,
      PRIMARY KEY (thread_id, repository, ref_name)
    ) WITHOUT ROWID
  `;

  // Durable state for two-step Continue on Host reviews and held-file release tracking.
  yield* sql`
    CREATE TABLE container_host_forks (
      operation_id TEXT NOT NULL PRIMARY KEY,
      source_thread_id TEXT NOT NULL,
      target_thread_id TEXT,
      base_commit TEXT NOT NULL,
      commit_sha TEXT NOT NULL,
      digest TEXT NOT NULL,
      held_json TEXT NOT NULL,
      held_count INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL CHECK (status IN ('importing', 'ready', 'confirmed', 'creating', 'done', 'failed', 'cancelled')),
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      released_at TEXT
    ) WITHOUT ROWID
  `;
  yield* sql`CREATE INDEX container_host_forks_source ON container_host_forks (source_thread_id)`;
  yield* sql`
    CREATE INDEX container_host_forks_target ON container_host_forks (target_thread_id)
    WHERE target_thread_id IS NOT NULL
  `;

  // Durable command receipts for container RPC idempotency across retries and restarts (Rule #1).
  yield* sql`
    CREATE TABLE container_operations (
      command_id TEXT NOT NULL PRIMARY KEY,
      thread_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      status TEXT NOT NULL CHECK (status IN ('pending', 'succeeded', 'failed')),
      grant_id TEXT,
      error TEXT,
      updated_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE INDEX container_operations_thread_updated
    ON container_operations (thread_id, updated_at)
  `;
});

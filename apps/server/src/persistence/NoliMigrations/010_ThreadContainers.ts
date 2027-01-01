import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Kept apart from the thread table so ThreadForkService can never copy a live container ID.
  yield* sql`
    CREATE TABLE thread_containers (
      thread_id TEXT NOT NULL PRIMARY KEY,
      project_id TEXT NOT NULL,
      execution_target TEXT NOT NULL CHECK (execution_target IN ('host', 'container')),
      workspace_mode TEXT NOT NULL DEFAULT 'bind_worktree' CHECK (workspace_mode IN ('bind_worktree', 'volume')),
      worktree_path TEXT,
      project_root_path TEXT,
      container_id TEXT,
      engine_id TEXT,
      image TEXT NOT NULL,
      tools_volume TEXT,
      gitdir_volume TEXT,
      home_volume TEXT,
      base_ref TEXT,
      base_commit TEXT,
      generation INTEGER NOT NULL DEFAULT 1,
      desired_state TEXT NOT NULL CHECK (desired_state IN ('running', 'stopped', 'absent', 'deleted')),
      actual_state TEXT NOT NULL CHECK (actual_state IN ('creating', 'running', 'stopping', 'stopped', 'absent', 'failed', 'needs_rebuild', 'deleted')),
      taint_reason TEXT CHECK (taint_reason IN ('port_squat', 'version_mismatch', 'bridge_error')),
      last_error TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
  yield* sql`CREATE INDEX thread_containers_project ON thread_containers (project_id)`;
  yield* sql`
    CREATE INDEX thread_containers_pending_reconcile ON thread_containers (desired_state, actual_state)
    WHERE desired_state != actual_state
  `;
  yield* sql`
    CREATE INDEX thread_containers_active_worktree ON thread_containers (worktree_path)
    WHERE worktree_path IS NOT NULL AND execution_target = 'container' AND actual_state != 'deleted'
  `;

  yield* sql`
    CREATE TABLE container_grants (
      id TEXT NOT NULL PRIMARY KEY,
      scope TEXT NOT NULL CHECK (scope IN ('thread', 'project')),
      thread_id TEXT,
      project_id TEXT NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('site', 'folder', 'local_port')),
      target TEXT NOT NULL,
      mode TEXT CHECK (mode IN ('ro', 'rw')),
      created_at TEXT NOT NULL,
      revoked_at TEXT,
      CHECK ((scope = 'thread') = (thread_id IS NOT NULL))
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE INDEX container_grants_thread ON container_grants (thread_id, kind)
    WHERE revoked_at IS NULL AND thread_id IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX container_grants_project ON container_grants (project_id, kind)
    WHERE revoked_at IS NULL
  `;
});

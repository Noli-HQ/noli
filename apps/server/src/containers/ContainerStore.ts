// oxlint-disable effecttsgo/node-builtin-import -- canonicalizing worktree roots for the O(1) spawn guard uses realpath.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerDesiredState,
  ContainerGrant,
  ContainerGrantKind,
  ContainerGrantMode,
  ContainerGrantScope,
  ContainerRecord,
  ContainerTaintReason,
  ContainerWorkspaceMode,
  ExecutionTarget,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import { setConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";

interface ThreadContainerRow {
  readonly thread_id: string;
  readonly project_id: string;
  readonly execution_target: string;
  readonly workspace_mode: string;
  readonly worktree_path: string | null;
  readonly project_root_path: string | null;
  readonly container_id: string | null;
  readonly engine_id: string | null;
  readonly image: string;
  readonly tools_volume: string | null;
  readonly gitdir_volume: string | null;
  readonly home_volume: string | null;
  readonly base_ref: string | null;
  readonly base_commit: string | null;
  readonly generation: number;
  readonly desired_state: string;
  readonly actual_state: string;
  readonly taint_reason: string | null;
  readonly last_error: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

interface ContainerGrantRow {
  readonly id: string;
  readonly scope: string;
  readonly thread_id: string | null;
  readonly project_id: string;
  readonly kind: string;
  readonly target: string;
  readonly mode: string | null;
  readonly created_at: string;
  readonly revoked_at: string | null;
}

const decodeRecord = (row: ThreadContainerRow): ContainerRecord => ({
  threadId: row.thread_id as ThreadId,
  projectId: row.project_id as ProjectId,
  executionTarget: row.execution_target as ExecutionTarget,
  workspaceMode: row.workspace_mode as ContainerWorkspaceMode,
  worktreePath: row.worktree_path,
  projectRootPath: row.project_root_path,
  containerId: row.container_id,
  engineId: row.engine_id,
  image: row.image,
  toolsVolume: row.tools_volume,
  gitdirVolume: row.gitdir_volume,
  homeVolume: row.home_volume,
  baseRef: row.base_ref,
  baseCommit: row.base_commit,
  generation: row.generation,
  desiredState: row.desired_state as ContainerDesiredState,
  actualState: row.actual_state as ContainerActualState,
  taintReason: row.taint_reason as ContainerTaintReason | null,
  lastError: row.last_error,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
});

const decodeGrant = (row: ContainerGrantRow): ContainerGrant => ({
  id: row.id,
  scope: row.scope as ContainerGrantScope,
  threadId: row.thread_id as ThreadId | null,
  projectId: row.project_id as ProjectId,
  kind: row.kind as ContainerGrantKind,
  target: row.target,
  mode: row.mode as ContainerGrantMode | null,
  createdAt: row.created_at,
  revokedAt: row.revoked_at,
});

export interface ContainerStatePatch {
  readonly containerId?: string | null | undefined;
  readonly engineId?: string | null | undefined;
  readonly toolsVolume?: string | null | undefined;
  readonly gitdirVolume?: string | null | undefined;
  readonly homeVolume?: string | null | undefined;
  readonly baseRef?: string | null | undefined;
  readonly baseCommit?: string | null | undefined;
  readonly generation?: number | undefined;
  readonly actualState?: ContainerActualState | undefined;
  readonly taintReason?: ContainerTaintReason | null | undefined;
  readonly lastError?: string | null | undefined;
  readonly updatedAt: string;
}

export class ContainerStore extends Context.Service<
  ContainerStore,
  {
    readonly get: (threadId: ThreadId) => Effect.Effect<ContainerRecord | null>;
    readonly isConfinedThread: (threadId: ThreadId) => Effect.Effect<boolean>;
    readonly listPendingReconcile: () => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly upsert: (record: ContainerRecord) => Effect.Effect<void>;
    readonly setDesiredState: (
      threadId: ThreadId,
      desiredState: ContainerDesiredState,
      updatedAt: string,
    ) => Effect.Effect<boolean>;
    readonly updateState: (threadId: ThreadId, patch: ContainerStatePatch) => Effect.Effect<void>;
    readonly listActiveGrants: (
      threadId: ThreadId,
      projectId: ProjectId,
      kind?: ContainerGrantKind,
    ) => Effect.Effect<ReadonlyArray<ContainerGrant>>;
    readonly insertGrant: (grant: ContainerGrant) => Effect.Effect<void>;
    readonly revokeGrant: (grantId: string, revokedAt: string) => Effect.Effect<void>;
    /** Retention cleanup: removes deleted container rows and old revoked grants before `cutoffIso`. */
    readonly pruneOldDeleted: (cutoffIso: string) => Effect.Effect<void>;
    /** O(1) snapshot of active confined worktree roots for ContainerSpawnGuard. */
    readonly confinedWorktreeRoots: () => ReadonlySet<string>;
  }
>()("noli/containers/ContainerStore") {}

const canonicalize = async (rawPath: string): Promise<ReadonlyArray<string>> => {
  const normalized = NodePath.resolve(rawPath);
  try {
    const real = await NodeFSP.realpath(normalized);
    return real === normalized ? [normalized] : [normalized, real];
  } catch {
    return [normalized];
  }
};

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // threadId -> tracked canonical/raw worktree roots so deletes untrack cleanly without stale leaks.
  const rootsByThread = new Map<string, ReadonlyArray<string>>();
  const allRoots = new Set<string>();

  const rebuildRootSet = () => {
    allRoots.clear();
    for (const entries of rootsByThread.values()) {
      for (const entry of entries) allRoots.add(entry);
    }
  };

  const trackWorktree = Effect.fnUntraced(function* (
    threadId: string,
    executionTarget: ExecutionTarget,
    actualState: ContainerActualState,
    worktreePath: string | null,
  ) {
    if (executionTarget !== "container" || actualState === "deleted" || worktreePath === null) {
      setConfinedWorktreeRoots(threadId, []);
      if (rootsByThread.delete(threadId)) rebuildRootSet();
      return;
    }
    const paths = yield* Effect.promise(() => canonicalize(worktreePath));
    rootsByThread.set(threadId, paths);
    setConfinedWorktreeRoots(threadId, paths);
    rebuildRootSet();
  });

  // Hydrate active confined worktrees on startup using the partial index.
  const initialRows = yield* sql<{ readonly thread_id: string; readonly worktree_path: string }>`
    SELECT thread_id, worktree_path
    FROM thread_containers
    WHERE worktree_path IS NOT NULL
      AND execution_target = 'container'
      AND actual_state != 'deleted'
  `.pipe(Effect.orDie);

  for (const row of initialRows) {
    yield* trackWorktree(row.thread_id, "container", "running", row.worktree_path);
  }

  const get = Effect.fn("ContainerStore.get")(function* (threadId: ThreadId) {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers WHERE thread_id = ${threadId} LIMIT 1
    `.pipe(Effect.orDie);
    const row = rows[0];
    return row === undefined ? null : decodeRecord(row);
  });

  const isConfinedThread = Effect.fn("ContainerStore.isConfinedThread")(function* (
    threadId: ThreadId,
  ) {
    const rows = yield* sql<{ readonly execution_target: string; readonly actual_state: string }>`
      SELECT execution_target, actual_state
      FROM thread_containers
      WHERE thread_id = ${threadId}
      LIMIT 1
    `.pipe(Effect.orDie);
    const row = rows[0];
    return (
      row !== undefined && row.execution_target === "container" && row.actual_state !== "deleted"
    );
  });

  const listPendingReconcile = Effect.fn("ContainerStore.listPendingReconcile")(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers
      WHERE desired_state != actual_state
      ORDER BY updated_at ASC
    `.pipe(Effect.orDie);
    return rows.map(decodeRecord);
  });

  const upsert = Effect.fn("ContainerStore.upsert")(function* (record: ContainerRecord) {
    const written = yield* sql<{
      readonly execution_target: string;
      readonly actual_state: string;
      readonly worktree_path: string | null;
    }>`
      INSERT INTO thread_containers (
        thread_id, project_id, execution_target, workspace_mode,
        worktree_path, project_root_path, container_id, engine_id, image,
        tools_volume, gitdir_volume, home_volume, base_ref, base_commit,
        generation, desired_state, actual_state, taint_reason, last_error,
        created_at, updated_at
      ) VALUES (
        ${record.threadId}, ${record.projectId}, ${record.executionTarget}, ${record.workspaceMode},
        ${record.worktreePath}, ${record.projectRootPath}, ${record.containerId}, ${record.engineId}, ${record.image},
        ${record.toolsVolume}, ${record.gitdirVolume}, ${record.homeVolume}, ${record.baseRef}, ${record.baseCommit},
        ${record.generation}, ${record.desiredState}, ${record.actualState}, ${record.taintReason}, ${record.lastError},
        ${record.createdAt}, ${record.updatedAt}
      )
      ON CONFLICT(thread_id) DO UPDATE SET
        project_id = excluded.project_id,
        execution_target = excluded.execution_target,
        workspace_mode = excluded.workspace_mode,
        worktree_path = excluded.worktree_path,
        project_root_path = excluded.project_root_path,
        container_id = excluded.container_id,
        engine_id = excluded.engine_id,
        image = excluded.image,
        tools_volume = excluded.tools_volume,
        gitdir_volume = excluded.gitdir_volume,
        home_volume = excluded.home_volume,
        base_ref = excluded.base_ref,
        base_commit = excluded.base_commit,
        generation = excluded.generation,
        desired_state = excluded.desired_state,
        actual_state = excluded.actual_state,
        taint_reason = excluded.taint_reason,
        last_error = excluded.last_error,
        updated_at = excluded.updated_at
      WHERE thread_containers.desired_state != 'deleted'
        AND thread_containers.actual_state != 'deleted'
      RETURNING execution_target, actual_state, worktree_path
    `.pipe(Effect.orDie);
    // Only update in-memory confinement roots when SQL actually accepted the write.
    const row = written[0];
    if (row !== undefined) {
      yield* trackWorktree(
        record.threadId,
        row.execution_target as ExecutionTarget,
        row.actual_state as ContainerActualState,
        row.worktree_path,
      );
    }
  });

  // Terminal deletion is enforced atomically in SQL so a concurrent stale caller cannot
  // overwrite `desired_state = 'deleted'` back to another state.
  const setDesiredState = Effect.fn("ContainerStore.setDesiredState")(function* (
    threadId: ThreadId,
    desiredState: ContainerDesiredState,
    updatedAt: string,
  ) {
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<{
            readonly desired_state: string;
            readonly actual_state: string;
          }>`
            SELECT desired_state, actual_state
            FROM thread_containers
            WHERE thread_id = ${threadId}
            LIMIT 1
          `;
          const row = rows[0];
          if (row === undefined) return false;
          if (
            desiredState !== "deleted" &&
            (row.desired_state === "deleted" || row.actual_state === "deleted")
          ) {
            return false;
          }
          if (row.desired_state === desiredState) return false;
          if (desiredState === "deleted") {
            yield* sql`
              UPDATE thread_containers
              SET desired_state = ${desiredState}, updated_at = ${updatedAt}
              WHERE thread_id = ${threadId} AND desired_state != ${desiredState}
            `;
          } else {
            yield* sql`
              UPDATE thread_containers
              SET desired_state = ${desiredState}, updated_at = ${updatedAt}
              WHERE thread_id = ${threadId}
                AND desired_state != ${desiredState}
                AND desired_state != 'deleted'
                AND actual_state != 'deleted'
            `;
          }
          return true;
        }),
      )
      .pipe(Effect.orDie);
  });

  // Targeted UPDATE never touches `desired_state`, eliminating lost-update races with setDesiredState.
  const updateState = Effect.fn("ContainerStore.updateState")(function* (
    threadId: ThreadId,
    patch: ContainerStatePatch,
  ) {
    const updated = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<ThreadContainerRow>`
            SELECT * FROM thread_containers WHERE thread_id = ${threadId} LIMIT 1
          `;
          const row = rows[0];
          if (row === undefined) return null;
          const containerId =
            patch.containerId !== undefined ? patch.containerId : row.container_id;
          const engineId = patch.engineId !== undefined ? patch.engineId : row.engine_id;
          const toolsVolume =
            patch.toolsVolume !== undefined ? patch.toolsVolume : row.tools_volume;
          const gitdirVolume =
            patch.gitdirVolume !== undefined ? patch.gitdirVolume : row.gitdir_volume;
          const homeVolume = patch.homeVolume !== undefined ? patch.homeVolume : row.home_volume;
          const baseRef = patch.baseRef !== undefined ? patch.baseRef : row.base_ref;
          const baseCommit = patch.baseCommit !== undefined ? patch.baseCommit : row.base_commit;
          const generation = patch.generation !== undefined ? patch.generation : row.generation;
          const actualState = (
            patch.actualState !== undefined ? patch.actualState : row.actual_state
          ) as ContainerActualState;
          const taintReason =
            patch.taintReason !== undefined ? patch.taintReason : row.taint_reason;
          const lastError = patch.lastError !== undefined ? patch.lastError : row.last_error;

          yield* sql`
            UPDATE thread_containers
            SET container_id = ${containerId},
                engine_id = ${engineId},
                tools_volume = ${toolsVolume},
                gitdir_volume = ${gitdirVolume},
                home_volume = ${homeVolume},
                base_ref = ${baseRef},
                base_commit = ${baseCommit},
                generation = ${generation},
                actual_state = ${actualState},
                taint_reason = ${taintReason},
                last_error = ${lastError},
                updated_at = ${patch.updatedAt}
            WHERE thread_id = ${threadId}
          `;
          return {
            executionTarget: row.execution_target as ExecutionTarget,
            actualState,
            worktreePath: row.worktree_path,
          };
        }),
      )
      .pipe(Effect.orDie);
    if (updated !== null) {
      yield* trackWorktree(
        threadId,
        updated.executionTarget,
        updated.actualState,
        updated.worktreePath,
      );
    }
  });

  const listActiveGrants = Effect.fn("ContainerStore.listActiveGrants")(function* (
    threadId: ThreadId,
    projectId: ProjectId,
    kind?: ContainerGrantKind,
  ) {
    const rows =
      kind === undefined
        ? yield* sql<ContainerGrantRow>`
              SELECT * FROM container_grants
              WHERE revoked_at IS NULL
                AND ((scope = 'thread' AND thread_id = ${threadId})
                  OR (scope = 'project' AND project_id = ${projectId}))
              ORDER BY created_at ASC
            `
        : yield* sql<ContainerGrantRow>`
              SELECT * FROM container_grants
              WHERE revoked_at IS NULL
                AND kind = ${kind}
                AND ((scope = 'thread' AND thread_id = ${threadId})
                  OR (scope = 'project' AND project_id = ${projectId}))
              ORDER BY created_at ASC
            `;
    return rows.map(decodeGrant);
  }, Effect.orDie);

  const insertGrant = Effect.fn("ContainerStore.insertGrant")(function* (grant: ContainerGrant) {
    yield* sql`
      INSERT OR REPLACE INTO container_grants (
        id, scope, thread_id, project_id, kind, target, mode, created_at, revoked_at
      ) VALUES (
        ${grant.id}, ${grant.scope}, ${grant.threadId}, ${grant.projectId},
        ${grant.kind}, ${grant.target}, ${grant.mode}, ${grant.createdAt}, ${grant.revokedAt}
      )
    `.pipe(Effect.orDie);
  });

  const revokeGrant = Effect.fn("ContainerStore.revokeGrant")(function* (
    grantId: string,
    revokedAt: string,
  ) {
    yield* sql`
      UPDATE container_grants
      SET revoked_at = ${revokedAt}
      WHERE id = ${grantId} AND revoked_at IS NULL
    `.pipe(Effect.orDie);
  });

  const pruneOldDeleted = Effect.fn("ContainerStore.pruneOldDeleted")(function* (
    cutoffIso: string,
  ) {
    yield* sql`
        DELETE FROM thread_containers
        WHERE actual_state = 'deleted' AND desired_state = 'deleted' AND updated_at < ${cutoffIso}
      `;
    yield* sql`
        DELETE FROM container_grants
        WHERE revoked_at IS NOT NULL AND revoked_at < ${cutoffIso}
      `;
  }, Effect.orDie);

  return ContainerStore.of({
    get,
    isConfinedThread,
    listPendingReconcile,
    upsert,
    setDesiredState,
    updateState,
    listActiveGrants,
    insertGrant,
    revokeGrant,
    pruneOldDeleted,
    confinedWorktreeRoots: () => allRoots,
  });
});

export const layer = Layer.effect(ContainerStore, make);

export const layerEmpty = Layer.succeed(
  ContainerStore,
  ContainerStore.of({
    get: Effect.fn("ContainerStore.get")(() => Effect.succeed(null)),
    isConfinedThread: Effect.fn("ContainerStore.isConfinedThread")(() => Effect.succeed(false)),
    listPendingReconcile: Effect.fn("ContainerStore.listPendingReconcile")(() =>
      Effect.succeed([]),
    ),
    upsert: Effect.fn("ContainerStore.upsert")(() => Effect.void),
    setDesiredState: Effect.fn("ContainerStore.setDesiredState")(() => Effect.succeed(false)),
    updateState: Effect.fn("ContainerStore.updateState")(() => Effect.void),
    listActiveGrants: Effect.fn("ContainerStore.listActiveGrants")(() => Effect.succeed([])),
    insertGrant: Effect.fn("ContainerStore.insertGrant")(() => Effect.void),
    revokeGrant: Effect.fn("ContainerStore.revokeGrant")(() => Effect.void),
    pruneOldDeleted: Effect.fn("ContainerStore.pruneOldDeleted")(() => Effect.void),
    confinedWorktreeRoots: () => new Set(),
  }),
);

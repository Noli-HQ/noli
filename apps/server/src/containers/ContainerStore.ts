// oxlint-disable effecttsgo/node-builtin-import -- canonicalizing worktree roots for the O(1) spawn guard uses realpath.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { CommandId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerDesiredState,
  ContainerEngineIssueKind,
  ContainerGrant,
  ContainerGrantKind,
  ContainerGrantMode,
  ContainerGrantScope,
  ContainerOperationKind,
  ContainerOperationRecord,
  ContainerOperationStatus,
  ContainerRecord,
  ContainerTaintReason,
  ContainerWorkspaceMode,
  ExecutionTarget,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import { setConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";

export type ContainerRuntimeResourceKind = "container" | "volume" | "image";

export interface ContainerRuntimeResourceRow {
  readonly engineId: string;
  readonly kind: ContainerRuntimeResourceKind;
  readonly name: string;
  readonly role: string;
  readonly threadId: ThreadId | null;
  readonly dockerId: string | null;
  readonly createdAt: string;
}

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
  readonly revision?: number | null;
  readonly desired_revision?: number | null;
  readonly config_digest?: string | null;
  readonly force_delete?: number | null;
  readonly delete_blocked_reason?: string | null;
  readonly worktree_removed_at?: string | null;
  readonly wait_reason?: string | null;
  readonly wait_stage?: string | null;
  readonly wait_run_id?: string | null;
  readonly wait_generation?: number | null;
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

interface RuntimeResourceSqlRow {
  readonly engine_id: string;
  readonly kind: string;
  readonly name: string;
  readonly role: string;
  readonly thread_id: string | null;
  readonly docker_id: string | null;
  readonly created_at: string;
}

interface ContainerOperationSqlRow {
  readonly command_id: string;
  readonly thread_id: string;
  readonly kind: string;
  readonly status: string;
  readonly grant_id: string | null;
  readonly error: string | null;
  readonly updated_at: string;
}

const decodeOperation = (row: ContainerOperationSqlRow): ContainerOperationRecord => ({
  commandId: row.command_id as CommandId,
  kind: row.kind as ContainerOperationKind,
  status: row.status as ContainerOperationStatus,
  updatedAt: row.updated_at,
  ...(row.error === null ? {} : { error: row.error }),
  ...(row.grant_id === null ? {} : { grantId: row.grant_id }),
});

const projectWireActualState = (row: ThreadContainerRow): ContainerActualState => {
  if (
    row.desired_state === "deleted" &&
    row.actual_state !== "deleted" &&
    (row.delete_blocked_reason ?? null) !== null
  ) {
    return "delete_pending_import";
  }
  return row.actual_state as ContainerActualState;
};

// Migration 010's CHECK constraint excludes wire-projected "delete_pending_import".
const toSqlActualState = (
  state: ContainerActualState,
  fallback: Exclude<ContainerActualState, "delete_pending_import"> = "stopped",
): Exclude<ContainerActualState, "delete_pending_import"> =>
  state === "delete_pending_import" ? fallback : state;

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
  revision: row.revision ?? 1,
  desiredRevision: row.desired_revision ?? 1,
  configDigest: row.config_digest ?? null,
  forceDelete: (row.force_delete ?? 0) === 1,
  deleteBlockedReason: row.delete_blocked_reason ?? null,
  worktreeRemovedAt: row.worktree_removed_at ?? null,
  desiredState: row.desired_state as ContainerDesiredState,
  actualState: projectWireActualState(row),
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

const decodeRuntimeResource = (row: RuntimeResourceSqlRow): ContainerRuntimeResourceRow => ({
  engineId: row.engine_id,
  kind: row.kind as ContainerRuntimeResourceKind,
  name: row.name,
  role: row.role,
  threadId: row.thread_id as ThreadId | null,
  dockerId: row.docker_id,
  createdAt: row.created_at,
});

export interface ContainerStatePatch {
  readonly worktreePath?: string | null | undefined;
  readonly projectRootPath?: string | null | undefined;
  readonly image?: string | undefined;
  readonly containerId?: string | null | undefined;
  readonly engineId?: string | null | undefined;
  readonly toolsVolume?: string | null | undefined;
  readonly gitdirVolume?: string | null | undefined;
  readonly homeVolume?: string | null | undefined;
  readonly baseRef?: string | null | undefined;
  readonly baseCommit?: string | null | undefined;
  readonly generation?: number | undefined;
  readonly configDigest?: string | null | undefined;
  readonly forceDelete?: boolean | undefined;
  readonly deleteBlockedReason?: string | null | undefined;
  readonly worktreeRemovedAt?: string | null | undefined;
  readonly waitReason?: ContainerEngineIssueKind | null | undefined;
  readonly waitStage?: "container" | "setup" | "turn" | "resume" | null | undefined;
  readonly waitRunId?: string | null | undefined;
  readonly waitGeneration?: number | null | undefined;
  readonly actualState?: ContainerActualState | undefined;
  readonly taintReason?: ContainerTaintReason | null | undefined;
  readonly lastError?: string | null | undefined;
  readonly updatedAt: string;
}

export interface SetDesiredStateOptions {
  readonly forceDelete?: boolean | undefined;
  readonly expectedDesiredRevision?: number | undefined;
}

export class ContainerStore extends Context.Service<
  ContainerStore,
  {
    readonly get: (threadId: ThreadId) => Effect.Effect<ContainerRecord | null>;
    readonly isConfinedThread: (threadId: ThreadId) => Effect.Effect<boolean>;
    readonly listPendingReconcile: () => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly listByProject: (
      projectId: ProjectId,
      options?: { readonly includeDeletedIntent?: boolean },
    ) => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly listRunning: (projectId?: ProjectId) => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly listAllActiveContainers: () => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly listPendingCleanups: () => Effect.Effect<ReadonlyArray<ContainerRecord>>;
    readonly listDeletedAwaitingWorktreeRemoval: () => Effect.Effect<
      ReadonlyArray<ContainerRecord>
    >;
    readonly countRetainedDeletes: () => Effect.Effect<number>;
    /** Returns false when conditional upsert matched a terminal deleted row (0 rows written). */
    readonly upsert: (record: ContainerRecord) => Effect.Effect<boolean>;
    readonly setDesiredState: (
      threadId: ThreadId,
      desiredState: ContainerDesiredState,
      updatedAt: string,
      options?: SetDesiredStateOptions,
    ) => Effect.Effect<boolean>;
    /** Directly persists `force_delete = 1` even when `desired_state` is already `'deleted'`. */
    readonly markForceDelete: (threadId: ThreadId, updatedAt: string) => Effect.Effect<boolean>;
    readonly markWorktreeRemoved: (threadId: ThreadId, removedAt: string) => Effect.Effect<void>;
    /** Resets placeholder binding after an aborted launch without tombstoning desired_state. */
    readonly resetWorktreeBinding: (threadId: ThreadId, updatedAt: string) => Effect.Effect<void>;
    readonly updateState: (threadId: ThreadId, patch: ContainerStatePatch) => Effect.Effect<void>;
    readonly getGrant: (grantId: string) => Effect.Effect<ContainerGrant | null>;
    readonly listActiveGrants: (
      threadId: ThreadId,
      projectId: ProjectId,
      kind?: ContainerGrantKind,
    ) => Effect.Effect<ReadonlyArray<ContainerGrant>>;
    readonly listActiveThreadGrants: (
      threadId: ThreadId,
      kind?: ContainerGrantKind,
    ) => Effect.Effect<ReadonlyArray<ContainerGrant>>;
    readonly listActiveLegacyProjectGrants: () => Effect.Effect<ReadonlyArray<ContainerGrant>>;
    /** Inserts or upserts an active grant and returns the persisted grant ID. */
    readonly insertGrant: (grant: ContainerGrant) => Effect.Effect<string>;
    readonly revokeGrant: (grantId: string, revokedAt: string) => Effect.Effect<void>;
    /** Retention cleanup: removes deleted rows only after `worktree_removed_at` is confirmed (F5). */
    readonly pruneOldDeleted: (cutoffIso: string) => Effect.Effect<void>;
    /** O(1) snapshot of active confined worktree roots for ContainerSpawnGuard. */
    readonly confinedWorktreeRoots: () => ReadonlySet<string>;
    /** F7: records runtime containers, volumes, and helper images so DockerInventory/DockerProxy hide/refuse them. */
    readonly registerRuntimeResource: (row: ContainerRuntimeResourceRow) => Effect.Effect<void>;
    readonly setRuntimeResourceDockerId: (input: {
      readonly engineId: string;
      readonly kind: ContainerRuntimeResourceKind;
      readonly name: string;
      readonly dockerId: string;
    }) => Effect.Effect<void>;
    readonly removeRuntimeResource: (input: {
      readonly engineId: string;
      readonly kind: ContainerRuntimeResourceKind;
      readonly name: string;
    }) => Effect.Effect<void>;
    readonly removeRuntimeResourceByDockerId: (input: {
      readonly engineId: string;
      readonly kind: ContainerRuntimeResourceKind;
      readonly dockerIdOrName: string;
    }) => Effect.Effect<void>;
    readonly listRuntimeResources: (
      engineId: string,
    ) => Effect.Effect<ReadonlyArray<ContainerRuntimeResourceRow>>;
    readonly isRuntimeResource: (
      engineId: string,
      kind: ContainerRuntimeResourceKind,
      idOrName: string,
    ) => boolean;
    /** Durable command receipts for container RPC idempotency (Rule #1). */
    readonly recordOperationIfAbsent: (input: {
      readonly commandId: CommandId;
      readonly threadId: ThreadId;
      readonly kind: ContainerOperationKind;
      readonly updatedAt: string;
      readonly grantId?: string | undefined;
    }) => Effect.Effect<{ readonly inserted: boolean; readonly record: ContainerOperationRecord }>;
    readonly settleOperation: (input: {
      readonly commandId: CommandId;
      readonly threadId: ThreadId;
      readonly status: "succeeded" | "failed";
      readonly updatedAt: string;
      readonly error?: string | undefined;
      readonly grantId?: string | undefined;
      readonly retentionCutoffIso: string;
      readonly maxSettledPerThread: number;
    }) => Effect.Effect<void>;
    readonly getOperation: (commandId: CommandId) => Effect.Effect<ContainerOperationRecord | null>;
    readonly listRecentOperations: (
      threadId: ThreadId,
      cutoffIso: string,
      maxSettled: number,
    ) => Effect.Effect<ReadonlyArray<ContainerOperationRecord>>;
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

interface EngineRuntimeResourceMirror {
  readonly byKey: Map<string, ContainerRuntimeResourceRow>;
  readonly idsByKind: Record<ContainerRuntimeResourceKind, Set<string>>;
  readonly namesByKind: Record<ContainerRuntimeResourceKind, Set<string>>;
}

const makeEmptyEngineMirror = (): EngineRuntimeResourceMirror => ({
  byKey: new Map(),
  idsByKind: { container: new Set(), volume: new Set(), image: new Set() },
  namesByKind: { container: new Set(), volume: new Set(), image: new Set() },
});

const resourceKey = (kind: ContainerRuntimeResourceKind, name: string) => `${kind}:${name}`;

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // threadId -> tracked canonical/raw worktree roots so deletes untrack only after worktree removal (F5).
  const rootsByThread = new Map<string, ReadonlyArray<string>>();
  const allRoots = new Set<string>();
  const runtimeResourcesByEngine = new Map<string, EngineRuntimeResourceMirror>();

  const mirrorForEngine = (engineId: string): EngineRuntimeResourceMirror => {
    let mirror = runtimeResourcesByEngine.get(engineId);
    if (mirror === undefined) {
      mirror = makeEmptyEngineMirror();
      runtimeResourcesByEngine.set(engineId, mirror);
    }
    return mirror;
  };

  const rebuildMirrorSets = (mirror: EngineRuntimeResourceMirror) => {
    mirror.idsByKind.container.clear();
    mirror.idsByKind.volume.clear();
    mirror.idsByKind.image.clear();
    mirror.namesByKind.container.clear();
    mirror.namesByKind.volume.clear();
    mirror.namesByKind.image.clear();
    for (const row of mirror.byKey.values()) {
      mirror.namesByKind[row.kind].add(row.name);
      if (row.dockerId !== null) mirror.idsByKind[row.kind].add(row.dockerId);
    }
  };

  const rebuildRootSet = () => {
    allRoots.clear();
    for (const entries of rootsByThread.values()) {
      for (const entry of entries) allRoots.add(entry);
    }
  };

  const trackWorktree = Effect.fnUntraced(function* (
    threadId: string,
    executionTarget: ExecutionTarget,
    worktreePath: string | null,
    worktreeRemovedAt: string | null,
  ) {
    // F5: guard remains armed until worktree_removed_at is confirmed, even after actual_state = 'deleted'.
    if (executionTarget !== "container" || worktreePath === null || worktreeRemovedAt !== null) {
      setConfinedWorktreeRoots(threadId, []);
      if (rootsByThread.delete(threadId)) rebuildRootSet();
      return;
    }
    const paths = yield* Effect.promise(() => canonicalize(worktreePath));
    rootsByThread.set(threadId, paths);
    setConfinedWorktreeRoots(threadId, paths);
    rebuildRootSet();
  });

  // F5: hydrate all unremoved confined worktrees on startup via the partial index.
  // For deleted rows whose directory is already ENOENT (e.g., M1 deleted rows or externally
  // removed directories), immediately record worktree_removed_at to release the guard.
  const initialRows = yield* sql<{
    readonly thread_id: string;
    readonly worktree_path: string;
    readonly actual_state: string;
  }>`
    SELECT thread_id, worktree_path, actual_state
    FROM thread_containers
    WHERE worktree_path IS NOT NULL
      AND execution_target = 'container'
      AND worktree_removed_at IS NULL
  `.pipe(Effect.orDie);

  const startupNowIso = DateTime.formatIso(yield* DateTime.now);
  // Fail any in-flight command receipts left pending when a previous process exited.
  yield* sql`
    UPDATE container_operations
    SET status = 'failed',
        error = 'Interrupted by server restart.',
        updated_at = ${startupNowIso}
    WHERE status = 'pending'
  `.pipe(Effect.orDie);

  for (const row of initialRows) {
    if (row.actual_state === "deleted") {
      const existsOnDisk = yield* Effect.promise(() =>
        NodeFSP.lstat(row.worktree_path).then(
          () => true,
          (err: NodeJS.ErrnoException) => err.code !== "ENOENT",
        ),
      );
      if (!existsOnDisk) {
        yield* sql`
          UPDATE thread_containers
          SET worktree_removed_at = ${startupNowIso},
              container_id = NULL,
              revision = revision + 1,
              updated_at = ${startupNowIso}
          WHERE thread_id = ${row.thread_id}
            AND worktree_removed_at IS NULL
        `.pipe(Effect.orDie);
        yield* trackWorktree(row.thread_id, "container", row.worktree_path, startupNowIso);
        continue;
      }
    }
    yield* trackWorktree(row.thread_id, "container", row.worktree_path, null);
  }

  // F7: hydrate runtime resource registry for O(1) DockerInventory/DockerProxy checks.
  const initialRuntimeResources = yield* sql<RuntimeResourceSqlRow>`
    SELECT engine_id, kind, name, role, thread_id, docker_id, created_at
    FROM container_runtime_resources
  `.pipe(Effect.orDie);
  for (const row of initialRuntimeResources) {
    const decoded = decodeRuntimeResource(row);
    const mirror = mirrorForEngine(decoded.engineId);
    mirror.byKey.set(resourceKey(decoded.kind, decoded.name), decoded);
  }
  for (const mirror of runtimeResourcesByEngine.values()) {
    rebuildMirrorSets(mirror);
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
    const rows = yield* sql<{
      readonly execution_target: string;
      readonly actual_state: string;
      readonly worktree_removed_at: string | null;
    }>`
      SELECT execution_target, actual_state, worktree_removed_at
      FROM thread_containers
      WHERE thread_id = ${threadId}
      LIMIT 1
    `.pipe(Effect.orDie);
    const row = rows[0];
    return (
      row !== undefined &&
      row.execution_target === "container" &&
      (row.actual_state !== "deleted" || row.worktree_removed_at === null)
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

  const listByProject = Effect.fn("ContainerStore.listByProject")(function* (
    projectId: ProjectId,
    options?: { readonly includeDeletedIntent?: boolean },
  ) {
    const rows =
      options?.includeDeletedIntent === true
        ? yield* sql<ThreadContainerRow>`
            SELECT * FROM thread_containers
            WHERE project_id = ${projectId}
              AND execution_target = 'container'
              AND actual_state != 'deleted'
            ORDER BY created_at ASC
          `
        : yield* sql<ThreadContainerRow>`
            SELECT * FROM thread_containers
            WHERE project_id = ${projectId}
              AND execution_target = 'container'
              AND desired_state != 'deleted'
              AND actual_state != 'deleted'
            ORDER BY created_at ASC
          `;
    return rows.map(decodeRecord);
  }, Effect.orDie);

  const listAllActiveContainers = Effect.fn("ContainerStore.listAllActiveContainers")(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers
      WHERE execution_target = 'container'
        AND actual_state != 'deleted'
      ORDER BY created_at ASC
    `.pipe(Effect.orDie);
    return rows.map(decodeRecord);
  });

  const listRunning = Effect.fn("ContainerStore.listRunning")(function* (projectId?: ProjectId) {
    const rows =
      projectId === undefined
        ? yield* sql<ThreadContainerRow>`
            SELECT * FROM thread_containers
            WHERE execution_target = 'container' AND actual_state = 'running'
          `
        : yield* sql<ThreadContainerRow>`
            SELECT * FROM thread_containers
            WHERE project_id = ${projectId}
              AND execution_target = 'container'
              AND actual_state = 'running'
          `;
    return rows.map(decodeRecord);
  }, Effect.orDie);

  const listPendingCleanups = Effect.fn("ContainerStore.listPendingCleanups")(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers
      WHERE execution_target = 'container'
        AND desired_state = 'deleted'
        AND actual_state != 'deleted'
      ORDER BY updated_at DESC
    `.pipe(Effect.orDie);
    return rows.map(decodeRecord);
  });

  const listDeletedAwaitingWorktreeRemoval = Effect.fn(
    "ContainerStore.listDeletedAwaitingWorktreeRemoval",
  )(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers
      WHERE execution_target = 'container'
        AND actual_state = 'deleted'
        AND worktree_path IS NOT NULL
        AND worktree_removed_at IS NULL
      ORDER BY updated_at ASC
    `.pipe(Effect.orDie);
    return rows.map(decodeRecord);
  });

  const countRetainedDeletes = Effect.fn("ContainerStore.countRetainedDeletes")(function* () {
    const rows = yield* sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count
      FROM thread_containers
      WHERE execution_target = 'container'
        AND desired_state = 'deleted'
        AND actual_state != 'deleted'
        AND delete_blocked_reason IS NOT NULL
    `.pipe(Effect.orDie);
    return Number(rows[0]?.count ?? 0);
  });

  const upsert = Effect.fn("ContainerStore.upsert")(function* (record: ContainerRecord) {
    const sqlActualState = toSqlActualState(record.actualState, "absent");
    const forceDeleteInt = record.forceDelete ? 1 : 0;
    const written = yield* sql<{
      readonly execution_target: string;
      readonly worktree_path: string | null;
      readonly worktree_removed_at: string | null;
    }>`
      INSERT INTO thread_containers (
        thread_id, project_id, execution_target, workspace_mode,
        worktree_path, project_root_path, container_id, engine_id, image,
        tools_volume, gitdir_volume, home_volume, base_ref, base_commit,
        generation, revision, desired_revision, config_digest,
        force_delete, delete_blocked_reason, worktree_removed_at,
        desired_state, actual_state, taint_reason, last_error,
        created_at, updated_at
      ) VALUES (
        ${record.threadId}, ${record.projectId}, ${record.executionTarget}, ${record.workspaceMode},
        ${record.worktreePath}, ${record.projectRootPath}, ${record.containerId}, ${record.engineId}, ${record.image},
        ${record.toolsVolume}, ${record.gitdirVolume}, ${record.homeVolume}, ${record.baseRef}, ${record.baseCommit},
        ${record.generation}, ${record.revision}, ${record.desiredRevision}, ${record.configDigest},
        ${forceDeleteInt}, ${record.deleteBlockedReason}, ${record.worktreeRemovedAt},
        ${record.desiredState}, ${sqlActualState}, ${record.taintReason}, ${record.lastError},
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
        base_commit = COALESCE(thread_containers.base_commit, excluded.base_commit),
        generation = excluded.generation,
        revision = thread_containers.revision + 1,
        desired_revision = CASE
          WHEN thread_containers.desired_state != excluded.desired_state THEN thread_containers.desired_revision + 1
          ELSE thread_containers.desired_revision
        END,
        config_digest = COALESCE(excluded.config_digest, thread_containers.config_digest),
        force_delete = CASE WHEN thread_containers.force_delete = 1 OR excluded.force_delete = 1 THEN 1 ELSE 0 END,
        delete_blocked_reason = excluded.delete_blocked_reason,
        worktree_removed_at = COALESCE(thread_containers.worktree_removed_at, excluded.worktree_removed_at),
        desired_state = excluded.desired_state,
        actual_state = excluded.actual_state,
        taint_reason = excluded.taint_reason,
        last_error = excluded.last_error,
        updated_at = excluded.updated_at
      WHERE thread_containers.desired_state != 'deleted'
        AND thread_containers.actual_state != 'deleted'
      RETURNING execution_target, worktree_path, worktree_removed_at
    `.pipe(Effect.orDie);
    const row = written[0];
    if (row !== undefined) {
      yield* trackWorktree(
        record.threadId,
        row.execution_target as ExecutionTarget,
        row.worktree_path,
        row.worktree_removed_at,
      );
      return true;
    }
    return false;
  });

  // Terminal deletion is enforced atomically in SQL so a concurrent stale caller cannot
  // overwrite `desired_state = 'deleted'` back to another state, while forced delete upgrades
  // `force_delete` even when `desired_state` is already `'deleted'`.
  const setDesiredState = Effect.fn("ContainerStore.setDesiredState")(function* (
    threadId: ThreadId,
    desiredState: ContainerDesiredState,
    updatedAt: string,
    options?: SetDesiredStateOptions,
  ) {
    const forceDeleteInt = options?.forceDelete === true ? 1 : 0;
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const rows = yield* sql<{
            readonly desired_state: string;
            readonly actual_state: string;
            readonly force_delete: number;
            readonly delete_blocked_reason: string | null;
            readonly desired_revision: number;
          }>`
            SELECT desired_state, actual_state, force_delete, delete_blocked_reason, desired_revision
            FROM thread_containers
            WHERE thread_id = ${threadId}
            LIMIT 1
          `;
          const row = rows[0];
          if (row === undefined) return false;
          if (
            options?.expectedDesiredRevision !== undefined &&
            row.desired_revision > options.expectedDesiredRevision
          ) {
            return false;
          }
          if (
            desiredState !== "deleted" &&
            (row.desired_state === "deleted" || row.actual_state === "deleted")
          ) {
            return false;
          }
          if (desiredState === "deleted") {
            if (row.actual_state === "deleted") return false;
            const upgradesForce = forceDeleteInt === 1 && row.force_delete === 0;
            const clearsBlocked = forceDeleteInt === 1 && row.delete_blocked_reason !== null;
            if (row.desired_state === "deleted" && !upgradesForce && !clearsBlocked) {
              return false;
            }
            yield* sql`
              UPDATE thread_containers
              SET desired_state = 'deleted',
                  force_delete = CASE WHEN force_delete = 1 OR ${forceDeleteInt} = 1 THEN 1 ELSE 0 END,
                  delete_blocked_reason = CASE WHEN ${forceDeleteInt} = 1 THEN NULL ELSE delete_blocked_reason END,
                  revision = revision + 1,
                  desired_revision = desired_revision + 1,
                  updated_at = ${updatedAt}
              WHERE thread_id = ${threadId}
                AND actual_state != 'deleted'
            `;
            return true;
          }
          if (row.desired_state === desiredState) return false;
          yield* sql`
            UPDATE thread_containers
            SET desired_state = ${desiredState},
                revision = revision + 1,
                desired_revision = desired_revision + 1,
                updated_at = ${updatedAt}
            WHERE thread_id = ${threadId}
              AND desired_state != ${desiredState}
              AND desired_state != 'deleted'
              AND actual_state != 'deleted'
          `;
          return true;
        }),
      )
      .pipe(Effect.orDie);
  });

  const markForceDelete = Effect.fn("ContainerStore.markForceDelete")(function* (
    threadId: ThreadId,
    updatedAt: string,
  ) {
    const written = yield* sql<{ readonly thread_id: string }>`
      UPDATE thread_containers
      SET desired_state = 'deleted',
          force_delete = 1,
          delete_blocked_reason = NULL,
          revision = revision + 1,
          desired_revision = desired_revision + 1,
          updated_at = ${updatedAt}
      WHERE thread_id = ${threadId}
        AND actual_state != 'deleted'
      RETURNING thread_id
    `.pipe(Effect.orDie);
    return written.length > 0;
  });

  const resetWorktreeBinding = Effect.fn("ContainerStore.resetWorktreeBinding")(function* (
    threadId: ThreadId,
    updatedAt: string,
  ) {
    const written = yield* sql<{ readonly execution_target: string }>`
      UPDATE thread_containers
      SET worktree_path = NULL,
          base_commit = NULL,
          container_id = NULL,
          config_digest = NULL,
          actual_state = 'absent',
          worktree_removed_at = NULL,
          revision = revision + 1,
          updated_at = ${updatedAt}
      WHERE thread_id = ${threadId}
        AND desired_state != 'deleted'
        AND actual_state != 'deleted'
      RETURNING execution_target
    `.pipe(Effect.orDie);
    if (written[0] !== undefined) {
      yield* trackWorktree(threadId, written[0].execution_target as ExecutionTarget, null, null);
    }
  });

  const markWorktreeRemoved = Effect.fn("ContainerStore.markWorktreeRemoved")(function* (
    threadId: ThreadId,
    removedAt: string,
  ) {
    const written = yield* sql<{
      readonly execution_target: string;
      readonly worktree_path: string | null;
    }>`
      UPDATE thread_containers
      SET worktree_removed_at = ${removedAt},
          container_id = NULL,
          revision = revision + 1,
          updated_at = ${removedAt}
      WHERE thread_id = ${threadId}
      RETURNING execution_target, worktree_path
    `.pipe(Effect.orDie);
    const row = written[0];
    if (row !== undefined) {
      yield* trackWorktree(
        threadId,
        row.execution_target as ExecutionTarget,
        row.worktree_path,
        removedAt,
      );
    }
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
          const worktreePath =
            patch.worktreePath !== undefined ? patch.worktreePath : row.worktree_path;
          const projectRootPath =
            patch.projectRootPath !== undefined ? patch.projectRootPath : row.project_root_path;
          const image = patch.image !== undefined ? patch.image : row.image;
          const containerId =
            patch.containerId !== undefined ? patch.containerId : row.container_id;
          const engineId = patch.engineId !== undefined ? patch.engineId : row.engine_id;
          const toolsVolume =
            patch.toolsVolume !== undefined ? patch.toolsVolume : row.tools_volume;
          const gitdirVolume =
            patch.gitdirVolume !== undefined ? patch.gitdirVolume : row.gitdir_volume;
          const homeVolume = patch.homeVolume !== undefined ? patch.homeVolume : row.home_volume;
          const baseRef = patch.baseRef !== undefined ? patch.baseRef : row.base_ref;
          // Server v2 §6.5: base_commit is written once and never overwritten once set.
          const baseCommit =
            row.base_commit !== null
              ? row.base_commit
              : patch.baseCommit !== undefined
                ? patch.baseCommit
                : null;
          const generation = patch.generation !== undefined ? patch.generation : row.generation;
          const configDigest =
            patch.configDigest !== undefined ? patch.configDigest : (row.config_digest ?? null);
          const currentSqlActual = row.actual_state as Exclude<
            ContainerActualState,
            "delete_pending_import"
          >;
          const actualState =
            patch.actualState !== undefined
              ? toSqlActualState(patch.actualState, currentSqlActual)
              : currentSqlActual;
          const forceDeleteInt =
            patch.forceDelete === true || (row.force_delete ?? 0) === 1 ? 1 : 0;
          const deleteBlockedReason =
            patch.deleteBlockedReason !== undefined
              ? patch.deleteBlockedReason
              : (row.delete_blocked_reason ?? null);
          const worktreeRemovedAt =
            patch.worktreeRemovedAt !== undefined
              ? patch.worktreeRemovedAt
              : (row.worktree_removed_at ?? null);
          const waitReason =
            patch.waitReason !== undefined ? patch.waitReason : (row.wait_reason ?? null);
          const waitStage =
            patch.waitStage !== undefined ? patch.waitStage : (row.wait_stage ?? null);
          const waitRunId =
            patch.waitRunId !== undefined ? patch.waitRunId : (row.wait_run_id ?? null);
          const waitGeneration =
            patch.waitGeneration !== undefined
              ? patch.waitGeneration
              : (row.wait_generation ?? null);
          const taintReason =
            patch.taintReason !== undefined ? patch.taintReason : row.taint_reason;
          const lastError = patch.lastError !== undefined ? patch.lastError : row.last_error;

          yield* sql`
            UPDATE thread_containers
            SET worktree_path = ${worktreePath},
                project_root_path = ${projectRootPath},
                image = ${image},
                container_id = ${containerId},
                engine_id = ${engineId},
                tools_volume = ${toolsVolume},
                gitdir_volume = ${gitdirVolume},
                home_volume = ${homeVolume},
                base_ref = ${baseRef},
                base_commit = ${baseCommit},
                generation = ${generation},
                config_digest = ${configDigest},
                revision = revision + 1,
                force_delete = ${forceDeleteInt},
                delete_blocked_reason = ${deleteBlockedReason},
                worktree_removed_at = ${worktreeRemovedAt},
                wait_reason = ${waitReason},
                wait_stage = ${waitStage},
                wait_run_id = ${waitRunId},
                wait_generation = ${waitGeneration},
                actual_state = ${actualState},
                taint_reason = ${taintReason},
                last_error = ${lastError},
                updated_at = ${patch.updatedAt}
            WHERE thread_id = ${threadId}
          `;
          return {
            executionTarget: row.execution_target as ExecutionTarget,
            worktreePath,
            worktreeRemovedAt,
          };
        }),
      )
      .pipe(Effect.orDie);
    if (updated !== null) {
      yield* trackWorktree(
        threadId,
        updated.executionTarget,
        updated.worktreePath,
        updated.worktreeRemovedAt,
      );
    }
  });

  const getGrant = Effect.fn("ContainerStore.getGrant")(function* (grantId: string) {
    const rows = yield* sql<ContainerGrantRow>`
      SELECT * FROM container_grants WHERE id = ${grantId} LIMIT 1
    `.pipe(Effect.orDie);
    const row = rows[0];
    return row === undefined ? null : decodeGrant(row);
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

  const listActiveThreadGrants = Effect.fn("ContainerStore.listActiveThreadGrants")(function* (
    threadId: ThreadId,
    kind?: ContainerGrantKind,
  ) {
    const rows =
      kind === undefined
        ? yield* sql<ContainerGrantRow>`
            SELECT * FROM container_grants
            WHERE revoked_at IS NULL
              AND scope = 'thread'
              AND thread_id = ${threadId}
            ORDER BY created_at ASC
          `
        : yield* sql<ContainerGrantRow>`
            SELECT * FROM container_grants
            WHERE revoked_at IS NULL
              AND scope = 'thread'
              AND thread_id = ${threadId}
              AND kind = ${kind}
            ORDER BY created_at ASC
          `;
    return rows.map(decodeGrant);
  }, Effect.orDie);

  const listActiveLegacyProjectGrants = Effect.fn("ContainerStore.listActiveLegacyProjectGrants")(
    function* () {
      const rows = yield* sql<ContainerGrantRow>`
        SELECT * FROM container_grants
        WHERE scope = 'project' AND revoked_at IS NULL
        ORDER BY created_at ASC
      `.pipe(Effect.orDie);
      return rows.map(decodeGrant);
    },
  );

  // F14: non-replacing upsert preserves existing active grant rows instead of DELETE+INSERT.
  const insertGrant = Effect.fn("ContainerStore.insertGrant")(function* (grant: ContainerGrant) {
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          if (grant.scope === "thread" && grant.revokedAt === null && grant.threadId !== null) {
            const existing = yield* sql<{ readonly id: string; readonly mode: string | null }>`
              SELECT id, mode FROM container_grants
              WHERE scope = 'thread'
                AND thread_id = ${grant.threadId}
                AND kind = ${grant.kind}
                AND target = ${grant.target}
                AND revoked_at IS NULL
              LIMIT 1
            `;
            if (existing[0] !== undefined) {
              const nextMode = grant.mode ?? existing[0].mode;
              yield* sql`
                UPDATE container_grants
                SET mode = ${nextMode}
                WHERE id = ${existing[0].id}
              `;
              return existing[0].id;
            }
          }
          yield* sql`
            INSERT INTO container_grants (
              id, scope, thread_id, project_id, kind, target, mode, created_at, revoked_at
            ) VALUES (
              ${grant.id}, ${grant.scope}, ${grant.threadId}, ${grant.projectId},
              ${grant.kind}, ${grant.target}, ${grant.mode}, ${grant.createdAt}, ${grant.revokedAt}
            )
            ON CONFLICT(id) DO UPDATE SET
              mode = excluded.mode,
              revoked_at = excluded.revoked_at
          `;
          return grant.id;
        }),
      )
      .pipe(Effect.orDie);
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

  // F5: never prune rows whose worktree has not yet been confirmed removed.
  const pruneOldDeleted = Effect.fn("ContainerStore.pruneOldDeleted")(function* (
    cutoffIso: string,
  ) {
    yield* sql`
      DELETE FROM thread_containers
      WHERE actual_state = 'deleted'
        AND desired_state = 'deleted'
        AND worktree_removed_at IS NOT NULL
        AND updated_at < ${cutoffIso}
    `;
    yield* sql`
      DELETE FROM container_grants
      WHERE revoked_at IS NOT NULL AND revoked_at < ${cutoffIso}
    `;
  }, Effect.orDie);

  const registerRuntimeResource = Effect.fn("ContainerStore.registerRuntimeResource")(function* (
    row: ContainerRuntimeResourceRow,
  ) {
    yield* sql`
      INSERT INTO container_runtime_resources (
        engine_id, kind, name, role, thread_id, docker_id, created_at
      ) VALUES (
        ${row.engineId}, ${row.kind}, ${row.name}, ${row.role},
        ${row.threadId}, ${row.dockerId}, ${row.createdAt}
      )
      ON CONFLICT(engine_id, kind, name) DO UPDATE SET
        role = excluded.role,
        thread_id = excluded.thread_id,
        docker_id = COALESCE(excluded.docker_id, container_runtime_resources.docker_id)
    `.pipe(Effect.orDie);
    const mirror = mirrorForEngine(row.engineId);
    const key = resourceKey(row.kind, row.name);
    const prev = mirror.byKey.get(key);
    const merged: ContainerRuntimeResourceRow = {
      ...row,
      dockerId: row.dockerId ?? prev?.dockerId ?? null,
    };
    mirror.byKey.set(key, merged);
    mirror.namesByKind[row.kind].add(row.name);
    if (merged.dockerId !== null) mirror.idsByKind[row.kind].add(merged.dockerId);
  });

  const setRuntimeResourceDockerId = Effect.fn("ContainerStore.setRuntimeResourceDockerId")(
    function* (input: {
      readonly engineId: string;
      readonly kind: ContainerRuntimeResourceKind;
      readonly name: string;
      readonly dockerId: string;
    }) {
      yield* sql`
        UPDATE container_runtime_resources
        SET docker_id = ${input.dockerId}
        WHERE engine_id = ${input.engineId}
          AND kind = ${input.kind}
          AND name = ${input.name}
      `.pipe(Effect.orDie);
      const mirror = mirrorForEngine(input.engineId);
      const key = resourceKey(input.kind, input.name);
      const existing = mirror.byKey.get(key);
      if (existing !== undefined) {
        mirror.byKey.set(key, { ...existing, dockerId: input.dockerId });
      }
      mirror.idsByKind[input.kind].add(input.dockerId);
      mirror.namesByKind[input.kind].add(input.name);
    },
  );

  const removeRuntimeResource = Effect.fn("ContainerStore.removeRuntimeResource")(
    function* (input: {
      readonly engineId: string;
      readonly kind: ContainerRuntimeResourceKind;
      readonly name: string;
    }) {
      yield* sql`
      DELETE FROM container_runtime_resources
      WHERE engine_id = ${input.engineId}
        AND kind = ${input.kind}
        AND name = ${input.name}
    `.pipe(Effect.orDie);
      const mirror = runtimeResourcesByEngine.get(input.engineId);
      if (mirror !== undefined && mirror.byKey.delete(resourceKey(input.kind, input.name))) {
        rebuildMirrorSets(mirror);
      }
    },
  );

  const removeRuntimeResourceByDockerId = Effect.fn(
    "ContainerStore.removeRuntimeResourceByDockerId",
  )(function* (input: {
    readonly engineId: string;
    readonly kind: ContainerRuntimeResourceKind;
    readonly dockerIdOrName: string;
  }) {
    const trimmed = input.dockerIdOrName.replace(/^\//, "");
    const deleted = yield* sql<{ readonly name: string }>`
      DELETE FROM container_runtime_resources
      WHERE engine_id = ${input.engineId}
        AND kind = ${input.kind}
        AND (name = ${trimmed} OR docker_id = ${trimmed})
      RETURNING name
    `.pipe(Effect.orDie);
    const mirror = runtimeResourcesByEngine.get(input.engineId);
    if (mirror !== undefined && deleted.length > 0) {
      let changed = false;
      for (const row of deleted) {
        if (mirror.byKey.delete(resourceKey(input.kind, row.name))) changed = true;
      }
      if (changed) rebuildMirrorSets(mirror);
    }
  });

  const listRuntimeResources = Effect.fn("ContainerStore.listRuntimeResources")(function* (
    engineId: string,
  ) {
    const rows = yield* sql<RuntimeResourceSqlRow>`
      SELECT engine_id, kind, name, role, thread_id, docker_id, created_at
      FROM container_runtime_resources
      WHERE engine_id = ${engineId}
    `.pipe(Effect.orDie);
    return rows.map(decodeRuntimeResource);
  });

  const isRuntimeResource = (
    engineId: string,
    kind: ContainerRuntimeResourceKind,
    idOrName: string,
  ): boolean => {
    const mirror = runtimeResourcesByEngine.get(engineId);
    if (mirror === undefined || idOrName.length === 0) return false;
    const trimmed = idOrName.replace(/^\//, "");
    return mirror.idsByKind[kind].has(trimmed) || mirror.namesByKind[kind].has(trimmed);
  };

  const recordOperationIfAbsent = Effect.fn("ContainerStore.recordOperationIfAbsent")(
    function* (input: {
      readonly commandId: CommandId;
      readonly threadId: ThreadId;
      readonly kind: ContainerOperationKind;
      readonly updatedAt: string;
      readonly grantId?: string | undefined;
    }) {
      return yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const inserted = yield* sql<ContainerOperationSqlRow>`
            INSERT OR IGNORE INTO container_operations (
              command_id, thread_id, kind, status, grant_id, error, updated_at
            ) VALUES (
              ${input.commandId},
              ${input.threadId},
              ${input.kind},
              'pending',
              ${input.grantId ?? null},
              NULL,
              ${input.updatedAt}
            )
            RETURNING command_id, thread_id, kind, status, grant_id, error, updated_at
          `;
            if (inserted[0] !== undefined) {
              return { inserted: true, record: decodeOperation(inserted[0]) };
            }
            const existing = yield* sql<ContainerOperationSqlRow>`
            SELECT command_id, thread_id, kind, status, grant_id, error, updated_at
            FROM container_operations
            WHERE command_id = ${input.commandId}
            LIMIT 1
          `;
            const row = existing[0];
            return {
              inserted: false,
              record:
                row !== undefined
                  ? decodeOperation(row)
                  : {
                      commandId: input.commandId,
                      kind: input.kind,
                      status: "pending" as const,
                      updatedAt: input.updatedAt,
                      ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
                    },
            };
          }),
        )
        .pipe(Effect.orDie);
    },
  );

  const settleOperation = Effect.fn("ContainerStore.settleOperation")(function* (input: {
    readonly commandId: CommandId;
    readonly threadId: ThreadId;
    readonly status: "succeeded" | "failed";
    readonly updatedAt: string;
    readonly error?: string | undefined;
    readonly grantId?: string | undefined;
    readonly retentionCutoffIso: string;
    readonly maxSettledPerThread: number;
  }) {
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          yield* sql`
            UPDATE container_operations
            SET status = ${input.status},
                error = ${input.error ?? null},
                grant_id = COALESCE(${input.grantId ?? null}, grant_id),
                updated_at = ${input.updatedAt}
            WHERE command_id = ${input.commandId}
          `;
          // Retention: prune ONLY settled rows past TTL or exceeding per-thread cap; never evict pending.
          yield* sql`
            DELETE FROM container_operations
            WHERE thread_id = ${input.threadId}
              AND status != 'pending'
              AND (
                updated_at < ${input.retentionCutoffIso}
                OR command_id NOT IN (
                  SELECT command_id
                  FROM container_operations
                  WHERE thread_id = ${input.threadId} AND status != 'pending'
                  ORDER BY updated_at DESC
                  LIMIT ${input.maxSettledPerThread}
                )
              )
          `;
        }),
      )
      .pipe(Effect.orDie);
  });

  const getOperation = Effect.fn("ContainerStore.getOperation")(function* (commandId: CommandId) {
    const rows = yield* sql<ContainerOperationSqlRow>`
      SELECT command_id, thread_id, kind, status, grant_id, error, updated_at
      FROM container_operations
      WHERE command_id = ${commandId}
      LIMIT 1
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : decodeOperation(rows[0]);
  });

  const listRecentOperations = Effect.fn("ContainerStore.listRecentOperations")(function* (
    threadId: ThreadId,
    cutoffIso: string,
    maxSettled: number,
  ) {
    const rows = yield* sql<ContainerOperationSqlRow>`
      SELECT command_id, thread_id, kind, status, grant_id, error, updated_at
      FROM container_operations
      WHERE thread_id = ${threadId} AND status = 'pending'
      UNION ALL
      SELECT command_id, thread_id, kind, status, grant_id, error, updated_at
      FROM (
        SELECT command_id, thread_id, kind, status, grant_id, error, updated_at
        FROM container_operations
        WHERE thread_id = ${threadId}
          AND status != 'pending'
          AND updated_at >= ${cutoffIso}
        ORDER BY updated_at DESC
        LIMIT ${maxSettled}
      )
      ORDER BY updated_at ASC
    `.pipe(Effect.orDie);
    return rows.map(decodeOperation);
  });

  return ContainerStore.of({
    get,
    isConfinedThread,
    listPendingReconcile,
    listByProject,
    listRunning,
    listAllActiveContainers,
    listPendingCleanups,
    listDeletedAwaitingWorktreeRemoval,
    countRetainedDeletes,
    upsert,
    setDesiredState,
    markForceDelete,
    markWorktreeRemoved,
    resetWorktreeBinding,
    updateState,
    getGrant,
    listActiveGrants,
    listActiveThreadGrants,
    listActiveLegacyProjectGrants,
    insertGrant,
    revokeGrant,
    pruneOldDeleted,
    confinedWorktreeRoots: () => allRoots,
    registerRuntimeResource,
    setRuntimeResourceDockerId,
    removeRuntimeResource,
    removeRuntimeResourceByDockerId,
    listRuntimeResources,
    isRuntimeResource,
    recordOperationIfAbsent,
    settleOperation,
    getOperation,
    listRecentOperations,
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
    listByProject: Effect.fn("ContainerStore.listByProject")(() => Effect.succeed([])),
    listRunning: Effect.fn("ContainerStore.listRunning")(() => Effect.succeed([])),
    listAllActiveContainers: Effect.fn("ContainerStore.listAllActiveContainers")(() =>
      Effect.succeed([]),
    ),
    listPendingCleanups: Effect.fn("ContainerStore.listPendingCleanups")(() => Effect.succeed([])),
    listDeletedAwaitingWorktreeRemoval: Effect.fn(
      "ContainerStore.listDeletedAwaitingWorktreeRemoval",
    )(() => Effect.succeed([])),
    countRetainedDeletes: Effect.fn("ContainerStore.countRetainedDeletes")(() => Effect.succeed(0)),
    upsert: Effect.fn("ContainerStore.upsert")(() => Effect.succeed(true)),
    setDesiredState: Effect.fn("ContainerStore.setDesiredState")(() => Effect.succeed(false)),
    markForceDelete: Effect.fn("ContainerStore.markForceDelete")(() => Effect.succeed(false)),
    markWorktreeRemoved: Effect.fn("ContainerStore.markWorktreeRemoved")(() => Effect.void),
    resetWorktreeBinding: Effect.fn("ContainerStore.resetWorktreeBinding")(() => Effect.void),
    updateState: Effect.fn("ContainerStore.updateState")(() => Effect.void),
    getGrant: Effect.fn("ContainerStore.getGrant")(() => Effect.succeed(null)),
    listActiveGrants: Effect.fn("ContainerStore.listActiveGrants")(() => Effect.succeed([])),
    listActiveThreadGrants: Effect.fn("ContainerStore.listActiveThreadGrants")(() =>
      Effect.succeed([]),
    ),
    listActiveLegacyProjectGrants: Effect.fn("ContainerStore.listActiveLegacyProjectGrants")(() =>
      Effect.succeed([]),
    ),
    insertGrant: Effect.fn("ContainerStore.insertGrant")((grant) => Effect.succeed(grant.id)),
    revokeGrant: Effect.fn("ContainerStore.revokeGrant")(() => Effect.void),
    pruneOldDeleted: Effect.fn("ContainerStore.pruneOldDeleted")(() => Effect.void),
    confinedWorktreeRoots: () => new Set(),
    registerRuntimeResource: Effect.fn("ContainerStore.registerRuntimeResource")(() => Effect.void),
    setRuntimeResourceDockerId: Effect.fn("ContainerStore.setRuntimeResourceDockerId")(
      () => Effect.void,
    ),
    removeRuntimeResource: Effect.fn("ContainerStore.removeRuntimeResource")(() => Effect.void),
    removeRuntimeResourceByDockerId: Effect.fn("ContainerStore.removeRuntimeResourceByDockerId")(
      () => Effect.void,
    ),
    listRuntimeResources: Effect.fn("ContainerStore.listRuntimeResources")(() =>
      Effect.succeed([]),
    ),
    isRuntimeResource: () => false,
    recordOperationIfAbsent: Effect.fn("ContainerStore.recordOperationIfAbsent")((input) =>
      Effect.succeed({
        inserted: true,
        record: {
          commandId: input.commandId,
          kind: input.kind,
          status: "pending" as const,
          updatedAt: input.updatedAt,
          ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
        },
      }),
    ),
    settleOperation: Effect.fn("ContainerStore.settleOperation")(() => Effect.void),
    getOperation: Effect.fn("ContainerStore.getOperation")(() => Effect.succeed(null)),
    listRecentOperations: Effect.fn("ContainerStore.listRecentOperations")(() =>
      Effect.succeed([]),
    ),
  }),
);

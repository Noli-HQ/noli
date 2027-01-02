// oxlint-disable effecttsgo/node-builtin-import -- canonicalizing worktree roots for the O(1) spawn guard uses realpath.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { CommandId, EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerC2CDesiredState,
  ContainerC2CDirection,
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
import { containerThreadSlug } from "./ContainerPaths.ts";

export type ContainerRuntimeResourceKind = "container" | "volume" | "image";

export const CONTAINER_BLOCKED_HITS_CAP = 200;

export interface ContainerRuntimeMeta {
  readonly threadId: ThreadId;
  readonly claudeVolume: string | null;
  readonly codexVolume: string | null;
  readonly opencodeVolume: string | null;
  readonly antigravityVolume: string | null;
  readonly workspaceVolume: string | null;
  readonly workspaceSeededAt: string | null;
  readonly uncommittedFiles: number | null;
  readonly purgeAfter: string | null;
  readonly retentionBlockedReason: string | null;
  readonly workContainerAdmitted?: boolean | undefined;
  readonly volumeLayout: number;
  readonly gitdirSeededAt: string | null;
  readonly threadBranch: string | null;
  readonly overlayDesired: string | null;
  readonly overlayMounted: string | null;
  readonly clearHomePending: boolean;
  readonly blockedOverflow: number;
  readonly waitReason?: ContainerEngineIssueKind | null | undefined;
}

export type InsertContainerGrantResult =
  | { readonly status: "inserted"; readonly id: string }
  | { readonly status: "duplicate"; readonly id: string }
  | { readonly status: "conflict"; readonly id: string }
  | { readonly status: "revoked"; readonly id: string };

/** True when a container row is only the undecided `thread.created` placeholder before launch binds a workspace mode. */
export function isUnboundContainerPlaceholder(
  record: ContainerRecord,
  meta: ContainerRuntimeMeta | null,
): boolean {
  return (
    record.worktreePath === null &&
    record.projectRootPath === null &&
    record.baseCommit === null &&
    record.containerId === null &&
    record.engineId === null &&
    (meta?.workspaceVolume ?? null) === null &&
    (meta?.workspaceSeededAt ?? null) === null &&
    meta?.workContainerAdmitted !== true
  );
}

export interface ContainerBlockedHitRow {
  readonly threadId: ThreadId;
  readonly host: string;
  readonly port: number;
  readonly reason: string;
  readonly count: number;
  readonly lastSeenAt: string;
}

export interface ContainerBlockedHitInput {
  readonly host: string;
  readonly port: number;
  readonly reason: string;
  readonly countDelta: number;
  readonly lastSeenAt: string;
}

export interface ContainerBlockedHitsPage {
  readonly rows: ReadonlyArray<ContainerBlockedHitRow>;
  readonly total: number;
  readonly overflow: number;
  readonly nextCursor: string | null;
}

export type ContainerApprovalStatus = "pending" | "approved" | "declined" | "cancelled" | "expired";
export type ContainerApprovalKind = "site" | "folder" | "connection";

export interface ContainerApprovalRow {
  readonly requestId: string;
  readonly threadId: ThreadId;
  readonly kind: ContainerApprovalKind;
  readonly target: string;
  readonly requestedMode: ContainerGrantMode | null;
  readonly detailJson: string;
  readonly status: ContainerApprovalStatus;
  readonly answer: string | null;
  readonly createdAt: string;
  readonly expiresAt: string;
  readonly settledAt: string | null;
}

export const CONTAINER_C2C_TERMINAL_RETENTION_MAX = 2048;

export interface ContainerC2CGrantRow {
  readonly id: string;
  readonly direction: ContainerC2CDirection;
  readonly sourceEnvironmentId: EnvironmentId;
  readonly sourceInstanceId: string;
  readonly sourceThreadId: ThreadId;
  readonly sourceGeneration: number;
  readonly targetEnvironmentId: EnvironmentId;
  readonly targetInstanceId: string;
  readonly targetThreadId: ThreadId;
  readonly targetGeneration: number;
  readonly targetPort: number;
  readonly localPort: number | null;
  readonly pairingIdentity: string | null;
  readonly desiredState: ContainerC2CDesiredState;
  readonly revision: number;
  readonly approvedAt: string;
  readonly expiresAt: string;
  readonly approvedTtlMs: number;
  readonly peerAckRevision: number | null;
  readonly peerNotificationPending: boolean;
  readonly revokedAt: string | null;
  readonly revocationReason: string | null;
  readonly updatedAt: string;
}

export type InsertC2CGrantResult =
  | { readonly status: "inserted"; readonly row: ContainerC2CGrantRow }
  | { readonly status: "duplicate"; readonly existing: ContainerC2CGrantRow }
  | { readonly status: "conflict"; readonly existing: ContainerC2CGrantRow }
  | { readonly status: "terminal"; readonly existing: ContainerC2CGrantRow }
  | { readonly status: "capacity_exceeded" };

export type RenewC2CGrantResult =
  | { readonly status: "renewed"; readonly row: ContainerC2CGrantRow }
  | { readonly status: "not_found" }
  | { readonly status: "terminal"; readonly row: ContainerC2CGrantRow }
  | { readonly status: "stale"; readonly row: ContainerC2CGrantRow };

export type RevokeC2CGrantResult =
  | { readonly status: "revoked"; readonly row: ContainerC2CGrantRow }
  | { readonly status: "already_terminal"; readonly row: ContainerC2CGrantRow }
  | { readonly status: "not_found" };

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
  readonly claude_volume?: string | null;
  readonly codex_volume?: string | null;
  readonly opencode_volume?: string | null;
  readonly antigravity_volume?: string | null;
  readonly workspace_volume?: string | null;
  readonly workspace_seeded_at?: string | null;
  readonly uncommitted_files?: number | null;
  readonly purge_after?: string | null;
  readonly retention_blocked_reason?: string | null;
  readonly work_container_admitted?: number | null;
  readonly volume_layout?: number | null;
  readonly gitdir_seeded_at?: string | null;
  readonly thread_branch?: string | null;
  readonly overlay_desired?: string | null;
  readonly overlay_mounted?: string | null;
  readonly clear_home_pending?: number | null;
  readonly blocked_overflow?: number | null;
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

interface ContainerBlockedHitSqlRow {
  readonly thread_id: string;
  readonly host: string;
  readonly port: number;
  readonly reason: string;
  readonly hit_count: number;
  readonly last_seen_at: string;
}

interface ContainerApprovalSqlRow {
  readonly request_id: string;
  readonly thread_id: string;
  readonly kind: string;
  readonly target: string;
  readonly requested_mode: string | null;
  readonly detail_json: string;
  readonly status: string;
  readonly answer: string | null;
  readonly created_at: string;
  readonly expires_at: string;
  readonly settled_at: string | null;
}

interface ContainerC2CGrantSqlRow {
  readonly id: string;
  readonly direction: string;
  readonly source_environment_id: string;
  readonly source_instance_id: string;
  readonly source_thread_id: string;
  readonly source_generation: number;
  readonly target_environment_id: string;
  readonly target_instance_id: string;
  readonly target_thread_id: string;
  readonly target_generation: number;
  readonly target_port: number;
  readonly local_port: number | null;
  readonly pairing_identity: string | null;
  readonly desired_state: string;
  readonly revision: number;
  readonly approved_at: string;
  readonly expires_at: string;
  readonly approved_ttl_ms: number;
  readonly peer_ack_revision: number | null;
  readonly peer_notification_pending: number;
  readonly revoked_at: string | null;
  readonly revocation_reason: string | null;
  readonly updated_at: string;
}

const decodeRuntimeMeta = (row: ThreadContainerRow): ContainerRuntimeMeta => ({
  threadId: row.thread_id as ThreadId,
  claudeVolume: row.claude_volume ?? null,
  codexVolume: row.codex_volume ?? null,
  opencodeVolume: row.opencode_volume ?? null,
  antigravityVolume: row.antigravity_volume ?? null,
  workspaceVolume: row.workspace_volume ?? null,
  workspaceSeededAt: row.workspace_seeded_at ?? null,
  uncommittedFiles: row.uncommitted_files ?? null,
  purgeAfter: row.purge_after ?? null,
  retentionBlockedReason: row.retention_blocked_reason ?? null,
  workContainerAdmitted: (row.work_container_admitted ?? 0) === 1,
  volumeLayout: row.volume_layout ?? 0,
  gitdirSeededAt: row.gitdir_seeded_at ?? null,
  threadBranch: row.thread_branch ?? null,
  overlayDesired: row.overlay_desired ?? null,
  overlayMounted: row.overlay_mounted ?? null,
  clearHomePending: (row.clear_home_pending ?? 0) === 1,
  blockedOverflow: row.blocked_overflow ?? 0,
  waitReason: (row.wait_reason ?? null) as ContainerEngineIssueKind | null,
});

const decodeBlockedHit = (row: ContainerBlockedHitSqlRow): ContainerBlockedHitRow => ({
  threadId: row.thread_id as ThreadId,
  host: row.host,
  port: row.port,
  reason: row.reason,
  count: row.hit_count,
  lastSeenAt: row.last_seen_at,
});

const decodeApproval = (row: ContainerApprovalSqlRow): ContainerApprovalRow => ({
  requestId: row.request_id,
  threadId: row.thread_id as ThreadId,
  kind: row.kind as ContainerApprovalKind,
  target: row.target,
  requestedMode: row.requested_mode as ContainerGrantMode | null,
  detailJson: row.detail_json,
  status: row.status as ContainerApprovalStatus,
  answer: row.answer,
  createdAt: row.created_at,
  expiresAt: row.expires_at,
  settledAt: row.settled_at,
});

const decodeC2CGrant = (row: ContainerC2CGrantSqlRow): ContainerC2CGrantRow => ({
  id: row.id,
  direction: row.direction as ContainerC2CDirection,
  sourceEnvironmentId: row.source_environment_id as EnvironmentId,
  sourceInstanceId: row.source_instance_id,
  sourceThreadId: row.source_thread_id as ThreadId,
  sourceGeneration: row.source_generation,
  targetEnvironmentId: row.target_environment_id as EnvironmentId,
  targetInstanceId: row.target_instance_id,
  targetThreadId: row.target_thread_id as ThreadId,
  targetGeneration: row.target_generation,
  targetPort: row.target_port,
  localPort: row.local_port,
  pairingIdentity: row.pairing_identity,
  desiredState: row.desired_state as ContainerC2CDesiredState,
  revision: row.revision,
  approvedAt: row.approved_at,
  expiresAt: row.expires_at,
  approvedTtlMs: row.approved_ttl_ms,
  peerAckRevision: row.peer_ack_revision,
  peerNotificationPending: row.peer_notification_pending === 1,
  revokedAt: row.revoked_at,
  revocationReason: row.revocation_reason,
  updatedAt: row.updated_at,
});

const sameC2CGrantIdentity = (a: ContainerC2CGrantRow, b: ContainerC2CGrantRow): boolean =>
  a.direction === b.direction &&
  a.sourceEnvironmentId === b.sourceEnvironmentId &&
  a.sourceInstanceId === b.sourceInstanceId &&
  a.sourceThreadId === b.sourceThreadId &&
  a.sourceGeneration === b.sourceGeneration &&
  a.targetEnvironmentId === b.targetEnvironmentId &&
  a.targetInstanceId === b.targetInstanceId &&
  a.targetThreadId === b.targetThreadId &&
  a.targetGeneration === b.targetGeneration &&
  a.targetPort === b.targetPort &&
  a.pairingIdentity === b.pairingIdentity;

const encodeBlockedCursor = (row: ContainerBlockedHitRow): string =>
  Buffer.from(JSON.stringify({ t: row.lastSeenAt, h: row.host, p: row.port }), "utf8").toString(
    "base64url",
  );

const decodeBlockedCursor = (
  raw: string,
): { readonly t: string; readonly h: string; readonly p: number } | null => {
  try {
    const parsed = JSON.parse(Buffer.from(raw, "base64url").toString("utf8")) as Record<
      string,
      unknown
    >;
    if (
      typeof parsed.t === "string" &&
      typeof parsed.h === "string" &&
      typeof parsed.p === "number" &&
      Number.isInteger(parsed.p)
    ) {
      return { t: parsed.t, h: parsed.h, p: parsed.p };
    }
    return null;
  } catch {
    return null;
  }
};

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
  readonly claudeVolume?: string | null | undefined;
  readonly codexVolume?: string | null | undefined;
  readonly opencodeVolume?: string | null | undefined;
  readonly antigravityVolume?: string | null | undefined;
  readonly workspaceVolume?: string | null | undefined;
  readonly workspaceSeededAt?: string | null | undefined;
  readonly uncommittedFiles?: number | null | undefined;
  readonly purgeAfter?: string | null | undefined;
  readonly retentionBlockedReason?: string | null | undefined;
  readonly workContainerAdmitted?: boolean | undefined;
  readonly volumeLayout?: number | undefined;
  readonly gitdirSeededAt?: string | null | undefined;
  readonly threadBranch?: string | null | undefined;
  readonly overlayDesired?: string | null | undefined;
  readonly overlayMounted?: string | null | undefined;
  readonly clearHomePending?: boolean | undefined;
  readonly blockedOverflow?: number | undefined;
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
    /** Clears `force_delete` and records `delete_blocked_reason` when post-stop volume drift occurs. */
    readonly blockDeleteOnDrift: (
      threadId: ThreadId,
      reason: string,
      updatedAt: string,
    ) => Effect.Effect<void>;
    /** O(1) indexed query returning only the single next due retention deadline (`thread_containers_purge_due`). */
    readonly nextDueRetention: () => Effect.Effect<{
      readonly threadId: ThreadId;
      readonly purgeAfter: string;
    } | null>;
    /** Lists archived container rows parked with `retention_blocked_reason IS NOT NULL`. */
    readonly listRetentionBlocked: () => Effect.Effect<
      ReadonlyArray<{
        readonly record: ContainerRecord;
        readonly retentionBlockedReason: string;
      }>
    >;
    /** Lists non-deleted archived container rows (`desired_state = 'absent'`, `actual_state = 'absent'`, with owned volumes) for retention policy updates. */
    readonly listArchivedForRetention: () => Effect.Effect<
      ReadonlyArray<{
        readonly record: ContainerRecord;
        readonly purgeAfter: string | null;
        readonly retentionBlockedReason: string | null;
      }>
    >;
    /** Atomically claims retention purge only while `desired_state = 'absent'`, `actual_state = 'absent'`, and `desired_revision` matches. */
    readonly claimRetentionPurge: (
      threadId: ThreadId,
      expectedDesiredRevision: number,
      updatedAt: string,
    ) => Effect.Effect<boolean>;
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
    readonly insertGrant: (grant: ContainerGrant) => Effect.Effect<InsertContainerGrantResult>;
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
      expectedThreadId?: ThreadId,
    ) => boolean;
    /** Gate E1: idempotently backfills M1/legacy thread_containers resources into container_runtime_resources. */
    readonly backfillRuntimeResourcesFromThreads?: () => Effect.Effect<number>;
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
    /** Server-internal M2-A runtime metadata (per-harness volumes, overlay digests, git seeding). */
    readonly getRuntimeMeta: (threadId: ThreadId) => Effect.Effect<ContainerRuntimeMeta | null>;
    /** Persists blocked egress hit deltas capped at 200 rows per thread plus overflow counter. */
    readonly upsertBlockedHits: (input: {
      readonly threadId: ThreadId;
      readonly hits: ReadonlyArray<ContainerBlockedHitInput>;
      readonly extraOverflow?: number | undefined;
      readonly maxRows?: number | undefined;
    }) => Effect.Effect<{ readonly total: number; readonly overflow: number }>;
    readonly listBlockedHits: (input: {
      readonly threadId: ThreadId;
      readonly cursor: string | null;
      readonly limit: number;
    }) => Effect.Effect<ContainerBlockedHitsPage>;
    /** Confirmed upstream Git push ownership (Addendum #6 / A1). */
    readonly recordConfirmedPushRefs: (input: {
      readonly threadId: ThreadId;
      readonly repository: string;
      readonly refs: ReadonlyArray<{ readonly refName: string; readonly oid: string }>;
      readonly confirmedAt: string;
    }) => Effect.Effect<void>;
    readonly hasConfirmedPushRef: (input: {
      readonly threadId: ThreadId;
      readonly repository: string;
      readonly refName: string;
    }) => Effect.Effect<boolean>;
    readonly deletePushedRefsForThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Durable container site/folder approval store (Server v2 §11.2). */
    readonly insertApproval: (row: ContainerApprovalRow) => Effect.Effect<void>;
    readonly insertApprovalIfUnderCap: (input: {
      readonly row: ContainerApprovalRow;
      readonly maxPending: number;
    }) => Effect.Effect<
      | { readonly status: "inserted" }
      | { readonly status: "duplicate"; readonly existingRequestId: string }
      | { readonly status: "cap_reached" }
    >;
    readonly getApproval: (requestId: string) => Effect.Effect<ContainerApprovalRow | null>;
    readonly listPendingApprovals: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<ContainerApprovalRow>>;
    readonly findPendingApprovalByTarget: (
      threadId: ThreadId,
      kind: ContainerApprovalKind,
      target: string,
    ) => Effect.Effect<ContainerApprovalRow | null>;
    readonly findRecentDeclinedApproval: (
      threadId: ThreadId,
      kind: ContainerApprovalKind,
      target: string,
      sinceIso: string,
    ) => Effect.Effect<ContainerApprovalRow | null>;
    readonly settleApproval: (input: {
      readonly requestId: string;
      readonly status: Exclude<ContainerApprovalStatus, "pending">;
      readonly answer?: string | null | undefined;
      readonly settledAt: string;
    }) => Effect.Effect<boolean>;
    readonly cancelPendingApprovalsForThread: (
      threadId: ThreadId,
      cancelledAt: string,
    ) => Effect.Effect<ReadonlyArray<ContainerApprovalRow>>;
    readonly expirePendingApprovals: (
      nowIso: string,
    ) => Effect.Effect<ReadonlyArray<ContainerApprovalRow>>;
    /** Durable M4-A C2C grant persistence with conditional/CAS updates and bounded denial evidence. */
    readonly insertC2CGrant?: (input: {
      readonly row: ContainerC2CGrantRow;
      readonly denialWindowCutoffIso: string;
      readonly maxTerminalEvidence?: number | undefined;
    }) => Effect.Effect<InsertC2CGrantResult>;
    readonly getC2CGrant?: (grantId: string) => Effect.Effect<ContainerC2CGrantRow | null>;
    readonly findActiveC2CGrantByTuple?: (input: {
      readonly direction: ContainerC2CDirection;
      readonly sourceEnvironmentId: EnvironmentId;
      readonly sourceThreadId: ThreadId;
      readonly sourceGeneration: number;
      readonly targetEnvironmentId: EnvironmentId;
      readonly targetThreadId: ThreadId;
      readonly targetGeneration: number;
      readonly targetPort: number;
      readonly nowIso?: string | undefined;
    }) => Effect.Effect<ContainerC2CGrantRow | null>;
    readonly listC2CGrants?: (options?: {
      readonly threadId?: ThreadId | undefined;
      readonly includeTerminal?: boolean | undefined;
    }) => Effect.Effect<ReadonlyArray<ContainerC2CGrantRow>>;
    readonly listPendingReconcileC2CGrants?: () => Effect.Effect<
      ReadonlyArray<ContainerC2CGrantRow>
    >;
    readonly nextDueC2CExpiry?: () => Effect.Effect<{
      readonly id: string;
      readonly expiresAt: string;
    } | null>;
    readonly markC2CGrantActive?: (input: {
      readonly id: string;
      readonly expectedRevision: number;
      readonly peerAckRevision?: number | null | undefined;
      readonly localPort?: number | null | undefined;
      readonly targetGeneration?: number | undefined;
      readonly updatedAt: string;
    }) => Effect.Effect<ContainerC2CGrantRow | null>;
    readonly updateC2CGrantLocalPort?: (input: {
      readonly id: string;
      readonly expectedRevision: number;
      readonly localPort: number | null;
      readonly updatedAt: string;
    }) => Effect.Effect<boolean>;
    readonly renewC2CGrant?: (input: {
      readonly id: string;
      readonly expectedRevision?: number | undefined;
      readonly nextRevision?: number | undefined;
      readonly expiresAt: string;
      readonly approvedTtlMs: number;
      readonly peerAckRevision?: number | null | undefined;
      readonly updatedAt: string;
    }) => Effect.Effect<RenewC2CGrantResult>;
    readonly revokeC2CGrant?: (input: {
      readonly id: string;
      readonly reason: string;
      readonly revokedAt: string;
      readonly peerNotificationPending: boolean;
    }) => Effect.Effect<RevokeC2CGrantResult>;
    readonly expireDueC2CGrants?: (
      nowIso: string,
    ) => Effect.Effect<ReadonlyArray<ContainerC2CGrantRow>>;
    readonly revokeC2CGrantsForThread?: (input: {
      readonly threadId: ThreadId;
      readonly exceptGeneration?: number | undefined;
      readonly reason: string;
      readonly revokedAt: string;
    }) => Effect.Effect<ReadonlyArray<ContainerC2CGrantRow>>;
    readonly revokeC2CGrantsForPairing?: (input: {
      readonly pairingIdentity?: string | undefined;
      readonly peerInstanceId?: string | undefined;
      readonly reason: string;
      readonly revokedAt: string;
    }) => Effect.Effect<ReadonlyArray<ContainerC2CGrantRow>>;
    readonly markC2CPeerNotified?: (input: {
      readonly id: string;
      readonly peerAckRevision?: number | null | undefined;
      readonly updatedAt: string;
    }) => Effect.Effect<void>;
    readonly markC2CPeerNotificationPending?: (input: {
      readonly id: string;
      readonly updatedAt: string;
    }) => Effect.Effect<void>;
    readonly pruneTerminalC2CGrants?: (cutoffIso: string) => Effect.Effect<number>;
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

  // Gate E1: idempotent startup M1 resource backfill so legacy thread containers and volumes
  // created before migration 011 are immediately protected in ContainerRuntimeResources.
  const backfillRuntimeResourcesFromThreads = Effect.fn(
    "ContainerStore.backfillRuntimeResourcesFromThreads",
  )(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT *
      FROM thread_containers
      WHERE execution_target = 'container'
        AND actual_state != 'deleted'
    `.pipe(Effect.orDie);
    const missing: Array<ContainerRuntimeResourceRow> = [];
    const seenKeys = new Set<string>();
    const nowIso = DateTime.formatIso(yield* DateTime.now);
    let missingEngineIdCount = 0;
    const enqueue = (
      engineId: string,
      kind: ContainerRuntimeResourceKind,
      name: string | null | undefined,
      role: string,
      threadId: ThreadId | null,
      dockerId: string | null,
    ) => {
      if (name === undefined || name === null || name.length === 0) return;
      const dedupeKey = `${engineId}\u0000${kind}\u0000${name}`;
      if (seenKeys.has(dedupeKey)) return;
      const mirror = mirrorForEngine(engineId);
      const key = resourceKey(kind, name);
      const existing = mirror.byKey.get(key);
      if (existing !== undefined && (dockerId === null || existing.dockerId !== null)) return;
      seenKeys.add(dedupeKey);
      missing.push({
        engineId,
        kind,
        name,
        role,
        threadId,
        dockerId,
        createdAt: nowIso,
      });
    };

    for (const row of rows) {
      const engineId = row.engine_id;
      if (engineId === null || engineId.length === 0) {
        if (row.container_id !== null || row.home_volume !== null || row.gitdir_volume !== null) {
          missingEngineIdCount += 1;
        }
        continue;
      }
      const threadId = row.thread_id as ThreadId;
      if (row.container_id !== null) {
        const containerName = `noli-thread-${containerThreadSlug(threadId)}-g${row.generation}`;
        enqueue(
          engineId,
          "container",
          containerName,
          "thread-container",
          threadId,
          row.container_id,
        );
      }
      enqueue(engineId, "volume", row.home_volume, "thread-home-volume", threadId, row.home_volume);
      enqueue(
        engineId,
        "volume",
        row.gitdir_volume,
        "thread-gitdir-volume",
        threadId,
        row.gitdir_volume,
      );
      enqueue(
        engineId,
        "volume",
        row.claude_volume ?? null,
        "thread-claude-volume",
        threadId,
        row.claude_volume ?? null,
      );
      enqueue(
        engineId,
        "volume",
        row.codex_volume ?? null,
        "thread-codex-volume",
        threadId,
        row.codex_volume ?? null,
      );
      enqueue(
        engineId,
        "volume",
        row.opencode_volume ?? null,
        "thread-opencode-volume",
        threadId,
        row.opencode_volume ?? null,
      );
      enqueue(
        engineId,
        "volume",
        row.antigravity_volume ?? null,
        "thread-antigravity-volume",
        threadId,
        row.antigravity_volume ?? null,
      );
      enqueue(
        engineId,
        "volume",
        row.workspace_volume ?? null,
        "thread-workspace-volume",
        threadId,
        row.workspace_volume ?? null,
      );
      enqueue(engineId, "volume", row.tools_volume, "tools-volume", null, row.tools_volume);
    }

    if (missingEngineIdCount > 0) {
      yield* Effect.logWarning(
        "Skipped runtime-resource backfill for legacy container rows missing engine_id.",
        { count: missingEngineIdCount },
      );
    }
    if (missing.length === 0) return 0;
    const touchedEngines = new Set<string>();
    yield* sql
      .withTransaction(
        Effect.gen(function* () {
          for (const item of missing) {
            yield* sql`
              INSERT INTO container_runtime_resources (
                engine_id, kind, name, role, thread_id, docker_id, created_at
              ) VALUES (
                ${item.engineId}, ${item.kind}, ${item.name}, ${item.role},
                ${item.threadId}, ${item.dockerId}, ${item.createdAt}
              )
              ON CONFLICT(engine_id, kind, name) DO UPDATE SET
                docker_id = COALESCE(container_runtime_resources.docker_id, excluded.docker_id)
            `;
            const mirror = mirrorForEngine(item.engineId);
            const key = resourceKey(item.kind, item.name);
            const prev = mirror.byKey.get(key);
            mirror.byKey.set(key, {
              ...item,
              dockerId: prev?.dockerId ?? item.dockerId,
            });
            touchedEngines.add(item.engineId);
          }
        }),
      )
      .pipe(Effect.orDie);
    for (const engineId of touchedEngines) {
      const mirror = runtimeResourcesByEngine.get(engineId);
      if (mirror !== undefined) rebuildMirrorSets(mirror);
    }
    return missing.length;
  });

  yield* backfillRuntimeResourcesFromThreads();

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
        OR (clear_home_pending = 1 AND actual_state != 'deleted')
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

  const blockDeleteOnDrift = Effect.fn("ContainerStore.blockDeleteOnDrift")(function* (
    threadId: ThreadId,
    reason: string,
    updatedAt: string,
  ) {
    yield* sql`
      UPDATE thread_containers
      SET force_delete = 0,
          delete_blocked_reason = ${reason},
          last_error = ${reason},
          revision = revision + 1,
          updated_at = ${updatedAt}
      WHERE thread_id = ${threadId}
        AND desired_state = 'deleted'
        AND actual_state != 'deleted'
    `.pipe(Effect.orDie);
  });

  const nextDueRetention = Effect.fn("ContainerStore.nextDueRetention")(function* () {
    const rows = yield* sql<{
      readonly thread_id: string;
      readonly purge_after: string;
    }>`
      SELECT thread_id, purge_after
      FROM thread_containers
      WHERE purge_after IS NOT NULL
        AND retention_blocked_reason IS NULL
        AND actual_state != 'deleted'
      ORDER BY purge_after ASC, thread_id ASC
      LIMIT 1
    `.pipe(Effect.orDie);
    const row = rows[0];
    return row === undefined
      ? null
      : { threadId: row.thread_id as ThreadId, purgeAfter: row.purge_after };
  });

  const listRetentionBlocked = Effect.fn("ContainerStore.listRetentionBlocked")(function* () {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT *
      FROM thread_containers
      WHERE execution_target = 'container'
        AND retention_blocked_reason IS NOT NULL
        AND actual_state != 'deleted'
      ORDER BY updated_at DESC
    `.pipe(Effect.orDie);
    return rows.flatMap((row) =>
      row.retention_blocked_reason === null || row.retention_blocked_reason === undefined
        ? []
        : [{ record: decodeRecord(row), retentionBlockedReason: row.retention_blocked_reason }],
    );
  });

  const listArchivedForRetention = Effect.fn("ContainerStore.listArchivedForRetention")(
    function* () {
      const rows = yield* sql<ThreadContainerRow>`
      SELECT *
      FROM thread_containers
      WHERE execution_target = 'container'
        AND desired_state = 'absent'
        AND actual_state = 'absent'
        AND (home_volume IS NOT NULL OR gitdir_volume IS NOT NULL OR workspace_volume IS NOT NULL)
      ORDER BY updated_at ASC
    `.pipe(Effect.orDie);
      return rows.map((row) => ({
        record: decodeRecord(row),
        purgeAfter: row.purge_after ?? null,
        retentionBlockedReason: row.retention_blocked_reason ?? null,
      }));
    },
  );

  const claimRetentionPurge = Effect.fn("ContainerStore.claimRetentionPurge")(function* (
    threadId: ThreadId,
    expectedDesiredRevision: number,
    updatedAt: string,
  ) {
    const claimed = yield* sql<{ readonly thread_id: string }>`
      UPDATE thread_containers
      SET purge_after = NULL,
          revision = revision + 1,
          updated_at = ${updatedAt}
      WHERE thread_id = ${threadId}
        AND desired_state = 'absent'
        AND actual_state = 'absent'
        AND desired_revision = ${expectedDesiredRevision}
      RETURNING thread_id
    `.pipe(Effect.orDie);
    return claimed.length > 0;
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
          const claudeVolume =
            patch.claudeVolume !== undefined ? patch.claudeVolume : (row.claude_volume ?? null);
          const codexVolume =
            patch.codexVolume !== undefined ? patch.codexVolume : (row.codex_volume ?? null);
          const opencodeVolume =
            patch.opencodeVolume !== undefined
              ? patch.opencodeVolume
              : (row.opencode_volume ?? null);
          const antigravityVolume =
            patch.antigravityVolume !== undefined
              ? patch.antigravityVolume
              : (row.antigravity_volume ?? null);
          const workspaceVolume =
            patch.workspaceVolume !== undefined
              ? patch.workspaceVolume
              : (row.workspace_volume ?? null);
          const workspaceSeededAt =
            patch.workspaceSeededAt !== undefined
              ? patch.workspaceSeededAt
              : (row.workspace_seeded_at ?? null);
          const uncommittedFiles =
            patch.uncommittedFiles !== undefined
              ? patch.uncommittedFiles
              : (row.uncommitted_files ?? null);
          const purgeAfter =
            patch.purgeAfter !== undefined ? patch.purgeAfter : (row.purge_after ?? null);
          const retentionBlockedReason =
            patch.retentionBlockedReason !== undefined
              ? patch.retentionBlockedReason
              : (row.retention_blocked_reason ?? null);
          const workContainerAdmittedInt =
            patch.workContainerAdmitted !== undefined
              ? patch.workContainerAdmitted
                ? 1
                : 0
              : (row.work_container_admitted ?? 0);
          const volumeLayout =
            patch.volumeLayout !== undefined ? patch.volumeLayout : (row.volume_layout ?? 0);
          const gitdirSeededAt =
            patch.gitdirSeededAt !== undefined
              ? patch.gitdirSeededAt
              : (row.gitdir_seeded_at ?? null);
          const threadBranch =
            patch.threadBranch !== undefined ? patch.threadBranch : (row.thread_branch ?? null);
          const overlayDesired =
            patch.overlayDesired !== undefined
              ? patch.overlayDesired
              : (row.overlay_desired ?? null);
          const overlayMounted =
            patch.overlayMounted !== undefined
              ? patch.overlayMounted
              : (row.overlay_mounted ?? null);
          const clearHomePendingInt =
            patch.clearHomePending !== undefined
              ? patch.clearHomePending
                ? 1
                : 0
              : (row.clear_home_pending ?? 0);
          const blockedOverflow =
            patch.blockedOverflow !== undefined
              ? patch.blockedOverflow
              : (row.blocked_overflow ?? 0);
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
                claude_volume = ${claudeVolume},
                codex_volume = ${codexVolume},
                opencode_volume = ${opencodeVolume},
                antigravity_volume = ${antigravityVolume},
                workspace_volume = ${workspaceVolume},
                workspace_seeded_at = ${workspaceSeededAt},
                uncommitted_files = ${uncommittedFiles},
                purge_after = ${purgeAfter},
                retention_blocked_reason = ${retentionBlockedReason},
                work_container_admitted = ${workContainerAdmittedInt},
                volume_layout = ${volumeLayout},
                gitdir_seeded_at = ${gitdirSeededAt},
                thread_branch = ${threadBranch},
                overlay_desired = ${overlayDesired},
                overlay_mounted = ${overlayMounted},
                clear_home_pending = ${clearHomePendingInt},
                blocked_overflow = ${blockedOverflow},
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

  // F14: conditional insert + CAS update so revoked IDs never revive and conflicting payloads never overwrite.
  const insertGrant = Effect.fn("ContainerStore.insertGrant")(function* (
    grant: ContainerGrant,
  ): Effect.fn.Return<InsertContainerGrantResult> {
    const mergeGrantMode = (
      existingMode: string | null,
      incomingMode: ContainerGrantMode | null,
    ): string | null => {
      if (existingMode === "rw" || incomingMode === "rw") return "rw";
      return incomingMode ?? existingMode;
    };
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const existingById = yield* sql<ContainerGrantRow>`
            SELECT * FROM container_grants WHERE id = ${grant.id} LIMIT 1
          `;
          if (existingById[0] !== undefined) {
            const row = existingById[0];
            if (row.revoked_at !== null) {
              return { status: "revoked" as const, id: row.id };
            }
            const sameIdentity =
              row.scope === grant.scope &&
              row.thread_id === grant.threadId &&
              row.project_id === grant.projectId &&
              row.kind === grant.kind &&
              row.target === grant.target;
            if (!sameIdentity) {
              return { status: "conflict" as const, id: row.id };
            }
            const nextMode = mergeGrantMode(row.mode, grant.mode);
            if (nextMode !== row.mode || grant.revokedAt !== row.revoked_at) {
              yield* sql`
                UPDATE container_grants
                SET mode = ${nextMode},
                    revoked_at = ${grant.revokedAt}
                WHERE id = ${row.id}
                  AND revoked_at IS NULL
                  AND scope = ${grant.scope}
                  AND project_id = ${grant.projectId}
                  AND kind = ${grant.kind}
                  AND target = ${grant.target}
              `;
            }
            return { status: "duplicate" as const, id: row.id };
          }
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
              const nextMode = mergeGrantMode(existing[0].mode, grant.mode);
              if (nextMode !== existing[0].mode) {
                yield* sql`
                  UPDATE container_grants
                  SET mode = ${nextMode}
                  WHERE id = ${existing[0].id}
                    AND revoked_at IS NULL
                `;
              }
              return { status: "duplicate" as const, id: existing[0].id };
            }
          }
          yield* sql`
            INSERT INTO container_grants (
              id, scope, thread_id, project_id, kind, target, mode, created_at, revoked_at
            ) VALUES (
              ${grant.id}, ${grant.scope}, ${grant.threadId}, ${grant.projectId},
              ${grant.kind}, ${grant.target}, ${grant.mode}, ${grant.createdAt}, ${grant.revokedAt}
            )
          `;
          return { status: "inserted" as const, id: grant.id };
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

  // F5: never prune bind-worktree rows whose worktree has not yet been confirmed removed.
  const pruneOldDeleted = Effect.fn("ContainerStore.pruneOldDeleted")(function* (
    cutoffIso: string,
  ) {
    yield* sql`
      DELETE FROM thread_containers
      WHERE actual_state = 'deleted'
        AND desired_state = 'deleted'
        AND (worktree_path IS NULL OR worktree_removed_at IS NOT NULL)
        AND updated_at < ${cutoffIso}
    `;
    yield* sql`
      DELETE FROM container_grants
      WHERE revoked_at IS NOT NULL AND revoked_at < ${cutoffIso}
    `;
    yield* sql`
      DELETE FROM container_blocked_hits
      WHERE last_seen_at < ${cutoffIso}
    `;
    yield* sql`
      DELETE FROM container_approvals
      WHERE settled_at IS NOT NULL AND settled_at < ${cutoffIso}
    `;
    yield* sql`
      DELETE FROM container_pushed_refs
      WHERE thread_id NOT IN (SELECT thread_id FROM thread_containers)
    `;
    yield* sql`
      DELETE FROM container_c2c_grants
      WHERE desired_state IN ('revoked', 'expired')
        AND peer_notification_pending = 0
        AND updated_at < ${cutoffIso}
        AND expires_at < ${cutoffIso}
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
    expectedThreadId?: ThreadId,
  ): boolean => {
    const mirror = runtimeResourcesByEngine.get(engineId);
    if (mirror === undefined || idOrName.length === 0) return false;
    const trimmed = idOrName.replace(/^\//, "");
    if (expectedThreadId !== undefined) {
      const byName = mirror.byKey.get(resourceKey(kind, trimmed));
      if (byName !== undefined) return byName.threadId === expectedThreadId;
      for (const row of mirror.byKey.values()) {
        if (row.kind === kind && row.dockerId === trimmed) {
          return row.threadId === expectedThreadId;
        }
      }
      return false;
    }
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

  const getRuntimeMeta = Effect.fn("ContainerStore.getRuntimeMeta")(function* (threadId: ThreadId) {
    const rows = yield* sql<ThreadContainerRow>`
      SELECT * FROM thread_containers WHERE thread_id = ${threadId} LIMIT 1
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : decodeRuntimeMeta(rows[0]);
  });

  const upsertBlockedHits = Effect.fn("ContainerStore.upsertBlockedHits")(function* (input: {
    readonly threadId: ThreadId;
    readonly hits: ReadonlyArray<ContainerBlockedHitInput>;
    readonly extraOverflow?: number | undefined;
    readonly maxRows?: number | undefined;
  }) {
    const maxRows = Math.max(1, input.maxRows ?? CONTAINER_BLOCKED_HITS_CAP);
    const extraOverflow = Math.max(0, input.extraOverflow ?? 0);
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          for (const hit of input.hits) {
            const delta = Math.max(0, hit.countDelta);
            if (delta === 0) continue;
            yield* sql`
              INSERT INTO container_blocked_hits (
                thread_id, host, port, reason, hit_count, last_seen_at
              ) VALUES (
                ${input.threadId}, ${hit.host}, ${hit.port}, ${hit.reason}, ${delta}, ${hit.lastSeenAt}
              )
              ON CONFLICT(thread_id, host, port) DO UPDATE SET
                reason = excluded.reason,
                hit_count = container_blocked_hits.hit_count + excluded.hit_count,
                last_seen_at = CASE
                  WHEN excluded.last_seen_at > container_blocked_hits.last_seen_at THEN excluded.last_seen_at
                  ELSE container_blocked_hits.last_seen_at
                END
            `;
          }

          const countRows = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count
            FROM container_blocked_hits
            WHERE thread_id = ${input.threadId}
          `;
          let total = Number(countRows[0]?.count ?? 0);
          let evicted = 0;
          if (total > maxRows) {
            evicted = total - maxRows;
            yield* sql`
              DELETE FROM container_blocked_hits
              WHERE thread_id = ${input.threadId}
                AND (host, port) IN (
                  SELECT host, port
                  FROM container_blocked_hits
                  WHERE thread_id = ${input.threadId}
                  ORDER BY last_seen_at ASC, host ASC, port ASC
                  LIMIT ${evicted}
                )
            `;
            total = maxRows;
          }
          const addOverflow = evicted + extraOverflow;
          if (addOverflow > 0) {
            yield* sql`
              UPDATE thread_containers
              SET blocked_overflow = blocked_overflow + ${addOverflow}
              WHERE thread_id = ${input.threadId}
            `;
          }
          const overflowRows = yield* sql<{ readonly blocked_overflow: number }>`
            SELECT blocked_overflow FROM thread_containers WHERE thread_id = ${input.threadId} LIMIT 1
          `;
          return {
            total,
            overflow: Number(overflowRows[0]?.blocked_overflow ?? 0),
          };
        }),
      )
      .pipe(Effect.orDie);
  });

  const listBlockedHits = Effect.fn("ContainerStore.listBlockedHits")(function* (input: {
    readonly threadId: ThreadId;
    readonly cursor: string | null;
    readonly limit: number;
  }) {
    const limit = Math.max(1, Math.min(CONTAINER_BLOCKED_HITS_CAP, input.limit));
    const decodedCursor = input.cursor === null ? null : decodeBlockedCursor(input.cursor);
    const rows =
      decodedCursor === null
        ? yield* sql<ContainerBlockedHitSqlRow>`
            SELECT thread_id, host, port, reason, hit_count, last_seen_at
            FROM container_blocked_hits
            WHERE thread_id = ${input.threadId}
            ORDER BY last_seen_at DESC, host ASC, port ASC
            LIMIT ${limit + 1}
          `.pipe(Effect.orDie)
        : yield* sql<ContainerBlockedHitSqlRow>`
            SELECT thread_id, host, port, reason, hit_count, last_seen_at
            FROM container_blocked_hits
            WHERE thread_id = ${input.threadId}
              AND (
                last_seen_at < ${decodedCursor.t}
                OR (last_seen_at = ${decodedCursor.t} AND host > ${decodedCursor.h})
                OR (last_seen_at = ${decodedCursor.t} AND host = ${decodedCursor.h} AND port > ${decodedCursor.p})
              )
            ORDER BY last_seen_at DESC, host ASC, port ASC
            LIMIT ${limit + 1}
          `.pipe(Effect.orDie);
    const hasMore = rows.length > limit;
    const pageRows = (hasMore ? rows.slice(0, limit) : rows).map(decodeBlockedHit);
    const [countRows, overflowRows] = yield* Effect.all([
      sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM container_blocked_hits WHERE thread_id = ${input.threadId}
      `.pipe(Effect.orDie),
      sql<{ readonly blocked_overflow: number }>`
        SELECT blocked_overflow FROM thread_containers WHERE thread_id = ${input.threadId} LIMIT 1
      `.pipe(Effect.orDie),
    ]);
    const last = pageRows.at(-1);
    return {
      rows: pageRows,
      total: Number(countRows[0]?.count ?? 0),
      overflow: Number(overflowRows[0]?.blocked_overflow ?? 0),
      nextCursor: hasMore && last !== undefined ? encodeBlockedCursor(last) : null,
    } satisfies ContainerBlockedHitsPage;
  });

  const recordConfirmedPushRefs = Effect.fn("ContainerStore.recordConfirmedPushRefs")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly repository: string;
      readonly refs: ReadonlyArray<{ readonly refName: string; readonly oid: string }>;
      readonly confirmedAt: string;
    }) {
      if (input.refs.length === 0) return;
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            for (const ref of input.refs) {
              yield* sql`
                INSERT INTO container_pushed_refs (
                  thread_id, repository, ref_name, last_oid, confirmed_at
                ) VALUES (
                  ${input.threadId}, ${input.repository}, ${ref.refName}, ${ref.oid}, ${input.confirmedAt}
                )
                ON CONFLICT(thread_id, repository, ref_name) DO UPDATE SET
                  last_oid = excluded.last_oid,
                  confirmed_at = excluded.confirmed_at
              `;
            }
          }),
        )
        .pipe(Effect.orDie);
    },
  );

  const hasConfirmedPushRef = Effect.fn("ContainerStore.hasConfirmedPushRef")(function* (input: {
    readonly threadId: ThreadId;
    readonly repository: string;
    readonly refName: string;
  }) {
    const rows = yield* sql<{ readonly present: number }>`
      SELECT 1 AS present
      FROM container_pushed_refs
      WHERE thread_id = ${input.threadId}
        AND repository = ${input.repository}
        AND ref_name = ${input.refName}
      LIMIT 1
    `.pipe(Effect.orDie);
    return rows.length > 0;
  });

  const deletePushedRefsForThread = Effect.fn("ContainerStore.deletePushedRefsForThread")(
    function* (threadId: ThreadId) {
      yield* sql`
        DELETE FROM container_pushed_refs
        WHERE thread_id = ${threadId}
      `.pipe(Effect.orDie);
    },
  );

  const insertApproval = Effect.fn("ContainerStore.insertApproval")(function* (
    row: ContainerApprovalRow,
  ) {
    yield* sql`
      INSERT INTO container_approvals (
        request_id, thread_id, kind, target, requested_mode, detail_json,
        status, answer, created_at, expires_at, settled_at
      ) VALUES (
        ${row.requestId}, ${row.threadId}, ${row.kind}, ${row.target}, ${row.requestedMode},
        ${row.detailJson}, ${row.status}, ${row.answer}, ${row.createdAt}, ${row.expiresAt}, ${row.settledAt}
      )
    `.pipe(Effect.orDie);
  });

  const insertApprovalIfUnderCap = Effect.fn("ContainerStore.insertApprovalIfUnderCap")(
    function* (input: { readonly row: ContainerApprovalRow; readonly maxPending: number }) {
      const { row, maxPending } = input;
      return yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const existing = yield* sql<{ readonly request_id: string }>`
              SELECT request_id FROM container_approvals
              WHERE thread_id = ${row.threadId}
                AND kind = ${row.kind}
                AND target = ${row.target}
                AND status = 'pending'
              LIMIT 1
            `;
            if (existing[0] !== undefined) {
              return {
                status: "duplicate" as const,
                existingRequestId: existing[0].request_id,
              };
            }
            const countRows = yield* sql<{ readonly count: number }>`
              SELECT COUNT(*) AS count FROM container_approvals
              WHERE thread_id = ${row.threadId} AND status = 'pending'
            `;
            if (Number(countRows[0]?.count ?? 0) >= maxPending) {
              return { status: "cap_reached" as const };
            }
            yield* sql`
              INSERT INTO container_approvals (
                request_id, thread_id, kind, target, requested_mode, detail_json,
                status, answer, created_at, expires_at, settled_at
              ) VALUES (
                ${row.requestId}, ${row.threadId}, ${row.kind}, ${row.target}, ${row.requestedMode},
                ${row.detailJson}, ${row.status}, ${row.answer}, ${row.createdAt}, ${row.expiresAt}, ${row.settledAt}
              )
            `;
            return { status: "inserted" as const };
          }),
        )
        .pipe(Effect.orDie);
    },
  );

  const getApproval = Effect.fn("ContainerStore.getApproval")(function* (requestId: string) {
    const rows = yield* sql<ContainerApprovalSqlRow>`
      SELECT * FROM container_approvals WHERE request_id = ${requestId} LIMIT 1
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : decodeApproval(rows[0]);
  });

  const listPendingApprovals = Effect.fn("ContainerStore.listPendingApprovals")(function* (
    threadId: ThreadId,
  ) {
    const rows = yield* sql<ContainerApprovalSqlRow>`
      SELECT * FROM container_approvals
      WHERE thread_id = ${threadId} AND status = 'pending'
      ORDER BY created_at DESC
    `.pipe(Effect.orDie);
    return rows.map(decodeApproval);
  });

  const findPendingApprovalByTarget = Effect.fn("ContainerStore.findPendingApprovalByTarget")(
    function* (threadId: ThreadId, kind: ContainerApprovalKind, target: string) {
      const rows = yield* sql<ContainerApprovalSqlRow>`
        SELECT * FROM container_approvals
        WHERE thread_id = ${threadId}
          AND kind = ${kind}
          AND target = ${target}
          AND status = 'pending'
        LIMIT 1
      `.pipe(Effect.orDie);
      return rows[0] === undefined ? null : decodeApproval(rows[0]);
    },
  );

  const findRecentDeclinedApproval = Effect.fn("ContainerStore.findRecentDeclinedApproval")(
    function* (threadId: ThreadId, kind: ContainerApprovalKind, target: string, sinceIso: string) {
      const rows = yield* sql<ContainerApprovalSqlRow>`
        SELECT * FROM container_approvals
        WHERE thread_id = ${threadId}
          AND kind = ${kind}
          AND target = ${target}
          AND status = 'declined'
          AND settled_at IS NOT NULL
          AND settled_at >= ${sinceIso}
        ORDER BY settled_at DESC
        LIMIT 1
      `.pipe(Effect.orDie);
      return rows[0] === undefined ? null : decodeApproval(rows[0]);
    },
  );

  const settleApproval = Effect.fn("ContainerStore.settleApproval")(function* (input: {
    readonly requestId: string;
    readonly status: Exclude<ContainerApprovalStatus, "pending">;
    readonly answer?: string | null | undefined;
    readonly settledAt: string;
  }) {
    const updated = yield* sql<{ readonly request_id: string }>`
      UPDATE container_approvals
      SET status = ${input.status},
          answer = ${input.answer ?? null},
          settled_at = ${input.settledAt}
      WHERE request_id = ${input.requestId}
        AND status = 'pending'
      RETURNING request_id
    `.pipe(Effect.orDie);
    return updated.length > 0;
  });

  const cancelPendingApprovalsForThread = Effect.fn(
    "ContainerStore.cancelPendingApprovalsForThread",
  )(function* (threadId: ThreadId, cancelledAt: string) {
    const rows = yield* sql<ContainerApprovalSqlRow>`
      UPDATE container_approvals
      SET status = 'cancelled',
          settled_at = ${cancelledAt}
      WHERE thread_id = ${threadId} AND status = 'pending'
      RETURNING *
    `.pipe(Effect.orDie);
    return rows.map(decodeApproval);
  });

  const expirePendingApprovals = Effect.fn("ContainerStore.expirePendingApprovals")(function* (
    nowIso: string,
  ) {
    const rows = yield* sql<ContainerApprovalSqlRow>`
      UPDATE container_approvals
      SET status = 'expired',
          settled_at = ${nowIso}
      WHERE status = 'pending' AND expires_at <= ${nowIso}
      RETURNING *
    `.pipe(Effect.orDie);
    return rows.map(decodeApproval);
  });

  const insertC2CGrant = Effect.fn("ContainerStore.insertC2CGrant")(function* (input: {
    readonly row: ContainerC2CGrantRow;
    readonly denialWindowCutoffIso: string;
    readonly maxTerminalEvidence?: number | undefined;
  }): Effect.fn.Return<InsertC2CGrantResult> {
    const { row, denialWindowCutoffIso } = input;
    const maxTerminal = Math.max(
      1,
      input.maxTerminalEvidence ?? CONTAINER_C2C_TERMINAL_RETENTION_MAX,
    );
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const existingRows = yield* sql<ContainerC2CGrantSqlRow>`
            SELECT * FROM container_c2c_grants WHERE id = ${row.id} LIMIT 1
          `;
          if (existingRows[0] !== undefined) {
            const existing = decodeC2CGrant(existingRows[0]);
            if (!sameC2CGrantIdentity(existing, row)) {
              return { status: "conflict" as const, existing };
            }
            if (existing.desiredState === "revoked" || existing.desiredState === "expired") {
              return { status: "terminal" as const, existing };
            }
            return { status: "duplicate" as const, existing };
          }

          const terminalCountRows = yield* sql<{ readonly count: number }>`
            SELECT COUNT(*) AS count
            FROM container_c2c_grants
            WHERE desired_state IN ('revoked', 'expired')
          `;
          let terminalCount = Number(terminalCountRows[0]?.count ?? 0);
          if (terminalCount >= maxTerminal) {
            yield* sql`
              DELETE FROM container_c2c_grants
              WHERE desired_state IN ('revoked', 'expired')
                AND peer_notification_pending = 0
                AND updated_at < ${denialWindowCutoffIso}
                AND expires_at < ${denialWindowCutoffIso}
            `;
            const afterPrune = yield* sql<{ readonly count: number }>`
              SELECT COUNT(*) AS count
              FROM container_c2c_grants
              WHERE desired_state IN ('revoked', 'expired')
            `;
            terminalCount = Number(afterPrune[0]?.count ?? 0);
            if (terminalCount >= maxTerminal) {
              return { status: "capacity_exceeded" as const };
            }
          }

          yield* sql`
            INSERT INTO container_c2c_grants (
              id, direction, source_environment_id, source_instance_id,
              source_thread_id, source_generation, target_environment_id,
              target_instance_id, target_thread_id, target_generation,
              target_port, local_port, pairing_identity, desired_state,
              revision, approved_at, expires_at, approved_ttl_ms,
              peer_ack_revision, peer_notification_pending, revoked_at,
              revocation_reason, updated_at
            ) VALUES (
              ${row.id}, ${row.direction}, ${row.sourceEnvironmentId}, ${row.sourceInstanceId},
              ${row.sourceThreadId}, ${row.sourceGeneration}, ${row.targetEnvironmentId},
              ${row.targetInstanceId}, ${row.targetThreadId}, ${row.targetGeneration},
              ${row.targetPort}, ${row.localPort}, ${row.pairingIdentity}, ${row.desiredState},
              ${row.revision}, ${row.approvedAt}, ${row.expiresAt}, ${row.approvedTtlMs},
              ${row.peerAckRevision}, ${row.peerNotificationPending ? 1 : 0}, ${row.revokedAt},
              ${row.revocationReason}, ${row.updatedAt}
            )
          `;
          return { status: "inserted" as const, row };
        }),
      )
      .pipe(Effect.orDie);
  });

  const getC2CGrant = Effect.fn("ContainerStore.getC2CGrant")(function* (grantId: string) {
    const rows = yield* sql<ContainerC2CGrantSqlRow>`
      SELECT * FROM container_c2c_grants WHERE id = ${grantId} LIMIT 1
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : decodeC2CGrant(rows[0]);
  });

  const findActiveC2CGrantByTuple = Effect.fn("ContainerStore.findActiveC2CGrantByTuple")(
    function* (input: {
      readonly direction: ContainerC2CDirection;
      readonly sourceEnvironmentId: EnvironmentId;
      readonly sourceThreadId: ThreadId;
      readonly sourceGeneration: number;
      readonly targetEnvironmentId: EnvironmentId;
      readonly targetThreadId: ThreadId;
      readonly targetGeneration: number;
      readonly targetPort: number;
      readonly nowIso?: string | undefined;
    }) {
      const cutoffIso = input.nowIso ?? DateTime.formatIso(yield* DateTime.now);
      const ignoreTargetGen = input.direction === "outbound" && input.targetGeneration === 0;
      const rows = ignoreTargetGen
        ? yield* sql<ContainerC2CGrantSqlRow>`
            SELECT * FROM container_c2c_grants
            WHERE direction = ${input.direction}
              AND source_environment_id = ${input.sourceEnvironmentId}
              AND source_thread_id = ${input.sourceThreadId}
              AND source_generation = ${input.sourceGeneration}
              AND target_environment_id = ${input.targetEnvironmentId}
              AND target_thread_id = ${input.targetThreadId}
              AND target_port = ${input.targetPort}
              AND desired_state IN ('pending', 'active')
              AND expires_at > ${cutoffIso}
            ORDER BY approved_at DESC
            LIMIT 1
          `.pipe(Effect.orDie)
        : yield* sql<ContainerC2CGrantSqlRow>`
            SELECT * FROM container_c2c_grants
            WHERE direction = ${input.direction}
              AND source_environment_id = ${input.sourceEnvironmentId}
              AND source_thread_id = ${input.sourceThreadId}
              AND source_generation = ${input.sourceGeneration}
              AND target_environment_id = ${input.targetEnvironmentId}
              AND target_thread_id = ${input.targetThreadId}
              AND target_generation = ${input.targetGeneration}
              AND target_port = ${input.targetPort}
              AND desired_state IN ('pending', 'active')
              AND expires_at > ${cutoffIso}
            ORDER BY approved_at DESC
            LIMIT 1
          `.pipe(Effect.orDie);
      return rows[0] === undefined ? null : decodeC2CGrant(rows[0]);
    },
  );

  const listC2CGrants = Effect.fn("ContainerStore.listC2CGrants")(function* (options?: {
    readonly threadId?: ThreadId | undefined;
    readonly includeTerminal?: boolean | undefined;
  }) {
    const includeTerminal = options?.includeTerminal === true;
    const threadId = options?.threadId;
    const rows =
      threadId === undefined
        ? includeTerminal
          ? yield* sql<ContainerC2CGrantSqlRow>`
              SELECT * FROM container_c2c_grants ORDER BY updated_at DESC, id ASC
            `
          : yield* sql<ContainerC2CGrantSqlRow>`
              SELECT * FROM container_c2c_grants
              WHERE desired_state IN ('pending', 'active')
              ORDER BY updated_at DESC, id ASC
            `
        : includeTerminal
          ? yield* sql<ContainerC2CGrantSqlRow>`
              SELECT * FROM container_c2c_grants
              WHERE source_thread_id = ${threadId} OR target_thread_id = ${threadId}
              ORDER BY updated_at DESC, id ASC
            `
          : yield* sql<ContainerC2CGrantSqlRow>`
              SELECT * FROM container_c2c_grants
              WHERE desired_state IN ('pending', 'active')
                AND (source_thread_id = ${threadId} OR target_thread_id = ${threadId})
              ORDER BY updated_at DESC, id ASC
            `;
    return rows.map(decodeC2CGrant);
  }, Effect.orDie);

  const listPendingReconcileC2CGrants = Effect.fn("ContainerStore.listPendingReconcileC2CGrants")(
    function* () {
      const rows = yield* sql<ContainerC2CGrantSqlRow>`
        SELECT * FROM container_c2c_grants
        WHERE desired_state IN ('pending', 'active')
           OR peer_notification_pending = 1
        ORDER BY updated_at ASC, id ASC
      `.pipe(Effect.orDie);
      return rows.map(decodeC2CGrant);
    },
  );

  const nextDueC2CExpiry = Effect.fn("ContainerStore.nextDueC2CExpiry")(function* () {
    const rows = yield* sql<{ readonly id: string; readonly expires_at: string }>`
      SELECT id, expires_at
      FROM container_c2c_grants
      WHERE desired_state IN ('pending', 'active')
      ORDER BY expires_at ASC, id ASC
      LIMIT 1
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : { id: rows[0].id, expiresAt: rows[0].expires_at };
  });

  const markC2CGrantActive = Effect.fn("ContainerStore.markC2CGrantActive")(function* (input: {
    readonly id: string;
    readonly expectedRevision: number;
    readonly peerAckRevision?: number | null | undefined;
    readonly localPort?: number | null | undefined;
    readonly targetGeneration?: number | undefined;
    readonly updatedAt: string;
  }) {
    const rows = yield* sql<ContainerC2CGrantSqlRow>`
      UPDATE container_c2c_grants
      SET desired_state = 'active',
          peer_ack_revision = COALESCE(${input.peerAckRevision ?? null}, peer_ack_revision),
          local_port = COALESCE(${input.localPort ?? null}, local_port),
          target_generation = CASE
            WHEN target_generation = 0 AND ${input.targetGeneration ?? null} IS NOT NULL
            THEN ${input.targetGeneration ?? null}
            ELSE target_generation
          END,
          updated_at = ${input.updatedAt}
      WHERE id = ${input.id}
        AND desired_state IN ('pending', 'active')
        AND revision = ${input.expectedRevision}
      RETURNING *
    `.pipe(Effect.orDie);
    return rows[0] === undefined ? null : decodeC2CGrant(rows[0]);
  });

  const updateC2CGrantLocalPort = Effect.fn("ContainerStore.updateC2CGrantLocalPort")(
    function* (input: {
      readonly id: string;
      readonly expectedRevision: number;
      readonly localPort: number | null;
      readonly updatedAt: string;
    }) {
      const rows = yield* sql<{ readonly id: string }>`
        UPDATE container_c2c_grants
        SET local_port = ${input.localPort},
            updated_at = ${input.updatedAt}
        WHERE id = ${input.id}
          AND desired_state IN ('pending', 'active')
          AND revision = ${input.expectedRevision}
        RETURNING id
      `.pipe(Effect.orDie);
      return rows.length > 0;
    },
  );

  const renewC2CGrant = Effect.fn("ContainerStore.renewC2CGrant")(function* (input: {
    readonly id: string;
    readonly expectedRevision?: number | undefined;
    readonly nextRevision?: number | undefined;
    readonly expiresAt: string;
    readonly approvedTtlMs: number;
    readonly peerAckRevision?: number | null | undefined;
    readonly updatedAt: string;
  }): Effect.fn.Return<RenewC2CGrantResult> {
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const existingRows = yield* sql<ContainerC2CGrantSqlRow>`
            SELECT * FROM container_c2c_grants WHERE id = ${input.id} LIMIT 1
          `;
          if (existingRows[0] === undefined) {
            return { status: "not_found" as const };
          }
          const existing = decodeC2CGrant(existingRows[0]);
          if (existing.desiredState === "revoked" || existing.desiredState === "expired") {
            return { status: "terminal" as const, row: existing };
          }
          if (existing.expiresAt <= input.updatedAt) {
            const expired = yield* sql<ContainerC2CGrantSqlRow>`
              UPDATE container_c2c_grants
              SET desired_state = 'expired',
                  local_port = NULL,
                  revision = revision + 1,
                  updated_at = ${input.updatedAt}
              WHERE id = ${input.id}
                AND desired_state IN ('pending', 'active')
              RETURNING *
            `;
            return {
              status: "terminal" as const,
              row: expired[0] === undefined ? existing : decodeC2CGrant(expired[0]),
            };
          }
          if (
            input.expectedRevision !== undefined &&
            existing.revision !== input.expectedRevision
          ) {
            return { status: "stale" as const, row: existing };
          }
          const targetRevision = input.nextRevision ?? existing.revision + 1;
          if (targetRevision <= existing.revision) {
            return { status: "stale" as const, row: existing };
          }
          const updated = yield* sql<ContainerC2CGrantSqlRow>`
            UPDATE container_c2c_grants
            SET revision = ${targetRevision},
                expires_at = ${input.expiresAt},
                approved_ttl_ms = ${input.approvedTtlMs},
                peer_ack_revision = COALESCE(${input.peerAckRevision ?? null}, peer_ack_revision),
                updated_at = ${input.updatedAt}
            WHERE id = ${input.id}
              AND desired_state IN ('pending', 'active')
              AND revision = ${existing.revision}
            RETURNING *
          `;
          if (updated[0] === undefined) {
            return { status: "stale" as const, row: existing };
          }
          return { status: "renewed" as const, row: decodeC2CGrant(updated[0]) };
        }),
      )
      .pipe(Effect.orDie);
  });

  const revokeC2CGrant = Effect.fn("ContainerStore.revokeC2CGrant")(function* (input: {
    readonly id: string;
    readonly reason: string;
    readonly revokedAt: string;
    readonly peerNotificationPending: boolean;
  }): Effect.fn.Return<RevokeC2CGrantResult> {
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const existingRows = yield* sql<ContainerC2CGrantSqlRow>`
            SELECT * FROM container_c2c_grants WHERE id = ${input.id} LIMIT 1
          `;
          if (existingRows[0] === undefined) {
            return { status: "not_found" as const };
          }
          const existing = decodeC2CGrant(existingRows[0]);
          if (existing.desiredState === "revoked" || existing.desiredState === "expired") {
            return { status: "already_terminal" as const, row: existing };
          }
          const updated = yield* sql<ContainerC2CGrantSqlRow>`
            UPDATE container_c2c_grants
            SET desired_state = 'revoked',
                local_port = NULL,
                revision = revision + 1,
                revoked_at = ${input.revokedAt},
                revocation_reason = ${input.reason},
                peer_notification_pending = ${input.peerNotificationPending ? 1 : 0},
                updated_at = ${input.revokedAt}
            WHERE id = ${input.id}
              AND desired_state IN ('pending', 'active')
            RETURNING *
          `;
          if (updated[0] === undefined) {
            const refreshed = yield* sql<ContainerC2CGrantSqlRow>`
              SELECT * FROM container_c2c_grants WHERE id = ${input.id} LIMIT 1
            `;
            return {
              status: "already_terminal" as const,
              row: refreshed[0] === undefined ? existing : decodeC2CGrant(refreshed[0]),
            };
          }
          return { status: "revoked" as const, row: decodeC2CGrant(updated[0]) };
        }),
      )
      .pipe(Effect.orDie);
  });

  const expireDueC2CGrants = Effect.fn("ContainerStore.expireDueC2CGrants")(function* (
    nowIso: string,
  ) {
    const rows = yield* sql<ContainerC2CGrantSqlRow>`
      UPDATE container_c2c_grants
      SET desired_state = 'expired',
          local_port = NULL,
          revision = revision + 1,
          updated_at = ${nowIso}
      WHERE desired_state IN ('pending', 'active')
        AND expires_at <= ${nowIso}
      RETURNING *
    `.pipe(Effect.orDie);
    return rows.map(decodeC2CGrant);
  });

  const revokeC2CGrantsForThread = Effect.fn("ContainerStore.revokeC2CGrantsForThread")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly exceptGeneration?: number | undefined;
      readonly reason: string;
      readonly revokedAt: string;
    }) {
      const rows =
        input.exceptGeneration === undefined
          ? yield* sql<ContainerC2CGrantSqlRow>`
              UPDATE container_c2c_grants
              SET desired_state = 'revoked',
                  local_port = NULL,
                  revision = revision + 1,
                  revoked_at = ${input.revokedAt},
                  revocation_reason = ${input.reason},
                  peer_notification_pending = CASE WHEN direction = 'local' THEN 0 ELSE 1 END,
                  updated_at = ${input.revokedAt}
              WHERE desired_state IN ('pending', 'active')
                AND (source_thread_id = ${input.threadId} OR target_thread_id = ${input.threadId})
              RETURNING *
            `
          : yield* sql<ContainerC2CGrantSqlRow>`
              UPDATE container_c2c_grants
              SET desired_state = 'revoked',
                  local_port = NULL,
                  revision = revision + 1,
                  revoked_at = ${input.revokedAt},
                  revocation_reason = ${input.reason},
                  peer_notification_pending = CASE WHEN direction = 'local' THEN 0 ELSE 1 END,
                  updated_at = ${input.revokedAt}
              WHERE desired_state IN ('pending', 'active')
                AND (
                  (source_thread_id = ${input.threadId} AND source_generation != ${input.exceptGeneration})
                  OR (target_thread_id = ${input.threadId} AND target_generation != ${input.exceptGeneration})
                )
              RETURNING *
            `;
      return rows.map(decodeC2CGrant);
    },
    Effect.orDie,
  );

  const revokeC2CGrantsForPairing = Effect.fn("ContainerStore.revokeC2CGrantsForPairing")(
    function* (input: {
      readonly pairingIdentity?: string | undefined;
      readonly peerInstanceId?: string | undefined;
      readonly reason: string;
      readonly revokedAt: string;
    }) {
      if (input.pairingIdentity === undefined && input.peerInstanceId === undefined) {
        return [] as ReadonlyArray<ContainerC2CGrantRow>;
      }
      return yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const rows =
              input.pairingIdentity !== undefined && input.peerInstanceId !== undefined
                ? yield* sql<ContainerC2CGrantSqlRow>`
                    UPDATE container_c2c_grants
                    SET desired_state = 'revoked',
                        local_port = NULL,
                        revision = revision + 1,
                        revoked_at = ${input.revokedAt},
                        revocation_reason = ${input.reason},
                        peer_notification_pending = 0,
                        updated_at = ${input.revokedAt}
                    WHERE desired_state IN ('pending', 'active')
                      AND direction != 'local'
                      AND (
                        pairing_identity = ${input.pairingIdentity}
                        OR source_instance_id = ${input.peerInstanceId}
                        OR target_instance_id = ${input.peerInstanceId}
                      )
                    RETURNING *
                  `
                : input.pairingIdentity !== undefined
                  ? yield* sql<ContainerC2CGrantSqlRow>`
                      UPDATE container_c2c_grants
                      SET desired_state = 'revoked',
                          local_port = NULL,
                          revision = revision + 1,
                          revoked_at = ${input.revokedAt},
                          revocation_reason = ${input.reason},
                          peer_notification_pending = 0,
                          updated_at = ${input.revokedAt}
                      WHERE desired_state IN ('pending', 'active')
                        AND direction != 'local'
                        AND pairing_identity = ${input.pairingIdentity}
                      RETURNING *
                    `
                  : yield* sql<ContainerC2CGrantSqlRow>`
                      UPDATE container_c2c_grants
                      SET desired_state = 'revoked',
                          local_port = NULL,
                          revision = revision + 1,
                          revoked_at = ${input.revokedAt},
                          revocation_reason = ${input.reason},
                          peer_notification_pending = 0,
                          updated_at = ${input.revokedAt}
                      WHERE desired_state IN ('pending', 'active')
                        AND direction != 'local'
                        AND (source_instance_id = ${input.peerInstanceId!} OR target_instance_id = ${input.peerInstanceId!})
                      RETURNING *
                    `;
            // Also clear pending notifications on already-terminal cross-machine rows for this
            // unpaired peer so they remain eligible for bounded denial-evidence pruning.
            if (input.pairingIdentity !== undefined && input.peerInstanceId !== undefined) {
              yield* sql`
                UPDATE container_c2c_grants
                SET peer_notification_pending = 0,
                    updated_at = ${input.revokedAt}
                WHERE desired_state IN ('revoked', 'expired')
                  AND peer_notification_pending = 1
                  AND direction != 'local'
                  AND (
                    pairing_identity = ${input.pairingIdentity}
                    OR source_instance_id = ${input.peerInstanceId}
                    OR target_instance_id = ${input.peerInstanceId}
                  )
              `;
            } else if (input.pairingIdentity !== undefined) {
              yield* sql`
                UPDATE container_c2c_grants
                SET peer_notification_pending = 0,
                    updated_at = ${input.revokedAt}
                WHERE desired_state IN ('revoked', 'expired')
                  AND peer_notification_pending = 1
                  AND direction != 'local'
                  AND pairing_identity = ${input.pairingIdentity}
              `;
            } else {
              yield* sql`
                UPDATE container_c2c_grants
                SET peer_notification_pending = 0,
                    updated_at = ${input.revokedAt}
                WHERE desired_state IN ('revoked', 'expired')
                  AND peer_notification_pending = 1
                  AND direction != 'local'
                  AND (source_instance_id = ${input.peerInstanceId!} OR target_instance_id = ${input.peerInstanceId!})
              `;
            }
            return rows.map(decodeC2CGrant);
          }),
        )
        .pipe(Effect.orDie);
    },
  );

  const markC2CPeerNotified = Effect.fn("ContainerStore.markC2CPeerNotified")(function* (input: {
    readonly id: string;
    readonly peerAckRevision?: number | null | undefined;
    readonly updatedAt: string;
  }) {
    yield* sql`
      UPDATE container_c2c_grants
      SET peer_notification_pending = 0,
          peer_ack_revision = COALESCE(${input.peerAckRevision ?? null}, peer_ack_revision),
          updated_at = ${input.updatedAt}
      WHERE id = ${input.id}
    `.pipe(Effect.orDie);
  });

  const markC2CPeerNotificationPending = Effect.fn("ContainerStore.markC2CPeerNotificationPending")(
    function* (input: { readonly id: string; readonly updatedAt: string }) {
      yield* sql`
        UPDATE container_c2c_grants
        SET peer_notification_pending = 1,
            updated_at = ${input.updatedAt}
        WHERE id = ${input.id}
          AND direction != 'local'
          AND desired_state IN ('revoked', 'expired')
      `.pipe(Effect.orDie);
    },
  );

  const pruneTerminalC2CGrants = Effect.fn("ContainerStore.pruneTerminalC2CGrants")(function* (
    cutoffIso: string,
  ) {
    const deleted = yield* sql<{ readonly id: string }>`
      DELETE FROM container_c2c_grants
      WHERE desired_state IN ('revoked', 'expired')
        AND peer_notification_pending = 0
        AND updated_at < ${cutoffIso}
        AND expires_at < ${cutoffIso}
      RETURNING id
    `.pipe(Effect.orDie);
    return deleted.length;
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
    blockDeleteOnDrift,
    nextDueRetention,
    listRetentionBlocked,
    listArchivedForRetention,
    claimRetentionPurge,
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
    backfillRuntimeResourcesFromThreads,
    recordOperationIfAbsent,
    settleOperation,
    getOperation,
    listRecentOperations,
    getRuntimeMeta,
    upsertBlockedHits,
    listBlockedHits,
    recordConfirmedPushRefs,
    hasConfirmedPushRef,
    deletePushedRefsForThread,
    insertApproval,
    insertApprovalIfUnderCap,
    getApproval,
    listPendingApprovals,
    findPendingApprovalByTarget,
    findRecentDeclinedApproval,
    settleApproval,
    cancelPendingApprovalsForThread,
    expirePendingApprovals,
    insertC2CGrant,
    getC2CGrant,
    findActiveC2CGrantByTuple,
    listC2CGrants,
    listPendingReconcileC2CGrants,
    nextDueC2CExpiry,
    markC2CGrantActive,
    updateC2CGrantLocalPort,
    renewC2CGrant,
    revokeC2CGrant,
    expireDueC2CGrants,
    revokeC2CGrantsForThread,
    revokeC2CGrantsForPairing,
    markC2CPeerNotified,
    markC2CPeerNotificationPending,
    pruneTerminalC2CGrants,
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
    blockDeleteOnDrift: Effect.fn("ContainerStore.blockDeleteOnDrift")(() => Effect.void),
    nextDueRetention: Effect.fn("ContainerStore.nextDueRetention")(() => Effect.succeed(null)),
    listRetentionBlocked: Effect.fn("ContainerStore.listRetentionBlocked")(() =>
      Effect.succeed([]),
    ),
    listArchivedForRetention: Effect.fn("ContainerStore.listArchivedForRetention")(() =>
      Effect.succeed([]),
    ),
    claimRetentionPurge: Effect.fn("ContainerStore.claimRetentionPurge")(() =>
      Effect.succeed(true),
    ),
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
    insertGrant: Effect.fn("ContainerStore.insertGrant")((grant) =>
      Effect.succeed({ status: "inserted" as const, id: grant.id }),
    ),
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
    backfillRuntimeResourcesFromThreads: Effect.fn(
      "ContainerStore.backfillRuntimeResourcesFromThreads",
    )(() => Effect.succeed(0)),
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
    getRuntimeMeta: Effect.fn("ContainerStore.getRuntimeMeta")(() => Effect.succeed(null)),
    upsertBlockedHits: Effect.fn("ContainerStore.upsertBlockedHits")(() =>
      Effect.succeed({ total: 0, overflow: 0 }),
    ),
    listBlockedHits: Effect.fn("ContainerStore.listBlockedHits")(() =>
      Effect.succeed({ rows: [], total: 0, overflow: 0, nextCursor: null }),
    ),
    recordConfirmedPushRefs: Effect.fn("ContainerStore.recordConfirmedPushRefs")(() => Effect.void),
    hasConfirmedPushRef: Effect.fn("ContainerStore.hasConfirmedPushRef")(() =>
      Effect.succeed(false),
    ),
    deletePushedRefsForThread: Effect.fn("ContainerStore.deletePushedRefsForThread")(
      () => Effect.void,
    ),
    insertApproval: Effect.fn("ContainerStore.insertApproval")(() => Effect.void),
    insertApprovalIfUnderCap: Effect.fn("ContainerStore.insertApprovalIfUnderCap")(() =>
      Effect.succeed({ status: "inserted" as const }),
    ),
    getApproval: Effect.fn("ContainerStore.getApproval")(() => Effect.succeed(null)),
    listPendingApprovals: Effect.fn("ContainerStore.listPendingApprovals")(() =>
      Effect.succeed([]),
    ),
    findPendingApprovalByTarget: Effect.fn("ContainerStore.findPendingApprovalByTarget")(() =>
      Effect.succeed(null),
    ),
    findRecentDeclinedApproval: Effect.fn("ContainerStore.findRecentDeclinedApproval")(() =>
      Effect.succeed(null),
    ),
    settleApproval: Effect.fn("ContainerStore.settleApproval")(() => Effect.succeed(false)),
    cancelPendingApprovalsForThread: Effect.fn("ContainerStore.cancelPendingApprovalsForThread")(
      () => Effect.succeed([]),
    ),
    expirePendingApprovals: Effect.fn("ContainerStore.expirePendingApprovals")(() =>
      Effect.succeed([]),
    ),
    insertC2CGrant: Effect.fn("ContainerStore.insertC2CGrant")((input) =>
      Effect.succeed({ status: "inserted" as const, row: input.row }),
    ),
    getC2CGrant: Effect.fn("ContainerStore.getC2CGrant")(() => Effect.succeed(null)),
    findActiveC2CGrantByTuple: Effect.fn("ContainerStore.findActiveC2CGrantByTuple")(() =>
      Effect.succeed(null),
    ),
    listC2CGrants: Effect.fn("ContainerStore.listC2CGrants")(() => Effect.succeed([])),
    listPendingReconcileC2CGrants: Effect.fn("ContainerStore.listPendingReconcileC2CGrants")(() =>
      Effect.succeed([]),
    ),
    nextDueC2CExpiry: Effect.fn("ContainerStore.nextDueC2CExpiry")(() => Effect.succeed(null)),
    markC2CGrantActive: Effect.fn("ContainerStore.markC2CGrantActive")(() => Effect.succeed(null)),
    updateC2CGrantLocalPort: Effect.fn("ContainerStore.updateC2CGrantLocalPort")(() =>
      Effect.succeed(false),
    ),
    renewC2CGrant: Effect.fn("ContainerStore.renewC2CGrant")(() =>
      Effect.succeed({ status: "not_found" as const }),
    ),
    revokeC2CGrant: Effect.fn("ContainerStore.revokeC2CGrant")(() =>
      Effect.succeed({ status: "not_found" as const }),
    ),
    expireDueC2CGrants: Effect.fn("ContainerStore.expireDueC2CGrants")(() => Effect.succeed([])),
    revokeC2CGrantsForThread: Effect.fn("ContainerStore.revokeC2CGrantsForThread")(() =>
      Effect.succeed([]),
    ),
    revokeC2CGrantsForPairing: Effect.fn("ContainerStore.revokeC2CGrantsForPairing")(() =>
      Effect.succeed([]),
    ),
    markC2CPeerNotified: Effect.fn("ContainerStore.markC2CPeerNotified")(() => Effect.void),
    pruneTerminalC2CGrants: Effect.fn("ContainerStore.pruneTerminalC2CGrants")(() =>
      Effect.succeed(0),
    ),
  }),
);

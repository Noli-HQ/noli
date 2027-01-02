// oxlint-disable effecttsgo/node-builtin-import -- generates cryptographically opaque confirmation tokens and grant IDs, and cleans up per-thread mirror directories.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";

import { CommandId, ProjectId, ThreadId, type RuntimeRequestId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  ContainerPolicy,
  type ContainerAnswerApprovalInput,
  type ContainerApprovalAnswer,
  type ContainerApprovalDetail,
  type ContainerArchivedRetention,
  type ContainerBlockedEntry,
  type ContainerDeleteConfirmation,
  type ContainerDeleteConfirmationEntry,
  type ContainerDesiredState,
  type ContainerEngineIssueKind,
  type ContainerEngineStatus,
  type ContainerError,
  type ContainerForkAccepted,
  type ContainerForkToContainerInput,
  type ContainerForkToHostInput,
  type ContainerGrantSiteInput,
  type ContainerHostForkReview,
  type ContainerImportAndPurgeDeletedInput,
  type ContainerImportCommitsInput,
  type ContainerListBlockedInput,
  type ContainerListBlockedResult,
  type ContainerLogEvent,
  type ContainerOmittedItem,
  type ContainerOperationAccepted,
  type ContainerOperationKind,
  type ContainerOperationRecord,
  type ContainerPendingCleanupsResult,
  type ContainerPrepareHostForkInput,
  type ContainerProjectDeletionPreviewResult,
  type ContainerRebuildInput,
  type ContainerRecord,
  type ContainerReleaseHeldFilesInput,
  type ContainerRestartInput,
  type ContainerRevokeGrantInput,
  type ContainerSharedFolderRule,
  type ContainerShellStatus,
  type ContainerStateEvent,
  type ContainerStatsEvent,
  type ContainerSubscribeLogsInput,
  type ContainerThreadDeletionPreviewEntry,
  type ContainerThreadDeletionPreviewResult,
  type ContainerThreadSnapshot,
} from "@noli/contracts/containers";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";
import {
  CONTAINER_DEFAULT_GATEWAY_HOSTS,
  normalizeContainerSiteHost,
  resolveEffectiveContainerPolicy,
} from "@noli/shared/containerPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import { resolveProjectSettings } from "@noli/shared/projectSettings";
import * as IdAllocator from "@noli/provider-core/server/IdAllocator";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2RuntimeRequest,
} from "@noli/contracts/orchestrationV2";
import type { ProviderApprovalDecision } from "@noli/contracts/providerPolicy";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerSettings from "../serverSettings.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import {
  CONTAINER_ANTIGRAVITY_FS_ROOT,
  CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
} from "./overlayTargets.ts";
import {
  clearOmittedMcpServersForThread,
  getOmittedMcpServersForThread,
} from "./ContainerClaudeLaunch.ts";
import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerHostFork from "./ContainerHostFork.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPreviews from "./ContainerPreviews.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerWorkspaceInspection from "./ContainerWorkspaceInspection.ts";
import * as ContainerWorkspaceSeed from "./ContainerWorkspaceSeed.ts";
import * as ContainerWorktreeRemoval from "./ContainerWorktreeRemoval.ts";
import { hasActiveContainerTerminal } from "./confinedWorktreeRegistry.ts";

/** Provider gateway hosts routed via host TLS broker (never reachable via generic CONNECT). */
export const M1_GATEWAY_HOSTS: ReadonlyArray<string> = CONTAINER_DEFAULT_GATEWAY_HOSTS;
const DELETED_ROW_RETENTION = Duration.days(30);
export const RECENT_OPERATIONS_MAX = 32;
export const RECENT_OPERATIONS_TTL_MS = 5 * 60_000;
const RECENT_OPERATIONS_MAX_THREADS = 256;
const OPERATION_RECEIPT_RETENTION = Duration.hours(24);
const OPERATION_RECEIPT_MAX_PER_THREAD = 256;
const DELETE_CONFIRMATION_TTL_MS = 15 * 60_000;
const DELETE_CONFIRMATION_MAX = 256;

export const computeContainerConfigDigest = (input: {
  readonly image: string;
  readonly limits: {
    readonly cpuCores: number;
    readonly memoryGb: number;
    readonly pidsLimit: number;
  };
  readonly sharedFolders: ReadonlyArray<{ readonly path: string; readonly mode: string }>;
}): string => {
  const folders = [...input.sharedFolders]
    .map((folder) => `${folder.path}\u0000${folder.mode}`)
    .toSorted();
  const payload = [
    "v2",
    `image=${input.image}`,
    `cpuCores=${input.limits.cpuCores}`,
    `memoryGb=${input.limits.memoryGb}`,
    `pidsLimit=${input.limits.pidsLimit}`,
    ...folders.map((entry) => `folder=${entry}`),
  ].join("\n");
  return NodeCrypto.createHash("sha256").update(payload).digest("hex");
};

export interface RegisterContainerThreadInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly projectRootPath: string;
  readonly worktreePath: string | null | undefined;
  readonly image?: string | undefined;
}

export interface RegisterVolumeThreadInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly projectRootPath: string;
  readonly baseRef: string;
  readonly threadBranch?: string | null | undefined;
  readonly image?: string | undefined;
}

const retentionDurationFor = (policy: ContainerArchivedRetention): Duration.Duration | null => {
  switch (policy) {
    case "keep":
      return null;
    case "30d":
      return Duration.days(30);
    case "90d":
      return Duration.days(90);
  }
};

const safeDockerVolumeNames = (
  candidates: ReadonlyArray<string | null | undefined>,
): ReadonlyArray<string> => {
  const seen = new Set<string>();
  const out: Array<string> = [];
  for (const name of candidates) {
    if (name === null || name === undefined) continue;
    const trimmed = name.trim();
    if (trimmed.length === 0 || trimmed.includes("/") || trimmed.includes("\\")) continue;
    if (seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push(trimmed);
  }
  return out;
};

export interface RunningContainerHandle {
  readonly record: ContainerRecord;
  readonly harnessUser: string;
  readonly bridgeUser: string;
  readonly dockerEndpoint: string;
  readonly brokerBin: string;
}

/**
 * Pure bounded ring buffer for per-thread container operations (cap 32, 5-minute TTL on settled
 * entries; pending entries stay retained while running).
 */
export class RecentOperationsBuffer {
  private readonly entriesByThread = new Map<string, Array<ContainerOperationRecord>>();

  private prune(
    list: Array<ContainerOperationRecord>,
    nowMs: number,
  ): Array<ContainerOperationRecord> {
    const pending: Array<ContainerOperationRecord> = [];
    const settled: Array<ContainerOperationRecord> = [];
    for (const entry of list) {
      if (entry.status === "pending") {
        pending.push(entry);
        continue;
      }
      const updatedMs = Date.parse(entry.updatedAt);
      if (Number.isNaN(updatedMs) || nowMs - updatedMs <= RECENT_OPERATIONS_TTL_MS) {
        settled.push(entry);
      }
    }
    // Never evict pending operations; cap only settled operations to RECENT_OPERATIONS_MAX.
    while (settled.length > RECENT_OPERATIONS_MAX) {
      settled.shift();
    }
    return [...pending, ...settled];
  }

  private evictStaleThreads(nowMs: number): void {
    if (this.entriesByThread.size < RECENT_OPERATIONS_MAX_THREADS) return;
    for (const [key, list] of this.entriesByThread) {
      const pruned = this.prune(list, nowMs);
      if (pruned.length === 0) {
        this.entriesByThread.delete(key);
      } else {
        this.entriesByThread.set(key, pruned);
      }
    }
    if (this.entriesByThread.size < RECENT_OPERATIONS_MAX_THREADS) return;
    for (const [key, list] of this.entriesByThread) {
      if (this.entriesByThread.size < RECENT_OPERATIONS_MAX_THREADS) break;
      if (list.every((entry) => entry.status !== "pending")) {
        this.entriesByThread.delete(key);
      }
    }
  }

  find(threadId: string, commandId: CommandId, nowMs?: number): ContainerOperationRecord | null {
    const current = this.entriesByThread.get(threadId);
    if (current === undefined) return null;
    const list = nowMs === undefined ? current : this.prune(current, nowMs);
    if (nowMs !== undefined) {
      if (list.length === 0) {
        this.entriesByThread.delete(threadId);
        return null;
      }
      this.entriesByThread.set(threadId, list);
    }
    return list.find((entry) => entry.commandId === commandId) ?? null;
  }

  recordPending(
    threadId: string,
    input: {
      readonly commandId: CommandId;
      readonly kind: ContainerOperationKind;
      readonly updatedAt: string;
      readonly grantId?: string | undefined;
    },
    nowMs: number,
  ): ContainerOperationRecord {
    this.evictStaleThreads(nowMs);
    const record: ContainerOperationRecord = {
      commandId: input.commandId,
      kind: input.kind,
      status: "pending",
      updatedAt: input.updatedAt,
      ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
    };
    const current = this.entriesByThread.get(threadId) ?? [];
    const existingIdx = current.findIndex((entry) => entry.commandId === input.commandId);
    if (existingIdx >= 0) {
      current[existingIdx] = record;
    } else {
      current.push(record);
    }
    this.entriesByThread.set(threadId, this.prune(current, nowMs));
    return record;
  }

  settle(
    threadId: string,
    input: {
      readonly commandId: CommandId;
      readonly kind: ContainerOperationKind;
      readonly ok: boolean;
      readonly updatedAt: string;
      readonly error?: string | undefined;
      readonly grantId?: string | undefined;
    },
    nowMs: number,
  ): ContainerOperationRecord {
    const record: ContainerOperationRecord = {
      commandId: input.commandId,
      kind: input.kind,
      status: input.ok ? "succeeded" : "failed",
      updatedAt: input.updatedAt,
      ...(input.error === undefined ? {} : { error: input.error }),
      ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
    };
    const current = this.entriesByThread.get(threadId) ?? [];
    const existingIdx = current.findIndex((entry) => entry.commandId === input.commandId);
    if (existingIdx >= 0) {
      current[existingIdx] = record;
    } else {
      current.push(record);
    }
    this.entriesByThread.set(threadId, this.prune(current, nowMs));
    return record;
  }

  list(threadId: string, nowMs?: number): ReadonlyArray<ContainerOperationRecord> {
    const current = this.entriesByThread.get(threadId);
    if (current === undefined) return [];
    if (nowMs === undefined) return [...current];
    const pruned = this.prune(current, nowMs);
    if (pruned.length === 0) {
      this.entriesByThread.delete(threadId);
      return [];
    }
    this.entriesByThread.set(threadId, pruned);
    return [...pruned];
  }
}

const sameContainerPolicy = Schema.toEquivalence(ContainerPolicy);

const sameStringList = (a: ReadonlyArray<string>, b: ReadonlyArray<string>): boolean =>
  a.length === b.length && a.every((v, i) => v === b[i]);

const sameSharedFolderRules = (
  a: ReadonlyArray<ContainerSharedFolderRule>,
  b: ReadonlyArray<ContainerSharedFolderRule>,
): boolean =>
  a.length === b.length && a.every((v, i) => v.path === b[i]?.path && v.mode === b[i]?.mode);

const sameModelAccountApprovals = (
  a: ReadonlyArray<{
    readonly accountId: string;
    readonly endpointFingerprint: string;
    readonly approvedAt: string;
  }>,
  b: ReadonlyArray<{
    readonly accountId: string;
    readonly endpointFingerprint: string;
    readonly approvedAt: string;
  }>,
): boolean =>
  a.length === b.length &&
  a.every(
    (v, i) =>
      v.accountId === b[i]?.accountId &&
      v.endpointFingerprint === b[i]?.endpointFingerprint &&
      v.approvedAt === b[i]?.approvedAt,
  );

const parseUrlHostname = (rawUrl: string): string | null => {
  try {
    const host = new URL(rawUrl).hostname.toLowerCase();
    return host.length > 0 ? host : null;
  } catch {
    return null;
  }
};

const sameProjectPolicy = (
  a: ContainerPolicy["projects"][ProjectId] | undefined,
  b: ContainerPolicy["projects"][ProjectId] | undefined,
): boolean => {
  if (a === b) return true;
  if (a === undefined || b === undefined) return false;
  return (
    a.defaultExecutionTarget === b.defaultExecutionTarget &&
    a.workspaceMode === b.workspaceMode &&
    a.sitesPreset === b.sitesPreset &&
    a.image === b.image &&
    sameStringList(a.allowedSites, b.allowedSites) &&
    sameSharedFolderRules(a.sharedFolders, b.sharedFolders) &&
    sameModelAccountApprovals(a.modelAccounts ?? [], b.modelAccounts ?? [])
  );
};

export const NO_WORKSPACE_DATA_DIGEST = "no_workspace_data:v1";

export interface ValidatedDeleteConfirmationEntry {
  readonly contentDigest: string | null;
  readonly requiresForce: boolean;
}

const hasNoOwnedVolumes = (
  record: ContainerRecord,
  meta: ContainerStore.ContainerRuntimeMeta | null,
): boolean =>
  record.containerId === null &&
  record.homeVolume === null &&
  record.gitdirVolume === null &&
  (meta?.claudeVolume ?? null) === null &&
  (meta?.codexVolume ?? null) === null &&
  (meta?.opencodeVolume ?? null) === null &&
  (meta?.antigravityVolume ?? null) === null &&
  (meta?.workspaceVolume ?? null) === null;

const hasNoVolumeWorkspaceData = (
  record: ContainerRecord,
  meta: ContainerStore.ContainerRuntimeMeta | null,
): boolean =>
  hasNoOwnedVolumes(record, meta) ||
  (meta?.workContainerAdmitted !== true &&
    record.containerId === null &&
    (meta?.workspaceSeededAt ?? null) === null);

interface IssuedDeleteConfirmation {
  readonly scope: "thread" | "project";
  readonly targetId: string;
  readonly confirmation: ContainerDeleteConfirmation;
  readonly expiresAtMs: number;
}

export interface PreparedConnectionApproval {
  readonly requestId: RuntimeRequestId;
  readonly threadId: ThreadId;
  readonly answer: ContainerApprovalAnswer;
  readonly grantRow: ContainerStore.ContainerC2CGrantRow | null;
  readonly denialWindowCutoffIso: string | null;
}

export interface ConnectionApprovalHandler {
  /** Validates port/TTL/endpoints and resolves peer metadata BEFORE taking the project approval lock (Rule #3). */
  readonly prepare: (input: {
    readonly requestId: RuntimeRequestId;
    readonly threadId: ThreadId;
    readonly detail: Extract<ContainerApprovalDetail, { readonly _tag: "connection" }>;
    readonly answer: ContainerApprovalAnswer;
  }) => Effect.Effect<PreparedConnectionApproval, ContainerError>;
  /** Persists the approved grant BEFORE EventSink settlement; returns the persisted grantId if created. */
  readonly commit: (
    prepared: PreparedConnectionApproval,
  ) => Effect.Effect<{ readonly grantId: string | null }, ContainerError>;
  /** Compensates/revokes a persisted grant if EventSink settlement subsequently fails. */
  readonly compensate: (input: {
    readonly requestId: RuntimeRequestId;
    readonly grantId: string;
  }) => Effect.Effect<void>;
  /** Invoked strictly AFTER EventSink settlement succeeds so reconciliation never races settlement. */
  readonly onSettled?: (input: {
    readonly requestId: RuntimeRequestId;
    readonly grantId: string | null;
  }) => Effect.Effect<void>;
}

export class ContainerReconciler extends Context.Service<
  ContainerReconciler,
  {
    /** Durably records or binds a thread worktree as a confined container thread (refusing Workspace: Local). */
    readonly registerContainerThread: (
      input: RegisterContainerThreadInput,
    ) => Effect.Effect<ContainerRecord, ContainerConfinementError>;
    /** Durably records and seeds an Inside Docker (`workspace_mode = 'volume'`) container thread with zero Host project binds. */
    readonly registerVolumeThread: (
      input: RegisterVolumeThreadInput,
    ) => Effect.Effect<
      ContainerRecord,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Alias for Phase 2 launch binding: binds worktreePath and arms ContainerSpawnGuard. */
    readonly bindWorktree: (
      input: RegisterContainerThreadInput,
    ) => Effect.Effect<ContainerRecord, ContainerConfinementError>;
    /** Ensures the container exists, is running, and has a healthy dual-lane broker attached. */
    readonly ensureRunning: (
      threadId: ThreadId,
    ) => Effect.Effect<
      RunningContainerHandle,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Reconciles a thread toward a requested desired state (used by the dedicated containers lane). */
    readonly reconcileDesiredState: (
      threadId: ThreadId,
      desiredState: ContainerDesiredState,
      options?: { readonly expectedDesiredRevision?: number },
    ) => Effect.Effect<void>;
    /** Settle: records desired_state=stopped immediately, detaches broker, and stops container. */
    readonly stopForSettle: (threadId: ThreadId) => Effect.Effect<void>;
    /** Archive: records desired_state=absent immediately, removes container, keeps home + gitdir (A2). */
    readonly archiveThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Unarchive: marks desired_state=running and reconciles fresh container over kept volumes. */
    readonly unarchiveThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Rebuild: increments generation, replaces container cleanly, keeps `/noli/home` + `/noli/gitdir`. */
    readonly rebuildThread: (
      threadId: ThreadId,
      options?: { readonly clearHome?: boolean },
    ) => Effect.Effect<
      RunningContainerHandle,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /**
     * Delete: durably records terminal delete intent (including persisted `force_delete`), inspects
     * and auto-imports unimported commits unless forced, sets `delete_blocked_reason` (projecting
     * wire `delete_pending_import`) if import fails, and removes container/volumes once safe.
     */
    readonly deleteThread: (
      threadId: ThreadId,
      options?: {
        readonly force?: boolean;
        readonly expectedDesiredRevision?: number;
        readonly expectedContentDigest?: string | null;
      },
    ) => Effect.Effect<
      void,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /**
     * Launch-abort cleanup before release (F5): removes any started container (failing loudly on
     * error), removes the confined worktree via permit-scoped `ContainerWorktreeRemoval`, and
     * resets placeholder binding WITHOUT tombstoning `desired_state = 'deleted'`.
     */
    readonly abortLaunchWorktree: (input: {
      readonly threadId: ThreadId;
      readonly worktreePath: string;
      readonly projectRootPath: string;
    }) => Effect.Effect<
      void,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Reconciles rows left with `desired_state != actual_state` against their latest persisted intent. */
    readonly reconcilePending: (options?: {
      readonly recordLegacyExecutionTarget?: (threadId: ThreadId) => Effect.Effect<void>;
    }) => Effect.Effect<void>;
    /** Pushes updated effective egress policy live to the broker so revoked connections close immediately. */
    readonly syncEgressPolicy: (threadId: ThreadId) => Effect.Effect<void, ContainerError>;
    /** Machine-level container engine readiness with retained delete count. */
    readonly getEngineStatus: () => Effect.Effect<ContainerEngineStatus>;
    /** User-triggered engine re-probe and pending reconciliation kick. */
    readonly retryEngine: () => Effect.Effect<ContainerEngineStatus>;
    readonly subscribeEngineStatus: () => Stream.Stream<ContainerEngineStatus>;
    readonly subscribeState: (
      threadId: ThreadId,
    ) => Stream.Stream<ContainerStateEvent, ContainerError>;
    readonly subscribeStats: (
      threadId: ThreadId,
    ) => Stream.Stream<ContainerStatsEvent, ContainerError>;
    readonly subscribeLogs: (
      input: ContainerSubscribeLogsInput,
    ) => Stream.Stream<ContainerLogEvent, ContainerError>;
    readonly listBlocked: (
      input: ContainerListBlockedInput,
    ) => Effect.Effect<ContainerListBlockedResult, ContainerError>;
    /** Rule #1 acceptance-first RPC mutations (keyed by commandId, reconciled via recentOperations). */
    readonly requestRestart: (
      input: ContainerRestartInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly requestRebuild: (
      input: ContainerRebuildInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly requestImportCommits: (
      input: ContainerImportCommitsInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly requestGrantSite: (
      input: ContainerGrantSiteInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly requestRevokeGrant: (
      input: ContainerRevokeGrantInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly answerApproval: (
      input: ContainerAnswerApprovalInput,
    ) => Effect.Effect<void, ContainerError>;
    /** Cascade-aware deletion previews returning opaque server-issued confirmation tokens. */
    readonly previewThreadDeletion: (input: {
      readonly threadId: ThreadId;
      readonly cascadeIds?: ReadonlyArray<ThreadId>;
      readonly titlesById?: ReadonlyMap<ThreadId, string>;
      readonly machineLabel: string;
    }) => Effect.Effect<ContainerThreadDeletionPreviewResult, ContainerError>;
    readonly previewProjectDeletion: (input: {
      readonly projectId: ProjectId;
      readonly titlesById?: ReadonlyMap<ThreadId, string>;
      readonly machineLabel: string;
    }) => Effect.Effect<ContainerProjectDeletionPreviewResult, ContainerError>;
    /** Fast local server validation of an opaque delete confirmation token (zero Docker I/O). Returns server-issued content digests & per-thread force requirements. */
    readonly validateDeleteConfirmation: (input: {
      readonly scope: "thread" | "project";
      readonly targetId: string;
      readonly affectedThreadIds: ReadonlyArray<ThreadId>;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly activeRunThreadIds: ReadonlySet<ThreadId>;
    }) => Effect.Effect<
      ReadonlyMap<ThreadId, ValidatedDeleteConfirmationEntry>,
      ContainerDeleteConfirmationStaleError
    >;
    /** Per-child revalidation under a thread deletion lock during project deletion. */
    readonly revalidateChildForceDelete: (input: {
      readonly projectId: ProjectId;
      readonly threadId: ThreadId;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly hasActiveRun: boolean;
    }) => Effect.Effect<
      ValidatedDeleteConfirmationEntry | null,
      ContainerDeleteConfirmationStaleError
    >;
    readonly listPendingCleanups: () => Effect.Effect<ContainerPendingCleanupsResult>;
    readonly importAndPurgeDeleted: (
      input: ContainerImportAndPurgeDeletedInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    readonly forkToContainer: (
      input: ContainerForkToContainerInput,
    ) => Effect.Effect<ContainerForkAccepted, ContainerError>;
    readonly prepareHostFork: (
      input: ContainerPrepareHostForkInput,
    ) => Effect.Effect<ContainerHostForkReview, ContainerError>;
    readonly forkToHost: (
      input: ContainerForkToHostInput,
    ) => Effect.Effect<ContainerForkAccepted, ContainerError>;
    readonly releaseHeldFiles: (
      input: ContainerReleaseHeldFilesInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    /** Registers a synchronous lifecycle hook invoked on stop/rebuild/import/delete. */
    readonly registerLifecycleListener: (
      listener: (
        threadId: ThreadId,
        reason: "stop" | "rebuild" | "import" | "delete",
      ) => Effect.Effect<void>,
    ) => () => void;
    /** Registers the handler invoked when a `"connection"` container approval is answered. */
    readonly registerConnectionApprovalHandler?: (handler: ConnectionApprovalHandler) => () => void;
    /** Emits a lightweight push update for C2C connection or editor lease changes on a thread. */
    readonly notifyConnectionsChanged?: (threadId: ThreadId) => Effect.Effect<void>;
    readonly notifyEditorChanged?: (threadId: ThreadId) => Effect.Effect<void>;
    /** Emits shell container status updates only on actualState / engineIssue / taintReason transitions. */
    readonly subscribeShellStatusUpdates?: () => Stream.Stream<{
      readonly threadId: ThreadId;
      readonly containerStatus: ContainerShellStatus;
    }>;
    /** Scoped PubSub subscription for shell container status updates (subscribe before loading snapshots). */
    readonly subscribeShellStatusChanges?: Effect.Effect<
      PubSub.Subscription<{
        readonly threadId: ThreadId;
        readonly containerStatus: ContainerShellStatus;
      }>,
      never,
      Scope.Scope
    >;
    /** Snapshot of bounded recent operations for a thread. */
    readonly recentOperations: (threadId: ThreadId) => ReadonlyArray<ContainerOperationRecord>;
  }
>()("noli/containers/ContainerReconciler") {}

const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
const errorDetail = (err: { readonly message: string }): string => err.message;
const isTerminalDeleted = (record: ContainerRecord): boolean =>
  record.desiredState === "deleted" || record.actualState === "deleted";

interface ActiveSingleFlight {
  readonly done: Deferred.Deferred<void>;
}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const paths = yield* ContainerPaths.ContainerPaths;
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const projectionStore = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const eventSink = yield* Effect.serviceOption(EventSink.EventSinkV2);
  const idAllocator = yield* Effect.serviceOption(IdAllocator.IdAllocatorV2);
  const spawner = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
  const overlays = yield* Effect.serviceOption(ContainerOverlays.ContainerOverlays);
  const inputs = yield* Effect.serviceOption(ContainerInputs.ContainerInputs);
  const gitAuthz = yield* Effect.serviceOption(ContainerGitAuthz.ContainerGitAuthz);
  const approvals = yield* Effect.serviceOption(ContainerApprovals.ContainerApprovals);
  const engineWatch = yield* Effect.serviceOption(ContainerEngineWatch.ContainerEngineWatch);
  const containerPreviews = yield* Effect.serviceOption(ContainerPreviews.ContainerPreviews);
  const hostFork = yield* Effect.serviceOption(ContainerHostFork.ContainerHostFork);
  const hostForkDispatcher = yield* Effect.serviceOption(
    ContainerHostFork.ContainerHostForkDispatcher,
  );
  const modelGateway = yield* Effect.serviceOption(ContainerModelGateway.ContainerModelGateway);
  const workspaceSeed = yield* Effect.serviceOption(ContainerWorkspaceSeed.ContainerWorkspaceSeed);
  const workspaceInspection = yield* Effect.serviceOption(
    ContainerWorkspaceInspection.ContainerWorkspaceInspection,
  );
  const retentionWake = yield* Queue.sliding<void>(1);
  const wakeRetentionWorker = (): Effect.Effect<void> =>
    Queue.offer(retentionWake, undefined).pipe(Effect.asVoid);

  const overlayOmittedByThread = new Map<string, ReadonlyArray<ContainerOmittedItem>>();
  const threadGitHosts = new Map<string, ReadonlySet<string>>();
  const blockedWatchFibers = new Map<string, Fiber.Fiber<void, never>>();

  // Single-flight coordinator per thread: never holds an Effect Semaphore across slow Docker calls
  // (Rule #3). Acquisition and cleanup are uninterruptible so an interrupted waiter can never leak
  // a stuck Deferred in `activeFlights`.
  const activeFlights = new Map<string, ActiveSingleFlight>();
  const runSingleFlight = Effect.fnUntraced(function* <A, E, R>(
    threadId: string,
    effect: Effect.Effect<A, E, R>,
  ) {
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        while (true) {
          const existing = activeFlights.get(threadId);
          if (existing === undefined) break;
          yield* restore(Deferred.await(existing.done));
        }
        const done = yield* Deferred.make<void>();
        activeFlights.set(threadId, { done });
        return yield* restore(effect).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              if (activeFlights.get(threadId)?.done === done) {
                activeFlights.delete(threadId);
              }
              yield* Deferred.succeed(done, undefined);
            }),
          ),
        );
      }),
    );
  });

  const defaultImage = env.NOLI_CONTAINER_IMAGE?.trim() || ContainerRuntime.DEFAULT_CONTAINER_IMAGE;
  const recentOps = new RecentOperationsBuffer();
  const pendingRestartByThread = new Set<string>();
  const deleteTokens = new Map<string, IssuedDeleteConfirmation>();
  const blockedHighWaterByThread = new Map<
    string,
    { generation: number; counts: Map<string, number>; overflow: number }
  >();
  const lifecycleListeners = new Set<
    (threadId: ThreadId, reason: "stop" | "rebuild" | "import" | "delete") => Effect.Effect<void>
  >();
  let connectionApprovalHandler: ConnectionApprovalHandler | null = null;
  const registerConnectionApprovalHandler = (handler: ConnectionApprovalHandler): (() => void) => {
    connectionApprovalHandler = handler;
    return () => {
      if (connectionApprovalHandler === handler) connectionApprovalHandler = null;
    };
  };
  const shellStatusPubSub = yield* PubSub.unbounded<{
    readonly threadId: ThreadId;
    readonly containerStatus: ContainerShellStatus;
  }>();
  const lastShellStatusByThread = new Map<string, string>();
  let lastKnownEngineIssue: ContainerEngineIssueKind | null = null;
  const emitShellStatusIfChanged = (
    threadId: ThreadId,
    containerStatus: ContainerShellStatus,
  ): Effect.Effect<void> => {
    const key = `${containerStatus.actualState}|${containerStatus.engineIssue ?? ""}|${containerStatus.taintReason ?? ""}`;
    if (lastShellStatusByThread.get(threadId) === key) {
      if (containerStatus.actualState === "deleted") {
        lastShellStatusByThread.delete(threadId);
      }
      return Effect.void;
    }
    if (containerStatus.actualState === "deleted") {
      lastShellStatusByThread.delete(threadId);
    } else {
      lastShellStatusByThread.set(threadId, key);
    }
    return PubSub.publish(shellStatusPubSub, { threadId, containerStatus }).pipe(Effect.asVoid);
  };
  const registerLifecycleListener = (
    listener: (
      threadId: ThreadId,
      reason: "stop" | "rebuild" | "import" | "delete",
    ) => Effect.Effect<void>,
  ): (() => void) => {
    lifecycleListeners.add(listener);
    return () => {
      lifecycleListeners.delete(listener);
    };
  };
  const notifyLifecycleListeners = (
    threadId: ThreadId,
    reason: "stop" | "rebuild" | "import" | "delete",
  ): Effect.Effect<void> =>
    Effect.forEach(
      [...lifecycleListeners],
      (listener) => listener(threadId, reason).pipe(Effect.ignoreCause),
      { discard: true },
    );

  const resolveGitHostsForRecord = Effect.fnUntraced(function* (
    record: Pick<ContainerRecord, "threadId" | "projectRootPath">,
  ): Effect.fn.Return<ReadonlySet<string>> {
    const cached = threadGitHosts.get(record.threadId);
    if (cached !== undefined) return cached;
    if (record.projectRootPath === null) return new Set<string>();
    const remotes = yield* git
      .readHostRemotes(record.projectRootPath)
      .pipe(Effect.orElseSucceed(() => []));
    const hostSet = new Set(remotes.map((r) => r.host.toLowerCase()));
    if (hostSet.size > 0) {
      threadGitHosts.set(record.threadId, hostSet);
    }
    return hostSet;
  });

  const isThreadActiveForRestart = Effect.fnUntraced(function* (threadId: ThreadId) {
    if (hasActiveContainerTerminal(threadId)) return true;
    if (Option.isNone(projectionStore)) return false;
    return yield* projectionStore.value.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.map(({ runs }) =>
        runs.some(
          (run) =>
            run.completedAt === null &&
            (run.status === "preparing" ||
              run.status === "queued" ||
              run.status === "starting" ||
              run.status === "running" ||
              run.status === "waiting"),
        ),
      ),
      // Treat run-state read errors as active so an uncertain lookup never kills a live turn.
      Effect.orElseSucceed(() => true),
    );
  });

  const statePubSub = yield* PubSub.unbounded<{
    readonly threadId: ThreadId;
    readonly event: ContainerStateEvent;
  }>();
  const engineStatusPubSub = yield* PubSub.unbounded<ContainerEngineStatus>();
  const bgScope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(bgScope, Exit.void));

  // Fire-and-ignore preview teardown: `startImmediately: true` wakes every watcher Deferred
  // synchronously before any broker unbind I/O runs in bgScope (Rule #3).
  const closeThreadPreviews = (threadId: ThreadId): Effect.Effect<void> =>
    Option.isSome(containerPreviews)
      ? containerPreviews.value
          .closeThread(threadId)
          .pipe(
            Effect.ignoreCause,
            Effect.forkIn(bgScope, { startImmediately: true }),
            Effect.asVoid,
          )
      : Effect.void;

  const isPrivateOrNonAllowableHost = (rawHost: string): boolean => {
    const host = rawHost.trim().toLowerCase();
    if (
      host.length === 0 ||
      !host.includes(".") ||
      host === "localhost" ||
      host.endsWith(".local") ||
      host.endsWith(".localhost") ||
      host.endsWith(".internal") ||
      /^\d{1,3}(?:\.\d{1,3}){3}$/.test(host) ||
      host.includes(":")
    ) {
      return true;
    }
    return false;
  };

  const classifyBlockedRow = (
    threadId: ThreadId,
    row: ContainerStore.ContainerBlockedHitRow,
    gitHosts?: ReadonlySet<string>,
  ): ContainerBlockedEntry => {
    const host = row.host.trim().toLowerCase();
    const effectiveGitHosts = gitHosts ?? threadGitHosts.get(threadId);
    const isGatewayOnly =
      CONTAINER_DEFAULT_GATEWAY_HOSTS.includes(host) ||
      (effectiveGitHosts?.has(host) ?? false) ||
      row.reason === "gateway_only";
    const isPrivateIp =
      !isGatewayOnly &&
      (row.reason === "private_ip" ||
        row.reason === "policy_private_ip" ||
        isPrivateOrNonAllowableHost(host));
    return {
      id: `${host}:${row.port}`,
      hostPort: `${host}:${row.port}`,
      count: Math.max(1, row.count),
      lastSeenAt: row.lastSeenAt,
      allowable: !isGatewayOnly && !isPrivateIp,
      denyReason: isGatewayOnly ? "gateway_only" : isPrivateIp ? "policy_private_ip" : null,
    };
  };

  const stopBlockedWatcher = (threadId: string): Effect.Effect<void> => {
    const existing = blockedWatchFibers.get(threadId);
    if (existing === undefined) return Effect.void;
    blockedWatchFibers.delete(threadId);
    return Fiber.interrupt(existing).pipe(Effect.asVoid);
  };

  const startBlockedWatcher = Effect.fnUntraced(function* (
    threadId: ThreadId,
    generation: number,
    isReattach: boolean,
  ) {
    yield* stopBlockedWatcher(threadId);
    let state = blockedHighWaterByThread.get(threadId);
    // Reset in-memory counters whenever a fresh broker attachment starts (new container or stop->start).
    const hadInMemoryStateForGeneration =
      isReattach && state !== undefined && state.generation === generation;
    if (!hadInMemoryStateForGeneration) {
      state = { generation, counts: new Map<string, number>(), overflow: 0 };
      blockedHighWaterByThread.set(threadId, state);
    }
    // On server-restart re-attach to an already-running container, reconcile the first broker
    // snapshot against persisted counts so cumulative broker counters are never double-counted.
    let needsDbReconcileOnSnapshot = isReattach && !hadInMemoryStateForGeneration;
    const hw = state!;
    const fiber = yield* broker.watchBlocked({ threadId, generation }).pipe(
      Stream.runForEach((event) =>
        Effect.gen(function* () {
          // Broker Addendum #11: `ok` is sent on snapshots and omitted on live `"update"` frames.
          if (event.ok === false) return;
          if (event.generation !== undefined && event.generation !== generation) return;
          const isDbReconciledSnapshot = event.type === "snapshot" && needsDbReconcileOnSnapshot;
          let persistedCounts: Map<string, number> | null = null;
          if (isDbReconciledSnapshot) {
            needsDbReconcileOnSnapshot = false;
            const persisted = yield* store
              .listBlockedHits({ threadId, cursor: null, limit: 200 })
              .pipe(
                Effect.orElseSucceed(() => ({ rows: [], total: 0, overflow: 0, nextCursor: null })),
              );
            persistedCounts = new Map<string, number>();
            for (const row of persisted.rows) {
              const key = `${row.host.toLowerCase()}:${row.port}:${row.reason || "policy_denied"}`;
              persistedCounts.set(key, Math.max(persistedCounts.get(key) ?? 0, row.count));
            }
            hw.overflow = Math.max(hw.overflow, persisted.overflow);
          }

          const nextSnapshotCounts = isDbReconciledSnapshot ? new Map<string, number>() : null;
          const deltas: Array<ContainerStore.ContainerBlockedHitInput> = [];
          for (const entry of event.entries ?? []) {
            const host = entry.host.trim().toLowerCase();
            if (host.length === 0) continue;
            const reason = entry.reason || "policy_denied";
            const key = `${host}:${entry.port}:${reason}`;
            const prev = isDbReconciledSnapshot ? persistedCounts?.get(key) : hw.counts.get(key);
            // On a DB-reconciled re-attach snapshot, persisted counts span prior generations, so
            // entry.count < prev is NOT an eviction reset. For live updates, a drop means eviction.
            const delta = isDbReconciledSnapshot
              ? prev === undefined
                ? entry.count
                : Math.max(0, entry.count - prev)
              : prev === undefined
                ? entry.count
                : entry.count > prev
                  ? entry.count - prev
                  : entry.count < prev
                    ? entry.count
                    : 0;
            if (nextSnapshotCounts !== null) {
              nextSnapshotCounts.set(key, entry.count);
            } else {
              hw.counts.set(key, entry.count);
            }
            if (delta <= 0) continue;
            deltas.push({
              host,
              port: entry.port,
              reason,
              countDelta: delta,
              lastSeenAt: entry.last_at || (yield* nowIso),
            });
          }
          if (nextSnapshotCounts !== null) {
            // Retain only current-generation broker entries so prior-generation DB rows absent
            // from the snapshot cannot suppress future live hits.
            hw.counts.clear();
            for (const [key, count] of nextSnapshotCounts) {
              hw.counts.set(key, count);
            }
          }
          const nextOverflow = event.overflow ?? 0;
          const overflowDelta = isDbReconciledSnapshot
            ? Math.max(0, nextOverflow - hw.overflow)
            : nextOverflow > hw.overflow
              ? nextOverflow - hw.overflow
              : nextOverflow < hw.overflow
                ? nextOverflow
                : 0;
          hw.overflow = nextOverflow;
          if (deltas.length === 0 && overflowDelta === 0) return;
          const updated = yield* store.upsertBlockedHits({
            threadId,
            hits: deltas,
            extraOverflow: overflowDelta,
          });
          const blockedAddedOrUpdated = deltas.map((d) =>
            classifyBlockedRow(threadId, {
              threadId,
              host: d.host,
              port: d.port,
              reason: d.reason,
              count: hw.counts.get(`${d.host}:${d.port}:${d.reason}`) ?? d.countDelta,
              lastSeenAt: d.lastSeenAt,
            }),
          );
          yield* publishThreadUpdate(threadId, {
            type: "update",
            blockedAddedOrUpdated,
            blockedTotal: updated.total,
          });
        }),
      ),
      Effect.ignoreCause,
      Effect.ensuring(
        Effect.sync(() => {
          if (blockedWatchFibers.get(threadId) === fiber) {
            blockedWatchFibers.delete(threadId);
          }
        }),
      ),
      Effect.forkIn(bgScope),
    );
    blockedWatchFibers.set(threadId, fiber);
  });

  const prepareGitContextForThread = Effect.fnUntraced(function* (
    record: ContainerRecord,
    generation: number,
  ) {
    if (Option.isNone(gitAuthz) || record.projectRootPath === null) {
      return {
        gitHosts: [] as ReadonlyArray<string>,
        remotes: [] as ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>,
        gitConfigEnv: {} as Readonly<Record<string, string>>,
      };
    }
    const prepared = yield* gitAuthz.value
      .prepareForThread({
        threadId: record.threadId,
        generation,
        projectRootPath: record.projectRootPath,
      })
      .pipe(Effect.orElseSucceed(() => null));
    if (prepared === null) {
      return {
        gitHosts: [] as ReadonlyArray<string>,
        remotes: [] as ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>,
        gitConfigEnv: {} as Readonly<Record<string, string>>,
      };
    }
    threadGitHosts.set(record.threadId, new Set(prepared.gitHosts));
    yield* ingress.registerGitBinding(record.threadId, prepared.binding);
    return {
      gitHosts: prepared.gitHosts,
      remotes: prepared.remotes,
      gitConfigEnv: prepared.gitConfigEnv,
    };
  });

  const gatewayHostsForThread = Effect.fnUntraced(function* (
    threadId: ThreadId,
  ): Effect.fn.Return<ReadonlyArray<string>> {
    if (Option.isNone(modelGateway)) return CONTAINER_DEFAULT_GATEWAY_HOSTS;
    const binding = yield* modelGateway.value.getBinding(threadId);
    if (binding === null || binding.endpointKind !== "hosted_https") {
      return CONTAINER_DEFAULT_GATEWAY_HOSTS;
    }
    const host = parseUrlHostname(binding.upstreamBaseUrl);
    if (host === null || CONTAINER_DEFAULT_GATEWAY_HOSTS.includes(host)) {
      return CONTAINER_DEFAULT_GATEWAY_HOSTS;
    }
    return [...CONTAINER_DEFAULT_GATEWAY_HOSTS, host];
  });

  const subtractGatewayHosts = (
    allowedHosts: ReadonlyArray<string>,
    gitHosts: ReadonlyArray<string>,
    gatewayHosts: ReadonlyArray<string> = CONTAINER_DEFAULT_GATEWAY_HOSTS,
  ): ReadonlyArray<string> => {
    const blocked = new Set<string>([...gatewayHosts, ...gitHosts]);
    return allowedHosts.filter((host) => !blocked.has(host.toLowerCase()));
  };

  const buildBrokerAttachInput = (input: {
    readonly dockerEndpoint: string;
    readonly threadId: ThreadId;
    readonly containerId: string;
    readonly generation: number;
    readonly bridgeUser: string;
    readonly harnessUser: string;
    readonly antigravityVolume: string | null;
    readonly allowedHosts: ReadonlyArray<string>;
    readonly gatewayHosts: ReadonlyArray<string>;
    readonly gitHosts: ReadonlyArray<string>;
    readonly gitConfigEnv: Readonly<Record<string, string>>;
  }): ContainerBroker.BrokerAttachInput => {
    const restrictedEnv = ContainerBroker.buildRestrictedGitEnv(input.gitConfigEnv);
    const fsRoots =
      input.antigravityVolume !== null
        ? {
            ...ContainerBroker.DEFAULT_FS_ROOTS,
            [CONTAINER_ANTIGRAVITY_FS_ROOT]: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
          }
        : undefined;
    return {
      dockerEndpoint: input.dockerEndpoint,
      threadId: input.threadId,
      containerId: input.containerId,
      generation: input.generation,
      bridgeUser: input.bridgeUser,
      harnessUser: input.harnessUser,
      ...(fsRoots === undefined ? {} : { fsRoots }),
      allowedHosts: input.allowedHosts,
      gatewayHosts: input.gatewayHosts,
      gitHosts: input.gitHosts,
      ...(restrictedEnv.length === 0 ? {} : { restrictedEnv }),
    };
  };

  const clearHomeVolumesSafe = Effect.fnUntraced(function* (
    threadId: ThreadId,
    record: ContainerRecord,
  ) {
    const meta = yield* store.getRuntimeMeta(threadId);
    yield* store.updateState(threadId, {
      clearHomePending: true,
      updatedAt: yield* nowIso,
    });
    if (Option.isSome(approvals)) {
      yield* approvals.value.cancelForThread(threadId);
    }
    // Always detach/stop/remove any existing container before removing volumes to avoid 409 in-use.
    const latest = (yield* store.get(threadId)) ?? record;
    if (latest.containerId !== null) {
      yield* notifyLifecycleListeners(threadId, "rebuild");
      yield* stopBlockedWatcher(threadId);
      if (Option.isSome(gitAuthz)) {
        yield* gitAuthz.value.clearThreadTokens(threadId);
      }
      yield* broker.detach(threadId);
      yield* ingress.closeThread(threadId);
      yield* closeThreadPreviews(threadId);
      yield* runtime.stopContainer(latest.containerId, latest.engineId);
      yield* runtime.removeContainer(latest.containerId, latest.engineId);
      yield* store.updateState(threadId, {
        containerId: null,
        configDigest: null,
        actualState: "absent",
        updatedAt: yield* nowIso,
      });
    }
    const volumes = safeDockerVolumeNames([
      latest.homeVolume ?? ContainerRuntime.homeVolumeName(threadId),
      meta?.claudeVolume ?? ContainerRuntime.claudeVolumeName(threadId),
      meta?.codexVolume ?? ContainerRuntime.codexVolumeName(threadId),
      meta?.opencodeVolume ?? ContainerRuntime.opencodeVolumeName(threadId),
      meta?.antigravityVolume ??
        ((meta?.volumeLayout ?? 0) >= 4 ? ContainerRuntime.antigravityVolumeName(threadId) : null),
    ]);
    if (latest.engineId !== null) {
      yield* runtime.removeVolumes(volumes, latest.engineId);
    }
    yield* store.updateState(threadId, {
      clearHomePending: false,
      updatedAt: yield* nowIso,
    });
  });
  const projectApprovalLocks = new Map<
    ProjectId,
    { readonly semaphore: Semaphore.Semaphore; waiters: number }
  >();
  const inFlightApprovalRequests = new Set<string>();
  const inFlightApprovalFoldersByProject = new Map<ProjectId, Map<string, string>>();
  const inFlightApprovalSitesByProject = new Map<ProjectId, Map<string, string>>();
  const withProjectApprovalLock = <A, E, R>(
    projectId: ProjectId,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        let entry = projectApprovalLocks.get(projectId);
        if (entry === undefined) {
          entry = { semaphore: Semaphore.makeUnsafe(1), waiters: 0 };
          projectApprovalLocks.set(projectId, entry);
        }
        entry.waiters += 1;
        return entry;
      }),
      (entry) => entry.semaphore.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          entry.waiters -= 1;
          if (entry.waiters === 0 && projectApprovalLocks.get(projectId) === entry) {
            projectApprovalLocks.delete(projectId);
          }
        }),
    );

  const readServerSettings = Effect.fnUntraced(function* () {
    if (Option.isNone(serverSettings)) return DEFAULT_SERVER_SETTINGS;
    return yield* serverSettings.value.getSettings.pipe(
      Effect.orElseSucceed(() => DEFAULT_SERVER_SETTINGS),
    );
  });

  const resolveEffectiveForRecord = Effect.fnUntraced(function* (record: ContainerRecord) {
    const settings = yield* readServerSettings();
    const threadGrants = yield* store.listActiveThreadGrants(record.threadId);
    const gatewayHosts = yield* gatewayHostsForThread(record.threadId);
    const effective = resolveEffectiveContainerPolicy({
      policy: settings.containerPolicy,
      projectId: record.projectId,
      threadGrants,
      gatewayHosts,
    });
    const resolvedPrefs = resolveProjectSettings(settings, record.projectId).settings
      .containerPreferences;
    return { settings, effective, preferences: resolvedPrefs, gatewayHosts };
  });

  const publishThreadUpdate = (
    threadId: ThreadId,
    event: Extract<ContainerStateEvent, { readonly type: "update" }>,
  ) =>
    PubSub.publish(statePubSub, { threadId, event }).pipe(
      Effect.andThen(
        event.record !== undefined
          ? Effect.gen(function* () {
              const rec = event.record!;
              const engineIssue: ContainerEngineIssueKind | null =
                rec.actualState === "running" || rec.actualState === "deleted"
                  ? null
                  : ((yield* store.getRuntimeMeta(threadId).pipe(Effect.orElseSucceed(() => null)))
                      ?.waitReason ?? null);
              yield* emitShellStatusIfChanged(threadId, {
                actualState: rec.actualState,
                engineIssue,
                taintReason: rec.taintReason,
              });
            })
          : Effect.void,
      ),
      Effect.asVoid,
    );

  const publishEngineStatusNow = Effect.fnUntraced(function* () {
    const retained = yield* store.countRetainedDeletes();
    const status = yield* runtime.probeEngineStatus(retained);
    yield* PubSub.publish(engineStatusPubSub, status);
    const nextIssue: ContainerEngineIssueKind | null =
      status.status === "ready" ? null : status.status;
    if (nextIssue !== lastKnownEngineIssue) {
      lastKnownEngineIssue = nextIssue;
      const activeContainers = yield* store
        .listAllActiveContainers()
        .pipe(Effect.orElseSucceed(() => []));
      for (const rec of activeContainers) {
        if (rec.actualState === "running" || rec.actualState === "deleted") continue;
        const meta = yield* store
          .getRuntimeMeta(rec.threadId)
          .pipe(Effect.orElseSucceed(() => null));
        // Align with ProjectionStore snapshots: only parked waiting threads carry engineIssue;
        // idle stopped containers never display a phantom fault.
        const engineIssue: ContainerEngineIssueKind | null =
          meta?.waitReason != null ? (nextIssue ?? meta.waitReason) : null;
        yield* emitShellStatusIfChanged(rec.threadId, {
          actualState: rec.actualState,
          engineIssue,
          taintReason: rec.taintReason,
        });
      }
    }
    return status;
  });

  const issueDeleteConfirmation = Effect.fnUntraced(function* (
    scope: "thread" | "project",
    targetId: string,
    entries: ReadonlyArray<ContainerDeleteConfirmationEntry>,
  ) {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    for (const [token, issued] of deleteTokens) {
      if (issued.expiresAtMs <= nowMs) deleteTokens.delete(token);
    }
    while (deleteTokens.size >= DELETE_CONFIRMATION_MAX) {
      const oldest = deleteTokens.keys().next().value;
      if (oldest === undefined) break;
      deleteTokens.delete(oldest);
    }
    const token = NodeCrypto.randomBytes(24).toString("base64url");
    const confirmation: ContainerDeleteConfirmation = {
      token,
      previewedAt: DateTime.formatIso(now),
      entries: [...entries],
    };
    deleteTokens.set(token, {
      scope,
      targetId,
      confirmation,
      expiresAtMs: nowMs + DELETE_CONFIRMATION_TTL_MS,
    });
    return confirmation;
  });

  const registerContainerThread = Effect.fn("ContainerReconciler.registerContainerThread")(
    function* (input: RegisterContainerThreadInput) {
      const realWorktree = yield* ContainerGit.assertDedicatedWorktree(
        input.projectRootPath,
        input.worktreePath,
      );
      const existing = yield* store.get(input.threadId);
      const now = yield* nowIso;
      if (
        existing !== null &&
        existing.executionTarget === "container" &&
        existing.worktreePath === realWorktree &&
        !isTerminalDeleted(existing)
      ) {
        return existing;
      }
      const settings = yield* readServerSettings();
      const effectivePolicy = resolveEffectiveContainerPolicy({
        policy: settings.containerPolicy,
        projectId: input.projectId,
        threadGrants: [],
        gatewayHosts: CONTAINER_DEFAULT_GATEWAY_HOSTS,
      });
      const image = input.image ?? effectivePolicy.image ?? defaultImage;
      const record: ContainerRecord = {
        threadId: input.threadId,
        projectId: input.projectId,
        executionTarget: "container",
        workspaceMode: "bind_worktree",
        worktreePath: realWorktree,
        projectRootPath: input.projectRootPath,
        containerId: existing?.containerId ?? null,
        engineId: existing?.engineId ?? null,
        image,
        toolsVolume: existing?.toolsVolume ?? null,
        gitdirVolume: existing?.gitdirVolume ?? ContainerRuntime.gitdirVolumeName(input.threadId),
        homeVolume: existing?.homeVolume ?? ContainerRuntime.homeVolumeName(input.threadId),
        baseRef: existing?.baseRef ?? ContainerGit.hostBaseKeepRef(input.threadId),
        baseCommit: existing?.baseCommit ?? null,
        generation: existing?.generation ?? 1,
        revision: (existing?.revision ?? 0) + 1,
        desiredRevision: existing?.desiredRevision ?? 1,
        configDigest: existing?.configDigest ?? null,
        forceDelete: existing?.forceDelete ?? false,
        deleteBlockedReason: existing?.deleteBlockedReason ?? null,
        worktreeRemovedAt: null,
        desiredState: existing?.desiredState ?? "running",
        actualState: existing?.actualState ?? "absent",
        taintReason: existing?.taintReason ?? null,
        lastError: existing?.lastError ?? null,
        createdAt: existing?.createdAt ?? now,
        updatedAt: now,
      };
      const written = yield* store.upsert(record);
      if (!written) {
        return yield* new ContainerConfinementError({
          code: "container_still_present",
          reason: `Could not bind confined worktree for thread ${input.threadId} because its container row is already deleted.`,
        });
      }
      return (yield* store.get(input.threadId)) ?? record;
    },
  );

  const registerVolumeThread = Effect.fn("ContainerReconciler.registerVolumeThread")(function* (
    input: RegisterVolumeThreadInput,
  ) {
    if (Option.isNone(workspaceSeed)) {
      return yield* new ContainerOperationError({
        operation: "registerVolumeThread",
        detail:
          "ContainerWorkspaceSeed service is unavailable; cannot seed Inside Docker workspace.",
      });
    }
    const existing = yield* store.get(input.threadId);
    const existingMeta = existing !== null ? yield* store.getRuntimeMeta(input.threadId) : null;
    if (existing !== null && isTerminalDeleted(existing)) {
      return yield* new ContainerConfinementError({
        code: "container_still_present",
        reason: `Could not initialize Inside Docker workspace for thread ${input.threadId} because its container row is already deleted.`,
      });
    }
    if (
      existing !== null &&
      existing.workspaceMode !== "volume" &&
      !ContainerStore.isUnboundContainerPlaceholder(existing, existingMeta)
    ) {
      return yield* new ContainerConfinementError({
        code: "local_workspace_unsupported",
        reason: `Thread ${input.threadId} already uses workspace mode ${existing.workspaceMode} and cannot switch to Inside Docker volume mode.`,
      });
    }
    const settings = yield* readServerSettings();
    const effectivePolicy = resolveEffectiveContainerPolicy({
      policy: settings.containerPolicy,
      projectId: input.projectId,
      threadGrants: [],
      gatewayHosts: CONTAINER_DEFAULT_GATEWAY_HOSTS,
    });
    const image = input.image ?? effectivePolicy.image ?? defaultImage;
    const now = yield* nowIso;
    const workspaceVolume =
      existingMeta?.workspaceVolume ?? ContainerRuntime.workspaceVolumeName(input.threadId);
    const gitdirVolume =
      existing?.gitdirVolume ?? ContainerRuntime.gitdirVolumeName(input.threadId);
    const homeVolume = existing?.homeVolume ?? ContainerRuntime.homeVolumeName(input.threadId);
    const record: ContainerRecord = {
      threadId: input.threadId,
      projectId: input.projectId,
      executionTarget: "container",
      workspaceMode: "volume",
      worktreePath: null,
      projectRootPath: input.projectRootPath,
      containerId: existing?.containerId ?? null,
      engineId: existing?.engineId ?? null,
      image,
      toolsVolume: existing?.toolsVolume ?? null,
      gitdirVolume,
      homeVolume,
      baseRef: existing?.baseRef ?? ContainerGit.hostBaseKeepRef(input.threadId),
      baseCommit: existing?.baseCommit ?? null,
      generation: existing?.generation ?? 1,
      revision: (existing?.revision ?? 0) + 1,
      desiredRevision: existing?.desiredRevision ?? 1,
      configDigest: existing?.configDigest ?? null,
      forceDelete: existing?.forceDelete ?? false,
      deleteBlockedReason: existing?.deleteBlockedReason ?? null,
      worktreeRemovedAt: null,
      desiredState: existing?.desiredState ?? "running",
      actualState: existing?.actualState ?? "absent",
      taintReason: existing?.taintReason ?? null,
      lastError: existing?.lastError ?? null,
      createdAt: existing?.createdAt ?? now,
      updatedAt: now,
    };
    const written = yield* store.upsert(record);
    if (!written) {
      return yield* new ContainerConfinementError({
        code: "container_still_present",
        reason: `Could not initialize Inside Docker workspace for thread ${input.threadId} because its container row is already deleted.`,
      });
    }
    yield* store.updateState(input.threadId, {
      workspaceVolume,
      threadBranch: existingMeta?.threadBranch ?? input.threadBranch ?? null,
      updatedAt: now,
    });
    const hostRemotes = yield* git
      .readHostRemotes(input.projectRootPath)
      .pipe(Effect.orElseSucceed(() => []));
    yield* runSingleFlight(
      input.threadId,
      workspaceSeed.value.seedWorkspace({
        threadId: input.threadId,
        projectId: input.projectId,
        projectRootPath: input.projectRootPath,
        baseRef: input.baseRef,
        existingBaseCommit: existing?.baseCommit ?? null,
        threadBranch: existingMeta?.threadBranch ?? input.threadBranch ?? null,
        expectedEngineId: existing?.engineId,
        sanitizedRemotes: hostRemotes.map((remote) => ({
          name: remote.name,
          fetchUrl: remote.sanitizedHttpsUrl,
        })),
      }),
    );
    return (yield* store.get(input.threadId)) ?? record;
  });

  const handleTaintedAttachment = Effect.fnUntraced(function* (
    threadId: ThreadId,
    containerId: string,
    engineId: string | null,
    attached: ContainerBroker.BrokerAttachResult,
  ) {
    const reason = attached.taintReason ?? "bridge_error";
    yield* notifyLifecycleListeners(threadId, "stop");
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    yield* closeThreadPreviews(threadId);
    yield* runtime.stopContainer(containerId, engineId).pipe(Effect.ignore);
    yield* store.updateState(threadId, {
      actualState: "needs_rebuild",
      taintReason: reason,
      lastError: attached.error ?? `Container tainted: ${reason}`,
      updatedAt: yield* nowIso,
    });
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, { type: "update", record: latest });
    }
    return yield* new ContainerConfinementError({
      code: "container_tainted",
      reason: `Container disconnected and marked needs_rebuild (${reason}).`,
    });
  });

  const startAndAttachSingleFlight = Effect.fnUntraced(function* (
    record: ContainerRecord,
    forceRecreate: boolean,
    clearHome = false,
  ): Effect.fn.Return<
    RunningContainerHandle,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    if (isTerminalDeleted(record)) {
      return yield* new ContainerOperationError({
        operation: "ensureRunning",
        detail: `Thread ${record.threadId} is deleted and cannot be started.`,
      });
    }
    if (record.actualState === "needs_rebuild" && !forceRecreate) {
      return yield* new ContainerConfinementError({
        code: "container_tainted",
        reason: `Container for thread ${record.threadId} requires rebuild (${record.taintReason ?? "bridge_error"}).`,
      });
    }
    const isVolumeMode = record.workspaceMode === "volume";
    if (record.projectRootPath === null || (!isVolumeMode && record.worktreePath === null)) {
      return yield* new ContainerConfinementError({
        code: "local_workspace_unsupported",
        reason: "Container thread is missing a dedicated worktree or project root.",
      });
    }
    if (isVolumeMode && record.worktreePath !== null) {
      return yield* new ContainerConfinementError({
        code: "local_workspace_unsupported",
        reason: "Inside Docker volume thread must not bind a Host worktree.",
      });
    }

    // Server v2 §4.5: refuse to create empty volumes or start on a different engine,
    // and enforce supported workspace modes (e.g., volume-only on Rootless Podman + enforcing SELinux).
    const { connection, identity } = yield* runtime.connectEngine(record.engineId, {
      workspaceMode: record.workspaceMode,
    });
    const dockerEndpoint = connection.endpoint.socketPath;
    const brokerBin = yield* broker.ensureRunning(dockerEndpoint);
    const { effective, preferences } = yield* resolveEffectiveForRecord(record);
    const runtimeMeta = yield* store.getRuntimeMeta(record.threadId);
    const effectiveClearHome = clearHome || runtimeMeta?.clearHomePending === true;
    const currentToolsVolume = yield* runtime
      .currentToolsVolumeName(record.engineId)
      .pipe(Effect.orElseSucceed(() => null));
    const toolsVolumeDrifted =
      record.containerId !== null &&
      currentToolsVolume !== null &&
      record.toolsVolume !== null &&
      record.toolsVolume !== currentToolsVolume;
    // Recompute overlay digest on cold start of stopped containers so edited skills/settings trigger recreate (§5.3).
    let prebuiltOverlay: ContainerOverlays.BuiltContainerOverlay | null = null;
    let overlayDrifted =
      runtimeMeta !== null &&
      runtimeMeta.overlayDesired !== null &&
      runtimeMeta.overlayMounted !== null &&
      runtimeMeta.overlayDesired !== runtimeMeta.overlayMounted;
    if (
      Option.isSome(overlays) &&
      record.containerId !== null &&
      record.actualState !== "running" &&
      !forceRecreate
    ) {
      prebuiltOverlay = yield* overlays.value.buildForThread(record.threadId, {
        antigravity: true,
      });
      overlayOmittedByThread.set(record.threadId, prebuiltOverlay.omitted);
      if (runtimeMeta?.overlayDesired !== prebuiltOverlay.digest) {
        yield* store.updateState(record.threadId, {
          overlayDesired: prebuiltOverlay.digest,
          updatedAt: yield* nowIso,
        });
      }
      if (
        runtimeMeta?.overlayMounted !== null &&
        runtimeMeta?.overlayMounted !== undefined &&
        runtimeMeta.overlayMounted !== prebuiltOverlay.digest
      ) {
        overlayDrifted = true;
      }
    }
    // Dynamic image resolution: project/machine policy -> NOLI_CONTAINER_IMAGE -> DEFAULT_CONTAINER_IMAGE.
    const effectiveImage = effective.image ?? defaultImage;
    const desiredConfigDigest = computeContainerConfigDigest({
      image: effectiveImage,
      limits: preferences.limits,
      sharedFolders: effective.effectiveSharedFolders,
    });
    const configDrifted =
      record.containerId !== null && record.configDigest !== desiredConfigDigest;
    let mustRecreate =
      forceRecreate || configDrifted || effectiveClearHome || toolsVolumeDrifted || overlayDrifted;

    // Never tear down a running container mid-turn for non-forced config/overlay/tools drift;
    // mark pendingRestart and reuse the running container until idle (folder revocations pass forceRecreate=true).
    let driftSuppressedForActiveThread = false;
    if (
      mustRecreate &&
      !forceRecreate &&
      !effectiveClearHome &&
      record.actualState === "running" &&
      record.containerId !== null &&
      (yield* isThreadActiveForRestart(record.threadId))
    ) {
      pendingRestartByThread.add(record.threadId);
      yield* publishThreadUpdate(record.threadId, { type: "update", pendingRestart: true });
      mustRecreate = false;
      driftSuppressedForActiveThread = true;
    }

    if (!mustRecreate && record.actualState === "running" && record.containerId !== null) {
      const reusedGitCtx = yield* prepareGitContextForThread(record, record.generation);
      const reusedGatewayHosts = yield* gatewayHostsForThread(record.threadId);
      const reusedAllowedHosts = subtractGatewayHosts(
        effective.allowedHosts,
        reusedGitCtx.gitHosts,
        reusedGatewayHosts,
      );
      const reused = yield* broker
        .attach(
          buildBrokerAttachInput({
            dockerEndpoint,
            threadId: record.threadId,
            containerId: record.containerId,
            generation: record.generation,
            bridgeUser: identity.bridgeUser,
            harnessUser: identity.harnessUser,
            antigravityVolume: runtimeMeta?.antigravityVolume ?? null,
            allowedHosts: reusedAllowedHosts,
            gatewayHosts: reusedGatewayHosts,
            gitHosts: reusedGitCtx.gitHosts,
            gitConfigEnv: reusedGitCtx.gitConfigEnv,
          }),
        )
        .pipe(Effect.orElseSucceed(() => null));
      if (reused !== null && reused.ok) {
        if (reused.caPem !== undefined) {
          yield* runtime.writeCABundle(record.threadId, reused.caPem);
        }
        yield* startBlockedWatcher(record.threadId, record.generation, true);
        const latest = yield* store.get(record.threadId);
        if (latest !== null && latest.desiredState !== "running") {
          yield* closeThreadPreviews(record.threadId);
          return yield* new ContainerOperationError({
            operation: "ensureRunning",
            detail: `Container start superseded by desired state ${latest.desiredState}.`,
          });
        }
        return {
          record: latest ?? record,
          harnessUser: identity.harnessUser,
          bridgeUser: identity.bridgeUser,
          dockerEndpoint,
          brokerBin,
        };
      }
      if (reused !== null && reused.tainted) {
        return yield* handleTaintedAttachment(
          record.threadId,
          record.containerId,
          record.engineId,
          reused,
        );
      }
      // Re-attach did not succeed (container exited or broker lost its attachment): invalidate
      // any cached previews before restarting or recreating.
      yield* closeThreadPreviews(record.threadId);
      // No live container left to protect: restore mustRecreate so we never stamp the new
      // configDigest onto a stale stopped container.
      if (driftSuppressedForActiveThread) {
        mustRecreate = true;
        pendingRestartByThread.delete(record.threadId);
      }
    }

    let current = record;
    let containerId = mustRecreate ? null : record.containerId;
    let generation = mustRecreate ? record.generation + 1 : record.generation;
    let createdFreshContainer = false;

    if (mustRecreate) {
      yield* notifyLifecycleListeners(record.threadId, "rebuild");
    }
    if (mustRecreate && record.containerId !== null) {
      yield* stopBlockedWatcher(record.threadId);
      if (Option.isSome(gitAuthz)) {
        yield* gitAuthz.value.clearThreadTokens(record.threadId);
      }
      yield* broker.detach(record.threadId);
      yield* ingress.closeThread(record.threadId);
      yield* closeThreadPreviews(record.threadId);
      yield* runtime.stopContainer(record.containerId, record.engineId);
      yield* runtime.removeContainer(record.containerId, record.engineId);
      yield* store.updateState(record.threadId, {
        containerId: null,
        updatedAt: yield* nowIso,
      });
      const afterTearDown = yield* store.get(record.threadId);
      if (afterTearDown !== null && afterTearDown.desiredState !== "running") {
        yield* store.updateState(record.threadId, {
          containerId: null,
          configDigest: null,
          actualState: "absent",
          updatedAt: yield* nowIso,
        });
        return yield* new ContainerOperationError({
          operation: "ensureRunning",
          detail: `Container start superseded by desired state ${afterTearDown.desiredState}.`,
        });
      }
    }
    if ((forceRecreate && clearHome) || runtimeMeta?.clearHomePending === true) {
      yield* clearHomeVolumesSafe(record.threadId, record);
    }

    if (containerId !== null) {
      const caPem = yield* broker.prepareCA(dockerEndpoint, record.threadId, generation);
      yield* runtime.writeCABundle(record.threadId, caPem);
      const started = yield* runtime.startExistingContainer(containerId, record.engineId);
      if (started.status === "not_found") {
        yield* notifyLifecycleListeners(record.threadId, "rebuild");
        containerId = null;
        generation += 1;
      }
    }

    // Prepare Git authorization + remotes ONCE with the final generation (avoiding 3x fan-out).
    const activeGitCtx = yield* prepareGitContextForThread(record, generation);
    let mountedAntigravityVolume: string | null = runtimeMeta?.antigravityVolume ?? null;

    if (containerId === null) {
      createdFreshContainer = true;
      const beforeCreate = yield* store.get(record.threadId);
      if (beforeCreate !== null && beforeCreate.desiredState !== "running") {
        return yield* new ContainerOperationError({
          operation: "ensureRunning",
          detail: `Container start superseded by desired state ${beforeCreate.desiredState}.`,
        });
      }
      yield* store.updateState(record.threadId, {
        actualState: "creating",
        engineId: connection.info.id,
        generation,
        taintReason: null,
        lastError: null,
        updatedAt: yield* nowIso,
      });
      const builtOverlay =
        prebuiltOverlay ??
        (Option.isSome(overlays)
          ? yield* overlays.value.buildForThread(record.threadId, { antigravity: true })
          : null);
      if (builtOverlay !== null) {
        overlayOmittedByThread.set(record.threadId, builtOverlay.omitted);
      }
      const inputsDir = Option.isSome(inputs)
        ? yield* inputs.value.ensureInputsDir(record.threadId)
        : undefined;
      const caPem = yield* broker.prepareCA(dockerEndpoint, record.threadId, generation);
      const sanitizedRemotes = activeGitCtx.remotes.map((r) => ({
        name: r.name,
        fetchUrl: r.sanitizedHttpsUrl,
      }));
      let created: ContainerRuntime.CreatedThreadContainer;
      let resolvedBaseRef: string;
      let resolvedBaseCommit: string;
      let resolvedThreadBranch: string | null;
      let resolvedWorkspaceSeededAt: string | null = runtimeMeta?.workspaceSeededAt ?? null;
      if (isVolumeMode) {
        if (Option.isNone(workspaceSeed)) {
          return yield* new ContainerOperationError({
            operation: "ensureRunning",
            detail:
              "ContainerWorkspaceSeed service is unavailable; cannot start Inside Docker thread.",
          });
        }
        const seeded = yield* workspaceSeed.value.seedWorkspace({
          threadId: record.threadId,
          projectId: record.projectId,
          projectRootPath: record.projectRootPath,
          baseRef: record.baseCommit ?? record.baseRef ?? "HEAD",
          existingBaseCommit: record.baseCommit,
          threadBranch: runtimeMeta?.threadBranch ?? null,
          expectedEngineId: connection.info.id,
          sanitizedRemotes,
        });
        created = yield* runtime.createAndStartContainer({
          threadId: record.threadId,
          projectId: record.projectId,
          generation,
          image: effectiveImage,
          workspaceMode: "volume",
          worktreePath: null,
          workspaceVolume: seeded.workspaceVolume,
          workspaceSeededAt: seeded.workspaceSeededAt,
          projectRootPath: record.projectRootPath,
          expectedEngineId: seeded.engineId,
          hostGitPointerFile: seeded.hostGitPointerFile,
          hostObjectsDir: null,
          baseCommit: seeded.baseCommit,
          threadBranch: seeded.threadBranch,
          sanitizedRemotes,
          existingVolumeLayout: runtimeMeta?.volumeLayout,
          gitdirSeededAt: seeded.workspaceSeededAt,
          overlayMounts: builtOverlay?.mounts,
          inputsDir,
          caPem,
          limits: preferences.limits,
          sharedFolders: effective.effectiveSharedFolders.map((folder) => ({
            path: folder.path,
            mode: folder.mode,
          })),
        });
        resolvedBaseRef = seeded.baseRef;
        resolvedBaseCommit = seeded.baseCommit;
        resolvedThreadBranch = seeded.threadBranch;
        resolvedWorkspaceSeededAt = seeded.workspaceSeededAt;
      } else {
        const preparedGit = yield* git.prepareIsolation({
          threadId: record.threadId,
          projectRootPath: record.projectRootPath,
          worktreePath: record.worktreePath!,
          existingBaseCommit: record.baseCommit,
          existingThreadBranch: runtimeMeta?.threadBranch ?? null,
        });
        created = yield* runtime.createAndStartContainer({
          threadId: record.threadId,
          projectId: record.projectId,
          generation,
          image: effectiveImage,
          workspaceMode: "bind_worktree",
          worktreePath: record.worktreePath,
          projectRootPath: record.projectRootPath,
          expectedEngineId: connection.info.id,
          hostGitPointerFile: preparedGit.hostGitPointerFile,
          hostObjectsDir: preparedGit.hostObjectsDir,
          baseCommit: record.baseCommit ?? preparedGit.baseCommit,
          threadBranch: runtimeMeta?.threadBranch ?? preparedGit.threadBranch,
          sanitizedRemotes,
          existingVolumeLayout: runtimeMeta?.volumeLayout,
          gitdirSeededAt: runtimeMeta?.gitdirSeededAt ?? null,
          overlayMounts: builtOverlay?.mounts,
          inputsDir,
          caPem,
          limits: preferences.limits,
          sharedFolders: effective.effectiveSharedFolders.map((folder) => ({
            path: folder.path,
            mode: folder.mode,
          })),
        });
        resolvedBaseRef = preparedGit.baseRef;
        resolvedBaseCommit = record.baseCommit ?? preparedGit.baseCommit;
        resolvedThreadBranch = runtimeMeta?.threadBranch ?? preparedGit.threadBranch;
      }
      containerId = created.containerId;
      mountedAntigravityVolume = created.antigravityVolume ?? null;
      yield* store.updateState(record.threadId, {
        image: effectiveImage,
        containerId: created.containerId,
        engineId: created.engineId,
        toolsVolume: created.toolsVolume,
        homeVolume: created.homeVolume,
        claudeVolume: created.claudeVolume,
        codexVolume: created.codexVolume,
        opencodeVolume: created.opencodeVolume,
        antigravityVolume: mountedAntigravityVolume,
        workspaceVolume: isVolumeMode
          ? (created.workspaceVolume ?? runtimeMeta?.workspaceVolume ?? null)
          : null,
        workspaceSeededAt: isVolumeMode ? resolvedWorkspaceSeededAt : null,
        workContainerAdmitted: true,
        gitdirVolume: created.gitdirVolume,
        volumeLayout: created.volumeLayout,
        gitdirSeededAt: created.gitdirSeededAt,
        threadBranch: resolvedThreadBranch,
        overlayDesired: builtOverlay?.digest ?? null,
        overlayMounted: builtOverlay?.digest ?? null,
        clearHomePending: false,
        purgeAfter: null,
        retentionBlockedReason: null,
        baseRef: resolvedBaseRef,
        baseCommit: resolvedBaseCommit,
        generation,
        configDigest: desiredConfigDigest,
        actualState: "creating",
        taintReason: null,
        lastError: null,
        updatedAt: yield* nowIso,
      });
      if (builtOverlay !== null && Option.isSome(overlays)) {
        yield* overlays.value.pruneOldSnapshots(record.threadId, [builtOverlay.digest]);
      }
      pendingRestartByThread.delete(record.threadId);
      current = (yield* store.get(record.threadId)) ?? record;
    }

    const finalGatewayHosts = yield* gatewayHostsForThread(record.threadId);
    const finalAllowedHosts = subtractGatewayHosts(
      effective.allowedHosts,
      activeGitCtx.gitHosts,
      finalGatewayHosts,
    );

    const attached = yield* broker.attach(
      buildBrokerAttachInput({
        dockerEndpoint,
        threadId: record.threadId,
        containerId,
        generation,
        bridgeUser: identity.bridgeUser,
        harnessUser: identity.harnessUser,
        antigravityVolume: mountedAntigravityVolume,
        allowedHosts: finalAllowedHosts,
        gatewayHosts: finalGatewayHosts,
        gitHosts: activeGitCtx.gitHosts,
        gitConfigEnv: activeGitCtx.gitConfigEnv,
      }),
    );

    if (!attached.ok) {
      if (attached.tainted) {
        return yield* handleTaintedAttachment(
          record.threadId,
          containerId,
          current.engineId,
          attached,
        );
      }
      yield* closeThreadPreviews(record.threadId);
      yield* store.updateState(record.threadId, {
        actualState: "failed",
        lastError: attached.error ?? "Failed to attach container bridge",
        updatedAt: yield* nowIso,
      });
      const failed = yield* store.get(record.threadId);
      if (failed !== null) {
        yield* publishThreadUpdate(record.threadId, { type: "update", record: failed });
      }
      return yield* new ContainerOperationError({
        operation: "attachBridge",
        detail: attached.error ?? "Failed to attach container bridge",
      });
    }

    // Re-check latest persisted desired_state before publishing `running` (Rule #3).
    const latestBeforePublish = yield* store.get(record.threadId);
    if (latestBeforePublish !== null && latestBeforePublish.desiredState !== "running") {
      yield* broker.detach(record.threadId);
      yield* ingress.closeThread(record.threadId);
      yield* closeThreadPreviews(record.threadId);
      const stopErr = yield* runtime.stopContainer(containerId, current.engineId).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      yield* store.updateState(record.threadId, {
        containerId,
        generation,
        actualState: stopErr !== null ? "stopping" : "stopped",
        lastError: stopErr !== null ? errorDetail(stopErr) : null,
        updatedAt: yield* nowIso,
      });
      const superseded = yield* store.get(record.threadId);
      if (superseded !== null) {
        yield* publishThreadUpdate(record.threadId, { type: "update", record: superseded });
      }
      return yield* new ContainerOperationError({
        operation: "ensureRunning",
        detail: `Container start superseded by desired state ${latestBeforePublish.desiredState}.`,
      });
    }

    yield* store.updateState(record.threadId, {
      containerId,
      generation,
      configDigest: createdFreshContainer ? desiredConfigDigest : record.configDigest,
      actualState: "running",
      purgeAfter: null,
      retentionBlockedReason: null,
      taintReason: null,
      lastError: null,
      updatedAt: yield* nowIso,
    });
    yield* wakeRetentionWorker();
    // Both fresh containers and stop->start existing containers open a fresh broker attachment.
    yield* startBlockedWatcher(record.threadId, generation, false);
    const updated = (yield* store.get(record.threadId)) ?? current;
    const latestMeta = yield* store.getRuntimeMeta(record.threadId);
    yield* publishThreadUpdate(record.threadId, {
      type: "update",
      record: updated,
      grants: effective.effectiveGrants,
      pendingRestart: pendingRestartByThread.has(record.threadId),
      workspaceVolume: latestMeta?.workspaceVolume ?? null,
      workspaceSeededAt: latestMeta?.workspaceSeededAt ?? null,
      purgeAfter: null,
      retentionBlockedReason: null,
    });
    return {
      record: updated,
      harnessUser: identity.harnessUser,
      bridgeUser: identity.bridgeUser,
      dockerEndpoint,
      brokerBin,
    };
  });

  const reconcileRunningSingleFlight = Effect.fnUntraced(function* (
    threadId: ThreadId,
    forceRecreate: boolean,
    clearHome = false,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: forceRecreate ? "rebuildThread" : "ensureRunning",
        detail: `Thread ${threadId} is not registered as a container thread.`,
      });
    }
    if (record.desiredState !== "running") {
      return yield* new ContainerOperationError({
        operation: forceRecreate ? "rebuildThread" : "ensureRunning",
        detail: `Container start superseded by desired state ${record.desiredState}.`,
      });
    }
    return yield* startAndAttachSingleFlight(record, forceRecreate, clearHome);
  });

  const reconcileStoppedSingleFlight = Effect.fnUntraced(function* (threadId: ThreadId) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (record.desiredState !== "stopped") return;
    yield* notifyLifecycleListeners(threadId, "stop");
    yield* stopBlockedWatcher(threadId);
    if (Option.isSome(gitAuthz)) {
      yield* gitAuthz.value.clearThreadTokens(threadId);
    }
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    yield* closeThreadPreviews(threadId);
    if (record.containerId !== null) {
      yield* store.updateState(threadId, { actualState: "stopping", updatedAt: yield* nowIso });
      const stopErr = yield* runtime.stopContainer(record.containerId, record.engineId).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (stopErr !== null) {
        yield* store.updateState(threadId, {
          lastError: errorDetail(stopErr),
          updatedAt: yield* nowIso,
        });
        return;
      }
    }
    yield* store.updateState(threadId, {
      actualState: "stopped",
      purgeAfter: null,
      retentionBlockedReason: null,
      lastError: null,
      updatedAt: yield* nowIso,
    });
    yield* wakeRetentionWorker();
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, {
        type: "update",
        record: latest,
        purgeAfter: null,
        retentionBlockedReason: null,
      });
    }
  });

  const reconcileArchivedSingleFlight = Effect.fnUntraced(function* (threadId: ThreadId) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (record.desiredState !== "absent") return;
    yield* notifyLifecycleListeners(threadId, "stop");
    yield* stopBlockedWatcher(threadId);
    if (Option.isSome(gitAuthz)) {
      yield* gitAuthz.value.clearThreadTokens(threadId);
    }
    if (Option.isSome(approvals)) {
      yield* approvals.value.cancelForThread(threadId);
    }
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    yield* closeThreadPreviews(threadId);
    if (record.containerId !== null) {
      const cleanupErr = yield* runtime.stopContainer(record.containerId, record.engineId).pipe(
        Effect.andThen(runtime.removeContainer(record.containerId, record.engineId)),
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (cleanupErr !== null) {
        yield* store.updateState(threadId, {
          lastError: errorDetail(cleanupErr),
          updatedAt: yield* nowIso,
        });
        return;
      }
    }
    const { preferences } = yield* resolveEffectiveForRecord(record);
    const meta = yield* store.getRuntimeMeta(threadId);
    const now = yield* DateTime.now;
    const nowStr = DateTime.formatIso(now);
    const retentionDuration = retentionDurationFor(preferences.archivedRetention);
    const hasOwnedVolumes =
      record.homeVolume !== null ||
      record.gitdirVolume !== null ||
      (meta?.workspaceVolume ?? null) !== null;
    const nextPurgeAfter =
      retentionDuration !== null &&
      hasOwnedVolumes &&
      (meta?.retentionBlockedReason ?? null) === null
        ? DateTime.formatIso(DateTime.addDuration(now, retentionDuration))
        : null;
    yield* store.updateState(threadId, {
      containerId: null,
      configDigest: null,
      actualState: "absent",
      purgeAfter: nextPurgeAfter,
      lastError: null,
      updatedAt: nowStr,
    });
    yield* wakeRetentionWorker();
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, {
        type: "update",
        record: latest,
        purgeAfter: nextPurgeAfter,
      });
    }
  });

  /**
   * Inspects (and optionally imports) commits from `record.gitdirVolume` using an ephemeral
   * read-only inspection container, always enforcing `record.engineId` and tearing down the
   * inspect container via `Effect.ensuring`.
   */
  const inspectGitdirCommits = Effect.fnUntraced(function* (
    record: ContainerRecord,
    mode: "count_only" | "import_and_verify",
    options?: {
      readonly recordDeleteBlocked?: boolean;
      readonly explicitImport?: boolean;
    },
  ): Effect.fn.Return<
    number,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    const shouldRecordDeleteBlocked = options?.recordDeleteBlocked ?? mode === "import_and_verify";
    if (
      record.gitdirVolume === null ||
      record.projectRootPath === null ||
      record.baseCommit === null
    ) {
      return 0;
    }

    // Verify owning Docker engine BEFORE any inspection or commit counting (Item #4).
    yield* runtime.connectEngine(record.engineId).pipe(
      Effect.catch((err) =>
        Effect.gen(function* () {
          const detail = errorDetail(err);
          if (shouldRecordDeleteBlocked) {
            yield* store.updateState(record.threadId, {
              deleteBlockedReason: detail,
              lastError: detail,
              updatedAt: yield* nowIso,
            });
          }
          return yield* err;
        }),
      ),
    );

    const inspectThreadId = ThreadId.make(`${record.threadId}:git-inspect`);

    // Volume-mode threads carry self-contained Git objects in /noli/gitdir with ZERO Host object binds.
    const hostObjectsDir =
      record.workspaceMode === "volume"
        ? null
        : yield* git.resolveHostObjectsDir(record.projectRootPath).pipe(
            Effect.catch((err) =>
              Effect.gen(function* () {
                if (shouldRecordDeleteBlocked) {
                  yield* store.updateState(record.threadId, {
                    deleteBlockedReason: err.message,
                    lastError: err.message,
                    updatedAt: yield* nowIso,
                  });
                }
                return yield* new ContainerConfinementError({
                  code: "unimported_commits",
                  reason: `Could not resolve repository objects before deletion (${err.message}). Preserving volumes unless deletion is forced.`,
                });
              }),
            ),
          );

    const inspectContainer = yield* runtime
      .createAndStartGitInspectContainer({
        threadId: record.threadId,
        image: record.image,
        gitdirVolume: record.gitdirVolume,
        hostObjectsDir,
        expectedEngineId: record.engineId,
      })
      .pipe(
        Effect.catch((err) =>
          Effect.gen(function* () {
            const detail = errorDetail(err);
            if (shouldRecordDeleteBlocked) {
              yield* store.updateState(record.threadId, {
                deleteBlockedReason: detail,
                lastError: detail,
                updatedAt: yield* nowIso,
              });
            }
            return yield* mode === "count_only"
              ? Effect.fail(err)
              : Effect.fail(
                  new ContainerConfinementError({
                    code: "unimported_commits",
                    reason: `Cannot start read-only git inspection container for ${record.gitdirVolume} before deletion (${detail}). Preserving volumes until Docker is available or deletion is forced.`,
                  }),
                );
          }),
        ),
      );

    return yield* Effect.ensuring(
      Effect.gen(function* () {
        const brokerBin = yield* broker.ensureRunning(inspectContainer.dockerEndpoint).pipe(
          Effect.catch((err) =>
            Effect.gen(function* () {
              const detail = errorDetail(err);
              if (shouldRecordDeleteBlocked) {
                yield* store.updateState(record.threadId, {
                  deleteBlockedReason: detail,
                  lastError: detail,
                  updatedAt: yield* nowIso,
                });
              }
              return yield* mode === "count_only"
                ? Effect.fail(err)
                : Effect.fail(
                    new ContainerConfinementError({
                      code: "unimported_commits",
                      reason: `Cannot reach container broker to inspect ${record.gitdirVolume} before deletion (${detail}).`,
                    }),
                  );
            }),
          ),
        );

        const attached = yield* broker
          .attach({
            dockerEndpoint: inspectContainer.dockerEndpoint,
            threadId: inspectThreadId,
            containerId: inspectContainer.containerId,
            generation: record.generation,
            bridgeUser: inspectContainer.identity.bridgeUser,
            harnessUser: inspectContainer.identity.harnessUser,
            allowedHosts: [],
            gatewayHosts: [],
          })
          .pipe(
            Effect.catch((err) =>
              Effect.gen(function* () {
                const detail = errorDetail(err);
                if (shouldRecordDeleteBlocked) {
                  yield* store.updateState(record.threadId, {
                    deleteBlockedReason: detail,
                    lastError: detail,
                    updatedAt: yield* nowIso,
                  });
                }
                return yield* mode === "count_only"
                  ? Effect.fail(err)
                  : Effect.fail(
                      new ContainerConfinementError({
                        code: "unimported_commits",
                        reason: `Cannot attach bridge to read-only git inspection container (${detail}).`,
                      }),
                    );
              }),
            ),
          );
        if (!attached.ok) {
          const detail = attached.error ?? "bridge attach failed";
          if (shouldRecordDeleteBlocked) {
            yield* store.updateState(record.threadId, {
              deleteBlockedReason: detail,
              lastError: detail,
              updatedAt: yield* nowIso,
            });
          }
          return yield* new ContainerConfinementError({
            code: "unimported_commits",
            reason: `Read-only git inspection container failed to attach (${detail}). Preserving volumes unless forced.`,
          });
        }

        const runtimeMeta = yield* store.getRuntimeMeta(record.threadId);
        const defaultBranch =
          options?.explicitImport === true && Option.isSome(gitAuthz)
            ? yield* gitAuthz.value
                .resolveDefaultBranch(record.projectRootPath!)
                .pipe(Effect.orElseSucceed(() => null))
            : null;
        const gitInput: ContainerGit.ContainerGitImportInput = {
          threadId: record.threadId,
          execThreadId: inspectThreadId,
          projectRootPath: record.projectRootPath!,
          brokerBin,
          controlSocketPath: paths.controlSocketPath,
          containerUser: inspectContainer.identity.harnessUser,
          ...(options?.explicitImport === true
            ? {
                fastForward: {
                  threadBranch: runtimeMeta?.threadBranch ?? null,
                  defaultBranch,
                  explicitImport: true,
                },
              }
            : {}),
        };

        const countCommits = () =>
          git
            .countUnimportedCommits({
              ...gitInput,
              baseCommit: record.baseCommit!,
              workspaceMode: record.workspaceMode,
            })
            .pipe(
              Effect.catch((err) =>
                Effect.gen(function* () {
                  if (shouldRecordDeleteBlocked) {
                    yield* store.updateState(record.threadId, {
                      deleteBlockedReason: err.message,
                      lastError: err.message,
                      updatedAt: yield* nowIso,
                    });
                  }
                  return yield* new ContainerConfinementError({
                    code: "unimported_commits",
                    reason: `Could not count unimported commits before deletion (${err.message}). Preserving volumes unless deletion is forced.`,
                  });
                }),
              ),
            );

        const unimported = yield* countCommits();
        if (mode === "count_only") return unimported;

        if (unimported > 0) {
          yield* git.importCommits(gitInput).pipe(
            Effect.catch((err) =>
              Effect.gen(function* () {
                if (shouldRecordDeleteBlocked) {
                  yield* store.updateState(record.threadId, {
                    deleteBlockedReason: err.message,
                    lastError: err.message,
                    updatedAt: yield* nowIso,
                  });
                }
                return yield* new ContainerConfinementError({
                  code: "unimported_commits",
                  reason: `Container thread has ${unimported} unimported commit(s) that could not be imported before deletion (${err.message}). Import them or pass force=true.`,
                });
              }),
            ),
          );

          const remaining = yield* countCommits();
          if (remaining > 0) {
            const detail = `${remaining} commit(s) remain unimported after import`;
            if (shouldRecordDeleteBlocked) {
              yield* store.updateState(record.threadId, {
                deleteBlockedReason: detail,
                lastError: detail,
                updatedAt: yield* nowIso,
              });
            }
            return yield* new ContainerConfinementError({
              code: "unimported_commits",
              reason: `Container thread still has ${remaining} unimported commit(s) after import. Preserving volumes unless deletion is forced.`,
            });
          }
          yield* notifyLifecycleListeners(record.threadId, "import");
        }
        return 0;
      }),
      broker
        .detach(inspectThreadId)
        .pipe(
          Effect.andThen(
            runtime
              .stopContainer(inspectContainer.containerId, record.engineId)
              .pipe(Effect.ignore),
          ),
          Effect.andThen(
            runtime
              .removeContainer(inspectContainer.containerId, record.engineId)
              .pipe(Effect.ignore),
          ),
        ),
    );
  });

  const purgeOwnedResourcesForRecord = Effect.fnUntraced(function* (
    record: ContainerRecord,
    deleteMeta: ContainerStore.ContainerRuntimeMeta | null,
    force: boolean,
  ) {
    const threadId = record.threadId;
    yield* notifyLifecycleListeners(threadId, "delete");
    if (record.engineId !== null) {
      yield* runtime.removeGitInspectOrphan(threadId, record.engineId);
      yield* runtime.removeWorkspaceInspectOrphan(threadId, record.engineId);
      const resources = yield* store.listRuntimeResources(record.engineId);
      for (const resource of resources) {
        if (
          resource.kind !== "container" ||
          resource.threadId !== threadId ||
          !ContainerRuntime.isInspectOrphanRole(resource.role)
        ) {
          continue;
        }
        yield* runtime.removeRegisteredInspectOrphan({
          threadId,
          containerName: resource.name,
          role: resource.role,
          expectedEngineId: record.engineId,
        });
      }
    }
    if (record.containerId !== null) {
      if (!force) {
        yield* runtime.stopContainer(record.containerId, record.engineId);
      }
      yield* runtime.removeContainer(record.containerId, record.engineId);
    }
    // Addendum §4: remove ONLY Docker volume names owned by this thread; never a Host bind path.
    const volumesToRemove = safeDockerVolumeNames([
      record.homeVolume,
      deleteMeta?.claudeVolume ?? null,
      deleteMeta?.codexVolume ?? null,
      deleteMeta?.opencodeVolume ??
        (record.engineId !== null || record.containerId !== null
          ? ContainerRuntime.opencodeVolumeName(threadId)
          : null),
      deleteMeta?.antigravityVolume ??
        ((deleteMeta?.volumeLayout ?? 0) >= 4 &&
        (record.engineId !== null || record.containerId !== null)
          ? ContainerRuntime.antigravityVolumeName(threadId)
          : null),
      deleteMeta?.workspaceVolume ?? null,
      record.gitdirVolume,
    ]);
    if (volumesToRemove.length > 0 && (record.engineId !== null || record.containerId !== null)) {
      yield* runtime.removeVolumes(volumesToRemove, record.engineId);
    }
  });

  const cleanupThreadHostAuxFiles = Effect.fnUntraced(function* (
    record: ContainerRecord,
    options?: { readonly keepBaseRef?: boolean },
  ) {
    const threadId = record.threadId;
    yield* git.cleanupIsolation({
      threadId,
      projectRootPath: record.projectRootPath,
      keepBaseRef: options?.keepBaseRef,
    });
    if (Option.isSome(overlays)) {
      yield* overlays.value.removeThreadOverlays(threadId).pipe(Effect.ignore);
    }
    if (Option.isSome(inputs)) {
      yield* inputs.value.removeThreadInputs(threadId).pipe(Effect.ignore);
    }
    const legacyMeta = ContainerPaths.legacyThreadMetadataPaths(paths.stateDir, threadId);
    yield* Effect.promise(() =>
      Promise.all([
        NodeFSP.rm(ContainerPaths.transcriptMirrorsDirFor(paths.stateDir, threadId), {
          recursive: true,
          force: true,
        }).catch(() => {}),
        NodeFSP.rm(ContainerPaths.threadMetadataPaths(paths.stateDir, threadId).directory, {
          recursive: true,
          force: true,
        }).catch(() => {}),
        NodeFSP.rm(legacyMeta.caDir, { recursive: true, force: true }).catch(() => {}),
        NodeFSP.rm(legacyMeta.gitPointerPath, { force: true }).catch(() => {}),
        NodeFSP.rm(legacyMeta.passwdPath, { force: true }).catch(() => {}),
        NodeFSP.rm(legacyMeta.groupPath, { force: true }).catch(() => {}),
        NodeFSP.rm(legacyMeta.overlaysDir, { recursive: true, force: true }).catch(() => {}),
        NodeFSP.rm(legacyMeta.inputsDir, { recursive: true, force: true }).catch(() => {}),
      ]),
    );
    yield* store.deletePushedRefsForThread(threadId);
    overlayOmittedByThread.delete(threadId);
    threadGitHosts.delete(threadId);
    blockedHighWaterByThread.delete(threadId);
    lastShellStatusByThread.delete(threadId);
    clearOmittedMcpServersForThread(threadId);
  });

  const reconcileDeletedSingleFlight = Effect.fnUntraced(function* (
    threadId: ThreadId,
    forceArg: boolean,
    expectedContentDigest?: string | null,
    options?: { readonly ignorePersistedForce?: boolean },
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (record.actualState === "deleted" || record.desiredState !== "deleted") return;
    const force =
      options?.ignorePersistedForce === true ? forceArg : forceArg || record.forceDelete;
    const isVolumeMode = record.workspaceMode === "volume";
    // Close live preview tunnels/contexts and end editor leases immediately even if the engine is unreachable.
    yield* notifyLifecycleListeners(threadId, "delete");
    yield* closeThreadPreviews(threadId);

    // Verify owning Docker engine BEFORE any destructive action so a 404 on a different engine
    // can never be misread as deleted (Item #4).
    const preMeta = yield* store.getRuntimeMeta(threadId);
    if (
      record.containerId !== null ||
      record.homeVolume !== null ||
      record.gitdirVolume !== null ||
      (preMeta?.workspaceVolume ?? null) !== null
    ) {
      const engineErr = yield* runtime.connectEngine(record.engineId).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (engineErr !== null) {
        const ts = yield* nowIso;
        if (isVolumeMode) {
          yield* store.blockDeleteOnDrift(threadId, errorDetail(engineErr), ts);
        } else {
          yield* store.updateState(threadId, {
            deleteBlockedReason: force ? null : errorDetail(engineErr),
            lastError: errorDetail(engineErr),
            updatedAt: ts,
          });
        }
        const latestBlocked = yield* store.get(threadId);
        if (latestBlocked !== null) {
          yield* publishThreadUpdate(threadId, { type: "update", record: latestBlocked });
        }
        yield* publishEngineStatusNow().pipe(Effect.ignore);
        return yield* engineErr;
      }
    }

    yield* stopBlockedWatcher(threadId);
    if (Option.isSome(gitAuthz)) {
      yield* gitAuthz.value.clearThreadTokens(threadId);
    }
    if (Option.isSome(approvals)) {
      yield* approvals.value.cancelForThread(threadId);
    }
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    // Close previews again after detach so no bind racing between top-of-delete and detach survives.
    yield* closeThreadPreviews(threadId);
    if (record.containerId !== null) {
      const stopErr = yield* runtime.stopContainer(record.containerId, record.engineId).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (stopErr !== null) {
        if (!force || isVolumeMode) {
          const ts = yield* nowIso;
          if (isVolumeMode) {
            yield* store.blockDeleteOnDrift(threadId, errorDetail(stopErr), ts);
          } else {
            yield* store.updateState(threadId, {
              deleteBlockedReason: errorDetail(stopErr),
              lastError: errorDetail(stopErr),
              updatedAt: ts,
            });
          }
          const latestBlocked = yield* store.get(threadId);
          if (latestBlocked !== null) {
            yield* publishThreadUpdate(threadId, { type: "update", record: latestBlocked });
          }
          yield* publishEngineStatusNow().pipe(Effect.ignore);
          return yield* stopErr;
        }
      } else if (record.actualState === "running") {
        yield* store.updateState(threadId, { actualState: "stopped", updatedAt: yield* nowIso });
      }
    }

    if (isVolumeMode) {
      const preserveVolumeOnBlock = Effect.fnUntraced(function* (
        reason: string,
        clearForce: boolean,
      ) {
        const ts = yield* nowIso;
        if (clearForce) {
          yield* store.blockDeleteOnDrift(threadId, reason, ts);
        } else {
          yield* store.updateState(threadId, {
            deleteBlockedReason: reason,
            lastError: reason,
            updatedAt: ts,
          });
        }
        const latestBlocked = yield* store.get(threadId);
        if (latestBlocked !== null) {
          yield* publishThreadUpdate(threadId, { type: "update", record: latestBlocked });
        }
        yield* publishEngineStatusNow().pipe(Effect.ignore);
        return yield* new ContainerConfinementError({
          code: "unimported_commits",
          reason,
        });
      });

      // Only skip workspace inspection when durable state proves zero workspace data exists
      // (retention-purged with all volumes NULL, or never-admitted failed initial seed with
      // matching sentinel digest). Any uncertain/exposed state must inspect and fail closed.
      const noOwnedVolumes = hasNoOwnedVolumes(record, preMeta);
      const safeUnadmittedSeed =
        !noOwnedVolumes &&
        hasNoVolumeWorkspaceData(record, preMeta) &&
        (expectedContentDigest === undefined ||
          expectedContentDigest === null ||
          expectedContentDigest === NO_WORKSPACE_DATA_DIGEST);

      if (!noOwnedVolumes && !safeUnadmittedSeed) {
        if (Option.isNone(workspaceInspection)) {
          return yield* preserveVolumeOnBlock(
            "Cannot inspect Inside Docker workspace before deletion because inspection is unavailable. Volumes preserved.",
            force,
          );
        }
        const inspected = yield* workspaceInspection.value.inspectWorkspace(record);
        if (inspected.status === "unknown") {
          return yield* preserveVolumeOnBlock(
            `Cannot inspect Inside Docker workspace before deletion (${inspected.detail}). Volumes preserved.`,
            force,
          );
        }
        yield* store.updateState(threadId, {
          uncommittedFiles: inspected.counts.uncommitted,
          updatedAt: yield* nowIso,
        });

        // Addendum §4: post-stop digest mismatch blocks purge and preserves volumes as delete_pending_import.
        if (
          expectedContentDigest !== undefined &&
          expectedContentDigest !== null &&
          inspected.contentDigest !== expectedContentDigest
        ) {
          return yield* preserveVolumeOnBlock(
            `Inside Docker workspace changed after deletion preview (${ContainerWorkspaceInspection.formatPreservationBlockedReason(inspected.counts)}). Review and import or discard again.`,
            true,
          );
        }

        if (force) {
          // Generic force/retries without a confirmed matching digest may purge ONLY verified clean volumes.
          if (
            (expectedContentDigest === undefined || expectedContentDigest === null) &&
            !ContainerWorkspaceInspection.isWorkspaceCleanForPurge(inspected.counts)
          ) {
            return yield* preserveVolumeOnBlock(
              `Inside Docker workspace requires a fresh discard confirmation (${ContainerWorkspaceInspection.formatPreservationBlockedReason(inspected.counts)}).`,
              true,
            );
          }
        } else {
          let effectiveCounts = inspected.counts;
          if (effectiveCounts.unimportedCommits > 0) {
            const importErr = yield* inspectGitdirCommits(record, "import_and_verify").pipe(
              Effect.as(null),
              Effect.catch((err) => Effect.succeed(err)),
            );
            if (importErr !== null) {
              const latestBlocked = yield* store.get(threadId);
              if (latestBlocked !== null) {
                yield* publishThreadUpdate(threadId, { type: "update", record: latestBlocked });
              }
              yield* publishEngineStatusNow().pipe(Effect.ignore);
              return yield* importErr;
            }
            const reInspected = yield* workspaceInspection.value.inspectWorkspace(record);
            if (reInspected.status === "unknown") {
              return yield* preserveVolumeOnBlock(
                `Post-import verification of Inside Docker workspace failed (${reInspected.detail}). Volumes preserved.`,
                false,
              );
            }
            effectiveCounts = reInspected.counts;
            yield* store.updateState(threadId, {
              uncommittedFiles: effectiveCounts.uncommitted,
              updatedAt: yield* nowIso,
            });
          }
          if (!ContainerWorkspaceInspection.isWorkspaceCleanForPurge(effectiveCounts)) {
            return yield* preserveVolumeOnBlock(
              `Inside Docker workspace has ${ContainerWorkspaceInspection.formatPreservationBlockedReason(effectiveCounts)}. Import commits or discard volumes to finish cleanup.`,
              false,
            );
          }
        }
      }
    } else if (!force) {
      const importErr = yield* inspectGitdirCommits(record, "import_and_verify").pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (importErr !== null) {
        const latestBlocked = yield* store.get(threadId);
        if (latestBlocked !== null) {
          yield* publishThreadUpdate(threadId, { type: "update", record: latestBlocked });
        }
        yield* publishEngineStatusNow().pipe(Effect.ignore);
        return yield* importErr;
      }
    }

    const deleteMeta = yield* store.getRuntimeMeta(threadId);
    const cleanupErr = yield* purgeOwnedResourcesForRecord(record, deleteMeta, force).pipe(
      Effect.as(null),
      Effect.catch((err) => Effect.succeed(err)),
    );

    if (cleanupErr !== null) {
      yield* store.updateState(threadId, {
        deleteBlockedReason: force && !isVolumeMode ? null : errorDetail(cleanupErr),
        lastError: errorDetail(cleanupErr),
        updatedAt: yield* nowIso,
      });
      yield* publishEngineStatusNow().pipe(Effect.ignore);
      return yield* cleanupErr;
    }

    yield* cleanupThreadHostAuxFiles(record);
    const retainContainerIdForWorktreeRemoval =
      force && record.worktreePath !== null && record.worktreeRemovedAt === null;
    yield* store.updateState(threadId, {
      containerId: retainContainerIdForWorktreeRemoval ? record.containerId : null,
      configDigest: null,
      actualState: "deleted",
      deleteBlockedReason: null,
      purgeAfter: null,
      retentionBlockedReason: null,
      uncommittedFiles: null,
      taintReason: null,
      lastError: null,
      updatedAt: yield* nowIso,
    });
    yield* wakeRetentionWorker();

    // F5: on forced delete remove the confined worktree via permit-scoped ContainerWorktreeRemoval
    // (deferred for retry in reconcilePending if transient error occurs). On ordinary unforced
    // delete preserve the bind-mounted worktree (uncommitted/untracked files stay intact), only
    // releasing the guard if the directory is already absent on disk.
    if (record.worktreePath !== null && record.worktreeRemovedAt === null) {
      if (force) {
        yield* ContainerWorktreeRemoval.removeConfinedWorktree(
          {
            threadId,
            worktreePath: record.worktreePath,
            projectRootPath: record.projectRootPath,
            containerId: record.containerId,
            engineId: record.engineId,
            mode: "delete",
          },
          { runtime, store, spawner: Option.getOrUndefined(spawner) },
        ).pipe(
          Effect.catch((err) =>
            Effect.logWarning("Confined worktree removal deferred; keeping spawn guard armed.", {
              threadId,
              error: err.message,
            }),
          ),
        );
      } else if (yield* ContainerWorktreeRemoval.isWorktreeAbsentOnDisk(record.worktreePath)) {
        yield* store.markWorktreeRemoved(threadId, yield* nowIso);
      }
    }

    pendingRestartByThread.delete(threadId);
    const deleted = yield* store.get(threadId);
    if (deleted !== null) {
      yield* publishThreadUpdate(threadId, {
        type: "update",
        record: deleted,
        purgeAfter: null,
        retentionBlockedReason: null,
        uncommittedFiles: null,
      });
    }
    yield* publishEngineStatusNow().pipe(Effect.ignore);
  });

  const finalizeRetentionPurge = Effect.fnUntraced(function* (
    record: ContainerRecord,
    meta: ContainerStore.ContainerRuntimeMeta | null,
    force: boolean,
    expectedDesiredRevision: number,
  ) {
    const threadId = record.threadId;
    // Atomically re-verify desired_state = 'absent' and unchanged desired_revision after slow
    // inspection/import so a concurrent reopen/unarchive never loses its volumes (Rule #3).
    const claimTs = yield* nowIso;
    const claimed = yield* store.claimRetentionPurge(threadId, expectedDesiredRevision, claimTs);
    if (!claimed) return false;
    yield* purgeOwnedResourcesForRecord(record, meta, force);
    // Keep refs/noli/bases/<slug> pinned across retention purge so reopening the thread can re-seed cleanly.
    yield* cleanupThreadHostAuxFiles(record, { keepBaseRef: true });
    const ts = yield* nowIso;
    yield* store.updateState(threadId, {
      containerId: null,
      configDigest: null,
      homeVolume: null,
      claudeVolume: null,
      codexVolume: null,
      opencodeVolume: null,
      antigravityVolume: null,
      workspaceVolume: null,
      workspaceSeededAt: null,
      workContainerAdmitted: false,
      gitdirVolume: null,
      gitdirSeededAt: null,
      uncommittedFiles: null,
      purgeAfter: null,
      retentionBlockedReason: null,
      lastError: null,
      updatedAt: ts,
    });
    const updated = yield* store.get(threadId);
    if (updated !== null) {
      yield* publishThreadUpdate(threadId, {
        type: "update",
        record: updated,
        workspaceVolume: null,
        workspaceSeededAt: null,
        uncommittedFiles: null,
        purgeAfter: null,
        retentionBlockedReason: null,
      });
    }
    yield* publishEngineStatusNow().pipe(Effect.ignore);
    return true;
  });

  const parkRetentionBlocked = Effect.fnUntraced(function* (
    threadId: ThreadId,
    reason: string,
    counts?: ContainerWorkspaceInspection.WorkspacePreservationCounts,
  ) {
    const ts = yield* nowIso;
    yield* store.updateState(threadId, {
      purgeAfter: null,
      retentionBlockedReason: reason,
      ...(counts !== undefined ? { uncommittedFiles: counts.uncommitted } : {}),
      updatedAt: ts,
    });
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, {
        type: "update",
        record: latest,
        purgeAfter: null,
        retentionBlockedReason: reason,
        ...(counts !== undefined
          ? {
              unimportedCommits: counts.unimportedCommits,
              uncommittedFiles: counts.uncommitted,
            }
          : {}),
      });
    }
    yield* publishEngineStatusNow().pipe(Effect.ignore);
  });

  const processRetentionDueSingleFlight = Effect.fnUntraced(function* (
    threadId: ThreadId,
    options?: { readonly explicitImport?: boolean },
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (isTerminalDeleted(record)) {
      yield* store.updateState(threadId, {
        purgeAfter: null,
        retentionBlockedReason: null,
        updatedAt: yield* nowIso,
      });
      return;
    }
    if (record.desiredState !== "absent" || record.actualState !== "absent") {
      yield* store.updateState(threadId, {
        purgeAfter: null,
        updatedAt: yield* nowIso,
      });
      return;
    }
    const expectedDesiredRevision = record.desiredRevision;
    const meta = yield* store.getRuntimeMeta(threadId);
    const hasOwnedVolumes =
      record.homeVolume !== null ||
      record.gitdirVolume !== null ||
      (meta?.workspaceVolume ?? null) !== null;
    if (!hasOwnedVolumes) {
      yield* store.updateState(threadId, {
        purgeAfter: null,
        retentionBlockedReason: null,
        updatedAt: yield* nowIso,
      });
      return;
    }

    const engineErr = yield* runtime.connectEngine(record.engineId).pipe(
      Effect.as(null),
      Effect.catch((err) => Effect.succeed(err)),
    );
    if (engineErr !== null) {
      yield* parkRetentionBlocked(threadId, `Retention paused: ${errorDetail(engineErr)}`);
      return;
    }

    if (Option.isSome(workspaceInspection)) {
      const inspected = yield* workspaceInspection.value.inspectWorkspace(record);
      if (inspected.status === "unknown") {
        yield* parkRetentionBlocked(threadId, `Retention paused: ${inspected.detail}`);
        return;
      }
      let effectiveCounts = inspected.counts;
      if (inspected.counts.unimportedCommits > 0) {
        const importErr = yield* inspectGitdirCommits(record, "import_and_verify", {
          recordDeleteBlocked: false,
          explicitImport: options?.explicitImport === true,
        }).pipe(
          Effect.as(null),
          Effect.catch((err) => Effect.succeed(err)),
        );
        if (importErr !== null) {
          yield* parkRetentionBlocked(
            threadId,
            `Retention paused while importing commits: ${errorDetail(importErr)}`,
            inspected.counts,
          );
          return;
        }
        const reInspected = yield* workspaceInspection.value.inspectWorkspace(record);
        if (reInspected.status === "unknown") {
          yield* parkRetentionBlocked(
            threadId,
            `Retention paused after import: ${reInspected.detail}`,
          );
          return;
        }
        effectiveCounts = reInspected.counts;
      }
      if (!ContainerWorkspaceInspection.isWorkspaceCleanForPurge(effectiveCounts)) {
        yield* parkRetentionBlocked(
          threadId,
          `Retention paused: workspace has ${ContainerWorkspaceInspection.formatPreservationBlockedReason(effectiveCounts)}.`,
          effectiveCounts,
        );
        return;
      }
    } else {
      if (record.workspaceMode === "volume") {
        yield* parkRetentionBlocked(
          threadId,
          "Retention paused: Inside Docker workspace inspection service is unavailable.",
        );
        return;
      }
      const importErr = yield* inspectGitdirCommits(record, "import_and_verify", {
        recordDeleteBlocked: false,
        explicitImport: options?.explicitImport === true,
      }).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (importErr !== null) {
        yield* parkRetentionBlocked(threadId, `Retention paused: ${errorDetail(importErr)}`);
        return;
      }
    }

    const purgeErr = yield* finalizeRetentionPurge(
      record,
      meta,
      false,
      expectedDesiredRevision,
    ).pipe(
      Effect.as(null),
      Effect.catch((err) => Effect.succeed(err)),
    );
    if (purgeErr !== null) {
      yield* parkRetentionBlocked(
        threadId,
        `Retention paused while purging volumes: ${errorDetail(purgeErr)}`,
      );
    }
  });

  const purgeRetentionDiscardedSingleFlight = Effect.fnUntraced(function* (
    threadId: ThreadId,
    expectedContentDigest: string | null,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container" || isTerminalDeleted(record)) {
      return;
    }
    if (record.desiredState !== "absent") {
      return yield* new ContainerOperationError({
        operation: "importAndPurgeDeleted",
        detail: `Thread ${threadId} is no longer archived and cannot discard retention volumes.`,
      });
    }
    const expectedDesiredRevision = record.desiredRevision;
    yield* runtime.connectEngine(record.engineId);
    const meta = yield* store.getRuntimeMeta(threadId);
    if (record.workspaceMode === "volume") {
      if (Option.isNone(workspaceInspection)) {
        yield* parkRetentionBlocked(
          threadId,
          "Cannot discard Inside Docker volumes: workspace inspection service is unavailable.",
        );
        return yield* new ContainerOperationError({
          operation: "importAndPurgeDeleted",
          detail: "Workspace inspection service is unavailable.",
        });
      }
      const inspected = yield* workspaceInspection.value.inspectWorkspace(record);
      if (inspected.status === "unknown") {
        yield* parkRetentionBlocked(
          threadId,
          `Cannot verify Inside Docker workspace before discard (${inspected.detail}).`,
        );
        return yield* new ContainerOperationError({
          operation: "importAndPurgeDeleted",
          detail: inspected.detail,
        });
      }
      if (expectedContentDigest === null || inspected.contentDigest !== expectedContentDigest) {
        const reason = `Inside Docker workspace changed after discard preview (${ContainerWorkspaceInspection.formatPreservationBlockedReason(inspected.counts)}). Review again.`;
        yield* parkRetentionBlocked(threadId, reason, inspected.counts);
        return yield* new ContainerConfinementError({
          code: "unimported_commits",
          reason,
        });
      }
    }
    const purged = yield* finalizeRetentionPurge(record, meta, true, expectedDesiredRevision);
    if (!purged) {
      return yield* new ContainerOperationError({
        operation: "importAndPurgeDeleted",
        detail: `Thread ${threadId} changed state before archived volumes were discarded; volumes preserved.`,
      });
    }
  });

  // Decision D4 & Rule #6: indexed deadline retention worker. Queries ONLY the single next
  // indexed deadline (`thread_containers_purge_due`), parks on Queue.take when idle (zero polling),
  // and never periodically reinspects `retention_blocked` rows (`purge_after IS NULL`).
  const retentionLoop: Effect.Effect<void> = Effect.gen(function* () {
    while (true) {
      const nextDueResult = yield* store.nextDueRetention().pipe(
        Effect.map((value) => ({ ok: true as const, value })),
        Effect.catchCause((cause) =>
          Effect.logWarning("Retention deadline lookup failed; backing off.", { cause }).pipe(
            Effect.andThen(Effect.sleep(Duration.seconds(5))),
            Effect.as({ ok: false as const }),
          ),
        ),
      );
      if (!nextDueResult.ok) {
        continue;
      }
      const nextDue = nextDueResult.value;
      if (nextDue === null) {
        yield* Queue.take(retentionWake);
        continue;
      }
      const dueMs = Date.parse(nextDue.purgeAfter);
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      if (!Number.isNaN(dueMs) && dueMs > nowMs) {
        yield* Effect.raceFirst(
          Effect.sleep(Duration.millis(Math.max(1, dueMs - nowMs))),
          Queue.take(retentionWake),
        );
        continue;
      }
      yield* runSingleFlight(
        nextDue.threadId,
        processRetentionDueSingleFlight(nextDue.threadId),
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Retention deadline processing failed.", {
            threadId: nextDue.threadId,
            cause,
          }).pipe(
            Effect.andThen(
              parkRetentionBlocked(
                nextDue.threadId,
                "Retention paused due to an unexpected inspection error.",
              ).pipe(Effect.ignoreCause),
            ),
          ),
        ),
      );
    }
  });
  yield* retentionLoop.pipe(Effect.ignoreCause, Effect.forkIn(bgScope));

  const abortLaunchWorktree = Effect.fn("ContainerReconciler.abortLaunchWorktree")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly worktreePath: string;
      readonly projectRootPath: string;
    }) {
      yield* runSingleFlight(
        input.threadId,
        Effect.gen(function* () {
          const current = yield* store.get(input.threadId);
          if (current !== null && current.containerId !== null) {
            yield* broker.detach(input.threadId);
            yield* ingress.closeThread(input.threadId);
            yield* closeThreadPreviews(input.threadId);
            yield* runtime.stopContainer(current.containerId, current.engineId);
            yield* runtime.removeContainer(current.containerId, current.engineId);
            // Retain containerId until removeConfinedWorktree confirms absence and resets binding.
            yield* store.updateState(input.threadId, {
              configDigest: null,
              actualState: "absent",
              updatedAt: yield* nowIso,
            });
          }
          yield* ContainerWorktreeRemoval.removeConfinedWorktree(
            {
              threadId: input.threadId,
              worktreePath: input.worktreePath,
              projectRootPath: input.projectRootPath,
              containerId: current?.containerId ?? null,
              engineId: current?.engineId ?? null,
              mode: "abort_launch",
            },
            { runtime, store, spawner: Option.getOrUndefined(spawner) },
          );
        }),
      );
    },
  );

  const ensureRunning = Effect.fn("ContainerReconciler.ensureRunning")(function* (
    threadId: ThreadId,
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "ensureRunning",
        detail: `Thread ${threadId} is not registered as a container thread.`,
      });
    }
    if (isTerminalDeleted(existing)) {
      return yield* new ContainerOperationError({
        operation: "ensureRunning",
        detail: `Thread ${threadId} is deleted and cannot be started.`,
      });
    }
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
    return yield* runSingleFlight(threadId, reconcileRunningSingleFlight(threadId, false));
  });

  const stopForSettle = Effect.fn("ContainerReconciler.stopForSettle")(function* (
    threadId: ThreadId,
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    if (isTerminalDeleted(existing)) return;
    yield* store.setDesiredState(threadId, "stopped", yield* nowIso);
    yield* runSingleFlight(threadId, reconcileStoppedSingleFlight(threadId));
  });

  const archiveThread = Effect.fn("ContainerReconciler.archiveThread")(function* (
    threadId: ThreadId,
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    if (isTerminalDeleted(existing)) return;
    yield* store.setDesiredState(threadId, "absent", yield* nowIso);
    yield* runSingleFlight(threadId, reconcileArchivedSingleFlight(threadId));
  });

  const unarchiveThread = Effect.fn("ContainerReconciler.unarchiveThread")(function* (
    threadId: ThreadId,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (isTerminalDeleted(record)) return;
    const now = yield* nowIso;
    yield* store.updateState(threadId, {
      purgeAfter: null,
      retentionBlockedReason: null,
      updatedAt: now,
    });
    yield* store.setDesiredState(threadId, "running", now);
    yield* wakeRetentionWorker();
    yield* runSingleFlight(threadId, reconcileRunningSingleFlight(threadId, false)).pipe(
      Effect.ignore,
    );
  });

  const rebuildThread = Effect.fn("ContainerReconciler.rebuildThread")(function* (
    threadId: ThreadId,
    options?: { readonly clearHome?: boolean },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "rebuildThread",
        detail: `Thread ${threadId} is not registered as a container thread.`,
      });
    }
    if (isTerminalDeleted(existing)) {
      return yield* new ContainerOperationError({
        operation: "rebuildThread",
        detail: `Thread ${threadId} is deleted and cannot be rebuilt.`,
      });
    }
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
    return yield* runSingleFlight(
      threadId,
      reconcileRunningSingleFlight(threadId, true, options?.clearHome === true),
    );
  });

  const deleteThread = Effect.fn("ContainerReconciler.deleteThread")(function* (
    threadId: ThreadId,
    options?: {
      readonly force?: boolean;
      readonly expectedDesiredRevision?: number;
      readonly expectedContentDigest?: string | null;
    },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    const force = options?.force === true;
    const accepted = yield* store.setDesiredState(threadId, "deleted", yield* nowIso, {
      forceDelete: force,
      expectedDesiredRevision: options?.expectedDesiredRevision,
    });
    if (!accepted) {
      const latest = yield* store.get(threadId);
      if (
        latest === null ||
        latest.actualState === "deleted" ||
        latest.desiredState !== "deleted"
      ) {
        return;
      }
      if (
        options?.expectedDesiredRevision !== undefined &&
        latest.desiredRevision > options.expectedDesiredRevision
      ) {
        return;
      }
    }
    yield* runSingleFlight(
      threadId,
      reconcileDeletedSingleFlight(threadId, force, options?.expectedContentDigest),
    );
  });

  const reconcileDesiredState = Effect.fn("ContainerReconciler.reconcileDesiredState")(function* (
    threadId: ThreadId,
    desiredState: ContainerDesiredState,
    options?: { readonly expectedDesiredRevision?: number },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    const now = yield* nowIso;
    const accepted = yield* store.setDesiredState(threadId, desiredState, now, {
      expectedDesiredRevision: options?.expectedDesiredRevision,
    });
    if (!accepted) {
      const latest = yield* store.get(threadId);
      if (latest === null || latest.desiredState !== desiredState) return;
      if (
        options?.expectedDesiredRevision !== undefined &&
        latest.desiredRevision > options.expectedDesiredRevision
      ) {
        return;
      }
    }
    // Clear any archived retention deadline or pause banner whenever leaving archived state.
    if (desiredState !== "absent") {
      yield* store.updateState(threadId, {
        purgeAfter: null,
        retentionBlockedReason: null,
        updatedAt: now,
      });
      yield* wakeRetentionWorker();
    }
    yield* reconcileLatestForThread(threadId);
  });

  const reconcileLatestForThread = Effect.fnUntraced(function* (threadId: ThreadId) {
    yield* runSingleFlight(
      threadId,
      Effect.gen(function* () {
        const current = yield* store.get(threadId);
        if (current === null || current.executionTarget !== "container") return;
        const meta = yield* store.getRuntimeMeta(threadId);
        const clearHomePending =
          meta?.clearHomePending === true && current.actualState !== "deleted";
        if (current.desiredState === current.actualState && !clearHomePending) return;
        const desired: ContainerDesiredState = current.desiredState;
        switch (desired) {
          case "stopped":
            if (clearHomePending) {
              yield* clearHomeVolumesSafe(threadId, current).pipe(Effect.ignore);
            }
            if (current.desiredState !== current.actualState) {
              yield* reconcileStoppedSingleFlight(threadId);
            }
            return;
          case "absent":
            if (clearHomePending) {
              yield* clearHomeVolumesSafe(threadId, current).pipe(Effect.ignore);
            }
            if (current.desiredState !== current.actualState) {
              yield* reconcileArchivedSingleFlight(threadId);
            }
            return;
          case "deleted":
            // Honor persisted force_delete across restarts; non-forced rows stay commit-protected.
            yield* reconcileDeletedSingleFlight(threadId, current.forceDelete).pipe(Effect.ignore);
            return;
          case "running":
            yield* reconcileRunningSingleFlight(threadId, clearHomePending, clearHomePending).pipe(
              Effect.ignore,
            );
            return;
        }
      }),
    );
  });

  const reconcilePending = Effect.fn("ContainerReconciler.reconcilePending")(function* (options?: {
    readonly recordLegacyExecutionTarget?: (threadId: ThreadId) => Effect.Effect<void>;
  }) {
    // M1 -> M2 startup migration: fold legacy active `scope = 'project'` grants into containerPolicy.
    const legacyProjectGrants = yield* store.listActiveLegacyProjectGrants();
    if (legacyProjectGrants.length > 0 && Option.isSome(serverSettings)) {
      const migratedNow = yield* nowIso;
      const migrated = yield* serverSettings.value
        .updateContainerPolicy((policy) => {
          const nextProjects = { ...policy.projects };
          for (const grant of legacyProjectGrants) {
            const existing = nextProjects[grant.projectId] ?? {
              allowedSites: [],
              sharedFolders: [],
            };
            if (grant.kind === "site") {
              const normalized = normalizeContainerSiteHost(grant.target);
              if (
                normalized !== null &&
                !CONTAINER_DEFAULT_GATEWAY_HOSTS.includes(normalized) &&
                !existing.allowedSites.includes(normalized)
              ) {
                nextProjects[grant.projectId] = {
                  ...existing,
                  allowedSites: [...existing.allowedSites, normalized],
                };
              }
            } else if (grant.kind === "folder") {
              const mode = grant.mode ?? "ro";
              const idx = existing.sharedFolders.findIndex((f) => f.path === grant.target);
              if (idx < 0) {
                nextProjects[grant.projectId] = {
                  ...existing,
                  sharedFolders: [...existing.sharedFolders, { path: grant.target, mode }],
                };
              } else if (existing.sharedFolders[idx]?.mode === "rw" && mode === "ro") {
                // Prefer least-privilege ('ro' over 'rw'), matching migration 011 deduplication.
                nextProjects[grant.projectId] = {
                  ...existing,
                  sharedFolders: existing.sharedFolders.map((entry, i) =>
                    i === idx ? { ...entry, mode: "ro" as const } : entry,
                  ),
                };
              }
            }
          }
          return { ...policy, projects: nextProjects };
        })
        .pipe(
          Effect.as(true),
          Effect.catchCause((cause) =>
            Effect.logWarning(
              "Failed to fold legacy project container grants into policy.",
              cause,
            ).pipe(Effect.as(false)),
          ),
        );
      if (migrated) {
        for (const grant of legacyProjectGrants) {
          yield* store.revokeGrant(grant.id, migratedNow);
        }
      }
    }

    // M1 -> M2 startup backfill: emit immutable executionTarget for legacy container threads.
    if (options?.recordLegacyExecutionTarget !== undefined && Option.isSome(projectionStore)) {
      const activeContainers = yield* store.listAllActiveContainers();
      for (const rec of activeContainers) {
        const thread = yield* projectionStore.value
          .findThread(rec.threadId)
          .pipe(Effect.orElseSucceed(() => null));
        if (thread !== null && thread.executionTarget === undefined) {
          yield* options.recordLegacyExecutionTarget(rec.threadId).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Failed to backfill executionTarget for M1 container thread.", {
                threadId: rec.threadId,
                cause,
              }),
            ),
          );
        }
      }
    }

    const pending = yield* store.listPendingReconcile();
    for (const record of pending) {
      yield* reconcileLatestForThread(record.threadId);
    }

    // F5 recovery: release guards for deleted rows whose worktree is already ENOENT (M1 rows or
    // externally deleted folders) and retry transient forced worktree removal failures.
    const awaitingWorktreeRemoval = yield* store.listDeletedAwaitingWorktreeRemoval();
    for (const rec of awaitingWorktreeRemoval) {
      if (rec.worktreePath === null) continue;
      const absentOnDisk = yield* ContainerWorktreeRemoval.isWorktreeAbsentOnDisk(rec.worktreePath);
      if (absentOnDisk) {
        yield* store.markWorktreeRemoved(rec.threadId, yield* nowIso);
      } else if (rec.forceDelete) {
        yield* runSingleFlight(
          rec.threadId,
          Effect.gen(function* () {
            const latest = yield* store.get(rec.threadId);
            if (
              latest === null ||
              !latest.forceDelete ||
              latest.worktreePath === null ||
              latest.worktreeRemovedAt !== null
            ) {
              return;
            }
            yield* ContainerWorktreeRemoval.removeConfinedWorktree(
              {
                threadId: latest.threadId,
                worktreePath: latest.worktreePath,
                projectRootPath: latest.projectRootPath,
                containerId: latest.containerId,
                engineId: latest.engineId,
                mode: "delete",
              },
              { runtime, store, spawner: Option.getOrUndefined(spawner) },
            );
          }).pipe(
            Effect.catch((err) =>
              Effect.logWarning("Retried confined worktree removal still deferred.", {
                threadId: rec.threadId,
                error: err.message,
              }),
            ),
          ),
        );
      }
    }

    const cutoff = DateTime.formatIso(
      DateTime.subtractDuration(yield* DateTime.now, DELETED_ROW_RETENTION),
    );
    yield* store.pruneOldDeleted(cutoff);
    yield* wakeRetentionWorker();
  });

  const syncEgressPolicy = Effect.fn("ContainerReconciler.syncEgressPolicy")(function* (
    threadId: ThreadId,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    const { effective, gatewayHosts } = yield* resolveEffectiveForRecord(record);
    const gitHosts = [...(yield* resolveGitHostsForRecord(record))];
    const allowedHosts = subtractGatewayHosts(effective.allowedHosts, gitHosts, gatewayHosts);
    const restrictedEnv =
      Option.isSome(gitAuthz) && record.projectRootPath !== null
        ? ContainerBroker.buildRestrictedGitEnv(
            (yield* gitAuthz.value
              .getActiveGitContext({
                threadId,
                projectRootPath: record.projectRootPath,
              })
              .pipe(Effect.orElseSucceed(() => null)))?.gitConfigEnv ?? {},
          )
        : [];
    if (record.actualState === "running") {
      // Always send restrictedEnv (including []) so cleared git config removes stale broker overrides.
      yield* broker.updatePolicy({
        threadId,
        allowedHosts,
        gatewayHosts,
        gitHosts,
        restrictedEnv,
      });
    }
    yield* publishThreadUpdate(threadId, {
      type: "update",
      grants: effective.effectiveGrants,
    });
  });

  if (Option.isSome(modelGateway) && modelGateway.value.changes !== undefined) {
    yield* modelGateway.value.changes.pipe(
      Stream.runForEach((threadId) => syncEgressPolicy(threadId).pipe(Effect.ignoreCause)),
      Effect.forkIn(bgScope, { startImmediately: true }),
    );
  }

  // Event-driven live settings push (Rule #6: zero idle polling). Per-event catchCause keeps the
  // stream alive even if a single policy push fails or hits a defect.
  if (Option.isSome(serverSettings)) {
    const initialSettings = yield* readServerSettings();
    let previousPolicy: ContainerPolicy = initialSettings.containerPolicy;
    let previousDockerEngine = initialSettings.dockerEngine;
    let previousSettings = initialSettings;
    const changes = yield* serverSettings.value.subscribeChanges.pipe(Scope.provide(bgScope));
    yield* Stream.runForEach(changes, (nextSettings) =>
      Effect.gen(function* () {
        if (nextSettings.dockerEngine !== previousDockerEngine) {
          previousDockerEngine = nextSettings.dockerEngine;
          if (Option.isSome(engineWatch)) {
            yield* engineWatch.value.probeNow.pipe(Effect.ignoreCause, Effect.forkIn(bgScope));
          }
          yield* publishEngineStatusNow().pipe(Effect.ignore, Effect.forkIn(bgScope));
        }
        // Reconcile archived retention deadlines ONLY when archivedRetention changed (Rule #6).
        const prevGlobalRetention = previousSettings.containerPreferences.archivedRetention;
        const nextGlobalRetention = nextSettings.containerPreferences.archivedRetention;
        const prevProjectOverrides = previousSettings.projectSettingsOverrides;
        const nextProjectOverrides = nextSettings.projectSettingsOverrides;
        const projectRetentionChanged = (() => {
          if (prevGlobalRetention !== nextGlobalRetention) return true;
          const keys = new Set([
            ...Object.keys(prevProjectOverrides),
            ...Object.keys(nextProjectOverrides),
          ]);
          for (const key of keys) {
            const p =
              prevProjectOverrides[key as ProjectId]?.containerPreferences?.archivedRetention;
            const n =
              nextProjectOverrides[key as ProjectId]?.containerPreferences?.archivedRetention;
            if (p !== n) return true;
          }
          return false;
        })();
        previousSettings = nextSettings;
        if (projectRetentionChanged) {
          const archivedRows = yield* store.listArchivedForRetention();
          const now = yield* DateTime.now;
          const nowStr = DateTime.formatIso(now);
          let scheduleChanged = false;
          for (const row of archivedRows) {
            if (row.retentionBlockedReason !== null) continue;
            const resolvedRetention = resolveProjectSettings(nextSettings, row.record.projectId)
              .settings.containerPreferences.archivedRetention;
            const dur = retentionDurationFor(resolvedRetention);
            // Anchor deadlines to the thread's stable archivedAt so policy toggles never reset the clock.
            const archivedThread = Option.isSome(projectionStore)
              ? yield* projectionStore.value
                  .findThread(row.record.threadId)
                  .pipe(Effect.orElseSucceed(() => null))
              : null;
            const baseMs =
              archivedThread?.archivedAt != null
                ? DateTime.toEpochMillis(archivedThread.archivedAt)
                : Date.parse(row.record.updatedAt);
            const baseTime = Number.isNaN(baseMs) ? now : DateTime.makeUnsafe(baseMs);
            const desiredPurgeAfter =
              dur !== null ? DateTime.formatIso(DateTime.addDuration(baseTime, dur)) : null;
            if (desiredPurgeAfter !== row.purgeAfter) {
              yield* store.updateState(row.record.threadId, {
                purgeAfter: desiredPurgeAfter,
                updatedAt: nowStr,
              });
              yield* publishThreadUpdate(row.record.threadId, {
                type: "update",
                purgeAfter: desiredPurgeAfter,
              });
              scheduleChanged = true;
            }
          }
          if (scheduleChanged) {
            yield* wakeRetentionWorker();
          }
        }
        const nextPolicy = nextSettings.containerPolicy;
        // Re-check managed-home overlays on settings changes so edited skills/configs flag pendingRestart.
        if (Option.isSome(overlays)) {
          const allRunning = yield* store.listRunning();
          yield* Effect.forEach(
            allRunning,
            (rec) =>
              Effect.gen(function* () {
                const meta = yield* store.getRuntimeMeta(rec.threadId);
                if (meta?.overlayMounted === null || meta?.overlayMounted === undefined) return;
                const built = yield* overlays.value
                  .buildForThread(rec.threadId, { antigravity: true })
                  .pipe(Effect.orElseSucceed(() => null));
                if (built === null) return;
                overlayOmittedByThread.set(rec.threadId, built.omitted);
                if (meta.overlayDesired !== built.digest) {
                  yield* store.updateState(rec.threadId, {
                    overlayDesired: built.digest,
                    updatedAt: yield* nowIso,
                  });
                }
                if (built.digest !== meta.overlayMounted) {
                  pendingRestartByThread.add(rec.threadId);
                  yield* publishThreadUpdate(rec.threadId, {
                    type: "update",
                    pendingRestart: true,
                    omitted: [...built.omitted, ...getOmittedMcpServersForThread(rec.threadId)],
                  });
                }
              }),
            { concurrency: 4, discard: true },
          );
        }
        if (sameContainerPolicy(previousPolicy, nextPolicy)) return;
        const prev = previousPolicy;
        previousPolicy = nextPolicy;
        const machineChanged =
          prev.sitesPreset !== nextPolicy.sitesPreset ||
          prev.image !== nextPolicy.image ||
          !sameStringList(prev.allowedSites, nextPolicy.allowedSites) ||
          !sameSharedFolderRules(prev.sharedFolders, nextPolicy.sharedFolders);
        const running = yield* store.listRunning();
        const affected = running.filter((rec) => {
          if (machineChanged) return true;
          return !sameProjectPolicy(
            prev.projects[rec.projectId],
            nextPolicy.projects[rec.projectId],
          );
        });
        yield* Effect.forEach(
          affected,
          (rec) =>
            Effect.gen(function* () {
              const restartFieldsChanged =
                !sameSharedFolderRules(prev.sharedFolders, nextPolicy.sharedFolders) ||
                !sameSharedFolderRules(
                  prev.projects[rec.projectId]?.sharedFolders ?? [],
                  nextPolicy.projects[rec.projectId]?.sharedFolders ?? [],
                ) ||
                (prev.image ?? null) !== (nextPolicy.image ?? null) ||
                (prev.projects[rec.projectId]?.image ?? null) !==
                  (nextPolicy.projects[rec.projectId]?.image ?? null);
              if (restartFieldsChanged) {
                pendingRestartByThread.add(rec.threadId);
                yield* publishThreadUpdate(rec.threadId, {
                  type: "update",
                  pendingRestart: true,
                });
              }
              yield* syncEgressPolicy(rec.threadId).pipe(
                Effect.catchCause((cause) =>
                  Effect.logWarning("Failed to push updated container egress policy.", {
                    threadId: rec.threadId,
                    cause,
                  }),
                ),
              );
            }),
          { concurrency: 4, discard: true },
        );
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Failed to process containerPolicy settings change event.", cause),
        ),
      ),
    ).pipe(Effect.forkIn(bgScope));
  }

  const getEngineStatus = Effect.fn("ContainerReconciler.getEngineStatus")(function* () {
    const retained = yield* store.countRetainedDeletes();
    return yield* runtime.probeEngineStatus(retained);
  });

  const retryEngine = Effect.fn("ContainerReconciler.retryEngine")(function* () {
    if (runtime.invalidateEngineCache !== undefined) {
      yield* runtime.invalidateEngineCache();
    }
    if (Option.isSome(engineWatch)) {
      yield* engineWatch.value.probeNow.pipe(Effect.ignoreCause, Effect.forkIn(bgScope));
    }
    yield* reconcilePending().pipe(Effect.forkIn(bgScope));
    return yield* publishEngineStatusNow();
  });

  // Subscribe to PubSub BEFORE taking initial snapshot so no transition is dropped.
  const subscribeEngineStatus = (): Stream.Stream<ContainerEngineStatus> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(engineStatusPubSub);
        const initial = yield* getEngineStatus();
        return Stream.concat(Stream.make(initial), Stream.fromSubscription(subscription));
      }),
    );

  const buildSnapshot = Effect.fnUntraced(function* (
    threadId: ThreadId,
  ): Effect.fn.Return<ContainerThreadSnapshot, ContainerError> {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") {
      if (Option.isSome(hostFork)) {
        const forkSummary = yield* hostFork.value.summary(threadId);
        if (forkSummary !== null) {
          const checkedAt = yield* nowIso;
          const sourceRecord = yield* store.get(forkSummary.sourceThreadId);
          return {
            record: {
              threadId,
              projectId: sourceRecord?.projectId ?? ProjectId.make("host-fork"),
              executionTarget: "host",
              workspaceMode: "bind_worktree",
              worktreePath: null,
              projectRootPath: sourceRecord?.projectRootPath ?? null,
              containerId: null,
              engineId: null,
              image: sourceRecord?.image ?? "",
              toolsVolume: null,
              gitdirVolume: null,
              homeVolume: null,
              baseRef: sourceRecord?.baseRef ?? null,
              baseCommit: sourceRecord?.baseCommit ?? null,
              generation: 0,
              revision: 1,
              desiredRevision: 1,
              configDigest: null,
              forceDelete: false,
              deleteBlockedReason: null,
              worktreeRemovedAt: null,
              desiredState: "stopped",
              actualState: "stopped",
              taintReason: null,
              lastError: null,
              createdAt: checkedAt,
              updatedAt: checkedAt,
            },
            engineStatus: {
              status: "ready",
              product: "unknown",
              endpoint: "",
              retainedDeletes: 0,
              checkedAt,
            },
            startedAt: null,
            imageDigest: null,
            grants: [],
            accounts: [],
            ports: [],
            blocked: [],
            blockedTotal: 0,
            blockedNextCursor: null,
            unimportedCommits: null,
            uncommittedFiles: null,
            recentOperations: [],
            omitted: [],
            pendingRestart: false,
            hostFork: forkSummary,
          };
        }
      }
      return yield* new ContainerOperationError({
        operation: "subscribeState",
        detail: `Thread ${threadId} is not a container thread.`,
      });
    }
    const [engineStatus, resolved, meta, runtimeMeta, blockedPage, gitHosts] = yield* Effect.all([
      getEngineStatus(),
      resolveEffectiveForRecord(record),
      record.containerId !== null && record.actualState === "running"
        ? runtime.inspectContainerMetadata(record.containerId, record.engineId)
        : Effect.succeed({ startedAt: null, imageDigest: null }),
      store.getRuntimeMeta(threadId),
      store.listBlockedHits({ threadId, cursor: null, limit: 50 }),
      resolveGitHostsForRecord(record),
    ]);
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    const opsCutoffIso = DateTime.formatIso(
      DateTime.subtractDuration(now, Duration.millis(RECENT_OPERATIONS_TTL_MS)),
    );
    const durableOps = yield* store.listRecentOperations(
      threadId,
      opsCutoffIso,
      RECENT_OPERATIONS_MAX,
    );
    const mergedOpsById = new Map<string, ContainerOperationRecord>();
    for (const op of durableOps) mergedOpsById.set(op.commandId, op);
    for (const op of recentOps.list(threadId, nowMs)) mergedOpsById.set(op.commandId, op);
    const overlayDrifted =
      runtimeMeta !== null &&
      runtimeMeta.overlayDesired !== null &&
      runtimeMeta.overlayMounted !== null &&
      runtimeMeta.overlayDesired !== runtimeMeta.overlayMounted;
    const omitted: Array<ContainerOmittedItem> = [
      ...(overlayOmittedByThread.get(threadId) ?? []),
      ...getOmittedMcpServersForThread(threadId),
    ];
    return {
      record,
      engineStatus,
      startedAt: meta.startedAt,
      imageDigest: meta.imageDigest,
      grants: resolved.effective.effectiveGrants,
      accounts: [],
      ports: [],
      blocked: blockedPage.rows.map((row) => classifyBlockedRow(threadId, row, gitHosts)),
      blockedTotal: blockedPage.total,
      blockedNextCursor: blockedPage.nextCursor,
      unimportedCommits: null,
      uncommittedFiles: runtimeMeta?.uncommittedFiles ?? null,
      recentOperations: [...mergedOpsById.values()],
      omitted,
      pendingRestart: pendingRestartByThread.has(threadId) || overlayDrifted,
      hostFork: Option.isSome(hostFork) ? yield* hostFork.value.summaryForSource(threadId) : null,
      workspaceVolume: runtimeMeta?.workspaceVolume ?? null,
      workspaceSeededAt: runtimeMeta?.workspaceSeededAt ?? null,
      purgeAfter: runtimeMeta?.purgeAfter ?? null,
      retentionBlockedReason: runtimeMeta?.retentionBlockedReason ?? null,
    };
  });

  const subscribeState = (threadId: ThreadId): Stream.Stream<ContainerStateEvent, ContainerError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(statePubSub);
        const snapshot = yield* buildSnapshot(threadId);
        const initial: ContainerStateEvent = { type: "snapshot", snapshot };
        return Stream.concat(
          Stream.make(initial),
          Stream.fromSubscription(subscription).pipe(
            Stream.filter((entry) => entry.threadId === threadId),
            Stream.map((entry) => entry.event),
          ),
        );
      }),
    );

  const subscribeStats = (
    _threadId: ThreadId,
  ): Stream.Stream<ContainerStatsEvent, ContainerError> => Stream.empty;

  const subscribeLogs = (
    _input: ContainerSubscribeLogsInput,
  ): Stream.Stream<ContainerLogEvent, ContainerError> => Stream.empty;

  const listBlocked = Effect.fn("ContainerReconciler.listBlocked")(function* (
    input: ContainerListBlockedInput,
  ): Effect.fn.Return<ContainerListBlockedResult, ContainerError> {
    const record = yield* store.get(input.threadId);
    const gitHosts = record !== null ? yield* resolveGitHostsForRecord(record) : new Set<string>();
    const page = yield* store.listBlockedHits({
      threadId: input.threadId,
      cursor: input.cursor ?? null,
      limit: input.limit ?? 50,
    });
    return {
      entries: page.rows.map((row) => classifyBlockedRow(input.threadId, row, gitHosts)),
      total: page.total,
      nextCursor: page.nextCursor,
    };
  });

  const findDuplicateOperation = Effect.fnUntraced(function* (
    threadId: ThreadId,
    commandId: CommandId,
  ) {
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    const inMemory = recentOps.find(threadId, commandId, nowMs);
    if (inMemory !== null) {
      return { commandId: inMemory.commandId } satisfies ContainerOperationAccepted;
    }
    const durable = yield* store.getOperation(commandId);
    if (durable !== null) {
      return { commandId: durable.commandId } satisfies ContainerOperationAccepted;
    }
    return null;
  });

  const runBackgroundOperation = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly kind: ContainerOperationKind;
    readonly grantId?: string | undefined;
    readonly work: Effect.Effect<void, ContainerError>;
  }) {
    const startedNow = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(startedNow);
    const updatedAt = DateTime.formatIso(startedNow);
    const settle = Effect.fn("ContainerReconciler.settleOperation")(function* (
      exit: Exit.Exit<void, ContainerError>,
    ) {
      const doneNow = yield* DateTime.now;
      const doneIso = DateTime.formatIso(doneNow);
      const retentionCutoffIso = DateTime.formatIso(
        DateTime.subtractDuration(doneNow, OPERATION_RECEIPT_RETENTION),
      );
      const error = Exit.match(exit, {
        onSuccess: () => undefined,
        onFailure: (cause) => {
          if (Cause.hasInterruptsOnly(cause)) {
            return "Operation interrupted.";
          }
          const squashed = Cause.squash(cause);
          return squashed instanceof Error ? squashed.message : String(squashed);
        },
      });
      const ok = Exit.isSuccess(exit);
      yield* store.settleOperation({
        commandId: input.commandId,
        threadId: input.threadId,
        status: ok ? "succeeded" : "failed",
        updatedAt: doneIso,
        error,
        grantId: input.grantId,
        retentionCutoffIso,
        maxSettledPerThread: OPERATION_RECEIPT_MAX_PER_THREAD,
      });
      const settled = recentOps.settle(
        input.threadId,
        {
          commandId: input.commandId,
          kind: input.kind,
          ok,
          updatedAt: doneIso,
          ...(error === undefined ? {} : { error }),
          grantId: input.grantId,
        },
        DateTime.toEpochMillis(doneNow),
      );
      yield* publishThreadUpdate(input.threadId, {
        type: "update",
        settledOperations: [settled],
      });
    });
    // Protect receipt persistence -> background fiber fork from interruption so a caller cancel
    // can never leave a durable 'pending' receipt without a fiber running its onExit settlement.
    return yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const receipt = yield* store.recordOperationIfAbsent({
          commandId: input.commandId,
          threadId: input.threadId,
          kind: input.kind,
          updatedAt,
          grantId: input.grantId,
        });
        if (!receipt.inserted) {
          return { commandId: receipt.record.commandId } satisfies ContainerOperationAccepted;
        }
        recentOps.recordPending(
          input.threadId,
          {
            commandId: input.commandId,
            kind: input.kind,
            updatedAt,
            grantId: input.grantId,
          },
          nowMs,
        );
        let settled = false;
        const settleOnce = Effect.fnUntraced(function* (exit: Exit.Exit<void, ContainerError>) {
          if (settled) return;
          settled = true;
          yield* settle(exit).pipe(Effect.ignoreCause);
        });
        // Start immediately up to yieldNow so onExit is installed synchronously before forkIn
        // returns (keeping input.work async while ensuring shutdown cannot skip settlement).
        let onExitInstalled = false;
        const child = Effect.uninterruptibleMask((restore) =>
          Effect.sync(() => {
            onExitInstalled = true;
          }).pipe(
            Effect.andThen(
              restore(Effect.yieldNow.pipe(Effect.andThen(Effect.interruptible(input.work)))),
            ),
            Effect.onExit((exit) => settleOnce(exit)),
          ),
        );
        yield* child.pipe(Effect.ignoreCause, Effect.forkIn(bgScope, { startImmediately: true }));
        if (!onExitInstalled && !settled) {
          yield* settleOnce(Exit.interrupt());
        }
        return { commandId: input.commandId } satisfies ContainerOperationAccepted;
      }),
    );
  });

  const requestRestart = Effect.fn("ContainerReconciler.requestRestart")(function* (
    input: ContainerRestartInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "restart",
        detail: `Thread ${input.threadId} is not a container thread.`,
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "restart",
      work: rebuildThread(input.threadId, { clearHome: false }).pipe(Effect.asVoid),
    });
  });

  const requestRebuild = Effect.fn("ContainerReconciler.requestRebuild")(function* (
    input: ContainerRebuildInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "rebuild",
        detail: `Thread ${input.threadId} is not a container thread.`,
      });
    }
    // Rule #1 & Server v2 §5.4: durably persist clearHome intent BEFORE acknowledging acceptance.
    if (input.clearHome === true) {
      yield* store.updateState(input.threadId, {
        clearHomePending: true,
        updatedAt: yield* nowIso,
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "rebuild",
      work: rebuildThread(input.threadId, { clearHome: input.clearHome }).pipe(Effect.asVoid),
    });
  });

  const requestImportCommits = Effect.fn("ContainerReconciler.requestImportCommits")(function* (
    input: ContainerImportCommitsInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "importCommits",
        detail: `Thread ${input.threadId} is not a container thread.`,
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "import_commits",
      work: runSingleFlight(
        input.threadId,
        Effect.gen(function* () {
          const current = yield* store.get(input.threadId);
          if (current === null) return;
          // Manual commit import never pollutes delete_blocked_reason and may fast-forward the
          // recorded thread branch via compare-and-swap (Server v2 §6.5).
          yield* inspectGitdirCommits(current, "import_and_verify", {
            recordDeleteBlocked: false,
            explicitImport: true,
          });
          if (Option.isSome(workspaceInspection)) {
            const fresh = yield* workspaceInspection.value.inspectWorkspace(current);
            if (fresh.status === "inspected") {
              const currentMeta = yield* store.getRuntimeMeta(input.threadId);
              const nowClean = ContainerWorkspaceInspection.isWorkspaceCleanForPurge(fresh.counts);
              const clearingRetentionBlock =
                currentMeta?.retentionBlockedReason != null && nowClean;
              const nextBlocked = clearingRetentionBlock
                ? null
                : (currentMeta?.retentionBlockedReason ?? null);
              let nextPurgeAfter = currentMeta?.purgeAfter ?? null;
              if (clearingRetentionBlock && current.desiredState === "absent") {
                const settings = yield* readServerSettings();
                const resolvedRetention = resolveProjectSettings(settings, current.projectId)
                  .settings.containerPreferences.archivedRetention;
                const dur = retentionDurationFor(resolvedRetention);
                if (dur === null) {
                  nextPurgeAfter = null;
                } else {
                  const nowDt = yield* DateTime.now;
                  const archivedThread = Option.isSome(projectionStore)
                    ? yield* projectionStore.value
                        .findThread(input.threadId)
                        .pipe(Effect.orElseSucceed(() => null))
                    : null;
                  const baseMs =
                    archivedThread?.archivedAt != null
                      ? DateTime.toEpochMillis(archivedThread.archivedAt)
                      : DateTime.toEpochMillis(nowDt);
                  const deadlineDt = DateTime.addDuration(DateTime.makeUnsafe(baseMs), dur);
                  nextPurgeAfter = DateTime.formatIso(
                    DateTime.toEpochMillis(deadlineDt) <= DateTime.toEpochMillis(nowDt)
                      ? nowDt
                      : deadlineDt,
                  );
                }
              }
              yield* store.updateState(input.threadId, {
                uncommittedFiles:
                  current.workspaceMode === "volume" ? fresh.counts.uncommitted : null,
                ...(clearingRetentionBlock
                  ? { retentionBlockedReason: null, purgeAfter: nextPurgeAfter }
                  : {}),
                updatedAt: yield* nowIso,
              });
              if (clearingRetentionBlock && nextPurgeAfter !== null) {
                yield* wakeRetentionWorker();
              }
              yield* publishThreadUpdate(input.threadId, {
                type: "update",
                unimportedCommits: fresh.counts.unimportedCommits,
                uncommittedFiles:
                  current.workspaceMode === "volume" ? fresh.counts.uncommitted : null,
                retentionBlockedReason: nextBlocked,
                ...(clearingRetentionBlock ? { purgeAfter: nextPurgeAfter } : {}),
              });
              return;
            }
          }
          yield* publishThreadUpdate(input.threadId, {
            type: "update",
            unimportedCommits: 0,
          });
        }),
      ),
    });
  });

  const requestGrantSite = Effect.fn("ContainerReconciler.requestGrantSite")(function* (
    input: ContainerGrantSiteInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "grantSite",
        detail: `Thread ${input.threadId} is not a container thread.`,
      });
    }
    const normalized = normalizeContainerSiteHost(input.host);
    const gitHosts = yield* resolveGitHostsForRecord(existing);
    const gatewayHosts = yield* gatewayHostsForThread(existing.threadId);
    if (normalized === null || gatewayHosts.includes(normalized) || gitHosts.has(normalized)) {
      return yield* new ContainerOperationError({
        operation: "grantSite",
        detail: `Site ${input.host} cannot be granted for generic container egress.`,
      });
    }
    // Rule #1: persist durable grant/policy intent BEFORE acknowledging acceptance.
    let persistedGrantId: string | undefined;
    if (input.scope === "project") {
      if (Option.isNone(serverSettings)) {
        return yield* new ContainerOperationError({
          operation: "grantSite",
          detail: "ServerSettingsService is unavailable for project policy updates.",
        });
      }
      yield* serverSettings.value
        .updateContainerPolicy((policy) => {
          const currentProject = policy.projects[existing.projectId] ?? {
            allowedSites: [],
            sharedFolders: [],
          };
          const nextSites = currentProject.allowedSites.includes(normalized)
            ? currentProject.allowedSites
            : [...currentProject.allowedSites, normalized];
          return {
            ...policy,
            projects: {
              ...policy.projects,
              [existing.projectId]: {
                ...currentProject,
                allowedSites: nextSites,
              },
            },
          };
        })
        .pipe(
          Effect.mapError(
            (err) => new ContainerOperationError({ operation: "grantSite", detail: err.message }),
          ),
        );
    } else {
      persistedGrantId = (yield* store.insertGrant({
        id: `grant_${NodeCrypto.randomUUID()}`,
        scope: "thread",
        threadId: input.threadId,
        projectId: existing.projectId,
        kind: "site",
        target: normalized,
        mode: null,
        createdAt: yield* nowIso,
        revokedAt: null,
      })).id;
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "grant_site",
      grantId: persistedGrantId,
      work: syncEgressPolicy(input.threadId),
    });
  });

  const reconcileMountChange = Effect.fnUntraced(function* (threadId: ThreadId) {
    yield* runSingleFlight(
      threadId,
      Effect.gen(function* () {
        const current = yield* store.get(threadId);
        if (current === null || isTerminalDeleted(current)) return;
        if (current.desiredState === "running") {
          // Rechecked inside single-flight: recreate without overwriting desiredState.
          yield* startAndAttachSingleFlight(current, true, false);
          return;
        }
        if (current.containerId === null) return;
        yield* stopBlockedWatcher(threadId);
        if (Option.isSome(gitAuthz)) {
          yield* gitAuthz.value.clearThreadTokens(threadId);
        }
        yield* broker.detach(threadId);
        yield* ingress.closeThread(threadId);
        yield* closeThreadPreviews(threadId);
        yield* runtime.stopContainer(current.containerId, current.engineId);
        yield* runtime.removeContainer(current.containerId, current.engineId);
        yield* store.updateState(threadId, {
          containerId: null,
          configDigest: null,
          actualState: "absent",
          updatedAt: yield* nowIso,
        });
        const updated = yield* store.get(threadId);
        if (updated !== null) {
          yield* publishThreadUpdate(threadId, { type: "update", record: updated });
        }
      }),
    );
  });

  // Server Addendum #1 & #5: container_grants is thread-only; thread folder revocation immediately
  // stops and recreates a running container (or removes a stopped container without booting it)
  // so the host bind mount is removed right away.
  const requestRevokeGrant = Effect.fn("ContainerReconciler.requestRevokeGrant")(function* (
    input: ContainerRevokeGrantInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const grant = yield* store.getGrant(input.grantId);
    if (
      grant === null ||
      grant.revokedAt !== null ||
      grant.scope !== "thread" ||
      grant.threadId !== input.threadId
    ) {
      return yield* new ContainerOperationError({
        operation: "revokeGrant",
        detail: `Grant ${input.grantId} is not an active thread-scoped grant on thread ${input.threadId}.`,
      });
    }
    // Rule #1: persist durable revocation BEFORE acknowledging acceptance.
    yield* store.revokeGrant(input.grantId, yield* nowIso);
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "revoke_grant",
      grantId: input.grantId,
      work: Effect.gen(function* () {
        if (grant.kind === "folder") {
          yield* reconcileMountChange(input.threadId);
        }
        yield* syncEgressPolicy(input.threadId);
      }),
    });
  });

  const CONTAINER_APPROVAL_DECISIONS: Record<
    ContainerAnswerApprovalInput["answer"],
    ProviderApprovalDecision
  > = {
    decline: "decline",
    allowThread: "acceptForSession",
    allowProject: "acceptAlways",
    allowRo: "acceptForSession",
    allowRw: "acceptForSession",
  };

  const settleContainerApproval = Effect.fnUntraced(function* (
    threadId: ThreadId,
    request: OrchestrationV2RuntimeRequest,
    context: Awaited<
      ReturnType<ProjectionStore.ProjectionStoreV2["Service"]["getRuntimeResponseContext"]>
    > extends Effect.Effect<infer A, infer _E, infer _R>
      ? A
      : never,
    answer: ContainerAnswerApprovalInput["answer"],
  ): Effect.fn.Return<void, ContainerOperationError> {
    if (Option.isNone(eventSink) || Option.isNone(idAllocator) || Option.isNone(projectionStore)) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: "EventSinkV2 or IdAllocatorV2 is unavailable to settle container approvals.",
      });
    }
    const now = yield* DateTime.now;
    const status = answer === "decline" ? "cancelled" : "completed";
    const nodeRun = context.node?.runId == null ? {} : { runId: context.node.runId };
    const rawEvents: Array<Omit<OrchestrationV2DomainEvent, "id">> = [
      {
        type: "runtime-request.updated",
        threadId,
        ...nodeRun,
        nodeId: request.nodeId,
        occurredAt: now,
        payload: {
          ...request,
          status: "resolved",
          resolvedAt: now,
          decision: CONTAINER_APPROVAL_DECISIONS[answer],
        },
      },
    ];
    if (context.node !== undefined) {
      rawEvents.push({
        type: "node.updated",
        threadId,
        ...nodeRun,
        nodeId: context.node.id,
        occurredAt: now,
        payload: { ...context.node, status, completedAt: now },
      });
    }
    if (context.item !== undefined) {
      rawEvents.push({
        type: "turn-item.updated",
        threadId,
        ...(context.item.runId === null ? {} : { runId: context.item.runId }),
        nodeId: request.nodeId,
        occurredAt: now,
        payload: { ...context.item, status, completedAt: now, updatedAt: now },
      });
    }
    const commandId = CommandId.make(`command:container-approval-settle:${request.id}`);
    const events = yield* Effect.forEach(rawEvents, (event) =>
      idAllocator.value.allocate
        .event({ threadId, commandId })
        .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
    ).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "answerApproval",
            detail: `Failed to allocate events for container approval ${request.id}: ${String(cause)}`,
          }),
      ),
    );
    const stillPending = projectionStore.value.getRuntimeRequest(threadId, request.id).pipe(
      Effect.map((current) => current?.status === "pending"),
      Effect.orElseSucceed(() => false),
    );
    const stored = yield* eventSink.value.write({ commandId, events, onlyIf: stillPending }).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "answerApproval",
            detail: `Failed to settle container approval ${request.id}: ${String(cause)}`,
          }),
      ),
    );
    if (stored.length === 0) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Container approval ${request.id} was already answered or closed.`,
      });
    }
  });

  const readPendingApproval = Effect.fnUntraced(function* (input: ContainerAnswerApprovalInput) {
    if (Option.isNone(projectionStore)) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: "ProjectionStoreV2 is unavailable to resolve container approvals.",
      });
    }
    const context = yield* projectionStore.value
      .getRuntimeResponseContext(input.threadId, input.requestId)
      .pipe(
        Effect.mapError(
          (cause) =>
            new ContainerOperationError({
              operation: "answerApproval",
              detail: `Could not read approval request ${input.requestId}: ${String(cause)}`,
            }),
        ),
      );
    const request = context.request;
    const item = context.item;
    if (
      request === undefined ||
      request.kind !== "container" ||
      request.status !== "pending" ||
      item === undefined ||
      item.type !== "approval_request" ||
      item.container === undefined
    ) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Container approval ${input.requestId} is not pending on thread ${input.threadId}.`,
      });
    }
    const detail = item.container;
    if (!detail.answers.includes(input.answer)) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Answer ${input.answer} is not allowed for container approval ${input.requestId}.`,
      });
    }
    const record = yield* store.get(input.threadId);
    if (record === null || record.executionTarget !== "container" || isTerminalDeleted(record)) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Thread ${input.threadId} is not an active container thread.`,
      });
    }
    const approvalRow = yield* store.getApproval(input.requestId);
    if (approvalRow !== null && approvalRow.expiresAt <= (yield* nowIso)) {
      yield* store
        .settleApproval({
          requestId: input.requestId,
          status: "expired",
          answer: null,
          settledAt: yield* nowIso,
        })
        .pipe(Effect.ignore);
      yield* settleContainerApproval(input.threadId, request, context, "decline").pipe(
        Effect.ignore,
      );
      if (Option.isSome(approvals)) {
        yield* approvals.value.notifySettled(input.requestId, "cancelled");
      }
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Container approval ${input.requestId} has expired.`,
      });
    }
    return { context, request, detail, record };
  });

  const settleApprovalRow = Effect.fnUntraced(function* (
    requestId: RuntimeRequestId,
    answer: ContainerAnswerApprovalInput["answer"],
  ) {
    yield* store
      .settleApproval({
        requestId,
        status: answer === "decline" ? "declined" : "approved",
        answer,
        settledAt: yield* nowIso,
      })
      .pipe(Effect.ignore);
  });

  const notifyApprovalWaiter = Effect.fnUntraced(function* (
    requestId: RuntimeRequestId,
    answer: ContainerAnswerApprovalInput["answer"] | "cancelled",
  ) {
    if (Option.isSome(approvals)) {
      yield* approvals.value.notifySettled(requestId, answer);
    }
  });

  const mirrorApprovalSettled = Effect.fnUntraced(function* (
    requestId: RuntimeRequestId,
    answer: ContainerAnswerApprovalInput["answer"],
  ) {
    yield* settleApprovalRow(requestId, answer);
    yield* notifyApprovalWaiter(requestId, answer);
  });

  // Server v2 §11.1: approved folder mounts apply immediately only when idle; if a run or
  // terminal is active, mark pendingRestart and never kill the running turn.
  const applyApprovedFolderMount = Effect.fnUntraced(function* (
    threadId: ThreadId,
    opCommandId: CommandId,
    grantId?: string,
  ) {
    const active = yield* isThreadActiveForRestart(threadId);
    const latestRec = yield* store.get(threadId);
    if (active && latestRec?.actualState === "running") {
      pendingRestartByThread.add(threadId);
      yield* publishThreadUpdate(threadId, { type: "update", pendingRestart: true });
      return;
    }
    yield* runBackgroundOperation({
      threadId,
      commandId: opCommandId,
      kind: "restart",
      ...(grantId === undefined ? {} : { grantId }),
      work: Effect.gen(function* () {
        yield* reconcileMountChange(threadId);
        yield* syncEgressPolicy(threadId);
      }),
    });
  });

  const answerApproval = Effect.fn("ContainerReconciler.answerApproval")(function* (
    input: ContainerAnswerApprovalInput,
  ) {
    const initial = yield* readPendingApproval(input);
    const settingsService = Option.isSome(serverSettings) ? serverSettings.value : null;

    if (initial.detail._tag === "connection") {
      const connectionDetail = initial.detail;
      if (input.answer !== "decline" && input.answer !== "allowThread") {
        return yield* new ContainerOperationError({
          operation: "answerApproval",
          detail: `Answer ${input.answer} is not valid for container connection approval ${input.requestId}.`,
        });
      }
      if (input.answer === "allowThread" && connectionApprovalHandler === null) {
        return yield* new ContainerOperationError({
          operation: "answerApproval",
          detail: "ContainerConnections service is unavailable to approve container connections.",
        });
      }
      // Validate endpoints, port/TTL, and peer target resolution OUTSIDE locks & uninterruptible (Rule #3).
      const prepared =
        connectionApprovalHandler !== null
          ? yield* connectionApprovalHandler.prepare({
              requestId: input.requestId,
              threadId: input.threadId,
              detail: connectionDetail,
              answer: input.answer,
            })
          : null;

      return yield* withProjectApprovalLock(
        initial.record.projectId,
        Effect.gen(function* () {
          const latest = yield* readPendingApproval(input);
          if (latest.detail._tag !== "connection") {
            return yield* new ContainerOperationError({
              operation: "answerApproval",
              detail: `Container approval ${input.requestId} is no longer a connection request.`,
            });
          }
          yield* Effect.uninterruptible(
            Effect.gen(function* () {
              const committed =
                prepared !== null && connectionApprovalHandler !== null
                  ? yield* connectionApprovalHandler.commit(prepared)
                  : { grantId: null };
              yield* settleContainerApproval(
                input.threadId,
                latest.request,
                latest.context,
                input.answer,
              ).pipe(
                Effect.andThen(settleApprovalRow(input.requestId, input.answer)),
                Effect.onError(() =>
                  committed.grantId !== null && connectionApprovalHandler !== null
                    ? connectionApprovalHandler
                        .compensate({
                          requestId: input.requestId,
                          grantId: committed.grantId,
                        })
                        .pipe(Effect.ignoreCause)
                    : Effect.void,
                ),
              );
              if (connectionApprovalHandler?.onSettled !== undefined) {
                yield* connectionApprovalHandler
                  .onSettled({
                    requestId: input.requestId,
                    grantId: committed.grantId,
                  })
                  .pipe(Effect.ignoreCause);
              }
              yield* notifyApprovalWaiter(input.requestId, input.answer);
            }),
          );
        }),
      );
    }

    // 1. Validate candidate target, Docker engine socket discovery, and filesystem realpaths
    // BEFORE taking the per-project lock so slow endpoint/FS checks never block other approvals.
    let validatedSiteHost: string | null = null;
    let validatedFolder: { readonly path: string; readonly mode: "ro" | "rw" } | null = null;
    const preResolvedExisting = new Map<string, string>();
    if (input.answer !== "decline") {
      if (input.answer === "allowProject" && settingsService === null) {
        return yield* new ContainerOperationError({
          operation: "answerApproval",
          detail: "ServerSettingsService is unavailable for project policy updates.",
        });
      }
      if (initial.detail._tag === "site") {
        const normalized = normalizeContainerSiteHost(initial.detail.host);
        const gitHosts = yield* resolveGitHostsForRecord(initial.record);
        const gatewayHosts = yield* gatewayHostsForThread(initial.record.threadId);
        if (normalized === null || gatewayHosts.includes(normalized) || gitHosts.has(normalized)) {
          return yield* new ContainerOperationError({
            operation: "answerApproval",
            detail: `Site ${initial.detail.host} cannot be granted for generic container egress.`,
          });
        }
        validatedSiteHost = normalized;
      } else {
        const folderPath = (initial.detail.resolvedPath ?? initial.detail.path).trim();
        if (folderPath.length === 0) {
          return yield* new ContainerOperationError({
            operation: "answerApproval",
            detail: "Shared folder path cannot be empty.",
          });
        }
        const mode: "ro" | "rw" =
          input.answer === "allowRw"
            ? "rw"
            : input.answer === "allowRo"
              ? "ro"
              : initial.detail.requestedMode;
        const checkedCandidate = yield* runtime.validateSharedFolders({
          folders: [{ path: folderPath, mode }],
          projectRootPath: initial.record.projectRootPath ?? undefined,
          worktreePath: initial.record.worktreePath ?? undefined,
        });
        const resolvedFolder = checkedCandidate[0];
        if (resolvedFolder === undefined) {
          return yield* new ContainerOperationError({
            operation: "answerApproval",
            detail: `Shared folder ${folderPath} failed validation.`,
          });
        }
        const { effective: initialEffective } = yield* resolveEffectiveForRecord(initial.record);
        for (const entry of initialEffective.effectiveSharedFolders) {
          preResolvedExisting.set(
            entry.path,
            yield* ContainerRuntime.resolveSharedFolderRealPath(entry.path),
          );
        }
        validatedFolder = { path: resolvedFolder.source, mode: resolvedFolder.mode };
      }
    }

    // 2. Serialize only fast per-project validation, in-flight intent reservation, and local
    // SQLite writes under withProjectApprovalLock. Project-wide settings persistence (fsync)
    // runs OUTSIDE the lock with expectedRevision CAS (Rule #3).
    const MAX_POLICY_CAS_RETRIES = 8;
    let casRetries = 0;
    while (true) {
      let reserved = false;
      // Serialize reservation removal with withProjectApprovalLock so a concurrent thread-scoped
      // approval cannot read pre-update settings, suspend on SQLite, and then miss a reservation
      // that was cleared outside the lock.
      const releaseReservation = Effect.suspend(() =>
        reserved
          ? withProjectApprovalLock(
              initial.record.projectId,
              Effect.sync(() => {
                if (!reserved) return;
                reserved = false;
                inFlightApprovalRequests.delete(input.requestId);
                const projectFolders = inFlightApprovalFoldersByProject.get(
                  initial.record.projectId,
                );
                if (projectFolders !== undefined) {
                  projectFolders.delete(input.requestId);
                  if (projectFolders.size === 0) {
                    inFlightApprovalFoldersByProject.delete(initial.record.projectId);
                  }
                }
                const projectSites = inFlightApprovalSitesByProject.get(initial.record.projectId);
                if (projectSites !== undefined) {
                  projectSites.delete(input.requestId);
                  if (projectSites.size === 0) {
                    inFlightApprovalSitesByProject.delete(initial.record.projectId);
                  }
                }
              }),
            )
          : Effect.void,
      );

      const step = yield* Effect.gen(function* () {
        const outcome = yield* withProjectApprovalLock(
          initial.record.projectId,
          Effect.gen(function* () {
            if (inFlightApprovalRequests.has(input.requestId)) {
              return yield* new ContainerOperationError({
                operation: "answerApproval",
                detail: `Container approval ${input.requestId} is already being processed.`,
              });
            }
            const latest = yield* readPendingApproval(input);
            const record = latest.record;
            const { settings, effective } = yield* resolveEffectiveForRecord(record);
            if (validatedSiteHost !== null) {
              const inFlightProjectSites = inFlightApprovalSitesByProject.get(record.projectId);
              if (inFlightProjectSites !== undefined) {
                for (const inFlightSite of inFlightProjectSites.values()) {
                  if (inFlightSite === validatedSiteHost) {
                    return yield* new ContainerOperationError({
                      operation: "answerApproval",
                      detail: `Site ${validatedSiteHost} already has a pending project policy update.`,
                    });
                  }
                }
              }
            }
            if (validatedFolder !== null) {
              const missingPaths: Array<string> = [];
              for (const entry of effective.effectiveSharedFolders) {
                if (entry.path === validatedFolder.path) continue;
                if (!preResolvedExisting.has(entry.path)) {
                  missingPaths.push(entry.path);
                }
              }
              if (missingPaths.length > 0) {
                return { _tag: "resolve_missing" as const, missingPaths };
              }
              for (const entry of effective.effectiveSharedFolders) {
                // Skip only exact persistence-key matches; symlink or spelling aliases must fail
                // before settlement so ContainerRuntime does not reject duplicates on rebuild.
                if (entry.path === validatedFolder.path) continue;
                const existingReal = preResolvedExisting.get(entry.path)!;
                if (
                  ContainerRuntime.sharedFolderPathsOverlap(
                    validatedFolder.path,
                    existingReal,
                    platform,
                  )
                ) {
                  return yield* new ContainerOperationError({
                    operation: "validateSharedFolder",
                    detail: `Shared folder ${validatedFolder.path} overlaps existing shared folder ${existingReal}.`,
                  });
                }
              }
              // Reject both identical and overlapping in-flight project folders so a failing
              // approval's compensation can never roll back a concurrently settled identical grant.
              const inFlightProjectFolders = inFlightApprovalFoldersByProject.get(record.projectId);
              if (inFlightProjectFolders !== undefined) {
                for (const inFlightPath of inFlightProjectFolders.values()) {
                  if (
                    ContainerRuntime.sharedFolderPathsOverlap(
                      validatedFolder.path,
                      inFlightPath,
                      platform,
                    )
                  ) {
                    return yield* new ContainerOperationError({
                      operation: "validateSharedFolder",
                      detail: `Shared folder ${validatedFolder.path} overlaps pending shared folder ${inFlightPath}.`,
                    });
                  }
                }
              }
            }

            // Project-wide settings writes perform atomic file + directory fsync; reserve intent
            // under the lock, release the lock immediately, and commit outside via expectedRevision CAS.
            if (input.answer === "allowProject" && settingsService !== null) {
              inFlightApprovalRequests.add(input.requestId);
              if (validatedSiteHost !== null) {
                let projectSites = inFlightApprovalSitesByProject.get(record.projectId);
                if (projectSites === undefined) {
                  projectSites = new Map();
                  inFlightApprovalSitesByProject.set(record.projectId, projectSites);
                }
                projectSites.set(input.requestId, validatedSiteHost);
              }
              if (validatedFolder !== null) {
                let projectFolders = inFlightApprovalFoldersByProject.get(record.projectId);
                if (projectFolders === undefined) {
                  projectFolders = new Map();
                  inFlightApprovalFoldersByProject.set(record.projectId, projectFolders);
                }
                projectFolders.set(input.requestId, validatedFolder.path);
              }
              reserved = true;
              return {
                _tag: "commit_project_policy" as const,
                latest,
                expectedRevision: settings.containerPolicy.revision,
              };
            }

            // Decline and thread-scoped grants write only to SQLite (no settings fsync); keep
            // settlement -> grant write -> background dispatch uninterruptible.
            yield* Effect.uninterruptible(
              Effect.gen(function* () {
                yield* settleContainerApproval(
                  input.threadId,
                  latest.request,
                  latest.context,
                  input.answer,
                );
                if (input.answer === "decline") {
                  yield* mirrorApprovalSettled(input.requestId, input.answer);
                  return;
                }

                const opCommandId = CommandId.make(`container-approval-op:${input.requestId}`);
                if (validatedSiteHost !== null) {
                  const persistedGrantId = (yield* store.insertGrant({
                    id: `grant_${NodeCrypto.randomUUID()}`,
                    scope: "thread",
                    threadId: input.threadId,
                    projectId: record.projectId,
                    kind: "site",
                    target: validatedSiteHost,
                    mode: null,
                    createdAt: yield* nowIso,
                    revokedAt: null,
                  })).id;
                  yield* settleApprovalRow(input.requestId, input.answer);
                  yield* runBackgroundOperation({
                    threadId: input.threadId,
                    commandId: opCommandId,
                    kind: "grant_site",
                    grantId: persistedGrantId,
                    work: syncEgressPolicy(input.threadId).pipe(
                      Effect.ensuring(notifyApprovalWaiter(input.requestId, input.answer)),
                    ),
                  });
                  return;
                }

                if (validatedFolder !== null) {
                  const persistedGrantId = (yield* store.insertGrant({
                    id: `grant_${NodeCrypto.randomUUID()}`,
                    scope: "thread",
                    threadId: input.threadId,
                    projectId: record.projectId,
                    kind: "folder",
                    target: validatedFolder.path,
                    mode: validatedFolder.mode,
                    createdAt: yield* nowIso,
                    revokedAt: null,
                  })).id;
                  yield* applyApprovedFolderMount(input.threadId, opCommandId, persistedGrantId);
                  yield* mirrorApprovalSettled(input.requestId, input.answer);
                }
              }),
            );
            return { _tag: "done" as const };
          }),
        );

        if (outcome._tag === "done") return { _tag: "done" as const };
        if (outcome._tag === "resolve_missing") {
          return { _tag: "resolve_missing" as const, missingPaths: outcome.missingPaths };
        }

        // 3. Commit project-wide policy OUTSIDE withProjectApprovalLock using expectedRevision CAS.
        // If conditional approval settlement fails after persistence (e.g. request closed externally
        // during fsync), compensate containerPolicy before releasing the in-flight reservation.
        const { latest, expectedRevision } = outcome;
        const record = latest.record;
        const opCommandId = CommandId.make(`container-approval-op:${input.requestId}`);
        return yield* Effect.uninterruptible(
          Effect.gen(function* () {
            let appliedChange:
              | {
                  readonly kind: "site";
                  readonly host: string;
                  readonly existed: boolean;
                  readonly projectExisted: boolean;
                }
              | {
                  readonly kind: "folder";
                  readonly path: string;
                  readonly mode: "ro" | "rw";
                  readonly previous: ContainerSharedFolderRule | undefined;
                  readonly projectExisted: boolean;
                }
              | null = null;

            const persisted = yield* settingsService!
              .updateContainerPolicy(
                (policy) => {
                  const existingProject = policy.projects[record.projectId];
                  const projectExisted = existingProject !== undefined;
                  const currentProject = existingProject ?? {
                    allowedSites: [],
                    sharedFolders: [],
                  };
                  if (validatedSiteHost !== null) {
                    const existed = currentProject.allowedSites.includes(validatedSiteHost);
                    appliedChange = {
                      kind: "site",
                      host: validatedSiteHost,
                      existed,
                      projectExisted,
                    };
                    const nextSites = existed
                      ? currentProject.allowedSites
                      : [...currentProject.allowedSites, validatedSiteHost];
                    return {
                      ...policy,
                      projects: {
                        ...policy.projects,
                        [record.projectId]: {
                          ...currentProject,
                          allowedSites: nextSites,
                        },
                      },
                    };
                  }
                  const previous = currentProject.sharedFolders.find(
                    (entry) => entry.path === validatedFolder!.path,
                  );
                  appliedChange = {
                    kind: "folder",
                    path: validatedFolder!.path,
                    mode: validatedFolder!.mode,
                    previous,
                    projectExisted,
                  };
                  const nextFolders = currentProject.sharedFolders.filter(
                    (entry) => entry.path !== validatedFolder!.path,
                  );
                  nextFolders.push({
                    path: validatedFolder!.path,
                    mode: validatedFolder!.mode,
                  });
                  return {
                    ...policy,
                    projects: {
                      ...policy.projects,
                      [record.projectId]: {
                        ...currentProject,
                        sharedFolders: nextFolders,
                      },
                    },
                  };
                },
                { expectedRevision },
              )
              .pipe(
                Effect.as({ ok: true as const }),
                Effect.catch((err) =>
                  err.operation === "container-policy-changed"
                    ? Effect.succeed({ ok: false as const, retryCas: true as const })
                    : Effect.fail(
                        new ContainerOperationError({
                          operation: "answerApproval",
                          detail: err.message,
                        }),
                      ),
                ),
              );
            if (!persisted.ok) {
              return { _tag: "retry_cas" as const };
            }

            const compensatePolicy = Effect.suspend(() => {
              const change = appliedChange;
              if (change === null) return Effect.void;
              if (change.kind === "site" && change.existed) return Effect.void;
              if (change.kind === "folder" && change.previous?.mode === change.mode) {
                return Effect.void;
              }
              return settingsService!.updateContainerPolicy((policy) => {
                const currentProject = policy.projects[record.projectId];
                if (currentProject === undefined) return policy;
                const nextProject =
                  change.kind === "site"
                    ? {
                        ...currentProject,
                        allowedSites: currentProject.allowedSites.filter(
                          (host) => host !== change.host,
                        ),
                      }
                    : {
                        ...currentProject,
                        sharedFolders:
                          change.previous !== undefined
                            ? currentProject.sharedFolders.map((entry) =>
                                entry.path === change.path && entry.mode === change.mode
                                  ? change.previous!
                                  : entry,
                              )
                            : currentProject.sharedFolders.filter(
                                (entry) =>
                                  !(entry.path === change.path && entry.mode === change.mode),
                              ),
                      };
                if (
                  !change.projectExisted &&
                  nextProject.allowedSites.length === 0 &&
                  nextProject.sharedFolders.length === 0 &&
                  nextProject.image === undefined
                ) {
                  const { [record.projectId]: _removed, ...restProjects } = policy.projects;
                  return { ...policy, projects: restProjects };
                }
                return {
                  ...policy,
                  projects: {
                    ...policy.projects,
                    [record.projectId]: nextProject,
                  },
                };
              });
            });

            const settleExit = yield* Effect.exit(
              settleContainerApproval(input.threadId, latest.request, latest.context, input.answer),
            );
            if (Exit.isFailure(settleExit)) {
              const rollbackExit = yield* Effect.exit(compensatePolicy);
              if (Exit.isFailure(rollbackExit)) {
                const settleDetail = Cause.pretty(settleExit.cause);
                const rollbackDetail = Cause.pretty(rollbackExit.cause);
                yield* Effect.logError(
                  "Container policy rollback failed after approval settlement failure",
                  {
                    threadId: input.threadId,
                    projectId: record.projectId,
                    requestId: input.requestId,
                    settleDetail,
                    rollbackDetail,
                  },
                );
                return yield* new ContainerOperationError({
                  operation: "answerApproval",
                  detail: `Approval settlement failed (${settleDetail}) and automatic containerPolicy rollback also failed (${rollbackDetail}). Review and remove the project container policy entry in Settings if unintended.`,
                });
              }
              return yield* Effect.failCause(settleExit.cause);
            }
            if (validatedSiteHost !== null) {
              yield* settleApprovalRow(input.requestId, input.answer);
              yield* runBackgroundOperation({
                threadId: input.threadId,
                commandId: opCommandId,
                kind: "grant_site",
                work: syncEgressPolicy(input.threadId).pipe(
                  Effect.ensuring(notifyApprovalWaiter(input.requestId, input.answer)),
                ),
              });
            } else if (validatedFolder !== null) {
              yield* applyApprovedFolderMount(input.threadId, opCommandId);
              yield* mirrorApprovalSettled(input.requestId, input.answer);
            } else {
              yield* mirrorApprovalSettled(input.requestId, input.answer);
            }
            return { _tag: "done" as const };
          }),
        );
      }).pipe(Effect.ensuring(releaseReservation));

      if (step._tag === "done") return;
      if (step._tag === "retry_cas") {
        casRetries += 1;
        if (casRetries > MAX_POLICY_CAS_RETRIES) {
          return yield* new ContainerOperationError({
            operation: "answerApproval",
            detail: "Container policy changed concurrently; retry approving this request.",
          });
        }
        continue;
      }
      for (const missingPath of step.missingPaths) {
        preResolvedExisting.set(
          missingPath,
          yield* ContainerRuntime.resolveSharedFolderRealPath(missingPath),
        );
      }
    }
  });

  const buildDeletionPreviewEntries = Effect.fnUntraced(function* (input: {
    readonly records: ReadonlyArray<ContainerRecord>;
    readonly titlesById: ReadonlyMap<ThreadId, string>;
    readonly machineLabel: string;
  }) {
    const affected: Array<ContainerThreadDeletionPreviewEntry> = [];
    const confirmationEntries: Array<ContainerDeleteConfirmationEntry> = [];
    let totalUnimportedCommits = 0;
    let unavailableCount = 0;

    for (const rec of input.records) {
      const title = input.titlesById.get(rec.threadId) ?? rec.threadId;
      if (rec.workspaceMode === "volume") {
        // Preview is strictly read-only and side-effect-free (never fences writers, Addendum §4).
        const recMeta = yield* store.getRuntimeMeta(rec.threadId);
        // When durable state proves zero workspace data exists (retention-purged or never-admitted
        // failed initial seed), allow deletion via the sentinel digest so users aren't trapped.
        if (hasNoVolumeWorkspaceData(rec, recMeta)) {
          affected.push({
            _tag: "ready",
            threadId: rec.threadId,
            title,
            unimportedCommits: 0,
            uncommittedFilesInVolume: 0,
            ignoredFilesInVolume: 0,
            stashCount: 0,
            tagCount: 0,
            unresolvedRefCount: 0,
            hasConflicts: false,
            workspaceMode: rec.workspaceMode,
            machineLabel: input.machineLabel,
            checkedAt: yield* nowIso,
          });
          confirmationEntries.push({
            threadId: rec.threadId,
            generation: rec.generation,
            revision: rec.revision,
            contentDigest: NO_WORKSPACE_DATA_DIGEST,
            requiresForce: false,
          });
          continue;
        }
        if (Option.isNone(workspaceInspection)) {
          unavailableCount += 1;
          affected.push({
            _tag: "unavailable",
            threadId: rec.threadId,
            title,
            reason: "inspect_failed",
            detail: "Inside Docker workspace inspection service is unavailable.",
            machineLabel: input.machineLabel,
          });
          continue;
        }
        const inspected = yield* workspaceInspection.value.inspectWorkspace(rec);
        if (inspected.status === "inspected") {
          totalUnimportedCommits += inspected.counts.unimportedCommits;
          affected.push({
            _tag: "ready",
            threadId: rec.threadId,
            title,
            unimportedCommits: inspected.counts.unimportedCommits,
            uncommittedFilesInVolume: inspected.counts.uncommitted,
            ignoredFilesInVolume: inspected.counts.ignored,
            stashCount: inspected.counts.stash,
            tagCount: inspected.counts.tag,
            unresolvedRefCount: inspected.counts.unresolvedRef,
            hasConflicts: inspected.counts.hasConflicts || inspected.counts.inProgressOperation,
            workspaceMode: rec.workspaceMode,
            machineLabel: input.machineLabel,
            checkedAt: inspected.checkedAt,
          });
          confirmationEntries.push({
            threadId: rec.threadId,
            generation: rec.generation,
            revision: rec.revision,
            contentDigest: inspected.contentDigest,
            requiresForce: !ContainerWorkspaceInspection.isWorkspaceCleanForPurge(inspected.counts),
          });
        } else {
          unavailableCount += 1;
          affected.push({
            _tag: "unavailable",
            threadId: rec.threadId,
            title,
            reason: inspected.reason,
            detail: inspected.detail,
            machineLabel: input.machineLabel,
          });
        }
        continue;
      }

      const counted = yield* runSingleFlight(
        rec.threadId,
        inspectGitdirCommits(rec, "count_only"),
      ).pipe(
        Effect.map((count) => ({ ok: true as const, count })),
        Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
      );
      if (counted.ok) {
        totalUnimportedCommits += counted.count;
        affected.push({
          _tag: "ready",
          threadId: rec.threadId,
          title,
          unimportedCommits: counted.count,
          uncommittedFilesInVolume: null,
          workspaceMode: rec.workspaceMode,
          machineLabel: input.machineLabel,
          checkedAt: yield* nowIso,
        });
        confirmationEntries.push({
          threadId: rec.threadId,
          generation: rec.generation,
          revision: rec.revision,
          requiresForce: counted.count > 0,
        });
      } else {
        unavailableCount += 1;
        affected.push({
          _tag: "unavailable",
          threadId: rec.threadId,
          title,
          reason:
            counted.err._tag === "ContainerEngineUnavailable"
              ? "docker_stopped"
              : rec.actualState === "needs_rebuild"
                ? "tainted_unreadable"
                : "inspect_failed",
          detail: counted.err.message,
          machineLabel: input.machineLabel,
        });
      }
    }

    return { affected, confirmationEntries, totalUnimportedCommits, unavailableCount };
  });

  const resolveCascadeIds = Effect.fnUntraced(function* (threadId: ThreadId) {
    if (Option.isNone(projectionStore)) return [] as ReadonlyArray<ThreadId>;
    const projections = projectionStore.value;
    const { contextTransfers } = yield* projections
      .getThreadRecords(threadId, ["contextTransfers"])
      .pipe(Effect.orElseSucceed(() => ({ contextTransfers: [] })));
    const sideChatIds: Array<ThreadId> = [];
    for (const transfer of contextTransfers) {
      if (transfer.type !== "fork" || transfer.sourceThreadId !== threadId) continue;
      const child = yield* projections
        .findThread(transfer.targetThreadId)
        .pipe(Effect.orElseSucceed(() => null));
      if (child?.lineage.sideChat === true && child.deletedAt === null) {
        sideChatIds.push(child.id);
      }
    }
    const nested = yield* projections
      .listLiveNestedThreads(threadId)
      .pipe(Effect.orElseSucceed(() => []));
    const visited = new Set<ThreadId>([threadId, ...sideChatIds]);
    const queue: Array<ThreadId> = [threadId, ...sideChatIds];
    for (let index = 0; index < queue.length; index += 1) {
      for (const child of nested) {
        if (child.parentThreadId !== queue[index] || visited.has(child.threadId)) continue;
        visited.add(child.threadId);
        queue.push(child.threadId);
      }
    }
    return queue.slice(1);
  });

  const resolveTitlesById = Effect.fnUntraced(function* (
    threadIds: ReadonlyArray<ThreadId>,
    provided: ReadonlyMap<ThreadId, string> | undefined,
  ): Effect.fn.Return<ReadonlyMap<ThreadId, string>> {
    if (provided !== undefined) return provided;
    const titles = new Map<ThreadId, string>();
    if (Option.isNone(projectionStore)) return titles;
    for (const id of threadIds) {
      const thread = yield* projectionStore.value
        .findThread(id)
        .pipe(Effect.orElseSucceed(() => null));
      if (thread !== null) titles.set(id, thread.title);
    }
    return titles;
  });

  const previewThreadDeletion = Effect.fn("ContainerReconciler.previewThreadDeletion")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly cascadeIds?: ReadonlyArray<ThreadId>;
      readonly titlesById?: ReadonlyMap<ThreadId, string>;
      readonly machineLabel: string;
    }): Effect.fn.Return<ContainerThreadDeletionPreviewResult, ContainerError> {
      const cascadeIds =
        input.cascadeIds !== undefined
          ? input.cascadeIds
          : yield* resolveCascadeIds(input.threadId);
      const uniqueIds = Array.from(new Set([input.threadId, ...cascadeIds]));
      const records: Array<ContainerRecord> = [];
      for (const id of uniqueIds) {
        const rec = yield* store.get(id);
        if (rec !== null && rec.executionTarget === "container" && rec.actualState !== "deleted") {
          records.push(rec);
        }
      }
      const titlesById = yield* resolveTitlesById(
        records.map((r) => r.threadId),
        input.titlesById,
      );
      const { affected, confirmationEntries, totalUnimportedCommits, unavailableCount } =
        yield* buildDeletionPreviewEntries({
          records,
          titlesById,
          machineLabel: input.machineLabel,
        });
      // Force-delete confirmation is strictly forbidden whenever authoritative inspection is unavailable.
      const confirmation =
        unavailableCount === 0
          ? yield* issueDeleteConfirmation("thread", input.threadId, confirmationEntries)
          : null;
      return {
        affected,
        totalUnimportedCommits,
        unavailableCount,
        confirmation,
      };
    },
  );

  const previewProjectDeletion = Effect.fn("ContainerReconciler.previewProjectDeletion")(
    function* (input: {
      readonly projectId: ProjectId;
      readonly titlesById?: ReadonlyMap<ThreadId, string>;
      readonly machineLabel: string;
    }): Effect.fn.Return<ContainerProjectDeletionPreviewResult, ContainerError> {
      const rawRecords = yield* store.listByProject(input.projectId);
      let records: ReadonlyArray<ContainerRecord> = rawRecords;
      if (Option.isSome(projectionStore)) {
        const liveRecords: Array<ContainerRecord> = [];
        for (const rec of rawRecords) {
          const thread = yield* projectionStore.value
            .findThread(rec.threadId)
            .pipe(Effect.orElseSucceed(() => null));
          if (thread !== null && thread.deletedAt === null) {
            liveRecords.push(rec);
          }
        }
        records = liveRecords;
      }
      const titlesById = yield* resolveTitlesById(
        records.map((r) => r.threadId),
        input.titlesById,
      );
      const { affected, confirmationEntries, totalUnimportedCommits, unavailableCount } =
        yield* buildDeletionPreviewEntries({
          records,
          titlesById,
          machineLabel: input.machineLabel,
        });
      const confirmation =
        unavailableCount === 0
          ? yield* issueDeleteConfirmation("project", input.projectId, confirmationEntries)
          : null;
      return {
        projectId: input.projectId,
        affected,
        totalUnimportedCommits,
        unavailableCount,
        confirmation,
      };
    },
  );

  const validateDeleteConfirmation = Effect.fn("ContainerReconciler.validateDeleteConfirmation")(
    function* (input: {
      readonly scope: "thread" | "project";
      readonly targetId: string;
      readonly affectedThreadIds: ReadonlyArray<ThreadId>;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly activeRunThreadIds: ReadonlySet<ThreadId>;
    }) {
      if (input.confirmation === undefined) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Forced container deletion requires a valid server-issued confirmation token.",
        });
      }
      const issued = deleteTokens.get(input.confirmation.token);
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      if (issued === undefined || issued.expiresAtMs <= nowMs) {
        deleteTokens.delete(input.confirmation.token);
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Container deletion confirmation token is missing or expired. Preview again.",
        });
      }
      if (issued.scope !== input.scope || issued.targetId !== input.targetId) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Container deletion confirmation token does not match this deletion target.",
        });
      }
      // Verify active-run refusal across every affected thread.
      for (const id of input.affectedThreadIds) {
        if (input.activeRunThreadIds.has(id)) {
          return yield* new ContainerDeleteConfirmationStaleError({
            reason: `Thread ${id} has an active run; stop it and preview deletion again.`,
          });
        }
      }
      const expectedSet = new Set(input.affectedThreadIds);
      const tokenEntriesByThread = new Map(
        issued.confirmation.entries.map((entry) => [entry.threadId, entry] as const),
      );
      if (tokenEntriesByThread.size !== expectedSet.size) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Affected container threads changed since preview. Review deletion again.",
        });
      }
      const validatedByThread = new Map<ThreadId, ValidatedDeleteConfirmationEntry>();
      for (const id of expectedSet) {
        const expected = tokenEntriesByThread.get(id);
        if (expected === undefined) {
          return yield* new ContainerDeleteConfirmationStaleError({
            reason: `Thread ${id} was not included in the deletion preview confirmation.`,
          });
        }
        const current = yield* store.get(id);
        if (
          current === null ||
          current.generation !== expected.generation ||
          current.revision !== expected.revision
        ) {
          return yield* new ContainerDeleteConfirmationStaleError({
            reason: `Container state for thread ${id} changed since preview. Review deletion again.`,
          });
        }
        const requiresForce = expected.requiresForce ?? true;
        if (current.workspaceMode === "volume") {
          const digest = expected.contentDigest ?? null;
          if (digest === null || digest.length === 0) {
            return yield* new ContainerDeleteConfirmationStaleError({
              reason: `Inside Docker thread ${id} confirmation is missing an authoritative workspace digest. Preview deletion again.`,
            });
          }
          validatedByThread.set(id, { contentDigest: digest, requiresForce });
        } else {
          validatedByThread.set(id, {
            contentDigest: expected.contentDigest ?? null,
            requiresForce,
          });
        }
      }
      return validatedByThread;
    },
  );

  const revalidateChildForceDelete = Effect.fn("ContainerReconciler.revalidateChildForceDelete")(
    function* (input: {
      readonly projectId: ProjectId;
      readonly threadId: ThreadId;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly hasActiveRun: boolean;
    }) {
      if (input.hasActiveRun) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: `Thread ${input.threadId} has an active run; stop it before forcing deletion.`,
        });
      }
      if (input.confirmation === undefined) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Forced child container deletion requires a valid confirmation token.",
        });
      }
      const issued = deleteTokens.get(input.confirmation.token);
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      if (issued === undefined || issued.expiresAtMs <= nowMs) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Container deletion confirmation token expired during project deletion.",
        });
      }
      if (issued.scope !== "project" || issued.targetId !== input.projectId) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: "Container deletion confirmation token does not match this project deletion.",
        });
      }
      const expected = issued.confirmation.entries.find(
        (entry) => entry.threadId === input.threadId,
      );
      const current = yield* store.get(input.threadId);
      if (current === null || current.actualState === "deleted") return null;
      if (
        expected === undefined ||
        current.generation !== expected.generation ||
        current.revision !== expected.revision ||
        (current.workspaceMode === "volume" &&
          (expected.contentDigest === undefined ||
            expected.contentDigest === null ||
            expected.contentDigest.length === 0))
      ) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: `Container state for thread ${input.threadId} changed under deletion lock.`,
        });
      }
      return {
        contentDigest: expected.contentDigest ?? null,
        requiresForce: expected.requiresForce ?? true,
      } satisfies ValidatedDeleteConfirmationEntry;
    },
  );

  const listPendingCleanups = Effect.fn("ContainerReconciler.listPendingCleanups")(function* () {
    const [deletedRows, retentionBlockedRows] = yield* Effect.all([
      store.listPendingCleanups(),
      store.listRetentionBlocked(),
    ]);
    const deletedEntries = deletedRows.map((row) => ({
      threadId: row.threadId,
      projectId: row.projectId,
      worktreePath: row.worktreePath,
      baseCommit: row.baseCommit,
      generation: row.generation,
      revision: row.revision,
      deleteBlockedReason: row.deleteBlockedReason,
      lastError: row.lastError,
      updatedAt: row.updatedAt,
      workspaceMode: row.workspaceMode,
      retentionBlockedReason: null,
      kind: "deleted" as const,
    }));
    const seenIds = new Set<string>(deletedRows.map((row) => row.threadId));
    const blockedEntries = retentionBlockedRows
      .filter((entry) => !seenIds.has(entry.record.threadId))
      .map((entry) => ({
        threadId: entry.record.threadId,
        projectId: entry.record.projectId,
        worktreePath: entry.record.worktreePath,
        baseCommit: entry.record.baseCommit,
        generation: entry.record.generation,
        revision: entry.record.revision,
        deleteBlockedReason: entry.retentionBlockedReason,
        lastError: entry.record.lastError,
        updatedAt: entry.record.updatedAt,
        workspaceMode: entry.record.workspaceMode,
        retentionBlockedReason: entry.retentionBlockedReason,
        kind: "retention_blocked" as const,
      }));
    return {
      entries: [...deletedEntries, ...blockedEntries],
    } satisfies ContainerPendingCleanupsResult;
  });

  const importAndPurgeDeleted = Effect.fn("ContainerReconciler.importAndPurgeDeleted")(function* (
    input: ContainerImportAndPurgeDeletedInput,
  ) {
    const duplicate = yield* findDuplicateOperation(input.threadId, input.commandId);
    if (duplicate !== null) return duplicate;
    const current = yield* store.get(input.threadId);
    const currentMeta = yield* store.getRuntimeMeta(input.threadId);
    const isPendingDeleted =
      current !== null &&
      current.executionTarget === "container" &&
      current.desiredState === "deleted" &&
      current.actualState !== "deleted";
    const isRetentionBlocked =
      current !== null &&
      current.executionTarget === "container" &&
      current.desiredState === "absent" &&
      current.actualState !== "deleted" &&
      currentMeta?.retentionBlockedReason != null;
    if (!isPendingDeleted && !isRetentionBlocked) {
      return yield* new ContainerOperationError({
        operation: "importAndPurgeDeleted",
        detail: `Thread ${input.threadId} has no pending container cleanup.`,
      });
    }
    if (input.mode === "retry_retention") {
      if (!isRetentionBlocked) {
        return yield* new ContainerOperationError({
          operation: "importAndPurgeDeleted",
          detail: `Thread ${input.threadId} is not blocked on archived retention.`,
        });
      }
      return yield* runBackgroundOperation({
        threadId: input.threadId,
        commandId: input.commandId,
        kind: "retry_retention",
        work: runSingleFlight(
          input.threadId,
          Effect.gen(function* () {
            const latest = yield* store.get(input.threadId);
            if (latest === null || latest.desiredState !== "absent") return;
            const settings = yield* readServerSettings();
            const resolvedRetention = resolveProjectSettings(settings, latest.projectId).settings
              .containerPreferences.archivedRetention;
            // If retention policy is now "keep", clear the pause banner and preserve volumes.
            if (resolvedRetention === "keep") {
              yield* store.updateState(input.threadId, {
                retentionBlockedReason: null,
                purgeAfter: null,
                updatedAt: yield* nowIso,
              });
              yield* publishThreadUpdate(input.threadId, {
                type: "update",
                retentionBlockedReason: null,
                purgeAfter: null,
              });
              yield* wakeRetentionWorker();
              return;
            }
            yield* processRetentionDueSingleFlight(input.threadId, { explicitImport: false });
          }),
        ),
      });
    }
    if (input.mode === "discard") {
      const confirmed = yield* validateDeleteConfirmation({
        scope: "thread",
        targetId: input.threadId,
        affectedThreadIds: [input.threadId],
        confirmation: input.confirmation,
        activeRunThreadIds: new Set(),
      });
      const expectedDigest = confirmed.get(input.threadId)?.contentDigest ?? null;
      if (isPendingDeleted) {
        // Persist force_delete = 1 directly even though desired_state is already 'deleted' (Addendum #3).
        yield* store.markForceDelete(input.threadId, yield* nowIso);
        return yield* runBackgroundOperation({
          threadId: input.threadId,
          commandId: input.commandId,
          kind: "discard_volumes",
          work: runSingleFlight(
            input.threadId,
            reconcileDeletedSingleFlight(input.threadId, true, expectedDigest),
          ),
        });
      }
      return yield* runBackgroundOperation({
        threadId: input.threadId,
        commandId: input.commandId,
        kind: "discard_volumes",
        work: runSingleFlight(
          input.threadId,
          purgeRetentionDiscardedSingleFlight(input.threadId, expectedDigest),
        ),
      });
    }
    if (isRetentionBlocked) {
      return yield* runBackgroundOperation({
        threadId: input.threadId,
        commandId: input.commandId,
        kind: "import_commits",
        work: runSingleFlight(
          input.threadId,
          processRetentionDueSingleFlight(input.threadId, { explicitImport: true }),
        ),
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "import_commits",
      work: runSingleFlight(
        input.threadId,
        reconcileDeletedSingleFlight(input.threadId, false, undefined, {
          ignorePersistedForce: true,
        }),
      ),
    });
  });

  const forkToContainer = Effect.fn("ContainerReconciler.forkToContainer")(function* (
    input: ContainerForkToContainerInput,
  ): Effect.fn.Return<ContainerForkAccepted, ContainerError> {
    const existing = yield* store.get(input.threadId);
    if (existing !== null && existing.executionTarget === "container") {
      return yield* new ContainerConfinementError({
        code: "container_source_unsupported",
        reason: "Forking a container thread into another container thread is not supported in M2.",
      });
    }
    return yield* new ContainerOperationError({
      operation: "forkToContainer",
      detail: "Host-to-container fork is not enabled on this server build yet.",
    });
  });

  const prepareHostFork = Effect.fn("ContainerReconciler.prepareHostFork")(function* (
    input: ContainerPrepareHostForkInput,
  ): Effect.fn.Return<ContainerHostForkReview, ContainerError> {
    if (Option.isNone(hostFork)) {
      return yield* new ContainerOperationError({
        operation: "prepareHostFork",
        detail: "Continue on Host service is unavailable.",
      });
    }
    return yield* hostFork.value.prepareHostFork(input);
  });

  const forkToHost = Effect.fn("ContainerReconciler.forkToHost")(function* (
    input: ContainerForkToHostInput,
  ): Effect.fn.Return<ContainerForkAccepted, ContainerError> {
    if (Option.isNone(hostFork)) {
      return yield* new ContainerOperationError({
        operation: "forkToHost",
        detail: "Continue on Host service is unavailable.",
      });
    }
    const accepted = yield* hostFork.value.forkToHost(input);
    const summary = yield* hostFork.value
      .summary(accepted.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    yield* publishThreadUpdate(accepted.threadId, { type: "update", hostFork: summary });
    yield* publishThreadUpdate(input.threadId, { type: "update", hostFork: summary });
    return accepted;
  });

  const releaseHeldFiles = Effect.fn("ContainerReconciler.releaseHeldFiles")(function* (
    input: ContainerReleaseHeldFilesInput,
  ): Effect.fn.Return<ContainerOperationAccepted, ContainerError> {
    if (Option.isNone(hostFork)) {
      return yield* new ContainerOperationError({
        operation: "releaseHeldFiles",
        detail: "Continue on Host service is unavailable.",
      });
    }
    const accepted = yield* hostFork.value.releaseHeldFiles(input);
    if (Option.isSome(hostForkDispatcher)) {
      yield* hostForkDispatcher.value
        .dispatch({
          type: "thread.host-fork.release",
          commandId: input.commandId,
          threadId: input.threadId,
          operationId: input.operationId,
          confirmedCommit: input.confirmedCommit,
          confirmedDigest: input.confirmedDigest,
        })
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("container-host-fork.release-event-failed", {
              threadId: input.threadId,
              operationId: input.operationId,
              cause,
            }),
          ),
        );
    }
    const summary = yield* hostFork.value
      .summary(input.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    yield* publishThreadUpdate(input.threadId, { type: "update", hostFork: summary });
    if (summary !== null && summary.sourceThreadId !== input.threadId) {
      yield* publishThreadUpdate(summary.sourceThreadId, { type: "update", hostFork: summary });
    }
    return accepted;
  });

  return ContainerReconciler.of({
    registerContainerThread,
    registerVolumeThread,
    bindWorktree: registerContainerThread,
    ensureRunning,
    reconcileDesiredState,
    stopForSettle,
    archiveThread,
    unarchiveThread,
    rebuildThread,
    deleteThread,
    abortLaunchWorktree,
    reconcilePending,
    syncEgressPolicy,
    getEngineStatus,
    retryEngine,
    subscribeEngineStatus,
    subscribeState,
    subscribeStats,
    subscribeLogs,
    listBlocked,
    requestRestart,
    requestRebuild,
    requestImportCommits,
    requestGrantSite,
    requestRevokeGrant,
    answerApproval,
    previewThreadDeletion,
    previewProjectDeletion,
    validateDeleteConfirmation,
    revalidateChildForceDelete,
    listPendingCleanups,
    importAndPurgeDeleted,
    forkToContainer,
    prepareHostFork,
    forkToHost,
    releaseHeldFiles,
    registerLifecycleListener,
    registerConnectionApprovalHandler,
    notifyConnectionsChanged: Effect.fn("ContainerReconciler.notifyConnectionsChanged")(
      (threadId: ThreadId) =>
        publishThreadUpdate(threadId, { type: "update", connectionsChanged: true }),
    ),
    notifyEditorChanged: Effect.fn("ContainerReconciler.notifyEditorChanged")(
      (threadId: ThreadId) =>
        publishThreadUpdate(threadId, { type: "update", editorChanged: true }),
    ),
    subscribeShellStatusUpdates: () => Stream.fromPubSub(shellStatusPubSub),
    subscribeShellStatusChanges: PubSub.subscribe(shellStatusPubSub),
    recentOperations: (threadId) => recentOps.list(threadId),
  });
});

export const layer = Layer.effect(ContainerReconciler, make);

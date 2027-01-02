import {
  scopedProjectKey,
  scopedThreadKey,
  scopeProjectRef,
  scopeThreadRef,
} from "@noli/client-runtime/environment";
import type { EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  type ContainerDeleteConfirmation,
  type ContainerEngineStatus,
  type ContainerProjectDeletionPreviewResult,
  type ContainerThreadDeletionPreviewResult,
  type ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import type { AtomCommandResult } from "@noli/client-runtime/state/runtime";
import { OrchestrationV2DispatchCommandError } from "@noli/contracts/orchestrationV2";
import { ProjectMutationError } from "@noli/contracts/project";
import * as Schema from "effect/Schema";

const isDeleteStaleSchemaError = Schema.is(ContainerDeleteConfirmationStaleError);
const isConfinementSchemaError = Schema.is(ContainerConfinementError);
const isDispatchCommandSchemaError = Schema.is(OrchestrationV2DispatchCommandError);
const isProjectMutationSchemaError = Schema.is(ProjectMutationError);

const STALE_DELETE_CODES = new Set(["delete_confirmation_stale", "unimported_commits"]);

/** Sentinel success value returned by thread deletion helpers when the user cancels a dialog. */
export const THREAD_DELETE_CANCELLED = Symbol.for("noli.threadDeleteCancelled");

export function isThreadDeleteCancelled(
  result: AtomCommandResult<unknown, unknown> | null,
): boolean {
  return result !== null && result._tag === "Success" && result.value === THREAD_DELETE_CANCELLED;
}

/**
 * Maps a cancelled thread delete to `null` so `deleteSelectedThreadEntries` skips it rather than
 * recording the live thread in `deletedThreadKeys`.
 */
export function mapThreadDeleteResultForBulk<T extends AtomCommandResult<unknown, unknown> | null>(
  result: T,
): T | null {
  return isThreadDeleteCancelled(result) ? null : result;
}

export interface ContainerDeleteStaleNotice {
  readonly activeRun: boolean;
  readonly detail: string | null;
}

export interface ContainerDeleteEntrySummary {
  readonly key: string;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly title: string;
  readonly machineLabel: string;
  readonly workspaceMode: ContainerWorkspaceMode;
  readonly status: "ready" | "unavailable";
  readonly unimportedCommits: number;
  readonly uncommittedFilesInVolume: number;
  readonly ignoredFilesInVolume: number;
  readonly stashCount: number;
  readonly tagCount: number;
  readonly unresolvedRefCount: number;
  readonly hasConflicts: boolean;
  readonly unavailableDetail?: string;
}

export interface ContainerDeletePreviewState {
  readonly entries: ReadonlyArray<ContainerDeleteEntrySummary>;
  readonly totalUnimportedCommits: number;
  readonly totalUncommittedFilesInVolume: number;
  readonly totalIgnoredFilesInVolume: number;
  readonly totalStashes: number;
  readonly totalPrivateTags: number;
  readonly totalUnresolvedRefs: number;
  readonly hasAnyConflicts: boolean;
  readonly hasVolumeWorkspace: boolean;
  readonly unavailableCount: number;
  readonly previewError: string | null;
  readonly affectedEnvironmentIds: ReadonlyArray<EnvironmentId>;
  readonly unavailableMachineLabels: ReadonlyArray<string>;
  /** Server-issued tokens keyed by scoped thread key (thread/bulk) or scoped project key (project). */
  readonly confirmations: ReadonlyMap<string, ContainerDeleteConfirmation> | null;
}

/** True when an entry holds any unimported commit or Inside Docker volume-only data. */
export function entryHasPreservationData(entry: ContainerDeleteEntrySummary): boolean {
  return (
    entry.status === "ready" &&
    (entry.unimportedCommits > 0 ||
      entry.uncommittedFilesInVolume > 0 ||
      entry.ignoredFilesInVolume > 0 ||
      entry.stashCount > 0 ||
      entry.tagCount > 0 ||
      entry.unresolvedRefCount > 0 ||
      entry.hasConflicts)
  );
}

/**
 * True only when this specific thread requires `forceContainerDelete: true` to delete.
 * Keeps bulk deletes isolated so a dirty volume sibling never forces Host worktree removal
 * on a clean `bind_worktree` thread.
 */
export function entryRequiresForceDelete(entry: ContainerDeleteEntrySummary): boolean {
  if (entry.status !== "ready") return false;
  return entry.workspaceMode === "volume"
    ? entryHasPreservationData(entry)
    : entry.unimportedCommits > 0;
}

/** True when preview state holds any non-commit volume data that requires discard confirmation. */
export function hasNonCommitVolumeData(state: ContainerDeletePreviewState): boolean {
  return (
    state.totalUncommittedFilesInVolume > 0 ||
    state.totalIgnoredFilesInVolume > 0 ||
    state.totalStashes > 0 ||
    state.totalPrivateTags > 0 ||
    state.totalUnresolvedRefs > 0 ||
    state.hasAnyConflicts
  );
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value.trim() : null;
}

function matchStaleDeleteNode(value: unknown): {
  readonly matched: boolean;
  readonly detail: string | null;
} {
  if (isDeleteStaleSchemaError(value)) {
    return {
      matched: true,
      detail: readNonEmptyString(value.reason) ?? readNonEmptyString(value.message),
    };
  }
  if (isConfinementSchemaError(value)) {
    return STALE_DELETE_CODES.has(value.code)
      ? {
          matched: true,
          detail: readNonEmptyString(value.reason) ?? readNonEmptyString(value.message),
        }
      : { matched: false, detail: null };
  }
  if (isDispatchCommandSchemaError(value)) {
    return value.code !== undefined && STALE_DELETE_CODES.has(value.code)
      ? {
          matched: true,
          detail: readNonEmptyString(value.detail) ?? readNonEmptyString(value.message),
        }
      : { matched: false, detail: null };
  }
  if (isProjectMutationSchemaError(value)) {
    return value.code !== undefined && STALE_DELETE_CODES.has(value.code)
      ? { matched: true, detail: readNonEmptyString(value.message) }
      : { matched: false, detail: null };
  }
  if (typeof value !== "object" || value === null) {
    return { matched: false, detail: null };
  }
  const record = value as {
    readonly _tag?: unknown;
    readonly code?: unknown;
    readonly detail?: unknown;
    readonly reason?: unknown;
    readonly message?: unknown;
  };
  if (
    record._tag === "ContainerDeleteConfirmationStaleError" ||
    (typeof record.code === "string" && STALE_DELETE_CODES.has(record.code))
  ) {
    return {
      matched: true,
      detail:
        readNonEmptyString(record.reason) ??
        readNonEmptyString(record.detail) ??
        readNonEmptyString(record.message),
    };
  }
  return { matched: false, detail: null };
}

function findStaleDeleteMatch(
  error: unknown,
  seen = new Set<unknown>(),
): { readonly matched: boolean; readonly detail: string | null } {
  if (error === undefined || error === null || seen.has(error)) {
    return { matched: false, detail: null };
  }
  seen.add(error);

  if (Array.isArray(error)) {
    for (const item of error) {
      const nested = findStaleDeleteMatch(item, seen);
      if (nested.matched) return nested;
    }
    return { matched: false, detail: null };
  }

  const direct = matchStaleDeleteNode(error);
  if (direct.matched) return direct;

  if (typeof error !== "object") return { matched: false, detail: null };
  const record = error as {
    readonly cause?: unknown;
    readonly error?: unknown;
    readonly errors?: unknown;
  };
  for (const child of [record.cause, record.error, record.errors]) {
    const nested = findStaleDeleteMatch(child, seen);
    if (nested.matched) return nested;
  }
  return { matched: false, detail: null };
}

/** True when the server rejected a delete because a confirmation token expired, raced, or hit an active run. */
export function isContainerDeleteStaleError(error: unknown): boolean {
  return findStaleDeleteMatch(error).matched;
}

/** Extracts the server's stale-delete reason and flags active-run refusals so the dialog can instruct the user to stop the run first. */
export function extractContainerDeleteStaleNotice(error: unknown): ContainerDeleteStaleNotice {
  const match = findStaleDeleteMatch(error);
  const detail = match.detail;
  return {
    activeRun: detail !== null && /\bactive run\b/i.test(detail),
    detail,
  };
}

/**
 * True when deletion must stop and prompt the user via `ContainerDeleteDialog` (even if
 * `confirmThreadDelete === false`): either unimported data exists or Docker could not be inspected.
 */
export function needsContainerDeleteDialog(state: ContainerDeletePreviewState): boolean {
  return (
    state.unavailableCount > 0 ||
    state.previewError !== null ||
    (state.hasVolumeWorkspace && state.confirmations === null) ||
    state.totalUnimportedCommits > 0 ||
    hasNonCommitVolumeData(state)
  );
}

/** Classifies which action set `ContainerDeleteDialog` renders. Mode 2 (`unavailable`) never offers force-delete. */
export function resolveContainerDeleteDialogMode(
  state: ContainerDeletePreviewState,
): "unavailable" | "unimported" | "ready" {
  if (
    state.unavailableCount > 0 ||
    state.previewError !== null ||
    (state.hasVolumeWorkspace && state.confirmations === null)
  ) {
    return "unavailable";
  }
  if (state.totalUnimportedCommits > 0 || hasNonCommitVolumeData(state)) {
    return "unimported";
  }
  return "ready";
}

/**
 * True when `targetThreadId` itself runs in a container or owns a cascaded side-chat / subagent
 * container thread in `candidates` (mirroring `Orchestrator.liveDeletionCascadeIds`).
 */
export function hasContainerThreadInCascade(
  targetThreadId: ThreadId,
  targetExecutionTarget: "host" | "container" | undefined,
  candidates: ReadonlyArray<{
    readonly id: ThreadId;
    readonly executionTarget?: "host" | "container" | undefined;
    readonly lineage: {
      readonly parentThreadId: ThreadId | null;
      readonly relationshipToParent?: string | null | undefined;
      readonly sideChat?: boolean | undefined;
    };
  }>,
): boolean {
  const executionTarget =
    targetExecutionTarget ??
    candidates.find((entry) => entry.id === targetThreadId)?.executionTarget;
  if (executionTarget === "container") return true;
  const visited = new Set<ThreadId>([targetThreadId]);
  for (const parentId of visited) {
    for (const entry of candidates) {
      if (entry.lineage.parentThreadId !== parentId) continue;
      if (entry.lineage.sideChat === true || entry.lineage.relationshipToParent === "subagent") {
        if (entry.executionTarget === "container") return true;
        visited.add(entry.id);
      }
    }
  }
  return false;
}

export interface PreviewTargetOutcome<TResult> {
  readonly key: string;
  readonly environmentId: EnvironmentId;
  readonly machineLabel: string;
  readonly outcome:
    | { readonly ok: true; readonly result: TResult }
    | { readonly ok: false; readonly error: string };
}

/** Aggregates single-thread, bulk-thread, or project deletion previews into one dialog state. */
export function aggregateContainerDeletePreviews(
  outcomes: ReadonlyArray<
    PreviewTargetOutcome<
      ContainerThreadDeletionPreviewResult | ContainerProjectDeletionPreviewResult
    >
  >,
): ContainerDeletePreviewState {
  const entriesByThreadKey = new Map<string, ContainerDeleteEntrySummary>();
  const affectedEnvironments = new Set<EnvironmentId>();
  const unavailableMachines = new Set<string>();
  const confirmations = new Map<string, ContainerDeleteConfirmation>();
  let unavailableCount = 0;
  let previewError: string | null = null;
  let allConfirmed = true;

  for (const item of outcomes) {
    affectedEnvironments.add(item.environmentId);
    if (!item.outcome.ok) {
      allConfirmed = false;
      unavailableCount += 1;
      unavailableMachines.add(item.machineLabel);
      previewError = previewError ?? item.outcome.error;
      continue;
    }

    const { result } = item.outcome;
    if (result.unavailableCount > 0 || result.confirmation === null) {
      allConfirmed = false;
      if (
        result.affected.length > 0 &&
        result.confirmation === null &&
        result.unavailableCount === 0
      ) {
        unavailableCount += 1;
        unavailableMachines.add(item.machineLabel);
        previewError =
          previewError ?? "Container deletion could not be confirmed for all affected threads.";
      }
    } else {
      confirmations.set(item.key, result.confirmation);
    }

    for (const affected of result.affected) {
      const entryKey = scopedThreadKey(scopeThreadRef(item.environmentId, affected.threadId));
      if (affected._tag === "ready") {
        // Fail closed for volume-mode entries if any preservation count is explicitly null.
        const volumeCountsIncomplete =
          affected.workspaceMode === "volume" &&
          (affected.uncommittedFilesInVolume === null ||
            affected.ignoredFilesInVolume === null ||
            affected.stashCount === null ||
            affected.tagCount === null ||
            affected.unresolvedRefCount === null);
        if (volumeCountsIncomplete) {
          allConfirmed = false;
          unavailableMachines.add(affected.machineLabel);
          previewError =
            previewError ?? "Inside Docker workspace state could not be verified completely.";
          entriesByThreadKey.set(entryKey, {
            key: entryKey,
            environmentId: item.environmentId,
            threadId: affected.threadId,
            title: affected.title,
            machineLabel: affected.machineLabel,
            workspaceMode: "volume",
            status: "unavailable",
            unimportedCommits: 0,
            uncommittedFilesInVolume: 0,
            ignoredFilesInVolume: 0,
            stashCount: 0,
            tagCount: 0,
            unresolvedRefCount: 0,
            hasConflicts: false,
            unavailableDetail: "Inside Docker workspace state could not be verified completely.",
          });
          continue;
        }
        const existing = entriesByThreadKey.get(entryKey);
        if (existing === undefined || existing.status !== "unavailable") {
          entriesByThreadKey.set(entryKey, {
            key: entryKey,
            environmentId: item.environmentId,
            threadId: affected.threadId,
            title: affected.title,
            machineLabel: affected.machineLabel,
            workspaceMode: affected.workspaceMode,
            status: "ready",
            unimportedCommits: affected.unimportedCommits,
            uncommittedFilesInVolume: affected.uncommittedFilesInVolume ?? 0,
            ignoredFilesInVolume: affected.ignoredFilesInVolume ?? 0,
            stashCount: affected.stashCount ?? 0,
            tagCount: affected.tagCount ?? 0,
            unresolvedRefCount: affected.unresolvedRefCount ?? 0,
            hasConflicts: affected.hasConflicts === true,
          });
        }
      } else {
        unavailableMachines.add(affected.machineLabel);
        entriesByThreadKey.set(entryKey, {
          key: entryKey,
          environmentId: item.environmentId,
          threadId: affected.threadId,
          title: affected.title,
          machineLabel: affected.machineLabel,
          workspaceMode: "bind_worktree",
          status: "unavailable",
          unimportedCommits: 0,
          uncommittedFilesInVolume: 0,
          ignoredFilesInVolume: 0,
          stashCount: 0,
          tagCount: 0,
          unresolvedRefCount: 0,
          hasConflicts: false,
          unavailableDetail: affected.detail,
        });
      }
    }

    if (
      result.unavailableCount > 0 &&
      result.affected.every((entry) => entry._tag !== "unavailable")
    ) {
      unavailableCount += result.unavailableCount;
      unavailableMachines.add(item.machineLabel);
    }
  }

  const entries = [...entriesByThreadKey.values()];
  let totalUnimportedCommits = 0;
  let totalUncommittedFilesInVolume = 0;
  let totalIgnoredFilesInVolume = 0;
  let totalStashes = 0;
  let totalPrivateTags = 0;
  let totalUnresolvedRefs = 0;
  let hasAnyConflicts = false;
  let hasVolumeWorkspace = false;
  for (const entry of entries) {
    if (entry.workspaceMode === "volume") {
      hasVolumeWorkspace = true;
    }
    if (entry.status === "unavailable") {
      unavailableCount += 1;
    } else {
      totalUnimportedCommits += entry.unimportedCommits;
      totalUncommittedFilesInVolume += entry.uncommittedFilesInVolume;
      totalIgnoredFilesInVolume += entry.ignoredFilesInVolume;
      totalStashes += entry.stashCount;
      totalPrivateTags += entry.tagCount;
      totalUnresolvedRefs += entry.unresolvedRefCount;
      if (entry.hasConflicts) hasAnyConflicts = true;
    }
  }

  return {
    entries,
    totalUnimportedCommits,
    totalUncommittedFilesInVolume,
    totalIgnoredFilesInVolume,
    totalStashes,
    totalPrivateTags,
    totalUnresolvedRefs,
    hasAnyConflicts,
    hasVolumeWorkspace,
    unavailableCount,
    previewError,
    affectedEnvironmentIds: [...affectedEnvironments],
    unavailableMachineLabels: [...unavailableMachines],
    confirmations:
      allConfirmed && unavailableCount === 0 && previewError === null ? confirmations : null,
  };
}

/** Runs async work across items with bounded concurrency (no unbounded fan-out). */
export async function mapWithConcurrency<T, R>(
  items: ReadonlyArray<T>,
  limit: number,
  worker: (item: T) => Promise<R>,
): Promise<ReadonlyArray<R>> {
  const results = new Array<R>(items.length);
  let nextIndex = 0;
  const runWorker = async () => {
    while (nextIndex < items.length) {
      const current = nextIndex;
      nextIndex += 1;
      results[current] = await worker(items[current]!);
    }
  };
  const workers = Array.from({ length: Math.min(limit, items.length) }, () => runWorker());
  await Promise.all(workers);
  return results;
}

export function previewKeyForThread(environmentId: EnvironmentId, threadId: ThreadId): string {
  return scopedThreadKey(scopeThreadRef(environmentId, threadId));
}

export function previewKeyForProject(environmentId: EnvironmentId, projectId: ProjectId): string {
  return scopedProjectKey(scopeProjectRef(environmentId, projectId));
}

/**
 * True only when the desktop app can launch the local host's Docker application directly.
 * Remote Mesh machines and secondary backends always fall back to retrying or opening settings.
 */
export function canLaunchLocalDockerEngine(input: {
  readonly environmentId: EnvironmentId;
  readonly hostEnvironmentId: string | null;
  readonly engineStatus: ContainerEngineStatus | null;
  readonly desktopBridge?:
    | {
        readonly openDockerApp?: unknown;
        readonly getClientPlatform: () => string;
      }
    | undefined;
}): boolean {
  const bridge =
    input.desktopBridge ?? (typeof window === "undefined" ? undefined : window.desktopBridge);
  if (!bridge?.openDockerApp) return false;
  if (input.hostEnvironmentId === null || input.environmentId !== input.hostEnvironmentId) {
    return false;
  }
  const clientPlatform = bridge.getClientPlatform();
  if (clientPlatform !== "darwin" && clientPlatform !== "win32") return false;
  return (
    input.engineStatus !== null &&
    input.engineStatus.status === "docker_stopped" &&
    input.engineStatus.canLaunchEngine
  );
}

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
} from "@noli/contracts/containers";
import * as Schema from "effect/Schema";

const isDeleteStaleSchemaError = Schema.is(ContainerDeleteConfirmationStaleError);
const isConfinementSchemaError = Schema.is(ContainerConfinementError);

export interface ContainerDeleteEntrySummary {
  readonly key: string;
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly title: string;
  readonly machineLabel: string;
  readonly status: "ready" | "unavailable";
  readonly unimportedCommits: number;
  readonly uncommittedFilesInVolume: number;
  readonly unavailableDetail?: string;
}

export interface ContainerDeletePreviewState {
  readonly entries: ReadonlyArray<ContainerDeleteEntrySummary>;
  readonly totalUnimportedCommits: number;
  readonly totalUncommittedFilesInVolume: number;
  readonly unavailableCount: number;
  readonly previewError: string | null;
  readonly affectedEnvironmentIds: ReadonlyArray<EnvironmentId>;
  readonly unavailableMachineLabels: ReadonlyArray<string>;
  /** Server-issued tokens keyed by scoped thread key (thread/bulk) or scoped project key (project). */
  readonly confirmations: ReadonlyMap<string, ContainerDeleteConfirmation> | null;
}

/** True when the server rejected a delete because a confirmation token expired or commits raced. */
export function isContainerDeleteStaleError(error: unknown): boolean {
  if (isDeleteStaleSchemaError(error)) return true;
  if (isConfinementSchemaError(error)) {
    return error.code === "delete_confirmation_stale" || error.code === "unimported_commits";
  }
  if (typeof error !== "object" || error === null) return false;
  if (
    "_tag" in error &&
    (error as { readonly _tag?: unknown })._tag === "ContainerDeleteConfirmationStaleError"
  ) {
    return true;
  }
  if ("code" in error) {
    const code = (error as { readonly code?: unknown }).code;
    return code === "delete_confirmation_stale" || code === "unimported_commits";
  }
  return false;
}

/**
 * True when deletion must stop and prompt the user via `ContainerDeleteDialog` (even if
 * `confirmThreadDelete === false`): either unimported data exists or Docker could not be inspected.
 */
export function needsContainerDeleteDialog(state: ContainerDeletePreviewState): boolean {
  return (
    state.unavailableCount > 0 ||
    state.previewError !== null ||
    state.totalUnimportedCommits > 0 ||
    state.totalUncommittedFilesInVolume > 0
  );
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
    } else {
      confirmations.set(item.key, result.confirmation);
    }

    for (const affected of result.affected) {
      const entryKey = scopedThreadKey(scopeThreadRef(item.environmentId, affected.threadId));
      if (affected._tag === "ready") {
        const existing = entriesByThreadKey.get(entryKey);
        if (existing === undefined || existing.status !== "unavailable") {
          entriesByThreadKey.set(entryKey, {
            key: entryKey,
            environmentId: item.environmentId,
            threadId: affected.threadId,
            title: affected.title,
            machineLabel: affected.machineLabel,
            status: "ready",
            unimportedCommits: affected.unimportedCommits,
            uncommittedFilesInVolume: affected.uncommittedFilesInVolume ?? 0,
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
          status: "unavailable",
          unimportedCommits: 0,
          uncommittedFilesInVolume: 0,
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
  for (const entry of entries) {
    if (entry.status === "unavailable") {
      unavailableCount += 1;
    } else {
      totalUnimportedCommits += entry.unimportedCommits;
      totalUncommittedFilesInVolume += entry.uncommittedFilesInVolume;
    }
  }

  return {
    entries,
    totalUnimportedCommits,
    totalUncommittedFilesInVolume,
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

import type { CommandId, EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerBlockedEntry,
  ContainerEffectiveGrant,
  ContainerEngineIssueKind,
  ContainerEngineStatus,
  ContainerGrantScope,
  ContainerGrantSiteInput,
  ContainerImportAndPurgeDeletedInput,
  ContainerListBlockedResult,
  ContainerLogEvent,
  ContainerOperationKind,
  ContainerOperationRecord,
  ContainerRebuildInput,
  ContainerRevokeGrantInput,
  ContainerStateEvent,
  ContainerThreadSnapshot,
} from "@noli/contracts/containers";
import { DOCKER_LOG_BYTES_MAX } from "@noli/contracts/docker";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { WS_METHODS } from "@noli/contracts/rpc";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";
import { mSource, msg } from "gt-i18n";

import type { EnvironmentRegistry } from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import { parseThreadKey, threadKey } from "./entities.ts";
import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
  createEnvironmentRpcSubscriptionAtomFamily,
} from "./runtime.ts";

/** Grace window before an accepted op absent from a fresh snapshot is considered pruned. */
export const SNAPSHOT_OP_STALE_MS = 60_000;
/** Bounded FIFO set of settled op IDs so reconnect snapshots never replay failure notices. */
export const NOTIFIED_OP_IDS_MAX = 64;
/** Initial blocked-row ceiling before explicit cursor pagination loads older pages. */
export const CONTAINER_BLOCKED_BASE_LIMIT = 10;
/** Hard memory ceiling for live blocked-row accumulation before tail eviction resets pagination. */
export const CONTAINER_BLOCKED_MAX_ROWS = 200;
/** Bounded recent-operations ring size mirrored from the server snapshot. */
export const CONTAINER_RECENT_OPERATIONS_MAX = 32;
/** Max thread op histories kept in memory across unmounts; active pending entries are preserved. */
const TRACKED_THREADS_MAX = 128;

export type ContainerDisplayState =
  | "waiting_for_docker"
  | "starting"
  | "running"
  | "stopping"
  | "stopped"
  | "archived"
  | "failed"
  | "needs_rebuild"
  | "deleted";

/**
 * Exhaustive lifecycle mapper shared by Sidebar, ChatHeader, locked Composer trigger, banners,
 * and the Container right-panel tab.
 */
export function resolveContainerDisplayState(input: {
  readonly actualState: ContainerActualState;
  readonly engineIssue: ContainerEngineIssueKind | null;
  readonly threadArchived?: boolean;
}): ContainerDisplayState {
  if (input.engineIssue !== null && input.actualState !== "deleted") {
    return "waiting_for_docker";
  }
  switch (input.actualState) {
    case "creating":
      return "starting";
    case "running":
      return "running";
    case "stopping":
      return "stopping";
    case "stopped":
      return "stopped";
    case "absent":
      return input.threadArchived === true ? "archived" : "stopped";
    case "failed":
    case "delete_pending_import":
      return "failed";
    case "needs_rebuild":
      return "needs_rebuild";
    case "deleted":
      return "deleted";
    default: {
      const exhaustive: never = input.actualState;
      return exhaustive;
    }
  }
}

export interface ContainerLogsState {
  readonly text: string;
  readonly truncated: boolean;
}

export function appendContainerLogs(
  state: ContainerLogsState,
  chunk: ContainerLogEvent,
): ContainerLogsState {
  const text = state.text + chunk.text;
  if (text.length <= DOCKER_LOG_BYTES_MAX) {
    return { text, truncated: state.truncated || chunk.truncated };
  }
  const cut = text.length - DOCKER_LOG_BYTES_MAX;
  const line = text.indexOf("\n", cut);
  return { text: text.slice(line === -1 ? cut : line + 1), truncated: true };
}

function compareBlockedEntriesNewestFirst(
  left: ContainerBlockedEntry,
  right: ContainerBlockedEntry,
): number {
  const byTime = right.lastSeenAt.localeCompare(left.lastSeenAt);
  return byTime !== 0 ? byTime : right.id.localeCompare(left.id);
}

function mergeBlockedEntries(
  previous: ReadonlyArray<ContainerBlockedEntry>,
  incoming: ReadonlyArray<ContainerBlockedEntry>,
  maxRows: number,
): { readonly entries: ReadonlyArray<ContainerBlockedEntry>; readonly evicted: boolean } {
  if (incoming.length === 0) return { entries: previous, evicted: false };
  const byId = new Map<string, ContainerBlockedEntry>(previous.map((entry) => [entry.id, entry]));
  for (const entry of incoming) {
    byId.set(entry.id, entry);
  }
  const sorted = [...byId.values()].sort(compareBlockedEntriesNewestFirst);
  if (sorted.length <= maxRows) {
    return { entries: sorted, evicted: false };
  }
  return { entries: sorted.slice(0, maxRows), evicted: true };
}

function mergeRecentOperations(
  previous: ReadonlyArray<ContainerOperationRecord>,
  incoming: ReadonlyArray<ContainerOperationRecord>,
): ReadonlyArray<ContainerOperationRecord> {
  if (incoming.length === 0) return previous;
  const byId = new Map<CommandId, ContainerOperationRecord>(
    previous.map((entry) => [entry.commandId, entry]),
  );
  for (const entry of incoming) {
    byId.set(entry.commandId, entry);
  }
  const merged = [...byId.values()];
  if (merged.length <= CONTAINER_RECENT_OPERATIONS_MAX) return merged;
  const pending = merged.filter((entry) => entry.status === "pending");
  const settled = merged
    .filter((entry) => entry.status !== "pending")
    .sort((left, right) => left.updatedAt.localeCompare(right.updatedAt));
  const keepSettled = Math.max(0, CONTAINER_RECENT_OPERATIONS_MAX - pending.length);
  return [...(keepSettled <= 0 ? [] : settled.slice(-keepSettled)), ...pending];
}

/**
 * Applies a live container state snapshot or delta update while preserving object identity for
 * every section the delta did not touch.
 */
export function applyContainerStateEvent(
  previous: ContainerThreadSnapshot | null,
  event: ContainerStateEvent,
  maxBlockedRows?: number,
): ContainerThreadSnapshot | null {
  if (event.type === "snapshot") {
    return event.snapshot;
  }
  if (previous === null) {
    return null;
  }
  const blockedLimit =
    maxBlockedRows ?? Math.max(CONTAINER_BLOCKED_MAX_ROWS, previous.blocked.length);
  const mergedBlocked =
    event.blockedAddedOrUpdated !== undefined && event.blockedAddedOrUpdated.length > 0
      ? mergeBlockedEntries(previous.blocked, event.blockedAddedOrUpdated, blockedLimit)
      : { entries: previous.blocked, evicted: false };
  const recentOperations =
    event.settledOperations !== undefined && event.settledOperations.length > 0
      ? mergeRecentOperations(previous.recentOperations, event.settledOperations)
      : previous.recentOperations;
  return {
    record: event.record ?? previous.record,
    engineStatus: event.engineStatus ?? previous.engineStatus,
    startedAt: event.startedAt !== undefined ? event.startedAt : previous.startedAt,
    imageDigest: event.imageDigest !== undefined ? event.imageDigest : previous.imageDigest,
    grants: event.grants ?? previous.grants,
    accounts: event.accounts ?? previous.accounts,
    ports: event.ports ?? previous.ports,
    blocked: mergedBlocked.entries,
    blockedTotal: event.blockedTotal ?? previous.blockedTotal,
    // Tail eviction invalidates the keyset cursor; clear it so pagination never skips evicted rows.
    blockedNextCursor: mergedBlocked.evicted ? null : previous.blockedNextCursor,
    unimportedCommits:
      event.unimportedCommits !== undefined ? event.unimportedCommits : previous.unimportedCommits,
    uncommittedFiles:
      event.uncommittedFiles !== undefined ? event.uncommittedFiles : previous.uncommittedFiles,
    recentOperations,
    omitted: event.omitted ?? previous.omitted,
    pendingRestart: event.pendingRestart ?? previous.pendingRestart,
    hostFork: event.hostFork !== undefined ? event.hostFork : previous.hostFork,
    ...(event.workspaceVolume !== undefined
      ? { workspaceVolume: event.workspaceVolume }
      : previous.workspaceVolume !== undefined
        ? { workspaceVolume: previous.workspaceVolume }
        : {}),
    ...(event.workspaceSeededAt !== undefined
      ? { workspaceSeededAt: event.workspaceSeededAt }
      : previous.workspaceSeededAt !== undefined
        ? { workspaceSeededAt: previous.workspaceSeededAt }
        : {}),
    ...(event.purgeAfter !== undefined
      ? { purgeAfter: event.purgeAfter }
      : previous.purgeAfter !== undefined
        ? { purgeAfter: previous.purgeAfter }
        : {}),
    ...(event.retentionBlockedReason !== undefined
      ? { retentionBlockedReason: event.retentionBlockedReason }
      : previous.retentionBlockedReason !== undefined
        ? { retentionBlockedReason: previous.retentionBlockedReason }
        : {}),
  };
}

/** Merges a cursor-paginated `containerListBlocked` page without duplicating rows under live traffic. */
export function mergeContainerBlockedPage(
  previous: ContainerThreadSnapshot,
  page: ContainerListBlockedResult,
): ContainerThreadSnapshot {
  const byId = new Map<string, ContainerBlockedEntry>(
    previous.blocked.map((entry) => [entry.id, entry]),
  );
  for (const entry of page.entries) {
    const existing = byId.get(entry.id);
    if (existing === undefined || entry.lastSeenAt.localeCompare(existing.lastSeenAt) >= 0) {
      byId.set(entry.id, entry);
    }
  }
  return {
    ...previous,
    blocked: [...byId.values()].sort(compareBlockedEntriesNewestFirst),
    blockedTotal: page.total,
    blockedNextCursor: page.nextCursor,
  };
}

export interface ContainerPendingOp {
  readonly commandId: CommandId;
  readonly kind: ContainerOperationKind;
  readonly createdAtMs: number;
  /** False until the RPC accept call resolves so concurrent snapshots never prune an in-flight RPC. */
  readonly accepted: boolean;
  /** True only for `importAndPurgeDeleted` ops on deleted threads listed in `pendingCleanups`. */
  readonly deletedCleanup?: true;
  readonly grantId?: string;
  readonly host?: string;
  readonly scope?: ContainerGrantScope;
  readonly clearHome?: boolean;
}

export interface ContainerOpFailureNotice {
  readonly commandId: CommandId;
  readonly kind: ContainerOperationKind;
  readonly error: string;
  readonly grantId?: string;
}

export interface ContainerThreadOpsState {
  readonly pendingOps: ReadonlyMap<CommandId, ContainerPendingOp>;
  readonly notifiedOpIds: ReadonlyArray<CommandId>;
  readonly settledErrors: ReadonlyMap<CommandId, string>;
}

export const EMPTY_CONTAINER_THREAD_OPS: ContainerThreadOpsState = {
  pendingOps: new Map(),
  notifiedOpIds: [],
  settledErrors: new Map(),
};

export interface ReconcileOperationsResult extends ContainerThreadOpsState {
  readonly failureNotices: ReadonlyArray<ContainerOpFailureNotice>;
  readonly settledOps: ReadonlyArray<ContainerOperationRecord>;
}

function appendNotifiedOpId(
  current: ReadonlyArray<CommandId>,
  commandId: CommandId,
): ReadonlyArray<CommandId> {
  if (current.includes(commandId)) return current;
  const next = [...current, commandId];
  return next.length > NOTIFIED_OP_IDS_MAX ? next.slice(-NOTIFIED_OP_IDS_MAX) : next;
}

/**
 * Deterministic client reconciler run on both authoritative `snapshot.recentOperations` and
 * incremental `update.settledOperations` events.
 */
export function reconcileOperations(
  pendingOps: ReadonlyMap<CommandId, ContainerPendingOp>,
  notifiedOpIds: ReadonlyArray<CommandId>,
  ops: ReadonlyArray<ContainerOperationRecord>,
  mode: "snapshot" | "delta",
  nowMs: number,
  settledErrors: ReadonlyMap<CommandId, string> = EMPTY_CONTAINER_THREAD_OPS.settledErrors,
): ReconcileOperationsResult {
  const nextPending = new Map<CommandId, ContainerPendingOp>(pendingOps);
  let nextNotified = notifiedOpIds;
  const notifiedSet = new Set<CommandId>(notifiedOpIds);
  const nextSettledErrors = new Map<CommandId, string>(settledErrors);
  const failureNotices: ContainerOpFailureNotice[] = [];
  const settledOps: ContainerOperationRecord[] = [];
  const seenIds = new Set<CommandId>();

  for (const op of ops) {
    seenIds.add(op.commandId);
    if (op.status === "pending") {
      const existing = nextPending.get(op.commandId);
      const parsedAt = Date.parse(op.updatedAt);
      const createdAtMs = existing?.createdAtMs ?? (Number.isFinite(parsedAt) ? parsedAt : nowMs);
      nextPending.set(op.commandId, {
        ...existing,
        commandId: op.commandId,
        kind: op.kind,
        createdAtMs,
        accepted: true,
        ...(op.grantId !== undefined ? { grantId: op.grantId } : {}),
      });
      continue;
    }

    const wasPending = nextPending.delete(op.commandId);
    if (op.status === "succeeded") {
      nextSettledErrors.delete(op.commandId);
      if (!notifiedSet.has(op.commandId)) {
        notifiedSet.add(op.commandId);
        nextNotified = appendNotifiedOpId(nextNotified, op.commandId);
        settledOps.push(op);
      } else if (wasPending) {
        settledOps.push(op);
      }
      continue;
    }

    // status === "failed"
    const errorMessage = op.error ?? mSource(msg("Container operation failed."));
    if (!notifiedSet.has(op.commandId)) {
      notifiedSet.add(op.commandId);
      nextNotified = appendNotifiedOpId(nextNotified, op.commandId);
      nextSettledErrors.set(op.commandId, errorMessage);
      settledOps.push(op);
      failureNotices.push({
        commandId: op.commandId,
        kind: op.kind,
        error: errorMessage,
        ...(op.grantId !== undefined ? { grantId: op.grantId } : {}),
      });
    } else if (wasPending) {
      nextSettledErrors.set(op.commandId, errorMessage);
      settledOps.push(op);
    }
  }

  if (mode === "snapshot") {
    let settledCount = 0;
    let oldestSettledMs: number | null = null;
    for (const op of ops) {
      if (op.status === "pending") continue;
      settledCount += 1;
      const timestamp = Date.parse(op.updatedAt);
      if (!Number.isFinite(timestamp)) continue;
      if (oldestSettledMs === null || timestamp < oldestSettledMs) {
        oldestSettledMs = timestamp;
      }
    }
    // Only treat the ring as having evicted older ops once it is full; otherwise rely on the
    // staleness TTL so cross-machine clock skew never drops a newly accepted op on first snapshot.
    const ringFull = settledCount >= CONTAINER_RECENT_OPERATIONS_MAX;
    for (const [commandId, entry] of nextPending) {
      if (seenIds.has(commandId) || !entry.accepted) continue;
      const olderThanRing =
        ringFull && oldestSettledMs !== null && entry.createdAtMs < oldestSettledMs;
      const expired = nowMs - entry.createdAtMs >= SNAPSHOT_OP_STALE_MS;
      if (olderThanRing || expired) {
        nextPending.delete(commandId);
      }
    }
  }

  // Keep settledErrors bounded to the retained FIFO notifiedOpIds window.
  if (nextSettledErrors.size > NOTIFIED_OP_IDS_MAX) {
    const retainedIds = new Set<CommandId>(nextNotified);
    for (const commandId of nextSettledErrors.keys()) {
      if (!retainedIds.has(commandId)) {
        nextSettledErrors.delete(commandId);
      }
    }
  }

  return {
    pendingOps: nextPending,
    notifiedOpIds: nextNotified,
    settledErrors: nextSettledErrors,
    failureNotices,
    settledOps,
  };
}

export interface ContainerWallGrantRow extends ContainerEffectiveGrant {
  /** True only when an active revoke operation targets this row's exact `grantId`. */
  readonly revoking: boolean;
  /** Bridges open only while the container is actively running. */
  readonly bridgeOpen: boolean;
}

export interface ContainerWallState {
  readonly displayState: ContainerDisplayState;
  readonly wallOpen: boolean;
  readonly grants: ReadonlyArray<ContainerWallGrantRow>;
  readonly sites: ReadonlyArray<ContainerWallGrantRow>;
  readonly folders: ReadonlyArray<ContainerWallGrantRow>;
  readonly restarting: boolean;
  readonly rebuilding: boolean;
  readonly importingCommits: boolean;
  readonly grantingHosts: ReadonlySet<string>;
  readonly forkingToHost: boolean;
  readonly forkingToContainer: boolean;
  readonly releasingHeldFiles: boolean;
  readonly hasPendingOps: boolean;
}

/**
 * Projects authoritative container state + durable `commandId`-keyed pending ops into The Wall's
 * view model. Matches revoking rows strictly by exact `grantId` so overlapping opposing ops stay
 * isolated.
 */
export function projectContainerWallState(
  snapshot: ContainerThreadSnapshot,
  pendingOps: ReadonlyMap<CommandId, ContainerPendingOp>,
  options?: { readonly threadArchived?: boolean },
): ContainerWallState {
  const displayState = resolveContainerDisplayState({
    actualState: snapshot.record.actualState,
    engineIssue: snapshot.engineStatus.status === "ready" ? null : snapshot.engineStatus.status,
    ...(options?.threadArchived === undefined ? {} : { threadArchived: options.threadArchived }),
  });
  const wallOpen = displayState === "running";
  const revokingGrantIds = new Set<string>();
  const grantingHosts = new Set<string>();
  let restarting = false;
  let rebuilding = false;
  let importingCommits = false;
  let forkingToHost = false;
  let forkingToContainer = false;
  let releasingHeldFiles = false;

  for (const op of pendingOps.values()) {
    switch (op.kind) {
      case "revoke_grant":
        if (op.grantId !== undefined) revokingGrantIds.add(op.grantId);
        break;
      case "grant_site":
        if (op.host !== undefined) grantingHosts.add(op.host);
        break;
      case "restart":
        restarting = true;
        break;
      case "rebuild":
        rebuilding = true;
        break;
      case "import_commits":
        importingCommits = true;
        break;
      case "retry_retention":
      case "discard_volumes":
        break;
      case "fork_to_host":
        forkingToHost = true;
        break;
      case "fork_to_container":
        forkingToContainer = true;
        break;
      case "release_held_files":
        releasingHeldFiles = true;
        break;
    }
  }

  const grants: ReadonlyArray<ContainerWallGrantRow> = snapshot.grants.map((grant) => ({
    ...grant,
    revoking: grant.grantId !== null && revokingGrantIds.has(grant.grantId),
    bridgeOpen: wallOpen,
  }));

  return {
    displayState,
    wallOpen,
    grants,
    sites: grants.filter((grant) => grant.kind === "site"),
    folders: grants.filter((grant) => grant.kind === "folder"),
    restarting,
    rebuilding,
    importingCommits,
    grantingHosts,
    forkingToHost,
    forkingToContainer,
    releasingHeldFiles,
    hasPendingOps: pendingOps.size > 0,
  };
}

export interface ContainerThreadOpFailureEvent extends ContainerOpFailureNotice {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
}

export interface ContainerThreadOpSettledEvent {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly operation: ContainerOperationRecord;
}

export interface ContainerOpsTracker {
  readonly get: (key: string) => ContainerThreadOpsState;
  readonly registerPending: (
    key: string,
    op: Omit<ContainerPendingOp, "accepted" | "createdAtMs"> & {
      readonly createdAtMs?: number;
      readonly accepted?: boolean;
    },
  ) => void;
  readonly markAccepted: (key: string, commandId: CommandId) => void;
  readonly clearOnRpcFailure: (key: string, commandId: CommandId) => void;
  readonly clearMissingPendingCleanups: (
    environmentId: EnvironmentId,
    activeThreadIds: ReadonlySet<ThreadId>,
  ) => void;
  readonly reconcileFromEvent: (
    key: string,
    event: ContainerStateEvent,
    nowMs?: number,
  ) => ReadonlyArray<ContainerOpFailureNotice>;
  readonly subscribe: (key: string, listener: () => void) => () => void;
  readonly onFailure: (listener: (event: ContainerThreadOpFailureEvent) => void) => () => void;
  readonly onSettled: (listener: (event: ContainerThreadOpSettledEvent) => void) => () => void;
}

function defaultNowMs(): number {
  // oxlint-disable-next-line effecttsgo/global-date -- client-side staleness TTL outside Effect runtime
  return Date.now();
}

/**
 * Bounded per-thread tracker for in-flight container ops and deduplicated failure notices across
 * panel unmounts and stream reconnects.
 */
export function createContainerOpsTracker(options?: {
  readonly now?: () => number;
}): ContainerOpsTracker {
  const now = options?.now ?? defaultNowMs;
  const states = new Map<string, ContainerThreadOpsState>();
  const keyListeners = new Map<string, Set<() => void>>();
  const failureListeners = new Set<(event: ContainerThreadOpFailureEvent) => void>();
  const settledListeners = new Set<(event: ContainerThreadOpSettledEvent) => void>();

  const pruneTrackedThreads = () => {
    if (states.size <= TRACKED_THREADS_MAX) return;
    for (const [candidateKey, candidate] of states) {
      if (states.size <= TRACKED_THREADS_MAX) break;
      if (candidate.pendingOps.size > 0 || keyListeners.has(candidateKey)) continue;
      states.delete(candidateKey);
    }
  };

  const notifyKey = (key: string) => {
    const listeners = keyListeners.get(key);
    if (listeners === undefined) return;
    for (const listener of listeners) listener();
  };

  const writeState = (key: string, next: ContainerThreadOpsState) => {
    states.delete(key);
    states.set(key, next);
    pruneTrackedThreads();
    notifyKey(key);
  };

  return {
    get: (key) => states.get(key) ?? EMPTY_CONTAINER_THREAD_OPS,
    registerPending: (key, op) => {
      const current = states.get(key) ?? EMPTY_CONTAINER_THREAD_OPS;
      const nextPending = new Map(current.pendingOps);
      nextPending.set(op.commandId, {
        ...op,
        createdAtMs: op.createdAtMs ?? now(),
        accepted: op.accepted ?? false,
      });
      writeState(key, { ...current, pendingOps: nextPending });
    },
    markAccepted: (key, commandId) => {
      const current = states.get(key);
      const existing = current?.pendingOps.get(commandId);
      if (current === undefined || existing === undefined || existing.accepted) return;
      const nextPending = new Map(current.pendingOps);
      nextPending.set(commandId, { ...existing, accepted: true });
      writeState(key, { ...current, pendingOps: nextPending });
    },
    clearOnRpcFailure: (key, commandId) => {
      const current = states.get(key);
      if (current === undefined || !current.pendingOps.has(commandId)) return;
      const nextPending = new Map(current.pendingOps);
      nextPending.delete(commandId);
      writeState(key, { ...current, pendingOps: nextPending });
    },
    clearMissingPendingCleanups: (environmentId, activeThreadIds) => {
      const updates: Array<readonly [string, ContainerThreadOpsState]> = [];
      for (const [key, state] of states) {
        if (state.pendingOps.size === 0) continue;
        const ref = parseThreadKey(key);
        if (ref.environmentId !== environmentId || activeThreadIds.has(ref.threadId)) continue;
        let changed = false;
        const nextPending = new Map(state.pendingOps);
        for (const [commandId, op] of nextPending) {
          if (op.deletedCleanup === true && op.accepted) {
            nextPending.delete(commandId);
            changed = true;
          }
        }
        if (changed) {
          updates.push([key, { ...state, pendingOps: nextPending }]);
        }
      }
      for (const [key, next] of updates) {
        writeState(key, next);
      }
    },
    reconcileFromEvent: (key, event, nowMs = now()) => {
      const ops =
        event.type === "snapshot"
          ? event.snapshot.recentOperations
          : (event.settledOperations ?? null);
      if (ops === null) return [];
      const current = states.get(key) ?? EMPTY_CONTAINER_THREAD_OPS;
      const reconciled = reconcileOperations(
        current.pendingOps,
        current.notifiedOpIds,
        ops,
        event.type === "snapshot" ? "snapshot" : "delta",
        nowMs,
        current.settledErrors,
      );
      writeState(key, {
        pendingOps: reconciled.pendingOps,
        notifiedOpIds: reconciled.notifiedOpIds,
        settledErrors: reconciled.settledErrors,
      });
      if (
        (reconciled.failureNotices.length > 0 && failureListeners.size > 0) ||
        (reconciled.settledOps.length > 0 && settledListeners.size > 0)
      ) {
        const ref = parseThreadKey(key);
        for (const operation of reconciled.settledOps) {
          const settledEvent: ContainerThreadOpSettledEvent = {
            environmentId: ref.environmentId,
            threadId: ref.threadId,
            operation,
          };
          for (const listener of settledListeners) listener(settledEvent);
        }
        for (const notice of reconciled.failureNotices) {
          const failureEvent: ContainerThreadOpFailureEvent = {
            ...notice,
            environmentId: ref.environmentId,
            threadId: ref.threadId,
          };
          for (const listener of failureListeners) listener(failureEvent);
        }
      }
      return reconciled.failureNotices;
    },
    subscribe: (key, listener) => {
      let listeners = keyListeners.get(key);
      if (listeners === undefined) {
        listeners = new Set();
        keyListeners.set(key, listeners);
      }
      listeners.add(listener);
      return () => {
        const current = keyListeners.get(key);
        if (current === undefined) return;
        current.delete(listener);
        if (current.size === 0) keyListeners.delete(key);
      };
    },
    onFailure: (listener) => {
      failureListeners.add(listener);
      return () => {
        failureListeners.delete(listener);
      };
    },
    onSettled: (listener) => {
      settledListeners.add(listener);
      return () => {
        settledListeners.delete(listener);
      };
    },
  };
}

interface EngineStatusRefreshState {
  readonly liveKey: string | null;
  readonly changes: number;
}

const INITIAL_ENGINE_STATUS_REFRESH: EngineStatusRefreshState = {
  liveKey: null,
  changes: 0,
};

function nextEngineStatusRefresh(
  previous: EngineStatusRefreshState,
  live: ContainerEngineStatus | null,
): EngineStatusRefreshState {
  if (live === null) return previous;
  const key = `${live.status}:${live.retainedDeletes}`;
  if (previous.liveKey === key) return previous;
  return {
    liveKey: key,
    changes: previous.liveKey === null ? previous.changes : previous.changes + 1,
  };
}

/**
 * One machine's Noli Containers state: engine readiness, per-thread live Wall/stats/logs streams
 * (`idleTtlMs: 0`), durable `commandId`-keyed optimistic operations, and guarded RPC mutations.
 */
export function createContainerEnvironmentAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
) {
  const engineChanged = Atom.family((_environmentId: EnvironmentId) => Atom.make(0));
  const refreshEngine = (
    { environmentId }: { readonly environmentId: EnvironmentId },
    registry: AtomRegistry.AtomRegistry,
  ) => Effect.sync(() => registry.update(engineChanged(environmentId), (count) => count + 1));

  const pendingCleanupsChanged = Atom.family((_environmentId: EnvironmentId) => Atom.make(0));
  const refreshPendingCleanups = (
    { environmentId }: { readonly environmentId: EnvironmentId },
    registry: AtomRegistry.AtomRegistry,
  ) =>
    Effect.sync(() => registry.update(pendingCleanupsChanged(environmentId), (count) => count + 1));

  const opsTracker = createContainerOpsTracker();

  const pendingOpsByKey = Atom.family((key: string) =>
    Atom.make((get) => {
      const unsubscribe = opsTracker.subscribe(key, () => {
        get.setSelf(opsTracker.get(key));
      });
      get.addFinalizer(unsubscribe);
      return opsTracker.get(key);
    }),
  );

  const trackOpHooks = <
    Input extends { readonly commandId: CommandId; readonly threadId: ThreadId },
  >(
    buildOp: (input: Input) => Omit<ContainerPendingOp, "accepted" | "createdAtMs" | "commandId">,
  ) => ({
    onStart: ({
      environmentId,
      input,
    }: {
      readonly environmentId: EnvironmentId;
      readonly input: Input;
    }) => {
      const key = threadKey({ environmentId, threadId: input.threadId });
      opsTracker.registerPending(key, {
        commandId: input.commandId,
        ...buildOp(input),
      });
      return key;
    },
    onSuccess: (
      { environmentId, input }: { readonly environmentId: EnvironmentId; readonly input: Input },
      _registry: AtomRegistry.AtomRegistry,
    ) =>
      Effect.sync(() => {
        opsTracker.markAccepted(
          threadKey({ environmentId, threadId: input.threadId }),
          input.commandId,
        );
      }),
    onSettled: (
      { environmentId, input }: { readonly environmentId: EnvironmentId; readonly input: Input },
      _registry: AtomRegistry.AtomRegistry,
      exit: Exit.Exit<unknown, unknown>,
    ) =>
      Exit.isFailure(exit)
        ? Effect.sync(() => {
            opsTracker.clearOnRpcFailure(
              threadKey({ environmentId, threadId: input.threadId }),
              input.commandId,
            );
          })
        : Effect.void,
  });

  const engineStatusLive = createEnvironmentRpcSubscriptionAtomFamily(runtime, {
    label: "environment-data:containers:engine-status-live",
    tag: WS_METHODS.subscribeContainerEngineStatus,
    idleTtlMs: 0,
  });

  const cleanupSettledByEnvironment = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) => {
      let count = Option.getOrElse(get.self<number>(), () => 0);
      const unsubscribe = opsTracker.onSettled((event) => {
        if (
          event.environmentId === environmentId &&
          (event.operation.kind === "import_commits" ||
            event.operation.kind === "retry_retention" ||
            event.operation.kind === "discard_volumes")
        ) {
          count += 1;
          get.setSelf(count);
        }
      });
      get.addFinalizer(unsubscribe);
      return count;
    }),
  );

  // Tracks per-registry `engineStatusLive` transitions via `get.self()` so recomputes keep
  // `liveKey`, separate `AtomRegistry` instances stay isolated, and unmounts reset naturally.
  const engineStatusLiveChanges = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get): EngineStatusRefreshState => {
      const previous = Option.getOrElse(
        get.self<EngineStatusRefreshState>(),
        () => INITIAL_ENGINE_STATUS_REFRESH,
      );
      const live = Option.getOrNull(
        AsyncResult.value(get(engineStatusLive({ environmentId, input: {} }))),
      );
      return nextEngineStatusRefresh(previous, live);
    }),
  );

  // Refreshes `pendingCleanups` when `engineStatusLive` changes status/retainedDeletes or an
  // import/discard operation settles, while dropping `engineStatusLive` immediately when hidden.
  const pendingCleanupsRefreshTrigger = Atom.family((environmentId: EnvironmentId) =>
    Atom.make((get) => {
      const manual = get(pendingCleanupsChanged(environmentId));
      const settled = get(cleanupSettledByEnvironment(environmentId));
      const liveChanges = get(engineStatusLiveChanges(environmentId)).changes;
      return `${manual}:${settled}:${liveChanges}`;
    }),
  );

  return {
    engineStatus: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:containers:engine-status",
      tag: WS_METHODS.containerGetEngineStatus,
      idleTtlMs: 10_000,
      staleTimeMs: 10_000,
      refreshTrigger: ({ environmentId }) => engineChanged(environmentId),
    }),
    pendingCleanups: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "environment-data:containers:pending-cleanups",
      tag: WS_METHODS.containerListPendingCleanups,
      idleTtlMs: 0,
      staleTimeMs: 0,
      refreshTrigger: ({ environmentId }) => pendingCleanupsRefreshTrigger(environmentId),
      onAnswer: ({ environmentId }, result) =>
        Effect.sync(() => {
          opsTracker.clearMissingPendingCleanups(
            environmentId,
            new Set(result.entries.map((entry) => entry.threadId)),
          );
        }),
    }),
    /** Event-driven machine engine readiness; subscribed only while an active container surface shows. */
    engineStatusLive,
    /** Live thread container state + grants; drops immediately when hidden (`idleTtlMs: 0`). */
    state: createEnvironmentRpcSubscriptionAtomFamily(runtime, {
      label: "environment-data:containers:state",
      tag: WS_METHODS.subscribeContainerState,
      idleTtlMs: 0,
      transform: (events, input) =>
        Stream.unwrap(
          Effect.gen(function* () {
            const supervisor = yield* EnvironmentSupervisor.EnvironmentSupervisor;
            const key = threadKey({
              environmentId: supervisor.target.environmentId,
              threadId: input.threadId,
            });
            return events.pipe(
              Stream.mapAccum(
                (): ContainerThreadSnapshot | null => null,
                (previous, event) => {
                  const next = applyContainerStateEvent(previous, event);
                  opsTracker.reconcileFromEvent(key, event);
                  return [next, next === null ? [] : [next]] as const;
                },
              ),
            );
          }),
        ),
    }),
    /** Live CPU and memory meters; subscribed only while the Container tab is visible and running. */
    stats: createEnvironmentRpcSubscriptionAtomFamily(runtime, {
      label: "environment-data:containers:stats",
      tag: WS_METHODS.subscribeContainerStats,
      idleTtlMs: 0,
    }),
    /** Bounded streaming container logs; subscribed only while the Logs dialog is open and visible. */
    logs: createEnvironmentRpcSubscriptionAtomFamily(runtime, {
      label: "environment-data:containers:logs",
      tag: WS_METHODS.subscribeContainerLogs,
      idleTtlMs: 0,
      transform: (chunks) =>
        chunks.pipe(
          Stream.mapAccum(
            (): ContainerLogsState => ({ text: "", truncated: false }),
            (state, chunk) => {
              const next = appendContainerLogs(state, chunk);
              return [next, [next]] as const;
            },
          ),
        ),
    }),
    pendingOps: (ref: ScopedThreadRef) => pendingOpsByKey(threadKey(ref)),
    onOperationFailure: opsTracker.onFailure,
    retryEngine: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:retry-engine",
      tag: WS_METHODS.containerRetryEngine,
      onSuccess: refreshEngine,
      concurrency: { mode: "singleFlight", key: ({ environmentId }) => environmentId },
    }),
    listBlocked: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:list-blocked",
      tag: WS_METHODS.containerListBlocked,
    }),
    restart: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:restart",
      tag: WS_METHODS.containerRestart,
      ...trackOpHooks(() => ({ kind: "restart" })),
    }),
    rebuild: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:rebuild",
      tag: WS_METHODS.containerRebuild,
      ...trackOpHooks<ContainerRebuildInput>((input) => ({
        kind: "rebuild",
        clearHome: input.clearHome,
      })),
    }),
    importCommits: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:import-commits",
      tag: WS_METHODS.containerImportCommits,
      ...trackOpHooks(() => ({ kind: "import_commits" })),
    }),
    grantSite: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:grant-site",
      tag: WS_METHODS.containerGrantSite,
      ...trackOpHooks<ContainerGrantSiteInput>((input) => ({
        kind: "grant_site",
        host: input.host,
        scope: input.scope,
      })),
    }),
    revokeGrant: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:revoke-grant",
      tag: WS_METHODS.containerRevokeGrant,
      ...trackOpHooks<ContainerRevokeGrantInput>((input) => ({
        kind: "revoke_grant",
        grantId: input.grantId,
      })),
    }),
    answerApproval: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:answer-approval",
      tag: WS_METHODS.containerAnswerApproval,
      concurrency: {
        mode: "singleFlight",
        key: ({ environmentId, input }) => JSON.stringify([environmentId, input.requestId]),
      },
    }),
    previewThreadDeletion: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:preview-thread-deletion",
      tag: WS_METHODS.containerPreviewThreadDeletion,
    }),
    previewProjectDeletion: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:preview-project-deletion",
      tag: WS_METHODS.containerPreviewProjectDeletion,
    }),
    importAndPurgeDeleted: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:import-and-purge-deleted",
      tag: WS_METHODS.containerImportAndPurgeDeleted,
      ...trackOpHooks<ContainerImportAndPurgeDeletedInput>((input) => ({
        kind:
          input.mode === "retry_retention"
            ? "retry_retention"
            : input.mode === "discard"
              ? "discard_volumes"
              : "import_commits",
        deletedCleanup: true,
      })),
      onSuccess: (target, registry) =>
        Effect.sync(() => {
          opsTracker.markAccepted(
            threadKey({ environmentId: target.environmentId, threadId: target.input.threadId }),
            target.input.commandId,
          );
        }).pipe(
          Effect.andThen(refreshPendingCleanups(target, registry)),
          Effect.andThen(refreshEngine(target, registry)),
        ),
    }),
    forkToContainer: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:fork-to-container",
      tag: WS_METHODS.containerForkToContainer,
      ...trackOpHooks(() => ({ kind: "fork_to_container" })),
    }),
    prepareHostFork: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:prepare-host-fork",
      tag: WS_METHODS.containerPrepareHostFork,
    }),
    forkToHost: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:fork-to-host",
      tag: WS_METHODS.containerForkToHost,
      ...trackOpHooks(() => ({ kind: "fork_to_host" })),
    }),
    releaseHeldFiles: createEnvironmentRpcCommand(runtime, {
      label: "environment-data:containers:release-held-files",
      tag: WS_METHODS.containerReleaseHeldFiles,
      ...trackOpHooks(() => ({ kind: "release_held_files" })),
    }),
  };
}

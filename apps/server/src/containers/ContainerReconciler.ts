// oxlint-disable effecttsgo/node-builtin-import -- generates cryptographically opaque confirmation tokens and grant IDs.
import * as NodeCrypto from "node:crypto";

import { CommandId, ThreadId, type ProjectId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  ContainerPolicy,
  type ContainerAnswerApprovalInput,
  type ContainerDeleteConfirmation,
  type ContainerDeleteConfirmationEntry,
  type ContainerDesiredState,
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
  type ContainerStateEvent,
  type ContainerStatsEvent,
  type ContainerSubscribeLogsInput,
  type ContainerThreadDeletionPreviewEntry,
  type ContainerThreadDeletionPreviewResult,
  type ContainerThreadSnapshot,
} from "@noli/contracts/containers";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";
import {
  normalizeContainerSiteHost,
  resolveEffectiveContainerPolicy,
} from "@noli/shared/containerPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import { resolveProjectSettings } from "@noli/shared/projectSettings";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

/** M1 provider gateway hosts (scoped TLS in broker; never reachable via generic CONNECT). */
export const M1_GATEWAY_HOSTS: ReadonlyArray<string> = ["api.anthropic.com"];
const DELETED_ROW_RETENTION = Duration.days(30);
export const RECENT_OPERATIONS_MAX = 32;
export const RECENT_OPERATIONS_TTL_MS = 5 * 60_000;
const DELETE_CONFIRMATION_TTL_MS = 15 * 60_000;
const DELETE_CONFIRMATION_MAX = 256;

export interface RegisterContainerThreadInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly projectRootPath: string;
  readonly worktreePath: string | null | undefined;
  readonly image?: string | undefined;
}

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
    const kept = list.filter((entry) => {
      if (entry.status === "pending") return true;
      const updatedMs = Date.parse(entry.updatedAt);
      return Number.isNaN(updatedMs) || nowMs - updatedMs <= RECENT_OPERATIONS_TTL_MS;
    });
    while (kept.length > RECENT_OPERATIONS_MAX) {
      const oldestSettled = kept.findIndex((entry) => entry.status !== "pending");
      if (oldestSettled >= 0) {
        kept.splice(oldestSettled, 1);
      } else {
        kept.shift();
      }
    }
    return kept;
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

const sameProjectPolicy = (
  a: ContainerPolicy["projects"][ProjectId] | undefined,
  b: ContainerPolicy["projects"][ProjectId] | undefined,
): boolean => {
  if (a === b) return true;
  if (a === undefined || b === undefined) return false;
  return (
    a.defaultExecutionTarget === b.defaultExecutionTarget &&
    a.sitesPreset === b.sitesPreset &&
    a.image === b.image &&
    sameStringList(a.allowedSites, b.allowedSites) &&
    sameSharedFolderRules(a.sharedFolders, b.sharedFolders)
  );
};

interface IssuedDeleteConfirmation {
  readonly scope: "thread" | "project";
  readonly targetId: string;
  readonly confirmation: ContainerDeleteConfirmation;
  readonly expiresAtMs: number;
}

export class ContainerReconciler extends Context.Service<
  ContainerReconciler,
  {
    /** Durably records or binds a thread worktree as a confined container thread (refusing Workspace: Local). */
    readonly registerContainerThread: (
      input: RegisterContainerThreadInput,
    ) => Effect.Effect<ContainerRecord, ContainerConfinementError>;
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
      options?: { readonly expectedRevision?: number },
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
      options?: { readonly force?: boolean; readonly expectedRevision?: number },
    ) => Effect.Effect<
      void,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Reconciles rows left with `desired_state != actual_state` against their latest persisted intent. */
    readonly reconcilePending: () => Effect.Effect<void>;
    /** Pushes updated effective egress policy live to the broker so revoked connections close immediately. */
    readonly syncEgressPolicy: (threadId: ThreadId) => Effect.Effect<void>;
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
    /** Fast local server validation of an opaque force-delete token (zero Docker I/O). */
    readonly validateDeleteConfirmation: (input: {
      readonly scope: "thread" | "project";
      readonly targetId: string;
      readonly affectedThreadIds: ReadonlyArray<ThreadId>;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly activeRunThreadIds: ReadonlySet<ThreadId>;
    }) => Effect.Effect<void, ContainerDeleteConfirmationStaleError>;
    /** Per-child revalidation under a thread deletion lock during project deletion. */
    readonly revalidateChildForceDelete: (input: {
      readonly threadId: ThreadId;
      readonly confirmation: ContainerDeleteConfirmation | undefined;
      readonly hasActiveRun: boolean;
    }) => Effect.Effect<void, ContainerDeleteConfirmationStaleError>;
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
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const projectionStore = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);

  // Single-flight coordinator per thread: never holds an Effect Semaphore across slow Docker calls
  // (Rule #3). Concurrent callers await the active worker's completion Deferred before running their
  // own pass, while desired_state writes always commit immediately outside single-flight.
  const activeFlights = new Map<string, ActiveSingleFlight>();
  const runSingleFlight = Effect.fnUntraced(function* <A, E, R>(
    threadId: string,
    effect: Effect.Effect<A, E, R>,
  ) {
    while (true) {
      const existing = activeFlights.get(threadId);
      if (existing === undefined) break;
      yield* Deferred.await(existing.done);
    }
    const done = yield* Deferred.make<void>();
    activeFlights.set(threadId, { done });
    return yield* effect.pipe(
      Effect.ensuring(
        Effect.gen(function* () {
          if (activeFlights.get(threadId)?.done === done) {
            activeFlights.delete(threadId);
          }
          yield* Deferred.succeed(done, undefined);
        }),
      ),
    );
  });

  const defaultImage = env.NOLI_CONTAINER_IMAGE?.trim() || ContainerRuntime.DEFAULT_CONTAINER_IMAGE;
  const recentOps = new RecentOperationsBuffer();
  const pendingRestartByThread = new Set<string>();
  const deleteTokens = new Map<string, IssuedDeleteConfirmation>();
  const statePubSub = yield* PubSub.unbounded<{
    readonly threadId: ThreadId;
    readonly event: ContainerStateEvent;
  }>();
  const engineStatusPubSub = yield* PubSub.unbounded<ContainerEngineStatus>();
  const bgScope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(bgScope, Exit.void));

  const readServerSettings = Effect.fnUntraced(function* () {
    if (Option.isNone(serverSettings)) return DEFAULT_SERVER_SETTINGS;
    return yield* serverSettings.value.getSettings.pipe(
      Effect.orElseSucceed(() => DEFAULT_SERVER_SETTINGS),
    );
  });

  const resolveEffectiveForRecord = Effect.fnUntraced(function* (record: ContainerRecord) {
    const settings = yield* readServerSettings();
    const threadGrants = yield* store.listActiveThreadGrants(record.threadId);
    const effective = resolveEffectiveContainerPolicy({
      policy: settings.containerPolicy,
      projectId: record.projectId,
      threadGrants,
      gatewayHosts: M1_GATEWAY_HOSTS,
    });
    const resolvedPrefs = resolveProjectSettings(settings, record.projectId).settings
      .containerPreferences;
    return { settings, effective, preferences: resolvedPrefs };
  });

  const publishThreadUpdate = (
    threadId: ThreadId,
    event: Extract<ContainerStateEvent, { readonly type: "update" }>,
  ) => PubSub.publish(statePubSub, { threadId, event }).pipe(Effect.asVoid);

  const publishEngineStatusNow = Effect.fnUntraced(function* () {
    const retained = yield* store.countRetainedDeletes();
    const status = yield* runtime.probeEngineStatus(retained);
    yield* PubSub.publish(engineStatusPubSub, status);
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
        gatewayHosts: M1_GATEWAY_HOSTS,
      });
      const image = input.image ?? effectivePolicy.image ?? existing?.image ?? defaultImage;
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
      yield* store.upsert(record);
      return (yield* store.get(input.threadId)) ?? record;
    },
  );

  const handleTaintedAttachment = Effect.fnUntraced(function* (
    threadId: ThreadId,
    containerId: string,
    attached: ContainerBroker.BrokerAttachResult,
  ) {
    const reason = attached.taintReason ?? "bridge_error";
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    yield* runtime.stopContainer(containerId).pipe(Effect.ignore);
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
    if (record.projectRootPath === null || record.worktreePath === null) {
      return yield* new ContainerConfinementError({
        code: "local_workspace_unsupported",
        reason: "Container thread is missing a dedicated worktree or project root.",
      });
    }

    const { connection, identity } = yield* runtime.connectEngine();
    // Server v2 §4.5: refuse to create empty volumes on a different Docker engine.
    if (record.engineId !== null && record.engineId !== connection.info.id) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_stopped",
        reason: `Thread ${record.threadId} belongs to Docker engine ${record.engineId}, not connected engine ${connection.info.id}.`,
      });
    }
    const dockerEndpoint = connection.endpoint.socketPath;
    const brokerBin = yield* broker.ensureRunning(dockerEndpoint);
    const { effective, preferences } = yield* resolveEffectiveForRecord(record);
    const allowedHosts = effective.allowedHosts;
    const effectiveImage = effective.image ?? record.image;

    if (!forceRecreate && record.actualState === "running" && record.containerId !== null) {
      const reused = yield* broker
        .attach({
          dockerEndpoint,
          threadId: record.threadId,
          containerId: record.containerId,
          generation: record.generation,
          bridgeUser: identity.bridgeUser,
          allowedHosts,
          gatewayHosts: M1_GATEWAY_HOSTS,
        })
        .pipe(Effect.orElseSucceed(() => null));
      if (reused !== null && reused.ok) {
        if (reused.caPem !== undefined) {
          yield* runtime.writeCABundle(record.threadId, reused.caPem);
        }
        const latest = yield* store.get(record.threadId);
        if (latest !== null && latest.desiredState !== "running") {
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
        return yield* handleTaintedAttachment(record.threadId, record.containerId, reused);
      }
    }

    let current = record;
    let containerId = forceRecreate ? null : record.containerId;
    let generation = forceRecreate ? record.generation + 1 : record.generation;

    if (forceRecreate && record.containerId !== null) {
      yield* broker.detach(record.threadId);
      yield* ingress.closeThread(record.threadId);
      yield* runtime.stopContainer(record.containerId);
      yield* runtime.removeContainer(record.containerId);
    }
    if (forceRecreate && clearHome && record.homeVolume !== null) {
      yield* runtime.removeVolumes([record.homeVolume]);
    }

    const caPem = yield* broker.prepareCA(dockerEndpoint, record.threadId, generation);

    if (containerId !== null) {
      yield* runtime.writeCABundle(record.threadId, caPem);
      const started = yield* runtime.startExistingContainer(containerId);
      if (started.status === "not_found") {
        containerId = null;
        generation += 1;
      }
    }

    if (containerId === null) {
      yield* store.updateState(record.threadId, {
        actualState: "creating",
        generation,
        taintReason: null,
        lastError: null,
        updatedAt: yield* nowIso,
      });
      const preparedGit = yield* git.prepareIsolation({
        threadId: record.threadId,
        projectRootPath: record.projectRootPath,
        worktreePath: record.worktreePath,
      });
      const freshCaPem =
        generation === record.generation
          ? caPem
          : yield* broker.prepareCA(dockerEndpoint, record.threadId, generation);
      const created = yield* runtime.createAndStartContainer({
        threadId: record.threadId,
        projectId: record.projectId,
        generation,
        image: effectiveImage,
        worktreePath: record.worktreePath,
        projectRootPath: record.projectRootPath,
        hostGitPointerFile: preparedGit.hostGitPointerFile,
        hostObjectsDir: preparedGit.hostObjectsDir,
        baseCommit: record.baseCommit ?? preparedGit.baseCommit,
        caPem: freshCaPem,
        limits: preferences.limits,
        sharedFolders: effective.effectiveSharedFolders.map((folder) => ({
          path: folder.path,
          mode: folder.mode,
        })),
      });
      containerId = created.containerId;
      yield* store.updateState(record.threadId, {
        image: effectiveImage,
        containerId: created.containerId,
        engineId: created.engineId,
        toolsVolume: created.toolsVolume,
        homeVolume: created.homeVolume,
        gitdirVolume: created.gitdirVolume,
        baseRef: preparedGit.baseRef,
        baseCommit: record.baseCommit ?? preparedGit.baseCommit,
        generation,
        actualState: "creating",
        taintReason: null,
        lastError: null,
        updatedAt: yield* nowIso,
      });
      pendingRestartByThread.delete(record.threadId);
      current = (yield* store.get(record.threadId)) ?? record;
    }

    const attached = yield* broker.attach({
      dockerEndpoint,
      threadId: record.threadId,
      containerId,
      generation,
      bridgeUser: identity.bridgeUser,
      allowedHosts,
      gatewayHosts: M1_GATEWAY_HOSTS,
    });

    if (!attached.ok) {
      if (attached.tainted) {
        return yield* handleTaintedAttachment(record.threadId, containerId, attached);
      }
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
      const stopErr = yield* runtime.stopContainer(containerId).pipe(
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
      actualState: "running",
      taintReason: null,
      lastError: null,
      updatedAt: yield* nowIso,
    });
    const updated = (yield* store.get(record.threadId)) ?? current;
    yield* publishThreadUpdate(record.threadId, {
      type: "update",
      record: updated,
      grants: effective.effectiveGrants,
      pendingRestart: pendingRestartByThread.has(record.threadId),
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
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    if (record.containerId !== null) {
      yield* store.updateState(threadId, { actualState: "stopping", updatedAt: yield* nowIso });
      const stopErr = yield* runtime.stopContainer(record.containerId).pipe(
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
      lastError: null,
      updatedAt: yield* nowIso,
    });
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, { type: "update", record: latest });
    }
  });

  const reconcileArchivedSingleFlight = Effect.fnUntraced(function* (threadId: ThreadId) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (record.desiredState !== "absent") return;
    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    if (record.containerId !== null) {
      const cleanupErr = yield* runtime.stopContainer(record.containerId).pipe(
        Effect.andThen(runtime.removeContainer(record.containerId)),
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
    yield* store.updateState(threadId, {
      containerId: null,
      actualState: "absent",
      lastError: null,
      updatedAt: yield* nowIso,
    });
    const latest = yield* store.get(threadId);
    if (latest !== null) {
      yield* publishThreadUpdate(threadId, { type: "update", record: latest });
    }
  });

  /**
   * Inspects (and optionally imports) commits from `record.gitdirVolume` using an ephemeral
   * read-only inspection container, always tearing down the inspect container via `Effect.ensuring`.
   */
  const inspectGitdirCommits = Effect.fnUntraced(function* (
    record: ContainerRecord,
    mode: "count_only" | "import_and_verify",
  ): Effect.fn.Return<
    number,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    if (
      record.gitdirVolume === null ||
      record.projectRootPath === null ||
      record.baseCommit === null
    ) {
      return 0;
    }
    const inspectThreadId = ThreadId.make(`${record.threadId}:git-inspect`);

    const hostObjectsDir = yield* git.resolveHostObjectsDir(record.projectRootPath).pipe(
      Effect.catch((err) =>
        Effect.gen(function* () {
          if (mode === "import_and_verify") {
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
      })
      .pipe(
        Effect.catch((err) =>
          Effect.gen(function* () {
            const detail = errorDetail(err);
            if (mode === "import_and_verify") {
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
              if (mode === "import_and_verify") {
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
            allowedHosts: [],
            gatewayHosts: [],
          })
          .pipe(
            Effect.catch((err) =>
              Effect.gen(function* () {
                const detail = errorDetail(err);
                if (mode === "import_and_verify") {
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
          if (mode === "import_and_verify") {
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

        const gitInput: ContainerGit.ContainerGitImportInput = {
          threadId: record.threadId,
          execThreadId: inspectThreadId,
          projectRootPath: record.projectRootPath!,
          brokerBin,
          controlSocketPath: paths.controlSocketPath,
          containerUser: inspectContainer.identity.harnessUser,
        };

        const countCommits = () =>
          git
            .countUnimportedCommits({
              ...gitInput,
              baseCommit: record.baseCommit!,
            })
            .pipe(
              Effect.catch((err) =>
                Effect.gen(function* () {
                  if (mode === "import_and_verify") {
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
                yield* store.updateState(record.threadId, {
                  deleteBlockedReason: err.message,
                  lastError: err.message,
                  updatedAt: yield* nowIso,
                });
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
            yield* store.updateState(record.threadId, {
              deleteBlockedReason: detail,
              lastError: detail,
              updatedAt: yield* nowIso,
            });
            return yield* new ContainerConfinementError({
              code: "unimported_commits",
              reason: `Container thread still has ${remaining} unimported commit(s) after import. Preserving volumes unless deletion is forced.`,
            });
          }
        }
        return 0;
      }),
      broker
        .detach(inspectThreadId)
        .pipe(
          Effect.andThen(runtime.stopContainer(inspectContainer.containerId).pipe(Effect.ignore)),
          Effect.andThen(runtime.removeContainer(inspectContainer.containerId).pipe(Effect.ignore)),
        ),
    );
  });

  const reconcileDeletedSingleFlight = Effect.fnUntraced(function* (
    threadId: ThreadId,
    forceArg: boolean,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    if (record.actualState === "deleted" || record.desiredState !== "deleted") return;
    const force = forceArg || record.forceDelete;

    yield* broker.detach(threadId);
    yield* ingress.closeThread(threadId);
    if (record.containerId !== null) {
      const stopErr = yield* runtime.stopContainer(record.containerId).pipe(
        Effect.as(null),
        Effect.catch((err) => Effect.succeed(err)),
      );
      if (stopErr !== null) {
        if (!force) {
          yield* store.updateState(threadId, {
            deleteBlockedReason: errorDetail(stopErr),
            lastError: errorDetail(stopErr),
            updatedAt: yield* nowIso,
          });
          yield* publishEngineStatusNow().pipe(Effect.ignore);
          return yield* stopErr;
        }
      } else if (record.actualState === "running") {
        yield* store.updateState(threadId, { actualState: "stopped", updatedAt: yield* nowIso });
      }
    }

    if (!force) {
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

    const cleanupErr = yield* Effect.gen(function* () {
      yield* runtime.removeGitInspectOrphan(threadId);
      if (record.containerId !== null) {
        if (!force) {
          yield* runtime.stopContainer(record.containerId);
        }
        yield* runtime.removeContainer(record.containerId);
      }
      const volumesToRemove = [record.homeVolume, record.gitdirVolume].filter(
        (v): v is string => v !== null,
      );
      if (volumesToRemove.length > 0) {
        yield* runtime.removeVolumes(volumesToRemove);
      }
    }).pipe(
      Effect.as(null),
      Effect.catch((err) => Effect.succeed(err)),
    );

    if (cleanupErr !== null) {
      yield* store.updateState(threadId, {
        deleteBlockedReason: force ? null : errorDetail(cleanupErr),
        lastError: errorDetail(cleanupErr),
        updatedAt: yield* nowIso,
      });
      yield* publishEngineStatusNow().pipe(Effect.ignore);
      return yield* cleanupErr;
    }

    yield* git.cleanupIsolation({
      threadId,
      projectRootPath: record.projectRootPath,
    });
    yield* store.updateState(threadId, {
      containerId: null,
      actualState: "deleted",
      deleteBlockedReason: null,
      taintReason: null,
      lastError: null,
      updatedAt: yield* nowIso,
    });
    pendingRestartByThread.delete(threadId);
    const deleted = yield* store.get(threadId);
    if (deleted !== null) {
      yield* publishThreadUpdate(threadId, { type: "update", record: deleted });
    }
    yield* publishEngineStatusNow().pipe(Effect.ignore);
  });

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
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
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
    options?: { readonly force?: boolean; readonly expectedRevision?: number },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    const force = options?.force === true;
    yield* store.setDesiredState(threadId, "deleted", yield* nowIso, {
      forceDelete: force,
      expectedRevision: options?.expectedRevision,
    });
    yield* runSingleFlight(threadId, reconcileDeletedSingleFlight(threadId, force));
  });

  const reconcileDesiredState = Effect.fn("ContainerReconciler.reconcileDesiredState")(function* (
    threadId: ThreadId,
    desiredState: ContainerDesiredState,
    options?: { readonly expectedRevision?: number },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    const accepted = yield* store.setDesiredState(threadId, desiredState, yield* nowIso, {
      expectedRevision: options?.expectedRevision,
    });
    if (!accepted && existing.desiredState !== desiredState) return;
    yield* reconcileLatestForThread(threadId);
  });

  const reconcileLatestForThread = Effect.fnUntraced(function* (threadId: ThreadId) {
    yield* runSingleFlight(
      threadId,
      Effect.gen(function* () {
        const current = yield* store.get(threadId);
        if (current === null || current.executionTarget !== "container") return;
        if (current.desiredState === current.actualState) return;
        const desired: ContainerDesiredState = current.desiredState;
        switch (desired) {
          case "stopped":
            yield* reconcileStoppedSingleFlight(threadId);
            return;
          case "absent":
            yield* reconcileArchivedSingleFlight(threadId);
            return;
          case "deleted":
            // Honor persisted force_delete across restarts; non-forced rows stay commit-protected.
            yield* reconcileDeletedSingleFlight(threadId, current.forceDelete).pipe(Effect.ignore);
            return;
          case "running":
            yield* reconcileRunningSingleFlight(threadId, false).pipe(Effect.ignore);
            return;
        }
      }),
    );
  });

  const reconcilePending = Effect.fn("ContainerReconciler.reconcilePending")(function* () {
    const pending = yield* store.listPendingReconcile();
    for (const record of pending) {
      yield* reconcileLatestForThread(record.threadId);
    }
    const cutoff = DateTime.formatIso(
      DateTime.subtractDuration(yield* DateTime.now, DELETED_ROW_RETENTION),
    );
    yield* store.pruneOldDeleted(cutoff);
  });

  const syncEgressPolicy = Effect.fn("ContainerReconciler.syncEgressPolicy")(function* (
    threadId: ThreadId,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    const { effective } = yield* resolveEffectiveForRecord(record);
    if (record.actualState === "running") {
      yield* broker
        .updatePolicy({
          threadId,
          allowedHosts: effective.allowedHosts,
          gatewayHosts: M1_GATEWAY_HOSTS,
        })
        .pipe(Effect.ignore);
    }
    yield* publishThreadUpdate(threadId, {
      type: "update",
      grants: effective.effectiveGrants,
    });
  });

  // Event-driven live settings push (Rule #6: zero idle polling).
  if (Option.isSome(serverSettings)) {
    let previousPolicy: ContainerPolicy = (yield* readServerSettings()).containerPolicy;
    const changes = yield* serverSettings.value.subscribeChanges.pipe(Scope.provide(bgScope));
    yield* Stream.runForEach(changes, (nextSettings) =>
      Effect.gen(function* () {
        const nextPolicy = nextSettings.containerPolicy;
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
              yield* syncEgressPolicy(rec.threadId);
            }),
          { concurrency: 4, discard: true },
        );
      }),
    ).pipe(Effect.ignoreCause, Effect.forkIn(bgScope));
  }

  const getEngineStatus = Effect.fn("ContainerReconciler.getEngineStatus")(function* () {
    const retained = yield* store.countRetainedDeletes();
    return yield* runtime.probeEngineStatus(retained);
  });

  const retryEngine = Effect.fn("ContainerReconciler.retryEngine")(function* () {
    yield* reconcilePending().pipe(Effect.forkIn(bgScope));
    return yield* publishEngineStatusNow();
  });

  const subscribeEngineStatus = (): Stream.Stream<ContainerEngineStatus> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const initial = yield* getEngineStatus();
        return Stream.concat(Stream.make(initial), Stream.fromPubSub(engineStatusPubSub));
      }),
    );

  const buildSnapshot = Effect.fnUntraced(function* (
    threadId: ThreadId,
  ): Effect.fn.Return<ContainerThreadSnapshot, ContainerError> {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "subscribeState",
        detail: `Thread ${threadId} is not a container thread.`,
      });
    }
    const [engineStatus, resolved, meta] = yield* Effect.all([
      getEngineStatus(),
      resolveEffectiveForRecord(record),
      record.containerId !== null && record.actualState === "running"
        ? runtime.inspectContainerMetadata(record.containerId)
        : Effect.succeed({ startedAt: null, imageDigest: null }),
    ]);
    return {
      record,
      engineStatus,
      startedAt: meta.startedAt,
      imageDigest: meta.imageDigest,
      grants: resolved.effective.effectiveGrants,
      accounts: [],
      ports: [],
      blocked: [],
      blockedTotal: 0,
      blockedNextCursor: null,
      unimportedCommits: null,
      uncommittedFiles: null,
      recentOperations: recentOps.list(threadId, DateTime.toEpochMillis(yield* DateTime.now)),
      omitted: [],
      pendingRestart: pendingRestartByThread.has(threadId),
      hostFork: null,
    };
  });

  const subscribeState = (threadId: ThreadId): Stream.Stream<ContainerStateEvent, ContainerError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const snapshot = yield* buildSnapshot(threadId);
        const initial: ContainerStateEvent = { type: "snapshot", snapshot };
        return Stream.concat(
          Stream.make(initial),
          Stream.fromPubSub(statePubSub).pipe(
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

  const listBlocked = (
    _input: ContainerListBlockedInput,
  ): Effect.Effect<ContainerListBlockedResult, ContainerError> =>
    Effect.succeed({ entries: [], total: 0, nextCursor: null });

  const runBackgroundOperation = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly commandId: CommandId;
    readonly kind: ContainerOperationKind;
    readonly grantId?: string | undefined;
    readonly work: Effect.Effect<void, ContainerError>;
  }) {
    const startedNow = yield* DateTime.now;
    recentOps.recordPending(
      input.threadId,
      {
        commandId: input.commandId,
        kind: input.kind,
        updatedAt: DateTime.formatIso(startedNow),
        grantId: input.grantId,
      },
      DateTime.toEpochMillis(startedNow),
    );
    const onSuccess = Effect.fn("ContainerReconciler.operationSucceeded")(function* () {
      const doneNow = yield* DateTime.now;
      const settled = recentOps.settle(
        input.threadId,
        {
          commandId: input.commandId,
          kind: input.kind,
          ok: true,
          updatedAt: DateTime.formatIso(doneNow),
          grantId: input.grantId,
        },
        DateTime.toEpochMillis(doneNow),
      );
      yield* publishThreadUpdate(input.threadId, {
        type: "update",
        settledOperations: [settled],
      });
    });
    const onFailure = Effect.fn("ContainerReconciler.operationFailed")(function* (
      err: ContainerError,
    ) {
      const doneNow = yield* DateTime.now;
      const settled = recentOps.settle(
        input.threadId,
        {
          commandId: input.commandId,
          kind: input.kind,
          ok: false,
          updatedAt: DateTime.formatIso(doneNow),
          error: err.message,
          grantId: input.grantId,
        },
        DateTime.toEpochMillis(doneNow),
      );
      yield* publishThreadUpdate(input.threadId, {
        type: "update",
        settledOperations: [settled],
      });
    });
    yield* input.work.pipe(Effect.matchEffect({ onSuccess, onFailure }), Effect.forkIn(bgScope));
    return { commandId: input.commandId } satisfies ContainerOperationAccepted;
  });

  const requestRestart = Effect.fn("ContainerReconciler.requestRestart")(function* (
    input: ContainerRestartInput,
  ) {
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
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "rebuild",
        detail: `Thread ${input.threadId} is not a container thread.`,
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
          yield* inspectGitdirCommits(current, "import_and_verify");
        }),
      ),
    });
  });

  const requestGrantSite = Effect.fn("ContainerReconciler.requestGrantSite")(function* (
    input: ContainerGrantSiteInput,
  ) {
    const existing = yield* store.get(input.threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "grantSite",
        detail: `Thread ${input.threadId} is not a container thread.`,
      });
    }
    const normalized = normalizeContainerSiteHost(input.host);
    if (normalized === null || M1_GATEWAY_HOSTS.includes(normalized)) {
      return yield* new ContainerOperationError({
        operation: "grantSite",
        detail: `Site ${input.host} cannot be granted for generic container egress.`,
      });
    }
    const grantId = input.scope === "thread" ? `grant_${NodeCrypto.randomUUID()}` : undefined;
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "grant_site",
      grantId,
      work: Effect.gen(function* () {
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
                (err) =>
                  new ContainerOperationError({ operation: "grantSite", detail: err.message }),
              ),
            );
        } else {
          yield* store.insertGrant({
            id: grantId!,
            scope: "thread",
            threadId: input.threadId,
            projectId: existing.projectId,
            kind: "site",
            target: normalized,
            mode: null,
            createdAt: yield* nowIso,
            revokedAt: null,
          });
        }
        yield* syncEgressPolicy(input.threadId);
      }),
    });
  });

  // Server Addendum #1 & #5: container_grants is thread-only; thread folder revocation immediately
  // stops and recreates the container before settling so the host bind mount is removed right away.
  const requestRevokeGrant = Effect.fn("ContainerReconciler.requestRevokeGrant")(function* (
    input: ContainerRevokeGrantInput,
  ) {
    const grant = yield* store.getGrant(input.grantId);
    if (grant === null || grant.scope !== "thread" || grant.threadId !== input.threadId) {
      return yield* new ContainerOperationError({
        operation: "revokeGrant",
        detail: `Grant ${input.grantId} is not an active thread-scoped grant on thread ${input.threadId}.`,
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "revoke_grant",
      grantId: input.grantId,
      work: Effect.gen(function* () {
        yield* store.revokeGrant(input.grantId, yield* nowIso);
        if (grant.kind === "folder") {
          const current = yield* store.get(input.threadId);
          if (
            current !== null &&
            !isTerminalDeleted(current) &&
            (current.actualState === "running" || current.containerId !== null)
          ) {
            yield* rebuildThread(input.threadId, { clearHome: false });
          }
        }
        yield* syncEgressPolicy(input.threadId);
      }),
    });
  });

  const answerApproval = Effect.fn("ContainerReconciler.answerApproval")(function* (
    input: ContainerAnswerApprovalInput,
  ) {
    return yield* new ContainerOperationError({
      operation: "answerApproval",
      detail: `Container approval ${input.requestId} is not pending on this server yet.`,
    });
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
          uncommittedFilesInVolume: 0,
          workspaceMode: rec.workspaceMode,
          machineLabel: input.machineLabel,
          checkedAt: yield* nowIso,
        });
        confirmationEntries.push({
          threadId: rec.threadId,
          generation: rec.generation,
          revision: rec.revision,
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
      const records = yield* store.listByProject(input.projectId);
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
      }
    },
  );

  const revalidateChildForceDelete = Effect.fn("ContainerReconciler.revalidateChildForceDelete")(
    function* (input: {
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
      const expected = issued.confirmation.entries.find(
        (entry) => entry.threadId === input.threadId,
      );
      const current = yield* store.get(input.threadId);
      if (current === null || current.actualState === "deleted") return;
      if (
        expected === undefined ||
        current.generation !== expected.generation ||
        current.revision !== expected.revision
      ) {
        return yield* new ContainerDeleteConfirmationStaleError({
          reason: `Container state for thread ${input.threadId} changed under deletion lock.`,
        });
      }
    },
  );

  const listPendingCleanups = Effect.fn("ContainerReconciler.listPendingCleanups")(function* () {
    const rows = yield* store.listPendingCleanups();
    return {
      entries: rows.map((row) => ({
        threadId: row.threadId,
        projectId: row.projectId,
        worktreePath: row.worktreePath,
        baseCommit: row.baseCommit,
        generation: row.generation,
        revision: row.revision,
        deleteBlockedReason: row.deleteBlockedReason,
        lastError: row.lastError,
        updatedAt: row.updatedAt,
      })),
    } satisfies ContainerPendingCleanupsResult;
  });

  const importAndPurgeDeleted = Effect.fn("ContainerReconciler.importAndPurgeDeleted")(function* (
    input: ContainerImportAndPurgeDeletedInput,
  ) {
    const current = yield* store.get(input.threadId);
    if (
      current === null ||
      current.executionTarget !== "container" ||
      current.desiredState !== "deleted" ||
      current.actualState === "deleted"
    ) {
      return yield* new ContainerOperationError({
        operation: "importAndPurgeDeleted",
        detail: `Thread ${input.threadId} has no pending container cleanup.`,
      });
    }
    if (input.mode === "discard") {
      yield* validateDeleteConfirmation({
        scope: "thread",
        targetId: input.threadId,
        affectedThreadIds: [input.threadId],
        confirmation: input.confirmation,
        activeRunThreadIds: new Set(),
      });
      // Persist force_delete = 1 directly even though desired_state is already 'deleted' (Addendum #3).
      yield* store.markForceDelete(input.threadId, yield* nowIso);
      return yield* runBackgroundOperation({
        threadId: input.threadId,
        commandId: input.commandId,
        kind: "import_commits",
        work: runSingleFlight(input.threadId, reconcileDeletedSingleFlight(input.threadId, true)),
      });
    }
    return yield* runBackgroundOperation({
      threadId: input.threadId,
      commandId: input.commandId,
      kind: "import_commits",
      work: runSingleFlight(input.threadId, reconcileDeletedSingleFlight(input.threadId, false)),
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
    _input: ContainerPrepareHostForkInput,
  ): Effect.fn.Return<ContainerHostForkReview, ContainerError> {
    return yield* new ContainerOperationError({
      operation: "prepareHostFork",
      detail: "Continue on Host preparation is implemented in M2 step 7.",
    });
  });

  const forkToHost = Effect.fn("ContainerReconciler.forkToHost")(function* (
    _input: ContainerForkToHostInput,
  ): Effect.fn.Return<ContainerForkAccepted, ContainerError> {
    return yield* new ContainerOperationError({
      operation: "forkToHost",
      detail: "Continue on Host execution is implemented in M2 step 7.",
    });
  });

  const releaseHeldFiles = Effect.fn("ContainerReconciler.releaseHeldFiles")(function* (
    _input: ContainerReleaseHeldFilesInput,
  ): Effect.fn.Return<ContainerOperationAccepted, ContainerError> {
    return yield* new ContainerOperationError({
      operation: "releaseHeldFiles",
      detail: "Held-file release is implemented in M2 step 7.",
    });
  });

  return ContainerReconciler.of({
    registerContainerThread,
    bindWorktree: registerContainerThread,
    ensureRunning,
    reconcileDesiredState,
    stopForSettle,
    archiveThread,
    unarchiveThread,
    rebuildThread,
    deleteThread,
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
    recentOperations: (threadId) => recentOps.list(threadId),
  });
});

export const layer = Layer.effect(ContainerReconciler, make);

import { afterEach, describe, expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EnvironmentId,
  EventId,
  NodeId,
  ProjectId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@noli/contracts/baseSchemas";
import {
  ContainerDeleteConfirmationStaleError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  DEFAULT_CONTAINER_LIMITS,
  type ContainerGrant,
  type ContainerOperationRecord,
  type ContainerRecord,
} from "@noli/contracts/containers";
import { ServerSettingsError } from "@noli/contracts/settings";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@noli/contracts/orchestrationV2";
import * as IdAllocator from "@noli/provider-core/server/IdAllocator";
import * as HostProcess from "@noli/shared/HostProcess";
import * as NodeSqliteClient from "@noli/shared/nodeSqliteClient";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as DockerEngine from "../docker/DockerEngine.ts";
import type { DockerConnection } from "../docker/DockerEngine.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as LinuxHarnesses from "../managedTools/LinuxHarnesses.ts";
import * as ManagedToolStore from "../managedTools/ManagedToolStore.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as RuntimeLayer from "../orchestration-v2/runtimeLayer.ts";
import migration010 from "../persistence/NoliMigrations/010_ThreadContainers.ts";
import migration011 from "../persistence/NoliMigrations/011_ContainerThreadsM2.ts";
import migration012 from "../persistence/NoliMigrations/012_ContainerThreadsM2A.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { isInsideConfinedWorktree } from "./ContainerSpawnGuard.ts";
import {
  clearAllConfinedWorktreeRoots,
  registerActiveContainerTerminal,
  unregisterActiveContainerTerminal,
} from "./confinedWorktreeRegistry.ts";
import * as ContainerAntigravityLaunch from "./ContainerAntigravityLaunch.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerCodexLaunch from "./ContainerCodexLaunch.ts";
import * as ContainerConnections from "./ContainerConnections.ts";
import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";
import * as ContainerExit from "./ContainerExit.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerHostFork from "./ContainerHostFork.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import * as ContainerLayers from "./ContainerLayers.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerOpenCodeLaunch from "./ContainerOpenCodeLaunch.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPreviews from "./ContainerPreviews.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerSystemRuntime from "./ContainerSystemRuntime.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerWorkspaceInspection from "./ContainerWorkspaceInspection.ts";
import * as ContainerWorkspaceSeed from "./ContainerWorkspaceSeed.ts";

interface HarnessState {
  readonly records: Map<string, ContainerRecord>;
  readonly grants: Map<string, ContainerGrant>;
  readonly operations: Map<string, ContainerOperationRecord & { readonly threadId: ThreadId }>;
  readonly approvals: Map<string, ContainerStore.ContainerApprovalRow>;
  readonly blockedHits: Map<string, ContainerStore.ContainerBlockedHitRow>;
  readonly blockedOverflowByThread: Map<string, number>;
  readonly clearHomePendingByThread: Map<string, boolean>;
  readonly workspaceVolumeByThread: Map<string, string | null>;
  readonly workspaceSeededAtByThread: Map<string, string | null>;
  readonly workContainerAdmittedByThread: Map<string, boolean>;
  readonly claudeVolumeByThread: Map<string, string | null>;
  readonly codexVolumeByThread: Map<string, string | null>;
  readonly opencodeVolumeByThread: Map<string, string | null>;
  readonly antigravityVolumeByThread: Map<string, string | null>;
  readonly uncommittedFilesByThread: Map<string, number | null>;
  readonly purgeAfterByThread: Map<string, string | null>;
  readonly retentionBlockedReasonByThread: Map<string, string | null>;
  onStateUpdated?: ((threadId: ThreadId, patch: ContainerStore.ContainerStatePatch) => void) | null;
  onClaimRetentionPurge?: ((threadId: ThreadId, claimed: boolean) => void) | null;
  readonly runtimeResources: Map<string, ContainerStore.ContainerRuntimeResourceRow>;
  readonly removedRegisteredOrphans: Array<{
    readonly containerName: string;
    readonly role: ContainerRuntime.ContainerInspectOrphanRole;
  }>;
  readonly cleanupOrder: Array<string>;
  readonly deletePushedRefsCalls: Array<string>;
  readonly stopped: Array<string>;
  readonly removedContainers: Array<string>;
  readonly removedVolumes: Array<string>;
  readonly detached: Array<string>;
  readonly closedIngress: Array<string>;
  readonly imported: Array<string>;
  readonly prunedCutoffs: Array<string>;
  readonly inspectContainersCreated: Array<string>;
  readonly stopStartedByContainer: Map<string, Deferred.Deferred<void>>;
  readonly stopGateByContainer: Map<string, Deferred.Deferred<void>>;
  prepareCACalls: number;
  attachCalls: number;
  readonly attachInputs: Array<ContainerBroker.BrokerAttachInput>;
  createCalls: number;
  updatePolicyCalls: number;
  connectedEngineId: string;
  currentToolsVolume: string;
  engineUnavailable: boolean;
  stopFails: boolean;
  removeContainerFails: boolean;
  updatePolicyFails: boolean;
  verifyAbsent: boolean;
  validateFolderOverride:
    | ((folder: {
        readonly path: string;
        readonly mode: "ro" | "rw";
      }) => Effect.Effect<
        { readonly source: string; readonly target: string; readonly mode: "ro" | "rw" },
        ContainerOperationError
      >)
    | null;
  blockedWatchStreamFactory:
    | ((input: {
        readonly threadId: ThreadId;
        readonly generation: number;
      }) => Stream.Stream<ContainerBroker.BrokerBlockedWatchFrame, ContainerOperationError>)
    | null;
  attachTaint: "port_squat" | null;
  failNextAttachCount: number;
  unimportedCommits: number;
  postImportRemainingCommits: number;
  countFails: boolean;
  importFails: boolean;
  createStarted: Deferred.Deferred<void> | null;
  createGate: Deferred.Deferred<void> | null;
  onBlockedHitsUpserted: (() => void) | null;
  onOperationSettled: ((commandId: CommandId) => void) | null;
}

const makeHarness = <TExtra = never>(options?: {
  readonly settingsOverrides?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly settingsLayer?: ReturnType<typeof ServerSettings.layerTest>;
  readonly extraLayers?: Layer.Layer<TExtra>;
  readonly stateDir?: string;
}) => {
  const state: HarnessState = {
    records: new Map(),
    grants: new Map(),
    operations: new Map(),
    approvals: new Map(),
    blockedHits: new Map(),
    blockedOverflowByThread: new Map(),
    clearHomePendingByThread: new Map(),
    workspaceVolumeByThread: new Map(),
    workspaceSeededAtByThread: new Map(),
    workContainerAdmittedByThread: new Map(),
    claudeVolumeByThread: new Map(),
    codexVolumeByThread: new Map(),
    opencodeVolumeByThread: new Map(),
    antigravityVolumeByThread: new Map(),
    uncommittedFilesByThread: new Map(),
    purgeAfterByThread: new Map(),
    retentionBlockedReasonByThread: new Map(),
    onStateUpdated: null,
    onClaimRetentionPurge: null,
    runtimeResources: new Map(),
    removedRegisteredOrphans: [],
    cleanupOrder: [],
    deletePushedRefsCalls: [],
    stopped: [],
    removedContainers: [],
    removedVolumes: [],
    detached: [],
    closedIngress: [],
    imported: [],
    prunedCutoffs: [],
    inspectContainersCreated: [],
    stopStartedByContainer: new Map(),
    stopGateByContainer: new Map(),
    prepareCACalls: 0,
    attachCalls: 0,
    attachInputs: [],
    createCalls: 0,
    updatePolicyCalls: 0,
    connectedEngineId: "engine-1",
    currentToolsVolume: "noli-tools-linux-arm64-deadbeefcafe",
    engineUnavailable: false,
    stopFails: false,
    removeContainerFails: false,
    updatePolicyFails: false,
    verifyAbsent: true,
    validateFolderOverride: null,
    blockedWatchStreamFactory: null,
    attachTaint: null,
    failNextAttachCount: 0,
    unimportedCommits: 0,
    postImportRemainingCommits: 0,
    countFails: false,
    importFails: false,
    createStarted: null,
    createGate: null,
    onBlockedHitsUpserted: null,
    onOperationSettled: null,
  };

  const storeLayer = Layer.succeed(
    ContainerStore.ContainerStore,
    ContainerStore.ContainerStore.of({
      get: Effect.fn("TestStore.get")((threadId) =>
        Effect.succeed(state.records.get(threadId) ?? null),
      ),
      isConfinedThread: Effect.fn("TestStore.isConfinedThread")((threadId) => {
        const r = state.records.get(threadId);
        return Effect.succeed(
          r !== undefined && r.executionTarget === "container" && r.actualState !== "deleted",
        );
      }),
      listPendingReconcile: Effect.fn("TestStore.listPendingReconcile")(() =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) =>
              r.desiredState !== r.actualState ||
              (state.clearHomePendingByThread.get(r.threadId) === true &&
                r.actualState !== "deleted"),
          ),
        ),
      ),
      listAllActiveContainers: Effect.fn("TestStore.listAllActiveContainers")(() =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) =>
              r.executionTarget === "container" &&
              r.desiredState !== "deleted" &&
              r.actualState !== "deleted",
          ),
        ),
      ),
      listByProject: Effect.fn("TestStore.listByProject")((projectId, opts) =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) =>
              r.projectId === projectId &&
              r.actualState !== "deleted" &&
              (opts?.includeDeletedIntent === true || r.desiredState !== "deleted"),
          ),
        ),
      ),
      listRunning: Effect.fn("TestStore.listRunning")((projectId) =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) =>
              r.actualState === "running" && (projectId === undefined || r.projectId === projectId),
          ),
        ),
      ),
      listPendingCleanups: Effect.fn("TestStore.listPendingCleanups")(() =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) => r.desiredState === "deleted" && r.actualState !== "deleted",
          ),
        ),
      ),
      listDeletedAwaitingWorktreeRemoval: Effect.fn("TestStore.listDeletedAwaitingWorktreeRemoval")(
        () =>
          Effect.succeed(
            [...state.records.values()].filter(
              (r) =>
                r.executionTarget === "container" &&
                r.actualState === "deleted" &&
                r.worktreePath !== null &&
                r.worktreeRemovedAt === null,
            ),
          ),
      ),
      countRetainedDeletes: Effect.fn("TestStore.countRetainedDeletes")(() =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) =>
              r.desiredState === "deleted" &&
              r.actualState !== "deleted" &&
              r.deleteBlockedReason !== null,
          ).length,
        ),
      ),
      upsert: Effect.fn("TestStore.upsert")((record) =>
        Effect.sync(() => {
          const cur = state.records.get(record.threadId);
          if (
            cur !== undefined &&
            (cur.desiredState === "deleted" || cur.actualState === "deleted")
          ) {
            return false;
          }
          state.records.set(record.threadId, record);
          return true;
        }),
      ),
      setDesiredState: Effect.fn("TestStore.setDesiredState")(
        (threadId, desiredState, updatedAt, opts) =>
          Effect.sync(() => {
            const cur = state.records.get(threadId);
            if (cur === undefined) return false;
            if (
              opts?.expectedDesiredRevision !== undefined &&
              cur.desiredRevision > opts.expectedDesiredRevision
            ) {
              return false;
            }
            if (
              desiredState !== "deleted" &&
              (cur.desiredState === "deleted" || cur.actualState === "deleted")
            ) {
              return false;
            }
            const nextForce = opts?.forceDelete === true ? true : cur.forceDelete;
            if (cur.desiredState === desiredState && cur.forceDelete === nextForce) return false;
            state.records.set(threadId, {
              ...cur,
              desiredState,
              forceDelete: nextForce,
              revision: cur.revision + 1,
              desiredRevision: cur.desiredRevision + 1,
              updatedAt,
            });
            return true;
          }),
      ),
      markForceDelete: Effect.fn("TestStore.markForceDelete")((threadId, updatedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return false;
          state.records.set(threadId, {
            ...cur,
            desiredState: "deleted",
            forceDelete: true,
            revision: cur.revision + 1,
            desiredRevision: cur.desiredRevision + 1,
            updatedAt,
          });
          return true;
        }),
      ),
      blockDeleteOnDrift: Effect.fn("TestStore.blockDeleteOnDrift")((threadId, reason, updatedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
          state.records.set(threadId, {
            ...cur,
            forceDelete: false,
            deleteBlockedReason: reason,
            lastError: reason,
            actualState:
              cur.desiredState === "deleted" && cur.actualState !== "deleted"
                ? "delete_pending_import"
                : cur.actualState,
            revision: cur.revision + 1,
            updatedAt,
          });
        }),
      ),
      nextDueRetention: Effect.fn("TestStore.nextDueRetention")(() =>
        Effect.sync(() => {
          let earliest: { readonly threadId: ThreadId; readonly purgeAfter: string } | null = null;
          for (const rec of state.records.values()) {
            if (rec.actualState === "deleted") continue;
            const blocked = state.retentionBlockedReasonByThread.get(rec.threadId) ?? null;
            if (blocked !== null) continue;
            const due = state.purgeAfterByThread.get(rec.threadId) ?? null;
            if (due === null) continue;
            if (
              earliest === null ||
              due < earliest.purgeAfter ||
              (due === earliest.purgeAfter && rec.threadId < earliest.threadId)
            ) {
              earliest = { threadId: rec.threadId, purgeAfter: due };
            }
          }
          return earliest;
        }),
      ),
      listRetentionBlocked: Effect.fn("TestStore.listRetentionBlocked")(() =>
        Effect.sync(() => {
          const out: Array<{
            readonly record: ContainerRecord;
            readonly retentionBlockedReason: string;
          }> = [];
          for (const rec of state.records.values()) {
            if (rec.actualState === "deleted") continue;
            const reason = state.retentionBlockedReasonByThread.get(rec.threadId) ?? null;
            if (reason !== null) {
              out.push({ record: rec, retentionBlockedReason: reason });
            }
          }
          return out;
        }),
      ),
      listArchivedForRetention: Effect.fn("TestStore.listArchivedForRetention")(() =>
        Effect.sync(() =>
          [...state.records.values()]
            .filter(
              (rec) =>
                rec.desiredState === "absent" &&
                rec.actualState === "absent" &&
                (rec.homeVolume !== null ||
                  rec.gitdirVolume !== null ||
                  (state.workspaceVolumeByThread.get(rec.threadId) ?? null) !== null),
            )
            .map((rec) => ({
              record: rec,
              purgeAfter: state.purgeAfterByThread.get(rec.threadId) ?? null,
              retentionBlockedReason:
                state.retentionBlockedReasonByThread.get(rec.threadId) ?? null,
            })),
        ),
      ),
      claimRetentionPurge: Effect.fn("TestStore.claimRetentionPurge")(
        (threadId, expectedDesiredRevision, updatedAt) =>
          Effect.sync(() => {
            const cur = state.records.get(threadId);
            if (
              cur === undefined ||
              cur.desiredState !== "absent" ||
              cur.actualState === "deleted" ||
              cur.desiredRevision !== expectedDesiredRevision
            ) {
              state.onClaimRetentionPurge?.(threadId, false);
              return false;
            }
            state.purgeAfterByThread.set(threadId, null);
            state.records.set(threadId, {
              ...cur,
              revision: cur.revision + 1,
              updatedAt,
            });
            state.onClaimRetentionPurge?.(threadId, true);
            return true;
          }),
      ),
      markWorktreeRemoved: Effect.fn("TestStore.markWorktreeRemoved")((threadId, removedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
          state.records.set(threadId, {
            ...cur,
            containerId: null,
            worktreeRemovedAt: removedAt,
          });
        }),
      ),
      resetWorktreeBinding: Effect.fn("TestStore.resetWorktreeBinding")((threadId, updatedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (
            cur === undefined ||
            cur.desiredState === "deleted" ||
            cur.actualState === "deleted"
          ) {
            return;
          }
          state.records.set(threadId, {
            ...cur,
            worktreePath: null,
            worktreeRemovedAt: null,
            containerId: null,
            configDigest: null,
            actualState: "absent",
            revision: cur.revision + 1,
            updatedAt,
          });
        }),
      ),
      updateState: Effect.fn("TestStore.updateState")((threadId, patch) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
          if (patch.clearHomePending !== undefined) {
            state.clearHomePendingByThread.set(threadId, patch.clearHomePending);
          }
          if (patch.workspaceVolume !== undefined) {
            state.workspaceVolumeByThread.set(threadId, patch.workspaceVolume);
          }
          if (patch.workspaceSeededAt !== undefined) {
            state.workspaceSeededAtByThread.set(threadId, patch.workspaceSeededAt);
          }
          if (patch.workContainerAdmitted !== undefined) {
            state.workContainerAdmittedByThread.set(threadId, patch.workContainerAdmitted);
          }
          if (patch.antigravityVolume !== undefined) {
            state.antigravityVolumeByThread.set(threadId, patch.antigravityVolume);
          }
          if (patch.uncommittedFiles !== undefined) {
            state.uncommittedFilesByThread.set(threadId, patch.uncommittedFiles);
          }
          if (patch.purgeAfter !== undefined) {
            state.purgeAfterByThread.set(threadId, patch.purgeAfter);
          }
          if (patch.retentionBlockedReason !== undefined) {
            state.retentionBlockedReasonByThread.set(threadId, patch.retentionBlockedReason);
          }
          const nextBlocked =
            patch.deleteBlockedReason !== undefined
              ? patch.deleteBlockedReason
              : cur.deleteBlockedReason;
          const rawActual = patch.actualState !== undefined ? patch.actualState : cur.actualState;
          const projectedActual =
            cur.desiredState === "deleted" && rawActual !== "deleted" && nextBlocked !== null
              ? "delete_pending_import"
              : rawActual;
          state.records.set(threadId, {
            ...cur,
            worktreePath: patch.worktreePath !== undefined ? patch.worktreePath : cur.worktreePath,
            projectRootPath:
              patch.projectRootPath !== undefined ? patch.projectRootPath : cur.projectRootPath,
            image: patch.image !== undefined ? patch.image : cur.image,
            containerId: patch.containerId !== undefined ? patch.containerId : cur.containerId,
            engineId: patch.engineId !== undefined ? patch.engineId : cur.engineId,
            toolsVolume: patch.toolsVolume !== undefined ? patch.toolsVolume : cur.toolsVolume,
            gitdirVolume: patch.gitdirVolume !== undefined ? patch.gitdirVolume : cur.gitdirVolume,
            homeVolume: patch.homeVolume !== undefined ? patch.homeVolume : cur.homeVolume,
            baseRef: patch.baseRef !== undefined ? patch.baseRef : cur.baseRef,
            baseCommit: patch.baseCommit !== undefined ? patch.baseCommit : cur.baseCommit,
            generation: patch.generation !== undefined ? patch.generation : cur.generation,
            configDigest: patch.configDigest !== undefined ? patch.configDigest : cur.configDigest,
            forceDelete: patch.forceDelete !== undefined ? patch.forceDelete : cur.forceDelete,
            deleteBlockedReason: nextBlocked,
            worktreeRemovedAt:
              patch.worktreeRemovedAt !== undefined
                ? patch.worktreeRemovedAt
                : cur.worktreeRemovedAt,
            actualState: projectedActual,
            taintReason: patch.taintReason !== undefined ? patch.taintReason : cur.taintReason,
            lastError: patch.lastError !== undefined ? patch.lastError : cur.lastError,
            revision: cur.revision + 1,
            updatedAt: patch.updatedAt,
          });
          state.onStateUpdated?.(threadId, patch);
        }),
      ),
      getGrant: Effect.fn("TestStore.getGrant")((grantId) =>
        Effect.succeed(state.grants.get(grantId) ?? null),
      ),
      listActiveGrants: Effect.fn("TestStore.listActiveGrants")((threadId, projectId, kind) =>
        Effect.succeed(
          [...state.grants.values()].filter(
            (g) =>
              g.revokedAt === null &&
              (kind === undefined || g.kind === kind) &&
              ((g.scope === "thread" && g.threadId === threadId) ||
                (g.scope === "project" && g.projectId === projectId)),
          ),
        ),
      ),
      listActiveThreadGrants: Effect.fn("TestStore.listActiveThreadGrants")((threadId, kind) =>
        Effect.succeed(
          [...state.grants.values()].filter(
            (g) =>
              g.revokedAt === null &&
              g.scope === "thread" &&
              g.threadId === threadId &&
              (kind === undefined || g.kind === kind),
          ),
        ),
      ),
      listActiveLegacyProjectGrants: Effect.fn("TestStore.listActiveLegacyProjectGrants")(() =>
        Effect.succeed(
          [...state.grants.values()].filter((g) => g.revokedAt === null && g.scope === "project"),
        ),
      ),
      insertGrant: Effect.fn("TestStore.insertGrant")((grant) =>
        Effect.sync(() => {
          state.grants.set(grant.id, grant);
          return { status: "inserted" as const, id: grant.id };
        }),
      ),
      revokeGrant: Effect.fn("TestStore.revokeGrant")((grantId, revokedAt) =>
        Effect.sync(() => {
          const cur = state.grants.get(grantId);
          if (cur !== undefined) state.grants.set(grantId, { ...cur, revokedAt });
        }),
      ),
      pruneOldDeleted: Effect.fn("TestStore.pruneOldDeleted")((cutoff) =>
        Effect.sync(() => {
          state.prunedCutoffs.push(cutoff);
        }),
      ),
      confinedWorktreeRoots: () => new Set(),
      registerRuntimeResource: Effect.fn("TestStore.registerRuntimeResource")((row) =>
        Effect.sync(() => {
          state.runtimeResources.set(`${row.engineId}:${row.kind}:${row.name}`, row);
        }),
      ),
      setRuntimeResourceDockerId: Effect.fn("TestStore.setRuntimeResourceDockerId")(
        () => Effect.void,
      ),
      removeRuntimeResource: Effect.fn("TestStore.removeRuntimeResource")((input) =>
        Effect.sync(() => {
          state.runtimeResources.delete(`${input.engineId}:${input.kind}:${input.name}`);
        }),
      ),
      removeRuntimeResourceByDockerId: Effect.fn("TestStore.removeRuntimeResourceByDockerId")(
        () => Effect.void,
      ),
      listRuntimeResources: Effect.fn("TestStore.listRuntimeResources")((engineId) =>
        Effect.succeed(
          [...state.runtimeResources.values()].filter((row) => row.engineId === engineId),
        ),
      ),
      isRuntimeResource: () => false,
      recordOperationIfAbsent: Effect.fn("TestStore.recordOperationIfAbsent")((input) =>
        Effect.sync(() => {
          const existing = state.operations.get(input.commandId);
          if (existing !== undefined) {
            return { inserted: false, record: existing };
          }
          const created: ContainerOperationRecord & { readonly threadId: ThreadId } = {
            commandId: input.commandId,
            threadId: input.threadId,
            kind: input.kind,
            status: "pending",
            updatedAt: input.updatedAt,
            ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
          };
          state.operations.set(input.commandId, created);
          return { inserted: true, record: created };
        }),
      ),
      settleOperation: Effect.fn("TestStore.settleOperation")((input) =>
        Effect.sync(() => {
          const existing = state.operations.get(input.commandId);
          if (existing === undefined) return;
          state.operations.set(input.commandId, {
            ...existing,
            status: input.status,
            updatedAt: input.updatedAt,
            ...(input.error === undefined ? {} : { error: input.error }),
            ...(input.grantId === undefined ? {} : { grantId: input.grantId }),
          });
          state.onOperationSettled?.(input.commandId);
        }),
      ),
      getOperation: Effect.fn("TestStore.getOperation")((commandId) =>
        Effect.succeed(state.operations.get(commandId) ?? null),
      ),
      listRecentOperations: Effect.fn("TestStore.listRecentOperations")((threadId) =>
        Effect.succeed([...state.operations.values()].filter((op) => op.threadId === threadId)),
      ),
      getRuntimeMeta: Effect.fn("TestStore.getRuntimeMeta")((threadId) =>
        Effect.succeed({
          threadId,
          claudeVolume: state.claudeVolumeByThread.has(threadId)
            ? (state.claudeVolumeByThread.get(threadId) ?? null)
            : ContainerRuntime.claudeVolumeName(threadId),
          codexVolume: state.codexVolumeByThread.has(threadId)
            ? (state.codexVolumeByThread.get(threadId) ?? null)
            : ContainerRuntime.codexVolumeName(threadId),
          opencodeVolume: state.opencodeVolumeByThread.has(threadId)
            ? (state.opencodeVolumeByThread.get(threadId) ?? null)
            : ContainerRuntime.opencodeVolumeName(threadId),
          antigravityVolume: state.antigravityVolumeByThread.get(threadId) ?? null,
          workspaceVolume: state.workspaceVolumeByThread.get(threadId) ?? null,
          workspaceSeededAt: state.workspaceSeededAtByThread.get(threadId) ?? null,
          workContainerAdmitted: state.workContainerAdmittedByThread.get(threadId) === true,
          volumeLayout: 3,
          gitdirSeededAt: "2026-12-01T00:00:00.000Z",
          threadBranch: null,
          overlayDesired: null,
          overlayMounted: null,
          clearHomePending: state.clearHomePendingByThread.get(threadId) === true,
          blockedOverflow: state.blockedOverflowByThread.get(threadId) ?? 0,
          uncommittedFiles: state.uncommittedFilesByThread.get(threadId) ?? null,
          purgeAfter: state.purgeAfterByThread.get(threadId) ?? null,
          retentionBlockedReason: state.retentionBlockedReasonByThread.get(threadId) ?? null,
        }),
      ),
      upsertBlockedHits: Effect.fn("TestStore.upsertBlockedHits")((input) =>
        Effect.sync(() => {
          for (const entry of input.hits) {
            const key = `${input.threadId}\u0000${entry.host}\u0000${entry.port}`;
            const cur = state.blockedHits.get(key);
            state.blockedHits.set(key, {
              threadId: input.threadId,
              host: entry.host,
              port: entry.port,
              reason: entry.reason,
              count: (cur?.count ?? 0) + entry.countDelta,
              lastSeenAt: entry.lastSeenAt,
            });
          }
          const overflow =
            (state.blockedOverflowByThread.get(input.threadId) ?? 0) + (input.extraOverflow ?? 0);
          state.blockedOverflowByThread.set(input.threadId, overflow);
          state.onBlockedHitsUpserted?.();
          const rows = [...state.blockedHits.values()].filter((r) => r.threadId === input.threadId);
          return { total: rows.length, overflow };
        }),
      ),
      listBlockedHits: Effect.fn("TestStore.listBlockedHits")((input) =>
        Effect.sync(() => {
          const rows = [...state.blockedHits.values()]
            .filter((r) => r.threadId === input.threadId)
            .toSorted((a, b) => b.lastSeenAt.localeCompare(a.lastSeenAt));
          return {
            rows: rows.slice(0, input.limit ?? 50),
            total: rows.length,
            overflow: state.blockedOverflowByThread.get(input.threadId) ?? 0,
            nextCursor: null,
          };
        }),
      ),
      recordConfirmedPushRefs: Effect.fn("TestStore.recordConfirmedPushRefs")(() => Effect.void),
      hasConfirmedPushRef: Effect.fn("TestStore.hasConfirmedPushRef")(() => Effect.succeed(false)),
      deletePushedRefsForThread: Effect.fn("TestStore.deletePushedRefsForThread")((threadId) =>
        Effect.sync(() => {
          state.deletePushedRefsCalls.push(threadId);
        }),
      ),
      insertApproval: Effect.fn("TestStore.insertApproval")((row) =>
        Effect.sync(() => {
          state.approvals.set(row.requestId, row);
        }),
      ),
      insertApprovalIfUnderCap: Effect.fn("TestStore.insertApprovalIfUnderCap")((input) =>
        Effect.sync(() => {
          const pendingForThread = [...state.approvals.values()].filter(
            (r) => r.threadId === input.row.threadId && r.status === "pending",
          );
          const dup = pendingForThread.find(
            (r) => r.kind === input.row.kind && r.target === input.row.target,
          );
          if (dup !== undefined) {
            return { status: "duplicate" as const, existingRequestId: dup.requestId };
          }
          if (pendingForThread.length >= input.maxPending) {
            return { status: "cap_reached" as const };
          }
          state.approvals.set(input.row.requestId, input.row);
          return { status: "inserted" as const };
        }),
      ),
      getApproval: Effect.fn("TestStore.getApproval")((requestId) =>
        Effect.succeed(state.approvals.get(requestId) ?? null),
      ),
      listPendingApprovals: Effect.fn("TestStore.listPendingApprovals")((threadId) =>
        Effect.succeed(
          [...state.approvals.values()].filter(
            (r) => r.threadId === threadId && r.status === "pending",
          ),
        ),
      ),
      findPendingApprovalByTarget: Effect.fn("TestStore.findPendingApprovalByTarget")(
        (threadId, kind, target) =>
          Effect.succeed(
            [...state.approvals.values()].find(
              (r) =>
                r.threadId === threadId &&
                r.kind === kind &&
                r.target === target &&
                r.status === "pending",
            ) ?? null,
          ),
      ),
      findRecentDeclinedApproval: Effect.fn("TestStore.findRecentDeclinedApproval")(
        (threadId, kind, target, sinceIso) =>
          Effect.succeed(
            [...state.approvals.values()].find(
              (r) =>
                r.threadId === threadId &&
                r.kind === kind &&
                r.target === target &&
                r.status === "declined" &&
                (r.settledAt ?? "") >= sinceIso,
            ) ?? null,
          ),
      ),
      settleApproval: Effect.fn("TestStore.settleApproval")((input) =>
        Effect.sync(() => {
          const cur = state.approvals.get(input.requestId);
          if (cur === undefined || cur.status !== "pending") return false;
          state.approvals.set(input.requestId, {
            ...cur,
            status: input.status,
            answer: input.answer ?? null,
            settledAt: input.settledAt,
          });
          return true;
        }),
      ),
      cancelPendingApprovalsForThread: Effect.fn("TestStore.cancelPendingApprovalsForThread")(
        (threadId, settledAt) =>
          Effect.sync(() => {
            const cancelled: Array<ContainerStore.ContainerApprovalRow> = [];
            for (const [id, row] of state.approvals.entries()) {
              if (row.threadId === threadId && row.status === "pending") {
                const updated: ContainerStore.ContainerApprovalRow = {
                  ...row,
                  status: "cancelled",
                  settledAt,
                };
                state.approvals.set(id, updated);
                cancelled.push(updated);
              }
            }
            return cancelled;
          }),
      ),
      expirePendingApprovals: Effect.fn("TestStore.expirePendingApprovals")((nowIso) =>
        Effect.sync(() => {
          const expired: Array<ContainerStore.ContainerApprovalRow> = [];
          for (const [id, row] of state.approvals.entries()) {
            if (row.status === "pending" && row.expiresAt <= nowIso) {
              const updated = { ...row, status: "expired" as const, settledAt: nowIso };
              state.approvals.set(id, updated);
              expired.push(updated);
            }
          }
          return expired;
        }),
      ),
    }),
  );

  const pathsLayer = Layer.succeed(
    ContainerPaths.ContainerPaths,
    options?.stateDir !== undefined
      ? ContainerPaths.deriveContainerPaths({
          platform: "linux",
          stateDir: options.stateDir,
          runtimeDir: undefined,
        })
      : ContainerPaths.ContainerPaths.of({
          stateDir: "/tmp/noli-test-ctr",
          controlSocketPath: "/tmp/noli-test-ctr/b.sock",
          ingressSocketPath: "/tmp/noli-test-ctr/i.sock",
          caRootDir: "/tmp/noli-test-ctr/ca",
          gitPointersDir: "/tmp/noli-test-ctr/gp",
          identitiesDir: "/tmp/noli-test-ctr/id",
          caDirFor: (id) => `/tmp/noli-test-ctr/ca/${id}`,
          gitPointerPathFor: (id) => `/tmp/noli-test-ctr/gp/${id}.gitfile`,
          passwdPathFor: (id) => `/tmp/noli-test-ctr/id/${id}.passwd`,
          groupPathFor: (id) => `/tmp/noli-test-ctr/id/${id}.group`,
        }),
  );

  const gitLayer = Layer.succeed(
    ContainerGit.ContainerGit,
    ContainerGit.ContainerGit.of({
      resolveHostObjectsDir: Effect.fn("TestGit.resolveHostObjectsDir")((projectRootPath) =>
        Effect.succeed(`${projectRootPath}/.git/objects`),
      ),
      ensureGitPointerFile: Effect.fn("TestGit.ensureGitPointerFile")((threadId) =>
        Effect.succeed(`/tmp/noli-test-ctr/gp/${threadId}.gitfile`),
      ),
      readHostRemotes: Effect.fn("TestGit.readHostRemotes")(() => Effect.succeed([])),
      prepareIsolation: Effect.fn("TestGit.prepareIsolation")((input) =>
        Effect.succeed({
          hostObjectsDir: `${input.projectRootPath}/.git/objects`,
          hostGitPointerFile: `/tmp/noli-test-ctr/gp/${input.threadId}.gitfile`,
          baseRef: ContainerGit.hostBaseKeepRef(input.threadId),
          baseCommit: input.existingBaseCommit ?? "a".repeat(40),
          threadBranch: input.existingThreadBranch ?? null,
        }),
      ),
      importCommits: Effect.fn("TestGit.importCommits")(function* (input) {
        if (state.importFails) {
          return yield* new ContainerOperationError({
            operation: "importCommits",
            detail: "fsckObjects rejected pack",
          });
        }
        state.imported.push(input.threadId);
        state.unimportedCommits = state.postImportRemainingCommits;
        return {
          importedRef: ContainerGit.hostImportedThreadRef(input.threadId),
          importedCommit: "b".repeat(40),
          importedBranches: [],
          fastForwardedBranch: null,
        };
      }),
      countUnimportedCommits: Effect.fn("TestGit.countUnimportedCommits")(function* () {
        if (state.countFails) {
          return yield* new ContainerOperationError({
            operation: "countUnimportedCommits",
            detail: "rev-list exited with code 128",
          });
        }
        return state.unimportedCommits;
      }),
      listHostImportedShas: Effect.fn("TestGit.listHostImportedShas")(() => Effect.succeed([])),
      cleanupIsolation: Effect.fn("TestGit.cleanupIsolation")(() => Effect.void),
    }),
  );

  const identity = {
    uid: 1000,
    gid: 1000,
    harnessUser: "1000:1000",
    bridgeUser: "65532:1000",
  };

  const requireEngine = (expectedEngineId?: ContainerRuntime.ExpectedContainerEngine) => {
    if (state.engineUnavailable) {
      return Effect.fail(new ContainerEngineUnavailable({ reason: "Docker daemon is stopped." }));
    }
    const normalized = ContainerRuntime.normalizeExpectedEngineIdentity(expectedEngineId);
    if (
      normalized !== null &&
      (normalized.family !== "docker" || normalized.engineId !== state.connectedEngineId)
    ) {
      return Effect.fail(
        new ContainerEngineUnavailable({
          engineKind: "docker_stopped",
          reason: `Container belongs to ${normalized.family} engine ${normalized.engineId}, not connected engine ${state.connectedEngineId}.`,
        }),
      );
    }
    return Effect.void;
  };

  const runtimeLayer = Layer.succeed(
    ContainerRuntime.ContainerRuntime,
    ContainerRuntime.ContainerRuntime.of({
      connectEngine: Effect.fn("TestRuntime.connectEngine")(function* (expectedEngineId) {
        yield* requireEngine(expectedEngineId);
        return {
          connection: {
            endpoint: { socketPath: "/var/run/docker.sock", source: "known" },
            info: { id: state.connectedEngineId },
          } as never,
          identity,
        };
      }),
      currentToolsVolumeName: Effect.fn("TestRuntime.currentToolsVolumeName")(
        function* (expectedEngineId) {
          yield* requireEngine(expectedEngineId);
          return state.currentToolsVolume;
        },
      ),
      probeEngineStatus: (retainedDeletes = 0) =>
        Effect.succeed({
          status: state.engineUnavailable ? ("docker_stopped" as const) : ("ready" as const),
          product: "desktop" as const,
          endpoint: "/var/run/docker.sock",
          canLaunchEngine: true,
          detail: state.engineUnavailable ? "Docker daemon is stopped." : null,
          retainedDeletes,
          checkedAt: "2026-12-01T00:00:00.000Z",
        }),
      writeCABundle: Effect.fn("TestRuntime.writeCABundle")((id) =>
        Effect.succeed(`/tmp/noli-test-ctr/ca/${id}`),
      ),
      createAndStartContainer: Effect.fn("TestRuntime.createAndStartContainer")(function* (input) {
        yield* requireEngine(input.expectedEngineId);
        state.createCalls += 1;
        if (state.createStarted !== null) {
          yield* Deferred.succeed(state.createStarted, undefined);
        }
        if (state.createGate !== null) {
          yield* Deferred.await(state.createGate);
        }
        return {
          containerId: `cid-${input.threadId}-g${input.generation}`,
          engineId: state.connectedEngineId,
          dockerEndpoint: "/var/run/docker.sock",
          toolsVolume: "noli-tools-linux-arm64-deadbeefcafe",
          homeVolume: ContainerRuntime.homeVolumeName(input.threadId),
          claudeVolume: ContainerRuntime.claudeVolumeName(input.threadId),
          codexVolume: ContainerRuntime.codexVolumeName(input.threadId),
          opencodeVolume: ContainerRuntime.opencodeVolumeName(input.threadId),
          antigravityVolume: state.antigravityVolumeByThread.get(input.threadId) ?? null,
          workspaceVolume:
            input.workspaceMode === "volume"
              ? (input.workspaceVolume ?? ContainerRuntime.workspaceVolumeName(input.threadId))
              : null,
          gitdirVolume: ContainerRuntime.gitdirVolumeName(input.threadId),
          volumeLayout: 3,
          gitdirSeededAt: "2026-12-01T00:00:00.000Z",
          identity,
        };
      }),
      createAndStartGitInspectContainer: Effect.fn("TestRuntime.createAndStartGitInspectContainer")(
        function* (input) {
          yield* requireEngine(input.expectedEngineId);
          const cid = `cid-inspect-${input.threadId}-${state.inspectContainersCreated.length + 1}`;
          state.inspectContainersCreated.push(cid);
          return {
            containerId: cid,
            dockerEndpoint: "/var/run/docker.sock",
            identity,
          };
        },
      ),
      createAndStartWorkspaceInspectContainer: Effect.fn(
        "TestRuntime.createAndStartWorkspaceInspectContainer",
      )(function* (input) {
        yield* requireEngine(input.expectedEngineId);
        const cid = `cid-wsinspect-${input.threadId}-${state.inspectContainersCreated.length + 1}`;
        state.inspectContainersCreated.push(cid);
        return {
          containerId: cid,
          dockerEndpoint: "/var/run/docker.sock",
          identity,
        };
      }),
      removeGitInspectOrphan: Effect.fn("TestRuntime.removeGitInspectOrphan")(
        function* (_threadId, expectedEngineId) {
          yield* requireEngine(expectedEngineId);
        },
      ),
      removeWorkspaceInspectOrphan: Effect.fn("TestRuntime.removeWorkspaceInspectOrphan")(
        function* (_threadId, expectedEngineId) {
          yield* requireEngine(expectedEngineId);
        },
      ),
      removeRegisteredInspectOrphan: Effect.fn("TestRuntime.removeRegisteredInspectOrphan")(
        function* (input) {
          yield* requireEngine(input.expectedEngineId);
          state.removedRegisteredOrphans.push({
            containerName: input.containerName,
            role: input.role,
          });
          state.cleanupOrder.push(`orphan:${input.containerName}`);
          state.runtimeResources.delete(
            `${state.connectedEngineId}:container:${input.containerName}`,
          );
        },
      ),
      startExistingContainer: Effect.fn("TestRuntime.startExistingContainer")(
        function* (_cid, expectedEngineId) {
          yield* requireEngine(expectedEngineId);
          return { status: "started", dockerEndpoint: "/var/run/docker.sock", identity } as const;
        },
      ),
      stopContainer: Effect.fn("TestRuntime.stopContainer")(function* (cid, expectedEngineId) {
        const started = state.stopStartedByContainer.get(cid);
        if (started !== undefined) yield* Deferred.succeed(started, undefined);
        const gate = state.stopGateByContainer.get(cid);
        if (gate !== undefined) yield* Deferred.await(gate);
        if (state.stopFails) {
          return yield* new ContainerEngineUnavailable({ reason: "Docker stop failed." });
        }
        yield* requireEngine(expectedEngineId);
        state.stopped.push(cid);
      }),
      removeContainer: Effect.fn("TestRuntime.removeContainer")(function* (cid, expectedEngineId) {
        if (state.removeContainerFails) {
          return yield* new ContainerOperationError({
            operation: "removeContainer",
            detail: "Docker rm failed.",
          });
        }
        yield* requireEngine(expectedEngineId);
        state.removedContainers.push(cid);
      }),
      removeVolumes: Effect.fn("TestRuntime.removeVolumes")(function* (vols, expectedEngineId) {
        yield* requireEngine(expectedEngineId);
        state.cleanupOrder.push(`volumes:${vols.join(",")}`);
        state.removedVolumes.push(...vols);
      }),
      verifyContainerAbsent: Effect.fn("TestRuntime.verifyContainerAbsent")(
        function* (_cid, expectedEngineId) {
          yield* requireEngine(expectedEngineId);
          return state.verifyAbsent;
        },
      ),
      inspectContainerMetadata: (_cid, expectedEngineId) =>
        requireEngine(expectedEngineId).pipe(
          Effect.as({ startedAt: "2026-12-01T00:00:00.000Z", imageDigest: "sha256:test" }),
          Effect.orElseSucceed(() => ({ startedAt: null, imageDigest: null })),
        ),
      validateSharedFolders: Effect.fn("TestRuntime.validateSharedFolders")(function* (input) {
        const out: Array<ContainerRuntime.ValidatedSharedFolderMount> = [];
        const overlaps = (a: string, b: string) =>
          a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
        for (const folder of input.folders) {
          const validatedBase =
            state.validateFolderOverride !== null
              ? yield* state.validateFolderOverride(folder)
              : {
                  source: folder.path,
                  target: `/noli/mounts/test`,
                  mode: folder.mode,
                };
          const validated: ContainerRuntime.ValidatedSharedFolderMount = {
            ...validatedBase,
            dev: 1,
            ino: out.length + 1,
          };
          for (const existing of out) {
            if (overlaps(validated.source, existing.source)) {
              return yield* new ContainerOperationError({
                operation: "validateSharedFolder",
                detail: `Shared folder ${folder.path} overlaps existing shared folder ${existing.source}.`,
              });
            }
          }
          out.push(validated);
        }
        return out;
      }),
    }),
  );

  const brokerLayer = Layer.succeed(
    ContainerBroker.ContainerBroker,
    ContainerBroker.ContainerBroker.of({
      ensureRunning: Effect.fn("TestBroker.ensureRunning")(() =>
        Effect.succeed("/usr/local/bin/noli-container-broker"),
      ),
      prepareCA: Effect.fn("TestBroker.prepareCA")(() =>
        Effect.sync(() => {
          state.prepareCACalls += 1;
          return "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n";
        }),
      ),
      attach: Effect.fn("TestBroker.attach")((input) =>
        Effect.sync(() => {
          state.attachCalls += 1;
          state.attachInputs.push(input);
          // Only taint the thread's own container, never an ephemeral read-only inspect container.
          if (state.attachTaint !== null && !input.threadId.endsWith(":git-inspect")) {
            return {
              ok: false,
              tainted: true,
              taintReason: state.attachTaint,
              error: "port 18080 already in use",
            };
          }
          if (state.failNextAttachCount > 0 && !input.threadId.endsWith(":git-inspect")) {
            state.failNextAttachCount -= 1;
            return {
              ok: false,
              tainted: false,
              error: "container is not running",
            };
          }
          return {
            ok: true,
            caPem: "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n",
            bridgeVersion: "0.3.0-m1",
            tainted: false,
          };
        }),
      ),
      detach: Effect.fn("TestBroker.detach")((threadId) =>
        Effect.sync(() => {
          state.detached.push(threadId);
        }),
      ),
      updatePolicy: Effect.fn("TestBroker.updatePolicy")(function* () {
        state.updatePolicyCalls += 1;
        if (state.updatePolicyFails) {
          return yield* new ContainerOperationError({
            operation: "updatePolicy",
            detail: "broker policy socket disconnected",
          });
        }
      }),
      execStdioSpec: Effect.fn("TestBroker.execStdioSpec")(() =>
        Effect.succeed({ command: "/usr/local/bin/noli-container-broker", args: ["exec-stdio"] }),
      ),
      ping: Effect.fn("TestBroker.ping")(() =>
        Effect.succeed({ ok: true, controlApiVersion: 2, protocolVersion: 2 }),
      ),
      status: Effect.fn("TestBroker.status")(() => Effect.succeed({ ok: true, containers: [] })),
      openExecStream: Effect.fn("TestBroker.openExecStream")(() =>
        Effect.fail(new ContainerOperationError({ operation: "openExecStream", detail: "stub" })),
      ),
      openPty: Effect.fn("TestBroker.openPty")(() =>
        Effect.fail(new ContainerOperationError({ operation: "openPty", detail: "stub" })),
      ),
      fsStat: Effect.fn("TestBroker.fsStat")(() => Effect.succeed({ ok: true, exists: false })),
      fsExists: Effect.fn("TestBroker.fsExists")(() => Effect.succeed(false)),
      fsReaddir: Effect.fn("TestBroker.fsReaddir")(() =>
        Effect.succeed({ ok: true, entries: [], truncated: false }),
      ),
      fsRead: Effect.fn("TestBroker.fsRead")(() =>
        Effect.succeed({
          header: { ok: true, bytes_read: 0, total_size: 0, next_offset: 0, eof: true },
          data: Buffer.alloc(0),
        }),
      ),
      fsTailOneShot: Effect.fn("TestBroker.fsTailOneShot")(() =>
        Effect.succeed({ ok: true, event: "chunk", eof: true }),
      ),
      fsTailStream: () => Stream.empty,
      dialLocal: Effect.fn("TestBroker.dialLocal")(() =>
        Effect.fail(new ContainerOperationError({ operation: "dialLocal", detail: "stub" })),
      ),
      previewBind: Effect.fn("TestBroker.previewBind")((input) =>
        Effect.succeed({
          thread_id: input.threadId,
          container_port: input.port,
          host: "127.0.0.1",
          host_port: 0,
          url: "http://127.0.0.1:0",
        }),
      ),
      previewUnbind: Effect.fn("TestBroker.previewUnbind")(() => Effect.void),
      previewList: Effect.fn("TestBroker.previewList")(() => Effect.succeed([])),
      blockedSnapshot: Effect.fn("TestBroker.blockedSnapshot")(() =>
        Effect.succeed({ ok: true, entries: [], overflow: 0 }),
      ),
      watchBlocked: (input) =>
        state.blockedWatchStreamFactory !== null
          ? state.blockedWatchStreamFactory(input)
          : Stream.empty,
    }),
  );

  const ingressLayer = Layer.succeed(
    ContainerIngress.ContainerIngress,
    ContainerIngress.ContainerIngress.of({
      identityOf: () => ({ _tag: "None" }) as never,
      attach: () => {},
      registerProviderBinding: Effect.fn("TestIngress.register")(() => Effect.void),
      unregisterProviderBinding: Effect.fn("TestIngress.unregister")(() => Effect.void),
      registerGitBinding: Effect.fn("TestIngress.registerGit")(() => Effect.void),
      unregisterGitBinding: Effect.fn("TestIngress.unregisterGit")(() => Effect.void),
      registerModelBinding: Effect.fn("TestIngress.registerModel")(() => Effect.void),
      unregisterModelBinding: Effect.fn("TestIngress.unregisterModel")(() => Effect.void),
      closeModelStreamsForThread: Effect.fn("TestIngress.closeModel")(() => Effect.void),
      closeThread: Effect.fn("TestIngress.closeThread")((threadId) =>
        Effect.sync(() => {
          state.closedIngress.push(threadId);
        }),
      ),
    }),
  );

  const settingsLayer =
    options?.settingsLayer ?? ServerSettings.layerTest(options?.settingsOverrides);
  const baseDeps = Layer.mergeAll(
    pathsLayer,
    storeLayer,
    gitLayer,
    runtimeLayer,
    brokerLayer,
    ingressLayer,
    settingsLayer,
    Layer.succeed(HostProcess.Environment, {}),
  );
  const reconcilerLayer = options?.extraLayers
    ? ContainerReconciler.layer.pipe(Layer.provide(Layer.merge(baseDeps, options.extraLayers)))
    : ContainerReconciler.layer.pipe(Layer.provide(baseDeps));
  const layer = Layer.mergeAll(reconcilerLayer, storeLayer, settingsLayer);

  return { state, layer };
};

describe("ContainerReconciler M1 lifecycle and security gates", () => {
  afterEach(() => {
    clearAllConfinedWorktreeRoots();
  });

  it.effect("refuses Workspace: Local when registering a container thread", () => {
    const { layer } = makeHarness();
    return Effect.gen(function* () {
      const reconciler = yield* ContainerReconciler.ContainerReconciler;
      const samePath = yield* Effect.exit(
        reconciler.registerContainerThread({
          threadId: ThreadId.make("t-local"),
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/main",
        }),
      );
      expect(Exit.isFailure(samePath)).toBe(true);

      const nullWorktree = yield* Effect.exit(
        reconciler.registerContainerThread({
          threadId: ThreadId.make("t-null"),
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: null,
        }),
      );
      expect(Exit.isFailure(nullWorktree)).toBe(true);
    }).pipe(Effect.provide(layer));
  });

  it.effect("reuses a healthy running attachment without rotating CA or detaching streams", () => {
    const { state, layer } = makeHarness();
    const threadId = ThreadId.make("t-idempotent");
    return Effect.gen(function* () {
      const reconciler = yield* ContainerReconciler.ContainerReconciler;
      yield* reconciler.registerContainerThread({
        threadId,
        projectId: ProjectId.make("p-1"),
        projectRootPath: "/repo/main",
        worktreePath: "/repo/wt-idem",
      });

      const first = yield* reconciler.ensureRunning(threadId);
      expect(state.prepareCACalls).toBe(1);
      expect(state.detached).toEqual([]);

      const second = yield* reconciler.ensureRunning(threadId);
      expect(second.record.containerId).toBe(first.record.containerId);
      expect(state.prepareCACalls).toBe(1);
      expect(state.detached).toEqual([]);
      expect(state.closedIngress).toEqual([]);
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "protects unimported commits across Archive -> Delete, failed count/import, post-import recount, and always tears down containers",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-archive-delete");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-arch-del",
        });

        const handle = yield* reconciler.ensureRunning(threadId);
        expect(handle.record.actualState).toBe("running");

        // Archive removes container while preserving both `/noli/home` and `/noli/gitdir`.
        yield* reconciler.archiveThread(threadId);
        const archived = yield* store.get(threadId);
        expect(archived?.actualState).toBe("absent");
        expect(archived?.containerId).toBeNull();
        expect(state.removedVolumes).toEqual([]);

        // Deleting an archived thread when commit counting fails MUST fail closed, tear down
        // the temporary inspect container, and preserve volumes.
        state.unimportedCommits = 3;
        state.countFails = true;
        const failedCount = yield* Effect.exit(reconciler.deleteThread(threadId));
        expect(Exit.isFailure(failedCount)).toBe(true);
        expect(state.removedVolumes).toEqual([]);
        expect(state.inspectContainersCreated.length).toBe(1);
        expect(state.removedContainers).toContain(state.inspectContainersCreated[0]);
        const pendingAfterFail = yield* store.get(threadId);
        expect(pendingAfterFail?.desiredState).toBe("deleted");
        expect(pendingAfterFail?.actualState).not.toBe("deleted");

        // Terminal delete: ensureRunning must refuse to resurrect a thread with desiredState=deleted.
        const resurrectExit = yield* Effect.exit(reconciler.ensureRunning(threadId));
        expect(Exit.isFailure(resurrectExit)).toBe(true);
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");

        // If commits remain unimported after import (e.g. a branch was missed), recount refuses purge.
        state.countFails = false;
        state.postImportRemainingCommits = 1;
        const remainingExit = yield* Effect.exit(reconciler.deleteThread(threadId));
        expect(Exit.isFailure(remainingExit)).toBe(true);
        expect(state.removedVolumes).toEqual([]);
        expect(state.removedContainers).toContain(state.inspectContainersCreated[1]);

        // Once recount hits zero, reconcilePending imports and purges volumes cleanly.
        state.postImportRemainingCommits = 0;
        yield* reconciler.reconcilePending();
        expect(state.prunedCutoffs.length).toBe(1);
        expect(state.removedVolumes.length).toBe(5);
        const finalRow = yield* store.get(threadId);
        expect(finalRow?.actualState).toBe("deleted");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "deletes a tainted (needs_rebuild) thread without force via ephemeral read-only inspect container and stops running containers when import fails",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-tainted-del");
      state.attachTaint = "port_squat";
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-tainted-del-" }),
        );
        const repoDir = pathSvc.join(tmpRoot, "repo");
        const wtDir = pathSvc.join(tmpRoot, "wt-tainted-del");
        yield* fs.makeDirectory(repoDir, { recursive: true });
        yield* fs.makeDirectory(wtDir, { recursive: true });

        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: repoDir,
          worktreePath: wtDir,
        });

        const firstExit = yield* Effect.exit(reconciler.ensureRunning(threadId));
        expect(Exit.isFailure(firstExit)).toBe(true);
        expect((yield* store.get(threadId))?.actualState).toBe("needs_rebuild");

        // Even while tainted and import fails, delete must stop/detach both containers and keep volumes.
        state.unimportedCommits = 2;
        state.importFails = true;
        const blocked = yield* Effect.exit(reconciler.deleteThread(threadId));
        expect(Exit.isFailure(blocked)).toBe(true);
        expect(state.removedVolumes).toEqual([]);
        expect(state.inspectContainersCreated.length).toBe(1);
        expect(state.detached).toContain(`${threadId}:git-inspect`);
        expect(state.removedContainers).toContain(state.inspectContainersCreated[0]);

        // When import succeeds, non-forced delete of the tainted thread imports and purges volumes
        // while preserving the bind-mounted worktree on disk (no silent rm -rf on unforced delete).
        state.importFails = false;
        yield* reconciler.deleteThread(threadId);
        expect(state.imported).toEqual([threadId]);
        expect(state.removedVolumes.length).toBe(5);
        expect((yield* store.get(threadId))?.actualState).toBe("deleted");
        expect(yield* fs.exists(wtDir)).toBe(true);
      }).pipe(Effect.provide(Layer.mergeAll(layer, NodeServices.layer)));
    },
  );

  it.effect(
    "reconcilePending never overwrites a newer desired_state written to another thread while an earlier row blocks",
    () => {
      const { state, layer } = makeHarness();
      const threadA = ThreadId.make("t-reconcile-a");
      const threadB = ThreadId.make("t-reconcile-b");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        for (const [id, wt] of [
          [threadA, "/repo/wt-a"],
          [threadB, "/repo/wt-b"],
        ] as const) {
          yield* reconciler.registerContainerThread({
            threadId: id,
            projectId: ProjectId.make("p-1"),
            projectRootPath: "/repo/main",
            worktreePath: wt,
          });
          yield* reconciler.ensureRunning(id);
          // Simulate pending stops recorded prior to restart.
          yield* store.setDesiredState(id, "stopped", "2026-01-01T00:00:00.000Z");
        }

        const cidA = (yield* store.get(threadA))!.containerId!;
        const stopStartedA = yield* Deferred.make<void>();
        const stopGateA = yield* Deferred.make<void>();
        state.stopStartedByContainer.set(cidA, stopStartedA);
        state.stopGateByContainer.set(cidA, stopGateA);

        const reconcileFiber = yield* Effect.forkChild(reconciler.reconcilePending());
        yield* Deferred.await(stopStartedA);

        // User changes threadB back to desired_state=running while reconcilePending is blocked on threadA.
        yield* store.setDesiredState(threadB, "running", "2026-01-01T00:01:00.000Z");

        yield* Deferred.succeed(stopGateA, undefined);
        yield* Fiber.join(reconcileFiber);

        expect((yield* store.get(threadA))?.actualState).toBe("stopped");
        // ThreadB MUST remain running (reconcilePending must NOT overwrite it with its stale snapshot).
        expect((yield* store.get(threadB))?.desiredState).toBe("running");
        expect((yield* store.get(threadB))?.actualState).toBe("running");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "commits Stop immediately, preempts in-flight start, and leaves pending state when preemption stop fails",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-preempt");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;
        state.createStarted = yield* Deferred.make<void>();
        state.createGate = yield* Deferred.make<void>();

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-preempt",
        });

        const startFiber = yield* Effect.forkChild(Effect.exit(reconciler.ensureRunning(threadId)));
        yield* Deferred.await(state.createStarted);

        // Docker stop fails during preemption: actualState MUST NOT falsely become stopped.
        state.stopFails = true;
        const stopFiber = yield* Effect.forkChild(reconciler.stopForSettle(threadId));
        yield* Effect.yieldNow;
        expect((yield* store.get(threadId))?.desiredState).toBe("stopped");

        yield* Deferred.succeed(state.createGate, undefined);
        const startExit = yield* Fiber.join(startFiber);
        yield* Fiber.join(stopFiber);
        expect(Exit.isFailure(startExit)).toBe(true);
        const afterFailedStop = yield* store.get(threadId);
        expect(afterFailedStop?.desiredState).toBe("stopped");
        expect(afterFailedStop?.actualState).not.toBe("stopped");

        // Once Docker recovers, reconcilePending completes the stop cleanly.
        state.stopFails = false;
        yield* reconciler.reconcilePending();
        expect((yield* store.get(threadId))?.actualState).toBe("stopped");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "retains containerId and retries cleanup via reconcilePending after Docker failures",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-cleanup-retry");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-retry",
        });
        const handle = yield* reconciler.ensureRunning(threadId);

        state.engineUnavailable = true;
        yield* reconciler.archiveThread(threadId);
        const stuck = yield* store.get(threadId);
        expect(stuck?.desiredState).toBe("absent");
        expect(stuck?.actualState).not.toBe("absent");
        expect(stuck?.containerId).toBe(handle.record.containerId);

        state.engineUnavailable = false;
        yield* reconciler.reconcilePending();
        const recovered = yield* store.get(threadId);
        expect(recovered?.actualState).toBe("absent");
        expect(recovered?.containerId).toBeNull();
        expect(state.removedContainers).toContain(handle.record.containerId);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "aborts non-forced delete before git inspection or volume removal if stopping the container fails",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-stop-fail-del");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-stop-fail",
        });
        yield* reconciler.ensureRunning(threadId);

        state.stopFails = true;
        state.unimportedCommits = 2;
        const exit = yield* Effect.exit(reconciler.deleteThread(threadId));
        expect(Exit.isFailure(exit)).toBe(true);
        // Must NEVER inspect gitdir, import commits, or purge volumes while original container may still run.
        expect(state.inspectContainersCreated).toEqual([]);
        expect(state.imported).toEqual([]);
        expect(state.removedVolumes).toEqual([]);
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");
        expect((yield* store.get(threadId))?.actualState).not.toBe("deleted");

        // Once stop succeeds, reconcilePending finishes safe inspect + import + purge.
        state.stopFails = false;
        yield* reconciler.reconcilePending();
        expect(state.inspectContainersCreated.length).toBe(1);
        expect(state.imported).toEqual([threadId]);
        expect(state.removedVolumes.length).toBe(5);
        expect((yield* store.get(threadId))?.actualState).toBe("deleted");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "enforces terminal deletion atomically so a stale concurrent ensureRunning cannot overwrite desired_state=deleted",
    () => {
      const { layer } = makeHarness();
      const threadId = ThreadId.make("t-atomic-del");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-atomic-del",
        });
        // Commit delete intent, then simulate a stale concurrent caller attempting setDesiredState("running").
        yield* store.setDesiredState(threadId, "deleted", "2026-01-01T00:00:00.000Z");
        const overwrote = yield* store.setDesiredState(
          threadId,
          "running",
          "2026-01-01T00:00:01.000Z",
        );
        expect(overwrote).toBe(false);
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");

        const startExit = yield* Effect.exit(reconciler.ensureRunning(threadId));
        expect(Exit.isFailure(startExit)).toBe(true);
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "ContainerStore SQLite layer atomically refuses non-deleted transitions and upsert overwrites after desired_state=deleted",
    () => {
      const sqliteStoreLayer = ContainerStore.layer.pipe(
        Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory)),
      );
      const threadId = ThreadId.make("t-sqlite-atomic-del");
      const baseRecord: ContainerRecord = {
        threadId,
        projectId: ProjectId.make("p-1"),
        executionTarget: "container",
        workspaceMode: "bind_worktree",
        worktreePath: "/repo/wt-sqlite-del",
        projectRootPath: "/repo/main",
        containerId: "cid-1",
        engineId: "engine-1",
        image: "buildpack-deps:noble-scm",
        toolsVolume: "noli-tools-1",
        gitdirVolume: "noli-gitdir-1",
        homeVolume: "noli-home-1",
        baseRef: "refs/noli/bases/t",
        baseCommit: "a".repeat(40),
        generation: 1,
        revision: 1,
        desiredRevision: 1,
        configDigest: null,
        forceDelete: false,
        deleteBlockedReason: null,
        worktreeRemovedAt: null,
        desiredState: "running",
        actualState: "running",
        taintReason: null,
        lastError: null,
        createdAt: "2026-01-01T00:00:00.000Z",
        updatedAt: "2026-01-01T00:00:00.000Z",
      };
      return Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        yield* store.upsert(baseRecord);

        expect(yield* store.setDesiredState(threadId, "deleted", "2026-01-01T00:00:01.000Z")).toBe(
          true,
        );
        // Stale concurrent caller attempting to revert deleted -> running must be rejected in SQL.
        expect(yield* store.setDesiredState(threadId, "running", "2026-01-01T00:00:02.000Z")).toBe(
          false,
        );
        expect(yield* store.setDesiredState(threadId, "stopped", "2026-01-01T00:00:02.000Z")).toBe(
          false,
        );
        // Mark actual_state = deleted: F5 guard stays armed until worktree_removed_at is confirmed,
        // and SQL rejects stale upsert attempts on a deleted row.
        yield* store.updateState(threadId, {
          actualState: "deleted",
          updatedAt: "2026-01-01T00:00:03.000Z",
        });
        expect(store.confinedWorktreeRoots().size).toBe(1);
        const upsertResult = yield* store.upsert({
          ...baseRecord,
          desiredState: "running",
          actualState: "running",
        });
        expect(upsertResult).toBe(false);
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");
        expect((yield* store.get(threadId))?.actualState).toBe("deleted");
        yield* store.markWorktreeRemoved(threadId, "2026-01-01T00:00:04.000Z");
        expect(store.confinedWorktreeRoots().size).toBe(0);
      }).pipe(Effect.scoped, Effect.provide(sqliteStoreLayer));
    },
  );

  it.effect(
    "ContainerGit.importCommits fetches only into staging and leaves live refs untouched when atomic promotion fails",
    () => {
      const calls: Array<{ readonly command: string; readonly args: ReadonlyArray<string> }> = [];
      const headSha = "1".repeat(40);
      const prevSha = "2".repeat(40);
      const threadId = ThreadId.make("t-history-guard");
      const liveImportedRef = ContainerGit.hostImportedThreadRef(threadId);
      const liveBranchPrefix = ContainerGit.hostImportedBranchPrefix(threadId);
      const makeHandle = (stdout: string, exitCode: number) =>
        ({
          pid: 1,
          stdout: Stream.make(new TextEncoder().encode(stdout)),
          stderr: Stream.make(new TextEncoder().encode(exitCode === 0 ? "" : "lock failed")),
          exitCode: Effect.succeed(exitCode),
        }) as unknown as ChildProcessSpawner.ChildProcessHandle;

      const spawnerLayer = Layer.succeed(
        ChildProcessSpawner.ChildProcessSpawner,
        ChildProcessSpawner.make(
          Effect.fn("FakeSpawner.spawn")((cmd) =>
            Effect.sync(() => {
              if (cmd._tag !== "StandardCommand") return makeHandle("", 1);
              const args = cmd.args.map(String);
              calls.push({ command: cmd.command, args });
              // Container rev-parse HEAD or staged HEAD/branch verification -> headSha
              if (args.includes("rev-parse") && args.includes("--verify")) {
                return makeHandle(`${headSha}\n`, 0);
              }
              // Container branch list -> main
              if (args.includes("for-each-ref") && args.includes("refs/heads")) {
                return makeHandle(`main ${headSha}\n`, 0);
              }
              // Orphan staging sweep, existing history refs, and existing branch refs -> empty
              if (
                args.includes("for-each-ref") &&
                args.some(
                  (a) =>
                    a.startsWith("refs/noli/import-staging/") ||
                    a.startsWith("refs/noli/thread-history/") ||
                    a.startsWith("refs/noli/thread-branches/"),
                )
              ) {
                return makeHandle("", 0);
              }
              // Host prior imported tips -> prevSha
              if (args.includes("for-each-ref")) {
                return makeHandle(`${prevSha}\n`, 0);
              }
              // Atomic promotion `update-ref --stdin -z` FAILS -> live refs must stay untouched.
              if (args.includes("update-ref")) {
                return makeHandle("", 1);
              }
              return makeHandle("", 0);
            }),
          ),
        ),
      );
      const pathsLayer = Layer.succeed(
        ContainerPaths.ContainerPaths,
        ContainerPaths.ContainerPaths.of({
          stateDir: "/tmp/noli-test-git",
          controlSocketPath: "/tmp/noli-test-git/b.sock",
          ingressSocketPath: "/tmp/noli-test-git/i.sock",
          caRootDir: "/tmp/noli-test-git/ca",
          gitPointersDir: "/tmp/noli-test-git/gp",
          identitiesDir: "/tmp/noli-test-git/id",
          caDirFor: (id) => `/tmp/noli-test-git/ca/${id}`,
          gitPointerPathFor: (id) => `/tmp/noli-test-git/gp/${id}.gitfile`,
          passwdPathFor: (id) => `/tmp/noli-test-git/id/${id}.passwd`,
          groupPathFor: (id) => `/tmp/noli-test-git/id/${id}.group`,
        }),
      );
      const gitTestLayer = ContainerGit.layer.pipe(
        Layer.provide(Layer.mergeAll(spawnerLayer, pathsLayer)),
      );

      return Effect.gen(function* () {
        const containerGit = yield* ContainerGit.ContainerGit;
        const exit = yield* Effect.exit(
          containerGit.importCommits({
            threadId,
            projectRootPath: "/repo/main",
            brokerBin: "/usr/local/bin/noli-container-broker",
            controlSocketPath: "/tmp/noli-test-git/b.sock",
            containerUser: "1000:1000",
          }),
        );
        expect(Exit.isFailure(exit)).toBe(true);
        // Fetch must write ONLY into temporary staging refs, NEVER live thread/branch refs.
        const fetchCalls = calls.filter((c) => c.args.includes("fetch"));
        expect(fetchCalls).toHaveLength(1);
        const fetchArgs = fetchCalls[0]!.args;
        expect(fetchArgs.some((a) => a.includes("refs/noli/import-staging/"))).toBe(true);
        expect(fetchArgs.some((a) => a.includes(liveImportedRef))).toBe(false);
        expect(fetchArgs.some((a) => a.includes(liveBranchPrefix))).toBe(false);
        // Atomic promotion used NUL-delimited `update-ref --stdin -z` with hooks disabled.
        const promoteCall = calls.find((c) => c.args.includes("update-ref"));
        expect(promoteCall).toBeDefined();
        expect(promoteCall!.args).toContain("-z");
        expect(promoteCall!.args).toContain("core.hooksPath=/dev/null");
        expect(promoteCall!.args).toContain("hook.reference-transaction.enabled=false");
        const brokerCalls = calls.filter((c) => c.command.includes("noli-container-broker"));
        expect(brokerCalls.length).toBeGreaterThan(0);
        for (const call of brokerCalls) {
          const wdIdx = call.args.indexOf("--workdir");
          expect(wdIdx).toBeGreaterThanOrEqual(0);
          expect(call.args[wdIdx + 1]).toBe("/tmp");
        }
      }).pipe(Effect.provide(gitTestLayer));
    },
  );

  it.effect(
    "fails with ContainerEngineUnavailable without falling back when Docker is down",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-down");
      state.engineUnavailable = true;
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-down",
        });
        const exit = yield* Effect.exit(reconciler.ensureRunning(threadId));
        expect(Exit.isFailure(exit)).toBe(true);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "issues opaque force-delete confirmations bound to cascade/revision and refuses unavailable previews or active runs",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-confirm");
      state.unimportedCommits = 2;
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-confirm"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-confirm",
        });
        yield* reconciler.ensureRunning(threadId);

        const preview = yield* reconciler.previewThreadDeletion({
          threadId,
          cascadeIds: [],
          titlesById: new Map([[threadId, "Confirm Thread"]]),
          machineLabel: "test-box",
        });
        expect(preview.totalUnimportedCommits).toBe(2);
        expect(preview.unavailableCount).toBe(0);
        expect(preview.confirmation).not.toBeNull();

        // Active run must fail validation.
        const activeRunExit = yield* Effect.exit(
          reconciler.validateDeleteConfirmation({
            scope: "thread",
            targetId: threadId,
            affectedThreadIds: [threadId],
            confirmation: preview.confirmation ?? undefined,
            activeRunThreadIds: new Set([threadId]),
          }),
        );
        expect(Exit.isFailure(activeRunExit)).toBe(true);

        // Matching cascade + revision succeeds.
        yield* reconciler.validateDeleteConfirmation({
          scope: "thread",
          targetId: threadId,
          affectedThreadIds: [threadId],
          confirmation: preview.confirmation ?? undefined,
          activeRunThreadIds: new Set(),
        });

        // Stale revision fails validation.
        const cur = state.records.get(threadId)!;
        state.records.set(threadId, { ...cur, revision: cur.revision + 1 });
        const staleExit = yield* Effect.exit(
          reconciler.validateDeleteConfirmation({
            scope: "thread",
            targetId: threadId,
            affectedThreadIds: [threadId],
            confirmation: preview.confirmation ?? undefined,
            activeRunThreadIds: new Set(),
          }),
        );
        expect(Exit.isFailure(staleExit)).toBe(true);

        // Unavailable engine omits confirmation entirely.
        state.engineUnavailable = true;
        const unavailablePreview = yield* reconciler.previewThreadDeletion({
          threadId,
          cascadeIds: [],
          titlesById: new Map([[threadId, "Confirm Thread"]]),
          machineLabel: "test-box",
        });
        expect(unavailablePreview.unavailableCount).toBe(1);
        expect(unavailablePreview.confirmation).toBeNull();
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "projects delete_pending_import when auto-import fails and discards cleanly via importAndPurgeDeleted",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-pending-import");
      state.unimportedCommits = 1;
      state.importFails = true;
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-del"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-del",
        });
        yield* reconciler.ensureRunning(threadId);
        const delExit = yield* Effect.exit(reconciler.deleteThread(threadId));
        expect(Exit.isFailure(delExit)).toBe(true);
        expect(state.records.get(threadId)?.actualState).toBe("delete_pending_import");

        const pending = yield* reconciler.listPendingCleanups();
        expect(pending.entries.map((entry) => entry.threadId)).toEqual([threadId]);

        // Omitting confirmation must fail with ContainerDeleteConfirmationStaleError.
        const missingConfirmExit = yield* Effect.exit(
          reconciler.importAndPurgeDeleted({
            commandId: CommandId.make("cmd:discard-del-missing"),
            threadId,
            mode: "discard",
          }),
        );
        expect(Exit.isFailure(missingConfirmExit)).toBe(true);
        if (Exit.isFailure(missingConfirmExit)) {
          expect(Cause.squash(missingConfirmExit.cause)).toBeInstanceOf(
            ContainerDeleteConfirmationStaleError,
          );
        }

        // Preview first, then pass opaque server-issued confirmation token.
        const preview = yield* reconciler.previewThreadDeletion({
          threadId,
          cascadeIds: [],
          titlesById: new Map([[threadId, "Pending Import Thread"]]),
          machineLabel: "test-box",
        });
        expect(preview.confirmation).not.toBeNull();

        yield* reconciler.importAndPurgeDeleted({
          commandId: CommandId.make("cmd:discard-del"),
          threadId,
          mode: "discard",
          confirmation: preview.confirmation!,
        });
        // Rule #1: forceDelete is durably persisted BEFORE acceptance returns.
        expect(state.records.get(threadId)?.forceDelete).toBe(true);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "rebuilds container immediately when a thread-scoped folder grant is revoked (Addendum #5)",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-revoke-folder");
      const grantId = "grant-folder-1";
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-folder"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-folder",
        });
        yield* reconciler.ensureRunning(threadId);
        const beforeGen = state.records.get(threadId)!.generation;
        state.grants.set(grantId, {
          id: grantId,
          scope: "thread",
          threadId,
          projectId: ProjectId.make("p-folder"),
          kind: "folder",
          target: "/srv/fixtures",
          mode: "ro",
          createdAt: "2026-12-01T00:00:00.000Z",
          revokedAt: null,
        });

        const rebuilt = yield* Deferred.make<void>();
        state.createStarted = rebuilt;
        const accepted = yield* reconciler.requestRevokeGrant({
          commandId: CommandId.make("cmd:revoke-folder"),
          threadId,
          grantId,
        });
        expect(accepted.commandId).toBe("cmd:revoke-folder");
        yield* Deferred.await(rebuilt);
        expect(state.grants.get(grantId)?.revokedAt).not.toBeNull();
        expect(state.records.get(threadId)?.generation).toBeGreaterThanOrEqual(beforeGen);
        expect(reconciler.recentOperations(threadId).length).toBeLessThanOrEqual(
          ContainerReconciler.RECENT_OPERATIONS_MAX,
        );
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "preserves F5 worktree guard across deletion until worktree_removed_at, F7 runtime resource mirror, and F14 grant upsert",
    () =>
      Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        const sql = yield* SqlClient.SqlClient;
        const threadId = ThreadId.make("t-sql-m2");
        const projectId = ProjectId.make("p-sql-m2");
        const wtPath = "/tmp/noli-f5-guarded-worktree";

        yield* store.upsert({
          threadId,
          projectId,
          executionTarget: "container",
          workspaceMode: "bind_worktree",
          worktreePath: wtPath,
          projectRootPath: "/tmp/noli-f5-repo",
          containerId: "cid-f5",
          engineId: "eng-1",
          image: "buildpack-deps:noble-scm",
          toolsVolume: null,
          gitdirVolume: null,
          homeVolume: null,
          baseRef: null,
          baseCommit: null,
          generation: 1,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "deleted",
          actualState: "deleted",
          taintReason: null,
          lastError: null,
          createdAt: "2025-01-01T00:00:00.000Z",
          updatedAt: "2025-01-01T00:00:00.000Z",
        });

        // F5: deleted row without worktree_removed_at remains guarded and unpruned.
        expect(isInsideConfinedWorktree(`${wtPath}/src`)).toBe(true);
        yield* store.pruneOldDeleted("2026-01-01T00:00:00.000Z");
        expect(yield* store.get(threadId)).not.toBeNull();

        yield* store.markWorktreeRemoved(threadId, "2026-01-01T00:00:00.000Z");
        expect(isInsideConfinedWorktree(`${wtPath}/src`)).toBe(false);
        yield* store.pruneOldDeleted("2026-01-02T00:00:00.000Z");
        expect(yield* store.get(threadId)).toBeNull();

        // F7: runtime resources register and query in O(1) by both name and dockerId.
        yield* store.registerRuntimeResource({
          engineId: "eng-1",
          kind: "container",
          name: "noli-ctr-test-g1",
          role: "thread-container",
          threadId,
          dockerId: null,
          createdAt: "2026-12-01T00:00:00.000Z",
        });
        expect(store.isRuntimeResource("eng-1", "container", "noli-ctr-test-g1")).toBe(true);
        yield* store.setRuntimeResourceDockerId({
          engineId: "eng-1",
          kind: "container",
          name: "noli-ctr-test-g1",
          dockerId: "sha256-container-id",
        });
        expect(store.isRuntimeResource("eng-1", "container", "sha256-container-id")).toBe(true);

        // F14: upserting active grant preserves original row ID instead of INSERT OR REPLACE.
        yield* store.insertGrant({
          id: "grant-original",
          scope: "thread",
          threadId,
          projectId,
          kind: "site",
          target: "docs.rs",
          mode: null,
          createdAt: "2026-12-01T00:00:00.000Z",
          revokedAt: null,
        });
        yield* store.insertGrant({
          id: "grant-duplicate-attempt",
          scope: "thread",
          threadId,
          projectId,
          kind: "site",
          target: "docs.rs",
          mode: null,
          createdAt: "2026-12-01T00:01:00.000Z",
          revokedAt: null,
        });
        const active = yield* store.listActiveThreadGrants(threadId, "site");
        expect(active).toHaveLength(1);
        expect(active[0]?.id).toBe("grant-original");
        const countRows = yield* sql<{ readonly c: number }>`
          SELECT COUNT(*) AS c FROM container_grants WHERE thread_id = ${threadId}
        `;
        expect(countRows[0]?.c).toBe(1);
      }).pipe(
        Effect.provide(
          ContainerStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
        ),
      ),
  );

  it("changes tools volume digest when layout version or executable modes change (F15)", () => {
    const a = ContainerToolsVolume.computeToolsVolumeDigest({
      claudeSha: "a".repeat(64),
      bridgeSha: "b".repeat(64),
      bridgeModeOctal: "0000755",
      claudeModeOctal: "0000755",
    });
    const b = ContainerToolsVolume.computeToolsVolumeDigest({
      claudeSha: "a".repeat(64),
      bridgeSha: "b".repeat(64),
      bridgeModeOctal: ContainerToolsVolume.CONTAINER_BRIDGE_MODE_OCTAL,
      claudeModeOctal: ContainerToolsVolume.CONTAINER_CLAUDE_MODE_OCTAL,
    });
    expect(a).not.toBe(b);
    expect(ContainerToolsVolume.CONTAINER_BRIDGE_MODE_OCTAL).toBe("0000711");
  });

  it.effect(
    "recreates a stopped container on next start after a machine or project shared folder is revoked",
    () => {
      const { state, layer } = makeHarness({
        settingsOverrides: {
          containerPolicy: {
            sharedFolders: [{ path: "/srv/shared-data", mode: "ro" }],
          },
        },
      });
      const threadId = ThreadId.make("t-config-digest");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const settings = yield* ServerSettings.ServerSettingsService;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-digest"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-digest",
        });
        yield* reconciler.ensureRunning(threadId);
        expect(state.createCalls).toBe(1);
        const firstDigest = state.records.get(threadId)?.configDigest;
        expect(firstDigest).not.toBeNull();

        yield* reconciler.stopForSettle(threadId);
        expect(state.records.get(threadId)?.actualState).toBe("stopped");

        // Revoke machine shared folder while container is stopped.
        yield* settings.updateContainerPolicy((current) => ({
          ...current,
          sharedFolders: [],
        }));

        // Next start detects persisted configDigest drift and recreates container cleanly.
        yield* reconciler.ensureRunning(threadId);
        expect(state.createCalls).toBe(2);
        expect(state.records.get(threadId)?.generation).toBe(2);
        expect(state.records.get(threadId)?.configDigest).not.toBe(firstDigest);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "deduplicates repeated commandId operations and surfaces failed egress revocation honestly",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-idempotent-egress");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-idemp"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-idemp",
        });
        yield* reconciler.ensureRunning(threadId);
        expect(state.createCalls).toBe(1);

        // Gate mutations on the initial snapshot arriving so PubSub subscription is active first.
        const cmdRebuild = CommandId.make("cmd:reb-1");
        const rebuildSubscribed = yield* Deferred.make<void>();
        const settledFib = yield* reconciler.subscribeState(threadId).pipe(
          Stream.tap((ev) =>
            ev.type === "snapshot" ? Deferred.succeed(rebuildSubscribed, undefined) : Effect.void,
          ),
          Stream.filter(
            (ev): ev is Extract<typeof ev, { readonly type: "update" }> =>
              ev.type === "update" &&
              (ev.settledOperations?.some((op) => op.commandId === cmdRebuild) ?? false),
          ),
          Stream.map((ev) => ev.settledOperations!.find((op) => op.commandId === cmdRebuild)!),
          Stream.runHead,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Deferred.await(rebuildSubscribed);
        yield* reconciler.requestRebuild({ commandId: cmdRebuild, threadId, clearHome: true });
        // Repeated commandId must be deduplicated without running rebuild a second time.
        yield* reconciler.requestRebuild({ commandId: cmdRebuild, threadId, clearHome: true });
        const settledRebuild = Option.getOrThrow(yield* Fiber.join(settledFib));
        expect(settledRebuild.status).toBe("succeeded");
        expect(state.createCalls).toBe(2);

        // Grant site and test failed broker revocation surfaces status: "failed".
        const grantId = "grant-site-revoke-fail";
        state.grants.set(grantId, {
          id: grantId,
          scope: "thread",
          threadId,
          projectId: ProjectId.make("p-idemp"),
          kind: "site",
          target: "example.com",
          mode: null,
          createdAt: "2026-12-01T00:00:00.000Z",
          revokedAt: null,
        });
        state.updatePolicyFails = true;
        const cmdRevoke = CommandId.make("cmd:revoke-fail-1");
        const revokeSubscribed = yield* Deferred.make<void>();
        const failFib = yield* reconciler.subscribeState(threadId).pipe(
          Stream.tap((ev) =>
            ev.type === "snapshot" ? Deferred.succeed(revokeSubscribed, undefined) : Effect.void,
          ),
          Stream.filter(
            (ev): ev is Extract<typeof ev, { readonly type: "update" }> =>
              ev.type === "update" &&
              (ev.settledOperations?.some((op) => op.commandId === cmdRevoke) ?? false),
          ),
          Stream.map((ev) => ev.settledOperations!.find((op) => op.commandId === cmdRevoke)!),
          Stream.runHead,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* Deferred.await(revokeSubscribed);
        yield* reconciler.requestRevokeGrant({ commandId: cmdRevoke, threadId, grantId });
        const settledRevoke = Option.getOrThrow(yield* Fiber.join(failFib));
        expect(settledRevoke.status).toBe("failed");
        expect(settledRevoke.error).toContain("broker policy socket disconnected");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "refuses inspect and destructive delete when connected Docker engine_id does not match, and rejects wrong project scope on child revalidation",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-engine-mismatch");
      const projectId = ProjectId.make("p-engine");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId,
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-engine",
        });
        yield* reconciler.ensureRunning(threadId);
        expect(state.records.get(threadId)?.engineId).toBe("engine-1");

        const projectPreview = yield* reconciler.previewProjectDeletion({
          projectId,
          titlesById: new Map([[threadId, "Engine Thread"]]),
          machineLabel: "test-box",
        });
        expect(projectPreview.confirmation).not.toBeNull();
        // Wrong projectId on revalidateChildForceDelete must fail with ContainerDeleteConfirmationStaleError.
        const wrongProjectExit = yield* Effect.exit(
          reconciler.revalidateChildForceDelete({
            projectId: ProjectId.make("p-other"),
            threadId,
            confirmation: projectPreview.confirmation!,
            hasActiveRun: false,
          }),
        );
        expect(Exit.isFailure(wrongProjectExit)).toBe(true);
        if (Exit.isFailure(wrongProjectExit)) {
          expect(Cause.squash(wrongProjectExit.cause)).toBeInstanceOf(
            ContainerDeleteConfirmationStaleError,
          );
        }

        // Switch connected Docker engine to a different engine_id.
        state.connectedEngineId = "engine-2";
        const previewMismatch = yield* reconciler.previewThreadDeletion({
          threadId,
          cascadeIds: [],
          titlesById: new Map([[threadId, "Engine Thread"]]),
          machineLabel: "test-box",
        });
        expect(previewMismatch.unavailableCount).toBe(1);
        expect(previewMismatch.confirmation).toBeNull();

        const delExit = yield* Effect.exit(reconciler.deleteThread(threadId, { force: true }));
        expect(Exit.isFailure(delExit)).toBe(true);
        expect(state.records.get(threadId)?.actualState).not.toBe("deleted");
        expect(state.removedVolumes).toEqual([]);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "keeps guard armed when launch-abort container removal fails and retries cleanly once abort succeeds",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-abort-launch");
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-abort-test-" }),
        );
        const repoDir = pathSvc.join(tmpRoot, "repo");
        const wtDir1 = pathSvc.join(tmpRoot, "wt-1");
        const wtDir2 = pathSvc.join(tmpRoot, "wt-2");
        yield* fs.makeDirectory(repoDir, { recursive: true });
        yield* fs.makeDirectory(wtDir1, { recursive: true });
        yield* fs.makeDirectory(wtDir2, { recursive: true });

        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.bindWorktree({
          threadId,
          projectId: ProjectId.make("p-abort"),
          projectRootPath: repoDir,
          worktreePath: wtDir1,
        });
        yield* reconciler.ensureRunning(threadId);

        // If container removal fails, worktree must NOT be deleted and binding stays guarded.
        state.removeContainerFails = true;
        const failedAbort = yield* Effect.exit(
          reconciler.abortLaunchWorktree({
            threadId,
            worktreePath: wtDir1,
            projectRootPath: repoDir,
          }),
        );
        expect(Exit.isFailure(failedAbort)).toBe(true);
        expect(yield* fs.exists(wtDir1)).toBe(true);
        expect(state.records.get(threadId)?.worktreeRemovedAt).toBeNull();
        expect(state.records.get(threadId)?.desiredState).not.toBe("deleted");

        // Once container removal succeeds, abort removes worktree and resets placeholder without tombstoning.
        state.removeContainerFails = false;
        yield* reconciler.abortLaunchWorktree({
          threadId,
          worktreePath: wtDir1,
          projectRootPath: repoDir,
        });
        expect(yield* fs.exists(wtDir1)).toBe(false);
        expect(state.records.get(threadId)?.worktreePath).toBeNull();
        expect(state.records.get(threadId)?.desiredState).not.toBe("deleted");

        // Retry binds fresh worktree cleanly.
        const rebound = yield* reconciler.bindWorktree({
          threadId,
          projectId: ProjectId.make("p-abort"),
          projectRootPath: repoDir,
          worktreePath: wtDir2,
        });
        expect(rebound.worktreePath).toBe(wtDir2);
      }).pipe(Effect.provide(Layer.mergeAll(layer, NodeServices.layer)));
    },
  );

  it.effect(
    "folds legacy M1 scope='project' grants into containerPolicy on reconcilePending and prefers 'ro' over 'rw' in migration 011",
    () => {
      const { state, layer } = makeHarness();
      const projectId = ProjectId.make("p-m1-fold");
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const settings = yield* ServerSettings.ServerSettingsService;
        state.grants.set("legacy-proj-site", {
          id: "legacy-proj-site",
          scope: "project",
          threadId: null,
          projectId,
          kind: "site",
          target: "docs.rs",
          mode: null,
          createdAt: "2026-10-01T00:00:00.000Z",
          revokedAt: null,
        });
        yield* reconciler.reconcilePending();
        const updated = yield* settings.getSettings;
        expect(updated.containerPolicy.projects[projectId]?.allowedSites).toContain("docs.rs");
        expect(state.grants.get("legacy-proj-site")?.revokedAt).not.toBeNull();

        // Verify SQLite migration 011 prefers least-privilege mode='ro' over 'rw' when deduplicating.
        const sqlLayer = NodeSqliteClient.layer({ filename: ":memory:" });
        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* migration010;
          yield* sql`
            INSERT INTO container_grants (id, scope, thread_id, project_id, kind, target, mode, created_at)
            VALUES
              ('g-rw', 'thread', 't-mig', 'p-mig', 'folder', '/srv/docs', 'rw', '2026-01-01T00:00:00.000Z'),
              ('g-ro', 'thread', 't-mig', 'p-mig', 'folder', '/srv/docs', 'ro', '2026-01-01T00:01:00.000Z')
          `;
          yield* migration011;
          const active = yield* sql<{ readonly id: string; readonly mode: string }>`
            SELECT id, mode FROM container_grants WHERE thread_id = 't-mig' AND revoked_at IS NULL
          `;
          expect(active).toEqual([{ id: "g-ro", mode: "ro" }]);
        }).pipe(Effect.provide(sqlLayer));
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "retries transient forced worktree removal on reconcilePending and releases ENOENT M1 deleted guards",
    () => {
      const { state, layer } = makeHarness();
      const threadForced = ThreadId.make("t-forced-retry");
      const threadMissing = ThreadId.make("t-m1-enoent");
      return Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-f5-retry-" }),
        );
        const repoDir = pathSvc.join(tmpRoot, "repo");
        const wtForced = pathSvc.join(tmpRoot, "wt-forced");
        const wtGone = pathSvc.join(tmpRoot, "wt-already-gone");
        yield* fs.makeDirectory(repoDir, { recursive: true });
        yield* fs.makeDirectory(wtForced, { recursive: true });

        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId: threadForced,
          projectId: ProjectId.make("p-f5"),
          projectRootPath: repoDir,
          worktreePath: wtForced,
        });
        yield* reconciler.ensureRunning(threadForced);

        // Simulate container still seen on first verification so worktree removal is deferred
        // while containerId stays populated so retries still verify container absence.
        state.verifyAbsent = false;
        yield* reconciler.deleteThread(threadForced, { force: true });
        expect(state.records.get(threadForced)?.actualState).toBe("deleted");
        expect(state.records.get(threadForced)?.worktreeRemovedAt).toBeNull();
        expect(state.records.get(threadForced)?.containerId).not.toBeNull();
        expect(yield* fs.exists(wtForced)).toBe(true);

        // Seed a legacy M1 deleted row whose directory is already ENOENT on disk.
        state.records.set(threadMissing, {
          ...state.records.get(threadForced)!,
          threadId: threadMissing,
          worktreePath: wtGone,
          forceDelete: false,
          worktreeRemovedAt: null,
          desiredState: "deleted",
          actualState: "deleted",
        });

        // While verifyAbsent is still false, retry MUST keep wtForced intact and retain containerId,
        // while still releasing the already-absent wtGone guard.
        yield* reconciler.reconcilePending();
        expect(yield* fs.exists(wtForced)).toBe(true);
        expect(state.records.get(threadForced)?.worktreeRemovedAt).toBeNull();
        expect(state.records.get(threadForced)?.containerId).not.toBeNull();
        expect(state.records.get(threadMissing)?.worktreeRemovedAt).not.toBeNull();
        expect(state.records.get(threadMissing)?.containerId).toBeNull();

        // Once engine confirms container absent, reconcilePending removes wtForced and clears containerId.
        state.verifyAbsent = true;
        yield* reconciler.reconcilePending();
        expect(yield* fs.exists(wtForced)).toBe(false);
        expect(state.records.get(threadForced)?.worktreeRemovedAt).not.toBeNull();
        expect(state.records.get(threadForced)?.containerId).toBeNull();
      }).pipe(Effect.provide(Layer.mergeAll(layer, NodeServices.layer)));
    },
  );

  it.effect(
    "marks leftover pending container_operations rows as failed on ContainerStore startup",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* migration010;
        yield* migration011;
        yield* migration012;
        const threadId = ThreadId.make("t-op-restart");
        const pendingCmd = CommandId.make("cmd-pending-before-restart");
        const settledCmd = CommandId.make("cmd-settled-before-restart");
        const sqlLayer = Layer.succeed(SqlClient.SqlClient, sql);

        yield* Effect.gen(function* () {
          const store = yield* ContainerStore.ContainerStore;
          const pendingReceipt = yield* store.recordOperationIfAbsent({
            commandId: pendingCmd,
            threadId,
            kind: "rebuild",
            updatedAt: "2026-12-01T00:00:00.000Z",
          });
          expect(pendingReceipt.inserted).toBe(true);
          expect(pendingReceipt.record.status).toBe("pending");
          yield* store.recordOperationIfAbsent({
            commandId: settledCmd,
            threadId,
            kind: "restart",
            updatedAt: "2026-12-01T00:00:01.000Z",
          });
          yield* store.settleOperation({
            commandId: settledCmd,
            threadId,
            status: "succeeded",
            updatedAt: "2026-12-01T00:00:02.000Z",
            retentionCutoffIso: "2026-11-30T00:00:00.000Z",
            maxSettledPerThread: 256,
          });
        }).pipe(Effect.provide(Layer.fresh(ContainerStore.layer).pipe(Layer.provide(sqlLayer))));

        // Simulate server restart by constructing a fresh ContainerStore over the same database.
        yield* Effect.gen(function* () {
          const store = yield* ContainerStore.ContainerStore;
          const orphaned = yield* store.getOperation(pendingCmd);
          expect(orphaned?.status).toBe("failed");
          expect(orphaned?.error).toBe("Interrupted by server restart.");
          const preserved = yield* store.getOperation(settledCmd);
          expect(preserved?.status).toBe("succeeded");
        }).pipe(Effect.provide(Layer.fresh(ContainerStore.layer).pipe(Layer.provide(sqlLayer))));
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect(
    "validates folder paths BEFORE mutating containerPolicy or settling approval, and runs Docker rebuild asynchronously",
    () => {
      const threadId = ThreadId.make("t-approval-flow");
      const projectId = ProjectId.make("p-approval");
      const forbiddenReqId = RuntimeRequestId.make("req:forbidden-folder");
      const validReqId = RuntimeRequestId.make("req:valid-folder");
      const overlapReqId = RuntimeRequestId.make("req:overlap-folder");
      const now = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");

      const pendingRequests = new Map<
        RuntimeRequestId,
        {
          readonly request: OrchestrationV2RuntimeRequest;
          readonly node: OrchestrationV2ExecutionNode;
          readonly item: OrchestrationV2TurnItem;
        }
      >();
      const addPendingFolder = (requestId: RuntimeRequestId, folderPath: string) => {
        const nodeId = NodeId.make(`node:${requestId}`);
        pendingRequests.set(requestId, {
          request: {
            id: requestId,
            nodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "container",
            status: "pending",
            responseCapability: { type: "server" },
            createdAt: now,
            resolvedAt: null,
          },
          node: {
            id: nodeId,
            threadId,
            runId: null,
            parentNodeId: null,
            rootNodeId: nodeId,
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
          item: {
            id: TurnItemId.make(`item:${requestId}`),
            threadId,
            runId: null,
            nodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            status: "waiting",
            title: "Container folder",
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "approval_request",
            requestId,
            requestKind: "container",
            container: {
              _tag: "folder",
              path: folderPath,
              requestedMode: "ro",
              answers: ["allowRo", "allowProject", "decline"],
            },
          },
        });
      };
      addPendingFolder(forbiddenReqId, "/tmp/noli-test-profile/.ssh");
      addPendingFolder(validReqId, "/srv/allowed-fixtures");
      addPendingFolder(overlapReqId, "/srv/allowed-fixtures/sub");

      const settledRequestIds: Array<RuntimeRequestId> = [];
      const mockProjectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
        getRuntimeResponseContext: (_tid: ThreadId, rid: RuntimeRequestId) =>
          Effect.succeed(pendingRequests.get(rid) ?? {}),
        getRuntimeRequest: (_tid: ThreadId, rid: RuntimeRequestId) =>
          Effect.succeed(pendingRequests.get(rid)?.request),
        getThreadRecords: () => Effect.succeed({ runs: [] }),
      } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);
      const mockEventSinkLayer = Layer.succeed(EventSink.EventSinkV2, {
        write: (input: { readonly events: ReadonlyArray<unknown> }) =>
          Effect.sync(() => {
            for (const ev of input.events) {
              const typed = ev as {
                readonly type?: string;
                readonly payload?: { readonly id?: RuntimeRequestId };
              };
              if (typed.type === "runtime-request.updated" && typed.payload?.id) {
                settledRequestIds.push(typed.payload.id);
                const cur = pendingRequests.get(typed.payload.id);
                if (cur !== undefined) {
                  pendingRequests.set(typed.payload.id, {
                    ...cur,
                    request: { ...cur.request, status: "resolved", resolvedAt: now },
                  });
                }
              }
            }
            return input.events;
          }),
      } as unknown as EventSink.EventSinkV2["Service"]);
      let nextEventSeq = 1;
      const mockIdLayer = Layer.succeed(IdAllocator.IdAllocatorV2, {
        allocate: {
          event: () => Effect.sync(() => EventId.make(`evt:approval:${nextEventSeq++}`)),
        },
      } as unknown as IdAllocator.IdAllocatorV2["Service"]);

      const { state, layer } = makeHarness({
        extraLayers: Layer.mergeAll(mockProjectionLayer, mockEventSinkLayer, mockIdLayer),
      });
      state.validateFolderOverride = (folder) =>
        folder.path.includes(".ssh")
          ? Effect.fail(
              new ContainerOperationError({
                operation: "validateSharedFolder",
                detail: `Shared folder ${folder.path} overlaps credential path (.ssh) and is refused.`,
              }),
            )
          : Effect.succeed({
              source: folder.path,
              target: "/noli/mounts/allowed-fixtures",
              mode: folder.mode,
            });

      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const settings = yield* ServerSettings.ServerSettingsService;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId,
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-approval",
        });
        yield* reconciler.ensureRunning(threadId);

        // 1. Forbidden folder path fails BEFORE writing containerPolicy or settling the approval.
        const forbiddenExit = yield* Effect.exit(
          reconciler.answerApproval({
            threadId,
            requestId: forbiddenReqId,
            answer: "allowProject",
          }),
        );
        expect(Exit.isFailure(forbiddenExit)).toBe(true);
        expect(settledRequestIds).not.toContain(forbiddenReqId);
        expect((yield* settings.getSettings).containerPolicy.projects[projectId]).toBeUndefined();

        // 2. Valid folder approval settles durably & returns BEFORE Docker recreate completes (Rule #1).
        const createStarted = yield* Deferred.make<void>();
        const createGate = yield* Deferred.make<void>();
        state.createStarted = createStarted;
        state.createGate = createGate;
        yield* reconciler.answerApproval({
          threadId,
          requestId: validReqId,
          answer: "allowProject",
        });
        expect(settledRequestIds).toContain(validReqId);
        expect(
          (yield* settings.getSettings).containerPolicy.projects[projectId]?.sharedFolders,
        ).toEqual([{ path: "/srv/allowed-fixtures", mode: "ro" }]);
        // Docker recreate was dispatched asynchronously and is waiting on createGate.
        yield* Deferred.await(createStarted);
        yield* Deferred.succeed(createGate, undefined);

        // 3. Overlapping subdirectory of an already-shared folder fails BEFORE settling or writing policy.
        const overlapExit = yield* Effect.exit(
          reconciler.answerApproval({
            threadId,
            requestId: overlapReqId,
            answer: "allowProject",
          }),
        );
        expect(Exit.isFailure(overlapExit)).toBe(true);
        expect(settledRequestIds).not.toContain(overlapReqId);
        expect(
          (yield* settings.getSettings).containerPolicy.projects[projectId]?.sharedFolders,
        ).toEqual([{ path: "/srv/allowed-fixtures", mode: "ro" }]);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "rejects bidirectional shared-folder overlap with confined container worktrees (both child and parent)",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-bidir-overlap-" }),
        );
        const parentDir = pathSvc.join(tmpRoot, "worktrees");
        const confinedWt = pathSvc.join(parentDir, "thread-a");
        const childDir = pathSvc.join(confinedWt, "nested");
        const safeDir = pathSvc.join(tmpRoot, "safe-data");
        yield* fs.makeDirectory(childDir, { recursive: true });
        yield* fs.makeDirectory(safeDir, { recursive: true });

        const common = {
          platform: "linux" as const,
          homeDir: pathSvc.join(tmpRoot, "fake-home"),
          stateDir: pathSvc.join(tmpRoot, "fake-state"),
          baseDir: pathSvc.join(tmpRoot, "fake-base"),
          engineSockets: new Set<string>(),
          confinedWorktreeRoots: [confinedWt],
        };

        // Child inside confined worktree is rejected.
        const childExit = yield* Effect.exit(
          ContainerRuntime.validateSharedFoldersForContainer({
            ...common,
            folders: [{ path: childDir, mode: "ro" }],
          }),
        );
        expect(Exit.isFailure(childExit)).toBe(true);

        // Parent directory containing confined worktree is ALSO rejected (bidirectional!).
        const parentExit = yield* Effect.exit(
          ContainerRuntime.validateSharedFoldersForContainer({
            ...common,
            folders: [{ path: parentDir, mode: "ro" }],
          }),
        );
        expect(Exit.isFailure(parentExit)).toBe(true);

        // Unrelated sibling directory succeeds.
        const ok = yield* ContainerRuntime.validateSharedFoldersForContainer({
          ...common,
          folders: [{ path: safeDir, mode: "ro" }],
        });
        expect(ok).toHaveLength(1);
        expect(ok[0]?.source).toBe(safeDir);
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "rejects symlink-alias shared folder approval before settling and isolates concurrent approvals across projects",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-alias-approval-" }),
        );
        const realDir = pathSvc.join(tmpRoot, "real-data");
        const aliasLink = pathSvc.join(tmpRoot, "alias-data");
        const projectAExtra = pathSvc.join(tmpRoot, "project-a-extra");
        const otherDir = pathSvc.join(tmpRoot, "project-b-data");
        yield* fs.makeDirectory(realDir, { recursive: true });
        yield* fs.makeDirectory(projectAExtra, { recursive: true });
        yield* fs.makeDirectory(otherDir, { recursive: true });
        yield* fs.symlink(realDir, aliasLink);

        const threadA = ThreadId.make("thread-alias-a");
        const projectA = ProjectId.make("project-alias-a");
        const threadB = ThreadId.make("thread-alias-b");
        const projectB = ProjectId.make("project-alias-b");
        const aliasReqId = RuntimeRequestId.make("req:alias-real");
        const projectAReqId = RuntimeRequestId.make("req:project-a-slow");
        const projectBReqId = RuntimeRequestId.make("req:project-b-fast");
        const now = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");

        const pendingRequests = new Map<
          RuntimeRequestId,
          {
            readonly request: OrchestrationV2RuntimeRequest;
            readonly node: OrchestrationV2ExecutionNode;
            readonly item: OrchestrationV2TurnItem;
          }
        >();
        const addPendingFolder = (
          requestId: RuntimeRequestId,
          tid: ThreadId,
          folderPath: string,
        ) => {
          const nodeId = NodeId.make(`node:${requestId}`);
          pendingRequests.set(requestId, {
            request: {
              id: requestId,
              nodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "container",
              status: "pending",
              responseCapability: { type: "server" },
              createdAt: now,
              resolvedAt: null,
            },
            node: {
              id: nodeId,
              threadId: tid,
              runId: null,
              parentNodeId: null,
              rootNodeId: nodeId,
              kind: "approval_request",
              status: "waiting",
              countsForRun: false,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              runtimeRequestId: requestId,
              checkpointScopeId: null,
              startedAt: now,
              completedAt: null,
            },
            item: {
              id: TurnItemId.make(`item:${requestId}`),
              threadId: tid,
              runId: null,
              nodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status: "waiting",
              title: "Container folder",
              startedAt: now,
              completedAt: null,
              updatedAt: now,
              type: "approval_request",
              requestId,
              requestKind: "container",
              container: {
                _tag: "folder",
                path: folderPath,
                requestedMode: "rw",
                answers: ["allowRw", "allowProject", "decline"],
              },
            },
          });
        };
        addPendingFolder(aliasReqId, threadA, realDir);
        addPendingFolder(projectAReqId, threadA, projectAExtra);
        addPendingFolder(projectBReqId, threadB, otherDir);

        const settledRequestIds: Array<RuntimeRequestId> = [];
        const mockProjectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
          getRuntimeResponseContext: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid) ?? {}),
          getRuntimeRequest: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid)?.request),
          getThreadRecords: () => Effect.succeed({ runs: [] }),
        } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);
        const mockEventSinkLayer = Layer.succeed(EventSink.EventSinkV2, {
          write: (input: {
            readonly events: ReadonlyArray<unknown>;
            readonly onlyIf?: Effect.Effect<boolean>;
          }) =>
            Effect.gen(function* () {
              if (input.onlyIf !== undefined) {
                const allowed = yield* input.onlyIf;
                if (!allowed) return [];
              }
              for (const ev of input.events) {
                const typed = ev as {
                  readonly type?: string;
                  readonly payload?: { readonly id?: RuntimeRequestId };
                };
                if (typed.type === "runtime-request.updated" && typed.payload?.id) {
                  settledRequestIds.push(typed.payload.id);
                  const cur = pendingRequests.get(typed.payload.id);
                  if (cur !== undefined) {
                    pendingRequests.set(typed.payload.id, {
                      ...cur,
                      request: { ...cur.request, status: "resolved", resolvedAt: now },
                    });
                  }
                }
              }
              return input.events;
            }),
        } as unknown as EventSink.EventSinkV2["Service"]);
        let nextEventSeq = 1;
        const mockIdLayer = Layer.succeed(IdAllocator.IdAllocatorV2, {
          allocate: {
            event: () => Effect.sync(() => EventId.make(`evt:alias:${nextEventSeq++}`)),
          },
        } as unknown as IdAllocator.IdAllocatorV2["Service"]);

        const projectAValidationStarted = yield* Deferred.make<void>();
        const projectAValidationRelease = yield* Deferred.make<void>();
        const { state, layer } = makeHarness({
          extraLayers: Layer.mergeAll(mockProjectionLayer, mockEventSinkLayer, mockIdLayer),
        });
        state.validateFolderOverride = (folder) =>
          Effect.gen(function* () {
            if (folder.path.endsWith("project-a-extra")) {
              yield* Deferred.succeed(projectAValidationStarted, undefined);
              yield* Deferred.await(projectAValidationRelease);
            }
            return {
              source: folder.path,
              target: "/noli/mounts/test-alias",
              mode: folder.mode,
            };
          });

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const settings = yield* ServerSettings.ServerSettingsService;
          yield* reconciler.registerContainerThread({
            threadId: threadA,
            projectId: projectA,
            projectRootPath: "/repo/a",
            worktreePath: "/repo/wt-a",
          });
          yield* reconciler.registerContainerThread({
            threadId: threadB,
            projectId: projectB,
            projectRootPath: "/repo/b",
            worktreePath: "/repo/wt-b",
          });
          yield* reconciler.ensureRunning(threadA);
          yield* reconciler.ensureRunning(threadB);

          // 1. Existing symlink-alias policy entry rejects approval for its canonical realpath
          // before settling so rebuild never hits a duplicate-realpath failure.
          yield* settings.updateContainerPolicy((policy) => ({
            ...policy,
            projects: {
              ...policy.projects,
              [projectA]: {
                allowedSites: [],
                sharedFolders: [{ path: aliasLink, mode: "ro" }],
              },
            },
          }));
          const aliasExit = yield* Effect.exit(
            reconciler.answerApproval({
              threadId: threadA,
              requestId: aliasReqId,
              answer: "allowProject",
            }),
          );
          expect(Exit.isFailure(aliasExit)).toBe(true);
          expect(settledRequestIds).not.toContain(aliasReqId);
          expect(
            (yield* settings.getSettings).containerPolicy.projects[projectA]?.sharedFolders,
          ).toEqual([{ path: aliasLink, mode: "ro" }]);

          // 2. Slow validation on project A does not block concurrent approval on project B.
          const slowFiber = yield* Effect.forkChild(
            reconciler.answerApproval({
              threadId: threadA,
              requestId: projectAReqId,
              answer: "allowProject",
            }),
          );
          yield* Deferred.await(projectAValidationStarted);
          yield* reconciler.answerApproval({
            threadId: threadB,
            requestId: projectBReqId,
            answer: "allowProject",
          });
          expect(settledRequestIds).toContain(projectBReqId);
          yield* Deferred.succeed(projectAValidationRelease, undefined);
          yield* Fiber.join(slowFiber);
          expect(settledRequestIds).toContain(projectAReqId);
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "releases per-project approval lock before settings persistence while rejecting overlapping in-flight folders",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const pathSvc = yield* Path.Path;
        const tmpRoot = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-fsync-lock-" }),
        );
        const parentDir = pathSvc.join(tmpRoot, "shared-parent");
        const childDir = pathSvc.join(parentDir, "nested");
        const siblingDir = pathSvc.join(tmpRoot, "sibling-decline");
        const closedDir = pathSvc.join(tmpRoot, "closed-during-fsync");
        const rollbackFailDir = pathSvc.join(tmpRoot, "rollback-fail-during-fsync");
        yield* fs.makeDirectory(childDir, { recursive: true });
        yield* fs.makeDirectory(siblingDir, { recursive: true });
        yield* fs.makeDirectory(closedDir, { recursive: true });
        yield* fs.makeDirectory(rollbackFailDir, { recursive: true });

        const threadId = ThreadId.make("thread-fsync-1");
        const projectId = ProjectId.make("project-fsync-1");
        const parentReqId = RuntimeRequestId.make("req:fsync-parent");
        const identicalReqId = RuntimeRequestId.make("req:fsync-identical");
        const overlapReqId = RuntimeRequestId.make("req:fsync-overlap");
        const declineReqId = RuntimeRequestId.make("req:fsync-decline");
        const closedReqId = RuntimeRequestId.make("req:fsync-closed");
        const rollbackFailReqId = RuntimeRequestId.make("req:fsync-rollback-fail");
        const now = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");

        const pendingRequests = new Map<
          RuntimeRequestId,
          {
            readonly request: OrchestrationV2RuntimeRequest;
            readonly node: OrchestrationV2ExecutionNode;
            readonly item: OrchestrationV2TurnItem;
          }
        >();
        const addPendingFolder = (requestId: RuntimeRequestId, folderPath: string) => {
          const nodeId = NodeId.make(`node:${requestId}`);
          pendingRequests.set(requestId, {
            request: {
              id: requestId,
              nodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "container",
              status: "pending",
              responseCapability: { type: "server" },
              createdAt: now,
              resolvedAt: null,
            },
            node: {
              id: nodeId,
              threadId,
              runId: null,
              parentNodeId: null,
              rootNodeId: nodeId,
              kind: "approval_request",
              status: "waiting",
              countsForRun: false,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              runtimeRequestId: requestId,
              checkpointScopeId: null,
              startedAt: now,
              completedAt: null,
            },
            item: {
              id: TurnItemId.make(`item:${requestId}`),
              threadId,
              runId: null,
              nodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status: "waiting",
              title: "Container folder",
              startedAt: now,
              completedAt: null,
              updatedAt: now,
              type: "approval_request",
              requestId,
              requestKind: "container",
              container: {
                _tag: "folder",
                path: folderPath,
                requestedMode: "ro",
                answers: ["allowRo", "allowProject", "decline"],
              },
            },
          });
        };
        addPendingFolder(parentReqId, parentDir);
        addPendingFolder(identicalReqId, parentDir);
        addPendingFolder(overlapReqId, childDir);
        addPendingFolder(declineReqId, siblingDir);
        addPendingFolder(closedReqId, closedDir);
        addPendingFolder(rollbackFailReqId, rollbackFailDir);

        const settledRequestIds: Array<RuntimeRequestId> = [];
        const mockProjectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
          getRuntimeResponseContext: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid) ?? {}),
          getRuntimeRequest: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid)?.request),
          getThreadRecords: () => Effect.succeed({ runs: [] }),
        } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);
        const mockEventSinkLayer = Layer.succeed(EventSink.EventSinkV2, {
          write: (input: {
            readonly events: ReadonlyArray<unknown>;
            readonly onlyIf?: Effect.Effect<boolean>;
          }) =>
            Effect.gen(function* () {
              if (input.onlyIf !== undefined) {
                const allowed = yield* input.onlyIf;
                if (!allowed) return [];
              }
              for (const ev of input.events) {
                const typed = ev as {
                  readonly type?: string;
                  readonly payload?: { readonly id?: RuntimeRequestId };
                };
                if (typed.type === "runtime-request.updated" && typed.payload?.id) {
                  settledRequestIds.push(typed.payload.id);
                  const cur = pendingRequests.get(typed.payload.id);
                  if (cur !== undefined) {
                    pendingRequests.set(typed.payload.id, {
                      ...cur,
                      request: { ...cur.request, status: "resolved", resolvedAt: now },
                    });
                  }
                }
              }
              return input.events;
            }),
        } as unknown as EventSink.EventSinkV2["Service"]);
        let nextEventSeq = 1;
        const mockIdLayer = Layer.succeed(IdAllocator.IdAllocatorV2, {
          allocate: {
            event: () => Effect.sync(() => EventId.make(`evt:fsync:${nextEventSeq++}`)),
          },
        } as unknown as IdAllocator.IdAllocatorV2["Service"]);

        const persistStarted = yield* Deferred.make<void>();
        const persistRelease = yield* Deferred.make<void>();
        const closedPersistStarted = yield* Deferred.make<void>();
        const closedPersistRelease = yield* Deferred.make<void>();
        const rollbackPersistStarted = yield* Deferred.make<void>();
        const rollbackPersistRelease = yield* Deferred.make<void>();
        let persistCallCount = 0;
        const gatedSettingsLayer = Layer.effect(
          ServerSettings.ServerSettingsService,
          Effect.gen(function* () {
            const base = yield* ServerSettings.ServerSettingsService;
            return ServerSettings.ServerSettingsService.of({
              ...base,
              updateContainerPolicy: (update, options) =>
                Effect.gen(function* () {
                  persistCallCount += 1;
                  if (persistCallCount === 1) {
                    yield* Deferred.succeed(persistStarted, undefined);
                    yield* Deferred.await(persistRelease);
                  } else if (persistCallCount === 2) {
                    yield* Deferred.succeed(closedPersistStarted, undefined);
                    yield* Deferred.await(closedPersistRelease);
                  } else if (persistCallCount === 4) {
                    yield* Deferred.succeed(rollbackPersistStarted, undefined);
                    yield* Deferred.await(rollbackPersistRelease);
                  } else if (persistCallCount === 5) {
                    return yield* new ServerSettingsError({
                      settingsPath: "containerPolicy",
                      operation: "write-file",
                    });
                  }
                  return yield* base.updateContainerPolicy(update, options);
                }),
            });
          }),
        ).pipe(Layer.provide(ServerSettings.layerTest()));

        const { layer } = makeHarness({
          settingsLayer: gatedSettingsLayer,
          extraLayers: Layer.mergeAll(mockProjectionLayer, mockEventSinkLayer, mockIdLayer),
        });

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const settings = yield* ServerSettings.ServerSettingsService;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId,
            projectRootPath: "/repo/fsync",
            worktreePath: "/repo/wt-fsync",
          });
          yield* reconciler.ensureRunning(threadId);

          // 1. Start allowProject on parentDir and pause inside updateContainerPolicy (fsync).
          const persistFiber = yield* Effect.forkChild(
            reconciler.answerApproval({
              threadId,
              requestId: parentReqId,
              answer: "allowProject",
            }),
          );
          yield* Deferred.await(persistStarted);

          // 2. Same-project unrelated decline completes immediately without waiting on fsync.
          yield* reconciler.answerApproval({
            threadId,
            requestId: declineReqId,
            answer: "decline",
          });
          expect(settledRequestIds).toContain(declineReqId);

          // 3. Same-project identical AND overlapping folders are rejected immediately against
          // the in-flight reservation even though the lock was released before fsync.
          const identicalExit = yield* Effect.exit(
            reconciler.answerApproval({
              threadId,
              requestId: identicalReqId,
              answer: "allowProject",
            }),
          );
          expect(Exit.isFailure(identicalExit)).toBe(true);
          if (Exit.isFailure(identicalExit)) {
            expect(String(Cause.squash(identicalExit.cause))).toContain(
              "overlaps pending shared folder",
            );
          }
          expect(settledRequestIds).not.toContain(identicalReqId);

          const overlapExit = yield* Effect.exit(
            reconciler.answerApproval({
              threadId,
              requestId: overlapReqId,
              answer: "allowRo",
            }),
          );
          expect(Exit.isFailure(overlapExit)).toBe(true);
          if (Exit.isFailure(overlapExit)) {
            expect(String(Cause.squash(overlapExit.cause))).toContain(
              "overlaps pending shared folder",
            );
          }
          expect(settledRequestIds).not.toContain(overlapReqId);

          // 4. Release fsync -> allowProject finishes and settles cleanly.
          yield* Deferred.succeed(persistRelease, undefined);
          yield* Fiber.join(persistFiber);
          expect(settledRequestIds).toContain(parentReqId);
          expect(
            (yield* settings.getSettings).containerPolicy.projects[projectId]?.sharedFolders,
          ).toEqual([{ path: parentDir, mode: "ro" }]);

          // 5. If the approval request is closed externally while updateContainerPolicy is in
          // flight, settlement fails and containerPolicy is compensated cleanly (no leaked grant).
          const closedFiber = yield* Effect.forkChild(
            reconciler.answerApproval({
              threadId,
              requestId: closedReqId,
              answer: "allowProject",
            }),
          );
          yield* Deferred.await(closedPersistStarted);
          const closedEntry = pendingRequests.get(closedReqId)!;
          pendingRequests.set(closedReqId, {
            ...closedEntry,
            request: { ...closedEntry.request, status: "resolved", resolvedAt: now },
          });
          yield* Deferred.succeed(closedPersistRelease, undefined);
          const closedExit = yield* Effect.exit(Fiber.join(closedFiber));
          expect(Exit.isFailure(closedExit)).toBe(true);
          expect(settledRequestIds).not.toContain(closedReqId);
          expect(
            (yield* settings.getSettings).containerPolicy.projects[projectId]?.sharedFolders,
          ).toEqual([{ path: parentDir, mode: "ro" }]);

          // 6. If compensating rollback ALSO fails after settlement failure, surface the failure
          // and recovery instruction explicitly instead of discarding it silently.
          const rollbackFiber = yield* Effect.forkChild(
            reconciler.answerApproval({
              threadId,
              requestId: rollbackFailReqId,
              answer: "allowProject",
            }),
          );
          yield* Deferred.await(rollbackPersistStarted);
          const rollbackEntry = pendingRequests.get(rollbackFailReqId)!;
          pendingRequests.set(rollbackFailReqId, {
            ...rollbackEntry,
            request: { ...rollbackEntry.request, status: "resolved", resolvedAt: now },
          });
          yield* Deferred.succeed(rollbackPersistRelease, undefined);
          const rollbackExit = yield* Effect.exit(Fiber.join(rollbackFiber));
          expect(Exit.isFailure(rollbackExit)).toBe(true);
          if (Exit.isFailure(rollbackExit)) {
            const msg = String(Cause.squash(rollbackExit.cause));
            expect(msg).toContain("rollback also failed");
            expect(msg).toContain("Settings");
          }
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect(
    "settles container_approvals and wakes waiter on decline/allow, enforces 3-pending cap & cooldown, and defers folder-approval recreate while active",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-approval-m2a");
        const projectId = ProjectId.make("p-approval-m2a");
        const declineReqId = RuntimeRequestId.make("req:m2a-decline");
        const folderReqId = RuntimeRequestId.make("req:m2a-folder");
        const now = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");
        const nowIso = DateTime.formatIso(now);
        const expiresAt = DateTime.formatIso(DateTime.makeUnsafe(Date.parse(nowIso) + 3_600_000));

        const pendingRequests = new Map<
          RuntimeRequestId,
          {
            readonly request: OrchestrationV2RuntimeRequest;
            readonly node: OrchestrationV2ExecutionNode;
            readonly item: OrchestrationV2TurnItem;
          }
        >();
        const addPending = (
          requestId: RuntimeRequestId,
          container:
            | {
                readonly _tag: "site";
                readonly host: string;
                readonly port: number;
                readonly answers: ReadonlyArray<"allowThread" | "allowProject" | "decline">;
              }
            | {
                readonly _tag: "folder";
                readonly path: string;
                readonly requestedMode: "ro" | "rw";
                readonly answers: ReadonlyArray<"allowRo" | "allowRw" | "allowProject" | "decline">;
              },
        ) => {
          const nodeId = NodeId.make(`node:${requestId}`);
          pendingRequests.set(requestId, {
            request: {
              id: requestId,
              nodeId,
              providerTurnId: null,
              nativeRequestRef: null,
              kind: "container",
              status: "pending",
              responseCapability: { type: "server" },
              createdAt: now,
              resolvedAt: null,
            },
            node: {
              id: nodeId,
              threadId,
              runId: null,
              parentNodeId: null,
              rootNodeId: nodeId,
              kind: "approval_request",
              status: "waiting",
              countsForRun: false,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              runtimeRequestId: requestId,
              checkpointScopeId: null,
              startedAt: now,
              completedAt: null,
            },
            item: {
              id: TurnItemId.make(`item:${requestId}`),
              threadId,
              runId: null,
              nodeId,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 0,
              status: "waiting",
              title: "Container access",
              startedAt: now,
              completedAt: null,
              updatedAt: now,
              type: "approval_request",
              requestId,
              requestKind: "container",
              container,
            },
          });
        };
        addPending(declineReqId, {
          _tag: "site",
          host: "registry.npmjs.org",
          port: 443,
          answers: ["allowThread", "allowProject", "decline"],
        });
        addPending(folderReqId, {
          _tag: "folder",
          path: "/tmp/shared-docs",
          requestedMode: "ro",
          answers: ["allowRo", "allowRw", "allowProject", "decline"],
        });

        const notifiedAnswers: Array<{ readonly id: string; readonly answer: string }> = [];
        const mockProjectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
          getRuntimeResponseContext: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid) ?? {}),
          getRuntimeRequest: (_tid: ThreadId, rid: RuntimeRequestId) =>
            Effect.succeed(pendingRequests.get(rid)?.request),
          getThreadRecords: () => Effect.succeed({ runs: [] }),
        } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);
        const mockEventSinkLayer = Layer.succeed(EventSink.EventSinkV2, {
          write: (input: { readonly events: ReadonlyArray<unknown> }) =>
            Effect.succeed(input.events),
        } as unknown as EventSink.EventSinkV2["Service"]);
        let evSeq = 0;
        const mockIdsLayer = Layer.succeed(IdAllocator.IdAllocatorV2, {
          allocate: {
            event: () => Effect.succeed(EventId.make(`ev-${++evSeq}`)),
          },
        } as unknown as IdAllocator.IdAllocatorV2["Service"]);
        const mockApprovalsLayer = Layer.succeed(ContainerApprovals.ContainerApprovals, {
          notifySettled: (requestId: RuntimeRequestId, answer: string) =>
            Effect.sync(() => {
              notifiedAnswers.push({ id: requestId, answer });
            }),
        } as unknown as ContainerApprovals.ContainerApprovals["Service"]);

        const { state, layer } = makeHarness({
          extraLayers: Layer.mergeAll(
            mockProjectionLayer,
            mockEventSinkLayer,
            mockIdsLayer,
            mockApprovalsLayer,
          ),
        });

        // Pre-seed container_approvals rows for both requests.
        state.approvals.set(declineReqId, {
          requestId: declineReqId,
          threadId,
          kind: "site",
          target: "registry.npmjs.org:443",
          requestedMode: null,
          detailJson: "{}",
          status: "pending",
          answer: null,
          createdAt: nowIso,
          expiresAt,
          settledAt: null,
        });
        state.approvals.set(folderReqId, {
          requestId: folderReqId,
          threadId,
          kind: "folder",
          target: "/tmp/shared-docs",
          requestedMode: "ro",
          detailJson: "{}",
          status: "pending",
          answer: null,
          createdAt: nowIso,
          expiresAt,
          settledAt: null,
        });

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const store = yield* ContainerStore.ContainerStore;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId,
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-appr",
          });
          yield* reconciler.ensureRunning(threadId);
          expect(state.createCalls).toBe(1);

          // 1. Declining a site settles container_approvals and notifies waiter (enabling 10m cooldown).
          yield* reconciler.answerApproval({
            threadId,
            requestId: declineReqId,
            answer: "decline",
          });
          expect(state.approvals.get(declineReqId)?.status).toBe("declined");
          expect(state.approvals.get(declineReqId)?.answer).toBe("decline");
          expect(notifiedAnswers).toContainEqual({ id: declineReqId, answer: "decline" });

          // 2. Approving a folder while active sets pendingRestart WITHOUT tearing down, AND a
          // subsequent mid-turn ensureRunning reuses the running container instead of killing it.
          registerActiveContainerTerminal(threadId);
          try {
            yield* reconciler.answerApproval({
              threadId,
              requestId: folderReqId,
              answer: "allowRo",
            });
            expect(state.approvals.get(folderReqId)?.status).toBe("approved");
            expect(notifiedAnswers).toContainEqual({ id: folderReqId, answer: "allowRo" });
            expect(state.stopped.length).toBe(0);
            expect(state.createCalls).toBe(1);

            yield* reconciler.ensureRunning(threadId);
            expect(state.stopped.length).toBe(0);
            expect(state.createCalls).toBe(1);

            const firstEvent = yield* Stream.runHead(reconciler.subscribeState(threadId));
            expect(Option.isSome(firstEvent)).toBe(true);
            if (Option.isSome(firstEvent) && firstEvent.value.type === "snapshot") {
              expect(firstEvent.value.snapshot.pendingRestart).toBe(true);
            }

            // If reuse attach fails (e.g. Docker restarted and stopped the container), suppressed
            // drift must recreate instead of starting the stale container with the new configDigest.
            state.failNextAttachCount = 1;
            yield* reconciler.ensureRunning(threadId);
            expect(state.createCalls).toBe(2);
            const afterRecreate = yield* Stream.runHead(reconciler.subscribeState(threadId));
            expect(Option.isSome(afterRecreate)).toBe(true);
            if (Option.isSome(afterRecreate) && afterRecreate.value.type === "snapshot") {
              expect(afterRecreate.value.snapshot.pendingRestart).toBe(false);
            }
          } finally {
            unregisterActiveContainerTerminal(threadId);
          }

          // 3. Atomic 3-pending cap check enforces maxPending=3 cleanly.
          for (let i = 1; i <= 3; i += 1) {
            const res = yield* store.insertApprovalIfUnderCap({
              row: {
                requestId: `req:cap-${i}`,
                threadId,
                kind: "site",
                target: `host${i}.example.com:443`,
                requestedMode: null,
                detailJson: "{}",
                status: "pending",
                answer: null,
                createdAt: nowIso,
                expiresAt,
                settledAt: null,
              },
              maxPending: 3,
            });
            expect(res.status).toBe("inserted");
          }
          const fourth = yield* store.insertApprovalIfUnderCap({
            row: {
              requestId: "req:cap-4",
              threadId,
              kind: "site",
              target: "host4.example.com:443",
              requestedMode: null,
              detailJson: "{}",
              status: "pending",
              answer: null,
              createdAt: nowIso,
              expiresAt,
              settledAt: null,
            },
            maxPending: 3,
          });
          expect(fourth.status).toBe("cap_reached");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "ingests live blocked_watch update frames without ok field, prevents double-counting on server-restart snapshot re-attach (even when persisted > broker), and handles eviction resets",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-blocked-watch");
        const projectId = ProjectId.make("p-blocked-watch");

        // 1. Run an initial container startup to capture a real running ContainerRecord with matching configDigest/toolsVolume.
        const initial = makeHarness();
        const seededRunning = yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const store = yield* ContainerStore.ContainerStore;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId,
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-blocked",
          });
          yield* reconciler.ensureRunning(threadId);
          return (yield* store.get(threadId))!;
        }).pipe(Effect.provide(initial.layer));

        // 2. Simulate server restart: fresh ContainerReconciler instance over the already-running DB record
        // so ensureRunning takes the re-attach path (`isReattach = true`).
        const { state, layer } = makeHarness();
        state.records.set(threadId, seededRunning);
        // Pre-populate persisted counts:
        // - evil.example:443 = 2 (matches snapshot 2 -> delta 0; live 5 -> +3; eviction 1 -> +1 => 6)
        // - legacy.example:443 = 7 (exceeds snapshot 2 from prior generations -> delta 0, NOT +2; live 4 -> +2 => 9)
        state.blockedHits.set(`${threadId}\u0000evil.example\u0000443`, {
          threadId,
          host: "evil.example",
          port: 443,
          reason: "host_not_allowed",
          count: 2,
          lastSeenAt: "2026-12-01T00:00:00.000Z",
        });
        state.blockedHits.set(`${threadId}\u0000legacy.example\u0000443`, {
          threadId,
          host: "legacy.example",
          port: 443,
          reason: "host_not_allowed",
          count: 7,
          lastSeenAt: "2026-12-01T00:00:00.000Z",
        });
        state.blockedHits.set(`${threadId}\u0000prior-only.example\u0000443`, {
          threadId,
          host: "prior-only.example",
          port: 443,
          reason: "host_not_allowed",
          count: 4,
          lastSeenAt: "2026-12-01T00:00:00.000Z",
        });
        state.blockedOverflowByThread.set(threadId, 3);

        const streamDrained = yield* Deferred.make<void>();
        const frames: ReadonlyArray<ContainerBroker.BrokerBlockedWatchFrame> = [
          // Initial re-attach snapshot: evil=2 (matches DB), legacy=2 (< DB 7, must NOT add +2!), overflow=1 (< DB 3, must NOT add +1!).
          {
            ok: true,
            type: "snapshot",
            generation: seededRunning.generation,
            entries: [
              {
                host: "evil.example",
                port: 443,
                reason: "host_not_allowed",
                count: 2,
                last_at: "2026-12-01T00:00:00.000Z",
              },
              {
                host: "legacy.example",
                port: 443,
                reason: "host_not_allowed",
                count: 2,
                last_at: "2026-12-01T00:00:00.000Z",
              },
            ],
            overflow: 1,
          },
          // Live update frame OMITTING `ok` (per Go broker wire format): evil 2->5 (+3 => 5), legacy 2->4 (+2 => 9).
          {
            type: "update",
            generation: seededRunning.generation,
            entries: [
              {
                host: "evil.example",
                port: 443,
                reason: "host_not_allowed",
                count: 5,
                last_at: "2026-12-01T00:01:00.000Z",
              },
              {
                host: "legacy.example",
                port: 443,
                reason: "host_not_allowed",
                count: 4,
                last_at: "2026-12-01T00:01:00.000Z",
              },
            ],
            overflow: 1,
          },
          // Live eviction reset: evil drops 5->1 (+1 => 6), prior-only reappears 0->1 (+1 => 5), overflow rises 1->2 (+1 => 4).
          {
            type: "update",
            generation: seededRunning.generation,
            entries: [
              {
                host: "evil.example",
                port: 443,
                reason: "host_not_allowed",
                count: 1,
                last_at: "2026-12-01T00:02:00.000Z",
              },
              {
                host: "prior-only.example",
                port: 443,
                reason: "host_not_allowed",
                count: 1,
                last_at: "2026-12-01T00:02:00.000Z",
              },
            ],
            overflow: 2,
          },
        ];

        state.onBlockedHitsUpserted = () => {
          if (state.blockedOverflowByThread.get(threadId) === 4) {
            Deferred.doneUnsafe(streamDrained, Exit.void);
          }
        };
        state.blockedWatchStreamFactory = () => Stream.fromIterable(frames);

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          yield* reconciler.ensureRunning(threadId);
          expect(state.createCalls).toBe(0);
          yield* Deferred.await(streamDrained);
          const page = yield* reconciler.listBlocked({
            threadId,
            cursor: null,
            limit: 50,
          });
          const byHost = new Map(page.entries.map((entry) => [entry.hostPort, entry.count]));
          expect(byHost.get("evil.example:443")).toBe(6);
          expect(byHost.get("legacy.example:443")).toBe(9);
          expect(byHost.get("prior-only.example:443")).toBe(5);
          expect(state.blockedOverflowByThread.get(threadId)).toBe(4);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "persists clearHomePending on requestRebuild({ clearHome: true }) and stops/removes container before removing home volumes",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-clear-home");
        const projectId = ProjectId.make("p-clear-home");
        const { state, layer } = makeHarness();

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId,
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-clear",
          });
          yield* reconciler.ensureRunning(threadId);
          const originalContainerId = state.records.get(threadId)!.containerId!;
          expect(state.createCalls).toBe(1);

          const rebuildDone = yield* Deferred.make<void>();
          const rebuildCmdId = CommandId.make("cmd-rebuild-clear");
          state.onOperationSettled = (commandId) => {
            if (commandId === rebuildCmdId) {
              Deferred.doneUnsafe(rebuildDone, Exit.void);
            }
          };

          yield* reconciler.requestRebuild({
            threadId,
            commandId: rebuildCmdId,
            clearHome: true,
          });
          // Rule #1: clearHomePending MUST be durably persisted before requestRebuild returns.
          expect(state.clearHomePendingByThread.get(threadId)).toBe(true);

          yield* Deferred.await(rebuildDone);
          expect(state.stopped).toContain(originalContainerId);
          expect(state.removedContainers).toContain(originalContainerId);
          expect(state.removedVolumes).toContain(ContainerRuntime.homeVolumeName(threadId));
          expect(state.removedVolumes).toContain(ContainerRuntime.claudeVolumeName(threadId));
          expect(state.removedVolumes).toContain(ContainerRuntime.codexVolumeName(threadId));
          expect(state.createCalls).toBe(2);
          expect(state.clearHomePendingByThread.get(threadId)).toBe(false);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "ContainerToolsVolume leases Linux Claude and Codex, packs codex before .noli-tools-ready, and finds noli-bridge beside the executable",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-tools-vol-" });
          const execDir = path.join(tmpDir, "headless-bin");
          const leasedDir = path.join(tmpDir, "leased");
          yield* fs.makeDirectory(execDir, { recursive: true });
          yield* fs.makeDirectory(leasedDir, { recursive: true });

          const bridgeBin = path.join(execDir, "noli-bridge-linux-arm64");
          const claudeBin = path.join(leasedDir, "claude");
          const codexBin = path.join(leasedDir, "codex");
          const opencodeBin = path.join(leasedDir, "opencode");
          const overrideCodexBin = path.join(leasedDir, "codex-override");
          yield* fs.writeFileString(bridgeBin, "bridge-bytes");
          yield* fs.chmod(bridgeBin, 0o755);
          yield* fs.writeFileString(claudeBin, "claude-bytes");
          yield* fs.chmod(claudeBin, 0o755);
          yield* fs.writeFileString(codexBin, "codex-bytes");
          yield* fs.chmod(codexBin, 0o755);
          yield* fs.writeFileString(opencodeBin, "opencode-bytes");
          yield* fs.chmod(opencodeBin, 0o755);
          yield* fs.writeFileString(overrideCodexBin, "codex-override-bytes");
          yield* fs.chmod(overrideCodexBin, 0o755);

          // Digest includes codexSha and codexModeOctal.
          const digestA = ContainerToolsVolume.computeToolsVolumeDigest({
            bridgeSha: "1".repeat(64),
            claudeSha: "2".repeat(64),
            codexSha: "3".repeat(64),
          });
          const digestB = ContainerToolsVolume.computeToolsVolumeDigest({
            bridgeSha: "1".repeat(64),
            claudeSha: "2".repeat(64),
            codexSha: "4".repeat(64),
          });
          const digestC = ContainerToolsVolume.computeToolsVolumeDigest({
            bridgeSha: "1".repeat(64),
            claudeSha: "2".repeat(64),
            codexSha: "3".repeat(64),
            codexModeOctal: "0000700",
          });
          expect(digestA).not.toBe(digestB);
          expect(digestA).not.toBe(digestC);

          const leasedHarnesses: Array<string> = [];
          let activeLeases = 0;
          let uploadedTar: Buffer | null = null;
          const makeFakeConn = (): DockerConnection =>
            ({
              info: { id: "engine-tools-test", architecture: "aarch64" },
              send: (op: string) => {
                if (op === "inspectToolsVolume") {
                  return Effect.succeed({ status: 404, headers: {}, body: null });
                }
                if (op === "createToolsVolume") {
                  return Effect.succeed({ status: 201, headers: {}, body: {} });
                }
                if (op === "createToolsHelper") {
                  return Effect.succeed({ status: 201, headers: {}, body: { Id: "helper-1" } });
                }
                return Effect.succeed({ status: 204, headers: {}, body: null });
              },
              call: (
                op: string,
                _method: string,
                _reqPath: string,
                body?: { bytes?: Uint8Array },
              ) => {
                if (op === "loadHelperImage") {
                  return Effect.succeed({
                    status: 200,
                    headers: {},
                    bytes: Buffer.from(
                      `{"stream":"Loaded image ID: sha256:${"a".repeat(64)}\\n"}`,
                      "utf8",
                    ),
                  });
                }
                if (op === "uploadToolsArchive" && body?.bytes !== undefined) {
                  uploadedTar = Buffer.from(body.bytes);
                }
                return Effect.succeed({ status: 200, headers: {}, bytes: Buffer.alloc(0) });
              },
            }) as unknown as DockerConnection;

          const makeToolsLayer = (env: Readonly<Record<string, string | undefined>>) =>
            ContainerToolsVolume.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  ServerConfig.layerTest(tmpDir, { prefix: "noli-tools-cfg-" }),
                  Layer.succeed(ServerEnvironment.ServerEnvironmentIdentity, {
                    getEnvironmentId: Effect.succeed("env-tools-test" as never),
                  }),
                  Layer.succeed(HostProcess.Environment, env),
                  Layer.succeed(HostProcess.IsExecutable, true),
                  Layer.succeed(HostProcess.ExecutablePath, path.join(execDir, "noli")),
                  Layer.succeed(
                    LinuxHarnesses.LinuxHarnesses,
                    LinuxHarnesses.LinuxHarnesses.of({
                      lease: (harness, arch) =>
                        Effect.acquireRelease(
                          Effect.sync(() => {
                            leasedHarnesses.push(`${harness}:${arch}`);
                            activeLeases += 1;
                            const executablePath =
                              harness === "claude-code"
                                ? claudeBin
                                : harness === "codex"
                                  ? codexBin
                                  : opencodeBin;
                            return {
                              release: {
                                tool: `${harness}-linux-${arch}`,
                                version: "1.0.0",
                                release: "1.0.0",
                                source: "test",
                                url: "https://downloads.example/harness.tar.gz",
                                digest: `sha256:${"0".repeat(64)}`,
                                offerId: "offer-test",
                                executable:
                                  harness === "claude-code"
                                    ? "claude"
                                    : harness === "codex"
                                      ? "codex"
                                      : "opencode",
                                sha256: "0".repeat(64),
                              },
                              directory: leasedDir,
                              executablePath,
                            };
                          }),
                          () =>
                            Effect.sync(() => {
                              activeLeases -= 1;
                            }),
                        ),
                      update: () => Effect.void,
                    }),
                  ),
                ),
              ),
              Layer.provide(NodeServices.layer),
            );

          const result = yield* Effect.gen(function* () {
            const tools = yield* ContainerToolsVolume.ContainerToolsVolume;
            return yield* tools.ensureToolsVolume(makeFakeConn());
          }).pipe(Effect.provide(makeToolsLayer({})));

          expect(result.arch).toBe("arm64");
          expect(leasedHarnesses.toSorted()).toEqual([
            "claude-code:arm64",
            "codex:arm64",
            "opencode:arm64",
          ]);
          // Scoped leases must be released once ensureToolsVolume finishes.
          expect(activeLeases).toBe(0);
          expect(uploadedTar).not.toBeNull();

          const tarEntries: Array<{ readonly name: string; readonly mode: string }> = [];
          const tar = uploadedTar!;
          for (let offset = 0; offset + 512 <= tar.length;) {
            const header = tar.subarray(offset, offset + 512);
            if (header.every((byte) => byte === 0)) break;
            const name = header.subarray(0, 100).toString("utf8").replace(/\0.*$/, "");
            const mode = header.subarray(100, 108).toString("utf8").replace(/\0.*$/, "").trim();
            const size = Number.parseInt(
              header.subarray(124, 136).toString("utf8").replace(/\0.*$/, "").trim() || "0",
              8,
            );
            tarEntries.push({ name, mode });
            offset += 512 + Math.ceil(size / 512) * 512;
          }
          expect(tarEntries).toEqual([
            { name: "noli-bridge", mode: ContainerToolsVolume.CONTAINER_BRIDGE_MODE_OCTAL },
            { name: "claude", mode: ContainerToolsVolume.CONTAINER_CLAUDE_MODE_OCTAL },
            { name: "codex", mode: ContainerToolsVolume.CONTAINER_CODEX_MODE_OCTAL },
            { name: "opencode", mode: ContainerToolsVolume.CONTAINER_OPENCODE_MODE_OCTAL },
            { name: ".noli-tools-ready", mode: ContainerToolsVolume.CONTAINER_READY_MODE_OCTAL },
          ]);

          // Explicit env override takes precedence over LinuxHarnesses.lease for codex.
          leasedHarnesses.length = 0;
          const overridden = yield* Effect.gen(function* () {
            const tools = yield* ContainerToolsVolume.ContainerToolsVolume;
            return yield* tools.ensureToolsVolume(makeFakeConn());
          }).pipe(
            Effect.provide(makeToolsLayer({ NOLI_CONTAINER_CODEX_BIN_ARM64: overrideCodexBin })),
          );
          expect(leasedHarnesses.toSorted()).toEqual(["claude-code:arm64", "opencode:arm64"]);
          expect(overridden.volumeName).not.toBe(result.volumeName);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect(
    "ContainerBroker resolves noli-container-broker beside HostProcess.ExecutablePath for headless archives",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-broker-bin-" });
          const execDir = path.join(tmpDir, "cli-archive");
          yield* fs.makeDirectory(execDir, { recursive: true });
          const brokerBin = path.join(execDir, "noli-container-broker");
          yield* fs.writeFileString(brokerBin, "#!/bin/sh\n");
          yield* fs.chmod(brokerBin, 0o755);

          const brokerConfigLayer = ServerConfig.layerTest(tmpDir, { prefix: "noli-broker-cfg-" });
          const brokerLayer = ContainerBroker.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                brokerConfigLayer,
                ContainerPaths.layer.pipe(Layer.provide(brokerConfigLayer)),
                Layer.succeed(HostProcess.Environment, {}),
                Layer.succeed(HostProcess.Platform, "linux"),
                Layer.succeed(HostProcess.IsExecutable, true),
                Layer.succeed(HostProcess.ExecutablePath, path.join(execDir, "noli")),
              ),
            ),
            Layer.provide(NodeServices.layer),
          );

          const spec = yield* Effect.gen(function* () {
            const broker = yield* ContainerBroker.ContainerBroker;
            return yield* broker.execStdioSpec({
              threadId: ThreadId.make("t-broker-sibling"),
              user: "1000:1000",
              workingDir: "/workspace",
              env: [],
              cmd: ["/bin/true"],
            });
          }).pipe(Effect.provide(brokerLayer));

          expect(spec.command).toBe(brokerBin);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect(
    "triggers ContainerEngineWatch.probeNow on retryEngine and dockerEngine changes only, and closes previews on every teardown transition without blocking",
    () =>
      Effect.gen(function* () {
        let probeNowCalls = 0;
        const firstProbeSignal = yield* Deferred.make<void>();
        const secondProbeSignal = yield* Deferred.make<void>();
        const closedPreviews: Array<ThreadId> = [];
        let failNextClose = true;

        const engineWatchLayer = Layer.succeed(
          ContainerEngineWatch.ContainerEngineWatch,
          ContainerEngineWatch.ContainerEngineWatch.of({
            park: () => Effect.succeed(null),
            cancel: () => Effect.void,
            settled: () => Effect.void,
            onReady: () => Effect.void,
            probeNow: Effect.sync(() => {
              probeNowCalls += 1;
              if (probeNowCalls >= 1) {
                Deferred.doneUnsafe(firstProbeSignal, Exit.void);
              }
              if (probeNowCalls >= 2) {
                Deferred.doneUnsafe(secondProbeSignal, Exit.void);
              }
            }),
            waits: Effect.succeed([]),
            issue: Effect.succeed(null),
          }),
        );
        const previewsLayer = Layer.effect(
          ContainerPreviews.ContainerPreviews,
          Effect.map(ContainerPreviews.ContainerPreviews, (real) =>
            ContainerPreviews.ContainerPreviews.of({
              ...real,
              closeThread: (threadId) =>
                Effect.suspend(() => {
                  closedPreviews.push(threadId);
                  if (failNextClose) {
                    failNextClose = false;
                    return Effect.die(new Error("simulated preview close defect"));
                  }
                  return real.closeThread(threadId);
                }),
            }),
          ),
        ).pipe(
          Layer.provide(
            ContainerPreviews.layer.pipe(
              Layer.provide(
                Layer.succeed(
                  ContainerPreviews.ContainerPreviewBroker,
                  ContainerPreviews.ContainerPreviewBroker.of({
                    open: () =>
                      Effect.succeed({
                        reply: { ok: true },
                        socket: { destroy: () => {} } as never,
                      }),
                  }),
                ),
              ),
            ),
          ),
        );

        const { state, layer } = makeHarness({
          extraLayers: Layer.merge(engineWatchLayer, previewsLayer),
        });

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const settings = yield* ServerSettings.ServerSettingsService;

          // Unrelated settings change stays idle (Rule #6).
          yield* settings.updateSettings({ enablePreviewTunnel: false });
          expect(probeNowCalls).toBe(0);

          // retryEngine() wakes ContainerEngineWatch asynchronously (Rule #1/#3).
          yield* reconciler.retryEngine();
          yield* Deferred.await(firstProbeSignal);
          expect(probeNowCalls).toBe(1);

          // Changing dockerEngine setting wakes ContainerEngineWatch.
          yield* settings.updateSettings({
            dockerEngine: "unix:///var/run/custom-docker.sock",
          });
          yield* Deferred.await(secondProbeSignal);
          expect(probeNowCalls).toBe(2);

          // Previews close on stop/settle, rebuild, archive, delete, and taint even when closeThread fails.
          const tLifecycle = ThreadId.make("t-preview-lifecycle");
          yield* reconciler.registerContainerThread({
            threadId: tLifecycle,
            projectId: ProjectId.make("p-preview"),
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-preview",
          });
          yield* reconciler.ensureRunning(tLifecycle);

          yield* reconciler.stopForSettle(tLifecycle);
          expect(closedPreviews).toContain(tLifecycle);
          const afterStop = closedPreviews.length;

          yield* reconciler.rebuildThread(tLifecycle);
          expect(closedPreviews.length).toBeGreaterThan(afterStop);
          const afterRebuild = closedPreviews.length;

          yield* reconciler.archiveThread(tLifecycle);
          expect(closedPreviews.length).toBeGreaterThan(afterRebuild);
          const afterArchive = closedPreviews.length;

          yield* reconciler.deleteThread(tLifecycle, { force: true });
          expect(closedPreviews.length).toBeGreaterThan(afterArchive);

          // Taint during attach also closes thread previews.
          const tTaint = ThreadId.make("t-preview-taint");
          state.attachTaint = "port_squat";
          yield* reconciler.registerContainerThread({
            threadId: tTaint,
            projectId: ProjectId.make("p-preview"),
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-preview-taint",
          });
          const taintExit = yield* Effect.exit(reconciler.ensureRunning(tTaint));
          expect(Exit.isFailure(taintExit)).toBe(true);
          expect(closedPreviews).toContain(tTaint);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "delegates prepareHostFork, forkToHost, releaseHeldFiles, and snapshot hostFork summary to ContainerHostFork",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-host-fork-wiring");
        const forkedThreadId = ThreadId.make("t-host-fork-target");
        const dispatched: Array<ContainerHostFork.HostForkOrchestratorCommand> = [];
        const review = {
          operationId: "host-fork:op-1",
          baseCommit: "0".repeat(40),
          commitSha: "a".repeat(40),
          commits: 2,
          uncommittedFiles: 0,
          held: [
            {
              path: ".claude/settings.json",
              change: "added" as const,
              reason: "Harness configuration file",
            },
          ],
          heldMore: 0,
          digest: "b".repeat(64),
        };
        const summary = {
          operationId: review.operationId,
          sourceThreadId: threadId,
          commitSha: review.commitSha,
          digest: review.digest,
          heldCount: 1,
          releasedAt: null,
        };
        let forked = false;
        let released = false;
        const currentSummary = () =>
          forked
            ? {
                ...summary,
                releasedAt: released ? "2026-12-01T00:05:00.000Z" : null,
              }
            : null;

        const hostForkLayer = Layer.succeed(
          ContainerHostFork.ContainerHostFork,
          ContainerHostFork.ContainerHostFork.of({
            prepareHostFork: () => Effect.succeed(review),
            forkToHost: ({ commandId }) =>
              Effect.sync(() => {
                forked = true;
                return {
                  commandId,
                  threadId: forkedThreadId,
                };
              }),
            awaitSettled: () => Effect.void,
            releaseHeldFiles: ({ commandId }) =>
              Effect.sync(() => {
                released = true;
                return { commandId, status: "accepted" as const };
              }),
            readyForHarness: () => Effect.void,
            recreateWorktree: () => Effect.succeed(false),
            holdsCommands: () => Effect.succeed(forked && !released),
            // Enforces real target_thread_id vs source_thread_id lookup semantics.
            summary: (id) => Effect.succeed(id === forkedThreadId ? currentSummary() : null),
            summaryForSource: (id) => Effect.succeed(id === threadId ? currentSummary() : null),
          }),
        );
        const dispatcherLayer = Layer.succeed(
          ContainerHostFork.ContainerHostForkDispatcher,
          ContainerHostFork.ContainerHostForkDispatcher.of({
            bind: () => Effect.void,
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command);
              }),
          }),
        );

        const { layer } = makeHarness({
          extraLayers: Layer.merge(hostForkLayer, dispatcherLayer),
        });

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId: ProjectId.make("p-hf"),
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-hf",
          });

          const prepared = yield* reconciler.prepareHostFork({
            commandId: CommandId.make("cmd-hf-prep"),
            threadId,
          });
          expect(prepared).toEqual(review);

          const confirmCmd = CommandId.make("cmd-hf-confirm");
          const accepted = yield* reconciler.forkToHost({
            commandId: confirmCmd,
            threadId,
            operationId: review.operationId,
            confirmedCommit: review.commitSha,
            confirmedDigest: review.digest,
          });
          expect(accepted).toEqual({ commandId: confirmCmd, threadId: forkedThreadId });

          // Both the source container thread and the forked Host thread serve hostFork snapshots
          // and receive live updates on releaseHeldFiles.
          const sourceSnapshotReady = yield* Deferred.make<void>();
          const hostSnapshotReady = yield* Deferred.make<void>();
          const sourceEvents = yield* reconciler.subscribeState(threadId).pipe(
            Stream.tap((event) =>
              event.type === "snapshot"
                ? Deferred.succeed(sourceSnapshotReady, undefined)
                : Effect.void,
            ),
            Stream.take(2),
            Stream.runCollect,
            Effect.forkChild({ startImmediately: true }),
          );
          const hostEvents = yield* reconciler.subscribeState(forkedThreadId).pipe(
            Stream.tap((event) =>
              event.type === "snapshot"
                ? Deferred.succeed(hostSnapshotReady, undefined)
                : Effect.void,
            ),
            Stream.take(2),
            Stream.runCollect,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* Deferred.await(sourceSnapshotReady);
          yield* Deferred.await(hostSnapshotReady);

          const releaseCmd = CommandId.make("cmd-hf-release");
          const releaseResp = yield* reconciler.releaseHeldFiles({
            commandId: releaseCmd,
            threadId: forkedThreadId,
            operationId: review.operationId,
            confirmedCommit: review.commitSha,
            confirmedDigest: review.digest,
          });
          expect(releaseResp).toEqual({ commandId: releaseCmd, status: "accepted" });
          expect(released).toBe(true);
          expect(dispatched).toEqual([
            {
              type: "thread.host-fork.release",
              commandId: releaseCmd,
              threadId: forkedThreadId,
              operationId: review.operationId,
              confirmedCommit: review.commitSha,
              confirmedDigest: review.digest,
            },
          ]);

          const [sourceCollected, hostCollected] = yield* Effect.all([
            Fiber.join(sourceEvents),
            Fiber.join(hostEvents),
          ]);
          const expectedReleasedSummary = {
            ...summary,
            releasedAt: "2026-12-01T00:05:00.000Z",
          };
          expect(sourceCollected[0]).toMatchObject({
            type: "snapshot",
            snapshot: { hostFork: summary },
          });
          expect(sourceCollected[1]).toEqual({
            type: "update",
            hostFork: expectedReleasedSummary,
          });
          expect(hostCollected[0]).toMatchObject({
            type: "snapshot",
            snapshot: {
              record: { threadId: forkedThreadId, executionTarget: "host" },
              hostFork: summary,
            },
          });
          expect(hostCollected[1]).toEqual({
            type: "update",
            hostFork: expectedReleasedSummary,
          });
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "deleteThread removes leftover random-named noli-hf-* inspect containers before removing volumes",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-hf-orphan");
        const otherThreadId = ThreadId.make("t-hf-other");
        const { layer, state } = makeHarness();

        return yield* Effect.gen(function* () {
          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          const store = yield* ContainerStore.ContainerStore;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId: ProjectId.make("p-hf-orphan"),
            projectRootPath: "/repo/main",
            worktreePath: "/repo/wt-hf-orphan",
          });
          yield* reconciler.ensureRunning(threadId);

          yield* store.registerRuntimeResource({
            engineId: state.connectedEngineId,
            kind: "container",
            name: "noli-hf-git-t-hf-orphan-deadbeef",
            role: "pool-c-inspect",
            threadId,
            dockerId: "cid-hf-git-1",
            createdAt: "2026-12-01T00:00:00.000Z",
          });
          yield* store.registerRuntimeResource({
            engineId: state.connectedEngineId,
            kind: "container",
            name: "noli-hf-ws-t-hf-orphan-cafebabe",
            role: "workspace-inspect",
            threadId,
            dockerId: "cid-hf-ws-1",
            createdAt: "2026-12-01T00:00:00.000Z",
          });
          yield* store.registerRuntimeResource({
            engineId: state.connectedEngineId,
            kind: "container",
            name: "noli-hf-git-t-hf-other-feedface",
            role: "pool-c-inspect",
            threadId: otherThreadId,
            dockerId: "cid-hf-other-1",
            createdAt: "2026-12-01T00:00:00.000Z",
          });

          yield* reconciler.deleteThread(threadId);

          expect(state.removedRegisteredOrphans).toEqual([
            { containerName: "noli-hf-git-t-hf-orphan-deadbeef", role: "pool-c-inspect" },
            { containerName: "noli-hf-ws-t-hf-orphan-cafebabe", role: "workspace-inspect" },
          ]);
          const volumesIdx = state.cleanupOrder.findIndex((step) => step.startsWith("volumes:"));
          const gitOrphanIdx = state.cleanupOrder.indexOf(
            "orphan:noli-hf-git-t-hf-orphan-deadbeef",
          );
          const wsOrphanIdx = state.cleanupOrder.indexOf("orphan:noli-hf-ws-t-hf-orphan-cafebabe");
          expect(gitOrphanIdx).toBeGreaterThanOrEqual(0);
          expect(wsOrphanIdx).toBeGreaterThanOrEqual(0);
          expect(volumesIdx).toBeGreaterThan(gitOrphanIdx);
          expect(volumesIdx).toBeGreaterThan(wsOrphanIdx);
          expect(yield* store.listRuntimeResources(state.connectedEngineId)).toEqual([
            expect.objectContaining({
              name: "noli-hf-git-t-hf-other-feedface",
              threadId: otherThreadId,
            }),
          ]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("ContainerLayers.layer resolves all M2 services over real test base layers", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const tmpDir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-layers-graph-" });
        const baseLayer = Layer.mergeAll(
          DockerEngine.layer,
          ManagedToolStore.layer,
          VcsProcess.layer,
          IdAllocator.layer,
          RuntimeLayer.layerEventSink,
          ProjectionStore.layer,
          ServerSettings.layerTest(),
        ).pipe(
          Layer.provideMerge(SqlitePersistence.layerMemory),
          Layer.provideMerge(ServerConfig.layerTest(tmpDir, { prefix: "noli-layers-cfg-" })),
          Layer.provideMerge(
            Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer),
          ),
        );
        const fullLayer = ContainerLayers.layer.pipe(Layer.provide(baseLayer));

        return yield* Effect.gen(function* () {
          const engineWatch = yield* ContainerEngineWatch.ContainerEngineWatch;
          const hostFork = yield* ContainerHostFork.ContainerHostFork;
          const previews = yield* ContainerPreviews.ContainerPreviews;
          const exit = yield* ContainerExit.ContainerExit;
          const codexLaunch = yield* ContainerCodexLaunch.ContainerCodexLaunch;
          const modelGateway = yield* ContainerModelGateway.ContainerModelGateway;
          const openCodeLaunch = yield* ContainerOpenCodeLaunch.ContainerOpenCodeLaunch;
          const linuxHarnesses = yield* LinuxHarnesses.LinuxHarnesses;
          const workspaceSeed = yield* ContainerWorkspaceSeed.ContainerWorkspaceSeed;
          const workspaceInspection =
            yield* ContainerWorkspaceInspection.ContainerWorkspaceInspection;
          const antigravityLaunch = yield* ContainerAntigravityLaunch.ContainerAntigravityLaunch;
          const systemRuntime = yield* ContainerSystemRuntime.ContainerSystemRuntime;
          const connections = yield* ContainerConnections.ContainerConnections;
          expect(typeof engineWatch.park).toBe("function");
          expect(typeof hostFork.prepareHostFork).toBe("function");
          expect(typeof previews.bind).toBe("function");
          expect(typeof exit.classify).toBe("function");
          expect(typeof codexLaunch.prepare).toBe("function");
          expect(typeof modelGateway.bindThreadAccount).toBe("function");
          expect(typeof openCodeLaunch.prepare).toBe("function");
          expect(typeof linuxHarnesses.lease).toBe("function");
          expect(typeof workspaceSeed.seedWorkspace).toBe("function");
          expect(typeof workspaceInspection.inspectWorkspace).toBe("function");
          expect(typeof antigravityLaunch.prepare).toBe("function");
          expect(typeof systemRuntime.reconcileOrphans).toBe("object");
          expect(typeof connections.requestConnection).toBe("function");
        }).pipe(Effect.provide(fullLayer));
      }).pipe(Effect.provide(NodeServices.layer)),
    ),
  );

  it.effect(
    "clears opencode_volume on clearHome while retaining gitdir_volume, and purges opencode_volume on deleteThread",
    () => {
      const { state, layer } = makeHarness();
      const threadId = ThreadId.make("t-opencode-vol-lifecycle");
      const cmdRebuild = CommandId.make("cmd-opencode-clear-home");
      return Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const pathSvc = yield* Path.Path;
          const tmpRoot = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "noli-oc-vol-" }),
          );
          const repoDir = pathSvc.join(tmpRoot, "repo");
          const wtDir = pathSvc.join(tmpRoot, "wt");
          yield* fs.makeDirectory(repoDir, { recursive: true });
          yield* fs.makeDirectory(wtDir, { recursive: true });

          const reconciler = yield* ContainerReconciler.ContainerReconciler;
          yield* reconciler.registerContainerThread({
            threadId,
            projectId: ProjectId.make("p-oc-vol"),
            projectRootPath: repoDir,
            worktreePath: wtDir,
          });
          yield* reconciler.ensureRunning(threadId);

          const opencodeVol = ContainerRuntime.opencodeVolumeName(threadId);
          const gitdirVol = ContainerRuntime.gitdirVolumeName(threadId);

          // clearHome MUST remove home/claude/codex/opencode volumes and RETAIN gitdir_volume.
          const settled = yield* Deferred.make<void>();
          state.onOperationSettled = (op) => {
            if (op === cmdRebuild) {
              Deferred.doneUnsafe(settled, Exit.void);
            }
          };
          yield* reconciler.requestRebuild({
            commandId: cmdRebuild,
            threadId,
            clearHome: true,
          });
          yield* Deferred.await(settled);
          expect(state.removedVolumes).toContain(opencodeVol);
          expect(state.removedVolumes).not.toContain(gitdirVol);

          // Delete MUST purge opencode_volume alongside home/claude/codex/gitdir volumes.
          state.removedVolumes.length = 0;
          yield* reconciler.deleteThread(threadId, { force: true });
          expect(state.removedVolumes).toContain(opencodeVol);
          expect(state.removedVolumes).toContain(gitdirVol);
        }),
      ).pipe(Effect.provide(Layer.merge(layer, NodeServices.layer)));
    },
  );

  it.effect(
    "volume-mode preview embeds contentDigest, blocks project confirmation when any child is unknown, and preserves volumes on post-stop drift",
    () => {
      const threadA = ThreadId.make("t-vol-delete-a");
      const threadB = ThreadId.make("t-vol-delete-b");
      const projectId = ProjectId.make("p-vol-delete");
      const digestClean = "1".repeat(64);
      const digestDrifted = "2".repeat(64);
      let inspectOutcomeA: ContainerWorkspaceInspection.WorkspaceInspectionResult = {
        status: "inspected",
        workspaceMode: "volume",
        counts: {
          unimportedCommits: 0,
          uncommitted: 2,
          ignored: 1,
          stash: 1,
          tag: 1,
          unresolvedRef: 1,
          hasConflicts: false,
          inProgressOperation: false,
        },
        contentDigest: digestClean,
        checkedAt: "2027-01-01T00:00:00.000Z",
      };
      let inspectOutcomeB: ContainerWorkspaceInspection.WorkspaceInspectionResult = {
        status: "unknown",
        reason: "docker_stopped",
        detail: "Docker stopped during project preview",
      };
      const inspectionLayer = Layer.succeed(
        ContainerWorkspaceInspection.ContainerWorkspaceInspection,
        ContainerWorkspaceInspection.ContainerWorkspaceInspection.of({
          inspectWorkspace: (rec) =>
            Effect.succeed(rec.threadId === threadA ? inspectOutcomeA : inspectOutcomeB),
        }),
      );
      const { state, layer } = makeHarness({ extraLayers: inspectionLayer });

      const seedVolumeRecord = (id: ThreadId) => {
        const wsVol = ContainerRuntime.workspaceVolumeName(id);
        state.records.set(id, {
          threadId: id,
          projectId,
          executionTarget: "container",
          workspaceMode: "volume",
          worktreePath: null,
          projectRootPath: "/tmp/repo-vol",
          containerId: `cid-${id}`,
          engineId: state.connectedEngineId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          toolsVolume: null,
          gitdirVolume: ContainerRuntime.gitdirVolumeName(id),
          homeVolume: ContainerRuntime.homeVolumeName(id),
          baseRef: ContainerGit.hostBaseKeepRef(id),
          baseCommit: "a".repeat(40),
          generation: 1,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "running",
          actualState: "running",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        });
        state.workspaceVolumeByThread.set(id, wsVol);
        state.workspaceSeededAtByThread.set(id, "2027-01-01T00:01:00.000Z");
        state.antigravityVolumeByThread.set(id, ContainerRuntime.antigravityVolumeName(id));
      };

      return Effect.gen(function* () {
        seedVolumeRecord(threadA);
        seedVolumeRecord(threadB);
        const reconciler = yield* ContainerReconciler.ContainerReconciler;

        // 1. Project preview with one unknown child refuses confirmation token (no partial delete).
        const projectPreview = yield* reconciler.previewProjectDeletion({
          projectId,
          machineLabel: "Studio",
        });
        expect(projectPreview.unavailableCount).toBe(1);
        expect(projectPreview.confirmation).toBeNull();

        // 2. Single-thread preview surfaces full preservation inventory + canonical contentDigest.
        const preview = yield* reconciler.previewThreadDeletion({
          threadId: threadA,
          machineLabel: "Studio",
        });
        expect(preview.confirmation).not.toBeNull();
        expect(preview.affected[0]).toMatchObject({
          _tag: "ready",
          threadId: threadA,
          workspaceMode: "volume",
          uncommittedFilesInVolume: 2,
          ignoredFilesInVolume: 1,
          stashCount: 1,
          tagCount: 1,
          unresolvedRefCount: 1,
          hasConflicts: false,
        });
        const confirmedDigests = yield* reconciler.validateDeleteConfirmation({
          scope: "thread",
          targetId: threadA,
          affectedThreadIds: [threadA],
          confirmation: preview.confirmation!,
          activeRunThreadIds: new Set(),
        });
        expect(confirmedDigests.get(threadA)).toEqual({
          contentDigest: digestClean,
          requiresForce: true,
        });

        // 3. Post-stop drift preserves volumes as delete_pending_import and clears forceDelete!
        if (inspectOutcomeA.status === "inspected") {
          inspectOutcomeA = {
            ...inspectOutcomeA,
            contentDigest: digestDrifted,
          };
        }
        const driftExit = yield* Effect.exit(
          reconciler.deleteThread(threadA, {
            force: true,
            expectedContentDigest: digestClean,
          }),
        );
        expect(Exit.isFailure(driftExit)).toBe(true);
        expect(state.removedVolumes).toEqual([]);
        const blockedRec = state.records.get(threadA)!;
        expect(blockedRec.actualState).toBe("delete_pending_import");
        expect(blockedRec.forceDelete).toBe(false);
        expect(blockedRec.deleteBlockedReason).toContain("changed after deletion preview");

        const pending = yield* reconciler.listPendingCleanups();
        expect(pending.entries).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              threadId: threadA,
              workspaceMode: "volume",
              kind: "deleted",
            }),
          ]),
        );

        // 4. Matching confirmed digest purges all owned Docker volumes (including workspace & antigravity).
        yield* reconciler.deleteThread(threadA, {
          force: true,
          expectedContentDigest: digestDrifted,
        });
        expect(state.records.get(threadA)?.actualState).toBe("deleted");
        expect(state.removedVolumes).toContain(ContainerRuntime.workspaceVolumeName(threadA));
        expect(state.removedVolumes).toContain(ContainerRuntime.antigravityVolumeName(threadA));
        expect(state.removedVolumes).toContain(ContainerRuntime.gitdirVolumeName(threadA));
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "indexed retention worker keeps by default, parks dirty archived volume as retention_blocked with zero periodic reinspection, and resumes on explicit retry",
    () => {
      const threadId = ThreadId.make("t-vol-retention");
      const projectId = ProjectId.make("p-vol-retention");
      let inspectCount = 0;
      let workspaceClean = false;
      const inspectionLayer = Layer.succeed(
        ContainerWorkspaceInspection.ContainerWorkspaceInspection,
        ContainerWorkspaceInspection.ContainerWorkspaceInspection.of({
          inspectWorkspace: () => {
            inspectCount += 1;
            return Effect.succeed({
              status: "inspected" as const,
              workspaceMode: "volume" as const,
              counts: {
                unimportedCommits: 0,
                uncommitted: workspaceClean ? 0 : 3,
                ignored: workspaceClean ? 0 : 1,
                stash: 0,
                tag: 0,
                unresolvedRef: 0,
                hasConflicts: false,
                inProgressOperation: false,
              },
              contentDigest: workspaceClean ? "c".repeat(64) : "d".repeat(64),
              checkedAt: "2027-01-01T00:00:00.000Z",
            });
          },
        }),
      );
      const { state, layer } = makeHarness({
        settingsOverrides: {
          containerPreferences: {
            limits: { cpuCores: 4, memoryGb: 4, pidsLimit: 512 },
            archivedRetention: "30d",
          },
        },
        extraLayers: inspectionLayer,
      });

      return Effect.gen(function* () {
        const wsVol = ContainerRuntime.workspaceVolumeName(threadId);
        state.records.set(threadId, {
          threadId,
          projectId,
          executionTarget: "container",
          workspaceMode: "volume",
          worktreePath: null,
          projectRootPath: "/tmp/repo-ret",
          containerId: "cid-ret-1",
          engineId: state.connectedEngineId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          toolsVolume: null,
          gitdirVolume: ContainerRuntime.gitdirVolumeName(threadId),
          homeVolume: ContainerRuntime.homeVolumeName(threadId),
          baseRef: ContainerGit.hostBaseKeepRef(threadId),
          baseCommit: "a".repeat(40),
          generation: 1,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "running",
          actualState: "running",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        });
        state.workspaceVolumeByThread.set(threadId, wsVol);
        state.workspaceSeededAtByThread.set(threadId, "2027-01-01T00:01:00.000Z");

        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.archiveThread(threadId);

        // Archive schedules indexed purgeAfter 30 days ahead; zero inspection runs before due.
        expect(state.purgeAfterByThread.get(threadId)).not.toBeNull();
        expect(inspectCount).toBe(0);

        // Advance TestClock 30 days -> retention worker fires ONCE, sees uncommitted/ignored, parks as retention_blocked.
        const parkedLatch = yield* Deferred.make<void>();
        state.onStateUpdated = (tid, patch) => {
          if (tid === threadId && patch.retentionBlockedReason != null) {
            Deferred.doneUnsafe(parkedLatch, Exit.void);
          }
        };
        yield* TestClock.adjust(Duration.days(31));
        yield* Deferred.await(parkedLatch);

        expect(inspectCount).toBe(1);
        expect(state.purgeAfterByThread.get(threadId)).toBeNull();
        expect(state.retentionBlockedReasonByThread.get(threadId)).toContain("uncommitted");
        expect(state.removedVolumes).toEqual([]);

        const pending = yield* reconciler.listPendingCleanups();
        expect(pending.entries).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              threadId,
              kind: "retention_blocked",
              workspaceMode: "volume",
            }),
          ]),
        );

        // Advancing another 60 days causes ZERO periodic reinspection (Rule #6 idle at rest).
        yield* TestClock.adjust(Duration.days(60));
        expect(inspectCount).toBe(1);

        // Once workspace is clean, explicit retry_retention re-inspects and purges owned volumes.
        workspaceClean = true;
        const retryCmd = CommandId.make("cmd-retry-retention-1");
        const settled = yield* Deferred.make<void>();
        state.onOperationSettled = (op) => {
          if (op === retryCmd) {
            Deferred.doneUnsafe(settled, Exit.void);
          }
        };
        yield* reconciler.importAndPurgeDeleted({
          commandId: retryCmd,
          threadId,
          mode: "retry_retention",
        });
        yield* Deferred.await(settled);

        expect(inspectCount).toBe(2);
        expect(state.retentionBlockedReasonByThread.get(threadId)).toBeNull();
        expect(state.removedVolumes).toContain(wsVol);
        expect(state.removedVolumes).toContain(ContainerRuntime.gitdirVolumeName(threadId));
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "ContainerGit real-Git volume countUnimportedCommits handles Host-only SHAs and importCommits handles D/F branch renames",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const root = yield* fs.realPath(
            yield* fs.makeTempDirectoryScoped({ prefix: "noli-git-df-" }),
          );
          const hostRepo = path.join(root, "host");
          const containerWork = path.join(root, "container-work");
          const containerGitdir = path.join(root, "container.git");
          const brokerBin = path.join(root, "fake-broker.sh");
          const threadId = ThreadId.make("t-git-df-1");

          const runGit = (cwd: string, args: ReadonlyArray<string>) =>
            Effect.scoped(
              spawner.string(
                ChildProcess.make("git", ["-C", cwd, ...args], {
                  cwd,
                  extendEnv: true,
                  env: {
                    GIT_CONFIG_NOSYSTEM: "1",
                    GIT_CONFIG_GLOBAL: "/dev/null",
                    GIT_AUTHOR_NAME: "Test",
                    GIT_AUTHOR_EMAIL: "test@example.com",
                    GIT_COMMITTER_NAME: "Test",
                    GIT_COMMITTER_EMAIL: "test@example.com",
                  },
                }),
              ),
            ).pipe(Effect.map((s) => s.trim()));

          yield* fs.makeDirectory(hostRepo, { recursive: true });
          yield* runGit(hostRepo, ["init", "-b", "main"]);
          yield* fs.writeFileString(path.join(hostRepo, "base.txt"), "base\n");
          yield* runGit(hostRepo, ["add", "base.txt"]);
          yield* runGit(hostRepo, ["commit", "-m", "base"]);
          const baseSha = yield* runGit(hostRepo, ["rev-parse", "HEAD"]);

          // Clone standalone container work + bare gitdir at baseSha BEFORE creating Host-only commit.
          yield* runGit(root, ["clone", hostRepo, containerWork]);
          yield* runGit(root, ["clone", "--bare", hostRepo, containerGitdir]);

          // Create a Host-only imported commit that does NOT exist in containerGitdir!
          yield* fs.writeFileString(path.join(hostRepo, "host-only.txt"), "host\n");
          yield* runGit(hostRepo, ["add", "host-only.txt"]);
          yield* runGit(hostRepo, ["commit", "-m", "host-only"]);
          const hostOnlySha = yield* runGit(hostRepo, ["rev-parse", "HEAD"]);
          yield* runGit(hostRepo, ["reset", "--hard", baseSha]);
          yield* runGit(hostRepo, [
            "update-ref",
            `${ContainerGit.hostImportedHistoryPrefix(threadId)}/${hostOnlySha}`,
            hostOnlySha,
          ]);

          // Create commit c1 on branch `foo` inside containerGitdir.
          yield* runGit(containerWork, ["checkout", "-b", "foo"]);
          yield* fs.writeFileString(path.join(containerWork, "f1.txt"), "one\n");
          yield* runGit(containerWork, ["add", "f1.txt"]);
          yield* runGit(containerWork, ["commit", "-m", "c1"]);
          const c1 = yield* runGit(containerWork, ["rev-parse", "HEAD"]);
          yield* runGit(containerWork, ["push", containerGitdir, "HEAD:refs/heads/foo"]);
          yield* runGit(containerGitdir, ["symbolic-ref", "HEAD", "refs/heads/foo"]);

          // Fake broker executable translating `-- git --git-dir=/noli/gitdir ...` and `git-upload-pack /noli/gitdir`.
          const escapedGitdir = containerGitdir.replaceAll("'", "'\\''");
          yield* fs.writeFileString(
            brokerBin,
            [
              "#!/bin/sh",
              "set -eu",
              'while [ "$#" -gt 0 ]; do',
              '  if [ "$1" = "--" ]; then shift; break; fi',
              "  shift",
              "done",
              'cmd="$1"',
              "shift",
              'if [ "$cmd" = "git-upload-pack" ]; then',
              `  exec git-upload-pack '${escapedGitdir}'`,
              "fi",
              "shift",
              `exec "$cmd" --git-dir='${escapedGitdir}' "$@"`,
              "",
            ].join("\n"),
          );
          yield* fs.chmod(brokerBin, 0o755);

          const pathsLayer = Layer.succeed(
            ContainerPaths.ContainerPaths,
            ContainerPaths.ContainerPaths.of({
              stateDir: root,
              controlSocketPath: path.join(root, "b.sock"),
              ingressSocketPath: path.join(root, "i.sock"),
              caRootDir: path.join(root, "ca"),
              gitPointersDir: path.join(root, "gp"),
              identitiesDir: path.join(root, "id"),
              caDirFor: (id) => path.join(root, "ca", id),
              gitPointerPathFor: (id) => path.join(root, "gp", `${id}.gitfile`),
              passwdPathFor: (id) => path.join(root, "id", `${id}.passwd`),
              groupPathFor: (id) => path.join(root, "id", `${id}.group`),
            }),
          );
          const gitLayer = ContainerGit.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
                pathsLayer,
              ),
            ),
          );

          yield* Effect.gen(function* () {
            const cgit = yield* ContainerGit.ContainerGit;
            const importInput = {
              threadId,
              projectRootPath: hostRepo,
              brokerBin,
              controlSocketPath: path.join(root, "b.sock"),
              containerUser: "1000:1000",
            };

            // 1. Volume-mode countUnimportedCommits succeeds even though hostOnlySha is absent from containerGitdir.
            const unimportedBefore = yield* cgit.countUnimportedCommits({
              ...importInput,
              baseCommit: baseSha,
              workspaceMode: "volume",
            });
            expect(unimportedBefore).toBe(1);

            // 2. Import branch `foo` (c1), then rename `foo` -> `foo/bar` (c2) and re-import.
            const firstImport = yield* cgit.importCommits(importInput);
            expect(firstImport.importedCommit).toBe(c1);
            const branchPrefix = ContainerGit.hostImportedBranchPrefix(threadId);
            const historyPrefix = ContainerGit.hostImportedHistoryPrefix(threadId);
            expect(yield* runGit(hostRepo, ["rev-parse", `${branchPrefix}/foo`])).toBe(c1);

            yield* runGit(containerWork, ["branch", "-m", "foo", "foo/bar"]);
            yield* fs.writeFileString(path.join(containerWork, "f2.txt"), "two\n");
            yield* runGit(containerWork, ["add", "f2.txt"]);
            yield* runGit(containerWork, ["commit", "-m", "c2"]);
            const c2 = yield* runGit(containerWork, ["rev-parse", "HEAD"]);
            yield* runGit(containerGitdir, ["update-ref", "-d", "refs/heads/foo"]);
            yield* runGit(containerWork, ["push", containerGitdir, "HEAD:refs/heads/foo/bar"]);
            yield* runGit(containerGitdir, ["symbolic-ref", "HEAD", "refs/heads/foo/bar"]);

            const secondImport = yield* cgit.importCommits(importInput);
            expect(secondImport.importedCommit).toBe(c2);
            expect(yield* runGit(hostRepo, ["rev-parse", `${branchPrefix}/foo/bar`])).toBe(c2);
            expect(yield* runGit(hostRepo, ["rev-parse", `${historyPrefix}/${c1}`])).toBe(c1);

            // 3. Reverse D/F rename `foo/bar` -> `foo` (c3) also succeeds and preserves c2 in history.
            yield* runGit(containerWork, ["branch", "-m", "foo/bar", "foo"]);
            yield* fs.writeFileString(path.join(containerWork, "f3.txt"), "three\n");
            yield* runGit(containerWork, ["add", "f3.txt"]);
            yield* runGit(containerWork, ["commit", "-m", "c3"]);
            const c3 = yield* runGit(containerWork, ["rev-parse", "HEAD"]);
            yield* runGit(containerGitdir, ["update-ref", "-d", "refs/heads/foo/bar"]);
            yield* runGit(containerWork, ["push", containerGitdir, "HEAD:refs/heads/foo"]);
            yield* runGit(containerGitdir, ["symbolic-ref", "HEAD", "refs/heads/foo"]);

            const thirdImport = yield* cgit.importCommits(importInput);
            expect(thirdImport.importedCommit).toBe(c3);
            expect(yield* runGit(hostRepo, ["rev-parse", `${branchPrefix}/foo`])).toBe(c3);
            expect(yield* runGit(hostRepo, ["rev-parse", `${historyPrefix}/${c2}`])).toBe(c2);
          }).pipe(Effect.provide(gitLayer));
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect(
    "deletes failed initial seeds and retention-purged volume threads via NO_WORKSPACE_DATA_DIGEST while failing closed on uncertain admitted volumes",
    () => {
      const projectId = ProjectId.make("p-vol-unseeded-del");
      const failedSeedId = ThreadId.make("t-vol-failed-seed");
      const purgedId = ThreadId.make("t-vol-purged");
      const admittedUncertainId = ThreadId.make("t-vol-admitted-uncertain");

      const inspectionLayer = Layer.succeed(
        ContainerWorkspaceInspection.ContainerWorkspaceInspection,
        ContainerWorkspaceInspection.ContainerWorkspaceInspection.of({
          inspectWorkspace: () =>
            Effect.succeed({
              status: "unknown" as const,
              reason: "inspect_failed" as const,
              detail: "workspace_seeded_at missing on exposed volume",
            }),
        }),
      );
      const { state, layer } = makeHarness({ extraLayers: inspectionLayer });

      const makeVolRec = (
        id: ThreadId,
        overrides: Partial<ContainerRecord> = {},
      ): ContainerRecord => ({
        threadId: id,
        projectId,
        executionTarget: "container",
        workspaceMode: "volume",
        worktreePath: null,
        projectRootPath: "/tmp/repo",
        containerId: null,
        engineId: state.connectedEngineId,
        image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
        toolsVolume: null,
        gitdirVolume: ContainerRuntime.gitdirVolumeName(id),
        homeVolume: ContainerRuntime.homeVolumeName(id),
        baseRef: ContainerGit.hostBaseKeepRef(id),
        baseCommit: "a".repeat(40),
        generation: 1,
        revision: 1,
        desiredRevision: 1,
        configDigest: null,
        forceDelete: false,
        deleteBlockedReason: null,
        worktreeRemovedAt: null,
        desiredState: "running",
        actualState: "creating",
        taintReason: null,
        lastError: null,
        createdAt: "2027-01-01T00:00:00.000Z",
        updatedAt: "2027-01-01T00:00:00.000Z",
        ...overrides,
      });

      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;

        // 1. Failed initial seed (!workContainerAdmitted, containerId=null, workspaceSeededAt=null).
        state.records.set(failedSeedId, makeVolRec(failedSeedId));
        state.workspaceVolumeByThread.set(
          failedSeedId,
          ContainerRuntime.workspaceVolumeName(failedSeedId),
        );
        state.workspaceSeededAtByThread.set(failedSeedId, null);
        state.workContainerAdmittedByThread.set(failedSeedId, false);

        const failedSeedPreview = yield* reconciler.previewThreadDeletion({
          threadId: failedSeedId,
          machineLabel: "Studio",
        });
        expect(failedSeedPreview.confirmation).not.toBeNull();
        expect(failedSeedPreview.confirmation?.entries[0]?.contentDigest).toBe(
          ContainerReconciler.NO_WORKSPACE_DATA_DIGEST,
        );
        expect(failedSeedPreview.confirmation?.entries[0]?.requiresForce).toBe(false);
        yield* reconciler.deleteThread(failedSeedId, {
          force: false,
          expectedContentDigest: ContainerReconciler.NO_WORKSPACE_DATA_DIGEST,
        });
        expect(state.records.get(failedSeedId)?.actualState).toBe("deleted");

        // 2. Retention-purged archived volume thread (all owned volumes NULL, containerId=null),
        // even with workContainerAdmitted=true to prove hasNoOwnedVolumes governs purged deletion.
        state.records.set(
          purgedId,
          makeVolRec(purgedId, {
            desiredState: "absent",
            actualState: "absent",
            homeVolume: null,
            gitdirVolume: null,
          }),
        );
        state.claudeVolumeByThread.set(purgedId, null);
        state.codexVolumeByThread.set(purgedId, null);
        state.opencodeVolumeByThread.set(purgedId, null);
        state.antigravityVolumeByThread.set(purgedId, null);
        state.workspaceVolumeByThread.set(purgedId, null);
        state.workspaceSeededAtByThread.set(purgedId, null);
        state.workContainerAdmittedByThread.set(purgedId, true);

        const purgedPreview = yield* reconciler.previewThreadDeletion({
          threadId: purgedId,
          machineLabel: "Studio",
        });
        expect(purgedPreview.confirmation).not.toBeNull();
        expect(purgedPreview.confirmation?.entries[0]?.contentDigest).toBe(
          ContainerReconciler.NO_WORKSPACE_DATA_DIGEST,
        );
        yield* reconciler.deleteThread(purgedId, {
          force: false,
          expectedContentDigest: ContainerReconciler.NO_WORKSPACE_DATA_DIGEST,
        });
        expect(state.records.get(purgedId)?.actualState).toBe("deleted");

        // 3. Uncertain admitted volume (workContainerAdmitted=true while workspaceSeededAt=null) MUST fail closed!
        state.records.set(
          admittedUncertainId,
          makeVolRec(admittedUncertainId, { actualState: "stopped" }),
        );
        state.workspaceVolumeByThread.set(
          admittedUncertainId,
          ContainerRuntime.workspaceVolumeName(admittedUncertainId),
        );
        state.workspaceSeededAtByThread.set(admittedUncertainId, null);
        state.workContainerAdmittedByThread.set(admittedUncertainId, true);

        const uncertainPreview = yield* reconciler.previewThreadDeletion({
          threadId: admittedUncertainId,
          machineLabel: "Studio",
        });
        expect(uncertainPreview.unavailableCount).toBe(1);
        expect(uncertainPreview.confirmation).toBeNull();
        const uncertainExit = yield* Effect.exit(
          reconciler.deleteThread(admittedUncertainId, { force: true }),
        );
        expect(Exit.isFailure(uncertainExit)).toBe(true);
        expect(state.records.get(admittedUncertainId)?.actualState).toBe("delete_pending_import");
        expect(state.records.get(admittedUncertainId)?.forceDelete).toBe(false);
        expect(state.removedVolumes).not.toContain(
          ContainerRuntime.workspaceVolumeName(admittedUncertainId),
        );
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "concurrent unarchive during retention inspection aborts volume purge atomically, and retry_retention under keep policy preserves volumes",
    () => {
      const threadRace = ThreadId.make("t-ret-unarchive-race");
      const threadKeep = ThreadId.make("t-ret-keep-policy");
      const projectRace = ProjectId.make("p-ret-race");
      const projectKeep = ProjectId.make("p-ret-keep");
      const inspectStarted = Deferred.makeUnsafe<void>();
      const inspectRelease = Deferred.makeUnsafe<void>();

      const inspectionLayer = Layer.succeed(
        ContainerWorkspaceInspection.ContainerWorkspaceInspection,
        ContainerWorkspaceInspection.ContainerWorkspaceInspection.of({
          inspectWorkspace: (rec) =>
            Effect.gen(function* () {
              if (rec.threadId === threadRace) {
                yield* Deferred.succeed(inspectStarted, undefined);
                yield* Deferred.await(inspectRelease);
              }
              return {
                status: "inspected" as const,
                workspaceMode: "volume" as const,
                counts: {
                  unimportedCommits: 0,
                  uncommitted: 0,
                  ignored: 0,
                  stash: 0,
                  tag: 0,
                  unresolvedRef: 0,
                  hasConflicts: false,
                  inProgressOperation: false,
                },
                contentDigest: "f".repeat(64),
                checkedAt: "2027-01-01T00:00:00.000Z",
              };
            }),
        }),
      );
      const { state, layer } = makeHarness({
        settingsOverrides: {
          containerPreferences: {
            limits: { cpuCores: 4, memoryGb: 4, pidsLimit: 512 },
            archivedRetention: "keep",
          },
          projectSettingsOverrides: {
            [projectRace]: {
              containerPreferences: { archivedRetention: "30d" },
            },
          },
        },
        extraLayers: inspectionLayer,
      });

      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;
        const wsRace = ContainerRuntime.workspaceVolumeName(threadRace);
        state.records.set(threadRace, {
          threadId: threadRace,
          projectId: projectRace,
          executionTarget: "container",
          workspaceMode: "volume",
          worktreePath: null,
          projectRootPath: "/tmp/repo-race",
          containerId: "cid-race-1",
          engineId: state.connectedEngineId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          toolsVolume: null,
          gitdirVolume: ContainerRuntime.gitdirVolumeName(threadRace),
          homeVolume: ContainerRuntime.homeVolumeName(threadRace),
          baseRef: ContainerGit.hostBaseKeepRef(threadRace),
          baseCommit: "a".repeat(40),
          generation: 1,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "running",
          actualState: "running",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        });
        state.workspaceVolumeByThread.set(threadRace, wsRace);
        state.workspaceSeededAtByThread.set(threadRace, "2027-01-01T00:01:00.000Z");

        // 1. Archive -> due in 30d -> retention worker enters inspectWorkspace and pauses.
        yield* reconciler.archiveThread(threadRace);
        yield* TestClock.adjust(Duration.days(31));
        yield* Deferred.await(inspectStarted);

        // Concurrent reopen updates desiredState='running' and increments desiredRevision BEFORE purge.
        const claimResult = yield* Deferred.make<boolean>();
        state.onClaimRetentionPurge = (tid, claimed) => {
          if (tid === threadRace) Deferred.doneUnsafe(claimResult, Exit.succeed(claimed));
        };
        yield* store.setDesiredState(threadRace, "running", "2027-02-02T00:00:00.000Z");
        yield* Deferred.succeed(inspectRelease, undefined);
        expect(yield* Deferred.await(claimResult)).toBe(false);
        expect(state.removedVolumes).toEqual([]);

        // 2. Under effective "keep" policy, retry_retention clears retentionBlockedReason without purging.
        const wsKeep = ContainerRuntime.workspaceVolumeName(threadKeep);
        state.records.set(threadKeep, {
          threadId: threadKeep,
          projectId: projectKeep,
          executionTarget: "container",
          workspaceMode: "volume",
          worktreePath: null,
          projectRootPath: "/tmp/repo-keep",
          containerId: null,
          engineId: state.connectedEngineId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          toolsVolume: null,
          gitdirVolume: ContainerRuntime.gitdirVolumeName(threadKeep),
          homeVolume: ContainerRuntime.homeVolumeName(threadKeep),
          baseRef: ContainerGit.hostBaseKeepRef(threadKeep),
          baseCommit: "a".repeat(40),
          generation: 1,
          revision: 1,
          desiredRevision: 2,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "absent",
          actualState: "absent",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        });
        state.workspaceVolumeByThread.set(threadKeep, wsKeep);
        state.workspaceSeededAtByThread.set(threadKeep, "2027-01-01T00:01:00.000Z");
        state.retentionBlockedReasonByThread.set(threadKeep, "Kept because 1 uncommitted file.");

        const keepCmd = CommandId.make("cmd-retry-keep");
        const keepSettled = yield* Deferred.make<void>();
        state.onOperationSettled = (op) => {
          if (op === keepCmd) Deferred.doneUnsafe(keepSettled, Exit.void);
        };
        yield* reconciler.importAndPurgeDeleted({
          commandId: keepCmd,
          threadId: threadKeep,
          mode: "retry_retention",
        });
        yield* Deferred.await(keepSettled);
        expect(state.retentionBlockedReasonByThread.get(threadKeep)).toBeNull();
        expect(state.removedVolumes).toEqual([]);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "ContainerStore SQLite layer persists work_container_admitted, resets force_delete on blockDeleteOnDrift, indexes nextDueRetention, and claims retention purges atomically",
    () => {
      const sqliteStoreLayer = ContainerStore.layer.pipe(
        Layer.provideMerge(Layer.fresh(SqlitePersistence.layerMemory)),
      );
      const tDue = ThreadId.make("t-sql-ret-due");
      const tBlocked = ThreadId.make("t-sql-ret-blocked");
      const tPurged = ThreadId.make("t-sql-ret-purged");
      const makeRec = (id: ThreadId): ContainerRecord => ({
        threadId: id,
        projectId: ProjectId.make("p-sql-ret"),
        executionTarget: "container",
        workspaceMode: "volume",
        worktreePath: null,
        projectRootPath: "/repo/main",
        containerId: null,
        engineId: "engine-1",
        image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
        toolsVolume: null,
        gitdirVolume: ContainerRuntime.gitdirVolumeName(id),
        homeVolume: ContainerRuntime.homeVolumeName(id),
        baseRef: ContainerGit.hostBaseKeepRef(id),
        baseCommit: "a".repeat(40),
        generation: 1,
        revision: 1,
        desiredRevision: 1,
        configDigest: null,
        forceDelete: false,
        deleteBlockedReason: null,
        worktreeRemovedAt: null,
        desiredState: "absent",
        actualState: "absent",
        taintReason: null,
        lastError: null,
        createdAt: "2027-01-01T00:00:00.000Z",
        updatedAt: "2027-01-01T00:00:00.000Z",
      });

      return Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        yield* store.upsert(makeRec(tDue));
        yield* store.upsert(makeRec(tBlocked));
        yield* store.upsert({
          ...makeRec(tPurged),
          homeVolume: null,
          gitdirVolume: null,
        });

        yield* store.updateState(tDue, {
          workspaceVolume: ContainerRuntime.workspaceVolumeName(tDue),
          workContainerAdmitted: true,
          purgeAfter: "2027-02-01T00:00:00.000Z",
          updatedAt: "2027-01-02T00:00:00.000Z",
        });
        yield* store.updateState(tBlocked, {
          workspaceVolume: ContainerRuntime.workspaceVolumeName(tBlocked),
          purgeAfter: null,
          retentionBlockedReason: "Kept because 1 uncommitted file.",
          updatedAt: "2027-01-02T00:00:00.000Z",
        });

        expect((yield* store.getRuntimeMeta(tDue))?.workContainerAdmitted).toBe(true);
        // nextDueRetention returns tDue and ignores tBlocked.
        expect(yield* store.nextDueRetention()).toEqual({
          threadId: tDue,
          purgeAfter: "2027-02-01T00:00:00.000Z",
        });
        // listArchivedForRetention skips tPurged (all volumes NULL).
        const archived = yield* store.listArchivedForRetention();
        expect(archived.map((r) => r.record.threadId).toSorted()).toEqual([tBlocked, tDue]);

        // claimRetentionPurge succeeds on matching desired_revision and fails on stale revision.
        const currentRec = (yield* store.get(tDue))!;
        expect(
          yield* store.claimRetentionPurge(
            tDue,
            currentRec.desiredRevision + 99,
            "2027-02-01T00:01:00.000Z",
          ),
        ).toBe(false);
        expect(
          yield* store.claimRetentionPurge(
            tDue,
            currentRec.desiredRevision,
            "2027-02-01T00:01:00.000Z",
          ),
        ).toBe(true);
        expect(yield* store.nextDueRetention()).toBeNull();

        // blockDeleteOnDrift clears force_delete = 0 and sets delete_blocked_reason.
        yield* store.setDesiredState(tBlocked, "deleted", "2027-02-02T00:00:00.000Z", {
          forceDelete: true,
        });
        expect((yield* store.get(tBlocked))?.forceDelete).toBe(true);
        yield* store.blockDeleteOnDrift(tBlocked, "Workspace drifted", "2027-02-02T00:00:05.000Z");
        const drifted = (yield* store.get(tBlocked))!;
        expect(drifted.forceDelete).toBe(false);
        expect(drifted.actualState).toBe("delete_pending_import");
        expect(drifted.deleteBlockedReason).toBe("Workspace drifted");
      }).pipe(Effect.scoped, Effect.provide(sqliteStoreLayer));
    },
  );

  it.effect(
    "passes fsRoots.antigravity and restrictedEnv to broker.attach on both fresh start and running-container reuse",
    () => {
      const threadId = ThreadId.make("t-attach-parity");
      const gitAuthzLayer = Layer.succeed(
        ContainerGitAuthz.ContainerGitAuthz,
        ContainerGitAuthz.ContainerGitAuthz.of({
          prepareForThread: ({ generation }) =>
            Effect.succeed({
              remotes: [],
              gitHosts: ["github.com"],
              gitConfigEnv: {
                GIT_TERMINAL_PROMPT: "0",
                GIT_CONFIG_COUNT: "1",
                GIT_CONFIG_KEY_0: "http.https://github.com/.extraheader",
                GIT_CONFIG_VALUE_0: "AUTHORIZATION: basic dGVzdA==",
                GIT_CONFIG_PARAMETERS: "'core.sshCommand=evil'",
              },
              binding: {
                generation,
                authorizeGit: () => Effect.succeed({ allowed: false, denyReason: "test" }),
                recordPushResult: () => Effect.succeed({ ok: false }),
              },
            }),
          getActiveGitContext: () =>
            Effect.succeed({ remotes: [], gitHosts: ["github.com"], gitConfigEnv: {} }),
          resolveDefaultBranch: () => Effect.succeed("main"),
          clearThreadTokens: () => Effect.void,
        }),
      );
      const { state, layer } = makeHarness({ extraLayers: gitAuthzLayer });
      state.antigravityVolumeByThread.set(
        threadId,
        ContainerRuntime.antigravityVolumeName(threadId),
      );
      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-attach-parity"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-attach-parity",
        });

        // 1. Fresh container start attaches with antigravity fsRoot and filtered restrictedEnv.
        yield* reconciler.ensureRunning(threadId);
        expect(state.createCalls).toBe(1);
        expect(state.attachInputs).toHaveLength(1);
        expect(state.attachInputs[0]?.fsRoots).toMatchObject({
          antigravity: "/noli/antigravity-home",
        });
        expect(state.attachInputs[0]?.restrictedEnv).toEqual([
          "GIT_CONFIG_COUNT=1",
          "GIT_CONFIG_KEY_0=http.https://github.com/.extraheader",
          "GIT_CONFIG_VALUE_0=AUTHORIZATION: basic dGVzdA==",
          "GIT_TERMINAL_PROMPT=0",
        ]);

        // 2. Running-container reuse must pass the exact same fsRoots.antigravity and restrictedEnv.
        yield* reconciler.ensureRunning(threadId);
        expect(state.createCalls).toBe(1);
        expect(state.attachInputs).toHaveLength(2);
        expect(state.attachInputs[1]?.fsRoots).toMatchObject({
          antigravity: "/noli/antigravity-home",
        });
        expect(state.attachInputs[1]?.restrictedEnv).toEqual(state.attachInputs[0]?.restrictedEnv);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "compensates committed connection grant and wakes approval waiter when EventSink settlement fails on connection approval",
    () => {
      const threadId = ThreadId.make("t-conn-approve-comp");
      const projectId = ProjectId.make("p-conn-approve-comp");
      const failReqId = RuntimeRequestId.make("runtime-request:container:connection:fail-1");
      const okReqId = RuntimeRequestId.make("runtime-request:container:connection:ok-1");
      const now = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");

      const pendingRequests = new Map<
        RuntimeRequestId,
        {
          readonly request: OrchestrationV2RuntimeRequest;
          readonly node: OrchestrationV2ExecutionNode;
          readonly item: OrchestrationV2TurnItem;
        }
      >();
      const addPendingConnection = (requestId: RuntimeRequestId, targetPort: number) => {
        const nodeId = NodeId.make(`node:${requestId}`);
        pendingRequests.set(requestId, {
          request: {
            id: requestId,
            nodeId,
            providerTurnId: null,
            nativeRequestRef: null,
            kind: "container",
            status: "pending",
            responseCapability: { type: "server" },
            createdAt: now,
            resolvedAt: null,
          },
          node: {
            id: nodeId,
            threadId,
            runId: null,
            parentNodeId: null,
            rootNodeId: nodeId,
            kind: "approval_request",
            status: "waiting",
            countsForRun: false,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            runtimeRequestId: requestId,
            checkpointScopeId: null,
            startedAt: now,
            completedAt: null,
          },
          item: {
            id: TurnItemId.make(`item:${requestId}`),
            threadId,
            runId: null,
            nodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 0,
            status: "waiting",
            title: "Container connection",
            startedAt: now,
            completedAt: null,
            updatedAt: now,
            type: "approval_request",
            requestId,
            requestKind: "container",
            container: {
              _tag: "connection",
              direction: "local",
              targetEnvironmentId: EnvironmentId.make("env-local"),
              targetThreadId: ThreadId.make("t-target-db"),
              targetPort,
              ttlMs: 3_600_000,
              expiresAt: "2026-12-01T01:00:00.000Z",
              answers: ["allowThread", "decline"],
            },
          },
        });
      };
      addPendingConnection(failReqId, 5432);
      addPendingConnection(okReqId, 5433);

      let failSink = true;
      const notified: Array<{ readonly requestId: RuntimeRequestId; readonly outcome: string }> =
        [];
      const trace: Array<string> = [];

      const mockProjectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
        getRuntimeResponseContext: (_tid: ThreadId, rid: RuntimeRequestId) =>
          Effect.succeed(pendingRequests.get(rid) ?? {}),
        getRuntimeRequest: (_tid: ThreadId, rid: RuntimeRequestId) =>
          Effect.succeed(pendingRequests.get(rid)?.request),
        getThreadRecords: () => Effect.succeed({ runs: [] }),
      } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);
      const mockEventSinkLayer = Layer.succeed(EventSink.EventSinkV2, {
        write: (input: { readonly events: ReadonlyArray<unknown> }) => {
          if (failSink) {
            return Effect.fail(
              new ContainerOperationError({
                operation: "eventSinkWrite",
                detail: "simulated SQLite write failure",
              }),
            );
          }
          return Effect.sync(() => {
            for (const ev of input.events) {
              const typed = ev as {
                readonly type?: string;
                readonly payload?: { readonly id?: RuntimeRequestId };
              };
              if (typed.type === "runtime-request.updated" && typed.payload?.id) {
                const cur = pendingRequests.get(typed.payload.id);
                if (cur !== undefined) {
                  pendingRequests.set(typed.payload.id, {
                    ...cur,
                    request: { ...cur.request, status: "resolved", resolvedAt: now },
                  });
                }
              }
            }
            return input.events;
          });
        },
      } as unknown as EventSink.EventSinkV2["Service"]);
      let nextEventSeq = 1;
      const mockIdLayer = Layer.succeed(IdAllocator.IdAllocatorV2, {
        allocate: {
          event: () => Effect.sync(() => EventId.make(`evt:conn-approval:${nextEventSeq++}`)),
        },
      } as unknown as IdAllocator.IdAllocatorV2["Service"]);
      const mockApprovalsLayer = Layer.succeed(
        ContainerApprovals.ContainerApprovals,
        ContainerApprovals.ContainerApprovals.of({
          requestSite: () => Effect.succeed({ status: "refused" as const, message: "unused" }),
          requestFolder: () => Effect.succeed({ status: "refused" as const, message: "unused" }),
          requestConnection: () =>
            Effect.succeed({ status: "refused" as const, message: "unused" }),
          cancelForThread: () => Effect.void,
          notifySettled: (requestId, outcome) =>
            Effect.sync(() => {
              notified.push({ requestId, outcome });
            }),
        }),
      );

      const { layer } = makeHarness({
        extraLayers: Layer.mergeAll(
          mockProjectionLayer,
          mockEventSinkLayer,
          mockIdLayer,
          mockApprovalsLayer,
        ),
      });

      return Effect.gen(function* () {
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        yield* reconciler.registerContainerThread({
          threadId,
          projectId,
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-conn-comp",
        });

        const unregister = reconciler.registerConnectionApprovalHandler?.({
          prepare: (req) =>
            Effect.sync(() => {
              trace.push(`prepare:${req.requestId}`);
              return {
                requestId: req.requestId,
                threadId: req.threadId,
                answer: req.answer,
                grantRow: null,
                denialWindowCutoffIso: null,
              };
            }),
          commit: (prepared) =>
            Effect.sync(() => {
              trace.push(`commit:${prepared.requestId}`);
              return { grantId: `grant:${prepared.requestId}` };
            }),
          compensate: ({ requestId, grantId }) =>
            Effect.sync(() => {
              trace.push(`compensate:${requestId}:${grantId}`);
            }),
          onSettled: ({ requestId, grantId }) =>
            Effect.sync(() => {
              trace.push(`settled:${requestId}:${grantId}`);
            }),
        });
        expect(unregister).toBeDefined();

        // 1. When EventSink settlement fails, the committed grant is compensated, onSettled does
        // NOT fire, and the pending approval waiter is left live/retryable (not cancelled).
        const failExit = yield* Effect.exit(
          reconciler.answerApproval({
            threadId,
            requestId: failReqId,
            answer: "allowThread",
          }),
        );
        expect(Exit.isFailure(failExit)).toBe(true);
        expect(trace).toEqual([
          `prepare:${failReqId}`,
          `commit:${failReqId}`,
          `compensate:${failReqId}:grant:${failReqId}`,
        ]);
        expect(notified).toEqual([]);

        // 2. When EventSink settlement succeeds, no compensation runs, onSettled wakes reconcile
        // AFTER settlement, and waiters wake with allowThread.
        failSink = false;
        trace.length = 0;
        notified.length = 0;
        yield* reconciler.answerApproval({
          threadId,
          requestId: okReqId,
          answer: "allowThread",
        });
        expect(trace).toEqual([
          `prepare:${okReqId}`,
          `commit:${okReqId}`,
          `settled:${okReqId}:grant:${okReqId}`,
        ]);
        expect(notified).toEqual([{ requestId: okReqId, outcome: "allowThread" }]);
        unregister?.();
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "drifts pre-upgrade v1 configDigest to force recreate onto per-thread metadata dirs and cleans up both new and legacy host metadata on delete",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmpStateDir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-m4-upgrade-" });
          const threadId = ThreadId.make("t-upgrade-legacy");
          const projectId = ProjectId.make("p-upgrade-legacy");
          const derivedPaths = ContainerPaths.deriveContainerPaths({
            platform: "linux",
            stateDir: tmpStateDir,
            runtimeDir: undefined,
          });
          const newMeta = ContainerPaths.threadMetadataPaths(derivedPaths.stateDir, threadId);
          const legacyMeta = ContainerPaths.legacyThreadMetadataPaths(
            derivedPaths.stateDir,
            threadId,
          );

          // 1. Real pre-upgrade v1 digest differs from current v2 digest so existing containers drift and recreate.
          const v2Digest = ContainerReconciler.computeContainerConfigDigest({
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            limits: DEFAULT_CONTAINER_LIMITS,
            sharedFolders: [],
          });
          const v1Payload = [
            "v1",
            `image=${ContainerRuntime.DEFAULT_CONTAINER_IMAGE}`,
            `cpuCores=${DEFAULT_CONTAINER_LIMITS.cpuCores}`,
            `memoryGb=${DEFAULT_CONTAINER_LIMITS.memoryGb}`,
            `pidsLimit=${DEFAULT_CONTAINER_LIMITS.pidsLimit}`,
          ].join("\n");
          const legacyV1Digest = yield* Effect.promise(async () => {
            const hash = await globalThis.crypto.subtle.digest(
              "SHA-256",
              new TextEncoder().encode(v1Payload),
            );
            return Array.from(new Uint8Array(hash), (b) => b.toString(16).padStart(2, "0")).join(
              "",
            );
          });
          expect(legacyV1Digest).toMatch(/^[0-9a-f]{64}$/);
          expect(v2Digest).not.toBe(legacyV1Digest);

          // Seed both new threads/<slug>/ and legacy top-level metadata files before recreation/deletion.
          yield* fs.makeDirectory(newMeta.caDir, { recursive: true });
          yield* fs.writeFileString(newMeta.passwdPath, "noli:x:1000:1000::/home/noli:/bin/bash\n");
          yield* fs.makeDirectory(legacyMeta.caDir, { recursive: true });
          yield* fs.writeFileString(path.join(legacyMeta.caDir, "ca.crt"), "legacy-ca\n");
          yield* fs.makeDirectory(path.dirname(legacyMeta.gitPointerPath), { recursive: true });
          yield* fs.writeFileString(legacyMeta.gitPointerPath, "gitdir: /noli/gitdir\n");
          yield* fs.makeDirectory(path.dirname(legacyMeta.passwdPath), { recursive: true });
          yield* fs.writeFileString(legacyMeta.passwdPath, "legacy-passwd\n");
          yield* fs.writeFileString(legacyMeta.groupPath, "legacy-group\n");
          yield* fs.makeDirectory(legacyMeta.overlaysDir, { recursive: true });
          yield* fs.writeFileString(path.join(legacyMeta.overlaysDir, "ov"), "legacy-ov\n");
          yield* fs.makeDirectory(legacyMeta.inputsDir, { recursive: true });
          yield* fs.writeFileString(path.join(legacyMeta.inputsDir, "note.txt"), "legacy-input\n");

          const inputsLayer = ContainerInputs.layer.pipe(
            Layer.provide(Layer.succeed(ContainerPaths.ContainerPaths, derivedPaths)),
          );
          const { state, layer } = makeHarness({
            stateDir: tmpStateDir,
            extraLayers: inputsLayer,
          });
          yield* Effect.gen(function* () {
            const reconciler = yield* ContainerReconciler.ContainerReconciler;
            const store = yield* ContainerStore.ContainerStore;
            yield* reconciler.registerContainerThread({
              threadId,
              projectId,
              projectRootPath: "/repo/main",
              worktreePath: "/repo/wt-upgrade",
            });
            // Simulate a pre-upgrade running container whose stored digest was computed under v1.
            yield* store.setDesiredState(threadId, "running", "2027-01-01T00:00:00.000Z");
            yield* store.updateState(threadId, {
              containerId: "cid-pre-upgrade",
              engineId: state.connectedEngineId,
              configDigest: legacyV1Digest,
              actualState: "running",
              generation: 1,
              updatedAt: "2027-01-01T00:00:00.000Z",
            });
            const preUpgrade = yield* store.get(threadId);
            expect(preUpgrade?.configDigest).toBe(legacyV1Digest);

            // Reconciling start sees v1 != v2 configDigest, migrates legacy inputs, and recreates.
            yield* reconciler.ensureRunning(threadId);
            const afterUpgrade = yield* store.get(threadId);
            expect(afterUpgrade?.generation).toBe(2);
            expect(afterUpgrade?.configDigest).toBe(v2Digest);
            expect(state.createCalls).toBe(1);
            expect(state.removedContainers).toContain("cid-pre-upgrade");
            expect(yield* fs.readFileString(path.join(newMeta.inputsDir, "note.txt"))).toBe(
              "legacy-input\n",
            );

            // Deleting the thread cleans up BOTH threads/<slug>/ AND all legacy top-level files.
            yield* reconciler.deleteThread(threadId, { force: true });
          }).pipe(Effect.provide(layer));

          expect(yield* fs.exists(newMeta.directory)).toBe(false);
          expect(yield* fs.exists(legacyMeta.caDir)).toBe(false);
          expect(yield* fs.exists(legacyMeta.gitPointerPath)).toBe(false);
          expect(yield* fs.exists(legacyMeta.passwdPath)).toBe(false);
          expect(yield* fs.exists(legacyMeta.groupPath)).toBe(false);
          expect(yield* fs.exists(legacyMeta.overlaysDir)).toBe(false);
          expect(yield* fs.exists(legacyMeta.inputsDir)).toBe(false);
        }),
      ).pipe(Effect.provide(NodeServices.layer)),
  );
});

import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerGrant,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CommandId } from "@noli/contracts/baseSchemas";
import { isInsideConfinedWorktree } from "./ContainerSpawnGuard.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";

interface HarnessState {
  readonly records: Map<string, ContainerRecord>;
  readonly grants: Map<string, ContainerGrant>;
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
  engineUnavailable: boolean;
  stopFails: boolean;
  attachTaint: "port_squat" | null;
  unimportedCommits: number;
  postImportRemainingCommits: number;
  countFails: boolean;
  importFails: boolean;
  createStarted: Deferred.Deferred<void> | null;
  createGate: Deferred.Deferred<void> | null;
}

const makeHarness = () => {
  const state: HarnessState = {
    records: new Map(),
    grants: new Map(),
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
    engineUnavailable: false,
    stopFails: false,
    attachTaint: null,
    unimportedCommits: 0,
    postImportRemainingCommits: 0,
    countFails: false,
    importFails: false,
    createStarted: null,
    createGate: null,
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
        Effect.succeed([...state.records.values()].filter((r) => r.desiredState !== r.actualState)),
      ),
      listByProject: Effect.fn("TestStore.listByProject")((projectId) =>
        Effect.succeed(
          [...state.records.values()].filter(
            (r) => r.projectId === projectId && r.actualState !== "deleted",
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
          state.records.set(record.threadId, record);
        }),
      ),
      setDesiredState: Effect.fn("TestStore.setDesiredState")(
        (threadId, desiredState, updatedAt, options) =>
          Effect.sync(() => {
            const cur = state.records.get(threadId);
            if (cur === undefined) return false;
            if (
              options?.expectedRevision !== undefined &&
              cur.revision !== options.expectedRevision
            ) {
              return false;
            }
            if (
              desiredState !== "deleted" &&
              (cur.desiredState === "deleted" || cur.actualState === "deleted")
            ) {
              return false;
            }
            const nextForce = options?.forceDelete === true ? true : cur.forceDelete;
            if (cur.desiredState === desiredState && cur.forceDelete === nextForce) return false;
            state.records.set(threadId, {
              ...cur,
              desiredState,
              forceDelete: nextForce,
              revision: cur.revision + 1,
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
            updatedAt,
          });
          return true;
        }),
      ),
      markWorktreeRemoved: Effect.fn("TestStore.markWorktreeRemoved")((threadId, removedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
          state.records.set(threadId, { ...cur, worktreeRemovedAt: removedAt });
        }),
      ),
      updateState: Effect.fn("TestStore.updateState")((threadId, patch) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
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
      insertGrant: Effect.fn("TestStore.insertGrant")((grant) =>
        Effect.sync(() => {
          state.grants.set(grant.id, grant);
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
      registerRuntimeResource: Effect.fn("TestStore.registerRuntimeResource")(() => Effect.void),
      setRuntimeResourceDockerId: Effect.fn("TestStore.setRuntimeResourceDockerId")(
        () => Effect.void,
      ),
      removeRuntimeResource: Effect.fn("TestStore.removeRuntimeResource")(() => Effect.void),
      listRuntimeResources: Effect.fn("TestStore.listRuntimeResources")(() => Effect.succeed([])),
      isRuntimeResource: () => false,
    }),
  );

  const pathsLayer = Layer.succeed(
    ContainerPaths.ContainerPaths,
    ContainerPaths.ContainerPaths.of({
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
      prepareIsolation: Effect.fn("TestGit.prepareIsolation")((input) =>
        Effect.succeed({
          hostObjectsDir: `${input.projectRootPath}/.git/objects`,
          hostGitPointerFile: `/tmp/noli-test-ctr/gp/${input.threadId}.gitfile`,
          baseRef: ContainerGit.hostBaseKeepRef(input.threadId),
          baseCommit: "a".repeat(40),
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
      cleanupIsolation: Effect.fn("TestGit.cleanupIsolation")(() => Effect.void),
    }),
  );

  const identity = {
    uid: 1000,
    gid: 1000,
    harnessUser: "1000:1000",
    bridgeUser: "65532:1000",
  };

  const requireEngine = () =>
    state.engineUnavailable
      ? Effect.fail(new ContainerEngineUnavailable({ reason: "Docker daemon is stopped." }))
      : Effect.void;

  const runtimeLayer = Layer.succeed(
    ContainerRuntime.ContainerRuntime,
    ContainerRuntime.ContainerRuntime.of({
      connectEngine: Effect.fn("TestRuntime.connectEngine")(function* () {
        yield* requireEngine();
        return {
          connection: {
            endpoint: { socketPath: "/var/run/docker.sock", source: "known" },
          } as never,
          identity,
        };
      }),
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
        yield* requireEngine();
        if (state.createStarted !== null) {
          yield* Deferred.succeed(state.createStarted, undefined);
        }
        if (state.createGate !== null) {
          yield* Deferred.await(state.createGate);
        }
        return {
          containerId: `cid-${input.threadId}-g${input.generation}`,
          engineId: "engine-1",
          dockerEndpoint: "/var/run/docker.sock",
          toolsVolume: "noli-tools-linux-arm64-deadbeefcafe",
          homeVolume: ContainerRuntime.homeVolumeName(input.threadId),
          gitdirVolume: ContainerRuntime.gitdirVolumeName(input.threadId),
          identity,
        };
      }),
      createAndStartGitInspectContainer: Effect.fn("TestRuntime.createAndStartGitInspectContainer")(
        function* (input) {
          yield* requireEngine();
          const cid = `cid-inspect-${input.threadId}-${state.inspectContainersCreated.length + 1}`;
          state.inspectContainersCreated.push(cid);
          return {
            containerId: cid,
            dockerEndpoint: "/var/run/docker.sock",
            identity,
          };
        },
      ),
      removeGitInspectOrphan: Effect.fn("TestRuntime.removeGitInspectOrphan")(function* () {
        yield* requireEngine();
      }),
      startExistingContainer: Effect.fn("TestRuntime.startExistingContainer")(function* () {
        yield* requireEngine();
        return { status: "started", dockerEndpoint: "/var/run/docker.sock", identity } as const;
      }),
      stopContainer: Effect.fn("TestRuntime.stopContainer")(function* (cid) {
        const started = state.stopStartedByContainer.get(cid);
        if (started !== undefined) yield* Deferred.succeed(started, undefined);
        const gate = state.stopGateByContainer.get(cid);
        if (gate !== undefined) yield* Deferred.await(gate);
        if (state.stopFails) {
          return yield* new ContainerEngineUnavailable({ reason: "Docker stop failed." });
        }
        yield* requireEngine();
        state.stopped.push(cid);
      }),
      removeContainer: Effect.fn("TestRuntime.removeContainer")(function* (cid) {
        yield* requireEngine();
        state.removedContainers.push(cid);
      }),
      removeVolumes: Effect.fn("TestRuntime.removeVolumes")(function* (vols) {
        yield* requireEngine();
        state.removedVolumes.push(...vols);
      }),
      inspectContainerMetadata: () =>
        Effect.succeed({ startedAt: "2026-12-01T00:00:00.000Z", imageDigest: "sha256:test" }),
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
          // Only taint the thread's own container, never an ephemeral read-only inspect container.
          if (state.attachTaint !== null && !input.threadId.endsWith(":git-inspect")) {
            return {
              ok: false,
              tainted: true,
              taintReason: state.attachTaint,
              error: "port 18080 already in use",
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
      updatePolicy: Effect.fn("TestBroker.updatePolicy")(() => Effect.void),
      execStdioSpec: Effect.fn("TestBroker.execStdioSpec")(() =>
        Effect.succeed({ command: "/usr/local/bin/noli-container-broker", args: ["exec-stdio"] }),
      ),
    }),
  );

  const ingressLayer = Layer.succeed(
    ContainerIngress.ContainerIngress,
    ContainerIngress.ContainerIngress.of({
      identityOf: () => ({ _tag: "None" }) as never,
      attach: () => {},
      registerProviderBinding: Effect.fn("TestIngress.register")(() => Effect.void),
      unregisterProviderBinding: Effect.fn("TestIngress.unregister")(() => Effect.void),
      closeThread: Effect.fn("TestIngress.closeThread")((threadId) =>
        Effect.sync(() => {
          state.closedIngress.push(threadId);
        }),
      ),
    }),
  );

  const layer = ContainerReconciler.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        pathsLayer,
        storeLayer,
        gitLayer,
        runtimeLayer,
        brokerLayer,
        ingressLayer,
        Layer.succeed(HostProcess.Environment, {}),
      ),
    ),
    Layer.merge(storeLayer),
  );

  return { state, layer };
};

describe("ContainerReconciler M1 lifecycle and security gates", () => {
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
        expect(state.removedVolumes.length).toBe(2);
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
        const reconciler = yield* ContainerReconciler.ContainerReconciler;
        const store = yield* ContainerStore.ContainerStore;

        yield* reconciler.registerContainerThread({
          threadId,
          projectId: ProjectId.make("p-1"),
          projectRootPath: "/repo/main",
          worktreePath: "/repo/wt-tainted-del",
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

        // When import succeeds, non-forced delete of the tainted thread imports and purges cleanly.
        state.importFails = false;
        yield* reconciler.deleteThread(threadId);
        expect(state.imported).toEqual([threadId]);
        expect(state.removedVolumes.length).toBe(2);
        expect((yield* store.get(threadId))?.actualState).toBe("deleted");
      }).pipe(Effect.provide(layer));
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
        expect(state.removedVolumes.length).toBe(2);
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
        // Mark actual_state = deleted (untracking worktree), then attempt a stale upsert:
        // SQL must reject the update AND in-memory confinement roots must stay empty.
        yield* store.updateState(threadId, {
          actualState: "deleted",
          updatedAt: "2026-01-01T00:00:03.000Z",
        });
        expect(store.confinedWorktreeRoots().size).toBe(0);
        yield* store.upsert({ ...baseRecord, desiredState: "running", actualState: "running" });
        expect((yield* store.get(threadId))?.desiredState).toBe("deleted");
        expect((yield* store.get(threadId))?.actualState).toBe("deleted");
        expect(store.confinedWorktreeRoots().size).toBe(0);
      }).pipe(Effect.scoped, Effect.provide(sqliteStoreLayer));
    },
  );

  it.effect(
    "ContainerGit.importCommits fails closed when history update-ref fails before force-fetch runs",
    () => {
      const calls: Array<{ readonly command: string; readonly args: ReadonlyArray<string> }> = [];
      const headSha = "1".repeat(40);
      const prevSha = "2".repeat(40);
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
              // Container rev-parse HEAD -> headSha
              if (args.includes("rev-parse") && args.includes("HEAD^{commit}")) {
                return makeHandle(`${headSha}\n`, 0);
              }
              // Container branch list -> main
              if (args.includes("for-each-ref") && args.includes("refs/heads")) {
                return makeHandle(`main ${headSha}\n`, 0);
              }
              // Host prior imported tips -> prevSha
              if (args.includes("for-each-ref")) {
                return makeHandle(`${prevSha}\n`, 0);
              }
              // Host history pin update-ref FAILS -> must abort before fetch!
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
            threadId: ThreadId.make("t-history-guard"),
            projectRootPath: "/repo/main",
            brokerBin: "/usr/local/bin/noli-container-broker",
            controlSocketPath: "/tmp/noli-test-git/b.sock",
            containerUser: "1000:1000",
          }),
        );
        expect(Exit.isFailure(exit)).toBe(true);
        // Verify `git fetch` was NEVER invoked after history update-ref failed, and `--workdir /tmp` was passed.
        expect(calls.some((c) => c.args.includes("fetch"))).toBe(false);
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

        yield* reconciler.importAndPurgeDeleted({
          commandId: CommandId.make("cmd:discard-del"),
          threadId,
          mode: "discard",
        });
        // Wait for background operation to complete and check forceDelete persisted.
        yield* Effect.yieldNow;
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
});

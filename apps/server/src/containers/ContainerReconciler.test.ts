import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

interface HarnessState {
  readonly records: Map<string, ContainerRecord>;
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
      upsert: Effect.fn("TestStore.upsert")((record) =>
        Effect.sync(() => {
          state.records.set(record.threadId, record);
        }),
      ),
      setDesiredState: Effect.fn("TestStore.setDesiredState")((threadId, desiredState, updatedAt) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined || cur.desiredState === desiredState) return false;
          state.records.set(threadId, { ...cur, desiredState, updatedAt });
          return true;
        }),
      ),
      updateState: Effect.fn("TestStore.updateState")((threadId, patch) =>
        Effect.sync(() => {
          const cur = state.records.get(threadId);
          if (cur === undefined) return;
          state.records.set(threadId, {
            ...cur,
            containerId: patch.containerId !== undefined ? patch.containerId : cur.containerId,
            engineId: patch.engineId !== undefined ? patch.engineId : cur.engineId,
            toolsVolume: patch.toolsVolume !== undefined ? patch.toolsVolume : cur.toolsVolume,
            gitdirVolume: patch.gitdirVolume !== undefined ? patch.gitdirVolume : cur.gitdirVolume,
            homeVolume: patch.homeVolume !== undefined ? patch.homeVolume : cur.homeVolume,
            baseRef: patch.baseRef !== undefined ? patch.baseRef : cur.baseRef,
            baseCommit: patch.baseCommit !== undefined ? patch.baseCommit : cur.baseCommit,
            generation: patch.generation !== undefined ? patch.generation : cur.generation,
            actualState: patch.actualState !== undefined ? patch.actualState : cur.actualState,
            taintReason: patch.taintReason !== undefined ? patch.taintReason : cur.taintReason,
            lastError: patch.lastError !== undefined ? patch.lastError : cur.lastError,
            updatedAt: patch.updatedAt,
          });
        }),
      ),
      listActiveGrants: Effect.fn("TestStore.listActiveGrants")(() => Effect.succeed([])),
      insertGrant: Effect.fn("TestStore.insertGrant")(() => Effect.void),
      revokeGrant: Effect.fn("TestStore.revokeGrant")(() => Effect.void),
      pruneOldDeleted: Effect.fn("TestStore.pruneOldDeleted")((cutoff) =>
        Effect.sync(() => {
          state.prunedCutoffs.push(cutoff);
        }),
      ),
      confinedWorktreeRoots: () => new Set(),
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
      Layer.mergeAll(pathsLayer, storeLayer, gitLayer, runtimeLayer, brokerLayer, ingressLayer),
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
});

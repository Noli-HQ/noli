import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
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
  engineUnavailable: boolean;
  attachTaint: "port_squat" | null;
  unimportedCommits: number;
  importFails: boolean;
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
    engineUnavailable: false,
    attachTaint: null,
    unimportedCommits: 0,
    importFails: false,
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
        return {
          importedRef: ContainerGit.hostImportedThreadRef(input.threadId),
          importedCommit: "b".repeat(40),
        };
      }),
      countUnimportedCommits: Effect.fn("TestGit.countUnimportedCommits")(() =>
        Effect.succeed(state.unimportedCommits),
      ),
      cleanupIsolation: Effect.fn("TestGit.cleanupIsolation")(() => Effect.void),
    }),
  );

  const identity = {
    uid: 1000,
    gid: 1000,
    harnessUser: "1000:1000",
    bridgeUser: "65532:1000",
  };

  const runtimeLayer = Layer.succeed(
    ContainerRuntime.ContainerRuntime,
    ContainerRuntime.ContainerRuntime.of({
      connectEngine: Effect.fn("TestRuntime.connectEngine")(function* () {
        if (state.engineUnavailable) {
          return yield* new ContainerEngineUnavailable({ reason: "Docker daemon is stopped." });
        }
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
      createAndStartContainer: Effect.fn("TestRuntime.createAndStartContainer")((input) =>
        Effect.succeed({
          containerId: `cid-${input.threadId}-g${input.generation}`,
          engineId: "engine-1",
          dockerEndpoint: "/var/run/docker.sock",
          toolsVolume: "noli-tools-linux-arm64-deadbeefcafe",
          homeVolume: ContainerRuntime.homeVolumeName(input.threadId),
          gitdirVolume: ContainerRuntime.gitdirVolumeName(input.threadId),
          identity,
        }),
      ),
      startExistingContainer: Effect.fn("TestRuntime.startExistingContainer")(() =>
        Effect.succeed({ dockerEndpoint: "/var/run/docker.sock", identity }),
      ),
      stopContainer: Effect.fn("TestRuntime.stopContainer")((cid) =>
        Effect.sync(() => {
          state.stopped.push(cid);
        }),
      ),
      removeContainer: Effect.fn("TestRuntime.removeContainer")((cid) =>
        Effect.sync(() => {
          state.removedContainers.push(cid);
        }),
      ),
      removeVolumes: Effect.fn("TestRuntime.removeVolumes")((vols) =>
        Effect.sync(() => {
          state.removedVolumes.push(...vols);
        }),
      ),
    }),
  );

  const brokerLayer = Layer.succeed(
    ContainerBroker.ContainerBroker,
    ContainerBroker.ContainerBroker.of({
      ensureRunning: Effect.fn("TestBroker.ensureRunning")(() =>
        Effect.succeed("/usr/local/bin/noli-container-broker"),
      ),
      prepareCA: Effect.fn("TestBroker.prepareCA")(() =>
        Effect.succeed("-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----\n"),
      ),
      attach: Effect.fn("TestBroker.attach")(() =>
        Effect.succeed(
          state.attachTaint !== null
            ? {
                ok: false,
                tainted: true,
                taintReason: state.attachTaint,
                error: "port 18080 already in use",
              }
            : { ok: true, bridgeVersion: "0.3.0-m1", tainted: false },
        ),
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

  it.effect("keeps /noli/home and /noli/gitdir volumes across Settle and Archive", () => {
    const { state, layer } = makeHarness();
    const threadId = ThreadId.make("t-lifecycle");
    return Effect.gen(function* () {
      const reconciler = yield* ContainerReconciler.ContainerReconciler;
      const store = yield* ContainerStore.ContainerStore;

      yield* reconciler.registerContainerThread({
        threadId,
        projectId: ProjectId.make("p-1"),
        projectRootPath: "/repo/main",
        worktreePath: "/repo/wt-1",
      });

      const handle = yield* reconciler.ensureRunning(threadId);
      expect(handle.record.actualState).toBe("running");

      // Settle stops container and detaches broker, keeping containerId and both volumes.
      yield* reconciler.stopForSettle(threadId);
      const afterSettle = yield* store.get(threadId);
      expect(afterSettle?.actualState).toBe("stopped");
      expect(afterSettle?.containerId).toBe(handle.record.containerId);
      expect(state.removedVolumes).toEqual([]);

      // Archive removes container while preserving both `/noli/home` and `/noli/gitdir` volumes.
      yield* reconciler.archiveThread(threadId);
      const afterArchive = yield* store.get(threadId);
      expect(afterArchive?.actualState).toBe("absent");
      expect(afterArchive?.containerId).toBeNull();
      expect(state.removedContainers).toContain(handle.record.containerId);
      expect(state.removedVolumes).toEqual([]);
    }).pipe(Effect.provide(layer));
  });

  it.effect("marks port_squat as needs_rebuild, disconnects, and requires explicit rebuild", () => {
    const { state, layer } = makeHarness();
    const threadId = ThreadId.make("t-squat");
    state.attachTaint = "port_squat";
    return Effect.gen(function* () {
      const reconciler = yield* ContainerReconciler.ContainerReconciler;
      const store = yield* ContainerStore.ContainerStore;

      yield* reconciler.registerContainerThread({
        threadId,
        projectId: ProjectId.make("p-1"),
        projectRootPath: "/repo/main",
        worktreePath: "/repo/wt-squat",
      });

      const firstExit = yield* Effect.exit(reconciler.ensureRunning(threadId));
      expect(Exit.isFailure(firstExit)).toBe(true);
      const tainted = yield* store.get(threadId);
      expect(tainted?.actualState).toBe("needs_rebuild");
      expect(tainted?.taintReason).toBe("port_squat");
      expect(state.closedIngress).toContain(threadId);

      // Subsequent ensureRunning stays refused until rebuilt.
      state.attachTaint = null;
      const retryExit = yield* Effect.exit(reconciler.ensureRunning(threadId));
      expect(Exit.isFailure(retryExit)).toBe(true);

      // Rebuild increments generation and restores running state.
      const rebuilt = yield* reconciler.rebuildThread(threadId);
      expect(rebuilt.record.actualState).toBe("running");
      expect(rebuilt.record.generation).toBe(2);
      expect(rebuilt.record.taintReason).toBeNull();
    }).pipe(Effect.provide(layer));
  });

  it.effect("protects unimported commits on Delete before purging volumes (Council A2)", () => {
    const { state, layer } = makeHarness();
    const threadId = ThreadId.make("t-delete-guard");
    return Effect.gen(function* () {
      const reconciler = yield* ContainerReconciler.ContainerReconciler;
      yield* reconciler.registerContainerThread({
        threadId,
        projectId: ProjectId.make("p-1"),
        projectRootPath: "/repo/main",
        worktreePath: "/repo/wt-del",
      });
      yield* reconciler.ensureRunning(threadId);

      // When auto-import fails, delete refuses and preserves volumes.
      state.unimportedCommits = 2;
      state.importFails = true;
      const blocked = yield* Effect.exit(reconciler.deleteThread(threadId));
      expect(Exit.isFailure(blocked)).toBe(true);
      expect(state.removedVolumes).toEqual([]);

      // When auto-import succeeds, delete imports first, then removes container and volumes.
      state.importFails = false;
      yield* reconciler.deleteThread(threadId);
      expect(state.imported).toEqual([threadId]);
      expect(state.removedVolumes.length).toBe(2);
    }).pipe(Effect.provide(layer));
  });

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

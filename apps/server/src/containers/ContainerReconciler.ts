import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerDesiredState,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

/** M1 provider gateway hosts (scoped TLS in broker; never reachable via generic CONNECT). */
export const M1_GATEWAY_HOSTS: ReadonlyArray<string> = ["api.anthropic.com"];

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

export class ContainerReconciler extends Context.Service<
  ContainerReconciler,
  {
    /** Durably records a thread as a confined container thread (refusing Workspace: Local). */
    readonly registerContainerThread: (
      input: RegisterContainerThreadInput,
    ) => Effect.Effect<ContainerRecord, ContainerConfinementError>;
    /** Ensures the container exists, is running, and has a healthy dual-lane broker attached. */
    readonly ensureRunning: (
      threadId: ThreadId,
    ) => Effect.Effect<
      RunningContainerHandle,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Settle: detaches broker and gracefully stops container, keeping container + volumes. */
    readonly stopForSettle: (threadId: ThreadId) => Effect.Effect<void>;
    /** Archive: stops & removes container, keeping `/noli/home` AND `/noli/gitdir` volumes (A2). */
    readonly archiveThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Unarchive: marks desired_state=running and reconciles fresh container over kept volumes. */
    readonly unarchiveThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Rebuild: increments generation, replaces container cleanly, keeps `/noli/home` + `/noli/gitdir`. */
    readonly rebuildThread: (
      threadId: ThreadId,
    ) => Effect.Effect<
      RunningContainerHandle,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /**
     * Delete: auto-imports unimported commits from `/noli/gitdir` into `refs/noli/threads/<slug>`
     * (or refuses with `unimported_commits` unless `force` is true), then purges container + volumes.
     */
    readonly deleteThread: (
      threadId: ThreadId,
      options?: { readonly force?: boolean },
    ) => Effect.Effect<void, ContainerConfinementError | ContainerOperationError>;
    /** Reconciles any rows left with `desired_state != actual_state` after a crash/restart. */
    readonly reconcilePending: () => Effect.Effect<void>;
    /** Pushes updated site grants live to the broker so revoked connections close immediately. */
    readonly syncEgressPolicy: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerReconciler") {}

const nowIso = Effect.map(DateTime.now, DateTime.formatIso);

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const paths = yield* ContainerPaths.ContainerPaths;
  const env = yield* HostProcess.Environment;

  // Per-thread lock serializes transitions for one thread without blocking unrelated threads.
  const threadLocks = new Map<string, Semaphore.Semaphore>();
  const withThreadLock = <A, E, R>(threadId: string, effect: Effect.Effect<A, E, R>) => {
    let lock = threadLocks.get(threadId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      threadLocks.set(threadId, lock);
    }
    return lock.withPermits(1)(effect);
  };

  const defaultImage = env.NOLI_CONTAINER_IMAGE?.trim() || ContainerRuntime.DEFAULT_CONTAINER_IMAGE;

  const activeAllowedHosts = Effect.fnUntraced(function* (record: ContainerRecord) {
    const grants = yield* store.listActiveGrants(record.threadId, record.projectId, "site");
    return grants.map((g) => g.target);
  });

  const registerContainerThread = Effect.fn("ContainerReconciler.registerContainerThread")(
    function* (input: RegisterContainerThreadInput) {
      const realWorktree = yield* ContainerGit.assertDedicatedWorktree(
        input.projectRootPath,
        input.worktreePath,
      );
      const now = yield* nowIso;
      const record: ContainerRecord = {
        threadId: input.threadId,
        projectId: input.projectId,
        executionTarget: "container",
        workspaceMode: "bind_worktree",
        worktreePath: realWorktree,
        projectRootPath: input.projectRootPath,
        containerId: null,
        engineId: null,
        image: input.image ?? defaultImage,
        toolsVolume: null,
        gitdirVolume: ContainerRuntime.gitdirVolumeName(input.threadId),
        homeVolume: ContainerRuntime.homeVolumeName(input.threadId),
        baseRef: ContainerGit.hostBaseKeepRef(input.threadId),
        baseCommit: null,
        generation: 1,
        desiredState: "running",
        actualState: "absent",
        taintReason: null,
        lastError: null,
        createdAt: now,
        updatedAt: now,
      };
      yield* store.upsert(record);
      return record;
    },
  );

  const startAndAttachLocked = Effect.fnUntraced(function* (
    record: ContainerRecord,
    forceRecreate: boolean,
  ): Effect.fn.Return<
    RunningContainerHandle,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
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
    const dockerEndpoint = connection.endpoint.socketPath;
    const brokerBin = yield* broker.ensureRunning(dockerEndpoint);
    const allowedHosts = yield* activeAllowedHosts(record);

    let current = record;
    let containerId = forceRecreate ? null : record.containerId;
    let generation = forceRecreate ? record.generation + 1 : record.generation;

    if (forceRecreate && record.containerId !== null) {
      yield* broker.detach(record.threadId);
      yield* ingress.closeThread(record.threadId);
      yield* runtime.stopContainer(record.containerId);
      yield* runtime.removeContainer(record.containerId);
    }

    // Prepare host-only ephemeral CA before container start so `/noli/ca` has fresh PEM bytes.
    const caPem = yield* broker.prepareCA(dockerEndpoint, record.threadId, generation);

    if (containerId !== null) {
      yield* runtime.writeCABundle(record.threadId, caPem);
      const started = yield* runtime
        .startExistingContainer(containerId)
        .pipe(Effect.orElseSucceed(() => null));
      if (started === null) {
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
        image: record.image,
        worktreePath: record.worktreePath,
        hostGitPointerFile: preparedGit.hostGitPointerFile,
        hostObjectsDir: preparedGit.hostObjectsDir,
        baseCommit: preparedGit.baseCommit,
        caPem: freshCaPem,
      });
      containerId = created.containerId;
      yield* store.updateState(record.threadId, {
        containerId: created.containerId,
        engineId: created.engineId,
        toolsVolume: created.toolsVolume,
        homeVolume: created.homeVolume,
        gitdirVolume: created.gitdirVolume,
        baseRef: preparedGit.baseRef,
        baseCommit: preparedGit.baseCommit,
        generation,
        actualState: "creating",
        taintReason: null,
        lastError: null,
        updatedAt: yield* nowIso,
      });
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
        const reason = attached.taintReason ?? "bridge_error";
        yield* broker.detach(record.threadId);
        yield* ingress.closeThread(record.threadId);
        yield* runtime.stopContainer(containerId);
        yield* store.updateState(record.threadId, {
          actualState: "needs_rebuild",
          taintReason: reason,
          lastError: attached.error ?? `Container tainted: ${reason}`,
          updatedAt: yield* nowIso,
        });
        return yield* new ContainerConfinementError({
          code: "container_tainted",
          reason: `Container disconnected and marked needs_rebuild (${reason}).`,
        });
      }
      yield* store.updateState(record.threadId, {
        actualState: "failed",
        lastError: attached.error ?? "Failed to attach container bridge",
        updatedAt: yield* nowIso,
      });
      return yield* new ContainerOperationError({
        operation: "attachBridge",
        detail: attached.error ?? "Failed to attach container bridge",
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
    return {
      record: updated,
      harnessUser: identity.harnessUser,
      bridgeUser: identity.bridgeUser,
      dockerEndpoint,
      brokerBin,
    };
  });

  const ensureRunning = Effect.fn("ContainerReconciler.ensureRunning")(function* (
    threadId: ThreadId,
  ) {
    return yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") {
          return yield* new ContainerOperationError({
            operation: "ensureRunning",
            detail: `Thread ${threadId} is not registered as a container thread.`,
          });
        }
        yield* store.setDesiredState(threadId, "running", yield* nowIso);
        return yield* startAndAttachLocked(record, false);
      }),
    );
  });

  const stopForSettle = Effect.fn("ContainerReconciler.stopForSettle")(function* (
    threadId: ThreadId,
  ) {
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") return;
        yield* store.setDesiredState(threadId, "stopped", yield* nowIso);
        yield* broker.detach(threadId);
        yield* ingress.closeThread(threadId);
        if (record.containerId !== null) {
          yield* store.updateState(threadId, { actualState: "stopping", updatedAt: yield* nowIso });
          yield* runtime.stopContainer(record.containerId);
        }
        yield* store.updateState(threadId, { actualState: "stopped", updatedAt: yield* nowIso });
      }),
    );
  });

  // Archive stops & removes the container while keeping BOTH `/noli/home` and `/noli/gitdir` (A2).
  const archiveThread = Effect.fn("ContainerReconciler.archiveThread")(function* (
    threadId: ThreadId,
  ) {
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") return;
        yield* store.setDesiredState(threadId, "absent", yield* nowIso);
        yield* broker.detach(threadId);
        yield* ingress.closeThread(threadId);
        if (record.containerId !== null) {
          yield* runtime.stopContainer(record.containerId);
          yield* runtime.removeContainer(record.containerId);
        }
        yield* store.updateState(threadId, {
          containerId: null,
          actualState: "absent",
          updatedAt: yield* nowIso,
        });
      }),
    );
  });

  const unarchiveThread = Effect.fn("ContainerReconciler.unarchiveThread")(function* (
    threadId: ThreadId,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.executionTarget !== "container") return;
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
    yield* ensureRunning(threadId).pipe(Effect.ignore);
  });

  const rebuildThread = Effect.fn("ContainerReconciler.rebuildThread")(function* (
    threadId: ThreadId,
  ) {
    return yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") {
          return yield* new ContainerOperationError({
            operation: "rebuildThread",
            detail: `Thread ${threadId} is not registered as a container thread.`,
          });
        }
        yield* store.setDesiredState(threadId, "running", yield* nowIso);
        return yield* startAndAttachLocked(record, true);
      }),
    );
  });

  // Delete protects unimported commits in `/noli/gitdir` before removing volumes (Council A2).
  const deleteThread = Effect.fn("ContainerReconciler.deleteThread")(function* (
    threadId: ThreadId,
    options?: { readonly force?: boolean },
  ) {
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") return;

        if (
          options?.force !== true &&
          record.projectRootPath !== null &&
          record.baseCommit !== null &&
          record.containerId !== null
        ) {
          const started = yield* startAndAttachLocked(record, false).pipe(
            Effect.orElseSucceed(() => null),
          );
          if (started !== null) {
            const unimported = yield* git
              .countUnimportedCommits({
                threadId,
                projectRootPath: record.projectRootPath,
                brokerBin: started.brokerBin,
                controlSocketPath: paths.controlSocketPath,
                containerUser: started.harnessUser,
                baseCommit: record.baseCommit,
              })
              .pipe(Effect.orElseSucceed(() => 0));
            if (unimported > 0) {
              const imported = yield* git
                .importCommits({
                  threadId,
                  projectRootPath: record.projectRootPath,
                  brokerBin: started.brokerBin,
                  controlSocketPath: paths.controlSocketPath,
                  containerUser: started.harnessUser,
                })
                .pipe(Effect.orElseSucceed(() => null));
              if (imported === null) {
                return yield* new ContainerConfinementError({
                  code: "unimported_commits",
                  reason: `Container thread has ${unimported} unimported commit(s) that could not be imported before deletion. Import them or pass force=true.`,
                });
              }
            }
          }
        }

        yield* store.setDesiredState(threadId, "deleted", yield* nowIso);
        yield* broker.detach(threadId);
        yield* ingress.closeThread(threadId);
        if (record.containerId !== null) {
          yield* runtime.stopContainer(record.containerId);
          yield* runtime.removeContainer(record.containerId);
        }
        const volumesToRemove = [record.homeVolume, record.gitdirVolume].filter(
          (v): v is string => v !== null,
        );
        if (volumesToRemove.length > 0) {
          yield* runtime.removeVolumes(volumesToRemove);
        }
        yield* git.cleanupIsolation({
          threadId,
          projectRootPath: record.projectRootPath,
        });
        yield* store.updateState(threadId, {
          containerId: null,
          actualState: "deleted",
          taintReason: null,
          lastError: null,
          updatedAt: yield* nowIso,
        });
        threadLocks.delete(threadId);
      }),
    );
  });

  const reconcileDesired = (record: ContainerRecord) => {
    const desired: ContainerDesiredState = record.desiredState;
    switch (desired) {
      case "stopped":
        return stopForSettle(record.threadId);
      case "absent":
        return archiveThread(record.threadId);
      case "deleted":
        return deleteThread(record.threadId, { force: true }).pipe(Effect.ignore);
      case "running":
        return ensureRunning(record.threadId).pipe(Effect.ignore);
    }
  };

  const reconcilePending = Effect.fn("ContainerReconciler.reconcilePending")(function* () {
    const pending = yield* store.listPendingReconcile();
    for (const record of pending) {
      yield* reconcileDesired(record);
    }
  });

  const syncEgressPolicy = Effect.fn("ContainerReconciler.syncEgressPolicy")(function* (
    threadId: ThreadId,
  ) {
    const record = yield* store.get(threadId);
    if (record === null || record.actualState !== "running") return;
    const allowedHosts = yield* activeAllowedHosts(record);
    yield* broker
      .updatePolicy({
        threadId,
        allowedHosts,
        gatewayHosts: M1_GATEWAY_HOSTS,
      })
      .pipe(Effect.ignore);
  });

  return ContainerReconciler.of({
    registerContainerThread,
    ensureRunning,
    stopForSettle,
    archiveThread,
    unarchiveThread,
    rebuildThread,
    deleteThread,
    reconcilePending,
    syncEgressPolicy,
  });
});

export const layer = Layer.effect(ContainerReconciler, make);

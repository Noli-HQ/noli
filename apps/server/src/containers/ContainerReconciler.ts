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
import * as Duration from "effect/Duration";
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
const DELETED_ROW_RETENTION = Duration.days(30);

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
    /** Settle: records desired_state=stopped immediately, detaches broker, and stops container. */
    readonly stopForSettle: (threadId: ThreadId) => Effect.Effect<void>;
    /** Archive: records desired_state=absent immediately, removes container, keeps home + gitdir (A2). */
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
     * Delete: durably records delete intent, inspects and auto-imports any unimported commits from
     * `/noli/gitdir` (even after archive, spinning up a temporary container over the kept volume),
     * failing closed with `unimported_commits` on any uncertainty unless `force` is true.
     */
    readonly deleteThread: (
      threadId: ThreadId,
      options?: { readonly force?: boolean },
    ) => Effect.Effect<
      void,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Reconciles any rows left with `desired_state != actual_state` after a crash/restart. */
    readonly reconcilePending: () => Effect.Effect<void>;
    /** Pushes updated site grants live to the broker so revoked connections close immediately. */
    readonly syncEgressPolicy: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerReconciler") {}

const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
const errorDetail = (err: { readonly message: string }): string => err.message;

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const paths = yield* ContainerPaths.ContainerPaths;
  const env = yield* HostProcess.Environment;

  // Per-thread semaphore serializes Docker mutations for one thread. Desired-state writes always
  // commit BEFORE acquiring this semaphore so Stop/Archive/Delete record intent immediately and
  // preempt an in-flight start before it publishes `actualState = "running"` (Noli Rules #1 & #3).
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
    return yield* new ContainerConfinementError({
      code: "container_tainted",
      reason: `Container disconnected and marked needs_rebuild (${reason}).`,
    });
  });

  const startAndAttachLocked = Effect.fnUntraced(function* (
    record: ContainerRecord,
    forceRecreate: boolean,
    options?: { readonly expectedDesiredState?: ContainerDesiredState },
  ): Effect.fn.Return<
    RunningContainerHandle,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    const expectedDesired = options?.expectedDesiredState ?? "running";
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

    // Fast idempotent reuse path: if this thread already has a running container at this generation,
    // ask the broker to reuse its healthy dual-lane session in place without rotating the CA,
    // tearing down active MCP/egress streams, or racing bridge port rebind.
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
        if (latest !== null && latest.desiredState !== expectedDesired) {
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

    // Prepare host-only ephemeral CA before container start so `/noli/ca` has fresh PEM bytes.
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
        return yield* handleTaintedAttachment(record.threadId, containerId, attached);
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

    // Re-check desired_state before publishing `running`: if Stop/Archive/Delete arrived while
    // slow container startup ran, tear back down instead of overwriting the newer intent.
    const latestBeforePublish = yield* store.get(record.threadId);
    if (latestBeforePublish !== null && latestBeforePublish.desiredState !== expectedDesired) {
      yield* broker.detach(record.threadId);
      yield* ingress.closeThread(record.threadId);
      yield* runtime.stopContainer(containerId).pipe(Effect.ignore);
      yield* store.updateState(record.threadId, {
        containerId,
        generation,
        actualState: "stopped",
        updatedAt: yield* nowIso,
      });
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
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "ensureRunning",
        detail: `Thread ${threadId} is not registered as a container thread.`,
      });
    }
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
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
        if (record.desiredState !== "running") {
          return yield* new ContainerOperationError({
            operation: "ensureRunning",
            detail: `Container start superseded by desired state ${record.desiredState}.`,
          });
        }
        return yield* startAndAttachLocked(record, false);
      }),
    );
  });

  const stopForSettle = Effect.fn("ContainerReconciler.stopForSettle")(function* (
    threadId: ThreadId,
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    // Commit desired state immediately outside the lock so it preempts any in-flight start.
    yield* store.setDesiredState(threadId, "stopped", yield* nowIso);
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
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
            // Keep desired_state=stopped != actual_state so reconcilePending retries once Docker returns.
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
      }),
    );
  });

  // Archive stops & removes the container while keeping BOTH `/noli/home` and `/noli/gitdir` (A2).
  const archiveThread = Effect.fn("ContainerReconciler.archiveThread")(function* (
    threadId: ThreadId,
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    yield* store.setDesiredState(threadId, "absent", yield* nowIso);
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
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
            // Retain containerId and keep actual_state != absent so reconcilePending retries cleanly.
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
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "rebuildThread",
        detail: `Thread ${threadId} is not registered as a container thread.`,
      });
    }
    yield* store.setDesiredState(threadId, "running", yield* nowIso);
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
        return yield* startAndAttachLocked(record, true);
      }),
    );
  });

  // Delete protects unimported commits in `/noli/gitdir` before removing volumes (Council A2).
  // Even after Archive (`containerId === null`), spins up a temporary container over the preserved
  // `gitdirVolume` to inspect and import commits, failing closed on any uncertainty unless forced.
  const deleteThread = Effect.fn("ContainerReconciler.deleteThread")(function* (
    threadId: ThreadId,
    options?: { readonly force?: boolean },
  ) {
    const existing = yield* store.get(threadId);
    if (existing === null || existing.executionTarget !== "container") return;
    // Durably commit delete intent outside the lock so crash/Docker-down retries automatically.
    yield* store.setDesiredState(threadId, "deleted", yield* nowIso);
    yield* withThreadLock(
      threadId,
      Effect.gen(function* () {
        const record = yield* store.get(threadId);
        if (record === null || record.executionTarget !== "container") return;
        if (record.actualState === "deleted") return;

        let activeContainerId = record.containerId;

        if (
          options?.force !== true &&
          record.gitdirVolume !== null &&
          record.projectRootPath !== null &&
          record.baseCommit !== null
        ) {
          const started = yield* startAndAttachLocked(record, false, {
            expectedDesiredState: "deleted",
          }).pipe(
            Effect.catch((err) =>
              Effect.gen(function* () {
                const detail = errorDetail(err);
                yield* store.updateState(threadId, {
                  lastError: detail,
                  updatedAt: yield* nowIso,
                });
                return yield* new ContainerConfinementError({
                  code: "unimported_commits",
                  reason: `Cannot verify or import unimported commits from ${record.gitdirVolume} before deletion (${detail}). Preserving volumes until Docker/container is available or deletion is forced.`,
                });
              }),
            ),
          );
          activeContainerId = started.record.containerId;

          const unimported = yield* git
            .countUnimportedCommits({
              threadId,
              projectRootPath: record.projectRootPath,
              brokerBin: started.brokerBin,
              controlSocketPath: paths.controlSocketPath,
              containerUser: started.harnessUser,
              baseCommit: record.baseCommit,
            })
            .pipe(
              Effect.catch((err) =>
                Effect.gen(function* () {
                  yield* store.updateState(threadId, {
                    lastError: err.message,
                    updatedAt: yield* nowIso,
                  });
                  return yield* new ContainerConfinementError({
                    code: "unimported_commits",
                    reason: `Could not count unimported commits before deletion (${err.message}). Preserving volumes unless deletion is forced.`,
                  });
                }),
              ),
            );

          if (unimported > 0) {
            yield* git
              .importCommits({
                threadId,
                projectRootPath: record.projectRootPath,
                brokerBin: started.brokerBin,
                controlSocketPath: paths.controlSocketPath,
                containerUser: started.harnessUser,
              })
              .pipe(
                Effect.catch((err) =>
                  Effect.gen(function* () {
                    yield* store.updateState(threadId, {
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
          }
        }

        yield* broker.detach(threadId);
        yield* ingress.closeThread(threadId);

        const cleanupErr = yield* Effect.gen(function* () {
          if (activeContainerId !== null) {
            yield* runtime.stopContainer(activeContainerId);
            yield* runtime.removeContainer(activeContainerId);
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
          // Leave desired_state=deleted != actual_state so reconcilePending finishes cleanup later.
          yield* store.updateState(threadId, {
            containerId: activeContainerId,
            lastError: errorDetail(cleanupErr),
            updatedAt: yield* nowIso,
          });
          return yield* cleanupErr;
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
        // Never force-delete on startup reconciliation: unimported commits stay protected.
        return deleteThread(record.threadId, { force: false }).pipe(Effect.ignore);
      case "running":
        return ensureRunning(record.threadId).pipe(Effect.ignore);
    }
  };

  const reconcilePending = Effect.fn("ContainerReconciler.reconcilePending")(function* () {
    const pending = yield* store.listPendingReconcile();
    for (const record of pending) {
      yield* reconcileDesired(record);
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

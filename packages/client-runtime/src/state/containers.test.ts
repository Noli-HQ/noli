import { describe, expect, it, vi } from "@effect/vitest";
import { CommandId, EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerBlockedEntry,
  ContainerEffectiveGrant,
  ContainerEngineStatus,
  ContainerOperationRecord,
  ContainerThreadSnapshot,
} from "@noli/contracts/containers";
import { WS_METHODS } from "@noli/contracts/rpc";
import type { ServerConfig } from "@noli/contracts/server";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";

import {
  AVAILABLE_CONNECTION_STATE,
  PrimaryConnectionTarget,
  type PreparedConnection,
  type SupervisorConnectionState,
} from "../connection/model.ts";
import * as EnvironmentRegistry from "../connection/registry.ts";
import * as EnvironmentSupervisor from "../connection/supervisor.ts";
import type * as RpcSession from "../rpc/session.ts";
import {
  applyContainerStateEvent,
  CONTAINER_RECENT_OPERATIONS_MAX,
  createContainerEnvironmentAtoms,
  createContainerOpsTracker,
  mergeContainerBlockedPage,
  NOTIFIED_OP_IDS_MAX,
  projectContainerWallState,
  reconcileOperations,
  resolveContainerDisplayState,
  SNAPSHOT_OP_STALE_MS,
  type ContainerPendingOp,
} from "./containers.ts";
import { threadKey } from "./entities.ts";
import {
  resolveThreadListRowStatus,
  resolveThreadListStatus,
  shouldRecedeThreadListRow,
  type ThreadListStatusInput,
} from "./threadStatus.ts";

const ENV_ID = EnvironmentId.make("env-local");
const PROJECT_ID = ProjectId.make("proj-1");
const THREAD_ID = ThreadId.make("thread-1");
const THREAD_KEY = threadKey({ environmentId: ENV_ID, threadId: THREAD_ID });

function makeGrant(
  id: string,
  target: string,
  overrides: Partial<ContainerEffectiveGrant> = {},
): ContainerEffectiveGrant {
  return {
    id: `thread:site:${id}`,
    origin: "thread",
    grantId: id,
    kind: "site",
    target,
    mode: null,
    createdAt: "2027-01-01T12:00:00.000Z",
    ...overrides,
  };
}

function makeBlocked(
  id: string,
  hostPort: string,
  lastSeenAt: string,
  count = 1,
): ContainerBlockedEntry {
  return {
    id,
    hostPort,
    count,
    lastSeenAt,
    allowable: true,
    denyReason: null,
  };
}

function makeSnapshot(overrides: Partial<ContainerThreadSnapshot> = {}): ContainerThreadSnapshot {
  return {
    record: {
      threadId: THREAD_ID,
      projectId: PROJECT_ID,
      executionTarget: "container",
      workspaceMode: "bind_worktree",
      worktreePath: "/home/user/worktrees/thread-1",
      projectRootPath: "/home/user/repo",
      containerId: "ctr-1",
      engineId: "eng-1",
      image: "noli-box:latest",
      toolsVolume: "vol-tools",
      gitdirVolume: "vol-gitdir",
      homeVolume: "vol-home",
      baseRef: "main",
      baseCommit: "abc123",
      generation: 1,
      revision: 1,
      desiredRevision: 1,
      configDigest: "sha256:digest",
      forceDelete: false,
      deleteBlockedReason: null,
      worktreeRemovedAt: null,
      desiredState: "running",
      actualState: "running",
      taintReason: null,
      lastError: null,
      createdAt: "2027-01-01T12:00:00.000Z",
      updatedAt: "2027-01-01T12:00:00.000Z",
    },
    engineStatus: {
      status: "ready",
      product: "desktop",
      endpoint: "/var/run/docker.sock",
      retainedDeletes: 0,
      checkedAt: "2027-01-01T12:00:00.000Z",
    },
    startedAt: "2027-01-01T12:00:01.000Z",
    imageDigest: "sha256:image",
    grants: [makeGrant("g1", "registry.npmjs.org")],
    accounts: [],
    ports: [],
    blocked: [],
    blockedTotal: 0,
    blockedNextCursor: null,
    unimportedCommits: 0,
    uncommittedFiles: 0,
    recentOperations: [],
    omitted: [],
    pendingRestart: false,
    hostFork: null,
    ...overrides,
  };
}

function makeStatusInput(overrides: Partial<ThreadListStatusInput> = {}): ThreadListStatusInput {
  return {
    hasPendingApprovals: false,
    hasPendingUserInput: false,
    pendingSubagentRequest: null,
    pendingGuestMessageCount: 0,
    runtime: null,
    blockedOnThreadWait: false,
    connectionPhase: "connected",
    remoteWorking: false,
    containerStatus: null,
    ...overrides,
  };
}

describe("reconcileOperations and ContainerOpsTracker (v3 §5.3 regressions)", () => {
  it("reports a delayed failure once across unmount/reconnect and never replays it on a second reconnect", () => {
    let clockMs = Date.parse("2027-01-01T12:00:00.000Z");
    const tracker = createContainerOpsTracker({ now: () => clockMs });
    const onFailure = vi.fn();
    tracker.onFailure(onFailure);

    const cmd1 = CommandId.make("cmd-revoke-1");
    tracker.registerPending(THREAD_KEY, {
      commandId: cmd1,
      kind: "revoke_grant",
      grantId: "g1",
    });
    tracker.markAccepted(THREAD_KEY, cmd1);

    const beforeUnmount = projectContainerWallState(
      makeSnapshot({ grants: [makeGrant("g1", "registry.npmjs.org")] }),
      tracker.get(THREAD_KEY).pendingOps,
    );
    expect(beforeUnmount.sites[0]?.revoking).toBe(true);

    // Panel unmounts (`idleTtlMs: 0`); server fails cmd1 while unsubscribed.
    clockMs += 5_000;
    const failedOp: ContainerOperationRecord = {
      commandId: cmd1,
      kind: "revoke_grant",
      status: "failed",
      updatedAt: "2027-01-01T12:00:05.000Z",
      error: "broker busy",
      grantId: "g1",
    };
    const reconnectSnapshot = makeSnapshot({
      grants: [makeGrant("g1", "registry.npmjs.org")],
      recentOperations: [failedOp],
    });

    // Remount receives authoritative snapshot carrying the failed operation.
    tracker.reconcileFromEvent(THREAD_KEY, { type: "snapshot", snapshot: reconnectSnapshot });
    const afterReconnect = projectContainerWallState(
      reconnectSnapshot,
      tracker.get(THREAD_KEY).pendingOps,
    );
    expect(afterReconnect.sites[0]?.revoking).toBe(false);
    expect(onFailure).toHaveBeenCalledTimes(1);
    expect(onFailure).toHaveBeenCalledWith({
      commandId: cmd1,
      kind: "revoke_grant",
      error: "broker busy",
      grantId: "g1",
      environmentId: ENV_ID,
      threadId: THREAD_ID,
    });

    // Second reconnect snapshot with identical recentOperations must not re-fire the toast.
    clockMs += 2_000;
    tracker.reconcileFromEvent(THREAD_KEY, { type: "snapshot", snapshot: reconnectSnapshot });
    expect(onFailure).toHaveBeenCalledTimes(1);
  });

  it("keeps an in-flight operation active across unmount/remount until an update settles it", () => {
    const nowMs = Date.parse("2027-01-01T12:01:00.000Z");
    const tracker = createContainerOpsTracker({ now: () => nowMs });
    const cmd2 = CommandId.make("cmd-rebuild-2");

    tracker.registerPending(THREAD_KEY, {
      commandId: cmd2,
      kind: "rebuild",
      clearHome: false,
    });
    tracker.markAccepted(THREAD_KEY, cmd2);

    // Remount receives snapshot while rebuild is still running on the server.
    const remountSnapshot = makeSnapshot({
      recentOperations: [
        {
          commandId: cmd2,
          kind: "rebuild",
          status: "pending",
          updatedAt: "2027-01-01T12:01:00.000Z",
        },
      ],
    });
    tracker.reconcileFromEvent(THREAD_KEY, { type: "snapshot", snapshot: remountSnapshot });
    expect(
      projectContainerWallState(remountSnapshot, tracker.get(THREAD_KEY).pendingOps).rebuilding,
    ).toBe(true);

    // Subsequent update settles cmd2 as succeeded.
    tracker.reconcileFromEvent(THREAD_KEY, {
      type: "update",
      settledOperations: [
        {
          commandId: cmd2,
          kind: "rebuild",
          status: "succeeded",
          updatedAt: "2027-01-01T12:01:12.000Z",
        },
      ],
    });
    expect(
      projectContainerWallState(remountSnapshot, tracker.get(THREAD_KEY).pendingOps).rebuilding,
    ).toBe(false);
    expect(tracker.get(THREAD_KEY).pendingOps.size).toBe(0);
  });

  it("isolates overlapping opposing grant/revoke ops strictly by grantId", () => {
    const nowMs = Date.parse("2027-01-01T12:02:00.000Z");
    const cmd1 = CommandId.make("cmd-revoke-g1");
    const cmd2 = CommandId.make("cmd-grant-g2");

    const initialPending = new Map<CommandId, ContainerPendingOp>([
      [
        cmd1,
        {
          commandId: cmd1,
          kind: "revoke_grant",
          grantId: "g1",
          createdAtMs: nowMs,
          accepted: true,
        },
      ],
      [
        cmd2,
        {
          commandId: cmd2,
          kind: "grant_site",
          host: "api.example.com",
          scope: "thread",
          createdAtMs: nowMs,
          accepted: true,
        },
      ],
    ]);

    // cmd2 settles with grantId "g2" for the SAME host while cmd1 revoking "g1" is still pending.
    const afterGrant = reconcileOperations(
      initialPending,
      [],
      [
        {
          commandId: cmd2,
          kind: "grant_site",
          status: "succeeded",
          updatedAt: "2027-01-01T12:02:01.000Z",
          grantId: "g2",
        },
      ],
      "delta",
      nowMs + 1_000,
    );
    const snapshotWithBoth = makeSnapshot({
      grants: [makeGrant("g1", "api.example.com"), makeGrant("g2", "api.example.com")],
    });
    const wallWhilePending = projectContainerWallState(snapshotWithBoth, afterGrant.pendingOps);
    expect(wallWhilePending.sites.map((row) => [row.grantId, row.revoking])).toEqual([
      ["g1", true],
      ["g2", false],
    ]);

    // Failing cmd1 restores only "g1" without affecting "g2".
    const afterRevokeFail = reconcileOperations(
      afterGrant.pendingOps,
      afterGrant.notifiedOpIds,
      [
        {
          commandId: cmd1,
          kind: "revoke_grant",
          status: "failed",
          updatedAt: "2027-01-01T12:02:02.000Z",
          error: "teardown timed out",
          grantId: "g1",
        },
      ],
      "delta",
      nowMs + 2_000,
    );
    expect(afterRevokeFail.failureNotices).toHaveLength(1);
    expect(afterRevokeFail.failureNotices[0]?.grantId).toBe("g1");
    const wallAfterFail = projectContainerWallState(snapshotWithBoth, afterRevokeFail.pendingOps);
    expect(wallAfterFail.sites.map((row) => [row.grantId, row.revoking])).toEqual([
      ["g1", false],
      ["g2", false],
    ]);
  });

  it("prunes stale accepted ops absent from snapshots while keeping unaccepted RPCs and bounding notifiedOpIds", () => {
    const baseMs = Date.parse("2027-01-01T12:00:00.000Z");
    const staleCmd = CommandId.make("cmd-stale");
    const inFlightCmd = CommandId.make("cmd-inflight");
    const pending = new Map<CommandId, ContainerPendingOp>([
      [
        staleCmd,
        {
          commandId: staleCmd,
          kind: "restart",
          createdAtMs: baseMs,
          accepted: true,
        },
      ],
      [
        inFlightCmd,
        {
          commandId: inFlightCmd,
          kind: "import_commits",
          createdAtMs: baseMs,
          accepted: false,
        },
      ],
    ]);

    const afterStale = reconcileOperations(
      pending,
      [],
      [],
      "snapshot",
      baseMs + SNAPSHOT_OP_STALE_MS,
    );
    expect(afterStale.pendingOps.has(staleCmd)).toBe(false);
    expect(afterStale.pendingOps.has(inFlightCmd)).toBe(true);

    // FIFO cap at 64 notified IDs.
    let notified: ReadonlyArray<CommandId> = [];
    for (let i = 0; i < NOTIFIED_OP_IDS_MAX + 10; i += 1) {
      const id = CommandId.make(`cmd-${i}`);
      const res = reconcileOperations(
        new Map(),
        notified,
        [
          {
            commandId: id,
            kind: "restart",
            status: "succeeded",
            updatedAt: "2027-01-01T12:00:00.000Z",
          },
        ],
        "delta",
        baseMs,
      );
      notified = res.notifiedOpIds;
    }
    expect(notified).toHaveLength(NOTIFIED_OP_IDS_MAX);
    expect(notified[0]).toBe(CommandId.make("cmd-10"));
    expect(notified.at(-1)).toBe(CommandId.make(`cmd-${NOTIFIED_OP_IDS_MAX + 9}`));
  });

  it("does not prune a fresh accepted op on a sparse snapshot with clock skew, but prunes once the ring is full", () => {
    const clientNowMs = Date.parse("2027-01-01T12:00:00.000Z");
    const freshCmd = CommandId.make("cmd-fresh-accepted");
    const pending = new Map<CommandId, ContainerPendingOp>([
      [
        freshCmd,
        {
          commandId: freshCmd,
          kind: "import_commits",
          createdAtMs: clientNowMs,
          accepted: true,
        },
      ],
    ]);

    // Server clock is 10s ahead of client clock, with only 1 settled op (ring not full).
    const sparseSnapshot = reconcileOperations(
      pending,
      [],
      [
        {
          commandId: CommandId.make("cmd-prior"),
          kind: "restart",
          status: "succeeded",
          updatedAt: "2027-01-01T12:00:10.000Z",
        },
      ],
      "snapshot",
      clientNowMs + 500,
    );
    expect(sparseSnapshot.pendingOps.has(freshCmd)).toBe(true);

    // Once the ring holds CONTAINER_RECENT_OPERATIONS_MAX settled entries all newer than the
    // accepted op, snapshot reconciliation safely prunes the evicted op.
    const fullRingOps: ContainerOperationRecord[] = Array.from(
      { length: CONTAINER_RECENT_OPERATIONS_MAX },
      (_, index) => ({
        commandId: CommandId.make(`cmd-ring-${index}`),
        kind: "restart",
        status: "succeeded",
        updatedAt: `2027-01-01T12:00:${String(5 + index).padStart(2, "0")}.000Z`,
      }),
    );
    const fullRingSnapshot = reconcileOperations(
      pending,
      [],
      fullRingOps,
      "snapshot",
      clientNowMs + 10_000,
    );
    expect(fullRingSnapshot.pendingOps.has(freshCmd)).toBe(false);
  });

  it("retains settledErrors for failed operations and drops overflow settled ops while preserving pending ops when ring is full", () => {
    const baseMs = Date.parse("2027-01-01T12:00:00.000Z");
    const tracker = createContainerOpsTracker({ now: () => baseMs });
    const cmdFail = CommandId.make("cmd-cleanup-fail");
    tracker.registerPending(THREAD_KEY, { commandId: cmdFail, kind: "import_commits" });
    tracker.markAccepted(THREAD_KEY, cmdFail);

    tracker.reconcileFromEvent(THREAD_KEY, {
      type: "update",
      settledOperations: [
        {
          commandId: cmdFail,
          kind: "import_commits",
          status: "failed",
          updatedAt: "2027-01-01T12:00:02.000Z",
          error: "merge conflict in worktree",
        },
      ],
    });
    expect(tracker.get(THREAD_KEY).pendingOps.has(cmdFail)).toBe(false);
    expect(tracker.get(THREAD_KEY).settledErrors.get(cmdFail)).toBe("merge conflict in worktree");

    // When pending entries already fill CONTAINER_RECENT_OPERATIONS_MAX, settled entries must
    // drop completely (never `settled.slice(-0)` keeping every settled op).
    const fullPending: ContainerOperationRecord[] = Array.from(
      { length: CONTAINER_RECENT_OPERATIONS_MAX },
      (_, index) => ({
        commandId: CommandId.make(`pending-${index}`),
        kind: "restart",
        status: "pending",
        updatedAt: `2027-01-01T12:00:${String(index).padStart(2, "0")}.000Z`,
      }),
    );
    const snapshot = makeSnapshot({ recentOperations: fullPending });
    const updated = applyContainerStateEvent(snapshot, {
      type: "update",
      settledOperations: [
        {
          commandId: CommandId.make("settled-overflow"),
          kind: "restart",
          status: "succeeded",
          updatedAt: "2027-01-01T12:01:00.000Z",
        },
      ],
    })!;
    expect(updated.recentOperations).toHaveLength(CONTAINER_RECENT_OPERATIONS_MAX);
    expect(updated.recentOperations.every((op) => op.status === "pending")).toBe(true);
  });

  it("clears stale accepted deleted-cleanup ops absent from refreshed pendingCleanups without touching live import ops", () => {
    const tracker = createContainerOpsTracker({
      now: () => Date.parse("2027-01-01T12:00:00.000Z"),
    });
    const deletedThread = ThreadId.make("thread-deleted-gone");
    const stillPendingThread = ThreadId.make("thread-deleted-still-listed");
    const liveThread = ThreadId.make("thread-live-import");
    const deletedKey = threadKey({ environmentId: ENV_ID, threadId: deletedThread });
    const stillPendingKey = threadKey({ environmentId: ENV_ID, threadId: stillPendingThread });
    const liveKey = threadKey({ environmentId: ENV_ID, threadId: liveThread });

    const cmdGone = CommandId.make("cmd-deleted-gone");
    const cmdListed = CommandId.make("cmd-deleted-listed");
    const cmdLive = CommandId.make("cmd-live-import");

    tracker.registerPending(deletedKey, {
      commandId: cmdGone,
      kind: "import_commits",
      deletedCleanup: true,
    });
    tracker.markAccepted(deletedKey, cmdGone);

    tracker.registerPending(stillPendingKey, {
      commandId: cmdListed,
      kind: "import_commits",
      deletedCleanup: true,
    });
    tracker.markAccepted(stillPendingKey, cmdListed);

    tracker.registerPending(liveKey, { commandId: cmdLive, kind: "import_commits" });
    tracker.markAccepted(liveKey, cmdLive);

    tracker.clearMissingPendingCleanups(ENV_ID, new Set([stillPendingThread]));

    expect(tracker.get(deletedKey).pendingOps.size).toBe(0);
    expect(tracker.get(stillPendingKey).pendingOps.has(cmdListed)).toBe(true);
    expect(tracker.get(liveKey).pendingOps.has(cmdLive)).toBe(true);
  });
});

describe("createContainerEnvironmentAtoms pendingCleanups live refresh", () => {
  it.effect(
    "refreshes pendingCleanups only on engineStatusLive changes and isolates state across AtomRegistry instances",
    () =>
      Effect.gen(function* () {
        const enginePubSub = yield* PubSub.unbounded<ContainerEngineStatus>();
        const engineSubStarted = yield* Queue.unbounded<void>();
        const listPendingCalls = yield* Queue.unbounded<number>();
        let callCount = 0;

        const client = {
          [WS_METHODS.subscribeContainerEngineStatus]: () =>
            Stream.unwrap(
              Effect.gen(function* () {
                const subscription = yield* PubSub.subscribe(enginePubSub);
                yield* Queue.offer(engineSubStarted, undefined);
                return Stream.fromSubscription(subscription);
              }),
            ),
          [WS_METHODS.containerListPendingCleanups]: () =>
            Effect.gen(function* () {
              callCount += 1;
              yield* Queue.offer(listPendingCalls, callCount);
              return { entries: [] };
            }),
        } as unknown as RpcSession.RpcSession["client"];

        const supervisorState = yield* SubscriptionRef.make<SupervisorConnectionState>({
          ...AVAILABLE_CONNECTION_STATE,
          desired: true,
          network: "online",
          phase: "connected",
          attempt: 1,
          generation: 1,
        });
        const supervisorSession = yield* SubscriptionRef.make(
          Option.some({
            client,
            initialConfig: Effect.succeed({
              environment: { capabilities: { containers: true } },
            } as unknown as ServerConfig),
          } as unknown as RpcSession.RpcSession),
        );
        const supervisor = EnvironmentSupervisor.EnvironmentSupervisor.of({
          target: new PrimaryConnectionTarget({
            environmentId: ENV_ID,
            label: "Local",
            httpBaseUrl: "https://local.example.test",
            wsBaseUrl: "wss://local.example.test",
          }),
          state: supervisorState,
          session: supervisorSession,
          prepared: yield* SubscriptionRef.make<Option.Option<PreparedConnection>>(Option.none()),
          connect: Effect.void,
          disconnect: Effect.void,
          retryNow: Effect.void,
        } satisfies EnvironmentSupervisor.EnvironmentSupervisor["Service"]);
        const run: EnvironmentRegistry.EnvironmentRegistry["Service"]["run"] = (
          _environmentId,
          effect,
        ) => Effect.provideService(effect, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
        const followStream: EnvironmentRegistry.EnvironmentRegistry["Service"]["followStream"] = (
          _environmentId,
          stream,
        ) => Stream.provideService(stream, EnvironmentSupervisor.EnvironmentSupervisor, supervisor);
        const environmentRegistry = EnvironmentRegistry.EnvironmentRegistry.of({
          run,
          followStream,
          stateChanges: () => SubscriptionRef.changes(supervisorState),
        } as unknown as EnvironmentRegistry.EnvironmentRegistry["Service"]);

        const runtime = Atom.runtime(
          Layer.succeed(EnvironmentRegistry.EnvironmentRegistry, environmentRegistry),
        );
        const atoms = createContainerEnvironmentAtoms(runtime);
        const pendingAtom = atoms.pendingCleanups({ environmentId: ENV_ID, input: {} });
        const liveAtom = atoms.engineStatusLive({ environmentId: ENV_ID, input: {} });

        const mountRegistry = () =>
          Effect.gen(function* () {
            const registry = AtomRegistry.make();
            const firstSuccess = yield* Deferred.make<void>();
            const liveEvents = yield* Queue.unbounded<ContainerEngineStatus>();
            const unsubPending = registry.subscribe(
              pendingAtom,
              (result) => {
                if (AsyncResult.isSuccess(result)) {
                  Deferred.doneUnsafe(firstSuccess, Exit.void);
                }
              },
              { immediate: true },
            );
            const unsubLive = registry.subscribe(
              liveAtom,
              (result) => {
                if (AsyncResult.isSuccess(result)) {
                  Queue.offerUnsafe(liveEvents, result.value);
                }
              },
              { immediate: true },
            );
            const dispose = () => {
              unsubPending();
              unsubLive();
              registry.dispose();
            };
            return { registry, firstSuccess, liveEvents, dispose };
          });

        const first = yield* mountRegistry();
        yield* Effect.addFinalizer(() => Effect.sync(first.dispose));

        expect(yield* Queue.take(listPendingCalls)).toBe(1);
        yield* Deferred.await(first.firstSuccess);
        yield* Queue.take(engineSubStarted);

        // Initial engineStatusLive snapshot must NOT trigger a redundant refetch.
        yield* PubSub.publish(enginePubSub, {
          status: "ready",
          product: "desktop",
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 2,
          checkedAt: "2027-01-01T12:00:00.000Z",
        });
        yield* Queue.take(first.liveEvents);
        yield* Effect.yieldNow;
        expect(callCount).toBe(1);

        // Identical status + retainedDeletes (new checkedAt) must NOT refetch.
        yield* PubSub.publish(enginePubSub, {
          status: "ready",
          product: "desktop",
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 2,
          checkedAt: "2027-01-01T12:00:05.000Z",
        });
        yield* Queue.take(first.liveEvents);
        yield* Effect.yieldNow;
        expect(callCount).toBe(1);

        // Changing retainedDeletes bumps the trigger and runs a second pendingCleanups query.
        yield* PubSub.publish(enginePubSub, {
          status: "ready",
          product: "desktop",
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 1,
          checkedAt: "2027-01-01T12:00:10.000Z",
        });
        yield* Queue.take(first.liveEvents);
        expect(yield* Queue.take(listPendingCalls)).toBe(2);

        first.dispose();

        // A separate AtomRegistry sharing the same atoms instance keeps isolated liveKey state:
        // its initial snapshot ("docker_stopped:1") differs from first's last ("ready:1") yet
        // must NOT trigger a redundant refetch until its own subsequent change.
        const second = yield* mountRegistry();
        yield* Effect.addFinalizer(() => Effect.sync(second.dispose));

        expect(yield* Queue.take(listPendingCalls)).toBe(3);
        yield* Deferred.await(second.firstSuccess);
        yield* Queue.take(engineSubStarted);

        yield* PubSub.publish(enginePubSub, {
          status: "docker_stopped",
          product: null,
          endpoint: null,
          canLaunchEngine: true,
          detail: null,
          retainedDeletes: 1,
          checkedAt: "2027-01-01T12:00:15.000Z",
        });
        yield* Queue.take(second.liveEvents);
        yield* Effect.yieldNow;
        expect(callCount).toBe(3);

        yield* PubSub.publish(enginePubSub, {
          status: "ready",
          product: "desktop",
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 0,
          checkedAt: "2027-01-01T12:00:20.000Z",
        });
        yield* Queue.take(second.liveEvents);
        expect(yield* Queue.take(listPendingCalls)).toBe(4);
      }).pipe(Effect.scoped),
  );
});

describe("applyContainerStateEvent and mergeContainerBlockedPage", () => {
  it("preserves object identity of unchanged sections and merges blocked entries newest-first", () => {
    const initial = makeSnapshot({
      blocked: [
        makeBlocked("b1", "a.example:443", "2027-01-01T12:00:01.000Z", 1),
        makeBlocked("b2", "b.example:443", "2027-01-01T12:00:02.000Z", 1),
      ],
      blockedTotal: 2,
    });
    const afterUpdate = applyContainerStateEvent(initial, {
      type: "update",
      blockedAddedOrUpdated: [
        makeBlocked("b1", "a.example:443", "2027-01-01T12:00:05.000Z", 2),
        makeBlocked("b3", "c.example:443", "2027-01-01T12:00:04.000Z", 1),
      ],
      blockedTotal: 3,
    })!;

    expect(afterUpdate.grants).toBe(initial.grants);
    expect(afterUpdate.accounts).toBe(initial.accounts);
    expect(afterUpdate.ports).toBe(initial.ports);
    expect(afterUpdate.blocked.map((entry) => [entry.id, entry.count])).toEqual([
      ["b1", 2],
      ["b3", 1],
      ["b2", 1],
    ]);

    const afterPage = mergeContainerBlockedPage(afterUpdate, {
      entries: [
        makeBlocked("b2", "b.example:443", "2027-01-01T12:00:02.000Z", 1),
        makeBlocked("b0", "z.example:443", "2027-01-01T12:00:00.000Z", 1),
      ],
      total: 4,
      nextCursor: null,
    });
    expect(afterPage.blocked.map((entry) => entry.id)).toEqual(["b1", "b3", "b2", "b0"]);
    expect(afterPage.blockedTotal).toBe(4);
    expect(afterPage.blockedNextCursor).toBeNull();
  });

  it("keeps blockedNextCursor intact across live arrivals and clears it when tail rows are evicted", () => {
    const initialTen = Array.from({ length: 10 }, (_, index) =>
      makeBlocked(
        `b${10 - index}`,
        `h${10 - index}.example:443`,
        `2027-01-01T12:00:${String(10 - index).padStart(2, "0")}.000Z`,
      ),
    );
    const snapshot = makeSnapshot({
      blocked: initialTen,
      blockedTotal: 15,
      blockedNextCursor: "cursor-after-b1",
    });

    // Normal live arrival grows past 10 without evicting b1, keeping the pagination cursor valid.
    const withEleventh = applyContainerStateEvent(snapshot, {
      type: "update",
      blockedAddedOrUpdated: [makeBlocked("b11", "h11.example:443", "2027-01-01T12:00:11.000Z")],
      blockedTotal: 16,
    })!;
    expect(withEleventh.blocked).toHaveLength(11);
    expect(withEleventh.blocked.at(-1)?.id).toBe("b1");
    expect(withEleventh.blockedNextCursor).toBe("cursor-after-b1");

    // When a cap actually evicts older tail rows, clear blockedNextCursor so pagination cannot skip them.
    const evicted = applyContainerStateEvent(
      snapshot,
      {
        type: "update",
        blockedAddedOrUpdated: [makeBlocked("b11", "h11.example:443", "2027-01-01T12:00:11.000Z")],
        blockedTotal: 16,
      },
      10,
    )!;
    expect(evicted.blocked).toHaveLength(10);
    expect(evicted.blocked.at(-1)?.id).toBe("b2");
    expect(evicted.blockedNextCursor).toBeNull();
  });
});

describe("resolveContainerDisplayState", () => {
  it.each([
    { actualState: "creating", engineIssue: null, threadArchived: false, expected: "starting" },
    { actualState: "running", engineIssue: null, threadArchived: false, expected: "running" },
    { actualState: "stopping", engineIssue: null, threadArchived: false, expected: "stopping" },
    { actualState: "stopped", engineIssue: null, threadArchived: false, expected: "stopped" },
    { actualState: "absent", engineIssue: null, threadArchived: false, expected: "stopped" },
    { actualState: "absent", engineIssue: null, threadArchived: true, expected: "archived" },
    { actualState: "failed", engineIssue: null, threadArchived: false, expected: "failed" },
    {
      actualState: "delete_pending_import",
      engineIssue: null,
      threadArchived: false,
      expected: "failed",
    },
    {
      actualState: "needs_rebuild",
      engineIssue: null,
      threadArchived: false,
      expected: "needs_rebuild",
    },
    { actualState: "deleted", engineIssue: null, threadArchived: false, expected: "deleted" },
    {
      actualState: "running",
      engineIssue: "docker_stopped",
      threadArchived: false,
      expected: "waiting_for_docker",
    },
    {
      actualState: "deleted",
      engineIssue: "docker_stopped",
      threadArchived: false,
      expected: "deleted",
    },
  ] as const)(
    "maps $actualState (engineIssue=$engineIssue, archived=$threadArchived) to $expected",
    ({ actualState, engineIssue, threadArchived, expected }) => {
      expect(
        resolveContainerDisplayState({
          actualState: actualState as ContainerActualState,
          engineIssue,
          threadArchived,
        }),
      ).toBe(expected);
    },
  );

  it("closes all wall bridges whenever displayState is not running", () => {
    const stopped = makeSnapshot({
      record: { ...makeSnapshot().record, actualState: "stopped" },
    });
    const wall = projectContainerWallState(stopped, new Map());
    expect(wall.wallOpen).toBe(false);
    expect(wall.grants.every((grant) => !grant.bridgeOpen)).toBe(true);
  });
});

describe("threadStatus container fault precedence", () => {
  it("ranks requests and connection offline above container faults, and faults above run states", () => {
    const needsRebuild = {
      actualState: "needs_rebuild" as const,
      engineIssue: "docker_stopped" as const,
      taintReason: "port_squat" as const,
    };
    const waitingDocker = {
      actualState: "stopped" as const,
      engineIssue: "docker_stopped" as const,
      taintReason: null,
    };

    expect(
      resolveThreadListStatus(
        makeStatusInput({ hasPendingApprovals: true, containerStatus: needsRebuild }),
      ),
    ).toBe("approval");
    expect(
      resolveThreadListStatus(
        makeStatusInput({ connectionPhase: "offline", containerStatus: needsRebuild }),
      ),
    ).toBe("offline");
    expect(
      resolveThreadListStatus(
        makeStatusInput({
          containerStatus: needsRebuild,
          runtime: {
            status: "running",
            activeRunId: null,
            providerInstanceId: "claudeAgent:default" as never,
            providerName: null,
            lastError: null,
            lastErrorClass: null,
            lastErrorCode: null,
            usageLimitResetAt: null,
            updatedAt: "2027-01-01T12:00:00.000Z",
          },
        }),
      ),
    ).toBe("needs_rebuild");
    expect(resolveThreadListStatus(makeStatusInput({ containerStatus: waitingDocker }))).toBe(
      "waiting_for_docker",
    );
    expect(
      resolveThreadListStatus(
        makeStatusInput({
          containerStatus: {
            actualState: "deleted",
            engineIssue: "docker_stopped",
            taintReason: null,
          },
        }),
      ),
    ).toBe("ready");
  });

  it("never auto-settles or recedes needs_rebuild or waiting_for_docker rows", () => {
    for (const status of ["needs_rebuild", "waiting_for_docker"] as const) {
      expect(
        shouldRecedeThreadListRow({
          status,
          isUnread: false,
          isWoke: false,
          isActive: false,
          isSelected: false,
        }),
      ).toBe(false);
    }

    const row = resolveThreadListRowStatus({
      ...makeStatusInput({
        containerStatus: {
          actualState: "needs_rebuild",
          engineIssue: null,
          taintReason: "port_squat",
        },
      }),
      latestRun: {
        runId: "run-1" as never,
        status: "failed",
        requestedAt: "2027-01-01T12:00:00.000Z",
        startedAt: "2027-01-01T12:00:00.000Z",
        completedAt: "2027-01-01T12:00:05.000Z",
        assistantMessageId: null,
      },
      lastVisitedAt: "2027-01-01T12:01:00.000Z",
    });
    expect(row).toBe("needs_rebuild");
  });
});

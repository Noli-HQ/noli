import * as NodeNet from "node:net";
import { afterEach, describe, expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CommandId,
  EnvironmentId,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@noli/contracts/baseSchemas";
import {
  CONTAINER_C2C_DEFAULT_TTL_MS,
  CONTAINER_C2C_MAX_TTL_MS,
  CONTAINER_RESERVED_PORTS,
  ContainerConfinementError,
  ContainerOperationError,
  type ContainerApprovalAnswer,
  type ContainerApprovalDetail,
  type ContainerError,
  type ContainerRecord,
} from "@noli/contracts/containers";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as ContainersHandlers from "../mcp/toolkits/containers/handlers.ts";
import { ContainersToolkit } from "../mcp/toolkits/containers/tools.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as MeshHelper from "../mesh/MeshHelper.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import { clearAllConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerConnections from "./ContainerConnections.ts";
import * as ContainerEditor from "./ContainerEditor.ts";
import * as ContainerEditorStore from "./ContainerEditorStore.ts";
import * as ContainerLayers from "./ContainerLayers.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerStore from "./ContainerStore.ts";

const BASE_TIME_MS = Date.parse("2027-01-01T00:00:00.000Z");
const BASE_ISO = "2027-01-01T00:00:00.000Z";
const LOCAL_ENV_ID = EnvironmentId.make("env-local");
const PEER_ENV_ID = EnvironmentId.make("env-peer");
const PEER_INSTANCE_ID = "inst-peer-b";
const LOCAL_INSTANCE_ID = "inst-local-a";

afterEach(() => {
  clearAllConfinedWorktreeRoots();
});

const notConfiguredOp = (operation: string) =>
  Effect.fail(
    new ContainerOperationError({
      operation,
      detail: `${operation} is not exercised by this harness`,
    }),
  );

const makeContainerRecord = (
  threadId: ThreadId,
  overrides: Partial<ContainerRecord> = {},
): ContainerRecord => ({
  threadId,
  projectId: ProjectId.make("proj-1"),
  executionTarget: "container",
  workspaceMode: "bind_worktree",
  worktreePath: `/tmp/wt/${threadId}`,
  projectRootPath: "/tmp/repo",
  containerId: `cid-${threadId}`,
  engineId: "engine-1",
  image: "buildpack-deps:noble-scm",
  toolsVolume: "vol-tools",
  gitdirVolume: `vol-git-${threadId}`,
  homeVolume: `vol-home-${threadId}`,
  baseRef: "main",
  baseCommit: "0".repeat(40),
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
  createdAt: BASE_ISO,
  updatedAt: BASE_ISO,
  ...overrides,
});

interface HarnessControls {
  readonly bindCalls: Array<ContainerBroker.BrokerC2CBindInput>;
  readonly unbindCalls: Array<string>;
  readonly peerRpcCalls: Array<{
    readonly targetInstanceId: string;
    readonly request: ContainerConnections.ContainerC2CPeerRequest;
  }>;
  readonly policyOps: Array<string>;
  readonly editorRegisterInputs: Array<MeshControl.ContainerPolicyEditorRegisterInput>;
  readonly capabilityPatches: Array<{
    readonly containerC2c?: boolean | undefined;
    readonly containerEditorSsh?: boolean | undefined;
  }>;
  readonly pendingApprovals: Map<
    RuntimeRequestId,
    {
      readonly threadId: ThreadId;
      readonly detail: Extract<ContainerApprovalDetail, { readonly _tag: "connection" }>;
    }
  >;
  nextListenPort: number;
  brokerProbeCount: number;
  pendingQueryCount: number;
  bindHook:
    | ((
        input: ContainerBroker.BrokerC2CBindInput,
      ) => Effect.Effect<ContainerBroker.BrokerC2CBindResult, ContainerOperationError>)
    | undefined;
  unbindHook: ((grantId: string) => Effect.Effect<void>) | undefined;
  brokerProbeHook:
    | (() => Effect.Effect<ContainerBroker.BrokerRestrictedProbeResult, ContainerOperationError>)
    | undefined;
  peerRpcHook:
    | ((
        targetInstanceId: string,
        request: ContainerConnections.ContainerC2CPeerRequest,
      ) => Effect.Effect<ContainerConnections.ContainerC2CPeerResponse, ContainerOperationError>)
    | undefined;
  statusHook:
    | (() => Effect.Effect<MeshControl.HelperStatus, MeshControl.MeshHelperUnavailableError>)
    | undefined;
  capabilitiesHook:
    | (() => Effect.Effect<
        MeshControl.HelperContainerCapabilities,
        MeshControl.MeshHelperUnavailableError
      >)
    | undefined;
  policyOpenGate: Deferred.Deferred<void> | undefined;
  onPolicyOpened: ((epoch: number) => void) | undefined;
  onCapabilityPatch:
    | ((patch: {
        readonly containerC2c?: boolean | undefined;
        readonly containerEditorSsh?: boolean | undefined;
      }) => void)
    | undefined;
  approvalOutcomeHook:
    | ((input: {
        readonly requestId: RuntimeRequestId;
        readonly threadId: ThreadId;
        readonly target: string;
        readonly detail: Extract<ContainerApprovalDetail, { readonly _tag: "connection" }>;
        readonly wait?: boolean | undefined;
      }) => Effect.Effect<ContainerApprovals.ContainerRequestOutcome>)
    | undefined;
  readonly settleApproval: (
    requestId: RuntimeRequestId,
    answer: ContainerApprovalAnswer,
  ) => Effect.Effect<{ readonly grantId: string | null }, ContainerError>;
  readonly triggerLifecycle: (
    threadId: ThreadId,
    reason: "stop" | "rebuild" | "delete" | "import",
  ) => Effect.Effect<void>;
  readonly triggerBrokerReset: () => void;
  readonly triggerBrokerReady: () => void;
  readonly disconnectPolicySession: () => Effect.Effect<void>;
  readonly pushGrantStateEvent: (
    event: MeshControl.ContainerPolicyGrantStateEvent,
  ) => Effect.Effect<void>;
  readonly pushStatusUpdate: (status: MeshControl.HelperStatus) => Effect.Effect<void>;
  readonly pushC2CWatchFrame: (
    threadId: ThreadId,
    generation: number,
    frame: ContainerBroker.BrokerC2CWatchFrame,
  ) => Effect.Effect<void>;
  readonly endC2CWatch: (threadId: ThreadId, generation: number) => Effect.Effect<void>;
}

const makeHarness = (options?: { readonly withMesh?: boolean | undefined }) => {
  const withMesh = options?.withMesh === true;
  const bindCalls: Array<ContainerBroker.BrokerC2CBindInput> = [];
  const unbindCalls: Array<string> = [];
  const peerRpcCalls: Array<{
    readonly targetInstanceId: string;
    readonly request: ContainerConnections.ContainerC2CPeerRequest;
  }> = [];
  const policyOps: Array<string> = [];
  const editorRegisterInputs: Array<MeshControl.ContainerPolicyEditorRegisterInput> = [];
  const capabilityPatches: Array<{
    readonly containerC2c?: boolean | undefined;
    readonly containerEditorSsh?: boolean | undefined;
  }> = [];
  const pendingApprovals = new Map<
    RuntimeRequestId,
    {
      readonly threadId: ThreadId;
      readonly detail: Extract<ContainerApprovalDetail, { readonly _tag: "connection" }>;
    }
  >();

  let approvalSeq = 0;
  let statusSeq = 0;
  let policyEpochCounter = 0;
  const resetListeners = new Set<() => void>();
  const readyListeners = new Set<() => void>();
  const lifecycleListeners = new Set<
    (threadId: ThreadId, reason: "stop" | "rebuild" | "delete" | "import") => Effect.Effect<void>
  >();
  let approvalHandler: ContainerReconciler.ConnectionApprovalHandler | null = null;
  let activePolicyClosed: Deferred.Deferred<void> | null = null;
  let activeEventQueue: Queue.Queue<MeshControl.ContainerPolicyGrantStateEvent> | null = null;
  let activeEpochEditorGrants: Set<string> | null = null;
  let statusQueue: Queue.Queue<MeshControl.HelperStatusUpdate> | null = null;
  const watchQueues = new Map<
    string,
    Queue.Queue<ContainerBroker.BrokerC2CWatchFrame, Cause.Done>
  >();
  const getOrCreateWatchQueue = (threadId: ThreadId, generation: number) =>
    Effect.gen(function* () {
      const key = `${threadId}:${generation}`;
      const existing = watchQueues.get(key);
      if (existing !== undefined) return existing;
      const q = yield* Queue.unbounded<ContainerBroker.BrokerC2CWatchFrame, Cause.Done>();
      watchQueues.set(key, q);
      return q;
    });
  let currentStatus: MeshControl.HelperStatus = {
    enabled: true,
    state: "online",
    auth_url: null,
    error: null,
    instance_id: LOCAL_INSTANCE_ID,
    name: "Local",
    ipc_version: 10,
    peers: [],
    servers: [
      {
        instance_id: PEER_INSTANCE_ID,
        name: "Peer B",
        peer_id: "peer-b-key",
      },
    ],
    controllers: [
      {
        controller_id: PEER_INSTANCE_ID,
        name: "Peer B",
        role: "control",
        generation: "gen-1",
        created_ms: BASE_TIME_MS,
        request_id: "pair-req-1",
      },
    ],
    pairings: [],
  };

  const controls: HarnessControls = {
    bindCalls,
    unbindCalls,
    peerRpcCalls,
    policyOps,
    editorRegisterInputs,
    capabilityPatches,
    pendingApprovals,
    nextListenPort: 45_100,
    brokerProbeCount: 0,
    pendingQueryCount: 0,
    bindHook: undefined,
    unbindHook: undefined,
    brokerProbeHook: undefined,
    peerRpcHook: undefined,
    statusHook: undefined,
    capabilitiesHook: undefined,
    policyOpenGate: undefined,
    onPolicyOpened: undefined,
    onCapabilityPatch: undefined,
    approvalOutcomeHook: undefined,
    settleApproval: (requestId, answer) =>
      Effect.gen(function* () {
        const entry = pendingApprovals.get(requestId);
        if (entry === undefined || approvalHandler === null) {
          return yield* new ContainerOperationError({
            operation: "settleApproval",
            detail: `No pending connection approval ${requestId}`,
          });
        }
        const prepared = yield* approvalHandler.prepare({
          requestId,
          threadId: entry.threadId,
          detail: entry.detail,
          answer,
        });
        const committed = yield* approvalHandler.commit(prepared);
        if (approvalHandler.onSettled !== undefined) {
          yield* approvalHandler.onSettled({
            requestId,
            grantId: committed.grantId,
          });
        }
        return committed;
      }),
    triggerLifecycle: (threadId, reason) =>
      Effect.forEach([...lifecycleListeners], (listener) => listener(threadId, reason), {
        discard: true,
      }),
    triggerBrokerReset: () => {
      for (const listener of resetListeners) listener();
    },
    triggerBrokerReady: () => {
      for (const listener of readyListeners) listener();
    },
    disconnectPolicySession: () =>
      Effect.gen(function* () {
        if (activePolicyClosed !== null) {
          yield* Deferred.succeed(activePolicyClosed, undefined);
        }
      }),
    pushGrantStateEvent: (event) =>
      Effect.gen(function* () {
        if (event.state === "retired") {
          activeEpochEditorGrants?.delete(event.grant_id);
        }
        if (activeEventQueue !== null) {
          yield* Queue.offer(activeEventQueue, event);
        }
      }),
    pushStatusUpdate: (status) =>
      Effect.gen(function* () {
        currentStatus = status;
        if (statusQueue !== null) {
          statusSeq += 1;
          yield* Queue.offer(statusQueue, { seq: statusSeq, status });
        }
      }),
    pushC2CWatchFrame: (threadId, generation, frame) =>
      getOrCreateWatchQueue(threadId, generation).pipe(
        Effect.flatMap((q) => Queue.offer(q, frame)),
        Effect.asVoid,
      ),
    endC2CWatch: (threadId, generation) =>
      getOrCreateWatchQueue(threadId, generation).pipe(
        Effect.tap((q) =>
          Effect.sync(() => {
            watchQueues.delete(`${threadId}:${generation}`);
            Queue.endUnsafe(q);
          }),
        ),
        Effect.asVoid,
      ),
  };

  const testBroker = Layer.succeed(
    ContainerBroker.ContainerBroker,
    ContainerBroker.ContainerBroker.of({
      restrictedSocketPath: "/tmp/noli-test/broker-r.sock",
      ensureRunning: () => Effect.succeed("/tmp/noli-test/broker.sock"),
      ping: () => Effect.succeed({ ok: true, protocolVersion: 2, controlApiVersion: 2 }),
      prepareCA: () =>
        Effect.succeed("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----"),
      attach: () => notConfiguredOp("attach"),
      updatePolicy: () => Effect.void,
      detach: () => Effect.void,
      status: () =>
        Effect.succeed({
          ok: true,
          protocolVersion: 2,
          controlApiVersion: 2,
          containers: [],
        }),
      execStdioSpec: () => notConfiguredOp("execStdioSpec"),
      openExecStream: () => notConfiguredOp("openExecStream"),
      openPty: () => notConfiguredOp("openPty"),
      fsStat: () => notConfiguredOp("fsStat"),
      fsExists: () => Effect.succeed(false),
      fsReaddir: () => notConfiguredOp("fsReaddir"),
      fsRead: () => notConfiguredOp("fsRead"),
      fsTailOneShot: () => notConfiguredOp("fsTailOneShot"),
      fsTailStream: () => Stream.empty,
      dialLocal: () => notConfiguredOp("dialLocal"),
      previewBind: () => notConfiguredOp("previewBind"),
      previewUnbind: () => Effect.void,
      previewList: () => Effect.succeed([]),
      blockedSnapshot: () => notConfiguredOp("blockedSnapshot"),
      watchBlocked: () => Stream.empty,
      onBrokerReset: (listener) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            resetListeners.add(listener);
          }),
          () =>
            Effect.sync(() => {
              resetListeners.delete(listener);
            }),
        ),
      onBrokerReady: (listener) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            readyListeners.add(listener);
          }),
          () =>
            Effect.sync(() => {
              readyListeners.delete(listener);
            }),
        ),
      probeRestrictedSocket: () =>
        Effect.suspend(() => {
          controls.brokerProbeCount += 1;
          if (controls.brokerProbeHook !== undefined) {
            return controls.brokerProbeHook();
          }
          return Effect.succeed({
            ok: true,
            meshBrokerApi: 1,
            ops: ["dial_local", "exec_stdio", "sftp_stdio"],
          });
        }),
      modelRevoke: () => Effect.void,
      c2cBind: (input) =>
        Effect.gen(function* () {
          bindCalls.push(input);
          if (controls.bindHook !== undefined) {
            return yield* controls.bindHook(input);
          }
          const listenPort = controls.nextListenPort++;
          return { listenPort, bulkEpoch: 1 };
        }),
      c2cUnbind: ({ grantId }) =>
        Effect.gen(function* () {
          unbindCalls.push(grantId);
          if (controls.unbindHook !== undefined) {
            yield* controls.unbindHook(grantId);
          }
          return { drainTimeout: false };
        }),
      c2cList: () => Effect.succeed({ bulk_epoch: 1, bindings: [] }),
      c2cWatch: ({ threadId, generation }) =>
        Stream.unwrap(
          getOrCreateWatchQueue(threadId, generation).pipe(Effect.map((q) => Stream.fromQueue(q))),
        ),
    }),
  );

  const testReconciler = Layer.succeed(
    ContainerReconciler.ContainerReconciler,
    ContainerReconciler.ContainerReconciler.of({
      registerContainerThread: () =>
        Effect.fail(
          new ContainerConfinementError({
            code: "workspace_unavailable",
            reason: "registerContainerThread is not exercised by this harness",
          }),
        ),
      registerVolumeThread: () => notConfiguredOp("registerVolumeThread"),
      bindWorktree: () =>
        Effect.fail(
          new ContainerConfinementError({
            code: "workspace_unavailable",
            reason: "bindWorktree is not exercised by this harness",
          }),
        ),
      ensureRunning: () => notConfiguredOp("ensureRunning"),
      reconcileDesiredState: () => Effect.void,
      stopForSettle: () => Effect.void,
      archiveThread: () => Effect.void,
      unarchiveThread: () => Effect.void,
      rebuildThread: () => notConfiguredOp("rebuildThread"),
      deleteThread: () => Effect.void,
      abortLaunchWorktree: () => Effect.void,
      reconcilePending: () => Effect.void,
      syncEgressPolicy: () => Effect.void,
      getEngineStatus: () =>
        Effect.succeed({
          status: "ready" as const,
          product: "linux" as const,
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 0,
          checkedAt: "1970-01-01T00:00:00.000Z",
        }),
      retryEngine: () =>
        Effect.succeed({
          status: "ready" as const,
          product: "linux" as const,
          endpoint: "/var/run/docker.sock",
          retainedDeletes: 0,
          checkedAt: "1970-01-01T00:00:00.000Z",
        }),
      subscribeEngineStatus: () => Stream.empty,
      subscribeState: () => Stream.empty,
      subscribeStats: () => Stream.empty,
      subscribeLogs: () => Stream.empty,
      listBlocked: () => Effect.succeed({ entries: [], total: 0, nextCursor: null }),
      requestRestart: () => notConfiguredOp("requestRestart"),
      requestRebuild: () => notConfiguredOp("requestRebuild"),
      requestImportCommits: () => notConfiguredOp("requestImportCommits"),
      requestGrantSite: () => notConfiguredOp("requestGrantSite"),
      requestRevokeGrant: () => notConfiguredOp("requestRevokeGrant"),
      answerApproval: () => Effect.void,
      previewThreadDeletion: () => notConfiguredOp("previewThreadDeletion"),
      previewProjectDeletion: () => notConfiguredOp("previewProjectDeletion"),
      validateDeleteConfirmation: () => Effect.succeed(new Map()),
      revalidateChildForceDelete: () => Effect.succeed(null),
      listPendingCleanups: () => Effect.succeed({ entries: [] }),
      importAndPurgeDeleted: () => notConfiguredOp("importAndPurgeDeleted"),
      forkToContainer: () => notConfiguredOp("forkToContainer"),
      prepareHostFork: () => notConfiguredOp("prepareHostFork"),
      forkToHost: () => notConfiguredOp("forkToHost"),
      releaseHeldFiles: () => notConfiguredOp("releaseHeldFiles"),
      registerLifecycleListener: (listener) => {
        lifecycleListeners.add(listener);
        return () => {
          lifecycleListeners.delete(listener);
        };
      },
      registerConnectionApprovalHandler: (handler) => {
        approvalHandler = handler;
        return () => {
          if (approvalHandler === handler) approvalHandler = null;
        };
      },
      subscribeShellStatusUpdates: () => Stream.empty,
      recentOperations: () => [],
    }),
  );

  const testApprovals = Layer.effect(
    ContainerApprovals.ContainerApprovals,
    Effect.gen(function* () {
      const store = yield* ContainerStore.ContainerStore;
      return ContainerApprovals.ContainerApprovals.of({
        requestSite: () =>
          Effect.succeed({ status: "refused" as const, message: "not used in C2C tests" }),
        requestFolder: () =>
          Effect.succeed({ status: "refused" as const, message: "not used in C2C tests" }),
        requestConnection: (input) =>
          Effect.gen(function* () {
            approvalSeq += 1;
            const requestId = RuntimeRequestId.make(
              `runtime-request:container:connection:req-${approvalSeq}`,
            );
            const now = yield* DateTime.now;
            const nowStr = DateTime.formatIso(now);
            yield* store.insertApproval({
              requestId,
              threadId: input.threadId,
              kind: "connection",
              target: input.target,
              requestedMode: null,
              detailJson: JSON.stringify(input.detail),
              status: "pending",
              answer: null,
              createdAt: nowStr,
              expiresAt: DateTime.formatIso(DateTime.addDuration(now, Duration.hours(1))),
              settledAt: null,
            });
            pendingApprovals.set(requestId, {
              threadId: input.threadId,
              detail: input.detail,
            });
            if (controls.approvalOutcomeHook !== undefined) {
              return yield* controls.approvalOutcomeHook({
                requestId,
                threadId: input.threadId,
                target: input.target,
                detail: input.detail,
                wait: input.wait,
              });
            }
            return {
              status: "pending" as const,
              requestId,
              message: "Waiting for user approval.",
            };
          }),
        cancelForThread: () => Effect.void,
        notifySettled: () => Effect.void,
      });
    }),
  );

  const testServerEnv = Layer.succeed(
    ServerEnvironment.ServerEnvironment,
    ServerEnvironment.ServerEnvironment.of({
      getEnvironmentId: Effect.succeed(LOCAL_ENV_ID),
      setContainerCapabilities: (patch) =>
        Effect.sync(() => {
          capabilityPatches.push(patch);
          controls.onCapabilityPatch?.(patch);
        }),
      subscribeContainerCapabilities: Effect.succeed(Stream.empty),
      getDescriptor: Effect.succeed(descriptorOf(LOCAL_ENV_ID, "Local")),
    }),
  );

  const testMeshControl = Layer.effect(
    MeshControl.MeshControl,
    Effect.gen(function* () {
      statusQueue = yield* Queue.unbounded<MeshControl.HelperStatusUpdate>();
      const unavailableMesh = Effect.fail(new MeshControl.MeshHelperUnavailableError({}));
      return MeshControl.MeshControl.of({
        request: () => unavailableMesh,
        status: Effect.suspend(() =>
          controls.statusHook !== undefined
            ? controls.statusHook()
            : Effect.sync(() => currentStatus),
        ),
        statusAfter: () =>
          controls.statusHook !== undefined
            ? controls.statusHook()
            : Effect.sync(() => currentStatus),
        startPairing: () => unavailableMesh,
        dial: () => unavailableMesh,
        sshInfo: () => unavailableMesh,
        shareDial: () => unavailableMesh,
        sshDial: () => unavailableMesh,
        sshContainerDial: () => unavailableMesh,
        sshInfoSelf: () => unavailableMesh,
        statusWait: () => Effect.sync(() => ({ seq: 1, status: currentStatus })),
        statusStream: () => Stream.fromQueue(statusQueue!),
        forwardOpen: () => unavailableMesh,
        forwardClose: () => Effect.void,
        forwardList: Effect.succeed([]),
        contextRequest: () => unavailableMesh,
        containerCapabilities: () =>
          controls.capabilitiesHook !== undefined
            ? controls.capabilitiesHook()
            : Effect.succeed({
                desktop_ipc: 10,
                c2c_api: 1,
                container_ssh_api: 1,
                broker_ready: true,
              }),
        openContainerPolicy: () =>
          Effect.gen(function* () {
            if (controls.policyOpenGate !== undefined) {
              yield* Deferred.await(controls.policyOpenGate);
            }
            policyEpochCounter += 1;
            const epoch = policyEpochCounter;
            const closed = yield* Deferred.make<void>();
            const events = yield* Queue.unbounded<MeshControl.ContainerPolicyGrantStateEvent>();
            const epochEditorGrants = new Set<string>();
            activePolicyClosed = closed;
            activeEventQueue = events;
            activeEpochEditorGrants = epochEditorGrants;
            policyOps.push(`open:${epoch}`);
            controls.onPolicyOpened?.(epoch);
            return {
              policyEpoch: epoch,
              events: Stream.fromQueue(events),
              closed: Deferred.await(closed),
              close: Deferred.succeed(closed, undefined).pipe(Effect.asVoid),
              brokerState: (input) =>
                Effect.sync(() => {
                  policyOps.push(`broker_state:${epoch}:${input.ready}`);
                  return { state: "ok" };
                }),
              c2cRegister: (input) =>
                Effect.sync(() => {
                  policyOps.push(`c2c_register:${epoch}:${input.direction}:${input.grant.grantId}`);
                  return { state: "registered" };
                }),
              editorRegister: (input) =>
                Effect.suspend(() => {
                  if (epochEditorGrants.has(input.grantId)) {
                    return Effect.fail(
                      new MeshControl.MeshHelperRejectedError({
                        detail: "grant_id is already active",
                      }),
                    );
                  }
                  epochEditorGrants.add(input.grantId);
                  editorRegisterInputs.push(input);
                  policyOps.push(`editor_register:${epoch}:${input.grantId}`);
                  return Effect.succeed({ state: "registered" });
                }),
              grantRenew: (input) =>
                Effect.sync(() => {
                  policyOps.push(`grant_renew:${epoch}:${input.grantId}`);
                  return { state: "renewed" };
                }),
              grantRevoke: (input) =>
                Effect.sync(() => {
                  epochEditorGrants.delete(input.grantId);
                  policyOps.push(`grant_revoke:${epoch}:${input.grantId}`);
                  return { state: "revoked" };
                }),
              attachmentInvalidate: (input) =>
                Effect.sync(() => {
                  policyOps.push(`attachment_invalidate:${epoch}:${input.threadId}`);
                  return { state: "invalidated" };
                }),
            } satisfies MeshControl.ContainerPolicySession;
          }),
      });
    }),
  );

  const testMeshPaths = Layer.succeed(
    MeshPaths.MeshPaths,
    MeshPaths.MeshPaths.of({
      stateDir: "/tmp/noli-test/mesh",
      controlPath: "/tmp/noli-test/mesh.sock",
      ingressPath: "/tmp/noli-test/mesh-ingress.sock",
    }),
  );

  const testPeerTransport = Layer.succeed(
    ContainerConnections.ContainerC2CPeerTransport,
    ContainerConnections.ContainerC2CPeerTransport.of({
      resolveTarget: (targetEnvId) =>
        Effect.succeed({
          targetInstanceId: PEER_INSTANCE_ID,
          targetEnvironmentId: targetEnvId,
          pairingIdentity: `${PEER_INSTANCE_ID}:gen-1`,
          label: "Peer B",
        }),
      sendPeerRpc: (targetInstanceId, request) =>
        Effect.gen(function* () {
          peerRpcCalls.push({ targetInstanceId, request });
          if (controls.peerRpcHook !== undefined) {
            return yield* controls.peerRpcHook(targetInstanceId, request);
          }
          if (request.op === "propose") {
            return {
              ok: true as const,
              status: "confirmed" as const,
              targetEnvironmentId: PEER_ENV_ID,
              targetInstanceId,
              targetGeneration: request.targetGeneration ?? 3,
              revision: request.revision,
              expiresAt: request.expiresAt,
              ttlMs: request.ttlMs,
            };
          }
          if (request.op === "renew") {
            return {
              ok: true as const,
              status: "renewed" as const,
              revision: request.revision,
              expiresAt: request.expiresAt,
              ttlMs: request.ttlMs,
            };
          }
          return { ok: true as const, status: "revoked" as const };
        }),
    }),
  );

  const rawStoreLayer = ContainerStore.layer.pipe(
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provide(NodeServices.layer),
  );
  const storeLayer = Layer.effect(
    ContainerStore.ContainerStore,
    Effect.gen(function* () {
      const base = yield* ContainerStore.ContainerStore;
      return ContainerStore.ContainerStore.of({
        ...base,
        listPendingReconcileC2CGrants: () =>
          Effect.suspend(() => {
            controls.pendingQueryCount += 1;
            return base.listPendingReconcileC2CGrants!();
          }),
      });
    }),
  ).pipe(Layer.provideMerge(rawStoreLayer));

  const baseDeps = withMesh
    ? Layer.mergeAll(
        storeLayer,
        testBroker,
        testReconciler,
        testApprovals.pipe(Layer.provide(storeLayer)),
        testServerEnv,
        testMeshControl,
        testMeshPaths,
        testPeerTransport,
      )
    : Layer.mergeAll(
        storeLayer,
        testBroker,
        testReconciler,
        testApprovals.pipe(Layer.provide(storeLayer)),
        testServerEnv,
      );

  const layer = ContainerConnections.layer.pipe(Layer.provideMerge(baseDeps));
  return { controls, layer };
};

describe("ContainerConnections & Migration 016", () => {
  it.effect(
    "enforces Migration 016 conditional inserts, CAS updates, immutable terminal states, and bounded denial evidence",
    () =>
      Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        const baseRow: ContainerStore.ContainerC2CGrantRow = {
          id: "a".repeat(64),
          direction: "local",
          sourceEnvironmentId: LOCAL_ENV_ID,
          sourceInstanceId: LOCAL_INSTANCE_ID,
          sourceThreadId: ThreadId.make("t-src"),
          sourceGeneration: 1,
          targetEnvironmentId: LOCAL_ENV_ID,
          targetInstanceId: LOCAL_INSTANCE_ID,
          targetThreadId: ThreadId.make("t-dst"),
          targetGeneration: 1,
          targetPort: 8080,
          localPort: null,
          pairingIdentity: null,
          desiredState: "pending",
          revision: 1,
          approvedAt: BASE_ISO,
          expiresAt: "2027-01-01T01:00:00.000Z",
          approvedTtlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          peerAckRevision: null,
          peerNotificationPending: false,
          revokedAt: null,
          revocationReason: null,
          updatedAt: BASE_ISO,
        };

        const inserted = yield* store.insertC2CGrant!({
          row: baseRow,
          denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
        });
        expect(inserted.status).toBe("inserted");

        const duplicate = yield* store.insertC2CGrant!({
          row: baseRow,
          denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
        });
        expect(duplicate.status).toBe("duplicate");

        const conflict = yield* store.insertC2CGrant!({
          row: { ...baseRow, targetPort: 9090 },
          denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
        });
        expect(conflict.status).toBe("conflict");

        const revoked = yield* store.revokeC2CGrant!({
          id: baseRow.id,
          reason: "user_revoked",
          revokedAt: "2027-01-01T00:10:00.000Z",
          peerNotificationPending: false,
        });
        expect(revoked.status).toBe("revoked");

        expect(
          (yield* store.insertC2CGrant!({
            row: baseRow,
            denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
          })).status,
        ).toBe("terminal");

        expect(
          (yield* store.renewC2CGrant!({
            id: baseRow.id,
            expiresAt: "2027-01-01T02:00:00.000Z",
            approvedTtlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
            updatedAt: "2027-01-01T00:15:00.000Z",
          })).status,
        ).toBe("terminal");

        expect(
          yield* store.markC2CGrantActive!({
            id: baseRow.id,
            expectedRevision: 1,
            localPort: 45_100,
            updatedAt: "2027-01-01T00:15:00.000Z",
          }),
        ).toBeNull();
      }).pipe(
        Effect.provide(
          ContainerStore.layer.pipe(
            Layer.provideMerge(SqlitePersistence.layerMemory),
            Layer.provide(NodeServices.layer),
          ),
        ),
      ),
  );

  it.effect(
    "installs same-machine local C2C with Mesh completely OFF, enforces 24h ceiling & reserved ports, and expires via TestClock",
    () => {
      const { controls, layer } = makeHarness({ withMesh: false });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const src = ThreadId.make("t-local-src");
        const dst = ThreadId.make("t-local-dst");
        yield* store.upsert(makeContainerRecord(src));
        yield* store.upsert(makeContainerRecord(dst));

        for (const port of CONTAINER_RESERVED_PORTS) {
          const exit = yield* Effect.exit(
            connections.requestConnection({
              commandId: CommandId.make(`cmd-reserved-${port}`),
              sourceThreadId: src,
              targetThreadId: dst,
              targetPort: port,
            }),
          );
          expect(Exit.isFailure(exit)).toBe(true);
        }

        const overMax = yield* Effect.exit(
          connections.requestConnection({
            commandId: CommandId.make("cmd-over-24h"),
            sourceThreadId: src,
            targetThreadId: dst,
            targetPort: 8080,
            ttlMs: CONTAINER_C2C_MAX_TTL_MS + 1,
          }),
        );
        expect(Exit.isFailure(overMax)).toBe(true);

        yield* connections.reconcileNow;
        expect(controls.bindCalls).toEqual([]);

        const requested = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-local-ok"),
          sourceThreadId: src,
          targetThreadId: dst,
          targetPort: 8080,
          ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          reason: "Connect frontend to backend",
        });
        expect(requested.status).toBe("pending_approval");
        expect(requested.requestId).toBeDefined();
        expect(controls.bindCalls).toEqual([]);

        yield* controls.settleApproval(requested.requestId!, "allowThread");
        yield* connections.reconcileNow;
        expect(controls.bindCalls).toHaveLength(1);
        expect(controls.bindCalls[0]).toMatchObject({
          mode: "local",
          sourceThreadId: src,
          sourceGeneration: 1,
          targetThreadId: dst,
          targetGeneration: 1,
          targetPort: 8080,
        });

        const listed = yield* connections.listConnections({ threadId: src });
        expect(listed.connections).toHaveLength(1);
        const conn = listed.connections[0]!;
        expect(conn.desiredState).toBe("active");
        expect(conn.installedState).toBe("installed");
        expect(conn.localPort).toBe(45_100);

        const duplicate = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-local-dup"),
          sourceThreadId: src,
          targetThreadId: dst,
          targetPort: 8080,
        });
        expect(duplicate.status).toBe("active");
        expect(duplicate.connection?.id).toBe(conn.id);
        expect(controls.bindCalls).toHaveLength(1);

        const expiredUnbind = yield* Deferred.make<string>();
        controls.unbindHook = (grantId) =>
          Deferred.succeed(expiredUnbind, grantId).pipe(Effect.asVoid);

        yield* TestClock.adjust(Duration.millis(1));
        expect((yield* connections.getConnection(conn.id))?.desiredState).toBe("active");

        yield* TestClock.adjust(Duration.hours(1));
        expect(yield* Deferred.await(expiredUnbind)).toBe(conn.id);
        const afterExpiry = yield* connections.getConnection(conn.id);
        expect(afterExpiry?.desiredState).toBe("expired");
        expect(afterExpiry?.installedState).toBe("absent");
        expect(afterExpiry?.localPort).toBeNull();
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "installs cross-machine C2C in target->source order, renews without unbinding, and distinguishes fenced restart vs terminal generation revoke",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const src = ThreadId.make("t-mesh-src");
        const dst = ThreadId.make("t-mesh-dst");
        yield* store.upsert(makeContainerRecord(src));

        const requested = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-mesh-1"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: dst,
          targetPort: 3000,
          ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
        });
        yield* controls.settleApproval(requested.requestId!, "allowThread");
        yield* connections.reconcileNow;

        expect(controls.peerRpcCalls.map((call) => call.request.op)).toEqual(["propose"]);
        expect(controls.policyOps.some((op) => op.startsWith("c2c_register:1:outbound:"))).toBe(
          true,
        );
        expect(controls.bindCalls).toHaveLength(1);
        expect(controls.bindCalls[0]).toMatchObject({ mode: "mesh", sourceThreadId: src });
        expect(yield* connections.isMeshC2cReady).toBe(true);
        expect(controls.capabilityPatches.at(-1)).toEqual({
          containerC2c: true,
          containerEditorSsh: true,
        });

        const conn = (yield* connections.listConnections({ threadId: src })).connections[0]!;
        expect(conn.desiredState).toBe("active");
        expect(conn.installedState).toBe("installed");
        expect(conn.targetGeneration).toBe(3);
        const initialPort = conn.localPort!;

        const renewed = yield* connections.renewConnection({
          commandId: CommandId.make("cmd-mesh-renew"),
          grantId: conn.id,
          ttlMs: CONTAINER_C2C_MAX_TTL_MS,
        });
        expect(renewed.connection.revision).toBe(2);
        yield* connections.reconcileNow;
        expect(controls.unbindCalls).toEqual([]);
        expect(controls.bindCalls).toHaveLength(1);
        expect(controls.peerRpcCalls.map((call) => call.request.op)).toEqual(["propose", "renew"]);
        expect(controls.policyOps.some((op) => op.startsWith(`grant_renew:1:${conn.id}`))).toBe(
          true,
        );
        expect((yield* connections.getConnection(conn.id))?.localPort).toBe(initialPort);

        controls.triggerBrokerReset();
        yield* connections.reconcileNow;
        expect(controls.bindCalls).toHaveLength(2);
        expect(controls.peerRpcCalls.map((call) => call.request.op)).toEqual([
          "propose",
          "renew",
          "propose",
        ]);
        const afterBrokerReset = yield* connections.getConnection(conn.id);
        expect(afterBrokerReset?.desiredState).toBe("active");
        expect(afterBrokerReset?.installedState).toBe("installed");
        expect(afterBrokerReset?.localPort).toBe(45_101);

        yield* store.upsert(makeContainerRecord(src, { generation: 2 }));
        yield* controls.triggerLifecycle(src, "rebuild");
        const afterRebuild = yield* connections.getConnection(conn.id);
        expect(afterRebuild?.desiredState).toBe("revoked");
        expect(afterRebuild?.installedState).toBe("absent");
        expect(afterRebuild?.localPort).toBeNull();
        expect(controls.unbindCalls).toContain(conn.id);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "revocation always wins over concurrent bind, records offline pending notification without waiting, and replays on reconnect",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const src = ThreadId.make("t-race-src");
        const dst = ThreadId.make("t-race-dst");
        yield* store.upsert(makeContainerRecord(src));
        yield* store.upsert(makeContainerRecord(dst));

        const bindEntered = yield* Deferred.make<void>();
        const releaseBind = yield* Deferred.make<ContainerBroker.BrokerC2CBindResult>();
        controls.bindHook = () =>
          Deferred.succeed(bindEntered, undefined).pipe(
            Effect.andThen(Deferred.await(releaseBind)),
          );

        const localReq = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-race-local"),
          sourceThreadId: src,
          targetThreadId: dst,
          targetPort: 8081,
        });
        yield* controls.settleApproval(localReq.requestId!, "allowThread");
        const localGrantId = (yield* connections.listConnections({ threadId: src })).connections[0]!
          .id;

        const recFiber = yield* Effect.forkChild(connections.reconcileNow);
        yield* Deferred.await(bindEntered);

        const revoked = yield* connections.revokeConnection({
          commandId: CommandId.make("cmd-race-revoke"),
          grantId: localGrantId,
          reason: "user_revoked",
        });
        expect(revoked.connection.desiredState).toBe("revoked");

        yield* Deferred.succeed(releaseBind, { listenPort: 45_200, bulkEpoch: 1 });
        yield* Fiber.join(recFiber);

        const afterRace = yield* connections.getConnection(localGrantId);
        expect(afterRace?.desiredState).toBe("revoked");
        expect(afterRace?.installedState).toBe("absent");
        expect(afterRace?.localPort).toBeNull();
        expect(
          controls.unbindCalls.filter((id) => id === localGrantId).length,
        ).toBeGreaterThanOrEqual(2);

        controls.bindHook = undefined;
        const remoteReq = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-offline-rev"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: ThreadId.make("t-peer-target"),
          targetPort: 9000,
        });
        yield* controls.settleApproval(remoteReq.requestId!, "allowThread");
        yield* connections.reconcileNow;
        const remoteGrantId = (yield* connections.listConnections({ threadId: src }))
          .connections[0]!.id;

        controls.peerRpcHook = () =>
          Effect.fail(
            new ContainerOperationError({ operation: "c2cPeerRpc", detail: "peer offline" }),
          );
        const offlineRev = yield* connections.revokeConnection({
          commandId: CommandId.make("cmd-offline-rev-do"),
          grantId: remoteGrantId,
          reason: "offline_revoke",
        });
        expect(offlineRev.connection.desiredState).toBe("revoked");
        expect(offlineRev.connection.peerNotificationPending).toBe(true);

        controls.peerRpcHook = undefined;
        yield* connections.reconcileNow;
        const afterReplay = yield* connections.getConnection(remoteGrantId);
        expect(afterReplay?.desiredState).toBe("revoked");
        expect(afterReplay?.peerNotificationPending).toBe(false);
        expect(
          controls.peerRpcCalls.some(
            (call) => call.request.op === "revoke" && call.request.grantId === remoteGrantId,
          ),
        ).toBe(true);

        const peerRevReq = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-peer-revoked"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: ThreadId.make("t-peer-revoked"),
          targetPort: 9001,
        });
        // Set peerRpcHook BEFORE settling approval so background reconcile never races it.
        controls.peerRpcHook = () =>
          Effect.succeed({
            ok: false as const,
            status: "revoked" as const,
            reason: "peer_closed",
          });
        const settledPeerRev = yield* controls.settleApproval(peerRevReq.requestId!, "allowThread");
        const peerRevGrantId = settledPeerRev.grantId!;
        yield* connections.reconcileNow;
        expect((yield* connections.getConnection(peerRevGrantId))?.desiredState).toBe("revoked");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "terminally revokes cross-machine grants on pairing replacement and serves self-scoped ContainersToolkit MCP tools",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      const src = ThreadId.make("t-mcp-src");
      const dst = ThreadId.make("t-mcp-dst");
      const providerId = ProviderInstanceId.make("claudeAgent");
      const testThreads = Layer.succeed(ThreadManagementService.ThreadManagementService, {
        getThreadShell: (threadId: ThreadId) =>
          Effect.succeed({
            id: threadId,
            projectId: ProjectId.make("proj-1"),
            title: "Confined Thread",
            runtimeMode: "auto",
            interactionMode: "default",
            executionTarget: "container",
            archivedAt: null,
            deletedAt: null,
            activeRunId: RunId.make("run-1"),
            providerInstanceId: providerId,
            pendingBackgroundTasks: [],
          }),
      } as unknown as ThreadManagementService.ThreadManagementService["Service"]);
      const fullLayer = McpToolAccess.HandlersLayer.layer(ContainersHandlers.layer).pipe(
        Layer.provideMerge(layer),
        Layer.provideMerge(testThreads),
      );

      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        yield* store.upsert(makeContainerRecord(src));
        yield* store.upsert(makeContainerRecord(dst));

        const meshReq = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-pair-rep"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: ThreadId.make("t-peer-x"),
          targetPort: 8888,
        });
        yield* controls.settleApproval(meshReq.requestId!, "allowThread");
        yield* connections.reconcileNow;
        const meshGrantId = (yield* connections.listConnections({ threadId: src })).connections[0]!
          .id;

        const revokedCount = yield* connections.handlePairingReplaced({
          pairingIdentity: `${PEER_INSTANCE_ID}:gen-1`,
          reason: "pairing_replaced",
        });
        expect(revokedCount).toBe(1);
        expect((yield* connections.getConnection(meshGrantId))?.desiredState).toBe("revoked");

        const built = yield* ContainersToolkit;
        const confinedScope: McpInvocationContext.McpInvocationScope = {
          environmentId: LOCAL_ENV_ID,
          requestNamespace: `thread:${src}`,
          capabilities: new Set(["orchestration"]),
          issuedAt: BASE_TIME_MS,
          thread: {
            threadId: src,
            providerSessionId: "sess-1",
            providerInstanceId: providerId,
          },
          client: undefined,
          confinement: "container",
        };
        const runToolAs = <Name extends keyof typeof ContainersToolkit.tools>(
          callerThreadId: ThreadId,
          name: Name,
          payload: Parameters<typeof built.handle<Name>>[1],
        ) =>
          built.handle(name, payload).pipe(
            Stream.unwrap,
            Stream.run(Sink.last()),
            Effect.flatMap(Effect.fromOption),
            Effect.provideService(McpInvocationContext.McpInvocationContext, {
              ...confinedScope,
              requestNamespace: `thread:${callerThreadId}`,
              thread: {
                threadId: callerThreadId,
                providerSessionId: `sess-${callerThreadId}`,
                providerInstanceId: providerId,
              },
            }),
          );
        const runTool = <Name extends keyof typeof ContainersToolkit.tools>(
          name: Name,
          payload: Parameters<typeof built.handle<Name>>[1],
        ) => runToolAs(src, name, payload);

        const statusRes = yield* runTool("container_status", {});
        expect(statusRes.isFailure).toBe(false);
        if (statusRes.isFailure) return;
        expect(statusRes.result).toMatchObject({
          threadId: src,
          state: "running",
          generation: 1,
          workspaceMode: "bind_worktree",
          connections: [],
        });

        // 1. Pending timeout outcome + target-side requestId isolation.
        const reqRes = yield* runTool("container_request_connection", {
          targetThreadId: dst,
          targetPort: 5432,
          reason: "Read local Postgres container",
        });
        expect(reqRes.isFailure).toBe(false);
        expect(reqRes.result).toMatchObject({ status: "pending" });
        const requestId = "requestId" in reqRes.result ? reqRes.result.requestId : undefined;
        expect(requestId).toBeDefined();
        if (requestId === undefined) return;

        const pendingStatus = yield* runTool("container_connection_status", {
          requestId,
        });
        expect(pendingStatus.isFailure).toBe(false);
        expect(pendingStatus.result).toMatchObject({ status: "pending_approval" });

        const targetQuery = yield* runToolAs(dst, "container_connection_status", {
          requestId,
        });
        expect(targetQuery.isFailure).toBe(false);
        expect(targetQuery.result).toMatchObject({ status: "not_found" });

        // 2. Approve-during-wait returns structured approved connection and isolates localPort to source thread.
        controls.approvalOutcomeHook = ({ requestId: waitedReqId }) =>
          Effect.gen(function* () {
            yield* controls.settleApproval(waitedReqId, "allowThread").pipe(Effect.orDie);
            yield* connections.reconcileNow;
            return {
              status: "approved" as const,
              requestId: waitedReqId,
              answer: "allowThread" as const,
              message: "Approved.",
            };
          });
        const approvedRes = yield* runTool("container_request_connection", {
          targetThreadId: dst,
          targetPort: 5433,
          reason: "Connect to Redis",
        });
        expect(approvedRes.isFailure).toBe(false);
        expect(approvedRes.result).toMatchObject({
          status: "approved",
          connection: { targetThreadId: dst, targetPort: 5433, localPort: 45_101 },
        });
        const srcStatusAfter = yield* runTool("container_status", {});
        expect(srcStatusAfter.isFailure).toBe(false);
        expect(srcStatusAfter.result).toMatchObject({
          connections: [{ targetThreadId: dst, targetPort: 5433, localPort: 45_101 }],
        });
        // Target-side container must never see the source container's loopback localPort.
        const dstStatusAfter = yield* runToolAs(dst, "container_status", {});
        expect(dstStatusAfter.isFailure).toBe(false);
        expect(dstStatusAfter.result).toMatchObject({ connections: [] });
        const dstListAfter = yield* runToolAs(dst, "container_connection_status", {});
        expect(dstListAfter.isFailure).toBe(false);
        expect(dstListAfter.result).toMatchObject({ status: "listed", connections: [] });

        // 3. Declined approval returns structured { status: "declined" }.
        controls.approvalOutcomeHook = ({ requestId: decReqId }) =>
          Effect.succeed({
            status: "declined" as const,
            requestId: decReqId,
            message: "User declined connection.",
          });
        const declinedRes = yield* runTool("container_request_connection", {
          targetThreadId: dst,
          targetPort: 5434,
          reason: "Connect to metrics",
        });
        expect(declinedRes.isFailure).toBe(false);
        expect(declinedRes.result).toMatchObject({
          status: "declined",
          message: "User declined connection.",
        });

        // 4. Refused / cap-reached approval returns structured { status: "refused" }.
        controls.approvalOutcomeHook = () =>
          Effect.succeed({
            status: "refused" as const,
            message: "Too many pending approvals.",
          });
        const refusedRes = yield* runTool("container_request_connection", {
          targetThreadId: dst,
          targetPort: 5435,
          reason: "Connect to debug port",
        });
        expect(refusedRes.isFailure).toBe(false);
        expect(refusedRes.result).toMatchObject({
          status: "refused",
          message: "Too many pending approvals.",
        });
        controls.approvalOutcomeHook = undefined;
      }).pipe(Effect.provide(fullLayer));
    },
  );

  it.effect(
    "fences cross-machine grants on policy disconnect, bilaterally re-confirms on reconnect, retires on grant_state=retired, and revokes on status-driven re-pair",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const src = ThreadId.make("t-policy-src");
        yield* store.upsert(makeContainerRecord(src));

        const req1 = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-pol-1"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: ThreadId.make("t-pol-dst-1"),
          targetPort: 3000,
        });
        const settled1 = yield* controls.settleApproval(req1.requestId!, "allowThread");
        const g1 = settled1.grantId!;
        yield* connections.reconcileNow;
        expect((yield* connections.getConnection(g1))?.installedState).toBe("installed");

        // 1. Policy disconnect fences non-terminally; reconnect bilaterally re-confirms via propose.
        const gate = yield* Deferred.make<void>();
        const fenced = yield* Deferred.make<void>();
        const reopened = yield* Deferred.make<void>();
        controls.policyOpenGate = gate;
        controls.onCapabilityPatch = (patch) => {
          if (patch.containerC2c === false) {
            Deferred.doneUnsafe(fenced, Exit.void);
          }
        };
        controls.onPolicyOpened = (epoch) => {
          if (epoch === 2) {
            Deferred.doneUnsafe(reopened, Exit.void);
          }
        };
        yield* controls.disconnectPolicySession();
        yield* Deferred.await(fenced);
        expect(yield* connections.isMeshC2cReady).toBe(false);
        const whileFenced = yield* connections.getConnection(g1);
        expect(whileFenced?.desiredState).toBe("active");
        expect(whileFenced?.installedState).toBe("absent");
        expect(whileFenced?.localPort).toBeNull();

        controls.policyOpenGate = undefined;
        controls.onCapabilityPatch = undefined;
        yield* Deferred.succeed(gate, undefined);
        yield* Deferred.await(reopened);
        yield* connections.reconcileNow;
        const afterReconnect = yield* connections.getConnection(g1);
        expect(afterReconnect?.desiredState).toBe("active");
        expect(afterReconnect?.installedState).toBe("installed");
        expect(controls.policyOps).toContain(`c2c_register:2:outbound:${g1}`);
        expect(controls.peerRpcCalls.filter((c) => c.request.op === "propose")).toHaveLength(2);

        // 2. Mesh grant_state "retired" terminates the source grant locally and unbinds it.
        const retiredUnbind = yield* Deferred.make<string>();
        controls.unbindHook = (id) =>
          id === g1 ? Deferred.succeed(retiredUnbind, id).pipe(Effect.asVoid) : Effect.void;
        yield* controls.pushGrantStateEvent({
          event: "grant_state",
          policy_epoch: 2,
          grant_id: g1,
          state: "retired",
          reason: "helper_retired",
        });
        expect(yield* Deferred.await(retiredUnbind)).toBe(g1);
        expect((yield* connections.getConnection(g1))?.desiredState).toBe("revoked");

        // 3. Status-driven pairing generation change revokes active cross-machine grants.
        controls.unbindHook = undefined;
        const req2 = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-pol-2"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: ThreadId.make("t-pol-dst-2"),
          targetPort: 3001,
        });
        const settled2 = yield* controls.settleApproval(req2.requestId!, "allowThread");
        const g2 = settled2.grantId!;
        yield* connections.reconcileNow;
        expect((yield* connections.getConnection(g2))?.installedState).toBe("installed");

        const repairUnbind = yield* Deferred.make<string>();
        controls.unbindHook = (id) =>
          id === g2 ? Deferred.succeed(repairUnbind, id).pipe(Effect.asVoid) : Effect.void;
        yield* controls.pushStatusUpdate({
          enabled: true,
          state: "online",
          auth_url: null,
          error: null,
          instance_id: LOCAL_INSTANCE_ID,
          name: "Local",
          ipc_version: 10,
          peers: [],
          servers: [{ instance_id: PEER_INSTANCE_ID, name: "Peer B", peer_id: "peer-b-key" }],
          controllers: [
            {
              controller_id: PEER_INSTANCE_ID,
              name: "Peer B",
              role: "control",
              generation: "gen-2",
              created_ms: BASE_TIME_MS + 1000,
              request_id: "pair-req-2",
            },
          ],
          pairings: [],
        });
        expect(yield* Deferred.await(repairUnbind)).toBe(g2);
        const afterRepair = yield* connections.getConnection(g2);
        expect(afterRepair?.desiredState).toBe("revoked");
        expect(afterRepair?.revocationReason).toBe("pairing_replaced");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "scopes c2cWatch bulk_epoch and detach per (threadId, generation) when two source threads share generation 1",
    () => {
      const { controls, layer } = makeHarness({ withMesh: false });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const srcA = ThreadId.make("t-gen1-src-a");
        const srcB = ThreadId.make("t-gen1-src-b");
        const dst = ThreadId.make("t-gen1-dst");
        yield* store.upsert(makeContainerRecord(srcA, { generation: 1 }));
        yield* store.upsert(makeContainerRecord(srcB, { generation: 1 }));
        yield* store.upsert(makeContainerRecord(dst, { generation: 1 }));

        const reqA = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-gen1-a"),
          sourceThreadId: srcA,
          targetThreadId: dst,
          targetPort: 8080,
        });
        const gA = (yield* controls.settleApproval(reqA.requestId!, "allowThread")).grantId!;
        const reqB = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-gen1-b"),
          sourceThreadId: srcB,
          targetThreadId: dst,
          targetPort: 8080,
        });
        const gB = (yield* controls.settleApproval(reqB.requestId!, "allowThread")).grantId!;
        yield* connections.reconcileNow;

        const portB = (yield* connections.getConnection(gB))!.localPort!;
        expect((yield* connections.getConnection(gA))?.installedState).toBe("installed");
        expect((yield* connections.getConnection(gB))?.installedState).toBe("installed");

        // 1. bulk_epoch bump on srcA rebinds ONLY srcA, leaving srcB untouched.
        yield* controls.pushC2CWatchFrame(srcA, 1, { bulk_epoch: 1 });
        const rebindA = yield* Deferred.make<ThreadId>();
        controls.bindHook = (input) =>
          Deferred.succeed(rebindA, input.sourceThreadId).pipe(
            Effect.as({ listenPort: controls.nextListenPort++, bulkEpoch: 2 }),
          );
        yield* controls.pushC2CWatchFrame(srcA, 1, { bulk_epoch: 2 });
        expect(yield* Deferred.await(rebindA)).toBe(srcA);
        yield* connections.reconcileNow;

        expect(controls.bindCalls.filter((b) => b.sourceThreadId === srcA)).toHaveLength(2);
        expect(controls.bindCalls.filter((b) => b.sourceThreadId === srcB)).toHaveLength(1);
        expect((yield* connections.getConnection(gB))?.localPort).toBe(portB);

        // 2. Watch stream ending (container detach) on srcA marks ONLY srcA absent/re-installing.
        const detachStarted = yield* Deferred.make<ThreadId>();
        const releaseDetachBind = yield* Deferred.make<ContainerBroker.BrokerC2CBindResult>();
        controls.bindHook = (input) =>
          Deferred.succeed(detachStarted, input.sourceThreadId).pipe(
            Effect.andThen(Deferred.await(releaseDetachBind)),
          );
        yield* controls.endC2CWatch(srcA, 1);
        expect(yield* Deferred.await(detachStarted)).toBe(srcA);
        expect((yield* connections.getConnection(gA))?.localPort).toBeNull();
        expect((yield* connections.getConnection(gB))?.installedState).toBe("installed");
        expect((yield* connections.getConnection(gB))?.localPort).toBe(portB);

        controls.bindHook = undefined;
        yield* Deferred.succeed(releaseDetachBind, {
          listenPort: controls.nextListenPort++,
          bulkEpoch: 3,
        });
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "handles inbound peer RPCs (propose, revision advance, renew, stale revision, revoke, tombstone, local rejection) and expires past-deadline renewals",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const caller: ContainerConnections.VerifiedMeshC2CPeer = {
          controllerId: PEER_INSTANCE_ID,
          pairingGeneration: "gen-1",
          pairingIdentity: `${PEER_INSTANCE_ID}:gen-1`,
          sourceInstanceId: PEER_INSTANCE_ID,
        };
        const runningTarget = ThreadId.make("t-in-run");
        const stoppedTarget = ThreadId.make("t-in-stop");
        const localSrc = ThreadId.make("t-in-local-src");
        yield* store.upsert(makeContainerRecord(runningTarget, { generation: 2 }));
        yield* store.upsert(
          makeContainerRecord(stoppedTarget, { desiredState: "absent", actualState: "absent" }),
        );
        yield* store.upsert(makeContainerRecord(localSrc));

        // 1. Revoke-before-propose persists tombstone so delayed propose cannot activate.
        const tombId = "b".repeat(64);
        expect(
          yield* connections.handleInboundPeerRpc({
            caller,
            request: {
              op: "revoke",
              grantId: tombId,
              reason: "early_cancel",
            },
          }),
        ).toEqual({ ok: true, status: "revoked" });
        const tombPropose = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "propose",
            grantId: tombId,
            sourceEnvironmentId: PEER_ENV_ID,
            sourceThreadId: ThreadId.make("t-peer-src"),
            sourceGeneration: 1,
            targetThreadId: runningTarget,
            targetPort: 8080,
            revision: 1,
            approvedAt: BASE_ISO,
            expiresAt: "2027-01-01T01:00:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(tombPropose).toMatchObject({ ok: false, status: "revoked" });

        // 2. Non-running target container is rejected on propose.
        const stoppedPropose = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "propose",
            grantId: "c".repeat(64),
            sourceEnvironmentId: PEER_ENV_ID,
            sourceThreadId: ThreadId.make("t-peer-src"),
            sourceGeneration: 1,
            targetThreadId: stoppedTarget,
            targetPort: 8080,
            revision: 1,
            approvedAt: BASE_ISO,
            expiresAt: "2027-01-01T01:00:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(stoppedPropose).toMatchObject({ ok: false, status: "rejected" });

        // 3. Valid inbound propose installs target policy and returns confirmed generation.
        const inGrantId = "d".repeat(64);
        const proposed = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "propose",
            grantId: inGrantId,
            sourceEnvironmentId: PEER_ENV_ID,
            sourceThreadId: ThreadId.make("t-peer-src"),
            sourceGeneration: 1,
            targetThreadId: runningTarget,
            targetPort: 8080,
            revision: 1,
            approvedAt: BASE_ISO,
            expiresAt: "2027-01-01T01:00:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(proposed).toMatchObject({
          ok: true,
          status: "confirmed",
          targetGeneration: 2,
          revision: 1,
        });
        expect(controls.policyOps).toContain(`c2c_register:1:inbound:${inGrantId}`);

        // 4. Duplicate propose with higher revision advances revision cleanly.
        const advanced = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "propose",
            grantId: inGrantId,
            sourceEnvironmentId: PEER_ENV_ID,
            sourceThreadId: ThreadId.make("t-peer-src"),
            sourceGeneration: 1,
            targetThreadId: runningTarget,
            targetGeneration: 2,
            targetPort: 8080,
            revision: 2,
            approvedAt: BASE_ISO,
            expiresAt: "2027-01-01T02:00:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(advanced).toMatchObject({ ok: true, status: "confirmed", revision: 2 });

        // 5. Lower renew revision is rejected; equal revision is an idempotent replay; higher succeeds.
        const staleRenew = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "renew",
            grantId: inGrantId,
            revision: 1,
            expiresAt: "2027-01-01T02:30:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(staleRenew).toMatchObject({ ok: false, status: "conflict" });

        const replayRenew = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "renew",
            grantId: inGrantId,
            revision: 2,
            expiresAt: "2027-01-01T02:00:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(replayRenew).toMatchObject({
          ok: true,
          status: "renewed",
          revision: 2,
          expiresAt: "2027-01-01T01:00:00.000Z",
          ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
        });

        const okRenew = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "renew",
            grantId: inGrantId,
            revision: 3,
            expiresAt: "2027-01-01T02:30:00.000Z",
            ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          },
        });
        expect(okRenew).toMatchObject({ ok: true, status: "renewed", revision: 3 });

        // 6. Remote peer cannot revoke a same-machine local grant.
        const localReq = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-in-local"),
          sourceThreadId: localSrc,
          targetThreadId: runningTarget,
          targetPort: 8082,
        });
        const localGrantId = (yield* controls.settleApproval(localReq.requestId!, "allowThread"))
          .grantId!;
        yield* connections.reconcileNow;
        const rejectLocalRevoke = yield* connections.handleInboundPeerRpc({
          caller,
          request: {
            op: "revoke",
            grantId: localGrantId,
            reason: "spoofed_remote_revoke",
          },
        });
        expect(rejectLocalRevoke).toMatchObject({ ok: false, status: "rejected" });
        expect((yield* connections.getConnection(localGrantId))?.desiredState).toBe("active");

        // 7. Valid remote revoke retires the inbound grant.
        expect(
          yield* connections.handleInboundPeerRpc({
            caller,
            request: {
              op: "revoke",
              grantId: inGrantId,
              reason: "source_closed",
            },
          }),
        ).toEqual({ ok: true, status: "revoked" });
        expect((yield* connections.getConnection(inGrantId))?.desiredState).toBe("revoked");

        // 8. Renewing after the lease deadline transactionally transitions to expired instead of reviving.
        const lateRenew = yield* store.renewC2CGrant!({
          id: localGrantId,
          expiresAt: "2027-01-01T03:00:00.000Z",
          approvedTtlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          updatedAt: "2027-01-01T01:05:00.000Z",
        });
        expect(lateRenew.status).toBe("terminal");
        if (lateRenew.status === "terminal") {
          expect(lateRenew.row.desiredState).toBe("expired");
        }
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "enforces bounded terminal denial evidence cap (capacity_exceeded) and prunes expired evidence once outside window",
    () =>
      Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        const makeRow = (hexChar: string): ContainerStore.ContainerC2CGrantRow => ({
          id: hexChar.repeat(64),
          direction: "outbound",
          sourceEnvironmentId: LOCAL_ENV_ID,
          sourceInstanceId: LOCAL_INSTANCE_ID,
          sourceThreadId: ThreadId.make("t-cap-src"),
          sourceGeneration: 1,
          targetEnvironmentId: PEER_ENV_ID,
          targetInstanceId: PEER_INSTANCE_ID,
          targetThreadId: ThreadId.make("t-cap-dst"),
          targetGeneration: 1,
          targetPort: 8080,
          localPort: null,
          pairingIdentity: `${PEER_INSTANCE_ID}:gen-1`,
          desiredState: "revoked",
          revision: 1,
          approvedAt: BASE_ISO,
          expiresAt: "2027-01-01T01:00:00.000Z",
          approvedTtlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
          peerAckRevision: null,
          peerNotificationPending: false,
          revokedAt: "2027-01-01T00:05:00.000Z",
          revocationReason: "user_revoked",
          updatedAt: "2027-01-01T00:05:00.000Z",
        });

        expect(
          (yield* store.insertC2CGrant!({
            row: makeRow("1"),
            denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
            maxTerminalEvidence: 2,
          })).status,
        ).toBe("inserted");
        expect(
          (yield* store.insertC2CGrant!({
            row: makeRow("2"),
            denialWindowCutoffIso: "2026-12-31T00:00:00.000Z",
            maxTerminalEvidence: 2,
          })).status,
        ).toBe("inserted");

        // Both terminal rows are within the denial window, so a 3rd insert hits capacity_exceeded.
        expect(
          (yield* store.insertC2CGrant!({
            row: {
              ...makeRow("3"),
              desiredState: "pending",
              revokedAt: null,
              revocationReason: null,
            },
            denialWindowCutoffIso: "2027-01-01T00:00:00.000Z",
            maxTerminalEvidence: 2,
          })).status,
        ).toBe("capacity_exceeded");

        // Once the denial window cutoff moves past updatedAt AND expiresAt, old rows prune and insert succeeds.
        expect(
          (yield* store.insertC2CGrant!({
            row: {
              ...makeRow("3"),
              desiredState: "pending",
              revokedAt: null,
              revocationReason: null,
            },
            denialWindowCutoffIso: "2027-01-02T00:00:00.000Z",
            maxTerminalEvidence: 2,
          })).status,
        ).toBe("inserted");
      }).pipe(
        Effect.provide(
          ContainerStore.layer.pipe(
            Layer.provideMerge(SqlitePersistence.layerMemory),
            Layer.provide(NodeServices.layer),
          ),
        ),
      ),
  );

  it.live(
    "sendHttpJsonOverSocket decodes Transfer-Encoding: chunked JSON replies and fails fast on abrupt socket close",
    () =>
      Effect.gen(function* () {
        const runSocketCase = (mode: "chunked" | "abrupt") =>
          Effect.acquireUseRelease(
            Effect.callback<
              { readonly server: NodeNet.Server; readonly port: number },
              ContainerOperationError
            >((resume) => {
              const server = NodeNet.createServer((srvSocket) => {
                let received = "";
                let replied = false;
                srvSocket.on("data", (chunk: Buffer) => {
                  if (replied) return;
                  received += chunk.toString("utf8");
                  if (!received.includes("\r\n\r\n")) return;
                  replied = true;
                  if (mode === "chunked") {
                    const part1 = '{"ok":true,';
                    const part2 = '"status":"confirmed"}';
                    srvSocket.write(
                      "HTTP/1.1 200 OK\r\n" +
                        "Content-Type: application/json\r\n" +
                        "Transfer-Encoding: chunked\r\n" +
                        "Connection: close\r\n\r\n",
                    );
                    srvSocket.write(`${part1.length.toString(16)}\r\n${part1}\r\n`);
                    setImmediate(() => {
                      srvSocket.end(`${part2.length.toString(16)}\r\n${part2}\r\n0\r\n\r\n`);
                    });
                  } else {
                    srvSocket.write(
                      "HTTP/1.1 200 OK\r\n" +
                        "Content-Type: application/json\r\n" +
                        "Content-Length: 40\r\n\r\n" +
                        '{"ok":true',
                    );
                    setImmediate(() => {
                      srvSocket.destroy();
                    });
                  }
                });
              });
              server.once("error", (err) =>
                resume(
                  Effect.fail(
                    new ContainerOperationError({
                      operation: "socketServer",
                      detail: err.message,
                    }),
                  ),
                ),
              );
              server.listen(0, "127.0.0.1", () => {
                const addr = server.address();
                if (addr === null || typeof addr === "string") {
                  server.close();
                  resume(
                    Effect.fail(
                      new ContainerOperationError({
                        operation: "socketServer",
                        detail: "Expected TCP listener address",
                      }),
                    ),
                  );
                  return;
                }
                resume(Effect.succeed({ server, port: addr.port }));
              });
              return Effect.sync(() => {
                server.close();
              });
            }),
            ({ port }) =>
              Effect.gen(function* () {
                const clientSocket = yield* Effect.callback<
                  NodeNet.Socket,
                  ContainerOperationError
                >((resume) => {
                  const sock = NodeNet.createConnection({ host: "127.0.0.1", port }, () => {
                    sock.pause();
                    resume(Effect.succeed(sock));
                  });
                  sock.once("error", (err) =>
                    resume(
                      Effect.fail(
                        new ContainerOperationError({
                          operation: "socketConnect",
                          detail: err.message,
                        }),
                      ),
                    ),
                  );
                  return Effect.sync(() => {
                    sock.destroy();
                  });
                });
                return yield* ContainerConnections.sendHttpJsonOverSocket(
                  clientSocket,
                  ContainerConnections.MESH_CONTAINER_C2C_PATH,
                  '{"op":"ping"}',
                ).pipe(Effect.exit);
              }),
            ({ server }) =>
              Effect.callback<void>((resume) => {
                server.close(() => resume(Effect.void));
              }),
          );

        const chunkedExit = yield* runSocketCase("chunked");
        expect(Exit.isSuccess(chunkedExit)).toBe(true);
        if (Exit.isSuccess(chunkedExit)) {
          expect(chunkedExit.value).toEqual({
            status: 200,
            body: '{"ok":true,"status":"confirmed"}',
          });
        }

        const abruptExit = yield* runSocketCase("abrupt");
        expect(Exit.isFailure(abruptExit)).toBe(true);
      }),
  );

  it.effect(
    "does not revoke active cross-machine grants when Mesh status is starting or reconnecting with empty lists",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const store = yield* ContainerStore.ContainerStore;
        const connections = yield* ContainerConnections.ContainerConnections;
        const src = ThreadId.make("t-transient-src");
        const dst = ThreadId.make("t-transient-dst");
        yield* store.upsert(makeContainerRecord(src));

        const req = yield* connections.requestConnection({
          commandId: CommandId.make("cmd-transient"),
          sourceThreadId: src,
          targetEnvironmentId: PEER_ENV_ID,
          targetThreadId: dst,
          targetPort: 8080,
        });
        const grantId = (yield* controls.settleApproval(req.requestId!, "allowThread")).grantId!;
        yield* connections.reconcileNow;
        expect((yield* connections.getConnection(grantId))?.desiredState).toBe("active");
        expect((yield* connections.getConnection(grantId))?.installedState).toBe("installed");

        // Starting or reconnecting helpers report empty controllers/servers: fence only, never revoke.
        for (const transientState of ["starting", "reconnecting"] as const) {
          yield* controls.pushStatusUpdate({
            enabled: true,
            state: transientState,
            auth_url: null,
            error: null,
            instance_id: LOCAL_INSTANCE_ID,
            name: "Local",
            ipc_version: 10,
            peers: [],
            servers: [],
            controllers: [],
            pairings: [],
          });
          yield* connections.reconcileStartup;
          const afterTransient = yield* connections.getConnection(grantId);
          expect(afterTransient?.desiredState).toBe("active");
          expect(afterTransient?.revocationReason).toBeNull();
        }

        // Once status is authoritative ("online") with empty servers, the server is forgotten and revokes.
        const unbindDone = yield* Deferred.make<string>();
        controls.unbindHook = (id) => Deferred.succeed(unbindDone, id).pipe(Effect.asVoid);
        yield* controls.pushStatusUpdate({
          enabled: true,
          state: "online",
          auth_url: null,
          error: null,
          instance_id: LOCAL_INSTANCE_ID,
          name: "Local",
          ipc_version: 10,
          peers: [],
          servers: [],
          controllers: [],
          pairings: [],
        });
        expect(yield* Deferred.await(unbindDone)).toBe(grantId);
        const afterForgotten = yield* connections.getConnection(grantId);
        expect(afterForgotten?.desiredState).toBe("revoked");
        expect(afterForgotten?.revocationReason).toBe("server_forgotten");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "recovers containerC2c readiness on late helper start and after policy disconnect with zero grants",
    () => {
      const { controls, layer } = makeHarness({ withMesh: true });
      controls.capabilitiesHook = () => Effect.fail(new MeshControl.MeshHelperUnavailableError({}));
      return Effect.gen(function* () {
        yield* TestClock.setTime(BASE_TIME_MS);
        const connections = yield* ContainerConnections.ContainerConnections;

        // 1. Late helper start with zero grants: startup stays false and schedules backed-off retry.
        yield* controls.pushStatusUpdate({
          enabled: true,
          state: "starting",
          auth_url: null,
          error: null,
          instance_id: LOCAL_INSTANCE_ID,
          name: "Local",
          ipc_version: 10,
          peers: [],
          servers: [],
          controllers: [],
          pairings: [],
        });
        yield* connections.reconcileStartup;
        expect(yield* connections.isMeshC2cReady).toBe(false);

        // Let the forked retry fiber park in TestClock sleep, then bring helper capabilities online.
        yield* TestClock.adjust(Duration.millis(1));
        const readyAfterLateStart = yield* Deferred.make<void>();
        controls.onCapabilityPatch = (patch) => {
          if (patch.containerC2c === true) {
            Deferred.doneUnsafe(readyAfterLateStart, Exit.void);
          }
        };
        controls.capabilitiesHook = undefined;
        yield* TestClock.adjust(Duration.seconds(2));
        yield* Deferred.await(readyAfterLateStart);
        expect(yield* connections.isMeshC2cReady).toBe(true);
        expect(controls.policyOps).toContain("open:1");
        expect(controls.policyOps).toContain("broker_state:1:true");

        // 2. Policy disconnect with zero grants: fences to false, immediately re-opens epoch 2,
        //    and recovers containerC2c -> true without any active grant.
        const epoch2Ready = yield* Deferred.make<void>();
        let sawFalseAfterDisconnect = false;
        controls.onCapabilityPatch = (patch) => {
          if (patch.containerC2c === false) {
            sawFalseAfterDisconnect = true;
          } else if (patch.containerC2c === true && sawFalseAfterDisconnect) {
            Deferred.doneUnsafe(epoch2Ready, Exit.void);
          }
        };
        yield* controls.disconnectPolicySession();
        yield* Deferred.await(epoch2Ready);
        expect(sawFalseAfterDisconnect).toBe(true);
        expect(yield* connections.isMeshC2cReady).toBe(true);
        expect(controls.policyOps).toContain("open:2");
        expect(controls.policyOps).toContain("broker_state:2:true");
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "stays strictly idle at rest (zero probes and zero SQLite queries) with zero grants when broker is unready or helper is absent, and wakes onBrokerReady",
    () =>
      Effect.gen(function* () {
        // (a) Zero grants + broker probe failing: zero polling across 5 minutes, wakes immediately on onBrokerReady.
        const brokerDown = makeHarness({ withMesh: true });
        brokerDown.controls.brokerProbeHook = () => Effect.succeed({ ok: false });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const connections = yield* ContainerConnections.ContainerConnections;
          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshC2cReady).toBe(false);

          const probesAfterStartup = brokerDown.controls.brokerProbeCount;
          const queriesAfterStartup = brokerDown.controls.pendingQueryCount;
          expect(probesAfterStartup).toBeGreaterThan(0);
          expect(queriesAfterStartup).toBeGreaterThan(0);

          yield* TestClock.adjust(Duration.minutes(5));
          expect(brokerDown.controls.brokerProbeCount).toBe(probesAfterStartup);
          expect(brokerDown.controls.pendingQueryCount).toBe(queriesAfterStartup);

          // Event-driven broker start immediately wakes reconcile and flips containerC2c -> true.
          const readyOnBrokerStart = yield* Deferred.make<void>();
          brokerDown.controls.onCapabilityPatch = (patch) => {
            if (patch.containerC2c === true) {
              Deferred.doneUnsafe(readyOnBrokerStart, Exit.void);
            }
          };
          brokerDown.controls.brokerProbeHook = undefined;
          brokerDown.controls.triggerBrokerReady();
          yield* Deferred.await(readyOnBrokerStart);
          expect(yield* connections.isMeshC2cReady).toBe(true);
          expect(brokerDown.controls.policyOps).toContain("broker_state:1:true");
        }).pipe(Effect.provide(brokerDown.layer));

        // (b) Zero grants + helperStatus === null (helper absent/not running): zero timers across 5 minutes.
        const helperAbsent = makeHarness({ withMesh: true });
        helperAbsent.controls.statusHook = () =>
          Effect.fail(new MeshControl.MeshHelperUnavailableError({}));
        helperAbsent.controls.capabilitiesHook = () =>
          Effect.fail(new MeshControl.MeshHelperUnavailableError({}));
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const connections = yield* ContainerConnections.ContainerConnections;
          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshC2cReady).toBe(false);

          const probesAfterStartup = helperAbsent.controls.brokerProbeCount;
          const queriesAfterStartup = helperAbsent.controls.pendingQueryCount;
          expect(probesAfterStartup).toBe(0);
          expect(queriesAfterStartup).toBeGreaterThan(0);

          yield* TestClock.adjust(Duration.minutes(5));
          expect(helperAbsent.controls.brokerProbeCount).toBe(probesAfterStartup);
          expect(helperAbsent.controls.pendingQueryCount).toBe(queriesAfterStartup);
        }).pipe(Effect.provide(helperAbsent.layer));
      }),
  );
});

describe("M4-C1: Single-owner container_policy multiplexing & ContainerEditor lifecycle wiring", () => {
  const EDITOR_LOCAL_ID = "a".repeat(64);
  const EDITOR_PEER_ID = "b".repeat(64);

  const makeIntegratedEditorHarness = (options?: {
    readonly managedPolicyDocument?: Parameters<typeof ManagedPolicy.layerTest>[0];
  }) => {
    const base = makeHarness({ withMesh: true });
    let statusOverride: MeshControl.HelperStatus = {
      enabled: true,
      state: "online",
      auth_url: null,
      error: null,
      instance_id: EDITOR_LOCAL_ID,
      name: "Local",
      ipc_version: 10,
      peers: [],
      servers: [{ instance_id: EDITOR_PEER_ID, name: "Peer B", peer_id: "peer-b-key" }],
      controllers: [
        {
          controller_id: EDITOR_PEER_ID,
          name: "Peer B",
          role: "control",
          generation: "gen-1",
          created_ms: BASE_TIME_MS,
          request_id: "pair-req-1",
        },
      ],
      pairings: [],
    };
    base.controls.statusHook = () => Effect.sync(() => statusOverride);

    const localHelperLayer = Layer.fresh(MeshHelper.layerLocal);
    const policyLayer =
      options?.managedPolicyDocument !== undefined
        ? ManagedPolicy.layerTest(options.managedPolicyDocument).pipe(
            Layer.provide(NodeServices.layer),
          )
        : Layer.empty;
    const baseWithExtras = base.layer.pipe(
      Layer.provideMerge(Layer.mergeAll(localHelperLayer, policyLayer)),
    );
    const sshPortLayer = Layer.succeed(
      ContainerEditor.ContainerEditorSshPort,
      ContainerEditor.ContainerEditorSshPort.of({
        aliasFor: ({ threadSlug }) => Effect.succeed(`noli-container-local-${threadSlug}`),
        lookupAlias: ({ threadSlug }) => Effect.succeed(`noli-container-local-${threadSlug}`),
        drop: () => Effect.void,
        retain: () => Effect.void,
      }),
    );
    const editorLayer = ContainerEditor.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          ContainerLayers.layerEditorMeshPort,
          sshPortLayer,
          ContainerLayers.layerEditorThreadPort,
        ),
      ),
      Layer.provideMerge(ContainerEditorStore.layer),
      Layer.provideMerge(baseWithExtras),
    );
    const fullLayer = ContainerLayers.layerEditorLifecycle.pipe(Layer.provideMerge(editorLayer));
    return {
      controls: base.controls,
      layer: fullLayer,
      setStatus: (next: MeshControl.HelperStatus) => {
        statusOverride = next;
      },
      currentStatus: () => statusOverride,
    };
  };

  it.effect(
    "multiplexes ContainerConnections and ContainerEditor over a single openContainerPolicy session and delivers SessionReady/GrantState/SessionLost",
    () =>
      Effect.gen(function* () {
        const harness = makeIntegratedEditorHarness();
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const store = yield* ContainerStore.ContainerStore;
          const connections = yield* ContainerConnections.ContainerConnections;
          const editor = yield* ContainerEditor.ContainerEditor;
          const threadId = ThreadId.make("t-editor-mux");
          yield* store.upsert(makeContainerRecord(threadId, { generation: 2 }));

          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshC2cReady).toBe(true);
          expect(yield* connections.isMeshEditorSshReady).toBe(true);
          expect(harness.controls.policyOps.filter((op) => op.startsWith("open:"))).toHaveLength(1);

          // Local editor grant installs over the SAME policy session with matching source/target peer IDs.
          const waitReady = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-local" && item.status === "ready"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* editor.open({
            grantId: "ed-local",
            threadId,
            editor: "vscode",
            route: { direction: "local" },
          });
          yield* Fiber.join(waitReady);
          expect(harness.controls.policyOps.filter((op) => op.startsWith("open:"))).toHaveLength(1);
          expect(harness.controls.editorRegisterInputs[0]).toMatchObject({
            grantId: "ed-local",
            direction: "local",
            sourcePeerId: EDITOR_LOCAL_ID,
            targetPeerId: EDITOR_LOCAL_ID,
            targetGeneration: 2,
          });

          // Outbound editor grant omits targetGeneration per Mesh IPC 10 contract.
          const waitOutboundReady = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-outbound" && item.status === "ready"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* editor.open({
            grantId: "ed-outbound",
            threadId: ThreadId.make("t-remote-out"),
            editor: "cursor",
            route: {
              direction: "outbound",
              targetInstanceId: EDITOR_PEER_ID,
              pairingIdentity: `server:${EDITOR_PEER_ID}:peer-b-key`,
              generation: 5,
            },
          });
          yield* Fiber.join(waitOutboundReady);
          const outboundReg = harness.controls.editorRegisterInputs.find(
            (reg) => reg.grantId === "ed-outbound",
          );
          expect(outboundReg).toBeDefined();
          expect("targetGeneration" in outboundReg!).toBe(false);

          // GrantState attached -> detached flows over the shared session to ContainerEditor.
          const waitAttached = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-local" && item.status === "attached"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* harness.controls.pushGrantStateEvent({
            event: "grant_state",
            policy_epoch: 1,
            grant_id: "ed-local",
            state: "attached",
            reason: "",
          });
          yield* Fiber.join(waitAttached);

          // Policy session drop delivers SessionLost while epoch 2 open is gated -> preparing +
          // disconnectExpiresAt set + isMeshEditorSshReady === false; releasing the gate re-installs
          // the grant into disconnected and restores isMeshEditorSshReady === true.
          const gate = yield* Deferred.make<void>();
          harness.controls.policyOpenGate = gate;
          const waitPreparing = yield* editor.changes.pipe(
            Stream.filter(
              (item) =>
                item.grantId === "ed-local" &&
                item.status === "preparing" &&
                item.disconnectExpiresAt !== undefined,
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* harness.controls.disconnectPolicySession();
          yield* Fiber.join(waitPreparing);
          const whileGated = yield* editor.get("ed-local");
          expect(whileGated?.status).toBe("preparing");
          expect(whileGated?.disconnectExpiresAt).toBeDefined();
          expect(yield* connections.isMeshEditorSshReady).toBe(false);

          const waitDisconnected = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-local" && item.status === "disconnected"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          harness.controls.policyOpenGate = undefined;
          yield* Deferred.succeed(gate, undefined);
          yield* Fiber.join(waitDisconnected);
          expect(yield* connections.isMeshEditorSshReady).toBe(true);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "supports local_only helper mode (enabled: false) and respects ManagedPolicy containerEditors: false",
    () =>
      Effect.gen(function* () {
        // (a) local_only helper wakes on requestHelper and opens container_policy even with enabled: false.
        const localOnly = makeIntegratedEditorHarness();
        localOnly.setStatus({
          ...localOnly.currentStatus(),
          enabled: false,
          state: "off",
        });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const store = yield* ContainerStore.ContainerStore;
          const connections = yield* ContainerConnections.ContainerConnections;
          const localHelper = yield* MeshHelper.MeshLocalHelper;
          const editor = yield* ContainerEditor.ContainerEditor;
          const threadId = ThreadId.make("t-local-only-editor");
          yield* store.upsert(makeContainerRecord(threadId, { generation: 1 }));

          // Simulate local_only helper starting on request.
          yield* localHelper.requested.pipe(
            Effect.andThen(
              SubscriptionRef.set(localHelper.state, {
                mode: "local_only",
                epoch: 1,
                unavailable: null,
              }),
            ),
            Effect.forkChild({ startImmediately: true }),
          );

          const waitReady = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-local-only" && item.status === "ready"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* editor.open({
            grantId: "ed-local-only",
            threadId,
            editor: "ssh",
            route: { direction: "local" },
          });
          yield* Fiber.join(waitReady);
          expect(yield* connections.isMeshEditorSshReady).toBe(true);
        }).pipe(Effect.provide(localOnly.layer));

        // (b) ManagedPolicy containerEditors: false blocks editor SSH advertisement and status.
        const policyDenied = makeIntegratedEditorHarness({
          managedPolicyDocument: {
            schemaVersion: 1,
            organization: "Example Corp",
            limits: { containerEditors: false },
          },
        });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const connections = yield* ContainerConnections.ContainerConnections;
          const editor = yield* ContainerEditor.ContainerEditor;
          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshC2cReady).toBe(true);
          expect(yield* connections.isMeshEditorSshReady).toBe(false);
          const status = yield* editor.editorStatus(ThreadId.make("t-policy-denied"));
          expect(status.managedPolicyAllowsEditors).toBe(false);
          expect(status.editorSshAvailable).toBe(false);
          expect(status.unavailableReason).toContain("Example Corp");

          // Direct editorRegister must also fail closed under containerEditors: false so persisted
          // grants can never be re-registered on SessionReady.
          const refusedReg = yield* Effect.exit(
            connections.editorRegister({
              grantId: "ed-persisted",
              direction: "local",
              controllerInstanceId: EDITOR_LOCAL_ID,
              targetInstanceId: EDITOR_LOCAL_ID,
              threadId: ThreadId.make("t-policy-denied"),
              threadSlug: MeshControl.deriveContainerThreadSlug("t-policy-denied"),
              generation: 1,
              pairingIdentity: null,
              expiresAtMs: BASE_TIME_MS + 3_600_000,
            }),
          );
          expect(Exit.isFailure(refusedReg)).toBe(true);
        }).pipe(Effect.provide(policyDenied.layer));
      }),
  );

  it.effect(
    "ends editor leases via layerEditorLifecycle on thread stop/archive/rebuild/delete and Mesh pairing replacement or role loss",
    () =>
      Effect.gen(function* () {
        const harness = makeIntegratedEditorHarness();
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const store = yield* ContainerStore.ContainerStore;
          const connections = yield* ContainerConnections.ContainerConnections;
          const editor = yield* ContainerEditor.ContainerEditor;
          const threadA = ThreadId.make("t-ed-life-a");
          const threadB = ThreadId.make("t-ed-life-b");
          const threadC = ThreadId.make("t-ed-life-c");
          yield* store.upsert(makeContainerRecord(threadA, { generation: 1 }));
          yield* store.upsert(makeContainerRecord(threadB, { generation: 1 }));
          yield* store.upsert(makeContainerRecord(threadC, { generation: 1 }));

          yield* connections.reconcileStartup;

          // Seed baseline pairing status into statusStream watcher before opening inbound grant.
          yield* harness.controls.pushStatusUpdate(harness.currentStatus());
          yield* connections.reconcileNow;

          const openAndAwait = (grantId: string, input: ContainerEditor.OpenContainerEditorInput) =>
            Effect.gen(function* () {
              const ready = yield* editor.changes.pipe(
                Stream.filter((item) => item.grantId === grantId && item.status === "ready"),
                Stream.runHead,
                Effect.forkChild({ startImmediately: true }),
              );
              yield* editor.open(input);
              yield* Fiber.join(ready);
            });

          yield* openAndAwait("ed-rebuild", {
            grantId: "ed-rebuild",
            threadId: threadA,
            editor: "ssh",
            route: { direction: "local" },
          });
          yield* harness.controls.triggerLifecycle(threadA, "rebuild");
          expect((yield* editor.get("ed-rebuild"))?.status).toBe("revoked");

          yield* openAndAwait("ed-archive", {
            grantId: "ed-archive",
            threadId: threadB,
            editor: "ssh",
            route: { direction: "local" },
          });
          yield* store.setDesiredState(threadB, "absent", BASE_ISO);
          yield* harness.controls.triggerLifecycle(threadB, "stop");
          expect((yield* editor.get("ed-archive"))?.status).toBe("revoked");

          yield* openAndAwait("ed-delete", {
            grantId: "ed-delete",
            threadId: threadC,
            editor: "ssh",
            route: { direction: "local" },
          });
          yield* harness.controls.triggerLifecycle(threadC, "delete");
          expect((yield* editor.get("ed-delete"))?.status).toBe("revoked");

          // Inbound grant revoked when controller pairing generation changes (pairing_replaced).
          yield* openAndAwait("ed-inbound-pair", {
            grantId: "ed-inbound-pair",
            threadId: threadA,
            editor: "vscode",
            route: {
              direction: "inbound",
              controllerInstanceId: EDITOR_PEER_ID,
              pairingIdentity: `${EDITOR_PEER_ID}:gen-1`,
            },
          });
          const waitPairRevoked = yield* editor.changes.pipe(
            Stream.filter(
              (item) => item.grantId === "ed-inbound-pair" && item.status === "revoked",
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          const replacedStatus: MeshControl.HelperStatus = {
            ...harness.currentStatus(),
            controllers: [
              {
                controller_id: EDITOR_PEER_ID,
                name: "Peer B",
                role: "control",
                generation: "gen-2",
                created_ms: BASE_TIME_MS,
                request_id: "pair-req-2",
              },
            ],
          };
          harness.setStatus(replacedStatus);
          yield* harness.controls.pushStatusUpdate(replacedStatus);
          yield* Fiber.join(waitPairRevoked);
          expect((yield* editor.get("ed-inbound-pair"))?.status).toBe("revoked");

          // Inbound grant revoked when controller role downgrades to chat (role_lost).
          yield* openAndAwait("ed-inbound-role", {
            grantId: "ed-inbound-role",
            threadId: threadA,
            editor: "vscode",
            route: {
              direction: "inbound",
              controllerInstanceId: EDITOR_PEER_ID,
              pairingIdentity: `${EDITOR_PEER_ID}:gen-2`,
            },
          });
          const waitRoleRevoked = yield* editor.changes.pipe(
            Stream.filter(
              (item) => item.grantId === "ed-inbound-role" && item.status === "revoked",
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          const chatOnlyStatus: MeshControl.HelperStatus = {
            ...replacedStatus,
            controllers: [
              {
                controller_id: EDITOR_PEER_ID,
                name: "Peer B",
                role: "control_no_ssh",
                generation: "gen-2",
                created_ms: BASE_TIME_MS,
                request_id: "pair-req-2",
              },
            ],
          };
          harness.setStatus(chatOnlyStatus);
          yield* harness.controls.pushStatusUpdate(chatOnlyStatus);
          yield* Fiber.join(waitRoleRevoked);
          expect((yield* editor.get("ed-inbound-role"))?.status).toBe("revoked");

          // Repeating status frames for an already-chat-only controller must NOT re-fire invalidation.
          // Use a sentinel controller added then removed behind both repeated frames as a FIFO barrier.
          const sentinelPeer = "d".repeat(64);
          const invalidatedPeers: Array<string> = [];
          const sentinelDone = yield* Deferred.make<void>();
          const unregisterSpy = connections.registerPairingInvalidationListener((event) =>
            Effect.sync(() => {
              if (event.peerInstanceId !== undefined) {
                invalidatedPeers.push(event.peerInstanceId);
              }
              if (event.peerInstanceId === sentinelPeer) {
                Deferred.doneUnsafe(sentinelDone, Exit.void);
              }
            }),
          );
          yield* harness.controls.pushStatusUpdate(chatOnlyStatus);
          yield* harness.controls.pushStatusUpdate({
            ...chatOnlyStatus,
            controllers: [
              ...chatOnlyStatus.controllers,
              {
                controller_id: sentinelPeer,
                name: "Sentinel",
                role: "control",
                generation: "s-1",
                created_ms: BASE_TIME_MS,
                request_id: "pair-req-s",
              },
            ],
          });
          yield* harness.controls.pushStatusUpdate(chatOnlyStatus);
          yield* Deferred.await(sentinelDone);
          unregisterSpy();
          expect(invalidatedPeers.filter((id) => id === EDITOR_PEER_ID)).toEqual([]);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "preserves live editor grants across broker reset + recovery in the same policyEpoch without duplicate editor_register",
    () =>
      Effect.gen(function* () {
        const harness = makeIntegratedEditorHarness();
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const store = yield* ContainerStore.ContainerStore;
          const connections = yield* ContainerConnections.ContainerConnections;
          const editor = yield* ContainerEditor.ContainerEditor;
          const threadId = ThreadId.make("t-ed-broker-reset");
          yield* store.upsert(makeContainerRecord(threadId, { generation: 1 }));

          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshEditorSshReady).toBe(true);

          const waitReady = yield* editor.changes.pipe(
            Stream.filter((item) => item.grantId === "ed-broker-reset" && item.status === "ready"),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* editor.open({
            grantId: "ed-broker-reset",
            threadId,
            editor: "vscode",
            route: { direction: "local" },
          });
          yield* Fiber.join(waitReady);

          const waitAttached = yield* editor.changes.pipe(
            Stream.filter(
              (item) => item.grantId === "ed-broker-reset" && item.status === "attached",
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          yield* harness.controls.pushGrantStateEvent({
            event: "grant_state",
            policy_epoch: 1,
            grant_id: "ed-broker-reset",
            state: "attached",
            reason: "",
          });
          yield* Fiber.join(waitAttached);

          // Simulate broker crash while policy session stays open in epoch 1.
          const capCleared = yield* Deferred.make<void>();
          harness.controls.onCapabilityPatch = (patch) => {
            if (patch.containerEditorSsh === false) {
              Deferred.doneUnsafe(capCleared, Exit.void);
            }
          };
          harness.controls.brokerProbeHook = () => Effect.succeed({ ok: false });
          const waitPreparing = yield* editor.changes.pipe(
            Stream.filter(
              (item) =>
                item.grantId === "ed-broker-reset" &&
                item.status === "preparing" &&
                item.disconnectExpiresAt !== undefined,
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          harness.controls.triggerBrokerReset();
          yield* Fiber.join(waitPreparing);
          yield* Deferred.await(capCleared);
          expect(yield* connections.isMeshEditorSshReady).toBe(false);

          // Broker recovers in the same policyEpoch 1: grant re-installs cleanly with ONLY ONE
          // editor_register call (never failing with "grant_id is already active").
          const waitRecovered = yield* editor.changes.pipe(
            Stream.filter(
              (item) => item.grantId === "ed-broker-reset" && item.status === "disconnected",
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );
          harness.controls.onCapabilityPatch = undefined;
          harness.controls.brokerProbeHook = undefined;
          harness.controls.triggerBrokerReady();
          yield* Fiber.join(waitRecovered);
          expect(yield* connections.isMeshEditorSshReady).toBe(true);
          expect((yield* editor.get("ed-broker-reset"))?.status).toBe("disconnected");
          expect(
            harness.controls.policyOps.filter((op) => op === "editor_register:1:ed-broker-reset"),
          ).toHaveLength(1);
        }).pipe(Effect.provide(harness.layer));
      }),
  );

  it.effect(
    "skips duplicate c2c_register on same-epoch Step 3 bind retry and inbound restart, enforces terminal vs non-extending renewal errors, and stays idle when IPC 10 helper reports zero container caps",
    () =>
      Effect.gen(function* () {
        // (a) Step 3 broker.c2cBind failure + retry in the same policyEpoch must NOT re-send c2c_register,
        //     non-extending renewConnection fails with connection_conflict, and revoked grant renewal
        //     still fails with connection_revoked even for a shorter TTL.
        const c2cHarness = makeHarness({ withMesh: true });
        let failBind = true;
        const firstBindAttempted = yield* Deferred.make<void>();
        c2cHarness.controls.bindHook = (input) => {
          if (failBind) {
            Deferred.doneUnsafe(firstBindAttempted, Exit.void);
            return Effect.fail(
              new ContainerOperationError({ operation: "c2cBind", detail: "transient bind error" }),
            );
          }
          const port = c2cHarness.controls.nextListenPort++;
          return Effect.succeed({
            ok: true,
            grant_id: input.grantId,
            listen_port: port,
            listenPort: port,
          });
        };
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const store = yield* ContainerStore.ContainerStore;
          const connections = yield* ContainerConnections.ContainerConnections;
          const src = ThreadId.make("t-step3-retry-src");
          const dst = ThreadId.make("t-step3-retry-dst");
          yield* store.upsert(makeContainerRecord(src));

          const requested = yield* connections.requestConnection({
            commandId: CommandId.make("cmd-step3-retry"),
            sourceThreadId: src,
            targetEnvironmentId: PEER_ENV_ID,
            targetThreadId: dst,
            targetPort: 4000,
            ttlMs: 2 * CONTAINER_C2C_DEFAULT_TTL_MS,
          });
          const grantId = (yield* c2cHarness.controls.settleApproval(
            requested.requestId!,
            "allowThread",
          )).grantId!;

          // Drain the background wake from settleApproval, then run a clean failing pass.
          yield* Deferred.await(firstBindAttempted);
          yield* connections.reconcileNow;
          expect((yield* connections.getConnection(grantId))?.installedState).toBe("failed");

          // Retry in the same policyEpoch succeeds Step 3 WITHOUT sending a second c2c_register.
          failBind = false;
          yield* connections.reconcileNow;
          expect((yield* connections.getConnection(grantId))?.installedState).toBe("installed");
          expect(
            c2cHarness.controls.policyOps.filter((op) =>
              op.startsWith(`c2c_register:1:outbound:${grantId}`),
            ),
          ).toHaveLength(1);

          // Non-extending renewal (1h <= current 2h expiry) fails closed with connection_conflict.
          const nonExtending = yield* Effect.exit(
            connections.renewConnection({
              commandId: CommandId.make("cmd-non-extending"),
              grantId,
              ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
            }),
          );
          expect(Exit.isFailure(nonExtending)).toBe(true);
          if (Exit.isFailure(nonExtending)) {
            const err = Cause.squash(nonExtending.cause);
            expect(err).toBeInstanceOf(ContainerConfinementError);
            expect((err as ContainerConfinementError).code).toBe("connection_conflict");
          }

          // Revoking a 2h grant and attempting to renew with 1h must report connection_revoked.
          yield* connections.revokeConnection({
            commandId: CommandId.make("cmd-revoke-before-renew"),
            grantId,
          });
          const renewRevoked = yield* Effect.exit(
            connections.renewConnection({
              commandId: CommandId.make("cmd-renew-revoked"),
              grantId,
              ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
            }),
          );
          expect(Exit.isFailure(renewRevoked)).toBe(true);
          if (Exit.isFailure(renewRevoked)) {
            const err = Cause.squash(renewRevoked.cause);
            expect(err).toBeInstanceOf(ContainerConfinementError);
            expect((err as ContainerConfinementError).code).toBe("connection_revoked");
          }

          // (b) Inbound C2C target container running -> stopped -> running (same generation & policyEpoch)
          //     preserves policyRegisteredEpoch and does NOT re-send c2c_register.
          const inboundTarget = ThreadId.make("t-inbound-restart-dst");
          const inboundGrantId = "c".repeat(64);
          yield* store.upsert(
            makeContainerRecord(inboundTarget, { generation: 2, actualState: "running" }),
          );
          const proposed = yield* connections.handleInboundPeerRpc({
            caller: {
              sourceInstanceId: PEER_INSTANCE_ID,
              controllerId: PEER_INSTANCE_ID,
              pairingGeneration: "gen-1",
              pairingIdentity: `${PEER_INSTANCE_ID}:gen-1`,
            },
            request: {
              op: "propose",
              grantId: inboundGrantId,
              sourceEnvironmentId: PEER_ENV_ID,
              sourceThreadId: ThreadId.make("t-peer-src-restart"),
              sourceGeneration: 1,
              targetThreadId: inboundTarget,
              targetGeneration: 2,
              targetPort: 8080,
              revision: 1,
              approvedAt: BASE_ISO,
              expiresAt: "2027-01-01T01:00:00.000Z",
              ttlMs: CONTAINER_C2C_DEFAULT_TTL_MS,
            },
          });
          expect(proposed).toMatchObject({ ok: true, status: "confirmed" });
          expect(
            c2cHarness.controls.policyOps.filter(
              (op) => op === `c2c_register:1:inbound:${inboundGrantId}`,
            ),
          ).toHaveLength(1);

          // Target temporarily stops (actualState !== "running"), then restarts on same generation 2.
          yield* store.upsert(
            makeContainerRecord(inboundTarget, { generation: 2, actualState: "stopped" }),
          );
          yield* connections.reconcileNow;
          expect((yield* connections.getConnection(inboundGrantId))?.installedState).toBe("absent");

          yield* store.upsert(
            makeContainerRecord(inboundTarget, { generation: 2, actualState: "running" }),
          );
          yield* connections.reconcileNow;
          expect((yield* connections.getConnection(inboundGrantId))?.installedState).toBe(
            "installed",
          );
          expect(
            c2cHarness.controls.policyOps.filter(
              (op) => op === `c2c_register:1:inbound:${inboundGrantId}`,
            ),
          ).toHaveLength(1);
        }).pipe(Effect.provide(c2cHarness.layer));

        // (c) IPC 10 helper answering { desktop_ipc: 10, c2c_api: 0, container_ssh_api: 0 } stays
        //     strictly idle (zero retry loop across 5 minutes).
        const zeroCaps = makeHarness({ withMesh: true });
        let capQueries = 0;
        zeroCaps.controls.capabilitiesHook = () =>
          Effect.sync(() => {
            capQueries += 1;
            return { desktop_ipc: 10, c2c_api: 0, container_ssh_api: 0, broker_ready: false };
          });
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(BASE_TIME_MS);
          const connections = yield* ContainerConnections.ContainerConnections;
          yield* connections.reconcileStartup;
          expect(yield* connections.isMeshC2cReady).toBe(false);
          expect(yield* connections.isMeshEditorSshReady).toBe(false);
          const queriesAfterStartup = capQueries;
          expect(queriesAfterStartup).toBeGreaterThan(0);

          yield* TestClock.adjust(Duration.minutes(5));
          expect(capQueries).toBe(queriesAfterStartup);
        }).pipe(Effect.provide(zeroCaps.layer));
      }),
  );
});

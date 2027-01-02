// oxlint-disable effecttsgo/node-builtin-import -- generates 64-hex C2C grant IDs and sends bounded HTTP/1.1 peer RPCs over MeshControl sockets.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import { CommandId, EnvironmentId, RuntimeRequestId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_C2C_DEFAULT_TTL_MS,
  CONTAINER_C2C_MAX_TTL_MS,
  CONTAINER_RESERVED_PORTS,
  ContainerConfinementError,
  ContainerOperationError,
  type ContainerApprovalDetail,
  type ContainerC2CConnection,
  type ContainerC2CDirection,
  type ContainerC2CInstalledState,
  type ContainerConnectionMutationResult,
  type ContainerConnectionRequestResult,
  type ContainerError,
  type ContainerListConnectionsInput,
  type ContainerListConnectionsResult,
  type ContainerRenewConnectionInput,
  type ContainerRequestConnectionInput,
  type ContainerRevokeConnectionInput,
} from "@noli/contracts/containers";
import { managedCapabilityDenial } from "@noli/contracts/managedPolicy";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as MeshHelper from "../mesh/MeshHelper.ts";
import * as MeshIngress from "../mesh/MeshIngress.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import {
  type ContainerEditorBinding,
  ContainerEditorMeshError,
  type ContainerEditorMeshEvent,
  type ContainerEditorPairing,
} from "./ContainerEditor.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerStore from "./ContainerStore.ts";

/** Authenticated paired Mesh HTTP RPC endpoint for cross-machine C2C coordination (§7.5). */
export const MESH_CONTAINER_C2C_PATH = "/api/mesh/containers/c2c";

const MESH_BROKER_API_VERSION = 1;
const PEER_RPC_TIMEOUT = Duration.seconds(15);
const PEER_RPC_MAX_RESPONSE_BYTES = 256 * 1024;
const MAX_PENDING_REQUEST_METADATA = 256;
const DENIAL_EVIDENCE_WINDOW_MS = CONTAINER_C2C_MAX_TTL_MS;
const EXPIRY_SLICE_MAX_MS = 60_000;
const STATUS_STREAM_MIN_BACKOFF_MS = 1_000;
const STATUS_STREAM_MAX_BACKOFF_MS = 30_000;
const RECONCILE_RETRY_MIN_MS = 1_000;
const RECONCILE_RETRY_MAX_MS = 30_000;
const RECONCILE_CONCURRENCY = 4;
const C2C_GRANT_ID_RE = /^[0-9a-f]{64}$/;

const C2CGrantIdSchema = Schema.String.check(Schema.isPattern(C2C_GRANT_ID_RE));
const PositiveGenerationSchema = Schema.Int.check(Schema.isGreaterThanOrEqualTo(1));

export const generateC2CGrantId = (): string => NodeCrypto.randomBytes(32).toString("hex");

export function validateC2CPort(port: number): ContainerConfinementError | null {
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    return new ContainerConfinementError({
      code: "reserved_port",
      reason: `Target port ${String(port)} must be an integer between 1 and 65535.`,
    });
  }
  if (CONTAINER_RESERVED_PORTS.has(port)) {
    return new ContainerConfinementError({
      code: "reserved_port",
      reason: `Target port ${port} is reserved by Noli container infrastructure and cannot be exposed.`,
    });
  }
  return null;
}

/** Validates requested C2C lease duration (default 1h, hard 24h ceiling; rejects over-limit, never clamps). */
export function validateC2CTtlMs(
  ttlMs: number | undefined,
):
  | { readonly ok: true; readonly ttlMs: number }
  | { readonly ok: false; readonly error: ContainerConfinementError } {
  const effective = ttlMs ?? CONTAINER_C2C_DEFAULT_TTL_MS;
  if (!Number.isInteger(effective) || effective <= 0) {
    return {
      ok: false,
      error: new ContainerConfinementError({
        code: "lease_exceeds_maximum",
        reason: "Connection lease duration must be a positive integer number of milliseconds.",
      }),
    };
  }
  if (effective > CONTAINER_C2C_MAX_TTL_MS) {
    return {
      ok: false,
      error: new ContainerConfinementError({
        code: "lease_exceeds_maximum",
        reason: `Requested connection lease (${effective}ms) exceeds maximum allowed duration (${CONTAINER_C2C_MAX_TTL_MS}ms).`,
      }),
    };
  }
  return { ok: true, ttlMs: effective };
}

/** Computes bounded remaining lease at an endpoint (`min(receivedTtlMs, expiresAt - now, 24h)`). */
export function computeRemainingLeaseMs(input: {
  readonly receivedTtlMs: number;
  readonly expiresAtMs: number;
  readonly nowMs: number;
}): number {
  return Math.min(input.receivedTtlMs, input.expiresAtMs - input.nowMs, CONTAINER_C2C_MAX_TTL_MS);
}

export const ContainerC2CPeerRequest = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("propose"),
    grantId: C2CGrantIdSchema,
    sourceEnvironmentId: EnvironmentId,
    sourceThreadId: ThreadId,
    sourceGeneration: PositiveGenerationSchema,
    targetThreadId: ThreadId,
    targetGeneration: Schema.optionalKey(PositiveGenerationSchema),
    targetPort: Schema.Int,
    revision: PositiveGenerationSchema,
    approvedAt: Schema.String,
    expiresAt: Schema.String,
    ttlMs: Schema.Int,
  }),
  Schema.Struct({
    op: Schema.Literal("renew"),
    grantId: C2CGrantIdSchema,
    revision: PositiveGenerationSchema,
    expiresAt: Schema.String,
    ttlMs: Schema.Int,
  }),
  Schema.Struct({
    op: Schema.Literal("revoke"),
    grantId: C2CGrantIdSchema,
    reason: Schema.String,
  }),
]);
export type ContainerC2CPeerRequest = typeof ContainerC2CPeerRequest.Type;

export const ContainerC2CPeerResponse = Schema.Union([
  Schema.Struct({
    ok: Schema.Literal(true),
    status: Schema.Literal("confirmed"),
    targetEnvironmentId: EnvironmentId,
    targetInstanceId: Schema.String,
    targetGeneration: PositiveGenerationSchema,
    revision: PositiveGenerationSchema,
    expiresAt: Schema.String,
    ttlMs: Schema.Int,
  }),
  Schema.Struct({
    ok: Schema.Literal(true),
    status: Schema.Literal("renewed"),
    revision: PositiveGenerationSchema,
    expiresAt: Schema.String,
    ttlMs: Schema.Int,
  }),
  Schema.Struct({
    ok: Schema.Literal(true),
    status: Schema.Literal("revoked"),
  }),
  Schema.Struct({
    ok: Schema.Literal(false),
    status: Schema.Literals([
      "revoked",
      "expired",
      "conflict",
      "rejected",
      "unavailable",
      "stale_generation",
    ]),
    reason: Schema.String,
  }),
]);
export type ContainerC2CPeerResponse = typeof ContainerC2CPeerResponse.Type;

export interface VerifiedMeshC2CPeer {
  readonly controllerId: string;
  readonly pairingGeneration: string;
  readonly pairingIdentity: string;
  readonly sourceInstanceId: string;
}

export interface ResolvedC2CPeerTarget {
  readonly targetInstanceId: string;
  readonly targetEnvironmentId: EnvironmentId;
  readonly pairingIdentity: string;
  readonly label?: string | undefined;
}

/** Injectable peer coordination transport (default dials paired Mesh server over `MeshControl.dial`). */
export class ContainerC2CPeerTransport extends Context.Service<
  ContainerC2CPeerTransport,
  {
    readonly resolveTarget: (
      targetEnvironmentId: EnvironmentId,
    ) => Effect.Effect<ResolvedC2CPeerTarget, ContainerConfinementError | ContainerOperationError>;
    readonly sendPeerRpc: (
      targetInstanceId: string,
      request: ContainerC2CPeerRequest,
    ) => Effect.Effect<ContainerC2CPeerResponse, ContainerOperationError>;
  }
>()("noli/containers/ContainerConnections/ContainerC2CPeerTransport") {}

export type ConnectionRequestStatusOutcome =
  | {
      readonly status: "pending_approval";
      readonly requestId: RuntimeRequestId;
    }
  | {
      readonly status: "declined" | "cancelled" | "expired";
      readonly requestId: RuntimeRequestId;
    }
  | {
      readonly status: "approved";
      readonly requestId: RuntimeRequestId;
      readonly connection: ContainerC2CConnection;
    }
  | {
      readonly status: "not_found";
      readonly requestId: RuntimeRequestId;
    };

interface ContainerPairingInvalidationEvent {
  readonly pairingIdentity?: string | undefined;
  readonly peerInstanceId?: string | undefined;
  readonly reason: "role_lost" | "pairing_replaced" | "unpaired";
}

export class ContainerConnections extends Context.Service<
  ContainerConnections,
  {
    readonly requestConnection: (
      input: ContainerRequestConnectionInput,
      options?: { readonly waitForApproval?: boolean | undefined },
    ) => Effect.Effect<ContainerConnectionRequestResult, ContainerError>;
    readonly renewConnection: (
      input: ContainerRenewConnectionInput,
    ) => Effect.Effect<ContainerConnectionMutationResult, ContainerError>;
    readonly revokeConnection: (
      input: ContainerRevokeConnectionInput,
    ) => Effect.Effect<ContainerConnectionMutationResult, ContainerError>;
    readonly listConnections: (
      input?: ContainerListConnectionsInput,
    ) => Effect.Effect<ContainerListConnectionsResult, ContainerError>;
    readonly getConnection: (
      grantId: string,
    ) => Effect.Effect<ContainerC2CConnection | null, ContainerError>;
    readonly getRequestOutcome: (input: {
      readonly threadId: ThreadId;
      readonly requestId: RuntimeRequestId;
    }) => Effect.Effect<ConnectionRequestStatusOutcome, ContainerError>;
    readonly handleInboundPeerRpc: (input: {
      readonly caller: VerifiedMeshC2CPeer;
      readonly request: ContainerC2CPeerRequest;
    }) => Effect.Effect<ContainerC2CPeerResponse>;
    readonly handlePairingReplaced: (input: {
      readonly pairingIdentity?: string | undefined;
      readonly peerInstanceId?: string | undefined;
      readonly reason: string;
    }) => Effect.Effect<number>;
    readonly reconcileStartup: Effect.Effect<void>;
    readonly reconcileNow: Effect.Effect<void>;
    /** Reports whether IPC 10 + restricted broker are currently ready for cross-machine C2C. */
    readonly isMeshC2cReady: Effect.Effect<boolean>;
    /** Reports whether IPC 10 + restricted broker + policy allow container editor SSH. */
    readonly isMeshEditorSshReady: Effect.Effect<boolean>;
    /** Shared single-owner `container_policy` bridge for ContainerEditor (never opens a 2nd session). */
    readonly editorUnavailable: Effect.Effect<string | null>;
    readonly localMeshInstanceId: Effect.Effect<string | null>;
    readonly currentEditorPairing: (
      direction: "inbound" | "outbound",
      peerInstanceId: string,
    ) => Effect.Effect<ContainerEditorPairing | null, ContainerEditorMeshError>;
    readonly requestEditorHelper: Effect.Effect<void>;
    readonly editorRegister: (
      binding: ContainerEditorBinding,
    ) => Effect.Effect<void, ContainerEditorMeshError>;
    readonly editorRenew: (
      grantId: string,
      expiresAtMs: number,
    ) => Effect.Effect<void, ContainerEditorMeshError>;
    readonly editorRevoke: (grantId: string) => Effect.Effect<void, ContainerEditorMeshError>;
    readonly editorEvents: Stream.Stream<ContainerEditorMeshEvent>;
    /** Subscribes to authoritative Mesh pairing replacement, role-loss, and unpair events. */
    readonly registerPairingInvalidationListener: (
      listener: (event: ContainerPairingInvalidationEvent) => Effect.Effect<void>,
    ) => () => void;
  }
>()("noli/containers/ContainerConnections") {}

const encodePeerRequestJson = Schema.encodeEffect(Schema.fromJsonString(ContainerC2CPeerRequest));
const decodePeerResponseJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ContainerC2CPeerResponse),
);

/** Sends a bounded HTTP/1.1 JSON POST over a pre-connected MeshControl socket using Node's parser. */
export const sendHttpJsonOverSocket = (
  socket: NodeNet.Socket,
  path: string,
  body: string,
): Effect.Effect<{ readonly status: number; readonly body: string }, ContainerOperationError> =>
  Effect.callback<{ readonly status: number; readonly body: string }, ContainerOperationError>(
    (resume) => {
      let settled = false;
      const payload = Buffer.from(body, "utf8");
      const finish = (
        eff: Effect.Effect<
          { readonly status: number; readonly body: string },
          ContainerOperationError
        >,
      ) => {
        if (settled) return;
        settled = true;
        socket.destroy();
        resume(eff);
      };

      // Omit `agent` so Node's http.request invokes `createConnection` directly on the pre-connected
      // Mesh socket rather than falling back to a default Agent dialing `noli.mesh:80`.
      const req = NodeHttp.request(
        {
          method: "POST",
          host: "noli.mesh",
          path,
          headers: {
            host: "noli.mesh",
            "content-type": "application/json",
            "content-length": String(payload.byteLength),
            connection: "close",
          },
          createConnection: () => socket,
        },
        (res) => {
          const chunks: Array<Buffer> = [];
          let totalBytes = 0;
          res.on("data", (chunk: Buffer) => {
            totalBytes += chunk.byteLength;
            if (totalBytes > PEER_RPC_MAX_RESPONSE_BYTES) {
              res.destroy();
              finish(
                Effect.fail(
                  new ContainerOperationError({
                    operation: "c2cPeerRpc",
                    detail: "Paired C2C RPC response exceeded maximum size.",
                  }),
                ),
              );
              return;
            }
            chunks.push(chunk);
          });
          res.once("aborted", () =>
            finish(
              Effect.fail(
                new ContainerOperationError({
                  operation: "c2cPeerRpc",
                  detail: "Paired C2C peer aborted HTTP response.",
                }),
              ),
            ),
          );
          res.once("close", () => {
            if (!res.complete) {
              finish(
                Effect.fail(
                  new ContainerOperationError({
                    operation: "c2cPeerRpc",
                    detail: "Paired C2C peer closed connection before completing response.",
                  }),
                ),
              );
            }
          });
          res.once("error", (err) =>
            finish(
              Effect.fail(
                new ContainerOperationError({
                  operation: "c2cPeerRpc",
                  detail: err.message,
                }),
              ),
            ),
          );
          res.once("end", () => {
            if (!res.complete) {
              finish(
                Effect.fail(
                  new ContainerOperationError({
                    operation: "c2cPeerRpc",
                    detail: "Paired C2C peer closed connection before completing response.",
                  }),
                ),
              );
              return;
            }
            finish(
              Effect.succeed({
                status: res.statusCode ?? 500,
                body: Buffer.concat(chunks, totalBytes).toString("utf8"),
              }),
            );
          });
        },
      );

      req.once("error", (err) =>
        finish(
          Effect.fail(
            new ContainerOperationError({
              operation: "c2cPeerRpc",
              detail: err.message,
            }),
          ),
        ),
      );
      req.end(payload);
      socket.resume();
      return Effect.sync(() => {
        settled = true;
        req.destroy();
        socket.destroy();
      });
    },
  );

interface InstalledGrantRuntime {
  readonly state: ContainerC2CInstalledState;
  readonly direction: ContainerC2CDirection;
  readonly sourceThreadId: ThreadId;
  readonly localPort: number | null;
  readonly policyEpoch: number | null;
  readonly policyRegisteredEpoch: number | null;
  readonly policyExpiresAtMs: number | null;
  readonly brokerEpoch: number;
  readonly threadEpoch: number;
  readonly revision: number;
  readonly sourceGeneration: number;
  readonly targetGeneration: number;
  readonly error: string | null;
}

interface PendingApprovalMeta {
  readonly commandId: CommandId;
  readonly sourceThreadId: ThreadId;
  readonly targetEnvironmentId: EnvironmentId;
  readonly targetThreadId: ThreadId;
  readonly targetPort: number;
  readonly ttlMs: number;
  readonly direction: "local" | "outbound";
  readonly pairingIdentity: string | null;
  readonly targetInstanceId: string;
}

const boundMapSet = <K, V>(map: Map<K, V>, key: K, value: V, maxSize: number) => {
  map.set(key, value);
  while (map.size > maxSize) {
    const oldest = map.keys().next().value;
    if (oldest === undefined) break;
    map.delete(oldest);
  }
};

const isEligibleEndpointRecord = (
  record: Awaited<
    ReturnType<ContainerStore.ContainerStore["Service"]["get"]>
  > extends Effect.Effect<infer A, infer _E, infer _R>
    ? A
    : never,
): boolean =>
  record !== null &&
  record.executionTarget === "container" &&
  record.desiredState !== "deleted" &&
  record.actualState !== "deleted" &&
  record.desiredState !== "absent" &&
  record.taintReason === null;

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const broker = yield* ContainerBroker.ContainerBroker;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const approvals = yield* Effect.serviceOption(ContainerApprovals.ContainerApprovals);
  const serverEnvironment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const projectionStore = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const peerLinks = yield* Effect.serviceOption(PeerLinks.PeerLinks);
  const meshControl = yield* Effect.serviceOption(MeshControl.MeshControl);
  const meshLocalHelper = yield* Effect.serviceOption(MeshHelper.MeshLocalHelper);
  const meshIngress = yield* Effect.serviceOption(MeshIngress.MeshIngress);
  const meshPaths = yield* Effect.serviceOption(MeshPaths.MeshPaths);
  const managedPolicy = yield* Effect.serviceOption(ManagedPolicy.ManagedPolicy);
  const customPeerTransport = yield* Effect.serviceOption(ContainerC2CPeerTransport);

  const localEnvironmentId = Option.isSome(serverEnvironment)
    ? yield* serverEnvironment.value.getEnvironmentId
    : EnvironmentId.make("local");

  const bgScope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(bgScope, Exit.void));

  // Runtime installed state (distinct from SQLite desired_state; starts empty on every boot).
  const installedByGrant = new Map<string, InstalledGrantRuntime>();
  const pendingApprovalMetaByTarget = new Map<string, PendingApprovalMeta>();
  const grantIdByRequest = new Map<string, string>();
  const commandResultById = new Map<string, ContainerConnectionRequestResult>();
  const mutationResultByCommandId = new Map<string, ContainerConnectionMutationResult>();
  const grantFlights = new Map<string, { readonly sem: Semaphore.Semaphore; waiters: number }>();
  const threadWatchEpochs = new Map<string, number>();
  const teardownPendingGrants = new Map<
    string,
    Pick<ContainerStore.ContainerC2CGrantRow, "id" | "direction">
  >();
  const monotonicDeadlines = new Map<string, number>();
  const c2cWatchByThread = new Map<
    string,
    { readonly generation: number; readonly fiber: Fiber.Fiber<void, never> }
  >();
  const pairingInvalidationListeners = new Set<
    (event: ContainerPairingInvalidationEvent) => Effect.Effect<void>
  >();
  const editorEventsPubSub = yield* PubSub.sliding<ContainerEditorMeshEvent>(256);
  const policyLock = Semaphore.makeUnsafe(1);

  let brokerEpoch = 1;
  let brokerLifecycleSeq = 1;
  let activePolicySession: MeshControl.ContainerPolicySession | null = null;
  let activePolicyScope: Scope.Closeable | null = null;
  let activePolicyInstanceId: string | null = null;
  let activePolicyCaps: { readonly c2c: boolean; readonly containerSsh: boolean } = {
    c2c: false,
    containerSsh: false,
  };
  let editorBrokerFenced = false;
  const editorRegisteredInPolicyEpoch = new Map<
    string,
    { readonly policyEpoch: number; readonly expiresAtMs: number }
  >();
  let lastProbedHelperCaps: {
    readonly supported: boolean;
    readonly c2c: boolean;
    readonly containerSsh: boolean;
    readonly legacy: boolean;
    readonly localHelperEpoch: number | null;
  } | null = null;
  let lastBrokerCapabilities: {
    readonly brokerEpoch: number;
    readonly probedOk: boolean;
    readonly ready: boolean;
    readonly c2c: boolean;
    readonly containerSsh: boolean;
  } | null = null;
  let meshC2cReady = false;
  let meshEditorSshReady = false;
  let cachedLocalInstanceId: string | null = null;
  let retryBackoffMs = RECONCILE_RETRY_MIN_MS;
  let retryFiber: Fiber.Fiber<void, never> | null = null;

  const editorPolicyDenial = (): string | null =>
    Option.isSome(managedPolicy)
      ? (managedCapabilityDenial(managedPolicy.value.summary, "containerEditors") ?? null)
      : null;

  const notifyThreadsConnectionsChanged = (
    row: Pick<
      ContainerStore.ContainerC2CGrantRow,
      "direction" | "sourceThreadId" | "targetThreadId"
    >,
  ): Effect.Effect<void> => {
    const notify = reconciler.notifyConnectionsChanged;
    if (notify === undefined) return Effect.void;
    const threads = new Set<ThreadId>();
    if (row.direction === "local" || row.direction === "outbound") {
      threads.add(row.sourceThreadId);
    }
    if (row.direction === "local" || row.direction === "inbound") {
      threads.add(row.targetThreadId);
    }
    return Effect.forEach(threads, (threadId) => notify(threadId).pipe(Effect.ignore), {
      discard: true,
    });
  };

  const notifyPairingInvalidated = (
    event: ContainerPairingInvalidationEvent,
  ): Effect.Effect<void> =>
    Effect.forEach(
      Array.from(pairingInvalidationListeners),
      (listener) => listener(event).pipe(Effect.ignoreCause),
      { discard: true },
    );

  const registerPairingInvalidationListener: ContainerConnections["Service"]["registerPairingInvalidationListener"] =
    (listener) => {
      pairingInvalidationListeners.add(listener);
      return () => {
        pairingInvalidationListeners.delete(listener);
      };
    };

  const reconcileWake = yield* Queue.sliding<void>(1);
  const expiryWake = yield* Queue.sliding<void>(1);

  const wakeReconcile = () => Queue.offer(reconcileWake, undefined).pipe(Effect.asVoid);
  const wakeExpiry = () => Queue.offer(expiryWake, undefined).pipe(Effect.asVoid);
  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
  const nowMs = Clock.currentTimeMillis;

  const threadEpochKey = (threadId: ThreadId, generation: number) => `${threadId}#${generation}`;
  const currentThreadEpoch = (threadId: ThreadId, generation: number) =>
    threadWatchEpochs.get(threadEpochKey(threadId, generation)) ?? 1;
  const bumpThreadEpoch = (threadId: ThreadId, generation: number) => {
    const key = threadEpochKey(threadId, generation);
    const next = (threadWatchEpochs.get(key) ?? 1) + 1;
    threadWatchEpochs.set(key, next);
    return next;
  };
  const approvalMetaKey = (threadId: ThreadId, targetKey: string) =>
    `${threadId}\u0000${targetKey}`;

  const recordMonotonicDeadline = (grantId: string, remainingMs: number) => {
    if (remainingMs > 0) {
      monotonicDeadlines.set(grantId, performance.now() + remainingMs);
    }
  };

  const withGrantLock = <A, E, R>(
    grantId: string,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        let entry = grantFlights.get(grantId);
        if (entry === undefined) {
          entry = { sem: Semaphore.makeUnsafe(1), waiters: 0 };
          grantFlights.set(grantId, entry);
        }
        entry.waiters += 1;
        return entry;
      }),
      (entry) => entry.sem.withPermits(1)(effect),
      (entry) =>
        Effect.sync(() => {
          entry.waiters -= 1;
          if (entry.waiters <= 0 && grantFlights.get(grantId) === entry) {
            grantFlights.delete(grantId);
          }
        }),
    );

  const scheduleReconcileRetry = Effect.fnUntraced(function* () {
    if (retryFiber !== null) return;
    const delayMs = retryBackoffMs;
    retryBackoffMs = Math.min(RECONCILE_RETRY_MAX_MS, retryBackoffMs * 2);
    const fiber = yield* Effect.sleep(Duration.millis(delayMs)).pipe(
      Effect.andThen(
        Effect.sync(() => {
          retryFiber = null;
        }),
      ),
      Effect.andThen(wakeReconcile()),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
    retryFiber = fiber;
  });

  const resetReconcileRetry = Effect.sync(() => {
    retryBackoffMs = RECONCILE_RETRY_MIN_MS;
  });

  const setMeshContainerCapabilities = Effect.fnUntraced(function* (next: {
    readonly c2c: boolean;
    readonly editorSsh: boolean;
  }) {
    if (meshC2cReady === next.c2c && meshEditorSshReady === next.editorSsh) return;
    meshC2cReady = next.c2c;
    meshEditorSshReady = next.editorSsh;
    if (
      Option.isSome(serverEnvironment) &&
      serverEnvironment.value.setContainerCapabilities !== undefined
    ) {
      yield* serverEnvironment.value.setContainerCapabilities({
        containerC2c: next.c2c,
        containerEditorSsh: next.editorSsh,
      });
    }
  });

  const resolveLocalInstanceId = Effect.fnUntraced(function* () {
    if (Option.isSome(meshControl)) {
      const status = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
      if (status !== null && status.instance_id.length > 0) {
        cachedLocalInstanceId = status.instance_id;
        return status.instance_id;
      }
    }
    return cachedLocalInstanceId ?? (localEnvironmentId as string);
  });

  const toWireConnection = (row: ContainerStore.ContainerC2CGrantRow): ContainerC2CConnection => {
    const installed = installedByGrant.get(row.id);
    const isTerminal = row.desiredState === "revoked" || row.desiredState === "expired";
    const installedState: ContainerC2CInstalledState = isTerminal
      ? "absent"
      : (installed?.state ?? "absent");
    const observedLocalPort =
      isTerminal || installedState !== "installed" ? null : (installed?.localPort ?? row.localPort);
    return {
      id: row.id,
      direction: row.direction,
      sourceEnvironmentId: row.sourceEnvironmentId,
      sourceInstanceId: row.sourceInstanceId,
      sourceThreadId: row.sourceThreadId,
      sourceGeneration: row.sourceGeneration,
      targetEnvironmentId: row.targetEnvironmentId,
      targetInstanceId: row.targetInstanceId,
      targetThreadId: row.targetThreadId,
      targetGeneration: row.targetGeneration,
      targetPort: row.targetPort,
      localPort: observedLocalPort,
      desiredState: row.desiredState,
      installedState,
      revision: row.revision,
      approvedAt: row.approvedAt,
      expiresAt: row.expiresAt,
      approvedTtlMs: row.approvedTtlMs,
      peerAckRevision: row.peerAckRevision,
      peerNotificationPending: row.peerNotificationPending,
      revokedAt: row.revokedAt,
      revocationReason: row.revocationReason,
      installError: isTerminal ? null : (installed?.error ?? null),
      updatedAt: row.updatedAt,
    };
  };

  const requireC2CStore = () => {
    if (
      store.insertC2CGrant === undefined ||
      store.getC2CGrant === undefined ||
      store.listC2CGrants === undefined ||
      store.listPendingReconcileC2CGrants === undefined ||
      store.nextDueC2CExpiry === undefined ||
      store.markC2CGrantActive === undefined ||
      store.renewC2CGrant === undefined ||
      store.revokeC2CGrant === undefined ||
      store.expireDueC2CGrants === undefined ||
      store.revokeC2CGrantsForThread === undefined ||
      store.revokeC2CGrantsForPairing === undefined ||
      store.markC2CPeerNotified === undefined
    ) {
      return null;
    }
    return {
      insertC2CGrant: store.insertC2CGrant,
      getC2CGrant: store.getC2CGrant,
      findActiveC2CGrantByTuple: store.findActiveC2CGrantByTuple,
      listC2CGrants: store.listC2CGrants,
      listPendingReconcileC2CGrants: store.listPendingReconcileC2CGrants,
      nextDueC2CExpiry: store.nextDueC2CExpiry,
      markC2CGrantActive: store.markC2CGrantActive,
      updateC2CGrantLocalPort: store.updateC2CGrantLocalPort,
      renewC2CGrant: store.renewC2CGrant,
      revokeC2CGrant: store.revokeC2CGrant,
      expireDueC2CGrants: store.expireDueC2CGrants,
      revokeC2CGrantsForThread: store.revokeC2CGrantsForThread,
      revokeC2CGrantsForPairing: store.revokeC2CGrantsForPairing,
      markC2CPeerNotified: store.markC2CPeerNotified,
      markC2CPeerNotificationPending: store.markC2CPeerNotificationPending,
    };
  };

  /** Starting, off, or reconnecting Mesh helpers report empty lists; only online status is authoritative. */
  const isMeshPairingAuthoritative = (status: MeshControl.HelperStatus): boolean =>
    status.enabled && status.state === "online";

  const ensureC2CWatch = Effect.fnUntraced(function* (threadId: ThreadId, generation: number) {
    if (broker.c2cWatch === undefined) return;
    const existing = c2cWatchByThread.get(threadId);
    if (existing !== undefined && existing.generation === generation) return;
    if (existing !== undefined) {
      c2cWatchByThread.delete(threadId);
      yield* Fiber.interrupt(existing.fiber).pipe(Effect.ignore);
    }
    let lastBulkEpoch: number | undefined;
    let receivedFrame = false;
    let errored = false;
    const fiber = yield* broker.c2cWatch({ threadId, generation }).pipe(
      Stream.runForEach((frame) =>
        Effect.gen(function* () {
          receivedFrame = true;
          const c2cStore = requireC2CStore();
          if (frame.bulk_epoch !== undefined) {
            if (lastBulkEpoch !== undefined && frame.bulk_epoch !== lastBulkEpoch) {
              bumpThreadEpoch(threadId, generation);
              for (const [gid, rt] of installedByGrant) {
                if (
                  rt.sourceThreadId === threadId &&
                  rt.direction !== "inbound" &&
                  rt.sourceGeneration === generation
                ) {
                  installedByGrant.set(gid, { ...rt, state: "absent", localPort: null });
                }
              }
              yield* wakeReconcile();
            }
            lastBulkEpoch = frame.bulk_epoch;
          }
          if (frame.bindings !== undefined) {
            const present = new Map(frame.bindings.map((b) => [b.grant_id, b.listen_port]));
            let missing = false;
            for (const [gid, rt] of installedByGrant) {
              if (
                rt.state !== "installed" ||
                rt.sourceThreadId !== threadId ||
                rt.direction === "inbound" ||
                rt.sourceGeneration !== generation
              ) {
                continue;
              }
              const observedPort = present.get(gid);
              if (observedPort === undefined) {
                installedByGrant.set(gid, { ...rt, state: "absent", localPort: null });
                missing = true;
              } else if (observedPort !== rt.localPort) {
                installedByGrant.set(gid, { ...rt, localPort: observedPort });
                if (c2cStore?.updateC2CGrantLocalPort !== undefined) {
                  yield* c2cStore
                    .updateC2CGrantLocalPort({
                      id: gid,
                      expectedRevision: rt.revision,
                      localPort: observedPort,
                      updatedAt: yield* nowIso,
                    })
                    .pipe(Effect.ignore);
                }
              }
            }
            if (missing) yield* wakeReconcile();
          }
        }),
      ),
      Effect.tapCause(() =>
        Effect.sync(() => {
          errored = true;
        }),
      ),
      Effect.ensuring(
        Effect.gen(function* () {
          if (c2cWatchByThread.get(threadId)?.generation === generation) {
            c2cWatchByThread.delete(threadId);
          }
          bumpThreadEpoch(threadId, generation);
          let hadInstalled = false;
          for (const [gid, rt] of installedByGrant) {
            if (
              rt.sourceThreadId === threadId &&
              rt.direction !== "inbound" &&
              rt.sourceGeneration === generation
            ) {
              installedByGrant.set(gid, { ...rt, state: "absent", localPort: null });
              hadInstalled = true;
            }
          }
          if (hadInstalled) {
            if (!receivedFrame && errored) {
              yield* scheduleReconcileRetry();
            } else {
              yield* wakeReconcile();
            }
          }
        }),
      ),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
    c2cWatchByThread.set(threadId, { generation, fiber });
  });

  const isDefiniteUnsupportedCapabilityError = (err: MeshControl.MeshControlError): boolean => {
    if (err._tag !== "MeshHelperRejectedError") return false;
    if (MeshControl.isUnsupportedControlError(err)) return true;
    return /does not advertise desktop IPC 10/i.test(err.detail);
  };

  const checkHelperContainerCapabilities = Effect.fnUntraced(function* () {
    if (Option.isNone(meshControl) || meshControl.value.containerCapabilities === undefined) {
      return {
        c2c: false,
        containerSsh: false,
        any: false,
        caps: null,
        authoritative: true,
        legacy: true,
      };
    }
    const probed = yield* meshControl.value.containerCapabilities().pipe(
      Effect.map((caps) => ({ ok: true as const, caps })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
    );
    if (!probed.ok) {
      if (probed.err._tag === "MeshHelperUnavailableError") {
        lastProbedHelperCaps = null;
        return {
          c2c: false,
          containerSsh: false,
          any: false,
          caps: null,
          authoritative: false,
          legacy: false,
        };
      }
      if (!isDefiniteUnsupportedCapabilityError(probed.err)) {
        // Do not permanently cache transient protocol errors or busy rejections as unsupported.
        return {
          c2c: false,
          containerSsh: false,
          any: false,
          caps: null,
          authoritative: false,
          legacy: false,
        };
      }
      const localEpoch = Option.isSome(meshLocalHelper)
        ? (yield* SubscriptionRef.get(meshLocalHelper.value.state)).epoch
        : null;
      lastProbedHelperCaps = {
        supported: false,
        c2c: false,
        containerSsh: false,
        legacy: true,
        localHelperEpoch: localEpoch,
      };
      return {
        c2c: false,
        containerSsh: false,
        any: false,
        caps: null,
        authoritative: true,
        legacy: true,
      };
    }
    const c2c = MeshControl.helperSupportsC2c(probed.caps);
    const containerSsh = MeshControl.helperSupportsContainerSsh(probed.caps);
    const legacy = !MeshControl.isHelperIpc10(probed.caps);
    const localEpoch = Option.isSome(meshLocalHelper)
      ? (yield* SubscriptionRef.get(meshLocalHelper.value.state)).epoch
      : null;
    lastProbedHelperCaps = {
      supported: c2c || containerSsh,
      c2c,
      containerSsh,
      legacy,
      localHelperEpoch: localEpoch,
    };
    return {
      c2c,
      containerSsh,
      any: c2c || containerSsh,
      caps: probed.caps,
      authoritative: true,
      legacy,
    };
  });

  const checkHelperSupportsIpc10C2c = Effect.fnUntraced(function* () {
    const res = yield* checkHelperContainerCapabilities();
    return { supported: res.c2c, caps: res.caps };
  });

  // Fail closed unless restricted broker explicitly advertises meshBrokerApi >= 1 and required ops.
  const probeBrokerCapabilitiesForMesh = Effect.fnUntraced(function* () {
    if (broker.probeRestrictedSocket === undefined) {
      return { probedOk: false, ready: false, c2c: false, containerSsh: false };
    }
    const epochAtProbe = brokerEpoch;
    const probed = yield* broker
      .probeRestrictedSocket()
      .pipe(
        Effect.orElseSucceed(() => ({ ok: false }) as ContainerBroker.BrokerRestrictedProbeResult),
      );
    if (!probed.ok) {
      return { probedOk: false, ready: false, c2c: false, containerSsh: false };
    }
    if (probed.meshBrokerApi === undefined || probed.meshBrokerApi < MESH_BROKER_API_VERSION) {
      const res = { probedOk: true, ready: false, c2c: false, containerSsh: false };
      if (brokerEpoch === epochAtProbe) {
        lastBrokerCapabilities = { brokerEpoch: epochAtProbe, ...res };
      }
      return res;
    }
    const ops = probed.ops ?? [];
    const c2c = ops.includes("dial_local");
    const containerSsh = ops.includes("exec_stdio") && ops.includes("sftp_stdio");
    const res = { probedOk: true, ready: c2c || containerSsh, c2c, containerSsh };
    if (brokerEpoch === epochAtProbe) {
      lastBrokerCapabilities = { brokerEpoch: epochAtProbe, ...res };
    }
    return res;
  });

  const probeBrokerReadyForMesh = Effect.fnUntraced(function* () {
    const res = yield* probeBrokerCapabilitiesForMesh();
    return res.c2c;
  });

  const fenceMeshPolicySession = Effect.fnUntraced(function* (options?: {
    readonly unbindOutbound?: boolean | undefined;
  }) {
    const hadSession = activePolicySession !== null;
    const wasBrokerFenced = editorBrokerFenced;
    const scopeToClose = activePolicyScope;
    activePolicySession = null;
    activePolicyScope = null;
    activePolicyInstanceId = null;
    activePolicyCaps = { c2c: false, containerSsh: false };
    editorBrokerFenced = false;
    editorRegisteredInPolicyEpoch.clear();
    lastProbedHelperCaps = null;
    yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
    if (hadSession && !wasBrokerFenced) {
      yield* PubSub.publish(editorEventsPubSub, { _tag: "SessionLost" });
    }
    const toUnbind: Array<string> = [];
    for (const [grantId, rt] of installedByGrant) {
      if (rt.policyEpoch !== null || rt.policyRegisteredEpoch !== null) {
        if (options?.unbindOutbound === true && rt.direction === "outbound") {
          toUnbind.push(grantId);
        }
        installedByGrant.set(grantId, {
          ...rt,
          state: "absent",
          localPort: null,
          policyEpoch: null,
          policyRegisteredEpoch: null,
          policyExpiresAtMs: null,
        });
      }
    }
    if (scopeToClose !== null) {
      yield* Scope.close(scopeToClose, Exit.void).pipe(Effect.ignore);
    }
    if (broker.c2cUnbind !== undefined) {
      for (const gid of toUnbind) {
        yield* broker.c2cUnbind({ grantId: gid }).pipe(Effect.ignore);
      }
    }
  });

  const ensurePolicySession = Effect.fnUntraced(
    function* (): Effect.fn.Return<MeshControl.ContainerPolicySession | null> {
      return yield* policyLock.withPermits(1)(
        Effect.gen(function* () {
          if (activePolicySession !== null) {
            return activePolicySession;
          }
          if (Option.isNone(meshControl) || meshControl.value.openContainerPolicy === undefined) {
            yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
            return null;
          }
          const helperCaps = yield* checkHelperContainerCapabilities();
          if (!helperCaps.any) {
            yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
            return null;
          }
          const sessionScope = yield* Scope.fork(bgScope);
          const opened = yield* meshControl.value.openContainerPolicy().pipe(
            Scope.provide(sessionScope),
            Effect.orElseSucceed(() => null),
          );
          if (opened === null) {
            yield* Scope.close(sessionScope, Exit.void).pipe(Effect.ignore);
            yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
            return null;
          }
          let sessionClosed = false;
          // Watch session close immediately so a disconnect during init is never missed.
          yield* opened.closed.pipe(
            Effect.andThen(
              Effect.gen(function* () {
                sessionClosed = true;
                if (activePolicySession === opened) {
                  yield* fenceMeshPolicySession();
                  yield* wakeReconcile();
                }
              }),
            ),
            Effect.ignoreCause,
            Effect.forkIn(bgScope),
          );

          const status = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
          const helperInstanceId =
            status !== null && status.instance_id.trim().length > 0
              ? status.instance_id
              : cachedLocalInstanceId;
          if (helperInstanceId !== null && helperInstanceId.length > 0) {
            cachedLocalInstanceId = helperInstanceId;
          }

          const brokerCaps = yield* probeBrokerCapabilitiesForMesh();
          const effectiveC2c = helperCaps.c2c && brokerCaps.c2c;
          const effectiveEditorSsh =
            helperCaps.containerSsh && brokerCaps.containerSsh && editorPolicyDenial() === null;
          yield* opened
            .brokerState({
              ready: effectiveC2c || effectiveEditorSsh,
              meshBrokerApi: MESH_BROKER_API_VERSION,
              c2c: effectiveC2c,
              containerSsh: effectiveEditorSsh,
            })
            .pipe(Effect.ignore);

          if (sessionClosed) {
            yield* Scope.close(sessionScope, Exit.void).pipe(Effect.ignore);
            yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
            return null;
          }

          const brokerUnreadyForEditors =
            helperCaps.containerSsh && !brokerCaps.containerSsh && editorPolicyDenial() === null;
          yield* setMeshContainerCapabilities({ c2c: effectiveC2c, editorSsh: effectiveEditorSsh });
          if (sessionClosed) {
            yield* Scope.close(sessionScope, Exit.void).pipe(Effect.ignore);
            yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
            return null;
          }
          // Publish active session state and SessionReady atomically with zero intermediate yields
          // so concurrent `editorEvents` subscribers never observe a duplicate SessionReady.
          yield* Effect.sync(() => {
            activePolicySession = opened;
            activePolicyScope = sessionScope;
            activePolicyInstanceId = helperInstanceId;
            activePolicyCaps = { c2c: helperCaps.c2c, containerSsh: helperCaps.containerSsh };
            editorBrokerFenced = brokerUnreadyForEditors;
            if (helperInstanceId !== null && !brokerUnreadyForEditors) {
              PubSub.publishUnsafe(editorEventsPubSub, {
                _tag: "SessionReady",
                policyEpoch: opened.policyEpoch,
                instanceId: helperInstanceId,
              });
            }
          });

          // Consume coalesced Mesh -> Node grant_state events (`attached | detached | retired`)
          // and fan out to both ContainerEditor and C2C over the single-owner session.
          yield* opened.events.pipe(
            Stream.runForEach((event) =>
              Effect.gen(function* () {
                yield* PubSub.publish(editorEventsPubSub, {
                  _tag: "GrantState",
                  policyEpoch: event.policy_epoch,
                  grantId: event.grant_id,
                  state: event.state,
                  reason: event.reason,
                });
                if (event.state === "retired") {
                  editorRegisteredInPolicyEpoch.delete(event.grant_id);
                  yield* retireGrantLocally({
                    grantId: event.grant_id,
                    reason: event.reason || "mesh_retired",
                    notifyPeer: false,
                  });
                }
              }),
            ),
            Effect.ignoreCause,
            Effect.forkIn(sessionScope),
          );

          return opened;
        }),
      );
    },
  );

  const mapPolicyErrorToEditorMeshError = (
    err: MeshControl.MeshControlError,
  ): ContainerEditorMeshError =>
    new ContainerEditorMeshError({
      reason:
        err._tag === "MeshHelperUnavailableError" ||
        (err._tag === "MeshHelperRejectedError" && /\bbusy\b/i.test(err.detail))
          ? "unavailable"
          : "refused",
      detail: err.message,
    });

  const localMeshInstanceId: ContainerConnections["Service"]["localMeshInstanceId"] = Effect.gen(
    function* () {
      if (activePolicyInstanceId !== null && activePolicyInstanceId.trim().length > 0) {
        return activePolicyInstanceId;
      }
      if (cachedLocalInstanceId !== null && cachedLocalInstanceId.trim().length > 0) {
        return cachedLocalInstanceId;
      }
      if (Option.isSome(meshControl)) {
        const status = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
        if (status !== null && status.instance_id.trim().length > 0) {
          cachedLocalInstanceId = status.instance_id;
          return status.instance_id;
        }
      }
      return null;
    },
  ).pipe(Effect.withSpan("ContainerConnections.localMeshInstanceId"));

  const editorUnavailable: ContainerConnections["Service"]["editorUnavailable"] = Effect.gen(
    function* () {
      const denial = editorPolicyDenial();
      if (denial !== null) return denial;
      if (Option.isNone(meshControl)) {
        return "The Noli Mesh helper is unavailable on this machine.";
      }
      const localState = Option.isSome(meshLocalHelper)
        ? yield* SubscriptionRef.get(meshLocalHelper.value.state)
        : null;
      if (localState?.unavailable !== null && localState?.unavailable !== undefined) {
        return localState.unavailable;
      }
      if (broker.probeRestrictedSocket === undefined) {
        return "Noli's container broker does not support container editor SSH.";
      }
      // Fast-path from cached active policy session so status/open/subscribe never block on live IPC/broker probes.
      if (activePolicySession !== null) {
        if (!activePolicyCaps.containerSsh) {
          return "Noli's Mesh helper is too old to open containers in an editor. Update Noli, then try again.";
        }
        if (meshEditorSshReady) {
          return null;
        }
        if (
          lastBrokerCapabilities !== null &&
          lastBrokerCapabilities.brokerEpoch === brokerEpoch &&
          lastBrokerCapabilities.probedOk &&
          !lastBrokerCapabilities.containerSsh
        ) {
          return "Noli's container broker does not support container editor SSH. Update Noli, then try again.";
        }
        return null;
      }
      if (
        lastProbedHelperCaps !== null &&
        !lastProbedHelperCaps.containerSsh &&
        (localState === null || lastProbedHelperCaps.localHelperEpoch === localState.epoch)
      ) {
        return "Noli's Mesh helper is too old to open containers in an editor. Update Noli, then try again.";
      }
      // In local_only standby (mode === null, unavailable === null), allow ContainerEditor.open to
      // trigger requestHelper lazily instead of failing before the helper is requested.
      if (localState === null || localState.mode !== null) {
        const helperCaps = yield* checkHelperContainerCapabilities();
        if (helperCaps.authoritative && !helperCaps.containerSsh) {
          return "Noli's Mesh helper is too old to open containers in an editor. Update Noli, then try again.";
        }
      }
      const brokerCaps =
        lastBrokerCapabilities !== null && lastBrokerCapabilities.brokerEpoch === brokerEpoch
          ? lastBrokerCapabilities
          : yield* probeBrokerCapabilitiesForMesh();
      if (brokerCaps.probedOk && !brokerCaps.containerSsh) {
        return "Noli's container broker does not support container editor SSH. Update Noli, then try again.";
      }
      return null;
    },
  ).pipe(Effect.withSpan("ContainerConnections.editorUnavailable"));

  const currentEditorPairing: ContainerConnections["Service"]["currentEditorPairing"] = Effect.fn(
    "ContainerConnections.currentEditorPairing",
  )(function* (direction, peerInstanceId) {
    if (Option.isNone(meshControl)) {
      return yield* new ContainerEditorMeshError({
        reason: "unavailable",
        detail: "Noli Mesh is unavailable on this machine.",
      });
    }
    const status = yield* meshControl.value.status.pipe(
      Effect.mapError(mapPolicyErrorToEditorMeshError),
    );
    if (!isMeshPairingAuthoritative(status)) {
      return yield* new ContainerEditorMeshError({
        reason: "unavailable",
        detail: "Noli Mesh is not currently online.",
      });
    }
    if (direction === "inbound") {
      const controller = status.controllers.find((entry) => entry.controller_id === peerInstanceId);
      if (controller === undefined) return null;
      return {
        identity: `${controller.controller_id}:${controller.generation}`,
        allowsEditors: MeshIngress.meshRoleMayLink(controller.role),
      } satisfies ContainerEditorPairing;
    }
    const server = status.servers.find((entry) => entry.instance_id === peerInstanceId);
    if (server === undefined) return null;
    return {
      identity: `server:${server.instance_id}:${server.peer_id}`,
      allowsEditors: true,
    } satisfies ContainerEditorPairing;
  });

  const requestEditorHelper: ContainerConnections["Service"]["requestEditorHelper"] = Effect.gen(
    function* () {
      if (Option.isSome(meshLocalHelper)) {
        yield* meshLocalHelper.value.request;
      }
      yield* wakeReconcile();
    },
  ).pipe(Effect.withSpan("ContainerConnections.requestEditorHelper"));

  const editorRegister: ContainerConnections["Service"]["editorRegister"] = Effect.fn(
    "ContainerConnections.editorRegister",
  )(function* (binding) {
    const denial = editorPolicyDenial();
    if (denial !== null) {
      return yield* new ContainerEditorMeshError({
        reason: "refused",
        detail: denial,
      });
    }
    const session = activePolicySession;
    if (session === null || editorBrokerFenced) {
      return yield* new ContainerEditorMeshError({
        reason: "unavailable",
        detail:
          session === null
            ? "Mesh container_policy session is not active."
            : "Container broker is restarting; editor SSH is temporarily unavailable.",
      });
    }
    if (
      binding.direction === "local" &&
      binding.controllerInstanceId !== binding.targetInstanceId
    ) {
      return yield* new ContainerEditorMeshError({
        reason: "refused",
        detail: "Local container editor grant requires matching source and target instance IDs.",
      });
    }
    const existing = editorRegisteredInPolicyEpoch.get(binding.grantId);
    if (existing !== undefined && existing.policyEpoch === session.policyEpoch) {
      // Already registered in this policy_epoch (e.g. broker reset + same-epoch SessionReady):
      // skip duplicate editor_register so Mesh never refuses with "grant_id is already active".
      if (binding.expiresAtMs > existing.expiresAtMs) {
        yield* session
          .grantRenew({ grantId: binding.grantId, expiresAtMs: binding.expiresAtMs })
          .pipe(Effect.mapError(mapPolicyErrorToEditorMeshError), Effect.asVoid);
        if (activePolicySession === session) {
          editorRegisteredInPolicyEpoch.set(binding.grantId, {
            policyEpoch: session.policyEpoch,
            expiresAtMs: binding.expiresAtMs,
          });
        }
      }
      return;
    }
    yield* session
      .editorRegister({
        grantId: binding.grantId,
        direction: binding.direction,
        sourcePeerId: binding.controllerInstanceId,
        targetPeerId: binding.targetInstanceId,
        targetThreadId: binding.threadId,
        targetSlug: binding.threadSlug,
        ...(binding.direction === "outbound" ? {} : { targetGeneration: binding.generation }),
        expiresAtMs: binding.expiresAtMs,
      })
      .pipe(Effect.mapError(mapPolicyErrorToEditorMeshError), Effect.asVoid);
    if (activePolicySession === session) {
      editorRegisteredInPolicyEpoch.set(binding.grantId, {
        policyEpoch: session.policyEpoch,
        expiresAtMs: binding.expiresAtMs,
      });
    }
  });

  const editorRenew: ContainerConnections["Service"]["editorRenew"] = Effect.fn(
    "ContainerConnections.editorRenew",
  )(function* (grantId, expiresAtMs) {
    const session = activePolicySession;
    if (session === null) {
      return yield* new ContainerEditorMeshError({
        reason: "unavailable",
        detail: "Mesh container_policy session is not active.",
      });
    }
    yield* session
      .grantRenew({ grantId, expiresAtMs })
      .pipe(Effect.mapError(mapPolicyErrorToEditorMeshError), Effect.asVoid);
    if (activePolicySession === session) {
      const existing = editorRegisteredInPolicyEpoch.get(grantId);
      if (existing !== undefined && existing.policyEpoch === session.policyEpoch) {
        editorRegisteredInPolicyEpoch.set(grantId, {
          policyEpoch: session.policyEpoch,
          expiresAtMs: Math.max(existing.expiresAtMs, expiresAtMs),
        });
      }
    }
  });

  const editorRevoke: ContainerConnections["Service"]["editorRevoke"] = Effect.fn(
    "ContainerConnections.editorRevoke",
  )(function* (grantId) {
    const session = activePolicySession;
    if (session === null) {
      return yield* new ContainerEditorMeshError({
        reason: "unavailable",
        detail: "Mesh container_policy session is not active.",
      });
    }
    yield* session
      .grantRevoke({ grantId })
      .pipe(Effect.mapError(mapPolicyErrorToEditorMeshError), Effect.asVoid);
    editorRegisteredInPolicyEpoch.delete(grantId);
  });

  const editorEvents: Stream.Stream<ContainerEditorMeshEvent> = Stream.unwrap(
    Effect.gen(function* () {
      // Subscribe before reading activePolicySession so no SessionReady/SessionLost is missed.
      const subscription = yield* PubSub.subscribe(editorEventsPubSub);
      const initial: ReadonlyArray<ContainerEditorMeshEvent> =
        activePolicySession !== null && activePolicyInstanceId !== null && !editorBrokerFenced
          ? [
              {
                _tag: "SessionReady",
                policyEpoch: activePolicySession.policyEpoch,
                instanceId: activePolicyInstanceId,
              },
            ]
          : [];
      return Stream.concat(Stream.fromIterable(initial), Stream.fromSubscription(subscription));
    }),
  );

  const resolvePeerTarget = Effect.fnUntraced(function* (
    targetEnvironmentId: EnvironmentId,
  ): Effect.fn.Return<ResolvedC2CPeerTarget, ContainerConfinementError | ContainerOperationError> {
    if (Option.isSome(customPeerTransport)) {
      return yield* customPeerTransport.value.resolveTarget(targetEnvironmentId);
    }
    if (Option.isNone(meshControl)) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: "Noli Mesh is unavailable for cross-machine container connections.",
      });
    }
    const { supported } = yield* checkHelperSupportsIpc10C2c();
    if (!supported) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: "The local Mesh helper does not advertise IPC 10 container C2C support.",
      });
    }
    const brokerReady = yield* probeBrokerReadyForMesh();
    if (!brokerReady) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: "The local container broker restricted socket is not ready for cross-machine C2C.",
      });
    }

    if (Option.isNone(peerLinks)) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: "PeerLinks service is unavailable for cross-machine container connections.",
      });
    }
    const resolvedLink = yield* peerLinks.value
      .resolve(targetEnvironmentId, { requireMesh: true })
      .pipe(
        Effect.mapError(
          (err) =>
            new ContainerConfinementError({
              code: "mesh_unavailable",
              reason: err.message,
            }),
        ),
      );
    if (resolvedLink.mesh !== true || resolvedLink.meshInstanceId === undefined) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: `Target environment ${targetEnvironmentId} is not reachable over Noli Mesh.`,
      });
    }
    if (resolvedLink.capabilities.containerC2c !== true) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: `Target environment ${resolvedLink.link.label} does not advertise container C2C support.`,
      });
    }

    const status = yield* meshControl.value.status.pipe(
      Effect.mapError(
        (err) =>
          new ContainerConfinementError({
            code: "mesh_unavailable",
            reason: `Mesh helper unavailable: ${err.message}`,
          }),
      ),
    );
    if (!isMeshPairingAuthoritative(status)) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: "Noli Mesh is not currently online.",
      });
    }
    const server = status.servers.find(
      (entry) => entry.instance_id === resolvedLink.meshInstanceId,
    );
    if (server === undefined) {
      return yield* new ContainerConfinementError({
        code: "mesh_unavailable",
        reason: `Target environment ${targetEnvironmentId} is not a paired Mesh server.`,
      });
    }
    // Outbound connections validate against `status.servers`; do not require an incoming controller
    // entry so one-way paired Mesh servers work. Bind controller generation when mutually paired.
    const controller = status.controllers.find(
      (entry) =>
        entry.controller_id === server.instance_id && MeshIngress.meshRoleMayLink(entry.role),
    );
    return {
      targetInstanceId: server.instance_id,
      targetEnvironmentId,
      pairingIdentity:
        controller !== undefined
          ? `${server.instance_id}:${controller.generation}`
          : `server:${server.instance_id}`,
      label: resolvedLink.link.label,
    };
  });

  /** Verifies that a persisted cross-machine grant's Mesh pairing is still valid before install/reinstall. */
  const verifyCurrentPairing = Effect.fnUntraced(function* (
    row: ContainerStore.ContainerC2CGrantRow,
  ): Effect.fn.Return<
    { readonly valid: true } | { readonly valid: false; readonly reason: string }
  > {
    if (row.direction === "local" || Option.isNone(meshControl)) {
      return { valid: true };
    }
    const status = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
    if (status === null || !isMeshPairingAuthoritative(status)) {
      // Transient helper outage or non-online startup/reconnect state is fenced, never terminal revocation.
      return { valid: true };
    }
    if (row.direction === "inbound") {
      const controller = status.controllers.find(
        (entry) =>
          entry.controller_id === row.sourceInstanceId && MeshIngress.meshRoleMayLink(entry.role),
      );
      if (controller === undefined) {
        return { valid: false, reason: "pairing_revoked" };
      }
      const expectedIdentity = `${row.sourceInstanceId}:${controller.generation}`;
      if (row.pairingIdentity !== null && row.pairingIdentity !== expectedIdentity) {
        return { valid: false, reason: "pairing_replaced" };
      }
      return { valid: true };
    }
    // Outbound: authoritative server entry is required; one-way paired servers need no controller entry.
    if (!status.servers.some((server) => server.instance_id === row.targetInstanceId)) {
      return { valid: false, reason: "server_forgotten" };
    }
    if (row.pairingIdentity !== null && !row.pairingIdentity.startsWith("server:")) {
      const controller = status.controllers.find(
        (entry) => entry.controller_id === row.targetInstanceId,
      );
      if (controller !== undefined) {
        if (!MeshIngress.meshRoleMayLink(controller.role)) {
          return { valid: false, reason: "role_downgraded" };
        }
        if (row.pairingIdentity !== `${row.targetInstanceId}:${controller.generation}`) {
          return { valid: false, reason: "pairing_replaced" };
        }
      }
    }
    return { valid: true };
  });

  const sendPeerRpc = Effect.fnUntraced(function* (
    targetInstanceId: string,
    request: ContainerC2CPeerRequest,
  ): Effect.fn.Return<ContainerC2CPeerResponse, ContainerOperationError> {
    if (Option.isSome(customPeerTransport)) {
      return yield* customPeerTransport.value.sendPeerRpc(targetInstanceId, request);
    }
    if (Option.isNone(meshControl)) {
      return yield* new ContainerOperationError({
        operation: "c2cPeerRpc",
        detail: "MeshControl is unavailable.",
      });
    }
    const { supported } = yield* checkHelperSupportsIpc10C2c();
    if (!supported) {
      return yield* new ContainerOperationError({
        operation: "c2cPeerRpc",
        detail: "Local Mesh helper does not support IPC 10 C2C.",
      });
    }
    const socket = yield* meshControl.value
      .dial(targetInstanceId, { forwarded: false, lane: "control" })
      .pipe(
        Effect.mapError(
          (err) =>
            new ContainerOperationError({
              operation: "c2cPeerRpc",
              detail: err.message,
            }),
        ),
      );
    const requestBody = yield* encodePeerRequestJson(request).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "c2cPeerRpc",
            detail: `Failed to encode C2C peer request: ${String(cause)}`,
          }),
      ),
    );
    const response = yield* sendHttpJsonOverSocket(
      socket,
      MESH_CONTAINER_C2C_PATH,
      requestBody,
    ).pipe(
      Effect.timeoutOrElse({
        duration: PEER_RPC_TIMEOUT,
        orElse: () =>
          Effect.fail(
            new ContainerOperationError({
              operation: "c2cPeerRpc",
              detail: "Timed out waiting for paired C2C peer.",
            }),
          ),
      }),
    );
    if (response.status >= 400) {
      return {
        ok: false,
        status: response.status === 404 || response.status === 503 ? "unavailable" : "rejected",
        reason: `Paired C2C peer returned HTTP ${response.status}.`,
      };
    }
    return yield* decodePeerResponseJson(response.body).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "c2cPeerRpc",
            detail: `Invalid C2C peer response: ${String(cause)}`,
          }),
      ),
    );
  });

  // Fail-closed local teardown: never silently drop unbind/grantRevoke failures on terminal rows.
  const teardownLocalRuntimeForGrant = Effect.fnUntraced(function* (
    row: Pick<ContainerStore.ContainerC2CGrantRow, "id" | "direction">,
  ): Effect.fn.Return<boolean> {
    installedByGrant.delete(row.id);
    monotonicDeadlines.delete(row.id);
    let ok = true;
    if (
      (row.direction === "local" || row.direction === "outbound") &&
      broker.c2cUnbind !== undefined
    ) {
      const unbound = yield* broker.c2cUnbind({ grantId: row.id }).pipe(
        Effect.as(true),
        Effect.orElseSucceed(() => false),
      );
      if (!unbound) {
        ok = false;
      }
    }
    if (row.direction !== "local" && activePolicySession !== null) {
      const revokedInPolicy = yield* activePolicySession.grantRevoke({ grantId: row.id }).pipe(
        Effect.as(true),
        Effect.orElseSucceed(() => false),
      );
      if (!revokedInPolicy) {
        // Fail closed: drop the policy session so the helper clears all policy-scoped grants.
        yield* fenceMeshPolicySession({ unbindOutbound: true });
        ok = false;
      }
    }
    if (ok) {
      teardownPendingGrants.delete(row.id);
    } else {
      teardownPendingGrants.set(row.id, { id: row.id, direction: row.direction });
      yield* scheduleReconcileRetry();
    }
    return ok;
  });

  const deliverPendingRevocationNotification = Effect.fnUntraced(function* (
    row: ContainerStore.ContainerC2CGrantRow,
  ): Effect.fn.Return<boolean> {
    const c2cStore = requireC2CStore();
    if (c2cStore === null || row.direction === "local" || !row.peerNotificationPending) return true;
    const peerInstanceId =
      row.direction === "outbound" ? row.targetInstanceId : row.sourceInstanceId;
    const resp = yield* sendPeerRpc(peerInstanceId, {
      op: "revoke",
      grantId: row.id,
      reason: row.revocationReason ?? "revoked",
    }).pipe(Effect.orElseSucceed(() => null));
    if (resp !== null && (resp.ok || resp.status === "revoked" || resp.status === "expired")) {
      yield* c2cStore.markC2CPeerNotified({
        id: row.id,
        peerAckRevision: row.revision,
        updatedAt: yield* nowIso,
      });
      return true;
    }
    return false;
  });

  const retireGrantLocally = Effect.fnUntraced(function* (input: {
    readonly grantId: string;
    readonly reason: string;
    readonly notifyPeer: boolean;
  }) {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return null;
    const revokedAt = yield* nowIso;
    const existing = yield* c2cStore.getC2CGrant(input.grantId);
    if (existing === null) return null;
    const shouldNotify = input.notifyPeer && existing.direction !== "local";
    const result = yield* c2cStore.revokeC2CGrant({
      id: input.grantId,
      reason: input.reason,
      revokedAt,
      peerNotificationPending: shouldNotify,
    });
    if (result.status === "not_found") return null;
    // Immediately invalidate local admission (never wait on remote peer).
    yield* teardownLocalRuntimeForGrant(result.row);
    yield* notifyThreadsConnectionsChanged(result.row);
    yield* wakeExpiry();
    if (shouldNotify && result.row.peerNotificationPending) {
      yield* deliverPendingRevocationNotification(result.row).pipe(
        Effect.tap((delivered) => (delivered ? Effect.void : scheduleReconcileRetry())),
        Effect.ignoreCause,
        Effect.forkIn(bgScope),
      );
    }
    return result.row;
  });

  const expireDueAndTeardown = Effect.fnUntraced(function* () {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return 0;
    const expired = yield* c2cStore.expireDueC2CGrants(yield* nowIso);
    for (const row of expired) {
      yield* teardownLocalRuntimeForGrant(row);
    }
    return expired.length;
  });

  const reconcileSingleGrant = Effect.fn("ContainerConnections.reconcileSingleGrant")(function* (
    grantId: string,
  ): Effect.fn.Return<boolean> {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return false;
    return yield* withGrantLock(
      grantId,
      Effect.gen(function* () {
        const snapshot = yield* c2cStore.getC2CGrant(grantId);
        if (snapshot === null) {
          installedByGrant.delete(grantId);
          monotonicDeadlines.delete(grantId);
          return false;
        }

        // Terminal grants: enforce local teardown and replay pending peer notification if any.
        if (snapshot.desiredState === "revoked" || snapshot.desiredState === "expired") {
          const tornDown = yield* teardownLocalRuntimeForGrant(snapshot);
          let notified = true;
          if (snapshot.peerNotificationPending) {
            notified = yield* deliverPendingRevocationNotification(snapshot);
          }
          return !tornDown || !notified;
        }

        const currentTimeMs = yield* nowMs;
        const expiresAtMs = Date.parse(snapshot.expiresAt);
        const monoDeadline = monotonicDeadlines.get(snapshot.id);
        const monoExpired = monoDeadline !== undefined && performance.now() >= monoDeadline;
        if (Number.isNaN(expiresAtMs) || expiresAtMs <= currentTimeMs || monoExpired) {
          if (monoExpired && expiresAtMs > currentTimeMs) {
            yield* retireGrantLocally({
              grantId: snapshot.id,
              reason: "lease_expired",
              notifyPeer: false,
            });
          } else {
            yield* expireDueAndTeardown();
          }
          return false;
        }

        if (snapshot.direction === "local") {
          const [sourceRec, targetRec] = yield* Effect.all([
            store.get(snapshot.sourceThreadId),
            store.get(snapshot.targetThreadId),
          ]);
          const sourceInvalid =
            !isEligibleEndpointRecord(sourceRec) ||
            sourceRec!.generation !== snapshot.sourceGeneration;
          const targetInvalid =
            !isEligibleEndpointRecord(targetRec) ||
            targetRec!.generation !== snapshot.targetGeneration;
          if (sourceInvalid || targetInvalid) {
            yield* retireGrantLocally({
              grantId: snapshot.id,
              reason: "endpoint_lifecycle_or_generation_changed",
              notifyPeer: false,
            });
            return false;
          }

          if (sourceRec!.actualState !== "running" || targetRec!.actualState !== "running") {
            installedByGrant.set(snapshot.id, {
              state: "absent",
              direction: "local",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: null,
              policyRegisteredEpoch: null,
              policyExpiresAtMs: null,
              brokerEpoch,
              threadEpoch: currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration),
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: null,
            });
            return false;
          }

          const tEpoch = currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration);
          const currentInstalled = installedByGrant.get(snapshot.id);
          if (
            currentInstalled?.state === "installed" &&
            currentInstalled.brokerEpoch === brokerEpoch &&
            currentInstalled.threadEpoch === tEpoch &&
            currentInstalled.sourceGeneration === snapshot.sourceGeneration &&
            currentInstalled.targetGeneration === snapshot.targetGeneration &&
            currentInstalled.localPort !== null
          ) {
            if (currentInstalled.revision !== snapshot.revision) {
              installedByGrant.set(snapshot.id, {
                ...currentInstalled,
                revision: snapshot.revision,
              });
              recordMonotonicDeadline(snapshot.id, expiresAtMs - currentTimeMs);
            }
            return false;
          }

          if (broker.c2cBind === undefined) {
            installedByGrant.set(snapshot.id, {
              state: "failed",
              direction: "local",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: null,
              policyRegisteredEpoch: null,
              policyExpiresAtMs: null,
              brokerEpoch,
              threadEpoch: tEpoch,
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: "ContainerBroker does not support C2C bindings.",
            });
            return false;
          }

          const epochAtStart = brokerEpoch;
          const tEpochAtStart = tEpoch;
          installedByGrant.set(snapshot.id, {
            state: "installing",
            direction: "local",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: null,
            policyRegisteredEpoch: null,
            policyExpiresAtMs: null,
            brokerEpoch: epochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: null,
          });

          const bound = yield* broker
            .c2cBind({
              grantId: snapshot.id,
              mode: "local",
              sourceThreadId: snapshot.sourceThreadId,
              sourceGeneration: snapshot.sourceGeneration,
              targetThreadId: snapshot.targetThreadId,
              targetGeneration: snapshot.targetGeneration,
              targetPort: snapshot.targetPort,
            })
            .pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );

          // Rule #3 + Revocation Wins: re-check persisted state after async broker I/O!
          const afterBind = yield* c2cStore.getC2CGrant(snapshot.id);
          if (
            afterBind === null ||
            afterBind.desiredState === "revoked" ||
            afterBind.desiredState === "expired" ||
            afterBind.revision !== snapshot.revision ||
            brokerEpoch !== epochAtStart ||
            currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration) !== tEpochAtStart
          ) {
            if (bound.ok && broker.c2cUnbind !== undefined) {
              yield* broker.c2cUnbind({ grantId: snapshot.id }).pipe(Effect.ignore);
            }
            installedByGrant.delete(snapshot.id);
            return (
              afterBind !== null &&
              (afterBind.desiredState === "pending" || afterBind.desiredState === "active")
            );
          }
          if (!bound.ok) {
            installedByGrant.set(snapshot.id, {
              state: "failed",
              direction: "local",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: null,
              policyRegisteredEpoch: null,
              policyExpiresAtMs: null,
              brokerEpoch: epochAtStart,
              threadEpoch: tEpochAtStart,
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: bound.err.message,
            });
            return true;
          }

          const activated = yield* c2cStore.markC2CGrantActive({
            id: snapshot.id,
            expectedRevision: snapshot.revision,
            localPort: bound.res.listenPort,
            updatedAt: yield* nowIso,
          });
          if (activated === null) {
            if (broker.c2cUnbind !== undefined) {
              yield* broker.c2cUnbind({ grantId: snapshot.id }).pipe(Effect.ignore);
            }
            installedByGrant.delete(snapshot.id);
            return false;
          }
          installedByGrant.set(snapshot.id, {
            state: "installed",
            direction: "local",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: bound.res.listenPort,
            policyEpoch: null,
            policyRegisteredEpoch: null,
            policyExpiresAtMs: null,
            brokerEpoch: epochAtStart,
            threadEpoch: tEpochAtStart,
            revision: activated.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: null,
          });
          recordMonotonicDeadline(snapshot.id, expiresAtMs - currentTimeMs);
          yield* notifyThreadsConnectionsChanged(activated);
          yield* ensureC2CWatch(snapshot.sourceThreadId, snapshot.sourceGeneration);
          return false;
        }

        // Cross-machine grants: verify current Mesh pairing before installing/reinstalling!
        const pairingCheck = yield* verifyCurrentPairing(snapshot);
        if (!pairingCheck.valid) {
          const peerInstanceId =
            snapshot.direction === "outbound"
              ? snapshot.targetInstanceId
              : snapshot.sourceInstanceId;
          yield* handlePairingReplaced({
            pairingIdentity: snapshot.pairingIdentity ?? undefined,
            peerInstanceId,
            reason: pairingCheck.reason,
          });
          return false;
        }

        const policy = yield* ensurePolicySession();
        if (policy === null) {
          installedByGrant.set(snapshot.id, {
            state: "absent",
            direction: snapshot.direction,
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: null,
            policyRegisteredEpoch: null,
            policyExpiresAtMs: null,
            brokerEpoch,
            threadEpoch: currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration),
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: "Mesh container_policy session unavailable.",
          });
          return true;
        }

        if (snapshot.direction === "inbound") {
          const targetRec = yield* store.get(snapshot.targetThreadId);
          const targetInvalid =
            !isEligibleEndpointRecord(targetRec) ||
            targetRec!.generation !== snapshot.targetGeneration;
          if (targetInvalid) {
            yield* retireGrantLocally({
              grantId: snapshot.id,
              reason: "target_lifecycle_or_generation_changed",
              notifyPeer: true,
            });
            return false;
          }
          if (targetRec!.actualState !== "running") {
            const priorRt = installedByGrant.get(snapshot.id);
            installedByGrant.set(snapshot.id, {
              state: "absent",
              direction: "inbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: null,
              policyRegisteredEpoch:
                priorRt?.policyRegisteredEpoch === policy.policyEpoch ? policy.policyEpoch : null,
              policyExpiresAtMs:
                priorRt?.policyRegisteredEpoch === policy.policyEpoch
                  ? priorRt.policyExpiresAtMs
                  : null,
              brokerEpoch,
              threadEpoch: 1,
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: null,
            });
            return false;
          }
          const currentInstalled = installedByGrant.get(snapshot.id);
          const remainingMs = computeRemainingLeaseMs({
            receivedTtlMs: snapshot.approvedTtlMs,
            expiresAtMs,
            nowMs: currentTimeMs,
          });
          if (remainingMs <= 0) {
            yield* expireDueAndTeardown();
            return false;
          }
          const boundedExpiresAtMs = currentTimeMs + remainingMs;
          if (
            currentInstalled?.state === "installed" &&
            currentInstalled.policyEpoch === policy.policyEpoch &&
            currentInstalled.brokerEpoch === brokerEpoch
          ) {
            if (currentInstalled.revision !== snapshot.revision) {
              const epochAtStart = policy.policyEpoch;
              const bEpochAtStart = brokerEpoch;
              const installedExpiresAtMs = currentInstalled.policyExpiresAtMs ?? 0;
              if (boundedExpiresAtMs <= installedExpiresAtMs) {
                installedByGrant.set(snapshot.id, {
                  ...currentInstalled,
                  revision: snapshot.revision,
                });
                return false;
              }
              const renewed = yield* policy
                .grantRenew({ grantId: snapshot.id, expiresAtMs: boundedExpiresAtMs })
                .pipe(
                  Effect.as(true),
                  Effect.orElseSucceed(() => false),
                );
              const afterRenew = yield* c2cStore.getC2CGrant(snapshot.id);
              if (
                afterRenew === null ||
                afterRenew.desiredState === "revoked" ||
                afterRenew.desiredState === "expired"
              ) {
                if (afterRenew !== null) yield* teardownLocalRuntimeForGrant(afterRenew);
                return false;
              }
              if (
                renewed &&
                activePolicySession?.policyEpoch === epochAtStart &&
                brokerEpoch === bEpochAtStart &&
                afterRenew.revision === snapshot.revision
              ) {
                installedByGrant.set(snapshot.id, {
                  ...currentInstalled,
                  policyExpiresAtMs: boundedExpiresAtMs,
                  revision: snapshot.revision,
                });
                recordMonotonicDeadline(snapshot.id, remainingMs);
                return false;
              }
              return true;
            }
            return false;
          }

          const epochAtStart = policy.policyEpoch;
          const bEpochAtStart = brokerEpoch;
          const alreadyRegisteredInPolicy =
            currentInstalled?.policyRegisteredEpoch === epochAtStart;
          let effectivePolicyExpiresAtMs = currentInstalled?.policyExpiresAtMs ?? null;
          let reg: { readonly ok: true } | { readonly ok: false; readonly err: Error };
          if (alreadyRegisteredInPolicy) {
            if (boundedExpiresAtMs > (effectivePolicyExpiresAtMs ?? 0)) {
              reg = yield* policy
                .grantRenew({ grantId: snapshot.id, expiresAtMs: boundedExpiresAtMs })
                .pipe(
                  Effect.as({ ok: true as const }),
                  Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
                );
              if (reg.ok) effectivePolicyExpiresAtMs = boundedExpiresAtMs;
            } else {
              reg = { ok: true as const };
            }
          } else {
            reg = yield* policy
              .c2cRegister({
                direction: "inbound",
                targetPeerId: snapshot.targetInstanceId,
                targetGeneration: snapshot.targetGeneration,
                grant: {
                  grantId: snapshot.id,
                  sourcePeerId: snapshot.sourceInstanceId,
                  sourceThreadId: snapshot.sourceThreadId,
                  targetThreadId: snapshot.targetThreadId,
                  targetPort: snapshot.targetPort,
                  expiresAtMs: boundedExpiresAtMs,
                },
              })
              .pipe(
                Effect.as({ ok: true as const }),
                Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
              );
            if (reg.ok) effectivePolicyExpiresAtMs = boundedExpiresAtMs;
          }
          const afterReg = yield* c2cStore.getC2CGrant(snapshot.id);
          if (
            afterReg === null ||
            afterReg.desiredState === "revoked" ||
            afterReg.desiredState === "expired"
          ) {
            // Terminal only: call grantRevoke safely.
            yield* policy.grantRevoke({ grantId: snapshot.id }).pipe(Effect.ignore);
            installedByGrant.delete(snapshot.id);
            return false;
          }
          if (
            afterReg.revision !== snapshot.revision ||
            activePolicySession?.policyEpoch !== epochAtStart ||
            brokerEpoch !== bEpochAtStart
          ) {
            // Non-terminal race: never issue terminal grantRevoke; let next pass reconcile cleanly.
            if (reg.ok && activePolicySession?.policyEpoch === epochAtStart) {
              installedByGrant.set(snapshot.id, {
                state: "absent",
                direction: "inbound",
                sourceThreadId: snapshot.sourceThreadId,
                localPort: null,
                policyEpoch: epochAtStart,
                policyRegisteredEpoch: epochAtStart,
                policyExpiresAtMs: effectivePolicyExpiresAtMs,
                brokerEpoch,
                threadEpoch: 1,
                revision: snapshot.revision,
                sourceGeneration: snapshot.sourceGeneration,
                targetGeneration: snapshot.targetGeneration,
                error: null,
              });
            } else {
              installedByGrant.delete(snapshot.id);
            }
            return true;
          }
          if (!reg.ok) {
            installedByGrant.set(snapshot.id, {
              state: "failed",
              direction: "inbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: alreadyRegisteredInPolicy ? epochAtStart : null,
              policyRegisteredEpoch: alreadyRegisteredInPolicy ? epochAtStart : null,
              policyExpiresAtMs: alreadyRegisteredInPolicy ? effectivePolicyExpiresAtMs : null,
              brokerEpoch: bEpochAtStart,
              threadEpoch: 1,
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: reg.err.message,
            });
            return true;
          }
          installedByGrant.set(snapshot.id, {
            state: "installed",
            direction: "inbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: epochAtStart,
            policyRegisteredEpoch: epochAtStart,
            policyExpiresAtMs: effectivePolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: 1,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: null,
          });
          recordMonotonicDeadline(snapshot.id, remainingMs);
          return false;
        }

        // Cross-machine outbound (`direction === "outbound"`): target confirm -> source Mesh -> source broker.
        const sourceRec = yield* store.get(snapshot.sourceThreadId);
        const sourceInvalid =
          !isEligibleEndpointRecord(sourceRec) ||
          sourceRec!.generation !== snapshot.sourceGeneration;
        if (sourceInvalid) {
          yield* retireGrantLocally({
            grantId: snapshot.id,
            reason: "source_lifecycle_or_generation_changed",
            notifyPeer: true,
          });
          return false;
        }
        const tEpoch = currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration);
        if (sourceRec!.actualState !== "running") {
          const priorRt = installedByGrant.get(snapshot.id);
          installedByGrant.set(snapshot.id, {
            state: "absent",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: null,
            policyRegisteredEpoch:
              priorRt?.policyRegisteredEpoch === policy.policyEpoch ? policy.policyEpoch : null,
            policyExpiresAtMs:
              priorRt?.policyRegisteredEpoch === policy.policyEpoch
                ? priorRt.policyExpiresAtMs
                : null,
            brokerEpoch,
            threadEpoch: tEpoch,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: null,
          });
          return false;
        }

        const currentInstalled = installedByGrant.get(snapshot.id);
        const needsReinstall =
          currentInstalled === undefined ||
          currentInstalled.state !== "installed" ||
          currentInstalled.policyEpoch !== policy.policyEpoch ||
          currentInstalled.brokerEpoch !== brokerEpoch ||
          currentInstalled.threadEpoch !== tEpoch ||
          currentInstalled.localPort === null;

        // Renewal without dropping streams when already installed on the same policy/broker/thread epoch.
        if (!needsReinstall && currentInstalled.revision !== snapshot.revision) {
          const epochAtStart = policy.policyEpoch;
          const bEpochAtStart = brokerEpoch;
          const tEpochAtStart = tEpoch;
          const remainingTtlMs = computeRemainingLeaseMs({
            receivedTtlMs: snapshot.approvedTtlMs,
            expiresAtMs,
            nowMs: currentTimeMs,
          });
          if (remainingTtlMs <= 0) {
            yield* expireDueAndTeardown();
            return false;
          }
          const peerRenew = yield* sendPeerRpc(snapshot.targetInstanceId, {
            op: "renew",
            grantId: snapshot.id,
            revision: snapshot.revision,
            expiresAt: snapshot.expiresAt,
            ttlMs: remainingTtlMs,
          }).pipe(Effect.orElseSucceed(() => null));

          const afterPeerRenew = yield* c2cStore.getC2CGrant(snapshot.id);
          if (
            afterPeerRenew === null ||
            afterPeerRenew.desiredState === "revoked" ||
            afterPeerRenew.desiredState === "expired"
          ) {
            if (afterPeerRenew !== null) yield* teardownLocalRuntimeForGrant(afterPeerRenew);
            return false;
          }
          if (peerRenew === null) {
            return true;
          }
          if (!peerRenew.ok) {
            if (
              peerRenew.status === "revoked" ||
              peerRenew.status === "expired" ||
              peerRenew.status === "stale_generation"
            ) {
              yield* retireGrantLocally({
                grantId: snapshot.id,
                reason: peerRenew.reason || `peer_${peerRenew.status}`,
                notifyPeer: false,
              });
              return false;
            }
            return true;
          }
          if (peerRenew.status !== "renewed") {
            return true;
          }
          if (
            afterPeerRenew.revision !== snapshot.revision ||
            activePolicySession?.policyEpoch !== epochAtStart ||
            brokerEpoch !== bEpochAtStart ||
            currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration) !== tEpochAtStart
          ) {
            return true;
          }
          const nowAfterPeer = yield* nowMs;
          const peerExpMs = Date.parse(peerRenew.expiresAt);
          const boundedTtlMs = computeRemainingLeaseMs({
            receivedTtlMs: Math.min(remainingTtlMs, peerRenew.ttlMs),
            expiresAtMs: Number.isNaN(peerExpMs) ? expiresAtMs : Math.min(expiresAtMs, peerExpMs),
            nowMs: nowAfterPeer,
          });
          if (boundedTtlMs <= 0) {
            yield* expireDueAndTeardown();
            return false;
          }
          const boundedExpiresAtMs = nowAfterPeer + boundedTtlMs;
          const installedExpiresAtMs = currentInstalled.policyExpiresAtMs ?? 0;
          const needsPolicyRenew = boundedExpiresAtMs > installedExpiresAtMs;
          const localRenew = needsPolicyRenew
            ? yield* policy
                .grantRenew({ grantId: snapshot.id, expiresAtMs: boundedExpiresAtMs })
                .pipe(
                  Effect.as(true),
                  Effect.orElseSucceed(() => false),
                )
            : true;
          const afterLocalRenew = yield* c2cStore.getC2CGrant(snapshot.id);
          if (
            afterLocalRenew === null ||
            afterLocalRenew.desiredState === "revoked" ||
            afterLocalRenew.desiredState === "expired"
          ) {
            if (afterLocalRenew !== null) yield* teardownLocalRuntimeForGrant(afterLocalRenew);
            return false;
          }
          if (
            !localRenew ||
            activePolicySession?.policyEpoch !== epochAtStart ||
            brokerEpoch !== bEpochAtStart ||
            currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration) !==
              tEpochAtStart ||
            afterLocalRenew.revision !== snapshot.revision
          ) {
            return true;
          }
          const activated = yield* c2cStore.markC2CGrantActive({
            id: snapshot.id,
            expectedRevision: snapshot.revision,
            peerAckRevision: Math.min(snapshot.revision, peerRenew.revision),
            localPort: currentInstalled.localPort,
            updatedAt: yield* nowIso,
          });
          if (activated === null) {
            return true;
          }
          installedByGrant.set(snapshot.id, {
            ...currentInstalled,
            policyExpiresAtMs: needsPolicyRenew
              ? boundedExpiresAtMs
              : currentInstalled.policyExpiresAtMs,
            revision: activated.revision,
          });
          recordMonotonicDeadline(snapshot.id, boundedTtlMs);
          return false;
        }
        if (!needsReinstall) return false;

        // Full target -> source installation (also used for fenced reinstall requiring fresh bilateral confirm).
        const epochAtStart = policy.policyEpoch;
        const bEpochAtStart = brokerEpoch;
        const tEpochAtStart = tEpoch;
        const priorRegisteredEpoch =
          currentInstalled?.policyRegisteredEpoch === epochAtStart ? epochAtStart : null;
        const priorPolicyExpiresAtMs =
          priorRegisteredEpoch === epochAtStart
            ? (currentInstalled?.policyExpiresAtMs ?? null)
            : null;
        installedByGrant.set(snapshot.id, {
          state: "installing",
          direction: "outbound",
          sourceThreadId: snapshot.sourceThreadId,
          localPort: null,
          policyEpoch: priorRegisteredEpoch,
          policyRegisteredEpoch: priorRegisteredEpoch,
          policyExpiresAtMs: priorPolicyExpiresAtMs,
          brokerEpoch: bEpochAtStart,
          threadEpoch: tEpochAtStart,
          revision: snapshot.revision,
          sourceGeneration: snapshot.sourceGeneration,
          targetGeneration: snapshot.targetGeneration,
          error: null,
        });

        const remainingTtlMs = computeRemainingLeaseMs({
          receivedTtlMs: snapshot.approvedTtlMs,
          expiresAtMs,
          nowMs: currentTimeMs,
        });
        if (remainingTtlMs <= 0) {
          yield* expireDueAndTeardown();
          return false;
        }

        // Step 1: Bilateral target confirmation via paired RPC (retrying never resets full TTL).
        const peerResp = yield* sendPeerRpc(snapshot.targetInstanceId, {
          op: "propose",
          grantId: snapshot.id,
          sourceEnvironmentId: snapshot.sourceEnvironmentId,
          sourceThreadId: snapshot.sourceThreadId,
          sourceGeneration: snapshot.sourceGeneration,
          targetThreadId: snapshot.targetThreadId,
          ...(snapshot.targetGeneration > 0 ? { targetGeneration: snapshot.targetGeneration } : {}),
          targetPort: snapshot.targetPort,
          revision: snapshot.revision,
          approvedAt: snapshot.approvedAt,
          expiresAt: snapshot.expiresAt,
          ttlMs: remainingTtlMs,
        }).pipe(
          Effect.map((resp) => ({ ok: true as const, resp })),
          Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
        );

        const afterPeer = yield* c2cStore.getC2CGrant(snapshot.id);
        if (
          afterPeer === null ||
          afterPeer.desiredState === "revoked" ||
          afterPeer.desiredState === "expired"
        ) {
          installedByGrant.delete(snapshot.id);
          // Durably re-arm peer_notification_pending if the grant became terminal while propose was in flight.
          if (peerResp.ok && peerResp.resp.ok && afterPeer !== null) {
            if (c2cStore.markC2CPeerNotificationPending !== undefined) {
              yield* c2cStore.markC2CPeerNotificationPending({
                id: snapshot.id,
                updatedAt: yield* nowIso,
              });
            }
            const delivered = yield* deliverPendingRevocationNotification({
              ...afterPeer,
              peerNotificationPending: true,
            });
            return !delivered;
          }
          return false;
        }
        if (afterPeer.revision !== snapshot.revision) {
          if (
            priorRegisteredEpoch === epochAtStart &&
            activePolicySession?.policyEpoch === epochAtStart
          ) {
            installedByGrant.set(snapshot.id, {
              state: "absent",
              direction: "outbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: epochAtStart,
              policyRegisteredEpoch: epochAtStart,
              policyExpiresAtMs: priorPolicyExpiresAtMs,
              brokerEpoch,
              threadEpoch: currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration),
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: snapshot.targetGeneration,
              error: null,
            });
          } else {
            installedByGrant.delete(snapshot.id);
          }
          return true;
        }
        if (!peerResp.ok) {
          installedByGrant.set(snapshot.id, {
            state: "failed",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: priorRegisteredEpoch,
            policyRegisteredEpoch: priorRegisteredEpoch,
            policyExpiresAtMs: priorPolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: peerResp.err.message,
          });
          return true;
        }
        if (!peerResp.resp.ok) {
          if (
            peerResp.resp.status === "revoked" ||
            peerResp.resp.status === "expired" ||
            peerResp.resp.status === "stale_generation" ||
            peerResp.resp.status === "conflict"
          ) {
            yield* retireGrantLocally({
              grantId: snapshot.id,
              reason: peerResp.resp.reason || `peer_${peerResp.resp.status}`,
              notifyPeer: false,
            });
            return false;
          }
          installedByGrant.set(snapshot.id, {
            state: "failed",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: priorRegisteredEpoch,
            policyRegisteredEpoch: priorRegisteredEpoch,
            policyExpiresAtMs: priorPolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: peerResp.resp.reason,
          });
          return true;
        }
        if (peerResp.resp.status !== "confirmed") {
          return true;
        }
        if (
          !Number.isInteger(peerResp.resp.targetGeneration) ||
          peerResp.resp.targetGeneration < 1
        ) {
          installedByGrant.set(snapshot.id, {
            state: "failed",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: priorRegisteredEpoch,
            policyRegisteredEpoch: priorRegisteredEpoch,
            policyExpiresAtMs: priorPolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: snapshot.targetGeneration,
            error: "Peer returned invalid targetGeneration.",
          });
          return true;
        }
        if (
          snapshot.targetGeneration > 0 &&
          peerResp.resp.targetGeneration !== snapshot.targetGeneration
        ) {
          yield* retireGrantLocally({
            grantId: snapshot.id,
            reason: "target_generation_changed",
            notifyPeer: true,
          });
          return false;
        }

        const nowAfterConfirm = yield* nowMs;
        const peerExpMs = Date.parse(peerResp.resp.expiresAt);
        const boundedTtlMs = computeRemainingLeaseMs({
          receivedTtlMs: Math.min(remainingTtlMs, peerResp.resp.ttlMs),
          expiresAtMs: Number.isNaN(peerExpMs) ? expiresAtMs : Math.min(expiresAtMs, peerExpMs),
          nowMs: nowAfterConfirm,
        });
        if (boundedTtlMs <= 0) {
          yield* expireDueAndTeardown();
          return false;
        }
        const boundedExpiresAtMs = nowAfterConfirm + boundedTtlMs;

        // Step 2: Install outbound Mesh binding in local container_policy session.
        // If already registered in this policy_epoch (e.g. retrying Step 3 broker.c2cBind), skip
        // duplicate c2c_register so Mesh never rejects with "grant_id is already active".
        let effectivePolicyExpiresAtMs = priorPolicyExpiresAtMs;
        if (priorRegisteredEpoch === epochAtStart) {
          if (boundedExpiresAtMs > (priorPolicyExpiresAtMs ?? 0)) {
            const renewMesh = yield* policy
              .grantRenew({ grantId: snapshot.id, expiresAtMs: boundedExpiresAtMs })
              .pipe(
                Effect.as({ ok: true as const }),
                Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
              );
            if (!renewMesh.ok) {
              installedByGrant.set(snapshot.id, {
                state: "failed",
                direction: "outbound",
                sourceThreadId: snapshot.sourceThreadId,
                localPort: null,
                policyEpoch: epochAtStart,
                policyRegisteredEpoch: epochAtStart,
                policyExpiresAtMs: priorPolicyExpiresAtMs,
                brokerEpoch: bEpochAtStart,
                threadEpoch: tEpochAtStart,
                revision: snapshot.revision,
                sourceGeneration: snapshot.sourceGeneration,
                targetGeneration: peerResp.resp.targetGeneration,
                error: renewMesh.err.message,
              });
              return true;
            }
            effectivePolicyExpiresAtMs = boundedExpiresAtMs;
          }
        } else {
          const regMesh = yield* policy
            .c2cRegister({
              direction: "outbound",
              targetPeerId: snapshot.targetInstanceId,
              sourceGeneration: snapshot.sourceGeneration,
              grant: {
                grantId: snapshot.id,
                sourcePeerId: snapshot.sourceInstanceId,
                sourceThreadId: snapshot.sourceThreadId,
                targetThreadId: snapshot.targetThreadId,
                targetPort: snapshot.targetPort,
                expiresAtMs: boundedExpiresAtMs,
              },
            })
            .pipe(
              Effect.as({ ok: true as const }),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
          if (!regMesh.ok) {
            installedByGrant.set(snapshot.id, {
              state: "failed",
              direction: "outbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: null,
              policyRegisteredEpoch: null,
              policyExpiresAtMs: null,
              brokerEpoch: bEpochAtStart,
              threadEpoch: tEpochAtStart,
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: peerResp.resp.targetGeneration,
              error: regMesh.err.message,
            });
            return true;
          }
          effectivePolicyExpiresAtMs = boundedExpiresAtMs;
        }

        // Step 3: Ask source broker to bind OS-allocated 127.0.0.1:0 targeting Mesh's .c2c endpoint.
        if (broker.c2cBind === undefined || Option.isNone(meshPaths)) {
          // Non-terminal configuration unavailability: never call terminal grantRevoke!
          installedByGrant.set(snapshot.id, {
            state: "failed",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: epochAtStart,
            policyRegisteredEpoch: epochAtStart,
            policyExpiresAtMs: effectivePolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: peerResp.resp.targetGeneration,
            error: Option.isNone(meshPaths)
              ? "MeshPaths is unavailable for outbound C2C endpoint resolution."
              : "ContainerBroker does not support C2C bindings.",
          });
          return true;
        }
        const meshC2cEndpoint = MeshPaths.c2cControlPath(meshPaths.value.controlPath);
        const bound = yield* broker
          .c2cBind({
            grantId: snapshot.id,
            mode: "mesh",
            sourceThreadId: snapshot.sourceThreadId,
            sourceGeneration: snapshot.sourceGeneration,
            meshC2cEndpoint,
          })
          .pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );

        // Final Rule #3 + Revocation Wins recheck before publishing localPort!
        const finalRow = yield* c2cStore.getC2CGrant(snapshot.id);
        const isFinalTerminal =
          finalRow === null ||
          finalRow.desiredState === "revoked" ||
          finalRow.desiredState === "expired";
        if (isFinalTerminal) {
          if (bound.ok && broker.c2cUnbind !== undefined) {
            yield* broker.c2cUnbind({ grantId: snapshot.id }).pipe(Effect.ignore);
          }
          yield* policy.grantRevoke({ grantId: snapshot.id }).pipe(Effect.ignore);
          installedByGrant.delete(snapshot.id);
          if (finalRow !== null) {
            if (!finalRow.peerNotificationPending && c2cStore.markC2CPeerNotificationPending) {
              yield* c2cStore.markC2CPeerNotificationPending({
                id: snapshot.id,
                updatedAt: yield* nowIso,
              });
            }
            const delivered = yield* deliverPendingRevocationNotification({
              ...finalRow,
              peerNotificationPending: true,
            });
            return !delivered;
          }
          return false;
        }
        if (
          finalRow.revision !== snapshot.revision ||
          activePolicySession?.policyEpoch !== epochAtStart ||
          brokerEpoch !== bEpochAtStart ||
          currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration) !== tEpochAtStart
        ) {
          // Non-terminal rollback: unbind broker listener only; NEVER send terminal policy.grantRevoke!
          if (bound.ok && broker.c2cUnbind !== undefined) {
            yield* broker.c2cUnbind({ grantId: snapshot.id }).pipe(Effect.ignore);
          }
          if (activePolicySession?.policyEpoch === epochAtStart) {
            installedByGrant.set(snapshot.id, {
              state: "absent",
              direction: "outbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: epochAtStart,
              policyRegisteredEpoch: epochAtStart,
              policyExpiresAtMs: effectivePolicyExpiresAtMs,
              brokerEpoch,
              threadEpoch: currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration),
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: peerResp.resp.targetGeneration,
              error: null,
            });
          } else {
            installedByGrant.delete(snapshot.id);
          }
          return true;
        }
        if (!bound.ok) {
          // Non-terminal bind failure: keep policyRegisteredEpoch so retry skips duplicate c2c_register.
          installedByGrant.set(snapshot.id, {
            state: "failed",
            direction: "outbound",
            sourceThreadId: snapshot.sourceThreadId,
            localPort: null,
            policyEpoch: epochAtStart,
            policyRegisteredEpoch: epochAtStart,
            policyExpiresAtMs: effectivePolicyExpiresAtMs,
            brokerEpoch: bEpochAtStart,
            threadEpoch: tEpochAtStart,
            revision: snapshot.revision,
            sourceGeneration: snapshot.sourceGeneration,
            targetGeneration: peerResp.resp.targetGeneration,
            error: bound.err.message,
          });
          return true;
        }

        const activated = yield* c2cStore.markC2CGrantActive({
          id: snapshot.id,
          expectedRevision: snapshot.revision,
          peerAckRevision: snapshot.revision,
          localPort: bound.res.listenPort,
          targetGeneration: peerResp.resp.targetGeneration,
          updatedAt: yield* nowIso,
        });
        if (activated === null) {
          if (broker.c2cUnbind !== undefined) {
            yield* broker.c2cUnbind({ grantId: snapshot.id }).pipe(Effect.ignore);
          }
          const latestAfterCas = yield* c2cStore.getC2CGrant(snapshot.id);
          if (
            latestAfterCas === null ||
            latestAfterCas.desiredState === "revoked" ||
            latestAfterCas.desiredState === "expired"
          ) {
            yield* policy.grantRevoke({ grantId: snapshot.id }).pipe(Effect.ignore);
            installedByGrant.delete(snapshot.id);
            return false;
          }
          if (activePolicySession?.policyEpoch === epochAtStart) {
            installedByGrant.set(snapshot.id, {
              state: "absent",
              direction: "outbound",
              sourceThreadId: snapshot.sourceThreadId,
              localPort: null,
              policyEpoch: epochAtStart,
              policyRegisteredEpoch: epochAtStart,
              policyExpiresAtMs: effectivePolicyExpiresAtMs,
              brokerEpoch,
              threadEpoch: currentThreadEpoch(snapshot.sourceThreadId, snapshot.sourceGeneration),
              revision: snapshot.revision,
              sourceGeneration: snapshot.sourceGeneration,
              targetGeneration: peerResp.resp.targetGeneration,
              error: null,
            });
          } else {
            installedByGrant.delete(snapshot.id);
          }
          return true;
        }
        installedByGrant.set(snapshot.id, {
          state: "installed",
          direction: "outbound",
          sourceThreadId: snapshot.sourceThreadId,
          localPort: bound.res.listenPort,
          policyEpoch: epochAtStart,
          policyRegisteredEpoch: epochAtStart,
          policyExpiresAtMs: effectivePolicyExpiresAtMs,
          brokerEpoch: bEpochAtStart,
          threadEpoch: tEpochAtStart,
          revision: activated.revision,
          sourceGeneration: snapshot.sourceGeneration,
          targetGeneration: peerResp.resp.targetGeneration,
          error: null,
        });
        recordMonotonicDeadline(snapshot.id, boundedTtlMs);
        yield* notifyThreadsConnectionsChanged(activated);
        yield* ensureC2CWatch(snapshot.sourceThreadId, snapshot.sourceGeneration);
        return false;
      }),
    );
  });

  const handlePairingReplaced: ContainerConnections["Service"]["handlePairingReplaced"] = Effect.fn(
    "ContainerConnections.handlePairingReplaced",
  )(function* (input) {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return 0;
    const revoked = yield* c2cStore.revokeC2CGrantsForPairing({
      pairingIdentity: input.pairingIdentity,
      peerInstanceId: input.peerInstanceId,
      reason: input.reason,
      revokedAt: yield* nowIso,
    });
    for (const row of revoked) {
      yield* teardownLocalRuntimeForGrant(row);
    }
    if (revoked.length > 0) {
      yield* wakeExpiry();
    }
    return revoked.length;
  });

  const reconcileActivePairingsFromStatus = Effect.fnUntraced(function* (
    status: MeshControl.HelperStatus,
  ) {
    if (!isMeshPairingAuthoritative(status)) return;
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return;
    const active = yield* c2cStore.listC2CGrants({ includeTerminal: false });
    if (active.length === 0) return;
    const allControllers = new Map<string, { readonly gen: string; readonly role: string }>();
    for (const c of status.controllers) {
      allControllers.set(c.controller_id, { gen: c.generation, role: c.role });
    }
    const validServers = new Set(status.servers.map((s) => s.instance_id));
    for (const row of active) {
      if (row.direction === "local") continue;
      if (row.direction === "inbound") {
        const entry = allControllers.get(row.sourceInstanceId);
        if (entry === undefined || !MeshIngress.meshRoleMayLink(entry.role)) {
          yield* handlePairingReplaced({
            pairingIdentity: row.pairingIdentity ?? undefined,
            peerInstanceId: row.sourceInstanceId,
            reason: entry === undefined ? "pairing_revoked" : "role_downgraded",
          });
          continue;
        }
        const expectedIdentity = `${row.sourceInstanceId}:${entry.gen}`;
        if (row.pairingIdentity !== null && row.pairingIdentity !== expectedIdentity) {
          yield* handlePairingReplaced({
            pairingIdentity: row.pairingIdentity,
            peerInstanceId: row.sourceInstanceId,
            reason: "pairing_replaced",
          });
        }
        continue;
      }
      // Outbound: validate against status.servers; one-way paired servers need no controller entry.
      if (!validServers.has(row.targetInstanceId)) {
        yield* handlePairingReplaced({
          pairingIdentity: row.pairingIdentity ?? undefined,
          peerInstanceId: row.targetInstanceId,
          reason: "server_forgotten",
        });
        continue;
      }
      if (row.pairingIdentity !== null && !row.pairingIdentity.startsWith("server:")) {
        const entry = allControllers.get(row.targetInstanceId);
        if (entry !== undefined) {
          if (!MeshIngress.meshRoleMayLink(entry.role)) {
            yield* handlePairingReplaced({
              pairingIdentity: row.pairingIdentity,
              peerInstanceId: row.targetInstanceId,
              reason: "role_downgraded",
            });
          } else if (row.pairingIdentity !== `${row.targetInstanceId}:${entry.gen}`) {
            yield* handlePairingReplaced({
              pairingIdentity: row.pairingIdentity,
              peerInstanceId: row.targetInstanceId,
              reason: "pairing_replaced",
            });
          }
        }
      }
    }
  });

  const runReconcilePass = Effect.fn("ContainerConnections.runReconcilePass")(function* () {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return;
    let needsRetry = false;
    let brokerReadinessNeedsRetry = false;

    // Re-open policy session & recover broker readiness even when zero grants exist, while
    // staying completely idle (zero timers) when Mesh is absent/not running, legacy-only, or when
    // no cross-machine grants await broker startup (event-driven via statusStream, local.state & onBrokerReady).
    if (Option.isSome(meshControl)) {
      const localState = Option.isSome(meshLocalHelper)
        ? yield* SubscriptionRef.get(meshLocalHelper.value.state)
        : null;
      const helperStatus = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
      if (helperStatus !== null && helperStatus.instance_id.length > 0) {
        if (cachedLocalInstanceId !== null && cachedLocalInstanceId !== helperStatus.instance_id) {
          lastProbedHelperCaps = null;
        }
        cachedLocalInstanceId = helperStatus.instance_id;
      }
      const helperRunning = helperStatus !== null || (localState?.mode ?? null) !== null;
      if (helperRunning) {
        let openedNow = false;
        if (activePolicySession === null) {
          const alreadyKnownUnsupported =
            lastProbedHelperCaps !== null &&
            !lastProbedHelperCaps.supported &&
            (localState === null || lastProbedHelperCaps.localHelperEpoch === localState.epoch);
          if (!alreadyKnownUnsupported) {
            const opened = yield* ensurePolicySession();
            openedNow = opened !== null;
            const authoritativeUnsupported =
              lastProbedHelperCaps !== null && !lastProbedHelperCaps.supported;
            const canRetryOpen =
              opened === null &&
              !authoritativeUnsupported &&
              (localState?.mode === "local_only" ||
                (helperStatus !== null &&
                  (helperStatus.enabled ||
                    helperStatus.ipc_version === undefined ||
                    helperStatus.ipc_version >= 10)));
            if (canRetryOpen) {
              needsRetry = true;
            }
          }
        }
        if (activePolicySession !== null) {
          const wantC2c = activePolicyCaps.c2c && !meshC2cReady;
          const wantEditorSsh =
            activePolicyCaps.containerSsh &&
            editorPolicyDenial() === null &&
            (!meshEditorSshReady || editorBrokerFenced);
          if (wantC2c || wantEditorSsh) {
            if (openedNow) {
              brokerReadinessNeedsRetry = true;
            } else {
              const session = activePolicySession;
              const probeBrokerEpoch = brokerEpoch;
              const brokerCaps = yield* probeBrokerCapabilitiesForMesh();
              if (activePolicySession !== session || brokerEpoch !== probeBrokerEpoch) {
                brokerReadinessNeedsRetry = true;
              } else {
                const nextC2c = activePolicyCaps.c2c && brokerCaps.c2c;
                const nextEditorSsh =
                  activePolicyCaps.containerSsh &&
                  brokerCaps.containerSsh &&
                  editorPolicyDenial() === null;
                const shouldUnfenceEditor = editorBrokerFenced && nextEditorSsh;
                if (
                  nextC2c !== meshC2cReady ||
                  nextEditorSsh !== meshEditorSshReady ||
                  shouldUnfenceEditor
                ) {
                  brokerLifecycleSeq += 1;
                  const brokerStateApplied = yield* session
                    .brokerState({
                      ready: nextC2c || nextEditorSsh,
                      meshBrokerApi: MESH_BROKER_API_VERSION,
                      c2c: nextC2c,
                      containerSsh: nextEditorSsh,
                    })
                    .pipe(
                      Effect.as(true),
                      Effect.orElseSucceed(() => false),
                    );
                  if (
                    !brokerStateApplied ||
                    activePolicySession !== session ||
                    brokerEpoch !== probeBrokerEpoch
                  ) {
                    brokerReadinessNeedsRetry = true;
                  } else {
                    yield* setMeshContainerCapabilities({ c2c: nextC2c, editorSsh: nextEditorSsh });
                    if (shouldUnfenceEditor && activePolicyInstanceId !== null) {
                      const instanceId = activePolicyInstanceId;
                      yield* Effect.sync(() => {
                        if (
                          activePolicySession === session &&
                          brokerEpoch === probeBrokerEpoch &&
                          editorBrokerFenced
                        ) {
                          editorBrokerFenced = false;
                          PubSub.publishUnsafe(editorEventsPubSub, {
                            _tag: "SessionReady",
                            policyEpoch: session.policyEpoch,
                            instanceId,
                          });
                        }
                      });
                    }
                  }
                } else {
                  brokerReadinessNeedsRetry = true;
                }
              }
            }
          }
        }
      }
    }

    // Retry any previously failed fail-closed local teardowns first.
    for (const pendingTeardown of Array.from(teardownPendingGrants.values())) {
      const ok = yield* teardownLocalRuntimeForGrant(pendingTeardown);
      if (!ok) needsRetry = true;
    }

    yield* expireDueAndTeardown();
    const pending = yield* c2cStore.listPendingReconcileC2CGrants();
    if (brokerReadinessNeedsRetry && pending.some((row) => row.direction !== "local")) {
      needsRetry = true;
    }
    if (pending.length > 0) {
      const results = yield* Effect.forEach(
        pending,
        (row) => reconcileSingleGrant(row.id).pipe(Effect.orElseSucceed(() => true)),
        { concurrency: RECONCILE_CONCURRENCY },
      );
      if (results.some((failed) => failed)) {
        needsRetry = true;
      }
    }
    if (needsRetry) {
      yield* scheduleReconcileRetry();
    } else {
      yield* resetReconcileRetry;
    }
    yield* wakeExpiry();
  });

  // Event-driven reconciliation worker (zero polling at rest!).
  yield* Effect.forever(
    Queue.take(reconcileWake).pipe(Effect.andThen(runReconcilePass()), Effect.ignoreCause),
  ).pipe(Effect.forkIn(bgScope));

  // Event-driven indexed next-deadline expiry worker (zero timers when no active grant exists;
  // sliced sleep <= 60s when active grants exist so wall-clock jumps cannot stretch leases!).
  let expiryErrorBackoffMs = RECONCILE_RETRY_MIN_MS;
  yield* Effect.forever(
    Effect.gen(function* () {
      const c2cStore = requireC2CStore();
      if (c2cStore === null) {
        yield* Queue.take(expiryWake);
        return;
      }
      const next = yield* c2cStore.nextDueC2CExpiry();
      expiryErrorBackoffMs = RECONCILE_RETRY_MIN_MS;
      if (next === null) {
        yield* Queue.take(expiryWake);
        return;
      }
      const currentTime = yield* nowMs;
      const wallDueMs = Date.parse(next.expiresAt);
      const wallDelayMs = Number.isNaN(wallDueMs) ? 0 : Math.max(0, wallDueMs - currentTime);
      const monoDeadline = monotonicDeadlines.get(next.id);
      const monoDelayMs =
        monoDeadline === undefined ? wallDelayMs : Math.max(0, monoDeadline - performance.now());
      const delayMs = Math.min(wallDelayMs, monoDelayMs);
      if (delayMs > 0) {
        const sliceMs = Math.min(delayMs, EXPIRY_SLICE_MAX_MS);
        yield* Effect.raceFirst(
          Effect.sleep(Duration.millis(sliceMs)),
          Queue.take(expiryWake).pipe(Effect.asVoid),
        );
      }
      yield* expireDueAndTeardown();
      // Also enforce any monotonic deadline that elapsed before wall clock (backward NTP jump).
      const monoNow = performance.now();
      for (const [gid, deadline] of Array.from(monotonicDeadlines.entries())) {
        if (monoNow >= deadline) {
          yield* retireGrantLocally({
            grantId: gid,
            reason: "lease_expired",
            notifyPeer: false,
          });
        }
      }
    }).pipe(
      Effect.catchCause(() =>
        Effect.gen(function* () {
          const delay = expiryErrorBackoffMs;
          expiryErrorBackoffMs = Math.min(RECONCILE_RETRY_MAX_MS, expiryErrorBackoffMs * 2);
          yield* Effect.sleep(Duration.millis(delay));
        }),
      ),
    ),
  ).pipe(Effect.forkIn(bgScope));

  // Watch broker lifecycle: reset fences installed state; ready wakes reconciliation event-driven.
  if (broker.onBrokerReset !== undefined || broker.onBrokerReady !== undefined) {
    const runBg = Effect.runForkWith(yield* Effect.context<never>());
    if (broker.onBrokerReset !== undefined) {
      yield* broker
        .onBrokerReset(() => {
          brokerEpoch += 1;
          brokerLifecycleSeq += 1;
          const resetBrokerEpoch = brokerEpoch;
          const resetLifecycleSeq = brokerLifecycleSeq;
          lastBrokerCapabilities = null;
          if (
            activePolicySession !== null &&
            activePolicyInstanceId !== null &&
            !editorBrokerFenced
          ) {
            editorBrokerFenced = true;
            PubSub.publishUnsafe(editorEventsPubSub, { _tag: "SessionLost" });
          }
          for (const [grantId, rt] of installedByGrant) {
            installedByGrant.set(grantId, {
              ...rt,
              state: "absent",
              localPort: null,
            });
          }
          runBg(
            Effect.gen(function* () {
              if (brokerEpoch !== resetBrokerEpoch || brokerLifecycleSeq !== resetLifecycleSeq) {
                return;
              }
              yield* setMeshContainerCapabilities({ c2c: false, editorSsh: false });
              if (brokerEpoch !== resetBrokerEpoch || brokerLifecycleSeq !== resetLifecycleSeq) {
                return;
              }
              if (activePolicySession !== null) {
                yield* activePolicySession
                  .brokerState({
                    ready: false,
                    meshBrokerApi: MESH_BROKER_API_VERSION,
                    c2c: false,
                    containerSsh: false,
                  })
                  .pipe(Effect.ignore);
              }
              yield* wakeReconcile();
            }).pipe(Effect.ignoreCause),
          );
        })
        .pipe(Scope.provide(bgScope));
    }
    if (broker.onBrokerReady !== undefined) {
      yield* broker
        .onBrokerReady(() => {
          brokerLifecycleSeq += 1;
          runBg(wakeReconcile().pipe(Effect.ignoreCause));
        })
        .pipe(Scope.provide(bgScope));
    }
  }

  // Wake reconciliation when a container transitions to running or needs_rebuild.
  if (reconciler.subscribeShellStatusUpdates !== undefined) {
    yield* reconciler.subscribeShellStatusUpdates().pipe(
      Stream.runForEach(({ containerStatus }) =>
        containerStatus.actualState === "running" || containerStatus.actualState === "needs_rebuild"
          ? wakeReconcile()
          : Effect.void,
      ),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
  }

  // Watch thread lifecycle transitions: stop (settle/archive), rebuild, delete -> terminal revoke!
  const unregisterLifecycle = reconciler.registerLifecycleListener((threadId, reason) =>
    Effect.gen(function* () {
      if (reason === "import") return;
      const c2cStore = requireC2CStore();
      if (c2cStore === null) return;
      const revoked = yield* c2cStore.revokeC2CGrantsForThread({
        threadId,
        reason: `container_${reason}`,
        revokedAt: yield* nowIso,
      });
      if (activePolicySession !== null && revoked.length > 0) {
        const affectedGenerations = new Set<number>();
        for (const row of revoked) {
          if (row.sourceThreadId === threadId && row.sourceGeneration > 0) {
            affectedGenerations.add(row.sourceGeneration);
          }
          if (row.targetThreadId === threadId && row.targetGeneration > 0) {
            affectedGenerations.add(row.targetGeneration);
          }
        }
        for (const generation of affectedGenerations) {
          yield* activePolicySession
            .attachmentInvalidate({ threadId, generation })
            .pipe(Effect.ignore);
        }
      }
      for (const row of revoked) {
        yield* teardownLocalRuntimeForGrant(row);
        if (row.peerNotificationPending) {
          yield* deliverPendingRevocationNotification(row).pipe(
            Effect.tap((delivered) => (delivered ? Effect.void : scheduleReconcileRetry())),
            Effect.ignoreCause,
            Effect.forkIn(bgScope),
          );
        }
      }
      if (revoked.length > 0) {
        yield* wakeExpiry();
      }
    }),
  );
  yield* Effect.addFinalizer(() => Effect.sync(unregisterLifecycle));

  // Watch MeshLocalHelper state changes so local_only startup/restart wakes policy session cleanly.
  if (Option.isSome(meshLocalHelper)) {
    yield* SubscriptionRef.changes(meshLocalHelper.value.state).pipe(
      Stream.runForEach((state) =>
        Effect.gen(function* () {
          if (state.mode === null) {
            lastProbedHelperCaps = null;
            if (activePolicySession !== null) {
              yield* fenceMeshPolicySession();
            }
          } else {
            if (
              lastProbedHelperCaps !== null &&
              lastProbedHelperCaps.localHelperEpoch !== state.epoch
            ) {
              lastProbedHelperCaps = null;
            }
            yield* wakeReconcile();
          }
        }),
      ),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
  }

  // Watch Mesh controller status changes with backed-off retry so helper restarts never strand pairing checks.
  if (Option.isSome(meshControl)) {
    const controllerGenerations = new Map<
      string,
      { readonly gen: string; readonly role: string }
    >();
    const knownServers = new Map<string, string>();
    const meshControlService = meshControl.value;
    let statusBackoffMs = STATUS_STREAM_MIN_BACKOFF_MS;
    yield* Effect.forever(
      meshControlService.statusStream().pipe(
        Stream.runForEach(({ status }) =>
          Effect.gen(function* () {
            statusBackoffMs = STATUS_STREAM_MIN_BACKOFF_MS;
            if (status.instance_id.length > 0) {
              if (cachedLocalInstanceId !== null && cachedLocalInstanceId !== status.instance_id) {
                lastProbedHelperCaps = null;
              }
              cachedLocalInstanceId = status.instance_id;
            }
            if (!isMeshPairingAuthoritative(status)) {
              // Starting/off/reconnecting helpers report empty controllers/servers: fence only, never revoke.
              yield* wakeReconcile();
              return;
            }
            const currentControllers = new Map<
              string,
              { readonly gen: string; readonly role: string }
            >();
            for (const c of status.controllers) {
              currentControllers.set(c.controller_id, { gen: c.generation, role: c.role });
              const prev = controllerGenerations.get(c.controller_id);
              const genChanged = prev !== undefined && prev.gen !== c.generation;
              const roleLost =
                prev !== undefined &&
                MeshIngress.meshRoleMayLink(prev.role) &&
                !MeshIngress.meshRoleMayLink(c.role);
              if (genChanged || roleLost) {
                const pairingIdentity = `${c.controller_id}:${prev.gen}`;
                yield* handlePairingReplaced({
                  pairingIdentity,
                  peerInstanceId: c.controller_id,
                  reason: genChanged ? "pairing_replaced" : "role_downgraded",
                });
                yield* notifyPairingInvalidated({
                  pairingIdentity,
                  peerInstanceId: c.controller_id,
                  reason: genChanged ? "pairing_replaced" : "role_lost",
                });
              }
              controllerGenerations.set(c.controller_id, { gen: c.generation, role: c.role });
            }
            for (const [controllerId, prev] of controllerGenerations.entries()) {
              if (!currentControllers.has(controllerId)) {
                controllerGenerations.delete(controllerId);
                const pairingIdentity = `${controllerId}:${prev.gen}`;
                yield* handlePairingReplaced({
                  pairingIdentity,
                  reason: "pairing_revoked",
                });
                yield* notifyPairingInvalidated({
                  pairingIdentity,
                  peerInstanceId: controllerId,
                  reason: "unpaired",
                });
              }
            }
            const currentServers = new Map(
              status.servers.map((s) => [s.instance_id, s.peer_id] as const),
            );
            for (const [prevServer, prevPeerId] of knownServers.entries()) {
              const currentPeerId = currentServers.get(prevServer);
              if (currentPeerId === undefined || currentPeerId !== prevPeerId) {
                const reason = currentPeerId === undefined ? "unpaired" : "pairing_replaced";
                if (currentPeerId === undefined) {
                  knownServers.delete(prevServer);
                }
                yield* handlePairingReplaced({
                  peerInstanceId: prevServer,
                  reason: currentPeerId === undefined ? "server_forgotten" : "pairing_replaced",
                });
                yield* notifyPairingInvalidated({
                  pairingIdentity: `server:${prevServer}:${prevPeerId}`,
                  peerInstanceId: prevServer,
                  reason,
                });
              }
            }
            for (const [serverId, peerId] of currentServers) knownServers.set(serverId, peerId);
            yield* reconcileActivePairingsFromStatus(status);
            yield* wakeReconcile();
          }),
        ),
        Effect.catchCause(() =>
          Effect.gen(function* () {
            lastProbedHelperCaps = null;
            const delay = statusBackoffMs;
            statusBackoffMs = Math.min(STATUS_STREAM_MAX_BACKOFF_MS, statusBackoffMs * 2);
            yield* Effect.sleep(Duration.millis(delay));
          }),
        ),
      ),
    ).pipe(Effect.forkIn(bgScope));
  }

  // Also wake on MeshIngress disconnects to check pairing validity.
  if (Option.isSome(meshIngress)) {
    yield* meshIngress.value.disconnects.pipe(
      Stream.runForEach(() => wakeReconcile()),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
  }

  // 3-phase unified `"connection"` approval handler (prepare outside lock -> commit -> compensate on EventSink error).
  const prepareConnectionApproval: ContainerReconciler.ConnectionApprovalHandler["prepare"] =
    Effect.fn("ContainerConnections.prepareConnectionApproval")(function* (input) {
      const targetKey = `${input.detail.direction === "local" ? "local" : input.detail.targetEnvironmentId}:${input.detail.targetThreadId}:${input.detail.targetPort}`;
      const metaKey = approvalMetaKey(input.threadId, targetKey);
      const pendingMeta = pendingApprovalMetaByTarget.get(metaKey);
      pendingApprovalMetaByTarget.delete(metaKey);

      if (input.answer === "decline") {
        return {
          requestId: input.requestId,
          threadId: input.threadId,
          answer: input.answer,
          grantRow: null,
          denialWindowCutoffIso: null,
        } satisfies ContainerReconciler.PreparedConnectionApproval;
      }

      const portErr = validateC2CPort(input.detail.targetPort);
      if (portErr !== null) return yield* portErr;
      const ttlChecked = validateC2CTtlMs(input.detail.ttlMs);
      if (!ttlChecked.ok) return yield* ttlChecked.error;

      const sourceRec = yield* store.get(input.threadId);
      if (!isEligibleEndpointRecord(sourceRec)) {
        return yield* new ContainerConfinementError({
          code: "stale_generation",
          reason: `Source container thread ${input.threadId} is no longer eligible for connections.`,
        });
      }

      const isLocal = input.detail.direction === "local";
      let targetGeneration = 0;
      let targetInstanceId =
        pendingMeta?.targetInstanceId ?? (input.detail.targetEnvironmentId as string);
      let pairingIdentity = pendingMeta?.pairingIdentity ?? null;
      const sourceInstanceId = yield* resolveLocalInstanceId();

      if (isLocal) {
        const targetRec = yield* store.get(input.detail.targetThreadId);
        if (!isEligibleEndpointRecord(targetRec)) {
          return yield* new ContainerConfinementError({
            code: "stale_generation",
            reason: `Target container thread ${input.detail.targetThreadId} is no longer eligible for connections.`,
          });
        }
        targetGeneration = targetRec!.generation;
        targetInstanceId = sourceInstanceId;
        pairingIdentity = null;
      } else if (pairingIdentity === null) {
        const resolved = yield* resolvePeerTarget(input.detail.targetEnvironmentId);
        targetInstanceId = resolved.targetInstanceId;
        pairingIdentity = resolved.pairingIdentity;
      }

      const approvedNow = yield* DateTime.now;
      const approvedAt = DateTime.formatIso(approvedNow);
      const expiresAt = DateTime.formatIso(
        DateTime.addDuration(approvedNow, Duration.millis(ttlChecked.ttlMs)),
      );
      const denialWindowCutoffIso = DateTime.formatIso(
        DateTime.subtractDuration(approvedNow, Duration.millis(DENIAL_EVIDENCE_WINDOW_MS)),
      );
      const grantRow: ContainerStore.ContainerC2CGrantRow = {
        id: generateC2CGrantId(),
        direction: isLocal ? "local" : "outbound",
        sourceEnvironmentId: localEnvironmentId,
        sourceInstanceId,
        sourceThreadId: input.threadId,
        sourceGeneration: sourceRec!.generation,
        targetEnvironmentId: input.detail.targetEnvironmentId,
        targetInstanceId,
        targetThreadId: input.detail.targetThreadId,
        targetGeneration,
        targetPort: input.detail.targetPort,
        localPort: null,
        pairingIdentity,
        desiredState: "pending",
        revision: 1,
        approvedAt,
        expiresAt,
        approvedTtlMs: ttlChecked.ttlMs,
        peerAckRevision: null,
        peerNotificationPending: false,
        revokedAt: null,
        revocationReason: null,
        updatedAt: approvedAt,
      };

      return {
        requestId: input.requestId,
        threadId: input.threadId,
        answer: input.answer,
        grantRow,
        denialWindowCutoffIso,
      } satisfies ContainerReconciler.PreparedConnectionApproval;
    });

  const commitConnectionApproval: ContainerReconciler.ConnectionApprovalHandler["commit"] =
    Effect.fn("ContainerConnections.commitConnectionApproval")(function* (prepared) {
      if (prepared.grantRow === null || prepared.denialWindowCutoffIso === null) {
        return { grantId: null };
      }
      const c2cStore = requireC2CStore();
      if (c2cStore === null) {
        return yield* new ContainerOperationError({
          operation: "approveConnection",
          detail: "ContainerStore does not support C2C grant persistence.",
        });
      }
      const inserted = yield* c2cStore.insertC2CGrant({
        row: prepared.grantRow,
        denialWindowCutoffIso: prepared.denialWindowCutoffIso,
      });
      if (inserted.status === "capacity_exceeded") {
        return yield* new ContainerOperationError({
          operation: "approveConnection",
          detail: "Connection grant capacity reached while retaining active denial evidence.",
        });
      }
      if (inserted.status === "conflict" || inserted.status === "terminal") {
        return yield* new ContainerConfinementError({
          code: "connection_conflict",
          reason: `Could not persist approved connection grant ${prepared.grantRow.id} (${inserted.status}).`,
        });
      }
      const persistedRow = inserted.status === "inserted" ? inserted.row : inserted.existing;
      boundMapSet(
        grantIdByRequest,
        prepared.requestId,
        persistedRow.id,
        MAX_PENDING_REQUEST_METADATA,
      );
      return { grantId: persistedRow.id };
    });

  const compensateConnectionApproval: ContainerReconciler.ConnectionApprovalHandler["compensate"] =
    Effect.fn("ContainerConnections.compensateConnectionApproval")(function* (input) {
      grantIdByRequest.delete(input.requestId);
      yield* retireGrantLocally({
        grantId: input.grantId,
        reason: "approval_settlement_failed",
        notifyPeer: true,
      }).pipe(Effect.ignoreCause);
    });

  const onSettledConnectionApproval: NonNullable<
    ContainerReconciler.ConnectionApprovalHandler["onSettled"]
  > = Effect.fn("ContainerConnections.onSettledConnectionApproval")(function* () {
    yield* wakeReconcile();
    yield* wakeExpiry();
  });

  if (reconciler.registerConnectionApprovalHandler !== undefined) {
    const unregisterApproval = reconciler.registerConnectionApprovalHandler({
      prepare: prepareConnectionApproval,
      commit: commitConnectionApproval,
      compensate: compensateConnectionApproval,
      onSettled: onSettledConnectionApproval,
    });
    yield* Effect.addFinalizer(() => Effect.sync(unregisterApproval));
  }

  const requestConnection: ContainerConnections["Service"]["requestConnection"] = Effect.fn(
    "ContainerConnections.requestConnection",
  )(function* (input, options) {
    const existingCommand = commandResultById.get(input.commandId);
    if (existingCommand !== undefined) {
      return existingCommand;
    }
    const c2cStore = requireC2CStore();
    if (c2cStore === null) {
      return yield* new ContainerOperationError({
        operation: "requestConnection",
        detail: "ContainerStore does not support C2C connections.",
      });
    }

    // 1. Cheap local validation (port ceiling, reserved ports, lease ceiling — never clamp!).
    const portErr = validateC2CPort(input.targetPort);
    if (portErr !== null) return yield* portErr;
    const ttlChecked = validateC2CTtlMs(input.ttlMs);
    if (!ttlChecked.ok) return yield* ttlChecked.error;

    // 2. Authoritative source resolution (rejects archived, deleted, tainted, and non-container threads).
    const sourceRec = yield* store.get(input.sourceThreadId);
    if (!isEligibleEndpointRecord(sourceRec)) {
      return yield* new ContainerConfinementError({
        code: "container_source_unsupported",
        reason: `Source thread ${input.sourceThreadId} is not an active confined container thread.`,
      });
    }

    const targetEnvId = input.targetEnvironmentId ?? localEnvironmentId;
    const isLocal = targetEnvId === localEnvironmentId;
    const localInstanceId = yield* resolveLocalInstanceId();

    let targetGeneration = 0;
    let targetInstanceId = localInstanceId;
    let pairingIdentity: string | null = null;
    let targetEnvLabel: string | undefined;
    let targetThreadTitle: string | undefined;

    if (isLocal) {
      if (input.targetThreadId === input.sourceThreadId) {
        return yield* new ContainerConfinementError({
          code: "connection_conflict",
          reason: "A container thread cannot create a C2C connection to itself.",
        });
      }
      const targetRec = yield* store.get(input.targetThreadId);
      if (!isEligibleEndpointRecord(targetRec)) {
        return yield* new ContainerConfinementError({
          code: "container_source_unsupported",
          reason: `Target thread ${input.targetThreadId} is not an active confined container thread.`,
        });
      }
      targetGeneration = targetRec!.generation;
      if (Option.isSome(projectionStore)) {
        const thread = yield* projectionStore.value
          .findThread(input.targetThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        if (thread !== null) targetThreadTitle = thread.title;
      }
    } else {
      const resolvedPeer = yield* resolvePeerTarget(targetEnvId);
      targetInstanceId = resolvedPeer.targetInstanceId;
      pairingIdentity = resolvedPeer.pairingIdentity;
      targetEnvLabel = resolvedPeer.label;
    }

    // 3. Duplicate active/pending connection returns existing grant without creating a duplicate listener.
    const now = yield* DateTime.now;
    const nowStr = DateTime.formatIso(now);
    if (c2cStore.findActiveC2CGrantByTuple !== undefined) {
      const existingTuple = yield* c2cStore.findActiveC2CGrantByTuple({
        direction: isLocal ? "local" : "outbound",
        sourceEnvironmentId: localEnvironmentId,
        sourceThreadId: input.sourceThreadId,
        sourceGeneration: sourceRec!.generation,
        targetEnvironmentId: targetEnvId,
        targetThreadId: input.targetThreadId,
        targetGeneration,
        targetPort: input.targetPort,
        nowIso: nowStr,
      });
      if (existingTuple !== null) {
        const result: ContainerConnectionRequestResult = {
          commandId: input.commandId,
          status: existingTuple.desiredState === "active" ? "active" : "pending",
          connection: toWireConnection(existingTuple),
        };
        boundMapSet(commandResultById, input.commandId, result, MAX_PENDING_REQUEST_METADATA);
        return result;
      }
    }

    // 4. Present server-owned `"connection"` timeline approval through ContainerApprovals.
    if (Option.isNone(approvals) || approvals.value.requestConnection === undefined) {
      return yield* new ContainerOperationError({
        operation: "requestConnection",
        detail: "ContainerApprovals is unavailable to authorize container connections.",
      });
    }
    const expiresAt = DateTime.formatIso(
      DateTime.addDuration(now, Duration.millis(ttlChecked.ttlMs)),
    );
    const targetKey = `${isLocal ? "local" : targetEnvId}:${input.targetThreadId}:${input.targetPort}`;
    const metaKey = approvalMetaKey(input.sourceThreadId, targetKey);
    const detail: Extract<ContainerApprovalDetail, { readonly _tag: "connection" }> = {
      _tag: "connection",
      direction: isLocal ? "local" : "outbound",
      targetEnvironmentId: targetEnvId,
      ...(targetEnvLabel === undefined ? {} : { targetEnvironmentLabel: targetEnvLabel }),
      targetThreadId: input.targetThreadId,
      ...(targetThreadTitle === undefined ? {} : { targetThreadTitle }),
      targetPort: input.targetPort,
      ttlMs: ttlChecked.ttlMs,
      expiresAt,
      answers: ["allowThread", "decline"],
    };

    // Register metadata BEFORE awaiting requestConnection so an approval answered during wait:true
    // immediately finds the resolved peer metadata with zero race.
    boundMapSet(
      pendingApprovalMetaByTarget,
      metaKey,
      {
        commandId: input.commandId,
        sourceThreadId: input.sourceThreadId,
        targetEnvironmentId: targetEnvId,
        targetThreadId: input.targetThreadId,
        targetPort: input.targetPort,
        ttlMs: ttlChecked.ttlMs,
        direction: isLocal ? "local" : "outbound",
        pairingIdentity,
        targetInstanceId,
      },
      MAX_PENDING_REQUEST_METADATA,
    );

    const approvalOutcome = yield* approvals.value
      .requestConnection({
        threadId: input.sourceThreadId,
        target: targetKey,
        detail,
        prompt: `Allow this container to connect to ${targetThreadTitle ?? input.targetThreadId} on port ${input.targetPort}?`,
        reason:
          input.reason?.trim() ||
          `Connect container ${input.sourceThreadId} to ${input.targetThreadId}:${input.targetPort}`,
        wait: options?.waitForApproval === true,
      })
      .pipe(
        Effect.onError(() =>
          Effect.sync(() => {
            pendingApprovalMetaByTarget.delete(metaKey);
          }),
        ),
      );

    if (approvalOutcome.status !== "pending") {
      pendingApprovalMetaByTarget.delete(metaKey);
    }

    if (approvalOutcome.status === "refused") {
      return {
        commandId: input.commandId,
        status: "refused",
        message: approvalOutcome.message,
      } satisfies ContainerConnectionRequestResult;
    }
    if (approvalOutcome.status === "declined") {
      return {
        commandId: input.commandId,
        status: "declined",
        requestId: approvalOutcome.requestId,
        message: approvalOutcome.message,
      } satisfies ContainerConnectionRequestResult;
    }

    if (approvalOutcome.status === "approved") {
      const grantId = grantIdByRequest.get(approvalOutcome.requestId);
      const grantedRow = grantId ? yield* c2cStore.getC2CGrant(grantId) : null;
      const result: ContainerConnectionRequestResult = {
        commandId: input.commandId,
        status: grantedRow?.desiredState === "active" ? "active" : "pending",
        requestId: approvalOutcome.requestId,
        ...(grantedRow === null ? {} : { connection: toWireConnection(grantedRow) }),
      };
      boundMapSet(commandResultById, input.commandId, result, MAX_PENDING_REQUEST_METADATA);
      return result;
    }

    const result: ContainerConnectionRequestResult = {
      commandId: input.commandId,
      status: "pending_approval",
      requestId: approvalOutcome.requestId,
    };
    boundMapSet(commandResultById, input.commandId, result, MAX_PENDING_REQUEST_METADATA);
    return result;
  });

  const renewConnection: ContainerConnections["Service"]["renewConnection"] = Effect.fn(
    "ContainerConnections.renewConnection",
  )(function* (input) {
    const existingResult = mutationResultByCommandId.get(input.commandId);
    if (existingResult !== undefined) {
      return existingResult;
    }
    const c2cStore = requireC2CStore();
    if (c2cStore === null) {
      return yield* new ContainerOperationError({
        operation: "renewConnection",
        detail: "ContainerStore does not support C2C connections.",
      });
    }
    const ttlChecked = validateC2CTtlMs(input.ttlMs);
    if (!ttlChecked.ok) return yield* ttlChecked.error;

    const current = yield* c2cStore.getC2CGrant(input.grantId);
    if (current === null) {
      return yield* new ContainerOperationError({
        operation: "renewConnection",
        detail: `Connection grant ${input.grantId} was not found.`,
      });
    }
    if (current.direction === "inbound") {
      return yield* new ContainerConfinementError({
        code: "connection_conflict",
        reason: "Inbound container connections must be renewed from the source machine.",
      });
    }
    if (current.desiredState === "revoked" || current.desiredState === "expired") {
      if (current.desiredState === "expired") {
        yield* teardownLocalRuntimeForGrant(current);
      }
      return yield* new ContainerConfinementError({
        code: current.desiredState === "expired" ? "connection_expired" : "connection_revoked",
        reason: `Connection grant ${input.grantId} is ${current.desiredState} and cannot be renewed.`,
      });
    }

    const now = yield* DateTime.now;
    const nowStr = DateTime.formatIso(now);
    const nextExpiresAt = DateTime.addDuration(now, Duration.millis(ttlChecked.ttlMs));
    const nextExpiresAtMs = DateTime.toEpochMillis(nextExpiresAt);
    const currentExpiresAtMs = Date.parse(current.expiresAt);
    if (!Number.isNaN(currentExpiresAtMs) && nextExpiresAtMs <= currentExpiresAtMs) {
      return yield* new ContainerConfinementError({
        code: "connection_conflict",
        reason: "Renewal must extend the connection grant beyond its current expiry.",
      });
    }
    const expiresAt = DateTime.formatIso(nextExpiresAt);

    const renewed = yield* c2cStore.renewC2CGrant({
      id: input.grantId,
      expiresAt,
      approvedTtlMs: ttlChecked.ttlMs,
      updatedAt: nowStr,
    });
    if (renewed.status === "not_found") {
      return yield* new ContainerOperationError({
        operation: "renewConnection",
        detail: `Connection grant ${input.grantId} was not found.`,
      });
    }
    if (renewed.status === "terminal") {
      if (renewed.row.desiredState === "expired") {
        yield* teardownLocalRuntimeForGrant(renewed.row);
      }
      return yield* new ContainerConfinementError({
        code: renewed.row.desiredState === "expired" ? "connection_expired" : "connection_revoked",
        reason: `Connection grant ${input.grantId} is ${renewed.row.desiredState} and cannot be renewed.`,
      });
    }
    if (renewed.status === "stale") {
      return yield* new ContainerConfinementError({
        code: "connection_conflict",
        reason: `Connection grant ${input.grantId} revision changed concurrently.`,
      });
    }

    yield* notifyThreadsConnectionsChanged(renewed.row);
    yield* wakeReconcile();
    yield* wakeExpiry();
    const result: ContainerConnectionMutationResult = {
      commandId: input.commandId,
      connection: toWireConnection(renewed.row),
    };
    boundMapSet(mutationResultByCommandId, input.commandId, result, MAX_PENDING_REQUEST_METADATA);
    return result;
  });

  const revokeConnection: ContainerConnections["Service"]["revokeConnection"] = Effect.fn(
    "ContainerConnections.revokeConnection",
  )(function* (input) {
    const existingResult = mutationResultByCommandId.get(input.commandId);
    if (existingResult !== undefined) {
      return existingResult;
    }
    const row = yield* retireGrantLocally({
      grantId: input.grantId,
      reason: input.reason?.trim() || "user_revoked",
      notifyPeer: true,
    });
    if (row === null) {
      return yield* new ContainerOperationError({
        operation: "revokeConnection",
        detail: `Connection grant ${input.grantId} was not found.`,
      });
    }
    const result: ContainerConnectionMutationResult = {
      commandId: input.commandId,
      connection: toWireConnection(row),
    };
    boundMapSet(mutationResultByCommandId, input.commandId, result, MAX_PENDING_REQUEST_METADATA);
    return result;
  });

  const listConnections: ContainerConnections["Service"]["listConnections"] = Effect.fn(
    "ContainerConnections.listConnections",
  )(function* (input) {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return { connections: [] };
    const rows = yield* c2cStore.listC2CGrants({
      threadId: input?.threadId,
      includeTerminal: input?.includeTerminal,
    });
    return {
      connections: rows.map(toWireConnection),
    } satisfies ContainerListConnectionsResult;
  });

  const getConnection: ContainerConnections["Service"]["getConnection"] = Effect.fn(
    "ContainerConnections.getConnection",
  )(function* (grantId) {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) return null;
    const row = yield* c2cStore.getC2CGrant(grantId);
    return row === null ? null : toWireConnection(row);
  });

  const getRequestOutcome: ContainerConnections["Service"]["getRequestOutcome"] = Effect.fn(
    "ContainerConnections.getRequestOutcome",
  )(function* (input) {
    const approval = yield* store.getApproval(input.requestId);
    if (
      approval === null ||
      approval.threadId !== input.threadId ||
      approval.kind !== "connection"
    ) {
      return { status: "not_found", requestId: input.requestId };
    }
    if (approval.status === "pending") {
      return { status: "pending_approval", requestId: input.requestId };
    }
    if (
      approval.status === "declined" ||
      approval.status === "cancelled" ||
      approval.status === "expired"
    ) {
      return { status: approval.status, requestId: input.requestId };
    }
    const grantId = grantIdByRequest.get(input.requestId);
    if (grantId !== undefined) {
      const conn = yield* getConnection(grantId);
      if (conn !== null && conn.sourceThreadId === input.threadId && conn.direction !== "inbound") {
        return { status: "approved", requestId: input.requestId, connection: conn };
      }
    }
    const c2cStore = requireC2CStore();
    if (c2cStore !== null) {
      const rows = yield* c2cStore.listC2CGrants({
        threadId: input.threadId,
        includeTerminal: true,
      });
      const matched = rows.find((row) => {
        if (row.sourceThreadId !== input.threadId || row.direction === "inbound") return false;
        if (row.approvedAt < approval.createdAt) return false;
        const key = `${row.direction === "local" ? "local" : row.targetEnvironmentId}:${row.targetThreadId}:${row.targetPort}`;
        return key === approval.target;
      });
      if (matched !== undefined) {
        return {
          status: "approved",
          requestId: input.requestId,
          connection: toWireConnection(matched),
        };
      }
    }
    return { status: "not_found", requestId: input.requestId };
  });

  const handleInboundPeerRpc: ContainerConnections["Service"]["handleInboundPeerRpc"] = Effect.fn(
    "ContainerConnections.handleInboundPeerRpc",
  )(function* ({ caller, request }) {
    const c2cStore = requireC2CStore();
    if (c2cStore === null) {
      return { ok: false, status: "unavailable", reason: "C2C store unavailable." };
    }

    if (request.op === "revoke") {
      const handleExistingRevoke = Effect.fnUntraced(function* (
        row: ContainerStore.ContainerC2CGrantRow,
      ): Effect.fn.Return<ContainerC2CPeerResponse> {
        if (row.direction === "local") {
          return {
            ok: false,
            status: "rejected",
            reason: "Remote peer cannot revoke a same-machine local connection grant.",
          };
        }
        if (
          row.pairingIdentity !== null &&
          row.pairingIdentity !== caller.pairingIdentity &&
          row.sourceInstanceId !== caller.sourceInstanceId &&
          row.targetInstanceId !== caller.sourceInstanceId
        ) {
          return {
            ok: false,
            status: "rejected",
            reason: "Caller does not own this connection grant.",
          };
        }
        yield* retireGrantLocally({
          grantId: request.grantId,
          reason: request.reason || "peer_revoked",
          notifyPeer: false,
        });
        return { ok: true, status: "revoked" };
      });

      const existing = yield* c2cStore.getC2CGrant(request.grantId);
      if (existing !== null) {
        return yield* handleExistingRevoke(existing);
      }

      // Persist a revoked tombstone so a delayed out-of-order `propose` can never activate it.
      const nowDt = yield* DateTime.now;
      const nowStr = DateTime.formatIso(nowDt);
      const targetInstanceId = yield* resolveLocalInstanceId();
      const denialWindowCutoffIso = DateTime.formatIso(
        DateTime.subtractDuration(nowDt, Duration.millis(DENIAL_EVIDENCE_WINDOW_MS)),
      );
      const tomb = yield* c2cStore.insertC2CGrant({
        row: {
          id: request.grantId,
          direction: "inbound",
          sourceEnvironmentId: EnvironmentId.make(caller.sourceInstanceId),
          sourceInstanceId: caller.sourceInstanceId,
          sourceThreadId: ThreadId.make("tombstone"),
          sourceGeneration: 0,
          targetEnvironmentId: localEnvironmentId,
          targetInstanceId,
          targetThreadId: ThreadId.make("tombstone"),
          targetGeneration: 0,
          targetPort: 1,
          localPort: null,
          pairingIdentity: caller.pairingIdentity,
          desiredState: "revoked",
          revision: 1,
          approvedAt: nowStr,
          expiresAt: nowStr,
          approvedTtlMs: 0,
          peerAckRevision: null,
          peerNotificationPending: false,
          revokedAt: nowStr,
          revocationReason: request.reason || "peer_revoked",
          updatedAt: nowStr,
        },
        denialWindowCutoffIso,
      });
      if (tomb.status === "capacity_exceeded") {
        return {
          ok: false,
          status: "unavailable",
          reason: "Target grant denial-evidence capacity reached.",
        };
      }
      if (tomb.status === "conflict" || tomb.status === "duplicate") {
        const raced = yield* c2cStore.getC2CGrant(request.grantId);
        if (raced !== null) {
          return yield* handleExistingRevoke(raced);
        }
      }
      return { ok: true, status: "revoked" };
    }

    if (request.op === "renew") {
      const existing = yield* c2cStore.getC2CGrant(request.grantId);
      if (existing === null) {
        return {
          ok: false,
          status: "revoked",
          reason: "Connection grant does not exist on target.",
        };
      }
      if (existing.direction !== "inbound") {
        return {
          ok: false,
          status: "rejected",
          reason: "Target renewal only applies to inbound connection grants.",
        };
      }
      if (existing.pairingIdentity !== caller.pairingIdentity) {
        return { ok: false, status: "rejected", reason: "Pairing identity mismatch." };
      }
      if (existing.desiredState === "revoked") {
        return { ok: false, status: "revoked", reason: existing.revocationReason ?? "revoked" };
      }
      if (existing.desiredState === "expired") {
        return { ok: false, status: "expired", reason: "Connection grant already expired." };
      }
      if (request.revision < existing.revision) {
        return {
          ok: false,
          status: "conflict",
          reason: `Stale renewal revision ${request.revision} < ${existing.revision}.`,
        };
      }
      const targetRec = yield* store.get(existing.targetThreadId);
      if (
        !isEligibleEndpointRecord(targetRec) ||
        targetRec!.generation !== existing.targetGeneration
      ) {
        yield* retireGrantLocally({
          grantId: existing.id,
          reason: "target_generation_changed",
          notifyPeer: false,
        });
        return { ok: false, status: "revoked", reason: "Target container generation changed." };
      }
      if (request.revision === existing.revision) {
        // Idempotent replay of an already-persisted renewal (e.g. lost ACK).
        const currentTime = yield* nowMs;
        const persistedExpMs = Date.parse(existing.expiresAt);
        const persistedRemainingMs = Number.isNaN(persistedExpMs)
          ? 0
          : computeRemainingLeaseMs({
              receivedTtlMs: existing.approvedTtlMs,
              expiresAtMs: persistedExpMs,
              nowMs: currentTime,
            });
        if (persistedRemainingMs <= 0) {
          yield* expireDueAndTeardown();
          return { ok: false, status: "expired", reason: "Connection grant already expired." };
        }
        const retryNeeded = yield* reconcileSingleGrant(existing.id);
        if (retryNeeded) {
          return {
            ok: false,
            status: "unavailable",
            reason: "Target Mesh container_policy renewal did not complete.",
          };
        }
        yield* wakeExpiry();
        return {
          ok: true,
          status: "renewed",
          revision: existing.revision,
          expiresAt: existing.expiresAt,
          ttlMs: persistedRemainingMs,
        };
      }
      const ttlChecked = validateC2CTtlMs(request.ttlMs);
      if (!ttlChecked.ok) {
        return { ok: false, status: "rejected", reason: ttlChecked.error.reason };
      }
      const currentTime = yield* nowMs;
      const requestedExpMs = Date.parse(request.expiresAt);
      if (Number.isNaN(requestedExpMs)) {
        return { ok: false, status: "rejected", reason: "Invalid expiresAt timestamp." };
      }
      const remainingMs = computeRemainingLeaseMs({
        receivedTtlMs: request.ttlMs,
        expiresAtMs: requestedExpMs,
        nowMs: currentTime,
      });
      if (remainingMs <= 0) {
        return {
          ok: false,
          status: "expired",
          reason: "Renewed lease has nonpositive remaining lifetime.",
        };
      }
      const effectiveExpIso = DateTime.formatIso(DateTime.makeUnsafe(currentTime + remainingMs));
      const renewed = yield* c2cStore.renewC2CGrant({
        id: existing.id,
        expectedRevision: existing.revision,
        nextRevision: request.revision,
        expiresAt: effectiveExpIso,
        approvedTtlMs: remainingMs,
        peerAckRevision: request.revision,
        updatedAt: yield* nowIso,
      });
      if (renewed.status === "terminal") {
        return {
          ok: false,
          status: renewed.row.desiredState === "expired" ? "expired" : "revoked",
          reason:
            renewed.row.desiredState === "expired"
              ? "Connection grant already expired."
              : "Connection grant was revoked concurrently.",
        };
      }
      if (renewed.status !== "renewed") {
        return {
          ok: false,
          status: "conflict",
          reason: "Connection grant renewal revision conflict.",
        };
      }
      const retryNeeded = yield* reconcileSingleGrant(renewed.row.id);
      if (retryNeeded) {
        return {
          ok: false,
          status: "unavailable",
          reason: "Target Mesh container_policy renewal did not complete.",
        };
      }
      yield* wakeExpiry();
      return {
        ok: true,
        status: "renewed",
        revision: renewed.row.revision,
        expiresAt: renewed.row.expiresAt,
        ttlMs: remainingMs,
      };
    }

    // op === "propose": target independently validates port, lease, running container, generation, pairing & policy.
    const portErr = validateC2CPort(request.targetPort);
    if (portErr !== null) {
      return { ok: false, status: "rejected", reason: portErr.reason };
    }
    const ttlChecked = validateC2CTtlMs(request.ttlMs);
    if (!ttlChecked.ok) {
      return { ok: false, status: "rejected", reason: ttlChecked.error.reason };
    }
    const currentTime = yield* nowMs;
    const requestedExpMs = Date.parse(request.expiresAt);
    if (Number.isNaN(requestedExpMs)) {
      return { ok: false, status: "rejected", reason: "Invalid expiresAt timestamp." };
    }
    const remainingMs = computeRemainingLeaseMs({
      receivedTtlMs: request.ttlMs,
      expiresAtMs: requestedExpMs,
      nowMs: currentTime,
    });
    if (remainingMs <= 0) {
      return {
        ok: false,
        status: "expired",
        reason: "Proposed lease has nonpositive remaining lifetime.",
      };
    }

    const existing = yield* c2cStore.getC2CGrant(request.grantId);
    if (existing !== null) {
      if (existing.desiredState === "revoked") {
        return {
          ok: false,
          status: "revoked",
          reason: existing.revocationReason ?? "Grant already revoked.",
        };
      }
      if (existing.desiredState === "expired") {
        return { ok: false, status: "expired", reason: "Grant already expired." };
      }
    }

    const targetRec = yield* store.get(request.targetThreadId);
    if (
      !isEligibleEndpointRecord(targetRec) ||
      targetRec!.desiredState !== "running" ||
      targetRec!.actualState !== "running"
    ) {
      return {
        ok: false,
        status: "rejected",
        reason: `Target container thread ${request.targetThreadId} is not running.`,
      };
    }
    if (
      request.targetGeneration !== undefined &&
      targetRec!.generation !== request.targetGeneration
    ) {
      if (existing !== null) {
        yield* retireGrantLocally({
          grantId: existing.id,
          reason: "target_generation_changed",
          notifyPeer: false,
        });
      }
      return {
        ok: false,
        status: "stale_generation",
        reason: `Target container generation ${targetRec!.generation} does not match expected ${request.targetGeneration}.`,
      };
    }
    if (existing !== null && existing.targetGeneration !== targetRec!.generation) {
      yield* retireGrantLocally({
        grantId: existing.id,
        reason: "target_generation_changed",
        notifyPeer: false,
      });
      return {
        ok: false,
        status: "stale_generation",
        reason: `Target container generation ${targetRec!.generation} changed since original grant ${existing.targetGeneration}.`,
      };
    }

    // Ensure local container_policy session is active BEFORE persisting active target grant.
    const policy = yield* ensurePolicySession();
    if (policy === null) {
      return {
        ok: false,
        status: "unavailable",
        reason: "Target Mesh container_policy session is unavailable.",
      };
    }

    const targetInstanceId = yield* resolveLocalInstanceId();
    const nowDt = yield* DateTime.now;
    const nowStr = DateTime.formatIso(nowDt);
    const effectiveExpIso = DateTime.formatIso(DateTime.makeUnsafe(currentTime + remainingMs));
    const denialWindowCutoffIso = DateTime.formatIso(
      DateTime.subtractDuration(nowDt, Duration.millis(DENIAL_EVIDENCE_WINDOW_MS)),
    );

    const row: ContainerStore.ContainerC2CGrantRow = {
      id: request.grantId,
      direction: "inbound",
      sourceEnvironmentId: request.sourceEnvironmentId,
      sourceInstanceId: caller.sourceInstanceId,
      sourceThreadId: request.sourceThreadId,
      sourceGeneration: request.sourceGeneration,
      targetEnvironmentId: localEnvironmentId,
      targetInstanceId,
      targetThreadId: request.targetThreadId,
      targetGeneration: targetRec!.generation,
      targetPort: request.targetPort,
      localPort: null,
      pairingIdentity: caller.pairingIdentity,
      desiredState: "active",
      revision: request.revision,
      approvedAt: request.approvedAt,
      expiresAt: effectiveExpIso,
      approvedTtlMs: remainingMs,
      peerAckRevision: request.revision,
      peerNotificationPending: false,
      revokedAt: null,
      revocationReason: null,
      updatedAt: nowStr,
    };

    const inserted = yield* c2cStore.insertC2CGrant({
      row,
      denialWindowCutoffIso,
    });
    if (inserted.status === "terminal") {
      return {
        ok: false,
        status: inserted.existing.desiredState === "expired" ? "expired" : "revoked",
        reason: inserted.existing.revocationReason ?? "Grant already retired.",
      };
    }
    if (inserted.status === "conflict") {
      return { ok: false, status: "conflict", reason: "Conflicting grant ID payload." };
    }
    if (inserted.status === "capacity_exceeded") {
      return {
        ok: false,
        status: "unavailable",
        reason: "Target grant denial-evidence capacity reached.",
      };
    }
    const newlyInserted = inserted.status === "inserted";

    // On duplicate reinstall with a higher revision, advance bounded revision & expiry cleanly.
    if (inserted.status === "duplicate" && request.revision > inserted.existing.revision) {
      const advanced = yield* c2cStore.renewC2CGrant({
        id: inserted.existing.id,
        expectedRevision: inserted.existing.revision,
        nextRevision: request.revision,
        expiresAt: effectiveExpIso,
        approvedTtlMs: remainingMs,
        peerAckRevision: request.revision,
        updatedAt: nowStr,
      });
      if (advanced.status === "terminal") {
        return {
          ok: false,
          status: advanced.row.desiredState === "expired" ? "expired" : "revoked",
          reason: advanced.row.revocationReason ?? "Grant already retired.",
        };
      }
    }

    // Install inbound target policy BEFORE returning confirmation (target -> source ordering!).
    yield* reconcileSingleGrant(request.grantId);
    const afterInstall = yield* c2cStore.getC2CGrant(request.grantId);
    if (
      afterInstall === null ||
      afterInstall.desiredState === "revoked" ||
      afterInstall.desiredState === "expired"
    ) {
      return { ok: false, status: "revoked", reason: "Grant retired during target installation." };
    }
    const rt = installedByGrant.get(request.grantId);
    if (rt?.state !== "installed") {
      if (newlyInserted) {
        // Do not leave an unconfirmed initial target grant orphaned in active state.
        yield* retireGrantLocally({
          grantId: request.grantId,
          reason: "target_install_failed",
          notifyPeer: false,
        });
      }
      return {
        ok: false,
        status: "unavailable",
        reason: rt?.error ?? "Target Mesh container_policy installation did not complete.",
      };
    }
    yield* wakeExpiry();
    return {
      ok: true,
      status: "confirmed",
      targetEnvironmentId: localEnvironmentId,
      targetInstanceId,
      targetGeneration: targetRec!.generation,
      revision: afterInstall.revision,
      expiresAt: afterInstall.expiresAt,
      ttlMs: remainingMs,
    };
  });

  const reconcileStartup = Effect.fn("ContainerConnections.reconcileStartup")(function* () {
    if (Option.isSome(meshControl)) {
      const status = yield* meshControl.value.status.pipe(Effect.orElseSucceed(() => null));
      if (status !== null) {
        if (status.instance_id.length > 0) cachedLocalInstanceId = status.instance_id;
        if (isMeshPairingAuthoritative(status)) {
          yield* reconcileActivePairingsFromStatus(status);
        }
      }
    }
    yield* ensurePolicySession().pipe(Effect.ignore);
    yield* runReconcilePass();
  });

  return ContainerConnections.of({
    requestConnection,
    renewConnection,
    revokeConnection,
    listConnections,
    getConnection,
    getRequestOutcome,
    handleInboundPeerRpc,
    handlePairingReplaced,
    reconcileStartup: reconcileStartup(),
    reconcileNow: runReconcilePass(),
    isMeshC2cReady: Effect.sync(() => meshC2cReady),
    isMeshEditorSshReady: Effect.sync(() => meshEditorSshReady),
    editorUnavailable,
    localMeshInstanceId,
    currentEditorPairing,
    requestEditorHelper,
    editorRegister,
    editorRenew,
    editorRevoke,
    editorEvents,
    registerPairingInvalidationListener,
  });
});

export const layer = Layer.effect(ContainerConnections, make);

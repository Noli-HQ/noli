// oxlint-disable effecttsgo/node-builtin-import -- the loopback status request needs node:http with a Unix socket path.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import type { EnvironmentMachineKind } from "@noli/contracts/environment";
import { MachineLook, sameMachineLook } from "@noli/contracts/machineIcons";
import {
  type MeshCommand,
  type MeshRoute,
  type MeshStatus,
  type MeshStatusUpdate,
  MeshError,
  MESH_PROTOCOL_RANGE,
  MeshSessionGrant,
  MeshSessionRefusal,
  MeshSessionRequest,
  MESH_LOOK_PATH,
  MeshUpdateRequest,
  MeshUpdateStatus,
  selectMeshProtocolVersion,
} from "@noli/contracts/mesh";
import { normalizeMeshControlUrl } from "@noli/shared/meshControlUrl";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import packageJson from "../../package.json" with { type: "json" };
import * as ServerMachine from "../environment/ServerEnvironmentMachine.ts";
import * as MeshControl from "./MeshControl.ts";
import * as MeshForward from "./MeshForward.ts";
import { MeshHelperStopped, MeshHelperVersion } from "./MeshHelper.ts";
import * as MeshPresence from "./MeshPresence.ts";
import * as MeshSessions from "./MeshSessions.ts";
import * as MeshSsh from "./MeshSsh.ts";

export const MESH_SESSION_PATH = "/api/mesh/session";
export const MESH_UPDATE_PATH = "/api/mesh/update";
const MESH_RESPONSE_LIMIT_BYTES = 16 * 1024;
const MESH_REQUEST_TIMEOUT = "15 seconds";
const HELPER_RETRY_MIN_MS = 100;
const HELPER_RETRY_MAX_MS = 15_000;

const UNAVAILABLE: MeshStatus = {
  available: false,
  enabled: false,
  state: "unavailable",
  authUrl: null,
  error: null,
  instanceId: "",
  name: "",
  peers: [],
  servers: [],
  controllers: [],
  pairings: [],
};

const toStatus = (
  status: MeshControl.HelperStatus,
  coreVersion: string | null = null,
): MeshStatus => {
  const ipc10 = MeshControl.isHelperIpc10(status);
  const ipc9 = MeshControl.isHelperIpc9(status);
  return {
    available: true,
    enabled: status.enabled,
    state: status.state,
    authUrl: status.auth_url,
    error: status.error,
    instanceId: status.instance_id,
    name: status.name,
    peers: status.peers.map((peer) => ({
      peerId: peer.peer_id,
      instanceId: peer.instance_id,
      name: peer.name,
      online: peer.online,
      paired: peer.paired,
      ...(peer.transports === undefined ? {} : { transports: peer.transports }),
    })),
    servers: status.servers.map((server) => ({
      instanceId: server.instance_id,
      peerId: server.peer_id,
      name: server.name,
    })),
    controllers: status.controllers.map((controller) => ({
      controllerId: controller.controller_id,
      name: controller.name,
      createdMs: controller.created_ms,
      role: controller.role,
    })),
    pairings: status.pairings.map((pairing) => ({
      requestId: pairing.request_id,
      peerId: pairing.peer_id,
      instanceId: pairing.instance_id,
      name: pairing.name,
      direction: pairing.direction,
      code: pairing.code,
      state: pairing.state,
      expiresMs: pairing.expires_ms,
      error: pairing.error,
    })),
    ipcVersion: ipc10 ? 10 : ipc9 ? 9 : 8,
    ...(coreVersion === null ? {} : { coreVersion }),
    ...(status.tailscale === undefined
      ? {}
      : {
          tailscale: {
            enabled: status.tailscale.enabled,
            state: status.tailscale.state,
            controlUrl: status.tailscale.control_url ?? "",
            ...(status.tailscale.tailnet ? { tailnet: status.tailscale.tailnet } : {}),
            authUrl: status.tailscale.auth_url,
            error: status.tailscale.error,
          },
        }),
    ...(status.lan === undefined
      ? {}
      : {
          lan: {
            enabled: status.lan.enabled,
            state: status.lan.state,
            ...(status.lan.port ? { port: status.lan.port } : {}),
            pairingWindowUntilMs: status.lan.pairing_window_until ?? null,
            currentNetworks: (status.lan.current_networks ?? []).map((network) => ({
              id: network.id,
              ifaceName: network.iface_name,
              subnet: network.subnet,
              gatewayIp: network.gateway_ip,
              ...(network.win_category ? { winCategory: network.win_category } : {}),
              ...(network.virtual_router ? { virtualRouter: true } : {}),
              trusted: network.trusted,
              eligible: network.eligible,
            })),
            trustedNetworks: (status.lan.trusted_networks ?? []).map((network) => ({
              id: network.id,
              label: network.label,
              subnet: network.subnet,
              addedMs: network.added_ms,
              ...(network.virtual_router ? { virtualRouter: true } : {}),
            })),
            error: status.lan.error,
          },
        }),
  };
};

const decodeSessionGrant = Schema.decodeUnknownEffect(Schema.fromJsonString(MeshSessionGrant));
const decodeSessionRefusal = Schema.decodeUnknownEffect(Schema.fromJsonString(MeshSessionRefusal));
const encodeUpdateRequest = Schema.encodeSync(Schema.fromJsonString(MeshUpdateRequest));
const decodeUpdateStatus = Schema.decodeUnknownEffect(Schema.fromJsonString(MeshUpdateStatus));
const encodeLook = Schema.encodeSync(Schema.fromJsonString(MachineLook));
const encodeSessionRequest = Schema.encodeSync(Schema.fromJsonString(MeshSessionRequest));
// What this build speaks, and the icon this machine shows, sent to every paired server it opens a session on.
const sessionRequestBody = (machine: EnvironmentMachineKind | undefined) =>
  encodeSessionRequest({
    protocol: MESH_PROTOCOL_RANGE,
    clientVersion: packageJson.version,
    clientKind: "desktop",
    ...(machine === undefined ? {} : { machine }),
  });

/**
 * One request to a paired server over a dialled stream. The stream itself is the credential:
 * the server's helper verified this device's pinned key before bridging it.
 */
const meshRequest = (
  socket: NodeNet.Socket,
  method: "GET" | "POST",
  path: string,
  body?: string,
  limitBytes = MESH_RESPONSE_LIMIT_BYTES,
) =>
  Effect.callback<{ readonly status: number; readonly body: string }, MeshError>((resume) => {
    const request = NodeHttp.request(
      {
        createConnection: () => socket,
        method,
        path,
        headers: {
          host: "mesh.invalid",
          "content-length": String(Buffer.byteLength(body ?? "")),
          ...(body === undefined ? {} : { "content-type": "application/json" }),
          connection: "close",
        },
      },
      (response) => {
        let body = "";
        let bytes = 0;
        response.setEncoding("utf8");
        response.on("data", (chunk: string) => {
          body += chunk;
          bytes += Buffer.byteLength(chunk);
          if (bytes > limitBytes) request.destroy();
        });
        response.once("end", () =>
          resume(Effect.succeed({ status: response.statusCode ?? 0, body })),
        );
      },
    );
    request.once("error", () =>
      resume(
        Effect.fail(
          new MeshError({
            reason: "protocol",
            detail: "The paired server closed the Mesh stream.",
          }),
        ),
      ),
    );
    request.end(body);
    // The dial hands the socket over paused.
    socket.resume();
    return Effect.sync(() => {
      request.destroy();
      socket.destroy();
    });
  });

export interface MeshRequestLimits {
  readonly responseBytes: number;
  readonly timeout: Duration.Input;
}

/** Friends-relevant Tailscale fields projected from `HelperStatus` for lossless transition tracking. */
export interface FriendHelperSlice {
  readonly ipc9: boolean;
  readonly enabled: boolean;
  readonly state: string;
  readonly controlUrl: string;
  readonly auth_url: string | null;
  readonly friends: MeshControl.HelperStatus["friends"];
}

export const projectFriendsSlice = (
  helper: MeshControl.HelperStatus | null,
): FriendHelperSlice | null => {
  if (helper === null) return null;
  if (MeshControl.isHelperIpc9(helper)) {
    const ts = helper.tailscale;
    return {
      ipc9: true,
      enabled: helper.enabled && (ts?.enabled ?? false),
      state: ts?.state ?? "disabled",
      controlUrl: ts?.control_url ?? "",
      auth_url: ts?.auth_url ?? null,
      friends: helper.friends,
    };
  }
  return {
    ipc9: false,
    enabled: helper.enabled,
    state: helper.state,
    controlUrl: "",
    auth_url: helper.auth_url,
    friends: helper.friends,
  };
};

export interface FriendsHelperUpdate {
  readonly helper: MeshControl.HelperStatus | null;
  /** Monotonic pre-buffer counter incremented on every Friends-slice change. */
  readonly friendsSeq: number;
}

export class Mesh extends Context.Service<
  Mesh,
  {
    /** Never fails: a missing helper is a status, because local work does not depend on it. */
    readonly status: Effect.Effect<MeshStatus>;
    readonly run: (command: MeshCommand) => Effect.Effect<MeshStatus, MeshError>;
    /**
     * A loopback route to a paired server and the session that server keeps for this device, or
     * which side must update when the two share no protocol version. `shown` is how this machine
     * shows itself, so the server shows the same.
     */
    readonly openRoute: (
      instanceId: string,
      shown?: ServerMachine.ShownMachine | null,
    ) => Effect.Effect<MeshRoute, MeshError>;
    /** Sends this machine's look, in the background, to each server whose route is open and takes one. */
    readonly announceLook: (look: MachineLook) => Effect.Effect<void>;
    /** Whether a paired server can update itself, and how its update is going. */
    readonly updateStatus: (
      instanceId: string,
      /** Have it look for a release now, and answer without waiting for that. */
      check?: boolean,
    ) => Effect.Effect<MeshUpdateStatus, MeshError>;
    /** Tells a paired server to update itself; answers once its update has started. */
    readonly requestUpdate: (
      instanceId: string,
      release?: string,
    ) => Effect.Effect<MeshUpdateStatus, MeshError>;
    /**
     * The status now, then each change the helper reports. The helper is followed by one
     * shared persistent stream (falling back to long polls for older helpers), and only while
     * something consumes this or `waitStatus`.
     */
    readonly statusChanges: Stream.Stream<MeshStatus>;
    readonly helperChanges: Stream.Stream<MeshControl.HelperStatus | null>;
    /** Like `helperChanges`, carrying a pre-buffer Friends transition counter. */
    readonly friendsHelperChanges: Stream.Stream<FriendsHelperUpdate>;
    /** The status once its sequence differs from `afterSeq`, or the same one after 25 s. */
    readonly waitStatus: (afterSeq: number) => Effect.Effect<MeshStatusUpdate>;
    /** One POST to a paired server's ingress API, with its own response and time bounds. */
    readonly post: (
      instanceId: string,
      path: string,
      body: string,
      limits: MeshRequestLimits,
      lane?: MeshControl.DialLane,
    ) => Effect.Effect<{ readonly status: number; readonly body: string }, MeshError>;
  }
>()("noli/mesh/Mesh") {}

const make = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const control = yield* MeshControl.MeshControl;
  const forward = yield* MeshForward.MeshForward;
  const sessions = yield* MeshSessions.MeshSessions;
  const ssh = yield* MeshSsh.MeshSsh;
  const presence = yield* MeshPresence.MeshPresence;
  const version = yield* MeshHelperVersion;
  const unavailable = Effect.map(Ref.get(yield* MeshHelperStopped), (error): MeshStatus =>
    error === null ? UNAVAILABLE : { ...UNAVAILABLE, error },
  );

  const status = Effect.zipWith(control.status, SubscriptionRef.get(version), toStatus).pipe(
    Effect.catch(() => unavailable),
  );

  interface LatestEntry {
    readonly seq: number;
    readonly generation: number;
    readonly status: MeshStatus;
    readonly helper: MeshControl.HelperStatus | null;
    readonly friendsSeq: number;
  }

  const toStatusUpdate = (entry: LatestEntry): MeshStatusUpdate => ({
    seq: entry.seq,
    status: entry.status,
    generation: entry.generation,
  });

  // Server-monotonic publication sequence and outage/restart generation stay decoupled from the
  // helper's raw `eventSeq` so restarts never collide with a client's `afterSeq` cursor.
  let publishedSeq = 0;
  let helperGeneration = 1;
  let lastHelperSeq = 0;
  let lastReported: MeshControl.HelperStatus | null = null;
  let helperDisconnected = false;
  let useStatusWaitFallback = false;
  let protocolReconnects = 0;
  let lastObservedFriendsSlice: FriendHelperSlice | null = null;
  let friendsTransitionSeq = 0;
  const noteFriendsFrame = (helper: MeshControl.HelperStatus | null) => {
    const slice = projectFriendsSlice(helper);
    if (!Equal.equals(slice, lastObservedFriendsSlice)) {
      lastObservedFriendsSlice = slice;
      friendsTransitionSeq += 1;
    }
  };
  const latest = yield* SubscriptionRef.make<LatestEntry | null>(null);
  // Serializes pure in-memory commits to `latest` and `publishedSeq` across `publish`,
  // `publishUnavailable`, and live `MeshHelperVersion` updates.
  const latestLock = yield* Semaphore.make(1);
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  // A pairing the host revoked or this device forgot elsewhere leaves with its SSH alias.
  let pairedServers: string | undefined;
  // Approving offers sharing only to a requester this machine found on the tailnet. A request
  // from one it has not looked for is published after looking, so the offer never changes on
  // screen and nobody has to run discovery before a machine asks.
  let lookedFor: ReadonlySet<string> = new Set();
  const withRequestersFound = (helper: MeshControl.HelperStatus) =>
    Effect.suspend(() => {
      const unfound = helper.pairings
        .filter(
          (pairing) =>
            pairing.direction === "incoming" &&
            pairing.state === "pending" &&
            !helper.peers.some((peer) => peer.instance_id === pairing.instance_id),
        )
        .map((pairing) => pairing.request_id);
      const fresh = unfound.some((requestId) => !lookedFor.has(requestId));
      lookedFor = new Set(unfound);
      return fresh
        ? control.statusAfter({ op: "discover" }).pipe(Effect.orElseSucceed(() => helper))
        : Effect.succeed(helper);
    });
  const publishUnavailable = unavailable.pipe(
    Effect.flatMap((next) =>
      latestLock.withPermit(
        Effect.uninterruptible(
          Effect.gen(function* () {
            const current = yield* SubscriptionRef.get(latest);
            if (!helperDisconnected) {
              helperDisconnected = true;
              lastHelperSeq = 0;
              lastReported = null;
              if (current !== null) helperGeneration += 1;
            }
            noteFriendsFrame(null);
            const friendsSeq = friendsTransitionSeq;
            if (
              current !== null &&
              !current.status.available &&
              current.status.error === next.error &&
              current.friendsSeq === friendsSeq
            ) {
              return;
            }
            publishedSeq += 1;
            yield* SubscriptionRef.set(latest, {
              seq: publishedSeq,
              generation: helperGeneration,
              status: next,
              helper: null,
              friendsSeq,
            });
          }),
        ),
      ),
    ),
  );
  const publish = Effect.fnUntraced(function* (
    rawSeq: number,
    reported: MeshControl.HelperStatus,
    isStale: () => boolean,
  ) {
    const current = yield* SubscriptionRef.get(latest);
    const initialCoreVersion = yield* SubscriptionRef.get(version);
    const restarted = helperDisconnected || (lastHelperSeq > 0 && rawSeq < lastHelperSeq);
    // Planned stopFollowing -> startFollowing reconnects return the unchanged initial snapshot;
    // suppressing it avoids waking sole-follower `waitStatus` callers in a tight loop.
    if (
      !restarted &&
      current !== null &&
      current.status.available &&
      rawSeq === lastHelperSeq &&
      lastReported !== null &&
      Equal.equals(reported, lastReported) &&
      current.status.coreVersion === (initialCoreVersion ?? undefined) &&
      current.friendsSeq === friendsTransitionSeq
    ) {
      return;
    }
    const helper = yield* withRequestersFound(reported);
    if (isStale()) return;
    const servers = helper.servers
      .map((server) => server.instance_id)
      .toSorted()
      .join(",");
    if (servers !== pairedServers) {
      pairedServers = servers;
      runFork(ssh.prune);
    }
    yield* presence.discovered(toStatus(helper), false);
    yield* latestLock.withPermit(
      Effect.uninterruptible(
        Effect.gen(function* () {
          if (isStale()) return;
          const next = toStatus(helper, yield* SubscriptionRef.get(version));
          const wasRollback = !helperDisconnected && lastHelperSeq > 0 && rawSeq < lastHelperSeq;
          if (wasRollback) {
            helperGeneration += 1;
            noteFriendsFrame(null);
            noteFriendsFrame(helper);
          } else if (helper !== reported) {
            noteFriendsFrame(helper);
          }
          helperDisconnected = false;
          lastHelperSeq = rawSeq;
          lastReported = reported;
          publishedSeq += 1;
          yield* SubscriptionRef.set(latest, {
            seq: publishedSeq,
            generation: helperGeneration,
            status: next,
            helper,
            friendsSeq: friendsTransitionSeq,
          });
        }),
      ),
    );
  });
  // The helper is usually still starting when the first follower asks, so the first retry is
  // soon. Kept outside `follow` so a follower that stops and starts again keeps the backoff.
  let helperRetryMs = HELPER_RETRY_MIN_MS;
  const sleepRetry = Effect.suspend(() => {
    const delayMs = helperRetryMs;
    helperRetryMs = Math.min(helperRetryMs * 2, HELPER_RETRY_MAX_MS);
    return Effect.sleep(delayMs);
  });
  const follow = Effect.scoped(
    Effect.gen(function* () {
      yield* SubscriptionRef.changes(version).pipe(
        Stream.runForEach(() =>
          latestLock.withPermit(
            Effect.uninterruptible(
              Effect.gen(function* () {
                const current = yield* SubscriptionRef.get(latest);
                const coreVersion = yield* SubscriptionRef.get(version);
                if (
                  current === null ||
                  !current.status.available ||
                  current.status.coreVersion === (coreVersion ?? undefined)
                ) {
                  return;
                }
                publishedSeq += 1;
                const nextStatus: MeshStatus =
                  coreVersion === null
                    ? (({ coreVersion: _omitted, ...rest }) => rest)(current.status)
                    : { ...current.status, coreVersion };
                yield* SubscriptionRef.set(latest, {
                  ...current,
                  seq: publishedSeq,
                  status: nextStatus,
                });
              }),
            ),
          ),
        ),
        Effect.forkScoped,
      );
      while (true) {
        if (useStatusWaitFallback) {
          yield* control.statusWait(lastHelperSeq, MeshControl.MAX_STATUS_WAIT_MS).pipe(
            Effect.matchEffect({
              onSuccess: Effect.fnUntraced(function* (answer) {
                helperRetryMs = HELPER_RETRY_MIN_MS;
                protocolReconnects = 0;
                if (answer.status === null) return;
                noteFriendsFrame(answer.status);
                yield* publish(answer.seq, answer.status, () => false);
              }),
              onFailure: () =>
                Effect.sync(() => {
                  useStatusWaitFallback = false;
                  protocolReconnects = 0;
                }).pipe(Effect.andThen(publishUnavailable), Effect.andThen(sleepRetry)),
            }),
          );
          continue;
        }
        let latestStreamSeq = 0;
        let framesInStream = 0;
        let deliveredInStream = 0;
        const result = yield* control
          .statusStream({
            onFrame: (update) => {
              latestStreamSeq = update.seq;
              framesInStream += 1;
              noteFriendsFrame(update.status);
            },
          })
          .pipe(
            Stream.runForEach((update) =>
              Effect.gen(function* () {
                deliveredInStream += 1;
                if (Math.max(framesInStream, deliveredInStream) >= 2) {
                  protocolReconnects = 0;
                  helperRetryMs = HELPER_RETRY_MIN_MS;
                } else if (protocolReconnects === 0) {
                  helperRetryMs = HELPER_RETRY_MIN_MS;
                }
                yield* publish(update.seq, update.status, () => latestStreamSeq > update.seq);
              }),
            ),
            Effect.result,
          );
        latestStreamSeq = 0;
        if (result._tag === "Failure") {
          if (MeshControl.isUnknownControlOperation(result.failure)) {
            useStatusWaitFallback = true;
            protocolReconnects = 0;
            continue;
          }
          if (result.failure._tag === "MeshHelperProtocolError") {
            if (protocolReconnects === 0) {
              protocolReconnects = 1;
              noteFriendsFrame(null);
              continue;
            }
            // Persistent protocol failure across reconnects: publish outage and keep the retry
            // budget spent until a stream makes subsequent valid progress (`>= 2` frames).
            yield* publishUnavailable;
            yield* sleepRetry;
            continue;
          }
        }
        if (Math.max(framesInStream, deliveredInStream) >= 1) helperRetryMs = HELPER_RETRY_MIN_MS;
        protocolReconnects = 0;
        yield* publishUnavailable;
        yield* sleepRetry;
      }
    }),
  );
  // The launcher in each alias's ProxyCommand may have moved since the last run.
  yield* Effect.forkScoped(ssh.rewrite);
  let followers = 0;
  let following: Fiber.Fiber<never> | undefined;
  const startFollowing = Effect.sync(() => {
    followers += 1;
    following ??= runFork(follow);
  });
  const stopFollowing = Effect.suspend(() => {
    followers -= 1;
    if (followers > 0 || following === undefined) return Effect.void;
    const fiber = following;
    following = undefined;
    return Fiber.interrupt(fiber);
  });
  yield* Effect.addFinalizer(() =>
    following === undefined ? Effect.void : Fiber.interrupt(following),
  );
  const known = SubscriptionRef.changes(latest).pipe(
    Stream.filter((entry): entry is LatestEntry => entry !== null),
  );
  const followedKnown = Stream.unwrap(
    Effect.acquireRelease(startFollowing, () => stopFollowing).pipe(Effect.as(known)),
  );

  const statusChanges: Mesh["Service"]["statusChanges"] = followedKnown.pipe(
    Stream.map((entry) => entry.status),
  );
  const helperChanges: Mesh["Service"]["helperChanges"] = followedKnown.pipe(
    Stream.map((entry) => entry.helper),
  );
  const friendsHelperChanges: Mesh["Service"]["friendsHelperChanges"] = followedKnown.pipe(
    Stream.map((entry) => ({ helper: entry.helper, friendsSeq: entry.friendsSeq })),
  );

  const waitStatus: Mesh["Service"]["waitStatus"] = Effect.fn("Mesh.waitStatus")(function* (
    afterSeq,
  ) {
    yield* Effect.acquireRelease(startFollowing, () => stopFollowing);
    const next = yield* known.pipe(
      Stream.filter((entry) => entry.seq !== afterSeq),
      Stream.runHead,
      Effect.timeoutOption(MeshControl.MAX_STATUS_WAIT_MS),
    );
    if (Option.isSome(next) && Option.isSome(next.value)) {
      return toStatusUpdate(next.value.value);
    }
    // Unchanged for the whole wait.
    const current = yield* SubscriptionRef.get(latest);
    return current !== null ? toStatusUpdate(current) : { seq: afterSeq, status: UNAVAILABLE };
  }, Effect.scoped);

  const requireIpc9 = Effect.fnUntraced(function* () {
    const current = yield* control.status;
    if (!MeshControl.isHelperIpc9(current)) {
      return yield* new MeshControl.MeshHelperRejectedError({
        detail: "Update Noli Mesh to use this feature.",
      });
    }
    return current;
  });

  const apply = (command: MeshCommand) => {
    switch (command._tag) {
      case "connect":
        return Effect.gen(function* () {
          const current = yield* control.status;
          if (!MeshControl.isHelperIpc9(current)) {
            return yield* control.request({ op: "login" });
          }
          // Non-interactive reconnect preserves LAN-only mode without starting Tailscale.
          return yield* control
            .request({ op: "enable" })
            .pipe(
              Effect.catchIf(MeshControl.isUnsupportedControlError, () =>
                current.lan?.enabled === true && current.tailscale?.enabled === false
                  ? control.request({ op: "lan_set_enabled", enabled: true })
                  : control.request({ op: "login" }),
              ),
            );
        });
      case "signInTailscale":
        return control.request({ op: "login" });
      case "disconnect":
        looks.clear();
        return control.request({ op: "disconnect" });
      case "discover":
        return control
          .statusAfter({ op: "discover" })
          .pipe(Effect.tap((helper) => presence.discovered(toStatus(helper), true)));
      case "discoverLan":
        return requireIpc9().pipe(
          Effect.andThen(control.statusAfter({ op: "lan_discover" })),
          Effect.tap((helper) => presence.discovered(toStatus(helper), true)),
        );
      case "startPairing":
        return Effect.gen(function* () {
          const current = yield* control.status;
          if (MeshControl.isHelperIpc9(current)) {
            const explicitInstanceId = command.instanceId?.trim();
            if (explicitInstanceId) {
              return yield* control.startPairing({ instanceId: explicitInstanceId });
            }
            const peerId = command.peerId?.trim();
            if (!peerId) {
              return yield* new MeshControl.MeshHelperRejectedError({
                detail: "Select a discovered machine before pairing.",
              });
            }
            const matches = current.peers.filter((peer) => peer.peer_id === peerId);
            if (matches.length !== 1 || !matches[0]!.instance_id) {
              return yield* new MeshControl.MeshHelperRejectedError({
                detail: "That machine is no longer available. Discover peers and try again.",
              });
            }
            return yield* control.startPairing({ instanceId: matches[0]!.instance_id });
          }
          const explicitPeerId = command.peerId?.trim();
          if (explicitPeerId) {
            return yield* control.startPairing({ peerId: explicitPeerId });
          }
          const instanceId = command.instanceId?.trim();
          if (!instanceId) {
            return yield* new MeshControl.MeshHelperRejectedError({
              detail: "Select a discovered machine before pairing.",
            });
          }
          const matches = current.peers.filter(
            (peer) => peer.instance_id === instanceId && peer.peer_id.length > 0,
          );
          if (matches.length !== 1) {
            return yield* new MeshControl.MeshHelperRejectedError({
              detail: "That machine is no longer available. Discover peers and try again.",
            });
          }
          return yield* control.startPairing({ peerId: matches[0]!.peer_id });
        });
      case "confirmPairing":
        return control.request({ op: "pair_confirm", request_id: command.requestId });
      case "approvePairing":
        return MeshControl.approvePairing(control, command.requestId, command.role);
      case "rejectPairing":
        return control.request({ op: "pair_reject", request_id: command.requestId });
      case "setControllerRole":
        // The helper closes the device's connections. Its session is not revoked, which it would
        // report as "pair again": each new connection names the new role, and admission bounds
        // the session by it.
        return MeshControl.setControllerRole(control, command.controllerId, command.role);
      case "revokeController":
        return MeshSessions.removeMachine(sessions, control, {
          op: "revoke",
          controller_id: command.controllerId,
        }).pipe(Effect.tap(() => sessions.end(command.controllerId)));
      case "forgetServer":
        return MeshSessions.removeMachine(sessions, control, {
          op: "forget",
          instance_id: command.instanceId,
        }).pipe(
          Effect.tap(() => {
            looks.delete(command.instanceId);
            return forward.close(command.instanceId);
          }),
          Effect.tap(() => ssh.prune),
        );
      case "setControlServer":
        return requireIpc9().pipe(
          Effect.andThen(
            Effect.suspend(() => {
              const canonical = normalizeMeshControlUrl(command.controlUrl);
              if (canonical === null) {
                return Effect.fail(
                  new MeshControl.MeshHelperRejectedError({
                    detail:
                      "Enter a valid HTTPS Headscale server URL, or leave it blank for Tailscale.",
                  }),
                );
              }
              return control.request({ op: "set_control_server", control_url: canonical });
            }),
          ),
        );
      case "tailscaleSignOut":
        return requireIpc9().pipe(Effect.andThen(control.request({ op: "tailscale_sign_out" })));
      case "enableWithAuthKey":
        return requireIpc9().pipe(
          Effect.andThen(
            Effect.suspend(() => {
              const key = Redacted.value(command.authKey).trim();
              if (!key) {
                return Effect.fail(
                  new MeshControl.MeshHelperRejectedError({
                    detail: "Enter a pre-auth key.",
                  }),
                );
              }
              if (key.startsWith("tskey-client-")) {
                return Effect.fail(
                  new MeshControl.MeshHelperRejectedError({
                    detail: "OAuth client secrets are not supported here. Use a pre-auth key.",
                  }),
                );
              }
              return control.request({ op: "enable_with_auth_key", auth_key: key });
            }),
          ),
        );
      case "setLanEnabled":
        return requireIpc9().pipe(
          Effect.andThen(
            Effect.gen(function* () {
              let helperStatus = yield* control.statusAfter({
                op: "lan_set_enabled",
                enabled: command.enabled,
              });
              if (!command.enabled || command.trustCurrentNetwork !== true) {
                return helperStatus;
              }
              // Wait briefly for the helper's initial interface evaluation when turning LAN on
              // from off so 1-tap toggle immediately trusts a safe private current network.
              let seq = 0;
              const evalDeadline = (yield* Clock.currentTimeMillis) + 2_500;
              while (
                helperStatus.lan?.state === "starting" &&
                (helperStatus.lan.current_networks?.length ?? 0) === 0
              ) {
                const remaining = evalDeadline - (yield* Clock.currentTimeMillis);
                if (remaining <= 0) break;
                const waited = yield* control
                  .statusWait(seq, remaining)
                  .pipe(Effect.orElseSucceed(() => null));
                if (waited === null || waited.status === null) break;
                seq = waited.seq;
                helperStatus = waited.status;
              }
              const candidates = (helperStatus.lan?.current_networks ?? []).filter(
                (network) =>
                  !network.trusted &&
                  network.win_category !== "public" &&
                  network.virtual_router !== true,
              );
              let trustedAny = false;
              for (const network of candidates) {
                const next = yield* control
                  .statusAfter({
                    op: "lan_trust_network",
                    network_id: network.id,
                    label: network.subnet,
                  })
                  .pipe(
                    Effect.catchTags({
                      MeshHelperRejectedError: () => Effect.succeed(null),
                    }),
                  );
                if (next !== null) {
                  helperStatus = next;
                  trustedAny = true;
                }
              }
              if (trustedAny && helperStatus.lan?.state === "starting") {
                const onlineDeadline = (yield* Clock.currentTimeMillis) + 1_500;
                while (helperStatus.lan?.state === "starting") {
                  const remaining = onlineDeadline - (yield* Clock.currentTimeMillis);
                  if (remaining <= 0) break;
                  const waited = yield* control
                    .statusWait(seq, remaining)
                    .pipe(Effect.orElseSucceed(() => null));
                  if (waited === null || waited.status === null) break;
                  seq = waited.seq;
                  helperStatus = waited.status;
                }
              }
              return helperStatus;
            }),
          ),
        );
      case "trustNetwork":
        return requireIpc9().pipe(
          Effect.andThen(
            Effect.suspend(() => {
              const networkId = command.networkId.trim();
              if (!networkId) {
                return Effect.fail(
                  new MeshControl.MeshHelperRejectedError({
                    detail: "Select a detected local network to trust.",
                  }),
                );
              }
              const label = command.label?.trim();
              return control.request({
                op: "lan_trust_network",
                network_id: networkId,
                ...(label ? { label } : {}),
              });
            }),
          ),
        );
      case "forgetNetwork":
        return requireIpc9().pipe(
          Effect.andThen(
            Effect.suspend(() => {
              const networkId = command.networkId.trim();
              if (!networkId) {
                return Effect.fail(
                  new MeshControl.MeshHelperRejectedError({
                    detail: "Select a trusted network to forget.",
                  }),
                );
              }
              return control.request({ op: "lan_forget_network", network_id: networkId });
            }),
          ),
        );
      case "openPairingWindow":
        return requireIpc9().pipe(
          Effect.andThen(
            control.request({
              op: "lan_pairing_window_open",
              ...(command.durationMs === undefined ? {} : { duration_ms: command.durationMs }),
            }),
          ),
        );
      case "closePairingWindow":
        return requireIpc9().pipe(
          Effect.andThen(control.request({ op: "lan_pairing_window_close" })),
        );
    }
  };

  const exchange = (
    instanceId: string,
    method: "GET" | "POST",
    path: string,
    body?: string,
    limits: MeshRequestLimits = {
      responseBytes: MESH_RESPONSE_LIMIT_BYTES,
      timeout: MESH_REQUEST_TIMEOUT,
    },
    announce: boolean | "unnoted" = true,
    lane: MeshControl.DialLane = "control",
  ) =>
    control.dial(instanceId, { forwarded: false, lane }).pipe(
      Effect.mapError(MeshControl.toMeshError),
      Effect.flatMap((socket) =>
        meshRequest(socket, method, path, body, limits.responseBytes).pipe(
          Effect.timeoutOrElse({
            duration: limits.timeout,
            orElse: () =>
              Effect.fail(
                new MeshError({
                  reason: "unavailable",
                  detail: "The paired server did not answer in time.",
                }),
              ),
          }),
          Effect.tap(() =>
            // An unnoted request leaves no trace here: noting one writes and tells every client.
            announce === "unnoted" ? Effect.void : presence.serverReached(instanceId, announce),
          ),
          Effect.ensuring(Effect.sync(() => socket.destroy())),
        ),
      ),
    );

  // What this machine shows now. A route reads it when it sends, so a change made while the route
  // was opening is never followed by the look from before.
  let latestLook: MachineLook | null = null;
  // Servers whose latest grant takes a look, with the last one each answered for.
  interface LookEntry {
    sent: MachineLook | null;
    sending: boolean;
  }
  const looks = new Map<string, LookEntry>();
  // One request at a time per server until it has the newest look. A failure waits for the next
  // route or change, and an entry replaced meanwhile is left to its replacement.
  const sendLook = (instanceId: string, entry: LookEntry): Effect.Effect<void> =>
    Effect.suspend(() => {
      const look = latestLook;
      if (looks.get(instanceId) !== entry || look === null || sameMachineLook(entry.sent, look)) {
        entry.sending = false;
        return Effect.void;
      }
      return exchange(
        instanceId,
        "POST",
        MESH_LOOK_PATH,
        encodeLook(look),
        undefined,
        "unnoted",
      ).pipe(
        Effect.map((response) => response.status === 204),
        Effect.catchCause(() => Effect.succeed(false)),
        Effect.flatMap((taken) => {
          // Unanswered is unknown: the server may show this look now, so even the one before is sent.
          entry.sent = taken ? look : null;
          if (!taken && latestLook === look) {
            entry.sending = false;
            return Effect.void;
          }
          return sendLook(instanceId, entry);
        }),
      );
    });
  const queueLook = (instanceId: string) =>
    Effect.suspend(() => {
      const entry = looks.get(instanceId);
      if (entry === undefined || entry.sending || sameMachineLook(entry.sent, latestLook)) {
        return Effect.void;
      }
      entry.sending = true;
      return sendLook(instanceId, entry).pipe(Effect.forkIn(scope), Effect.asVoid);
    });

  const openRoute: Mesh["Service"]["openRoute"] = Effect.fn("Mesh.openRoute")(
    function* (instanceId, shown) {
      const response = yield* exchange(
        instanceId,
        "POST",
        MESH_SESSION_PATH,
        sessionRequestBody(shown?.kind),
      );
      const invalid = Effect.fail(
        new MeshError({
          reason: "protocol",
          detail: "The paired server answered with an invalid session.",
        }),
      );
      const openForwardPort = () =>
        forward.portFor(instanceId).pipe(Effect.mapError(MeshControl.toMeshError));
      // Refused or not, a server that opened no session may have forgotten this machine's look.
      if (response.status !== 200) looks.delete(instanceId);
      // The server shares no protocol version with this build. No session, but a route: its
      // unversioned update route still answers, so it can be told to update.
      if (response.status === 409) {
        const refusal = yield* decodeSessionRefusal(response.body).pipe(
          Effect.catchTags({ SchemaError: () => invalid }),
        );
        const port = yield* openForwardPort();
        return {
          instanceId,
          httpBaseUrl: `http://127.0.0.1:${port}`,
          wsBaseUrl: `ws://127.0.0.1:${port}`,
          session: {
            _tag: "updateRequired",
            code: refusal.code,
            serverVersion: refusal.serverVersion,
          },
        } satisfies MeshRoute;
      }
      if (response.status !== 200) {
        return yield* new MeshError({
          reason: "protocol",
          detail: "The paired server did not open a session for this device.",
        });
      }
      const grant = yield* decodeSessionGrant(response.body).pipe(
        Effect.catchTags({ SchemaError: () => invalid }),
      );
      // An older server lists no versions and checked nothing; the descriptor's protocol version
      // still decides when the client connects.
      const selected =
        grant.protocolVersions === undefined
          ? undefined
          : selectMeshProtocolVersion(grant.protocolVersions, MESH_PROTOCOL_RANGE);
      if (typeof selected === "string") {
        looks.delete(instanceId);
        const port = yield* openForwardPort();
        return {
          instanceId,
          httpBaseUrl: `http://127.0.0.1:${port}`,
          wsBaseUrl: `ws://127.0.0.1:${port}`,
          session: {
            _tag: "updateRequired",
            code: selected,
            serverVersion: grant.serverVersion ?? "",
          },
        } satisfies MeshRoute;
      }
      const port = yield* openForwardPort();
      if (grant.machineLook !== true) {
        looks.delete(instanceId);
      } else {
        if (!looks.has(instanceId)) looks.set(instanceId, { sent: null, sending: false });
        latestLook ??= shown?.look ?? null;
        yield* queueLook(instanceId);
      }
      return {
        instanceId,
        httpBaseUrl: `http://127.0.0.1:${port}`,
        wsBaseUrl: `ws://127.0.0.1:${port}`,
        session: { _tag: "granted", bearerToken: grant.bearerToken },
      } satisfies MeshRoute;
    },
  );

  // Untraced: `updateStatus` and `requestUpdate` name the span.
  const update = Effect.fnUntraced(function* (
    instanceId: string,
    method: "GET" | "POST",
    options: { readonly body?: string | undefined; readonly check?: boolean | undefined } = {},
  ) {
    const path = options.check === true ? `${MESH_UPDATE_PATH}?check=1` : MESH_UPDATE_PATH;
    const response = yield* exchange(instanceId, method, path, options.body);
    // A 409 carries the status too: the server did not start an update, and the status says why.
    if (response.status === 200 || response.status === 202 || response.status === 409) {
      return yield* decodeUpdateStatus(response.body).pipe(
        Effect.catchTags({
          SchemaError: () =>
            Effect.fail(
              new MeshError({
                reason: "protocol",
                detail: "The paired server answered with an invalid update status.",
              }),
            ),
        }),
      );
    }
    return yield* response.status === 403
      ? new MeshError({
          reason: "chat_only",
          detail: "The paired server does not let this device update it.",
        })
      : response.status === 404
        ? new MeshError({
            reason: "protocol",
            detail: "The paired server cannot be updated from another machine.",
          })
        : new MeshError({
            reason: "protocol",
            detail: "The paired server could not start its update.",
          });
  });

  return Mesh.of({
    status,
    statusChanges,
    helperChanges,
    friendsHelperChanges,
    waitStatus,
    run: Effect.fn("Mesh.run")(function* (command) {
      yield* apply(command).pipe(Effect.mapError(MeshControl.toMeshError));
      return yield* status;
    }),
    openRoute,
    announceLook: Effect.fn("Mesh.announceLook")(function* (look) {
      latestLook = look;
      for (const instanceId of looks.keys()) yield* queueLook(instanceId);
    }),
    post: Effect.fn("Mesh.post")(function* (instanceId, path, body, limits, lane) {
      // Fleet sync is the only caller: its own requests must not wake it again.
      return yield* exchange(instanceId, "POST", path, body, limits, false, lane);
    }),
    updateStatus: Effect.fn("Mesh.updateStatus")(function* (instanceId, check) {
      return yield* update(instanceId, "GET", { check });
    }),
    requestUpdate: Effect.fn("Mesh.requestUpdate")(function* (instanceId, release) {
      return yield* update(instanceId, "POST", {
        body: release === undefined ? undefined : encodeUpdateRequest({ release }),
      });
    }),
  });
});

export const layer = Layer.effect(Mesh, make);

/** Repeats this machine's look to the servers it uses whenever its icon or badge changes. */
export const layerLookAnnouncer = Layer.effectDiscard(
  Effect.gen(function* () {
    const mesh = yield* Mesh;
    const machine = yield* ServerMachine.ServerMachine;
    yield* machine.shownChanges.pipe(
      Stream.runForEach((shown) => mesh.announceLook(shown.look)),
      Effect.forkScoped,
    );
  }),
);

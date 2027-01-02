import {
  AuthAccessReadScope,
  AuthAccessWriteScope,
  AuthEnvironmentMaintainScope,
  type AuthEnvironmentScope,
} from "@noli/contracts/auth";
import { FLEET_REPLICA_PATH } from "@noli/contracts/fleet";
import { MachineLook } from "@noli/contracts/machineIcons";
import {
  MeshCommand,
  MeshOpenInEditorInput,
  MeshOpenTerminalInput,
  MeshOpenRouteInput,
  MeshSessionRequest,
  MESH_LOOK_PATH,
  MeshUpdateRequest,
  meshServedProtocolVersions,
  meshUpdateRunning,
  selectMeshProtocolVersion,
  type MeshError,
  type MeshSessionGrant,
  type MeshSessionRefusal,
} from "@noli/contracts/mesh";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import packageJson from "../../package.json" with { type: "json" };

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ContainerConnections from "../containers/ContainerConnections.ts";
import * as ServerMachine from "../environment/ServerEnvironmentMachine.ts";
import * as HeadlessUpdate from "../update/HeadlessUpdate.ts";
import * as Mesh from "./Mesh.ts";
import * as MeshControl from "./MeshControl.ts";
import * as MeshEditorLaunch from "./MeshEditorLaunch.ts";
import * as MeshHelper from "./MeshHelper.ts";
import * as MeshIngress from "./MeshIngress.ts";
import * as MeshPresence from "./MeshPresence.ts";
import * as MeshSessions from "./MeshSessions.ts";
import * as MeshSsh from "./MeshSsh.ts";
import * as MeshTerminalLaunch from "./MeshTerminalLaunch.ts";

const NO_STORE = { "cache-control": "no-store" };
const notFound = HttpServerResponse.empty({ status: 404 });

/**
 * What a paired controller may ask of this server: the session bootstrap, the descriptor, the
 * sockets, the API behind its session, and the `/mcp` sign-in a linked environment makes with a
 * pairing code from here. Sign-in pages, session management, webhooks and the web app belong to
 * people at this machine.
 */
const controllerMayRequest = (path: string) =>
  path === "/ws" ||
  path.startsWith("/ws/") ||
  path === "/.well-known/noli/environment" ||
  Object.hasOwn(LINK_SIGN_IN_PATHS, path) ||
  (path.startsWith("/api/") &&
    !path.startsWith("/api/hooks/") &&
    (!path.startsWith("/api/auth/") ||
      path === "/api/auth/session" ||
      path.startsWith("/api/auth/websocket-ticket")));

const LINK_SIGN_IN_PATHS: Record<string, true> = {
  "/mcp": true,
  "/oauth/mcp/register": true,
  "/oauth/mcp/decision": true,
  "/oauth/mcp/token": true,
  "/oauth/mcp/revoke": true,
};

/**
 * What this server grants on a controller's Mesh identity alone: a session, its look, an update,
 * fleet replication, and a peer link's approval and token. A forwarded connection never reaches them,
 * since anything that can open the controller's loopback port carries that identity.
 */
const IDENTITY_ONLY_PATHS: ReadonlySet<string> = new Set([
  Mesh.MESH_SESSION_PATH,
  MESH_LOOK_PATH,
  Mesh.MESH_UPDATE_PATH,
  FLEET_REPLICA_PATH,
  ContainerConnections.MESH_CONTAINER_C2C_PATH,
  "/oauth/mcp/decision",
  "/oauth/mcp/token",
]);

/**
 * The path as the router will match it: decoded, slashes collapsed, no trailing one. Comparing the
 * path as sent would let another spelling of a refused path through. Null when it cannot be decoded.
 */
const routedPath = (url: string): string | null => {
  try {
    const path = decodeURIComponent(url.split(/[?#;]/, 1)[0] ?? "").replace(/\/{2,}/g, "/");
    return path.length > 1 && path.endsWith("/") ? path.slice(0, -1) : path;
  } catch {
    return null;
  }
};

export const layerIngressGate = HttpRouter.middleware(
  (httpEffect) =>
    Effect.flatMap(MeshIngress.MeshIngress, (ingress) =>
      Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) => {
        const peer = ingress.peerOf(request);
        if (Option.isNone(peer)) return httpEffect;
        const path = routedPath(request.url);
        if (path === null) return Effect.succeed(notFound);
        if (peer.value.forwarded === true && IDENTITY_ONLY_PATHS.has(path)) {
          return Effect.succeed(notFound);
        }
        if (path === FLEET_REPLICA_PATH) {
          return Effect.flatMap(MeshControl.fleetSyncGranted(peer.value.controllerId), (granted) =>
            granted ? httpEffect : Effect.succeed(notFound),
          );
        }
        return controllerMayRequest(path) ? httpEffect : Effect.succeed(notFound);
      }),
    ),
  { global: true },
);

const decodeUpdateRequest = Schema.decodeUnknownOption(Schema.fromJsonString(MeshUpdateRequest));
const decodeSessionRequest = Schema.decodeUnknownEffect(MeshSessionRequest);
const decodeLook = Schema.decodeUnknownEffect(MachineLook);
const MAX_CONTAINER_C2C_BODY_BYTES = 64 * 1024;
const decodeContainerC2CRequestJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ContainerConnections.ContainerC2CPeerRequest),
);

/**
 * The paired controller's side of "no second code": its helper-authenticated stream asks for the
 * session this server keeps for it. Nothing reaches this handler except through the ingress.
 * A controller that shares no protocol version with this server gets no session, only which side
 * must update; an older controller names no versions and is left to the descriptor check.
 */
export const layerSessionRoute = HttpRouter.add(
  "POST",
  Mesh.MESH_SESSION_PATH,
  Effect.gen(function* () {
    const ingress = yield* MeshIngress.MeshIngress;
    const sessions = yield* MeshSessions.MeshSessions;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const peer = ingress.peerOf(request);
    if (Option.isNone(peer) || peer.value.forwarded === true) return notFound;
    const protocolVersions = meshServedProtocolVersions();
    const asked = yield* request.json.pipe(Effect.flatMap(decodeSessionRequest), Effect.option);
    if (Option.isNone(asked)) {
      yield* (yield* MeshPresence.MeshPresence).observe(peer.value.controllerId, undefined);
    } else {
      // Presentation only: the kind never changes what the session may do.
      yield* (yield* MeshPresence.MeshPresence).observe(peer.value.controllerId, {
        kind: asked.value.clientKind,
        machine: asked.value.machine,
        app: `Noli ${asked.value.clientVersion}`,
      });
      const selected = selectMeshProtocolVersion(protocolVersions, asked.value.protocol);
      if (typeof selected === "string") {
        return HttpServerResponse.jsonUnsafe(
          {
            code: selected,
            protocolVersions,
            serverVersion: packageJson.version,
          } satisfies MeshSessionRefusal,
          { status: 409, headers: NO_STORE },
        );
      }
    }
    const kind = Option.isSome(asked) ? asked.value.clientKind : undefined;
    const helper = yield* MeshHelper.MeshHelper;
    return yield* Effect.zipWith(
      sessions.tokenFor(peer.value, kind),
      helper.honoursForwardedMark,
      (bearerToken, forwardedGuard) =>
        HttpServerResponse.jsonUnsafe(
          {
            bearerToken,
            protocolVersions,
            serverVersion: packageJson.version,
            ...(forwardedGuard ? { forwardedGuard: true } : {}),
            machineLook: true,
          } satisfies MeshSessionGrant,
          { headers: NO_STORE },
        ),
    ).pipe(
      Effect.catch((error) =>
        Effect.logWarning("Refused a Mesh controller session", { reason: error.reason }).pipe(
          Effect.as(HttpServerResponse.empty({ status: 403 })),
        ),
      ),
    );
  }),
);

/** The icon and badge a controller shows for itself. It never touches the controller's session. */
export const layerLookRoute = HttpRouter.add(
  "POST",
  MESH_LOOK_PATH,
  Effect.gen(function* () {
    const ingress = yield* MeshIngress.MeshIngress;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const peer = ingress.peerOf(request);
    if (Option.isNone(peer) || peer.value.forwarded === true) return notFound;
    const look = yield* request.json.pipe(Effect.flatMap(decodeLook), Effect.option);
    if (Option.isNone(look)) return badRequest;
    yield* (yield* MeshPresence.MeshPresence).observeLook(peer.value.controllerId, look.value);
    return HttpServerResponse.empty({ status: 204 });
  }),
);

/**
 * `/api/mesh/update` answers only a controller through the ingress whose Mesh grant here carries
 * environment:maintain: full control does, chat only does not. Unversioned, so an older server
 * can still update.
 */
const updateRefusal = Effect.fnUntraced(function* () {
  const ingress = yield* MeshIngress.MeshIngress;
  const peer = ingress.peerOf(yield* HttpServerRequest.HttpServerRequest);
  if (Option.isNone(peer) || peer.value.forwarded === true) return Option.some(notFound);
  const status = yield* (yield* MeshControl.MeshControl).status.pipe(Effect.option);
  const granted = Option.exists(status, (helper) =>
    helper.controllers.some(
      (grant) =>
        grant.controller_id === peer.value.controllerId &&
        MeshSessions.meshControllerScopes(grant.role).includes(AuthEnvironmentMaintainScope),
    ),
  );
  return granted ? Option.none() : Option.some(HttpServerResponse.empty({ status: 403 }));
});

export const layerUpdateRoutes = Layer.mergeAll(
  HttpRouter.add(
    "GET",
    Mesh.MESH_UPDATE_PATH,
    Effect.gen(function* () {
      const refused = yield* updateRefusal();
      if (Option.isSome(refused)) return refused.value;
      const { url } = yield* HttpServerRequest.HttpServerRequest;
      const check = new URL(url, "http://mesh.invalid").searchParams.get("check") === "1";
      const updates = yield* HeadlessUpdate.HeadlessUpdate;
      const status = yield* check ? updates.meshCheck : updates.meshStatus;
      return HttpServerResponse.jsonUnsafe(status, { headers: NO_STORE });
    }),
  ),
  HttpRouter.add(
    "POST",
    Mesh.MESH_UPDATE_PATH,
    Effect.gen(function* () {
      const refused = yield* updateRefusal();
      if (Option.isSome(refused)) return refused.value;
      const body = yield* (yield* HttpServerRequest.HttpServerRequest).text.pipe(Effect.option);
      // An older controller sends no body. One that cannot be read must not install anything.
      const asked = Option.contains(body, "")
        ? Option.some<MeshUpdateRequest>({})
        : Option.flatMap(body, decodeUpdateRequest);
      if (Option.isNone(asked)) return HttpServerResponse.empty({ status: 400 });
      const updates = yield* HeadlessUpdate.HeadlessUpdate;
      return yield* updates.startDetached(asked.value.release).pipe(
        Effect.map((status) =>
          HttpServerResponse.jsonUnsafe(status, {
            status: meshUpdateRunning(status) ? 202 : 409,
            headers: NO_STORE,
          }),
        ),
        Effect.catchTags({
          HeadlessUpdateDetachError: (error) =>
            Effect.logWarning("Could not start an update a Mesh controller asked for", {
              command: error.command,
              exitCode: error.exitCode,
            }).pipe(Effect.as(HttpServerResponse.empty({ status: 500 }))),
        }),
      );
    }),
  ),
);

/**
 * Mesh management belongs to a person at this machine. A controller reaching in over the Mesh
 * must never approve pairings, revoke others or open routes onward from here.
 */
const localSession = Effect.fnUntraced(function* (scope: AuthEnvironmentScope) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (Option.isSome((yield* MeshIngress.MeshIngress).peerOf(request))) return false;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.option);
  return Option.exists(session, (value) => value.scopes.includes(scope));
});

const unauthorized = HttpServerResponse.empty({ status: 401 });
const meshFailure = (error: { readonly reason: string; readonly detail: string }) =>
  HttpServerResponse.jsonUnsafe(
    { reason: error.reason, detail: error.detail },
    { status: 409, headers: NO_STORE },
  );

const decodeCommand = Schema.decodeUnknownEffect(MeshCommand);
const decodeOpenRoute = Schema.decodeUnknownEffect(MeshOpenRouteInput);
const badRequest = HttpServerResponse.empty({ status: 400 });

const layerStatusRoute = HttpRouter.add(
  "GET",
  "/api/mesh/status",
  Effect.gen(function* () {
    if (!(yield* localSession(AuthAccessReadScope))) return unauthorized;
    return HttpServerResponse.jsonUnsafe(yield* (yield* Mesh.Mesh).status, { headers: NO_STORE });
  }),
);

/**
 * A long poll for clients outside the WebSocket (this machine's connection list): answers once
 * the helper's status moved past `after`, or with the same status after 25 s.
 */
const layerStatusWaitRoute = HttpRouter.add(
  "GET",
  "/api/mesh/status/wait",
  Effect.gen(function* () {
    if (!(yield* localSession(AuthAccessReadScope))) return unauthorized;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const after = Number(new URL(request.url, "http://mesh.invalid").searchParams.get("after"));
    return HttpServerResponse.jsonUnsafe(
      yield* (yield* Mesh.Mesh).waitStatus(Number.isSafeInteger(after) ? after : -1),
      { headers: NO_STORE },
    );
  }),
);

const layerCommandRoute = HttpRouter.add(
  "POST",
  "/api/mesh/command",
  Effect.gen(function* () {
    if (!(yield* localSession(AuthAccessWriteScope))) return unauthorized;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const command = yield* request.json.pipe(Effect.flatMap(decodeCommand), Effect.option);
    if (Option.isNone(command)) return badRequest;
    return yield* (yield* Mesh.Mesh).run(command.value).pipe(
      Effect.map((status) => HttpServerResponse.jsonUnsafe(status, { headers: NO_STORE })),
      Effect.catch((error) => Effect.succeed(meshFailure(error))),
    );
  }),
);

const layerRouteRoute = HttpRouter.add(
  "POST",
  "/api/mesh/route",
  Effect.gen(function* () {
    if (!(yield* localSession(AuthAccessWriteScope))) return unauthorized;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const input = yield* request.json.pipe(Effect.flatMap(decodeOpenRoute), Effect.option);
    if (Option.isNone(input)) return badRequest;
    return yield* (yield* Mesh.Mesh)
      .openRoute(
        input.value.instanceId,
        // What this machine shows for itself, so the server it uses shows the same.
        yield* Effect.orElseSucceed((yield* ServerMachine.ServerMachine).shown, () => null),
      )
      .pipe(
        Effect.map((route) => HttpServerResponse.jsonUnsafe(route, { headers: NO_STORE })),
        Effect.catch((error) => Effect.succeed(meshFailure(error))),
      );
  }),
);

const layerSshRoute = HttpRouter.add(
  "POST",
  "/api/mesh/ssh",
  Effect.gen(function* () {
    if (!(yield* localSession(AuthAccessWriteScope))) return unauthorized;
    return yield* (yield* MeshSsh.MeshSsh).refresh.pipe(
      Effect.map((status) => HttpServerResponse.jsonUnsafe(status, { headers: NO_STORE })),
      Effect.catch((error) => Effect.succeed(meshFailure(error))),
    );
  }),
);

const decodeOpenInEditor = Schema.decodeUnknownEffect(MeshOpenInEditorInput);
const decodeOpenTerminal = Schema.decodeUnknownEffect(MeshOpenTerminalInput);

// POSIX, or a Windows drive's path without the characters no Windows file name holds: a quote would
// end the argument early in the shell there.
const REMOTE_PATH = /^(?:\/[^\0-\x1f\x7f]*|[A-Za-z]:[\\/][^\0-\x1f\x7f"<>|?*]*)$/;

/**
 * Opens a folder on a paired server in an editor or terminal on this machine. It runs here,
 * never on that server: the program reaches the folder over the server's managed OpenSSH alias.
 */
const openOverSsh = Effect.fn("MeshHttp.openOverSsh")(function* <
  A extends { readonly instanceId: string; readonly path: string },
  R,
>(
  decode: (input: unknown) => Effect.Effect<A, unknown>,
  open: (host: string, input: A) => Effect.Effect<void, MeshError, R>,
) {
  if (!(yield* localSession(AuthAccessWriteScope))) return unauthorized;
  const request = yield* HttpServerRequest.HttpServerRequest;
  const input = yield* request.json.pipe(Effect.flatMap(decode), Effect.option);
  // An exact absolute path on the paired server, which reaches it as one argument.
  if (Option.isNone(input) || !REMOTE_PATH.test(input.value.path)) {
    return badRequest;
  }
  return yield* (yield* MeshSsh.MeshSsh).aliasFor(input.value.instanceId).pipe(
    Effect.flatMap((host) => open(host, input.value)),
    Effect.map(() => HttpServerResponse.jsonUnsafe({}, { headers: NO_STORE })),
    Effect.catch((error) => Effect.succeed(meshFailure(error))),
  );
});

export const layerOpenRoutes = Layer.mergeAll(
  HttpRouter.add(
    "POST",
    "/api/mesh/editor",
    openOverSsh(decodeOpenInEditor, (host, { path, editor, position }) =>
      MeshEditorLaunch.openRemoteEditor({
        editor,
        host,
        path,
        ...(position === undefined ? {} : { position }),
      }),
    ),
  ),
  HttpRouter.add(
    "POST",
    "/api/mesh/terminal",
    openOverSsh(decodeOpenTerminal, (host, { path }) =>
      MeshTerminalLaunch.openRemoteTerminal({ host, path }),
    ),
  ),
);

/**
 * Authenticated paired Mesh RPC for cross-machine C2C coordination (§7.5).
 * Requires an unforwarded Mesh ingress peer holding current `control` or `control_fleet_sync`,
 * derives caller identity strictly from `MeshIngress.peerOf` + `MeshControl.status`, and rejects
 * unpaired, chat-only, or forwarded callers.
 */
export const layerContainerC2CRoute = HttpRouter.add(
  "POST",
  ContainerConnections.MESH_CONTAINER_C2C_PATH,
  Effect.gen(function* () {
    const ingress = yield* MeshIngress.MeshIngress;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const peer = ingress.peerOf(request);
    if (Option.isNone(peer) || peer.value.forwarded === true) return notFound;
    if (!MeshIngress.meshRoleMayLink(peer.value.role)) {
      return HttpServerResponse.empty({ status: 403 });
    }
    const peerGeneration = peer.value.generation?.trim() ?? "";
    if (peerGeneration.length === 0) {
      return HttpServerResponse.empty({ status: 403 });
    }
    const status = yield* (yield* MeshControl.MeshControl).status.pipe(Effect.option);
    const controllerGrant = Option.flatMap(status, (helper) =>
      Option.fromNullishOr(
        helper.controllers.find(
          (entry) =>
            entry.controller_id === peer.value.controllerId &&
            MeshIngress.meshRoleMayLink(entry.role) &&
            entry.generation === peerGeneration,
        ),
      ),
    );
    if (Option.isNone(controllerGrant)) {
      return HttpServerResponse.empty({ status: 403 });
    }
    const connections = yield* Effect.serviceOption(ContainerConnections.ContainerConnections);
    if (Option.isNone(connections)) {
      return HttpServerResponse.jsonUnsafe(
        {
          ok: false,
          status: "unavailable",
          reason: "Container connections service is not enabled on this server.",
        } satisfies ContainerConnections.ContainerC2CPeerResponse,
        { status: 503, headers: NO_STORE },
      );
    }
    const contentLengthHeader = request.headers["content-length"];
    if (contentLengthHeader !== undefined) {
      const declaredBytes = Number.parseInt(contentLengthHeader, 10);
      if (Number.isFinite(declaredBytes) && declaredBytes > MAX_CONTAINER_C2C_BODY_BYTES) {
        return HttpServerResponse.empty({ status: 413 });
      }
    }
    const rawBytes = yield* request.arrayBuffer.pipe(Effect.option);
    if (Option.isNone(rawBytes)) return badRequest;
    if (rawBytes.value.byteLength > MAX_CONTAINER_C2C_BODY_BYTES) {
      return HttpServerResponse.empty({ status: 413 });
    }
    const rawText = yield* Effect.try({
      try: () => new TextDecoder("utf-8", { fatal: true }).decode(rawBytes.value),
      catch: () => undefined,
    }).pipe(Effect.option);
    if (Option.isNone(rawText)) return badRequest;
    const payload = yield* decodeContainerC2CRequestJson(rawText.value).pipe(Effect.option);
    if (Option.isNone(payload)) return badRequest;
    const caller: ContainerConnections.VerifiedMeshC2CPeer = {
      controllerId: peer.value.controllerId,
      pairingGeneration: controllerGrant.value.generation,
      pairingIdentity: `${peer.value.controllerId}:${controllerGrant.value.generation}`,
      sourceInstanceId: peer.value.controllerId,
    };
    const response = yield* connections.value.handleInboundPeerRpc({
      caller,
      request: payload.value,
    });
    return HttpServerResponse.jsonUnsafe(response, { headers: NO_STORE });
  }),
);

export const layerRoutes = Layer.mergeAll(
  layerSessionRoute,
  layerLookRoute,
  layerUpdateRoutes,
  layerContainerC2CRoute,
  layerStatusRoute,
  layerStatusWaitRoute,
  layerCommandRoute,
  layerRouteRoute,
  layerSshRoute,
  layerOpenRoutes,
);

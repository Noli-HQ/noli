// Carries a remote desktop's preview traffic to this machine's loopback ports, one TCP
// connection per WebSocket. Raw bytes, so pages keep their own origin, HMR sockets and TLS.
// With a thread id it reaches a port in that thread's container, and never one of this machine's.
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import { AuthTerminalOperateScope } from "@noli/contracts/auth";
import { ThreadId } from "@noli/contracts/baseSchemas";
import { allowsPreviewTunnel } from "@noli/contracts/managedPolicy";
import type * as NodeNet from "node:net";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as Socket from "effect/socket/Socket";

import { authenticateMediaRequest } from "../auth/http.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ContainerPreviews from "../containers/ContainerPreviews.ts";
import { requestUrl } from "../requestUrl.ts";
import { ServerSettingsService } from "../serverSettings.ts";

const PREVIEW_TUNNEL_ROUTE = "/api/preview/tunnel";
/**
 * Marks a refusal about the port itself, so a client can tell "nothing listens there" from a proxy
 * in front of the environment answering 502 because the environment is down.
 */
export const PREVIEW_TUNNEL_PORT_REFUSED_HEADER = "x-noli-tunnel-port-refused";
/** Marks a refusal because the tunnel is switched off here, by the setting or by policy. */
export const PREVIEW_TUNNEL_DISABLED_HEADER = "x-noli-tunnel-disabled";

const CONNECT_TIMEOUT = "5 seconds";
const MAX_THREAD_ID_LENGTH = 512;

export class PreviewTunnelPortRefusedError extends Schema.TaggedError<PreviewTunnelPortRefusedError>()(
  "PreviewTunnelPortRefusedError",
  { port: Schema.Number },
) {
  override get message(): string {
    return `Port ${this.port} is this Noli server's own port.`;
  }
}

export class PreviewTunnelDisabledError extends Schema.TaggedError<PreviewTunnelDisabledError>()(
  "PreviewTunnelDisabledError",
  {},
) {
  override get message(): string {
    return "The preview tunnel is turned off on this Noli server.";
  }
}

export class PreviewTunnelConnectError extends Schema.TaggedError<PreviewTunnelConnectError>()(
  "PreviewTunnelConnectError",
  { port: Schema.Number, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Nothing accepted a connection on loopback port ${this.port}.`;
  }
}

/** Too many tunnels are open. Unlike a dead port, the same request can work in a moment. */
export class PreviewTunnelBusyError extends Schema.TaggedError<PreviewTunnelBusyError>()(
  "PreviewTunnelBusyError",
  { port: Schema.Number, cause: Schema.Defect() },
) {
  override get message(): string {
    return "Too many preview tunnels are open.";
  }
}

export class PreviewTunnel extends Context.Service<
  PreviewTunnel,
  {
    /**
     * Connects to a loopback port, or to a port in `threadId`'s container. `servedPort` is the port
     * the request arrived on.
     */
    readonly connect: (input: {
      readonly port: number;
      readonly servedPort: number | undefined;
      readonly threadId?: ThreadId | undefined;
    }) => Effect.Effect<
      {
        readonly reader: Socket.Reader;
        readonly writer: Socket.Writer;
        readonly drained?: Effect.Effect<void>;
      },
      | PreviewTunnelDisabledError
      | PreviewTunnelPortRefusedError
      | PreviewTunnelConnectError
      | PreviewTunnelBusyError,
      Scope.Scope
    >;
    /**
     * Subscribes now, before `connect` reads the setting, so a switch-off during dialling isn't
     * missed. The returned effect completes once the tunnel is switched off, or the thread's
     * container closes.
     */
    readonly watchTurnedOff: (
      threadId?: ThreadId,
    ) => Effect.Effect<Effect.Effect<void>, never, Scope.Scope>;
  }
>()("noli/preview/PreviewTunnel") {}

const make = Effect.gen(function* () {
  const serverSettings = yield* ServerSettingsService;
  const containerPreviews = yield* Effect.serviceOption(ContainerPreviews.ContainerPreviews);
  const managedPolicy = serverSettings.managedPolicy;
  const allowedBy = (settings: { readonly enablePreviewTunnel: boolean }) =>
    allowsPreviewTunnel({ settings, managedPolicy });
  // Unreadable settings fail closed: the tunnel is raw TCP into the host.
  const enabled = serverSettings.getSettings.pipe(
    Effect.map(allowedBy),
    Effect.orElseSucceed(() => false),
  );
  const watchSetting = serverSettings.subscribeChanges.pipe(
    Effect.map((changes) =>
      changes.pipe(
        Stream.filter((settings) => !allowedBy(settings)),
        Stream.runHead,
        // A change stream that ends without switching the tunnel off never does.
        Effect.flatMap((change) => (Option.isSome(change) ? Effect.void : Effect.never)),
      ),
    ),
  );

  const watchTurnedOff: PreviewTunnel["Service"]["watchTurnedOff"] = (threadId) =>
    threadId === undefined || Option.isNone(containerPreviews)
      ? watchSetting
      : Effect.zipWith(
          watchSetting,
          containerPreviews.value.watchClosed(threadId),
          (turnedOff, closed) => Effect.raceFirst(turnedOff, closed),
        );

  const dialContainer = Effect.fnUntraced(function* (threadId: ThreadId, port: number) {
    if (Option.isNone(containerPreviews)) {
      return yield* new PreviewTunnelConnectError({
        port,
        cause: new Error("This server runs no containers."),
      });
    }
    return yield* containerPreviews.value
      .dial({ threadId, port })
      .pipe(
        Effect.mapError((cause) =>
          cause.code === "stream_limit_exceeded"
            ? new PreviewTunnelBusyError({ port, cause })
            : new PreviewTunnelConnectError({ port, cause }),
        ),
      );
  });

  const dial = Effect.fnUntraced(function* (host: string, port: number) {
    const socket = yield* NodeSocket.makeNet({ host, port, openTimeout: CONNECT_TIMEOUT });
    return { reader: yield* socket.reader, writer: yield* socket.writer };
  });

  const connect: PreviewTunnel["Service"]["connect"] = Effect.fn("PreviewTunnel.connect")(
    function* ({ port, servedPort, threadId }) {
      yield* Effect.annotateCurrentSpan({ port });
      if (!(yield* enabled)) return yield* new PreviewTunnelDisabledError();
      // Decided before any loopback dial, so a container's port never falls back to this machine.
      if (threadId !== undefined) return yield* dialContainer(threadId, port);
      // Tunnelling to this server would hand the page an unauthenticated loopback client.
      if (port === servedPort) {
        return yield* new PreviewTunnelPortRefusedError({ port });
      }
      return yield* dial("127.0.0.1", port).pipe(
        Effect.catch(() => dial("::1", port)),
        Effect.mapError((cause) => new PreviewTunnelConnectError({ port, cause })),
      );
    },
  );

  return PreviewTunnel.of({ connect, watchTurnedOff });
});

export const layer = Layer.effect(PreviewTunnel, make);

const SEND_HIGH_WATER_BYTES = 1024 * 1024;

// Effect's WebSocket writer never waits for its send buffer, so a slow client would queue a
// whole response in memory. `ws` writes its frames to the upgraded TCP socket; wait on that.
const drained = (connection: NodeNet.Socket) =>
  Effect.callback<void>((resume) => {
    if (connection.writableLength <= SEND_HIGH_WATER_BYTES || connection.destroyed) {
      return resume(Effect.void);
    }
    const stopWaiting = () => connection.off("drain", done).off("close", done);
    const done = () => {
      stopWaiting();
      resume(Effect.void);
    };
    connection.on("drain", done).on("close", done);
    return Effect.sync(stopWaiting);
  });

const pump =
  /* Runs for the life of the connection; a span per direction adds no diagnostic value. */
  Effect.fnUntraced(function* (
    reader: Socket.Reader,
    writer: Socket.Writer,
    backpressure: Effect.Effect<void> = Effect.void,
  ) {
    while (true) {
      yield* writer.writeAll(yield* reader.pull);
      yield* backpressure;
    }
  });

const handler = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const url = requestUrl(request);
  const query = Option.getOrUndefined(url)?.searchParams;
  const port = Number(query?.get("port") ?? Number.NaN);
  const thread = query?.get("threadId");
  if (
    thread === "" ||
    (thread != null && thread.length > MAX_THREAD_ID_LENGTH) ||
    request.headers.upgrade?.toLowerCase() !== "websocket" ||
    !Number.isInteger(port) ||
    port < 1 ||
    port > 65_535
  ) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  const threadId = thread == null ? undefined : ThreadId.make(thread);
  const session = yield* authenticateMediaRequest(AuthTerminalOperateScope);
  const sessions = yield* SessionStore.SessionStore;
  const tunnel = yield* PreviewTunnel;
  const connection = NodeHttpServerRequest.toIncomingMessage(request).socket;
  const servedPort = connection.localPort;
  return yield* Effect.gen(function* () {
    const turnedOff = yield* tunnel.watchTurnedOff(threadId);
    // Dialled before the upgrade so a dead port fails the handshake instead of an open socket.
    const upstream = yield* tunnel.connect({ port, servedPort, threadId });
    const client = yield* request.upgrade;
    const clientReader = yield* client.reader;
    const clientWriter = yield* client.writer;
    // A tunnel is raw TCP into the host, so it closes with its session like the RPC socket.
    // So does switching the tunnel off.
    yield* Effect.raceFirst(
      Effect.raceFirst(
        pump(upstream.reader, clientWriter, drained(connection)),
        pump(clientReader, upstream.writer, upstream.drained),
      ),
      Effect.raceFirst(
        sessions.awaitInvalidation(session.sessionId, session.proofKeyThumbprint),
        turnedOff,
      ),
    ).pipe(Effect.ignoreCause);
    return HttpServerResponse.empty();
  }).pipe(
    Effect.scoped,
    Effect.catchTags({
      PreviewTunnelDisabledError: (error) =>
        Effect.succeed(
          HttpServerResponse.text(error.message, { status: 403, headers: DISABLED_HEADERS }),
        ),
      PreviewTunnelPortRefusedError: (error) =>
        Effect.succeed(
          HttpServerResponse.text(error.message, { status: 403, headers: PORT_REFUSED_HEADERS }),
        ),
      // Desktop dials a dead port to check for a shared machine, and intrusion filters block on 403.
      // Not 502: Cloudflare, in front of Noli Connect, swaps an origin 502 for its own page.
      PreviewTunnelConnectError: (error) =>
        Effect.succeed(
          HttpServerResponse.text(error.message, { status: 404, headers: PORT_REFUSED_HEADERS }),
        ),
      PreviewTunnelBusyError: (error) =>
        Effect.succeed(HttpServerResponse.text(error.message, { status: 429 })),
    }),
  );
});

const PORT_REFUSED_HEADERS = { [PREVIEW_TUNNEL_PORT_REFUSED_HEADER]: "1" };
const DISABLED_HEADERS = { [PREVIEW_TUNNEL_DISABLED_HEADER]: "1" };

export const routeLayer = HttpRouter.add("GET", PREVIEW_TUNNEL_ROUTE, handler);

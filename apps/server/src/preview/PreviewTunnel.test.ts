import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthTerminalOperateScope,
  type AuthEnvironmentScope,
} from "@noli/contracts/auth";
import { ThreadId } from "@noli/contracts/baseSchemas";
import type { ManagedPolicySummary } from "@noli/contracts/managedPolicy";
import * as NodeNet from "node:net";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ContainerPreviews from "../containers/ContainerPreviews.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as PreviewTunnel from "./PreviewTunnel.ts";
import * as MeshIngress from "../mesh/MeshIngress.ts";

const listen = (onConnection: (socket: NodeNet.Socket) => void) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{ server: NodeNet.Server; sockets: Set<NodeNet.Socket> }>((resolve) => {
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((socket) => {
            sockets.add(socket);
            onConnection(socket);
          });
          server.listen(0, "127.0.0.1", () => resolve({ server, sockets }));
        }),
    ),
    ({ server, sockets }) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            for (const socket of sockets) socket.destroy();
            server.close(() => resolve());
          }),
      ),
  ).pipe(Effect.map(({ server }) => ({ port: (server.address() as NodeNet.AddressInfo).port })));

/** Previews of a container whose broker dials the given port in place of the container's own. */
const layerContainer = (port: number) =>
  ContainerPreviews.layer.pipe(
    Layer.provide(
      Layer.succeed(
        ContainerPreviews.ContainerPreviewBroker,
        ContainerPreviews.ContainerPreviewBroker.of({
          open: () =>
            Effect.acquireRelease(
              Effect.sync(() => ({
                reply: { ok: true },
                socket: NodeNet.createConnection(port, "127.0.0.1"),
              })),
              ({ socket }) => Effect.sync(() => socket.destroy()),
            ),
        }),
      ),
    ),
  );

/** Serves the tunnel route with real settings, auth, and session store over SQLite. */
const serveTunnel = (options?: {
  /** Where the container's port answers on this machine; absent when the server has no containers. */
  readonly containerPort?: number;
  readonly enablePreviewTunnel?: boolean;
  readonly managedPolicy?: ManagedPolicySummary;
}) =>
  Effect.gen(function* () {
    const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
    const layerConfig = ServerConfig.layerTest(process.cwd(), {
      prefix: "noli-preview-tunnel-",
    }).pipe(Layer.provide(layerNode));
    const layerDatabase = SqlitePersistence.layerMemory;
    const layerSecretStore = ServerSecretStore.layer.pipe(
      Layer.provide(layerConfig),
      Layer.provide(layerNode),
    );
    const layerAuth = EnvironmentAuth.layer.pipe(
      Layer.provide(MeshIngress.layerNone),
      Layer.provide(ManagedPolicy.layerTest()),
      Layer.provide(layerSecretStore),
      Layer.provide(ServerEnvironment.layerIdentity),
      Layer.provide(layerConfig),
      Layer.provideMerge(layerDatabase),
      Layer.provide(layerNode),
    );
    const settingsLayer = ServerSettings.layerTest(
      { enablePreviewTunnel: options?.enablePreviewTunnel ?? true },
      options?.managedPolicy,
    );
    const services = yield* Layer.build(
      HttpRouter.serve(PreviewTunnel.routeLayer, { disableListenLog: true }).pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provideMerge(PreviewTunnel.layer.pipe(Layer.provideMerge(settingsLayer))),
        Layer.provideMerge(
          options?.containerPort === undefined
            ? Layer.empty
            : layerContainer(options.containerPort),
        ),
        Layer.provideMerge(layerAuth),
      ),
    );
    const auth = Context.get(services, EnvironmentAuth.EnvironmentAuth);
    const settings = Context.get(services, ServerSettings.ServerSettingsService);
    const previews = Context.getOption(services, ContainerPreviews.ContainerPreviews);
    const origin = new URL(
      HttpServer.formatAddress(Context.get(services, HttpServer.HttpServer).address),
    );
    const ticketFor = (
      scopes: ReadonlyArray<AuthEnvironmentScope> = [
        AuthOrchestrationReadScope,
        AuthTerminalOperateScope,
      ],
    ) =>
      Effect.gen(function* () {
        const session = yield* auth.issueSession({ scopes });
        const { ticket } = yield* auth.issueWebSocketTicket(session, { use: "media" });
        return { sessionId: session.sessionId, ticket: Redacted.value(ticket) };
      });
    return {
      origin: `ws://${origin.host}`,
      port: Number(origin.port),
      auth,
      settings,
      previews,
      ticketFor,
    };
  });

const openTunnel = (url: string) =>
  Effect.acquireRelease(
    Effect.sync(() => new NodeWS.WebSocket(url)),
    (socket) => Effect.sync(() => socket.terminate()),
  );

/** How the route turned down a tunnel: its status, and whether it marked the port as the reason. */
const refusal = (client: NodeWS.WebSocket) =>
  Effect.promise(
    () =>
      new Promise<{ status: number | undefined; portRefused: boolean }>((resolve, reject) => {
        client.on("unexpected-response", (_request, response) =>
          resolve({
            status: response.statusCode,
            portRefused:
              response.headers[PreviewTunnel.PREVIEW_TUNNEL_PORT_REFUSED_HEADER] !== undefined,
          }),
        );
        client.on("open", () => reject(new Error("tunnel opened")));
        client.on("error", reject);
      }),
  );

it.effect("pipes bytes both ways between the WebSocket and the loopback port", () =>
  Effect.gen(function* () {
    const upstreamReceived: number[] = [];
    const upstream = yield* listen((socket) => {
      socket.write(Uint8Array.of(0x10, 0x11));
      socket.on("data", (chunk) => {
        upstreamReceived.push(...chunk);
        socket.write(Buffer.concat([Uint8Array.of(0xee), chunk]));
      });
    });
    const tunnel = yield* serveTunnel();
    const { ticket } = yield* tunnel.ticketFor();
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?port=${upstream.port}&wsTicket=${ticket}`,
    );
    const clientReceived: number[] = [];
    const done = Promise.withResolvers<void>();
    client.on("error", done.reject);
    client.on("message", (data: Buffer) => {
      clientReceived.push(...data);
      if (clientReceived.length === 2) client.send(Uint8Array.of(0x01, 0x02, 0x03));
      if (clientReceived.length === 6) done.resolve();
    });
    yield* Effect.promise(() => done.promise);
    expect(upstreamReceived).toEqual([0x01, 0x02, 0x03]);
    expect(clientReceived).toEqual([0x10, 0x11, 0xee, 0x01, 0x02, 0x03]);
  }),
);

it.effect.each([
  { case: "the server's own port", target: "self", ticket: "operator", portRefused: true },
  {
    case: "a session without terminal:operate",
    target: "listed",
    ticket: "reader",
    portRefused: false,
  },
] as const)("refuses $case with 403 before dialling", ({ target, ticket, portRefused }) =>
  Effect.gen(function* () {
    let dialled = 0;
    const countDial = (socket: NodeNet.Socket) => {
      dialled++;
      socket.destroy();
    };
    const listed = yield* listen(countDial);
    const tunnel = yield* serveTunnel();
    const { ticket: issued } = yield* tunnel.ticketFor(
      ticket === "reader"
        ? [AuthOrchestrationReadScope]
        : [AuthOrchestrationReadScope, AuthTerminalOperateScope],
    );
    const port = { listed: listed.port, self: tunnel.port }[target];
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?port=${port}&wsTicket=${issued}`,
    );
    const response = yield* refusal(client);
    expect(response).toEqual({ status: 403, portRefused });
    expect(dialled).toBe(0);
  }),
);

it.effect("closes an open tunnel when its session is revoked", () =>
  Effect.gen(function* () {
    const upstreamClosed = Promise.withResolvers<void>();
    const upstream = yield* listen((socket) => socket.on("close", () => upstreamClosed.resolve()));
    const tunnel = yield* serveTunnel();
    const { sessionId, ticket } = yield* tunnel.ticketFor();
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?port=${upstream.port}&wsTicket=${ticket}`,
    );
    yield* Effect.promise(() => new Promise((resolve) => client.once("open", resolve)));
    const clientClosed = new Promise((resolve) => client.once("close", resolve));
    yield* tunnel.auth.revokeSession(sessionId);
    yield* Effect.promise(() => Promise.all([clientClosed, upstreamClosed.promise]));
  }),
);

it.effect("never dials this machine for a container's port", () =>
  Effect.gen(function* () {
    let dialled = 0;
    const listed = yield* listen((socket) => {
      dialled++;
      socket.destroy();
    });
    const tunnel = yield* serveTunnel();
    for (const query of [
      `threadId=thread-1&port=${listed.port}`,
      `threadId=&port=${listed.port}`,
    ]) {
      const { ticket } = yield* tunnel.ticketFor();
      const client = yield* openTunnel(
        `${tunnel.origin}/api/preview/tunnel?${query}&wsTicket=${ticket}`,
      );
      const { status } = yield* refusal(client);
      expect(status).toBe(query.startsWith("threadId=&") ? 400 : 404);
    }
    expect(dialled).toBe(0);
  }),
);

it.effect("carries a container's port, and closes with the container", () =>
  Effect.gen(function* () {
    const upstreamClosed = Promise.withResolvers<void>();
    const container = yield* listen((socket) => {
      socket.write("container");
      socket.on("close", () => upstreamClosed.resolve());
    });
    const tunnel = yield* serveTunnel({ containerPort: container.port });
    const { ticket } = yield* tunnel.ticketFor();
    // The container's own 3000, whatever this machine has there.
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?threadId=thread-1&port=3000&wsTicket=${ticket}`,
    );
    const first = yield* Effect.promise(
      () => new Promise<string>((resolve) => client.once("message", (data) => resolve(`${data}`))),
    );
    expect(first).toBe("container");
    const clientClosed = new Promise((resolve) => client.once("close", resolve));
    const previews = Option.getOrThrow(tunnel.previews);
    yield* previews.closeThread(ThreadId.make("thread-1"));
    yield* Effect.promise(() => Promise.all([clientClosed, upstreamClosed.promise]));
  }),
);

it.effect.each([
  { case: "the setting", enabled: false, policy: undefined },
  {
    case: "a policy, whatever the setting",
    enabled: true,
    policy: {
      organization: "Example Corp",
      lockedSettings: [],
      limits: { previewTunnel: false },
    } satisfies ManagedPolicySummary,
  },
])("refuses every tunnel with 403 when $case turns it off", ({ enabled, policy }) =>
  Effect.gen(function* () {
    let dialled = 0;
    const listed = yield* listen((socket) => {
      dialled++;
      socket.destroy();
    });
    const tunnel = yield* serveTunnel({
      enablePreviewTunnel: enabled,
      ...(policy === undefined ? {} : { managedPolicy: policy }),
    });
    const { ticket } = yield* tunnel.ticketFor();
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?port=${listed.port}&wsTicket=${ticket}`,
    );
    const status = yield* Effect.promise(
      () =>
        new Promise<{ status: number | undefined; disabled: boolean }>((resolve, reject) => {
          client.on("unexpected-response", (_request, response) =>
            resolve({
              status: response.statusCode,
              disabled:
                response.headers[PreviewTunnel.PREVIEW_TUNNEL_DISABLED_HEADER] !== undefined,
            }),
          );
          client.on("open", () => reject(new Error("tunnel opened")));
          client.on("error", reject);
        }),
    );
    expect(status).toEqual({ status: 403, disabled: true });
    expect(dialled).toBe(0);
  }),
);

it.effect("closes an open tunnel when the setting turns it off", () =>
  Effect.gen(function* () {
    const upstreamClosed = Promise.withResolvers<void>();
    const upstream = yield* listen((socket) => socket.on("close", () => upstreamClosed.resolve()));
    const tunnel = yield* serveTunnel();
    const { ticket } = yield* tunnel.ticketFor();
    const client = yield* openTunnel(
      `${tunnel.origin}/api/preview/tunnel?port=${upstream.port}&wsTicket=${ticket}`,
    );
    yield* Effect.promise(() => new Promise((resolve) => client.once("open", resolve)));
    const clientClosed = new Promise((resolve) => client.once("close", resolve));
    yield* tunnel.settings.updateSettings({ enablePreviewTunnel: false });
    yield* Effect.promise(() => Promise.all([clientClosed, upstreamClosed.promise]));
  }),
);

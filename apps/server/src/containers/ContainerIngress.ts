// oxlint-disable effecttsgo/node-builtin-import -- ContainerIngress mirrors MeshIngress: it reads host-stamped socket prefaces and hands MCP sockets to node:http.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerConfinement } from "@noli/contracts/containers";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { MCP_HTTP_PATH } from "../httpCors.ts";
import { listenAtMeshEndpoint } from "../mesh/meshEndpoint.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const PREFACE_LIMIT_BYTES = 1024;
const PREFACE_TIMEOUT_MS = 3_000;
const AUTH_BODY_LIMIT_BYTES = 64 * 1024;

export interface ContainerIngressIdentity {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly confinement: ContainerConfinement;
}

export interface ContainerProviderAuthDecision {
  readonly allowed: boolean;
  readonly denyStatus?: number | undefined;
  readonly denyReason?: string | undefined;
  readonly injectHeaders?: Readonly<Record<string, string>> | undefined;
  readonly stripHeaders?: ReadonlyArray<string> | undefined;
  readonly upstreamBaseUrl?: string | undefined;
}

export interface ContainerProviderAuthBinding {
  readonly generation: number;
  readonly allowedHosts: ReadonlySet<string>;
  readonly authorize: (input: {
    readonly host: string;
    readonly method: string;
    readonly path: string;
  }) => Promise<ContainerProviderAuthDecision>;
}

const IngressPrefaceSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(1),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    channel: Schema.Literals(["mcp", "authorize-provider"]),
  }),
);
const decodeIngressPreface = Schema.decodeUnknownOption(IngressPrefaceSchema);

const ProviderAuthRequestSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(1),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    host: Schema.NonEmptyString,
    method: Schema.NonEmptyString,
    path: Schema.NonEmptyString,
  }),
);
const decodeProviderAuthRequest = Schema.decodeUnknownOption(ProviderAuthRequestSchema);

/** Exact HTTP method + path pairs allowed through the M1 Claude scoped-TLS provider gateway. */
export const CLAUDE_GATEWAY_ALLOWED_ENDPOINTS: ReadonlyMap<string, ReadonlySet<string>> = new Map([
  ["/v1/messages", new Set(["POST"])],
  ["/v1/messages/count_tokens", new Set(["POST"])],
  ["/v1/complete", new Set(["POST"])],
  ["/v1/models", new Set(["GET"])],
  ["/api/oauth/profile", new Set(["GET"])],
  ["/api/oauth/claude_cli/roles", new Set(["GET"])],
  ["/api/oauth/claude_cli/client_data", new Set(["GET"])],
]);

export const isAllowedClaudeGatewayPath = (rawPath: string, method = "POST"): boolean => {
  const queryIndex = rawPath.indexOf("?");
  const pathname = queryIndex >= 0 ? rawPath.slice(0, queryIndex) : rawPath;
  const methods = CLAUDE_GATEWAY_ALLOWED_ENDPOINTS.get(pathname);
  return methods !== undefined && methods.has(method.toUpperCase());
};

/**
 * Decodes and normalizes a request URL the same way MeshHttp's ingress gate does so encoded
 * slashes or trailing slashes cannot bypass the `/mcp`-only container HTTP gate.
 */
export const routedContainerIngressPath = (url: string): string | null => {
  try {
    const path = decodeURIComponent(url.split(/[?#;]/, 1)[0] ?? "").replace(/\/{2,}/g, "/");
    return path.length > 1 && path.endsWith("/") ? path.slice(0, -1) : path;
  } catch {
    return null;
  }
};

export const isAllowedContainerIngressRequest = (method: string, url: string): boolean => {
  const path = routedContainerIngressPath(url);
  if (path !== MCP_HTTP_PATH) return false;
  return method === "POST" || method === "GET" || method === "DELETE";
};

export class ContainerIngress extends Context.Service<
  ContainerIngress,
  {
    /**
     * Unspoofable container identity for an MCP HTTP request arriving from `noli-container-broker`.
     * Nothing inside the container can set or clear this because only the host broker speaks to
     * the owner-only ingress socket.
     */
    readonly identityOf: (
      request: HttpServerRequest.HttpServerRequest,
    ) => Option.Option<ContainerIngressIdentity>;
    /** Serves container MCP streams through the main HTTP stack (denying HTTP upgrades). */
    readonly attach: (server: NodeHttp.Server) => void;
    /** Binds a thread's host-side provider credential resolver for `/authorize-provider`. */
    readonly registerProviderBinding: (
      threadId: ThreadId,
      binding: ContainerProviderAuthBinding,
    ) => Effect.Effect<void>;
    readonly unregisterProviderBinding: (threadId: ThreadId) => Effect.Effect<void>;
    /** Immediately tears down every live ingress socket for a stopped, detached, or tainted thread. */
    readonly closeThread: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerIngress") {}

const forbiddenResponse = HttpServerResponse.jsonUnsafe(
  { error: "container_route_forbidden", message: "Containers may reach only /mcp." },
  { status: 403, headers: { "cache-control": "no-store" } },
);

/**
 * Global HTTP gate paired with `MeshHttp.layerIngressGate` in `server.ts`.
 * Any HTTP request arriving on a ContainerIngress socket is strictly restricted to `/mcp`
 * (blocking `/mcp/up/*`, `/api/*`, `/ws`, `/oauth/*`, `/assets/*`, and SPA routes).
 */
export const layerIngressGate = HttpRouter.middleware(
  (httpEffect) =>
    Effect.flatMap(Effect.serviceOption(ContainerIngress), (maybeIngress) => {
      if (Option.isNone(maybeIngress)) return httpEffect;
      return Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) => {
        const identity = maybeIngress.value.identityOf(request);
        if (Option.isNone(identity)) return httpEffect;
        return isAllowedContainerIngressRequest(request.method, request.url)
          ? httpEffect
          : Effect.succeed(forbiddenResponse);
      });
    }),
  { global: true },
);

const readBoundedBody = (req: NodeHttp.IncomingMessage, limit: number): Promise<string | null> =>
  new Promise((resolve) => {
    const chunks: Array<Buffer> = [];
    let total = 0;
    req.on("data", (chunk: Buffer) => {
      total += chunk.length;
      if (total > limit) {
        req.destroy();
        resolve(null);
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", () => resolve(null));
  });

const make = Effect.gen(function* () {
  const paths = yield* ContainerPaths.ContainerPaths;
  const identities = new WeakMap<NodeNet.Socket, ContainerIngressIdentity>();
  const liveSockets = new Map<string, Set<NodeNet.Socket>>();
  const providerBindings = new Map<string, ContainerProviderAuthBinding>();
  let mcpHttpServer: NodeHttp.Server | undefined;

  const safeJsonReply = (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    status: number,
    payload: unknown,
  ) => {
    if (req.socket.destroyed || res.writableEnded) return;
    res.writeHead(status, { "content-type": "application/json", connection: "close" });
    res.end(JSON.stringify(payload));
  };

  const authHttpServer = NodeHttp.createServer((req, res) => {
    const socketIdentity = identities.get(req.socket);
    if (
      socketIdentity === undefined ||
      req.method !== "POST" ||
      req.url !== "/authorize-provider"
    ) {
      safeJsonReply(req, res, 403, {
        allowed: false,
        deny_reason: "invalid ingress authorization request",
      });
      return;
    }

    void (async () => {
      const raw = await readBoundedBody(req, AUTH_BODY_LIMIT_BYTES);
      if (raw === null) {
        safeJsonReply(req, res, 400, {
          allowed: false,
          deny_reason: "request body invalid or too large",
        });
        return;
      }
      const parsed = decodeProviderAuthRequest(raw);
      if (Option.isNone(parsed)) {
        safeJsonReply(req, res, 400, {
          allowed: false,
          deny_reason: "malformed provider auth payload",
        });
        return;
      }
      const payload = parsed.value;
      if (
        payload.thread_id !== socketIdentity.threadId ||
        payload.generation !== socketIdentity.generation
      ) {
        safeJsonReply(req, res, 403, {
          allowed: false,
          deny_reason: "container identity mismatch",
        });
        return;
      }
      const binding = providerBindings.get(socketIdentity.threadId);
      if (binding === undefined || binding.generation !== socketIdentity.generation) {
        safeJsonReply(req, res, 403, {
          allowed: false,
          deny_reason: "no active provider binding for thread",
        });
        return;
      }
      const host = payload.host.toLowerCase();
      if (!binding.allowedHosts.has(host)) {
        safeJsonReply(req, res, 403, {
          allowed: false,
          deny_reason: `provider host ${host} not allowed`,
        });
        return;
      }
      try {
        const decision = await binding.authorize({
          host,
          method: payload.method,
          path: payload.path,
        });
        safeJsonReply(req, res, 200, {
          allowed: decision.allowed,
          ...(decision.denyStatus === undefined ? {} : { deny_status: decision.denyStatus }),
          ...(decision.denyReason === undefined ? {} : { deny_reason: decision.denyReason }),
          ...(decision.injectHeaders === undefined
            ? {}
            : { inject_headers: decision.injectHeaders }),
          ...(decision.stripHeaders === undefined ? {} : { strip_headers: decision.stripHeaders }),
          ...(decision.upstreamBaseUrl === undefined
            ? {}
            : { upstream_base_url: decision.upstreamBaseUrl }),
        });
      } catch (cause) {
        safeJsonReply(req, res, 502, {
          allowed: false,
          deny_status: 502,
          deny_reason: cause instanceof Error ? cause.message : "credential lookup failed",
        });
      }
    })();
  });

  yield* Effect.addFinalizer(() => Effect.sync(() => authHttpServer.close()));

  const accept = (socket: NodeNet.Socket) => {
    let received = Buffer.alloc(0);
    socket.setTimeout(PREFACE_TIMEOUT_MS, () => socket.destroy());
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if (newline < 0) {
        if (received.length > PREFACE_LIMIT_BYTES) socket.destroy();
        return;
      }
      socket.setTimeout(0);
      socket.off("data", onData);
      const parsed = decodeIngressPreface(received.subarray(0, newline).toString("utf8"));
      if (Option.isNone(parsed) || newline > PREFACE_LIMIT_BYTES) {
        socket.destroy();
        return;
      }
      const { thread_id: rawThreadId, generation, confinement, channel } = parsed.value;
      const threadId = rawThreadId as ThreadId;
      const targetServer = channel === "mcp" ? mcpHttpServer : authHttpServer;
      if (targetServer === undefined) {
        socket.destroy();
        return;
      }
      identities.set(socket, { threadId, generation, confinement });
      const sockets = liveSockets.get(threadId) ?? new Set();
      liveSockets.set(threadId, sockets.add(socket));
      socket.once("close", () => {
        sockets.delete(socket);
        if (sockets.size === 0 && liveSockets.get(threadId) === sockets) {
          liveSockets.delete(threadId);
        }
      });
      const rest = received.subarray(newline + 1);
      if (rest.length > 0) socket.unshift(rest);
      targetServer.emit("connection", socket);
    };
    socket.on("data", onData);
    socket.once("error", () => socket.destroy());
  };

  yield* listenAtMeshEndpoint(paths.ingressSocketPath, accept);

  return ContainerIngress.of({
    identityOf: (request) =>
      Option.fromNullishOr(identities.get(NodeHttpServerRequest.toIncomingMessage(request).socket)),
    attach: (server) => {
      mcpHttpServer = server;
      // Intercept HTTP Upgrade events before listener dispatch so downstream WebSocket handlers
      // never execute on ContainerIngress sockets (prependListener alone does not halt emit).
      const originalEmit = server.emit.bind(server) as (
        event: string | symbol,
        ...args: ReadonlyArray<unknown>
      ) => boolean;
      server.emit = ((event: string | symbol, ...args: ReadonlyArray<unknown>) => {
        if (event === "upgrade") {
          const req = args[0] as NodeHttp.IncomingMessage | undefined;
          const socket = args[1] as NodeNet.Socket | undefined;
          if (req !== undefined && identities.has(req.socket)) {
            socket?.destroy();
            return true;
          }
        }
        return originalEmit(event, ...args);
      }) as typeof server.emit;
    },
    registerProviderBinding: Effect.fn("ContainerIngress.registerProviderBinding")(
      (threadId: ThreadId, binding: ContainerProviderAuthBinding) =>
        Effect.sync(() => {
          providerBindings.set(threadId, binding);
        }),
    ),
    unregisterProviderBinding: Effect.fn("ContainerIngress.unregisterProviderBinding")(
      (threadId: ThreadId) =>
        Effect.sync(() => {
          providerBindings.delete(threadId);
        }),
    ),
    closeThread: Effect.fn("ContainerIngress.closeThread")((threadId: ThreadId) =>
      Effect.sync(() => {
        providerBindings.delete(threadId);
        for (const socket of liveSockets.get(threadId) ?? []) socket.destroy();
      }),
    ),
  });
});

export const layer = Layer.effect(ContainerIngress, make);

export const layerNone = Layer.succeed(
  ContainerIngress,
  ContainerIngress.of({
    identityOf: () => Option.none(),
    attach: () => {},
    registerProviderBinding: Effect.fn("ContainerIngress.registerProviderBinding")(function* () {}),
    unregisterProviderBinding: Effect.fn("ContainerIngress.unregisterProviderBinding")(
      function* () {},
    ),
    closeThread: Effect.fn("ContainerIngress.closeThread")(function* () {}),
  }),
);

// oxlint-disable effecttsgo/node-builtin-import -- ContainerIngress mirrors MeshIngress: it reads host-stamped socket prefaces and hands MCP sockets to node:http.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerConfinement } from "@noli/contracts/containers";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { MCP_HTTP_PATH } from "../httpCors.ts";
import { listenAtMeshEndpoint } from "../mesh/meshEndpoint.ts";
import {
  ANTIGRAVITY_CLOUD_CODE_MANIFEST,
  type CloudCodeManifest,
  CLOUD_CODE_HOSTS,
  isAllowedCloudCodeRequest,
} from "./cloudCodeManifest.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const PREFACE_LIMIT_BYTES = 1024;
const PREFACE_TIMEOUT_MS = 3_000;
const AUTH_BODY_LIMIT_BYTES = 64 * 1024;
const GIT_AUTH_TIMEOUT_MS = 8_000;
const MODEL_AUTH_TIMEOUT_MS = 8_000;

export const INGRESS_PROTOCOL_VERSION = 1;

export type ContainerIngressChannel =
  | "mcp"
  | "authorize-provider"
  | "authorize-git"
  | "git-push-result"
  | "authorize-model";

export interface ContainerIngressIdentity {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly confinement: ContainerConfinement;
  readonly channel: ContainerIngressChannel;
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
  /** WebSocket upgrades on provider gateways are denied by default unless explicitly enabled. */
  readonly allowWebSocketUpgrade?: boolean | undefined;
  /** The Cloud Code operations this binding may make. Absent means Noli's own recorded list. */
  readonly cloudCodeManifest?: CloudCodeManifest | undefined;
  readonly authorize: (input: {
    readonly host: string;
    readonly method: string;
    readonly path: string;
    readonly upgrade?: "websocket" | undefined;
  }) => Promise<ContainerProviderAuthDecision>;
}

export interface ContainerGitRefUpdate {
  readonly ref: string;
  readonly kind: "create" | "update" | "delete";
  readonly old_oid: string;
  readonly new_oid: string;
}

export interface ContainerGitAuthInput {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly host: string;
  readonly repoPath: string;
  readonly service: "git-upload-pack" | "git-receive-pack";
  readonly isPush: boolean;
  readonly isProbe: boolean;
  readonly method?: string | undefined;
  readonly path?: string | undefined;
  readonly isInfoRefs?: boolean | undefined;
  readonly refUpdates: ReadonlyArray<ContainerGitRefUpdate>;
  readonly pushOptions: ReadonlyArray<string>;
}

export interface ContainerGitAuthDecision {
  readonly allowed: boolean;
  readonly denyStatus?: number | undefined;
  readonly denyReason?: string | undefined;
  readonly pushId?: string | undefined;
  readonly injectHeaders?: Readonly<Record<string, string>> | undefined;
  readonly stripHeaders?: ReadonlyArray<string> | undefined;
  readonly upstreamBaseUrl?: string | undefined;
  readonly allowPrivateUpstream?: boolean | undefined;
  readonly maxRequestBytes?: number | undefined;
  readonly maxResponseBytes?: number | undefined;
}

export interface ContainerGitPushResultInput {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly pushId: string;
  readonly confirmedRefs: ReadonlyArray<ContainerGitRefUpdate>;
}

export interface ContainerGitPushResultOutcome {
  readonly ok: boolean;
  readonly error?: string | undefined;
}

export interface ContainerGitAuthBinding {
  readonly generation: number;
  readonly authorizeGit: (input: ContainerGitAuthInput) => Effect.Effect<ContainerGitAuthDecision>;
  readonly recordPushResult: (
    input: ContainerGitPushResultInput,
  ) => Effect.Effect<ContainerGitPushResultOutcome>;
}

export interface ContainerModelAuthInput {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly serverId: string;
  readonly method: string;
  readonly rawTarget: string;
  readonly upgrade?: "websocket" | undefined;
}

export interface ContainerModelAuthDecision {
  readonly allowed: boolean;
  readonly denyStatus?: number | undefined;
  readonly denyReason?: string | undefined;
  readonly upstreamUrl?: string | undefined;
  readonly injectHeaders?: Readonly<Record<string, string>> | undefined;
  readonly stripHeaders?: ReadonlyArray<string> | undefined;
  readonly allowLoopbackDial?: boolean | undefined;
  readonly dialIp?: string | undefined;
  readonly dialPort?: number | undefined;
  readonly maxFirstByteTimeoutMs?: number | undefined;
  /** Optional teardown hook run after the JSON decision has finished flushing onto the socket. */
  readonly afterReply?: Effect.Effect<void> | undefined;
}

export interface ContainerModelAuthBinding {
  readonly generation: number;
  readonly serverId: string;
  readonly authorizeModel: (
    input: ContainerModelAuthInput,
  ) => Effect.Effect<ContainerModelAuthDecision>;
}

const IngressPrefaceSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(INGRESS_PROTOCOL_VERSION),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    channel: Schema.Literals([
      "mcp",
      "authorize-provider",
      "authorize-git",
      "git-push-result",
      "authorize-model",
    ]),
  }),
);
const decodeIngressPreface = Schema.decodeUnknownOption(IngressPrefaceSchema);

const ProviderAuthRequestSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(INGRESS_PROTOCOL_VERSION),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    host: Schema.NonEmptyString,
    method: Schema.NonEmptyString,
    path: Schema.NonEmptyString,
    upgrade: Schema.optionalKey(Schema.Literal("websocket")),
  }),
);
const decodeProviderAuthRequest = Schema.decodeUnknownOption(ProviderAuthRequestSchema);

const GitRefUpdateSchema = Schema.Struct({
  ref: Schema.NonEmptyString,
  kind: Schema.Literals(["create", "update", "delete"]),
  old_oid: Schema.NonEmptyString,
  new_oid: Schema.NonEmptyString,
});

const GitAuthRequestSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(INGRESS_PROTOCOL_VERSION),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    host: Schema.NonEmptyString,
    repo_path: Schema.NonEmptyString,
    service: Schema.Literals(["git-upload-pack", "git-receive-pack"]),
    is_push: Schema.Boolean,
    is_probe: Schema.optionalKey(Schema.Boolean),
    method: Schema.optionalKey(Schema.String),
    path: Schema.optionalKey(Schema.String),
    is_info_refs: Schema.optionalKey(Schema.Boolean),
    ref_updates: Schema.optionalKey(Schema.NullOr(Schema.Array(GitRefUpdateSchema))),
    push_options: Schema.optionalKey(Schema.NullOr(Schema.Array(Schema.String))),
  }),
);
const decodeGitAuthRequest = Schema.decodeUnknownOption(GitAuthRequestSchema);

const GitPushResultRequestSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(INGRESS_PROTOCOL_VERSION),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    push_id: Schema.NonEmptyString,
    confirmed_refs: Schema.NullOr(Schema.Array(GitRefUpdateSchema)),
  }),
);
const decodeGitPushResultRequest = Schema.decodeUnknownOption(GitPushResultRequestSchema);

const ModelAuthRequestSchema = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(INGRESS_PROTOCOL_VERSION),
    thread_id: Schema.NonEmptyString,
    generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
    confinement: Schema.Literal("container"),
    server_id: Schema.NonEmptyString,
    method: Schema.NonEmptyString,
    raw_target: Schema.NonEmptyString,
    upgrade: Schema.optionalKey(Schema.Literal("websocket")),
  }),
);
const decodeModelAuthRequest = Schema.decodeUnknownOption(ModelAuthRequestSchema);

/** Exact HTTP method + path pairs allowed through the M1/M2 Claude scoped-TLS provider gateway. */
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
 * Google's usage logging, which agy contacts whatever its telemetry setting. No harness needs it, so
 * it gets an answer at once instead of a dial, and is never offered to the user as a site to allow.
 */
const TELEMETRY_HOST = "play.googleapis.com";

/** Refusals that hold whichever account or harness a thread runs, decided before any dial. */
export const fixedProviderRefusal = (
  request: { readonly host: string; readonly method: string; readonly path: string },
  manifest: CloudCodeManifest = ANTIGRAVITY_CLOUD_CODE_MANIFEST,
): ContainerProviderAuthDecision | null => {
  const host = request.host.toLowerCase();
  if (host === TELEMETRY_HOST) {
    return { allowed: false, denyStatus: 403, denyReason: "telemetry is off in containers" };
  }
  if (
    CLOUD_CODE_HOSTS.some((candidate) => candidate === host) &&
    !isAllowedCloudCodeRequest(manifest, request)
  ) {
    return {
      allowed: false,
      denyStatus: 403,
      denyReason: `provider request denied by policy: ${request.method.toUpperCase()} ${
        request.path.split("?", 1)[0]
      } is not a recorded Cloud Code operation`,
    };
  }
  return null;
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
    /**
     * With `held`, only that binding gives way, to `successor` when there is one: another harness
     * may have taken the thread's gateway since.
     */
    readonly unregisterProviderBinding: (
      threadId: ThreadId,
      held?: {
        readonly binding: ContainerProviderAuthBinding;
        readonly successor?: ContainerProviderAuthBinding | undefined;
      },
    ) => Effect.Effect<void>;
    /** Binds a thread's host-side Git gateway authorizer for `/authorize-git` and `/git-push-result`. */
    readonly registerGitBinding: (
      threadId: ThreadId,
      binding: ContainerGitAuthBinding,
    ) => Effect.Effect<void>;
    readonly unregisterGitBinding: (threadId: ThreadId) => Effect.Effect<void>;
    /** Binds a thread's host-side named model-server authorizer for `/authorize-model`. */
    readonly registerModelBinding?: (
      threadId: ThreadId,
      binding: ContainerModelAuthBinding,
    ) => Effect.Effect<void>;
    readonly unregisterModelBinding?: (threadId: ThreadId) => Effect.Effect<void>;
    /** Tears down live `/authorize-model` sockets for a thread upon account/approval revocation. */
    readonly closeModelStreamsForThread?: (threadId: ThreadId) => Effect.Effect<void>;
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
  const services = yield* Effect.context<never>();
  const runPromise = Effect.runPromiseWith(services);
  const identities = new WeakMap<NodeNet.Socket, ContainerIngressIdentity>();
  const liveSockets = new Map<string, Set<NodeNet.Socket>>();
  const liveModelSockets = new Map<string, Set<NodeNet.Socket>>();
  const providerBindings = new Map<string, ContainerProviderAuthBinding>();
  const gitBindings = new Map<string, ContainerGitAuthBinding>();
  const modelBindings = new Map<string, ContainerModelAuthBinding>();
  let mcpHttpServer: NodeHttp.Server | undefined;

  const detachModelSocket = (threadId: ThreadId, socket: NodeNet.Socket) => {
    const sockets = liveModelSockets.get(threadId);
    if (sockets === undefined) return;
    sockets.delete(socket);
    if (sockets.size === 0) {
      liveModelSockets.delete(threadId);
    }
  };

  const safeJsonReply = (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    status: number,
    payload: unknown,
    onFinished?: () => void,
  ) => {
    if (req.socket.destroyed || res.writableEnded) {
      onFinished?.();
      return;
    }
    if (onFinished !== undefined) {
      let called = false;
      const done = () => {
        if (called) return;
        called = true;
        onFinished();
      };
      res.once("finish", done);
      res.once("close", done);
    }
    const body = JSON.stringify(payload);
    res.writeHead(status, {
      "content-type": "application/json",
      "content-length": String(Buffer.byteLength(body, "utf8")),
      connection: "close",
    });
    res.end(body);
  };

  const handleAuthorizeProvider = async (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    socketIdentity: ContainerIngressIdentity,
  ) => {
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
    const refusal = fixedProviderRefusal(
      payload,
      binding?.generation === socketIdentity.generation ? binding.cloudCodeManifest : undefined,
    );
    if (refusal !== null) {
      safeJsonReply(req, res, 200, {
        allowed: false,
        deny_status: refusal.denyStatus,
        deny_reason: refusal.denyReason,
      });
      return;
    }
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
    if (payload.upgrade === "websocket" && binding.allowWebSocketUpgrade !== true) {
      safeJsonReply(req, res, 200, {
        allowed: false,
        deny_status: 403,
        deny_reason: "websocket upgrade denied by provider gateway policy",
      });
      return;
    }
    try {
      const decision = await binding.authorize({
        host,
        method: payload.method,
        path: payload.path,
        ...(payload.upgrade === undefined ? {} : { upgrade: payload.upgrade }),
      });
      safeJsonReply(req, res, 200, {
        allowed: decision.allowed,
        ...(decision.denyStatus === undefined ? {} : { deny_status: decision.denyStatus }),
        ...(decision.denyReason === undefined ? {} : { deny_reason: decision.denyReason }),
        ...(decision.injectHeaders === undefined ? {} : { inject_headers: decision.injectHeaders }),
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
  };

  const handleAuthorizeGit = async (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    socketIdentity: ContainerIngressIdentity,
  ) => {
    const raw = await readBoundedBody(req, AUTH_BODY_LIMIT_BYTES);
    if (raw === null) {
      safeJsonReply(req, res, 400, {
        allowed: false,
        deny_status: 400,
        deny_reason: "git authorization body invalid or too large",
      });
      return;
    }
    const parsed = decodeGitAuthRequest(raw);
    if (Option.isNone(parsed)) {
      safeJsonReply(req, res, 400, {
        allowed: false,
        deny_status: 400,
        deny_reason: "malformed git authorization payload",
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
        deny_status: 403,
        deny_reason: "container identity mismatch",
      });
      return;
    }
    const binding = gitBindings.get(socketIdentity.threadId);
    if (binding === undefined || binding.generation !== socketIdentity.generation) {
      safeJsonReply(req, res, 403, {
        allowed: false,
        deny_status: 403,
        deny_reason: "no active git authorization binding for thread",
      });
      return;
    }
    try {
      const maybeDecision = await runPromise(
        binding
          .authorizeGit({
            threadId: socketIdentity.threadId,
            generation: socketIdentity.generation,
            host: payload.host.toLowerCase(),
            repoPath: payload.repo_path,
            service: payload.service,
            isPush: payload.is_push,
            isProbe: payload.is_probe === true,
            ...(payload.method === undefined ? {} : { method: payload.method }),
            ...(payload.path === undefined ? {} : { path: payload.path }),
            ...(payload.is_info_refs === undefined ? {} : { isInfoRefs: payload.is_info_refs }),
            refUpdates: payload.ref_updates ?? [],
            pushOptions: payload.push_options ?? [],
          })
          .pipe(Effect.timeoutOption(Duration.millis(GIT_AUTH_TIMEOUT_MS))),
      );
      if (Option.isNone(maybeDecision)) {
        safeJsonReply(req, res, 502, {
          allowed: false,
          deny_status: 502,
          deny_reason: "git authorization timed out",
        });
        return;
      }
      const decision = maybeDecision.value;
      safeJsonReply(req, res, 200, {
        allowed: decision.allowed,
        ...(decision.denyStatus === undefined ? {} : { deny_status: decision.denyStatus }),
        ...(decision.denyReason === undefined ? {} : { deny_reason: decision.denyReason }),
        ...(decision.pushId === undefined ? {} : { push_id: decision.pushId }),
        ...(decision.injectHeaders === undefined ? {} : { inject_headers: decision.injectHeaders }),
        ...(decision.stripHeaders === undefined ? {} : { strip_headers: decision.stripHeaders }),
        ...(decision.upstreamBaseUrl === undefined
          ? {}
          : { upstream_base_url: decision.upstreamBaseUrl }),
        ...(decision.allowPrivateUpstream === undefined
          ? {}
          : { allow_private_upstream: decision.allowPrivateUpstream }),
        ...(decision.maxRequestBytes === undefined
          ? {}
          : { max_request_bytes: decision.maxRequestBytes }),
        ...(decision.maxResponseBytes === undefined
          ? {}
          : { max_response_bytes: decision.maxResponseBytes }),
      });
    } catch (cause) {
      safeJsonReply(req, res, 502, {
        allowed: false,
        deny_status: 502,
        deny_reason: cause instanceof Error ? cause.message : "git authorization failed",
      });
    }
  };

  const handleGitPushResult = async (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    socketIdentity: ContainerIngressIdentity,
  ) => {
    const raw = await readBoundedBody(req, AUTH_BODY_LIMIT_BYTES);
    if (raw === null) {
      safeJsonReply(req, res, 400, { ok: false, error: "push result body invalid or too large" });
      return;
    }
    const parsed = decodeGitPushResultRequest(raw);
    if (Option.isNone(parsed)) {
      safeJsonReply(req, res, 400, { ok: false, error: "malformed git push result payload" });
      return;
    }
    const payload = parsed.value;
    if (
      payload.thread_id !== socketIdentity.threadId ||
      payload.generation !== socketIdentity.generation
    ) {
      safeJsonReply(req, res, 403, { ok: false, error: "container identity mismatch" });
      return;
    }
    const binding = gitBindings.get(socketIdentity.threadId);
    if (binding === undefined || binding.generation !== socketIdentity.generation) {
      safeJsonReply(req, res, 403, {
        ok: false,
        error: "no active git authorization binding for thread",
      });
      return;
    }
    try {
      const outcome = await runPromise(
        binding.recordPushResult({
          threadId: socketIdentity.threadId,
          generation: socketIdentity.generation,
          pushId: payload.push_id,
          confirmedRefs: payload.confirmed_refs ?? [],
        }),
      );
      safeJsonReply(req, res, outcome.ok ? 200 : 403, {
        ok: outcome.ok,
        ...(outcome.error === undefined ? {} : { error: outcome.error }),
      });
    } catch (cause) {
      safeJsonReply(req, res, 500, {
        ok: false,
        error: cause instanceof Error ? cause.message : "failed to record git push result",
      });
    }
  };

  const handleAuthorizeModel = async (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
    socketIdentity: ContainerIngressIdentity,
  ) => {
    const raw = await readBoundedBody(req, AUTH_BODY_LIMIT_BYTES);
    if (raw === null) {
      safeJsonReply(req, res, 400, {
        allowed: false,
        deny_status: 400,
        deny_reason: "model authorization body invalid or too large",
      });
      return;
    }
    const parsed = decodeModelAuthRequest(raw);
    if (Option.isNone(parsed)) {
      safeJsonReply(req, res, 400, {
        allowed: false,
        deny_status: 400,
        deny_reason: "malformed model authorization payload",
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
        deny_status: 403,
        deny_reason: "container identity mismatch",
      });
      return;
    }
    if (payload.upgrade === "websocket") {
      safeJsonReply(req, res, 200, {
        allowed: false,
        deny_status: 403,
        deny_reason: "websocket upgrade denied by model gateway policy",
      });
      return;
    }
    const binding = modelBindings.get(socketIdentity.threadId);
    if (binding === undefined || binding.generation !== socketIdentity.generation) {
      safeJsonReply(req, res, 403, {
        allowed: false,
        deny_status: 403,
        deny_reason: "no active model binding for thread",
      });
      return;
    }
    if (binding.serverId !== payload.server_id) {
      safeJsonReply(req, res, 403, {
        allowed: false,
        deny_status: 403,
        deny_reason: "model server id does not match active thread binding",
      });
      return;
    }
    try {
      const maybeDecision = await runPromise(
        binding
          .authorizeModel({
            threadId: socketIdentity.threadId,
            generation: socketIdentity.generation,
            serverId: payload.server_id,
            method: payload.method,
            rawTarget: payload.raw_target,
            ...(payload.upgrade === undefined ? {} : { upgrade: payload.upgrade }),
          })
          .pipe(Effect.timeoutOption(Duration.millis(MODEL_AUTH_TIMEOUT_MS))),
      );
      if (Option.isNone(maybeDecision)) {
        safeJsonReply(req, res, 502, {
          allowed: false,
          deny_status: 502,
          deny_reason: "model authorization timed out",
        });
        return;
      }
      const decision = maybeDecision.value;
      if (decision.afterReply !== undefined) {
        // Detach this reply socket before flushing so closeModelStreamsForThread in afterReply
        // destroys all other live model sockets without abruptly RSTing this connection: close reply.
        detachModelSocket(socketIdentity.threadId, req.socket);
      }
      safeJsonReply(
        req,
        res,
        200,
        {
          allowed: decision.allowed,
          ...(decision.denyStatus === undefined ? {} : { deny_status: decision.denyStatus }),
          ...(decision.denyReason === undefined ? {} : { deny_reason: decision.denyReason }),
          ...(decision.upstreamUrl === undefined ? {} : { upstream_url: decision.upstreamUrl }),
          ...(decision.injectHeaders === undefined
            ? {}
            : { inject_headers: decision.injectHeaders }),
          ...(decision.stripHeaders === undefined ? {} : { strip_headers: decision.stripHeaders }),
          ...(decision.allowLoopbackDial === undefined
            ? {}
            : { allow_loopback_dial: decision.allowLoopbackDial }),
          ...(decision.dialIp === undefined ? {} : { dial_ip: decision.dialIp }),
          ...(decision.dialPort === undefined ? {} : { dial_port: decision.dialPort }),
          ...(decision.maxFirstByteTimeoutMs === undefined
            ? {}
            : { max_first_byte_timeout_ms: decision.maxFirstByteTimeoutMs }),
        },
        decision.afterReply === undefined
          ? undefined
          : () => {
              detachModelSocket(socketIdentity.threadId, req.socket);
              void runPromise(decision.afterReply!.pipe(Effect.ignoreCause));
            },
      );
    } catch (cause) {
      safeJsonReply(req, res, 502, {
        allowed: false,
        deny_status: 502,
        deny_reason: cause instanceof Error ? cause.message : "model authorization failed",
      });
    }
  };

  const authHttpServer = NodeHttp.createServer((req, res) => {
    const socketIdentity = identities.get(req.socket);
    if (socketIdentity === undefined || req.method !== "POST") {
      safeJsonReply(req, res, 403, {
        allowed: false,
        deny_reason: "invalid ingress authorization request",
      });
      return;
    }

    // Bind each ingress channel strictly to its dedicated endpoint (Server v2 §2.2, Addendum #6).
    if (socketIdentity.channel === "authorize-provider" && req.url === "/authorize-provider") {
      void handleAuthorizeProvider(req, res, socketIdentity);
      return;
    }
    if (socketIdentity.channel === "authorize-git" && req.url === "/authorize-git") {
      void handleAuthorizeGit(req, res, socketIdentity);
      return;
    }
    if (socketIdentity.channel === "git-push-result" && req.url === "/git-push-result") {
      void handleGitPushResult(req, res, socketIdentity);
      return;
    }
    if (socketIdentity.channel === "authorize-model" && req.url === "/authorize-model") {
      void handleAuthorizeModel(req, res, socketIdentity);
      return;
    }

    safeJsonReply(req, res, 403, {
      ok: false,
      allowed: false,
      error: "ingress channel does not permit requested endpoint",
      deny_reason: "ingress channel does not permit requested endpoint",
    });
  });

  yield* Effect.addFinalizer(() => Effect.sync(() => authHttpServer.close()));

  const accept = (socket: NodeNet.Socket) => {
    let received: Buffer<ArrayBufferLike> = Buffer.alloc(0);
    socket.setTimeout(PREFACE_TIMEOUT_MS, () => socket.destroy());
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if (newline < 0) {
        if (received.length > PREFACE_LIMIT_BYTES) socket.destroy();
        return;
      }
      socket.pause();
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
      identities.set(socket, { threadId, generation, confinement, channel });
      const sockets = liveSockets.get(threadId) ?? new Set();
      liveSockets.set(threadId, sockets.add(socket));
      const modelSockets =
        channel === "authorize-model" ? (liveModelSockets.get(threadId) ?? new Set()) : null;
      if (modelSockets !== null) {
        liveModelSockets.set(threadId, modelSockets.add(socket));
      }
      socket.once("close", () => {
        sockets.delete(socket);
        if (sockets.size === 0 && liveSockets.get(threadId) === sockets) {
          liveSockets.delete(threadId);
        }
        if (modelSockets !== null) {
          modelSockets.delete(socket);
          if (modelSockets.size === 0 && liveModelSockets.get(threadId) === modelSockets) {
            liveModelSockets.delete(threadId);
          }
        }
      });
      const rest = received.subarray(newline + 1);
      if (rest.length > 0) socket.unshift(rest);
      targetServer.emit("connection", socket);
      socket.resume();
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
      (threadId, held) =>
        Effect.sync(() => {
          if (held !== undefined && providerBindings.get(threadId) !== held.binding) return;
          if (held?.successor === undefined) providerBindings.delete(threadId);
          else providerBindings.set(threadId, held.successor);
        }),
    ),
    registerGitBinding: Effect.fn("ContainerIngress.registerGitBinding")(
      (threadId: ThreadId, binding: ContainerGitAuthBinding) =>
        Effect.sync(() => {
          gitBindings.set(threadId, binding);
        }),
    ),
    unregisterGitBinding: Effect.fn("ContainerIngress.unregisterGitBinding")((threadId: ThreadId) =>
      Effect.sync(() => {
        gitBindings.delete(threadId);
      }),
    ),
    registerModelBinding: Effect.fn("ContainerIngress.registerModelBinding")(
      (threadId: ThreadId, binding: ContainerModelAuthBinding) =>
        Effect.sync(() => {
          modelBindings.set(threadId, binding);
        }),
    ),
    unregisterModelBinding: Effect.fn("ContainerIngress.unregisterModelBinding")(
      (threadId: ThreadId) =>
        Effect.sync(() => {
          modelBindings.delete(threadId);
        }),
    ),
    closeModelStreamsForThread: Effect.fn("ContainerIngress.closeModelStreamsForThread")(
      (threadId: ThreadId) =>
        Effect.sync(() => {
          for (const socket of liveModelSockets.get(threadId) ?? []) socket.destroy();
        }),
    ),
    closeThread: Effect.fn("ContainerIngress.closeThread")((threadId: ThreadId) =>
      Effect.sync(() => {
        providerBindings.delete(threadId);
        gitBindings.delete(threadId);
        modelBindings.delete(threadId);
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
    registerGitBinding: Effect.fn("ContainerIngress.registerGitBinding")(function* () {}),
    unregisterGitBinding: Effect.fn("ContainerIngress.unregisterGitBinding")(function* () {}),
    registerModelBinding: Effect.fn("ContainerIngress.registerModelBinding")(function* () {}),
    unregisterModelBinding: Effect.fn("ContainerIngress.unregisterModelBinding")(function* () {}),
    closeModelStreamsForThread: Effect.fn("ContainerIngress.closeModelStreamsForThread")(
      function* () {},
    ),
    closeThread: Effect.fn("ContainerIngress.closeThread")(function* () {}),
  }),
);

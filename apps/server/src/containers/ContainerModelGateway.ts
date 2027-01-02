import * as NodeNet from "node:net";

import type { AccountId, AccountRecord } from "@noli/contracts/accounts";
import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerConfinementError } from "@noli/contracts/containers";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";
import {
  classifyOpenCodeContainerEndpoint,
  isModelAccountApprovedForProject,
  type ClassifiedOpenCodeContainerEndpoint,
} from "@noli/shared/containerPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Redacted from "effect/Redacted";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as AccountStore from "../accounts/AccountStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import { CONTAINER_POLICY_REFUSAL } from "./ContainerExit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";

/** Container-side model gateway URL prefix served by the companion broker (Plan §4.4). */
export const CONTAINER_MODEL_GATEWAY_BASE = "http://127.0.0.1:18082/model-server";

/** Dedicated first-byte budget for local/hosted inference prompt processing (15 minutes). */
export const MODEL_GATEWAY_FIRST_BYTE_TIMEOUT_MS = 15 * 60_000;
const MODEL_SERVER_CONNECT_TIMEOUT_MS = 10_000;

const MODEL_GATEWAY_STRIP_HEADERS: ReadonlyArray<string> = [
  "authorization",
  "x-api-key",
  "cookie",
  "proxy-authorization",
];

const SERVER_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
const DISALLOWED_RAW_TARGET_CHARS = /(?:\\|\?|#|;|\/\/|%2f|%5c|%2e|%00|[\x00-\x1f\x7f])/i;

export type AllowedModelGatewayOperation =
  | { readonly method: "GET"; readonly operationPath: "/models" }
  | { readonly method: "POST"; readonly operationPath: "/chat/completions" }
  | { readonly method: "POST"; readonly operationPath: "/responses" };

export type ModelGatewayRequestValidation =
  | {
      readonly ok: true;
      readonly serverId: string;
      readonly method: AllowedModelGatewayOperation["method"];
      readonly operationPath: AllowedModelGatewayOperation["operationPath"];
    }
  | {
      readonly ok: false;
      readonly status: number;
      readonly reason: string;
    };

const ALLOWED_OPERATIONS: ReadonlyMap<string, AllowedModelGatewayOperation> = new Map([
  ["GET:/models", { method: "GET", operationPath: "/models" }],
  ["POST:/chat/completions", { method: "POST", operationPath: "/chat/completions" }],
  ["POST:/responses", { method: "POST", operationPath: "/responses" }],
]);

/**
 * Validates the raw HTTP request target BEFORE any URL normalization so encoded slashes,
 * dot-segments, absolute-form URLs, query parameters, or native Ollama `/api/*` admin routes
 * are strictly rejected (Plan §4.4).
 */
export function validateModelGatewayRequest(input: {
  readonly method: string;
  readonly rawTarget: string;
}): ModelGatewayRequestValidation {
  const rawTarget = input.rawTarget;
  const method = input.method.trim().toUpperCase();
  if (!rawTarget.startsWith("/") || rawTarget.startsWith("//")) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (non-origin-form target)`,
    };
  }
  if (DISALLOWED_RAW_TARGET_CHARS.test(rawTarget)) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (disallowed path syntax)`,
    };
  }
  // Reject any percent-encoding anywhere in the raw route so normalization tricks cannot bypass.
  if (rawTarget.includes("%")) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (percent-encoded target denied)`,
    };
  }

  const segments = rawTarget.split("/");
  // Expected: ["", "model-server", "<serverId>", "v1", ...opSegments]
  if (segments.length < 5 || segments[0] !== "" || segments[1] !== "model-server") {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (unknown route family)`,
    };
  }
  const serverId = segments[2]!;
  if (
    !SERVER_ID_PATTERN.test(serverId) ||
    serverId === "." ||
    serverId === ".." ||
    segments.some((seg) => seg === "." || seg === "..")
  ) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (invalid server id)`,
    };
  }
  if (segments[3] !== "v1") {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (only /v1 OpenAI-compatible inference routes are allowed)`,
    };
  }
  const opSegments = segments.slice(4);
  if (opSegments.some((seg) => seg.length === 0)) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (empty path segment)`,
    };
  }
  const opKey = `${method}:/${opSegments.join("/")}`;
  const allowed = ALLOWED_OPERATIONS.get(opKey);
  if (allowed === undefined) {
    return {
      ok: false,
      status: 403,
      reason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (${method} /v1/${opSegments.join("/")} is not permitted)`,
    };
  }
  return {
    ok: true,
    serverId,
    method: allowed.method,
    operationPath: allowed.operationPath,
  };
}

/**
 * Appends only an allowlisted OpenAI operation suffix onto the account's validated base URL
 * prefix (never raw request paths), preserving custom prefixes like `/v1beta/openai`.
 */
export function buildModelUpstreamUrl(
  upstreamBaseUrl: string,
  operationPath: AllowedModelGatewayOperation["operationPath"],
): string | null {
  const classified = classifyOpenCodeContainerEndpoint(upstreamBaseUrl);
  if (classified.kind === "unsupported") return null;
  const parsed = new URL(classified.upstreamBaseUrl);
  const trimmedPrefix = classified.pathPrefix.replace(/\/+$/, "");
  const next = new URL(`${parsed.origin}${trimmedPrefix}${operationPath}`);
  if (next.origin !== parsed.origin) return null;
  return next.toString();
}

export const containerModelGatewayBaseUrlForAccount = (accountId: AccountId): string =>
  `${CONTAINER_MODEL_GATEWAY_BASE}/${encodeURIComponent(accountId)}/v1`;

const isLiteralLoopbackDialIp = (ip: string): 4 | 6 | null => {
  if (ip === "::1") return 6;
  const match = /^127\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(ip);
  if (match === null) return null;
  const octets = match.slice(1).map((n) => Number.parseInt(n, 10));
  return octets.every((n) => n >= 0 && n <= 255) ? 4 : null;
};

/**
 * Dedicated named-service socket dialer (Plan §4.4): sole Host loopback exception for explicitly
 * approved local model servers. Accepts ONLY a validated literal loopback IP and port from trusted
 * Host policy, performs zero DNS resolution, never follows redirects, and ignores proxy env vars.
 */
export function dialApprovedLocalModelServer(input: {
  readonly dialIp: string;
  readonly port: number;
  readonly connectTimeoutMs?: number | undefined;
  readonly signal?: AbortSignal | undefined;
}): Promise<NodeNet.Socket> {
  const family = isLiteralLoopbackDialIp(input.dialIp);
  if (family === null || !Number.isInteger(input.port) || input.port < 1 || input.port > 65535) {
    return Promise.reject(
      new Error(
        `${CONTAINER_POLICY_REFUSAL}: named model-service dialer refused non-loopback target ${input.dialIp}:${input.port}`,
      ),
    );
  }
  return new Promise((resolve, reject) => {
    if (input.signal?.aborted) {
      reject(new Error("model server dial aborted"));
      return;
    }
    let settled = false;
    const timeoutMs = input.connectTimeoutMs ?? MODEL_SERVER_CONNECT_TIMEOUT_MS;
    const socket = NodeNet.createConnection({
      host: input.dialIp,
      port: input.port,
      family,
      autoSelectFamily: false,
      // Explicitly forbid DNS resolution: return the pre-validated literal loopback IP directly.
      lookup: (_hostname, options, callback) => {
        if (typeof options === "object" && options !== null && options.all === true) {
          callback(null, [{ address: input.dialIp, family }]);
          return;
        }
        callback(null, input.dialIp, family);
      },
    });
    const onAbort = () => {
      if (settled) return;
      settled = true;
      socket.destroy();
      reject(new Error("model server dial aborted"));
    };
    socket.setTimeout(timeoutMs, () => {
      if (settled) return;
      settled = true;
      input.signal?.removeEventListener("abort", onAbort);
      socket.destroy();
      reject(new Error(`Timed out connecting to local model server ${input.dialIp}:${input.port}`));
    });
    input.signal?.addEventListener("abort", onAbort, { once: true });

    socket.once("connect", () => {
      if (settled) return;
      settled = true;
      socket.setTimeout(0);
      input.signal?.removeEventListener("abort", onAbort);
      resolve(socket);
    });
    socket.once("error", (err) => {
      if (settled) return;
      settled = true;
      socket.setTimeout(0);
      input.signal?.removeEventListener("abort", onAbort);
      reject(err);
    });
  });
}

export interface BoundThreadModelAccount {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly projectId: ProjectId;
  readonly accountId: AccountId;
  readonly endpointFingerprint: string;
  readonly endpointKind: Exclude<
    ClassifiedOpenCodeContainerEndpoint,
    { readonly kind: "unsupported" }
  >["kind"];
  readonly upstreamBaseUrl: string;
  readonly containerBaseUrl: string;
  readonly bindingRevision: number;
}

export interface BindThreadModelAccountInput {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly projectId: ProjectId;
  readonly accountId: AccountId;
  readonly onRevoked?:
    | ((reason: string, bindingRevision: number) => Effect.Effect<void>)
    | undefined;
}

export class ContainerModelGateway extends Context.Service<
  ContainerModelGateway,
  {
    /**
     * Validates an `opencode-api-key` account against live `AccountStore` + project
     * `containerPolicy.projects[projectId].modelAccounts` and binds `/authorize-model` on
     * `ContainerIngress` for `(threadId, generation)`.
     */
    readonly bindThreadAccount: (
      input: BindThreadModelAccountInput,
    ) => Effect.Effect<BoundThreadModelAccount, ContainerConfinementError>;
    readonly unbindThread: (threadId: ThreadId, expectedRevision?: number) => Effect.Effect<void>;
    readonly getBinding: (threadId: ThreadId) => Effect.Effect<BoundThreadModelAccount | null>;
    /** Emits thread IDs whenever a model gateway binding is added, updated, or removed. */
    readonly changes?: Stream.Stream<ThreadId>;
  }
>()("noli/containers/ContainerModelGateway") {}

interface ActiveThreadModelBinding extends BoundThreadModelAccount {
  readonly onRevoked?:
    | ((reason: string, bindingRevision: number) => Effect.Effect<void>)
    | undefined;
}

const make = Effect.gen(function* () {
  const accounts = yield* Effect.serviceOption(AccountStore.AccountStore);
  const settings = yield* ServerSettings.ServerSettingsService;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const broker = yield* Effect.serviceOption(ContainerBroker.ContainerBroker);

  const bgScope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(bgScope, Exit.void));

  const bindings = new Map<string, ActiveThreadModelBinding>();
  const bindingChanges = yield* PubSub.unbounded<ThreadId>();
  let nextRevision = 1;

  const verifyLiveAccountAndPolicy = Effect.fnUntraced(function* (input: {
    readonly projectId: ProjectId;
    readonly accountId: AccountId;
    readonly expectedFingerprint?: string | undefined;
  }): Effect.fn.Return<
    | {
        readonly ok: true;
        readonly account: AccountRecord;
        readonly endpoint: Exclude<
          ClassifiedOpenCodeContainerEndpoint,
          { readonly kind: "unsupported" }
        >;
      }
    | {
        readonly ok: false;
        readonly code:
          | "model_account_not_approved"
          | "endpoint_fingerprint_mismatch"
          | "unsupported_model_endpoint";
        readonly status: number;
        readonly reason: string;
      }
  > {
    if (Option.isNone(accounts)) {
      return {
        ok: false,
        code: "model_account_not_approved",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: model_account_not_approved (AccountStore is unavailable)`,
      };
    }
    const [allAccounts, currentSettings] = yield* Effect.all([
      accounts.value.list,
      settings.getSettings.pipe(Effect.orElseSucceed(() => DEFAULT_SERVER_SETTINGS)),
    ]);
    const account = allAccounts.find((entry) => entry.id === input.accountId);
    if (account === undefined) {
      return {
        ok: false,
        code: "model_account_not_approved",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: model_account_not_approved (account ${input.accountId} no longer exists)`,
      };
    }
    if (account.kind !== "opencode-api-key") {
      return {
        ok: false,
        code: "unsupported_model_endpoint",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: unsupported_model_endpoint (account ${input.accountId} is not an OpenCode API-key account)`,
      };
    }
    if (!account.enabled || account.state === "disabled" || account.state === "withdrawn") {
      return {
        ok: false,
        code: "model_account_not_approved",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: model_account_not_approved (account ${input.accountId} is disabled)`,
      };
    }
    const baseUrl = account.endpoint?.baseUrl;
    if (baseUrl === undefined || baseUrl.trim().length === 0) {
      return {
        ok: false,
        code: "unsupported_model_endpoint",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: unsupported_model_endpoint (account ${input.accountId} has no endpoint baseUrl)`,
      };
    }
    const approved = isModelAccountApprovedForProject({
      policy: currentSettings.containerPolicy,
      projectId: input.projectId,
      accountId: input.accountId,
      baseUrl,
    });
    if (!approved.allowed) {
      return {
        ok: false,
        code: approved.code,
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: ${approved.code} (${approved.reason})`,
      };
    }
    if (
      input.expectedFingerprint !== undefined &&
      approved.endpoint.fingerprint !== input.expectedFingerprint
    ) {
      return {
        ok: false,
        code: "endpoint_fingerprint_mismatch",
        status: 403,
        reason: `${CONTAINER_POLICY_REFUSAL}: endpoint_fingerprint_mismatch (endpoint changed since thread binding)`,
      };
    }
    return { ok: true, account, endpoint: approved.endpoint };
  });

  const revokeBindingDeferred = Effect.fnUntraced(function* (threadId: ThreadId, reason: string) {
    const existing = bindings.get(threadId);
    if (existing === undefined) return undefined;
    // Remove binding synchronously so zero subsequent /authorize-model requests can pass.
    bindings.delete(threadId);
    if (ingress.unregisterModelBinding !== undefined) {
      yield* ingress.unregisterModelBinding(threadId);
    }
    yield* PubSub.publish(bindingChanges, threadId).pipe(Effect.ignore);
    return Effect.gen(function* () {
      if (Option.isSome(broker) && broker.value.modelRevoke !== undefined) {
        yield* broker.value
          .modelRevoke({
            threadId,
            generation: existing.generation,
            serverId: existing.accountId,
          })
          .pipe(Effect.ignore);
      }
      if (ingress.closeModelStreamsForThread !== undefined) {
        yield* ingress.closeModelStreamsForThread(threadId);
      }
      if (existing.onRevoked !== undefined) {
        yield* existing.onRevoked(reason, existing.bindingRevision).pipe(Effect.ignoreCause);
      }
    });
  });

  const revalidateActiveBindings = Effect.fnUntraced(function* () {
    if (bindings.size === 0) return;
    const toRevoke: Array<{ readonly threadId: ThreadId; readonly reason: string }> = [];
    for (const active of bindings.values()) {
      const check = yield* verifyLiveAccountAndPolicy({
        projectId: active.projectId,
        accountId: active.accountId,
        expectedFingerprint: active.endpointFingerprint,
      });
      if (!check.ok) {
        toRevoke.push({ threadId: active.threadId, reason: check.reason });
      }
    }
    // Synchronously remove ALL invalidated bindings and unregister from ingress FIRST so zero
    // concurrent /authorize-model requests can slip through while awaiting broker.modelRevoke.
    const teardowns: Array<Effect.Effect<void>> = [];
    for (const entry of toRevoke) {
      const teardown = yield* revokeBindingDeferred(entry.threadId, entry.reason);
      if (teardown !== undefined) {
        teardowns.push(teardown);
      }
    }
    for (const teardown of teardowns) {
      yield* teardown;
    }
  });

  // Event-driven watchers (Rule #6 — idle at rest): immediately revoke active bindings and kill
  // open `/authorize-model` streams if an account is disabled/removed/changed or project approval changes.
  if (Option.isSome(accounts)) {
    yield* accounts.value.changes.pipe(
      Stream.drop(1),
      Stream.runForEach(() => revalidateActiveBindings()),
      Effect.ignoreCause,
      Effect.forkIn(bgScope),
    );
  }
  yield* settings.streamChanges.pipe(
    Stream.runForEach(() => revalidateActiveBindings()),
    Effect.ignoreCause,
    Effect.forkIn(bgScope),
  );

  const authorizeModelForBinding = (
    active: ActiveThreadModelBinding,
  ): ContainerIngress.ContainerModelAuthBinding["authorizeModel"] =>
    Effect.fn("ContainerModelGateway.authorizeModel")(function* (input) {
      const current = bindings.get(active.threadId);
      if (
        current === undefined ||
        current.bindingRevision !== active.bindingRevision ||
        current.generation !== input.generation
      ) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `${CONTAINER_POLICY_REFUSAL}: no active model binding for thread`,
        } satisfies ContainerIngress.ContainerModelAuthDecision;
      }

      const validated = validateModelGatewayRequest({
        method: input.method,
        rawTarget: input.rawTarget,
      });
      if (!validated.ok) {
        return {
          allowed: false,
          denyStatus: validated.status,
          denyReason: validated.reason,
        };
      }
      if (validated.serverId !== active.accountId || input.serverId !== active.accountId) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `${CONTAINER_POLICY_REFUSAL}: model server request denied by policy (server id mismatch)`,
        };
      }

      // 1. Pre-lookup authorization + fingerprint verification against live store & policy.
      const beforeCheck = yield* verifyLiveAccountAndPolicy({
        projectId: active.projectId,
        accountId: active.accountId,
        expectedFingerprint: active.endpointFingerprint,
      });
      if (!beforeCheck.ok) {
        const afterReply = yield* revokeBindingDeferred(active.threadId, beforeCheck.reason);
        return {
          allowed: false,
          denyStatus: beforeCheck.status,
          denyReason: beforeCheck.reason,
          ...(afterReply === undefined ? {} : { afterReply }),
        };
      }

      // 2. Async credential retrieval from AccountStore vault (never cached across revocations).
      if (Option.isNone(accounts)) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `${CONTAINER_POLICY_REFUSAL}: model_account_not_approved (AccountStore unavailable)`,
        };
      }
      const keyResult = yield* accounts.value.apiKey(active.accountId).pipe(
        Effect.map((value) => ({ ok: true as const, value })),
        Effect.catch((error) => Effect.succeed({ ok: false as const, error })),
      );
      let bearerToken: string | null = null;
      if (keyResult.ok) {
        const raw = Redacted.value(keyResult.value.apiKey).trim();
        if (raw.length > 0) bearerToken = raw;
      } else if (
        beforeCheck.endpoint.kind === "local_loopback" &&
        keyResult.error.reason === "missing"
      ) {
        // Local Ollama / llama.cpp servers frequently require no API key.
        bearerToken = null;
      } else {
        const isDisabledOrGone =
          keyResult.error.reason === "disabled" || keyResult.error.reason === "not_found";
        const afterReply = isDisabledOrGone
          ? yield* revokeBindingDeferred(active.threadId, keyResult.error.message)
          : undefined;
        return {
          allowed: false,
          denyStatus: isDisabledOrGone ? 403 : 401,
          denyReason: isDisabledOrGone
            ? `${CONTAINER_POLICY_REFUSAL}: model_account_not_approved (${keyResult.error.message})`
            : keyResult.error.message,
          ...(afterReply === undefined ? {} : { afterReply }),
        };
      }

      // 3. Post-lookup re-verification (Plan §4.4 #5): ensure binding, account, policy, and
      // endpoint fingerprint did NOT change while waiting on async vault I/O!
      const postCurrent = bindings.get(active.threadId);
      if (
        postCurrent === undefined ||
        postCurrent.bindingRevision !== active.bindingRevision ||
        postCurrent.generation !== input.generation
      ) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `${CONTAINER_POLICY_REFUSAL}: no active model binding for thread`,
        };
      }
      const afterCheck = yield* verifyLiveAccountAndPolicy({
        projectId: active.projectId,
        accountId: active.accountId,
        expectedFingerprint: active.endpointFingerprint,
      });
      if (!afterCheck.ok) {
        const afterReply = yield* revokeBindingDeferred(active.threadId, afterCheck.reason);
        return {
          allowed: false,
          denyStatus: afterCheck.status,
          denyReason: afterCheck.reason,
          ...(afterReply === undefined ? {} : { afterReply }),
        };
      }

      const upstreamUrl = buildModelUpstreamUrl(
        afterCheck.endpoint.upstreamBaseUrl,
        validated.operationPath,
      );
      if (upstreamUrl === null) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `${CONTAINER_POLICY_REFUSAL}: unsupported_model_endpoint`,
        };
      }

      const injectHeaders: Record<string, string> = {};
      if (bearerToken !== null) {
        injectHeaders.authorization = `Bearer ${bearerToken}`;
      }

      return {
        allowed: true,
        upstreamUrl,
        stripHeaders: MODEL_GATEWAY_STRIP_HEADERS,
        injectHeaders,
        allowLoopbackDial: afterCheck.endpoint.kind === "local_loopback",
        ...(afterCheck.endpoint.kind === "local_loopback"
          ? { dialIp: afterCheck.endpoint.dialIp, dialPort: afterCheck.endpoint.port }
          : {}),
        maxFirstByteTimeoutMs: MODEL_GATEWAY_FIRST_BYTE_TIMEOUT_MS,
      } satisfies ContainerIngress.ContainerModelAuthDecision;
    });

  const bindThreadAccount = Effect.fn("ContainerModelGateway.bindThreadAccount")(function* (
    input: BindThreadModelAccountInput,
  ): Effect.fn.Return<BoundThreadModelAccount, ContainerConfinementError> {
    const check = yield* verifyLiveAccountAndPolicy({
      projectId: input.projectId,
      accountId: input.accountId,
    });
    if (!check.ok) {
      return yield* new ContainerConfinementError({
        code: check.code,
        reason: check.reason,
      });
    }

    const previous = bindings.get(input.threadId);
    const bindingRevision = nextRevision++;
    const active: ActiveThreadModelBinding = {
      threadId: input.threadId,
      generation: input.generation,
      projectId: input.projectId,
      accountId: input.accountId,
      endpointFingerprint: check.endpoint.fingerprint,
      endpointKind: check.endpoint.kind,
      upstreamBaseUrl: check.endpoint.upstreamBaseUrl,
      containerBaseUrl: containerModelGatewayBaseUrlForAccount(input.accountId),
      bindingRevision,
      ...(input.onRevoked === undefined ? {} : { onRevoked: input.onRevoked }),
    };
    // Tear down previous binding and close its streams BEFORE registering the replacement so
    // rebinding never closes a stream opened for the new binding during async broker revocation.
    if (previous !== undefined) {
      bindings.delete(input.threadId);
      if (ingress.unregisterModelBinding !== undefined) {
        yield* ingress.unregisterModelBinding(input.threadId);
      }
      if (ingress.closeModelStreamsForThread !== undefined) {
        yield* ingress.closeModelStreamsForThread(input.threadId);
      }
    }
    bindings.set(input.threadId, active);
    if (ingress.registerModelBinding !== undefined) {
      yield* ingress.registerModelBinding(input.threadId, {
        generation: input.generation,
        serverId: input.accountId,
        authorizeModel: authorizeModelForBinding(active),
      });
    }
    if (previous !== undefined && Option.isSome(broker) && broker.value.modelRevoke !== undefined) {
      yield* broker.value
        .modelRevoke({
          threadId: input.threadId,
          generation: previous.generation,
          serverId: previous.accountId,
        })
        .pipe(Effect.ignore);
    }
    yield* PubSub.publish(bindingChanges, input.threadId).pipe(Effect.ignore);

    return {
      threadId: active.threadId,
      generation: active.generation,
      projectId: active.projectId,
      accountId: active.accountId,
      endpointFingerprint: active.endpointFingerprint,
      endpointKind: active.endpointKind,
      upstreamBaseUrl: active.upstreamBaseUrl,
      containerBaseUrl: active.containerBaseUrl,
      bindingRevision: active.bindingRevision,
    };
  });

  const unbindThread = Effect.fn("ContainerModelGateway.unbindThread")(function* (
    threadId: ThreadId,
    expectedRevision?: number,
  ) {
    const existing = bindings.get(threadId);
    if (expectedRevision !== undefined && existing?.bindingRevision !== expectedRevision) {
      return;
    }
    bindings.delete(threadId);
    if (ingress.unregisterModelBinding !== undefined) {
      yield* ingress.unregisterModelBinding(threadId);
    }
    if (existing !== undefined && Option.isSome(broker) && broker.value.modelRevoke !== undefined) {
      yield* broker.value
        .modelRevoke({
          threadId,
          generation: existing.generation,
          serverId: existing.accountId,
        })
        .pipe(Effect.ignore);
    }
    if (ingress.closeModelStreamsForThread !== undefined) {
      yield* ingress.closeModelStreamsForThread(threadId);
    }
    if (existing !== undefined) {
      yield* PubSub.publish(bindingChanges, threadId).pipe(Effect.ignore);
    }
  });

  const getBinding = (threadId: ThreadId): Effect.Effect<BoundThreadModelAccount | null> =>
    Effect.sync(() => {
      const active = bindings.get(threadId);
      if (active === undefined) return null;
      return {
        threadId: active.threadId,
        generation: active.generation,
        projectId: active.projectId,
        accountId: active.accountId,
        endpointFingerprint: active.endpointFingerprint,
        endpointKind: active.endpointKind,
        upstreamBaseUrl: active.upstreamBaseUrl,
        containerBaseUrl: active.containerBaseUrl,
        bindingRevision: active.bindingRevision,
      };
    });

  return ContainerModelGateway.of({
    bindThreadAccount,
    unbindThread,
    getBinding,
    changes: Stream.fromPubSub(bindingChanges),
  });
});

export const layer = Layer.effect(ContainerModelGateway, make);

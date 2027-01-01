import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerStore from "./ContainerStore.ts";

const CLAUDE_PLACEHOLDER_OAUTH_TOKEN = "noli-container-oauth-placeholder";
const CLAUDE_PLACEHOLDER_API_KEY = "sk-ant-noli-container-placeholder";
const CONTAINER_EGRESS_PROXY_URL = "http://127.0.0.1:18080";
export const CONTAINER_MCP_SERVER_URL = "http://127.0.0.1:18081/mcp";
const CONTAINER_CLAUDE_BIN = "/noli/bin/claude";

const CLAUDE_ALLOWED_GATEWAY_HOSTS: ReadonlySet<string> = new Set(["api.anthropic.com"]);

/** Host-side credential resolver supplied by ClaudeAdapter when launching a confined Claude turn. */
export interface ClaudeHostCredentialResolver {
  readonly authMode: "oauth" | "api_key";
  /** Resolves fresh upstream auth headers strictly inside Node for each gateway request. */
  readonly resolveHeaders: () => Promise<Readonly<Record<string, string>> | null>;
}

export interface PreparedContainerClaudeLaunch {
  readonly threadId: ThreadId;
  readonly mcpServerUrl: string;
  readonly containerEnv: Readonly<Record<string, string>>;
  /** Pre-computed `noli-container-broker exec-stdio ... -- /noli/bin/claude` prefix for sync SDK spawn. */
  readonly execStdioPrefix: ContainerBroker.ExecStdioSpec;
  readonly spawnSpecFor: (input: {
    readonly args: ReadonlyArray<string>;
    readonly extraEnv?: Readonly<Record<string, string | undefined>>;
  }) => Effect.Effect<ContainerBroker.ExecStdioSpec, ContainerEngineUnavailable>;
}

/**
 * Strips all host credentials and custom base URLs from a Claude environment before it enters a
 * container. Keeps non-secret OAuth account/scope metadata so Claude Code stays in subscription
 * mode, routes `https://api.anthropic.com` through the scoped-TLS broker proxy (`HTTPS_PROXY`),
 * and leaves `ANTHROPIC_BASE_URL` unset so all first-party `anthropic-beta` flags remain intact.
 */
export function buildContainerClaudeEnv(
  hostEnv: Readonly<Record<string, string | undefined>>,
  authMode: "oauth" | "api_key",
): Record<string, string> {
  const out: Record<string, string> = {
    HOME: "/noli/home",
    CLAUDE_CONFIG_DIR: "/noli/home/.claude",
    PATH: "/noli/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    TERM: hostEnv.TERM || "xterm-256color",
    LANG: hostEnv.LANG || "C.UTF-8",
    HTTPS_PROXY: CONTAINER_EGRESS_PROXY_URL,
    HTTP_PROXY: CONTAINER_EGRESS_PROXY_URL,
    NO_PROXY: "127.0.0.1,localhost",
    SSL_CERT_FILE: "/noli/ca/combined.crt",
    NODE_EXTRA_CA_CERTS: "/noli/ca/ca.pem",
    CLAUDE_CODE_ENTRYPOINT: hostEnv.CLAUDE_CODE_ENTRYPOINT || "noli-code",
    CLAUDE_CODE_MCP_APPS_HOST: "1",
    CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
    DISABLE_AUTOUPDATER: "1",
    DISABLE_TELEMETRY: "1",
    DISABLE_ERROR_REPORTING: "1",
  };

  if (authMode === "oauth") {
    out.CLAUDE_CODE_OAUTH_TOKEN = CLAUDE_PLACEHOLDER_OAUTH_TOKEN;
    for (const key of [
      "CLAUDE_CODE_OAUTH_SCOPES",
      "CLAUDE_CODE_SUBSCRIPTION_TYPE",
      "CLAUDE_CODE_RATE_LIMIT_TIER",
      "CLAUDE_CODE_ORGANIZATION_UUID",
      "CLAUDE_CODE_ACCOUNT_UUID",
    ] as const) {
      const value = hostEnv[key];
      if (value !== undefined && value.length > 0) out[key] = value;
    }
  } else {
    out.ANTHROPIC_API_KEY = CLAUDE_PLACEHOLDER_API_KEY;
  }

  return out;
}

export class ContainerClaudeLaunch extends Context.Service<
  ContainerClaudeLaunch,
  {
    /**
     * Returns `null` for unconfined host threads. For container threads, ensures the container and
     * broker are running, binds host-side credential injection on ContainerIngress, and returns
     * the scrubbed env + `exec-stdio` spawn builder. Never silently falls back to host.
     */
    readonly prepare: (input: {
      readonly threadId: ThreadId;
      readonly hostEnv: Readonly<Record<string, string | undefined>>;
      readonly credentialResolver: ClaudeHostCredentialResolver;
    }) => Effect.Effect<
      PreparedContainerClaudeLaunch | null,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
  }
>()("noli/containers/ContainerClaudeLaunch") {}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const broker = yield* ContainerBroker.ContainerBroker;

  const prepare = Effect.fn("ContainerClaudeLaunch.prepare")(function* (input: {
    readonly threadId: ThreadId;
    readonly hostEnv: Readonly<Record<string, string | undefined>>;
    readonly credentialResolver: ClaudeHostCredentialResolver;
  }) {
    const confined = yield* store.isConfinedThread(input.threadId);
    if (!confined) return null;

    const handle = yield* reconciler.ensureRunning(input.threadId).pipe(
      Effect.mapError((err) =>
        err._tag === "ContainerEngineUnavailable"
          ? new ContainerEngineUnavailable({
              ...(err.engineKind === undefined ? {} : { engineKind: err.engineKind }),
              reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.reason}`,
            })
          : err,
      ),
    );

    yield* ingress.registerProviderBinding(input.threadId, {
      generation: handle.record.generation,
      allowedHosts: CLAUDE_ALLOWED_GATEWAY_HOSTS,
      authorize: async ({ host, path }) => {
        if (!CLAUDE_ALLOWED_GATEWAY_HOSTS.has(host)) {
          return { allowed: false, denyStatus: 403, denyReason: `host ${host} not allowed` };
        }
        if (!ContainerIngress.isAllowedClaudeGatewayPath(path)) {
          return { allowed: false, denyStatus: 403, denyReason: `path ${path} not allowed` };
        }
        const headers = await input.credentialResolver.resolveHeaders();
        if (headers === null) {
          return {
            allowed: false,
            denyStatus: 401,
            denyReason: "Claude credential unavailable on host",
          };
        }
        return {
          allowed: true,
          injectHeaders: headers,
          stripHeaders: ["authorization", "x-api-key"],
        };
      },
    });

    const baseEnv = buildContainerClaudeEnv(input.hostEnv, input.credentialResolver.authMode);
    const execStdioPrefix = yield* broker
      .execStdioSpec({
        threadId: input.threadId,
        user: handle.harnessUser,
        workingDir: "/workspace",
        env: Object.entries(baseEnv).map(([k, v]) => `${k}=${v}`),
        cmd: [CONTAINER_CLAUDE_BIN],
      })
      .pipe(
        Effect.mapError(
          (err) =>
            new ContainerEngineUnavailable({
              ...(err.engineKind === undefined ? {} : { engineKind: err.engineKind }),
              reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.reason}`,
            }),
        ),
      );

    return {
      threadId: input.threadId,
      mcpServerUrl: CONTAINER_MCP_SERVER_URL,
      containerEnv: baseEnv,
      execStdioPrefix,
      spawnSpecFor: ({ args, extraEnv }) => {
        const merged: Record<string, string> = { ...baseEnv };
        if (extraEnv !== undefined) {
          for (const [k, v] of Object.entries(extraEnv)) {
            // Never allow host secrets or ANTHROPIC_BASE_URL to sneak back in through extraEnv.
            if (
              v === undefined ||
              k === "ANTHROPIC_BASE_URL" ||
              k === "ANTHROPIC_API_KEY" ||
              k === "CLAUDE_CODE_OAUTH_TOKEN"
            ) {
              continue;
            }
            merged[k] = v;
          }
        }
        const envPairs = Object.entries(merged).map(([k, v]) => `${k}=${v}`);
        return broker.execStdioSpec({
          threadId: input.threadId,
          user: handle.harnessUser,
          workingDir: "/workspace",
          env: envPairs,
          cmd: [CONTAINER_CLAUDE_BIN, ...args],
        });
      },
    } satisfies PreparedContainerClaudeLaunch;
  });

  return ContainerClaudeLaunch.of({
    prepare,
  });
});

export const layer = Layer.effect(ContainerClaudeLaunch, make);

export const layerNone = Layer.succeed(
  ContainerClaudeLaunch,
  ContainerClaudeLaunch.of({
    prepare: Effect.fn("ContainerClaudeLaunch.prepare")(() => Effect.succeed(null)),
  }),
);

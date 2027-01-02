import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerOmittedItem,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import { CONTAINER_TMP_DIR } from "./overlayTargets.ts";

const CLAUDE_PLACEHOLDER_OAUTH_TOKEN = "noli-container-oauth-placeholder";
const CLAUDE_PLACEHOLDER_API_KEY = "sk-ant-noli-container-placeholder";
const CONTAINER_EGRESS_PROXY_URL = "http://127.0.0.1:18080";
export const CONTAINER_MCP_SERVER_URL = "http://127.0.0.1:18081/mcp";
const CONTAINER_CLAUDE_BIN = "/noli/bin/claude";

const CLAUDE_ALLOWED_GATEWAY_HOSTS: ReadonlySet<string> = new Set(["api.anthropic.com"]);

/** Host secret / base-URL variables that must never enter a container process or its stdin updates. */
export const CONTAINER_BLOCKED_CLAUDE_ENV_KEYS: ReadonlySet<string> = new Set([
  "ANTHROPIC_API_KEY",
  "ANTHROPIC_AUTH_TOKEN",
  "ANTHROPIC_BASE_URL",
  "CLAUDE_CODE_OAUTH_TOKEN",
]);

/** Non-secret Claude session/resume env vars preserved across the container boundary. */
const CONTAINER_PASSTHROUGH_CLAUDE_ENV_KEYS = [
  "CLAUDE_CODE_TASK_LIST_ID",
  "CLAUDE_CODE_STARTUP_FAILURE_RESULTS",
  "CLAUDE_CODE_RESUME_INTERRUPTED_TURN",
  "CLAUDE_CODE_RESUME_REASON",
] as const;

const SENSITIVE_KEY_PATTERN =
  /token|secret|password|passwd|api[_-]?key|auth|credential|private[_-]?key|cookie|session/i;
const HOST_VAR_REF_PATTERN = /\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/;
const SECRET_REF_VALUE_PATTERN = /^(?:secret:|vault:|op:\/\/)/i;
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1", "[::1]"]);

/**
 * Filters MCP servers for an in-container harness (Server v2 §7.2): rewrites Noli's server to
 * `CONTAINER_MCP_SERVER_URL`, omits servers carrying secrets/auth/loopback URLs, and records omissions.
 */
export function filterContainerMcpServers<T>(
  servers: Readonly<Record<string, T>> | undefined,
  options: {
    readonly noliServerName: string;
    readonly mcpServerUrl: string;
  },
): {
  readonly servers: Record<string, T>;
  readonly omitted: ReadonlyArray<ContainerOmittedItem>;
} {
  const kept: Record<string, T> = {};
  const omitted: Array<ContainerOmittedItem> = [];
  if (servers === undefined) return { servers: kept, omitted };

  for (const [name, raw] of Object.entries(servers)) {
    if (name === options.noliServerName) {
      kept[name] =
        typeof raw === "object" && raw !== null && "url" in raw
          ? ({ ...(raw as Record<string, unknown>), url: options.mcpServerUrl } as T)
          : raw;
      continue;
    }

    if (typeof raw !== "object" || raw === null) continue;
    const cfg = raw as Record<string, unknown>;
    const rawType = typeof cfg.type === "string" ? cfg.type.toLowerCase() : undefined;
    const isHttp =
      rawType === "http" ||
      rawType === "sse" ||
      rawType === "streamable-http" ||
      (rawType === undefined && typeof cfg.url === "string");

    if (isHttp) {
      const urlStr = typeof cfg.url === "string" ? cfg.url.trim() : "";
      const parsed = URL.parse(urlStr);
      if (parsed === null) {
        omitted.push({
          kind: "mcp_server",
          name,
          reason: "Invalid MCP server URL.",
        });
        continue;
      }
      if (parsed.username.length > 0 || parsed.password.length > 0) {
        omitted.push({
          kind: "mcp_server",
          name,
          reason: "Omitted in container: URL carries embedded credentials.",
        });
        continue;
      }
      if (LOOPBACK_HOSTS.has(parsed.hostname.toLowerCase())) {
        omitted.push({
          kind: "mcp_server",
          name,
          reason: "Omitted in container: targets a host loopback or Noli gateway URL.",
        });
        continue;
      }
      if (HOST_VAR_REF_PATTERN.test(urlStr)) {
        omitted.push({
          kind: "mcp_server",
          name,
          reason: "Omitted in container: URL references host environment variables.",
        });
        continue;
      }
      const headers =
        typeof cfg.headers === "object" && cfg.headers !== null && !Array.isArray(cfg.headers)
          ? (cfg.headers as Record<string, unknown>)
          : undefined;
      let headerReason: string | null = null;
      if (headers !== undefined) {
        for (const [headerKey, headerVal] of Object.entries(headers)) {
          const valStr = typeof headerVal === "string" ? headerVal : "";
          if (SENSITIVE_KEY_PATTERN.test(headerKey)) {
            headerReason = "Omitted in container: uses authentication headers.";
            break;
          }
          if (HOST_VAR_REF_PATTERN.test(valStr) || SECRET_REF_VALUE_PATTERN.test(valStr)) {
            headerReason = "Omitted in container: header references host secrets or variables.";
            break;
          }
        }
      }
      if (headerReason !== null) {
        omitted.push({ kind: "mcp_server", name, reason: headerReason });
        continue;
      }
      kept[name] = raw;
      continue;
    }

    // Stdio server checks
    let stdioReason: string | null = null;
    if (typeof cfg.command === "string" && HOST_VAR_REF_PATTERN.test(cfg.command)) {
      stdioReason = "Omitted in container: command references host environment variables.";
    }
    if (stdioReason === null && Array.isArray(cfg.args)) {
      for (const arg of cfg.args) {
        if (
          typeof arg === "string" &&
          (HOST_VAR_REF_PATTERN.test(arg) || SECRET_REF_VALUE_PATTERN.test(arg))
        ) {
          stdioReason = "Omitted in container: arguments reference host secrets or variables.";
          break;
        }
      }
    }
    if (
      stdioReason === null &&
      typeof cfg.env === "object" &&
      cfg.env !== null &&
      !Array.isArray(cfg.env)
    ) {
      for (const [envKey, envVal] of Object.entries(cfg.env as Record<string, unknown>)) {
        const valStr = typeof envVal === "string" ? envVal : "";
        if (SENSITIVE_KEY_PATTERN.test(envKey)) {
          stdioReason = `Omitted in container: carries sensitive variable "${envKey}".`;
          break;
        }
        if (SECRET_REF_VALUE_PATTERN.test(valStr)) {
          stdioReason = `Omitted in container: variable "${envKey}" references a host secret.`;
          break;
        }
        if (HOST_VAR_REF_PATTERN.test(valStr)) {
          stdioReason = `Omitted in container: variable "${envKey}" expands from host shell.`;
          break;
        }
      }
    }
    if (stdioReason !== null) {
      omitted.push({ kind: "mcp_server", name, reason: stdioReason });
      continue;
    }
    kept[name] = raw;
  }

  return { servers: kept, omitted };
}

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
  /** Pre-computed `noli-container-broker exec-stdio --spec-stdin` prefix for sync SDK spawn. */
  readonly execStdioPrefix: ContainerBroker.ExecStdioSpec;
  /** Synchronous exec-stdio builder that merges non-secret SDK env overrides without leaking secrets. */
  readonly buildExecSpec: (input: {
    readonly args: ReadonlyArray<string>;
    readonly extraEnv?: Readonly<Record<string, string | undefined>>;
  }) => ContainerBroker.ExecStdioSpec;
  /**
   * Absorbs mid-session `updateEnvironment` credential refreshes on the host gateway and returns
   * ONLY the safe non-secret variables that may be forwarded into the container process.
   */
  readonly updateCredentials: (
    variables: Readonly<Record<string, string>>,
  ) => Readonly<Record<string, string>>;
  /** Records MCP servers omitted for this thread so ContainerThreadSnapshot.omitted displays them. */
  readonly reportOmittedMcpServers: (items: ReadonlyArray<ContainerOmittedItem>) => void;
  readonly spawnSpecFor: (input: {
    readonly args: ReadonlyArray<string>;
    readonly extraEnv?: Readonly<Record<string, string | undefined>>;
  }) => Effect.Effect<ContainerBroker.ExecStdioSpec, ContainerEngineUnavailable>;
}

/**
 * Strips host credentials and custom base URLs from a Claude environment before container entry,
 * routing Anthropic traffic through `HTTPS_PROXY`, setting container temp dirs, and merging `GIT_CONFIG_*`.
 */
export function buildContainerClaudeEnv(
  hostEnv: Readonly<Record<string, string | undefined>>,
  authMode: "oauth" | "api_key",
  gitConfigEnv?: Readonly<Record<string, string>>,
): Record<string, string> {
  const out: Record<string, string> = {
    HOME: "/noli/home",
    TMPDIR: CONTAINER_TMP_DIR,
    CLAUDE_CODE_TMPDIR: CONTAINER_TMP_DIR,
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

  for (const key of CONTAINER_PASSTHROUGH_CLAUDE_ENV_KEYS) {
    const value = hostEnv[key];
    if (value !== undefined && value.length > 0) out[key] = value;
  }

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

  if (gitConfigEnv) {
    Object.assign(out, gitConfigEnv);
  }

  return out;
}

/** Safe prefixes for SDK-added env keys merged into the container process (never secrets or host PATH/HOME). */
const CONTAINER_SAFE_EXTRA_ENV_PREFIXES = ["CLAUDE_CODE_", "CLAUDE_AGENT_SDK_"] as const;

/** Merges container base env with safe non-secret extras from SDK spawn options. */
export const mergeSafeContainerClaudeEnv = (
  baseEnv: Readonly<Record<string, string>>,
  extraEnv?: Readonly<Record<string, string | undefined>>,
): Record<string, string> => {
  const merged: Record<string, string> = { ...baseEnv };
  if (extraEnv !== undefined) {
    for (const [key, value] of Object.entries(extraEnv)) {
      if (value === undefined || CONTAINER_BLOCKED_CLAUDE_ENV_KEYS.has(key)) continue;
      if (!CONTAINER_SAFE_EXTRA_ENV_PREFIXES.some((prefix) => key.startsWith(prefix))) continue;
      merged[key] = value;
    }
  }
  return merged;
};

/**
 * Extracts refreshed host auth headers from a Claude `updateEnvironment` patch and returns a
 * scrubbed copy with all secrets and custom base URLs removed before anything touches container stdin.
 */
export const applyContainerClaudeEnvUpdate = (
  variables: Readonly<Record<string, string | undefined>>,
): {
  readonly refreshedHeaders: Readonly<Record<string, string>> | null;
  readonly safeContainerVariables: Record<string, string>;
} => {
  let refreshedHeaders: Readonly<Record<string, string>> | null = null;
  const oauthToken = variables.CLAUDE_CODE_OAUTH_TOKEN?.trim();
  const apiKey = variables.ANTHROPIC_API_KEY?.trim();
  const authToken = variables.ANTHROPIC_AUTH_TOKEN?.trim();
  if (oauthToken) {
    refreshedHeaders = { authorization: `Bearer ${oauthToken}` };
  } else if (authToken) {
    refreshedHeaders = { authorization: `Bearer ${authToken}` };
  } else if (apiKey) {
    refreshedHeaders = { "x-api-key": apiKey };
  }

  const safeContainerVariables: Record<string, string> = {};
  for (const [key, value] of Object.entries(variables)) {
    if (value === undefined || CONTAINER_BLOCKED_CLAUDE_ENV_KEYS.has(key)) continue;
    if (!CONTAINER_SAFE_EXTRA_ENV_PREFIXES.some((prefix) => key.startsWith(prefix))) continue;
    safeContainerVariables[key] = value;
  }
  return { refreshedHeaders, safeContainerVariables };
};

/** In-memory store of MCP servers omitted per container thread, surfaced in ContainerThreadSnapshot. */
const omittedMcpByThread = new Map<ThreadId, ReadonlyArray<ContainerOmittedItem>>();
const harnessUidByThread = new Map<ThreadId, number>();

export const getOmittedMcpServersForThread = (
  threadId: ThreadId,
): ReadonlyArray<ContainerOmittedItem> => omittedMcpByThread.get(threadId) ?? [];

export const getHarnessUidForThread = (threadId: ThreadId): number =>
  harnessUidByThread.get(threadId) ?? 1000;

export const clearOmittedMcpServersForThread = (threadId: ThreadId): void => {
  omittedMcpByThread.delete(threadId);
  harnessUidByThread.delete(threadId);
};

export class ContainerClaudeLaunch extends Context.Service<
  ContainerClaudeLaunch,
  {
    /**
     * Returns `null` for unconfined host threads. For container threads, ensures the container and
     * broker are running, binds host-side credential injection on ContainerIngress, and returns
     * the scrubbed env + `exec-stdio --spec-stdin` spawn builder. Never silently falls back to host.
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
  const targetResolver = yield* Effect.serviceOption(ContainerTarget.ContainerTarget);
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const broker = yield* ContainerBroker.ContainerBroker;
  const paths = yield* ContainerPaths.ContainerPaths;
  const gitAuthz = yield* Effect.serviceOption(ContainerGitAuthz.ContainerGitAuthz);

  const prepare = Effect.fn("ContainerClaudeLaunch.prepare")(function* (input: {
    readonly threadId: ThreadId;
    readonly hostEnv: Readonly<Record<string, string | undefined>>;
    readonly credentialResolver: ClaudeHostCredentialResolver;
  }) {
    let ownerThreadId = input.threadId;
    if (Option.isSome(targetResolver)) {
      const resolved = yield* targetResolver.value.resolveThread(input.threadId);
      if (resolved.target === "host") return null;
      if (resolved.target === "unknown") {
        return yield* new ContainerConfinementError({
          code: "confinement_escalation",
          reason: `Cannot launch thread ${input.threadId}: container target state is unknown (${resolved.reason}).`,
        });
      }
      ownerThreadId = resolved.ownerThreadId;
    } else {
      const confined = yield* store.isConfinedThread(input.threadId);
      if (!confined) return null;
    }

    const handle = yield* reconciler.ensureRunning(ownerThreadId).pipe(
      Effect.mapError((err) =>
        err._tag === "ContainerEngineUnavailable"
          ? new ContainerEngineUnavailable({
              ...(err.engineKind === undefined ? {} : { engineKind: err.engineKind }),
              reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.reason}`,
            })
          : err,
      ),
    );

    const gitConfigEnv =
      Option.isSome(gitAuthz) && handle.record.projectRootPath !== null
        ? (yield* gitAuthz.value
            .prepareForThread({
              threadId: ownerThreadId,
              generation: handle.record.generation,
              projectRootPath: handle.record.projectRootPath,
            })
            .pipe(Effect.orElseSucceed(() => null)))?.gitConfigEnv
        : undefined;

    // Host-only mutable credential override updated by ClaudeAdapter.updateEnvironment so live OAuth
    // token refreshes rotate strictly on the host gateway and never enter container stdin.
    let refreshedHeadersOverride: Readonly<Record<string, string>> | null = null;

    yield* ingress.registerProviderBinding(ownerThreadId, {
      generation: handle.record.generation,
      allowedHosts: CLAUDE_ALLOWED_GATEWAY_HOSTS,
      authorize: async ({ host, method, path }) => {
        if (!CLAUDE_ALLOWED_GATEWAY_HOSTS.has(host)) {
          return { allowed: false, denyStatus: 403, denyReason: `host ${host} not allowed` };
        }
        if (!ContainerIngress.isAllowedClaudeGatewayPath(path, method)) {
          return {
            allowed: false,
            denyStatus: 403,
            denyReason: `${method} ${path} not allowed`,
          };
        }
        const headers =
          refreshedHeadersOverride ?? (await input.credentialResolver.resolveHeaders());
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

    const parsedUid = Number.parseInt(handle.harnessUser.split(":")[0] ?? "", 10);
    if (Number.isInteger(parsedUid) && parsedUid > 0) {
      harnessUidByThread.set(ownerThreadId, parsedUid);
    }

    const baseEnv = buildContainerClaudeEnv(
      input.hostEnv,
      input.credentialResolver.authMode,
      gitConfigEnv,
    );
    const execStdioPrefix = yield* broker
      .execStdioSpec({
        threadId: ownerThreadId,
        user: handle.harnessUser,
        workingDir: "/workspace",
        env: Object.entries(baseEnv).map(([k, v]) => `${k}=${v}`),
        cmd: [CONTAINER_CLAUDE_BIN],
        specStdin: true,
      })
      .pipe(
        Effect.mapError((err) =>
          err._tag === "ContainerEngineUnavailable"
            ? new ContainerEngineUnavailable({
                ...(err.engineKind === undefined ? {} : { engineKind: err.engineKind }),
                reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.reason}`,
              })
            : new ContainerEngineUnavailable({
                reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.detail}`,
              }),
        ),
      );

    const buildExecSpec = ({
      args,
      extraEnv,
    }: {
      readonly args: ReadonlyArray<string>;
      readonly extraEnv?: Readonly<Record<string, string | undefined>>;
    }): ContainerBroker.ExecStdioSpec => {
      const merged = mergeSafeContainerClaudeEnv(baseEnv, extraEnv);
      return ContainerBroker.buildExecStdioSpec({
        brokerBin: execStdioPrefix.command,
        controlSocketPath: paths.controlSocketPath,
        threadId: ownerThreadId,
        user: handle.harnessUser,
        workingDir: "/workspace",
        env: Object.entries(merged).map(([k, v]) => `${k}=${v}`),
        cmd: [CONTAINER_CLAUDE_BIN, ...args],
        specStdin: true,
      });
    };

    const updateCredentials = (
      variables: Readonly<Record<string, string>>,
    ): Readonly<Record<string, string>> => {
      const { refreshedHeaders, safeContainerVariables } = applyContainerClaudeEnvUpdate(variables);
      if (refreshedHeaders !== null) {
        refreshedHeadersOverride = refreshedHeaders;
      }
      return safeContainerVariables;
    };

    const reportOmittedMcpServers = (items: ReadonlyArray<ContainerOmittedItem>): void => {
      if (items.length === 0) {
        omittedMcpByThread.delete(ownerThreadId);
      } else {
        omittedMcpByThread.set(ownerThreadId, items);
      }
    };

    return {
      threadId: ownerThreadId,
      mcpServerUrl: CONTAINER_MCP_SERVER_URL,
      containerEnv: baseEnv,
      execStdioPrefix,
      buildExecSpec,
      updateCredentials,
      reportOmittedMcpServers,
      spawnSpecFor: ({ args, extraEnv }) => {
        const merged = mergeSafeContainerClaudeEnv(baseEnv, extraEnv);
        const envPairs = Object.entries(merged).map(([k, v]) => `${k}=${v}`);
        return broker
          .execStdioSpec({
            threadId: ownerThreadId,
            user: handle.harnessUser,
            workingDir: "/workspace",
            env: envPairs,
            cmd: [CONTAINER_CLAUDE_BIN, ...args],
            specStdin: true,
          })
          .pipe(
            Effect.mapError((err) =>
              err._tag === "ContainerEngineUnavailable"
                ? err
                : new ContainerEngineUnavailable({
                    reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${err.detail}`,
                  }),
            ),
          );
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

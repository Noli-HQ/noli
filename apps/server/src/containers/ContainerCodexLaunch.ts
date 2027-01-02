/**
 * Codex inside a container. The container's sign-in is a placeholder; the real one stays in the
 * host's vault and is added to each request at the gateway, which allows only the endpoints a turn
 * needs.
 */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerConfinementError,
  ContainerEngineUnavailable,
  type ContainerOperationError,
} from "@noli/contracts/containers";
import { tokenizeCliArgs } from "@noli/shared/cliArgs";
import { CONTAINER_CODEX_CHATGPT_ENABLED } from "@noli/shared/containerPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { parse as parseToml, stringify as stringifyToml } from "smol-toml";

import { codexAppServerArgs } from "../provider/codexLaunchArgs.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import { CONTAINER_POLICY_REFUSAL } from "./ContainerExit.ts";
import {
  CONTAINER_HOME,
  CONTAINER_MCP_SERVER_URL,
  CONTAINER_WORKSPACE,
  containerHarnessEnvironment,
} from "./containerHarnessEnv.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import { CHATGPT_UNSUPPORTED_REASON } from "./providerContainerSupport.ts";

const CONTAINER_CODEX_BIN = "/noli/bin/codex";
const CONTAINER_CODEX_HOME = `${CONTAINER_HOME}/.codex`;

/** An account's sign-in as the host's `auth.json` holds it. */
export type CodexHostCredential =
  | { readonly mode: "api_key"; readonly apiKey: string }
  | {
      readonly mode: "chatgpt";
      readonly accessToken: string;
      readonly accountId: string | null;
      readonly planType: string | null;
      readonly fedramp: boolean;
    };

const AUTH_CLAIM = "https://api.openai.com/auth";

const HostAuthFile = Schema.fromJsonString(
  Schema.Struct({
    OPENAI_API_KEY: Schema.optional(Schema.NullOr(Schema.String)),
    tokens: Schema.optional(
      Schema.NullOr(
        Schema.Struct({
          access_token: Schema.optional(Schema.String),
          id_token: Schema.optional(Schema.String),
          account_id: Schema.optional(Schema.NullOr(Schema.String)),
        }),
      ),
    ),
  }),
);
const decodeHostAuthFile = Schema.decodeUnknownOption(HostAuthFile);

const PublicClaims = Schema.fromJsonString(
  Schema.Struct({
    [AUTH_CLAIM]: Schema.optional(
      Schema.Struct({
        chatgpt_account_id: Schema.optional(Schema.NullOr(Schema.String)),
        chatgpt_plan_type: Schema.optional(Schema.NullOr(Schema.String)),
        chatgpt_account_is_fedramp: Schema.optional(Schema.Boolean),
      }),
    ),
  }),
);
const decodePublicClaims = Schema.decodeUnknownOption(PublicClaims);

const publicClaims = (jwt: string | undefined) => {
  const payload = jwt?.split(".")[1];
  return payload === undefined
    ? undefined
    : Option.getOrUndefined(
        decodePublicClaims(Buffer.from(payload, "base64url").toString("utf8")),
      )?.[AUTH_CLAIM];
};

/** Reads the host's `auth.json`. Null when signed out. */
export const parseCodexHostCredential = (authJson: string): CodexHostCredential | null => {
  const auth = Option.getOrUndefined(decodeHostAuthFile(authJson));
  const accessToken = auth?.tokens?.access_token;
  if (accessToken) {
    const claims = publicClaims(auth.tokens?.id_token);
    return {
      mode: "chatgpt",
      accessToken,
      accountId: auth.tokens?.account_id || claims?.chatgpt_account_id || null,
      planType: claims?.chatgpt_plan_type ?? null,
      fedramp: claims?.chatgpt_account_is_fedramp === true,
    };
  }
  return auth?.OPENAI_API_KEY ? { mode: "api_key", apiKey: auth.OPENAI_API_KEY } : null;
};

// Codex renews a sign-in it thinks is old, so neither date may ever come near.
const FAR_FUTURE = "2100-01-01T00:00:00Z";

/**
 * The container's `auth.json`: a dummy key, or an unsigned token with only the claims Codex picks
 * its models and headers by. The same account always gives the same text.
 */
export const codexPlaceholderAuth = (credential: CodexHostCredential): string => {
  if (credential.mode === "api_key") {
    return JSON.stringify({
      auth_mode: "apikey",
      OPENAI_API_KEY: "sk-noli-container-placeholder",
    });
  }
  const encode = (value: unknown) =>
    Buffer.from(JSON.stringify(value), "utf8").toString("base64url");
  const token = [
    encode({ alg: "none", typ: "JWT" }),
    encode({
      exp: Date.parse(FAR_FUTURE) / 1000,
      [AUTH_CLAIM]: {
        chatgpt_account_id: credential.accountId,
        chatgpt_plan_type: credential.planType,
        ...(credential.fedramp ? { chatgpt_account_is_fedramp: true } : {}),
      },
    }),
    encode("noli-container-placeholder"),
  ].join(".");
  return JSON.stringify({
    auth_mode: "chatgpt",
    OPENAI_API_KEY: null,
    tokens: {
      id_token: token,
      access_token: token,
      refresh_token: "",
      account_id: credential.accountId,
    },
    last_refresh: FAR_FUTURE,
  });
};

interface GatewayEndpoint {
  readonly method: "GET" | "POST";
  /** A model stream over `wss://`, which Codex opens with a GET on the POST endpoint. */
  readonly webSocket?: true;
}

const GATEWAYS: Record<
  CodexHostCredential["mode"],
  { readonly host: string; readonly endpoints: ReadonlyMap<string, GatewayEndpoint> }
> = {
  api_key: {
    host: "api.openai.com",
    endpoints: new Map([
      ["/v1/responses", { method: "POST" }],
      ["/v1/responses/compact", { method: "POST" }],
      ["/v1/models", { method: "GET" }],
    ]),
  },
  // Not `ps/mcp` or `ps/plugins`: they would give the agent the user's connected apps.
  chatgpt: {
    host: "chatgpt.com",
    endpoints: new Map([
      ["/backend-api/codex/responses", { method: "POST", webSocket: true }],
      ["/backend-api/codex/responses/compact", { method: "POST" }],
      ["/backend-api/codex/models", { method: "GET" }],
      ["/backend-api/wham/accounts/check", { method: "GET" }],
      ["/backend-api/wham/settings/user", { method: "GET" }],
    ]),
  },
};

export interface CodexGatewayRequest {
  readonly host: string;
  readonly method: string;
  readonly path: string;
  /** Set by a broker that forwards upgrades. */
  readonly upgrade?: string | undefined;
}

const STRIPPED_HEADERS = ["authorization", "x-api-key", "chatgpt-account-id", "x-openai-fedramp"];

/** Decides one request from the container, and adds the account's credential when it is allowed. */
export const authorizeCodexRequest = (
  mode: CodexHostCredential["mode"],
  credential: CodexHostCredential | null,
  request: CodexGatewayRequest,
): ContainerIngress.ContainerProviderAuthDecision => {
  const gateway = GATEWAYS[mode];
  const path = request.path.split("?", 1)[0]!;
  const method = request.method.toUpperCase();
  const endpoint =
    request.host.toLowerCase() === gateway.host ? gateway.endpoints.get(path) : undefined;
  const refuse = (denyStatus: number) => ({
    allowed: false,
    denyStatus,
    denyReason: `${CONTAINER_POLICY_REFUSAL}: ${method} ${path} is not allowed`,
  });
  if (endpoint === undefined) return refuse(403);
  const webSocket = request.upgrade?.toLowerCase() === "websocket";
  if (webSocket ? endpoint.webSocket !== true || method !== "GET" : endpoint.method !== method) {
    // Codex goes on over HTTPS when a WebSocket is answered 426, and retries on anything else.
    return refuse(webSocket || (method === "GET" && endpoint.method === "POST") ? 426 : 403);
  }
  if (credential === null || credential.mode !== mode) {
    // No policy mark: this one is the account's, and another account can serve the turn.
    return {
      allowed: false,
      denyStatus: 401,
      denyReason: "This Codex account is signed out on this machine.",
    };
  }
  return {
    allowed: true,
    stripHeaders: STRIPPED_HEADERS,
    injectHeaders:
      credential.mode === "api_key"
        ? { Authorization: `Bearer ${credential.apiKey}` }
        : {
            Authorization: `Bearer ${credential.accessToken}`,
            ...(credential.accountId === null
              ? {}
              : { "ChatGPT-Account-ID": credential.accountId }),
            ...(credential.fedramp ? { "X-OpenAI-Fedramp": "true" } : {}),
          },
  };
};

/**
 * The only Codex settings a container takes from the host's. Everything else can name a host path
 * or command (`notify`, `mcp_servers`, `marketplaces`) or move the model traffic off the gateway
 * (`model_providers`, `openai_base_url`), and a keyring holds no sign-in here
 * (`cli_auth_credentials_store`).
 */
const CARRIED_SETTINGS: ReadonlySet<string> = new Set([
  "analytics",
  "check_for_update_on_startup",
  "features",
  "feedback",
  "hide_agent_reasoning",
  "model_auto_compact_token_limit",
  "model_reasoning_summary",
  "model_verbosity",
  "personality",
  "project_doc_max_bytes",
  "show_raw_agent_reasoning",
  "tool_output_token_limit",
  "web_search",
]);

/** Features that reach the user's connected apps, which the gateway refuses anyway. */
const DISABLED_FEATURES = ["apps", "connectors", "plugins"];

const isPlain = (value: unknown) =>
  typeof value === "string" || typeof value === "number" || typeof value === "boolean";

/** `config.toml` for the container: the carried settings, and trust for its one workspace. */
export const containerCodexConfig = (hostConfig: string | null): string => {
  let host: Record<string, unknown> = {};
  try {
    host = hostConfig === null ? {} : parseToml(hostConfig);
  } catch {
    // Codex on the host reports a broken file; here its defaults serve.
  }
  const carried = Object.entries(host).filter(
    ([key, value]) => CARRIED_SETTINGS.has(key) && isPlain(value),
  );
  return stringifyToml({
    ...Object.fromEntries(carried),
    cli_auth_credentials_store: "file",
    projects: { [CONTAINER_WORKSPACE]: { trust_level: "trusted" } },
  });
};

/** The host's launch arguments without those that name host paths, commands or endpoints. */
export const containerCodexArgs = (launchArgs: string): ReadonlyArray<string> => {
  const kept: Array<string> = [];
  const args = tokenizeCliArgs(launchArgs);
  for (let index = 0; index < args.length; index++) {
    const inline = /^(?:--config|-c)=(.+)$/su.exec(args[index]!)?.[1];
    const setting =
      inline ?? (args[index] === "-c" || args[index] === "--config" ? args[++index] : undefined);
    const root = setting === undefined ? undefined : /^[\w-]+/u.exec(setting)?.[0];
    if (setting !== undefined && root !== undefined && CARRIED_SETTINGS.has(root)) {
      kept.push("-c", setting);
    }
  }
  return [
    ...codexAppServerArgs(),
    ...kept,
    "-c",
    "cli_auth_credentials_store=file",
    ...DISABLED_FEATURES.flatMap((feature) => ["-c", `features.${feature}=false`]),
  ];
};

/**
 * Puts the placeholder files in place, then becomes Codex. They are written only when they differ,
 * so a container that mounts the same files read-only starts too, and one that mounts others fails.
 */
const LAUNCH_SCRIPT = `set -eu
umask 077
mkdir -p "$CODEX_HOME"
put() {
  if [ -L "$1" ]; then rm -f "$1"; fi
  if [ "$(cat "$1" 2>/dev/null || true)" != "$2" ]; then printf '%s\\n' "$2" > "$1"; fi
}
put "$CODEX_HOME/auth.json" "$NOLI_CODEX_AUTH"
put "$CODEX_HOME/config.toml" "$NOLI_CODEX_CONFIG"
unset NOLI_CODEX_AUTH NOLI_CODEX_CONFIG
exec "$@"`;

/** How the app-server starts in the container. None of it is secret: it shows in the host's `ps`. */
export const containerCodexCommand = (input: {
  readonly credential: CodexHostCredential;
  readonly hostEnvironment: Readonly<Record<string, string | undefined>>;
  readonly hostConfig: string | null;
  readonly launchArgs: string;
}) => {
  const environment = {
    ...containerHarnessEnvironment(input.hostEnvironment),
    CODEX_HOME: CONTAINER_CODEX_HOME,
    CODEX_SQLITE_HOME: CONTAINER_CODEX_HOME,
    NOLI_CODEX_AUTH: codexPlaceholderAuth(input.credential),
    NOLI_CODEX_CONFIG: containerCodexConfig(input.hostConfig).trimEnd(),
  };
  return {
    env: Object.entries(environment).map(([name, value]) => `${name}=${value}`),
    cmd: [
      "/bin/sh",
      "-c",
      LAUNCH_SCRIPT,
      "noli-codex",
      CONTAINER_CODEX_BIN,
      ...containerCodexArgs(input.launchArgs),
    ],
  };
};

/** The thread's gateway: one provider host, and the account's sign-in read for each request. */
export const codexGatewayBinding = (input: {
  readonly generation: number;
  readonly mode: CodexHostCredential["mode"];
  readonly readCredential: () => Promise<CodexHostCredential | null>;
}): ContainerIngress.ContainerProviderAuthBinding => ({
  generation: input.generation,
  allowedHosts: new Set([GATEWAYS[input.mode].host]),
  // Delegate WebSocket upgrade decisions to authorizeCodexRequest so api_key mode answers 426
  // (prompting Codex to switch cleanly to HTTPS SSE) rather than a 403 policy refusal.
  allowWebSocketUpgrade: true,
  authorize: async (request: CodexGatewayRequest) =>
    authorizeCodexRequest(input.mode, await input.readCredential(), request),
});

/** The account needs a sign-in on the host; unlike a container failure, another account can serve. */
export class CodexContainerSignedOutError extends Schema.TaggedError<CodexContainerSignedOutError>()(
  "CodexContainerSignedOutError",
  {},
) {
  override get message(): string {
    return "This Codex account is signed out on this machine.";
  }
}

export interface PreparedContainerCodexLaunch {
  /** The thread that owns the container. */
  readonly threadId: ThreadId;
  readonly generation: number;
  /** Starts the app-server in the container, over this process's own pipes. */
  readonly spawn: ContainerBroker.ExecStdioSpec;
  readonly mcpServerUrl: string;
  /** Takes the thread's gateway back from another harness that ran in the same container. */
  readonly bindGateway: Effect.Effect<void>;
}

export class ContainerCodexLaunch extends Context.Service<
  ContainerCodexLaunch,
  {
    /**
     * Null for a Host thread. Otherwise starts the container if needed and returns how to run
     * Codex in it; it fails rather than fall back to the host.
     */
    readonly prepare: (input: {
      readonly threadId: ThreadId;
      readonly hostEnvironment: Readonly<Record<string, string | undefined>>;
      /** The account's sign-in as it is now: read again for every request the gateway serves. */
      readonly readCredential: Effect.Effect<CodexHostCredential | null>;
      /** The host's `config.toml`, read only for a container thread. */
      readonly readConfig: Effect.Effect<string | null>;
      readonly launchArgs: string;
    }) => Effect.Effect<
      PreparedContainerCodexLaunch | null,
      | CodexContainerSignedOutError
      | ContainerEngineUnavailable
      | ContainerConfinementError
      | ContainerOperationError
    >;
  }
>()("noli/containers/ContainerCodexLaunch") {}

const markedUnavailable = (error: ContainerEngineUnavailable) =>
  new ContainerEngineUnavailable({
    ...(error.engineKind === undefined ? {} : { engineKind: error.engineKind }),
    reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${error.reason}`,
  });

const make = Effect.gen(function* () {
  const targets = yield* ContainerTarget.ContainerTarget;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const broker = yield* ContainerBroker.ContainerBroker;
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());

  const prepare: ContainerCodexLaunch["Service"]["prepare"] = Effect.fn(
    "ContainerCodexLaunch.prepare",
  )(function* (input) {
    const target = yield* targets.resolveThread(input.threadId);
    if (target.target === "host") return null;
    if (target.target === "unknown") {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `Cannot launch thread ${input.threadId}: container target state is unknown (${target.reason}).`,
      });
    }
    const credential = yield* input.readCredential;
    if (credential === null) return yield* new CodexContainerSignedOutError();
    if (credential.mode === "chatgpt" && !CONTAINER_CODEX_CHATGPT_ENABLED) {
      return yield* new ContainerConfinementError({
        code: "unsupported_driver",
        reason: CHATGPT_UNSUPPORTED_REASON,
      });
    }
    const handle = yield* reconciler
      .ensureRunning(target.ownerThreadId)
      .pipe(Effect.catchTags({ ContainerEngineUnavailable: (error) => markedUnavailable(error) }));
    const { generation } = handle.record;
    const bindGateway = ingress.registerProviderBinding(
      target.ownerThreadId,
      codexGatewayBinding({
        generation,
        mode: credential.mode,
        readCredential: () => runPromise(input.readCredential),
      }),
    );
    yield* bindGateway;
    const spawn = yield* broker
      .execStdioSpec({
        threadId: target.ownerThreadId,
        user: handle.harnessUser,
        workingDir: CONTAINER_WORKSPACE,
        ...containerCodexCommand({
          credential,
          hostEnvironment: input.hostEnvironment,
          hostConfig: yield* input.readConfig,
          launchArgs: input.launchArgs,
        }),
      })
      .pipe(Effect.catchTags({ ContainerEngineUnavailable: (error) => markedUnavailable(error) }));
    return {
      threadId: target.ownerThreadId,
      generation,
      spawn,
      mcpServerUrl: CONTAINER_MCP_SERVER_URL,
      bindGateway,
    };
  });

  return ContainerCodexLaunch.of({ prepare });
});

export const layer = Layer.effect(ContainerCodexLaunch, make);

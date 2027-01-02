/**
 * Antigravity inside a container. It starts with a placeholder sign-in; the real one stays in the
 * host's vault and is added to each request at the gateway, which allows only the recorded Cloud
 * Code operations. A renewed access token therefore serves the next request without a restart.
 */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
} from "@noli/contracts/containers";
import type { AntigravityAuthMethod } from "@noli/contracts/settings";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";

import { ANTIGRAVITY_MANAGED_ENVIRONMENT } from "../managedTools/managedExecutable.ts";
import {
  type AntigravityProfileBridge,
  AntigravityInspectionError,
  type ConfinedAntigravityProfileAccess,
  makeConfinedAntigravityProfileAccess,
} from "../provider/acp/AntigravityProfileAccess.ts";
import type { AntigravityTokenFile } from "../provider/antigravitySignIn.ts";
import {
  ANTIGRAVITY_CLOUD_CODE_MANIFEST,
  CLOUD_CODE_HOSTS,
  type CloudCodeManifest,
} from "./cloudCodeManifest.ts";
import { makeContainerAntigravityInspector } from "./ContainerAntigravityInspector.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerExit from "./ContainerExit.ts";
import * as ContainerFiles from "./ContainerFiles.ts";
import {
  CONTAINER_HOME,
  CONTAINER_MCP_SERVER_URL,
  CONTAINER_WORKSPACE,
  containerHarnessEnvironment,
} from "./containerHarnessEnv.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import { makeContainerLoopbackHttpClient } from "./ContainerOpenCodeLaunch.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import { runFramedExecOnSocket } from "./framedExec.ts";
import {
  CONTAINER_ANTIGRAVITY_FS_ROOT,
  CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
  CONTAINER_INPUTS_DIR,
} from "./overlayTargets.ts";
import {
  ANTIGRAVITY_UNSUPPORTED_REASONS,
  antigravityContainerQualified,
} from "./providerContainerSupport.ts";

const CONTAINER_ANTIGRAVITY_BIN = "/noli/bin/antigravity";

/** How a container's harness is signed in: the host adds the credential, and nothing else exists. */
export type ContainerAuthState = { readonly authTier: "host_gateway" };

/**
 * What an image may set that would move agy to another account, project, browser or keyring.
 * `docker exec` starts from the image's environment, so leaving these out of ours is not enough.
 */
const UNSET_VARIABLES = [
  "ALL_PROXY",
  "all_proxy",
  "http_proxy",
  "https_proxy",
  "no_proxy",
  "AGY_ACP_CCPA_PROJECT",
  "AGY_ACP_ENABLE_OAUTH",
  "CLOUDSDK_ACTIVE_CONFIG_NAME",
  "CLOUDSDK_AUTH_ACCESS_TOKEN",
  "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE",
  "CLOUDSDK_CONFIG",
  "CLOUDSDK_CORE_ACCOUNT",
  "CLOUDSDK_CORE_PROJECT",
  "DBUS_SESSION_BUS_ADDRESS",
  "DESKTOP_SESSION",
  "DISPLAY",
  "GCLOUD_PROJECT",
  "GEMINI_API_KEY",
  "GNOME_KEYRING_CONTROL",
  "GOOGLE_API_KEY",
  "GOOGLE_APPLICATION_CREDENTIALS",
  "GOOGLE_CLOUD_LOCATION",
  "GOOGLE_CLOUD_PROJECT",
  "GOOGLE_CLOUD_QUOTA_PROJECT",
  "GOOGLE_CLOUD_REGION",
  "GOOGLE_GEMINI_BASE_URL",
  "GOOGLE_GENAI_USE_VERTEXAI",
  "GOOGLE_VERTEX_BASE_URL",
  "SSH_AUTH_SOCK",
  "SSL_CERT_DIR",
  "WAYLAND_DISPLAY",
  "XAUTHORITY",
  "XDG_CURRENT_DESKTOP",
  "XDG_RUNTIME_DIR",
] as const;

export const containerAntigravityEnvironment = (
  host: Readonly<Record<string, string | undefined>>,
): Record<string, string> => ({
  ...containerHarnessEnvironment(host),
  HOME: CONTAINER_HOME,
  GEMINI_HOME: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
  AGY_ACP_FORCE_FILE_STORAGE: "1",
  ...ANTIGRAVITY_MANAGED_ENVIRONMENT,
  BROWSER: "/bin/false",
  PYTHONUNBUFFERED: "1",
});

/** How agy starts in the container. None of it is secret: it shows in the host's `ps`. */
export const containerAntigravityCommand = (input: {
  readonly hostEnvironment: Readonly<Record<string, string | undefined>>;
  readonly logFile: string;
}) => ({
  env: Object.entries(containerAntigravityEnvironment(input.hostEnvironment)).map(
    ([name, value]) => `${name}=${value}`,
  ),
  cmd: [
    "/bin/sh",
    "-c",
    `unset ${UNSET_VARIABLES.join(" ")}\nexec "$@"`,
    "noli-antigravity",
    CONTAINER_ANTIGRAVITY_BIN,
    "acp",
    "--disable-telemetry",
    "--gemini-dir",
    CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
    "--app-data-dir",
    "antigravity-acp",
    "--log-file",
    input.logFile,
  ],
});

/**
 * Proves the container can run a session before agy does: both tools, the immutable profile files,
 * and a browser command that opens nothing. It asks no one anything and starts no helper.
 */
const PREFLIGHT_SCRIPT = `set -u
[ -x /noli/bin/antigravity ] || exit 11
[ -x /noli/bin/sqlite3 ] || exit 12
profile="$GEMINI_HOME/antigravity-acp"
[ -d "$profile" ] && [ -w "$profile" ] && [ -d "$GEMINI_HOME/config" ] || exit 13
for file in "$profile/settings.json" "$profile/antigravity-oauth-token"; do
  [ -f "$file" ] && [ ! -L "$file" ] && [ ! -w "$file" ] || exit 13
done
[ ! -w "$GEMINI_HOME" ] && [ ! -w "$GEMINI_HOME/config" ] || exit 13
[ -x /bin/false ] && ! /bin/false || exit 14
mkdir -p "$profile/log" || exit 13`;

const PREFLIGHT_FAILURES: Readonly<Record<number, string>> = {
  11: "Antigravity is not installed in this container. Rebuild it to add Antigravity.",
  12: "This container has no session reader for Antigravity. Rebuild it to add one.",
  13: "This container has no protected Antigravity profile. Rebuild it to add one.",
  14: "This container's image has no /bin/false, which keeps Antigravity from opening a browser.",
};

/** The Google account a sign-in belongs to. Renewing its token keeps it; signing in anew may not. */
const accountOf = (credential: AntigravityTokenFile) =>
  credential.id_token_email?.trim().toLowerCase() ?? null;

const STRIPPED_HEADERS = ["authorization", "x-goog-api-key", "proxy-authorization", "cookie"];

/** Adds the sign-in as it is now. The ingress has already refused all but the recorded operations. */
export const antigravityGatewayDecision = (input: {
  readonly credential: AntigravityTokenFile | undefined;
  /** The account the session started on. */
  readonly account: string | null;
  readonly now: number;
}): ContainerIngress.ContainerProviderAuthDecision => {
  const { credential } = input;
  // None of these carries the policy mark: they are the account's, and another one can serve.
  const refuse = (denyReason: string) => ({ allowed: false, denyStatus: 401, denyReason });
  if (credential === undefined) {
    return refuse("This Antigravity account is signed out on this machine.");
  }
  if (accountOf(credential) !== input.account) {
    return refuse("This Antigravity account was signed in to another Google account.");
  }
  const expiresAt = Date.parse(credential.token.expiry ?? "");
  if (Number.isFinite(expiresAt) && expiresAt <= input.now) {
    return refuse("This Antigravity sign-in expired before it was renewed.");
  }
  return {
    allowed: true,
    stripHeaders: STRIPPED_HEADERS,
    injectHeaders: { Authorization: `Bearer ${credential.token.access_token}` },
  };
};

/** The account needs a sign-in on the host; unlike a container failure, another account can serve. */
export class AntigravityContainerSignedOutError extends Schema.TaggedError<AntigravityContainerSignedOutError>()(
  "AntigravityContainerSignedOutError",
  {},
) {
  override get message(): string {
    return "This Antigravity account is signed out on this machine.";
  }
}

/**
 * The account's sign-in in the vault, as it is when asked. Undefined means signed out; a vault that
 * could not be read fails instead, which says nothing about the account.
 */
export type ReadAntigravityCredential = Effect.Effect<
  AntigravityTokenFile | undefined,
  { readonly message: string }
>;

export interface PreparedContainerAntigravityLaunch {
  /** The thread that owns the container. */
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly auth: ContainerAuthState;
  /** Starts agy in the container, over this process's own pipes. */
  readonly spawn: (
    logFile: string,
  ) => Effect.Effect<
    ContainerBroker.ExecStdioSpec,
    ContainerEngineUnavailable | ContainerOperationError
  >;
  readonly mcpServerUrl: string;
  /** Takes the thread's gateway back from another harness that ran in the same container. */
  readonly bindGateway: Effect.Effect<void>;
  readonly profile: ConfinedAntigravityProfileAccess;
  /**
   * Whether the session must reopen: the container is another generation, or the account signed
   * out or changed. A renewed token is neither.
   */
  readonly bindingChanged: Effect.Effect<boolean>;
  /** Copies an attachment where the container can read it. */
  readonly stageAttachment: (
    hostPath: string,
  ) => Effect.Effect<ContainerInputs.StagedContainerInput, ContainerOperationError>;
  readonly classifyExit: (text?: string) => Effect.Effect<ContainerExit.ContainerExitReason | null>;
  /** Ends this session's gateway and its reads of the profile. */
  readonly release: Effect.Effect<void>;
}

export type PrepareContainerAntigravityError =
  | AntigravityContainerSignedOutError
  | ContainerEngineUnavailable
  | ContainerConfinementError
  | ContainerOperationError;

export class ContainerAntigravityLaunch extends Context.Service<
  ContainerAntigravityLaunch,
  {
    /**
     * Null for a Host thread. Otherwise starts the container if needed and returns how to run
     * Antigravity in it; it fails rather than fall back to the host.
     */
    readonly prepare: (input: {
      readonly threadId: ThreadId;
      readonly authMethod: AntigravityAuthMethod;
      readonly hostEnvironment: Readonly<Record<string, string | undefined>>;
      /** The account's sign-in as it is now: read again for every request the gateway serves. */
      readonly readCredential: ReadAntigravityCredential;
    }) => Effect.Effect<
      PreparedContainerAntigravityLaunch | null,
      PrepareContainerAntigravityError
    >;
  }
>()("noli/containers/ContainerAntigravityLaunch") {}

const markedUnavailable = (error: ContainerEngineUnavailable) =>
  new ContainerEngineUnavailable({
    ...(error.engineKind === undefined ? {} : { engineKind: error.engineKind }),
    reason: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} ${error.reason}`,
  });

const unavailable = (detail: string) =>
  new AntigravityInspectionError({ reason: "unavailable", detail });

const READDIR_PAGE_ENTRIES = 2_000;
const READ_CHUNK_BYTES = ContainerFiles.CONTAINER_FS_MAX_CHUNK_BYTES;

/** The profile's folder as the thread's bridge serves it. */
const makeProfileBridge = (
  broker: ContainerBroker.ContainerBroker["Service"],
  threadId: ThreadId,
  run: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>,
): AntigravityProfileBridge => {
  const at = { threadId, root: CONTAINER_ANTIGRAVITY_FS_ROOT };
  return {
    stat: async (path) => {
      const entry = await run(broker.fsStat({ ...at, path }));
      if (!entry.ok && entry.error_code !== "not_found") {
        if (entry.error_code === "symlink_rejected") {
          return { kind: "symlink", size: 0, dev: 0, ino: 0 };
        }
        throw unavailable("its profile could not be read.");
      }
      if (!entry.ok || !entry.exists || entry.kind === undefined) return undefined;
      if (entry.dev === undefined || entry.ino === undefined || entry.size === undefined) {
        throw unavailable("its container's bridge does not identify files.");
      }
      return { kind: entry.kind, size: entry.size, dev: entry.dev, ino: entry.ino };
    },
    list: async (path, maxEntries) => {
      const names: Array<string> = [];
      let cursor: string | undefined;
      do {
        const page = await run(
          broker.fsReaddir({ ...at, path, cursor, maxEntries: READDIR_PAGE_ENTRIES }),
        );
        if (!page.ok) throw unavailable("its profile could not be listed.");
        names.push(...page.entries.map((entry) => entry.name));
        cursor = page.next_cursor || undefined;
        if (names.length > maxEntries || (page.truncated && cursor === undefined)) {
          throw new AntigravityInspectionError({
            reason: "output_limit",
            detail: "its profile holds more files than Noli reads.",
          });
        }
      } while (cursor !== undefined);
      return names;
    },
    read: async (path, offset, length) => {
      const chunks: Array<Buffer> = [];
      let read = 0;
      let first: ContainerBroker.BrokerFSReadHeader | undefined;
      do {
        const { header, data } = await run(
          broker.fsRead({
            ...at,
            path,
            offset: offset + read,
            maxBytes: Math.max(1, Math.min(READ_CHUNK_BYTES, length - read)),
          }),
        );
        if (!header.ok) {
          const gone = ["not_found", "symlink_rejected", "not_regular_file"];
          if (gone.includes(header.error_code ?? "")) return undefined;
          throw unavailable("its profile could not be read.");
        }
        first ??= header;
        if (header.dev !== first.dev || header.ino !== first.ino) {
          throw new AntigravityInspectionError({
            reason: "identity_changed",
            detail: "a profile file was replaced during the read.",
          });
        }
        chunks.push(data);
        read += data.length;
        if (header.eof || data.length === 0) break;
      } while (read < length);
      return { bytes: Buffer.concat(chunks, read), size: first.total_size };
    },
  };
};

/** Files the agent may ask its client for: its workspace, and the attachments Noli staged. */
const makeClientFileReader =
  (
    files: ContainerFiles.ContainerFiles["Service"],
    threadId: ThreadId,
    run: <A, E>(effect: Effect.Effect<A, E>) => Promise<A>,
  ): ConfinedAntigravityProfileAccess["readClientFile"] =>
  async (path, maxBytes) => {
    const absolute = path.startsWith("/") ? path : `${CONTAINER_WORKSPACE}/${path}`;
    const below = (root: string) =>
      absolute.startsWith(`${root}/`) ? absolute.slice(root.length + 1) : undefined;
    const workspacePath = below(CONTAINER_WORKSPACE);
    const inputName = below(CONTAINER_INPUTS_DIR);
    const read =
      workspacePath !== undefined
        ? files.workspace
            .readAllBounded({ threadId, relativePath: workspacePath, maxBytes })
            .pipe(Effect.map(({ data }) => data))
        : inputName !== undefined && !inputName.includes("/")
          ? files.attachments.read({ threadId, fileName: inputName, maxBytes })
          : undefined;
    if (read === undefined) return { _tag: "outside" };
    return run(
      read.pipe(
        Effect.map((bytes) => ({ _tag: "file" as const, bytes })),
        Effect.catchTags({
          ContainerFileError: (error) => {
            switch (error.code) {
              case "not_found":
                return Effect.succeed({ _tag: "missing" as const });
              case "invalid_path":
              case "symlink_rejected":
                return Effect.succeed({ _tag: "outside" as const });
              case "file_too_large":
                return Effect.succeed({ _tag: "too_large" as const });
              case "not_regular_file":
                return Effect.succeed({ _tag: "unreadable" as const });
              default:
                return Effect.fail(unavailable("a workspace file could not be read."));
            }
          },
        }),
      ),
    );
  };

const sessionFilePaths = (sessionId: string) => {
  const acp = `${CONTAINER_ANTIGRAVITY_MOUNT_ROOT}/antigravity-acp`;
  return [
    ...[".db", ".db-wal", ".db-shm", ".db-journal", ".meta"].map(
      (suffix) => `${acp}/conversations/${sessionId}${suffix}`,
    ),
    `${acp}/brain/${sessionId}`,
    `${acp}/annotations/${sessionId}.pbtxt`,
  ];
};

interface LiveSession {
  active: boolean;
  readonly binding: ContainerIngress.ContainerProviderAuthBinding;
}

// The bridge's own listeners, and OpenCode's server: none of them is agy's.
const RESERVED_PORTS: ReadonlySet<number> = new Set([4096, 18_080, 18_081, 18_082]);

/** `manifest` is the recorded Cloud Code operations; only tests and a qualification run pass one. */
export const make = Effect.fn("ContainerAntigravityLaunch.make")(function* (
  manifest: CloudCodeManifest = ANTIGRAVITY_CLOUD_CODE_MANIFEST,
) {
  const targets = yield* ContainerTarget.ContainerTarget;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const broker = yield* ContainerBroker.ContainerBroker;
  const inputs = yield* ContainerInputs.ContainerInputs;
  const files = yield* ContainerFiles.ContainerFiles;
  const exits = yield* ContainerExit.ContainerExit;
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());

  // The thread's live sessions, so a stopped or replaced container ends all of them at once.
  const sessions = new Map<ThreadId, Set<LiveSession>>();
  const unregister = reconciler.registerLifecycleListener((threadId, reason) =>
    Effect.sync(() => {
      // Importing commits leaves the container, and the session in it, as they are.
      if (reason === "import") return;
      for (const session of sessions.get(threadId) ?? []) session.active = false;
    }),
  );
  yield* Effect.addFinalizer(() => Effect.sync(unregister));

  const prepare: ContainerAntigravityLaunch["Service"]["prepare"] = Effect.fn(
    "ContainerAntigravityLaunch.prepare",
  )(function* (input) {
    const target = yield* targets.resolveThread(input.threadId);
    if (target.target === "host") return null;
    if (target.target === "unknown") {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `Cannot launch thread ${input.threadId}: container target state is unknown (${target.reason}).`,
      });
    }
    if (!antigravityContainerQualified(input.authMethod, manifest)) {
      return yield* new ContainerConfinementError({
        code: "unsupported_driver",
        reason: ANTIGRAVITY_UNSUPPORTED_REASONS[input.authMethod],
      });
    }
    const credential = yield* input.readCredential.pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "antigravityLaunch",
            detail: `Noli could not read this account's sign-in: ${cause.message}`,
          }),
      ),
    );
    if (credential === undefined) return yield* new AntigravityContainerSignedOutError();
    const account = accountOf(credential);

    const handle = yield* reconciler
      .ensureRunning(target.ownerThreadId)
      .pipe(Effect.catchTags({ ContainerEngineUnavailable: (error) => markedUnavailable(error) }));
    const threadId = target.ownerThreadId;
    const { generation } = handle.record;
    const session: LiveSession = {
      active: true,
      binding: {
        generation,
        allowedHosts: new Set<string>(CLOUD_CODE_HOSTS),
        cloudCodeManifest: manifest,
        authorize: () =>
          runPromise(
            Effect.suspend(() =>
              session.active
                ? Effect.all([input.readCredential, Clock.currentTimeMillis]).pipe(
                    Effect.map(([current, now]) =>
                      antigravityGatewayDecision({ credential: current, account, now }),
                    ),
                    Effect.orElseSucceed(() => ({
                      allowed: false,
                      denyStatus: 503,
                      denyReason: "This machine could not read the Antigravity sign-in.",
                    })),
                  )
                : Effect.succeed({
                    allowed: false,
                    denyStatus: 403,
                    denyReason: "no active provider binding for thread",
                  }),
            ),
          ),
      },
    };

    const exec = (command: {
      readonly cmd: ReadonlyArray<string>;
      readonly env?: ReadonlyArray<string>;
      readonly timeoutMs: number;
      readonly maxOutputBytes: number;
    }) =>
      broker
        .openExecStream({
          threadId,
          user: handle.harnessUser,
          workingDir: "/",
          env: command.env ?? ["HOME=/nonexistent", "LANG=C"],
          cmd: command.cmd,
        })
        .pipe(
          Effect.flatMap((socket) =>
            runFramedExecOnSocket({
              socket,
              timeoutMs: command.timeoutMs,
              maxOutputBytes: command.maxOutputBytes,
            }),
          ),
        );

    // Registered before anything else runs in the container, so a stop during the launch counts.
    const siblings = sessions.get(threadId) ?? new Set();
    sessions.set(threadId, siblings.add(session));
    const release = Effect.sync(() => {
      session.active = false;
      siblings.delete(session);
      if (siblings.size === 0 && sessions.get(threadId) === siblings) sessions.delete(threadId);
    }).pipe(
      Effect.andThen(
        Effect.suspend(() =>
          // Another session of this account can still be open in the same container.
          ingress.unregisterProviderBinding(threadId, {
            binding: session.binding,
            successor: [...siblings].findLast((sibling) => sibling.active)?.binding,
          }),
        ),
      ),
    );

    const preflight = yield* exec({
      cmd: ["/bin/sh", "-c", PREFLIGHT_SCRIPT],
      env: [`GEMINI_HOME=${CONTAINER_ANTIGRAVITY_MOUNT_ROOT}`],
      timeoutMs: 15_000,
      maxOutputBytes: 4_096,
    }).pipe(Effect.onError(() => release));
    if (preflight.exitCode !== 0) {
      yield* release;
      return yield* new ContainerOperationError({
        operation: "antigravityPreflight",
        detail:
          PREFLIGHT_FAILURES[preflight.exitCode] ??
          `The container could not check its Antigravity setup (exit ${preflight.exitCode}).`,
      });
    }

    const bindGateway = ingress.registerProviderBinding(threadId, session.binding);
    yield* bindGateway;

    const { inspectorFor } = yield* makeContainerAntigravityInspector({
      geminiHome: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
      exec,
    }).pipe(Effect.orDie);
    const isActive = () => session.active;
    const readCurrent = Effect.map(
      targets.resolveThread(threadId),
      (current) =>
        session.active &&
        current.target === "container" &&
        current.record.generation === generation,
    );
    // A missed notice must not let a read answer from another generation's container. Questions
    // asked in one tick share a lookup, which starts after all of them.
    let lookup: Promise<boolean> | undefined;
    const isCurrent = () =>
      session.active
        ? (lookup ??= Promise.resolve().then(() => {
            lookup = undefined;
            return runPromise(readCurrent);
          }))
        : Promise.resolve(false);
    const profile = makeConfinedAntigravityProfileAccess({
      binding: { threadId, generation, geminiHome: CONTAINER_ANTIGRAVITY_MOUNT_ROOT },
      isCurrent,
      bridge: makeProfileBridge(broker, threadId, runPromise),
      inspect: inspectorFor,
      readClientFile: makeClientFileReader(files, threadId, runPromise),
      removeSession: async (sessionId) => {
        const removed = await runPromise(
          exec({
            cmd: ["/bin/rm", "-rf", "--", ...sessionFilePaths(sessionId)],
            timeoutMs: 15_000,
            maxOutputBytes: 4_096,
          }),
        );
        if (removed.exitCode !== 0) throw unavailable("its session files could not be removed.");
      },
      withLanguageServer: (port, use) =>
        Effect.scoped(
          Effect.gen(function* () {
            if (!Number.isInteger(port) || port < 1 || port > 65_535 || RESERVED_PORTS.has(port)) {
              return yield* new AntigravityInspectionError({
                reason: "invalid_request",
                detail: "the port is not its language server's.",
              });
            }
            if (!(yield* readCurrent)) {
              return yield* new AntigravityInspectionError({
                reason: "stale_binding",
                detail: "the container this session ran in was replaced or stopped.",
              });
            }
            const origin = `http://127.0.0.1:${port}`;
            const { client } = yield* Effect.acquireRelease(
              makeContainerLoopbackHttpClient({
                expectedOrigin: origin,
                isActive,
                dialSocket: () => runPromise(broker.dialLocal({ threadId, port, generation })),
              }),
              ({ closeAll }) => Effect.sync(closeAll),
            );
            return yield* use(origin).pipe(Effect.provideService(HttpClient.HttpClient, client));
          }),
        ),
    });

    const bindingChanged = Effect.gen(function* () {
      if (!(yield* readCurrent)) return true;
      return yield* input.readCredential.pipe(
        Effect.map((signIn) => signIn === undefined || accountOf(signIn) !== account),
        // An unreadable vault is not a sign-out, and reopening would only fail on it too.
        Effect.orElseSucceed(() => false),
      );
    });

    return {
      threadId,
      generation,
      auth: { authTier: "host_gateway" },
      spawn: (logFile) =>
        broker
          .execStdioSpec({
            threadId,
            user: handle.harnessUser,
            workingDir: CONTAINER_WORKSPACE,
            ...containerAntigravityCommand({ hostEnvironment: input.hostEnvironment, logFile }),
          })
          .pipe(
            Effect.catchTags({ ContainerEngineUnavailable: (error) => markedUnavailable(error) }),
          ),
      mcpServerUrl: CONTAINER_MCP_SERVER_URL,
      bindGateway,
      profile,
      bindingChanged,
      stageAttachment: (hostFilePath) => inputs.stageHostAttachment({ threadId, hostFilePath }),
      classifyExit: (text) => exits.classify({ threadId, generation, text }),
      release,
    } satisfies PreparedContainerAntigravityLaunch;
  });

  return ContainerAntigravityLaunch.of({ prepare });
});

export const layer = Layer.effect(ContainerAntigravityLaunch, make());

/** The launch under another list of recorded operations. */
export const layerWith = (manifest: CloudCodeManifest) =>
  Layer.effect(ContainerAntigravityLaunch, make(manifest));

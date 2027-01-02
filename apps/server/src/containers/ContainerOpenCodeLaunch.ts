// oxlint-disable effecttsgo/node-builtin-import -- spawns per-thread container OpenCode servers over broker --spec-stdin and bridges HTTP/SSE over broker dial_local sockets.
import * as NodeChildProcess from "node:child_process";
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import type * as NodeNet from "node:net";
import type * as NodeStream from "node:stream";

import type { AccountEndpoint, AccountId } from "@noli/contracts/accounts";
import type { ResolvedMcpServer } from "@noli/contracts/agentTools";
import type { ProviderSessionId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  type ContainerEngineUnavailable,
  ContainerOperationError,
} from "@noli/contracts/containers";
import type { ProviderInstanceId } from "@noli/contracts/providerInstance";
import * as OpenCodeRuntime from "@noli/provider-opencode/server/OpenCodeRuntime";
import * as OpenCode2Client from "@noli/provider-opencode/server/v2/OpenCode2Client";
import * as OpenCode2Server from "@noli/provider-opencode/server/v2/OpenCode2Server";
import * as HostProcess from "@noli/shared/HostProcess";
import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Redacted from "effect/Redacted";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";

import { OPENCODE_MANAGED_ENVIRONMENT } from "../managedTools/managedExecutable.ts";
import type { OpenCodeManagedHome } from "../provider/managedHomes.ts";
import { OPENCODE_KEY_VARIABLE, opencodeLaunchConfig } from "../provider/opencodeConfig.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerExit from "./ContainerExit.ts";
import {
  CONTAINER_HOME,
  CONTAINER_MCP_SERVER_URL,
  CONTAINER_WORKSPACE,
  containerHarnessEnvironment,
} from "./containerHarnessEnv.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import { filterContainerMcpServers } from "./containerMcpFilter.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerTarget from "./ContainerTarget.ts";

export const CONTAINER_OPENCODE_BIN = "/noli/bin/opencode";
export const CONTAINER_OPENCODE_HOST = "127.0.0.1";
export const CONTAINER_OPENCODE_PORT = 4096;
export const CONTAINER_OPENCODE_ORIGIN = `http://${CONTAINER_OPENCODE_HOST}:${CONTAINER_OPENCODE_PORT}`;
export const CONTAINER_OPENCODE_PLACEHOLDER_KEY = "noli-placeholder-token";

const STARTUP_TIMEOUT_MS = 15_000;
const STARTUP_POLL_MS = 150;
const STDIO_TAIL_MAX_CHARS = 4_096;

export const CONTAINER_OPENCODE_MANAGED_HOME: OpenCodeManagedHome = {
  home: CONTAINER_HOME,
  config: `${CONTAINER_HOME}/.config`,
  data: `${CONTAINER_HOME}/.local/share`,
  state: `${CONTAINER_HOME}/.local/state`,
  cache: `${CONTAINER_HOME}/.cache`,
};

/**
 * Explicit Linux env for a per-thread container OpenCode 2 server (Plan §4.3).
 * OPENCODE_PASSWORD guards the local API only; OpenCode and its shell tools share the harness
 * UID, so Host authority, gateway policy, and approvals remain enforced outside the process.
 */
export function buildContainerOpenCodeEnv(input: {
  readonly accountId: AccountId;
  readonly label: string;
  readonly endpoint: AccountEndpoint;
  readonly containerGatewayBaseUrl: string;
  readonly password: Redacted.Redacted<string>;
  readonly hostEnvironment?: Readonly<Record<string, string | undefined>> | undefined;
}): Record<string, string> | undefined {
  const model = input.endpoint.models[0];
  if (model === undefined) return undefined;
  const { configContent } = opencodeLaunchConfig({
    account: {
      id: input.accountId,
      label: input.label,
      api: input.endpoint.api,
      baseUrl: input.containerGatewayBaseUrl,
      models: input.endpoint.models,
      ...(input.endpoint.contextWindows === undefined
        ? {}
        : { contextWindows: input.endpoint.contextWindows }),
    },
    model,
    home: CONTAINER_OPENCODE_MANAGED_HOME,
    environment: {},
  });
  return {
    ...containerHarnessEnvironment(input.hostEnvironment ?? {}),
    ...OPENCODE_MANAGED_ENVIRONMENT,
    HOME: CONTAINER_OPENCODE_MANAGED_HOME.home,
    XDG_CONFIG_HOME: CONTAINER_OPENCODE_MANAGED_HOME.config,
    XDG_DATA_HOME: CONTAINER_OPENCODE_MANAGED_HOME.data,
    XDG_STATE_HOME: CONTAINER_OPENCODE_MANAGED_HOME.state,
    XDG_CACHE_HOME: CONTAINER_OPENCODE_MANAGED_HOME.cache,
    [OPENCODE_KEY_VARIABLE]: CONTAINER_OPENCODE_PLACEHOLDER_KEY,
    OPENCODE_DISABLE_PROJECT_CONFIG: "1",
    OPENCODE_DISABLE_MODELS_FETCH: "1",
    OPENCODE_CONFIG_CONTENT: configContent,
    OPENCODE_PASSWORD: Redacted.value(input.password),
  };
}

/**
 * Builds the `--spec-stdin` broker exec spec for `/noli/bin/opencode serve`, keeping
 * `OPENCODE_PASSWORD` and `OPENCODE_CONFIG_CONTENT` completely off Host argv.
 */
export function buildContainerOpenCodeExecSpec(input: {
  readonly brokerBin: string;
  readonly controlSocketPath: string;
  readonly threadId: ThreadId;
  readonly harnessUser: string;
  readonly env: Readonly<Record<string, string>>;
}): ContainerBroker.ExecStdioSpec {
  const envEntries = Object.entries(input.env).map(([k, v]) => `${k}=${v}`);
  return ContainerBroker.buildExecStdioSpec({
    brokerBin: input.brokerBin,
    controlSocketPath: input.controlSocketPath,
    threadId: input.threadId,
    user: input.harnessUser,
    workingDir: CONTAINER_WORKSPACE,
    env: envEntries,
    cmd: [
      CONTAINER_OPENCODE_BIN,
      "serve",
      `--hostname=${CONTAINER_OPENCODE_HOST}`,
      `--port=${CONTAINER_OPENCODE_PORT}`,
    ],
    specStdin: true,
  });
}

/** Filters user MCP servers for a confined OpenCode thread using the strict container MCP policy. */
export function filterContainerOpenCodeMcpServers(
  servers: ReadonlyArray<ResolvedMcpServer>,
): ReadonlyArray<ResolvedMcpServer> {
  if (servers.length === 0) return [];
  const rawRecord: Record<string, unknown> = {};
  for (const server of servers) {
    rawRecord[server.name] =
      server.transport.type === "stdio"
        ? {
            type: "stdio",
            command: server.transport.command,
            args: server.transport.args,
            env: Object.fromEntries(server.transport.env.map((v) => [v.name, v.value])),
          }
        : {
            type: "http",
            url: server.transport.url,
            headers: Object.fromEntries(server.transport.headers.map((h) => [h.name, h.value])),
          };
  }
  const filtered = filterContainerMcpServers(rawRecord, {
    noliServerName: "",
    mcpServerUrl: "",
    resolvedServers: servers,
  });
  return servers.filter((server) => Object.hasOwn(filtered.servers, server.name));
}

class ContainerDialHttpAgent extends NodeHttp.Agent {
  readonly #dial: () => Promise<NodeNet.Socket>;

  constructor(dial: () => Promise<NodeNet.Socket>) {
    super({ keepAlive: false });
    this.#dial = dial;
  }

  override createConnection(
    _options: NodeHttp.ClientRequestArgs,
    callback?: (err: Error | null, stream: NodeStream.Duplex) => void,
  ): NodeStream.Duplex | null | undefined {
    if (callback === undefined) {
      throw new Error("ContainerDialHttpAgent requires an async connection callback.");
    }
    void this.#dial().then(
      (socket) => {
        callback(null, socket);
      },
      (err) => {
        callback(err instanceof Error ? err : new Error(String(err)), undefined as never);
      },
    );
    return undefined;
  }
}

class ForbiddenContainerHttpsAgent extends NodeHttps.Agent {
  constructor() {
    super({ keepAlive: false });
  }

  override createConnection(
    _options: NodeHttp.ClientRequestArgs,
    callback?: (err: Error | null, stream: NodeStream.Duplex) => void,
  ): NodeStream.Duplex | null | undefined {
    const err = new Error("HTTPS requests are forbidden on container loopback OpenCode client.");
    if (callback !== undefined) {
      callback(err, undefined as never);
      return undefined;
    }
    throw err;
  }
}

/**
 * Creates a scoped Effect `HttpClient` bridged over `ContainerBroker.dialLocal`:
 * validates logical origin (`http://127.0.0.1:4096`), refuses redirects (3xx), refuses HTTPS,
 * verifies active `(threadId, generation)` ownership, and destroys all sockets on retirement.
 */
export const makeContainerLoopbackHttpClient = Effect.fn(
  "ContainerOpenCodeLaunch.makeContainerLoopbackHttpClient",
)(function* (input: {
  readonly expectedOrigin: string;
  readonly isActive: () => boolean;
  readonly dialSocket: () => Promise<NodeNet.Socket>;
}): Effect.fn.Return<{
  readonly client: HttpClient.HttpClient;
  readonly closeAll: () => void;
}> {
  const expected = new URL(input.expectedOrigin);
  const activeSockets = new Set<NodeNet.Socket>();
  const httpAgent = new ContainerDialHttpAgent(() => {
    if (!input.isActive()) {
      return Promise.reject(new Error("Container OpenCode generation is no longer active."));
    }
    return input.dialSocket().then((socket) => {
      if (!input.isActive()) {
        socket.destroy();
        throw new Error("Container OpenCode generation retired while dialing.");
      }
      activeSockets.add(socket);
      socket.once("close", () => {
        activeSockets.delete(socket);
      });
      socket.resume();
      return socket;
    });
  });
  const forbiddenHttpsAgent = new ForbiddenContainerHttpsAgent();
  const nodeClient = yield* NodeHttpClient.makeNodeHttp.pipe(
    Effect.provideService(NodeHttpClient.HttpAgent, {
      http: httpAgent,
      https: forbiddenHttpsAgent,
    }),
  );

  const client = HttpClient.make((request, url) =>
    Effect.gen(function* () {
      if (url.origin !== expected.origin || url.protocol !== "http:") {
        return yield* new HttpClientError.HttpClientError({
          reason: new HttpClientError.TransportError({
            request,
            description: `Container OpenCode client refused origin ${url.origin} (expected ${expected.origin}).`,
          }),
        });
      }
      if (!input.isActive()) {
        return yield* new HttpClientError.HttpClientError({
          reason: new HttpClientError.TransportError({
            request,
            description: "Container OpenCode server is retired or its generation changed.",
          }),
        });
      }
      const response = yield* nodeClient.execute(request);
      if (response.status >= 300 && response.status < 400) {
        yield* Effect.scoped(Effect.asVoid(Stream.toPull(response.stream))).pipe(Effect.ignore);
        return yield* new HttpClientError.HttpClientError({
          reason: new HttpClientError.TransportError({
            request,
            description: `Container OpenCode client refused HTTP ${response.status} redirect.`,
          }),
        });
      }
      return response;
    }),
  );

  const closeAll = () => {
    for (const socket of activeSockets) socket.destroy();
    activeSockets.clear();
    httpAgent.destroy();
    forbiddenHttpsAgent.destroy();
  };

  return { client, closeAll };
});

export interface ContainerOpenCodeOwnerKey {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly providerInstanceId: ProviderInstanceId;
  readonly providerSessionId: ProviderSessionId;
  readonly accountId: AccountId;
  readonly endpointFingerprint: string;
  readonly bindingRevision: number;
}

export interface PrepareContainerOpenCodeInput {
  readonly threadId: ThreadId;
  readonly providerInstanceId: ProviderInstanceId;
  readonly providerSessionId: ProviderSessionId;
  readonly accountId: AccountId;
  readonly label: string;
  readonly endpoint: AccountEndpoint;
}

export interface PreparedContainerOpenCodeLaunch {
  readonly owner: ContainerOpenCodeOwnerKey;
  readonly server: OpenCode2Server.OpenCode2Server["Service"];
  readonly mcpEndpoint: string;
  readonly stageAttachmentPath: (hostFilePath: string) => Effect.Effect<string | null>;
  readonly classifyExitFailure: (
    text?: string,
  ) => Effect.Effect<ContainerExit.ContainerExitReason | null>;
  readonly retire: Effect.Effect<void>;
}

export class ContainerOpenCodeLaunch extends Context.Service<
  ContainerOpenCodeLaunch,
  {
    /**
     * Resolves whether `threadId` runs on Host (`null`) or inside a thread container.
     * For container threads, ensures the container is running, binds `ContainerModelGateway`,
     * and returns a thread-scoped `OpenCode2Server` serialized by `(threadId, generation)` with
     * an injected `dialLocal`-backed `HttpClient`.
     */
    readonly prepare: (
      input: PrepareContainerOpenCodeInput,
    ) => Effect.Effect<
      PreparedContainerOpenCodeLaunch | null,
      ContainerConfinementError | ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly retireThread: (threadId: ThreadId) => Effect.Effect<void>;
    readonly activeOwnerForThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ContainerOpenCodeOwnerKey | null>;
  }
>()("noli/containers/ContainerOpenCodeLaunch") {}

interface RunningContainerOpenCodeProcess {
  readonly owner: ContainerOpenCodeOwnerKey;
  readonly connection: OpenCode2Server.OpenCode2Connection;
  readonly child: NodeChildProcess.ChildProcess;
  readonly exited: Deferred.Deferred<void>;
  readonly closeHttp: () => void;
  retired: boolean;
}

interface ThreadGenerationFlight {
  readonly owner: ContainerOpenCodeOwnerKey;
  readonly ready: Deferred.Deferred<
    RunningContainerOpenCodeProcess,
    OpenCodeRuntime.OpenCodeRuntimeError | ContainerConfinementError
  >;
  superseded: boolean;
}

const sameOwner = (a: ContainerOpenCodeOwnerKey, b: ContainerOpenCodeOwnerKey): boolean =>
  a.threadId === b.threadId &&
  a.generation === b.generation &&
  a.providerInstanceId === b.providerInstanceId &&
  a.providerSessionId === b.providerSessionId &&
  a.accountId === b.accountId &&
  a.endpointFingerprint === b.endpointFingerprint &&
  a.bindingRevision === b.bindingRevision;

const appendBoundedTail = (current: string, chunk: string): string => {
  const combined = current + chunk;
  return combined.length <= STDIO_TAIL_MAX_CHARS ? combined : combined.slice(-STDIO_TAIL_MAX_CHARS);
};

const isPortOccupiedError = (output: string): boolean =>
  /eaddrinuse|address already in use|port 4096/i.test(output);

const terminateProcess = Effect.fn("ContainerOpenCodeLaunch.terminateProcess")(function* (
  child: NodeChildProcess.ChildProcess,
) {
  if (child.exitCode !== null || child.killed) return;
  const waitForExit = Effect.callback<void>((resume) => {
    const done = () => resume(Effect.void);
    child.once("exit", done);
    child.once("close", done);
    try {
      child.kill("SIGTERM");
    } catch {
      done();
    }
    return Effect.sync(() => {
      child.off("exit", done);
      child.off("close", done);
    });
  });
  const exitedInTime = yield* waitForExit.pipe(
    Effect.as(true),
    Effect.timeoutOption(Duration.seconds(2)),
  );
  if (Option.isNone(exitedInTime)) {
    yield* Effect.sync(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        // Process already exited.
      }
    });
  }
});

const make = Effect.gen(function* () {
  const targets = yield* ContainerTarget.ContainerTarget;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const broker = yield* ContainerBroker.ContainerBroker;
  const modelGateway = yield* ContainerModelGateway.ContainerModelGateway;
  const inputs = yield* Effect.serviceOption(ContainerInputs.ContainerInputs);
  const exits = yield* Effect.serviceOption(ContainerExit.ContainerExit);
  const random = yield* SecureRandom.SecureRandom;
  const hostEnvironment = yield* HostProcess.Environment;
  const services = yield* Effect.context<never>();
  const runPromise = Effect.runPromiseWith(services);

  const bgScope = yield* Scope.make();
  yield* Effect.addFinalizer(() => Scope.close(bgScope, Exit.void));

  // Serialize ownership transitions by `(threadId, generation)` (single-machine environment scope),
  // tracking active processes by thread so account/generation transitions retire the old server first.
  const activeByThread = new Map<string, RunningContainerOpenCodeProcess>();
  const flightsByKey = new Map<string, ThreadGenerationFlight>();
  const threadTransitionLocks = new Map<string, Deferred.Deferred<void>>();

  const slotKey = (threadId: ThreadId, generation: number): string => `${threadId}:${generation}`;

  const withThreadTransition = <A, E, R>(
    threadId: ThreadId,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        while (true) {
          const active = threadTransitionLocks.get(threadId);
          if (active === undefined) break;
          yield* restore(Deferred.await(active));
        }
        const gate = yield* Deferred.make<void>();
        threadTransitionLocks.set(threadId, gate);
        return yield* restore(effect).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              if (threadTransitionLocks.get(threadId) === gate) {
                threadTransitionLocks.delete(threadId);
              }
              yield* Deferred.succeed(gate, undefined);
            }),
          ),
        );
      }),
    );

  const stopRunningProcess = Effect.fnUntraced(function* (proc: RunningContainerOpenCodeProcess) {
    proc.retired = true;
    proc.closeHttp();
    yield* terminateProcess(proc.child);
    yield* Deferred.succeed(proc.exited, undefined).pipe(Effect.ignore);
  });

  const retireThread = Effect.fn("ContainerOpenCodeLaunch.retireThread")(function* (
    threadId: ThreadId,
  ) {
    yield* withThreadTransition(
      threadId,
      Effect.gen(function* () {
        for (const [key, flight] of flightsByKey) {
          if (flight.owner.threadId === threadId) {
            flight.superseded = true;
            flightsByKey.delete(key);
          }
        }
        const existing = activeByThread.get(threadId);
        if (existing !== undefined) {
          activeByThread.delete(threadId);
          yield* stopRunningProcess(existing);
        }
        yield* modelGateway.unbindThread(threadId);
      }),
    );
  });

  const unregisterLifecycle = reconciler.registerLifecycleListener((threadId, _reason) =>
    retireThread(threadId).pipe(Effect.ignoreCause),
  );
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      unregisterLifecycle();
    }).pipe(
      Effect.andThen(
        Effect.forEach([...activeByThread.values()], (proc) => stopRunningProcess(proc), {
          concurrency: "unbounded",
          discard: true,
        }),
      ),
    ),
  );

  const startContainerOpenCodeProcess = Effect.fn(
    "ContainerOpenCodeLaunch.startContainerOpenCodeProcess",
  )(function* (input: {
    readonly owner: ContainerOpenCodeOwnerKey;
    readonly harnessUser: string;
    readonly containerGatewayBaseUrl: string;
    readonly label: string;
    readonly endpoint: AccountEndpoint;
    readonly isSuperseded: () => boolean;
  }): Effect.fn.Return<
    RunningContainerOpenCodeProcess,
    OpenCodeRuntime.OpenCodeRuntimeError | ContainerConfinementError
  > {
    const bytes = yield* random.randomBytes(32);
    const password = Redacted.make(Base64Url.encode(bytes), { label: "OPENCODE_PASSWORD" });
    const envMap = buildContainerOpenCodeEnv({
      accountId: input.owner.accountId,
      label: input.label,
      endpoint: input.endpoint,
      containerGatewayBaseUrl: input.containerGatewayBaseUrl,
      password,
      hostEnvironment,
    });
    if (envMap === undefined) {
      return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
        operation: "container.start",
        detail: "The endpoint listed no models. Refresh its models in Settings.",
      });
    }

    const envEntries = Object.entries(envMap).map(([k, v]) => `${k}=${v}`);
    const execSpec = yield* broker
      .execStdioSpec({
        threadId: input.owner.threadId,
        user: input.harnessUser,
        workingDir: CONTAINER_WORKSPACE,
        env: envEntries,
        cmd: [
          CONTAINER_OPENCODE_BIN,
          "serve",
          `--hostname=${CONTAINER_OPENCODE_HOST}`,
          `--port=${CONTAINER_OPENCODE_PORT}`,
        ],
        specStdin: true,
      })
      .pipe(
        Effect.mapError(
          (cause) =>
            new OpenCodeRuntime.OpenCodeRuntimeError({
              operation: "container.execStdioSpec",
              detail: cause.message,
              cause,
            }),
        ),
      );

    const exited = yield* Deferred.make<void>();
    let stdioTail = "";
    let childExited = false;
    let exitCode: number | null = null;
    const rawPassword = Redacted.value(password);
    const redactPassword = (text: string): string =>
      rawPassword.length > 0 ? text.replaceAll(rawPassword, "[REDACTED]") : text;

    const child = NodeChildProcess.spawn(execSpec.command, [...execSpec.args], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    child.stdout?.on("data", (chunk: Buffer) => {
      stdioTail = appendBoundedTail(stdioTail, redactPassword(chunk.toString("utf8")));
    });
    child.stderr?.on("data", (chunk: Buffer) => {
      stdioTail = appendBoundedTail(stdioTail, redactPassword(chunk.toString("utf8")));
    });
    child.once("exit", (code) => {
      childExited = true;
      exitCode = code;
      Deferred.doneUnsafe(exited, Exit.void);
    });
    child.once("error", (err) => {
      childExited = true;
      stdioTail = appendBoundedTail(stdioTail, redactPassword(err.message));
      Deferred.doneUnsafe(exited, Exit.void);
    });

    // Deliver the secret-bearing JSON spec over stdin immediately, then close stdin.
    if (execSpec.stdinSpecLine !== undefined) {
      child.stdin?.write(execSpec.stdinSpecLine);
    }
    child.stdin?.end();

    let retired = false;
    const isActive = () => !retired && !childExited && !input.isSuperseded();

    const { client: loopbackHttp, closeAll } = yield* makeContainerLoopbackHttpClient({
      expectedOrigin: CONTAINER_OPENCODE_ORIGIN,
      isActive,
      dialSocket: () =>
        runPromise(
          broker.dialLocal({
            threadId: input.owner.threadId,
            port: CONTAINER_OPENCODE_PORT,
          }),
        ),
    });

    const opencodeClient = yield* OpenCode2Client.make.pipe(
      Effect.provideService(HttpClient.HttpClient, loopbackHttp),
    );
    const api = yield* opencodeClient.connect({
      baseUrl: CONTAINER_OPENCODE_ORIGIN,
      password,
    });

    // Poll server.info() outside any lock until ready, superseded, or child exits.
    const deadlineMs = (yield* Clock.currentTimeMillis) + STARTUP_TIMEOUT_MS;
    let verifiedVersion: string | null = null;
    while ((yield* Clock.currentTimeMillis) < deadlineMs) {
      if (input.isSuperseded()) {
        retired = true;
        closeAll();
        yield* terminateProcess(child);
        return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
          operation: "container.verify",
          detail: "Container OpenCode startup was superseded before readiness.",
        });
      }
      if (childExited) break;
      const probed = yield* api.client.server.info().pipe(
        Effect.timeoutOption(Duration.millis(2_000)),
        Effect.orElseSucceed((): Option.Option<{ readonly version: string }> => Option.none()),
      );
      if (Option.isSome(probed)) {
        verifiedVersion = probed.value.version;
        break;
      }
      yield* Effect.sleep(Duration.millis(STARTUP_POLL_MS));
    }

    if (verifiedVersion === null) {
      retired = true;
      closeAll();
      yield* terminateProcess(child);
      if (isPortOccupiedError(stdioTail)) {
        return yield* new ContainerConfinementError({
          code: "container_tainted",
          reason:
            "An unexpected process already owns port 4096 inside the thread container. Rebuild the container to start OpenCode safely.",
        });
      }
      return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
        operation: "container.verify",
        detail: childExited
          ? `Container OpenCode server exited (${String(exitCode ?? "unknown")}) before readiness.`
          : "Timed out waiting for the container OpenCode server.",
      });
    }

    // Keep secret password out of the exposed connection environment snapshot.
    const { OPENCODE_PASSWORD: _secret, ...safeEnv } = envMap;
    const proc: RunningContainerOpenCodeProcess = {
      owner: input.owner,
      connection: {
        ...api,
        url: CONTAINER_OPENCODE_ORIGIN,
        version: verifiedVersion,
        external: false,
        environment: safeEnv,
        processExit: Deferred.await(exited),
      },
      child,
      exited,
      closeHttp: closeAll,
      retired: false,
    };
    return proc;
  });

  const prepare = Effect.fn("ContainerOpenCodeLaunch.prepare")(function* (
    input: PrepareContainerOpenCodeInput,
  ): Effect.fn.Return<
    PreparedContainerOpenCodeLaunch | null,
    ContainerConfinementError | ContainerEngineUnavailable | ContainerOperationError
  > {
    const resolved = yield* targets.resolveThread(input.threadId);
    if (resolved.target === "host") return null;
    if (resolved.target === "unknown") {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `Cannot open OpenCode session for thread ${input.threadId}: container target state is unknown (${resolved.reason}).`,
      });
    }
    const ownerThreadId = resolved.ownerThreadId;
    const handle = yield* reconciler.ensureRunning(ownerThreadId);
    const generation = handle.record.generation;

    // Bind AccountStore-backed model gateway first (verifies live AccountStore + project modelAccounts fingerprint).
    const bound = yield* modelGateway.bindThreadAccount({
      threadId: ownerThreadId,
      generation,
      projectId: handle.record.projectId,
      accountId: input.accountId,
      onRevoked: () => retireThread(ownerThreadId),
    });

    const owner: ContainerOpenCodeOwnerKey = {
      threadId: ownerThreadId,
      generation,
      providerInstanceId: input.providerInstanceId,
      providerSessionId: input.providerSessionId,
      accountId: input.accountId,
      endpointFingerprint: bound.endpointFingerprint,
      bindingRevision: bound.bindingRevision,
    };

    const verifiedPubSub = yield* PubSub.unbounded<OpenCode2Server.OpenCode2Connection>();
    const connections = Stream.fromPubSub(verifiedPubSub);

    const ensureOwnedProcess = Effect.fn("ContainerOpenCodeLaunch.ensureOwnedProcess")(
      function* (): Effect.fn.Return<
        RunningContainerOpenCodeProcess,
        OpenCodeRuntime.OpenCodeRuntimeError
      > {
        const key = slotKey(owner.threadId, owner.generation);
        // 1. Check active runtime cache; independently verify ALL owner fields before reuse.
        const existing = activeByThread.get(owner.threadId);
        if (existing !== undefined && !existing.retired && existing.child.exitCode === null) {
          if (sameOwner(existing.owner, owner)) {
            return existing;
          }
          // Account, session, generation, or binding changed: retire the previous server BEFORE
          // starting a replacement on container port 4096.
          yield* withThreadTransition(
            owner.threadId,
            Effect.gen(function* () {
              const current = activeByThread.get(owner.threadId);
              if (current !== undefined && !sameOwner(current.owner, owner)) {
                activeByThread.delete(owner.threadId);
                yield* stopRunningProcess(current);
              }
            }),
          );
        }

        // 2. Coalesce concurrent opens for the same `(threadId, generation)` via Deferred.
        const existingFlight = flightsByKey.get(key);
        if (existingFlight !== undefined && sameOwner(existingFlight.owner, owner)) {
          return yield* Deferred.await(existingFlight.ready).pipe(
            Effect.mapError((err) =>
              OpenCodeRuntime.isOpenCodeRuntimeError(err)
                ? err
                : new OpenCodeRuntime.OpenCodeRuntimeError({
                    operation: "container.start",
                    detail: err.message,
                    cause: err,
                  }),
            ),
          );
        }

        const flight: ThreadGenerationFlight = {
          owner,
          ready: yield* Deferred.make<
            RunningContainerOpenCodeProcess,
            OpenCodeRuntime.OpenCodeRuntimeError | ContainerConfinementError
          >(),
          superseded: false,
        };
        if (existingFlight !== undefined) {
          existingFlight.superseded = true;
        }
        flightsByKey.set(key, flight);

        // 3. Perform startup and readiness check OUTSIDE the state lock (Rule #3).
        const startedExit = yield* Effect.exit(
          startContainerOpenCodeProcess({
            owner,
            harnessUser: handle.harnessUser,
            containerGatewayBaseUrl: bound.containerBaseUrl,
            label: input.label,
            endpoint: input.endpoint,
            isSuperseded: () => flight.superseded || flightsByKey.get(key) !== flight,
          }),
        );

        if (Exit.isFailure(startedExit)) {
          if (flightsByKey.get(key) === flight) flightsByKey.delete(key);
          const failure = startedExit.cause.reasons[0];
          const err =
            failure !== undefined && failure._tag === "Fail"
              ? failure.error
              : new OpenCodeRuntime.OpenCodeRuntimeError({
                  operation: "container.start",
                  detail: "Failed to start container OpenCode server.",
                });
          yield* Deferred.fail(flight.ready, err).pipe(Effect.ignore);
          return yield* OpenCodeRuntime.isOpenCodeRuntimeError(err)
            ? err
            : new OpenCodeRuntime.OpenCodeRuntimeError({
                operation: "container.start",
                detail: err.message,
                cause: err,
              });
        }

        const proc = startedExit.value;
        // 4. Superseded startups cannot publish themselves.
        if (flight.superseded || flightsByKey.get(key) !== flight) {
          yield* stopRunningProcess(proc);
          const supersededErr = new OpenCodeRuntime.OpenCodeRuntimeError({
            operation: "container.start",
            detail: "Container OpenCode startup was superseded before publication.",
          });
          yield* Deferred.fail(flight.ready, supersededErr).pipe(Effect.ignore);
          return yield* supersededErr;
        }

        flightsByKey.delete(key);
        activeByThread.set(owner.threadId, proc);
        yield* Deferred.succeed(flight.ready, proc).pipe(Effect.ignore);
        yield* PubSub.publish(verifiedPubSub, proc.connection).pipe(Effect.ignore);
        return proc;
      },
    );

    const retireOwned = Effect.fn("ContainerOpenCodeLaunch.retireOwned")(function* () {
      yield* withThreadTransition(
        owner.threadId,
        Effect.gen(function* () {
          const current = activeByThread.get(owner.threadId);
          if (current !== undefined && sameOwner(current.owner, owner)) {
            activeByThread.delete(owner.threadId);
            yield* stopRunningProcess(current);
          }
        }),
      );
    });

    const server = OpenCode2Server.OpenCode2Server.of({
      withConnection: Effect.fn("ContainerOpenCodeServer.withConnection")(function* (use) {
        const proc = yield* ensureOwnedProcess();
        return yield* use({
          ...proc.connection,
          retire: retireOwned(),
        });
      }),
      forget: retireOwned(),
      closeIdle: retireOwned(),
      isRunning: Effect.sync(() => {
        const current = activeByThread.get(owner.threadId);
        return (
          current !== undefined &&
          !current.retired &&
          current.child.exitCode === null &&
          sameOwner(current.owner, owner)
        );
      }),
      connections,
    });

    const stageAttachmentPath = Effect.fn("ContainerOpenCodeLaunch.stageAttachmentPath")(function* (
      hostFilePath: string,
    ): Effect.fn.Return<string | null> {
      if (Option.isNone(inputs)) return null;
      return yield* inputs.value
        .stageHostAttachment({
          threadId: owner.threadId,
          hostFilePath,
        })
        .pipe(
          Effect.map((staged) => staged.containerPath),
          Effect.orElseSucceed(() => null),
        );
    });

    const classifyExitFailure = (
      text?: string,
    ): Effect.Effect<ContainerExit.ContainerExitReason | null> =>
      Option.isNone(exits)
        ? Effect.succeed(ContainerExit.containerFailureInText(text) ?? null)
        : exits.value.classify({
            threadId: owner.threadId,
            generation: owner.generation,
            text,
          });

    return {
      owner,
      server,
      mcpEndpoint: CONTAINER_MCP_SERVER_URL,
      stageAttachmentPath,
      classifyExitFailure,
      retire: retireOwned(),
    } satisfies PreparedContainerOpenCodeLaunch;
  });

  const activeOwnerForThread = (
    threadId: ThreadId,
  ): Effect.Effect<ContainerOpenCodeOwnerKey | null> =>
    Effect.sync(() => {
      const active = activeByThread.get(threadId);
      if (active === undefined || active.retired || active.child.exitCode !== null) return null;
      return active.owner;
    });

  return ContainerOpenCodeLaunch.of({
    prepare,
    retireThread,
    activeOwnerForThread,
  });
});

export const layer = Layer.effect(ContainerOpenCodeLaunch, make);

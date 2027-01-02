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
import { CONTAINER_OPENCODE_CONFIG_HOME } from "./overlayTargets.ts";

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
  // Mount opencode_volume under ReadonlyRootfs /noli/opencode-config so $NOLI_UID cannot rename
  // the parent directory to bypass `:ro` overlays inside opencode_volume.
  config: CONTAINER_OPENCODE_CONFIG_HOME,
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
        // dialLocal returns a paused socket; resume after http.Agent attaches its parser on nextTick.
        setImmediate(() => {
          if (!socket.destroyed) socket.resume();
        });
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
  readonly markPublished: () => void;
  readonly isAlive: () => boolean;
  retired: boolean;
}

interface ThreadFlight {
  readonly owner: ContainerOpenCodeOwnerKey;
  readonly ready: Deferred.Deferred<
    RunningContainerOpenCodeProcess,
    OpenCodeRuntime.OpenCodeRuntimeError | ContainerConfinementError
  >;
  readonly done: Deferred.Deferred<void>;
  superseded: boolean;
  child: NodeChildProcess.ChildProcess | null;
}

const isChildProcessAlive = (child: NodeChildProcess.ChildProcess): boolean =>
  child.exitCode === null && child.signalCode === null && !child.killed;

const writeSpecStdinSafely = (
  child: NodeChildProcess.ChildProcess,
  line: string | undefined,
  redact: (text: string) => string,
): string | null => {
  let writeError: string | null = null;
  if (line !== undefined) {
    try {
      child.stdin?.write(line);
    } catch (err) {
      writeError = redact(err instanceof Error ? err.message : String(err));
    }
  }
  try {
    child.stdin?.end();
  } catch {
    // Guarded by stdin error listener attached before write.
  }
  return writeError;
};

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

const waitForChildExit = (child: NodeChildProcess.ChildProcess): Effect.Effect<void> =>
  child.exitCode !== null || child.signalCode !== null
    ? Effect.void
    : Effect.callback<void>((resume) => {
        const done = () => resume(Effect.void);
        child.once("exit", done);
        child.once("close", done);
        return Effect.sync(() => {
          child.off("exit", done);
          child.off("close", done);
        });
      });

const terminateProcess = Effect.fn("ContainerOpenCodeLaunch.terminateProcess")(function* (
  child: NodeChildProcess.ChildProcess,
) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const waitTerm = Effect.callback<void>((resume) => {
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
  const exitedInTime = yield* waitTerm.pipe(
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
    // Bounded wait after SIGKILL so the child is reaped and port 4096 is released before respawn.
    yield* waitForChildExit(child).pipe(Effect.timeoutOption(Duration.millis(500)));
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

  // Serialize ownership transitions by thread (single-machine environment scope), keeping at most
  // one active process and one serialized startup flight per thread so port 4096 never collides.
  const activeByThread = new Map<string, RunningContainerOpenCodeProcess>();
  const flightsByThread = new Map<string, ThreadFlight>();
  const threadTransitionLocks = new Map<string, Deferred.Deferred<void>>();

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

  const supersedeFlight = Effect.fnUntraced(function* (flight: ThreadFlight) {
    flight.superseded = true;
    if (flightsByThread.get(flight.owner.threadId) === flight) {
      flightsByThread.delete(flight.owner.threadId);
    }
    if (flight.child !== null) {
      yield* terminateProcess(flight.child);
    }
    yield* Deferred.await(flight.done);
  });

  const retireThreadIfRevision = Effect.fn("ContainerOpenCodeLaunch.retireThreadIfRevision")(
    function* (threadId: ThreadId, expectedBindingRevision?: number) {
      let flightToAwait: ThreadFlight | undefined;
      yield* withThreadTransition(
        threadId,
        Effect.gen(function* () {
          const flight = flightsByThread.get(threadId);
          if (
            flight !== undefined &&
            (expectedBindingRevision === undefined ||
              flight.owner.bindingRevision === expectedBindingRevision)
          ) {
            flight.superseded = true;
            flightsByThread.delete(threadId);
            flightToAwait = flight;
            if (flight.child !== null) {
              yield* terminateProcess(flight.child);
            }
          }
          const existing = activeByThread.get(threadId);
          if (
            existing !== undefined &&
            (expectedBindingRevision === undefined ||
              existing.owner.bindingRevision === expectedBindingRevision)
          ) {
            activeByThread.delete(threadId);
            yield* stopRunningProcess(existing);
          }
          yield* modelGateway.unbindThread(threadId, expectedBindingRevision);
        }),
      );
      if (flightToAwait !== undefined) {
        yield* Deferred.await(flightToAwait.done);
      }
    },
  );

  const retireThread = Effect.fn("ContainerOpenCodeLaunch.retireThread")(function* (
    threadId: ThreadId,
  ) {
    yield* retireThreadIfRevision(threadId);
  });

  const unregisterLifecycle = reconciler.registerLifecycleListener((threadId, _reason) =>
    retireThread(threadId).pipe(Effect.ignoreCause),
  );
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      unregisterLifecycle();
      const inFlight = [...flightsByThread.values()];
      flightsByThread.clear();
      const activeProcs = [...activeByThread.values()];
      activeByThread.clear();
      yield* Effect.forEach(
        inFlight,
        (flight) => {
          flight.superseded = true;
          return flight.child === null ? Effect.void : terminateProcess(flight.child);
        },
        { concurrency: "unbounded", discard: true },
      );
      yield* Effect.forEach(activeProcs, (proc) => stopRunningProcess(proc), {
        concurrency: "unbounded",
        discard: true,
      });
    }),
  );

  const startContainerOpenCodeProcess = Effect.fn(
    "ContainerOpenCodeLaunch.startContainerOpenCodeProcess",
  )(function* (input: {
    readonly owner: ContainerOpenCodeOwnerKey;
    readonly harnessUser: string;
    readonly containerGatewayBaseUrl: string;
    readonly label: string;
    readonly endpoint: AccountEndpoint;
    readonly isStartupActive: () => boolean;
    readonly isPublishedActive: (proc: RunningContainerOpenCodeProcess) => boolean;
    readonly onChildSpawned?: (child: NodeChildProcess.ChildProcess) => void;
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

    // Acquire child process & HTTP bridge inside uninterruptibleMask so fiber interruption during
    // the 15s readiness poll always terminates the child, closes HTTP sockets, and settles `exited`.
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        if (!input.isStartupActive()) {
          return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
            operation: "container.verify",
            detail: "Container OpenCode startup was superseded before process spawn.",
          });
        }
        const exited = yield* Deferred.make<void>();
        let stdioTail = "";
        let childExited = false;
        let exitCode: number | null = null;
        let stdinError: string | null = null;
        const rawPassword = Redacted.value(password);
        const redactPassword = (text: string): string =>
          rawPassword.length > 0 ? text.replaceAll(rawPassword, "[REDACTED]") : text;

        const child = NodeChildProcess.spawn(execSpec.command, [...execSpec.args], {
          stdio: ["pipe", "pipe", "pipe"],
        });
        input.onChildSpawned?.(child);
        child.stdout?.on("data", (chunk: Buffer) => {
          stdioTail = appendBoundedTail(stdioTail, redactPassword(chunk.toString("utf8")));
        });
        child.stderr?.on("data", (chunk: Buffer) => {
          stdioTail = appendBoundedTail(stdioTail, redactPassword(chunk.toString("utf8")));
        });
        child.stdin?.on("error", (err: Error) => {
          stdinError = redactPassword(err.message);
          stdioTail = appendBoundedTail(stdioTail, stdinError);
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

        // Deliver the secret-bearing JSON spec over stdin immediately (guarded against EPIPE), then close.
        const immediateWriteError = writeSpecStdinSafely(
          child,
          execSpec.stdinSpecLine,
          redactPassword,
        );
        if (immediateWriteError !== null) {
          stdinError = immediateWriteError;
        }

        let retired = false;
        let publishedProc: RunningContainerOpenCodeProcess | null = null;
        const isAlive = () => !retired && !childExited && isChildProcessAlive(child);
        const isActive = () =>
          isAlive() &&
          (publishedProc !== null
            ? input.isPublishedActive(publishedProc)
            : input.isStartupActive());

        const { client: loopbackHttp, closeAll } = yield* makeContainerLoopbackHttpClient({
          expectedOrigin: CONTAINER_OPENCODE_ORIGIN,
          isActive,
          dialSocket: () =>
            runPromise(
              broker.dialLocal({
                threadId: input.owner.threadId,
                port: CONTAINER_OPENCODE_PORT,
                generation: input.owner.generation,
              }),
            ),
        });

        const cleanupStartup = Effect.gen(function* () {
          retired = true;
          closeAll();
          yield* terminateProcess(child);
          yield* Deferred.succeed(exited, undefined).pipe(Effect.ignore);
        });

        return yield* restore(
          Effect.gen(function* () {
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
              if (!input.isStartupActive()) {
                return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
                  operation: "container.verify",
                  detail: "Container OpenCode startup was superseded before readiness.",
                });
              }
              if (childExited || stdinError !== null) break;
              const probed = yield* api.client.server.info().pipe(
                Effect.timeoutOption(Duration.millis(2_000)),
                Effect.orElseSucceed((): Option.Option<{ readonly version: string }> =>
                  Option.none(),
                ),
              );
              if (Option.isSome(probed)) {
                verifiedVersion = probed.value.version;
                break;
              }
              yield* Effect.sleep(Duration.millis(STARTUP_POLL_MS));
            }

            if (verifiedVersion === null) {
              if (isPortOccupiedError(stdioTail)) {
                return yield* new ContainerConfinementError({
                  code: "container_tainted",
                  reason:
                    "An unexpected process already owns port 4096 inside the thread container. Rebuild the container to start OpenCode safely.",
                });
              }
              return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
                operation: "container.verify",
                detail:
                  stdinError !== null
                    ? `Failed to deliver container OpenCode exec spec: ${stdinError}`
                    : childExited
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
              markPublished: () => {
                publishedProc = proc;
              },
              isAlive,
              retired: false,
            };
            return proc;
          }),
        ).pipe(Effect.onError(() => cleanupStartup));
      }),
    );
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
      onRevoked: (_reason, revokedRevision) =>
        retireThreadIfRevision(ownerThreadId, revokedRevision),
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
    let sessionRetired = false;

    const verifyCurrentBinding = Effect.fnUntraced(function* () {
      if (sessionRetired) {
        return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
          operation: "container.retired",
          detail: "Container OpenCode session was retired and cannot be restarted.",
        });
      }
      const liveBinding = yield* modelGateway.getBinding(owner.threadId);
      if (
        liveBinding === null ||
        liveBinding.bindingRevision !== owner.bindingRevision ||
        liveBinding.generation !== owner.generation
      ) {
        sessionRetired = true;
        return yield* new OpenCodeRuntime.OpenCodeRuntimeError({
          operation: "container.retired",
          detail: "Container OpenCode session binding was revoked or superseded by a newer owner.",
        });
      }
    });

    const ensureOwnedProcess = Effect.fn("ContainerOpenCodeLaunch.ensureOwnedProcess")(
      function* (): Effect.fn.Return<
        RunningContainerOpenCodeProcess,
        OpenCodeRuntime.OpenCodeRuntimeError
      > {
        // Wrap flight acquisition + registration + startup in one uninterruptibleMask so an
        // interruption between flightsByThread.set and startup can never leak an unsettled flight.
        return yield* Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            yield* restore(verifyCurrentBinding());

            // 1. Check active runtime cache; independently verify ALL owner fields before reuse.
            const existing = activeByThread.get(owner.threadId);
            if (existing !== undefined && !existing.retired && existing.isAlive()) {
              if (sameOwner(existing.owner, owner)) {
                return existing;
              }
              // Account, session, generation, or binding changed: retire the previous server BEFORE
              // starting a replacement on container port 4096.
              yield* restore(
                withThreadTransition(
                  owner.threadId,
                  Effect.gen(function* () {
                    yield* verifyCurrentBinding();
                    const current = activeByThread.get(owner.threadId);
                    if (current !== undefined && !sameOwner(current.owner, owner)) {
                      activeByThread.delete(owner.threadId);
                      yield* stopRunningProcess(current);
                    }
                  }),
                ),
              );
            }

            // 2. Coalesce concurrent opens for the same owner OR wait for any superseded flight to exit
            // before spawning a replacement on port 4096.
            let flight: ThreadFlight | null = null;
            while (flight === null) {
              yield* restore(verifyCurrentBinding());
              const existingFlight = flightsByThread.get(owner.threadId);
              if (existingFlight !== undefined) {
                if (!existingFlight.superseded && sameOwner(existingFlight.owner, owner)) {
                  return yield* restore(
                    Deferred.await(existingFlight.ready).pipe(
                      Effect.mapError((err) =>
                        OpenCodeRuntime.isOpenCodeRuntimeError(err)
                          ? err
                          : new OpenCodeRuntime.OpenCodeRuntimeError({
                              operation: "container.start",
                              detail: err.message,
                              cause: err,
                            }),
                      ),
                    ),
                  );
                }
                yield* restore(supersedeFlight(existingFlight));
                continue;
              }
              // Re-check active cache in case a previous owner finished while we waited.
              const afterWait = activeByThread.get(owner.threadId);
              if (afterWait !== undefined && !afterWait.retired && afterWait.isAlive()) {
                if (sameOwner(afterWait.owner, owner)) {
                  return afterWait;
                }
                yield* restore(
                  withThreadTransition(
                    owner.threadId,
                    Effect.gen(function* () {
                      yield* verifyCurrentBinding();
                      const current = activeByThread.get(owner.threadId);
                      if (current !== undefined && !sameOwner(current.owner, owner)) {
                        activeByThread.delete(owner.threadId);
                        yield* stopRunningProcess(current);
                      }
                    }),
                  ),
                );
                continue;
              }
              const createdFlight: ThreadFlight = {
                owner,
                ready: yield* Deferred.make<
                  RunningContainerOpenCodeProcess,
                  OpenCodeRuntime.OpenCodeRuntimeError | ContainerConfinementError
                >(),
                done: yield* Deferred.make<void>(),
                superseded: false,
                child: null,
              };
              flightsByThread.set(owner.threadId, createdFlight);
              flight = createdFlight;
            }

            const activeFlight = flight;
            // 3. Perform startup and readiness check OUTSIDE any lock (Rule #3), guaranteeing
            // cleanup & Deferred settlement even when this fiber is interrupted mid-startup.
            const startedExit = yield* Effect.exit(
              restore(
                startContainerOpenCodeProcess({
                  owner,
                  harnessUser: handle.harnessUser,
                  containerGatewayBaseUrl: bound.containerBaseUrl,
                  label: input.label,
                  endpoint: input.endpoint,
                  isStartupActive: () =>
                    !sessionRetired &&
                    !activeFlight.superseded &&
                    flightsByThread.get(owner.threadId) === activeFlight,
                  isPublishedActive: (proc) =>
                    !sessionRetired && !proc.retired && activeByThread.get(owner.threadId) === proc,
                  onChildSpawned: (child) => {
                    activeFlight.child = child;
                  },
                }),
              ),
            );

            if (Exit.isFailure(startedExit)) {
              if (flightsByThread.get(owner.threadId) === activeFlight) {
                flightsByThread.delete(owner.threadId);
              }
              const failure = startedExit.cause.reasons[0];
              const err =
                failure !== undefined && failure._tag === "Fail"
                  ? failure.error
                  : new OpenCodeRuntime.OpenCodeRuntimeError({
                      operation: "container.start",
                      detail: "Container OpenCode startup was aborted or interrupted.",
                    });
              yield* Deferred.fail(activeFlight.ready, err).pipe(Effect.ignore);
              yield* Deferred.succeed(activeFlight.done, undefined).pipe(Effect.ignore);
              if (failure !== undefined && failure._tag === "Interrupt") {
                return yield* Effect.interrupt;
              }
              return yield* OpenCodeRuntime.isOpenCodeRuntimeError(err)
                ? err
                : new OpenCodeRuntime.OpenCodeRuntimeError({
                    operation: "container.start",
                    detail: err.message,
                    cause: err,
                  });
            }

            const proc = startedExit.value;
            // 4. Re-verify active binding & supersession before publishing.
            const liveBinding = yield* modelGateway.getBinding(owner.threadId);
            const bindingStillValid =
              !sessionRetired &&
              liveBinding !== null &&
              liveBinding.bindingRevision === owner.bindingRevision &&
              liveBinding.generation === owner.generation;
            if (
              !bindingStillValid ||
              activeFlight.superseded ||
              flightsByThread.get(owner.threadId) !== activeFlight
            ) {
              if (flightsByThread.get(owner.threadId) === activeFlight) {
                flightsByThread.delete(owner.threadId);
              }
              yield* stopRunningProcess(proc);
              const supersededErr = new OpenCodeRuntime.OpenCodeRuntimeError({
                operation: bindingStillValid ? "container.start" : "container.retired",
                detail: bindingStillValid
                  ? "Container OpenCode startup was superseded before publication."
                  : "Container OpenCode session binding expired before publication.",
              });
              yield* Deferred.fail(activeFlight.ready, supersededErr).pipe(Effect.ignore);
              yield* Deferred.succeed(activeFlight.done, undefined).pipe(Effect.ignore);
              return yield* supersededErr;
            }

            // Publish to activeByThread AND switch liveness to published-phase BEFORE deleting flight.
            activeByThread.set(owner.threadId, proc);
            proc.markPublished();
            flightsByThread.delete(owner.threadId);
            yield* Deferred.succeed(activeFlight.ready, proc).pipe(Effect.ignore);
            yield* Deferred.succeed(activeFlight.done, undefined).pipe(Effect.ignore);
            yield* PubSub.publish(verifiedPubSub, proc.connection).pipe(Effect.ignore);
            return proc;
          }),
        );
      },
    );

    const stopOwnedProcess = Effect.fn("ContainerOpenCodeLaunch.stopOwnedProcess")(function* () {
      let flightToAwait: ThreadFlight | undefined;
      yield* withThreadTransition(
        owner.threadId,
        Effect.gen(function* () {
          const flight = flightsByThread.get(owner.threadId);
          if (flight !== undefined && sameOwner(flight.owner, owner)) {
            flight.superseded = true;
            flightsByThread.delete(owner.threadId);
            flightToAwait = flight;
            if (flight.child !== null) {
              yield* terminateProcess(flight.child);
            }
          }
          const current = activeByThread.get(owner.threadId);
          if (current !== undefined && sameOwner(current.owner, owner)) {
            activeByThread.delete(owner.threadId);
            yield* stopRunningProcess(current);
          }
        }),
      );
      if (flightToAwait !== undefined) {
        yield* Deferred.await(flightToAwait.done);
      }
    });

    const retireSession = Effect.fn("ContainerOpenCodeLaunch.retireSession")(function* () {
      sessionRetired = true;
      yield* stopOwnedProcess();
      yield* modelGateway.unbindThread(owner.threadId, owner.bindingRevision);
    });

    const server = OpenCode2Server.OpenCode2Server.of({
      withConnection: Effect.fn("ContainerOpenCodeServer.withConnection")(function* (use) {
        const proc = yield* ensureOwnedProcess();
        return yield* use({
          ...proc.connection,
          retire: stopOwnedProcess(),
        });
      }),
      forget: stopOwnedProcess(),
      closeIdle: stopOwnedProcess(),
      isRunning: Effect.sync(() => {
        const current = activeByThread.get(owner.threadId);
        return (
          !sessionRetired &&
          current !== undefined &&
          !current.retired &&
          current.isAlive() &&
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
      retire: retireSession(),
    } satisfies PreparedContainerOpenCodeLaunch;
  });

  const activeOwnerForThread = (
    threadId: ThreadId,
  ): Effect.Effect<ContainerOpenCodeOwnerKey | null> =>
    Effect.sync(() => {
      const active = activeByThread.get(threadId);
      if (active === undefined || active.retired || !active.isAlive()) return null;
      return active.owner;
    });

  return ContainerOpenCodeLaunch.of({
    prepare,
    retireThread,
    activeOwnerForThread,
  });
});

export const layer = Layer.effect(ContainerOpenCodeLaunch, make);

/**
 * Opens a container thread's Antigravity session in its container, and every other one on the host.
 * Each container session gets an adapter of its own, so nothing it reads, stages or reports can
 * reach another thread's.
 */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import type { ChatAttachment } from "@noli/contracts/chatAttachment";
import {
  ContainerConfinementError,
  type ContainerOperationError,
} from "@noli/contracts/containers";
import { ProviderDriverKind } from "@noli/contracts/providerInstance";
import { ProviderSetupError } from "@noli/contracts/providerSetup";
import type { AntigravityAuthMethod } from "@noli/contracts/settings";
import type * as AcpSessionRuntime from "@noli/provider-acp/server/AcpSessionRuntime";
import { unknownRecord } from "@noli/provider-acp/server/clientPolicy";
import { AgentThreadEnvironment } from "@noli/provider-core/server/AgentThreadEnvironment";
import { makeProviderFailure } from "@noli/provider-core/server/failure";
import type { McpProviderSessionConfig } from "@noli/provider-core/server/mcpSession";
import * as McpProviderSessions from "@noli/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@noli/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@noli/provider-core/server/ProviderHost";
import { SpawnExecutableResolution } from "@noli/shared/shell";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Stream from "effect/Stream";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type * as Scope from "effect/Scope";

import type * as ContainerAntigravityLaunch from "../../containers/ContainerAntigravityLaunch.ts";
import * as ContainerExit from "../../containers/ContainerExit.ts";
import type { StagedContainerInput } from "../../containers/ContainerInputs.ts";
import { CONTAINER_WORKSPACE } from "../../containers/containerHarnessEnv.ts";
import { filterContainerOpenCodeMcpServers } from "../../containers/ContainerOpenCodeLaunch.ts";
import type * as ContainerTarget from "../../containers/ContainerTarget.ts";
import {
  makeAntigravityAcpRuntime,
  readAntigravityProfileMcpNames,
} from "../../provider/acp/AntigravityAcpSupport.ts";
import { type AntigravityAdapterOptions, makeAntigravityAdapter } from "./AntigravityAdapter.ts";
import { containedMcpSession } from "./codexContainerSession.ts";

const DRIVER = ProviderDriverKind.make("antigravity");

type RuntimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy;

type AdapterServices = Exclude<
  Effect.Services<ReturnType<typeof makeAntigravityAdapter>>,
  Scope.Scope
>;

export interface AntigravityContainerSessionOptions {
  /** What the host's adapter was made with; a container session keeps what does not touch the host. */
  readonly adapter: AntigravityAdapterOptions;
  readonly authMethod: AntigravityAuthMethod;
  /** The account's sign-in in the vault, as it is when asked. */
  readonly readCredential: ContainerAntigravityLaunch.ReadAntigravityCredential;
  readonly hostEnvironment: NodeJS.ProcessEnv;
  readonly childProcessSpawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  /** The driver's own rules for a runtime: its session modes and the releases it refuses. */
  readonly withRuntimePolicy: (
    runtime: AcpSessionRuntime.AcpSessionRuntime["Service"],
  ) => AcpSessionRuntime.AcpSessionRuntime["Service"];
  /** Absent on a server without containers, which then runs Host threads only. */
  readonly launches: Option.Option<
    ContainerAntigravityLaunch.ContainerAntigravityLaunch["Service"]
  >;
  readonly targets: Option.Option<ContainerTarget.ContainerTarget["Service"]>;
}

/** Attachments as the container names them, staged before a turn that carries them starts. */
const makeStagedAttachments = (
  host: ProviderHost.ProviderHost["Service"],
  stage: (hostPath: string) => Effect.Effect<StagedContainerInput, ContainerOperationError>,
) => {
  const byHostPath = new Map<string, StagedContainerInput>();
  const byContainerPath = new Map<string, { readonly staged: string; readonly original: string }>();
  const copies = new Set<string>();
  const stagePath = Effect.fnUntraced(function* (hostPath: string) {
    const known = byHostPath.get(hostPath);
    if (known !== undefined) return known;
    const staged = yield* stage(hostPath);
    byHostPath.set(hostPath, staged);
    copies.add(staged.hostPath);
    byContainerPath.set(staged.containerPath, { staged: staged.hostPath, original: hostPath });
    return staged;
  });
  return {
    stageAll: (attachments: ReadonlyArray<ChatAttachment>) =>
      Effect.forEach(
        attachments,
        (attachment) => {
          const hostPath = host.resolveAttachmentPath(attachment);
          return hostPath === null ? Effect.void : stagePath(hostPath);
        },
        { discard: true },
      ),
    isStaged: (hostPath: string) => copies.has(hostPath),
    hostPathOf: (containerPath: string) =>
      byContainerPath.get(containerPath)?.staged ?? containerPath,
    /** The host as the container sees it: only staged files have a path, and it is a container's. */
    host: ProviderHost.ProviderHost.of({
      ...host,
      resolveAttachmentPath: (attachment) => {
        const hostPath = host.resolveAttachmentPath(attachment);
        return hostPath === null ? null : (byHostPath.get(hostPath)?.containerPath ?? null);
      },
      resolveExtractedTextPath: Effect.fnUntraced(function* (containerPath: string) {
        const original = byContainerPath.get(containerPath)?.original;
        if (original === undefined || host.resolveExtractedTextPath === undefined) return undefined;
        const extracted = yield* host.resolveExtractedTextPath(original);
        if (extracted === undefined) return undefined;
        // The turn already has the attachment itself, so a missing extract is not worth failing it.
        return yield* stagePath(extracted).pipe(
          Effect.map((staged) => staged.containerPath),
          Effect.orElseSucceed(() => undefined),
        );
      }),
    }),
  };
};

/**
 * This machine's files as a container session may see them: the staged copies of its attachments.
 * The agent names every path the adapter looks up, so any other answer would tell it what exists here.
 */
export const stagedFilesOnly = (
  fileSystem: FileSystem.FileSystem,
  isStaged: (hostPath: string) => boolean,
): FileSystem.FileSystem => {
  const missing = (method: string, path: string) =>
    PlatformError.systemError({
      _tag: "NotFound",
      module: "FileSystem",
      method,
      pathOrDescriptor: path,
    });
  const refuse = (method: string) => (path: string) => Effect.fail(missing(method, path));
  return {
    ...fileSystem,
    stat: (path) => (isStaged(path) ? fileSystem.stat(path) : refuse("stat")(path)),
    readFile: (path) => (isStaged(path) ? fileSystem.readFile(path) : refuse("readFile")(path)),
    stream: (path, options) =>
      isStaged(path) ? fileSystem.stream(path, options) : Stream.fail(missing("stream", path)),
    exists: () => Effect.succeed(false),
    access: refuse("access"),
    open: refuse("open"),
    readFileString: refuse("readFileString"),
    readDirectory: refuse("readDirectory"),
    readDirectoryEntries: refuse("readDirectoryEntries"),
    readLink: refuse("readLink"),
    realPath: refuse("realPath"),
  };
};

/**
 * The run's policy as the container sees it: its one workspace, without the host's folders or the
 * workspace's variables, which can hold a token. What the run may do, read-only included, stays.
 */
export const containedRuntimePolicy = (policy: RuntimePolicy): RuntimePolicy => {
  const sandbox = unknownRecord(policy.sandboxPolicy);
  const { writableRoots: _hostFolders, ...sandboxPolicy } = sandbox ?? {};
  return {
    runtimeMode: policy.runtimeMode,
    interactionMode: policy.interactionMode,
    cwd: CONTAINER_WORKSPACE,
    ...(policy.approvalPolicy === undefined ? {} : { approvalPolicy: policy.approvalPolicy }),
    ...(policy.sandboxPolicy === undefined
      ? {}
      : { sandboxPolicy: sandbox === undefined ? policy.sandboxPolicy : sandboxPolicy }),
    ...(policy.maxRuntimeMode === undefined ? {} : { maxRuntimeMode: policy.maxRuntimeMode }),
  };
};

/** Noli's own server over the bridge, and the user's that are reached over HTTP. */
export const containedAntigravityMcpSession = (
  session: McpProviderSessionConfig,
  endpoint: string,
): McpProviderSessionConfig => {
  const contained = containedMcpSession(session, endpoint);
  if (session.tools === undefined) return contained;
  // A stdio server is a program on the host, configured with its paths and variables.
  const remote = session.tools.servers.filter((server) => server.transport.type === "http");
  return {
    ...contained,
    tools: { ...session.tools, servers: filterContainerOpenCodeMcpServers(remote) },
  };
};

const httpOnlyActivation = (
  activation: AcpSessionRuntime.AcpSessionActivationOptions | undefined,
): AcpSessionRuntime.AcpSessionActivationOptions | undefined =>
  activation === undefined
    ? undefined
    : {
        mcpServers: activation.httpMcpServers ?? [],
        acpMcpServers: [],
        httpMcpServers: activation.httpMcpServers ?? [],
      };

/**
 * Every session the runtime opens, loads or copies names its MCP servers again. Only the HTTP ones
 * exist in a container: the others start Noli's own relay, a program on the host.
 */
export const withHttpMcpOnly = (
  runtime: AcpSessionRuntime.AcpSessionRuntime["Service"],
): AcpSessionRuntime.AcpSessionRuntime["Service"] => ({
  ...runtime,
  newSession: (activation) => runtime.newSession(httpOnlyActivation(activation)),
  loadSession: (sessionId, activation) =>
    runtime.loadSession(sessionId, httpOnlyActivation(activation)),
  resumeSession: (sessionId, activation) =>
    runtime.resumeSession(sessionId, httpOnlyActivation(activation)),
  forkSession: (sessionId, activation, meta) =>
    runtime.forkSession(sessionId, httpOnlyActivation(activation), meta),
});

const withContainerExit = (
  classify: (text?: string) => Effect.Effect<ContainerExit.ContainerExitReason | null>,
  event: ProviderAdapter.ProviderAdapterEvent,
): Effect.Effect<ProviderAdapter.ProviderAdapterEvent> => {
  // Another account would meet the same stopped container, so the turn must not move to one.
  const failureOf = (code: string | null | undefined, reason: ContainerExit.ContainerExitReason) =>
    makeProviderFailure({
      class: "provider_error",
      reason: "other",
      code: code ?? null,
      message: ContainerExit.containerExitMessage(reason),
      retryable: false,
    });
  if (event.type === "turn.terminal" && event.status === "failed") {
    return Effect.map(classify(event.failure.message), (reason) =>
      reason === null ? event : { ...event, failure: failureOf(event.failure.code, reason) },
    );
  }
  if (event.type === "turn_item.updated" && event.turnItem.type === "error") {
    const { turnItem } = event;
    return Effect.map(classify(turnItem.failure.message), (reason) =>
      reason === null
        ? event
        : {
            ...event,
            turnItem: { ...turnItem, failure: failureOf(turnItem.failure.code, reason) },
          },
    );
  }
  return Effect.succeed(event);
};

/**
 * A session whose every call to the agent first takes the thread's gateway back from another
 * harness in the same container, and carries only what the container may see.
 */
export const confineSession = (
  session: ProviderAdapter.ProviderAdapterSessionRuntime,
  container: {
    readonly bindGateway: Effect.Effect<void>;
    readonly stageAttachments: (
      attachments: ReadonlyArray<ChatAttachment>,
    ) => Effect.Effect<void, ContainerOperationError>;
    readonly classifyExit: (
      text?: string,
    ) => Effect.Effect<ContainerExit.ContainerExitReason | null>;
  },
): ProviderAdapter.ProviderAdapterSessionRuntime => {
  const { bindGateway } = container;
  const bound =
    <Input, A, E>(run: (input: Input) => Effect.Effect<A, E>) =>
    (input: Input) =>
      Effect.andThen(bindGateway, run(input));
  const contained = <Input extends { readonly runtimePolicy?: RuntimePolicy | undefined }>(
    input: Input,
  ): Input =>
    input.runtimePolicy === undefined
      ? input
      : { ...input, runtimePolicy: containedRuntimePolicy(input.runtimePolicy) };
  const startWith =
    (run: ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"]) =>
    (input: ProviderAdapter.ProviderAdapterTurnInput) =>
      bindGateway.pipe(
        Effect.andThen(container.stageAttachments(input.message.attachments)),
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterTurnStartError({
              driver: DRIVER,
              threadId: input.threadId,
              providerThreadId: input.providerThread.id,
              runId: input.runId,
              cause,
              refusedBeforePrompt: true,
            }),
        ),
        Effect.andThen(run(contained(input))),
      );
  const transform = (event: ProviderAdapter.ProviderAdapterEvent) =>
    withContainerExit(container.classifyExit, event);
  const {
    compactThread,
    ensureThread,
    forkThread,
    resumeThread,
    resumeTurn,
    steerTurn,
    subscribeEvents,
  } = session;
  // `providerSession` is a getter, so the fields are replaced in place rather than spread.
  return Object.assign(session, {
    ensureThread: bound((input: ProviderAdapter.ProviderAdapterEnsureThreadInput) =>
      ensureThread(contained(input)),
    ),
    resumeThread: bound((input: Parameters<typeof resumeThread>[0]) =>
      resumeThread(contained(input)),
    ),
    forkThread: bound((input: ProviderAdapter.ProviderAdapterForkThreadInput) =>
      forkThread(contained(input)),
    ),
    rollbackThread: bound(session.rollbackThread),
    readThreadSnapshot: bound(session.readThreadSnapshot),
    startTurn: startWith(session.startTurn),
    ...(compactThread === undefined ? {} : { compactThread: startWith(compactThread) }),
    ...(resumeTurn === undefined
      ? {}
      : {
          resumeTurn: bound((input: ProviderAdapter.ProviderAdapterResumeTurnInput) =>
            resumeTurn(contained(input)),
          ),
        }),
    steerTurn: (input: ProviderAdapter.ProviderAdapterSteerInput) =>
      bindGateway.pipe(
        Effect.andThen(container.stageAttachments(input.message.attachments)),
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterSteerRunError({
              driver: DRIVER,
              providerThreadId: input.providerThread.id,
              providerTurnId: input.providerTurnId,
              cause,
            }),
        ),
        Effect.andThen(steerTurn(input)),
      ),
    events: Stream.mapEffect(session.events, transform),
    ...(subscribeEvents === undefined
      ? {}
      : {
          subscribeEvents: (accept?: (event: ProviderAdapter.ProviderAdapterEvent) => boolean) =>
            Effect.map(subscribeEvents(accept), (subscription) => ({
              ...subscription,
              events: Stream.mapEffect(subscription.events, transform),
            })),
        }),
  });
};

export const makeAntigravityAdapterWithContainers = Effect.fn(
  "makeAntigravityAdapterWithContainers",
)(function* (options: AntigravityContainerSessionOptions) {
  const services = yield* Effect.context<AdapterServices>();
  const host = yield* ProviderHost.ProviderHost;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const hostAdapter = yield* makeAntigravityAdapter(options.adapter);

  const requireHost = Effect.fnUntraced(function* (threadId: ThreadId) {
    if (Option.isNone(options.targets)) return;
    const resolved = yield* options.targets.value.resolveThread(threadId);
    if (resolved.target === "host") return;
    return yield* new ContainerConfinementError({
      code: "confinement_escalation",
      reason: `Cannot open an Antigravity session for confined thread ${threadId}: container threads are not available on this server.`,
    });
  });

  const openConfined = Effect.fn("AntigravityContainerSession.open")(function* (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
    prepared: ContainerAntigravityLaunch.PreparedContainerAntigravityLaunch,
  ) {
    yield* Effect.addFinalizer(() => prepared.release);
    const attachments = makeStagedAttachments(host, prepared.stageAttachment);

    const makeRuntime: AntigravityAdapterOptions["makeRuntime"] = Effect.fn(
      "AntigravityContainerSession.makeRuntime",
    )(function* (runtimeInput) {
      const {
        // Variables and folders of the host's, and servers that run on it.
        processEnvironment: _processEnvironment,
        extraRoots: _extraRoots,
        acpMcpServers: _acpMcpServers,
        mcpServers: _mcpServers,
        profileMcpLogFile,
        httpMcpServers,
        ...rest
      } = runtimeInput;
      const setupError = (detail: string) => (cause: unknown) =>
        new ProviderSetupError({
          instanceId: options.adapter.instanceId,
          operation: "start",
          detail,
          cause,
        });
      if (profileMcpLogFile === undefined) {
        return yield* setupError("Antigravity has no log file in its container.")(undefined);
      }
      const spec = yield* prepared
        .spawn(profileMcpLogFile)
        .pipe(Effect.mapError(setupError("Could not start Antigravity in its container.")));
      const profileMcpNames = yield* readAntigravityProfileMcpNames(prepared.profile).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );
      const runtime = yield* makeAntigravityAcpRuntime({
        ...rest,
        // The same as `withHttpMcpOnly`, for the session the runtime itself starts.
        mcpServers: httpMcpServers ?? [],
        httpMcpServers: httpMcpServers ?? [],
        authMethod: options.authMethod,
        childProcessSpawner: options.childProcessSpawner,
        spawn: {
          command: spec.command,
          args: spec.args,
          env: options.hostEnvironment,
          extendEnv: false,
        },
        profileMcpNames,
      });
      return withHttpMcpOnly(options.withRuntimePolicy(runtime));
    });

    const {
      // The host's profile, and what the account's status learns from it. A container's agent
      // writes its own profile, so its word never changes what Noli shows for the account.
      profileDirectory: _profileDirectory,
      onSessionStarted: _onSessionStarted,
      onSessionEvent: _onSessionEvent,
      ...shared
    } = options.adapter;
    const adapter = yield* makeAntigravityAdapter({
      ...shared,
      makeRuntime,
      // The gateway adds the current token to each request, so a renewal needs no new session.
      credentialWatch: Effect.succeed(prepared.bindingChanged),
      confined: { profile: prepared.profile, hostPathOf: attachments.hostPathOf },
    }).pipe(
      Effect.provideService(ProviderHost.ProviderHost, attachments.host),
      Effect.provideService(
        McpProviderSessions.McpProviderSessions,
        McpProviderSessions.McpProviderSessions.of({
          ...mcpSessions,
          read: Effect.fn("AntigravityContainerSession.readMcpSession")(function* (threadId) {
            const mcpSession = yield* mcpSessions.read(threadId);
            return mcpSession === undefined
              ? undefined
              : containedAntigravityMcpSession(mcpSession, prepared.mcpServerUrl);
          }),
        }),
      ),
      Effect.provideService(
        FileSystem.FileSystem,
        stagedFilesOnly(fileSystem, attachments.isStaged),
      ),
      // A container thread gets neither this machine's Docker socket nor its command paths.
      Effect.provideService(
        AgentThreadEnvironment,
        AgentThreadEnvironment.of({
          hold: Effect.fn("AgentThreadEnvironment.hold")(() => Effect.succeed({})),
          release: Effect.fn("AgentThreadEnvironment.release")(() => Effect.void),
        }),
      ),
      Effect.provideService(SpawnExecutableResolution, () => Promise.resolve(undefined)),
      Effect.provide(services),
    );
    const session = yield* adapter.openSession({
      ...input,
      runtimePolicy: containedRuntimePolicy(input.runtimePolicy),
    });

    return confineSession(session, {
      bindGateway: prepared.bindGateway,
      stageAttachments: attachments.stageAll,
      classifyExit: prepared.classifyExit,
    });
  });

  return ProviderAdapter.ProviderAdapter.of({
    ...hostAdapter,
    openSession: Effect.fn("AntigravityContainerSession.openSession")(function* (input) {
      const openError = (cause: unknown) =>
        new ProviderAdapter.ProviderAdapterOpenSessionError({
          driver: DRIVER,
          providerSessionId: input.providerSessionId,
          cause,
        });
      if (Option.isNone(options.launches)) {
        yield* requireHost(input.threadId).pipe(Effect.mapError(openError));
        return yield* hostAdapter.openSession(input);
      }
      const prepared = yield* options.launches.value
        .prepare({
          threadId: input.threadId,
          authMethod: options.authMethod,
          hostEnvironment: options.hostEnvironment,
          readCredential: options.readCredential,
        })
        .pipe(Effect.mapError(openError));
      return prepared === null
        ? yield* hostAdapter.openSession(input)
        : yield* openConfined(input, prepared);
    }),
  });
});

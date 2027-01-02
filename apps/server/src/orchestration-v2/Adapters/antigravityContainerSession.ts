/**
 * Opens a container thread's Antigravity session in its container, and every other one on the host.
 * Each container session gets an adapter of its own, so nothing it reads, stages or reports can
 * reach another thread's.
 */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import type { ChatAttachment } from "@noli/contracts/chatAttachment";
import { ContainerConfinementError } from "@noli/contracts/containers";
import { ProviderDriverKind } from "@noli/contracts/providerInstance";
import { ProviderSetupError } from "@noli/contracts/providerSetup";
import type { AntigravityAuthMethod } from "@noli/contracts/settings";
import type * as AcpSessionRuntime from "@noli/provider-acp/server/AcpSessionRuntime";
import { AgentThreadEnvironment } from "@noli/provider-core/server/AgentThreadEnvironment";
import { makeProviderFailure } from "@noli/provider-core/server/failure";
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
import type { AntigravityTokenFile } from "../../provider/antigravitySignIn.ts";
import { type AntigravityAdapterOptions, makeAntigravityAdapter } from "./AntigravityAdapter.ts";
import { containedMcpSession } from "./codexContainerSession.ts";

const DRIVER = ProviderDriverKind.make("antigravity");

type AdapterServices = Exclude<
  Effect.Services<ReturnType<typeof makeAntigravityAdapter>>,
  Scope.Scope
>;

export interface AntigravityContainerSessionOptions {
  /** What the host's adapter was made with; a container session keeps what does not touch the host. */
  readonly adapter: AntigravityAdapterOptions;
  readonly authMethod: AntigravityAuthMethod;
  /** The account's sign-in in the vault, as it is when asked. */
  readonly readCredential: Effect.Effect<AntigravityTokenFile | undefined>;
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
  stage: (
    hostPath: string,
  ) => Effect.Effect<StagedContainerInput, ProviderAdapter.ProviderAdapterProtocolError>,
) => {
  const byHostPath = new Map<string, StagedContainerInput>();
  const byContainerPath = new Map<string, { readonly staged: string; readonly original: string }>();
  const stagePath = Effect.fnUntraced(function* (hostPath: string) {
    const known = byHostPath.get(hostPath);
    if (known !== undefined) return known;
    const staged = yield* stage(hostPath);
    byHostPath.set(hostPath, staged);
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

/** A container's own path names some other file here, if any, so it is never looked up. */
const withoutContainerPaths = (fileSystem: FileSystem.FileSystem): FileSystem.FileSystem => ({
  ...fileSystem,
  stat: (path) =>
    /^\/(?:workspace|noli)(?:\/|$)/.test(path)
      ? Effect.fail(
          PlatformError.systemError({
            _tag: "NotFound",
            module: "FileSystem",
            method: "stat",
            pathOrDescriptor: path,
          }),
        )
      : fileSystem.stat(path),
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
    const attachments = makeStagedAttachments(host, (hostPath) =>
      prepared.stageAttachment(hostPath).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterProtocolError({
              driver: DRIVER,
              detail: "Could not copy an attachment into the container",
              reason: "attachment_unreadable",
              cause,
            }),
        ),
      ),
    );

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
        // Only HTTP reaches Noli from a container: the stdio relay is a program on the host.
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
      return options.withRuntimePolicy(runtime);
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
            if (mcpSession === undefined) return undefined;
            const contained = containedMcpSession(mcpSession, prepared.mcpServerUrl);
            return mcpSession.tools === undefined
              ? contained
              : {
                  ...contained,
                  tools: {
                    ...mcpSession.tools,
                    servers: filterContainerOpenCodeMcpServers(mcpSession.tools.servers),
                  },
                };
          }),
        }),
      ),
      Effect.provideService(FileSystem.FileSystem, withoutContainerPaths(fileSystem)),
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
      runtimePolicy: { ...input.runtimePolicy, cwd: CONTAINER_WORKSPACE },
    });

    const transform = (event: ProviderAdapter.ProviderAdapterEvent) =>
      withContainerExit(prepared.classifyExit, event);
    const beforeMessage = (message: { readonly attachments: ReadonlyArray<ChatAttachment> }) =>
      Effect.andThen(prepared.bindGateway, attachments.stageAll(message.attachments));
    const { subscribeEvents, compactThread, resumeTurn } = session;
    // `providerSession` is a getter, so the fields are replaced in place rather than spread.
    return Object.assign(session, {
      startTurn: wrapTurn(session.startTurn, beforeMessage),
      steerTurn: wrapTurn(session.steerTurn, beforeMessage),
      ...(compactThread === undefined
        ? {}
        : { compactThread: wrapTurn(compactThread, beforeMessage) }),
      ...(resumeTurn === undefined
        ? {}
        : {
            resumeTurn: (turn: ProviderAdapter.ProviderAdapterResumeTurnInput) =>
              Effect.andThen(prepared.bindGateway, resumeTurn(turn)),
          }),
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

const wrapTurn =
  <Input extends { readonly message: { readonly attachments: ReadonlyArray<ChatAttachment> } }, E>(
    run: (input: Input) => Effect.Effect<void, E>,
    before: (
      message: Input["message"],
    ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>,
  ) =>
  (input: Input) =>
    Effect.andThen(before(input.message), run(input));

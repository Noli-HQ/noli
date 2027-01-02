import { EnvironmentId } from "@noli/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_FILE_BYTES } from "@noli/contracts/chatAttachment";
import {
  ORCHESTRATION_PROTOCOL_VERSION,
  type ExecutionEnvironmentDescriptor,
} from "@noli/contracts/environment";
import { findVoiceDecoder } from "@noli/shared/m4a";
import * as HostProcess from "@noli/shared/HostProcess";
import { MAX_SOCKET_ACK_WINDOW } from "@noli/shared/socketFrameParts";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import packageJson from "../../package.json" with { type: "json" };
import * as ServerConfig from "../config.ts";
import { managedToolTarget } from "../managedTools/sources/common.ts";
import { databaseMigrationHead } from "../persistence/databaseMigrationHead.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import { isSpeechPlatformSupported } from "../speech/platform.ts";
import { opensWindowsDrivePaths } from "../workspace/hostDrivePath.ts";
import { resolveServerEnvironmentLabel } from "./ServerEnvironmentLabel.ts";
import * as ServerMachine from "./ServerEnvironmentMachine.ts";

export class ServerEnvironmentIdPersistenceError extends Schema.TaggedError<ServerEnvironmentIdPersistenceError>()(
  "ServerEnvironmentIdPersistenceError",
  {
    operation: Schema.Literals(["check", "read", "write", "initialize"]),
    environmentIdPath: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    if (this.operation === "initialize") {
      return `Server environment ID file is missing or empty after initialization at '${this.environmentIdPath}'.`;
    }
    return `Server environment ID ${this.operation} failed at '${this.environmentIdPath}'.`;
  }
}

export interface ContainerCapabilitySnapshot {
  readonly containerC2c: boolean;
  readonly containerEditorSsh: boolean;
}

export class ServerEnvironment extends Context.Service<
  ServerEnvironment,
  {
    readonly getEnvironmentId: Effect.Effect<EnvironmentId>;
    readonly getDescriptor: Effect.Effect<ExecutionEnvironmentDescriptor>;
    readonly setContainerCapabilities?: (patch: {
      readonly containerC2c?: boolean | undefined;
      readonly containerEditorSsh?: boolean | undefined;
    }) => Effect.Effect<void>;
    readonly subscribeContainerCapabilities?: Effect.Effect<
      Stream.Stream<ContainerCapabilitySnapshot>,
      never,
      Scope.Scope
    >;
  }
>()("noli/environment/ServerEnvironment") {}

export class ServerEnvironmentIdentity extends Context.Service<
  ServerEnvironmentIdentity,
  {
    readonly getEnvironmentId: Effect.Effect<EnvironmentId>;
  }
>()("noli/environment/ServerEnvironment/ServerEnvironmentIdentity") {}

function platformOs(platform: NodeJS.Platform): ExecutionEnvironmentDescriptor["platform"]["os"] {
  switch (platform) {
    case "darwin":
      return "darwin";
    case "linux":
      return "linux";
    case "win32":
      return "windows";
    default:
      return "unknown";
  }
}

function platformArch(
  architecture: NodeJS.Architecture,
): ExecutionEnvironmentDescriptor["platform"]["arch"] {
  switch (architecture) {
    case "arm64":
      return "arm64";
    case "x64":
      return "x64";
    default:
      return "other";
  }
}

const makeIdentity = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const random = yield* SecureRandom.SecureRandom;

  const readPersistedEnvironmentId = Effect.gen(function* () {
    const exists = yield* fileSystem.exists(serverConfig.environmentIdPath).pipe(
      Effect.mapError(
        (cause) =>
          new ServerEnvironmentIdPersistenceError({
            operation: "check",
            environmentIdPath: serverConfig.environmentIdPath,
            cause,
          }),
      ),
    );
    if (!exists) {
      return null;
    }

    const raw = yield* fileSystem.readFileString(serverConfig.environmentIdPath).pipe(
      Effect.map((value) => value.trim()),
      Effect.mapError(
        (cause) =>
          new ServerEnvironmentIdPersistenceError({
            operation: "read",
            environmentIdPath: serverConfig.environmentIdPath,
            cause,
          }),
      ),
    );

    return raw.length > 0 ? raw : null;
  });

  const persistEnvironmentId = Effect.fn("ServerEnvironmentIdentity.persistEnvironmentId")(
    function* (value: string, mode: "create" | "recover") {
      const destinationPath =
        mode === "recover"
          ? `${serverConfig.environmentIdPath}.recovery`
          : serverConfig.environmentIdPath;
      const tempPath = yield* fileSystem.makeTempFileScoped({
        directory: serverConfig.stateDir,
        prefix: ".environment-id-",
      });
      yield* fileSystem.writeFileString(tempPath, `${value}\n`);
      // Publish the completed file without replacing an ID created by another process.
      yield* fileSystem.link(tempPath, destinationPath).pipe(
        Effect.catchIf(
          (cause) => cause.reason._tag === "AlreadyExists",
          () => Effect.void,
        ),
      );
      if (mode === "recover") {
        // Keep the recovery ID so delayed initializers also publish the same winner.
        yield* fileSystem.remove(tempPath);
        yield* fileSystem.copyFile(destinationPath, tempPath);
        yield* fileSystem.rename(tempPath, serverConfig.environmentIdPath);
      }
    },
    Effect.scoped,
    Effect.mapError(
      (cause) =>
        new ServerEnvironmentIdPersistenceError({
          operation: "write",
          environmentIdPath: serverConfig.environmentIdPath,
          cause,
        }),
    ),
  );

  let environmentIdRaw = yield* readPersistedEnvironmentId;
  if (!environmentIdRaw) {
    const generated = yield* random.uuidV4();
    yield* persistEnvironmentId(generated, "create");
    let winner = yield* readPersistedEnvironmentId;
    if (winner === null) {
      yield* persistEnvironmentId(generated, "recover");
      winner = yield* readPersistedEnvironmentId;
    }
    if (winner === null) {
      return yield* new ServerEnvironmentIdPersistenceError({
        operation: "initialize",
        environmentIdPath: serverConfig.environmentIdPath,
      });
    }
    environmentIdRaw = winner;
  }

  const environmentId = EnvironmentId.make(environmentIdRaw);
  return ServerEnvironmentIdentity.of({
    getEnvironmentId: Effect.succeed(environmentId),
  });
});

/** @public */
export const make = Effect.gen(function* () {
  const path = yield* Path.Path;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const identity = yield* ServerEnvironmentIdentity;
  const hostPlatform = yield* HostProcess.Platform;
  const hostArchitecture = yield* HostProcess.Architecture;
  const hostLibc = hostPlatform === "linux" ? yield* HostProcess.LinuxLibc : undefined;
  const environmentId = yield* identity.getEnvironmentId;
  const cwdBaseName = path.basename(serverConfig.cwd).trim();
  // The label probe spawns OS commands; run it concurrently with startup and join on descriptor reads.
  const labelFiber = yield* Effect.forkScoped(resolveServerEnvironmentLabel({ cwdBaseName }));
  const serverMachine = yield* ServerMachine.ServerMachine;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const databaseMigration = databaseMigrationHead(serverConfig.dbPath);
  const windowsDrivePaths = yield* opensWindowsDrivePaths();
  const baseDescriptor: Omit<ExecutionEnvironmentDescriptor, "label" | "platform"> = {
    environmentId,
    serverVersion: packageJson.version,
    orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
    ...(databaseMigration === undefined ? {} : { databaseMigration }),
    capabilities: {
      repositoryIdentity: true,
      connectionProbe: true,
      attachmentUploads: true,
      questionAttachments: true,
      fileAttachments: { maxUploadBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES },
      pullRequests: true,
      pullRequestChecks: true,
      issues: true,
      issueReferences: true,
      linkedThreadRefreshes: true,
      issueLinkedThreads: true,
      gitLabIssueSummaries: true,
      reviewFileGroups: true,
      issueTrackerAccounts: true,
      sideChats: true,
      vcsBranchStatus: true,
      inlineMessageContext: true,
      requiredWorktreeBootstrap: true,
      worktreeLaunchWithoutBaseRef: true,
      threadSettlement: true,
      threadAutoSettlement: true,
      storageCleanup: true,
      storageCleanupRun: true,
      deleteOldToolCalls: true,
      databaseStorage: true,
      managedSourceControl:
        managedToolTarget({ platform: hostPlatform, arch: hostArchitecture }) !== null,
      sourceControlProfiles: true,
      batchUsageConsent: true,
      managedTools: true,
      otlpEndpointCheck: true,
      textGeneratorUpdates: true,
      agentMcpServerUpdates: true,
      mcpServerMachineOnly: true,
      projectMcpServerEdits: true,
      secretSourceCheck: true,
      projectWorktreeCleanup: true,
      settledWorktreeCleanup: true,
      worktreesDirectory: true,
      fastWorktreeCheckout: true,
      // A Mac clones its cached checkout instead, which is about as fast.
      ...(hostPlatform === "darwin" ? {} : { createWorktreeAhead: true }),
      threadAutoSettlementScope: true,
      threadRestartContinuation: true,
      projectSettingsOverrides: true,
      projectProviderInstanceOverrides: true,
      threadSnooze: true,
      threadForceStop: true,
      hostPressure: true,
      environmentThemes: true,
      usageLimitSources: true,
      providerWorkspaceSnapshotsOnDemand: true,
      usagePriceOverrides: true,
      usageModelAliases: true,
      threadPinning: true,
      threadPinReorder: true,
      threadActiveReorder: true,
      threadAutoSettleOptOut: true,
      threadStats: true,
      hostMetrics: true,
      docker: true,
      dockerStats: true,
      dockerAccessDigest: true,
      containers: true,
      containerStats: true,
      containerConfinement: true,
      // No engine on Windows is proven to keep the reads inside the volume.
      ...(hostPlatform === "win32" ? {} : { dockerVolumeFiles: true }),
      threadProjectFromScratch: true,
      threadTitleRegeneration: true,
      commandOutputStreaming: true,
      threadVisitedTracking: true,
      threadPullRequests: true,
      threadPullRequestWatch: true,
      pullRequestStackActions: true,
      threadPullRequestLinking: true,
      serverResolvedCommandContext: true,
      threadStop: true,
      threadWorkspaceMoves: true,
      ...(hostPlatform === "win32" ? {} : { localServerStop: true }),
      previewTunnelSetting: true,
      environmentIcon: true,
      machineIcons: true,
      environmentName: true,
      projectCloneTracking: true,
      projectOrganization: true,
      ignoredFileListing: true,
      ignoredFileSearch: true,
      base64FileTransfer: true,
      windowsDrivePaths,
      triage: true,
      oneTimeSchedules: true,
      freshContext: true,
      routingCompareAndSet: true,
      scheduledTaskThreadModes: true,
      scheduledTaskSendMode: true,
      scheduledTaskGateScripts: true,
      voiceTranscription: isSpeechPlatformSupported(hostPlatform, hostArchitecture, hostLibc),
      cloudVoiceTranscription: true,
      voicePcm16: true,
      voiceM4a: (yield* findVoiceDecoder) ? "decode" : "passthrough",
      serverBrowser: true,
      peerLinks: true,
      threadReferences: true,
      friends: true,
      friendsMesh: true,
      friendsPublicIngress: true,
      friendsCustomDomain: true,
      threadHandoffBlocked: true,
      threadGroups: true,
      mcpModeLimitHeader: true,
      linkFence: true,
      linkThreadStream: true,
      threadImport: true,
      runScopedThreadWait: true,
      mcpApprovalCodes: true,
      meshLinks: true,
      meshControllerLinkAnswers: true,
      shellThreadFamilies: true,
      shellOlderSettled: true,
      wrappedHistory: true,
      htmlPreviewTheme: true,
      wsAckWindow: MAX_SOCKET_ACK_WINDOW,
    },
  };

  // A settings `environmentName` renames this environment live; empty uses the machine's name.
  // Settings are cached in memory, but a reload can wait on disk, so a stall keeps the last name.
  let lastEnvironmentName = "";
  const environmentName = serverSettings.getSettings.pipe(
    Effect.map((settings) => {
      lastEnvironmentName = settings.environmentName.trim();
      return lastEnvironmentName;
    }),
    Effect.timeoutOption("1 second"),
    Effect.map(Option.getOrElse(() => lastEnvironmentName)),
    Effect.orElseSucceed(() => lastEnvironmentName),
  );

  let containerC2cReady = false;
  let containerEditorSshReady = false;
  const containerCapabilityChanges = yield* PubSub.unbounded<ContainerCapabilitySnapshot>();

  return ServerEnvironment.of({
    getEnvironmentId: Effect.succeed(environmentId),
    setContainerCapabilities: Effect.fn("ServerEnvironment.setContainerCapabilities")(
      function* (patch) {
        const nextC2c = patch.containerC2c ?? containerC2cReady;
        const nextEditorSsh = patch.containerEditorSsh ?? containerEditorSshReady;
        if (nextC2c === containerC2cReady && nextEditorSsh === containerEditorSshReady) {
          return;
        }
        containerC2cReady = nextC2c;
        containerEditorSshReady = nextEditorSsh;
        yield* PubSub.publish(containerCapabilityChanges, {
          containerC2c: containerC2cReady,
          containerEditorSsh: containerEditorSshReady,
        });
      },
    ),
    subscribeContainerCapabilities: PubSub.subscribe(containerCapabilityChanges).pipe(
      Effect.map((subscription) => Stream.fromSubscription(subscription)),
    ),
    getDescriptor: Effect.gen(function* () {
      const [machineLabel, detected, name] = yield* Effect.all(
        [Fiber.join(labelFiber), serverMachine.detectedNow, environmentName],
        { concurrency: "unbounded" },
      );
      return {
        ...baseDescriptor,
        capabilities: {
          ...baseDescriptor.capabilities,
          ...(containerC2cReady ? { containerC2c: true } : {}),
          ...(containerEditorSshReady ? { containerEditorSsh: true } : {}),
        },
        label: name || machineLabel,
        platform: {
          os: platformOs(hostPlatform),
          arch: platformArch(hostArchitecture),
          ...(detected === null || detected.kind === null ? {} : { machine: detected.kind }),
        },
      };
    }),
  });
});

export const layerIdentity = Layer.effect(ServerEnvironmentIdentity, makeIdentity);

export const layer = Layer.effect(ServerEnvironment, make).pipe(
  Layer.provideMerge(layerIdentity),
  Layer.provideMerge(ServerMachine.layer),
  Layer.provide(ProcessRunner.layer),
);

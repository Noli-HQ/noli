// oxlint-disable effecttsgo/node-builtin-import -- reads system CA roots and writes host read-only CA bundle files.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeTls from "node:tls";

import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerEngineUnavailable, ContainerOperationError } from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as DockerEngine from "../docker/DockerEngine.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";

export const DEFAULT_CONTAINER_IMAGE = "ubuntu:24.04";
const CONTAINER_MEMORY_BYTES = 4 * 1024 * 1024 * 1024;
const CONTAINER_NANO_CPUS = 4_000_000_000;
const CONTAINER_PIDS_LIMIT = 512;

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};

export const homeVolumeName = (threadId: ThreadId): string =>
  `noli-home-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitdirVolumeName = (threadId: ThreadId): string =>
  `noli-gitdir-${ContainerPaths.containerThreadSlug(threadId)}`;

export interface ContainerIdentityConfig {
  readonly uid: number;
  readonly gid: number;
  readonly harnessUser: string;
  readonly bridgeUser: string;
}

export interface CreateThreadContainerInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly generation: number;
  readonly image: string;
  readonly worktreePath: string;
  readonly hostGitPointerFile: string;
  readonly hostObjectsDir: string;
  readonly baseCommit: string;
  readonly caPem: string;
}

export interface CreatedThreadContainer {
  readonly containerId: string;
  readonly engineId: string;
  readonly dockerEndpoint: string;
  readonly toolsVolume: string;
  readonly homeVolume: string;
  readonly gitdirVolume: string;
  readonly identity: ContainerIdentityConfig;
}

export interface ConnectedContainerEngine {
  readonly connection: DockerEngine.DockerConnection;
  readonly identity: ContainerIdentityConfig;
}

export class ContainerRuntime extends Context.Service<
  ContainerRuntime,
  {
    readonly connectEngine: () => Effect.Effect<
      ConnectedContainerEngine,
      ContainerEngineUnavailable
    >;
    readonly writeCABundle: (
      threadId: ThreadId,
      caPem: string,
    ) => Effect.Effect<string, ContainerOperationError>;
    readonly createAndStartContainer: (
      input: CreateThreadContainerInput,
    ) => Effect.Effect<
      CreatedThreadContainer,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly startExistingContainer: (
      containerId: string,
    ) => Effect.Effect<
      { readonly dockerEndpoint: string; readonly identity: ContainerIdentityConfig },
      ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly stopContainer: (containerId: string) => Effect.Effect<void>;
    readonly removeContainer: (containerId: string) => Effect.Effect<void>;
    readonly removeVolumes: (volumeNames: ReadonlyArray<string>) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerRuntime") {}

const make = Effect.gen(function* () {
  const engine = yield* DockerEngine.DockerEngine;
  const settings = yield* ServerSettings.ServerSettingsService;
  const paths = yield* ContainerPaths.ContainerPaths;
  const tools = yield* ContainerToolsVolume.ContainerToolsVolume;
  const platform = yield* HostProcess.Platform;

  const resolveIdentity = (): ContainerIdentityConfig => {
    if (
      platform === "linux" &&
      typeof process.getuid === "function" &&
      typeof process.getgid === "function"
    ) {
      const uid = process.getuid();
      const gid = process.getgid();
      if (uid > 0 && gid > 0) {
        return {
          uid,
          gid,
          harnessUser: `${uid}:${gid}`,
          bridgeUser: `${ContainerToolsVolume.CONTAINER_BRIDGE_UID}:${gid}`,
        };
      }
    }
    return {
      uid: 1000,
      gid: 1000,
      harnessUser: "1000:1000",
      bridgeUser: `${ContainerToolsVolume.CONTAINER_BRIDGE_UID}:1000`,
    };
  };

  /** Connects directly to the local Docker engine (never through agent-facing DockerProxy). */
  const connectEngine = Effect.fn("ContainerRuntime.connectEngine")(function* () {
    const dockerEngineSetting =
      (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
    const discovery = yield* engine.discover(dockerEngineSetting);
    if (discovery.selected === null) {
      return yield* new ContainerEngineUnavailable({
        reason: "No local Docker engine was found. Start Docker to run container threads.",
      });
    }
    const connection = yield* engine.connect(discovery.selected).pipe(
      Effect.mapError(
        (err) =>
          new ContainerEngineUnavailable({
            reason: err.message,
          }),
      ),
    );
    if (connection.rootless) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "rootless-docker",
        reason:
          "This Docker engine runs in rootless mode, which cannot share project folders safely with Noli Containers.",
      });
    }
    if (connection.windowsContainers) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "windows-containers",
        reason: "Switch Docker to Linux containers to run Noli Container threads.",
      });
    }
    return { connection, identity: resolveIdentity() };
  });

  const writeCABundle = Effect.fn("ContainerRuntime.writeCABundle")(function* (
    threadId: ThreadId,
    caPem: string,
  ) {
    const caDir = paths.caDirFor(threadId);
    const caPemPath = NodePath.join(caDir, "ca.pem");
    const combinedPath = NodePath.join(caDir, "combined.crt");
    const combined = `${NodeTls.rootCertificates.join("\n")}\n${caPem.trim()}\n`;

    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.mkdir(caDir, { recursive: true, mode: 0o755 });
        await NodeFSP.rm(caPemPath, { force: true });
        await NodeFSP.writeFile(caPemPath, caPem, { mode: 0o444 });
        await NodeFSP.chmod(caPemPath, 0o444);
        await NodeFSP.rm(combinedPath, { force: true });
        await NodeFSP.writeFile(combinedPath, combined, { mode: 0o444 });
        await NodeFSP.chmod(combinedPath, 0o444);
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "writeCABundle",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
    return caDir;
  });

  // Ensures a named volume exists and initializes ownership/private gitdir once when freshly created.
  const ensureThreadVolumes = Effect.fnUntraced(function* (
    conn: DockerEngine.DockerConnection,
    input: {
      readonly threadId: ThreadId;
      readonly projectId: ProjectId;
      readonly image: string;
      readonly homeVolume: string;
      readonly gitdirVolume: string;
      readonly hostObjectsDir: string;
      readonly baseCommit: string;
      readonly identity: ContainerIdentityConfig;
    },
  ) {
    let needsInit = false;
    for (const [name, role] of [
      [input.homeVolume, "home"],
      [input.gitdirVolume, "gitdir"],
    ] as const) {
      const existing = yield* conn
        .send("inspectThreadVolume", "GET", `/volumes/${encodeURIComponent(name)}`)
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
      if (existing.status === 200) continue;
      needsInit = true;
      const created = yield* conn
        .send("createThreadVolume", "POST", "/volumes/create", {
          Name: name,
          Labels: {
            "noli.managed": "thread-volume",
            "noli.role": role,
            "noli.thread_id": input.threadId,
            "noli.project_id": input.projectId,
          },
        })
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
      if (created.status >= 300) {
        return yield* new ContainerOperationError({
          operation: "createThreadVolume",
          detail: `Docker returned HTTP ${created.status} creating volume ${name}.`,
        });
      }
    }

    if (!needsInit) return;

    // Fresh `volume-nocopy` named volumes start root:root 0755; one-shot init chowns to the
    // thread's non-root UID:GID (0700) and seeds `/noli/gitdir` pointing alternates at `/noli/git-objects`.
    const initScript = [
      "set -eu",
      "mkdir -p /noli/home/.claude /noli/gitdir/objects/info /noli/gitdir/refs/heads /noli/gitdir/refs/tags",
      "if [ ! -f /noli/gitdir/HEAD ]; then",
      '  printf "%s\\n" "$NOLI_BASE_COMMIT" > /noli/gitdir/HEAD',
      '  printf "/noli/git-objects\\n" > /noli/gitdir/objects/info/alternates',
      '  printf "[core]\\n\\trepositoryformatversion = 0\\n\\tfilemode = true\\n\\tbare = false\\n\\tworktree = /workspace\\n" > /noli/gitdir/config',
      "fi",
      'chown -R "$NOLI_UID:$NOLI_GID" /noli/home /noli/gitdir',
      "chmod 0700 /noli/home /noli/gitdir",
    ].join("\n");

    const initCreated = yield* conn
      .send("createVolumeInitContainer", "POST", "/containers/create", {
        Image: input.image,
        User: "0:0",
        Env: [
          `NOLI_UID=${input.identity.uid}`,
          `NOLI_GID=${input.identity.gid}`,
          `NOLI_BASE_COMMIT=${input.baseCommit}`,
        ],
        Entrypoint: ["/bin/sh", "-c", initScript],
        Labels: { "noli.managed": "volume-init", "noli.thread_id": input.threadId },
        HostConfig: {
          NetworkMode: "none",
          CapDrop: ["ALL"],
          CapAdd: ["CHOWN", "FOWNER", "DAC_OVERRIDE"],
          SecurityOpt: ["no-new-privileges:true"],
          ReadonlyRootfs: true,
          Mounts: [
            {
              Type: "volume",
              Source: input.homeVolume,
              Target: "/noli/home",
              VolumeOptions: { NoCopy: true },
            },
            {
              Type: "volume",
              Source: input.gitdirVolume,
              Target: "/noli/gitdir",
              VolumeOptions: { NoCopy: true },
            },
          ],
        },
      })
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));

    const initId =
      typeof record(initCreated.body).Id === "string"
        ? (record(initCreated.body).Id as string)
        : null;
    if (initCreated.status >= 300 || initId === null) {
      return yield* new ContainerOperationError({
        operation: "createVolumeInitContainer",
        detail: `Failed to initialize volumes (HTTP ${initCreated.status}).`,
      });
    }

    yield* Effect.ensuring(
      Effect.gen(function* () {
        const started = yield* conn
          .send("startVolumeInit", "POST", `/containers/${encodeURIComponent(initId)}/start`)
          .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
        if (started.status >= 300 && started.status !== 304) {
          return yield* new ContainerOperationError({
            operation: "startVolumeInit",
            detail: `Volume init container failed to start (HTTP ${started.status}).`,
          });
        }
        const waited = yield* conn
          .send("waitVolumeInit", "POST", `/containers/${encodeURIComponent(initId)}/wait`)
          .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
        const exitCode = record(waited.body).StatusCode;
        if (waited.status >= 300 || exitCode !== 0) {
          return yield* new ContainerOperationError({
            operation: "waitVolumeInit",
            detail: `Volume init exited with status ${String(exitCode ?? waited.status)}.`,
          });
        }
      }),
      conn
        .send("removeVolumeInit", "DELETE", `/containers/${encodeURIComponent(initId)}?force=true`)
        .pipe(Effect.ignore),
    );
  });

  const createAndStartContainer = Effect.fn("ContainerRuntime.createAndStartContainer")(function* (
    input: CreateThreadContainerInput,
  ) {
    const { connection, identity } = yield* connectEngine();
    const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);
    const homeVolume = homeVolumeName(input.threadId);
    const gitdirVolume = gitdirVolumeName(input.threadId);

    yield* ensureThreadVolumes(connection, {
      threadId: input.threadId,
      projectId: input.projectId,
      image: input.image,
      homeVolume,
      gitdirVolume,
      hostObjectsDir: input.hostObjectsDir,
      baseCommit: input.baseCommit,
      identity,
    });

    const caDir = yield* writeCABundle(input.threadId, input.caPem);
    const { passwdPath, groupPath } = yield* ContainerToolsVolume.ensureIdentityFiles(
      paths,
      input.threadId,
      identity.uid,
      identity.gid,
    );

    const containerName = `noli-thread-${ContainerPaths.containerThreadSlug(input.threadId)}-g${input.generation}`;
    const createResp = yield* connection
      .send(
        "createThreadContainer",
        "POST",
        `/containers/create?name=${encodeURIComponent(containerName)}`,
        {
          Image: input.image,
          User: "0:0",
          WorkingDir: "/workspace",
          Entrypoint: ["/noli/bin/noli-bridge", "init"],
          Labels: {
            "noli.managed": "thread-container",
            "noli.thread_id": input.threadId,
            "noli.project_id": input.projectId,
            "noli.generation": String(input.generation),
          },
          HostConfig: {
            NetworkMode: "none",
            CapDrop: ["ALL"],
            CapAdd: ["KILL"],
            SecurityOpt: ["no-new-privileges:true"],
            ReadonlyRootfs: true,
            PidsLimit: CONTAINER_PIDS_LIMIT,
            Memory: CONTAINER_MEMORY_BYTES,
            NanoCpus: CONTAINER_NANO_CPUS,
            Tmpfs: {
              "/tmp": "rw,nosuid,nodev,size=512m",
              "/run": "rw,nosuid,nodev,size=32m",
            },
            Mounts: [
              {
                Type: "bind",
                Source: input.worktreePath,
                Target: "/workspace",
                ReadOnly: false,
              },
              {
                // Noli-owned read-only pointer file outside the worktree prevents `/workspace/.git`
                // replacement attacks against host Git / IDEs (Council A1).
                Type: "bind",
                Source: input.hostGitPointerFile,
                Target: "/workspace/.git",
                ReadOnly: true,
              },
              {
                Type: "bind",
                Source: input.hostObjectsDir,
                Target: "/noli/git-objects",
                ReadOnly: true,
              },
              {
                Type: "bind",
                Source: caDir,
                Target: "/noli/ca",
                ReadOnly: true,
              },
              {
                Type: "bind",
                Source: passwdPath,
                Target: "/etc/passwd",
                ReadOnly: true,
              },
              {
                Type: "bind",
                Source: groupPath,
                Target: "/etc/group",
                ReadOnly: true,
              },
              {
                Type: "volume",
                Source: toolsVolume,
                Target: "/noli/bin",
                ReadOnly: true,
              },
              {
                Type: "volume",
                Source: homeVolume,
                Target: "/noli/home",
                ReadOnly: false,
                VolumeOptions: { NoCopy: true },
              },
              {
                Type: "volume",
                Source: gitdirVolume,
                Target: "/noli/gitdir",
                ReadOnly: false,
                VolumeOptions: { NoCopy: true },
              },
            ],
          },
        },
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));

    const containerId =
      typeof record(createResp.body).Id === "string"
        ? (record(createResp.body).Id as string)
        : null;
    if (createResp.status >= 300 || containerId === null) {
      const apiMessage =
        typeof record(createResp.body).message === "string"
          ? (record(createResp.body).message as string)
          : "unexpected response body";
      return yield* new ContainerOperationError({
        operation: "createThreadContainer",
        detail: `Docker returned HTTP ${createResp.status}: ${apiMessage}`,
      });
    }

    const startResp = yield* connection
      .send("startThreadContainer", "POST", `/containers/${encodeURIComponent(containerId)}/start`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (startResp.status >= 300 && startResp.status !== 304) {
      yield* connection
        .send(
          "cleanupFailedCreate",
          "DELETE",
          `/containers/${encodeURIComponent(containerId)}?force=true`,
        )
        .pipe(Effect.ignore);
      return yield* new ContainerOperationError({
        operation: "startThreadContainer",
        detail: `Failed to start thread container (HTTP ${startResp.status}).`,
      });
    }

    return {
      containerId,
      engineId: connection.info.id,
      dockerEndpoint: connection.endpoint.socketPath,
      toolsVolume,
      homeVolume,
      gitdirVolume,
      identity,
    } satisfies CreatedThreadContainer;
  });

  const startExistingContainer = Effect.fn("ContainerRuntime.startExistingContainer")(function* (
    containerId: string,
  ) {
    const { connection, identity } = yield* connectEngine();
    const startResp = yield* connection
      .send("startThreadContainer", "POST", `/containers/${encodeURIComponent(containerId)}/start`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (startResp.status === 404) {
      return yield* new ContainerOperationError({
        operation: "startExistingContainer",
        detail: "container_not_found",
      });
    }
    if (startResp.status >= 300 && startResp.status !== 304) {
      return yield* new ContainerOperationError({
        operation: "startExistingContainer",
        detail: `Failed to start container (HTTP ${startResp.status}).`,
      });
    }
    return { dockerEndpoint: connection.endpoint.socketPath, identity };
  });

  const stopContainer = Effect.fn("ContainerRuntime.stopContainer")(function* (
    containerId: string,
  ) {
    const connected = yield* connectEngine().pipe(Effect.orElseSucceed(() => null));
    if (connected === null) return;
    yield* connected.connection
      .send(
        "stopThreadContainer",
        "POST",
        `/containers/${encodeURIComponent(containerId)}/stop?t=5`,
      )
      .pipe(Effect.ignore);
  });

  const removeContainer = Effect.fn("ContainerRuntime.removeContainer")(function* (
    containerId: string,
  ) {
    const connected = yield* connectEngine().pipe(Effect.orElseSucceed(() => null));
    if (connected === null) return;
    yield* connected.connection
      .send(
        "removeThreadContainer",
        "DELETE",
        `/containers/${encodeURIComponent(containerId)}?force=true`,
      )
      .pipe(Effect.ignore);
  });

  const removeVolumes = Effect.fn("ContainerRuntime.removeVolumes")(function* (
    volumeNames: ReadonlyArray<string>,
  ) {
    const connected = yield* connectEngine().pipe(Effect.orElseSucceed(() => null));
    if (connected === null) return;
    for (const name of volumeNames) {
      yield* connected.connection
        .send("removeThreadVolume", "DELETE", `/volumes/${encodeURIComponent(name)}?force=true`)
        .pipe(Effect.ignore);
    }
  });

  return ContainerRuntime.of({
    connectEngine,
    writeCABundle,
    createAndStartContainer,
    startExistingContainer,
    stopContainer,
    removeContainer,
    removeVolumes,
  });
});

export const layer = Layer.effect(ContainerRuntime, make);

// oxlint-disable effecttsgo/node-builtin-import -- reads system CA roots, atomically writes CA bundles, and streams Docker image pulls.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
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

/** Official Ubuntu 24.04 glibc base image with git, git-upload-pack, curl, and ca-certificates. */
export const DEFAULT_CONTAINER_IMAGE = "buildpack-deps:noble-scm";
const CONTAINER_MEMORY_BYTES = 4 * 1024 * 1024 * 1024;
const CONTAINER_NANO_CPUS = 4_000_000_000;
const CONTAINER_PIDS_LIMIT = 512;
const IMAGE_PULL_TIMEOUT_MS = 5 * 60_000;

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};

export const homeVolumeName = (threadId: ThreadId): string =>
  `noli-home-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitdirVolumeName = (threadId: ThreadId): string =>
  `noli-gitdir-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitInspectContainerName = (threadId: ThreadId): string =>
  `noli-git-inspect-${ContainerPaths.containerThreadSlug(threadId)}`;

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

export type StartExistingContainerResult =
  | {
      readonly status: "started";
      readonly dockerEndpoint: string;
      readonly identity: ContainerIdentityConfig;
    }
  | { readonly status: "not_found" };

export interface CreateGitInspectContainerInput {
  readonly threadId: ThreadId;
  readonly image: string;
  readonly gitdirVolume: string;
  readonly hostObjectsDir: string;
}

export interface CreatedGitInspectContainer {
  readonly containerId: string;
  readonly dockerEndpoint: string;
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
    /**
     * Starts an ephemeral read-only container mounting ONLY `gitdirVolume:ro`, `hostObjectsDir:ro`,
     * and `toolsVolume:ro` (no worktree mount, never reusing a tainted thread container) so Delete
     * can safely count and import unimported commits even when a thread is archived, tainted, or
     * its worktree directory is gone.
     */
    readonly createAndStartGitInspectContainer: (
      input: CreateGitInspectContainerInput,
    ) => Effect.Effect<
      CreatedGitInspectContainer,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    /** Removes any leftover read-only git-inspect container left by a server crash during Delete. */
    readonly removeGitInspectOrphan: (
      threadId: ThreadId,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly startExistingContainer: (
      containerId: string,
    ) => Effect.Effect<
      StartExistingContainerResult,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly stopContainer: (
      containerId: string,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeContainer: (
      containerId: string,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeVolumes: (
      volumeNames: ReadonlyArray<string>,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
  }
>()("noli/containers/ContainerRuntime") {}

/** Streams `POST /images/create` NDJSON without hitting DockerEngine's short RPC timeout/size cap. */
const pullDockerImage = (
  conn: DockerEngine.DockerConnection,
  image: string,
): Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError> =>
  Effect.callback<void, ContainerEngineUnavailable | ContainerOperationError>((resume) => {
    let settled = false;
    const finish = (
      eff: Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>,
    ) => {
      if (settled) return;
      settled = true;
      resume(eff);
    };
    const path = `/images/create?fromImage=${encodeURIComponent(image)}`;
    const req = NodeHttp.request(
      {
        socketPath: conn.endpoint.socketPath,
        path,
        method: "POST",
        headers: { host: "docker", "content-length": 0 },
        timeout: IMAGE_PULL_TIMEOUT_MS,
      },
      (res) => {
        const status = res.statusCode ?? 0;
        let lineBuf = "";
        let streamError: string | null = null;
        const inspectLine = (line: string) => {
          const trimmed = line.trim();
          if (trimmed.length === 0) return;
          try {
            const parsed = record(JSON.parse(trimmed));
            const detail = record(parsed.errorDetail);
            const errMsg =
              typeof parsed.error === "string"
                ? parsed.error
                : typeof detail.message === "string"
                  ? detail.message
                  : null;
            if (errMsg !== null) streamError = errMsg;
          } catch {
            // Non-JSON progress line.
          }
        };
        res.on("data", (chunk: Buffer) => {
          lineBuf += chunk.toString("utf8");
          let nl = lineBuf.indexOf("\n");
          while (nl >= 0) {
            inspectLine(lineBuf.slice(0, nl));
            lineBuf = lineBuf.slice(nl + 1);
            nl = lineBuf.indexOf("\n");
          }
          if (lineBuf.length > 64 * 1024) lineBuf = lineBuf.slice(-4096);
        });
        res.once("error", (err) =>
          finish(
            Effect.fail(
              new ContainerOperationError({
                operation: "pullImage",
                detail: `Image pull stream failed for ${image}: ${err.message}`,
              }),
            ),
          ),
        );
        res.once("end", () => {
          if (lineBuf.length > 0) inspectLine(lineBuf);
          if (status >= 300 || streamError !== null) {
            finish(
              Effect.fail(
                new ContainerOperationError({
                  operation: "pullImage",
                  detail: `Failed to pull container image ${image} (HTTP ${status}): ${streamError ?? "unknown error"}`,
                }),
              ),
            );
            return;
          }
          finish(Effect.void);
        });
      },
    );
    req.once("timeout", () => {
      req.destroy();
      finish(
        Effect.fail(
          new ContainerOperationError({
            operation: "pullImage",
            detail: `Timed out pulling container image ${image}.`,
          }),
        ),
      );
    });
    req.once("error", (err) =>
      finish(
        Effect.fail(
          new ContainerEngineUnavailable({
            reason: `Docker image pull connection failed for ${image}: ${err.message}`,
          }),
        ),
      ),
    );
    req.end();
    return Effect.sync(() => req.destroy());
  });

const writeAtomicReadOnly = async (filePath: string, content: string): Promise<void> => {
  const tmpPath = `${filePath}.tmp.${process.pid}.${NodeCrypto.randomBytes(6).toString("hex")}`;
  await NodeFSP.writeFile(tmpPath, content, { mode: 0o444 });
  await NodeFSP.chmod(tmpPath, 0o444);
  try {
    await NodeFSP.rename(tmpPath, filePath);
  } catch {
    await NodeFSP.rm(filePath, { force: true }).catch(() => {});
    await NodeFSP.rename(tmpPath, filePath);
  }
};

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

    // No-op when the existing CA bundle already matches (common idempotent re-attach path).
    const alreadyMatches = yield* Effect.promise(async () => {
      try {
        const [existingPem, combinedStat] = await Promise.all([
          NodeFSP.readFile(caPemPath, "utf8"),
          NodeFSP.stat(combinedPath),
        ]);
        return existingPem === caPem && combinedStat.size > 0;
      } catch {
        return false;
      }
    });
    if (alreadyMatches) return caDir;

    const combined = `${NodeTls.rootCertificates.join("\n")}\n${caPem.trim()}\n`;
    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.mkdir(caDir, { recursive: true, mode: 0o755 });
        await writeAtomicReadOnly(caPemPath, caPem);
        await writeAtomicReadOnly(combinedPath, combined);
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "writeCABundle",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
    return caDir;
  });

  const ensureImage = Effect.fnUntraced(function* (
    conn: DockerEngine.DockerConnection,
    image: string,
  ) {
    const inspected = yield* conn
      .send("inspectImage", "GET", `/images/${encodeURIComponent(image)}/json`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (inspected.status === 200) return;
    if (inspected.status === 404) {
      yield* pullDockerImage(conn, image);
      return;
    }
    return yield* new ContainerOperationError({
      operation: "inspectImage",
      detail: `Docker returned HTTP ${inspected.status} inspecting image ${image}.`,
    });
  });

  // Ensures home + gitdir volumes exist and runs an idempotent init check keyed on
  // `/noli/gitdir/.noli-init-done` so an interrupted init is always retried and `/noli/gitdir/index`
  // is seeded via `git read-tree` before the first harness launches.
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
    for (const [name, role] of [
      [input.homeVolume, "home"],
      [input.gitdirVolume, "gitdir"],
    ] as const) {
      const existing = yield* conn
        .send("inspectThreadVolume", "GET", `/volumes/${encodeURIComponent(name)}`)
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
      if (existing.status === 200) continue;
      if (existing.status !== 404) {
        return yield* new ContainerOperationError({
          operation: "inspectThreadVolume",
          detail: `Docker returned HTTP ${existing.status} inspecting volume ${name}.`,
        });
      }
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

    // One-shot init: fast no-op when `.noli-init-done` already exists; otherwise initializes
    // `/noli/home` + `/noli/gitdir`, configures safe.directory + VirtioFS-friendly Git settings,
    // seeds `/noli/gitdir/index` via `git read-tree`, chowns without following symlinks, and
    // writes `.noli-init-done` last.
    const initScript = [
      "set -eu",
      "if [ -f /noli/gitdir/.noli-init-done ] && [ ! -L /noli/gitdir/.noli-init-done ] && [ -d /noli/home/.claude ]; then",
      "  exit 0",
      "fi",
      "mkdir -p /noli/home/.claude /noli/gitdir/objects/info /noli/gitdir/refs/heads /noli/gitdir/refs/tags",
      "if [ ! -e /noli/gitdir/HEAD ] && [ ! -L /noli/gitdir/HEAD ]; then",
      '  printf "%s\\n" "$NOLI_BASE_COMMIT" > /noli/gitdir/HEAD',
      "fi",
      "if [ ! -e /noli/gitdir/objects/info/alternates ] && [ ! -L /noli/gitdir/objects/info/alternates ]; then",
      '  printf "/noli/git-objects\\n" > /noli/gitdir/objects/info/alternates',
      "fi",
      "if [ ! -e /noli/gitdir/config ] && [ ! -L /noli/gitdir/config ]; then",
      '  printf "[core]\\n\\trepositoryformatversion = 0\\n\\tfilemode = true\\n\\tbare = false\\n\\tworktree = /workspace\\n\\tcheckStat = minimal\\n\\ttrustctime = false\\n\\tfsmonitor = false\\n" > /noli/gitdir/config',
      "fi",
      "if [ ! -e /noli/home/.gitconfig ] && [ ! -L /noli/home/.gitconfig ]; then",
      '  printf "[safe]\\n\\tdirectory = /workspace\\n" > /noli/home/.gitconfig',
      "fi",
      "if [ ! -e /noli/gitdir/index ] && [ ! -L /noli/gitdir/index ] && command -v git >/dev/null 2>&1; then",
      "  rm -f /noli/gitdir/index.lock",
      '  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git -c safe.directory=/noli/gitdir -c core.fsmonitor=false --git-dir=/noli/gitdir read-tree "$NOLI_BASE_COMMIT"',
      "fi",
      'chown -hR "$NOLI_UID:$NOLI_GID" /noli/home /noli/gitdir',
      "chmod 0700 /noli/home /noli/gitdir",
      "if [ ! -L /noli/gitdir/.noli-init-done ]; then",
      '  printf "v1\\n" > /noli/gitdir/.noli-init-done',
      '  chown -h "$NOLI_UID:$NOLI_GID" /noli/gitdir/.noli-init-done',
      "fi",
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
              Type: "bind",
              Source: input.hostObjectsDir,
              Target: "/noli/git-objects",
              ReadOnly: true,
            },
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

  const removeConflictingOrphan = Effect.fnUntraced(
    function* (
      conn: DockerEngine.DockerConnection,
      containerName: string,
      threadId: ThreadId,
      expectedManaged: "thread-container" | "git-inspect",
    ) {
      const inspected = yield* conn.send(
        "inspectOrphanContainer",
        "GET",
        `/containers/${encodeURIComponent(containerName)}/json`,
      );
      if (inspected.status === 404) return true;
      if (inspected.status !== 200) return false;
      const labels = record(record(record(inspected.body).Config).Labels);
      if (labels["noli.managed"] !== expectedManaged || labels["noli.thread_id"] !== threadId) {
        return false;
      }
      const deleted = yield* conn.send(
        "removeOrphanContainer",
        "DELETE",
        `/containers/${encodeURIComponent(containerName)}?force=true`,
      );
      return deleted.status < 300 || deleted.status === 404;
    },
    Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })),
  );

  const createAndStartContainer = Effect.fn("ContainerRuntime.createAndStartContainer")(function* (
    input: CreateThreadContainerInput,
  ) {
    const { connection, identity } = yield* connectEngine();
    yield* ensureImage(connection, input.image);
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
    const createBody = {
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
    };

    const sendCreate = () =>
      connection
        .send(
          "createThreadContainer",
          "POST",
          `/containers/create?name=${encodeURIComponent(containerName)}`,
          createBody,
        )
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));

    let createResp = yield* sendCreate();
    if (createResp.status === 409) {
      const cleaned = yield* removeConflictingOrphan(
        connection,
        containerName,
        input.threadId,
        "thread-container",
      );
      if (cleaned) {
        createResp = yield* sendCreate();
      }
    }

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

  const createAndStartGitInspectContainer = Effect.fn(
    "ContainerRuntime.createAndStartGitInspectContainer",
  )(function* (input: CreateGitInspectContainerInput) {
    const { connection, identity } = yield* connectEngine();
    yield* ensureImage(connection, input.image);
    const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);
    const { passwdPath, groupPath } = yield* ContainerToolsVolume.ensureIdentityFiles(
      paths,
      input.threadId,
      identity.uid,
      identity.gid,
    );

    const inspectName = gitInspectContainerName(input.threadId);
    // Clean up any leftover inspect container from a previous crashed Delete before creating a new one.
    yield* removeConflictingOrphan(connection, inspectName, input.threadId, "git-inspect");

    const createResp = yield* connection
      .send(
        "createGitInspectContainer",
        "POST",
        `/containers/create?name=${encodeURIComponent(inspectName)}`,
        {
          Image: input.image,
          User: "0:0",
          WorkingDir: "/tmp",
          Entrypoint: ["/noli/bin/noli-bridge", "init"],
          Labels: {
            "noli.managed": "git-inspect",
            "noli.thread_id": input.threadId,
          },
          HostConfig: {
            NetworkMode: "none",
            CapDrop: ["ALL"],
            CapAdd: ["KILL"],
            SecurityOpt: ["no-new-privileges:true"],
            ReadonlyRootfs: true,
            PidsLimit: 128,
            Memory: 512 * 1024 * 1024,
            Tmpfs: { "/tmp": "rw,nosuid,nodev,size=64m" },
            Mounts: [
              {
                Type: "bind",
                Source: input.hostObjectsDir,
                Target: "/noli/git-objects",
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
                Source: input.gitdirVolume,
                Target: "/noli/gitdir",
                ReadOnly: true,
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
      return yield* new ContainerOperationError({
        operation: "createGitInspectContainer",
        detail: `Docker returned HTTP ${createResp.status} creating read-only git-inspect container.`,
      });
    }

    const startResp = yield* connection
      .send(
        "startGitInspectContainer",
        "POST",
        `/containers/${encodeURIComponent(containerId)}/start`,
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (startResp.status >= 300 && startResp.status !== 304) {
      yield* connection
        .send(
          "cleanupFailedGitInspect",
          "DELETE",
          `/containers/${encodeURIComponent(containerId)}?force=true`,
        )
        .pipe(Effect.ignore);
      return yield* new ContainerOperationError({
        operation: "startGitInspectContainer",
        detail: `Failed to start git-inspect container (HTTP ${startResp.status}).`,
      });
    }

    return {
      containerId,
      dockerEndpoint: connection.endpoint.socketPath,
      identity,
    } satisfies CreatedGitInspectContainer;
  });

  const removeGitInspectOrphan = Effect.fn("ContainerRuntime.removeGitInspectOrphan")(function* (
    threadId: ThreadId,
  ) {
    const { connection } = yield* connectEngine();
    const ok = yield* removeConflictingOrphan(
      connection,
      gitInspectContainerName(threadId),
      threadId,
      "git-inspect",
    );
    if (!ok) {
      return yield* new ContainerOperationError({
        operation: "removeGitInspectOrphan",
        detail: `Could not remove leftover git-inspect container for thread ${threadId}.`,
      });
    }
  });

  const startExistingContainer = Effect.fn("ContainerRuntime.startExistingContainer")(function* (
    containerId: string,
  ): Effect.fn.Return<
    StartExistingContainerResult,
    ContainerEngineUnavailable | ContainerOperationError
  > {
    const { connection, identity } = yield* connectEngine();
    const startResp = yield* connection
      .send("startThreadContainer", "POST", `/containers/${encodeURIComponent(containerId)}/start`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (startResp.status === 404) {
      return { status: "not_found" };
    }
    if (startResp.status >= 300 && startResp.status !== 304) {
      return yield* new ContainerOperationError({
        operation: "startExistingContainer",
        detail: `Failed to start container (HTTP ${startResp.status}).`,
      });
    }
    return { status: "started", dockerEndpoint: connection.endpoint.socketPath, identity };
  });

  const stopContainer = Effect.fn("ContainerRuntime.stopContainer")(function* (
    containerId: string,
  ) {
    const { connection } = yield* connectEngine();
    const resp = yield* connection
      .send(
        "stopThreadContainer",
        "POST",
        `/containers/${encodeURIComponent(containerId)}/stop?t=5`,
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (resp.status >= 300 && resp.status !== 304 && resp.status !== 404) {
      return yield* new ContainerOperationError({
        operation: "stopContainer",
        detail: `Docker returned HTTP ${resp.status} stopping container ${containerId}.`,
      });
    }
  });

  const removeContainer = Effect.fn("ContainerRuntime.removeContainer")(function* (
    containerId: string,
  ) {
    const { connection } = yield* connectEngine();
    const resp = yield* connection
      .send(
        "removeThreadContainer",
        "DELETE",
        `/containers/${encodeURIComponent(containerId)}?force=true`,
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (resp.status >= 300 && resp.status !== 404) {
      return yield* new ContainerOperationError({
        operation: "removeContainer",
        detail: `Docker returned HTTP ${resp.status} removing container ${containerId}.`,
      });
    }
  });

  const removeVolumes = Effect.fn("ContainerRuntime.removeVolumes")(function* (
    volumeNames: ReadonlyArray<string>,
  ) {
    if (volumeNames.length === 0) return;
    const { connection } = yield* connectEngine();
    for (const name of volumeNames) {
      const resp = yield* connection
        .send("removeThreadVolume", "DELETE", `/volumes/${encodeURIComponent(name)}?force=true`)
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
      if (resp.status >= 300 && resp.status !== 404) {
        return yield* new ContainerOperationError({
          operation: "removeVolumes",
          detail: `Docker returned HTTP ${resp.status} removing volume ${name}.`,
        });
      }
    }
  });

  return ContainerRuntime.of({
    connectEngine,
    writeCABundle,
    createAndStartContainer,
    createAndStartGitInspectContainer,
    removeGitInspectOrphan,
    startExistingContainer,
    stopContainer,
    removeContainer,
    removeVolumes,
  });
});

export const layer = Layer.effect(ContainerRuntime, make);

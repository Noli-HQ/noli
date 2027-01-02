// oxlint-disable effecttsgo/node-builtin-import -- reads system CA roots, atomically writes CA bundles, resolves shared-folder realpaths, and streams Docker image pulls.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodePath from "node:path";
import * as NodeTls from "node:tls";

import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  DEFAULT_CONTAINER_LIMITS,
  type ContainerEngineIssueKind,
  type ContainerEngineStatus,
  type ContainerGrantMode,
  type ContainerLimits,
} from "@noli/contracts/containers";
import type { DockerEngineProduct } from "@noli/contracts/docker";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ServerConfig from "../config.ts";
import * as DockerEngine from "../docker/DockerEngine.ts";
import * as DockerPolicy from "../docker/DockerPolicy.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import { currentConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import { isInsideConfinedWorktree } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";

/** Official Ubuntu 24.04 glibc base image with git, git-upload-pack, curl, and ca-certificates. */
export const DEFAULT_CONTAINER_IMAGE = "buildpack-deps:noble-scm";
const BYTES_PER_GIB = 1024 * 1024 * 1024;
const NANO_CPUS_PER_CORE = 1_000_000_000;
const IMAGE_PULL_TIMEOUT_MS = 5 * 60_000;

const CREDENTIAL_HOME_RELATIVE_PATHS = [
  ".ssh",
  ".aws",
  ".gnupg",
  ".kube",
  ".docker",
  ".claude",
  ".codex",
  ".config/gh",
  ".config/glab",
  ".config/gcloud",
  ".azure",
  ".netrc",
  ".npmrc",
] as const;

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};

export const homeVolumeName = (threadId: ThreadId): string =>
  `noli-home-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitdirVolumeName = (threadId: ThreadId): string =>
  `noli-gitdir-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitInspectContainerName = (threadId: ThreadId): string =>
  `noli-git-inspect-${ContainerPaths.containerThreadSlug(threadId)}`;

export const threadContainerName = (threadId: ThreadId, generation: number): string =>
  `noli-thread-${ContainerPaths.containerThreadSlug(threadId)}-g${generation}`;

export interface ContainerIdentityConfig {
  readonly uid: number;
  readonly gid: number;
  readonly harnessUser: string;
  readonly bridgeUser: string;
}

export interface ContainerSharedFolderMount {
  readonly path: string;
  readonly mode: ContainerGrantMode;
}

export interface ValidatedSharedFolderMount {
  readonly source: string;
  readonly target: string;
  readonly mode: ContainerGrantMode;
}

export interface CreateThreadContainerInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly generation: number;
  readonly image: string;
  readonly worktreePath: string;
  readonly projectRootPath?: string | undefined;
  readonly expectedEngineId?: string | null | undefined;
  readonly hostGitPointerFile: string;
  readonly hostObjectsDir: string;
  readonly baseCommit: string;
  readonly caPem: string;
  readonly limits?: ContainerLimits | undefined;
  readonly sharedFolders?: ReadonlyArray<ContainerSharedFolderMount> | undefined;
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
  readonly expectedEngineId?: string | null | undefined;
}

export interface CreatedGitInspectContainer {
  readonly containerId: string;
  readonly dockerEndpoint: string;
  readonly identity: ContainerIdentityConfig;
}

export interface ContainerInspectMetadata {
  readonly startedAt: string | null;
  readonly imageDigest: string | null;
}

const normalizeComparePath = (value: string, caseInsensitive: boolean): string => {
  const resolved = NodePath.resolve(value).replace(/\/+$/, "") || "/";
  return caseInsensitive ? resolved.toLowerCase() : resolved;
};

const pathsOverlap = (a: string, b: string, caseInsensitive: boolean): boolean => {
  const left = normalizeComparePath(a, caseInsensitive);
  const right = normalizeComparePath(b, caseInsensitive);
  if (left === right) return true;
  const leftPrefix = left === "/" ? "/" : `${left}${NodePath.sep}`;
  const rightPrefix = right === "/" ? "/" : `${right}${NodePath.sep}`;
  return right.startsWith(leftPrefix) || left.startsWith(rightPrefix);
};

export const sharedFolderPathsEqual = (
  a: string,
  b: string,
  platform: NodeJS.Platform,
): boolean => {
  const caseInsensitive = platform === "darwin" || platform === "win32";
  return normalizeComparePath(a, caseInsensitive) === normalizeComparePath(b, caseInsensitive);
};

export const sharedFolderPathsOverlap = (
  a: string,
  b: string,
  platform: NodeJS.Platform,
): boolean => pathsOverlap(a, b, platform === "darwin" || platform === "win32");

export const resolveSharedFolderRealPath = (raw: string): Effect.Effect<string> =>
  Effect.promise(async () => {
    const abs = NodePath.resolve(raw);
    try {
      return await NodeFSP.realpath(abs);
    } catch {
      return abs;
    }
  });

const mountSlugForFolder = (resolvedPath: string): string => {
  const base = NodePath.basename(resolvedPath)
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 24);
  const digest = NodeCrypto.createHash("sha256").update(resolvedPath).digest("hex").slice(0, 10);
  return base.length > 0 ? `${base}-${digest}` : `mount-${digest}`;
};

/**
 * Validates shared folder rules before bind-mounting into a thread container:
 * refuses broad roots, engine sockets, Noli state/base directories, credential folders,
 * project/worktree overlaps, and any overlapping pair of grants.
 */
export const validateSharedFoldersForContainer = Effect.fn(
  "ContainerRuntime.validateSharedFoldersForContainer",
)(function* (input: {
  readonly folders: ReadonlyArray<ContainerSharedFolderMount>;
  readonly platform: NodeJS.Platform;
  readonly homeDir: string;
  readonly stateDir: string;
  readonly baseDir: string;
  readonly engineSockets: ReadonlySet<string>;
  readonly projectRootPath?: string | undefined;
  readonly worktreePath?: string | undefined;
  readonly additionalProjectRoots?: ReadonlyArray<string> | undefined;
  readonly confinedWorktreeRoots?: ReadonlyArray<string> | undefined;
}): Effect.fn.Return<ReadonlyArray<ValidatedSharedFolderMount>, ContainerOperationError> {
  if (input.folders.length === 0) return [];
  const caseInsensitive = input.platform === "darwin" || input.platform === "win32";
  const resolveReal = async (raw: string): Promise<string> => {
    const abs = NodePath.resolve(raw);
    try {
      return await NodeFSP.realpath(abs);
    } catch {
      return abs;
    }
  };
  const homeReal = yield* Effect.promise(() => resolveReal(input.homeDir));
  const homes = new Set([NodePath.resolve(input.homeDir), homeReal]);
  const stateReal = yield* Effect.promise(() => resolveReal(input.stateDir));
  const baseReal = yield* Effect.promise(() => resolveReal(input.baseDir));
  const normalizedEngineSockets = new Set<string>();
  for (const sock of input.engineSockets) {
    normalizedEngineSockets.add(sock);
    if (caseInsensitive) normalizedEngineSockets.add(sock.toLowerCase());
  }
  const blockedOverlapRoots: Array<{ readonly label: string; readonly path: string }> = [
    { label: "Noli state directory", path: stateReal },
    { label: "Noli base directory", path: baseReal },
    ...CREDENTIAL_HOME_RELATIVE_PATHS.map((rel) => ({
      label: `credential path (${rel})`,
      path: NodePath.join(homeReal, rel),
    })),
  ];
  if (input.projectRootPath) {
    const projectReal = yield* Effect.promise(() => resolveReal(input.projectRootPath!));
    blockedOverlapRoots.push({ label: "project root", path: projectReal });
  }
  if (input.worktreePath) {
    const worktreeReal = yield* Effect.promise(() => resolveReal(input.worktreePath!));
    blockedOverlapRoots.push({ label: "thread worktree", path: worktreeReal });
  }
  for (const extraRoot of input.additionalProjectRoots ?? []) {
    if (!extraRoot) continue;
    const extraReal = yield* Effect.promise(() => resolveReal(extraRoot));
    blockedOverlapRoots.push({ label: "registered project root", path: extraReal });
  }

  const validated: Array<ValidatedSharedFolderMount> = [];
  for (const folder of input.folders) {
    const raw = folder.path.trim();
    if (!NodePath.isAbsolute(raw)) {
      return yield* new ContainerOperationError({
        operation: "validateSharedFolder",
        detail: `Shared folder must be an absolute path: ${raw}`,
      });
    }
    const statAndReal = yield* Effect.tryPromise({
      try: async () => {
        const real = await NodeFSP.realpath(raw);
        const st = await NodeFSP.stat(real);
        return { real, isDirectory: st.isDirectory() };
      },
      catch: () =>
        new ContainerOperationError({
          operation: "validateSharedFolder",
          detail: `Shared folder does not exist or is unreadable: ${raw}`,
        }),
    });
    if (!statAndReal.isDirectory) {
      return yield* new ContainerOperationError({
        operation: "validateSharedFolder",
        detail: `Shared folder must be a directory: ${raw}`,
      });
    }
    const resolved = statAndReal.real;
    if (
      DockerPolicy.isBroadRoot(resolved, homes) ||
      (pathsOverlap(resolved, homeReal, caseInsensitive) &&
        normalizeComparePath(homeReal, caseInsensitive).startsWith(
          `${normalizeComparePath(resolved, caseInsensitive)}${NodePath.sep}`,
        ))
    ) {
      return yield* new ContainerOperationError({
        operation: "validateSharedFolder",
        detail: `Shared folder ${raw} is too broad and cannot be mounted into a container.`,
      });
    }
    if (
      DockerPolicy.isEngineSocket(
        normalizedEngineSockets,
        caseInsensitive ? raw.toLowerCase() : raw,
        caseInsensitive ? resolved.toLowerCase() : resolved,
      )
    ) {
      return yield* new ContainerOperationError({
        operation: "validateSharedFolder",
        detail: `Shared folder ${raw} exposes a Docker engine socket and is refused.`,
      });
    }
    // Bidirectional confined-worktree overlap check: refuses both paths inside a confined
    // worktree AND parent directories containing another thread's confined worktree.
    const confinedRoots = input.confinedWorktreeRoots ?? [...currentConfinedWorktreeRoots()];
    if (
      isInsideConfinedWorktree(resolved) ||
      confinedRoots.some(
        (root) =>
          pathsOverlap(resolved, root, caseInsensitive) || pathsOverlap(raw, root, caseInsensitive),
      )
    ) {
      return yield* new ContainerOperationError({
        operation: "validateSharedFolder",
        detail: `Shared folder ${raw} overlaps a confined container worktree and is refused.`,
      });
    }
    for (const forbidden of blockedOverlapRoots) {
      if (pathsOverlap(resolved, forbidden.path, caseInsensitive)) {
        return yield* new ContainerOperationError({
          operation: "validateSharedFolder",
          detail: `Shared folder ${raw} overlaps ${forbidden.label} and is refused.`,
        });
      }
    }
    for (const existing of validated) {
      if (pathsOverlap(resolved, existing.source, caseInsensitive)) {
        return yield* new ContainerOperationError({
          operation: "validateSharedFolder",
          detail: `Shared folder ${raw} overlaps existing shared folder ${existing.source}.`,
        });
      }
    }
    validated.push({
      source: resolved,
      target: `/noli/mounts/${mountSlugForFolder(resolved)}`,
      mode: folder.mode,
    });
  }
  return validated;
});

export const canLaunchDockerEngineProduct = (
  platform: NodeJS.Platform,
  product: DockerEngineProduct | null,
  issue: ContainerEngineIssueKind,
): boolean => {
  if (issue !== "docker_stopped") return false;
  if (product === "desktop") return platform === "darwin" || platform === "win32";
  if (product === "orbstack") return platform === "darwin";
  return false;
};

export class ContainerRuntime extends Context.Service<
  ContainerRuntime,
  {
    readonly connectEngine: (
      expectedEngineId?: string | null,
    ) => Effect.Effect<ConnectedContainerEngine, ContainerEngineUnavailable>;
    readonly probeEngineStatus: (retainedDeletes?: number) => Effect.Effect<ContainerEngineStatus>;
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
      expectedEngineId?: string | null,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly startExistingContainer: (
      containerId: string,
      expectedEngineId?: string | null,
    ) => Effect.Effect<
      StartExistingContainerResult,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly stopContainer: (
      containerId: string,
      expectedEngineId?: string | null,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeContainer: (
      containerId: string,
      expectedEngineId?: string | null,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeVolumes: (
      volumeNames: ReadonlyArray<string>,
      expectedEngineId?: string | null,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    /** Confirms a container is absent on its owning Docker engine before worktree removal (F5). */
    readonly verifyContainerAbsent: (
      containerId: string,
      expectedEngineId?: string | null,
    ) => Effect.Effect<boolean, ContainerEngineUnavailable>;
    readonly inspectContainerMetadata: (
      containerId: string,
      expectedEngineId?: string | null,
    ) => Effect.Effect<ContainerInspectMetadata>;
    /** Validates shared folder mounts against broad roots, sockets, credentials, projects, and confined worktrees. */
    readonly validateSharedFolders: (input: {
      readonly folders: ReadonlyArray<ContainerSharedFolderMount>;
      readonly projectRootPath?: string | undefined;
      readonly worktreePath?: string | undefined;
      readonly endpointSocket?: string | null | undefined;
    }) => Effect.Effect<ReadonlyArray<ValidatedSharedFolderMount>, ContainerOperationError>;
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
  const homeDir = yield* HostProcess.HomeDirectory;
  const hostEnv = yield* Effect.serviceOption(HostProcess.Environment);
  const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const containerStore = yield* Effect.serviceOption(ContainerStore.ContainerStore);
  const projectStore = yield* Effect.serviceOption(ProjectStore.ProjectStoreV2);
  const environmentIdentity = yield* Effect.serviceOption(
    ServerEnvironment.ServerEnvironmentIdentity,
  );
  const environmentId = Option.isSome(environmentIdentity)
    ? yield* environmentIdentity.value.getEnvironmentId.pipe(Effect.orElseSucceed(() => null))
    : null;

  // F7: runtime containers & volumes carry codes.noli.owner=runtime and codes.noli.runtime-thread,
  // NEVER codes.noli.thread (which DockerProxy uses to attribute agent resources/events).
  const runtimeLabels = (
    managed: string,
    threadId: ThreadId,
    extra?: Readonly<Record<string, string>>,
  ): Record<string, string> => ({
    "noli.managed": managed,
    "codes.noli.owner": "runtime",
    "codes.noli.runtime-thread": threadId,
    "noli.thread_id": threadId,
    ...(environmentId === null ? {} : { "codes.noli.environment": environmentId }),
    ...extra,
  });

  const recordRuntimeResource = Effect.fnUntraced(function* (
    row: Omit<ContainerStore.ContainerRuntimeResourceRow, "createdAt">,
  ) {
    if (Option.isNone(containerStore)) return;
    yield* containerStore.value.registerRuntimeResource({
      ...row,
      createdAt: DateTime.formatIso(yield* DateTime.now),
    });
  });

  const updateRuntimeResourceId = Effect.fnUntraced(function* (input: {
    readonly engineId: string;
    readonly kind: ContainerStore.ContainerRuntimeResourceKind;
    readonly name: string;
    readonly dockerId: string;
  }) {
    if (Option.isNone(containerStore)) return;
    yield* containerStore.value.setRuntimeResourceDockerId(input);
  });

  const forgetRuntimeResource = Effect.fnUntraced(function* (input: {
    readonly engineId: string;
    readonly kind: ContainerStore.ContainerRuntimeResourceKind;
    readonly name: string;
  }) {
    if (Option.isNone(containerStore)) return;
    yield* containerStore.value.removeRuntimeResource(input);
  });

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
  const connectEngine = Effect.fn("ContainerRuntime.connectEngine")(function* (
    expectedEngineId?: string | null,
  ) {
    const dockerEngineSetting =
      (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
    const discovery = yield* engine.discover(dockerEngineSetting);
    if (discovery.selected === null) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_missing",
        reason: "No local Docker engine was found. Start Docker to run container threads.",
      });
    }
    const connection = yield* engine.connect(discovery.selected).pipe(
      Effect.mapError(
        (err) =>
          new ContainerEngineUnavailable({
            engineKind: "docker_stopped",
            reason: err.message,
          }),
      ),
    );
    if (connection.rootless) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "rootless_docker",
        reason:
          "This Docker engine runs in rootless mode, which cannot share project folders safely with Noli Containers.",
      });
    }
    if (connection.windowsContainers) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "windows_containers",
        reason: "Switch Docker to Linux containers to run Noli Container threads.",
      });
    }
    if (
      expectedEngineId !== undefined &&
      expectedEngineId !== null &&
      expectedEngineId.length > 0 &&
      connection.info.id !== expectedEngineId
    ) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_stopped",
        reason: `Connected Docker engine ${connection.info.id} does not match container's owning engine ${expectedEngineId}.`,
      });
    }
    return { connection, identity: resolveIdentity() };
  });

  const probeEngineStatus = Effect.fn("ContainerRuntime.probeEngineStatus")(function* (
    retainedDeletes = 0,
  ): Effect.fn.Return<ContainerEngineStatus> {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const dockerEngineSetting =
      (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
    const discovery = yield* engine
      .discover(dockerEngineSetting)
      .pipe(Effect.orElseSucceed(() => ({ selected: null, candidates: [] })));
    if (discovery.selected === null) {
      return {
        status: "docker_missing",
        product: null,
        endpoint: null,
        canLaunchEngine: false,
        detail: "No local Docker engine was found.",
        retainedDeletes,
        checkedAt,
      };
    }
    const connected = yield* engine.connect(discovery.selected).pipe(
      Effect.map((connection) => ({ ok: true as const, connection })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, message: err.message })),
    );
    if (!connected.ok) {
      const product: DockerEngineProduct | null =
        platform === "darwin" && discovery.selected.socketPath.includes(".orbstack")
          ? "orbstack"
          : platform === "darwin" || platform === "win32"
            ? "desktop"
            : null;
      return {
        status: "docker_stopped",
        product,
        endpoint: discovery.selected.socketPath,
        canLaunchEngine: canLaunchDockerEngineProduct(platform, product, "docker_stopped"),
        detail: connected.message,
        retainedDeletes,
        checkedAt,
      };
    }
    const conn = connected.connection;
    if (conn.rootless) {
      return {
        status: "rootless_docker",
        product: conn.info.product,
        endpoint: conn.endpoint.socketPath,
        canLaunchEngine: false,
        detail: "Rootless Docker engines cannot safely share project folders.",
        retainedDeletes,
        checkedAt,
      };
    }
    if (conn.windowsContainers) {
      return {
        status: "windows_containers",
        product: conn.info.product,
        endpoint: conn.endpoint.socketPath,
        canLaunchEngine: false,
        detail: "Switch Docker to Linux containers to run Noli Container threads.",
        retainedDeletes,
        checkedAt,
      };
    }
    return {
      status: "ready",
      product: conn.info.product,
      endpoint: conn.endpoint.socketPath,
      retainedDeletes,
      checkedAt,
    };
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
      yield* recordRuntimeResource({
        engineId: conn.info.id,
        kind: "volume",
        name,
        role: `thread-${role}-volume`,
        threadId: input.threadId,
        dockerId: name,
      });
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
          Labels: runtimeLabels("thread-volume", input.threadId, {
            "noli.role": role,
            "noli.project_id": input.projectId,
          }),
        })
        .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
      if (created.status >= 300) {
        return yield* new ContainerOperationError({
          operation: "createThreadVolume",
          detail: `Docker returned HTTP ${created.status} creating volume ${name}.`,
        });
      }
    }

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

    const initName = `noli-volume-init-${ContainerPaths.containerThreadSlug(input.threadId)}-${NodeCrypto.randomBytes(4).toString("hex")}`;
    yield* recordRuntimeResource({
      engineId: conn.info.id,
      kind: "container",
      name: initName,
      role: "volume-init",
      threadId: input.threadId,
      dockerId: null,
    });

    const initCreated = yield* conn
      .send(
        "createVolumeInitContainer",
        "POST",
        `/containers/create?name=${encodeURIComponent(initName)}`,
        {
          Image: input.image,
          User: "0:0",
          Env: [
            `NOLI_UID=${input.identity.uid}`,
            `NOLI_GID=${input.identity.gid}`,
            `NOLI_BASE_COMMIT=${input.baseCommit}`,
          ],
          Entrypoint: ["/bin/sh", "-c", initScript],
          Labels: runtimeLabels("volume-init", input.threadId),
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
        },
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));

    const initId =
      typeof record(initCreated.body).Id === "string"
        ? (record(initCreated.body).Id as string)
        : null;
    if (initCreated.status >= 300 || initId === null) {
      yield* forgetRuntimeResource({ engineId: conn.info.id, kind: "container", name: initName });
      return yield* new ContainerOperationError({
        operation: "createVolumeInitContainer",
        detail: `Failed to initialize volumes (HTTP ${initCreated.status}).`,
      });
    }
    yield* updateRuntimeResourceId({
      engineId: conn.info.id,
      kind: "container",
      name: initName,
      dockerId: initId,
    });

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
        .pipe(
          Effect.ignore,
          Effect.andThen(
            forgetRuntimeResource({
              engineId: conn.info.id,
              kind: "container",
              name: initName,
            }).pipe(Effect.ignore),
          ),
        ),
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
      const labelThread = labels["codes.noli.runtime-thread"] ?? labels["noli.thread_id"];
      if (labels["noli.managed"] !== expectedManaged || labelThread !== threadId) {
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

  const validateSharedFolders = Effect.fn("ContainerRuntime.validateSharedFolders")(
    function* (input: {
      readonly folders: ReadonlyArray<ContainerSharedFolderMount>;
      readonly projectRootPath?: string | undefined;
      readonly worktreePath?: string | undefined;
      readonly endpointSocket?: string | null | undefined;
    }): Effect.fn.Return<ReadonlyArray<ValidatedSharedFolderMount>, ContainerOperationError> {
      if (input.folders.length === 0) return [];
      const stateDir = Option.isSome(serverConfig) ? serverConfig.value.stateDir : paths.stateDir;
      const baseDir = Option.isSome(serverConfig) ? serverConfig.value.baseDir : paths.stateDir;
      const dockerEngineSetting =
        (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
      const discovered = yield* engine
        .discover(dockerEngineSetting)
        .pipe(Effect.orElseSucceed(() => ({ selected: null, candidates: [] })));
      const endpointSocket = input.endpointSocket ?? discovered.selected?.socketPath ?? null;
      const runtimeDirs = [
        Option.isSome(hostEnv) ? hostEnv.value.XDG_RUNTIME_DIR : undefined,
        DockerPolicy.runUserRuntimeDir(endpointSocket),
        ...discovered.candidates.map((candidate) =>
          DockerPolicy.runUserRuntimeDir(candidate.socketPath),
        ),
      ].filter((dir): dir is string => dir != null && dir.length > 0);
      const engineSockets = new Set(
        DockerPolicy.dockerEngineSocketPaths({
          home: homeDir,
          endpointSocket,
          discovered: discovered.candidates.map((candidate) => candidate.socketPath),
          runtimeDirs,
        }),
      );
      // Fail CLOSED when registered project roots cannot be enumerated so a project repository
      // can never be mounted into a container due to a store read failure.
      if (Option.isNone(projectStore)) {
        return yield* new ContainerOperationError({
          operation: "validateSharedFolder",
          detail: "ProjectStoreV2 is unavailable to validate shared folder overlap.",
        });
      }
      const registeredProjects = yield* projectStore.value.list().pipe(
        Effect.mapError(
          (err) =>
            new ContainerOperationError({
              operation: "validateSharedFolder",
              detail: `Could not enumerate registered project roots to validate shared folder mounts: ${String(err)}`,
            }),
        ),
      );
      return yield* validateSharedFoldersForContainer({
        folders: input.folders,
        platform,
        homeDir,
        stateDir,
        baseDir,
        engineSockets,
        projectRootPath: input.projectRootPath,
        worktreePath: input.worktreePath,
        additionalProjectRoots: registeredProjects.map((project) => project.workspaceRoot),
      });
    },
  );

  const createAndStartContainer = Effect.fn("ContainerRuntime.createAndStartContainer")(function* (
    input: CreateThreadContainerInput,
  ) {
    const { connection, identity } = yield* connectEngine(input.expectedEngineId);
    const effectiveLimits = input.limits ?? DEFAULT_CONTAINER_LIMITS;
    const validatedFolders = yield* validateSharedFolders({
      folders: input.sharedFolders ?? [],
      projectRootPath: input.projectRootPath,
      worktreePath: input.worktreePath,
      endpointSocket: connection.endpoint.socketPath,
    });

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

    const containerName = threadContainerName(input.threadId, input.generation);
    yield* recordRuntimeResource({
      engineId: connection.info.id,
      kind: "container",
      name: containerName,
      role: "thread-container",
      threadId: input.threadId,
      dockerId: null,
    });

    const createBody = {
      Image: input.image,
      User: "0:0",
      WorkingDir: "/workspace",
      Entrypoint: ["/noli/bin/noli-bridge", "init"],
      Labels: runtimeLabels("thread-container", input.threadId, {
        "noli.project_id": input.projectId,
        "noli.generation": String(input.generation),
      }),
      HostConfig: {
        NetworkMode: "none",
        CapDrop: ["ALL"],
        CapAdd: ["KILL"],
        SecurityOpt: ["no-new-privileges:true"],
        ReadonlyRootfs: true,
        PidsLimit: effectiveLimits.pidsLimit,
        Memory: effectiveLimits.memoryGb * BYTES_PER_GIB,
        NanoCpus: effectiveLimits.cpuCores * NANO_CPUS_PER_CORE,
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
          ...validatedFolders.map((folder) => ({
            Type: "bind",
            Source: folder.source,
            Target: folder.target,
            ReadOnly: folder.mode === "ro",
          })),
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
      yield* forgetRuntimeResource({
        engineId: connection.info.id,
        kind: "container",
        name: containerName,
      });
      const apiMessage =
        typeof record(createResp.body).message === "string"
          ? (record(createResp.body).message as string)
          : "unexpected response body";
      return yield* new ContainerOperationError({
        operation: "createThreadContainer",
        detail: `Docker returned HTTP ${createResp.status}: ${apiMessage}`,
      });
    }
    yield* updateRuntimeResourceId({
      engineId: connection.info.id,
      kind: "container",
      name: containerName,
      dockerId: containerId,
    });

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
      yield* forgetRuntimeResource({
        engineId: connection.info.id,
        kind: "container",
        name: containerName,
      });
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
    const { connection, identity } = yield* connectEngine(input.expectedEngineId);
    yield* ensureImage(connection, input.image);
    const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);
    const { passwdPath, groupPath } = yield* ContainerToolsVolume.ensureIdentityFiles(
      paths,
      input.threadId,
      identity.uid,
      identity.gid,
    );

    const inspectName = gitInspectContainerName(input.threadId);
    yield* removeConflictingOrphan(connection, inspectName, input.threadId, "git-inspect");
    yield* recordRuntimeResource({
      engineId: connection.info.id,
      kind: "container",
      name: inspectName,
      role: "git-inspect",
      threadId: input.threadId,
      dockerId: null,
    });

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
          Labels: runtimeLabels("git-inspect", input.threadId),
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
      yield* forgetRuntimeResource({
        engineId: connection.info.id,
        kind: "container",
        name: inspectName,
      });
      return yield* new ContainerOperationError({
        operation: "createGitInspectContainer",
        detail: `Docker returned HTTP ${createResp.status} creating read-only git-inspect container.`,
      });
    }
    yield* updateRuntimeResourceId({
      engineId: connection.info.id,
      kind: "container",
      name: inspectName,
      dockerId: containerId,
    });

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
      yield* forgetRuntimeResource({
        engineId: connection.info.id,
        kind: "container",
        name: inspectName,
      });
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
    expectedEngineId?: string | null,
  ) {
    const { connection } = yield* connectEngine(expectedEngineId);
    const inspectName = gitInspectContainerName(threadId);
    const ok = yield* removeConflictingOrphan(connection, inspectName, threadId, "git-inspect");
    if (!ok) {
      return yield* new ContainerOperationError({
        operation: "removeGitInspectOrphan",
        detail: `Could not remove leftover git-inspect container for thread ${threadId}.`,
      });
    }
    yield* forgetRuntimeResource({
      engineId: connection.info.id,
      kind: "container",
      name: inspectName,
    });
  });

  const startExistingContainer = Effect.fn("ContainerRuntime.startExistingContainer")(function* (
    containerId: string,
    expectedEngineId?: string | null,
  ): Effect.fn.Return<
    StartExistingContainerResult,
    ContainerEngineUnavailable | ContainerOperationError
  > {
    const { connection, identity } = yield* connectEngine(expectedEngineId);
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
    expectedEngineId?: string | null,
  ) {
    const { connection } = yield* connectEngine(expectedEngineId);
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
    expectedEngineId?: string | null,
  ) {
    const { connection } = yield* connectEngine(expectedEngineId);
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
    if (Option.isSome(containerStore)) {
      yield* containerStore.value.removeRuntimeResourceByDockerId({
        engineId: connection.info.id,
        kind: "container",
        dockerIdOrName: containerId,
      });
    }
  });

  const removeVolumes = Effect.fn("ContainerRuntime.removeVolumes")(function* (
    volumeNames: ReadonlyArray<string>,
    expectedEngineId?: string | null,
  ) {
    if (volumeNames.length === 0) return;
    const { connection } = yield* connectEngine(expectedEngineId);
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
      yield* forgetRuntimeResource({
        engineId: connection.info.id,
        kind: "volume",
        name,
      });
    }
  });

  const verifyContainerAbsent = Effect.fn("ContainerRuntime.verifyContainerAbsent")(function* (
    containerId: string,
    expectedEngineId?: string | null,
  ) {
    const { connection } = yield* connectEngine(expectedEngineId);
    const resp = yield* connection
      .send("verifyContainerAbsent", "GET", `/containers/${encodeURIComponent(containerId)}/json`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    return resp.status === 404;
  });

  const inspectContainerMetadata = Effect.fn("ContainerRuntime.inspectContainerMetadata")(
    function* (
      containerId: string,
      expectedEngineId?: string | null,
    ): Effect.fn.Return<ContainerInspectMetadata> {
      const connected = yield* connectEngine(expectedEngineId).pipe(
        Effect.orElseSucceed(() => null),
      );
      if (connected === null) return { startedAt: null, imageDigest: null };
      const resp = yield* connected.connection
        .send(
          "inspectContainerMetadata",
          "GET",
          `/containers/${encodeURIComponent(containerId)}/json`,
        )
        .pipe(Effect.orElseSucceed(() => null));
      if (resp === null || resp.status !== 200) return { startedAt: null, imageDigest: null };
      const body = record(resp.body);
      const state = record(body.State);
      const rawStartedAt = typeof state.StartedAt === "string" ? state.StartedAt : null;
      const startedAt =
        rawStartedAt !== null && !rawStartedAt.startsWith("0001-01-01") ? rawStartedAt : null;
      const imageDigest = typeof body.Image === "string" ? body.Image : null;
      return { startedAt, imageDigest };
    },
  );

  return ContainerRuntime.of({
    connectEngine,
    probeEngineStatus,
    writeCABundle,
    createAndStartContainer,
    createAndStartGitInspectContainer,
    removeGitInspectOrphan,
    startExistingContainer,
    stopContainer,
    removeContainer,
    removeVolumes,
    verifyContainerAbsent,
    inspectContainerMetadata,
    validateSharedFolders,
  });
});

export const layer = Layer.effect(ContainerRuntime, make);

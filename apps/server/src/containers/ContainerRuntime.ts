// oxlint-disable effecttsgo/node-builtin-import -- reads system CA roots, atomically writes CA bundles, resolves shared-folder realpaths, and streams Docker image pulls.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodePath from "node:path";
import * as NodeTls from "node:tls";

import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  DEFAULT_CONTAINER_LIMITS,
  type ContainerEngineIdentity,
  type ContainerEngineIssueKind,
  type ContainerEngineStatus,
  type ContainerGrantMode,
  type ContainerLimits,
  type ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import type { DockerEngineProduct } from "@noli/contracts/docker";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import * as DockerEngine from "../docker/DockerEngine.ts";
import * as DockerPolicy from "../docker/DockerPolicy.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import { parseGitfileTarget } from "../project/worktreeContainer.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerEnginePolicy from "./ContainerEnginePolicy.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import { currentConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import type { ContainerOverlayMount } from "./ContainerOverlays.ts";
import { isInsideConfinedWorktree } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerVolumeInit from "./ContainerVolumeInit.ts";
import {
  CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
  CONTAINER_CLAUDE_MOUNT_ROOT,
  CONTAINER_CODEX_MOUNT_ROOT,
  CONTAINER_INPUTS_DIR,
  CONTAINER_OPENCODE_MOUNT_ROOT,
} from "./overlayTargets.ts";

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

export const claudeVolumeName = (threadId: ThreadId): string =>
  `noli-claude-${ContainerPaths.containerThreadSlug(threadId)}`;

export const codexVolumeName = (threadId: ThreadId): string =>
  `noli-codex-${ContainerPaths.containerThreadSlug(threadId)}`;

export const opencodeVolumeName = (threadId: ThreadId): string =>
  `noli-opencode-${ContainerPaths.containerThreadSlug(threadId)}`;

export const antigravityVolumeName = (threadId: ThreadId): string =>
  `noli-antigravity-${ContainerPaths.containerThreadSlug(threadId)}`;

export const workspaceVolumeName = (threadId: ThreadId): string =>
  `noli-workspace-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitdirVolumeName = (threadId: ThreadId): string =>
  `noli-gitdir-${ContainerPaths.containerThreadSlug(threadId)}`;

export const workspaceSeedContainerName = (threadId: ThreadId): string =>
  `noli-ws-seed-${ContainerPaths.containerThreadSlug(threadId)}`;

export const gitInspectContainerName = (threadId: ThreadId): string =>
  `noli-git-inspect-${ContainerPaths.containerThreadSlug(threadId)}`;

export const pooledClassCInspectContainerName = (threadId: ThreadId): string =>
  `noli-pool-c-${ContainerPaths.containerThreadSlug(threadId)}`;

export const workspaceInspectContainerName = (threadId: ThreadId): string =>
  `noli-ws-inspect-${ContainerPaths.containerThreadSlug(threadId)}`;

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
  readonly dev: number;
  readonly ino: number;
}

export type ExpectedContainerEngine = ContainerEngineIdentity | string | null | undefined;

export const normalizeExpectedEngineIdentity = (
  expected: ExpectedContainerEngine,
): ContainerEngineIdentity | null => {
  if (expected === null || expected === undefined) return null;
  if (typeof expected === "string") {
    const trimmed = expected.trim();
    if (trimmed.length === 0) return null;
    return {
      family: trimmed.startsWith("podman:") ? "podman" : "docker",
      engineId: trimmed as ContainerEngineIdentity["engineId"],
    };
  }
  const trimmed = expected.engineId.trim();
  if (trimmed.length === 0) return null;
  return { family: expected.family, engineId: trimmed as ContainerEngineIdentity["engineId"] };
};

export interface CreateThreadContainerInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly generation: number;
  readonly image: string;
  readonly workspaceMode?: ContainerWorkspaceMode | undefined;
  readonly worktreePath: string | null;
  readonly workspaceVolume?: string | null | undefined;
  readonly workspaceSeededAt?: string | null | undefined;
  readonly projectRootPath?: string | undefined;
  readonly expectedEngineId?: ExpectedContainerEngine;
  readonly hostGitPointerFile: string;
  readonly hostObjectsDir: string | null;
  readonly baseCommit: string;
  readonly threadBranch?: string | null | undefined;
  readonly sanitizedRemotes?:
    | ReadonlyArray<ContainerVolumeInit.SanitizedContainerRemote>
    | undefined;
  readonly existingVolumeLayout?: number | undefined;
  readonly gitdirSeededAt?: string | null | undefined;
  readonly overlayMounts?: ReadonlyArray<ContainerOverlayMount> | undefined;
  readonly inputsDir?: string | undefined;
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
  readonly claudeVolume: string;
  readonly codexVolume: string;
  readonly opencodeVolume: string;
  readonly antigravityVolume?: string | null | undefined;
  readonly workspaceVolume: string | null;
  readonly gitdirVolume: string;
  readonly volumeLayout: number;
  readonly gitdirSeededAt: string | null;
  readonly identity: ContainerIdentityConfig;
}

export interface ConnectedContainerEngine {
  readonly connection: DockerEngine.DockerConnection;
  readonly engineIdentity?: ContainerEngineIdentity;
  readonly engineProfile?: ContainerEnginePolicy.ContainerEngineProfile;
  readonly supportedWorkspaceModes?: ReadonlyArray<ContainerWorkspaceMode>;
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
  readonly hostObjectsDir: string | null;
  readonly expectedEngineId?: ExpectedContainerEngine;
  readonly containerNameOverride?: string | undefined;
}

export interface CreateWorkspaceInspectContainerInput extends CreateGitInspectContainerInput {
  readonly worktreePath: string | null;
  readonly workspaceVolume?: string | null | undefined;
  readonly hostGitPointerFile: string;
}

export interface CreateSeedHelperContainerInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly workspaceVolume: string;
  readonly gitdirVolume: string;
  readonly expectedEngineId?: ExpectedContainerEngine;
  readonly recreateVolumes?: boolean | undefined;
  readonly containerNameOverride?: string | undefined;
}

export interface CreatedSeedHelperContainer {
  readonly containerId: string;
  readonly engineId: string;
  readonly dockerEndpoint: string;
  readonly toolsVolume: string;
  readonly workspaceVolume: string;
  readonly gitdirVolume: string;
  readonly identity: ContainerIdentityConfig;
  readonly helperMetadataDir?: string;
}

export interface VolumeExistenceReport {
  readonly engineId: string;
  readonly existing: ReadonlyArray<string>;
  readonly missing: ReadonlyArray<string>;
}

export interface CreatedGitInspectContainer {
  readonly containerId: string;
  readonly dockerEndpoint: string;
  readonly identity: ContainerIdentityConfig;
  readonly helperMetadataDir?: string;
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
  readonly hostGitDirs?: ReadonlyArray<string> | undefined;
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
  const resolveProjectGitDir = async (repoRoot: string): Promise<ReadonlyArray<string>> => {
    const found = new Set<string>([await resolveReal(NodePath.join(repoRoot, ".git"))]);
    let current = repoRoot;
    for (;;) {
      const dotGit = NodePath.join(current, ".git");
      const stat = await NodeFSP.lstat(dotGit).catch(() => null);
      if (stat !== null) {
        const resolvedDotGit = await resolveReal(dotGit);
        found.add(resolvedDotGit);
        if (stat.isFile()) {
          const content = await NodeFSP.readFile(dotGit, "utf8").catch(() => null);
          const target = content === null ? undefined : parseGitfileTarget(content);
          if (target !== undefined) {
            const resolvedTarget = await resolveReal(NodePath.resolve(current, target));
            found.add(resolvedTarget);
            const commondir = await NodeFSP.readFile(
              NodePath.join(resolvedTarget, "commondir"),
              "utf8",
            ).catch(() => null);
            if (commondir !== null && commondir.trim().length > 0) {
              found.add(await resolveReal(NodePath.resolve(resolvedTarget, commondir.trim())));
            }
          }
        } else if (stat.isDirectory()) {
          const commondir = await NodeFSP.readFile(
            NodePath.join(resolvedDotGit, "commondir"),
            "utf8",
          ).catch(() => null);
          if (commondir !== null && commondir.trim().length > 0) {
            found.add(await resolveReal(NodePath.resolve(resolvedDotGit, commondir.trim())));
          }
        }
        break;
      }
      const parent = NodePath.dirname(current);
      if (parent === current) break;
      current = parent;
    }
    return [...found];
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
    const projectGitDirs = yield* Effect.promise(() => resolveProjectGitDir(projectReal));
    for (const gitDir of projectGitDirs) {
      blockedOverlapRoots.push({ label: "Host Git directory", path: gitDir });
    }
  }
  for (const hostGitDir of input.hostGitDirs ?? []) {
    if (!hostGitDir) continue;
    const gitReal = yield* Effect.promise(() => resolveReal(hostGitDir));
    blockedOverlapRoots.push({ label: "Host Git directory", path: gitReal });
  }
  if (input.worktreePath) {
    const worktreeReal = yield* Effect.promise(() => resolveReal(input.worktreePath!));
    blockedOverlapRoots.push({ label: "thread worktree", path: worktreeReal });
  }
  for (const extraRoot of input.additionalProjectRoots ?? []) {
    if (!extraRoot) continue;
    const extraReal = yield* Effect.promise(() => resolveReal(extraRoot));
    blockedOverlapRoots.push({ label: "registered project root", path: extraReal });
    const extraGitDirs = yield* Effect.promise(() => resolveProjectGitDir(extraReal));
    for (const gitDir of extraGitDirs) {
      blockedOverlapRoots.push({ label: "Host Git directory", path: gitDir });
    }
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
        return { real, isDirectory: st.isDirectory(), dev: st.dev, ino: st.ino };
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
      dev: statAndReal.dev,
      ino: statAndReal.ino,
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

export type ContainerInspectOrphanRole =
  | "git-inspect"
  | "pool-c-inspect"
  | "workspace-inspect"
  | "workspace-seed"
  | "seed-chown"
  | "volume-inspect";

export const isInspectOrphanRole = (role: string): role is ContainerInspectOrphanRole =>
  role === "git-inspect" ||
  role === "pool-c-inspect" ||
  role === "workspace-inspect" ||
  role === "workspace-seed" ||
  role === "seed-chown" ||
  role === "volume-inspect";

export class ContainerRuntime extends Context.Service<
  ContainerRuntime,
  {
    readonly connectEngine: (
      expectedEngineId?: ExpectedContainerEngine,
      options?: {
        readonly requireExpected?: boolean;
        readonly workspaceMode?: ContainerWorkspaceMode;
      },
    ) => Effect.Effect<ConnectedContainerEngine, ContainerEngineUnavailable>;
    readonly hasActiveEngineOperations?: () => Effect.Effect<boolean>;
    readonly assertEngineSwitchAllowed?: (
      nextDockerEngineSetting: string,
    ) => Effect.Effect<void, ContainerConfinementError>;
    readonly withEngineSwitchGuard?: <A, E, R>(
      nextDockerEngineSetting: string,
      persist: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E | ContainerConfinementError, R>;
    readonly probeEngineStatus: (retainedDeletes?: number) => Effect.Effect<ContainerEngineStatus>;
    /** Clears cached engine qualification results so the next probe re-qualifies live. */
    readonly invalidateEngineCache?: () => Effect.Effect<void>;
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
    /**
     * Class W workspace inspection container: read-only gitdir, objects, and worktree with
     * `GIT_OPTIONAL_LOCKS=0` in Noli's pinned image (never starts the thread container).
     */
    readonly createAndStartWorkspaceInspectContainer: (
      input: CreateWorkspaceInspectContainerInput,
    ) => Effect.Effect<
      CreatedGitInspectContainer,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    /**
     * Prepares owned `workspace_volume` + `gitdir_volume` (pre-registering both in
     * `container_runtime_resources` and normalizing ownership as root in the pinned image with zero
     * Git execution) and starts a network-disabled, pinned-image helper container for non-root
     * `harness_user` Git seeding with ZERO Host project-data binds.
     */
    readonly createAndStartSeedContainer?: (
      input: CreateSeedHelperContainerInput,
    ) => Effect.Effect<
      CreatedSeedHelperContainer,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    /** Read-only existence check for named volumes on the verified engine (never creates missing volumes). */
    readonly verifyVolumesExist?: (
      volumeNames: ReadonlyArray<string>,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<VolumeExistenceReport, ContainerEngineUnavailable | ContainerOperationError>;
    /** Removes any leftover read-only git-inspect container left by a server crash during Delete. */
    readonly removeGitInspectOrphan: (
      threadId: ThreadId,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeWorkspaceInspectOrphan: (
      threadId: ThreadId,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeRegisteredInspectOrphan: (input: {
      readonly threadId: ThreadId;
      readonly containerName: string;
      readonly role: ContainerInspectOrphanRole;
      readonly expectedEngineId?: ExpectedContainerEngine;
    }) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly currentToolsVolumeName: (
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<string, ContainerEngineUnavailable | ContainerOperationError>;
    readonly startExistingContainer: (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<
      StartExistingContainerResult,
      ContainerEngineUnavailable | ContainerOperationError
    >;
    readonly stopContainer: (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeContainer: (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    readonly removeVolumes: (
      volumeNames: ReadonlyArray<string>,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<void, ContainerEngineUnavailable | ContainerOperationError>;
    /** Confirms a container is absent on its owning Docker engine before worktree removal (F5). */
    readonly verifyContainerAbsent: (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
    ) => Effect.Effect<boolean, ContainerEngineUnavailable>;
    readonly inspectContainerMetadata: (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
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

export const writeCABundleAt = Effect.fn("ContainerRuntime.writeCABundleAt")(function* (
  caDir: string,
  caPem: string,
) {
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

const writeHelperGitPointer = Effect.fnUntraced(function* (pointerPath: string) {
  const expected = "gitdir: /noli/gitdir\n";
  yield* Effect.tryPromise({
    try: async () => {
      await NodeFSP.mkdir(NodePath.dirname(pointerPath), { recursive: true, mode: 0o700 });
      await writeAtomicReadOnly(pointerPath, expected);
    },
    catch: (cause) =>
      new ContainerOperationError({
        operation: "writeHelperGitPointer",
        detail: cause instanceof Error ? cause.message : String(cause),
      }),
  });
  return pointerPath;
});

const removeDirectoryQuiet = (dir: string): Effect.Effect<void> =>
  Effect.promise(() => NodeFSP.rm(dir, { recursive: true, force: true }).catch(() => {}));

type CachedEngineQualification =
  | {
      readonly kind: "ready";
      readonly socketPath: string;
      readonly engineId: string;
      readonly profile: ContainerEnginePolicy.ContainerEngineProfile;
      readonly supportedWorkspaceModes: ReadonlyArray<ContainerWorkspaceMode>;
      readonly uid: number;
      readonly gid: number;
    }
  | {
      readonly kind: "refused";
      readonly socketPath: string;
      readonly engineId: string;
      readonly error: ContainerEngineUnavailable;
      readonly uid: number;
      readonly gid: number;
      readonly detectionKey: string;
    };

const sameWorkspaceModes = (
  a: ReadonlyArray<ContainerWorkspaceMode>,
  b: ReadonlyArray<ContainerWorkspaceMode>,
): boolean => a.length === b.length && a.every((mode, index) => mode === b[index]);

const detectionFingerprint = (
  connection: Pick<DockerEngine.DockerConnection, "windowsContainers" | "containerEngine">,
  supportedModes: ReadonlyArray<ContainerWorkspaceMode>,
): string => {
  const detection = connection.containerEngine;
  return JSON.stringify([
    connection.windowsContainers,
    detection?.kind ?? "none",
    detection === undefined
      ? null
      : detection.kind === "refused"
        ? detection.refusal
        : [
            detection.profile.family,
            detection.profile.rootless,
            detection.profile.family === "podman" ? detection.profile.selinux : null,
          ],
    supportedModes,
  ]);
};

const make = Effect.gen(function* () {
  const engine = yield* DockerEngine.DockerEngine;
  const settings = yield* ServerSettings.ServerSettingsService;
  const paths = yield* ContainerPaths.ContainerPaths;
  const tools = yield* ContainerToolsVolume.ContainerToolsVolume;
  const platform = yield* HostProcess.Platform;
  const homeDir = yield* HostProcess.HomeDirectory;
  const optionalFs = yield* Effect.serviceOption(FileSystem.FileSystem);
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
  const qualificationFsLayer = Option.isSome(optionalFs)
    ? Layer.succeed(FileSystem.FileSystem, optionalFs.value)
    : FileSystem.layerNoop({});
  const qualificationCache = new Map<string, CachedEngineQualification>();
  const qualificationFlights = new Map<
    string,
    Deferred.Deferred<
      Extract<CachedEngineQualification, { readonly kind: "ready" }>,
      ContainerEngineUnavailable | "leader_interrupted"
    >
  >();
  let qualificationEpoch = 0;
  const helperMetadataDirByContainerId = new Map<string, string>();

  const invalidateEngineQualification = (socketPath?: string) => {
    qualificationEpoch += 1;
    if (socketPath === undefined) {
      qualificationCache.clear();
      qualificationFlights.clear();
      return;
    }
    const prefix = `${socketPath}\0`;
    for (const [key, entry] of qualificationCache) {
      if (entry.socketPath === socketPath) qualificationCache.delete(key);
    }
    for (const key of qualificationFlights.keys()) {
      if (key.startsWith(prefix)) qualificationFlights.delete(key);
    }
  };

  const storeQualificationEntry = (
    cacheKey: string,
    entry: CachedEngineQualification,
    startEpoch: number,
  ) => {
    if (qualificationEpoch !== startEpoch) return;
    // Evict stale engineId entries on the same socketPath when replacing it.
    for (const [key, existing] of qualificationCache) {
      if (existing.socketPath === entry.socketPath && key !== cacheKey) {
        qualificationCache.delete(key);
      }
    }
    qualificationCache.set(cacheKey, entry);
  };

  const mapEngineError =
    (socketPath: string) =>
    (err: { readonly message: string }): ContainerEngineUnavailable => {
      invalidateEngineQualification(socketPath);
      return new ContainerEngineUnavailable({ reason: err.message });
    };

  const enforceWorkspaceMode = (
    supportedWorkspaceModes: ReadonlyArray<ContainerWorkspaceMode>,
    workspaceMode: ContainerWorkspaceMode | undefined,
  ): Effect.Effect<void, ContainerEngineUnavailable> => {
    if (workspaceMode === undefined || supportedWorkspaceModes.includes(workspaceMode)) {
      return Effect.void;
    }
    return Effect.fail(
      new ContainerEngineUnavailable({
        reason:
          "SELinux is enforcing on this machine, so a container can't use the project's folder without relabelling it. Choose Inside Docker for the workspace.",
      }),
    );
  };

  const qualifyConnection = Effect.fn("ContainerRuntime.qualifyConnection")(function* (
    connection: DockerEngine.DockerConnection,
    identity: ContainerIdentityConfig,
    requestedWorkspaceMode?: ContainerWorkspaceMode,
  ): Effect.fn.Return<
    Extract<CachedEngineQualification, { readonly kind: "ready" }>,
    ContainerEngineUnavailable
  > {
    const socketPath = connection.endpoint.socketPath;
    const detection = connection.containerEngine;
    const engineId =
      detection?.kind === "profile" ? detection.profile.engineId : connection.info.id;
    const supportedWorkspaceModes =
      detection === undefined ? [] : ContainerEnginePolicy.containerWorkspaceModes(detection);
    const detectionKey = detectionFingerprint(connection, supportedWorkspaceModes);
    const cacheKey = `${socketPath}\0${engineId}`;

    for (;;) {
      const cached = qualificationCache.get(cacheKey);
      if (cached !== undefined && cached.uid === identity.uid && cached.gid === identity.gid) {
        if (cached.kind === "refused" && cached.detectionKey === detectionKey) {
          return yield* cached.error;
        }
        if (
          cached.kind === "ready" &&
          !connection.windowsContainers &&
          detection?.kind === "profile" &&
          cached.profile.family === detection.profile.family &&
          cached.profile.rootless === detection.profile.rootless &&
          (cached.profile.family !== "podman" ||
            (detection.profile.family === "podman" &&
              cached.profile.selinux === detection.profile.selinux)) &&
          sameWorkspaceModes(cached.supportedWorkspaceModes, supportedWorkspaceModes)
        ) {
          yield* enforceWorkspaceMode(cached.supportedWorkspaceModes, requestedWorkspaceMode);
          return cached;
        }
      }

      // Coalesce concurrent cold qualifications per (socket, engineId) without holding a lock across I/O.
      const existingFlight = qualificationFlights.get(cacheKey);
      if (existingFlight !== undefined) {
        const awaited = yield* Deferred.await(existingFlight).pipe(
          Effect.map((entry) => ({ ok: true as const, entry })),
          Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
        );
        if (!awaited.ok) {
          if (awaited.err === "leader_interrupted") continue;
          return yield* awaited.err;
        }
        yield* enforceWorkspaceMode(awaited.entry.supportedWorkspaceModes, requestedWorkspaceMode);
        return awaited.entry;
      }

      const outcome = yield* Effect.uninterruptibleMask((restore) =>
        Effect.gen(function* () {
          if (qualificationFlights.has(cacheKey)) {
            return { _tag: "retry" as const };
          }
          const startEpoch = qualificationEpoch;
          const flight = yield* Deferred.make<
            Extract<CachedEngineQualification, { readonly kind: "ready" }>,
            ContainerEngineUnavailable | "leader_interrupted"
          >();
          qualificationFlights.set(cacheKey, flight);

          let sawTransportError = false;
          const trackedConnection: Pick<
            DockerEngine.DockerConnection,
            "containerEngine" | "windowsContainers" | "send"
          > = {
            ...(connection.containerEngine === undefined
              ? {}
              : { containerEngine: connection.containerEngine }),
            windowsContainers: connection.windowsContainers,
            send: (op, method, path, body) =>
              connection.send(op, method, path, body).pipe(
                Effect.tapError(() =>
                  Effect.sync(() => {
                    sawTransportError = true;
                    invalidateEngineQualification(socketPath);
                  }),
                ),
              ),
          };
          const probeWorkspaceMode: ContainerWorkspaceMode = supportedWorkspaceModes[0] ?? "volume";

          const result = yield* restore(
            ContainerEnginePolicy.qualifyContainerEngine({
              connection: trackedConnection,
              workspaceMode: probeWorkspaceMode,
              identity: { uid: identity.uid, gid: identity.gid },
            }).pipe(Effect.provide(qualificationFsLayer)),
          ).pipe(
            Effect.map(
              (profile): Extract<CachedEngineQualification, { readonly kind: "ready" }> => ({
                kind: "ready",
                socketPath,
                engineId,
                profile,
                supportedWorkspaceModes,
                uid: identity.uid,
                gid: identity.gid,
              }),
            ),
            Effect.tap((entry) =>
              Effect.gen(function* () {
                storeQualificationEntry(cacheKey, entry, startEpoch);
                yield* Deferred.succeed(flight, entry);
              }),
            ),
            Effect.tapError((err) =>
              Effect.gen(function* () {
                if (!sawTransportError && err.engineKind !== "docker_stopped") {
                  storeQualificationEntry(
                    cacheKey,
                    {
                      kind: "refused",
                      socketPath,
                      engineId,
                      error: err,
                      uid: identity.uid,
                      gid: identity.gid,
                      detectionKey,
                    },
                    startEpoch,
                  );
                }
                yield* Deferred.fail(flight, err);
              }),
            ),
            Effect.ensuring(
              Effect.gen(function* () {
                if (qualificationFlights.get(cacheKey) === flight) {
                  qualificationFlights.delete(cacheKey);
                }
                yield* Deferred.fail(flight, "leader_interrupted").pipe(Effect.ignore);
              }),
            ),
          );
          return { _tag: "done" as const, entry: result };
        }),
      );
      if (outcome._tag === "retry") continue;
      yield* enforceWorkspaceMode(outcome.entry.supportedWorkspaceModes, requestedWorkspaceMode);
      return outcome.entry;
    }
  });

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

  const engineSwitchSemaphore = yield* Semaphore.make(1);
  let activeEngineOps = 0;
  const trackEngineOperation = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        yield* engineSwitchSemaphore.withPermits(1)(
          Effect.sync(() => {
            activeEngineOps += 1;
          }),
        );
        return yield* restore(effect).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              activeEngineOps = Math.max(0, activeEngineOps - 1);
            }),
          ),
        );
      }),
    );

  const hasActiveEngineOperations = (): Effect.Effect<boolean> =>
    Effect.sync(() => activeEngineOps > 0);

  const assertEngineSwitchAllowed = Effect.fn("ContainerRuntime.assertEngineSwitchAllowed")(
    function* (nextDockerEngineSetting: string): Effect.fn.Return<void, ContainerConfinementError> {
      const currentSetting =
        (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
      if (currentSetting.trim() === nextDockerEngineSetting.trim()) {
        return;
      }
      if (activeEngineOps > 0) {
        return yield* new ContainerConfinementError({
          code: "engine_switch_blocked",
          reason:
            "Cannot switch the container engine while container lifecycle, inspection, or cleanup operations are in progress.",
        });
      }
      if (Option.isSome(containerStore)) {
        const records = yield* containerStore.value.listAllActiveContainers().pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("Failed to inspect active containers before switching engine.", {
              cause,
            }),
          ),
          Effect.mapError(
            () =>
              new ContainerConfinementError({
                code: "engine_switch_blocked",
                reason:
                  "Could not verify container thread states before switching the configured container engine.",
              }),
          ),
        );
        const hasLiveContainer = records.some(
          (row) =>
            row.executionTarget === "container" &&
            (row.actualState === "running" ||
              row.actualState === "creating" ||
              row.actualState === "stopping" ||
              row.desiredState === "running" ||
              (row.desiredState === "deleted" && row.actualState !== "deleted")),
        );
        if (hasLiveContainer) {
          return yield* new ContainerConfinementError({
            code: "engine_switch_blocked",
            reason:
              "Stop all running or pending-cleanup container threads before switching the configured container engine.",
          });
        }
      }
    },
  );

  const withEngineSwitchGuard = <A, E, R>(
    nextDockerEngineSetting: string,
    persist: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | ContainerConfinementError, R> =>
    engineSwitchSemaphore.withPermits(1)(
      Effect.gen(function* () {
        yield* assertEngineSwitchAllowed(nextDockerEngineSetting);
        const result = yield* persist;
        invalidateEngineQualification();
        return result;
      }),
    );

  /** Connects directly to the local container engine (never through agent-facing DockerProxy). */
  const connectEngine = Effect.fn("ContainerRuntime.connectEngine")(function* (
    expectedEngineId?: ExpectedContainerEngine,
    options?: {
      readonly requireExpected?: boolean;
      readonly workspaceMode?: ContainerWorkspaceMode;
    },
  ) {
    const normalizedExpected = normalizeExpectedEngineIdentity(expectedEngineId);
    if (options?.requireExpected === true && normalizedExpected === null) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_stopped",
        reason:
          "Cannot perform engine-facing container lifecycle operation without a verified owning engine identity.",
      });
    }
    const dockerEngineSetting =
      (yield* settings.getSettings.pipe(Effect.orElseSucceed(() => null)))?.dockerEngine ?? "";
    const discovery = yield* engine.discover(dockerEngineSetting);
    if (discovery.selected === null) {
      invalidateEngineQualification();
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_missing",
        reason: "No local Docker engine was found. Start Docker to run container threads.",
      });
    }
    const connection = yield* engine.connect(discovery.selected).pipe(
      Effect.mapError((err) => {
        invalidateEngineQualification(discovery.selected!.socketPath);
        return new ContainerEngineUnavailable({
          engineKind: "docker_stopped",
          reason: err.message,
        });
      }),
    );
    const identity = resolveIdentity();
    const qualified = yield* qualifyConnection(connection, identity, options?.workspaceMode);
    const connectedIdentity: ContainerEngineIdentity = {
      family: qualified.profile.family,
      engineId: qualified.profile.engineId,
    };
    if (
      normalizedExpected !== null &&
      (connectedIdentity.family !== normalizedExpected.family ||
        connectedIdentity.engineId !== normalizedExpected.engineId)
    ) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "docker_stopped",
        reason: `Connected ${connectedIdentity.family} engine ${connectedIdentity.engineId} does not match container's owning ${normalizedExpected.family} engine ${normalizedExpected.engineId}.`,
      });
    }
    return {
      connection,
      engineIdentity: connectedIdentity,
      engineProfile: qualified.profile,
      supportedWorkspaceModes: qualified.supportedWorkspaceModes,
      identity,
    };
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
      invalidateEngineQualification();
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
      Effect.catch((err) => {
        invalidateEngineQualification(discovery.selected!.socketPath);
        return Effect.succeed({ ok: false as const, message: err.message });
      }),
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
    const qualified = yield* qualifyConnection(conn, resolveIdentity()).pipe(
      Effect.map((entry) => ({ ok: true as const, entry })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
    );
    if (!qualified.ok) {
      // Policy/qualification refusals without an explicit engineKind map to non-polled `broker_error`
      // (matching ContainerExit) so ContainerEngineWatch never runs a 30s probe loop on refused engines.
      const issueKind: ContainerEngineIssueKind =
        qualified.err.engineKind === "rootless_docker" ||
        qualified.err.engineKind === "windows_containers" ||
        qualified.err.engineKind === "docker_missing" ||
        qualified.err.engineKind === "docker_stopped" ||
        qualified.err.engineKind === "broker_error"
          ? qualified.err.engineKind
          : "broker_error";
      return {
        status: issueKind,
        product: conn.info.product,
        endpoint: conn.endpoint.socketPath,
        canLaunchEngine:
          issueKind === "docker_stopped"
            ? canLaunchDockerEngineProduct(platform, conn.info.product, "docker_stopped")
            : false,
        detail: qualified.err.reason,
        retainedDeletes,
        checkedAt,
      };
    }
    const { profile, supportedWorkspaceModes } = qualified.entry;
    return {
      status: "ready",
      product: conn.info.product,
      endpoint: conn.endpoint.socketPath,
      engineFamily: profile.family,
      rootless: profile.rootless,
      selinuxEnforcing: profile.family === "podman" && profile.selinux === "enforcing",
      supportedWorkspaceModes: [...supportedWorkspaceModes],
      retainedDeletes,
      checkedAt,
    };
  });

  const writeCABundle = Effect.fn("ContainerRuntime.writeCABundle")(function* (
    threadId: ThreadId,
    caPem: string,
  ) {
    return yield* writeCABundleAt(paths.caDirFor(threadId), caPem);
  });

  const ensureImage = Effect.fnUntraced(function* (
    conn: DockerEngine.DockerConnection,
    image: string,
  ) {
    const inspected = yield* conn
      .send("inspectImage", "GET", `/images/${encodeURIComponent(image)}/json`)
      .pipe(Effect.mapError(mapEngineError(conn.endpoint.socketPath)));
    if (inspected.status === 200) return;
    if (inspected.status === 404) {
      yield* pullDockerImage(conn, image).pipe(
        Effect.tapError((err) =>
          err._tag === "ContainerEngineUnavailable"
            ? Effect.sync(() => invalidateEngineQualification(conn.endpoint.socketPath))
            : Effect.void,
        ),
      );
      return;
    }
    return yield* new ContainerOperationError({
      operation: "inspectImage",
      detail: `Docker returned HTTP ${inspected.status} inspecting image ${image}.`,
    });
  });

  const removeConflictingOrphan = Effect.fnUntraced(
    function* (
      conn: DockerEngine.DockerConnection,
      containerName: string,
      threadId: ThreadId,
      expectedManaged:
        | "thread-container"
        | ContainerInspectOrphanRole
        | ReadonlyArray<ContainerInspectOrphanRole>,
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
      const managedValue = labels["noli.managed"];
      const matchesManaged = Array.isArray(expectedManaged)
        ? typeof managedValue === "string" &&
          (expectedManaged as ReadonlyArray<string>).includes(managedValue)
        : managedValue === expectedManaged;
      if (!matchesManaged || labelThread !== threadId) {
        return false;
      }
      const deleted = yield* conn.send(
        "removeOrphanContainer",
        "DELETE",
        `/containers/${encodeURIComponent(containerName)}?force=true`,
      );
      return deleted.status < 300 || deleted.status === 404;
    },
    (effect, conn) => effect.pipe(Effect.mapError(mapEngineError(conn.endpoint.socketPath))),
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
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const workspaceMode: ContainerWorkspaceMode = input.workspaceMode ?? "bind_worktree";
        const isVolumeMode = workspaceMode === "volume";
        const workspaceVolume = isVolumeMode
          ? (input.workspaceVolume ?? workspaceVolumeName(input.threadId))
          : null;
        if (isVolumeMode) {
          if (input.worktreePath !== null || input.hostObjectsDir !== null) {
            return yield* new ContainerOperationError({
              operation: "createThreadContainer",
              detail:
                "Volume workspace mode must not bind a Host worktree or Host Git objects directory.",
            });
          }
        } else if (input.worktreePath === null || input.hostObjectsDir === null) {
          return yield* new ContainerOperationError({
            operation: "createThreadContainer",
            detail: "Bind-worktree mode requires both worktreePath and hostObjectsDir.",
          });
        }

        const { connection, engineProfile, identity } = yield* connectEngine(
          input.expectedEngineId,
          { workspaceMode },
        );
        const effectiveLimits = input.limits ?? DEFAULT_CONTAINER_LIMITS;
        const validatedFolders = yield* validateSharedFolders({
          folders: input.sharedFolders ?? [],
          projectRootPath: input.projectRootPath,
          worktreePath: input.worktreePath ?? undefined,
          endpointSocket: connection.endpoint.socketPath,
        });

        // Always pull Noli's pinned image for root/volume init (Server v2 §16.1), plus any user override image.
        yield* ensureImage(connection, DEFAULT_CONTAINER_IMAGE);
        if (input.image !== DEFAULT_CONTAINER_IMAGE) {
          yield* ensureImage(connection, input.image);
        }
        const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);
        const homeVolume = homeVolumeName(input.threadId);
        const claudeVolume = claudeVolumeName(input.threadId);
        const codexVolume = codexVolumeName(input.threadId);
        const opencodeVolume = opencodeVolumeName(input.threadId);
        const antigravityVolume = antigravityVolumeName(input.threadId);
        const gitdirVolume = gitdirVolumeName(input.threadId);

        const caDir = yield* writeCABundle(input.threadId, input.caPem);
        const { passwdPath, groupPath } = yield* ContainerToolsVolume.ensureIdentityFiles(
          paths,
          input.threadId,
          identity.uid,
          identity.gid,
        );

        // Unconditional root stub normalization in pinned image (+ bind-mode Git seeding).
        const initResult = yield* ContainerVolumeInit.prepareThreadVolumes({
          conn: connection,
          threadId: input.threadId,
          projectId: input.projectId,
          pinnedImage: DEFAULT_CONTAINER_IMAGE,
          workspaceMode,
          workspaceVolume,
          workspaceSeededAt: input.workspaceSeededAt ?? null,
          homeVolume,
          claudeVolume,
          codexVolume,
          opencodeVolume,
          antigravityVolume,
          gitdirVolume,
          hostObjectsDir: isVolumeMode ? null : input.hostObjectsDir,
          stateDir: paths.stateDir,
          passwdPath,
          groupPath,
          baseCommit: input.baseCommit,
          threadBranch: input.threadBranch ?? null,
          sanitizedRemotes: input.sanitizedRemotes ?? [],
          identity,
          existingVolumeLayout: input.existingVolumeLayout ?? 0,
          gitdirSeededAt: input.gitdirSeededAt ?? null,
          hooks: {
            runtimeLabels,
            recordRuntimeResource,
            updateRuntimeResourceId,
            forgetRuntimeResource,
            onTransportError: () => invalidateEngineQualification(connection.endpoint.socketPath),
          },
        });

        // Re-verify shared folder realpath + (dev, ino) immediately before container create (Server v2 §11.1).
        for (const folder of validatedFolders) {
          const rechecked = yield* Effect.tryPromise({
            try: async () => {
              const real = await NodeFSP.realpath(folder.source);
              const st = await NodeFSP.stat(real);
              return { real, isDirectory: st.isDirectory(), dev: st.dev, ino: st.ino };
            },
            catch: () =>
              new ContainerOperationError({
                operation: "recheckSharedFolder",
                detail: `Shared folder ${folder.source} disappeared before container create.`,
              }),
          });
          if (
            !rechecked.isDirectory ||
            rechecked.real !== folder.source ||
            rechecked.dev !== folder.dev ||
            rechecked.ino !== folder.ino
          ) {
            return yield* new ContainerOperationError({
              operation: "recheckSharedFolder",
              detail: `Shared folder ${folder.source} changed identity (dev/ino) before container create.`,
            });
          }
        }

        const containerName = threadContainerName(input.threadId, input.generation);

        const workspaceMounts: ReadonlyArray<Record<string, unknown>> = isVolumeMode
          ? [
              // Decision D1: single named workspace volume, zero Host project-data or object binds.
              {
                Type: "volume",
                Source: workspaceVolume!,
                Target: "/workspace",
                ReadOnly: false,
                VolumeOptions: { NoCopy: true },
              },
              {
                Type: "bind",
                Source: input.hostGitPointerFile,
                Target: "/workspace/.git",
                ReadOnly: true,
              },
            ]
          : [
              {
                Type: "bind",
                Source: input.worktreePath!,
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
                Source: input.hostObjectsDir!,
                Target: "/noli/git-objects",
                ReadOnly: true,
              },
            ];

        const baseHostConfig = {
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
            ...workspaceMounts,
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
            ...(input.inputsDir === undefined
              ? []
              : [
                  {
                    Type: "bind",
                    Source: input.inputsDir,
                    Target: CONTAINER_INPUTS_DIR,
                    ReadOnly: true,
                  },
                ]),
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
              // Dedicated mountpoint volume defeats rename(`.claude`) overlay bypasses (Server v2 §0.1).
              Type: "volume",
              Source: claudeVolume,
              Target: CONTAINER_CLAUDE_MOUNT_ROOT,
              ReadOnly: false,
              VolumeOptions: { NoCopy: true },
            },
            {
              Type: "volume",
              Source: codexVolume,
              Target: CONTAINER_CODEX_MOUNT_ROOT,
              ReadOnly: false,
              VolumeOptions: { NoCopy: true },
            },
            {
              // Dedicated OpenCode config volume defeats rename(`.config/opencode`) overlay bypasses (M2 Invariant #3).
              Type: "volume",
              Source: opencodeVolume,
              Target: CONTAINER_OPENCODE_MOUNT_ROOT,
              ReadOnly: false,
              VolumeOptions: { NoCopy: true },
            },
            {
              // Dedicated Antigravity home volume defeats rename(`antigravity-acp`) overlay bypasses (M2 Invariant #3).
              Type: "volume",
              Source: antigravityVolume,
              Target: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
              ReadOnly: false,
              VolumeOptions: { NoCopy: true },
            },
            ...(input.overlayMounts ?? []).map((overlay) => ({
              Type: "bind",
              Source: overlay.source,
              Target: overlay.target,
              ReadOnly: true,
            })),
            {
              Type: "volume",
              Source: gitdirVolume,
              Target: "/noli/gitdir",
              ReadOnly: false,
              VolumeOptions: { NoCopy: true },
            },
          ],
        };
        const threadMeta = ContainerPaths.threadMetadataPaths(paths.stateDir, input.threadId);
        const hostConfig =
          engineProfile !== undefined
            ? yield* ContainerEnginePolicy.containerHostConfig(
                engineProfile,
                "work",
                baseHostConfig,
                [threadMeta.directory],
              )
            : baseHostConfig;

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
          HostConfig: hostConfig,
        };

        const sendCreate = () =>
          connection
            .send(
              "createThreadContainer",
              "POST",
              `/containers/create?name=${encodeURIComponent(containerName)}`,
              createBody,
            )
            .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));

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
          .send(
            "startThreadContainer",
            "POST",
            `/containers/${encodeURIComponent(containerId)}/start`,
          )
          .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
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
          claudeVolume,
          codexVolume,
          opencodeVolume,
          antigravityVolume,
          workspaceVolume,
          gitdirVolume,
          volumeLayout: initResult.volumeLayout,
          gitdirSeededAt: initResult.gitdirSeededAt,
          identity,
        } satisfies CreatedThreadContainer;
      }),
    );
  });

  const createAndStartGitInspectContainer = Effect.fn(
    "ContainerRuntime.createAndStartGitInspectContainer",
  )(function* (input: CreateGitInspectContainerInput) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection, engineProfile, identity } = yield* connectEngine(
          input.expectedEngineId,
          {
            requireExpected: true,
            workspaceMode: input.hostObjectsDir === null ? "volume" : "bind_worktree",
          },
        );
        // Inspection always uses Noli's pinned image, never user overrides (Server v2 §16.1).
        yield* ensureImage(connection, DEFAULT_CONTAINER_IMAGE);
        const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);

        const inspectName = input.containerNameOverride ?? gitInspectContainerName(input.threadId);
        const role = input.containerNameOverride !== undefined ? "pool-c-inspect" : "git-inspect";
        const helperMeta = ContainerPaths.helperMetadataPaths(
          paths.stateDir,
          input.threadId,
          inspectName,
        );

        let keepHelperMeta = false;
        return yield* Effect.ensuring(
          Effect.gen(function* () {
            const { passwdPath, groupPath } = yield* ContainerToolsVolume.writeIdentityFilesAt(
              helperMeta.passwdPath,
              helperMeta.groupPath,
              identity.uid,
              identity.gid,
            );

            const baseHostConfig = {
              NetworkMode: "none",
              CapDrop: ["ALL"],
              CapAdd: ["KILL"],
              SecurityOpt: ["no-new-privileges:true"],
              ReadonlyRootfs: true,
              PidsLimit: 128,
              Memory: 512 * 1024 * 1024,
              Tmpfs: { "/tmp": "rw,nosuid,nodev,size=64m" },
              Mounts: [
                ...(input.hostObjectsDir === null
                  ? []
                  : [
                      {
                        Type: "bind",
                        Source: input.hostObjectsDir,
                        Target: "/noli/git-objects",
                        ReadOnly: true,
                      },
                    ]),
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
            };
            const hostConfig =
              engineProfile !== undefined
                ? yield* ContainerEnginePolicy.containerHostConfig(
                    engineProfile,
                    "inspect",
                    baseHostConfig,
                    [helperMeta.directory],
                  )
                : baseHostConfig;

            yield* removeConflictingOrphan(connection, inspectName, input.threadId, role);
            yield* recordRuntimeResource({
              engineId: connection.info.id,
              kind: "container",
              name: inspectName,
              role,
              threadId: input.threadId,
              dockerId: null,
            });

            const createResp = yield* connection
              .send(
                "createGitInspectContainer",
                "POST",
                `/containers/create?name=${encodeURIComponent(inspectName)}`,
                {
                  Image: DEFAULT_CONTAINER_IMAGE,
                  User: "0:0",
                  WorkingDir: "/tmp",
                  Entrypoint: ["/noli/bin/noli-bridge", "init"],
                  Labels: runtimeLabels(role, input.threadId),
                  HostConfig: hostConfig,
                },
              )
              .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));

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
              .pipe(
                Effect.mapError(mapEngineError(connection.endpoint.socketPath)),
                Effect.onInterrupt(() =>
                  connection
                    .send(
                      "cleanupInterruptedGitInspect",
                      "DELETE",
                      `/containers/${encodeURIComponent(containerId)}?force=true`,
                    )
                    .pipe(
                      Effect.flatMap((r) =>
                        r.status < 300 || r.status === 404
                          ? forgetRuntimeResource({
                              engineId: connection.info.id,
                              kind: "container",
                              name: inspectName,
                            })
                          : Effect.void,
                      ),
                      Effect.ignore,
                    ),
                ),
              );
            if (startResp.status >= 300 && startResp.status !== 304) {
              const cleaned = yield* connection
                .send(
                  "cleanupFailedGitInspect",
                  "DELETE",
                  `/containers/${encodeURIComponent(containerId)}?force=true`,
                )
                .pipe(
                  Effect.map((r) => r.status < 300 || r.status === 404),
                  Effect.orElseSucceed(() => false),
                );
              if (cleaned) {
                yield* forgetRuntimeResource({
                  engineId: connection.info.id,
                  kind: "container",
                  name: inspectName,
                });
              }
              return yield* new ContainerOperationError({
                operation: "startGitInspectContainer",
                detail: `Failed to start git-inspect container (HTTP ${startResp.status}).`,
              });
            }

            keepHelperMeta = true;
            helperMetadataDirByContainerId.set(containerId, helperMeta.directory);
            return {
              containerId,
              dockerEndpoint: connection.endpoint.socketPath,
              identity,
              helperMetadataDir: helperMeta.directory,
            } satisfies CreatedGitInspectContainer;
          }),
          Effect.suspend(() =>
            keepHelperMeta ? Effect.void : removeDirectoryQuiet(helperMeta.directory),
          ),
        );
      }),
    );
  });

  const createAndStartWorkspaceInspectContainer = Effect.fn(
    "ContainerRuntime.createAndStartWorkspaceInspectContainer",
  )(function* (input: CreateWorkspaceInspectContainerInput) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const isVolumeInspect =
          input.workspaceVolume !== undefined && input.workspaceVolume !== null;
        if (isVolumeInspect) {
          if (input.worktreePath !== null || input.hostObjectsDir !== null) {
            return yield* new ContainerOperationError({
              operation: "createWorkspaceInspectContainer",
              detail:
                "Volume workspace inspection must not bind a Host worktree or Host Git objects directory.",
            });
          }
        } else if (input.worktreePath === null) {
          return yield* new ContainerOperationError({
            operation: "createWorkspaceInspectContainer",
            detail: "Workspace inspection requires either a worktreePath or workspaceVolume.",
          });
        }

        const { connection, engineProfile, identity } = yield* connectEngine(
          input.expectedEngineId,
          {
            requireExpected: true,
            workspaceMode: isVolumeInspect ? "volume" : "bind_worktree",
          },
        );
        yield* ensureImage(connection, DEFAULT_CONTAINER_IMAGE);
        const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);

        const inspectName =
          input.containerNameOverride ?? workspaceInspectContainerName(input.threadId);
        const inspectRole: ContainerInspectOrphanRole = isVolumeInspect
          ? "volume-inspect"
          : "workspace-inspect";
        const helperMeta = ContainerPaths.helperMetadataPaths(
          paths.stateDir,
          input.threadId,
          inspectName,
        );

        let keepHelperMeta = false;
        return yield* Effect.ensuring(
          Effect.gen(function* () {
            const { passwdPath, groupPath } = yield* ContainerToolsVolume.writeIdentityFilesAt(
              helperMeta.passwdPath,
              helperMeta.groupPath,
              identity.uid,
              identity.gid,
            );
            const helperGitPointer = yield* writeHelperGitPointer(helperMeta.gitPointerPath);

            const baseHostConfig = {
              NetworkMode: "none",
              CapDrop: ["ALL"],
              CapAdd: ["KILL"],
              SecurityOpt: ["no-new-privileges:true"],
              ReadonlyRootfs: true,
              PidsLimit: 128,
              Memory: 512 * 1024 * 1024,
              Tmpfs: { "/tmp": "rw,nosuid,nodev,size=64m" },
              Mounts: [
                ...(isVolumeInspect
                  ? [
                      {
                        Type: "volume",
                        Source: input.workspaceVolume!,
                        Target: "/workspace",
                        ReadOnly: true,
                        VolumeOptions: { NoCopy: true },
                      },
                    ]
                  : [
                      {
                        Type: "bind",
                        Source: input.worktreePath!,
                        Target: "/workspace",
                        ReadOnly: true,
                      },
                    ]),
                {
                  Type: "bind",
                  Source: helperGitPointer,
                  Target: "/workspace/.git",
                  ReadOnly: true,
                },
                ...(input.hostObjectsDir === null
                  ? []
                  : [
                      {
                        Type: "bind",
                        Source: input.hostObjectsDir,
                        Target: "/noli/git-objects",
                        ReadOnly: true,
                      },
                    ]),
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
            };
            const hostConfig =
              engineProfile !== undefined
                ? yield* ContainerEnginePolicy.containerHostConfig(
                    engineProfile,
                    "inspect",
                    baseHostConfig,
                    [helperMeta.directory],
                  )
                : baseHostConfig;

            yield* removeConflictingOrphan(connection, inspectName, input.threadId, inspectRole);
            yield* recordRuntimeResource({
              engineId: connection.info.id,
              kind: "container",
              name: inspectName,
              role: inspectRole,
              threadId: input.threadId,
              dockerId: null,
            });

            const createResp = yield* connection
              .send(
                "createWorkspaceInspectContainer",
                "POST",
                `/containers/create?name=${encodeURIComponent(inspectName)}`,
                {
                  Image: DEFAULT_CONTAINER_IMAGE,
                  User: "0:0",
                  WorkingDir: "/workspace",
                  Env: ["GIT_OPTIONAL_LOCKS=0"],
                  Entrypoint: ["/noli/bin/noli-bridge", "init"],
                  Labels: runtimeLabels(inspectRole, input.threadId),
                  HostConfig: hostConfig,
                },
              )
              .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));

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
                operation: "createWorkspaceInspectContainer",
                detail: `Docker returned HTTP ${createResp.status} creating workspace-inspect container.`,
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
                "startWorkspaceInspectContainer",
                "POST",
                `/containers/${encodeURIComponent(containerId)}/start`,
              )
              .pipe(
                Effect.mapError(mapEngineError(connection.endpoint.socketPath)),
                Effect.onInterrupt(() =>
                  connection
                    .send(
                      "cleanupInterruptedWorkspaceInspect",
                      "DELETE",
                      `/containers/${encodeURIComponent(containerId)}?force=true`,
                    )
                    .pipe(
                      Effect.flatMap((r) =>
                        r.status < 300 || r.status === 404
                          ? forgetRuntimeResource({
                              engineId: connection.info.id,
                              kind: "container",
                              name: inspectName,
                            })
                          : Effect.void,
                      ),
                      Effect.ignore,
                    ),
                ),
              );
            if (startResp.status >= 300 && startResp.status !== 304) {
              const cleaned = yield* connection
                .send(
                  "cleanupFailedWorkspaceInspect",
                  "DELETE",
                  `/containers/${encodeURIComponent(containerId)}?force=true`,
                )
                .pipe(
                  Effect.map((r) => r.status < 300 || r.status === 404),
                  Effect.orElseSucceed(() => false),
                );
              if (cleaned) {
                yield* forgetRuntimeResource({
                  engineId: connection.info.id,
                  kind: "container",
                  name: inspectName,
                });
              }
              return yield* new ContainerOperationError({
                operation: "startWorkspaceInspectContainer",
                detail: `Failed to start workspace-inspect container (HTTP ${startResp.status}).`,
              });
            }

            keepHelperMeta = true;
            helperMetadataDirByContainerId.set(containerId, helperMeta.directory);
            return {
              containerId,
              dockerEndpoint: connection.endpoint.socketPath,
              identity,
              helperMetadataDir: helperMeta.directory,
            } satisfies CreatedGitInspectContainer;
          }),
          Effect.suspend(() =>
            keepHelperMeta ? Effect.void : removeDirectoryQuiet(helperMeta.directory),
          ),
        );
      }),
    );
  });

  const verifyVolumesExist = Effect.fn("ContainerRuntime.verifyVolumesExist")(function* (
    volumeNames: ReadonlyArray<string>,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
        const existing: Array<string> = [];
        const missing: Array<string> = [];
        for (const name of volumeNames) {
          const resp = yield* connection
            .send("inspectVolumeExists", "GET", `/volumes/${encodeURIComponent(name)}`)
            .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
          if (resp.status === 200) {
            existing.push(name);
          } else if (resp.status === 404) {
            missing.push(name);
          } else {
            return yield* new ContainerOperationError({
              operation: "verifyVolumesExist",
              detail: `Docker returned HTTP ${resp.status} inspecting volume ${name}.`,
            });
          }
        }
        return {
          engineId: connection.info.id,
          existing,
          missing,
        } satisfies VolumeExistenceReport;
      }),
    );
  });

  const createAndStartSeedContainer = Effect.fn("ContainerRuntime.createAndStartSeedContainer")(
    function* (input: CreateSeedHelperContainerInput) {
      return yield* trackEngineOperation(
        Effect.gen(function* () {
          const { connection, engineProfile, identity } = yield* connectEngine(
            input.expectedEngineId,
            {
              ...(input.recreateVolumes === true ? { requireExpected: true } : {}),
              workspaceMode: "volume",
            },
          );
          // Seeding always uses Noli's pinned image, never user overrides (Plan §6.2 & Addendum §3).
          yield* ensureImage(connection, DEFAULT_CONTAINER_IMAGE);
          const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);

          // Before recreating interrupted volumes, force-remove any crashed seed/chown helper
          // containers still referencing those volumes so Docker does not return HTTP 409.
          if (input.recreateVolumes === true) {
            const defaultSeedName = workspaceSeedContainerName(input.threadId);
            const removedDefault = yield* removeConflictingOrphan(
              connection,
              defaultSeedName,
              input.threadId,
              "workspace-seed",
            );
            if (!removedDefault) {
              return yield* new ContainerOperationError({
                operation: "recreateSeedVolume",
                detail: `Could not remove leftover seed helper container ${defaultSeedName} before recreating volumes.`,
              });
            }
            yield* removeDirectoryQuiet(
              ContainerPaths.helperMetadataPaths(paths.stateDir, input.threadId, defaultSeedName)
                .directory,
            );
            yield* forgetRuntimeResource({
              engineId: connection.info.id,
              kind: "container",
              name: defaultSeedName,
            });
            if (Option.isSome(containerStore)) {
              const registered = yield* containerStore.value
                .listRuntimeResources(connection.info.id)
                .pipe(Effect.orElseSucceed(() => []));
              for (const res of registered) {
                if (
                  res.threadId !== input.threadId ||
                  res.kind !== "container" ||
                  (res.role !== "workspace-seed" && res.role !== "seed-chown")
                ) {
                  continue;
                }
                const removed = yield* removeConflictingOrphan(
                  connection,
                  res.name,
                  input.threadId,
                  res.role,
                );
                if (!removed) {
                  return yield* new ContainerOperationError({
                    operation: "recreateSeedVolume",
                    detail: `Could not remove leftover ${res.role} container ${res.name} before recreating interrupted seed volumes.`,
                  });
                }
                yield* removeDirectoryQuiet(
                  ContainerPaths.helperMetadataPaths(paths.stateDir, input.threadId, res.name)
                    .directory,
                );
                yield* forgetRuntimeResource({
                  engineId: connection.info.id,
                  kind: "container",
                  name: res.name,
                });
              }
            }
          }

          const volumeSpecs = [
            [input.workspaceVolume, "workspace"],
            [input.gitdirVolume, "gitdir"],
          ] as const;

          // Register volumes in container_runtime_resources BEFORE creation (Addendum §3).
          for (const [name, role] of volumeSpecs) {
            yield* recordRuntimeResource({
              engineId: connection.info.id,
              kind: "volume",
              name,
              role: `thread-${role}-volume`,
              threadId: input.threadId,
              dockerId: name,
            });
            if (input.recreateVolumes === true) {
              const removed = yield* connection
                .send(
                  "removeInterruptedSeedVolume",
                  "DELETE",
                  `/volumes/${encodeURIComponent(name)}?force=true`,
                )
                .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
              if (removed.status >= 300 && removed.status !== 404) {
                return yield* new ContainerOperationError({
                  operation: "recreateSeedVolume",
                  detail: `Docker returned HTTP ${removed.status} removing interrupted volume ${name}.`,
                });
              }
            }
            const existing = yield* connection
              .send("inspectSeedVolume", "GET", `/volumes/${encodeURIComponent(name)}`)
              .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
            if (existing.status === 404) {
              const created = yield* connection
                .send("createSeedVolume", "POST", "/volumes/create", {
                  Name: name,
                  Labels: runtimeLabels("thread-volume", input.threadId, {
                    "noli.role": role,
                    "noli.project_id": input.projectId,
                  }),
                })
                .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
              if (created.status >= 300) {
                return yield* new ContainerOperationError({
                  operation: "createSeedVolume",
                  detail: `Docker returned HTTP ${created.status} creating volume ${name}.`,
                });
              }
            } else if (existing.status !== 200) {
              return yield* new ContainerOperationError({
                operation: "inspectSeedVolume",
                detail: `Docker returned HTTP ${existing.status} inspecting volume ${name}.`,
              });
            }
          }

          // Pinned-image root ownership init ONLY (never runs git as root!).
          yield* ContainerVolumeInit.runEphemeralInitContainer({
            conn: connection,
            threadId: input.threadId,
            role: "seed-chown",
            containerRole: "volume_init",
            pinnedImage: DEFAULT_CONTAINER_IMAGE,
            user: "0:0",
            env: [`NOLI_UID=${identity.uid}`, `NOLI_GID=${identity.gid}`],
            script: [
              "set -eu",
              "mkdir -p -- /noli/gitdir/objects/info /noli/gitdir/objects/pack /noli/gitdir/refs/heads /noli/gitdir/refs/tags",
              'chown -hR "$NOLI_UID:$NOLI_GID" /noli/workspace-vol /noli/gitdir',
              "chmod 0700 /noli/gitdir",
            ].join("\n"),
            capAdd: ["CHOWN", "FOWNER", "DAC_OVERRIDE"],
            mounts: [
              {
                Type: "volume",
                Source: input.workspaceVolume,
                Target: "/noli/workspace-vol",
                VolumeOptions: { NoCopy: true },
              },
              {
                Type: "volume",
                Source: input.gitdirVolume,
                Target: "/noli/gitdir",
                VolumeOptions: { NoCopy: true },
              },
            ],
            hooks: {
              runtimeLabels,
              recordRuntimeResource,
              updateRuntimeResourceId,
              forgetRuntimeResource,
              onTransportError: () => invalidateEngineQualification(connection.endpoint.socketPath),
            },
          });

          const seedName =
            input.containerNameOverride ?? workspaceSeedContainerName(input.threadId);
          const helperMeta = ContainerPaths.helperMetadataPaths(
            paths.stateDir,
            input.threadId,
            seedName,
          );

          let keepHelperMeta = false;
          return yield* Effect.ensuring(
            Effect.gen(function* () {
              const { passwdPath, groupPath } = yield* ContainerToolsVolume.writeIdentityFilesAt(
                helperMeta.passwdPath,
                helperMeta.groupPath,
                identity.uid,
                identity.gid,
              );

              const baseHostConfig = {
                NetworkMode: "none",
                CapDrop: ["ALL"],
                CapAdd: ["KILL"],
                SecurityOpt: ["no-new-privileges:true"],
                ReadonlyRootfs: true,
                PidsLimit: 256,
                Memory: 1024 * 1024 * 1024,
                Tmpfs: { "/tmp": "rw,nosuid,nodev,size=256m" },
                Mounts: [
                  {
                    Type: "volume",
                    Source: input.workspaceVolume,
                    Target: "/workspace",
                    ReadOnly: false,
                    VolumeOptions: { NoCopy: true },
                  },
                  {
                    Type: "volume",
                    Source: input.gitdirVolume,
                    Target: "/noli/gitdir",
                    ReadOnly: false,
                    VolumeOptions: { NoCopy: true },
                  },
                  {
                    Type: "volume",
                    Source: toolsVolume,
                    Target: "/noli/bin",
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
                ],
              };
              const hostConfig =
                engineProfile !== undefined
                  ? yield* ContainerEnginePolicy.containerHostConfig(
                      engineProfile,
                      "seed",
                      baseHostConfig,
                      [helperMeta.directory],
                    )
                  : baseHostConfig;

              yield* removeConflictingOrphan(
                connection,
                seedName,
                input.threadId,
                "workspace-seed",
              );
              yield* recordRuntimeResource({
                engineId: connection.info.id,
                kind: "container",
                name: seedName,
                role: "workspace-seed",
                threadId: input.threadId,
                dockerId: null,
              });

              // Network-disabled pinned seed helper mounting ONLY owned volumes + tools + passwd/group.
              // ZERO Host project-data binds! All Git commands execute via broker as harnessUser.
              const createResp = yield* connection
                .send(
                  "createWorkspaceSeedContainer",
                  "POST",
                  `/containers/create?name=${encodeURIComponent(seedName)}`,
                  {
                    Image: DEFAULT_CONTAINER_IMAGE,
                    User: "0:0",
                    WorkingDir: "/workspace",
                    Entrypoint: ["/noli/bin/noli-bridge", "init"],
                    Labels: runtimeLabels("workspace-seed", input.threadId, {
                      "noli.project_id": input.projectId,
                    }),
                    HostConfig: hostConfig,
                  },
                )
                .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));

              const containerId =
                typeof record(createResp.body).Id === "string"
                  ? (record(createResp.body).Id as string)
                  : null;
              if (createResp.status >= 300 || containerId === null) {
                yield* forgetRuntimeResource({
                  engineId: connection.info.id,
                  kind: "container",
                  name: seedName,
                });
                return yield* new ContainerOperationError({
                  operation: "createWorkspaceSeedContainer",
                  detail: `Docker returned HTTP ${createResp.status} creating workspace-seed container.`,
                });
              }
              yield* updateRuntimeResourceId({
                engineId: connection.info.id,
                kind: "container",
                name: seedName,
                dockerId: containerId,
              });

              const startResp = yield* connection
                .send(
                  "startWorkspaceSeedContainer",
                  "POST",
                  `/containers/${encodeURIComponent(containerId)}/start`,
                )
                .pipe(
                  Effect.mapError(mapEngineError(connection.endpoint.socketPath)),
                  Effect.onInterrupt(() =>
                    connection
                      .send(
                        "cleanupInterruptedWorkspaceSeed",
                        "DELETE",
                        `/containers/${encodeURIComponent(containerId)}?force=true`,
                      )
                      .pipe(
                        Effect.flatMap((r) =>
                          r.status < 300 || r.status === 404
                            ? forgetRuntimeResource({
                                engineId: connection.info.id,
                                kind: "container",
                                name: seedName,
                              })
                            : Effect.void,
                        ),
                        Effect.ignore,
                      ),
                  ),
                );
              if (startResp.status >= 300 && startResp.status !== 304) {
                const cleaned = yield* connection
                  .send(
                    "cleanupFailedWorkspaceSeed",
                    "DELETE",
                    `/containers/${encodeURIComponent(containerId)}?force=true`,
                  )
                  .pipe(
                    Effect.map((r) => r.status < 300 || r.status === 404),
                    Effect.orElseSucceed(() => false),
                  );
                if (cleaned) {
                  yield* forgetRuntimeResource({
                    engineId: connection.info.id,
                    kind: "container",
                    name: seedName,
                  });
                }
                return yield* new ContainerOperationError({
                  operation: "startWorkspaceSeedContainer",
                  detail: `Failed to start workspace-seed container (HTTP ${startResp.status}).`,
                });
              }

              keepHelperMeta = true;
              helperMetadataDirByContainerId.set(containerId, helperMeta.directory);
              return {
                containerId,
                engineId: connection.info.id,
                dockerEndpoint: connection.endpoint.socketPath,
                toolsVolume,
                workspaceVolume: input.workspaceVolume,
                gitdirVolume: input.gitdirVolume,
                identity,
                helperMetadataDir: helperMeta.directory,
              } satisfies CreatedSeedHelperContainer;
            }),
            Effect.suspend(() =>
              keepHelperMeta ? Effect.void : removeDirectoryQuiet(helperMeta.directory),
            ),
          );
        }),
      );
    },
  );

  const removeGitInspectOrphan = Effect.fn("ContainerRuntime.removeGitInspectOrphan")(function* (
    threadId: ThreadId,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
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
        yield* removeDirectoryQuiet(
          ContainerPaths.helperMetadataPaths(paths.stateDir, threadId, inspectName).directory,
        );
        const pooledName = pooledClassCInspectContainerName(threadId);
        yield* removeConflictingOrphan(connection, pooledName, threadId, "pool-c-inspect");
        yield* forgetRuntimeResource({
          engineId: connection.info.id,
          kind: "container",
          name: pooledName,
        });
        yield* removeDirectoryQuiet(
          ContainerPaths.helperMetadataPaths(paths.stateDir, threadId, pooledName).directory,
        );
      }),
    );
  });

  const currentToolsVolumeName = Effect.fn("ContainerRuntime.currentToolsVolumeName")(function* (
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId);
        const { volumeName } = yield* tools.ensureToolsVolume(connection);
        return volumeName;
      }),
    );
  });

  const removeWorkspaceInspectOrphan = Effect.fn("ContainerRuntime.removeWorkspaceInspectOrphan")(
    function* (threadId: ThreadId, expectedEngineId?: ExpectedContainerEngine) {
      return yield* trackEngineOperation(
        Effect.gen(function* () {
          const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
          const inspectName = workspaceInspectContainerName(threadId);
          const ok = yield* removeConflictingOrphan(connection, inspectName, threadId, [
            "workspace-inspect",
            "volume-inspect",
          ]);
          if (!ok) {
            return yield* new ContainerOperationError({
              operation: "removeWorkspaceInspectOrphan",
              detail: `Could not remove leftover workspace-inspect container for thread ${threadId}.`,
            });
          }
          yield* forgetRuntimeResource({
            engineId: connection.info.id,
            kind: "container",
            name: inspectName,
          });
          yield* removeDirectoryQuiet(
            ContainerPaths.helperMetadataPaths(paths.stateDir, threadId, inspectName).directory,
          );
        }),
      );
    },
  );

  const removeRegisteredInspectOrphan = Effect.fn("ContainerRuntime.removeRegisteredInspectOrphan")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly containerName: string;
      readonly role: ContainerInspectOrphanRole;
      readonly expectedEngineId?: ExpectedContainerEngine;
    }) {
      return yield* trackEngineOperation(
        Effect.gen(function* () {
          const { connection } = yield* connectEngine(input.expectedEngineId, {
            requireExpected: true,
          });
          const ok = yield* removeConflictingOrphan(
            connection,
            input.containerName,
            input.threadId,
            input.role,
          );
          if (!ok) {
            return yield* new ContainerOperationError({
              operation: "removeRegisteredInspectOrphan",
              detail: `Could not remove leftover ${input.role} container ${input.containerName} for thread ${input.threadId}.`,
            });
          }
          yield* forgetRuntimeResource({
            engineId: connection.info.id,
            kind: "container",
            name: input.containerName,
          });
          yield* removeDirectoryQuiet(
            ContainerPaths.helperMetadataPaths(paths.stateDir, input.threadId, input.containerName)
              .directory,
          );
        }),
      );
    },
  );

  const startExistingContainer = Effect.fn("ContainerRuntime.startExistingContainer")(function* (
    containerId: string,
    expectedEngineId?: ExpectedContainerEngine,
  ): Effect.fn.Return<
    StartExistingContainerResult,
    ContainerEngineUnavailable | ContainerOperationError
  > {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection, identity } = yield* connectEngine(expectedEngineId, {
          requireExpected: true,
        });
        const startResp = yield* connection
          .send(
            "startThreadContainer",
            "POST",
            `/containers/${encodeURIComponent(containerId)}/start`,
          )
          .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
        if (startResp.status === 404) {
          return { status: "not_found" } as const;
        }
        if (startResp.status >= 300 && startResp.status !== 304) {
          return yield* new ContainerOperationError({
            operation: "startExistingContainer",
            detail: `Failed to start container (HTTP ${startResp.status}).`,
          });
        }
        return {
          status: "started",
          dockerEndpoint: connection.endpoint.socketPath,
          identity,
        } as const;
      }),
    );
  });

  const stopContainer = Effect.fn("ContainerRuntime.stopContainer")(function* (
    containerId: string,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
        const resp = yield* connection
          .send(
            "stopThreadContainer",
            "POST",
            `/containers/${encodeURIComponent(containerId)}/stop?t=5`,
          )
          .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
        if (resp.status >= 300 && resp.status !== 304 && resp.status !== 404) {
          return yield* new ContainerOperationError({
            operation: "stopContainer",
            detail: `Docker returned HTTP ${resp.status} stopping container ${containerId}.`,
          });
        }
      }),
    );
  });

  const removeContainer = Effect.fn("ContainerRuntime.removeContainer")(function* (
    containerId: string,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    const helperDir = helperMetadataDirByContainerId.get(containerId);
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
        const resp = yield* connection
          .send(
            "removeThreadContainer",
            "DELETE",
            `/containers/${encodeURIComponent(containerId)}?force=true`,
          )
          .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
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
        // Only remove helper metadata after the container is confirmed removed or 404.
        helperMetadataDirByContainerId.delete(containerId);
        if (helperDir !== undefined) {
          yield* removeDirectoryQuiet(helperDir);
        }
      }),
    );
  });

  const removeVolumes = Effect.fn("ContainerRuntime.removeVolumes")(function* (
    volumeNames: ReadonlyArray<string>,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    if (volumeNames.length === 0) return;
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
        for (const name of volumeNames) {
          const resp = yield* connection
            .send("removeThreadVolume", "DELETE", `/volumes/${encodeURIComponent(name)}?force=true`)
            .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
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
      }),
    );
  });

  const verifyContainerAbsent = Effect.fn("ContainerRuntime.verifyContainerAbsent")(function* (
    containerId: string,
    expectedEngineId?: ExpectedContainerEngine,
  ) {
    return yield* trackEngineOperation(
      Effect.gen(function* () {
        const { connection } = yield* connectEngine(expectedEngineId, { requireExpected: true });
        const resp = yield* connection
          .send(
            "verifyContainerAbsent",
            "GET",
            `/containers/${encodeURIComponent(containerId)}/json`,
          )
          .pipe(Effect.mapError(mapEngineError(connection.endpoint.socketPath)));
        return resp.status === 404;
      }),
    );
  });

  const inspectContainerMetadata = Effect.fn("ContainerRuntime.inspectContainerMetadata")(
    function* (
      containerId: string,
      expectedEngineId?: ExpectedContainerEngine,
    ): Effect.fn.Return<ContainerInspectMetadata> {
      return yield* trackEngineOperation(
        Effect.gen(function* () {
          const connected = yield* connectEngine(expectedEngineId, { requireExpected: true }).pipe(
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
        }),
      );
    },
  );

  return ContainerRuntime.of({
    connectEngine,
    hasActiveEngineOperations,
    assertEngineSwitchAllowed,
    withEngineSwitchGuard,
    probeEngineStatus,
    invalidateEngineCache: Effect.fn("ContainerRuntime.invalidateEngineCache")(() =>
      Effect.sync(() => invalidateEngineQualification()),
    ),
    writeCABundle,
    createAndStartContainer,
    createAndStartGitInspectContainer,
    createAndStartWorkspaceInspectContainer,
    createAndStartSeedContainer,
    verifyVolumesExist,
    removeGitInspectOrphan,
    removeWorkspaceInspectOrphan,
    removeRegisteredInspectOrphan,
    currentToolsVolumeName,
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

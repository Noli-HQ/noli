// oxlint-disable effecttsgo/node-builtin-import -- generates unique ephemeral init container names and cleans up per-helper metadata folders.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";

import type { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import type * as DockerEngine from "../docker/DockerEngine.ts";
import { containerHostConfig, type ContainerRole } from "./ContainerEnginePolicy.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import type * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import { antigravityVolumeInitLines, CONTAINER_OVERLAY_TARGETS } from "./overlayTargets.ts";

/** Volume layout version tracking separate `.claude`, `.codex`, `opencode`, `antigravity` volumes plus `.noli-tmp`. */
export const CURRENT_VOLUME_LAYOUT = 4;

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};

export interface SanitizedContainerRemote {
  readonly name: string;
  readonly fetchUrl: string;
}

export interface VolumeInitIdentity {
  readonly uid: number;
  readonly gid: number;
  readonly harnessUser: string;
}

export interface VolumeInitHooks {
  readonly runtimeLabels: (
    managed: string,
    threadId: ThreadId,
    extra?: Readonly<Record<string, string>>,
  ) => Record<string, string>;
  readonly recordRuntimeResource: (
    row: Omit<ContainerStore.ContainerRuntimeResourceRow, "createdAt">,
  ) => Effect.Effect<void>;
  readonly updateRuntimeResourceId: (input: {
    readonly engineId: string;
    readonly kind: ContainerStore.ContainerRuntimeResourceKind;
    readonly name: string;
    readonly dockerId: string;
  }) => Effect.Effect<void>;
  readonly forgetRuntimeResource: (input: {
    readonly engineId: string;
    readonly kind: ContainerStore.ContainerRuntimeResourceKind;
    readonly name: string;
  }) => Effect.Effect<void>;
  readonly onTransportError?: (() => void) | undefined;
}

const shellQuote = (value: string): string => `'${value.replaceAll("'", "'\\''")}'`;

/**
 * Unconditional root stub normalization script (Server v2 §5.2 & Addendum §3): runs in the pinned
 * base image with no Host `/workspace` bind, granted folders, network, or `git`, replacing
 * symlink/wrong-type stubs (including Fast Mode's `/workspace/.git` stub on `workspace_volume`).
 */
export function buildRootVolumeInitScript(input: {
  readonly needsRecursiveChown: boolean;
  readonly hasWorkspaceVolume?: boolean | undefined;
  readonly chownWorkspaceRecursive?: boolean | undefined;
  readonly hasAntigravityVolume?: boolean | undefined;
}): string {
  const lines: Array<string> = [
    "set -eu",
    // Ensure mountpoint directories inside /noli/home are real directories (never symlinks/files).
    // opencode_volume mounts under ReadonlyRootfs (/noli/opencode-config/opencode) instead of /noli/home.
    "for dir in /noli/home/.claude /noli/home/.codex /noli/home/.noli-tmp; do",
    '  if [ -L "$dir" ] || { [ -e "$dir" ] && [ ! -d "$dir" ]; }; then',
    '    rm -rf -- "$dir"',
    "  fi",
    '  mkdir -p -- "$dir"',
    "done",
    "mkdir -p -- /noli/gitdir/objects/info /noli/gitdir/refs/heads /noli/gitdir/refs/tags",
  ];

  if (input.hasWorkspaceVolume === true) {
    // Addendum §3: unconditionally normalize Fast Mode's `/workspace/.git` bind-mount stub before
    // every container create so a container-planted symlink or directory can never intercept it.
    lines.push(
      "if [ -L /noli/workspace-vol/.git ] || [ -d /noli/workspace-vol/.git ] || { [ -e /noli/workspace-vol/.git ] && [ ! -f /noli/workspace-vol/.git ]; }; then",
      "  rm -rf -- /noli/workspace-vol/.git",
      "fi",
      "if [ ! -e /noli/workspace-vol/.git ]; then : > /noli/workspace-vol/.git; fi",
      'chown -h "$NOLI_UID:$NOLI_GID" /noli/workspace-vol /noli/workspace-vol/.git',
    );
    if (input.chownWorkspaceRecursive === true) {
      lines.push('chown -hR "$NOLI_UID:$NOLI_GID" /noli/workspace-vol');
    }
  }

  // Unconditionally normalize every overlay target stub inside dedicated harness volumes.
  for (const target of CONTAINER_OVERLAY_TARGETS) {
    const volRoot =
      target.harness === "claude"
        ? "/noli/claude-vol"
        : target.harness === "codex"
          ? "/noli/codex-vol"
          : "/noli/opencode-vol";
    const fullPath = `${volRoot}/${target.relativePath}`;
    const q = shellQuote(fullPath);
    if (target.kind === "directory") {
      lines.push(
        `if [ -L ${q} ] || { [ -e ${q} ] && [ ! -d ${q} ]; }; then rm -rf -- ${q}; fi`,
        `mkdir -p -- ${q}`,
        `chown -h "$NOLI_UID:$NOLI_GID" ${q}`,
      );
    } else {
      lines.push(
        `if [ -L ${q} ] || [ -d ${q} ] || { [ -e ${q} ] && [ ! -f ${q} ]; }; then rm -rf -- ${q}; fi`,
        `if [ ! -e ${q} ]; then : > ${q}; fi`,
        `chown -h "$NOLI_UID:$NOLI_GID" ${q}`,
      );
    }
  }

  if (input.needsRecursiveChown) {
    lines.push(
      'chown -hR "$NOLI_UID:$NOLI_GID" /noli/home /noli/claude-vol /noli/codex-vol /noli/opencode-vol /noli/gitdir',
    );
  } else {
    lines.push(
      'chown -h "$NOLI_UID:$NOLI_GID" /noli/home /noli/home/.claude /noli/home/.codex /noli/home/.noli-tmp /noli/claude-vol /noli/codex-vol /noli/opencode-vol /noli/gitdir /noli/gitdir/objects /noli/gitdir/objects/info /noli/gitdir/refs /noli/gitdir/refs/heads /noli/gitdir/refs/tags',
    );
  }
  lines.push(
    "chmod 0700 /noli/home /noli/home/.noli-tmp /noli/claude-vol /noli/codex-vol /noli/opencode-vol /noli/gitdir",
  );
  if (input.hasAntigravityVolume === true) {
    lines.push(...antigravityVolumeInitLines("/noli/antigravity-vol"));
  }
  return lines.join("\n");
}

/**
 * Generates the one-time M1 -> M2 `.claude` volume copy script run as the **harness user**
 * (never root!) when upgrading an existing M1 home volume to per-harness `.claude` volume.
 * Copy errors fail the init container; completion is marked only after all entries succeed.
 */
export function buildLegacyClaudeCopyScript(): string {
  const skipChecks = CONTAINER_OVERLAY_TARGETS.filter((t) => t.harness === "claude")
    .map((t) => `    ${shellQuote(t.relativePath)}) continue ;;`)
    .join("\n");

  return [
    "set -eu",
    "if [ -f /noli/claude-vol/.noli-m1-migrated ]; then exit 0; fi",
    "if [ ! -d /noli/home/.claude ] || [ -L /noli/home/.claude ]; then",
    "  : > /noli/claude-vol/.noli-m1-migrated",
    "  exit 0",
    "fi",
    "for item in /noli/home/.claude/* /noli/home/.claude/.[!.]* /noli/home/.claude/..?*; do",
    '  [ -e "$item" ] || continue',
    '  name=$(basename -- "$item")',
    '  case "$name" in',
    skipChecks,
    "  esac",
    '  if [ ! -e "/noli/claude-vol/$name" ] && [ ! -L "/noli/claude-vol/$name" ]; then',
    '    cp -a -- "$item" "/noli/claude-vol/$name"',
    "  fi",
    "done",
    ": > /noli/claude-vol/.noli-m1-migrated",
  ].join("\n");
}

/**
 * Validates a branch name before using it under `/noli/gitdir/refs/heads/` so path traversal,
 * control chars, or invalid ref syntax can never write outside `refs/heads/`.
 */
export function isValidSeedBranchName(branch: string): boolean {
  const trimmed = branch.trim();
  if (trimmed.length === 0 || trimmed.length > 512) return false;
  if (
    trimmed.startsWith("/") ||
    trimmed.endsWith("/") ||
    trimmed.startsWith(".") ||
    trimmed.endsWith(".") ||
    trimmed.endsWith(".lock") ||
    trimmed.includes("..") ||
    trimmed.includes("//") ||
    trimmed.includes("@{") ||
    trimmed.includes("\\") ||
    /[\x00-\x1f\x7f ~^:?*[\]]/.test(trimmed)
  ) {
    return false;
  }
  return trimmed
    .split("/")
    .every((seg) => seg.length > 0 && !seg.startsWith(".") && !seg.endsWith(".lock"));
}

/**
 * Idempotent non-root home-volume seed script (Server v2 §5.4–§5.5).
 * Runs separately from `git-seed` so `clearHome` always reseeds `.gitconfig` and `.claude.json`.
 */
export function buildHarnessHomeSeedScript(): string {
  return [
    "set -eu",
    "if [ ! -e /noli/home/.gitconfig ] && [ ! -L /noli/home/.gitconfig ]; then",
    '  printf "[safe]\\n\\tdirectory = /workspace\\n" > /noli/home/.gitconfig',
    "fi",
    "if [ ! -e /noli/home/.claude/.claude.json ] && [ ! -L /noli/home/.claude/.claude.json ]; then",
    '  printf "{}\\n" > /noli/home/.claude/.claude.json',
    "fi",
  ].join("\n");
}

/**
 * Builds the harness-user Git seeding script (Server v2 §5.2, §5.5).
 * Preserves existing `HEAD`, branch refs, and index when upgrading an M1 gitdir so commits are
 * never orphaned, while ensuring alternates, core settings, and sanitized remotes are present.
 */
export function buildHarnessGitSeedScript(input: {
  readonly remotes: ReadonlyArray<SanitizedContainerRemote>;
  readonly threadBranch: string | null;
}): string {
  const safeRemotes = input.remotes.filter((r) => /^[A-Za-z0-9._-]+$/.test(r.name));
  const remoteConfigLines: Array<string> = [];
  for (const remote of safeRemotes) {
    remoteConfigLines.push(
      `[remote "${remote.name}"]`,
      `\turl = ${remote.fetchUrl}`,
      `\tfetch = +refs/heads/*:refs/remotes/${remote.name}/*`,
    );
  }
  const gitConfigBody = [
    "[core]",
    "\trepositoryformatversion = 0",
    "\tfilemode = true",
    "\tbare = false",
    "\tworktree = /workspace",
    "\tcheckStat = minimal",
    "\ttrustctime = false",
    "\tfsmonitor = false",
    "[safe]",
    "\tdirectory = /workspace",
    ...remoteConfigLines,
    "",
  ].join("\n");

  const mergeRemoteLines = safeRemotes.flatMap((remote) => [
    `  if ! GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config --get ${shellQuote(`remote.${remote.name}.url`)} >/dev/null 2>&1; then`,
    `    GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config ${shellQuote(`remote.${remote.name}.url`)} ${shellQuote(remote.fetchUrl)}`,
    `    GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config ${shellQuote(`remote.${remote.name}.fetch`)} ${shellQuote(`+refs/heads/*:refs/remotes/${remote.name}/*`)}`,
    "  fi",
  ]);

  const lines: Array<string> = [
    "set -eu",
    "mkdir -p -- /noli/gitdir/objects/info /noli/gitdir/refs/heads /noli/gitdir/refs/tags",
    'printf "/noli/git-objects\\n" > /noli/gitdir/objects/info/alternates',
    "if [ ! -e /noli/gitdir/config ] && [ ! -L /noli/gitdir/config ]; then",
    `cat <<'NOLI_GIT_CFG_EOF' > /noli/gitdir/config\n${gitConfigBody}NOLI_GIT_CFG_EOF`,
    "else",
    "  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config core.worktree /workspace",
    "  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config core.checkStat minimal",
    "  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config core.trustctime false",
    "  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git config --file /noli/gitdir/config core.fsmonitor false",
    ...mergeRemoteLines,
    "fi",
  ];

  const validBranch =
    input.threadBranch !== null && isValidSeedBranchName(input.threadBranch)
      ? input.threadBranch.trim()
      : null;

  // Preserve existing HEAD, branch ref, and index when upgrading an M1 gitdir volume (P0-2).
  // Keep index recovery outside the HEAD guard so a crash/failure in read-tree rebuilds the index on retry.
  lines.push("if [ ! -e /noli/gitdir/HEAD ] && [ ! -L /noli/gitdir/HEAD ]; then");
  if (validBranch !== null) {
    const branchRef = `refs/heads/${validBranch}`;
    lines.push(
      `  branch_dir=$(dirname -- ${shellQuote(`/noli/gitdir/${branchRef}`)})`,
      '  mkdir -p -- "$branch_dir"',
      `  if [ ! -e ${shellQuote(`/noli/gitdir/${branchRef}`)} ]; then`,
      `    printf "%s\\n" "$NOLI_BASE_COMMIT" > ${shellQuote(`/noli/gitdir/${branchRef}`)}`,
      "  fi",
      `  printf "ref: %s\\n" ${shellQuote(branchRef)} > /noli/gitdir/HEAD`,
    );
  } else {
    lines.push('  printf "%s\\n" "$NOLI_BASE_COMMIT" > /noli/gitdir/HEAD');
  }
  lines.push(
    "fi",
    "if [ ! -e /noli/gitdir/index ] && [ ! -L /noli/gitdir/index ]; then",
    "  rm -f /noli/gitdir/index.lock",
    "  GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git -c safe.directory=/noli/gitdir -c core.fsmonitor=false --git-dir=/noli/gitdir read-tree HEAD",
    "fi",
  );
  return lines.join("\n");
}

export const runEphemeralInitContainer = Effect.fn("ContainerVolumeInit.runEphemeralInitContainer")(
  function* (input: {
    readonly conn: DockerEngine.DockerConnection;
    readonly threadId: ThreadId;
    readonly role: string;
    readonly containerRole?: ContainerRole | undefined;
    readonly pinnedImage: string;
    readonly user: string;
    readonly env: ReadonlyArray<string>;
    readonly script: string;
    readonly capAdd: ReadonlyArray<string>;
    readonly mounts: ReadonlyArray<Record<string, unknown>>;
    readonly stateDir?: string | undefined;
    readonly identity?: VolumeInitIdentity | undefined;
    readonly mountIdentity?: boolean | undefined;
    readonly hooks: VolumeInitHooks;
  }) {
    const initName = `noli-${input.role}-${ContainerPaths.containerThreadSlug(input.threadId)}-${NodeCrypto.randomBytes(4).toString("hex")}`;
    const helperMeta =
      input.mountIdentity === true && input.stateDir !== undefined && input.identity !== undefined
        ? ContainerPaths.helperMetadataPaths(input.stateDir, input.threadId, initName)
        : null;
    const cleanupHelperMeta =
      helperMeta === null
        ? Effect.void
        : Effect.promise(() =>
            NodeFSP.rm(helperMeta.directory, { recursive: true, force: true }).catch(() => {}),
          );

    yield* Effect.ensuring(
      Effect.gen(function* () {
        const mounts = [...input.mounts];
        if (helperMeta !== null && input.identity !== undefined) {
          const { passwdPath, groupPath } = yield* ContainerToolsVolume.writeIdentityFilesAt(
            helperMeta.passwdPath,
            helperMeta.groupPath,
            input.identity.uid,
            input.identity.gid,
          );
          mounts.unshift(
            { Type: "bind", Source: passwdPath, Target: "/etc/passwd", ReadOnly: true },
            { Type: "bind", Source: groupPath, Target: "/etc/group", ReadOnly: true },
          );
        }

        const baseHostConfig = {
          NetworkMode: "none",
          CapDrop: ["ALL"],
          ...(input.capAdd.length > 0 ? { CapAdd: input.capAdd } : {}),
          SecurityOpt: ["no-new-privileges:true"],
          ReadonlyRootfs: true,
          PidsLimit: 128,
          Memory: 512 * 1024 * 1024,
          Tmpfs: { "/tmp": "rw,nosuid,nodev,size=64m" },
          Mounts: mounts,
        };
        const hostConfig =
          input.conn.containerEngine?.kind === "profile"
            ? yield* containerHostConfig(
                input.conn.containerEngine.profile,
                input.containerRole ?? "volume_init",
                baseHostConfig,
                helperMeta === null ? [] : [helperMeta.directory],
              )
            : baseHostConfig;

        yield* input.hooks.recordRuntimeResource({
          engineId: input.conn.info.id,
          kind: "container",
          name: initName,
          role: input.role,
          threadId: input.threadId,
          dockerId: null,
        });

        const mapTransportError = (err: { readonly message: string }) => {
          input.hooks.onTransportError?.();
          return new ContainerEngineUnavailable({ reason: err.message });
        };

        const created = yield* input.conn
          .send(
            `create:${input.role}`,
            "POST",
            `/containers/create?name=${encodeURIComponent(initName)}`,
            {
              Image: input.pinnedImage,
              User: input.user,
              Env: input.env,
              Entrypoint: ["/bin/sh", "-c", input.script],
              Labels: input.hooks.runtimeLabels(input.role, input.threadId),
              HostConfig: hostConfig,
            },
          )
          .pipe(Effect.mapError(mapTransportError));

        const containerId =
          typeof record(created.body).Id === "string" ? (record(created.body).Id as string) : null;
        if (created.status >= 300 || containerId === null) {
          yield* input.hooks.forgetRuntimeResource({
            engineId: input.conn.info.id,
            kind: "container",
            name: initName,
          });
          return yield* new ContainerOperationError({
            operation: input.role,
            detail: `Failed to create ${input.role} container (HTTP ${created.status}).`,
          });
        }

        yield* input.hooks.updateRuntimeResourceId({
          engineId: input.conn.info.id,
          kind: "container",
          name: initName,
          dockerId: containerId,
        });

        yield* Effect.ensuring(
          Effect.gen(function* () {
            const started = yield* input.conn
              .send(
                `start:${input.role}`,
                "POST",
                `/containers/${encodeURIComponent(containerId)}/start`,
              )
              .pipe(Effect.mapError(mapTransportError));
            if (started.status >= 300 && started.status !== 304) {
              return yield* new ContainerOperationError({
                operation: input.role,
                detail: `${input.role} container failed to start (HTTP ${started.status}).`,
              });
            }
            // Retry /wait across DockerEngine's 30s per-request timeout while container is still running
            // (up to 6x = 3 minutes) so large recursive chown or read-tree init runs never time out prematurely.
            let exitCode: unknown = null;
            for (let attempt = 0; attempt < 6; attempt += 1) {
              const waited = yield* input.conn
                .send(
                  `wait:${input.role}`,
                  "POST",
                  `/containers/${encodeURIComponent(containerId)}/wait`,
                )
                .pipe(
                  Effect.map((res) => ({ _tag: "done" as const, res })),
                  Effect.catch((err) => Effect.succeed({ _tag: "error" as const, err })),
                );
              if (waited._tag === "done") {
                if (waited.res.status >= 300) {
                  return yield* new ContainerOperationError({
                    operation: input.role,
                    detail: `${input.role} wait returned HTTP ${waited.res.status}.`,
                  });
                }
                exitCode = record(waited.res.body).StatusCode;
                break;
              }
              const inspected = yield* input.conn
                .send(
                  `inspect:${input.role}`,
                  "GET",
                  `/containers/${encodeURIComponent(containerId)}/json`,
                )
                .pipe(Effect.mapError(mapTransportError));
              if (inspected.status !== 200) {
                return yield* mapTransportError(waited.err);
              }
              const state = record(record(inspected.body).State);
              if (state.Running !== true) {
                exitCode = state.ExitCode;
                break;
              }
            }
            if (exitCode !== 0) {
              return yield* new ContainerOperationError({
                operation: input.role,
                detail: `${input.role} exited with status ${String(exitCode ?? "timeout")}.`,
              });
            }
          }),
          input.conn
            .send(
              `remove:${input.role}`,
              "DELETE",
              `/containers/${encodeURIComponent(containerId)}?force=true`,
            )
            .pipe(
              Effect.ignore,
              Effect.andThen(
                input.hooks
                  .forgetRuntimeResource({
                    engineId: input.conn.info.id,
                    kind: "container",
                    name: initName,
                  })
                  .pipe(Effect.ignore),
              ),
            ),
        );
      }),
      cleanupHelperMeta,
    );
  },
);

/**
 * Ensures thread volumes exist, normalizes root mountpoint stubs in the pinned image, and seeds
 * bind-worktree gitdirs as harness user (`ContainerWorkspaceSeed` owns volume-mode seeding).
 */
export const prepareThreadVolumes = Effect.fn("ContainerVolumeInit.prepareThreadVolumes")(
  function* (input: {
    readonly conn: DockerEngine.DockerConnection;
    readonly threadId: ThreadId;
    readonly projectId: ProjectId;
    /** Always Noli's pinned image (never the user's `image` override). */
    readonly pinnedImage: string;
    readonly workspaceMode?: ContainerWorkspaceMode | undefined;
    readonly workspaceVolume?: string | null | undefined;
    readonly workspaceSeededAt?: string | null | undefined;
    readonly homeVolume: string;
    readonly claudeVolume: string;
    readonly codexVolume: string;
    readonly opencodeVolume: string;
    readonly antigravityVolume?: string | null | undefined;
    readonly gitdirVolume: string;
    readonly hostObjectsDir: string | null;
    readonly stateDir?: string | undefined;
    readonly passwdPath: string;
    readonly groupPath: string;
    readonly baseCommit: string;
    readonly threadBranch: string | null;
    readonly sanitizedRemotes: ReadonlyArray<SanitizedContainerRemote>;
    readonly identity: VolumeInitIdentity;
    readonly existingVolumeLayout: number;
    readonly gitdirSeededAt: string | null;
    readonly hooks: VolumeInitHooks;
  }) {
    const workspaceMode: ContainerWorkspaceMode = input.workspaceMode ?? "bind_worktree";
    const isVolumeMode = workspaceMode === "volume";
    if (isVolumeMode && (!input.workspaceVolume || input.workspaceVolume.trim().length === 0)) {
      return yield* new ContainerOperationError({
        operation: "prepareThreadVolumes",
        detail: `Volume workspace mode requires a named workspaceVolume for thread ${input.threadId}.`,
      });
    }
    if (
      isVolumeMode &&
      (input.workspaceSeededAt === null || input.workspaceSeededAt === undefined)
    ) {
      return yield* new ContainerOperationError({
        operation: "prepareThreadVolumes",
        detail: `Inside Docker workspace for thread ${input.threadId} is not seeded yet; refusing to mount unseeded volumes.`,
      });
    }
    const hasAntigravityVolume =
      typeof input.antigravityVolume === "string" && input.antigravityVolume.trim().length > 0;
    const volumeSpecs: ReadonlyArray<readonly [string, string]> = [
      [input.homeVolume, "home"],
      [input.claudeVolume, "claude"],
      [input.codexVolume, "codex"],
      [input.opencodeVolume, "opencode"],
      ...(hasAntigravityVolume ? [[input.antigravityVolume!, "antigravity"] as const] : []),
      [input.gitdirVolume, "gitdir"],
      ...(isVolumeMode && input.workspaceVolume
        ? [[input.workspaceVolume, "workspace"] as const]
        : []),
    ];

    let createdHomeFresh = false;
    let createdClaudeFresh = false;
    let createdOpencodeFresh = false;
    let createdGitdirFresh = false;
    let createdWorkspaceFresh = false;
    let homeExistedBefore = false;

    for (const [name, role] of volumeSpecs) {
      yield* input.hooks.recordRuntimeResource({
        engineId: input.conn.info.id,
        kind: "volume",
        name,
        role: `thread-${role}-volume`,
        threadId: input.threadId,
        dockerId: name,
      });
      const existing = yield* input.conn
        .send("inspectThreadVolume", "GET", `/volumes/${encodeURIComponent(name)}`)
        .pipe(
          Effect.mapError((err) => {
            input.hooks.onTransportError?.();
            return new ContainerEngineUnavailable({ reason: err.message });
          }),
        );
      if (existing.status === 200) {
        if (role === "home") homeExistedBefore = true;
        continue;
      }
      if (existing.status !== 404) {
        return yield* new ContainerOperationError({
          operation: "inspectThreadVolume",
          detail: `Docker returned HTTP ${existing.status} inspecting volume ${name}.`,
        });
      }
      if (isVolumeMode && (role === "workspace" || role === "gitdir")) {
        return yield* new ContainerOperationError({
          operation: "inspectThreadVolume",
          detail: `Required seeded volume ${name} does not exist on engine ${input.conn.info.id}; refusing to create an empty replacement volume.`,
        });
      }
      const created = yield* input.conn
        .send("createThreadVolume", "POST", "/volumes/create", {
          Name: name,
          Labels: input.hooks.runtimeLabels("thread-volume", input.threadId, {
            "noli.role": role,
            "noli.project_id": input.projectId,
          }),
        })
        .pipe(
          Effect.mapError((err) => {
            input.hooks.onTransportError?.();
            return new ContainerEngineUnavailable({ reason: err.message });
          }),
        );
      if (created.status >= 300) {
        return yield* new ContainerOperationError({
          operation: "createThreadVolume",
          detail: `Docker returned HTTP ${created.status} creating volume ${name}.`,
        });
      }
      if (role === "home") createdHomeFresh = true;
      if (role === "claude") createdClaudeFresh = true;
      if (role === "opencode") createdOpencodeFresh = true;
      if (role === "gitdir") createdGitdirFresh = true;
      if (role === "workspace") createdWorkspaceFresh = true;
    }

    const needsRecursiveChown =
      input.existingVolumeLayout < CURRENT_VOLUME_LAYOUT ||
      createdHomeFresh ||
      createdClaudeFresh ||
      createdOpencodeFresh ||
      createdGitdirFresh;

    // 1. Unconditional root stub normalization in pinned image (NO skip condition, NO Host binds, NO git).
    yield* runEphemeralInitContainer({
      conn: input.conn,
      threadId: input.threadId,
      role: "volume-init",
      containerRole: "volume_init",
      pinnedImage: input.pinnedImage,
      user: "0:0",
      env: [`NOLI_UID=${input.identity.uid}`, `NOLI_GID=${input.identity.gid}`],
      script: buildRootVolumeInitScript({
        needsRecursiveChown,
        hasWorkspaceVolume: isVolumeMode,
        chownWorkspaceRecursive: createdWorkspaceFresh,
        hasAntigravityVolume,
      }),
      capAdd: ["CHOWN", "FOWNER", "DAC_OVERRIDE"],
      mounts: [
        {
          Type: "volume",
          Source: input.homeVolume,
          Target: "/noli/home",
          VolumeOptions: { NoCopy: true },
        },
        {
          Type: "volume",
          Source: input.claudeVolume,
          Target: "/noli/claude-vol",
          VolumeOptions: { NoCopy: true },
        },
        {
          Type: "volume",
          Source: input.codexVolume,
          Target: "/noli/codex-vol",
          VolumeOptions: { NoCopy: true },
        },
        {
          Type: "volume",
          Source: input.opencodeVolume,
          Target: "/noli/opencode-vol",
          VolumeOptions: { NoCopy: true },
        },
        ...(hasAntigravityVolume
          ? [
              {
                Type: "volume",
                Source: input.antigravityVolume!,
                Target: "/noli/antigravity-vol",
                VolumeOptions: { NoCopy: true },
              },
            ]
          : []),
        {
          Type: "volume",
          Source: input.gitdirVolume,
          Target: "/noli/gitdir",
          VolumeOptions: { NoCopy: true },
        },
        ...(isVolumeMode && input.workspaceVolume
          ? [
              {
                Type: "volume",
                Source: input.workspaceVolume,
                Target: "/noli/workspace-vol",
                VolumeOptions: { NoCopy: true },
              },
            ]
          : []),
      ],
      hooks: input.hooks,
    });

    const fallbackIdentityMounts: ReadonlyArray<Record<string, unknown>> =
      input.stateDir !== undefined
        ? []
        : [
            { Type: "bind", Source: input.passwdPath, Target: "/etc/passwd", ReadOnly: true },
            { Type: "bind", Source: input.groupPath, Target: "/etc/group", ReadOnly: true },
          ];

    // 2. M1 -> M2 one-time `.claude` copy as harness user (retried across crashes until marker exists).
    if (input.existingVolumeLayout < 2 && homeExistedBefore) {
      yield* runEphemeralInitContainer({
        conn: input.conn,
        threadId: input.threadId,
        role: "claude-migrate",
        containerRole: "volume_init",
        pinnedImage: input.pinnedImage,
        user: input.identity.harnessUser,
        env: [],
        script: buildLegacyClaudeCopyScript(),
        capAdd: [],
        stateDir: input.stateDir,
        identity: input.identity,
        mountIdentity: input.stateDir !== undefined,
        mounts: [
          ...fallbackIdentityMounts,
          {
            Type: "volume",
            Source: input.homeVolume,
            Target: "/noli/home",
            VolumeOptions: { NoCopy: true },
          },
          {
            Type: "volume",
            Source: input.claudeVolume,
            Target: "/noli/claude-vol",
            VolumeOptions: { NoCopy: true },
          },
        ],
        hooks: input.hooks,
      });
    }

    // 3. Idempotent non-root home seed (`.gitconfig` + `.claude.json`) so `clearHome` always reseeds.
    if (createdHomeFresh || createdClaudeFresh || input.gitdirSeededAt === null) {
      yield* runEphemeralInitContainer({
        conn: input.conn,
        threadId: input.threadId,
        role: "home-seed",
        containerRole: "seed",
        pinnedImage: input.pinnedImage,
        user: input.identity.harnessUser,
        env: ["HOME=/noli/home"],
        script: buildHarnessHomeSeedScript(),
        capAdd: [],
        stateDir: input.stateDir,
        identity: input.identity,
        mountIdentity: input.stateDir !== undefined,
        mounts: [
          ...fallbackIdentityMounts,
          {
            Type: "volume",
            Source: input.homeVolume,
            Target: "/noli/home",
            VolumeOptions: { NoCopy: true },
          },
          {
            Type: "volume",
            Source: input.claudeVolume,
            Target: "/noli/home/.claude",
            VolumeOptions: { NoCopy: true },
          },
        ],
        hooks: input.hooks,
      });
    }

    // 4. One-time Git seeding as harness user (bind_worktree mode only; volume mode is seeded
    // self-contained by ContainerWorkspaceSeed with zero Host /noli/git-objects alternates).
    let nextGitdirSeededAt = input.gitdirSeededAt;
    if (!isVolumeMode && (nextGitdirSeededAt === null || createdGitdirFresh)) {
      if (input.hostObjectsDir === null) {
        return yield* new ContainerOperationError({
          operation: "git-seed",
          detail: "Bind-worktree git seeding requires hostObjectsDir.",
        });
      }
      yield* runEphemeralInitContainer({
        conn: input.conn,
        threadId: input.threadId,
        role: "git-seed",
        containerRole: "seed",
        pinnedImage: input.pinnedImage,
        user: input.identity.harnessUser,
        env: [`NOLI_BASE_COMMIT=${input.baseCommit}`, "HOME=/noli/home"],
        script: buildHarnessGitSeedScript({
          remotes: input.sanitizedRemotes,
          threadBranch: input.threadBranch,
        }),
        capAdd: [],
        stateDir: input.stateDir,
        identity: input.identity,
        mountIdentity: input.stateDir !== undefined,
        mounts: [
          {
            Type: "bind",
            Source: input.hostObjectsDir,
            Target: "/noli/git-objects",
            ReadOnly: true,
          },
          ...fallbackIdentityMounts,
          {
            Type: "volume",
            Source: input.gitdirVolume,
            Target: "/noli/gitdir",
            VolumeOptions: { NoCopy: true },
          },
        ],
        hooks: input.hooks,
      });
      nextGitdirSeededAt = DateTime.formatIso(yield* DateTime.now);
    }

    return {
      volumeLayout: CURRENT_VOLUME_LAYOUT,
      gitdirSeededAt: nextGitdirSeededAt,
    };
  },
);

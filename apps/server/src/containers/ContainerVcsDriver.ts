// oxlint-disable effecttsgo/node-builtin-import -- computes SHA-256 digests for status filesDigest and review diffHash.
import * as NodeCrypto from "node:crypto";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  GitCommandError,
  type VcsListRefsResult,
  type VcsPullResult,
  type VcsRef,
  type VcsStatusResult,
} from "@noli/contracts/git";
import type {
  ReviewBranchCommitsResult,
  ReviewDiffChangeType,
  ReviewDiffFileContentsResult,
  ReviewDiffFileStat,
  ReviewDiffPreviewResult,
  ReviewDiffPreviewSource,
} from "@noli/contracts/review";
import {
  VcsProcessExitError,
  VcsProcessSpawnError,
  VcsUnsupportedOperationError,
  type VcsError,
  type VcsFreshness,
} from "@noli/contracts/vcs";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type {
  ExecuteGitInput,
  ExecuteGitResult,
  GitPreparedCommitContext,
  GitPushResult,
  GitPushTarget,
  GitRangeContext,
  GitRemoteStatusDetails,
  GitStatusDetails,
  GitVcsDriver,
} from "../vcs/GitVcsDriver.ts";
import { GitNothingToCommitError } from "../vcs/GitVcsDriver.ts";
import type * as VcsDriver from "../vcs/VcsDriver.ts";
import type * as ConfinedWorkspaces from "./ConfinedWorkspaces.ts";
import { makeContainerCheckpointOps } from "./ContainerCheckpoints.ts";
import type * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import type * as ContainerRuntime from "./ContainerRuntime.ts";
import type * as ContainerStore from "./ContainerStore.ts";
import * as ContainerWorktreeRemoval from "./ContainerWorktreeRemoval.ts";

export type ContainerGitMethodClass = "H" | "C" | "W" | "R" | "X" | "Special";
export type ContainerVcsMemberClass = "H" | "W" | "X" | "Special";

/**
 * Compile-closed operation matrix for all 57 `GitVcsDriver` methods (Server v2 §6.2).
 * Adding a new upstream method fails compilation until classified here.
 */
export const GIT_VCS_DRIVER_EXECUTION_CLASSES: Readonly<
  Record<keyof GitVcsDriver["Service"], ContainerGitMethodClass>
> = {
  // H (10): host records or project root; never reads the private gitdir
  resolveDefaultBranchName: "H",
  resolvePrimaryRemoteName: "H",
  remoteExists: "H",
  readBranchBase: "H",
  pushHooks: "H",
  listWorktreePaths: "H",
  pruneWorktrees: "H",
  clearWorktreeCheckoutCache: "H",
  invalidateRefs: "H",
  resolveWorktreeBaseRemote: "H",
  // C (14): commit-only inspect container (or running thread container)
  resolveCommit: "C",
  resolveBranchName: "C",
  listRefs: "C",
  listLocalBranchNames: "C",
  readRefSnapshot: "C",
  readStatusRefreshRefs: "C",
  readCurrentBranch: "C",
  readNonDefaultBranch: "C",
  readRangeContext: "C",
  getReviewBranchCommits: "C",
  readConfigValue: "C",
  resolvePublishedBranchRef: "C",
  resolveRemoteTrackingCommit: "C",
  remoteBranchExists: "C",
  // W (8): workspace inspect container with GIT_OPTIONAL_LOCKS=0 (or running thread container)
  status: "W",
  statusDetails: "W",
  statusDetailsLocal: "W",
  statusDetailsRemote: "W",
  readStatusPoll: "W",
  resolvePushTarget: "W",
  getReviewDiffPreview: "W",
  getReviewDiffFileContents: "W",
  // R (15): running thread container (starts container if needed)
  prepareCommitContext: "R",
  commit: "R",
  pushCurrentBranch: "R",
  pullCurrentBranch: "R",
  fetchRemote: "R",
  fetchRemoteBranch: "R",
  fetchRemoteTrackingBranch: "R",
  fetchRefCommit: "R",
  setBranchUpstream: "R",
  createBranch: "R",
  createRef: "R",
  switchRef: "R",
  renameBranch: "R",
  deleteLocalBranch: "R",
  refreshCheckedOutBranch: "R",
  // X (8): typed refusal for confined container worktrees
  createWorktree: "X",
  prepareWorktreeCheckout: "X",
  updateWorktreeSubmodules: "X",
  ensureRemote: "X",
  writeConfigValue: "X",
  initRepo: "X",
  fetchRefIntoBranch: "X",
  fetchWorktreeBaseCommit: "X",
  // Special (2)
  execute: "Special",
  removeWorktree: "Special",
};

/**
 * Compile-closed operation matrix for all 8 `VcsDriver` members (Server v2 §6.2).
 */
export const VCS_DRIVER_EXECUTION_CLASSES: Readonly<
  Record<keyof VcsDriver.VcsDriver["Service"], ContainerVcsMemberClass>
> = {
  detectRepository: "H",
  isInsideWorkTree: "H",
  listRemotes: "H",
  listWorkspaceFiles: "W",
  filterIgnoredPaths: "W",
  initRepository: "X",
  execute: "Special",
  checkpoints: "Special",
};

const DIFF_HARDENED_SUBCOMMANDS = new Set([
  "diff",
  "show",
  "log",
  "diff-files",
  "diff-index",
  "diff-tree",
]);

function hardenContainerGitExecuteArgs(
  args: ReadonlyArray<string>,
  checked: { readonly subcommand: string; readonly subcommandIndex: number },
): ReadonlyArray<string> {
  if (DIFF_HARDENED_SUBCOMMANDS.has(checked.subcommand)) {
    return [
      ...args.slice(0, checked.subcommandIndex + 1),
      "--no-ext-diff",
      "--no-textconv",
      ...args.slice(checked.subcommandIndex + 1),
    ];
  }
  if (checked.subcommand === "grep") {
    return [
      ...args.slice(0, checked.subcommandIndex + 1),
      "--no-textconv",
      ...args.slice(checked.subcommandIndex + 1),
    ];
  }
  return args;
}

/** Pinned subcommand execution class table for `execute` (Server v2 §6.2). */
const ALLOWED_EXECUTE_SUBCOMMANDS: ReadonlyMap<string, "W" | "R"> = new Map([
  // Read-only (Class W)
  ["status", "W"],
  ["diff", "W"],
  ["diff-files", "W"],
  ["diff-index", "W"],
  ["diff-tree", "W"],
  ["log", "W"],
  ["show", "W"],
  ["show-ref", "W"],
  ["rev-parse", "W"],
  ["rev-list", "W"],
  ["for-each-ref", "W"],
  ["ls-files", "W"],
  ["ls-tree", "W"],
  ["cat-file", "W"],
  ["merge-base", "W"],
  ["symbolic-ref", "W"],
  ["check-ignore", "W"],
  ["grep", "W"],
  ["describe", "W"],
  ["name-rev", "W"],
  ["count-objects", "W"],
  ["check-ref-format", "W"],
  // Mutating / network (Class R)
  ["add", "R"],
  ["commit", "R"],
  ["checkout", "R"],
  ["switch", "R"],
  ["branch", "R"],
  ["reset", "R"],
  ["restore", "R"],
  ["merge", "R"],
  ["rebase", "R"],
  ["cherry-pick", "R"],
  ["fetch", "R"],
  ["pull", "R"],
  ["push", "R"],
  ["update-ref", "R"],
  ["read-tree", "R"],
  ["write-tree", "R"],
  ["commit-tree", "R"],
  ["rm", "R"],
  ["mv", "R"],
  ["stash", "R"],
  ["clean", "R"],
  ["tag", "R"],
]);

/** Safe read/formatting `-c` config keys allowed through `execute`; command-valued keys are refused. */
const SAFE_GIT_CONFIG_KEYS: ReadonlySet<string> = new Set([
  "core.quotepath",
  "core.autocrlf",
  "core.filemode",
  "core.fsmonitor",
  "core.checkstat",
  "core.trustctime",
  "diff.noprefix",
  "diff.renames",
  "diff.renamelimit",
  "diff.algorithm",
  "diff.mnemonicprefix",
  "color.ui",
  "status.showuntrackedfiles",
  "status.aheadbehind",
  "advice.detachedhead",
  "safe.directory",
  "gc.auto",
]);

/** Allowlisted environment variables forwarded into container Git `execute` calls. */
const ALLOWED_GIT_ENV_KEYS: ReadonlySet<string> = new Set([
  "GIT_AUTHOR_NAME",
  "GIT_AUTHOR_EMAIL",
  "GIT_AUTHOR_DATE",
  "GIT_COMMITTER_NAME",
  "GIT_COMMITTER_EMAIL",
  "GIT_COMMITTER_DATE",
  "GIT_OPTIONAL_LOCKS",
  "GIT_TERMINAL_PROMPT",
  "GIT_PAGER",
  "LC_ALL",
  "LANG",
]);

export type ValidatedGitExecute =
  | {
      readonly ok: true;
      readonly executionClass: "W" | "R";
      readonly subcommand: string;
      readonly subcommandIndex: number;
    }
  | { readonly ok: false; readonly reason: string };

/**
 * Validates raw `git` arguments before executing inside a container (Server v2 §6.2):
 * refuses `-C`, `--git-dir`, `--work-tree`, command-valued `-c` keys, and unknown subcommands.
 */
export function validateContainerGitExecuteArgs(args: ReadonlyArray<string>): ValidatedGitExecute {
  let i = 0;
  while (i < args.length) {
    const arg = args[i]!;
    if (arg === "--") {
      return { ok: false, reason: "missing git subcommand before '--'" };
    }
    if (arg === "-C" || arg.startsWith("-C")) {
      return { ok: false, reason: "git -C is forbidden for container execute" };
    }
    if (
      arg === "--git-dir" ||
      arg.startsWith("--git-dir=") ||
      arg === "--work-tree" ||
      arg.startsWith("--work-tree=")
    ) {
      return { ok: false, reason: `${arg} is forbidden for container execute` };
    }
    if (arg === "-c" || arg.startsWith("-c")) {
      const kv = arg === "-c" ? args[i + 1] : arg.slice(2);
      if (arg === "-c") i += 1;
      if (kv === undefined) {
        return { ok: false, reason: "missing argument for -c" };
      }
      const eq = kv.indexOf("=");
      const key = (eq >= 0 ? kv.slice(0, eq) : kv).trim().toLowerCase();
      if (!SAFE_GIT_CONFIG_KEYS.has(key)) {
        return { ok: false, reason: `git -c ${key} is forbidden for container execute` };
      }
      i += 1;
      continue;
    }
    if (arg === "--no-pager" || arg === "--no-optional-locks" || arg === "--literal-pathspecs") {
      i += 1;
      continue;
    }
    if (arg.startsWith("-")) {
      return { ok: false, reason: `global git flag ${arg} is not permitted for container execute` };
    }
    const cls = ALLOWED_EXECUTE_SUBCOMMANDS.get(arg);
    if (cls === undefined) {
      return {
        ok: false,
        reason: `git subcommand '${arg}' is not permitted for container execute`,
      };
    }
    return { ok: true, executionClass: cls, subcommand: arg, subcommandIndex: i };
  }
  return { ok: false, reason: "missing git subcommand" };
}

export function filterContainerGitEnv(env: NodeJS.ProcessEnv | undefined): ReadonlyArray<string> {
  if (env === undefined) return [];
  const pairs: Array<string> = [];
  for (const [key, value] of Object.entries(env)) {
    if (value === undefined) continue;
    if (ALLOWED_GIT_ENV_KEYS.has(key)) {
      pairs.push(`${key}=${value}`);
    }
  }
  return pairs;
}

const SHA_PATTERN = /^[0-9a-f]{40,64}$/;

const sha256Hex = (value: string): string =>
  NodeCrypto.createHash("sha256").update(value, "utf8").digest("hex");

const refusedGitError = (operation: string, cwd: string, detail: string): GitCommandError =>
  new GitCommandError({
    operation,
    command: "git",
    cwd,
    detail,
  });

const refusedVcsError = (operation: string, detail: string): VcsError =>
  new VcsUnsupportedOperationError({
    operation,
    kind: "git",
    detail,
  });

const parseNumstatZTotals = (
  raw: string,
): {
  readonly files: Array<{
    readonly path: string;
    readonly insertions: number;
    readonly deletions: number;
  }>;
  readonly insertions: number;
  readonly deletions: number;
} => {
  const byPath = new Map<string, { insertions: number; deletions: number }>();
  let totalIns = 0;
  let totalDel = 0;
  const tokens = raw.split("\0");
  for (let i = 0; i < tokens.length; i += 1) {
    const entry = tokens[i]!;
    if (entry.length === 0) continue;
    const firstTab = entry.indexOf("\t");
    if (firstTab < 0) continue;
    const secondTab = entry.indexOf("\t", firstTab + 1);
    if (secondTab < 0) continue;
    const insRaw = entry.slice(0, firstTab);
    const delRaw = entry.slice(firstTab + 1, secondTab);
    const ins = insRaw === "-" ? 0 : Number.parseInt(insRaw, 10) || 0;
    const del = delRaw === "-" ? 0 : Number.parseInt(delRaw, 10) || 0;
    let filePath = entry.slice(secondTab + 1);
    if (filePath.length === 0) {
      // Rename/copy format in `--numstat -z`: `<ins>\t<del>\t\0<oldPath>\0<newPath>\0`.
      filePath = tokens[i + 2] ?? "";
      i += 2;
    }
    if (filePath.length === 0) continue;
    const prev = byPath.get(filePath);
    if (prev === undefined) {
      byPath.set(filePath, { insertions: ins, deletions: del });
    } else {
      prev.insertions += ins;
      prev.deletions += del;
    }
    totalIns += ins;
    totalDel += del;
  }
  const files = [...byPath.entries()].map(([path, counts]) => ({
    path,
    insertions: counts.insertions,
    deletions: counts.deletions,
  }));
  return { files, insertions: totalIns, deletions: totalDel };
};

export interface ContainerVcsDeps {
  readonly workspaces: ConfinedWorkspaces.ConfinedWorkspaces["Service"];
  readonly inspector: ContainerInspector.ContainerInspector["Service"];
  readonly gitAuthz: ContainerGitAuthz.ContainerGitAuthz["Service"];
  readonly runtime: ContainerRuntime.ContainerRuntime["Service"];
  readonly store: ContainerStore.ContainerStore["Service"];
  readonly files?: ContainerFiles.ContainerFiles["Service"] | undefined;
  readonly spawner?: ChildProcessSpawner.ChildProcessSpawner["Service"] | undefined;
}

const REMOTE_GIT_TIMEOUT_MS = 300_000;
const { HARDENED_CONTAINER_GIT_CONFIG_ARGS, HARDENED_CONTAINER_GIT_ENV } = ContainerInspector;

const isSafeGitArg = (value: string): boolean =>
  value.length > 0 && !value.startsWith("-") && !/[\x00\r\n]/.test(value);

const parsePorcelainZPaths = (raw: string): Set<string> => {
  const changed = new Set<string>();
  const tokens = raw.split("\0");
  for (let i = 0; i < tokens.length; i += 1) {
    const entry = tokens[i]!;
    if (entry.length < 4) continue;
    const x = entry[0]!;
    const y = entry[1]!;
    const filePath = entry.slice(3);
    if (filePath.length > 0) changed.add(filePath);
    // Rename/copy entries are followed by a second NUL-terminated original path token.
    if (x === "R" || x === "C" || y === "R" || y === "C") {
      i += 1;
    }
  }
  return changed;
};

const makeFreshness = Effect.map(DateTime.now, (observedAt): VcsFreshness => ({
  source: "live-local",
  observedAt,
  expiresAt: Option.none(),
}));

/**
 * Wraps the host `GitVcsDriver` with full M2 container confinement routing (Server v2 §6.1–§6.2):
 * - Unconfined host paths pass directly to `hostDriver` with zero overhead.
 * - Unknown confined paths fail closed.
 * - Confined container paths dispatch strictly by their compile-closed class (H/C/W/R/X/Special).
 */
export function wrapGitVcsDriver(
  hostDriver: GitVcsDriver["Service"],
  deps: ContainerVcsDeps,
): GitVcsDriver["Service"] {
  const resolveTarget = (operation: string, cwd: string) =>
    deps.workspaces.resolvePath(cwd).pipe(
      Effect.filterOrFail(
        (resolved): resolved is Exclude<typeof resolved, { readonly kind: "unknown" }> =>
          resolved.kind !== "unknown",
        (resolved) =>
          refusedGitError(
            operation,
            cwd,
            `Confined container path cannot be accessed because its container state is unknown (${resolved.kind === "unknown" ? resolved.reason : "unknown"}).`,
          ),
      ),
    );

  const requireHostProjectRoot = (
    operation: string,
    cwd: string,
    projectRootPath: string | null,
  ): Effect.Effect<string, GitCommandError> =>
    projectRootPath !== null
      ? Effect.succeed(projectRootPath)
      : Effect.fail(
          refusedGitError(
            operation,
            cwd,
            "Confined container thread has no host projectRootPath for Class H operation.",
          ),
        );

  const runContainerGit = Effect.fn("ContainerVcsDriver.runContainerGit")(function* (input: {
    readonly operation: string;
    readonly cwd: string;
    readonly threadId: ThreadId;
    readonly projectRootPath: string | null;
    readonly executionClass: "C" | "W" | "R";
    readonly args: ReadonlyArray<string>;
    readonly env?: ReadonlyArray<string> | undefined;
    readonly stdin?: string | Uint8Array | undefined;
    readonly timeoutMs?: number | null | undefined;
    readonly maxOutputBytes?: number | undefined;
    readonly allowNonZeroExit?: boolean | undefined;
    readonly includeGatewayEnv?: boolean | undefined;
  }): Effect.fn.Return<ExecuteGitResult, GitCommandError> {
    let extraEnv: Array<string> = [...HARDENED_CONTAINER_GIT_ENV, ...(input.env ?? [])];
    if (input.includeGatewayEnv === true && input.projectRootPath !== null) {
      const activeGit = yield* deps.gitAuthz
        .getActiveGitContext({
          threadId: input.threadId,
          projectRootPath: input.projectRootPath,
        })
        .pipe(Effect.orElseSucceed(() => null));
      if (activeGit !== null) {
        extraEnv = [
          ...extraEnv,
          ...Object.entries(activeGit.gitConfigEnv).map(([k, v]) => `${k}=${v}`),
        ];
      }
    }
    const res = yield* deps.inspector
      .execCommand({
        threadId: input.threadId,
        executionClass: input.executionClass,
        workingDir: input.executionClass === "C" ? "/tmp" : "/workspace",
        cmd: [
          "git",
          "--git-dir=/noli/gitdir",
          ...(input.executionClass === "C" ? [] : ["--work-tree=/workspace"]),
          ...HARDENED_CONTAINER_GIT_CONFIG_ARGS,
          ...input.args,
        ],
        env: extraEnv,
        stdin: input.stdin,
        timeoutMs: input.timeoutMs,
        maxOutputBytes: input.maxOutputBytes,
      })
      .pipe(Effect.mapError((err) => refusedGitError(input.operation, input.cwd, err.message)));
    if (res.exitCode !== 0 && input.allowNonZeroExit !== true) {
      return yield* refusedGitError(
        input.operation,
        input.cwd,
        (res.stderr || res.stdout).trim().slice(0, 512) || `git exited with code ${res.exitCode}`,
      );
    }
    return {
      exitCode: res.exitCode as ChildProcessSpawner.ExitCode,
      stdout: res.stdout,
      stderr: res.stderr,
      stdoutTruncated: res.stdoutTruncated,
      stderrTruncated: res.stderrTruncated,
    };
  });

  const readCurrentBranchInContainer = Effect.fnUntraced(function* (
    cwd: string,
    threadId: ThreadId,
    projectRootPath: string | null,
  ) {
    const res = yield* runContainerGit({
      operation: "readCurrentBranch",
      cwd,
      threadId,
      projectRootPath,
      executionClass: "C",
      args: ["symbolic-ref", "--quiet", "--short", "HEAD"],
      allowNonZeroExit: true,
    });
    const branch = res.exitCode === 0 ? res.stdout.trim() : "";
    return branch.length > 0 ? branch : null;
  });

  const readStatusDetailsInContainer = Effect.fnUntraced(function* (
    cwd: string,
    threadId: ThreadId,
    projectRootPath: string | null,
    includeNumstat: boolean,
  ): Effect.fn.Return<GitStatusDetails, GitCommandError> {
    const [branch, headRes, porcelainRes, defaultBranch] = yield* Effect.all([
      readCurrentBranchInContainer(cwd, threadId, projectRootPath),
      runContainerGit({
        operation: "status.head",
        cwd,
        threadId,
        projectRootPath,
        executionClass: "W",
        args: ["rev-parse", "--verify", "--quiet", "HEAD^{commit}"],
        allowNonZeroExit: true,
      }),
      runContainerGit({
        operation: "status.porcelain",
        cwd,
        threadId,
        projectRootPath,
        executionClass: "W",
        args: ["status", "--porcelain=v1", "-z", "--untracked-files=normal"],
      }),
      projectRootPath !== null
        ? deps.gitAuthz.resolveDefaultBranch(projectRootPath).pipe(Effect.orElseSucceed(() => null))
        : Effect.succeed(null),
    ]);

    const headSha =
      headRes.exitCode === 0 && SHA_PATTERN.test(headRes.stdout.trim())
        ? headRes.stdout.trim()
        : undefined;

    const changedPaths = parsePorcelainZPaths(porcelainRes.stdout);

    let files: Array<{ path: string; insertions: number; deletions: number }> = [];
    let insertions = 0;
    let deletions = 0;
    if (changedPaths.size > 0) {
      if (includeNumstat) {
        const diffRes = yield* runContainerGit({
          operation: "status.numstat",
          cwd,
          threadId,
          projectRootPath,
          executionClass: "W",
          args:
            headSha !== undefined
              ? [
                  "diff",
                  "--no-ext-diff",
                  "--no-textconv",
                  "--numstat",
                  "-z",
                  "--end-of-options",
                  headSha,
                ]
              : ["diff", "--no-ext-diff", "--no-textconv", "--numstat", "-z"],
          allowNonZeroExit: true,
        });
        const parsed = parseNumstatZTotals(diffRes.stdout);
        const byPath = new Map(parsed.files.map((f) => [f.path, f] as const));
        for (const p of changedPaths) {
          if (!byPath.has(p)) {
            byPath.set(p, { path: p, insertions: 0, deletions: 0 });
          }
        }
        files = [...byPath.values()];
        insertions = parsed.insertions;
        deletions = parsed.deletions;
      } else {
        files = [...changedPaths].map((p) => ({ path: p, insertions: 0, deletions: 0 }));
      }
    }

    const upstreamRes =
      branch !== null
        ? yield* runContainerGit({
            operation: "status.upstream",
            cwd,
            threadId,
            projectRootPath,
            executionClass: "W",
            args: ["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}"],
            allowNonZeroExit: true,
          })
        : null;
    const upstreamRef =
      upstreamRes !== null && upstreamRes.exitCode === 0 && upstreamRes.stdout.trim().length > 0
        ? upstreamRes.stdout.trim()
        : null;

    let aheadCount = 0;
    let behindCount = 0;
    if (upstreamRef !== null) {
      const counts = yield* runContainerGit({
        operation: "status.aheadBehind",
        cwd,
        threadId,
        projectRootPath,
        executionClass: "W",
        args: ["rev-list", "--left-right", "--count", "--end-of-options", `${upstreamRef}...HEAD`],
        allowNonZeroExit: true,
      });
      if (counts.exitCode === 0) {
        const [behindRaw = "0", aheadRaw = "0"] = counts.stdout.trim().split(/\s+/);
        behindCount = Number.parseInt(behindRaw, 10) || 0;
        aheadCount = Number.parseInt(aheadRaw, 10) || 0;
      }
    }

    let aheadOfDefaultCount = 0;
    if (defaultBranch !== null && branch !== defaultBranch) {
      const aheadDef = yield* runContainerGit({
        operation: "status.aheadOfDefault",
        cwd,
        threadId,
        projectRootPath,
        executionClass: "W",
        args: ["rev-list", "--count", "--end-of-options", `origin/${defaultBranch}..HEAD`],
        allowNonZeroExit: true,
      });
      if (aheadDef.exitCode === 0) {
        aheadOfDefaultCount = Number.parseInt(aheadDef.stdout.trim(), 10) || 0;
      }
    }

    const filesDigest = sha256Hex(
      files
        .map((f) => `${f.path}:${f.insertions}:${f.deletions}`)
        .toSorted()
        .join("\n"),
    ).slice(0, 16);

    return {
      isRepo: true,
      hasOriginRemote: projectRootPath !== null,
      isDefaultBranch: branch !== null && defaultBranch !== null && branch === defaultBranch,
      branch,
      ...(headSha === undefined ? {} : { headSha }),
      upstreamRef,
      hasWorkingTreeChanges: changedPaths.size > 0,
      workingTree: {
        rootPath: cwd,
        files,
        fileCount: files.length,
        filesDigest,
        insertions,
        deletions,
      },
      hasUpstream: upstreamRef !== null,
      aheadCount,
      behindCount,
      aheadOfDefaultCount,
    };
  });

  const wrapped: GitVcsDriver["Service"] = {
    execute: Effect.fn("ContainerVcsDriver.execute")(function* (input: ExecuteGitInput) {
      const target = yield* resolveTarget(input.operation, input.cwd);
      if (target.kind === "host") return yield* hostDriver.execute(input);
      const checked = validateContainerGitExecuteArgs(input.args);
      if (!checked.ok) {
        return yield* refusedGitError(input.operation, input.cwd, checked.reason);
      }
      return yield* runContainerGit({
        operation: input.operation,
        cwd: input.cwd,
        threadId: target.threadId,
        projectRootPath: target.record.projectRootPath,
        executionClass: checked.executionClass,
        args: hardenContainerGitExecuteArgs(input.args, checked),
        env: filterContainerGitEnv(input.env),
        stdin: input.stdin,
        timeoutMs: input.timeoutMs,
        maxOutputBytes: input.maxOutputBytes,
        allowNonZeroExit: input.allowNonZeroExit,
        includeGatewayEnv: checked.executionClass === "R",
      });
    }),

    removeWorktree: Effect.fn("ContainerVcsDriver.removeWorktree")(function* (input) {
      const target = yield* resolveTarget("removeWorktree", input.path);
      if (target.kind === "host") return yield* hostDriver.removeWorktree(input);
      if (target.record.desiredState !== "deleted") {
        return yield* refusedGitError(
          "removeWorktree",
          input.path,
          "Refusing to remove confined container worktree while thread is not marked deleted.",
        );
      }
      if (target.relativePath.length > 0 || target.record.worktreePath === null) {
        return yield* refusedGitError(
          "removeWorktree",
          input.path,
          "removeWorktree must target the exact confined worktree root.",
        );
      }
      yield* ContainerWorktreeRemoval.removeConfinedWorktree(
        {
          threadId: target.threadId,
          worktreePath: target.record.worktreePath,
          projectRootPath: target.record.projectRootPath,
          containerId: target.record.containerId,
          engineId: target.record.engineId,
          mode: "delete",
        },
        {
          runtime: deps.runtime,
          store: deps.store,
          spawner: deps.spawner,
        },
      ).pipe(Effect.mapError((err) => refusedGitError("removeWorktree", input.path, err.message)));
    }),

    resolveDefaultBranchName: (cwd, remoteName) =>
      resolveTarget("resolveDefaultBranchName", cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.resolveDefaultBranchName(cwd, remoteName)
            : requireHostProjectRoot(
                "resolveDefaultBranchName",
                cwd,
                t.record.projectRootPath,
              ).pipe(
                Effect.flatMap((root) => hostDriver.resolveDefaultBranchName(root, remoteName)),
              ),
        ),
      ),
    resolvePrimaryRemoteName: (cwd) =>
      resolveTarget("resolvePrimaryRemoteName", cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.resolvePrimaryRemoteName(cwd)
            : requireHostProjectRoot(
                "resolvePrimaryRemoteName",
                cwd,
                t.record.projectRootPath,
              ).pipe(Effect.flatMap((root) => hostDriver.resolvePrimaryRemoteName(root))),
        ),
      ),
    remoteExists: (input) =>
      resolveTarget("remoteExists", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.remoteExists(input)
            : requireHostProjectRoot("remoteExists", input.cwd, t.record.projectRootPath).pipe(
                Effect.flatMap((root) => hostDriver.remoteExists({ ...input, cwd: root })),
              ),
        ),
      ),
    readBranchBase: (cwd, branch) =>
      resolveTarget("readBranchBase", cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.readBranchBase(cwd, branch)
            : requireHostProjectRoot("readBranchBase", cwd, t.record.projectRootPath).pipe(
                Effect.flatMap((root) => hostDriver.readBranchBase(root, branch)),
              ),
        ),
      ),
    pushHooks: (cwd) =>
      resolveTarget("pushHooks", cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.pushHooks(cwd)
            : requireHostProjectRoot("pushHooks", cwd, t.record.projectRootPath).pipe(
                Effect.flatMap((root) => hostDriver.pushHooks(root)),
              ),
        ),
      ),
    listWorktreePaths: (cwd, include) =>
      resolveTarget("listWorktreePaths", cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.listWorktreePaths(cwd, include)
            : requireHostProjectRoot("listWorktreePaths", cwd, t.record.projectRootPath).pipe(
                Effect.flatMap((root) => hostDriver.listWorktreePaths(root, include)),
              ),
        ),
      ),
    pruneWorktrees: (input) =>
      resolveTarget("pruneWorktrees", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.pruneWorktrees(input)
            : requireHostProjectRoot("pruneWorktrees", input.cwd, t.record.projectRootPath).pipe(
                Effect.flatMap((root) => hostDriver.pruneWorktrees({ ...input, cwd: root })),
              ),
        ),
      ),
    clearWorktreeCheckoutCache: hostDriver.clearWorktreeCheckoutCache,
    invalidateRefs: (cwd) =>
      deps.workspaces
        .resolvePath(cwd)
        .pipe(
          Effect.flatMap((t) =>
            t.kind === "host"
              ? hostDriver.invalidateRefs(cwd)
              : t.kind === "container" && t.record.projectRootPath !== null
                ? hostDriver.invalidateRefs(t.record.projectRootPath)
                : Effect.void,
          ),
        ),
    resolveWorktreeBaseRemote: (input) =>
      resolveTarget("resolveWorktreeBaseRemote", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.resolveWorktreeBaseRemote(input)
            : requireHostProjectRoot(
                "resolveWorktreeBaseRemote",
                input.cwd,
                t.record.projectRootPath,
              ).pipe(
                Effect.flatMap((root) =>
                  hostDriver.resolveWorktreeBaseRemote({ ...input, cwd: root }),
                ),
              ),
        ),
      ),

    resolveCommit: Effect.fn("ContainerVcsDriver.resolveCommit")(function* (input) {
      const t = yield* resolveTarget("resolveCommit", input.cwd);
      if (t.kind === "host") return yield* hostDriver.resolveCommit(input);
      const res = yield* runContainerGit({
        operation: "resolveCommit",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "C",
        args: ["rev-parse", "--verify", "--end-of-options", `${input.revision}^{commit}`],
      });
      return { commitSha: res.stdout.trim() };
    }),
    resolveBranchName: Effect.fn("ContainerVcsDriver.resolveBranchName")(function* (cwd, refName) {
      const t = yield* resolveTarget("resolveBranchName", cwd);
      if (t.kind === "host") return yield* hostDriver.resolveBranchName(cwd, refName);
      const res = yield* runContainerGit({
        operation: "resolveBranchName",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "C",
        args: ["rev-parse", "--verify", "--symbolic-full-name", "--end-of-options", refName],
        allowNonZeroExit: true,
      });
      if (res.exitCode !== 0) return null;
      const full = res.stdout.trim();
      return full.startsWith("refs/heads/") ? full.slice("refs/heads/".length) : full || null;
    }),
    listRefs: Effect.fn("ContainerVcsDriver.listRefs")(function* (input) {
      const t = yield* resolveTarget("listRefs", input.cwd);
      if (t.kind === "host") return yield* hostDriver.listRefs(input);
      const [currentBranch, defaultBranch, raw] = yield* Effect.all([
        readCurrentBranchInContainer(input.cwd, t.threadId, t.record.projectRootPath),
        t.record.projectRootPath !== null
          ? deps.gitAuthz
              .resolveDefaultBranch(t.record.projectRootPath)
              .pipe(Effect.orElseSucceed(() => null))
          : Effect.succeed(null),
        runContainerGit({
          operation: "listRefs",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: [
            "for-each-ref",
            "--format=%(refname)\t%(refname:short)\t%(upstream)",
            ...(input.refKind === "local"
              ? ["refs/heads"]
              : input.refKind === "remote"
                ? ["refs/remotes"]
                : ["refs/heads", "refs/remotes"]),
          ],
        }),
      ]);
      const query = input.query?.trim().toLowerCase() ?? "";
      const refs: Array<VcsRef> = [];
      for (const line of raw.stdout.split("\n")) {
        if (line.trim().length === 0) continue;
        const [fullRef = "", shortName = "", upstream = ""] = line.split("\t");
        if (shortName.length === 0 || shortName.endsWith("/HEAD")) continue;
        if (query.length > 0 && !shortName.toLowerCase().includes(query)) continue;
        const isRemote = fullRef.startsWith("refs/remotes/");
        const remoteName = isRemote ? shortName.split("/")[0] : undefined;
        refs.push({
          name: shortName,
          ...(isRemote ? { isRemote: true } : {}),
          ...(remoteName ? { remoteName } : {}),
          ...(upstream.length > 0 ? { upstreamRef: upstream } : {}),
          current: !isRemote && shortName === currentBranch,
          isDefault: !isRemote && defaultBranch !== null && shortName === defaultBranch,
          worktreePath: !isRemote && shortName === currentBranch ? input.cwd : null,
        });
      }
      const cursor = input.cursor ?? 0;
      const limit = input.limit ?? 200;
      const page = refs.slice(cursor, cursor + limit);
      const nextCursor = cursor + page.length < refs.length ? cursor + page.length : null;
      return {
        refs: page,
        isRepo: true,
        hasPrimaryRemote: t.record.projectRootPath !== null,
        nextCursor,
        totalCount: refs.length,
      } satisfies VcsListRefsResult;
    }),
    listLocalBranchNames: Effect.fn("ContainerVcsDriver.listLocalBranchNames")(function* (cwd) {
      const t = yield* resolveTarget("listLocalBranchNames", cwd);
      if (t.kind === "host") return yield* hostDriver.listLocalBranchNames(cwd);
      const res = yield* runContainerGit({
        operation: "listLocalBranchNames",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "C",
        args: ["for-each-ref", "--format=%(refname:short)", "refs/heads"],
      });
      return res.stdout
        .split("\n")
        .map((line) => line.trim())
        .filter((line) => line.length > 0);
    }),
    readRefSnapshot: (cwd, refs) =>
      deps.workspaces.resolvePath(cwd).pipe(
        Effect.flatMap((t) => {
          if (t.kind === "host") return hostDriver.readRefSnapshot(cwd, refs);
          if (t.kind === "unknown") return Effect.succeed(null);
          return runContainerGit({
            operation: "readRefSnapshot",
            cwd,
            threadId: t.threadId,
            projectRootPath: t.record.projectRootPath,
            executionClass: "C",
            args: ["for-each-ref", "--format=%(refname) %(objectname)", ...(refs ? [refs] : [])],
          }).pipe(
            Effect.map((res) => sha256Hex(res.stdout)),
            Effect.orElseSucceed(() => null),
          );
        }),
      ),
    readStatusRefreshRefs: (cwd) =>
      deps.workspaces.resolvePath(cwd).pipe(
        Effect.flatMap((t) => {
          if (t.kind === "host") return hostDriver.readStatusRefreshRefs(cwd);
          if (t.kind === "unknown") return Effect.succeed(null);
          return runContainerGit({
            operation: "readStatusRefreshRefs",
            cwd,
            threadId: t.threadId,
            projectRootPath: t.record.projectRootPath,
            executionClass: "C",
            args: [
              "for-each-ref",
              "--format=%(refname) %(objectname)",
              "refs/heads",
              "refs/remotes",
            ],
          }).pipe(
            Effect.map((res) => sha256Hex(res.stdout)),
            Effect.orElseSucceed(() => null),
          );
        }),
      ),
    readCurrentBranch: Effect.fn("ContainerVcsDriver.readCurrentBranch")(function* (cwd) {
      const t = yield* resolveTarget("readCurrentBranch", cwd);
      if (t.kind === "host") return yield* hostDriver.readCurrentBranch(cwd);
      return yield* readCurrentBranchInContainer(cwd, t.threadId, t.record.projectRootPath);
    }),
    readNonDefaultBranch: Effect.fn("ContainerVcsDriver.readNonDefaultBranch")(function* (cwd) {
      const t = yield* resolveTarget("readNonDefaultBranch", cwd);
      if (t.kind === "host") return yield* hostDriver.readNonDefaultBranch(cwd);
      const [branch, defaultBranch] = yield* Effect.all([
        readCurrentBranchInContainer(cwd, t.threadId, t.record.projectRootPath),
        t.record.projectRootPath !== null
          ? deps.gitAuthz
              .resolveDefaultBranch(t.record.projectRootPath)
              .pipe(Effect.orElseSucceed(() => null))
          : Effect.succeed(null),
      ]);
      if (branch === null || branch === defaultBranch) return null;
      return branch;
    }),
    readRangeContext: Effect.fn("ContainerVcsDriver.readRangeContext")(function* (cwd, baseRef) {
      const t = yield* resolveTarget("readRangeContext", cwd);
      if (t.kind === "host") return yield* hostDriver.readRangeContext(cwd, baseRef);
      if (!isSafeGitArg(baseRef)) {
        return yield* refusedGitError("readRangeContext", cwd, `Invalid baseRef "${baseRef}".`);
      }
      const range = `${baseRef}...HEAD`;
      const [commitRes, summaryRes, patchRes] = yield* Effect.all([
        runContainerGit({
          operation: "readRangeContext.log",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: ["log", "--oneline", "--max-count=100", "--end-of-options", range, "--"],
        }),
        runContainerGit({
          operation: "readRangeContext.stat",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: [
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--stat",
            "--end-of-options",
            range,
            "--",
          ],
        }),
        runContainerGit({
          operation: "readRangeContext.patch",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: [
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "--end-of-options",
            range,
            "--",
          ],
          maxOutputBytes: 512 * 1024,
        }),
      ]);
      return {
        commitSummary: commitRes.stdout.trim(),
        diffSummary: summaryRes.stdout.trim(),
        diffPatch: patchRes.stdout,
      } satisfies GitRangeContext;
    }),
    getReviewBranchCommits: Effect.fn("ContainerVcsDriver.getReviewBranchCommits")(
      function* (input) {
        const t = yield* resolveTarget("getReviewBranchCommits", input.cwd);
        if (t.kind === "host") return yield* hostDriver.getReviewBranchCommits(input);
        if (input.baseRef !== undefined && !isSafeGitArg(input.baseRef)) {
          return yield* refusedGitError(
            "getReviewBranchCommits",
            input.cwd,
            `Invalid baseRef "${input.baseRef}".`,
          );
        }
        const range = input.baseRef ? `${input.baseRef}..HEAD` : "HEAD";
        const res = yield* runContainerGit({
          operation: "getReviewBranchCommits",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: [
            "log",
            "--max-count=201",
            "--format=%H%x1f%s%x1f%cI",
            "--end-of-options",
            range,
            "--",
          ],
          allowNonZeroExit: true,
        });
        const commits: Array<{ sha: string; subject: string; committedAt: string }> = [];
        for (const line of res.stdout.split("\n")) {
          if (line.trim().length === 0) continue;
          const [sha = "", subject = "", committedAt = ""] = line.split("\u001f");
          if (SHA_PATTERN.test(sha)) commits.push({ sha, subject, committedAt });
        }
        const truncated = commits.length > 200;
        return {
          commits: truncated ? commits.slice(0, 200) : commits,
          truncated,
        } satisfies ReviewBranchCommitsResult;
      },
    ),
    readConfigValue: Effect.fn("ContainerVcsDriver.readConfigValue")(function* (cwd, key) {
      const t = yield* resolveTarget("readConfigValue", cwd);
      if (t.kind === "host") return yield* hostDriver.readConfigValue(cwd, key);
      const res = yield* runContainerGit({
        operation: "readConfigValue",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "C",
        args: ["config", "--get", "--", key],
        allowNonZeroExit: true,
      });
      return res.exitCode === 0 ? res.stdout.trim() : null;
    }),
    resolvePublishedBranchRef: Effect.fn("ContainerVcsDriver.resolvePublishedBranchRef")(
      function* (cwd, branch) {
        const t = yield* resolveTarget("resolvePublishedBranchRef", cwd);
        if (t.kind === "host") return yield* hostDriver.resolvePublishedBranchRef(cwd, branch);
        const res = yield* runContainerGit({
          operation: "resolvePublishedBranchRef",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: [
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            `refs/remotes/origin/${branch}^{commit}`,
          ],
          allowNonZeroExit: true,
        });
        return res.exitCode === 0 ? `origin/${branch}` : null;
      },
    ),
    resolveRemoteTrackingCommit: Effect.fn("ContainerVcsDriver.resolveRemoteTrackingCommit")(
      function* (input) {
        const t = yield* resolveTarget("resolveRemoteTrackingCommit", input.cwd);
        if (t.kind === "host") return yield* hostDriver.resolveRemoteTrackingCommit(input);
        const remoteRefName = `refs/remotes/${input.fallbackRemoteName}/${input.refName}`;
        const res = yield* runContainerGit({
          operation: "resolveRemoteTrackingCommit",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "C",
          args: ["rev-parse", "--verify", "--end-of-options", `${remoteRefName}^{commit}`],
        });
        return { commitSha: res.stdout.trim(), remoteRefName };
      },
    ),
    remoteBranchExists: Effect.fn("ContainerVcsDriver.remoteBranchExists")(function* (input) {
      const t = yield* resolveTarget("remoteBranchExists", input.cwd);
      if (t.kind === "host") return yield* hostDriver.remoteBranchExists(input);
      const res = yield* runContainerGit({
        operation: "remoteBranchExists",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "C",
        args: [
          "rev-parse",
          "--verify",
          "--quiet",
          "--end-of-options",
          `refs/remotes/${input.remoteName}/${input.refName}^{commit}`,
        ],
        allowNonZeroExit: true,
      });
      return res.exitCode === 0;
    }),

    status: Effect.fn("ContainerVcsDriver.status")(function* (input) {
      const t = yield* resolveTarget("status", input.cwd);
      if (t.kind === "host") return yield* hostDriver.status(input);
      const details = yield* readStatusDetailsInContainer(
        input.cwd,
        t.threadId,
        t.record.projectRootPath,
        true,
      );
      return {
        isRepo: details.isRepo,
        hasPrimaryRemote: details.hasOriginRemote,
        isDefaultRef: details.isDefaultBranch,
        refName: details.branch,
        ...(details.headSha === undefined ? {} : { headSha: details.headSha }),
        hasWorkingTreeChanges: details.hasWorkingTreeChanges,
        workingTree: details.workingTree,
        hasUpstream: details.hasUpstream,
        aheadCount: details.aheadCount,
        behindCount: details.behindCount,
        aheadOfDefaultCount: details.aheadOfDefaultCount,
        pr: null,
      } satisfies VcsStatusResult;
    }),
    statusDetails: Effect.fn("ContainerVcsDriver.statusDetails")(function* (cwd, options) {
      const t = yield* resolveTarget("statusDetails", cwd);
      if (t.kind === "host") return yield* hostDriver.statusDetails(cwd, options);
      return yield* readStatusDetailsInContainer(
        cwd,
        t.threadId,
        t.record.projectRootPath,
        options?.includeNumstat ?? true,
      );
    }),
    statusDetailsLocal: Effect.fn("ContainerVcsDriver.statusDetailsLocal")(
      function* (cwd, options) {
        const t = yield* resolveTarget("statusDetailsLocal", cwd);
        if (t.kind === "host") return yield* hostDriver.statusDetailsLocal(cwd, options);
        return yield* readStatusDetailsInContainer(
          cwd,
          t.threadId,
          t.record.projectRootPath,
          options?.includeNumstat ?? true,
        );
      },
    ),
    statusDetailsRemote: Effect.fn("ContainerVcsDriver.statusDetailsRemote")(
      function* (cwd, options) {
        const t = yield* resolveTarget("statusDetailsRemote", cwd);
        if (t.kind === "host") return yield* hostDriver.statusDetailsRemote(cwd, options);
        const [details, defaultBranch] = yield* Effect.all([
          readStatusDetailsInContainer(cwd, t.threadId, t.record.projectRootPath, false),
          t.record.projectRootPath !== null
            ? deps.gitAuthz
                .resolveDefaultBranch(t.record.projectRootPath)
                .pipe(Effect.orElseSucceed(() => null))
            : Effect.succeed(null),
        ]);
        return {
          isRepo: true,
          hasPrimaryRemote: details.hasOriginRemote,
          defaultBranch,
          isDefaultBranch: details.isDefaultBranch,
          branch: details.branch,
          upstreamRef: details.upstreamRef,
          hasUpstream: details.hasUpstream,
          aheadCount: details.aheadCount,
          behindCount: details.behindCount,
          aheadOfDefaultCount: details.aheadOfDefaultCount,
        } satisfies GitRemoteStatusDetails;
      },
    ),
    readStatusPoll: (cwd, branch, refreshUpstream) =>
      deps.workspaces.resolvePath(cwd).pipe(
        Effect.flatMap((t) => {
          if (t.kind === "host") return hostDriver.readStatusPoll(cwd, branch, refreshUpstream);
          if (t.kind === "unknown") return Effect.succeed(null);
          return wrapped.statusDetailsRemote(cwd, { refreshUpstream }).pipe(
            Effect.map((details) => ({
              inputStamp: `${details.branch ?? ""}:${details.upstreamRef ?? ""}:${details.aheadCount}:${details.behindCount}`,
              inputStampAfterLookup: Effect.succeed(null),
              details,
              refsGeneration: 0,
            })),
            Effect.orElseSucceed(() => null),
          );
        }),
      ),
    resolvePushTarget: Effect.fn("ContainerVcsDriver.resolvePushTarget")(function* (cwd, current) {
      const t = yield* resolveTarget("resolvePushTarget", cwd);
      if (t.kind === "host") return yield* hostDriver.resolvePushTarget(cwd, current);
      if (t.record.projectRootPath === null) return null;
      const remotes = yield* deps.gitAuthz
        .getActiveGitContext({
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
        })
        .pipe(Effect.map((ctx) => ctx.remotes));
      const primary = remotes.find((r) => r.name === "origin") ?? remotes[0];
      if (primary === undefined) return null;
      return {
        remoteName: primary.name,
        branchName: current.branch,
        viaPushRemote: false,
      } satisfies GitPushTarget;
    }),
    getReviewDiffPreview: Effect.fn("ContainerVcsDriver.getReviewDiffPreview")(function* (input) {
      const t = yield* resolveTarget("getReviewDiffPreview", input.cwd);
      if (t.kind === "host") return yield* hostDriver.getReviewDiffPreview(input);
      if (input.commitSha !== undefined && !isSafeGitArg(input.commitSha)) {
        return yield* refusedGitError(
          "getReviewDiffPreview",
          input.cwd,
          `Invalid commitSha "${input.commitSha}".`,
        );
      }
      if (input.baseRef !== undefined && !isSafeGitArg(input.baseRef)) {
        return yield* refusedGitError(
          "getReviewDiffPreview",
          input.cwd,
          `Invalid baseRef "${input.baseRef}".`,
        );
      }
      const now = yield* DateTime.now;
      const ignoreWs = input.ignoreWhitespace === true ? ["-w"] : [];
      const diffTarget =
        input.commitSha !== undefined
          ? [`${input.commitSha}^..${input.commitSha}`]
          : input.sourceKind === "branch-range" && input.baseRef !== undefined
            ? [`${input.baseRef}...HEAD`]
            : ["HEAD"];
      const fileArgs = input.file ? ["--", input.file.path] : ["--"];
      const [patchRes, numstatRes] = yield* Effect.all([
        runContainerGit({
          operation: "getReviewDiffPreview.patch",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "W",
          args: [
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            ...ignoreWs,
            "--end-of-options",
            ...diffTarget,
            ...fileArgs,
          ],
          maxOutputBytes: 4 * 1024 * 1024,
          allowNonZeroExit: true,
        }),
        runContainerGit({
          operation: "getReviewDiffPreview.numstat",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "W",
          args: [
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--numstat",
            "-z",
            ...ignoreWs,
            "--end-of-options",
            ...diffTarget,
            ...fileArgs,
          ],
          allowNonZeroExit: true,
        }),
      ]);
      const parsed = parseNumstatZTotals(numstatRes.stdout);
      const files: Array<ReviewDiffFileStat> = parsed.files.map((f) => ({
        path: f.path,
        previousPath: null,
        changeType: "change" as ReviewDiffChangeType,
        additions: f.insertions,
        deletions: f.deletions,
      }));
      const sourceKind =
        input.commitSha !== undefined
          ? ("commit" as const)
          : input.sourceKind === "branch-range"
            ? ("branch-range" as const)
            : ("working-tree" as const);
      const source: ReviewDiffPreviewSource = {
        id: sourceKind,
        kind: sourceKind,
        title:
          sourceKind === "commit"
            ? `Commit ${input.commitSha!.slice(0, 8)}`
            : sourceKind === "branch-range"
              ? "Branch changes"
              : "Working tree",
        baseRef: input.baseRef ?? null,
        headRef: "HEAD",
        diff: input.metadataOnly === true ? "" : patchRes.stdout,
        diffHash: sha256Hex(patchRes.stdout).slice(0, 16),
        truncated: patchRes.stdoutTruncated,
        files,
      };
      return {
        cwd: input.cwd,
        generatedAt: now,
        sources: [source],
      } satisfies ReviewDiffPreviewResult;
    }),
    getReviewDiffFileContents: Effect.fn("ContainerVcsDriver.getReviewDiffFileContents")(
      function* (input) {
        const t = yield* resolveTarget("getReviewDiffFileContents", input.cwd);
        if (t.kind === "host") return yield* hostDriver.getReviewDiffFileContents(input);
        const oldRev = input.baseRef ?? "HEAD";
        const newRev = input.headRef ?? "HEAD";
        if (!isSafeGitArg(oldRev) || !isSafeGitArg(newRev)) {
          return yield* refusedGitError(
            "getReviewDiffFileContents",
            input.cwd,
            "Invalid revision for review diff file contents.",
          );
        }
        const [oldRes, newRes] = yield* Effect.all([
          input.changeType === "new"
            ? Effect.succeed({ stdout: "" })
            : runContainerGit({
                operation: "getReviewDiffFileContents.old",
                cwd: input.cwd,
                threadId: t.threadId,
                projectRootPath: t.record.projectRootPath,
                executionClass: "W",
                args: [
                  "show",
                  "--no-ext-diff",
                  "--no-textconv",
                  "--end-of-options",
                  `${oldRev}:${input.oldPath}`,
                ],
                allowNonZeroExit: true,
              }),
          input.changeType === "deleted"
            ? Effect.succeed({ stdout: "" })
            : input.sourceKind === "working-tree"
              ? deps.files !== undefined
                ? deps.files.workspace
                    .readAllBounded({
                      threadId: t.threadId,
                      relativePath: input.newPath,
                      maxBytes: 4 * 1024 * 1024,
                    })
                    .pipe(
                      Effect.map((r) => ({ stdout: r.data.toString("utf8") })),
                      Effect.catchIf(
                        (err) => err.code === "not_found",
                        () => Effect.succeed({ stdout: "" }),
                      ),
                      Effect.mapError((err) =>
                        refusedGitError("getReviewDiffFileContents.new", input.cwd, err.detail),
                      ),
                    )
                : Effect.fail(
                    refusedGitError(
                      "getReviewDiffFileContents.new",
                      input.cwd,
                      "ContainerFiles service is unavailable for confined workspace file reads.",
                    ),
                  )
              : runContainerGit({
                  operation: "getReviewDiffFileContents.new",
                  cwd: input.cwd,
                  threadId: t.threadId,
                  projectRootPath: t.record.projectRootPath,
                  executionClass: "W",
                  args: [
                    "show",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--end-of-options",
                    `${newRev}:${input.newPath}`,
                  ],
                  allowNonZeroExit: true,
                }),
        ]);
        return {
          oldContents: oldRes.stdout,
          newContents: newRes.stdout,
        } satisfies ReviewDiffFileContentsResult;
      },
    ),

    prepareCommitContext: Effect.fn("ContainerVcsDriver.prepareCommitContext")(
      function* (cwd, filePaths, options) {
        const t = yield* resolveTarget("prepareCommitContext", cwd);
        if (t.kind === "host")
          return yield* hostDriver.prepareCommitContext(cwd, filePaths, options);
        const addArgs =
          filePaths !== undefined && filePaths.length > 0
            ? ["add", "--", ...filePaths]
            : ["add", "-A"];
        yield* runContainerGit({
          operation: "prepareCommitContext.add",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: addArgs,
        });
        const statRes = yield* runContainerGit({
          operation: "prepareCommitContext.stat",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: ["diff", "--no-ext-diff", "--no-textconv", "--cached", "--stat"],
        });
        if (statRes.stdout.trim().length === 0) return null;
        const patch =
          options?.includePatch === false
            ? ""
            : (yield* runContainerGit({
                operation: "prepareCommitContext.patch",
                cwd,
                threadId: t.threadId,
                projectRootPath: t.record.projectRootPath,
                executionClass: "R",
                args: ["diff", "--no-ext-diff", "--no-textconv", "--cached", "--no-color"],
                maxOutputBytes: 512 * 1024,
              })).stdout;
        return {
          stagedSummary: statRes.stdout.trim(),
          stagedPatch: patch,
        } satisfies GitPreparedCommitContext;
      },
    ),
    commit: Effect.fn("ContainerVcsDriver.commit")(function* (cwd, subject, body, options) {
      const t = yield* resolveTarget("commit", cwd);
      if (t.kind === "host") return yield* hostDriver.commit(cwd, subject, body, options);
      if (options?.expectedBranch !== undefined) {
        const cur = yield* readCurrentBranchInContainer(cwd, t.threadId, t.record.projectRootPath);
        if (cur !== options.expectedBranch) {
          return yield* refusedGitError(
            "commit",
            cwd,
            `Expected branch ${options.expectedBranch}, found ${cur ?? "detached HEAD"}.`,
          );
        }
      }
      if (options?.stage !== undefined) {
        const stageArgs =
          options.stage.filePaths !== undefined && options.stage.filePaths.length > 0
            ? ["add", "--", ...options.stage.filePaths]
            : ["add", "-A"];
        yield* runContainerGit({
          operation: "commit.stage",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: stageArgs,
        });
      }
      const message = body.trim().length > 0 ? `${subject}\n\n${body}` : subject;
      const commitRes = yield* runContainerGit({
        operation: "commit",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["commit", "-m", message],
        timeoutMs: options?.timeoutMs,
        allowNonZeroExit: true,
        includeGatewayEnv: true,
      });
      if (commitRes.exitCode !== 0) {
        if (
          /nothing to commit|no changes added/i.test(`${commitRes.stdout}\n${commitRes.stderr}`)
        ) {
          return yield* new GitNothingToCommitError({
            operation: "commit",
            cwd,
            detail: "Nothing staged to commit.",
          });
        }
        return yield* refusedGitError(
          "commit",
          cwd,
          (commitRes.stderr || commitRes.stdout).trim() || "git commit failed",
        );
      }
      const shaRes = yield* runContainerGit({
        operation: "commit.sha",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["rev-parse", "HEAD"],
      });
      return { commitSha: shaRes.stdout.trim() };
    }),
    pushCurrentBranch: Effect.fn("ContainerVcsDriver.pushCurrentBranch")(
      function* (cwd, fallbackBranch, options) {
        const t = yield* resolveTarget("pushCurrentBranch", cwd);
        if (t.kind === "host")
          return yield* hostDriver.pushCurrentBranch(cwd, fallbackBranch, options);
        const branch =
          (yield* readCurrentBranchInContainer(cwd, t.threadId, t.record.projectRootPath)) ??
          fallbackBranch;
        if (branch === null) {
          return yield* refusedGitError("pushCurrentBranch", cwd, "Cannot push detached HEAD.");
        }
        if (options?.expectedBranch !== undefined && branch !== options.expectedBranch) {
          return yield* refusedGitError(
            "pushCurrentBranch",
            cwd,
            `Expected branch ${options.expectedBranch}, found ${branch}.`,
          );
        }
        const remoteName = options?.remoteName ?? "origin";
        if (!isSafeGitArg(remoteName) || !isSafeGitArg(branch)) {
          return yield* refusedGitError(
            "pushCurrentBranch",
            cwd,
            "Invalid remote or branch name for push.",
          );
        }
        const res = yield* runContainerGit({
          operation: "pushCurrentBranch",
          cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: [
            "push",
            "--set-upstream",
            "--",
            remoteName,
            `refs/heads/${branch}:refs/heads/${branch}`,
          ],
          timeoutMs: REMOTE_GIT_TIMEOUT_MS,
          includeGatewayEnv: true,
        });
        const upToDate = /everything up-to-date/i.test(`${res.stdout}\n${res.stderr}`);
        return {
          status: upToDate ? "skipped_up_to_date" : "pushed",
          branch,
          upstreamBranch: `${remoteName}/${branch}`,
          setUpstream: true,
        } satisfies GitPushResult;
      },
    ),
    pullCurrentBranch: Effect.fn("ContainerVcsDriver.pullCurrentBranch")(function* (cwd) {
      const t = yield* resolveTarget("pullCurrentBranch", cwd);
      if (t.kind === "host") return yield* hostDriver.pullCurrentBranch(cwd);
      const branch = yield* readCurrentBranchInContainer(cwd, t.threadId, t.record.projectRootPath);
      if (branch === null) {
        return yield* refusedGitError("pullCurrentBranch", cwd, "Cannot pull detached HEAD.");
      }
      const res = yield* runContainerGit({
        operation: "pullCurrentBranch",
        cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["pull", "--ff-only"],
        timeoutMs: REMOTE_GIT_TIMEOUT_MS,
        includeGatewayEnv: true,
      });
      const upToDate = /already up to date/i.test(res.stdout);
      return {
        status: upToDate ? "skipped_up_to_date" : "pulled",
        refName: branch,
        upstreamRef: null,
      } satisfies VcsPullResult;
    }),
    fetchRemote: Effect.fn("ContainerVcsDriver.fetchRemote")(function* (input) {
      const t = yield* resolveTarget("fetchRemote", input.cwd);
      if (t.kind === "host") return yield* hostDriver.fetchRemote(input);
      if (
        !isSafeGitArg(input.remoteName) ||
        (input.refName !== undefined && !isSafeGitArg(input.refName))
      ) {
        return yield* refusedGitError("fetchRemote", input.cwd, "Invalid remote or ref name.");
      }
      yield* runContainerGit({
        operation: "fetchRemote",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: [
          "fetch",
          "--no-tags",
          "--",
          input.remoteName,
          ...(input.refName ? [input.refName] : []),
        ],
        timeoutMs: REMOTE_GIT_TIMEOUT_MS,
        includeGatewayEnv: true,
      });
    }),
    fetchRemoteBranch: Effect.fn("ContainerVcsDriver.fetchRemoteBranch")(function* (input) {
      const t = yield* resolveTarget("fetchRemoteBranch", input.cwd);
      if (t.kind === "host") return yield* hostDriver.fetchRemoteBranch(input);
      if (
        !isSafeGitArg(input.remoteName) ||
        !isSafeGitArg(input.remoteBranch) ||
        !isSafeGitArg(input.localBranch)
      ) {
        return yield* refusedGitError(
          "fetchRemoteBranch",
          input.cwd,
          "Invalid remote or branch name.",
        );
      }
      yield* runContainerGit({
        operation: "fetchRemoteBranch",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: [
          "fetch",
          "--no-tags",
          "--",
          input.remoteName,
          `refs/heads/${input.remoteBranch}:refs/heads/${input.localBranch}`,
        ],
        timeoutMs: REMOTE_GIT_TIMEOUT_MS,
        includeGatewayEnv: true,
      });
    }),
    fetchRemoteTrackingBranch: Effect.fn("ContainerVcsDriver.fetchRemoteTrackingBranch")(
      function* (input) {
        const t = yield* resolveTarget("fetchRemoteTrackingBranch", input.cwd);
        if (t.kind === "host") return yield* hostDriver.fetchRemoteTrackingBranch(input);
        if (!isSafeGitArg(input.remoteName) || !isSafeGitArg(input.remoteBranch)) {
          return yield* refusedGitError(
            "fetchRemoteTrackingBranch",
            input.cwd,
            "Invalid remote or branch name.",
          );
        }
        yield* runContainerGit({
          operation: "fetchRemoteTrackingBranch",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: [
            "fetch",
            "--no-tags",
            "--",
            input.remoteName,
            `refs/heads/${input.remoteBranch}:refs/remotes/${input.remoteName}/${input.remoteBranch}`,
          ],
          timeoutMs: REMOTE_GIT_TIMEOUT_MS,
          includeGatewayEnv: true,
        });
      },
    ),
    fetchRefCommit: Effect.fn("ContainerVcsDriver.fetchRefCommit")(function* (input) {
      const t = yield* resolveTarget("fetchRefCommit", input.cwd);
      if (t.kind === "host") return yield* hostDriver.fetchRefCommit(input);
      const remoteName = input.remoteName ?? "origin";
      if (!isSafeGitArg(remoteName) || !isSafeGitArg(input.ref)) {
        return yield* refusedGitError("fetchRefCommit", input.cwd, "Invalid remote or ref name.");
      }
      yield* runContainerGit({
        operation: "fetchRefCommit",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["fetch", "--no-tags", "--", remoteName, input.ref],
        timeoutMs: REMOTE_GIT_TIMEOUT_MS,
        includeGatewayEnv: true,
      });
      const shaRes = yield* runContainerGit({
        operation: "fetchRefCommit.revParse",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["rev-parse", "--verify", "FETCH_HEAD^{commit}"],
      });
      return { commitSha: shaRes.stdout.trim() };
    }),
    setBranchUpstream: Effect.fn("ContainerVcsDriver.setBranchUpstream")(function* (input) {
      const t = yield* resolveTarget("setBranchUpstream", input.cwd);
      if (t.kind === "host") return yield* hostDriver.setBranchUpstream(input);
      if (
        !isSafeGitArg(input.remoteName) ||
        !isSafeGitArg(input.remoteBranch) ||
        !isSafeGitArg(input.branch)
      ) {
        return yield* refusedGitError("setBranchUpstream", input.cwd, "Invalid branch or remote.");
      }
      yield* runContainerGit({
        operation: "setBranchUpstream",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: [
          "branch",
          `--set-upstream-to=${input.remoteName}/${input.remoteBranch}`,
          "--",
          input.branch,
        ],
      });
    }),
    createBranch: Effect.fn("ContainerVcsDriver.createBranch")(function* (input) {
      const t = yield* resolveTarget("createBranch", input.cwd);
      if (t.kind === "host") return yield* hostDriver.createBranch(input);
      if (!isSafeGitArg(input.branch) || !isSafeGitArg(input.startPoint)) {
        return yield* refusedGitError("createBranch", input.cwd, "Invalid branch or startPoint.");
      }
      yield* runContainerGit({
        operation: "createBranch",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["branch", "--", input.branch, input.startPoint],
      });
    }),
    createRef: Effect.fn("ContainerVcsDriver.createRef")(function* (input) {
      const t = yield* resolveTarget("createRef", input.cwd);
      if (t.kind === "host") return yield* hostDriver.createRef(input);
      if (
        !isSafeGitArg(input.refName) ||
        (input.startPoint !== undefined && !isSafeGitArg(input.startPoint))
      ) {
        return yield* refusedGitError("createRef", input.cwd, "Invalid refName or startPoint.");
      }
      // Git < 2.44 (including Ubuntu noble's Git 2.43) rejects `--end-of-options` on checkout;
      // isSafeGitArg already forbids leading `-`, and trailing `--` separates refs from paths.
      const args =
        input.switchRef === true
          ? ["checkout", "-b", input.refName, ...(input.startPoint ? [input.startPoint] : []), "--"]
          : ["branch", "--", input.refName, ...(input.startPoint ? [input.startPoint] : [])];
      yield* runContainerGit({
        operation: "createRef",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args,
      });
      return { refName: input.refName };
    }),
    switchRef: Effect.fn("ContainerVcsDriver.switchRef")(function* (input) {
      const t = yield* resolveTarget("switchRef", input.cwd);
      if (t.kind === "host") return yield* hostDriver.switchRef(input);
      if (!isSafeGitArg(input.refName)) {
        return yield* refusedGitError("switchRef", input.cwd, `Invalid ref "${input.refName}".`);
      }
      // Verify ref resolves to a commit before checkout -- so a same-named file is never reverted.
      yield* runContainerGit({
        operation: "switchRef.verify",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["rev-parse", "--verify", "--quiet", "--end-of-options", `${input.refName}^{commit}`],
      });
      yield* runContainerGit({
        operation: "switchRef",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["checkout", input.refName, "--"],
      });
      const cur = yield* readCurrentBranchInContainer(
        input.cwd,
        t.threadId,
        t.record.projectRootPath,
      );
      return { refName: cur };
    }),
    renameBranch: Effect.fn("ContainerVcsDriver.renameBranch")(function* (input) {
      const t = yield* resolveTarget("renameBranch", input.cwd);
      if (t.kind === "host") return yield* hostDriver.renameBranch(input);
      yield* runContainerGit({
        operation: "renameBranch",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["branch", "-m", "--", input.oldBranch, input.newBranch],
      });
      return { branch: input.newBranch };
    }),
    deleteLocalBranch: Effect.fn("ContainerVcsDriver.deleteLocalBranch")(function* (input) {
      const t = yield* resolveTarget("deleteLocalBranch", input.cwd);
      if (t.kind === "host") return yield* hostDriver.deleteLocalBranch(input);
      yield* runContainerGit({
        operation: "deleteLocalBranch",
        cwd: input.cwd,
        threadId: t.threadId,
        projectRootPath: t.record.projectRootPath,
        executionClass: "R",
        args: ["branch", input.force === true ? "-D" : "-d", "--", input.refName],
      });
    }),
    refreshCheckedOutBranch: Effect.fn("ContainerVcsDriver.refreshCheckedOutBranch")(
      function* (input) {
        const t = yield* resolveTarget("refreshCheckedOutBranch", input.cwd);
        if (t.kind === "host") return yield* hostDriver.refreshCheckedOutBranch(input);
        const cur = yield* readCurrentBranchInContainer(
          input.cwd,
          t.threadId,
          t.record.projectRootPath,
        );
        const headRes = yield* runContainerGit({
          operation: "refreshCheckedOutBranch.head",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: ["rev-parse", "HEAD"],
        });
        const headCommit = headRes.stdout.trim();
        if (input.branch !== undefined && cur !== input.branch) {
          return { headCommit, moved: false, onTarget: headCommit === input.targetCommit };
        }
        if (headCommit === input.targetCommit) {
          return { headCommit, moved: false, onTarget: true };
        }
        if (!isSafeGitArg(input.targetCommit)) {
          return yield* refusedGitError(
            "refreshCheckedOutBranch",
            input.cwd,
            `Invalid targetCommit "${input.targetCommit}".`,
          );
        }
        const ff = yield* runContainerGit({
          operation: "refreshCheckedOutBranch.ff",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: ["merge", "--ff-only", "--end-of-options", input.targetCommit],
          allowNonZeroExit: true,
        });
        const nextHead = (yield* runContainerGit({
          operation: "refreshCheckedOutBranch.nextHead",
          cwd: input.cwd,
          threadId: t.threadId,
          projectRootPath: t.record.projectRootPath,
          executionClass: "R",
          args: ["rev-parse", "HEAD"],
        })).stdout.trim();
        return {
          headCommit: nextHead,
          moved: ff.exitCode === 0 && nextHead !== headCommit,
          onTarget: nextHead === input.targetCommit,
        };
      },
    ),

    createWorktree: (input, options) =>
      resolveTarget("createWorktree", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.createWorktree(input, options)
            : Effect.fail(
                refusedGitError(
                  "createWorktree",
                  input.cwd,
                  "Creating a nested worktree from a confined container worktree is refused.",
                ),
              ),
        ),
      ),
    prepareWorktreeCheckout: (cwd, refName) =>
      deps.workspaces
        .resolvePath(cwd)
        .pipe(
          Effect.flatMap((t) =>
            t.kind === "host"
              ? hostDriver.prepareWorktreeCheckout(cwd, refName)
              : Effect.succeed(Effect.succeed(null)),
          ),
        ),
    updateWorktreeSubmodules: (worktreePath, options) =>
      deps.workspaces
        .resolvePath(worktreePath)
        .pipe(
          Effect.flatMap((t) =>
            t.kind === "host"
              ? hostDriver.updateWorktreeSubmodules(worktreePath, options)
              : Effect.void,
          ),
        ),
    ensureRemote: (input) =>
      resolveTarget("ensureRemote", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.ensureRemote(input)
            : Effect.fail(
                refusedGitError(
                  "ensureRemote",
                  input.cwd,
                  "Mutating remotes inside a confined container worktree is refused.",
                ),
              ),
        ),
      ),
    writeConfigValue: (input) =>
      resolveTarget("writeConfigValue", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.writeConfigValue(input)
            : Effect.fail(
                refusedGitError(
                  "writeConfigValue",
                  input.cwd,
                  "Writing host Git config on a confined container worktree is refused.",
                ),
              ),
        ),
      ),
    initRepo: (input) =>
      resolveTarget("initRepo", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.initRepo(input)
            : Effect.fail(
                refusedGitError(
                  "initRepo",
                  input.cwd,
                  "Initializing a Git repository inside a confined container worktree is refused.",
                ),
              ),
        ),
      ),
    fetchRefIntoBranch: (input) =>
      resolveTarget("fetchRefIntoBranch", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.fetchRefIntoBranch(input)
            : Effect.fail(
                refusedGitError(
                  "fetchRefIntoBranch",
                  input.cwd,
                  "fetchRefIntoBranch is refused on confined container worktrees.",
                ),
              ),
        ),
      ),
    fetchWorktreeBaseCommit: (input) =>
      resolveTarget("fetchWorktreeBaseCommit", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.fetchWorktreeBaseCommit(input)
            : Effect.fail(
                refusedGitError(
                  "fetchWorktreeBaseCommit",
                  input.cwd,
                  "fetchWorktreeBaseCommit is refused on confined container worktrees.",
                ),
              ),
        ),
      ),
  };

  return wrapped;
}

/**
 * Wraps `VcsDriver` with full M2 container confinement routing across all 8 members + 13 checkpoints.
 */
export function wrapVcsDriver(
  hostDriver: VcsDriver.VcsDriver["Service"],
  deps: ContainerVcsDeps,
): VcsDriver.VcsDriver["Service"] {
  const resolveVcsTarget = (operation: string, cwd: string) =>
    deps.workspaces.resolvePath(cwd).pipe(
      Effect.filterOrFail(
        (resolved): resolved is Exclude<typeof resolved, { readonly kind: "unknown" }> =>
          resolved.kind !== "unknown",
        (resolved) =>
          refusedVcsError(
            operation,
            `Confined container path cannot be accessed because its container state is unknown (${resolved.kind === "unknown" ? resolved.reason : "unknown"}).`,
          ),
      ),
    );

  const routeCheckpoint = <A, R>(
    operation: keyof VcsDriver.VcsCheckpointOps,
    cwd: string,
    onHost: () => Effect.Effect<A, VcsError, R>,
    onContainer: (ops: VcsDriver.VcsCheckpointOps) => Effect.Effect<A, VcsError, R>,
  ): Effect.Effect<A, VcsError, R> =>
    resolveVcsTarget(`checkpoints.${operation}`, cwd).pipe(
      Effect.flatMap((t) =>
        t.kind === "host"
          ? onHost()
          : onContainer(
              makeContainerCheckpointOps({
                threadId: t.threadId,
                cwd,
                inspector: deps.inspector,
              }),
            ),
      ),
    );

  const checkpoints: VcsDriver.VcsCheckpointOps = {
    prepareCheckpoint: (cwd) =>
      deps.workspaces.resolvePath(cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? (hostDriver.checkpoints.prepareCheckpoint?.(cwd) ?? Effect.void)
            : t.kind === "container"
              ? (makeContainerCheckpointOps({
                  threadId: t.threadId,
                  cwd,
                  inspector: deps.inspector,
                }).prepareCheckpoint?.(cwd) ?? Effect.void)
              : Effect.void,
        ),
      ),
    captureCheckpoint: (input) =>
      routeCheckpoint(
        "captureCheckpoint",
        input.cwd,
        () => hostDriver.checkpoints.captureCheckpoint(input),
        (ops) => ops.captureCheckpoint(input),
      ),
    resolveCleanHead: (cwd) =>
      routeCheckpoint(
        "resolveCleanHead",
        cwd,
        () => hostDriver.checkpoints.resolveCleanHead(cwd),
        (ops) => ops.resolveCleanHead(cwd),
      ),
    captureHeadCheckpoint: (input) =>
      routeCheckpoint(
        "captureHeadCheckpoint",
        input.cwd,
        () => hostDriver.checkpoints.captureHeadCheckpoint(input),
        (ops) => ops.captureHeadCheckpoint(input),
      ),
    hasCheckpointRef: (input) =>
      routeCheckpoint(
        "hasCheckpointRef",
        input.cwd,
        () => hostDriver.checkpoints.hasCheckpointRef(input),
        (ops) => ops.hasCheckpointRef(input),
      ),
    copyCheckpointRef: (input) =>
      routeCheckpoint(
        "copyCheckpointRef",
        input.cwd,
        () => hostDriver.checkpoints.copyCheckpointRef(input),
        (ops) => ops.copyCheckpointRef(input),
      ),
    copyCheckpointRefIfUnchanged: (input) =>
      routeCheckpoint(
        "copyCheckpointRefIfUnchanged",
        input.cwd,
        () => hostDriver.checkpoints.copyCheckpointRefIfUnchanged(input),
        (ops) => ops.copyCheckpointRefIfUnchanged(input),
      ),
    prepareRestore: (input) =>
      deps.workspaces
        .resolvePath(input.cwd)
        .pipe(
          Effect.flatMap((t) =>
            t.kind === "host"
              ? (hostDriver.checkpoints.prepareRestore?.(input) ?? Effect.undefined)
              : Effect.undefined,
          ),
        ),
    restoreCheckpoint: (input) =>
      routeCheckpoint(
        "restoreCheckpoint",
        input.cwd,
        () => hostDriver.checkpoints.restoreCheckpoint(input),
        (ops) => ops.restoreCheckpoint(input),
      ),
    saveIndex: (cwd) =>
      deps.workspaces.resolvePath(cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.checkpoints.saveIndex(cwd)
            : t.kind === "container"
              ? makeContainerCheckpointOps({
                  threadId: t.threadId,
                  cwd,
                  inspector: deps.inspector,
                }).saveIndex(cwd)
              : Effect.succeed(Effect.void),
        ),
      ),
    diffCheckpoints: (input) =>
      routeCheckpoint(
        "diffCheckpoints",
        input.cwd,
        () => hostDriver.checkpoints.diffCheckpoints(input),
        (ops) => ops.diffCheckpoints(input),
      ),
    listAuthoredPaths: (input) =>
      routeCheckpoint(
        "listAuthoredPaths",
        input.cwd,
        () => hostDriver.checkpoints.listAuthoredPaths(input),
        (ops) => ops.listAuthoredPaths(input),
      ),
    deleteCheckpointRefs: (input) =>
      routeCheckpoint(
        "deleteCheckpointRefs",
        input.cwd,
        () => hostDriver.checkpoints.deleteCheckpointRefs(input),
        (ops) => ops.deleteCheckpointRefs(input),
      ),
  };

  return {
    checkpoints,
    execute: Effect.fn("ContainerVcsDriver.vcs.execute")(function* (input) {
      const t = yield* resolveVcsTarget(input.operation, input.cwd);
      if (t.kind === "host") return yield* hostDriver.execute(input);
      const checked = validateContainerGitExecuteArgs(input.args);
      if (!checked.ok) {
        return yield* refusedVcsError(input.operation, checked.reason);
      }
      let extraEnv: Array<string> = [
        ...HARDENED_CONTAINER_GIT_ENV,
        ...filterContainerGitEnv(input.env),
      ];
      if (checked.executionClass === "R" && t.record.projectRootPath !== null) {
        const activeGit = yield* deps.gitAuthz
          .getActiveGitContext({
            threadId: t.threadId,
            projectRootPath: t.record.projectRootPath,
          })
          .pipe(Effect.orElseSucceed(() => null));
        if (activeGit !== null) {
          extraEnv = [
            ...extraEnv,
            ...Object.entries(activeGit.gitConfigEnv).map(([k, v]) => `${k}=${v}`),
          ];
        }
      }
      const hardenedArgs = hardenContainerGitExecuteArgs(input.args, checked);
      const res = yield* deps.inspector
        .execCommand({
          threadId: t.threadId,
          executionClass: checked.executionClass,
          workingDir: "/workspace",
          cmd: [
            "git",
            "--git-dir=/noli/gitdir",
            "--work-tree=/workspace",
            ...HARDENED_CONTAINER_GIT_CONFIG_ARGS,
            ...hardenedArgs,
          ],
          env: extraEnv,
          stdin: input.stdin,
          timeoutMs: input.timeoutMs,
          maxOutputBytes: input.maxOutputBytes,
        })
        .pipe(
          Effect.mapError(
            (cause): VcsError =>
              new VcsProcessSpawnError({
                operation: input.operation,
                command: "git",
                cwd: input.cwd,
                cause,
              }),
          ),
        );
      if (res.exitCode !== 0 && input.allowNonZeroExit !== true) {
        return yield* new VcsProcessExitError({
          operation: input.operation,
          command: "git",
          cwd: input.cwd,
          exitCode: res.exitCode,
          detail: (res.stderr || res.stdout).trim().slice(0, 512) || "git failed in container",
          stderrLength: res.stderr.length,
          stderrTruncated: res.stderrTruncated,
        });
      }
      return {
        exitCode: res.exitCode as ChildProcessSpawner.ExitCode,
        stdout: res.stdout,
        stderr: res.stderr,
        stdoutTruncated: res.stdoutTruncated,
        stderrTruncated: res.stderrTruncated,
      };
    }),
    detectRepository: Effect.fn("ContainerVcsDriver.vcs.detectRepository")(function* (cwd) {
      const t = yield* resolveVcsTarget("detectRepository", cwd);
      if (t.kind === "host") return yield* hostDriver.detectRepository(cwd);
      const freshness = yield* makeFreshness;
      return {
        kind: "git",
        rootPath: t.worktreeRoot,
        metadataPath: null,
        freshness,
      };
    }),
    isInsideWorkTree: Effect.fn("ContainerVcsDriver.vcs.isInsideWorkTree")(function* (cwd) {
      const t = yield* resolveVcsTarget("isInsideWorkTree", cwd);
      if (t.kind === "host") return yield* hostDriver.isInsideWorkTree(cwd);
      return true;
    }),
    listRemotes: Effect.fn("ContainerVcsDriver.vcs.listRemotes")(function* (cwd) {
      const t = yield* resolveVcsTarget("listRemotes", cwd);
      if (t.kind === "host") return yield* hostDriver.listRemotes(cwd);
      if (t.record.projectRootPath === null) {
        return { remotes: [], freshness: yield* makeFreshness };
      }
      return yield* hostDriver.listRemotes(t.record.projectRootPath);
    }),
    listWorkspaceFiles: Effect.fn("ContainerVcsDriver.vcs.listWorkspaceFiles")(function* (cwd) {
      const t = yield* resolveVcsTarget("listWorkspaceFiles", cwd);
      if (t.kind === "host") return yield* hostDriver.listWorkspaceFiles(cwd);
      const res = yield* deps.inspector
        .execCommand({
          threadId: t.threadId,
          executionClass: "W",
          workingDir: "/workspace",
          cmd: [
            "git",
            "--git-dir=/noli/gitdir",
            "--work-tree=/workspace",
            ...HARDENED_CONTAINER_GIT_CONFIG_ARGS,
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
          ],
          env: [...HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
          maxOutputBytes: 16 * 1024 * 1024,
        })
        .pipe(
          Effect.mapError(
            (cause): VcsError =>
              new VcsProcessSpawnError({
                operation: "listWorkspaceFiles",
                command: "git",
                cwd,
                cause,
              }),
          ),
        );
      const paths = res.stdout
        .split("\0")
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0);
      return {
        paths,
        truncated: res.stdoutTruncated,
        freshness: yield* makeFreshness,
      };
    }),
    filterIgnoredPaths: Effect.fn("ContainerVcsDriver.vcs.filterIgnoredPaths")(
      function* (cwd, relativePaths) {
        const t = yield* resolveVcsTarget("filterIgnoredPaths", cwd);
        if (t.kind === "host") return yield* hostDriver.filterIgnoredPaths(cwd, relativePaths);
        if (relativePaths.length === 0) return [];
        const res = yield* deps.inspector
          .execCommand({
            threadId: t.threadId,
            executionClass: "W",
            workingDir: "/workspace",
            cmd: [
              "git",
              "--git-dir=/noli/gitdir",
              "--work-tree=/workspace",
              ...HARDENED_CONTAINER_GIT_CONFIG_ARGS,
              "check-ignore",
              "-z",
              "--stdin",
            ],
            env: [...HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
            stdin: `${relativePaths.join("\0")}\0`,
          })
          .pipe(
            Effect.mapError(
              (cause): VcsError =>
                new VcsProcessSpawnError({
                  operation: "filterIgnoredPaths",
                  command: "git",
                  cwd,
                  cause,
                }),
            ),
          );
        if (res.exitCode !== 0 && res.exitCode !== 1) return [];
        return res.stdout.split("\0").filter((entry) => entry.length > 0);
      },
    ),
    initRepository: (input) =>
      resolveVcsTarget("initRepository", input.cwd).pipe(
        Effect.flatMap((t) =>
          t.kind === "host"
            ? hostDriver.initRepository(input)
            : Effect.fail(
                refusedVcsError(
                  "initRepository",
                  "Initializing a repository inside a confined container worktree is refused.",
                ),
              ),
        ),
      ),
  };
}

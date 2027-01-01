// oxlint-disable effecttsgo/node-builtin-import -- canonical path comparison and chmod 0444 for read-only host .git pointer files.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerConfinementError, ContainerOperationError } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { parseGitfileTarget } from "../project/worktreeContainer.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const IMPORT_TIMEOUT = Duration.minutes(2);
export const IMPORT_MAX_PACK_BYTES = 256 * 1024 * 1024;
const STDIO_CAPTURE_MAX_BYTES = 128 * 1024;

export interface PreparedHostGitIsolation {
  readonly hostObjectsDir: string;
  readonly hostGitPointerFile: string;
  readonly baseRef: string;
  readonly baseCommit: string;
}

export interface ContainerGitImportInput {
  readonly threadId: ThreadId;
  /** Optional broker thread target when running through an ephemeral read-only inspect container. */
  readonly execThreadId?: string | undefined;
  readonly projectRootPath: string;
  readonly brokerBin: string;
  readonly controlSocketPath: string;
  readonly containerUser: string;
  /** Host-enforced stdout byte cap on `exec-stdio` (defaults to 256 MiB). */
  readonly maxStdoutBytes?: number | undefined;
}

export interface ContainerGitImportResult {
  readonly importedRef: string;
  readonly importedCommit: string;
  readonly importedBranches: ReadonlyArray<string>;
}

export const hostBaseKeepRef = (threadId: ThreadId): string =>
  `refs/noli/bases/${ContainerPaths.containerThreadSlug(threadId)}`;

export const hostImportedThreadRef = (threadId: ThreadId): string =>
  `refs/noli/threads/${ContainerPaths.containerThreadSlug(threadId)}`;

/** Sibling namespace to `hostImportedThreadRef` to avoid Git ref file/directory conflicts. */
export const hostImportedBranchPrefix = (threadId: ThreadId): string =>
  `refs/noli/thread-branches/${ContainerPaths.containerThreadSlug(threadId)}`;

/** Sibling namespace preserving earlier imported tips before force-updates. */
export const hostImportedHistoryPrefix = (threadId: ThreadId): string =>
  `refs/noli/thread-history/${ContainerPaths.containerThreadSlug(threadId)}`;

const SHA_PATTERN = /^[0-9a-f]{40,64}$/;

const realpathOrResolve = async (target: string): Promise<string> => {
  const resolved = NodePath.resolve(target);
  try {
    return await NodeFSP.realpath(resolved);
  } catch {
    return resolved;
  }
};

const collectBoundedText = (
  stream: Stream.Stream<Uint8Array, PlatformError.PlatformError>,
  maxBytes: number,
): Effect.Effect<string> =>
  Stream.runFold(
    stream,
    () => ({ chunks: [] as Array<Uint8Array>, total: 0 }),
    (acc, chunk) => {
      if (acc.total >= maxBytes) return acc;
      const take = chunk.subarray(0, maxBytes - acc.total);
      acc.chunks.push(take);
      acc.total += take.length;
      return acc;
    },
  ).pipe(
    Effect.map(({ chunks }) => Buffer.concat(chunks).toString("utf8")),
    Effect.orElseSucceed(() => ""),
  );

/**
 * Container threads require a dedicated worktree so the owner's main checkout and shared `.git`
 * stay unreachable from inside the container.
 */
export const assertDedicatedWorktree = Effect.fn("ContainerGit.assertDedicatedWorktree")(function* (
  projectRootPath: string,
  worktreePath: string | null | undefined,
) {
  if (!worktreePath || worktreePath.trim().length === 0) {
    return yield* new ContainerConfinementError({
      code: "local_workspace_unsupported",
      reason:
        "Container threads require a dedicated worktree and cannot run directly in a Local workspace.",
    });
  }
  const [realProject, realWorktree] = yield* Effect.promise(() =>
    Promise.all([realpathOrResolve(projectRootPath), realpathOrResolve(worktreePath)]),
  );
  if (realProject === realWorktree) {
    return yield* new ContainerConfinementError({
      code: "local_workspace_unsupported",
      reason:
        "Container threads require a dedicated worktree and cannot run directly in the main repository checkout.",
    });
  }
  return realWorktree;
});

export class ContainerGit extends Context.Service<
  ContainerGit,
  {
    readonly resolveHostObjectsDir: (
      projectRootPath: string,
    ) => Effect.Effect<string, ContainerOperationError>;
    readonly prepareIsolation: (input: {
      readonly threadId: ThreadId;
      readonly projectRootPath: string;
      readonly worktreePath: string | null | undefined;
    }) => Effect.Effect<
      PreparedHostGitIsolation,
      ContainerConfinementError | ContainerOperationError
    >;
    readonly importCommits: (
      input: ContainerGitImportInput,
    ) => Effect.Effect<ContainerGitImportResult, ContainerOperationError>;
    readonly countUnimportedCommits: (
      input: ContainerGitImportInput & {
        readonly baseCommit: string;
      },
    ) => Effect.Effect<number, ContainerOperationError>;
    readonly cleanupIsolation: (input: {
      readonly threadId: ThreadId;
      readonly projectRootPath: string | null;
    }) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerGit") {}

const make = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const paths = yield* ContainerPaths.ContainerPaths;

  /**
   * Spawns a command, captures stdout+stderr, and explicitly verifies exitCode === 0.
   * Unlike `spawner.string`, non-zero exit codes (such as `fsckObjects` rejecting a malicious pack)
   * always fail with `ContainerOperationError`.
   */
  const runChecked = Effect.fnUntraced(function* (
    operation: string,
    command: ChildProcess.Command,
    timeout: Duration.Input = Duration.seconds(30),
  ) {
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner.spawn(command).pipe(
          Effect.mapError(
            (cause) =>
              new ContainerOperationError({
                operation,
                detail: cause.message,
              }),
          ),
        );
        const [stdout, stderr, exitCode] = yield* Effect.all(
          [
            collectBoundedText(handle.stdout, STDIO_CAPTURE_MAX_BYTES),
            collectBoundedText(handle.stderr, STDIO_CAPTURE_MAX_BYTES),
            handle.exitCode.pipe(
              Effect.mapError(
                (cause) =>
                  new ContainerOperationError({
                    operation,
                    detail: cause.message,
                  }),
              ),
            ),
          ],
          { concurrency: "unbounded" },
        );
        if (exitCode !== 0) {
          return yield* new ContainerOperationError({
            operation,
            detail: `exited with code ${exitCode}: ${(stderr || stdout).trim()}`,
          });
        }
        return stdout.trim();
      }),
    ).pipe(
      Effect.timeoutOrElse({
        duration: timeout,
        orElse: () =>
          Effect.fail(
            new ContainerOperationError({
              operation,
              detail: `timed out after ${Duration.format(Duration.fromInputUnsafe(timeout))}`,
            }),
          ),
      }),
    );
  });

  const runGitInProjectRoot = Effect.fnUntraced(function* (
    operation: string,
    projectRootPath: string,
    args: ReadonlyArray<string>,
    env?: Readonly<Record<string, string>>,
    timeout: Duration.Input = Duration.seconds(30),
  ) {
    const command = ChildProcess.make(
      "git",
      ["-C", projectRootPath, ...args],
      env === undefined ? {} : { env, extendEnv: true },
    );
    return yield* runChecked(operation, command, timeout);
  });

  const runBrokerGitInContainer = Effect.fnUntraced(function* (
    operation: string,
    input: ContainerGitImportInput,
    gitArgs: ReadonlyArray<string>,
  ) {
    const command = ChildProcess.make(input.brokerBin, [
      "exec-stdio",
      "--control",
      input.controlSocketPath,
      "--thread",
      input.execThreadId ?? input.threadId,
      "--user",
      input.containerUser,
      // Explicitly use `/tmp` (always mounted in both thread and read-only git-inspect containers)
      // because exec-stdio defaults `--workdir` to `/workspace`, which does not exist in inspect containers.
      "--workdir",
      "/tmp",
      "--",
      "git",
      "--git-dir=/noli/gitdir",
      ...gitArgs,
    ]);
    return yield* runChecked(operation, command, Duration.seconds(30));
  });

  const resolveHostObjectsDir = Effect.fn("ContainerGit.resolveHostObjectsDir")(function* (
    projectRootPath: string,
  ) {
    const commonDirRaw = yield* runGitInProjectRoot("gitCommonDir", projectRootPath, [
      "rev-parse",
      "--git-common-dir",
    ]);
    const commonDir = yield* Effect.promise(() =>
      realpathOrResolve(NodePath.resolve(projectRootPath, commonDirRaw)),
    );
    return NodePath.join(commonDir, "objects");
  });

  // Read the base commit for a freshly created worktree without running host `git` inside it:
  // inspect its `.git` file as plain text only to look up the already-host-owned gitdir under
  // `<projectRoot>/.git/worktrees/`, validating with realpath and guarding against flag injection.
  const resolveBaseCommit = Effect.fnUntraced(function* (
    projectRootPath: string,
    worktreePath: string,
    commonDir: string,
  ) {
    const dotGit = yield* Effect.promise(() =>
      NodeFSP.readFile(NodePath.join(worktreePath, ".git"), "utf8").catch(() => null),
    );
    const gitdirRel = dotGit === null ? undefined : parseGitfileTarget(dotGit);
    if (gitdirRel !== undefined) {
      const candidate = yield* Effect.promise(() =>
        realpathOrResolve(NodePath.resolve(worktreePath, gitdirRel)),
      );
      const worktreesRoot = yield* Effect.promise(() =>
        realpathOrResolve(NodePath.join(commonDir, "worktrees")),
      );
      if (candidate.startsWith(`${worktreesRoot}${NodePath.sep}`)) {
        const headRaw = yield* Effect.promise(() =>
          NodeFSP.readFile(NodePath.join(candidate, "HEAD"), "utf8").catch(() => null),
        );
        if (headRaw !== null) {
          const trimmed = headRaw.trim();
          const refTarget = trimmed.startsWith("ref:")
            ? trimmed.slice("ref:".length).trim()
            : trimmed;
          if (refTarget.length > 0 && !refTarget.startsWith("-")) {
            const sha = yield* runGitInProjectRoot("resolveBaseCommit", projectRootPath, [
              "rev-parse",
              "--verify",
              "--end-of-options",
              `${refTarget}^{commit}`,
            ]).pipe(Effect.orElseSucceed(() => ""));
            if (SHA_PATTERN.test(sha)) return sha;
          }
        }
      }
    }
    const fallback = yield* runGitInProjectRoot("resolveHead", projectRootPath, [
      "rev-parse",
      "--verify",
      "HEAD^{commit}",
    ]);
    if (!SHA_PATTERN.test(fallback)) {
      return yield* new ContainerOperationError({
        operation: "resolveBaseCommit",
        detail: `Could not resolve a valid base commit in ${projectRootPath}.`,
      });
    }
    return fallback;
  });

  const prepareIsolation = Effect.fn("ContainerGit.prepareIsolation")(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string;
    readonly worktreePath: string | null | undefined;
  }) {
    const worktreePath = yield* assertDedicatedWorktree(input.projectRootPath, input.worktreePath);
    const commonDirRaw = yield* runGitInProjectRoot("gitCommonDir", input.projectRootPath, [
      "rev-parse",
      "--git-common-dir",
    ]);
    const commonDir = yield* Effect.promise(() =>
      realpathOrResolve(NodePath.resolve(input.projectRootPath, commonDirRaw)),
    );
    const hostObjectsDir = NodePath.join(commonDir, "objects");
    const baseCommit = yield* resolveBaseCommit(input.projectRootPath, worktreePath, commonDir);
    const baseRef = hostBaseKeepRef(input.threadId);

    // Pin baseCommit in the parent repo so `git gc` / repack never drops objects needed by `:ro` alternates.
    yield* runGitInProjectRoot("pinBaseRef", input.projectRootPath, [
      "update-ref",
      baseRef,
      baseCommit,
    ]);

    // Write a Noli-owned read-only pointer outside the worktree; Docker mounts it `:ro` at `/workspace/.git` (A1).
    const pointerFile = paths.gitPointerPathFor(input.threadId);
    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.rm(pointerFile, { force: true });
        await NodeFSP.writeFile(pointerFile, "gitdir: /noli/gitdir\n", { mode: 0o444 });
        await NodeFSP.chmod(pointerFile, 0o444);
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "writeGitPointer",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });

    return {
      hostObjectsDir,
      hostGitPointerFile: pointerFile,
      baseRef,
      baseCommit,
    };
  });

  // Collect all host commit SHAs already imported for this thread (HEAD, per-branch refs, and
  // preserved history refs). Fails closed on Git errors (empty output with exit 0 is normal when
  // no refs exist yet) so previously imported work can never be silently dropped.
  const listHostImportedShas = Effect.fnUntraced(function* (
    projectRootPath: string,
    threadId: ThreadId,
  ) {
    const headRef = hostImportedThreadRef(threadId);
    const branchPrefix = hostImportedBranchPrefix(threadId);
    const historyPrefix = hostImportedHistoryPrefix(threadId);
    const raw = yield* runGitInProjectRoot("listHostImportedShas", projectRootPath, [
      "for-each-ref",
      "--format=%(objectname)",
      headRef,
      branchPrefix,
      historyPrefix,
    ]);
    const shas = new Set<string>();
    for (const line of raw.split("\n")) {
      const sha = line.trim();
      if (SHA_PATTERN.test(sha)) shas.add(sha);
    }
    return [...shas];
  });

  // Always import commits over `git-upload-pack` with `fsckObjects=true` (never `git bundle`, which
  // silently bypasses fsckObjects on Git 2.43), importing BOTH HEAD and every branch under
  // `refs/heads/*`, preserving earlier imported tips in `.../history/<sha>`, enforcing the byte cap
  // directly on host `exec-stdio --max-stdout-bytes`, and verifying every imported tip SHA.
  const importCommits = Effect.fn("ContainerGit.importCommits")(function* (
    input: ContainerGitImportInput,
  ) {
    const expectedHead = yield* runBrokerGitInContainer("resolveContainerHead", input, [
      "rev-parse",
      "--verify",
      "HEAD^{commit}",
    ]);
    if (!SHA_PATTERN.test(expectedHead)) {
      return yield* new ContainerOperationError({
        operation: "resolveContainerHead",
        detail: `Container HEAD did not resolve to a commit SHA: ${expectedHead}`,
      });
    }

    const rawBranches = yield* runBrokerGitInContainer("listContainerBranches", input, [
      "for-each-ref",
      "--format=%(refname:strip=2) %(objectname)",
      "refs/heads",
    ]);
    const containerBranches: Array<{ readonly name: string; readonly sha: string }> = [];
    for (const line of rawBranches.split("\n")) {
      const trimmed = line.trim();
      if (trimmed.length === 0) continue;
      const space = trimmed.lastIndexOf(" ");
      if (space <= 0) continue;
      const name = trimmed.slice(0, space);
      const sha = trimmed.slice(space + 1);
      if (SHA_PATTERN.test(sha)) containerBranches.push({ name, sha });
    }

    const importedRef = hostImportedThreadRef(input.threadId);
    const branchPrefix = hostImportedBranchPrefix(input.threadId);
    const historyPrefix = hostImportedHistoryPrefix(input.threadId);

    // Pin previously imported tips before clearing/force-updating so a rebase/reset in the container
    // never makes earlier host-imported commits unreachable. Fail closed if pinning fails.
    const previousShas = yield* listHostImportedShas(input.projectRootPath, input.threadId);
    for (const prevSha of previousShas) {
      yield* runGitInProjectRoot("preserveImportedTip", input.projectRootPath, [
        "update-ref",
        `${historyPrefix}/${prevSha.slice(0, 12)}`,
        prevSha,
      ]);
    }

    // Clear stale imported branch refs after pinning history so renaming `foo` -> `foo/bar`
    // between imports never triggers a Git ref directory/file conflict during fetch.
    const existingBranchRefsRaw = yield* runGitInProjectRoot(
      "listHostImportedBranches",
      input.projectRootPath,
      ["for-each-ref", "--format=%(refname)", branchPrefix],
    );
    const incomingBranchRefs = new Set(
      containerBranches.map((branch) => `${branchPrefix}/${branch.name}`),
    );
    for (const line of existingBranchRefsRaw.split("\n")) {
      const refName = line.trim();
      if (refName.length === 0 || incomingBranchRefs.has(refName)) continue;
      yield* runGitInProjectRoot("pruneStaleImportedBranch", input.projectRootPath, [
        "update-ref",
        "-d",
        refName,
      ]);
    }

    const maxBytes = input.maxStdoutBytes ?? IMPORT_MAX_PACK_BYTES;
    const uploadPackCmd =
      'exec "$NOLI_BROKER_BIN" exec-stdio --control "$NOLI_BROKER_CONTROL" --thread "$NOLI_BROKER_THREAD" --user "$NOLI_BROKER_USER" --workdir /tmp --max-stdout-bytes "$NOLI_MAX_STDOUT_BYTES" -- git-upload-pack /noli/gitdir #';

    const refspecs = [`+HEAD:${importedRef}`, `+refs/heads/*:${branchPrefix}/*`];
    yield* runGitInProjectRoot(
      "importCommits",
      input.projectRootPath,
      [
        "-c",
        "transfer.fsckObjects=true",
        "-c",
        "fetch.fsckObjects=true",
        "-c",
        "protocol.file.allow=always",
        "fetch",
        "--no-tags",
        "--no-recurse-submodules",
        `--upload-pack=${uploadPackCmd}`,
        ".",
        ...refspecs,
      ],
      {
        NOLI_BROKER_BIN: input.brokerBin,
        NOLI_BROKER_CONTROL: input.controlSocketPath,
        NOLI_BROKER_THREAD: input.execThreadId ?? input.threadId,
        NOLI_BROKER_USER: input.containerUser,
        NOLI_MAX_STDOUT_BYTES: String(maxBytes),
      },
      IMPORT_TIMEOUT,
    );

    const importedCommit = yield* runGitInProjectRoot(
      "resolveImportedCommit",
      input.projectRootPath,
      ["rev-parse", "--verify", `${importedRef}^{commit}`],
    );
    if (importedCommit !== expectedHead) {
      return yield* new ContainerOperationError({
        operation: "importCommits",
        detail: `Imported HEAD commit ${importedCommit} does not match container HEAD ${expectedHead}.`,
      });
    }

    const importedBranches: Array<string> = [];
    for (const branch of containerBranches) {
      const targetRef = `${branchPrefix}/${branch.name}`;
      const gotSha = yield* runGitInProjectRoot("verifyImportedBranch", input.projectRootPath, [
        "rev-parse",
        "--verify",
        "--end-of-options",
        `${targetRef}^{commit}`,
      ]);
      if (gotSha !== branch.sha) {
        return yield* new ContainerOperationError({
          operation: "importCommits",
          detail: `Imported branch ${branch.name} (${gotSha}) does not match container tip (${branch.sha}).`,
        });
      }
      importedBranches.push(targetRef);
    }

    return { importedRef, importedCommit, importedBranches };
  });

  // Counts commits reachable from HEAD and all `refs/heads/*` branches in `/noli/gitdir` that are
  // not yet reachable from `baseCommit` or any host-imported ref for this thread. (Stashes, tags,
  // and unreachable detached commits are intentionally outside M1's branch-tip preservation scope.)
  const countUnimportedCommits = Effect.fn("ContainerGit.countUnimportedCommits")(function* (
    input: ContainerGitImportInput & { readonly baseCommit: string },
  ) {
    if (!SHA_PATTERN.test(input.baseCommit)) {
      return yield* new ContainerOperationError({
        operation: "countUnimportedCommits",
        detail: "Invalid base commit SHA for unimported commit check.",
      });
    }
    const knownHostShas = new Set<string>([
      input.baseCommit,
      ...(yield* listHostImportedShas(input.projectRootPath, input.threadId)),
    ]);

    const out = yield* runBrokerGitInContainer("countUnimportedCommits", input, [
      "rev-list",
      "--count",
      "HEAD",
      "--branches",
      "--not",
      ...knownHostShas,
    ]);
    const count = Number.parseInt(out, 10);
    if (!Number.isFinite(count) || count < 0) {
      return yield* new ContainerOperationError({
        operation: "countUnimportedCommits",
        detail: `Unexpected rev-list count output: ${out}`,
      });
    }
    return count;
  });

  const cleanupIsolation = Effect.fn("ContainerGit.cleanupIsolation")(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string | null;
  }) {
    if (input.projectRootPath !== null) {
      yield* runGitInProjectRoot("deleteBaseRef", input.projectRootPath, [
        "update-ref",
        "-d",
        hostBaseKeepRef(input.threadId),
      ]).pipe(Effect.ignore);
    }
    yield* Effect.promise(() =>
      NodeFSP.rm(paths.gitPointerPathFor(input.threadId), { force: true }).catch(() => {}),
    );
  });

  return ContainerGit.of({
    resolveHostObjectsDir,
    prepareIsolation,
    importCommits,
    countUnimportedCommits,
    cleanupIsolation,
  });
});

export const layer = Layer.effect(ContainerGit, make);

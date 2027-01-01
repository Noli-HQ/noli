// oxlint-disable effecttsgo/node-builtin-import -- canonical path comparison and chmod 0444 for read-only host .git pointer files.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerConfinementError, ContainerOperationError } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { parseGitfileTarget } from "../project/worktreeContainer.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

export interface PreparedHostGitIsolation {
  readonly hostObjectsDir: string;
  readonly hostGitPointerFile: string;
  readonly baseRef: string;
  readonly baseCommit: string;
}

export interface ContainerGitImportInput {
  readonly threadId: ThreadId;
  readonly projectRootPath: string;
  readonly brokerBin: string;
  readonly controlSocketPath: string;
  readonly containerUser: string;
}

export interface ContainerGitImportResult {
  readonly importedRef: string;
  readonly importedCommit: string;
}

export const hostBaseKeepRef = (threadId: ThreadId): string =>
  `refs/noli/bases/${ContainerPaths.containerThreadSlug(threadId)}`;

export const hostImportedThreadRef = (threadId: ThreadId): string =>
  `refs/noli/threads/${ContainerPaths.containerThreadSlug(threadId)}`;

const SHA_PATTERN = /^[0-9a-f]{40,64}$/;

const realpathOrResolve = async (target: string): Promise<string> => {
  const resolved = NodePath.resolve(target);
  try {
    return await NodeFSP.realpath(resolved);
  } catch {
    return resolved;
  }
};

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

  const runGitInProjectRoot = Effect.fnUntraced(function* (
    operation: string,
    projectRootPath: string,
    args: ReadonlyArray<string>,
    env?: Readonly<Record<string, string>>,
  ) {
    const command = ChildProcess.make(
      "git",
      ["-C", projectRootPath, ...args],
      env === undefined ? {} : { env, extendEnv: true },
    );
    const output = yield* spawner.string(command).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation,
            detail: cause.message,
          }),
      ),
    );
    return output.trim();
  });

  // Read the base commit for a freshly created worktree without running host `git` inside it:
  // inspect its `.git` file as plain text only to look up the already-host-owned gitdir under
  // `<projectRoot>/.git/worktrees/`, then resolve the ref inside `projectRootPath`.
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
      const candidate = NodePath.resolve(worktreePath, gitdirRel);
      const worktreesRoot = NodePath.join(commonDir, "worktrees");
      if (candidate.startsWith(`${worktreesRoot}${NodePath.sep}`)) {
        const headRaw = yield* Effect.promise(() =>
          NodeFSP.readFile(NodePath.join(candidate, "HEAD"), "utf8").catch(() => null),
        );
        if (headRaw !== null) {
          const trimmed = headRaw.trim();
          const refTarget = trimmed.startsWith("ref:")
            ? trimmed.slice("ref:".length).trim()
            : trimmed;
          const sha = yield* runGitInProjectRoot("resolveBaseCommit", projectRootPath, [
            "rev-parse",
            "--verify",
            `${refTarget}^{commit}`,
          ]).pipe(Effect.orElseSucceed(() => ""));
          if (SHA_PATTERN.test(sha)) return sha;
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

  // Always import commits over `git-upload-pack` with `fsckObjects=true` (never `git bundle`, which
  // silently bypasses fsckObjects on Git 2.43). Every dynamic parameter passes via env vars so no
  // path or thread ID is ever shell-interpolated.
  const importCommits = Effect.fn("ContainerGit.importCommits")(function* (
    input: ContainerGitImportInput,
  ) {
    const importedRef = hostImportedThreadRef(input.threadId);
    const uploadPackCmd =
      'exec "$NOLI_BROKER_BIN" exec-stdio --control "$NOLI_BROKER_CONTROL" --thread "$NOLI_BROKER_THREAD" --user "$NOLI_BROKER_USER" -- git-upload-pack /noli/gitdir #';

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
        `+HEAD:${importedRef}`,
      ],
      {
        NOLI_BROKER_BIN: input.brokerBin,
        NOLI_BROKER_CONTROL: input.controlSocketPath,
        NOLI_BROKER_THREAD: input.threadId,
        NOLI_BROKER_USER: input.containerUser,
      },
    );

    const importedCommit = yield* runGitInProjectRoot(
      "resolveImportedCommit",
      input.projectRootPath,
      ["rev-parse", "--verify", `${importedRef}^{commit}`],
    );
    return { importedRef, importedCommit };
  });

  const countUnimportedCommits = Effect.fn("ContainerGit.countUnimportedCommits")(function* (
    input: ContainerGitImportInput & { readonly baseCommit: string },
  ) {
    const importedRef = hostImportedThreadRef(input.threadId);
    const importedSha = yield* runGitInProjectRoot("resolveImported", input.projectRootPath, [
      "rev-parse",
      "--verify",
      `${importedRef}^{commit}`,
    ]).pipe(Effect.orElseSucceed(() => ""));
    const compareBase = SHA_PATTERN.test(importedSha) ? importedSha : input.baseCommit;
    if (!SHA_PATTERN.test(compareBase)) return 0;

    const cmd = ChildProcess.make(input.brokerBin, [
      "exec-stdio",
      "--control",
      input.controlSocketPath,
      "--thread",
      input.threadId,
      "--user",
      input.containerUser,
      "--",
      "git",
      "--git-dir=/noli/gitdir",
      "rev-list",
      "--count",
      `${compareBase}..HEAD`,
    ]);
    const out = yield* spawner.string(cmd).pipe(
      Effect.mapError(
        (cause) =>
          new ContainerOperationError({
            operation: "countUnimportedCommits",
            detail: cause.message,
          }),
      ),
    );
    const count = Number.parseInt(out.trim(), 10);
    return Number.isFinite(count) && count > 0 ? count : 0;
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
    prepareIsolation,
    importCommits,
    countUnimportedCommits,
    cleanupIsolation,
  });
});

export const layer = Layer.effect(ContainerGit, make);

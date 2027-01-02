// oxlint-disable effecttsgo/node-builtin-import -- canonical path comparison and chmod 0444 for read-only host .git pointer files.
import * as NodeCrypto from "node:crypto";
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
  readonly threadBranch: string | null;
}

export interface HostGitRemoteDescriptor {
  readonly name: string;
  readonly host: string;
  readonly repoPath: string;
  readonly normalizedRepo: string;
  readonly sanitizedHttpsUrl: string;
  readonly rawSshPrefix?: string | undefined;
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
  /**
   * Server v2 §6.5: fast-forward the host's recorded thread branch ONLY on an explicit import
   * (never on delete, never on the default branch, and only via compare-and-swap ancestry check).
   */
  readonly fastForward?:
    | {
        readonly threadBranch: string | null;
        readonly defaultBranch: string | null;
        readonly explicitImport: boolean;
      }
    | undefined;
}

export interface ContainerGitImportResult {
  readonly importedRef: string;
  readonly importedCommit: string;
  readonly importedBranches: ReadonlyArray<string>;
  readonly fastForwardedBranch: string | null;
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

/** Forges whose repository paths are case-insensitive for identity matching (Server v2 §6.4). */
const CASE_FOLDING_GIT_HOSTS: ReadonlySet<string> = new Set([
  "github.com",
  "gitlab.com",
  "bitbucket.org",
  "dev.azure.com",
  "ssh.dev.azure.com",
]);

export const canonicalizeGitRepositoryIdentity = (host: string, rawRepoPath: string): string => {
  const normalizedHost = host.trim().toLowerCase().replace(/\.+$/, "");
  let cleanPath = rawRepoPath.trim().replace(/^\/+/, "").replace(/\/+$/, "");
  if (cleanPath.endsWith(".git")) {
    cleanPath = cleanPath.slice(0, -".git".length);
  }
  if (CASE_FOLDING_GIT_HOSTS.has(normalizedHost)) {
    cleanPath = cleanPath.toLowerCase();
  }
  return `${normalizedHost}/${cleanPath}`;
};

/**
 * Parses a host Git remote URL (HTTPS, HTTP, SSH URL, or SCP-like `git@host:owner/repo.git`),
 * strips embedded credentials, and returns the gateway-routable HTTPS coordinates.
 */
export const parseSanitizedGitRemote = (
  name: string,
  rawUrl: string,
): HostGitRemoteDescriptor | null => {
  const trimmed = rawUrl.trim();
  if (trimmed.length === 0) return null;

  // SCP-like syntax: [user@]host:path
  const scpMatch = /^(?:[^@\s/:]+@)?([A-Za-z0-9.-]+):([^/\s][^\s]*)$/.exec(trimmed);
  if (scpMatch !== null && !trimmed.includes("://")) {
    const host = scpMatch[1]!.toLowerCase();
    const repoPath = scpMatch[2]!.replace(/^\/+/, "").replace(/\/+$/, "");
    if (host.length === 0 || repoPath.length === 0) return null;
    return {
      name,
      host,
      repoPath,
      normalizedRepo: canonicalizeGitRepositoryIdentity(host, repoPath),
      sanitizedHttpsUrl: `https://${host}/${repoPath}`,
      rawSshPrefix: trimmed.slice(0, trimmed.indexOf(":") + 1),
    };
  }

  try {
    const parsed = new URL(trimmed);
    const protocol = parsed.protocol.toLowerCase();
    if (
      protocol !== "https:" &&
      protocol !== "http:" &&
      protocol !== "ssh:" &&
      protocol !== "git:"
    ) {
      return null;
    }
    const host = parsed.hostname.toLowerCase();
    const repoPath = parsed.pathname.replace(/^\/+/, "").replace(/\/+$/, "");
    if (host.length === 0 || repoPath.length === 0) return null;
    return {
      name,
      host,
      repoPath,
      normalizedRepo: canonicalizeGitRepositoryIdentity(host, repoPath),
      sanitizedHttpsUrl: `https://${host}/${repoPath}`,
    };
  } catch {
    return null;
  }
};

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
 * Guards fast-forwarding a host thread branch on commit import (Server v2 §6.5):
 * only on explicit import, never onto the default branch (fails closed when defaultBranch is null).
 */
export function shouldFastForwardHostBranch(
  ff:
    | {
        readonly threadBranch: string | null;
        readonly defaultBranch: string | null;
        readonly explicitImport: boolean;
      }
    | undefined,
): ff is {
  readonly threadBranch: string;
  readonly defaultBranch: string;
  readonly explicitImport: true;
} {
  return (
    ff?.explicitImport === true &&
    ff.defaultBranch !== null &&
    ff.threadBranch !== null &&
    ff.threadBranch.trim().length > 0 &&
    ff.threadBranch !== ff.defaultBranch &&
    !ff.threadBranch.startsWith("-")
  );
}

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
    /** Ensures the read-only host `.git` pointer file exists without unlinking an active bind mount. */
    readonly ensureGitPointerFile: (
      threadId: ThreadId,
    ) => Effect.Effect<string, ContainerOperationError>;
    readonly readHostRemotes: (
      projectRootPath: string,
    ) => Effect.Effect<ReadonlyArray<HostGitRemoteDescriptor>, ContainerOperationError>;
    readonly prepareIsolation: (input: {
      readonly threadId: ThreadId;
      readonly projectRootPath: string;
      readonly worktreePath: string | null | undefined;
      /** Immutable base commit already recorded on the container row; verified, never recomputed. */
      readonly existingBaseCommit?: string | null | undefined;
      readonly existingThreadBranch?: string | null | undefined;
    }) => Effect.Effect<
      PreparedHostGitIsolation,
      ContainerConfinementError | ContainerOperationError
    >;
    readonly importCommits: (
      input: ContainerGitImportInput,
    ) => Effect.Effect<ContainerGitImportResult, ContainerOperationError>;
    /** Returns all durable host-imported commit SHAs (HEAD, branch tips, and preserved history). */
    readonly listHostImportedShas: (
      projectRootPath: string,
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<string>, ContainerOperationError>;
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
    stdin?: string | undefined,
  ) {
    const command = ChildProcess.make("git", ["-C", projectRootPath, ...args], {
      ...(env === undefined ? {} : { env, extendEnv: true }),
      ...(stdin === undefined
        ? {}
        : {
            stdin: {
              stream: Stream.encodeText(Stream.make(stdin)),
              endOnDone: true,
            },
          }),
    });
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

  const readHostRemotes = Effect.fn("ContainerGit.readHostRemotes")(function* (
    projectRootPath: string,
  ) {
    const raw = yield* runGitInProjectRoot("listHostRemotes", projectRootPath, [
      "remote",
      "-v",
    ]).pipe(Effect.orElseSucceed(() => ""));
    const byName = new Map<string, HostGitRemoteDescriptor>();
    for (const line of raw.split("\n")) {
      const match = /^(\S+)\s+(\S+)\s+\((fetch|push)\)$/.exec(line.trim());
      if (match === null) continue;
      const [, name, url, kind] = match;
      if (name === undefined || url === undefined) continue;
      if (kind !== "fetch" && byName.has(name)) continue;
      const parsed = parseSanitizedGitRemote(name, url);
      if (parsed !== null) {
        byName.set(name, parsed);
      }
    }
    return [...byName.values()];
  });

  // Read the base commit and thread branch for a freshly created worktree without running host
  // `git` inside it: inspect its `.git` file as plain text only to look up the host-owned gitdir
  // under `<projectRoot>/.git/worktrees/`, validating with realpath and guarding against flag injection.
  const resolveBaseCommitAndBranch = Effect.fnUntraced(function* (
    projectRootPath: string,
    worktreePath: string,
    commonDir: string,
  ): Effect.fn.Return<
    { readonly baseCommit: string; readonly threadBranch: string | null },
    ContainerOperationError
  > {
    let threadBranch: string | null = null;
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
          if (refTarget.startsWith("refs/heads/")) {
            threadBranch = refTarget.slice("refs/heads/".length);
          }
          if (refTarget.length > 0 && !refTarget.startsWith("-")) {
            const sha = yield* runGitInProjectRoot("resolveBaseCommit", projectRootPath, [
              "rev-parse",
              "--verify",
              "--end-of-options",
              `${refTarget}^{commit}`,
            ]).pipe(Effect.orElseSucceed(() => ""));
            if (SHA_PATTERN.test(sha)) return { baseCommit: sha, threadBranch };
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
    return { baseCommit: fallback, threadBranch };
  });

  const ensureGitPointerFile = Effect.fn("ContainerGit.ensureGitPointerFile")(function* (
    threadId: ThreadId,
  ) {
    const pointerFile = paths.gitPointerPathFor(threadId);
    const expected = "gitdir: /noli/gitdir\n";
    yield* Effect.tryPromise({
      try: async () => {
        try {
          const existing = await NodeFSP.readFile(pointerFile, "utf8");
          if (existing === expected) return;
        } catch {
          // Missing or unreadable — write fresh atomically.
        }
        const tmpFile = `${pointerFile}.${NodeCrypto.randomBytes(4).toString("hex")}.tmp`;
        await NodeFSP.writeFile(tmpFile, expected, { mode: 0o444 });
        await NodeFSP.chmod(tmpFile, 0o444);
        await NodeFSP.rename(tmpFile, pointerFile);
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "writeGitPointer",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
    return pointerFile;
  });

  const prepareIsolation = Effect.fn("ContainerGit.prepareIsolation")(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string;
    readonly worktreePath: string | null | undefined;
    readonly existingBaseCommit?: string | null | undefined;
    readonly existingThreadBranch?: string | null | undefined;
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

    // Server v2 §6.5: `base_commit` and its keep-ref are written once; recreate and rebuild
    // verify the recorded commit and NEVER recompute it even if the host branch moved.
    let baseCommit: string;
    let threadBranch: string | null;
    if (
      input.existingBaseCommit !== undefined &&
      input.existingBaseCommit !== null &&
      SHA_PATTERN.test(input.existingBaseCommit)
    ) {
      const verified = yield* runGitInProjectRoot(
        "verifyRecordedBaseCommit",
        input.projectRootPath,
        ["rev-parse", "--verify", "--end-of-options", `${input.existingBaseCommit}^{commit}`],
      );
      if (verified !== input.existingBaseCommit) {
        return yield* new ContainerOperationError({
          operation: "verifyRecordedBaseCommit",
          detail: `Recorded base commit ${input.existingBaseCommit} is no longer valid in ${input.projectRootPath}.`,
        });
      }
      baseCommit = verified;
      threadBranch = input.existingThreadBranch ?? null;
    } else {
      const resolved = yield* resolveBaseCommitAndBranch(
        input.projectRootPath,
        worktreePath,
        commonDir,
      );
      baseCommit = resolved.baseCommit;
      threadBranch = input.existingThreadBranch ?? resolved.threadBranch;
    }
    const baseRef = hostBaseKeepRef(input.threadId);

    // Pin baseCommit in the parent repo so `git gc` / repack never drops objects needed by `:ro` alternates.
    yield* runGitInProjectRoot("pinBaseRef", input.projectRootPath, [
      "update-ref",
      baseRef,
      baseCommit,
    ]);

    // Write a Noli-owned read-only pointer outside the worktree; Docker mounts it `:ro` at `/workspace/.git` (A1).
    const pointerFile = yield* ensureGitPointerFile(input.threadId);

    return {
      hostObjectsDir,
      hostGitPointerFile: pointerFile,
      baseRef,
      baseCommit,
      threadBranch,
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
    const stagingPrefix = `refs/noli/import-staging/${ContainerPaths.containerThreadSlug(input.threadId)}/${NodeCrypto.randomBytes(6).toString("hex")}`;
    const stagedHeadRef = `${stagingPrefix}/HEAD`;
    const stagedBranchPrefix = `${stagingPrefix}/branches`;

    const cleanupStagingRefs = Effect.gen(function* () {
      const stagedRaw = yield* runGitInProjectRoot("listStagedImportRefs", input.projectRootPath, [
        "for-each-ref",
        "--format=%(refname)",
        stagingPrefix,
      ]).pipe(Effect.orElseSucceed(() => ""));
      const deleteLines = stagedRaw
        .split("\n")
        .map((line) => line.trim())
        .filter((refName) => refName.length > 0)
        .map((refName) => `delete ${refName}`);
      if (deleteLines.length > 0) {
        yield* runGitInProjectRoot(
          "cleanupStagedImportRefs",
          input.projectRootPath,
          ["update-ref", "--stdin"],
          undefined,
          Duration.seconds(30),
          `${deleteLines.join("\n")}\n`,
        ).pipe(Effect.ignore);
      }
    });

    const maxBytes = input.maxStdoutBytes ?? IMPORT_MAX_PACK_BYTES;
    const uploadPackCmd =
      'exec "$NOLI_BROKER_BIN" exec-stdio --control "$NOLI_BROKER_CONTROL" --thread "$NOLI_BROKER_THREAD" --user "$NOLI_BROKER_USER" --workdir /tmp --max-stdout-bytes "$NOLI_MAX_STDOUT_BYTES" -- git-upload-pack /noli/gitdir #';

    const { importedCommit, importedBranches } = yield* Effect.ensuring(
      Effect.gen(function* () {
        // Fetch into temporary staging refs first so failed or interrupted imports never leave
        // live imported thread refs partially updated (Plan §6.3).
        const refspecs = [`+HEAD:${stagedHeadRef}`, `+refs/heads/*:${stagedBranchPrefix}/*`];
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

        const stagedCommit = yield* runGitInProjectRoot(
          "resolveImportedCommit",
          input.projectRootPath,
          ["rev-parse", "--verify", `${stagedHeadRef}^{commit}`],
        );
        if (stagedCommit !== expectedHead) {
          return yield* new ContainerOperationError({
            operation: "importCommits",
            detail: `Imported HEAD commit ${stagedCommit} does not match container HEAD ${expectedHead}.`,
          });
        }

        const verifiedBranches: Array<{ readonly targetRef: string; readonly sha: string }> = [];
        for (const branch of containerBranches) {
          const stagedRef = `${stagedBranchPrefix}/${branch.name}`;
          const gotSha = yield* runGitInProjectRoot("verifyImportedBranch", input.projectRootPath, [
            "rev-parse",
            "--verify",
            "--end-of-options",
            `${stagedRef}^{commit}`,
          ]);
          if (gotSha !== branch.sha) {
            return yield* new ContainerOperationError({
              operation: "importCommits",
              detail: `Imported branch ${branch.name} (${gotSha}) does not match container tip (${branch.sha}).`,
            });
          }
          verifiedBranches.push({ targetRef: `${branchPrefix}/${branch.name}`, sha: branch.sha });
        }

        // Collect previous tips and stale branches, then promote EVERYTHING in one atomic
        // `git update-ref --stdin` transaction preserving prior history across rewrites/renames.
        const previousShas = yield* listHostImportedShas(input.projectRootPath, input.threadId);
        const existingBranchRefsRaw = yield* runGitInProjectRoot(
          "listHostImportedBranches",
          input.projectRootPath,
          ["for-each-ref", "--format=%(refname)", branchPrefix],
        );
        const incomingBranchRefs = new Set(verifiedBranches.map((entry) => entry.targetRef));
        const txLines: Array<string> = [];
        for (const prevSha of previousShas) {
          txLines.push(`update ${historyPrefix}/${prevSha} ${prevSha}`);
        }
        for (const line of existingBranchRefsRaw.split("\n")) {
          const refName = line.trim();
          if (refName.length === 0 || incomingBranchRefs.has(refName)) continue;
          txLines.push(`delete ${refName}`);
        }
        txLines.push(`update ${importedRef} ${stagedCommit}`);
        for (const branch of verifiedBranches) {
          txLines.push(`update ${branch.targetRef} ${branch.sha}`);
        }

        yield* runGitInProjectRoot(
          "promoteImportedRefs",
          input.projectRootPath,
          ["update-ref", "--stdin"],
          undefined,
          Duration.seconds(30),
          `${txLines.join("\n")}\n`,
        );

        return {
          importedCommit: stagedCommit,
          importedBranches: verifiedBranches.map((entry) => entry.targetRef),
        };
      }),
      cleanupStagingRefs,
    );

    // Server v2 §6.5: fast-forward the recorded host thread branch ONLY on explicit import,
    // never on delete, never onto the default branch (fail closed when defaultBranch is null),
    // and strictly via CAS ancestry check.
    let fastForwardedBranch: string | null = null;
    const ff = input.fastForward;
    if (shouldFastForwardHostBranch(ff)) {
      const hostBranchRef = `refs/heads/${ff.threadBranch}`;
      const oldHostTip = yield* runGitInProjectRoot(
        "resolveHostThreadBranch",
        input.projectRootPath,
        ["rev-parse", "--verify", "--end-of-options", `${hostBranchRef}^{commit}`],
      ).pipe(Effect.orElseSucceed(() => ""));
      const candidateTip =
        containerBranches.find((b) => b.name === ff.threadBranch)?.sha ?? importedCommit;
      if (
        SHA_PATTERN.test(oldHostTip) &&
        SHA_PATTERN.test(candidateTip) &&
        oldHostTip !== candidateTip
      ) {
        const isAncestor = yield* runGitInProjectRoot(
          "checkFastForwardAncestor",
          input.projectRootPath,
          ["merge-base", "--is-ancestor", oldHostTip, candidateTip],
        ).pipe(
          Effect.as(true),
          Effect.orElseSucceed(() => false),
        );
        if (isAncestor) {
          const moved = yield* runGitInProjectRoot(
            "fastForwardThreadBranch",
            input.projectRootPath,
            ["update-ref", hostBranchRef, candidateTip, oldHostTip],
          ).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          );
          if (moved) {
            fastForwardedBranch = ff.threadBranch;
          }
        }
      }
    }

    return { importedRef, importedCommit, importedBranches, fastForwardedBranch };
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
    ensureGitPointerFile,
    readHostRemotes,
    prepareIsolation,
    importCommits,
    listHostImportedShas,
    countUnimportedCommits,
    cleanupIsolation,
  });
});

export const layer = Layer.effect(ContainerGit, make);

// oxlint-disable effecttsgo/node-builtin-import -- held files are checked with lstat, which never follows a planted link, and digests are synchronous SHA-256.
// Continue on Host: a Host thread on a container's untrusted commits. Files a harness, Git, a shell
// or the project would act on stay out of its worktree until a person releases what they reviewed.
// A sparse checkout excludes them; switches, resets and checkpoints clear `skip-worktree` bits.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import { CommandId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  type ContainerError,
  type ContainerForkAccepted,
  type ContainerForkToHostInput,
  ContainerHostForkHeldEntry,
  type ContainerHostForkReview,
  type ContainerHostForkSummary,
  type ContainerOperationAccepted,
  ContainerOperationError,
  type ContainerPrepareHostForkInput,
  type ContainerReleaseHeldFilesInput,
} from "@noli/contracts/containers";
import { NOLI_PROJECT_FILE_NAME } from "@noli/contracts/noliProjectFile";
import type { OrchestrationV2InternalCommand } from "@noli/contracts/orchestrationV2";
import * as HostProcess from "@noli/shared/HostProcess";
import { parseNoliProjectFile } from "@noli/shared/noliProjectFile";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import { forkParked } from "../serverActivation.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { canonicalWorkspacePath } from "../workspace/workspaceLease.ts";
import {
  commandPathCandidates,
  foldPath,
  heldReasonOf,
  type HeldPathReason,
  heldSparsePatterns,
  pathPrefixes,
  symlinkTargetInRepository,
  symlinkTargetReversesNamedSegment,
} from "./hostForkHeldPaths.ts";

/** The review lists this many held files and counts the rest (`heldMore`). */
const REVIEW_HELD_MAX = 500;
/** More held files than this is not a repository anyone can review; the fork is refused. */
const HELD_FILES_MAX = 5_000;
const REVIEW_EXPIRY = Duration.hours(24);
const SETTLED_RETENTION = Duration.days(30);
const CHECKOUT_TIMEOUT_MS = 10 * 60_000;
const GIT_TIMEOUT_MS = 2 * 60_000;
const SYMLINK_MODE = "120000";
const MAX_SYMLINK_ROUNDS = 16;
const LSTAT_CONCURRENCY = 64;

const COMMIT_PATTERN = /^[0-9a-f]{40,64}$/u;

/** The first Git with `attr.tree`. An older one ignores it, and a planted attribute would count. */
const MINIMUM_GIT = [2, 43] as const;

/** Git 2.55+ event switches, which also reach hooks from conditional includes Noli never listed. */
const HOOK_EVENT_DISABLES: ReadonlyArray<readonly [string, string]> = [
  ["hook.post-checkout.enabled", "false"],
  ["hook.reference-transaction.enabled", "false"],
  ["hook.post-index-change.enabled", "false"],
];

const HARDENED_CONFIG: ReadonlyArray<readonly [string, string]> = [
  ["core.hooksPath", "/dev/null"],
  ["core.fsmonitor", "false"],
  ["core.attributesFile", "/dev/null"],
  ["submodule.recurse", "false"],
  // A file that is there despite its exclusion stays listed as excluded, never as a change.
  ["sparse.expectFilesOutsideOfPatterns", "false"],
  ...HOOK_EVENT_DISABLES,
];

const HARDENED_ENVIRONMENT = {
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_ATTR_NOSYSTEM: "1",
  GIT_TERMINAL_PROMPT: "0",
  GIT_LFS_SKIP_SMUDGE: "1",
} as const;

const TreeEntry = Schema.Struct({
  path: Schema.String,
  mode: Schema.String,
  /** The blob's id: the per-file digest the review's digest covers. */
  oid: Schema.String,
});
type TreeEntry = typeof TreeEntry.Type;

const ReviewedChanges = Schema.Struct({
  commits: Schema.Int,
  uncommittedFiles: Schema.NullOr(Schema.Int),
  ignoredFiles: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  stashes: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  privateTags: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  held: Schema.Array(ContainerHostForkHeldEntry),
  heldMore: Schema.Int,
  /** Every held file of the commit, changed or not: what the worktree must not contain. */
  entries: Schema.Array(TreeEntry),
  /** Held paths the names do not cover: command files, the hooks folder and symlink targets. */
  extraPaths: Schema.Array(Schema.String),
});
type ReviewedChanges = typeof ReviewedChanges.Type;

const HeldPayload = Schema.Struct({
  projectRootPath: Schema.String,
  projectCommands: Schema.Array(Schema.String),
  /** The project's own sparse patterns, put back at release. Null when it checks out everything. */
  projectPatterns: Schema.NullOr(Schema.String),
  reviewed: ReviewedChanges,
});
type HeldPayload = typeof HeldPayload.Type;

const encodePayload = Schema.encodeSync(Schema.fromJsonString(HeldPayload));
const decodePayload = Schema.decodeUnknownEffect(Schema.fromJsonString(HeldPayload));

const OperationStatus = Schema.Literals([
  "importing",
  "ready",
  "confirmed",
  "creating",
  "done",
  "failed",
  "cancelled",
]);
type OperationStatus = typeof OperationStatus.Type;

interface OperationRow {
  readonly operation_id: string;
  readonly source_thread_id: string;
  readonly target_thread_id: string | null;
  readonly base_commit: string;
  readonly commit_sha: string;
  readonly digest: string;
  readonly held_json: string;
  readonly held_count: number;
  readonly status: string;
  readonly created_at: string;
  readonly updated_at: string;
  readonly released_at: string | null;
}

interface Operation {
  readonly operationId: string;
  readonly sourceThreadId: ThreadId;
  readonly targetThreadId: ThreadId | null;
  readonly baseCommit: string;
  readonly commitSha: string;
  readonly digest: string;
  readonly heldCount: number;
  readonly status: OperationStatus;
  readonly createdAt: string;
  readonly releasedAt: string | null;
  readonly payload: HeldPayload;
}

export interface HostForkSource {
  readonly projectRootPath: string;
  /** The commit the container started from. The host made it, so its files are trusted. */
  readonly baseCommit: string;
  /** The project's setup, settle and layout commands, as the host's settings name them. */
  readonly projectCommands: ReadonlyArray<string>;
}

export interface HostForkThread {
  /** The same for every attempt at one fork, so a retry after a crash never makes two threads. */
  readonly commandId: CommandId;
  readonly operationId: string;
  readonly sourceThreadId: ThreadId;
  readonly threadId: ThreadId;
  readonly branch: string;
  readonly worktreePath: string;
  readonly commitSha: string;
  readonly digest: string;
  /** Whatever the source ran in. */
  readonly runtimeMode: "approval-required";
}

/** A thread as the hold sees it: by its own id, or by the folder it shares with a fork. */
export interface HostForkThreadFolder {
  readonly id: ThreadId;
  readonly worktreePath: string | null;
}

/** What Continue on Host needs from the container runtime and the orchestrator. */
export class ContainerHostForkPorts extends Context.Service<
  ContainerHostForkPorts,
  {
    /** Fails for a thread that is not a container thread or whose agent is working. */
    readonly source: (threadId: ThreadId) => Effect.Effect<HostForkSource, ContainerError>;
    /** Imports the container's commits into the host repository. The source never changes. */
    readonly importCommits: (threadId: ThreadId) => Effect.Effect<
      {
        readonly commitSha: string;
        /** Null when it could not be counted. */
        readonly uncommittedFiles: number | null;
        readonly ignoredFiles?: number | null | undefined;
        readonly stashes?: number | null | undefined;
        readonly privateTags?: number | null | undefined;
      },
      ContainerError
    >;
    /** Whether the container has commits the reviewed one does not hold. */
    readonly hasNewerCommits: (input: {
      readonly threadId: ThreadId;
      readonly commitSha: string;
    }) => Effect.Effect<boolean, ContainerError>;
    /**
     * Creates the Host thread with the source's project, title, model and user and assistant text,
     * and nothing else: no tool output, provider state, grants, overrides or guest links.
     */
    readonly createHostThread: (input: HostForkThread) => Effect.Effect<void, ContainerError>;
    /** Whether the fork's own agent is working; its files are not changed under it. */
    readonly isBusy: (threadId: ThreadId) => Effect.Effect<boolean, ContainerError>;
  }
>()("noli/containers/ContainerHostFork/ContainerHostForkPorts") {}

export class ContainerHostFork extends Context.Service<
  ContainerHostFork,
  {
    /**
     * Imports the container's commits and lists the held files they change. For a fork that still
     * holds files, reviews what its own branch holds now, under the same operation.
     */
    readonly prepareHostFork: (
      input: ContainerPrepareHostForkInput,
    ) => Effect.Effect<ContainerHostForkReview, ContainerError>;
    /** Accepts the exact commit and digest that were reviewed; the worktree and thread follow. */
    readonly forkToHost: (
      input: ContainerForkToHostInput,
    ) => Effect.Effect<ContainerForkAccepted, ContainerError>;
    /** Waits until an accepted fork is done or has failed. */
    readonly awaitSettled: (operationId: string) => Effect.Effect<void>;
    /** Writes the held files of the reviewed commit and allows the project's commands. */
    readonly releaseHeldFiles: (
      input: ContainerReleaseHeldFilesInput,
    ) => Effect.Effect<ContainerOperationAccepted, ContainerError>;
    /**
     * Runs before every harness start. Fails while the thread's folder holds files back and any of
     * them is on disk. Every thread that shares the folder is held with the fork itself.
     */
    readonly readyForHarness: (
      thread: HostForkThreadFolder,
    ) => Effect.Effect<void, ContainerConfinementError>;
    /**
     * Recreates the missing folder of a fork without the files it holds back, for whoever would
     * otherwise check out all of them. False, doing nothing, for any other thread. The caller has
     * the folder's workspace lease.
     */
    readonly recreateWorktree: (thread: {
      readonly worktreePath: string;
      readonly branch: string | null;
    }) => Effect.Effect<boolean, ContainerConfinementError | ContainerOperationError>;
    /** Whether setup, settle and layout commands stay off in the thread's folder. */
    readonly holdsCommands: (thread: HostForkThreadFolder) => Effect.Effect<boolean>;
    /** Fork summary for a forked Host thread (keyed by target_thread_id). */
    readonly summary: (threadId: ThreadId) => Effect.Effect<ContainerHostForkSummary | null>;
    /** Latest fork summary for a source container thread (keyed by source_thread_id). */
    readonly summaryForSource: (
      sourceThreadId: ThreadId,
    ) => Effect.Effect<ContainerHostForkSummary | null>;
  }
>()("noli/containers/ContainerHostFork") {}

const sha256 = (text: string) => NodeCrypto.createHash("sha256").update(text, "utf8").digest("hex");

const byPath = (left: { readonly path: string }, right: { readonly path: string }) =>
  left.path < right.path ? -1 : left.path > right.path ? 1 : 0;

/** Covers the commit and every held file's own digest, so nothing held can differ from the review. */
const reviewDigest = (baseCommit: string, commitSha: string, reviewed: ReviewedChanges) =>
  sha256(
    JSON.stringify([
      "noli-host-fork-review/1",
      baseCommit,
      commitSha,
      reviewed.entries.map(({ path, mode, oid }) => [path, mode, oid]),
      reviewed.held.map(({ path, change }) => [path, change]),
      reviewed.heldMore,
      reviewed.extraPaths,
    ]),
  );

const sameEntries = (left: ReadonlyArray<TreeEntry>, right: ReadonlyArray<TreeEntry>) =>
  left.length === right.length &&
  left.every((entry, index) => {
    const other = right[index]!;
    return entry.path === other.path && entry.mode === other.mode && entry.oid === other.oid;
  });

const stale = (reason: string) =>
  new ContainerConfinementError({ code: "host_fork_stale", reason });

const isMissing = (error: unknown) => {
  const code = (error as NodeJS.ErrnoException | null)?.code;
  return code === "ENOENT" || code === "ENOTDIR";
};

const existsOnDisk = (path: string) =>
  // Anything but a clear "not there" counts as there.
  NodeFSP.lstat(path).then(
    () => true,
    (error: unknown) => !isMissing(error),
  );

/**
 * Fails when any held path is on disk. `lstat` reports a planted link itself, and finds a file by
 * whatever spelling the file system treats as the same name.
 */
export const assertHeldFilesAbsent = Effect.fn("ContainerHostFork.assertHeldFilesAbsent")(
  function* (worktreePath: string, heldPaths: ReadonlyArray<string>) {
    const found = yield* Effect.forEach(
      heldPaths,
      (path) => Effect.promise(() => existsOnDisk(NodePath.join(worktreePath, path))),
      { concurrency: LSTAT_CONCURRENCY },
    );
    const present = heldPaths.filter((_, index) => found[index]);
    if (present.length > 0) {
      const more = present.length > 3 ? ` and ${present.length - 3} more` : "";
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `This thread continues a container's work, and files you have not released are in its folder: ${present.slice(0, 3).join(", ")}${more}. Release them, or remove them, before an agent runs here.`,
      });
    }
  },
);

interface Hold {
  readonly threadId: ThreadId;
  readonly worktreePath: string;
  readonly commitSha: string;
  /** False until the fork is made. */
  readonly ready: boolean;
  readonly paths: ReadonlyArray<string>;
}

/** One side of the comparison: what its tree holds back, and every link a held path could cross. */
interface InspectedTree {
  readonly commit: string;
  readonly held: Map<string, TreeEntry>;
  readonly links: Map<string, Array<TreeEntry>>;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const processes = yield* VcsProcess.VcsProcess;
  const config = yield* ServerConfig.ServerConfig;
  const ports = yield* ContainerHostForkPorts;
  const hostEnvironment = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const scope = yield* Effect.scope;
  const worktreesRoot = yield* Effect.promise(() => canonicalWorkspacePath(config.worktreesDir));

  /** Forks whose files nobody released yet, by their own thread: read on every harness start. */
  const unreleased = new Map<ThreadId, Hold>();
  const running = new Map<string, Deferred.Deferred<void>>();

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);

  const git = Effect.fnUntraced(function* (
    step: string,
    cwd: string,
    args: ReadonlyArray<string>,
    options: {
      readonly env?: NodeJS.ProcessEnv;
      readonly stdin?: string;
      readonly allowNonZeroExit?: boolean;
      readonly onStdoutChunk?: (chunk: Uint8Array) => void;
      readonly timeoutMs?: number;
    } = {},
  ) {
    return yield* processes
      .run({
        operation: `ContainerHostFork.${step}`,
        command: "git",
        cwd,
        args,
        timeoutMs: GIT_TIMEOUT_MS,
        ...options,
        env: options.env ?? HARDENED_ENVIRONMENT,
      })
      .pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("container-host-fork.git-failed", { step, cause }),
        ),
        Effect.mapError(
          () =>
            new ContainerOperationError({
              operation: "continueOnHost",
              detail: `Git could not finish "${step}". The server log has its reason.`,
            }),
        ),
      );
  });

  const streamRecords = Effect.fnUntraced(function* (
    step: string,
    cwd: string,
    args: ReadonlyArray<string>,
    env: NodeJS.ProcessEnv,
    onRecord: (record: string) => void,
  ) {
    const decoder = new TextDecoder("utf-8");
    let partial = "";
    yield* git(step, cwd, args, {
      env,
      onStdoutChunk: (chunk) => {
        const parts = (partial + decoder.decode(chunk, { stream: true })).split("\0");
        partial = parts.pop() ?? "";
        for (const part of parts) if (part !== "") onRecord(part);
      },
    });
  });

  /** `ls-tree`/`ls-files -s` records: `<mode> [<type>] <oid>[ <stage>]\t<path>`. */
  const parseEntry = (record: string, oidField: number): TreeEntry | undefined => {
    const tab = record.indexOf("\t");
    const fields = record.slice(0, tab).split(" ");
    const mode = fields[0];
    const oid = fields[oidField];
    return tab === -1 || mode === undefined || oid === undefined
      ? undefined
      : { path: record.slice(tab + 1), mode, oid };
  };

  /**
   * The host's hooks folders that lie in the repository, where a container could write them. An
   * absolute one counts under both its own spelling and the one its links resolve to.
   */
  const hooksFolders = Effect.fnUntraced(function* (projectRoot: string) {
    // The user's own Git config may set it, so this one read is not isolated from it.
    const configured = yield* git(
      "read the hooks folder",
      projectRoot,
      ["config", "--type=path", "--get", "core.hooksPath"],
      { env: {}, allowNonZeroExit: true },
    );
    const value = configured.stdout.trim();
    if (configured.exitCode !== 0 || value === "") return [];
    const relative = NodePath.isAbsolute(value)
      ? [
          NodePath.relative(projectRoot, value),
          yield* Effect.promise(async () =>
            NodePath.relative(
              await canonicalWorkspacePath(projectRoot),
              await canonicalWorkspacePath(value),
            ),
          ),
        ]
      : [value];
    const folders = relative.flatMap(
      (path) => symlinkTargetInRepository("", path.split(NodePath.sep).join("/")) ?? [],
    );
    if (folders.includes("")) {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason:
          "This repository's Git hooks folder (core.hooksPath) is the repository itself, so a container's hooks cannot be held back. Point it at a folder of its own, then try again.",
      });
    }
    return folders;
  });

  /** Follows held symlinks, so what they point at is reviewed and held with them. */
  const symlinkTargets = Effect.fnUntraced(function* (
    projectRoot: string,
    entries: ReadonlyArray<TreeEntry>,
    env: NodeJS.ProcessEnv,
  ) {
    const targets = yield* Effect.forEach(
      entries,
      (entry) =>
        Effect.gen(function* () {
          const blob = yield* git("read a link", projectRoot, ["cat-file", "blob", entry.oid], {
            env,
          });
          // A backslash is part of a name here and a separator on Windows; either may be meant.
          const rawTargets = [...new Set([blob.stdout, blob.stdout.replaceAll("\\", "/")])];
          if (rawTargets.some(symlinkTargetReversesNamedSegment)) {
            return yield* new ContainerConfinementError({
              code: "confinement_escalation",
              reason: `${entry.path} links through ".." after a folder name, so Noli cannot be sure which file it resolves to. Simplify or remove the link in the container, then try again.`,
            });
          }
          const found = rawTargets.flatMap(
            (target) => symlinkTargetInRepository(entry.path, target) ?? [],
          );
          if (found.includes("") || blob.stdout.includes("\uFFFD")) {
            return yield* new ContainerConfinementError({
              code: "confinement_escalation",
              reason: found.includes("")
                ? `${entry.path} links to the whole repository, so its files cannot be held back. Remove the link in the container, then try again.`
                : `${entry.path} links to a name that is not valid text, so Noli cannot hold back what it points at. Remove the link in the container, then try again.`,
            });
          }
          return found;
        }),
      { concurrency: 4 },
    );
    return targets.flat();
  });

  /** Compares the commit with its trusted base from the project root, without a checkout. */
  const inspect = Effect.fn("ContainerHostFork.inspect")(function* (input: {
    readonly source: HostForkSource;
    readonly commitSha: string;
    readonly uncommittedFiles: number | null;
    readonly ignoredFiles?: number | null | undefined;
    readonly stashes?: number | null | undefined;
    readonly privateTags?: number | null | undefined;
  }) {
    const { source, commitSha } = input;
    const projectRoot = source.projectRootPath;
    const env = yield* hardenedEnvironment(projectRoot);
    const eachEntry = (commit: string, onEntry: (entry: TreeEntry, folded: string) => void) =>
      streamRecords(
        "list files",
        projectRoot,
        ["ls-tree", "-r", "-z", "--full-tree", commit],
        env,
        (record) => {
          const entry = parseEntry(record, 2);
          if (entry !== undefined) onEntry(entry, foldPath(entry.path));
        },
      );

    // Held besides the names: compared folded, as the file system that opens them may.
    const roots = new Map<string, { readonly path: string; readonly reason: HeldPathReason }>();
    let added = new Set<string>();
    const holdAt = (path: string, reason: HeldPathReason) => {
      const folded = foldPath(path);
      if (roots.has(folded)) return;
      roots.set(folded, { path, reason });
      added.add(folded);
    };
    for (const folder of yield* hooksFolders(projectRoot)) holdAt(folder, "git_hooks");
    const candidates = commandPathCandidates(source.projectCommands);
    const named = new Set(candidates.map(foldPath));

    const trees = yield* Effect.forEach([source.baseCommit, commitSha], (commit) =>
      Effect.gen(function* () {
        const tree: InspectedTree = { commit, held: new Map(), links: new Map() };
        yield* eachEntry(commit, (entry, folded) => {
          const isLink = entry.mode === SYMLINK_MODE;
          if (isLink) tree.links.set(folded, [...(tree.links.get(folded) ?? []), entry]);
          if (heldReasonOf(entry.path) !== undefined) tree.held.set(entry.path, entry);
          // A folder the command enters is not an entry, and is not held.
          if (named.has(folded) && (isLink || entry.mode.startsWith("10"))) {
            holdAt(entry.path, "project_command");
          }
        });
        return tree;
      }),
    );
    /** Links among a path's parents. Git lists nothing behind a link, so they stand in for it. */
    const crossed = (tree: InspectedTree, path: string) =>
      pathPrefixes(foldPath(path))
        .slice(0, -1)
        .flatMap((prefix) => tree.links.get(prefix) ?? []);
    for (const tree of trees) {
      for (const candidate of candidates) {
        for (const link of crossed(tree, candidate)) holdAt(link.path, "project_command");
      }
    }

    // Until nothing is added: a link on the way to a held path is held, and so is whatever a held
    // link points at.
    let links = trees.map((tree) =>
      [...tree.held.values()].filter((entry) => entry.mode === SYMLINK_MODE),
    );
    for (let round = 0; ; round++) {
      if (round === MAX_SYMLINK_ROUNDS) {
        return yield* new ContainerConfinementError({
          code: "confinement_escalation",
          reason: "The held files link to each other too deeply to review.",
        });
      }
      for (const entries of links) {
        for (const target of yield* symlinkTargets(projectRoot, entries, env)) {
          holdAt(target, "symlink_target");
        }
      }
      // A link found here is looked through in the same round, as its own parents can be links.
      for (const folded of added) {
        const { path, reason } = roots.get(folded)!;
        for (const tree of trees) {
          for (const link of crossed(tree, path)) holdAt(link.path, reason);
        }
      }
      if (added.size === 0) break;
      const found = added;
      added = new Set();
      links = yield* Effect.forEach(trees, (tree) =>
        Effect.gen(function* () {
          const fresh: Array<TreeEntry> = [];
          yield* eachEntry(tree.commit, (entry, folded) => {
            if (tree.held.has(entry.path)) return;
            if (!pathPrefixes(folded).some((prefix) => found.has(prefix))) return;
            tree.held.set(entry.path, entry);
            if (entry.mode === SYMLINK_MODE) fresh.push(entry);
          });
          return fresh;
        }),
      );
    }

    const [before, after] = [trees[0]!.held, trees[1]!.held];
    if (after.size > HELD_FILES_MAX) {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `The container's commit has ${after.size} files that would need your review, more than the ${HELD_FILES_MAX} Noli can hold back.`,
      });
    }
    const entries = [...after.values()].toSorted(byPath);
    const unnameable = entries.find((entry) => entry.path.includes("\uFFFD"));
    if (unnameable !== undefined) {
      return yield* new ContainerConfinementError({
        code: "confinement_escalation",
        reason: `${unnameable.path} has a name that is not valid text, so Noli cannot check that it stays away.`,
      });
    }
    const reasonFor = (path: string): HeldPathReason => {
      const root = pathPrefixes(foldPath(path)).find((prefix) => roots.has(prefix));
      return (
        heldReasonOf(path) ??
        (root === undefined ? undefined : roots.get(root)?.reason) ??
        "symlink_target"
      );
    };
    const changes: Array<ContainerHostForkHeldEntry> = [];
    for (const entry of after.values()) {
      const base = before.get(entry.path);
      if (base?.oid === entry.oid && base.mode === entry.mode) continue;
      changes.push({
        path: entry.path,
        change: base === undefined ? "added" : "modified",
        reason: reasonFor(entry.path),
      });
    }
    for (const entry of before.values()) {
      if (after.has(entry.path)) continue;
      changes.push({ path: entry.path, change: "deleted", reason: reasonFor(entry.path) });
    }
    changes.sort(byPath);
    const counted = yield* git(
      "count commits",
      projectRoot,
      ["rev-list", "--count", `${source.baseCommit}..${commitSha}`],
      { env },
    );
    return {
      commits: Number.parseInt(counted.stdout, 10) || 0,
      uncommittedFiles: input.uncommittedFiles,
      ...(input.ignoredFiles !== undefined ? { ignoredFiles: input.ignoredFiles } : {}),
      ...(input.stashes !== undefined ? { stashes: input.stashes } : {}),
      ...(input.privateTags !== undefined ? { privateTags: input.privateTags } : {}),
      held: changes.slice(0, REVIEW_HELD_MAX),
      heldMore: Math.max(0, changes.length - REVIEW_HELD_MAX),
      entries,
      extraPaths: [...roots.values()].map(({ path }) => path).toSorted(),
    } satisfies ReviewedChanges;
  });

  /**
   * Isolated from the user's and the system's Git config, with every hook and content filter the
   * repository's own config names switched off. Read in `cwd`, where conditional includes resolve.
   */
  const hardenedEnvironment = Effect.fnUntraced(function* (cwd: string) {
    const listed = yield* git(
      "read hooks and filters",
      cwd,
      ["config", "--null", "--name-only", "--get-regexp", "^(filter|hook)\\."],
      { allowNonZeroExit: true },
    );
    if (listed.exitCode > 1) {
      return yield* new ContainerOperationError({
        operation: "continueOnHost",
        detail: "Git could not list the repository's hooks and filters.",
      });
    }
    const disables = new Map<string, string>();
    for (const key of listed.stdout.split("\0")) {
      const match = /^(filter|hook)\.(.+)\.[^.]+$/su.exec(key);
      if (match === null) continue;
      const name = `${match[1]}.${match[2]}`;
      if (match[1] === "hook") disables.set(`${name}.enabled`, "false");
      else {
        for (const command of ["clean", "smudge", "process"])
          disables.set(`${name}.${command}`, "");
        disables.set(`${name}.required`, "false");
      }
    }
    return {
      ...HARDENED_ENVIRONMENT,
      ...VcsProcess.gitConfigEntriesEnv(
        { ...hostEnvironment, ...HARDENED_ENVIRONMENT },
        [...HARDENED_CONFIG, ...disables],
        platform,
      ),
    } satisfies NodeJS.ProcessEnv;
  });

  const requireGitVersion = Effect.fnUntraced(function* (cwd: string) {
    const { stdout } = yield* git("read Git's version", cwd, ["version"]);
    const found = /^git version (\d+)\.(\d+)/u.exec(stdout);
    const [major, minor] = [Number(found?.[1]), Number(found?.[2])];
    if (major > MINIMUM_GIT[0] || (major === MINIMUM_GIT[0] && minor >= MINIMUM_GIT[1])) return;
    return yield* new ContainerOperationError({
      operation: "continueOnHost",
      detail: `Continue on Host needs Git ${MINIMUM_GIT.join(".")} or newer on this machine, which has ${stdout.trim()}.`,
    });
  });

  /** The patterns `noli.json` names, read from the trusted base and never from the fork's commit. */
  const projectFilePatterns = Effect.fnUntraced(function* (
    source: HostForkSource,
    env: NodeJS.ProcessEnv,
  ) {
    const show = (path: string) =>
      git(
        "read the project's sparse patterns",
        source.projectRootPath,
        ["cat-file", "blob", `${source.baseCommit}:${path}`],
        { env, allowNonZeroExit: true },
      );
    const file = yield* show(NOLI_PROJECT_FILE_NAME);
    const named =
      file.exitCode === 0
        ? parseNoliProjectFile(file.stdout)?.worktreeSparsePatternsPath
        : undefined;
    const path = named === undefined ? null : symlinkTargetInRepository("", named);
    if (path === null) return null;
    const patterns = yield* show(path);
    return patterns.exitCode === 0 ? patterns.stdout : null;
  });

  /** The repository's own sparse checkout, which `git worktree add` copied into the new worktree. */
  const copiedPatterns = Effect.fnUntraced(function* (
    worktreePath: string,
    env: NodeJS.ProcessEnv,
  ) {
    const enabled = yield* git(
      "read sparse checkout",
      worktreePath,
      ["config", "--type=bool", "--get", "core.sparseCheckout"],
      { env, allowNonZeroExit: true },
    );
    if (enabled.stdout.trim() !== "true") return null;
    const file = yield* git(
      "read sparse checkout",
      worktreePath,
      ["rev-parse", "--path-format=absolute", "--git-path", "info/sparse-checkout"],
      { env },
    );
    return yield* Effect.promise(() =>
      NodeFSP.readFile(file.stdout.replace(/\r?\n$/u, ""), "utf8").catch((error: unknown) => {
        if (isMissing(error)) return null;
        throw error;
      }),
    );
  });

  const slugOf = (operationId: string) => sha256(operationId).slice(0, 12);
  const branchOf = (operationId: string) => `continue-on-host-${slugOf(operationId)}`;
  const worktreePathOf = (
    operation: Pick<Operation, "operationId" | "payload">,
    worktreesDir = config.worktreesDir,
  ) =>
    NodePath.join(
      worktreesDir,
      NodePath.basename(operation.payload.projectRootPath),
      `host-${slugOf(operation.operationId)}`,
    );

  /** Registers the worktree, excludes the held files, and only then writes the others. */
  const materialize = Effect.fn("ContainerHostFork.materialize")(function* (
    operation: Operation,
    /** The fork's branch when it is there already, which the user may have renamed. */
    existingBranch?: string,
  ) {
    const { payload } = operation;
    const projectRoot = payload.projectRootPath;
    const worktreePath = worktreePathOf(operation);
    const name = existingBranch ?? branchOf(operation.operationId);
    yield* requireGitVersion(projectRoot);
    yield* git(
      "add the worktree",
      projectRoot,
      [
        "worktree",
        "add",
        "--no-checkout",
        ...(existingBranch === undefined ? ["-b", name] : []),
        "--",
        worktreePath,
        existingBranch ?? operation.commitSha,
      ],
      { env: yield* hardenedEnvironment(projectRoot) },
    );
    const env = yield* hardenedEnvironment(worktreePath);
    const projectPatterns =
      (yield* copiedPatterns(worktreePath, env)) ??
      (yield* projectFilePatterns({ ...payload, baseCommit: operation.baseCommit }, env));
    const heldPaths = payload.reviewed.entries.map((entry) => entry.path);
    yield* git(
      "hold files back",
      worktreePath,
      ["sparse-checkout", "set", "--no-cone", "--stdin"],
      {
        env,
        stdin: `${[
          (projectPatterns ?? "/*").trimEnd(),
          ...heldSparsePatterns(payload.reviewed.extraPaths, heldPaths),
        ].join("\n")}\n`,
      },
    );
    // Git reads attributes from the index when the file is absent, so a planted `.gitattributes`
    // would still choose filters. Until release, attributes come from the trusted base.
    yield* git(
      "pin attributes",
      worktreePath,
      ["config", "--worktree", "attr.tree", operation.baseCommit],
      { env },
    );
    yield* git("write the files", worktreePath, ["read-tree", "--reset", "-u", "HEAD"], {
      env,
      timeoutMs: CHECKOUT_TIMEOUT_MS,
    });
    yield* assertHeldFilesAbsent(worktreePath, heldPaths);
    return { worktreePath, branch: name, projectPatterns };
  });

  /** Removes the fork's folder and Git's record of it. */
  const removeFolder = Effect.fnUntraced(function* (operation: Operation) {
    const projectRoot = operation.payload.projectRootPath;
    yield* Effect.tryPromise({
      try: () => NodeFSP.rm(worktreePathOf(operation), { recursive: true, force: true }),
      catch: () =>
        new ContainerOperationError({
          operation: "continueOnHost",
          detail: "An earlier attempt's folder could not be removed.",
        }),
    });
    yield* git("prune worktrees", projectRoot, ["worktree", "prune"], {
      env: yield* hardenedEnvironment(projectRoot),
    });
  });

  /** Removes what an earlier attempt at this fork made. Both names come from the operation id. */
  const removeLeftovers = Effect.fn("ContainerHostFork.removeLeftovers")(function* (
    operation: Operation,
  ) {
    const projectRoot = operation.payload.projectRootPath;
    yield* removeFolder(operation);
    const env = yield* hardenedEnvironment(projectRoot);
    yield* git(
      "remove the branch",
      projectRoot,
      ["update-ref", "-d", `refs/heads/${branchOf(operation.operationId)}`],
      { env, allowNonZeroExit: true },
    );
  });

  const decodeOperation = Effect.fnUntraced(function* (row: OperationRow) {
    const payload = yield* decodePayload(row.held_json).pipe(Effect.orDie);
    return {
      operationId: row.operation_id,
      sourceThreadId: ThreadId.make(row.source_thread_id),
      targetThreadId: row.target_thread_id === null ? null : ThreadId.make(row.target_thread_id),
      baseCommit: row.base_commit,
      commitSha: row.commit_sha,
      digest: row.digest,
      heldCount: row.held_count,
      status: row.status as OperationStatus,
      createdAt: row.created_at,
      releasedAt: row.released_at,
      payload,
    } satisfies Operation;
  });

  const readOperation = Effect.fnUntraced(function* (operationId: string) {
    const [row] = yield* sql<OperationRow>`
      SELECT * FROM container_host_forks WHERE operation_id = ${operationId}
    `.pipe(Effect.orDie);
    return row === undefined ? null : yield* decodeOperation(row);
  });

  const readFork = Effect.fnUntraced(function* (threadId: ThreadId) {
    const [row] = yield* sql<OperationRow>`
      SELECT * FROM container_host_forks
      WHERE target_thread_id = ${threadId} AND status NOT IN ('failed', 'cancelled')
      LIMIT 1
    `.pipe(Effect.orDie);
    return row === undefined ? null : yield* decodeOperation(row);
  });

  const readLatestForkForSource = Effect.fnUntraced(function* (sourceThreadId: ThreadId) {
    const [row] = yield* sql<OperationRow>`
      SELECT * FROM container_host_forks
      WHERE source_thread_id = ${sourceThreadId}
        AND target_thread_id IS NOT NULL
        AND status NOT IN ('failed', 'cancelled')
      ORDER BY updated_at DESC
      LIMIT 1
    `.pipe(Effect.orDie);
    return row === undefined ? null : yield* decodeOperation(row);
  });

  const writeStatus = Effect.fnUntraced(function* (operationId: string, status: OperationStatus) {
    yield* sql`
      UPDATE container_host_forks SET status = ${status}, updated_at = ${yield* nowIso}
      WHERE operation_id = ${operationId} AND status != ${status}
    `;
  });
  const setStatus = (operationId: string, status: OperationStatus) =>
    writeStatus(operationId, status).pipe(Effect.orDie);

  const writeReview = Effect.fnUntraced(function* (input: {
    readonly operationId: string;
    readonly commitSha: string;
    readonly digest: string;
    readonly status: OperationStatus;
    readonly payload: HeldPayload;
  }) {
    const { held, heldMore } = input.payload.reviewed;
    yield* sql`
      UPDATE container_host_forks
      SET commit_sha = ${input.commitSha}, digest = ${input.digest}, status = ${input.status},
          held_json = ${encodePayload(input.payload)}, held_count = ${held.length + heldMore},
          updated_at = ${yield* nowIso}
      WHERE operation_id = ${input.operationId}
    `.pipe(Effect.orDie);
  });

  const hold = (operation: Operation, ready: boolean) => {
    if (operation.targetThreadId === null) return;
    unreleased.set(operation.targetThreadId, {
      threadId: operation.targetThreadId,
      worktreePath: worktreePathOf(operation, worktreesRoot),
      commitSha: operation.commitSha,
      ready,
      paths: operation.payload.reviewed.entries.map((entry) => entry.path),
    });
  };

  /** The hold on a fork's folder, or on anything below it. */
  const holdOnFolder = Effect.fnUntraced(function* (path: string | null) {
    if (unreleased.size === 0 || path === null) return undefined;
    const folder = yield* Effect.promise(() => canonicalWorkspacePath(path));
    return [...unreleased.values()].find((held) => {
      const inside = NodePath.relative(held.worktreePath.toLowerCase(), folder.toLowerCase());
      return !NodePath.isAbsolute(inside) && inside.split(NodePath.sep)[0] !== "..";
    });
  });

  /** The hold on a thread: that of the fork whose folder it works in, or its own. */
  const holdOn = ({ id, worktreePath }: HostForkThreadFolder) =>
    Effect.map(holdOnFolder(worktreePath), (held) => held ?? unreleased.get(id));

  /** The top of another checkout that has the held commit in it, or null. */
  const otherCheckoutOf = Effect.fnUntraced(function* (held: Hold, folder: string) {
    const options = { allowNonZeroExit: true };
    const top = yield* git("find the checkout", folder, ["rev-parse", "--show-toplevel"], options);
    if (top.exitCode !== 0) return null;
    const contains = yield* git(
      "find the commit",
      folder,
      ["merge-base", "--is-ancestor", held.commitSha, "HEAD"],
      options,
    );
    return contains.exitCode === 0 ? top.stdout.replace(/\r?\n$/u, "") : null;
  });

  const reviewOf = (operation: {
    readonly operationId: string;
    readonly baseCommit: string;
    readonly commitSha: string;
    readonly digest: string;
    readonly payload: HeldPayload;
  }): ContainerHostForkReview => {
    const { commits, uncommittedFiles, ignoredFiles, stashes, privateTags, held, heldMore } =
      operation.payload.reviewed;
    return {
      operationId: operation.operationId,
      baseCommit: operation.baseCommit,
      commitSha: operation.commitSha,
      commits,
      uncommittedFiles,
      ...(ignoredFiles !== undefined ? { ignoredFiles } : {}),
      ...(stashes !== undefined ? { stashes } : {}),
      ...(privateTags !== undefined ? { privateTags } : {}),
      held,
      heldMore,
      digest: operation.digest,
    };
  };

  const headOf = Effect.fnUntraced(function* (worktreePath: string) {
    const head = yield* git(
      "read the branch",
      worktreePath,
      ["rev-parse", "--verify", "HEAD^{commit}"],
      { env: yield* hardenedEnvironment(worktreePath) },
    );
    return head.stdout.trim();
  });

  /** A fork whose held files changed on its own branch gets a new review to release. */
  const reviewFork = Effect.fn("ContainerHostFork.reviewFork")(function* (operation: Operation) {
    if (operation.status !== "done") {
      return yield* stale("This thread is still being created from the container's work.");
    }
    const commitSha = yield* headOf(worktreePathOf(operation));
    const reviewed = yield* inspect({
      source: { ...operation.payload, baseCommit: operation.baseCommit },
      commitSha,
      uncommittedFiles: null,
    });
    const next = {
      ...operation,
      commitSha,
      digest: reviewDigest(operation.baseCommit, commitSha, reviewed),
      payload: { ...operation.payload, reviewed },
    };
    yield* writeReview(next);
    hold(next, true);
    return reviewOf(next);
  });

  const prepareHostFork: ContainerHostFork["Service"]["prepareHostFork"] = Effect.fn(
    "ContainerHostFork.prepareHostFork",
  )(function* (input) {
    const fork = yield* readFork(input.threadId);
    if (fork !== null && fork.releasedAt === null) return yield* reviewFork(fork);
    const operationId = `host-fork:${sha256(`${input.threadId}\n${input.commandId}`).slice(0, 32)}`;
    const earlier = yield* readOperation(operationId);
    if (earlier !== null && earlier.status !== "importing" && earlier.status !== "failed") {
      return reviewOf(earlier);
    }
    const source = yield* ports.source(input.threadId);
    yield* requireGitVersion(source.projectRootPath);
    const payload: HeldPayload = {
      projectRootPath: source.projectRootPath,
      projectCommands: source.projectCommands,
      projectPatterns: null,
      reviewed: {
        commits: 0,
        uncommittedFiles: null,
        held: [],
        heldMore: 0,
        entries: [],
        extraPaths: [],
      },
    };
    const now = yield* nowIso;
    yield* sql`
      INSERT INTO container_host_forks (
        operation_id, source_thread_id, target_thread_id, base_commit, commit_sha, digest,
        held_json, held_count, status, created_at, updated_at, released_at
      ) VALUES (
        ${operationId}, ${input.threadId}, NULL, ${source.baseCommit}, '', '',
        ${encodePayload(payload)}, 0, 'importing', ${now}, ${now}, NULL
      )
      ON CONFLICT (operation_id) DO UPDATE SET
        status = 'importing', base_commit = excluded.base_commit, created_at = excluded.created_at,
        updated_at = excluded.updated_at
    `.pipe(Effect.orDie);
    return yield* Effect.gen(function* () {
      const imported = yield* ports.importCommits(input.threadId);
      if (!COMMIT_PATTERN.test(imported.commitSha) || !COMMIT_PATTERN.test(source.baseCommit)) {
        return yield* new ContainerOperationError({
          operation: "prepareHostFork",
          detail: "The container's commits could not be identified.",
        });
      }
      const reviewed = yield* inspect({ source, ...imported });
      const ready = {
        operationId,
        baseCommit: source.baseCommit,
        commitSha: imported.commitSha,
        digest: reviewDigest(source.baseCommit, imported.commitSha, reviewed),
        payload: { ...payload, reviewed },
      };
      yield* writeReview({ ...ready, status: "ready" });
      // Only the newest review of a thread can be confirmed.
      yield* sql`
        UPDATE container_host_forks SET status = 'cancelled', updated_at = ${yield* nowIso}
        WHERE source_thread_id = ${input.threadId} AND status = 'ready'
          AND operation_id != ${operationId}
      `.pipe(Effect.orDie);
      return reviewOf(ready);
    }).pipe(Effect.onError(() => setStatus(operationId, "failed")));
  });

  /** Repeats safely from the start: both names and the thread's id come from the operation id. */
  const create = Effect.fn("ContainerHostFork.create")(function* (
    operation: Operation,
    threadId: ThreadId,
  ) {
    const made = yield* Effect.gen(function* () {
      yield* setStatus(operation.operationId, "creating");
      yield* removeLeftovers(operation);
      const folder = yield* materialize(operation);
      const payload = { ...operation.payload, projectPatterns: folder.projectPatterns };
      // Before the thread exists, so nothing it needs is still to be stored.
      yield* writeReview({ ...operation, payload, status: "creating" });
      yield* ports.createHostThread({
        commandId: CommandId.make(`${operation.operationId}:create`),
        operationId: operation.operationId,
        sourceThreadId: operation.sourceThreadId,
        threadId,
        branch: folder.branch,
        worktreePath: folder.worktreePath,
        commitSha: operation.commitSha,
        digest: operation.digest,
        runtimeMode: "approval-required",
      });
      return { ...operation, payload };
    }).pipe(
      Effect.onError((cause) =>
        // A server that is stopping leaves the fork for its next start.
        Cause.hasInterruptsOnly(cause)
          ? Effect.void
          : Effect.logWarning("container-host-fork.create-failed", {
              operationId: operation.operationId,
              cause,
            }).pipe(
              Effect.andThen(removeLeftovers(operation).pipe(Effect.ignore({ log: true }))),
              Effect.andThen(setStatus(operation.operationId, "failed")),
              Effect.ensuring(Effect.sync(() => unreleased.delete(threadId))),
            ),
      ),
    );
    // The thread has its folder and branch from here on, so a failure takes neither away: it stays
    // closed to harnesses, and the next start makes it again.
    yield* writeStatus(operation.operationId, "done").pipe(
      Effect.retry({ times: 3, schedule: Schedule.exponential("100 millis") }),
    );
    hold(made, true);
  });

  /** Blocks the thread's harness now; the returned effect makes the fork and always settles it. */
  const admit = (operation: Operation, threadId: ThreadId) => {
    hold(operation, false);
    const settled = Deferred.makeUnsafe<void>();
    running.set(operation.operationId, settled);
    return create(operation, threadId).pipe(
      Effect.ignoreCause({ log: true }),
      Effect.ensuring(
        Effect.suspend(() => {
          running.delete(operation.operationId);
          return Deferred.succeed(settled, undefined);
        }),
      ),
    );
  };

  const forkToHost: ContainerHostFork["Service"]["forkToHost"] = Effect.fn(
    "ContainerHostFork.forkToHost",
  )(function* (input) {
    const operation = yield* readOperation(input.operationId);
    if (
      operation === null ||
      operation.sourceThreadId !== input.threadId ||
      operation.commitSha !== input.confirmedCommit ||
      operation.digest !== input.confirmedDigest
    ) {
      return yield* stale("This review no longer matches the container's work. Review it again.");
    }
    const threadId = ThreadId.make(`thread:${operation.operationId}`);
    if (["confirmed", "creating", "done"].includes(operation.status)) {
      return { commandId: input.commandId, threadId };
    }
    const age = Date.parse(yield* nowIso) - Date.parse(operation.createdAt);
    if (operation.status !== "ready" || age > Duration.toMillis(REVIEW_EXPIRY)) {
      return yield* stale("This review has expired. Review the container's work again.");
    }
    yield* ports.source(input.threadId);
    if (
      yield* ports.hasNewerCommits({ threadId: input.threadId, commitSha: operation.commitSha })
    ) {
      return yield* stale("The container has newer commits than you reviewed. Review them first.");
    }
    return yield* Effect.gen(function* () {
      const confirmed = yield* sql<{ readonly operation_id: string }>`
        UPDATE container_host_forks
        SET status = 'confirmed', target_thread_id = ${threadId}, updated_at = ${yield* nowIso}
        WHERE operation_id = ${operation.operationId} AND status = 'ready'
        RETURNING operation_id
      `.pipe(Effect.orDie);
      // Of two confirmations at once, the other one started it.
      if (confirmed.length > 0) {
        yield* Effect.forkIn(admit({ ...operation, targetThreadId: threadId }, threadId), scope);
      }
      return { commandId: input.commandId, threadId };
    }).pipe(Effect.uninterruptible);
  });

  /** What Git would write at release is what was reviewed, whatever the branch did since. */
  const assertIndexAsReviewed = Effect.fnUntraced(function* (
    worktreePath: string,
    reviewed: ReviewedChanges,
    env: NodeJS.ProcessEnv,
  ) {
    const known = new Map(reviewed.entries.map((entry) => [entry.path, entry]));
    const roots = new Set(reviewed.extraPaths.map(foldPath));
    let changed: string | undefined;
    yield* streamRecords(
      "compare held files",
      worktreePath,
      ["ls-files", "--stage", "-z", "--full-name"],
      env,
      (record) => {
        const entry = parseEntry(record, 1);
        if (
          entry === undefined ||
          (heldReasonOf(entry.path) === undefined &&
            !pathPrefixes(foldPath(entry.path)).some((prefix) => roots.has(prefix)))
        ) {
          return;
        }
        const expected = known.get(entry.path);
        if (expected?.oid !== entry.oid || expected.mode !== entry.mode) changed ??= entry.path;
      },
    );
    if (changed !== undefined) {
      return yield* stale(
        `${changed} is staged with other contents than you reviewed. Commit or unstage it, then review again.`,
      );
    }
  });

  const releaseHeldFiles: ContainerHostFork["Service"]["releaseHeldFiles"] = Effect.fn(
    "ContainerHostFork.releaseHeldFiles",
  )(function* (input) {
    const operation = yield* readFork(input.threadId);
    if (
      operation === null ||
      operation.status !== "done" ||
      operation.operationId !== input.operationId ||
      operation.commitSha !== input.confirmedCommit ||
      operation.digest !== input.confirmedDigest
    ) {
      return yield* stale("The held files no longer match this review. Review them again.");
    }
    if (operation.releasedAt !== null) return { commandId: input.commandId };
    if (yield* ports.isBusy(input.threadId)) {
      return yield* new ContainerOperationError({
        operation: "releaseHeldFiles",
        detail: "Stop the agent in this thread before releasing its files.",
      });
    }
    const worktreePath = worktreePathOf(operation);
    const { payload } = operation;
    const current = yield* inspect({
      source: { ...payload, baseCommit: operation.baseCommit },
      commitSha: yield* headOf(worktreePath),
      uncommittedFiles: null,
    });
    if (!sameEntries(current.entries, payload.reviewed.entries)) {
      return yield* stale("The held files changed on this branch since your review.");
    }
    const env = yield* hardenedEnvironment(worktreePath);
    yield* assertIndexAsReviewed(worktreePath, payload.reviewed, env);
    const options = { env, timeoutMs: CHECKOUT_TIMEOUT_MS };
    // A crash from here on leaves files on disk and the fork unreleased, so no agent starts until
    // the release is repeated, which it can be.
    if (payload.projectPatterns === null) {
      yield* git("write the held files", worktreePath, ["sparse-checkout", "disable"], options);
    } else {
      yield* git(
        "write the held files",
        worktreePath,
        ["sparse-checkout", "set", "--no-cone", "--stdin"],
        { ...options, stdin: payload.projectPatterns },
      );
    }
    yield* git(
      "restore attributes",
      worktreePath,
      ["config", "--worktree", "--unset-all", "attr.tree"],
      { env, allowNonZeroExit: true },
    );
    const now = yield* nowIso;
    yield* sql`
      UPDATE container_host_forks SET released_at = ${now}, updated_at = ${now}
      WHERE operation_id = ${operation.operationId} AND released_at IS NULL
    `.pipe(Effect.orDie);
    unreleased.delete(input.threadId);
    return { commandId: input.commandId };
  });

  const readyForHarness: ContainerHostFork["Service"]["readyForHarness"] = Effect.fn(
    "ContainerHostFork.readyForHarness",
  )(function* (thread) {
    const held = yield* holdOn(thread);
    if (held === undefined) return;
    if (!held.ready) {
      return yield* stale("This thread is still being created from the container's work.");
    }
    yield* assertHeldFilesAbsent(held.worktreePath, held.paths);
    const { worktreePath } = thread;
    if (worktreePath === null || (yield* holdOnFolder(worktreePath)) !== undefined) return;
    // The fork moved to another checkout of its work, where Git held nothing back.
    const other = yield* otherCheckoutOf(held, worktreePath).pipe(
      Effect.orElseSucceed(() => worktreePath),
    );
    if (other !== null) yield* assertHeldFilesAbsent(other, held.paths);
  });

  const holdsCommands: ContainerHostFork["Service"]["holdsCommands"] = Effect.fn(
    "ContainerHostFork.holdsCommands",
  )(function* (thread) {
    return (yield* holdOn(thread)) !== undefined;
  });

  const recreateWorktree: ContainerHostFork["Service"]["recreateWorktree"] = Effect.fn(
    "ContainerHostFork.recreateWorktree",
  )(function* (thread) {
    const held = yield* holdOnFolder(thread.worktreePath);
    if (held === undefined) return false;
    const operation = held.ready ? yield* readFork(held.threadId) : null;
    if (operation === null) {
      return yield* stale("This thread is still being created from the container's work.");
    }
    const projectRoot = operation.payload.projectRootPath;
    const env = yield* hardenedEnvironment(projectRoot);
    yield* git("prune worktrees", projectRoot, ["worktree", "prune"], { env });
    for (const branch of new Set([thread.branch, branchOf(operation.operationId)])) {
      if (branch === null) continue;
      const found = yield* git(
        "find the branch",
        projectRoot,
        ["show-ref", "--verify", "--quiet", `refs/heads/${branch}`],
        { env, allowNonZeroExit: true },
      );
      if (found.exitCode !== 0) continue;
      // Half a checkout would read as one the user emptied, so a failure leaves none.
      yield* materialize(operation, branch).pipe(
        Effect.onError(() => removeFolder(operation).pipe(Effect.ignore({ log: true }))),
      );
      return true;
    }
    return yield* new ContainerOperationError({
      operation: "continueOnHost",
      detail: `The branch "${thread.branch ?? branchOf(operation.operationId)}" is gone, so this thread's folder cannot be recreated.`,
    });
  });

  const toSummary = (operation: Operation | null): ContainerHostForkSummary | null =>
    operation === null
      ? null
      : {
          operationId: operation.operationId,
          sourceThreadId: operation.sourceThreadId,
          commitSha: operation.commitSha,
          digest: operation.digest,
          heldCount: operation.heldCount,
          releasedAt: operation.releasedAt,
        };

  const summary: ContainerHostFork["Service"]["summary"] = Effect.fn("ContainerHostFork.summary")(
    function* (threadId) {
      return toSummary(yield* readFork(threadId));
    },
  );

  const summaryForSource: ContainerHostFork["Service"]["summaryForSource"] = Effect.fn(
    "ContainerHostFork.summaryForSource",
  )(function* (sourceThreadId) {
    return toSummary(yield* readLatestForkForSource(sourceThreadId));
  });

  const startedAt = yield* DateTime.now;
  const settledBefore = DateTime.formatIso(DateTime.subtractDuration(startedAt, SETTLED_RETENTION));
  yield* sql`
    UPDATE container_host_forks
    SET status = 'failed', updated_at = ${DateTime.formatIso(startedAt)}
    WHERE status = 'importing'
  `.pipe(Effect.orDie);
  // A fork that still holds files back keeps its row for as long as it does.
  yield* sql`
    DELETE FROM container_host_forks
    WHERE updated_at < ${settledBefore}
      AND (status IN ('ready', 'failed', 'cancelled')
        OR (status = 'done' AND released_at IS NOT NULL))
  `.pipe(Effect.orDie);
  const open = yield* sql<OperationRow>`
    SELECT * FROM container_host_forks
    WHERE target_thread_id IS NOT NULL AND released_at IS NULL
      AND status IN ('confirmed', 'creating', 'done')
  `.pipe(Effect.orDie, Effect.flatMap(Effect.forEach(decodeOperation)));
  const unfinished: Array<ReturnType<typeof admit>> = [];
  for (const operation of open) {
    if (operation.status === "done") hold(operation, true);
    else unfinished.push(admit(operation, operation.targetThreadId!));
  }
  if (unfinished.length > 0) yield* forkParked(Effect.all(unfinished, { discard: true }));

  return ContainerHostFork.of({
    prepareHostFork,
    forkToHost,
    awaitSettled: Effect.fn("ContainerHostFork.awaitSettled")(function* (operationId) {
      const settled = running.get(operationId);
      if (settled !== undefined) yield* Deferred.await(settled);
    }),
    releaseHeldFiles,
    readyForHarness,
    recreateWorktree,
    holdsCommands,
    summary,
    summaryForSource,
  });
});

export type HostForkOrchestratorCommand = Extract<
  OrchestrationV2InternalCommand,
  { readonly type: "thread.host-fork.create" | "thread.host-fork.release" }
>;

/**
 * Late-bound Orchestrator bridge for Continue on Host internal commands.
 * Bound synchronously at server startup before ServerActivation so ContainerHostFork lives
 * below OrchestratorV2 in the layer graph without a circular dependency.
 */
export class ContainerHostForkDispatcher extends Context.Service<
  ContainerHostForkDispatcher,
  {
    readonly bind: (
      dispatch: (
        command: HostForkOrchestratorCommand,
      ) => Effect.Effect<void, ContainerOperationError>,
    ) => Effect.Effect<void>;
    readonly dispatch: (
      command: HostForkOrchestratorCommand,
    ) => Effect.Effect<void, ContainerOperationError>;
  }
>()("noli/containers/ContainerHostFork/ContainerHostForkDispatcher") {}

export const layerDispatcher = Layer.effect(
  ContainerHostForkDispatcher,
  Effect.gen(function* () {
    const target = yield* Ref.make<
      | ((command: HostForkOrchestratorCommand) => Effect.Effect<void, ContainerOperationError>)
      | null
    >(null);
    return ContainerHostForkDispatcher.of({
      bind: Effect.fn("ContainerHostForkDispatcher.bind")((dispatch) => Ref.set(target, dispatch)),
      dispatch: Effect.fn("ContainerHostForkDispatcher.dispatch")(function* (command) {
        const current = yield* Ref.get(target);
        if (current === null) {
          return yield* new ContainerOperationError({
            operation: command.type,
            detail: "Orchestrator is not bound for Continue on Host commands.",
          });
        }
        return yield* current(command);
      }),
    });
  }),
);

export const layer = Layer.effect(ContainerHostFork, make);

// oxlint-disable effecttsgo/node-builtin-import -- computes canonical SHA-256 content-state digests and ephemeral inspection container suffixes.
import * as NodeCrypto from "node:crypto";

import { ThreadId } from "@noli/contracts/baseSchemas";
import { type ContainerRecord, type ContainerWorkspaceMode } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

/** Hard output ceiling per Git inspection command (4 MiB). Exceeding it fails closed as `unknown`. */
export const INSPECTION_MAX_OUTPUT_BYTES = 4 * 1024 * 1024;
/** Hard item ceiling per enumeration (50,000 entries). Exceeding it fails closed as `unknown`. */
export const INSPECTION_MAX_ITEMS = 50_000;
/** Hard total file-content hashing byte budget across untracked/ignored/masked files (16 MiB). */
export const WORKSPACE_CONTENT_HASH_MAX_BYTES = 16 * 1024 * 1024;
/** Hard per-command inspection timeout (30 seconds). */
export const INSPECTION_TIMEOUT_MS = 30_000;

const SHA1_PATTERN = /^[0-9a-f]{40}$/u;
const SHA256_PATTERN = /^[0-9a-f]{64}$/u;
const ANY_SHA_PATTERN = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/u;
const EMPTY_TREE_SHA1 = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
const EMPTY_TREE_SHA256 = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";

const CONFLICT_CODES: ReadonlySet<string> = new Set(["DD", "AU", "UD", "UA", "DU", "AA", "UU"]);

const IN_PROGRESS_GIT_MARKERS: ReadonlySet<string> = new Set([
  "MERGE_HEAD",
  "REBASE_HEAD",
  "CHERRY_PICK_HEAD",
  "REVERT_HEAD",
  "BISECT_LOG",
  "BISECT_START",
  "sequencer",
  "rebase-merge",
  "rebase-apply",
]);

/** Untrusted-config hardened Git flags for read-only container inspection (Plan §6.3). */
export const HARDENED_INSPECTION_GIT_CONFIG_ARGS: ReadonlyArray<string> = [
  ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
  "-c",
  "safe.directory=/noli/gitdir",
  "-c",
  "hook.reference-transaction.enabled=false",
  "-c",
  "core.attributesFile=/dev/null",
  "-c",
  "core.quotePath=false",
  "-c",
  "diff.external=",
  "-c",
  "diff.mnemonicPrefix=false",
  "-c",
  "submodule.recurse=false",
];

export const HARDENED_HOST_INSPECTION_GIT_ARGS: ReadonlyArray<string> =
  ContainerGit.HARDENED_HOST_GIT_ARGS;

export const HARDENED_HOST_INSPECTION_GIT_ENV: Readonly<Record<string, string>> =
  ContainerGit.HARDENED_HOST_GIT_ENV;

/** POSIX sh script run as non-root harness_user to hash untracked/ignored/masked files with strict byte & file ceilings. */
const WORKSPACE_CONTENT_HASH_SCRIPT = [
  "set -eu",
  'max_bytes="$1"',
  'max_files="$2"',
  "shift 2",
  "total_bytes=0",
  "total_files=0",
  "walk() {",
  '  local p="$1" child base sz oid target',
  "  total_files=$((total_files + 1))",
  '  if [ "$total_files" -gt "$max_files" ]; then exit 42; fi',
  '  if [ -L "$p" ]; then',
  '    target=$(readlink "$p")',
  `    printf 'L\\0%s\\0%s\\0' "$p" "$target"`,
  '  elif [ -d "$p" ]; then',
  `    printf 'D\\0%s\\0' "$p"`,
  '    for child in "$p"/* "$p"/.*; do',
  "      base=${child##*/}",
  '      if [ "$base" = "." ] || [ "$base" = ".." ]; then continue; fi',
  '      if [ ! -e "$child" ] && [ ! -L "$child" ]; then continue; fi',
  '      walk "$child"',
  "    done",
  '  elif [ -f "$p" ]; then',
  "    sz=$(wc -c < \"$p\" | tr -d '[:space:]')",
  "    total_bytes=$((total_bytes + sz))",
  '    if [ "$total_bytes" -gt "$max_bytes" ]; then exit 42; fi',
  '    oid=$(git -c core.hooksPath=/dev/null -c core.fsmonitor=false -c core.attributesFile=/dev/null --git-dir=/noli/gitdir hash-object --no-filters -- "$p")',
  `    printf 'F\\0%s\\0%s\\0%s\\0' "$p" "$sz" "$oid"`,
  '  elif [ ! -e "$p" ]; then',
  `    printf 'X\\0%s\\0' "$p"`,
  "  else",
  "    exit 43",
  "  fi",
  "}",
  'for raw in "$@"; do',
  '  clean="${raw%/}"',
  '  walk "./$clean"',
  "done",
].join("\n");

export interface WorkspacePreservationCounts {
  readonly unimportedCommits: number;
  readonly uncommitted: number;
  readonly ignored: number;
  readonly stash: number;
  readonly tag: number;
  readonly unresolvedRef: number;
  readonly hasConflicts: boolean;
  readonly inProgressOperation: boolean;
}

export type WorkspaceInspectionUnknownReason =
  | "docker_stopped"
  | "inspect_failed"
  | "tainted_unreadable";

export type WorkspaceInspectionResult =
  | {
      readonly status: "inspected";
      readonly workspaceMode: ContainerWorkspaceMode;
      readonly counts: WorkspacePreservationCounts;
      /** Canonical SHA-256 content-state digest embedded into deletion confirmation tokens. */
      readonly contentDigest: string;
      readonly checkedAt: string;
    }
  | {
      readonly status: "unknown";
      readonly reason: WorkspaceInspectionUnknownReason;
      readonly detail: string;
    };

export interface ParsedPorcelainInventory {
  readonly uncommitted: number;
  readonly ignored: number;
  readonly hasConflicts: boolean;
  readonly entries: ReadonlyArray<string>;
  readonly statusPaths: ReadonlySet<string>;
  readonly untrackedOrIgnoredPaths: ReadonlyArray<string>;
  readonly overBudget: boolean;
}

export interface ParsedMaskedIndexInventory {
  readonly paths: ReadonlyArray<string>;
  readonly entries: ReadonlyArray<string>;
  readonly overBudget: boolean;
}

export interface ParsedRefEntry {
  readonly refName: string;
  readonly objectType: string;
  readonly objectName: string;
  readonly peeledObjectName: string;
}

export interface ParsedRefsInventory {
  readonly refs: ReadonlyArray<ParsedRefEntry>;
  readonly hasStashRef: boolean;
  readonly tagCount: number;
  readonly unresolvedRefCount: number;
  readonly overBudget: boolean;
}

/**
 * Parses `git status --porcelain=v1 -z --untracked-files=all --ignored=traditional` output.
 * Counts staged/unstaged/untracked/conflicts independently from ignored entries and fails closed
 * when the enumeration budget is exceeded.
 */
export function parsePorcelainZInventory(
  stdout: string,
  maxItems = INSPECTION_MAX_ITEMS,
): ParsedPorcelainInventory {
  if (stdout.length === 0) {
    return {
      uncommitted: 0,
      ignored: 0,
      hasConflicts: false,
      entries: [],
      statusPaths: new Set(),
      untrackedOrIgnoredPaths: [],
      overBudget: false,
    };
  }
  const parts = stdout.split("\0");
  let uncommitted = 0;
  let ignored = 0;
  let hasConflicts = false;
  const entries: Array<string> = [];
  const statusPaths = new Set<string>();
  const untrackedOrIgnoredPaths: Array<string> = [];

  for (let index = 0; index < parts.length; index += 1) {
    const token = parts[index];
    if (token === undefined || token.length === 0) continue;
    if (token.length < 4 || token[2] !== " ") {
      // Malformed porcelain token -> treat as overBudget/invalid so caller fails closed as unknown.
      return {
        uncommitted: 0,
        ignored: 0,
        hasConflicts: false,
        entries: [],
        statusPaths: new Set(),
        untrackedOrIgnoredPaths: [],
        overBudget: true,
      };
    }
    const code = token.slice(0, 2);
    const pathPart = token.slice(3);
    let recordEntry = `${code} ${pathPart}`;
    statusPaths.add(pathPart);

    if (code === "!!") {
      ignored += 1;
      untrackedOrIgnoredPaths.push(pathPart);
    } else {
      uncommitted += 1;
      if (code === "??") {
        untrackedOrIgnoredPaths.push(pathPart);
      }
      if (CONFLICT_CODES.has(code)) {
        hasConflicts = true;
      }
      if (code[0] === "R" || code[0] === "C" || code[1] === "R" || code[1] === "C") {
        const origPath = parts[index + 1];
        index += 1;
        if (origPath !== undefined) {
          recordEntry = `${code} ${origPath} -> ${pathPart}`;
        }
      }
    }
    if (uncommitted + ignored > maxItems) {
      return {
        uncommitted,
        ignored,
        hasConflicts,
        entries: [],
        statusPaths: new Set(),
        untrackedOrIgnoredPaths: [],
        overBudget: true,
      };
    }
    entries.push(recordEntry);
  }

  entries.sort();
  untrackedOrIgnoredPaths.sort();
  return {
    uncommitted,
    ignored,
    hasConflicts,
    entries,
    statusPaths,
    untrackedOrIgnoredPaths,
    overBudget: false,
  };
}

/**
 * Parses `git ls-files -v -z` to detect index entries hidden from `git status` via
 * `assume-unchanged` (lowercase status tag) or `skip-worktree` (`S` tag).
 */
export function parseLsFilesVFlagsZ(
  stdout: string,
  maxItems = INSPECTION_MAX_ITEMS,
): ParsedMaskedIndexInventory {
  if (stdout.length === 0) {
    return { paths: [], entries: [], overBudget: false };
  }
  const tokens = stdout.split("\0");
  const paths: Array<string> = [];
  const entries: Array<string> = [];
  let totalSeen = 0;

  for (const token of tokens) {
    if (token.length === 0) continue;
    totalSeen += 1;
    if (totalSeen > maxItems) {
      return { paths: [], entries: [], overBudget: true };
    }
    if (token.length < 3 || token[1] !== " ") {
      return { paths: [], entries: [], overBudget: true };
    }
    const tag = token[0]!;
    const filePath = token.slice(2);
    if (tag === "S" || (tag >= "a" && tag <= "z")) {
      paths.push(filePath);
      entries.push(`idx:${tag} ${filePath}`);
    }
  }
  paths.sort();
  entries.sort();
  return { paths, entries, overBudget: false };
}

/** Builds `-c` overrides neutralizing every repo-configured filter, hook, or diff textconv/external driver. */
export function buildUntrustedRepoConfigDisables(configKeysStdout: string): ReadonlyArray<string> {
  const disables = new Map<string, string>();
  for (const key of configKeysStdout.split("\0")) {
    if (key.length === 0) continue;
    const match = /^(filter|hook|diff)\.(.+)\.[^.]+$/su.exec(key);
    if (match === null) continue;
    const section = match[1];
    const subsection = match[2];
    if (section === undefined || subsection === undefined) continue;
    if (section === "hook") {
      disables.set(`hook.${subsection}.enabled`, "false");
    } else if (section === "filter") {
      for (const cmd of ["clean", "smudge", "process"]) {
        disables.set(`filter.${subsection}.${cmd}`, "");
      }
      disables.set(`filter.${subsection}.required`, "false");
    } else if (section === "diff") {
      disables.set(`diff.${subsection}.textconv`, "");
      disables.set(`diff.${subsection}.external`, "");
    }
  }
  const args: Array<string> = [];
  for (const [k, v] of disables) {
    args.push("-c", `${k}=${v}`);
  }
  return args;
}

/**
 * Parses NUL-delimited `git for-each-ref --format=%(refname)%00%(objecttype)%00%(objectname)%00%(*objectname)%00`
 * output into branches, tags (including annotated tags), stash presence, and additional private refs.
 */
export function parseForEachRefZ(
  stdout: string,
  maxItems = INSPECTION_MAX_ITEMS,
): ParsedRefsInventory {
  if (stdout.length === 0) {
    return {
      refs: [],
      hasStashRef: false,
      tagCount: 0,
      unresolvedRefCount: 0,
      overBudget: false,
    };
  }
  const fields = stdout.split("\0");
  // Drop trailing empty fields after the final delimiter.
  while (fields.length > 0 && fields[fields.length - 1] === "") {
    fields.pop();
  }
  // Each record emits 4 NUL-terminated fields, and `for-each-ref` appends `\n` after each line,
  // so subsequent ref names start with `\n`.
  const refs: Array<ParsedRefEntry> = [];
  let hasStashRef = false;
  let tagCount = 0;
  let unresolvedRefCount = 0;

  let cursor = 0;
  while (cursor < fields.length) {
    const rawRefName = fields[cursor];
    if (rawRefName === undefined) break;
    const refName = rawRefName.replace(/^\r?\n/, "");
    if (refName.length === 0 && cursor + 1 >= fields.length) break;
    const objectType = fields[cursor + 1];
    const objectName = fields[cursor + 2];
    const peeledObjectName = fields[cursor + 3] ?? "";
    cursor += 4;
    if (
      refName.length === 0 ||
      objectType === undefined ||
      objectName === undefined ||
      !ANY_SHA_PATTERN.test(objectName)
    ) {
      return {
        refs: [],
        hasStashRef: false,
        tagCount: 0,
        unresolvedRefCount: 0,
        overBudget: true,
      };
    }
    if (refs.length >= maxItems) {
      return {
        refs: [],
        hasStashRef: false,
        tagCount: 0,
        unresolvedRefCount: 0,
        overBudget: true,
      };
    }
    refs.push({ refName, objectType, objectName, peeledObjectName });
    if (refName === "refs/stash") {
      hasStashRef = true;
    } else if (refName.startsWith("refs/tags/")) {
      tagCount += 1;
    } else if (!refName.startsWith("refs/heads/") && !refName.startsWith("refs/remotes/")) {
      unresolvedRefCount += 1;
    }
  }

  refs.sort((left, right) =>
    left.refName < right.refName ? -1 : left.refName > right.refName ? 1 : 0,
  );
  return {
    refs,
    hasStashRef,
    tagCount,
    unresolvedRefCount,
    overBudget: false,
  };
}

/** True ONLY when zero unimported commits, workspace modifications, ignored files, stashes, tags, refs, or conflicts exist. */
export function isWorkspaceCleanForPurge(counts: WorkspacePreservationCounts): boolean {
  return (
    counts.unimportedCommits === 0 &&
    counts.uncommitted === 0 &&
    counts.ignored === 0 &&
    counts.stash === 0 &&
    counts.tag === 0 &&
    counts.unresolvedRef === 0 &&
    !counts.hasConflicts &&
    !counts.inProgressOperation
  );
}

/** Summarizes why retention or non-forced deletion preserved a workspace's volumes. */
export function formatPreservationBlockedReason(counts: WorkspacePreservationCounts): string {
  const parts: Array<string> = [];
  if (counts.unimportedCommits > 0) {
    parts.push(
      `${counts.unimportedCommits} unimported commit${counts.unimportedCommits === 1 ? "" : "s"}`,
    );
  }
  if (counts.uncommitted > 0) {
    parts.push(`${counts.uncommitted} uncommitted file${counts.uncommitted === 1 ? "" : "s"}`);
  }
  if (counts.ignored > 0) {
    parts.push(`${counts.ignored} ignored file${counts.ignored === 1 ? "" : "s"}`);
  }
  if (counts.stash > 0) {
    parts.push(`${counts.stash} stash${counts.stash === 1 ? "" : "es"}`);
  }
  if (counts.tag > 0) {
    parts.push(`${counts.tag} private tag${counts.tag === 1 ? "" : "s"}`);
  }
  if (counts.unresolvedRef > 0) {
    parts.push(`${counts.unresolvedRef} private ref${counts.unresolvedRef === 1 ? "" : "s"}`);
  }
  if (counts.hasConflicts) {
    parts.push("unresolved merge conflicts");
  }
  if (counts.inProgressOperation) {
    parts.push("an in-progress Git operation");
  }
  if (parts.length === 0) return "Private container data remains.";
  return `Kept because ${parts.join(", ")} remain in the container.`;
}

/** Computes a deterministic SHA-256 content-state digest over all inspected workspace & Git state. */
export function computeWorkspaceContentDigest(input: {
  readonly workspaceMode: ContainerWorkspaceMode;
  readonly baseCommit: string;
  readonly headSha: string;
  readonly refs: ReadonlyArray<ParsedRefEntry>;
  readonly stashOids: ReadonlyArray<string>;
  readonly reflogOids?: ReadonlyArray<string> | undefined;
  readonly inProgressOps: ReadonlyArray<string>;
  readonly statusEntries: ReadonlyArray<string>;
  readonly diffRawHash: string;
  readonly workspaceFilesHash?: string | undefined;
  readonly counts: WorkspacePreservationCounts;
}): string {
  return NodeCrypto.createHash("sha256")
    .update(
      JSON.stringify([
        "noli-workspace-inspection/2",
        input.workspaceMode,
        input.baseCommit,
        input.headSha,
        input.refs.map((r) => [r.refName, r.objectType, r.objectName, r.peeledObjectName]),
        input.stashOids,
        input.reflogOids ?? [],
        [...input.inProgressOps].toSorted(),
        input.statusEntries,
        input.diffRawHash,
        input.workspaceFilesHash ?? "",
        input.counts,
      ]),
      "utf8",
    )
    .digest("hex");
}

export class ContainerWorkspaceInspection extends Context.Service<
  ContainerWorkspaceInspection,
  {
    /**
     * Authoritatively inspects a container thread's `/workspace` and `/noli/gitdir` using a
     * pinned, network-disabled, read-only helper running Git strictly as non-root `harness_user`.
     * Never creates missing resources; returns `{ status: "unknown" }` on any error, outage,
     * ownership mismatch, malformed repo, timeout, or budget overflow (fail closed).
     */
    readonly inspectWorkspace: (
      record: ContainerRecord,
    ) => Effect.Effect<WorkspaceInspectionResult>;
  }
>()("noli/containers/ContainerWorkspaceInspection") {}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const countUnimportedOnHost = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string;
    readonly baseCommit: string;
    readonly candidateCommits: ReadonlyArray<string>;
  }) {
    if (input.candidateCommits.length === 0) return 0;
    const importedShas = yield* git.listHostImportedShas(input.projectRootPath, input.threadId);
    return yield* ContainerGit.countUnimportedCommitsAgainstHost({
      spawner,
      projectRootPath: input.projectRootPath,
      protectedTips: [input.baseCommit, ...importedShas],
      candidateCommits: input.candidateCommits,
      maxOutputBytes: INSPECTION_MAX_OUTPUT_BYTES,
      timeoutMs: INSPECTION_TIMEOUT_MS,
    });
  });

  const inspectWorkspace = Effect.fn("ContainerWorkspaceInspection.inspectWorkspace")(function* (
    record: ContainerRecord,
  ): Effect.fn.Return<WorkspaceInspectionResult> {
    const unknown = (
      reason: WorkspaceInspectionUnknownReason,
      detail: string,
    ): WorkspaceInspectionResult => ({
      status: "unknown",
      reason,
      detail,
    });
    const unknownFromError = (err: {
      readonly _tag?: string;
      readonly message: string;
    }): WorkspaceInspectionResult =>
      unknown(
        err._tag === "ContainerEngineUnavailable"
          ? "docker_stopped"
          : record.actualState === "needs_rebuild"
            ? "tainted_unreadable"
            : "inspect_failed",
        err.message,
      );

    if (record.executionTarget !== "container") {
      return unknown("inspect_failed", `Thread ${record.threadId} is not a container thread.`);
    }
    if (record.engineId === null || record.engineId.trim().length === 0) {
      return unknown("inspect_failed", "Container thread has no verified owning engine identity.");
    }
    if (record.projectRootPath === null || record.baseCommit === null) {
      return unknown(
        "inspect_failed",
        "Container thread is missing trusted project repository or immutable base commit.",
      );
    }
    if (!ANY_SHA_PATTERN.test(record.baseCommit)) {
      return unknown("inspect_failed", "Container thread base commit is malformed.");
    }
    if (record.gitdirVolume === null) {
      return unknown("inspect_failed", "Container thread is missing its private Git volume.");
    }

    const isVolumeMode = record.workspaceMode === "volume";
    const meta = yield* store.getRuntimeMeta(record.threadId);
    const workspaceVolume = isVolumeMode
      ? (meta?.workspaceVolume ?? ContainerRuntime.workspaceVolumeName(record.threadId))
      : null;

    if (
      isVolumeMode &&
      (meta?.workspaceSeededAt === null || meta?.workspaceSeededAt === undefined)
    ) {
      return unknown(
        "inspect_failed",
        "Inside Docker workspace has not completed verified seeding; preserving volumes.",
      );
    }

    // 1. Verify resource ownership (including threadId!) in ContainerRuntimeResources BEFORE touching Docker (Plan §6.3).
    if (!store.isRuntimeResource(record.engineId, "volume", record.gitdirVolume, record.threadId)) {
      return unknown(
        "inspect_failed",
        `Private Git volume ${record.gitdirVolume} is not registered as an owned runtime resource for thread ${record.threadId} on engine ${record.engineId}.`,
      );
    }
    if (
      isVolumeMode &&
      (workspaceVolume === null ||
        !store.isRuntimeResource(record.engineId, "volume", workspaceVolume, record.threadId))
    ) {
      return unknown(
        "inspect_failed",
        `Workspace volume ${workspaceVolume ?? "(missing)"} is not registered as an owned runtime resource for thread ${record.threadId} on engine ${record.engineId}.`,
      );
    }

    // 2. Verify matching engine identity and confirm required volumes actually exist (NEVER create!).
    const requiredVolumes = isVolumeMode
      ? [record.gitdirVolume, workspaceVolume!]
      : [record.gitdirVolume];
    if (runtime.verifyVolumesExist === undefined) {
      return unknown(
        "inspect_failed",
        "Container runtime cannot verify volume existence without creating resources.",
      );
    }
    const existence = yield* runtime.verifyVolumesExist(requiredVolumes, record.engineId).pipe(
      Effect.map((ok) => ({ ok: true as const, value: ok })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
    );
    if (!existence.ok) {
      return unknownFromError(existence.err);
    }
    if (existence.value.missing.length > 0) {
      return unknown(
        "inspect_failed",
        `Required volume(s) missing on owning engine ${record.engineId}: ${existence.value.missing.join(", ")}.`,
      );
    }

    const hostObjectsDir = isVolumeMode
      ? null
      : yield* git
          .resolveHostObjectsDir(record.projectRootPath)
          .pipe(Effect.orElseSucceed(() => null));
    if (!isVolumeMode && hostObjectsDir === null) {
      return unknown("inspect_failed", "Could not resolve Host Git objects directory.");
    }

    const hostGitPointerFile = isVolumeMode
      ? yield* git.ensureGitPointerFile(record.threadId).pipe(Effect.orElseSucceed(() => null))
      : null;
    if (isVolumeMode && hostGitPointerFile === null) {
      return unknown("inspect_failed", "Could not prepare read-only Git pointer for inspection.");
    }

    const rand = NodeCrypto.randomBytes(4).toString("hex");
    const inspectExecThreadId = ThreadId.make(`${record.threadId}:ws-inspect:${rand}`);
    const containerNameOverride = `noli-v-insp-${ContainerPaths.containerThreadSlug(record.threadId)}-${rand}`;

    // 3. Acquire pinned, network-disabled, read-only helper container with interrupt-safe teardown
    // (NEVER reuses a tainted thread container).
    const acquireHelper = isVolumeMode
      ? runtime.createAndStartWorkspaceInspectContainer({
          threadId: record.threadId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          gitdirVolume: record.gitdirVolume,
          hostObjectsDir: null,
          worktreePath: null,
          workspaceVolume: workspaceVolume!,
          hostGitPointerFile: hostGitPointerFile!,
          expectedEngineId: record.engineId,
          containerNameOverride,
        })
      : runtime.createAndStartGitInspectContainer({
          threadId: record.threadId,
          image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
          gitdirVolume: record.gitdirVolume,
          hostObjectsDir,
          expectedEngineId: record.engineId,
          containerNameOverride,
        });

    return yield* Effect.acquireUseRelease(
      acquireHelper,
      (helper) =>
        Effect.gen(function* (): Effect.fn.Return<WorkspaceInspectionResult> {
          const harnessUser = helper.identity.harnessUser;
          const runInHelper = Effect.fnUntraced(function* (
            cmd: ReadonlyArray<string>,
            workingDir: string,
          ) {
            const socket = yield* broker.openExecStream({
              threadId: inspectExecThreadId,
              user: harnessUser,
              workingDir,
              env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
              cmd,
            });
            return yield* ContainerInspector.runFramedExecOnSocket({
              socket,
              timeoutMs: INSPECTION_TIMEOUT_MS,
              maxOutputBytes: INSPECTION_MAX_OUTPUT_BYTES,
            });
          });

          const brokerReady = yield* broker.ensureRunning(helper.dockerEndpoint).pipe(
            Effect.as({ ok: true as const }),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!brokerReady.ok) return unknownFromError(brokerReady.err);

          const attached = yield* broker
            .attach({
              dockerEndpoint: helper.dockerEndpoint,
              threadId: inspectExecThreadId,
              containerId: helper.containerId,
              generation: record.generation,
              bridgeUser: helper.identity.bridgeUser,
              harnessUser,
              allowedHosts: [],
              gatewayHosts: [],
            })
            .pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
          if (!attached.ok) return unknownFromError(attached.err);
          if (!attached.res.ok) {
            return unknown(
              record.actualState === "needs_rebuild" ? "tainted_unreadable" : "inspect_failed",
              attached.res.error ?? "Failed to attach bridge to read-only inspection helper.",
            );
          }

          // a) Verify valid Git repository, object format, and HEAD strictly as non-root harnessUser.
          const metaCheck = yield* runInHelper(
            [
              "git",
              ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
              "--git-dir=/noli/gitdir",
              "rev-parse",
              "--show-object-format",
              "--verify",
              "HEAD^{commit}",
            ],
            "/tmp",
          ).pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!metaCheck.ok) return unknownFromError(metaCheck.err);
          if (
            metaCheck.res.exitCode !== 0 ||
            metaCheck.res.stdoutTruncated ||
            metaCheck.res.stderrTruncated
          ) {
            return unknown(
              record.actualState === "needs_rebuild" ? "tainted_unreadable" : "inspect_failed",
              `Private Git repository is unreadable (${metaCheck.res.stderr.trim() || `exit ${metaCheck.res.exitCode}`}).`,
            );
          }
          const metaLines = metaCheck.res.stdout
            .trim()
            .split("\n")
            .map((line) => line.trim())
            .filter((line) => line.length > 0);
          const objectFormat = metaLines[0];
          const headSha = metaLines[1];
          const shaRegex =
            objectFormat === "sha256"
              ? SHA256_PATTERN
              : objectFormat === "sha1"
                ? SHA1_PATTERN
                : null;
          if (shaRegex === null || headSha === undefined || !shaRegex.test(headSha)) {
            return unknown(
              "inspect_failed",
              `Unsupported or malformed Git repository format (${objectFormat ?? "empty"}).`,
            );
          }
          const emptyTreeOid = objectFormat === "sha256" ? EMPTY_TREE_SHA256 : EMPTY_TREE_SHA1;

          // Neutralize any repo-local filter/hook/diff textconv or in-tree .gitattributes (Plan §6.3).
          const configListExec = yield* runInHelper(
            [
              "git",
              ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
              "--git-dir=/noli/gitdir",
              "config",
              "--null",
              "--name-only",
              "--get-regexp",
              "^(filter|hook|diff)\\.",
            ],
            "/tmp",
          ).pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!configListExec.ok) return unknownFromError(configListExec.err);
          if (
            configListExec.res.exitCode > 1 ||
            configListExec.res.stdoutTruncated ||
            configListExec.res.stderrTruncated
          ) {
            return unknown(
              "inspect_failed",
              "Could not enumerate container Git filter/hook config safely.",
            );
          }
          const hardenedGitArgs: ReadonlyArray<string> = [
            ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
            "-c",
            `attr.tree=${emptyTreeOid}`,
            ...buildUntrustedRepoConfigDisables(
              configListExec.res.exitCode === 0 ? configListExec.res.stdout : "",
            ),
          ];

          // b) Enumerate ALL refs (branches, tags incl. annotated, stash, additional private refs).
          const refsExec = yield* runInHelper(
            [
              "git",
              ...hardenedGitArgs,
              "--git-dir=/noli/gitdir",
              "for-each-ref",
              "--format=%(refname)%00%(objecttype)%00%(objectname)%00%(*objectname)%00",
            ],
            "/tmp",
          ).pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!refsExec.ok) return unknownFromError(refsExec.err);
          if (
            refsExec.res.exitCode !== 0 ||
            refsExec.res.stdoutTruncated ||
            refsExec.res.stderrTruncated
          ) {
            return unknown(
              "inspect_failed",
              "Failed to enumerate container Git refs within output budget.",
            );
          }
          const refsInventory = parseForEachRefZ(refsExec.res.stdout, INSPECTION_MAX_ITEMS);
          if (refsInventory.overBudget) {
            return unknown(
              "inspect_failed",
              "Container Git ref enumeration exceeded budget or returned malformed output.",
            );
          }

          // c) Count stashes (walking reflog entries if refs/stash exists).
          let stashCount = 0;
          const stashOids: Array<string> = [];
          if (refsInventory.hasStashRef) {
            const stashExec = yield* runInHelper(
              [
                "git",
                ...hardenedGitArgs,
                "--git-dir=/noli/gitdir",
                "log",
                "-g",
                "--format=%H",
                "refs/stash",
              ],
              "/tmp",
            ).pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
            if (!stashExec.ok) return unknownFromError(stashExec.err);
            if (
              stashExec.res.exitCode !== 0 ||
              stashExec.res.stdoutTruncated ||
              stashExec.res.stderrTruncated
            ) {
              return unknown("inspect_failed", "Failed to enumerate container Git stashes.");
            }
            for (const line of stashExec.res.stdout.split("\n")) {
              const oid = line.trim();
              if (oid.length === 0) continue;
              if (!shaRegex.test(oid) || stashOids.length >= INSPECTION_MAX_ITEMS) {
                return unknown("inspect_failed", "Container stash enumeration exceeded budget.");
              }
              stashOids.push(oid);
            }
            stashCount = Math.max(1, stashOids.length);
          }

          // d) Check for in-progress Git operations and linked worktrees inside /noli/gitdir.
          const gitdirLs = yield* runInHelper(["ls", "-1A", "/noli/gitdir"], "/tmp").pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!gitdirLs.ok) return unknownFromError(gitdirLs.err);
          if (
            gitdirLs.res.exitCode !== 0 ||
            gitdirLs.res.stdoutTruncated ||
            gitdirLs.res.stderrTruncated
          ) {
            return unknown("inspect_failed", "Failed to inspect /noli/gitdir operation markers.");
          }
          const gitdirEntries = gitdirLs.res.stdout
            .split("\n")
            .map((line) => line.trim())
            .filter((name) => name.length > 0);
          const inProgressOps = gitdirEntries.filter((name) => IN_PROGRESS_GIT_MARKERS.has(name));
          let linkedWorktreeCount = 0;
          if (gitdirEntries.includes("worktrees")) {
            const wtLs = yield* runInHelper(["ls", "-1A", "/noli/gitdir/worktrees"], "/tmp").pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
            if (!wtLs.ok) return unknownFromError(wtLs.err);
            if (wtLs.res.exitCode !== 0 || wtLs.res.stdoutTruncated || wtLs.res.stderrTruncated) {
              return unknown("inspect_failed", "Failed to inspect linked container worktrees.");
            }
            const linkedNames = wtLs.res.stdout
              .split("\n")
              .map((line) => line.trim())
              .filter((name) => name.length > 0);
            linkedWorktreeCount = linkedNames.length;
            for (const wtName of linkedNames) {
              inProgressOps.push(`worktree:${wtName}`);
            }
          }

          // e) For volume mode, inspect /workspace status + masked index flags + binary diff + bounded file content hashes.
          let uncommitted = 0;
          let ignored = 0;
          let hasConflicts = false;
          let statusEntries: Array<string> = [];
          let diffRawHash = "";
          let workspaceFilesHash = "";

          if (isVolumeMode) {
            const statusExec = yield* runInHelper(
              [
                "git",
                ...hardenedGitArgs,
                "--git-dir=/noli/gitdir",
                "--work-tree=/workspace",
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=all",
                "--ignored=traditional",
                "--ignore-submodules=none",
              ],
              "/workspace",
            ).pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
            if (!statusExec.ok) return unknownFromError(statusExec.err);
            if (
              statusExec.res.exitCode !== 0 ||
              statusExec.res.stdoutTruncated ||
              statusExec.res.stderrTruncated
            ) {
              return unknown(
                "inspect_failed",
                "Failed to inspect Inside Docker /workspace status within output budget.",
              );
            }
            const parsedStatus = parsePorcelainZInventory(
              statusExec.res.stdout,
              INSPECTION_MAX_ITEMS,
            );
            if (parsedStatus.overBudget) {
              return unknown(
                "inspect_failed",
                "Inside Docker /workspace status exceeded inspection budget or was malformed.",
              );
            }

            // Detect assume-unchanged / skip-worktree index entries hidden from `git status`.
            const lsFilesExec = yield* runInHelper(
              [
                "git",
                ...hardenedGitArgs,
                "--git-dir=/noli/gitdir",
                "--work-tree=/workspace",
                "ls-files",
                "-v",
                "-z",
              ],
              "/workspace",
            ).pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
            if (!lsFilesExec.ok) return unknownFromError(lsFilesExec.err);
            if (
              lsFilesExec.res.exitCode !== 0 ||
              lsFilesExec.res.stdoutTruncated ||
              lsFilesExec.res.stderrTruncated
            ) {
              return unknown(
                "inspect_failed",
                "Failed to inspect container index flags within output budget.",
              );
            }
            const maskedIndex = parseLsFilesVFlagsZ(lsFilesExec.res.stdout, INSPECTION_MAX_ITEMS);
            if (maskedIndex.overBudget) {
              return unknown(
                "inspect_failed",
                "Container index flag inspection exceeded budget or was malformed.",
              );
            }
            let hiddenUncommitted = 0;
            for (const maskedPath of maskedIndex.paths) {
              if (!parsedStatus.statusPaths.has(maskedPath)) {
                hiddenUncommitted += 1;
              }
            }

            uncommitted = parsedStatus.uncommitted + hiddenUncommitted;
            ignored = parsedStatus.ignored;
            hasConflicts = parsedStatus.hasConflicts;
            statusEntries = [...parsedStatus.entries, ...maskedIndex.entries].toSorted();

            // Hash exact binary diffs (unstaged + staged) so repeated in-place edits to already-dirty
            // tracked files always alter contentDigest.
            const [unstagedDiff, stagedDiff] = yield* Effect.all([
              runInHelper(
                [
                  "git",
                  ...hardenedGitArgs,
                  "--git-dir=/noli/gitdir",
                  "--work-tree=/workspace",
                  "diff",
                  "--no-ext-diff",
                  "--no-textconv",
                  "--binary",
                ],
                "/workspace",
              ).pipe(
                Effect.map((res) => ({ ok: true as const, res })),
                Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
              ),
              runInHelper(
                [
                  "git",
                  ...hardenedGitArgs,
                  "--git-dir=/noli/gitdir",
                  "--work-tree=/workspace",
                  "diff",
                  "--cached",
                  "--no-ext-diff",
                  "--no-textconv",
                  "--binary",
                ],
                "/workspace",
              ).pipe(
                Effect.map((res) => ({ ok: true as const, res })),
                Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
              ),
            ]);
            if (
              !unstagedDiff.ok ||
              !stagedDiff.ok ||
              unstagedDiff.res.exitCode !== 0 ||
              stagedDiff.res.exitCode !== 0 ||
              unstagedDiff.res.stdoutTruncated ||
              unstagedDiff.res.stderrTruncated ||
              stagedDiff.res.stdoutTruncated ||
              stagedDiff.res.stderrTruncated
            ) {
              return unknown(
                "inspect_failed",
                "Failed to compute workspace diff digest within output budget.",
              );
            }
            diffRawHash = NodeCrypto.createHash("sha256")
              .update(unstagedDiff.res.stdout, "utf8")
              .update("\0\0", "utf8")
              .update(stagedDiff.res.stdout, "utf8")
              .digest("hex");

            // Hash actual content of untracked, ignored (recursing into ignored directories), and
            // masked index files with strict cumulative byte and file-count budgets.
            const filesToHash = Array.from(
              new Set([...parsedStatus.untrackedOrIgnoredPaths, ...maskedIndex.paths]),
            ).toSorted();
            if (filesToHash.length > 0) {
              const hashedEntries: Array<string> = [];
              let remainingBytes = WORKSPACE_CONTENT_HASH_MAX_BYTES;
              let remainingFiles = INSPECTION_MAX_ITEMS;

              for (let start = 0; start < filesToHash.length;) {
                const batch: Array<string> = [];
                let argvBytes = 0;
                while (start < filesToHash.length && batch.length < 200) {
                  const candidate = filesToHash[start]!;
                  const candidateBytes = Buffer.byteLength(candidate, "utf8") + 1;
                  if (batch.length > 0 && argvBytes + candidateBytes > 32 * 1024) break;
                  batch.push(candidate);
                  argvBytes += candidateBytes;
                  start += 1;
                }
                const hashExec = yield* runInHelper(
                  [
                    "/bin/sh",
                    "-c",
                    WORKSPACE_CONTENT_HASH_SCRIPT,
                    "--",
                    String(remainingBytes),
                    String(remainingFiles),
                    ...batch,
                  ],
                  "/workspace",
                ).pipe(
                  Effect.map((res) => ({ ok: true as const, res })),
                  Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
                );
                if (!hashExec.ok) return unknownFromError(hashExec.err);
                if (
                  hashExec.res.exitCode !== 0 ||
                  hashExec.res.stdoutTruncated ||
                  hashExec.res.stderrTruncated ||
                  hashExec.res.stdout.length === 0
                ) {
                  return unknown(
                    "inspect_failed",
                    hashExec.res.exitCode === 42
                      ? "Workspace untracked/ignored files exceeded content hashing budget."
                      : "Failed to hash untracked or ignored workspace files cleanly.",
                  );
                }
                const tokens = hashExec.res.stdout.split("\0");
                while (tokens.length > 0 && tokens[tokens.length - 1] === "") tokens.pop();
                let idx = 0;
                while (idx < tokens.length) {
                  const kind = tokens[idx];
                  if (kind === "D" || kind === "X") {
                    const entryPath = tokens[idx + 1];
                    if (entryPath === undefined) {
                      return unknown("inspect_failed", "Malformed workspace content hash entry.");
                    }
                    hashedEntries.push(`${kind}\0${entryPath}`);
                    remainingFiles -= 1;
                    idx += 2;
                  } else if (kind === "L") {
                    const entryPath = tokens[idx + 1];
                    const target = tokens[idx + 2];
                    if (entryPath === undefined || target === undefined) {
                      return unknown("inspect_failed", "Malformed symlink content hash entry.");
                    }
                    hashedEntries.push(`L\0${entryPath}\0${target}`);
                    remainingFiles -= 1;
                    idx += 3;
                  } else if (kind === "F") {
                    const entryPath = tokens[idx + 1];
                    const sizeStr = tokens[idx + 2];
                    const oid = tokens[idx + 3];
                    const sz = sizeStr === undefined ? Number.NaN : Number.parseInt(sizeStr, 10);
                    if (
                      entryPath === undefined ||
                      !Number.isFinite(sz) ||
                      sz < 0 ||
                      oid === undefined ||
                      !ANY_SHA_PATTERN.test(oid)
                    ) {
                      return unknown("inspect_failed", "Malformed file content hash entry.");
                    }
                    remainingBytes -= sz;
                    remainingFiles -= 1;
                    if (remainingBytes < 0 || remainingFiles < 0) {
                      return unknown(
                        "inspect_failed",
                        "Workspace untracked/ignored files exceeded content hashing budget.",
                      );
                    }
                    hashedEntries.push(`F\0${entryPath}\0${sz}\0${oid}`);
                    idx += 4;
                  } else {
                    return unknown("inspect_failed", "Malformed workspace content hash output.");
                  }
                }
              }
              hashedEntries.sort();
              workspaceFilesHash = NodeCrypto.createHash("sha256")
                .update(hashedEntries.join("\n"), "utf8")
                .digest("hex");
            }
          }

          // f) Enumerate candidate commits in container (NEVER pass Host-only SHAs into container!).
          const revListExec = yield* runInHelper(
            [
              "git",
              ...hardenedGitArgs,
              "--git-dir=/noli/gitdir",
              "rev-list",
              "HEAD",
              "--branches",
              "--not",
              record.baseCommit!,
            ],
            "/tmp",
          ).pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!revListExec.ok) return unknownFromError(revListExec.err);
          if (
            revListExec.res.exitCode !== 0 ||
            revListExec.res.stdoutTruncated ||
            revListExec.res.stderrTruncated
          ) {
            return unknown(
              "inspect_failed",
              "Failed to enumerate container commits for unimported-commit check.",
            );
          }
          const candidateCommits: Array<string> = [];
          for (const line of revListExec.res.stdout.split("\n")) {
            const sha = line.trim();
            if (sha.length === 0) continue;
            if (!shaRegex.test(sha) || candidateCommits.length >= INSPECTION_MAX_ITEMS) {
              return unknown(
                "inspect_failed",
                "Container commit enumeration exceeded budget or returned an invalid object ID.",
              );
            }
            candidateCommits.push(sha);
          }

          // Check recoverable reflog commits outside HEAD/branches/stash (e.g. reset/amended history).
          const reflogExec = yield* runInHelper(
            [
              "git",
              ...hardenedGitArgs,
              "--git-dir=/noli/gitdir",
              "rev-list",
              "--reflog",
              "--not",
              "HEAD",
              "--branches",
              ...(refsInventory.hasStashRef ? ["refs/stash"] : []),
              record.baseCommit!,
            ],
            "/tmp",
          ).pipe(
            Effect.map((res) => ({ ok: true as const, res })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!reflogExec.ok) return unknownFromError(reflogExec.err);
          if (
            reflogExec.res.exitCode !== 0 ||
            reflogExec.res.stdoutTruncated ||
            reflogExec.res.stderrTruncated
          ) {
            return unknown(
              "inspect_failed",
              "Failed to inspect container Git reflog history within output budget.",
            );
          }
          const reflogCandidates: Array<string> = [];
          for (const line of reflogExec.res.stdout.split("\n")) {
            const sha = line.trim();
            if (sha.length === 0) continue;
            if (!shaRegex.test(sha) || reflogCandidates.length >= INSPECTION_MAX_ITEMS) {
              return unknown(
                "inspect_failed",
                "Container reflog enumeration exceeded budget or returned an invalid object ID.",
              );
            }
            reflogCandidates.push(sha);
          }

          // g) Host-side availability + durable-ref reachability check (NO Go commit-diff protocol!).
          const unimportedRes = yield* countUnimportedOnHost({
            threadId: record.threadId,
            projectRootPath: record.projectRootPath!,
            baseCommit: record.baseCommit!,
            candidateCommits,
          }).pipe(
            Effect.map((count) => ({ ok: true as const, count })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!unimportedRes.ok) {
            return unknown("inspect_failed", unimportedRes.err.message);
          }
          const unimportedReflogRes = yield* countUnimportedOnHost({
            threadId: record.threadId,
            projectRootPath: record.projectRootPath!,
            baseCommit: record.baseCommit!,
            candidateCommits: reflogCandidates,
          }).pipe(
            Effect.map((count) => ({ ok: true as const, count })),
            Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
          );
          if (!unimportedReflogRes.ok) {
            return unknown("inspect_failed", unimportedReflogRes.err.message);
          }

          const counts: WorkspacePreservationCounts = {
            unimportedCommits: unimportedRes.count,
            uncommitted,
            ignored,
            stash: stashCount,
            tag: refsInventory.tagCount,
            unresolvedRef:
              refsInventory.unresolvedRefCount + linkedWorktreeCount + unimportedReflogRes.count,
            hasConflicts,
            inProgressOperation: inProgressOps.length > 0,
          };
          const contentDigest = computeWorkspaceContentDigest({
            workspaceMode: record.workspaceMode,
            baseCommit: record.baseCommit!,
            headSha,
            refs: refsInventory.refs,
            stashOids,
            reflogOids: reflogCandidates.toSorted(),
            inProgressOps,
            statusEntries,
            diffRawHash,
            workspaceFilesHash,
            counts,
          });
          return {
            status: "inspected",
            workspaceMode: record.workspaceMode,
            counts,
            contentDigest,
            checkedAt: DateTime.formatIso(yield* DateTime.now),
          };
        }),
      (helper) =>
        broker
          .detach(inspectExecThreadId)
          .pipe(
            Effect.ignore,
            Effect.andThen(
              runtime.stopContainer(helper.containerId, record.engineId).pipe(Effect.ignore),
            ),
            Effect.andThen(
              runtime.removeContainer(helper.containerId, record.engineId).pipe(Effect.ignore),
            ),
          ),
    ).pipe(Effect.catch((err) => Effect.succeed(unknownFromError(err))));
  });

  return ContainerWorkspaceInspection.of({ inspectWorkspace });
});

export const layer = Layer.effect(ContainerWorkspaceInspection, make);

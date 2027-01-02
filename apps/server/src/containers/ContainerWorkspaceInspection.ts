// oxlint-disable effecttsgo/node-builtin-import -- computes canonical SHA-256 content-state digests and ephemeral inspection container suffixes.
import * as NodeCrypto from "node:crypto";

import { ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerOperationError,
  type ContainerRecord,
  type ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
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
/** Hard per-command inspection timeout (30 seconds). */
export const INSPECTION_TIMEOUT_MS = 30_000;

const SHA1_PATTERN = /^[0-9a-f]{40}$/u;
const SHA256_PATTERN = /^[0-9a-f]{64}$/u;
const ANY_SHA_PATTERN = /^[0-9a-f]{40,64}$/u;

const CONFLICT_CODES: ReadonlySet<string> = new Set(["DD", "AU", "UD", "UA", "DU", "AA", "UU"]);

const IN_PROGRESS_GIT_MARKERS: ReadonlySet<string> = new Set([
  "MERGE_HEAD",
  "REBASE_HEAD",
  "CHERRY_PICK_HEAD",
  "REVERT_HEAD",
  "BISECT_LOG",
  "rebase-merge",
  "rebase-apply",
]);

/** Untrusted-config hardened Git flags for read-only container inspection (Plan §6.3). */
export const HARDENED_INSPECTION_GIT_CONFIG_ARGS: ReadonlyArray<string> = [
  ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
  "-c",
  "safe.directory=/noli/gitdir",
  "-c",
  "core.attributesFile=/dev/null",
  "-c",
  "core.quotePath=false",
  "-c",
  "diff.external=",
  "-c",
  "submodule.recurse=false",
];

export const HARDENED_HOST_INSPECTION_GIT_ARGS: ReadonlyArray<string> = [
  "-c",
  "core.hooksPath=/dev/null",
  "-c",
  "core.fsmonitor=false",
  "-c",
  "core.pager=cat",
  "-c",
  "core.attributesFile=/dev/null",
  "-c",
  "protocol.ext.allow=never",
];

export const HARDENED_HOST_INSPECTION_GIT_ENV: Readonly<Record<string, string>> = {
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_ATTR_NOSYSTEM: "1",
  GIT_TERMINAL_PROMPT: "0",
};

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
      overBudget: false,
    };
  }
  const parts = stdout.split("\0");
  let uncommitted = 0;
  let ignored = 0;
  let hasConflicts = false;
  const entries: Array<string> = [];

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
        overBudget: true,
      };
    }
    const code = token.slice(0, 2);
    const pathPart = token.slice(3);
    let recordEntry = `${code} ${pathPart}`;

    if (code === "!!") {
      ignored += 1;
    } else {
      uncommitted += 1;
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
        overBudget: true,
      };
    }
    entries.push(recordEntry);
  }

  entries.sort();
  return {
    uncommitted,
    ignored,
    hasConflicts,
    entries,
    overBudget: false,
  };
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
  readonly inProgressOps: ReadonlyArray<string>;
  readonly statusEntries: ReadonlyArray<string>;
  readonly diffRawHash: string;
  readonly counts: WorkspacePreservationCounts;
}): string {
  return NodeCrypto.createHash("sha256")
    .update(
      JSON.stringify([
        "noli-workspace-inspection/1",
        input.workspaceMode,
        input.baseCommit,
        input.headSha,
        input.refs.map((r) => [r.refName, r.objectType, r.objectName, r.peeledObjectName]),
        input.stashOids,
        [...input.inProgressOps].toSorted(),
        input.statusEntries,
        input.diffRawHash,
        input.counts,
      ]),
      "utf8",
    )
    .digest("hex");
}

const collectBoundedHostOutput = (
  stream: Stream.Stream<Uint8Array, PlatformError.PlatformError>,
  maxBytes: number,
): Effect.Effect<{ readonly text: string; readonly truncated: boolean }> =>
  Stream.runFold(
    stream,
    () => ({ chunks: [] as Array<Uint8Array>, total: 0, truncated: false }),
    (acc, chunk) => {
      if (acc.total >= maxBytes) return { ...acc, truncated: true };
      const remaining = maxBytes - acc.total;
      if (chunk.length > remaining) {
        acc.chunks.push(chunk.subarray(0, remaining));
        return { chunks: acc.chunks, total: maxBytes, truncated: true };
      }
      acc.chunks.push(chunk);
      return { chunks: acc.chunks, total: acc.total + chunk.length, truncated: acc.truncated };
    },
  ).pipe(
    Effect.map(({ chunks, truncated }) => ({
      text: Buffer.concat(chunks).toString("utf8"),
      truncated,
    })),
    Effect.orElseSucceed(() => ({ text: "", truncated: true })),
  );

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

  const runHostGitBounded = Effect.fnUntraced(function* (input: {
    readonly operation: string;
    readonly projectRootPath: string;
    readonly args: ReadonlyArray<string>;
    readonly stdin?: string | undefined;
  }): Effect.fn.Return<
    { readonly stdout: string; readonly exitCode: number; readonly truncated: boolean },
    ContainerOperationError
  > {
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner
          .spawn(
            ChildProcess.make(
              "git",
              ["-C", input.projectRootPath, ...HARDENED_HOST_INSPECTION_GIT_ARGS, ...input.args],
              {
                cwd: input.projectRootPath,
                extendEnv: true,
                env: HARDENED_HOST_INSPECTION_GIT_ENV,
                stdin:
                  input.stdin === undefined
                    ? "ignore"
                    : {
                        stream: Stream.encodeText(Stream.make(input.stdin)),
                        endOnDone: true,
                      },
                stdout: "pipe",
                stderr: "pipe",
              },
            ),
          )
          .pipe(
            Effect.mapError(
              (cause) =>
                new ContainerOperationError({
                  operation: input.operation,
                  detail: cause.message,
                }),
            ),
          );
        const [out, err, exitCode] = yield* Effect.all(
          [
            collectBoundedHostOutput(handle.stdout, INSPECTION_MAX_OUTPUT_BYTES),
            collectBoundedHostOutput(handle.stderr, 64 * 1024),
            handle.exitCode.pipe(
              Effect.mapError(
                (cause) =>
                  new ContainerOperationError({
                    operation: input.operation,
                    detail: cause.message,
                  }),
              ),
            ),
          ],
          { concurrency: "unbounded" },
        );
        return {
          stdout: out.text,
          exitCode,
          truncated: out.truncated || err.truncated,
        };
      }),
    ).pipe(
      Effect.timeoutOrElse({
        duration: Duration.millis(INSPECTION_TIMEOUT_MS),
        orElse: () =>
          Effect.fail(
            new ContainerOperationError({
              operation: input.operation,
              detail: `Host git ${input.operation} timed out.`,
            }),
          ),
      }),
    );
  });

  const countUnimportedOnHost = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string;
    readonly baseCommit: string;
    readonly candidateCommits: ReadonlyArray<string>;
  }): Effect.fn.Return<number, ContainerOperationError> {
    if (input.candidateCommits.length === 0) return 0;

    // 1. Read durable protected Host tips (baseCommit + imported HEAD/branches/history).
    const importedShas = yield* git.listHostImportedShas(input.projectRootPath, input.threadId);
    const protectedTips = Array.from(new Set([input.baseCommit, ...importedShas]));

    // 2. Check object presence on Host with `git cat-file --batch-check`.
    const batchCheck = yield* runHostGitBounded({
      operation: "hostCatFileBatchCheck",
      projectRootPath: input.projectRootPath,
      args: ["cat-file", "--batch-check=%(objectname) %(objecttype)"],
      stdin: `${input.candidateCommits.join("\n")}\n`,
    });
    if (batchCheck.truncated || batchCheck.exitCode !== 0) {
      return yield* new ContainerOperationError({
        operation: "hostCatFileBatchCheck",
        detail: "Host git cat-file --batch-check failed or exceeded output budget.",
      });
    }

    const presentOnHost: Array<string> = [];
    let missingOnHostCount = 0;
    const lines = batchCheck.stdout.split("\n").filter((line) => line.length > 0);
    if (lines.length !== input.candidateCommits.length) {
      return yield* new ContainerOperationError({
        operation: "hostCatFileBatchCheck",
        detail: `Unexpected cat-file line count (${lines.length} vs ${input.candidateCommits.length}).`,
      });
    }
    for (const line of lines) {
      if (line.endsWith(" missing")) {
        missingOnHostCount += 1;
        continue;
      }
      const spaceIdx = line.indexOf(" ");
      if (spaceIdx <= 0) {
        return yield* new ContainerOperationError({
          operation: "hostCatFileBatchCheck",
          detail: "Malformed git cat-file --batch-check response.",
        });
      }
      const sha = line.slice(0, spaceIdx);
      const objType = line.slice(spaceIdx + 1).trim();
      if (objType === "commit" && ANY_SHA_PATTERN.test(sha)) {
        presentOnHost.push(sha);
      } else {
        missingOnHostCount += 1;
      }
    }

    if (presentOnHost.length === 0) {
      return missingOnHostCount;
    }

    // 3. Verify reachability from durable protected Host refs (loose Host objects are NOT preserved!).
    const revListInput = `${presentOnHost.join("\n")}\n--not\n${protectedTips.join("\n")}\n`;
    const unreachable = yield* runHostGitBounded({
      operation: "hostRevListUnimported",
      projectRootPath: input.projectRootPath,
      args: ["rev-list", "--ignore-missing", "--stdin"],
      stdin: revListInput,
    });
    if (unreachable.truncated || unreachable.exitCode !== 0) {
      return yield* new ContainerOperationError({
        operation: "hostRevListUnimported",
        detail: "Host git rev-list reachability verification failed or exceeded output budget.",
      });
    }
    const unreachableCount = unreachable.stdout
      .split("\n")
      .filter((line) => line.trim().length > 0).length;
    return missingOnHostCount + unreachableCount;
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

    // 1. Verify resource ownership in ContainerRuntimeResources BEFORE touching Docker (Plan §6.3).
    if (!store.isRuntimeResource(record.engineId, "volume", record.gitdirVolume)) {
      return unknown(
        "inspect_failed",
        `Private Git volume ${record.gitdirVolume} is not registered as an owned runtime resource on engine ${record.engineId}.`,
      );
    }
    if (
      isVolumeMode &&
      (workspaceVolume === null ||
        !store.isRuntimeResource(record.engineId, "volume", workspaceVolume))
    ) {
      return unknown(
        "inspect_failed",
        `Workspace volume ${workspaceVolume ?? "(missing)"} is not registered as an owned runtime resource on engine ${record.engineId}.`,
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

    // 3. Start pinned, network-disabled, read-only helper container (NEVER reuses tainted container).
    const helperRes = yield* (
      isVolumeMode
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
          })
    ).pipe(
      Effect.map((helper) => ({ ok: true as const, helper })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
    );
    if (!helperRes.ok) {
      return unknownFromError(helperRes.err);
    }

    const helper = helperRes.helper;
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

    const outcome = yield* Effect.ensuring(
      Effect.gen(function* (): Effect.fn.Return<WorkspaceInspectionResult> {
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

        // b) Enumerate ALL refs (branches, tags incl. annotated, stash, additional private refs).
        const refsExec = yield* runInHelper(
          [
            "git",
            ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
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
              ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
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

        // d) Check for in-progress Git operations (merge/rebase/cherry-pick/revert/bisect).
        const gitdirLs = yield* runInHelper(["ls", "-1A", "/noli/gitdir"], "/tmp").pipe(
          Effect.map((res) => ({ ok: true as const, res })),
          Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
        );
        if (!gitdirLs.ok) return unknownFromError(gitdirLs.err);
        if (gitdirLs.res.exitCode !== 0 || gitdirLs.res.stdoutTruncated) {
          return unknown("inspect_failed", "Failed to inspect /noli/gitdir operation markers.");
        }
        const inProgressOps = gitdirLs.res.stdout
          .split("\n")
          .map((line) => line.trim())
          .filter((name) => IN_PROGRESS_GIT_MARKERS.has(name));

        // e) For volume mode, inspect /workspace status + ignored + diff fingerprint.
        let uncommitted = 0;
        let ignored = 0;
        let hasConflicts = false;
        let statusEntries: ReadonlyArray<string> = [];
        let diffRawHash = "";

        if (isVolumeMode) {
          const statusExec = yield* runInHelper(
            [
              "git",
              ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
              "--git-dir=/noli/gitdir",
              "--work-tree=/workspace",
              "status",
              "--porcelain=v1",
              "-z",
              "--untracked-files=all",
              "--ignored=traditional",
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
          uncommitted = parsedStatus.uncommitted;
          ignored = parsedStatus.ignored;
          hasConflicts = parsedStatus.hasConflicts;
          statusEntries = parsedStatus.entries;

          // Include raw diff hashes so in-place edits to already-modified files alter contentDigest.
          const [unstagedDiff, stagedDiff] = yield* Effect.all([
            runInHelper(
              [
                "git",
                ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
                "--git-dir=/noli/gitdir",
                "--work-tree=/workspace",
                "diff",
                "--raw",
                "--no-ext-diff",
                "-z",
              ],
              "/workspace",
            ).pipe(
              Effect.map((res) => ({ ok: true as const, res })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            ),
            runInHelper(
              [
                "git",
                ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
                "--git-dir=/noli/gitdir",
                "--work-tree=/workspace",
                "diff",
                "--cached",
                "--raw",
                "--no-ext-diff",
                "-z",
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
            stagedDiff.res.stdoutTruncated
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
        }

        // f) Enumerate candidate commits in container (NEVER pass Host-only SHAs into container!).
        const revListExec = yield* runInHelper(
          [
            "git",
            ...HARDENED_INSPECTION_GIT_CONFIG_ARGS,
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

        const counts: WorkspacePreservationCounts = {
          unimportedCommits: unimportedRes.count,
          uncommitted,
          ignored,
          stash: stashCount,
          tag: refsInventory.tagCount,
          unresolvedRef: refsInventory.unresolvedRefCount,
          hasConflicts,
          inProgressOperation: inProgressOps.length > 0,
        };
        const contentDigest = computeWorkspaceContentDigest({
          workspaceMode: record.workspaceMode,
          baseCommit: record.baseCommit!,
          headSha,
          refs: refsInventory.refs,
          stashOids,
          inProgressOps,
          statusEntries,
          diffRawHash,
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
    );

    return outcome;
  });

  return ContainerWorkspaceInspection.of({ inspectWorkspace });
});

export const layer = Layer.effect(ContainerWorkspaceInspection, make);

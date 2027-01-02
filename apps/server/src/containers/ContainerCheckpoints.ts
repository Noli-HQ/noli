// oxlint-disable effecttsgo/node-builtin-import -- generates unique temporary index IDs for in-container saveIndex.
import * as NodeCrypto from "node:crypto";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { VcsProcessExitError, VcsProcessSpawnError, type VcsError } from "@noli/contracts/vcs";
import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";

import {
  CHECKPOINT_DIFF_MAX_OUTPUT_BYTES,
  type VcsCheckpointOps,
  type VcsCheckpointRange,
} from "../vcs/VcsDriver.ts";
import * as ContainerInspector from "./ContainerInspector.ts";

export type CheckpointExecutionClass = "C" | "W" | "R";

/**
 * Compile-closed classification of every `VcsCheckpointOps` method (Server v2 §6.2).
 * Adding a new upstream checkpoint operation fails compilation until classified here.
 */
export const CHECKPOINT_OPS_EXECUTION_CLASSES: Readonly<
  Record<keyof VcsCheckpointOps, CheckpointExecutionClass>
> = {
  prepareCheckpoint: "R",
  captureCheckpoint: "R",
  resolveCleanHead: "W",
  captureHeadCheckpoint: "R",
  hasCheckpointRef: "C",
  copyCheckpointRef: "R",
  copyCheckpointRefIfUnchanged: "R",
  prepareRestore: "R",
  restoreCheckpoint: "R",
  saveIndex: "R",
  diffCheckpoints: "C",
  listAuthoredPaths: "C",
  deleteCheckpointRefs: "R",
};

const SHA_PATTERN = /^[0-9a-f]{40,64}$/;

const shellQuote = (value: string): string => `'${value.replaceAll("'", "'\\''")}'`;

const mapInspectorError = (operation: string, cwd: string) =>
  Effect.mapError(
    (cause: unknown): VcsError =>
      new VcsProcessSpawnError({
        operation,
        command: "git",
        cwd,
        cause,
      }),
  );

const failNonZero = (
  operation: string,
  cwd: string,
  result: ContainerInspector.ContainerExecCommandOutput,
): VcsError =>
  new VcsProcessExitError({
    operation,
    command: "git",
    cwd,
    exitCode: result.exitCode,
    detail:
      (result.stderr || result.stdout).trim().slice(0, 512) || "git command failed in container",
    stderrLength: result.stderr.length,
    stderrTruncated: result.stderrTruncated,
  });

const buildExcludePathspecs = (
  excludePaths: ReadonlyArray<string> | undefined,
): ReadonlyArray<string> =>
  (excludePaths ?? [])
    .map((entry) => entry.replace(/^\/+/, "").replace(/\/+$/, ""))
    .filter((entry) => entry.length > 0 && !entry.includes("\0"))
    .map((entry) => `:(exclude,top)${entry}`);

const { HARDENED_CONTAINER_GIT_CONFIG_ARGS, HARDENED_CONTAINER_GIT_ENV } = ContainerInspector;

const HARDENED_GIT_SH_FLAGS = HARDENED_CONTAINER_GIT_CONFIG_ARGS.join(" ");

/**
 * Builds `VcsCheckpointOps` executing strictly inside a confined container thread via
 * `ContainerInspector` (Class C/W/R, Server v2 §6.1–§6.2).
 */
export function makeContainerCheckpointOps(input: {
  readonly threadId: ThreadId;
  readonly cwd: string;
  readonly inspector: ContainerInspector.ContainerInspector["Service"];
}): VcsCheckpointOps {
  const { threadId, cwd, inspector } = input;

  const execGit = (
    operation: string,
    executionClass: CheckpointExecutionClass,
    args: ReadonlyArray<string>,
    options?: {
      readonly stdin?: string | Uint8Array | undefined;
      readonly maxOutputBytes?: number | undefined;
      readonly allowNonZero?: boolean | undefined;
      readonly env?: ReadonlyArray<string> | undefined;
    },
  ): Effect.Effect<ContainerInspector.ContainerExecCommandOutput, VcsError> =>
    inspector
      .execCommand({
        threadId,
        executionClass,
        workingDir: executionClass === "C" ? "/tmp" : "/workspace",
        cmd: [
          "git",
          "--git-dir=/noli/gitdir",
          ...(executionClass === "C" ? [] : ["--work-tree=/workspace"]),
          ...HARDENED_CONTAINER_GIT_CONFIG_ARGS,
          ...args,
        ],
        env: [...HARDENED_CONTAINER_GIT_ENV, ...(options?.env ?? [])],
        stdin: options?.stdin,
        maxOutputBytes: options?.maxOutputBytes,
      })
      .pipe(
        mapInspectorError(operation, cwd),
        Effect.filterOrFail(
          (res) => res.exitCode === 0 || options?.allowNonZero === true,
          (res) => failNonZero(operation, cwd, res),
        ),
      );

  const execSh = (
    operation: string,
    executionClass: CheckpointExecutionClass,
    script: string,
    env?: ReadonlyArray<string>,
  ): Effect.Effect<ContainerInspector.ContainerExecCommandOutput, VcsError> =>
    inspector
      .execCommand({
        threadId,
        executionClass,
        workingDir: executionClass === "C" ? "/tmp" : "/workspace",
        cmd: ["/bin/sh", "-c", script],
        env: [...HARDENED_CONTAINER_GIT_ENV, ...(env ?? [])],
      })
      .pipe(
        mapInspectorError(operation, cwd),
        Effect.filterOrFail(
          (res) => res.exitCode === 0,
          (res) => failNonZero(operation, cwd, res),
        ),
      );

  const prepareCheckpoint = Effect.fn("ContainerCheckpoints.prepareCheckpoint")(function* (
    _cwd: string,
  ) {
    yield* execGit("prepareCheckpoint", "R", ["rev-parse", "--git-dir"], {
      allowNonZero: true,
    }).pipe(Effect.ignore);
  });

  // Server v2 §6.2: Each checkpoint capture runs as ONE script in ONE exec.
  const captureCheckpoint: VcsCheckpointOps["captureCheckpoint"] = Effect.fn(
    "ContainerCheckpoints.captureCheckpoint",
  )(function* (args) {
    const excludeSpecs = buildExcludePathspecs(args.excludePaths);
    const excludeArgs = excludeSpecs.map((spec) => shellQuote(spec)).join(" ");
    const prevRef = args.previousCheckpointRef ?? "";
    const script = [
      "set -eu",
      `GIT="git --git-dir=/noli/gitdir --work-tree=/workspace ${HARDENED_GIT_SH_FLAGS}"`,
      "TMP_IDX=$(mktemp /tmp/noli-ckpt.XXXXXX)",
      'trap \'rm -f "$TMP_IDX" "${TMP_IDX}.lock"\' EXIT',
      "HEAD_SHA=$($GIT rev-parse --verify --quiet HEAD^{commit} || true)",
      'if [ -f /noli/gitdir/index ]; then cp /noli/gitdir/index "$TMP_IDX"; else rm -f "$TMP_IDX"; fi',
      'export GIT_INDEX_FILE="$TMP_IDX"',
      excludeArgs.length > 0 ? `$GIT add -A -- . ${excludeArgs}` : "$GIT add -A -- .",
      "TREE=$($GIT write-tree)",
      'export GIT_AUTHOR_NAME="Noli Checkpoint" GIT_AUTHOR_EMAIL="checkpoint@noli.local" GIT_COMMITTER_NAME="Noli Checkpoint" GIT_COMMITTER_EMAIL="checkpoint@noli.local"',
      'if [ -n "$HEAD_SHA" ]; then',
      '  NEW_COMMIT=$(printf "noli checkpoint\\n" | $GIT commit-tree "$TREE" -p "$HEAD_SHA")',
      "else",
      '  NEW_COMMIT=$(printf "noli checkpoint\\n" | $GIT commit-tree "$TREE")',
      "fi",
      '$GIT update-ref -- "$NOLI_CKPT_REF" "$NEW_COMMIT"',
      'FROM_SHA=""',
      'FROM_AT=""',
      'START_HEAD=""',
      'UNCHANGED="0"',
      'if [ -n "$NOLI_PREV_REF" ]; then',
      '  FROM_SHA=$($GIT rev-parse --verify --quiet --end-of-options "${NOLI_PREV_REF}^{commit}" || true)',
      '  if [ -n "$FROM_SHA" ]; then',
      '    FROM_AT=$($GIT show -s --format=%ct "$FROM_SHA" || true)',
      '    START_HEAD=$($GIT rev-parse --verify --quiet "${FROM_SHA}^1" || true)',
      '    FROM_TREE=$($GIT rev-parse --verify --quiet "${FROM_SHA}^{tree}" || true)',
      '    if [ "$FROM_TREE" = "$TREE" ]; then UNCHANGED="1"; fi',
      "  fi",
      "fi",
      'printf "TO=%s\\nFROM=%s\\nFROM_AT=%s\\nSTART_HEAD=%s\\nEND_HEAD=%s\\nUNCHANGED=%s\\n" "$NEW_COMMIT" "$FROM_SHA" "$FROM_AT" "$START_HEAD" "$HEAD_SHA" "$UNCHANGED"',
    ].join("\n");

    const res = yield* execSh("captureCheckpoint", "R", script, [
      `NOLI_CKPT_REF=${args.checkpointRef}`,
      `NOLI_PREV_REF=${prevRef}`,
    ]);

    const kv = new Map<string, string>();
    for (const line of res.stdout.split("\n")) {
      const eq = line.indexOf("=");
      if (eq > 0) kv.set(line.slice(0, eq), line.slice(eq + 1).trim());
    }
    const from = kv.get("FROM") ?? "";
    const to = kv.get("TO") ?? "";
    if (!SHA_PATTERN.test(from) || !SHA_PATTERN.test(to)) {
      return null;
    }
    return {
      from,
      to,
      fromCapturedAt: kv.get("FROM_AT") ?? "",
      startHead: kv.get("START_HEAD") ?? "",
      endHead: kv.get("END_HEAD") ?? "",
      unchanged: kv.get("UNCHANGED") === "1",
    } satisfies VcsCheckpointRange;
  });

  const resolveCleanHead: VcsCheckpointOps["resolveCleanHead"] = Effect.fn(
    "ContainerCheckpoints.resolveCleanHead",
  )(function* () {
    const res = yield* execSh(
      "resolveCleanHead",
      "W",
      [
        "set -eu",
        `GIT="git --git-dir=/noli/gitdir --work-tree=/workspace ${HARDENED_GIT_SH_FLAGS}"`,
        "HEAD_SHA=$($GIT rev-parse --verify --quiet HEAD^{commit} || true)",
        'if [ -z "$HEAD_SHA" ]; then exit 0; fi',
        "STATUS=$($GIT status --porcelain=v1 --untracked-files=normal)",
        'if [ -z "$STATUS" ]; then printf "%s\\n" "$HEAD_SHA"; fi',
      ].join("\n"),
      ["GIT_OPTIONAL_LOCKS=0"],
    );
    const sha = res.stdout.trim();
    return SHA_PATTERN.test(sha) ? sha : null;
  });

  const captureHeadCheckpoint: VcsCheckpointOps["captureHeadCheckpoint"] = Effect.fn(
    "ContainerCheckpoints.captureHeadCheckpoint",
  )(function* (args) {
    const dateEnv =
      args.seenAt !== undefined
        ? [
            `GIT_AUTHOR_DATE=${Math.trunc(args.seenAt)} +0000`,
            `GIT_COMMITTER_DATE=${Math.trunc(args.seenAt)} +0000`,
          ]
        : [];
    const script = [
      "set -eu",
      `GIT="git --git-dir=/noli/gitdir ${HARDENED_GIT_SH_FLAGS}"`,
      'TREE=$($GIT rev-parse --verify --end-of-options "${NOLI_HEAD}^{tree}")',
      'export GIT_AUTHOR_NAME="Noli Checkpoint" GIT_AUTHOR_EMAIL="checkpoint@noli.local" GIT_COMMITTER_NAME="Noli Checkpoint" GIT_COMMITTER_EMAIL="checkpoint@noli.local"',
      'COMMIT=$(printf "noli head checkpoint\\n" | $GIT commit-tree "$TREE" -p "$NOLI_HEAD")',
      '$GIT update-ref -- "$NOLI_CKPT_REF" "$COMMIT"',
    ].join("\n");
    yield* execSh("captureHeadCheckpoint", "R", script, [
      `NOLI_HEAD=${args.head}`,
      `NOLI_CKPT_REF=${args.checkpointRef}`,
      ...dateEnv,
    ]);
  });

  const hasCheckpointRef: VcsCheckpointOps["hasCheckpointRef"] = Effect.fn(
    "ContainerCheckpoints.hasCheckpointRef",
  )(function* (args) {
    const res = yield* execGit(
      "hasCheckpointRef",
      "C",
      ["rev-parse", "--verify", "--quiet", "--end-of-options", `${args.checkpointRef}^{commit}`],
      { allowNonZero: true },
    );
    return res.exitCode === 0 && SHA_PATTERN.test(res.stdout.trim());
  });

  const copyCheckpointRef: VcsCheckpointOps["copyCheckpointRef"] = Effect.fn(
    "ContainerCheckpoints.copyCheckpointRef",
  )(function* (args) {
    const script = [
      "set -eu",
      `GIT="git --git-dir=/noli/gitdir ${HARDENED_GIT_SH_FLAGS}"`,
      // Match host behavior: return true when the target checkpoint ref already exists.
      'if $GIT rev-parse --verify --quiet --end-of-options "${NOLI_TO}^{commit}" >/dev/null; then printf "1\\n"; exit 0; fi',
      'SRC=$($GIT rev-parse --verify --quiet --end-of-options "${NOLI_FROM}^{commit}" || true)',
      'if [ -z "$SRC" ]; then printf "0\\n"; exit 0; fi',
      '$GIT update-ref -- "$NOLI_TO" "$SRC"',
      'printf "1\\n"',
    ].join("\n");
    const res = yield* execSh("copyCheckpointRef", "R", script, [
      `NOLI_FROM=${args.fromCheckpointRef}`,
      `NOLI_TO=${args.toCheckpointRef}`,
    ]);
    return res.stdout.trim() === "1";
  });

  const copyCheckpointRefIfUnchanged: VcsCheckpointOps["copyCheckpointRefIfUnchanged"] = Effect.fn(
    "ContainerCheckpoints.copyCheckpointRefIfUnchanged",
  )(function* (args) {
    const excludeSpecs = buildExcludePathspecs(args.excludePaths);
    const excludeArgs = excludeSpecs.map((spec) => shellQuote(spec)).join(" ");
    const script = [
      "set -eu",
      `GIT="git --git-dir=/noli/gitdir --work-tree=/workspace ${HARDENED_GIT_SH_FLAGS}"`,
      'SRC=$($GIT rev-parse --verify --quiet --end-of-options "${NOLI_FROM}^{commit}" || true)',
      'if [ -z "$SRC" ]; then printf "0\\n"; exit 0; fi',
      "HEAD_SHA=$($GIT rev-parse --verify --quiet HEAD^{commit} || true)",
      'SRC_HEAD=$($GIT rev-parse --verify --quiet "${SRC}^1" || true)',
      'if [ "$HEAD_SHA" != "$SRC_HEAD" ]; then printf "0\\n"; exit 0; fi',
      "TMP_IDX=$(mktemp /tmp/noli-ckpt.XXXXXX)",
      'trap \'rm -f "$TMP_IDX" "${TMP_IDX}.lock"\' EXIT',
      'if [ -f /noli/gitdir/index ]; then cp /noli/gitdir/index "$TMP_IDX"; else rm -f "$TMP_IDX"; fi',
      'export GIT_INDEX_FILE="$TMP_IDX"',
      excludeArgs.length > 0 ? `$GIT add -A -- . ${excludeArgs}` : "$GIT add -A -- .",
      "CUR_TREE=$($GIT write-tree)",
      'SRC_TREE=$($GIT rev-parse --verify "${SRC}^{tree}")',
      'if [ "$CUR_TREE" != "$SRC_TREE" ]; then printf "0\\n"; exit 0; fi',
      '$GIT update-ref -- "$NOLI_TO" "$SRC"',
      'printf "1\\n"',
    ].join("\n");
    const res = yield* execSh("copyCheckpointRefIfUnchanged", "R", script, [
      `NOLI_FROM=${args.fromCheckpointRef}`,
      `NOLI_TO=${args.toCheckpointRef}`,
    ]);
    return res.stdout.trim() === "1";
  });

  const prepareRestore: NonNullable<VcsCheckpointOps["prepareRestore"]> = Effect.fn(
    "ContainerCheckpoints.prepareRestore",
  )(() => Effect.undefined);

  const restoreCheckpoint: VcsCheckpointOps["restoreCheckpoint"] = Effect.fn(
    "ContainerCheckpoints.restoreCheckpoint",
  )(function* (args) {
    const excludeSpecs = buildExcludePathspecs(args.excludePaths);
    const excludeArgs = excludeSpecs.map((spec) => shellQuote(spec)).join(" ");
    const scopePathspecs = excludeArgs.length > 0 ? `. ${excludeArgs}` : ".";
    const script = [
      "set -eu",
      `GIT="git --git-dir=/noli/gitdir --work-tree=/workspace ${HARDENED_GIT_SH_FLAGS}"`,
      'TARGET=$($GIT rev-parse --verify --quiet --end-of-options "${NOLI_CKPT_REF}^{commit}" || true)',
      'if [ -z "$TARGET" ]; then',
      '  if [ "$NOLI_FALLBACK_HEAD" = "1" ]; then',
      "    TARGET=$($GIT rev-parse --verify --quiet HEAD^{commit} || true)",
      "  fi",
      "fi",
      'if [ -z "$TARGET" ]; then printf "0\\n"; exit 0; fi',
      // Match host restore behavior: skip restore when tree+index are empty, protect restored files
      // during clean, and always reset index even if clean exits non-zero.
      `if [ -n "$($GIT ls-files --cached --with-tree="$TARGET" -z -- ${scopePathspecs} | head -c 1)" ]; then`,
      `  $GIT restore --source "\${TARGET}^{tree}" --worktree --staged -- ${scopePathspecs}`,
      "fi",
      "CLEAN_RC=0",
      `$GIT clean -fd -- ${scopePathspecs} || CLEAN_RC=$?`,
      "if $GIT rev-parse --verify --quiet HEAD^{commit} >/dev/null 2>&1; then",
      `  $GIT reset --quiet -- ${scopePathspecs}`,
      "else",
      `  $GIT rm -rf --cached --quiet --ignore-unmatch -- ${scopePathspecs}`,
      "fi",
      'if [ "$CLEAN_RC" -ne 0 ]; then exit "$CLEAN_RC"; fi',
      'printf "1\\n"',
    ].join("\n");
    const res = yield* execSh("restoreCheckpoint", "R", script, [
      `NOLI_CKPT_REF=${args.checkpointRef}`,
      `NOLI_FALLBACK_HEAD=${args.fallbackToHead === true ? "1" : "0"}`,
    ]);
    return res.stdout.trim() === "1";
  });

  const saveIndex: VcsCheckpointOps["saveIndex"] = Effect.fn("ContainerCheckpoints.saveIndex")(
    function* (): Effect.fn.Return<Effect.Effect<void>, never, Scope.Scope> {
      const backupPath = `/tmp/noli-saved-index-${NodeCrypto.randomBytes(6).toString("hex")}`;
      yield* execSh(
        "saveIndex",
        "R",
        `if [ -f /noli/gitdir/index ]; then cp /noli/gitdir/index ${shellQuote(backupPath)}; fi`,
      ).pipe(Effect.ignore);
      yield* Effect.addFinalizer(() =>
        execSh("cleanupSavedIndex", "R", `rm -f ${shellQuote(backupPath)}`).pipe(Effect.ignore),
      );
      return execSh(
        "restoreSavedIndex",
        "R",
        `if [ -f ${shellQuote(backupPath)} ]; then cp ${shellQuote(backupPath)} /noli/gitdir/index; fi`,
      ).pipe(Effect.asVoid, Effect.ignore);
    },
  );

  const diffCheckpoints: VcsCheckpointOps["diffCheckpoints"] = Effect.fn(
    "ContainerCheckpoints.diffCheckpoints",
  )(function* (args) {
    if (args.filePaths !== undefined && args.filePaths.length === 0) return "";
    const fromRev = args.range?.from ?? args.fromCheckpointRef;
    const toRev = args.range?.to ?? args.toCheckpointRef;
    let resolvedFrom = fromRev;
    if (args.range === undefined && args.fallbackFromToHead === true) {
      const check = yield* execGit(
        "diffCheckpoints.verifyFrom",
        "C",
        ["rev-parse", "--verify", "--quiet", "--end-of-options", `${fromRev}^{commit}`],
        { allowNonZero: true },
      );
      if (check.exitCode !== 0) resolvedFrom = "HEAD";
    }
    const diffArgs: Array<string> = [
      "diff",
      "--no-color",
      "--no-ext-diff",
      "--no-textconv",
      ...(args.format === "numstat"
        ? ["--numstat", "-z"]
        : ["--patch", "--binary", "--src-prefix=a/", "--dst-prefix=b/"]),
      ...(args.ignoreWhitespace ? ["-w"] : []),
      "--end-of-options",
      `${resolvedFrom}..${toRev}`,
    ];
    const pathspecs: Array<string> = [
      ...(args.filePaths ?? []),
      ...buildExcludePathspecs(args.excludePaths),
    ];
    if (pathspecs.length > 0) {
      diffArgs.push("--", ...pathspecs);
    }
    const res = yield* execGit("diffCheckpoints", "C", diffArgs, {
      maxOutputBytes: args.maxOutputBytes ?? CHECKPOINT_DIFF_MAX_OUTPUT_BYTES,
    });
    if (args.format === "numstat" && res.stdoutTruncated) {
      return yield* new VcsProcessExitError({
        operation: "diffCheckpoints",
        command: "git",
        cwd,
        exitCode: 1,
        detail: "Container checkpoint numstat output exceeded maxOutputBytes.",
        stderrLength: 0,
        stderrTruncated: false,
      });
    }
    return res.stdout;
  });

  const listAuthoredPaths: VcsCheckpointOps["listAuthoredPaths"] = Effect.fn(
    "ContainerCheckpoints.listAuthoredPaths",
  )(function* (args) {
    const fromRev = args.range?.from ?? args.fromCheckpointRef;
    const toRev = args.range?.to ?? args.toCheckpointRef;
    const res = yield* execGit(
      "listAuthoredPaths",
      "C",
      [
        "diff",
        "--name-only",
        "-z",
        "--no-ext-diff",
        "--no-textconv",
        "--end-of-options",
        `${fromRev}..${toRev}`,
      ],
      { allowNonZero: true },
    );
    if (res.exitCode !== 0) return null;
    const paths = new Set<string>();
    for (const part of res.stdout.split("\0")) {
      if (part.length > 0) paths.add(part);
    }
    return paths;
  });

  const deleteCheckpointRefs: VcsCheckpointOps["deleteCheckpointRefs"] = Effect.fn(
    "ContainerCheckpoints.deleteCheckpointRefs",
  )(function* (args) {
    if (args.checkpointRefs.length === 0) return;
    const uniqueRefs = [...new Set(args.checkpointRefs)];
    const stdin = uniqueRefs.map((ref) => `delete ${ref}\0\0`).join("");
    yield* execGit("deleteCheckpointRefs", "R", ["update-ref", "--stdin", "-z"], {
      stdin,
      allowNonZero: true,
    });
  });

  return {
    prepareCheckpoint,
    captureCheckpoint,
    resolveCleanHead,
    captureHeadCheckpoint,
    hasCheckpointRef,
    copyCheckpointRef,
    copyCheckpointRefIfUnchanged,
    prepareRestore,
    restoreCheckpoint,
    saveIndex,
    diffCheckpoints,
    listAuthoredPaths,
    deleteCheckpointRefs,
  };
}

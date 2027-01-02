// oxlint-disable effecttsgo/node-builtin-import -- reads host-staged attachment copies strictly inside `<stateDir>/containers/inputs/<slug>`.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerOperationError } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

export const CONTAINER_FS_MAX_CHUNK_BYTES = 1 * 1024 * 1024;
export const CONTAINER_FS_MAX_READDIR_ENTRIES = 2_000;
export const CONTAINER_FS_DEFAULT_MAX_FILE_BYTES = 16 * 1024 * 1024;
const CONTAINER_GREP_MAX_OUTPUT_BYTES = 2 * 1024 * 1024;

export type ContainerFileErrorCode =
  | "not_found"
  | "invalid_path"
  | "symlink_rejected"
  | "not_regular_file"
  | "not_a_directory"
  | "cursor_invalid"
  | "changed_during_read"
  | "container_read_only"
  | "file_too_large"
  | "container_unavailable"
  | "fs_error";

export class ContainerFileError extends Schema.TaggedError<ContainerFileError>()(
  "ContainerFileError",
  {
    code: Schema.String,
    detail: Schema.String,
  },
) {
  override get message(): string {
    return `${this.code}: ${this.detail}`;
  }
}

export interface ContainerFileStat {
  readonly exists: boolean;
  readonly kind?: "file" | "directory" | "symlink" | "other" | undefined;
  readonly size?: number | undefined;
  readonly mtimeMs?: number | undefined;
  readonly mode?: number | undefined;
  readonly dev?: number | undefined;
  readonly ino?: number | undefined;
}

export interface ContainerDirPage {
  readonly entries: ReadonlyArray<ContainerBroker.BrokerFSDirEntry>;
  readonly nextCursor: string | null;
  readonly truncated: boolean;
}

export interface ContainerFileChunk {
  readonly data: Buffer;
  readonly totalSize: number;
  readonly nextOffset: number;
  readonly eof: boolean;
  readonly mtimeMs?: number | undefined;
  readonly dev?: number | undefined;
  readonly ino?: number | undefined;
}

export interface ContainerGrepMatch {
  readonly path: string;
  readonly line: number;
  readonly text: string;
}

/** Validates a relative POSIX path inside a container root (no leading `/`, no `..`, no NUL). */
export const normalizeContainerRelPath = (rawPath: string): string | null => {
  if (rawPath.includes("\0") || rawPath.includes("\\") || rawPath.startsWith("/")) return null;
  if (rawPath === "" || rawPath === ".") return ".";
  const parts: Array<string> = [];
  for (const segment of rawPath.split("/")) {
    if (segment === "" || segment === ".") continue;
    if (segment === "..") return null;
    parts.push(segment);
  }
  return parts.length === 0 ? "." : parts.join("/");
};

const ALLOWED_TRANSCRIPT_PREFIXES = [".claude/projects/", ".codex/sessions/"] as const;
const TASK_OUTPUT_PREFIX = ".noli-tmp/";

export const validateTranscriptRelPath = (rawPath: string): string | null => {
  const normalized = normalizeContainerRelPath(rawPath);
  if (normalized === null) return null;
  if (ALLOWED_TRANSCRIPT_PREFIXES.some((prefix) => normalized.startsWith(prefix))) {
    return normalized;
  }
  return null;
};

export const validateTaskOutputRelPath = (rawPath: string): string | null => {
  const normalized = normalizeContainerRelPath(rawPath);
  if (normalized === null) return null;
  return normalized.startsWith(TASK_OUTPUT_PREFIX) ? normalized : null;
};

const mapBrokerErrorCode = (code: string | undefined): ContainerFileErrorCode => {
  switch (code) {
    case "not_found":
      return "not_found";
    case "invalid_path":
      return "invalid_path";
    case "symlink_rejected":
      return "symlink_rejected";
    case "not_regular_file":
      return "not_regular_file";
    case "not_a_directory":
      return "not_a_directory";
    case "not_attached":
    case "fs_unavailable":
    case "fs_timeout":
      return "container_unavailable";
    default:
      return "fs_error";
  }
};

export interface ContainerWorkspaceFilesCapability {
  readonly stat: (
    threadId: ThreadId,
    relativePath: string,
  ) => Effect.Effect<ContainerFileStat, ContainerFileError>;
  readonly exists: (
    threadId: ThreadId,
    relativePath: string,
  ) => Effect.Effect<boolean, ContainerFileError>;
  readonly readdir: (input: {
    readonly threadId: ThreadId;
    readonly relativePath: string;
    readonly cursor?: string | undefined;
    readonly maxEntries?: number | undefined;
    readonly statEntries?: boolean | undefined;
  }) => Effect.Effect<ContainerDirPage, ContainerFileError>;
  /** Single bounded chunk read (<= 1 MiB). */
  readonly readChunk: (input: {
    readonly threadId: ThreadId;
    readonly relativePath: string;
    readonly offset?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<ContainerFileChunk, ContainerFileError>;
  /**
   * Multi-part bounded read checking `(dev, ino, totalSize, mtimeMs)` across every chunk;
   * fails with `changed_during_read` if the file moves or mutates mid-read (Server v2 §8.1).
   */
  readonly readAllBounded: (input: {
    readonly threadId: ThreadId;
    readonly relativePath: string;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<
    { readonly data: Buffer; readonly stat: ContainerFileStat },
    ContainerFileError
  >;
  /** Path listing via in-container `git ls-files` (Server v2 §8.1). */
  readonly searchPaths: (input: {
    readonly threadId: ThreadId;
    readonly query?: string | undefined;
    readonly limit?: number | undefined;
  }) => Effect.Effect<ReadonlyArray<string>, ContainerFileError>;
  /** Content search via in-container `git grep --untracked` with hard output cap (Server v2 §8.1). */
  readonly searchContent: (input: {
    readonly threadId: ThreadId;
    readonly query: string;
    readonly limit?: number | undefined;
    readonly caseSensitive?: boolean | undefined;
    readonly wholeWord?: boolean | undefined;
    readonly useRegex?: boolean | undefined;
  }) => Effect.Effect<
    { readonly matches: ReadonlyArray<ContainerGrepMatch>; readonly truncated: boolean },
    ContainerFileError
  >;
  /** Saving from the Files panel is always read-only in M2 (Server v2 §8.1). */
  readonly refuseWrite: (relativePath: string) => Effect.Effect<never, ContainerFileError>;
}

export interface ContainerTranscriptsFilesCapability {
  readonly readChunk: (input: {
    readonly threadId: ThreadId;
    readonly homeRelativePath: string;
    readonly offset?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<ContainerFileChunk, ContainerFileError>;
  readonly tailOneShot: (input: {
    readonly threadId: ThreadId;
    readonly homeRelativePath: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<ContainerBroker.BrokerFSTailEvent, ContainerFileError>;
  readonly tailStream: (input: {
    readonly threadId: ThreadId;
    readonly homeRelativePath: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
    readonly maxDurationMs?: number | undefined;
  }) => Stream.Stream<ContainerBroker.BrokerFSTailEvent, ContainerFileError>;
}

export interface ContainerTaskOutputFilesCapability {
  readonly tailOneShot: (input: {
    readonly threadId: ThreadId;
    readonly relativePathUnderTmp: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<ContainerBroker.BrokerFSTailEvent, ContainerFileError>;
  readonly tailStream: (input: {
    readonly threadId: ThreadId;
    readonly relativePathUnderTmp: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
    readonly maxDurationMs?: number | undefined;
  }) => Stream.Stream<ContainerBroker.BrokerFSTailEvent, ContainerFileError>;
}

export interface ContainerAttachmentsFilesCapability {
  /** Reads a staged host attachment copy strictly inside `<stateDir>/containers/inputs/<slug>`. */
  readonly read: (input: {
    readonly threadId: ThreadId;
    readonly fileName: string;
    readonly maxBytes?: number | undefined;
  }) => Effect.Effect<Buffer, ContainerFileError>;
}

/**
 * Capability-scoped container file service (Server v2 §8.1):
 * exposes four separate capabilities (`workspace`, `transcripts`, `taskOutput`, `attachments`)
 * so callers can never name arbitrary `home` paths.
 */
export class ContainerFiles extends Context.Service<
  ContainerFiles,
  {
    readonly workspace: ContainerWorkspaceFilesCapability;
    readonly transcripts: ContainerTranscriptsFilesCapability;
    readonly taskOutput: ContainerTaskOutputFilesCapability;
    readonly attachments: ContainerAttachmentsFilesCapability;
  }
>()("noli/containers/ContainerFiles") {}

const make = Effect.gen(function* () {
  const broker = yield* ContainerBroker.ContainerBroker;
  const inspector = yield* ContainerInspector.ContainerInspector;
  const paths = yield* ContainerPaths.ContainerPaths;

  const mapBrokerFailure = (err: ContainerOperationError): ContainerFileError =>
    new ContainerFileError({ code: "container_unavailable", detail: err.message });

  const readChunkFromRoot = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly root: "workspace" | "home";
    readonly path: string;
    readonly offset?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) {
    const maxBytes = Math.min(
      CONTAINER_FS_MAX_CHUNK_BYTES,
      Math.max(1, input.maxBytes ?? CONTAINER_FS_MAX_CHUNK_BYTES),
    );
    const res = yield* broker
      .fsRead({
        threadId: input.threadId,
        root: input.root,
        path: input.path,
        offset: input.offset,
        maxBytes,
      })
      .pipe(Effect.mapError(mapBrokerFailure));
    if (!res.header.ok) {
      return yield* new ContainerFileError({
        code: mapBrokerErrorCode(res.header.error_code),
        detail: res.header.error ?? res.header.error_code ?? "fs_read failed",
      });
    }
    return {
      data: res.data,
      totalSize: res.header.total_size,
      nextOffset: res.header.next_offset,
      eof: res.header.eof,
      mtimeMs: res.header.mtime_ms,
      dev: res.header.dev,
      ino: res.header.ino,
    } satisfies ContainerFileChunk;
  });

  const workspace: ContainerWorkspaceFilesCapability = {
    stat: Effect.fn("ContainerFiles.workspace.stat")(function* (
      threadId: ThreadId,
      relativePath: string,
    ) {
      const clean = normalizeContainerRelPath(relativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Invalid workspace-relative path.",
        });
      }
      const resp = yield* broker
        .fsStat({ threadId, root: "workspace", path: clean })
        .pipe(Effect.mapError(mapBrokerFailure));
      if (!resp.ok) {
        return yield* new ContainerFileError({
          code: mapBrokerErrorCode(resp.error_code),
          detail: resp.error ?? resp.error_code ?? "fs_stat failed",
        });
      }
      return {
        exists: resp.exists,
        kind: resp.kind,
        size: resp.size,
        mtimeMs: resp.mtime_ms,
        mode: resp.mode,
        dev: resp.dev,
        ino: resp.ino,
      } satisfies ContainerFileStat;
    }),

    exists: Effect.fn("ContainerFiles.workspace.exists")(function* (
      threadId: ThreadId,
      relativePath: string,
    ) {
      const st = yield* workspace.stat(threadId, relativePath);
      return st.exists;
    }),

    readdir: Effect.fn("ContainerFiles.workspace.readdir")(function* (input) {
      const clean = normalizeContainerRelPath(input.relativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Invalid workspace-relative directory path.",
        });
      }
      const maxEntries = Math.min(
        CONTAINER_FS_MAX_READDIR_ENTRIES,
        Math.max(1, input.maxEntries ?? 500),
      );
      const resp = yield* broker
        .fsReaddir({
          threadId: input.threadId,
          root: "workspace",
          path: clean,
          cursor: input.cursor,
          maxEntries,
          statEntries: input.statEntries,
        })
        .pipe(Effect.mapError(mapBrokerFailure));
      if (!resp.ok) {
        // Server v2 §8.1: a cursor for a removed folder answers `cursor_invalid`.
        const code =
          input.cursor !== undefined && input.cursor.length > 0 && resp.error_code === "not_found"
            ? "cursor_invalid"
            : mapBrokerErrorCode(resp.error_code);
        return yield* new ContainerFileError({
          code,
          detail: resp.error ?? resp.error_code ?? "fs_readdir failed",
        });
      }
      return {
        entries: resp.entries,
        nextCursor: resp.next_cursor && resp.next_cursor.length > 0 ? resp.next_cursor : null,
        truncated: resp.truncated,
      } satisfies ContainerDirPage;
    }),

    readChunk: Effect.fn("ContainerFiles.workspace.readChunk")(function* (input) {
      const clean = normalizeContainerRelPath(input.relativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Invalid workspace-relative file path.",
        });
      }
      return yield* readChunkFromRoot({
        threadId: input.threadId,
        root: "workspace",
        path: clean,
        offset: input.offset,
        maxBytes: input.maxBytes,
      });
    }),

    readAllBounded: Effect.fn("ContainerFiles.workspace.readAllBounded")(function* (input) {
      const clean = normalizeContainerRelPath(input.relativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Invalid workspace-relative file path.",
        });
      }
      const maxTotal = Math.max(1, input.maxBytes ?? CONTAINER_FS_DEFAULT_MAX_FILE_BYTES);
      const chunks: Array<Buffer> = [];
      let offset = 0;
      let totalRead = 0;
      let baseline: {
        readonly dev: number | undefined;
        readonly ino: number | undefined;
        readonly totalSize: number;
        readonly mtimeMs: number | undefined;
      } | null = null;

      while (true) {
        const remaining = maxTotal - totalRead;
        const ask = Math.min(CONTAINER_FS_MAX_CHUNK_BYTES, remaining);
        const chunk = yield* readChunkFromRoot({
          threadId: input.threadId,
          root: "workspace",
          path: clean,
          offset,
          maxBytes: ask,
        });
        if (baseline === null) {
          if (chunk.totalSize > maxTotal) {
            return yield* new ContainerFileError({
              code: "file_too_large",
              detail: `File size ${chunk.totalSize} exceeds ${maxTotal} byte limit.`,
            });
          }
          baseline = {
            dev: chunk.dev,
            ino: chunk.ino,
            totalSize: chunk.totalSize,
            mtimeMs: chunk.mtimeMs,
          };
        } else if (
          chunk.dev !== baseline.dev ||
          chunk.ino !== baseline.ino ||
          chunk.totalSize !== baseline.totalSize ||
          chunk.mtimeMs !== baseline.mtimeMs
        ) {
          return yield* new ContainerFileError({
            code: "changed_during_read",
            detail: `File ${clean} changed while being read.`,
          });
        }
        if (chunk.data.length > 0) {
          chunks.push(chunk.data);
          totalRead += chunk.data.length;
        }
        offset = chunk.nextOffset;
        if (chunk.eof || chunk.data.length === 0) break;
        if (totalRead >= maxTotal) {
          return yield* new ContainerFileError({
            code: "file_too_large",
            detail: `File exceeded ${maxTotal} byte read cap.`,
          });
        }
      }

      return {
        data: Buffer.concat(chunks, totalRead),
        stat: {
          exists: true,
          kind: "file",
          size: baseline?.totalSize ?? totalRead,
          mtimeMs: baseline?.mtimeMs,
          dev: baseline?.dev,
          ino: baseline?.ino,
        },
      };
    }),

    searchPaths: Effect.fn("ContainerFiles.workspace.searchPaths")(function* (input) {
      const res = yield* inspector
        .execCommand({
          threadId: input.threadId,
          executionClass: "W",
          workingDir: "/workspace",
          cmd: [
            "git",
            "--git-dir=/noli/gitdir",
            "--work-tree=/workspace",
            ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
          ],
          env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
          maxOutputBytes: 8 * 1024 * 1024,
        })
        .pipe(
          Effect.mapError(
            (err) => new ContainerFileError({ code: "container_unavailable", detail: err.message }),
          ),
        );
      if (res.exitCode !== 0) {
        return yield* new ContainerFileError({
          code: "fs_error",
          detail: res.stderr.trim() || `git ls-files exited with ${res.exitCode}`,
        });
      }
      const query = input.query?.trim().toLowerCase() ?? "";
      const limit = Math.max(1, input.limit ?? 500);
      const out: Array<string> = [];
      for (const entry of res.stdout.split("\0")) {
        if (entry.length === 0) continue;
        if (query.length > 0 && !entry.toLowerCase().includes(query)) continue;
        out.push(entry);
        if (out.length >= limit) break;
      }
      return out;
    }),

    searchContent: Effect.fn("ContainerFiles.workspace.searchContent")(function* (input) {
      const query = input.query;
      if (query.length === 0) return { matches: [], truncated: false };
      const limit = Math.max(1, input.limit ?? 200);
      const grepArgs: Array<string> = [
        "grep",
        "--untracked",
        "--line-number",
        "--no-color",
        "--no-textconv",
        "-I",
        "-z",
      ];
      if (input.caseSensitive === false) grepArgs.push("-i");
      if (input.wholeWord === true) grepArgs.push("-w");
      grepArgs.push(input.useRegex === true ? "-E" : "-F", "-e", query);
      const res = yield* inspector
        .execCommand({
          threadId: input.threadId,
          executionClass: "W",
          workingDir: "/workspace",
          cmd: [
            "git",
            "--git-dir=/noli/gitdir",
            "--work-tree=/workspace",
            ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
            ...grepArgs,
          ],
          env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
          maxOutputBytes: CONTAINER_GREP_MAX_OUTPUT_BYTES,
        })
        .pipe(
          Effect.mapError(
            (err) => new ContainerFileError({ code: "container_unavailable", detail: err.message }),
          ),
        );
      if (res.exitCode !== 0 && res.exitCode !== 1) {
        return yield* new ContainerFileError({
          code: "fs_error",
          detail: res.stderr.trim() || `git grep exited with ${res.exitCode}`,
        });
      }
      const matches: Array<ContainerGrepMatch> = [];
      let truncated = res.stdoutTruncated;
      // With `git grep -n -z`, each line is `<path>\0<lineNumber>\0<text>`.
      for (const line of res.stdout.split("\n")) {
        if (line.length === 0) continue;
        const firstNul = line.indexOf("\0");
        if (firstNul <= 0) continue;
        const secondNul = line.indexOf("\0", firstNul + 1);
        if (secondNul <= firstNul + 1) continue;
        const filePath = line.slice(0, firstNul);
        const lineNum = Number.parseInt(line.slice(firstNul + 1, secondNul), 10);
        if (!Number.isFinite(lineNum)) continue;
        matches.push({
          path: filePath,
          line: lineNum,
          text: line.slice(secondNul + 1),
        });
        if (matches.length >= limit) {
          truncated = true;
          break;
        }
      }
      return { matches, truncated };
    }),

    refuseWrite: (relativePath) =>
      Effect.fail(
        new ContainerFileError({
          code: "container_read_only",
          detail: `Saving container workspace file "${relativePath}" from the Files panel is read-only in M2.`,
        }),
      ),
  };

  const transcripts: ContainerTranscriptsFilesCapability = {
    readChunk: Effect.fn("ContainerFiles.transcripts.readChunk")(function* (input) {
      const clean = validateTranscriptRelPath(input.homeRelativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Transcript path must stay inside .claude/projects/ or .codex/sessions/.",
        });
      }
      return yield* readChunkFromRoot({
        threadId: input.threadId,
        root: "home",
        path: clean,
        offset: input.offset,
        maxBytes: input.maxBytes,
      });
    }),

    tailOneShot: Effect.fn("ContainerFiles.transcripts.tailOneShot")(function* (input) {
      const clean = validateTranscriptRelPath(input.homeRelativePath);
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Transcript path must stay inside .claude/projects/ or .codex/sessions/.",
        });
      }
      const ev = yield* broker
        .fsTailOneShot({
          threadId: input.threadId,
          root: "home",
          path: clean,
          offset: input.offset,
          fromEndBytes: input.fromEndBytes,
          expectedIno: input.expectedIno,
          maxBytes: input.maxBytes,
        })
        .pipe(Effect.mapError(mapBrokerFailure));
      if (!ev.ok) {
        return yield* new ContainerFileError({
          code: mapBrokerErrorCode(ev.error_code),
          detail: ev.error ?? ev.error_code ?? "fs_tail failed",
        });
      }
      return ev;
    }),

    tailStream: (input) => {
      const clean = validateTranscriptRelPath(input.homeRelativePath);
      if (clean === null) {
        return Stream.fail(
          new ContainerFileError({
            code: "invalid_path",
            detail: "Transcript path must stay inside .claude/projects/ or .codex/sessions/.",
          }),
        );
      }
      return broker
        .fsTailStream({
          threadId: input.threadId,
          root: "home",
          path: clean,
          offset: input.offset,
          fromEndBytes: input.fromEndBytes,
          expectedIno: input.expectedIno,
          maxBytes: input.maxBytes,
          maxDurationMs: input.maxDurationMs,
        })
        .pipe(Stream.mapError(mapBrokerFailure));
    },
  };

  const taskOutput: ContainerTaskOutputFilesCapability = {
    tailOneShot: Effect.fn("ContainerFiles.taskOutput.tailOneShot")(function* (input) {
      const clean = validateTaskOutputRelPath(
        `${TASK_OUTPUT_PREFIX}${input.relativePathUnderTmp.replace(/^\/+/, "")}`,
      );
      if (clean === null) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Task output path must stay inside /noli/home/.noli-tmp/.",
        });
      }
      const ev = yield* broker
        .fsTailOneShot({
          threadId: input.threadId,
          root: "home",
          path: clean,
          offset: input.offset,
          fromEndBytes: input.fromEndBytes,
          expectedIno: input.expectedIno,
          maxBytes: input.maxBytes,
        })
        .pipe(Effect.mapError(mapBrokerFailure));
      if (!ev.ok) {
        return yield* new ContainerFileError({
          code: mapBrokerErrorCode(ev.error_code),
          detail: ev.error ?? ev.error_code ?? "fs_tail failed",
        });
      }
      return ev;
    }),

    tailStream: (input) => {
      const clean = validateTaskOutputRelPath(
        `${TASK_OUTPUT_PREFIX}${input.relativePathUnderTmp.replace(/^\/+/, "")}`,
      );
      if (clean === null) {
        return Stream.fail(
          new ContainerFileError({
            code: "invalid_path",
            detail: "Task output path must stay inside /noli/home/.noli-tmp/.",
          }),
        );
      }
      return broker
        .fsTailStream({
          threadId: input.threadId,
          root: "home",
          path: clean,
          offset: input.offset,
          fromEndBytes: input.fromEndBytes,
          expectedIno: input.expectedIno,
          maxBytes: input.maxBytes,
          maxDurationMs: input.maxDurationMs,
        })
        .pipe(Stream.mapError(mapBrokerFailure));
    },
  };

  const attachments: ContainerAttachmentsFilesCapability = {
    read: Effect.fn("ContainerFiles.attachments.read")(function* (input) {
      if (
        input.fileName.length === 0 ||
        input.fileName.includes("/") ||
        input.fileName.includes("\\") ||
        input.fileName === "." ||
        input.fileName === ".." ||
        input.fileName.includes("\0")
      ) {
        return yield* new ContainerFileError({
          code: "invalid_path",
          detail: "Invalid container attachment filename.",
        });
      }
      const dir = ContainerPaths.inputsDirFor(paths.stateDir, input.threadId);
      const target = NodePath.join(dir, input.fileName);
      const maxBytes = input.maxBytes ?? CONTAINER_FS_DEFAULT_MAX_FILE_BYTES;
      return yield* Effect.tryPromise({
        try: async () => {
          const st = await NodeFSP.lstat(target);
          if (st.isSymbolicLink() || !st.isFile()) {
            throw new Error("Attachment path is not a regular file.");
          }
          if (st.size > maxBytes) {
            throw new Error(`Attachment exceeds ${maxBytes} byte limit.`);
          }
          return await NodeFSP.readFile(target);
        },
        catch: (cause) =>
          new ContainerFileError({
            code: "fs_error",
            detail: cause instanceof Error ? cause.message : String(cause),
          }),
      });
    }),
  };

  return ContainerFiles.of({
    workspace,
    transcripts,
    taskOutput,
    attachments,
  });
});

export const layer = Layer.effect(ContainerFiles, make);

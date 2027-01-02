// oxlint-disable effecttsgo/node-builtin-import -- maintains bounded host-private transcript mirrors in `<stateDir>/containers/transcripts/<slug>`.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import { CONTAINER_TMP_DIR } from "./overlayTargets.ts";

export const MAX_TRANSCRIPT_MIRROR_BYTES = 64 * 1024 * 1024;
const SYNC_CHUNK_BYTES = 512 * 1024;

export interface TranscriptMirrorCursor {
  readonly ino: number | null;
  readonly offset: number;
  readonly generation: number;
}

export interface SyncedTranscriptMirror {
  readonly mirrorFilePath: string;
  readonly bytesAppended: number;
  readonly resetReason: "truncated" | "replaced" | null;
  readonly cursor: TranscriptMirrorCursor;
}

/**
 * Resolves Claude's background task output path inside the container using the **container's**
 * numeric UID (Server v2 §8.3: today's host code uses the server's UID, which differs on macOS).
 */
export const containerTaskOutputRelPath = (input: {
  readonly containerUid: number;
  readonly relativeSuffix: string;
}): string => {
  const cleanSuffix = input.relativeSuffix.replace(/^\/+/, "");
  return `claude-${input.containerUid}/${cleanSuffix}`;
};

export const containerTaskOutputAbsPath = (input: {
  readonly containerUid: number;
  readonly relativeSuffix: string;
}): string => `${CONTAINER_TMP_DIR}/${containerTaskOutputRelPath(input)}`;

export class ContainerTranscripts extends Context.Service<
  ContainerTranscripts,
  {
    /**
     * Incrementally mirrors bytes from a container transcript (`.claude/projects/...` or
     * `.codex/sessions/...`) into a host-private mirror file so existing history workers run
     * strictly on the host mirror at O(new bytes) cost (Server v2 §8.3).
     * Starts a fresh mirror file on truncation or inode replacement and caps total mirror size.
     */
    readonly syncMirror: (input: {
      readonly threadId: ThreadId;
      readonly homeRelativePath: string;
    }) => Effect.Effect<SyncedTranscriptMirror, ContainerFiles.ContainerFileError>;
    /** Removes all transcript mirrors for a deleted thread. */
    readonly removeThreadMirrors: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerTranscripts") {}

const make = Effect.gen(function* () {
  const files = yield* ContainerFiles.ContainerFiles;
  const paths = yield* ContainerPaths.ContainerPaths;
  const cursors = new Map<string, TranscriptMirrorCursor>();

  const cursorKey = (threadId: ThreadId, homeRelativePath: string): string =>
    `${threadId}\0${homeRelativePath}`;

  const mirrorFileFor = (
    threadId: ThreadId,
    homeRelativePath: string,
    generation: number,
  ): string => {
    const dir = ContainerPaths.transcriptMirrorsDirFor(paths.stateDir, threadId);
    const keyHash = NodeCrypto.createHash("sha256")
      .update(homeRelativePath, "utf8")
      .digest("hex")
      .slice(0, 16);
    return NodePath.join(dir, `${keyHash}-g${generation}.jsonl`);
  };

  const syncMirror = Effect.fn("ContainerTranscripts.syncMirror")(function* (input: {
    readonly threadId: ThreadId;
    readonly homeRelativePath: string;
  }) {
    const key = cursorKey(input.threadId, input.homeRelativePath);
    let cursor: TranscriptMirrorCursor = cursors.get(key) ?? {
      ino: null,
      offset: 0,
      generation: 1,
    };

    const dir = ContainerPaths.transcriptMirrorsDirFor(paths.stateDir, input.threadId);
    yield* Effect.tryPromise({
      try: () => NodeFSP.mkdir(dir, { recursive: true, mode: 0o700 }),
      catch: (cause) =>
        new ContainerFiles.ContainerFileError({
          code: "fs_error",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });

    let totalAppended = 0;
    let resetReason: "truncated" | "replaced" | null = null;
    let mirrorFilePath = mirrorFileFor(input.threadId, input.homeRelativePath, cursor.generation);

    while (true) {
      const ev = yield* files.transcripts.tailOneShot({
        threadId: input.threadId,
        homeRelativePath: input.homeRelativePath,
        offset: cursor.offset,
        expectedIno: cursor.ino ?? undefined,
        maxBytes: SYNC_CHUNK_BYTES,
      });

      if (ev.event === "reset") {
        resetReason = ev.reason === "replaced" ? "replaced" : "truncated";
        const previousFile = mirrorFilePath;
        cursor = {
          ino: ev.ino ?? null,
          offset: 0,
          generation: cursor.generation + 1,
        };
        mirrorFilePath = mirrorFileFor(input.threadId, input.homeRelativePath, cursor.generation);
        yield* Effect.promise(() => NodeFSP.rm(previousFile, { force: true }).catch(() => {}));
      }

      const chunkBytes =
        ev.data_base64 && ev.data_base64.length > 0
          ? Buffer.from(ev.data_base64, "base64")
          : Buffer.alloc(0);

      if (chunkBytes.length > 0) {
        if (cursor.offset + chunkBytes.length > MAX_TRANSCRIPT_MIRROR_BYTES) {
          const allowed = Math.max(0, MAX_TRANSCRIPT_MIRROR_BYTES - cursor.offset);
          if (allowed > 0) {
            const slice = chunkBytes.subarray(0, allowed);
            yield* Effect.tryPromise({
              try: () => NodeFSP.appendFile(mirrorFilePath, slice, { mode: 0o600 }),
              catch: (cause) =>
                new ContainerFiles.ContainerFileError({
                  code: "fs_error",
                  detail: cause instanceof Error ? cause.message : String(cause),
                }),
            });
            totalAppended += slice.length;
            cursor = {
              ...cursor,
              ino: ev.ino ?? cursor.ino,
              offset: cursor.offset + slice.length,
            };
          }
          break;
        }

        yield* Effect.tryPromise({
          try: () => NodeFSP.appendFile(mirrorFilePath, chunkBytes, { mode: 0o600 }),
          catch: (cause) =>
            new ContainerFiles.ContainerFileError({
              code: "fs_error",
              detail: cause instanceof Error ? cause.message : String(cause),
            }),
        });
        totalAppended += chunkBytes.length;
      }

      cursor = {
        ...cursor,
        ino: ev.ino ?? cursor.ino,
        offset: ev.next_offset ?? cursor.offset + chunkBytes.length,
      };

      if (ev.eof === true || chunkBytes.length === 0) break;
    }

    cursors.set(key, cursor);
    return {
      mirrorFilePath,
      bytesAppended: totalAppended,
      resetReason,
      cursor,
    } satisfies SyncedTranscriptMirror;
  });

  const removeThreadMirrors = Effect.fn("ContainerTranscripts.removeThreadMirrors")(function* (
    threadId: ThreadId,
  ) {
    for (const key of cursors.keys()) {
      if (key.startsWith(`${threadId}\0`)) cursors.delete(key);
    }
    const dir = ContainerPaths.transcriptMirrorsDirFor(paths.stateDir, threadId);
    yield* Effect.promise(() => NodeFSP.rm(dir, { recursive: true, force: true }).catch(() => {}));
  });

  return ContainerTranscripts.of({
    syncMirror,
    removeThreadMirrors,
  });
});

export const layer = Layer.effect(ContainerTranscripts, make);

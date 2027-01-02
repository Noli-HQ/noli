// oxlint-disable effecttsgo/node-builtin-import -- streams binary packfile frames over broker control sockets with backpressure and generates unique seed container suffixes.
import * as NodeCrypto from "node:crypto";
import type * as NodeNet from "node:net";

import { ThreadId, type ProjectId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerVolumeInit from "./ContainerVolumeInit.ts";

/** Default maximum Git pack size streamed during a single Inside Docker workspace seed (512 MiB). */
export const DEFAULT_WORKSPACE_SEED_MAX_PACK_BYTES = 512 * 1024 * 1024;
/** Default maximum wall-clock duration for a single Inside Docker workspace seed (5 minutes). */
export const DEFAULT_WORKSPACE_SEED_TIMEOUT_MS = 5 * 60_000;
/** Bounded concurrent seed operations so large repo seeds do not starve the host. */
export const MAX_CONCURRENT_WORKSPACE_SEEDS = 2;

const STDERR_CAPTURE_MAX_BYTES = 64 * 1024;
const PACK_FRAME_CHUNK_BYTES = 64 * 1024;
const SHA1_PATTERN = /^[0-9a-f]{40}$/u;
const SHA256_PATTERN = /^[0-9a-f]{64}$/u;
const EMPTY_TREE_SHA1 = "4b825dc642cb6eb9a060e54bf8d69288fbee4904";
const EMPTY_TREE_SHA256 = "6ef19b41225c5369f1c104d45d8d85efa9b057b53b14b4b9b939dd74decc5321";

/** Hardened Host Git flags neutralizing hooks, fsmonitor, external protocols, and submodules. */
export const HARDENED_HOST_SEED_GIT_ARGS: ReadonlyArray<string> = [
  "-c",
  "core.hooksPath=/dev/null",
  "-c",
  "hook.reference-transaction.enabled=false",
  "-c",
  "core.fsmonitor=false",
  "-c",
  "core.pager=cat",
  "-c",
  "core.attributesFile=/dev/null",
  "-c",
  "protocol.ext.allow=never",
  "-c",
  "submodule.recurse=false",
];

const HARDENED_CONTAINER_SEED_GIT_ARGS: ReadonlyArray<string> = [
  ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
  "-c",
  "safe.directory=/noli/gitdir",
  "-c",
  "hook.reference-transaction.enabled=false",
];

export const HARDENED_HOST_SEED_GIT_ENV: Readonly<Record<string, string>> = {
  GIT_CONFIG_NOSYSTEM: "1",
  GIT_CONFIG_GLOBAL: "/dev/null",
  GIT_ATTR_NOSYSTEM: "1",
  GIT_TERMINAL_PROMPT: "0",
  GIT_LFS_SKIP_SMUDGE: "1",
};

export interface WorkspaceSeedBudget {
  readonly maxPackBytes?: number | undefined;
  readonly timeoutMs?: number | undefined;
}

export interface SeedVolumeWorkspaceInput {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly projectRootPath: string;
  /** Requested base ref or commit SHA when initializing a brand-new volume workspace. */
  readonly baseRef?: string | null | undefined;
  /** Immutable base commit already recorded on the thread row, if any. */
  readonly existingBaseCommit?: string | null | undefined;
  readonly threadBranch?: string | null | undefined;
  readonly expectedEngineId?: ContainerRuntime.ExpectedContainerEngine;
  readonly sanitizedRemotes?:
    | ReadonlyArray<ContainerVolumeInit.SanitizedContainerRemote>
    | undefined;
  readonly budget?: WorkspaceSeedBudget | undefined;
}

export interface SeededVolumeWorkspace {
  readonly engineId: string;
  readonly workspaceVolume: string;
  readonly gitdirVolume: string;
  readonly baseRef: string;
  readonly baseCommit: string;
  readonly threadBranch: string | null;
  readonly hostGitPointerFile: string;
  readonly workspaceSeededAt: string;
  /** True when an already-seeded volume was verified and reused without reseeding. */
  readonly reusedExisting: boolean;
}

/**
 * Self-contained `/noli/gitdir/config` for Fast Mode (`workspace_mode = 'volume'`).
 * Deliberately writes NO `objects/info/alternates` and points `core.worktree` at `/workspace`.
 */
export function buildVolumeGitConfig(
  remotes: ReadonlyArray<ContainerVolumeInit.SanitizedContainerRemote>,
  objectFormat: "sha1" | "sha256" = "sha1",
): string {
  const safeRemotes = remotes.filter((r) => /^[A-Za-z0-9._-]+$/.test(r.name));
  const lines: Array<string> = [
    "[core]",
    `\trepositoryformatversion = ${objectFormat === "sha256" ? "1" : "0"}`,
    "\tfilemode = true",
    "\tbare = false",
    "\tworktree = /workspace",
    "\tcheckStat = minimal",
    "\ttrustctime = false",
    "\tfsmonitor = false",
    "\tautocrlf = false",
    "\tsafecrlf = false",
    ...(objectFormat === "sha256" ? ["[extensions]", "\tobjectformat = sha256"] : []),
    "[safe]",
    "\tdirectory = /workspace",
    "\tdirectory = /noli/gitdir",
  ];
  for (const remote of safeRemotes) {
    lines.push(
      `[remote "${remote.name}"]`,
      `\turl = ${remote.fetchUrl}`,
      `\tfetch = +refs/heads/*:refs/remotes/${remote.name}/*`,
    );
  }
  lines.push("");
  return lines.join("\n");
}

/**
 * Plan §6.2: an interrupted initial seed may be recreated ONLY when durable state proves no work
 * container ever received admission. An uncertain or previously exposed volume must be preserved.
 */
export function canRecreateInterruptedSeed(
  record: ContainerRecord | null,
  meta: ContainerStore.ContainerRuntimeMeta | null,
): boolean {
  if (record === null) return true;
  if (meta?.workspaceSeededAt !== null && meta?.workspaceSeededAt !== undefined) return false;
  if (record.containerId !== null) return false;
  // Cleanly retention-purged archived threads cleared all volume columns and have no volume to lose.
  if (
    record.actualState === "absent" &&
    record.gitdirVolume === null &&
    (meta?.workspaceVolume ?? null) === null
  ) {
    return true;
  }
  if (meta?.workContainerAdmitted === true) return false;
  if (
    record.actualState === "running" ||
    record.actualState === "stopped" ||
    record.actualState === "needs_rebuild" ||
    record.actualState === "delete_pending_import" ||
    record.actualState === "deleted"
  ) {
    return false;
  }
  return true;
}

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

const formatMiB = (bytes: number): string =>
  `${Math.max(1, Math.round(bytes / (1024 * 1024)))} MiB`;

/**
 * Streams a Host `git pack-objects --revs --stdout` stream directly into a container-side
 * `git index-pack --strict --stdin` socket running as non-root `harness_user`, enforcing both
 * byte-count and wall-clock budgets and killing both sides immediately on breach.
 */
export const streamPackToContainerIndexPack = Effect.fn(
  "ContainerWorkspaceSeed.streamPackToContainerIndexPack",
)(function* (input: {
  readonly spawner: ChildProcessSpawner.ChildProcessSpawner["Service"];
  readonly projectRootPath: string;
  readonly baseCommit: string;
  readonly socket: NodeNet.Socket;
  readonly maxPackBytes: number;
  readonly timeoutMs: number;
}): Effect.fn.Return<{ readonly bytesTransferred: number }, ContainerOperationError> {
  const { socket, maxPackBytes, timeoutMs } = input;

  // Listen for index-pack stdout/stderr/exit concurrently while streaming pack frames into stdin.
  // Use an interruptible Deferred so timeout interruption never deadlocks waiting for remote exit.
  const decoder = new ContainerBroker.ExecFrameDecoder();
  const remoteStderr: Array<Buffer> = [];
  let remoteStderrBytes = 0;
  let remoteExitCode: number | null = null;
  let remoteError: string | null = null;
  const remoteDone = yield* Deferred.make<void>();

  const settleRemote = (error?: string) => {
    if (error !== undefined && remoteError === null) remoteError = error;
    Deferred.doneUnsafe(remoteDone, Exit.void);
  };

  const onSocketData = (chunk: Buffer) => {
    let frames: ReadonlyArray<ContainerBroker.DecodedExecFrame>;
    try {
      frames = decoder.push(chunk);
    } catch (err) {
      settleRemote(err instanceof Error ? err.message : String(err));
      return;
    }
    for (const frame of frames) {
      if (frame.kind === ContainerBroker.EXEC_FRAME_STDERR) {
        if (remoteStderrBytes < STDERR_CAPTURE_MAX_BYTES) {
          const slice = frame.payload.subarray(0, STDERR_CAPTURE_MAX_BYTES - remoteStderrBytes);
          remoteStderr.push(slice);
          remoteStderrBytes += slice.length;
        }
      } else if (frame.kind === ContainerBroker.EXEC_FRAME_EXIT) {
        remoteExitCode = frame.payload.length >= 4 ? frame.payload.readUInt32BE(0) : 1;
        settleRemote();
        return;
      }
    }
  };
  const onSocketError = (err: Error) => settleRemote(err.message);
  const onSocketClose = () => {
    if (remoteExitCode === null) {
      settleRemote("container index-pack stream closed before exit frame");
    }
  };

  socket.on("data", onSocketData);
  socket.on("error", onSocketError);
  socket.on("close", onSocketClose);
  socket.resume();

  const writeFrame = (frame: Buffer): Effect.Effect<void, ContainerOperationError> =>
    Effect.callback<void, ContainerOperationError>((resume) => {
      if (socket.destroyed || !socket.writable) {
        resume(
          Effect.fail(
            new ContainerOperationError({
              operation: "seedWorkspace",
              detail: remoteError ?? "Container index-pack stream closed during pack transfer.",
            }),
          ),
        );
        return;
      }
      try {
        const ok = socket.write(frame);
        if (ok) {
          resume(Effect.void);
          return;
        }
        const onDrain = () => {
          cleanup();
          resume(Effect.void);
        };
        const onErr = (err: Error) => {
          cleanup();
          resume(
            Effect.fail(
              new ContainerOperationError({
                operation: "seedWorkspace",
                detail: err.message,
              }),
            ),
          );
        };
        const onEnd = () => {
          cleanup();
          resume(
            Effect.fail(
              new ContainerOperationError({
                operation: "seedWorkspace",
                detail: "Container index-pack stream closed before completing pack transfer.",
              }),
            ),
          );
        };
        const cleanup = () => {
          socket.off("drain", onDrain);
          socket.off("error", onErr);
          socket.off("close", onEnd);
        };
        socket.once("drain", onDrain);
        socket.once("error", onErr);
        socket.once("close", onEnd);
        return Effect.sync(cleanup);
      } catch (err) {
        resume(
          Effect.fail(
            new ContainerOperationError({
              operation: "seedWorkspace",
              detail: err instanceof Error ? err.message : String(err),
            }),
          ),
        );
      }
    });

  const transfer = Effect.scoped(
    Effect.gen(function* () {
      const command = ChildProcess.make(
        "git",
        [
          "-C",
          input.projectRootPath,
          ...HARDENED_HOST_SEED_GIT_ARGS,
          "pack-objects",
          "--revs",
          "--stdout",
          "--quiet",
        ],
        {
          cwd: input.projectRootPath,
          extendEnv: true,
          env: HARDENED_HOST_SEED_GIT_ENV,
          stdin: {
            stream: Stream.encodeText(Stream.make(`${input.baseCommit}\n`)),
            endOnDone: true,
          },
          stdout: "pipe",
          stderr: "pipe",
        },
      );
      const handle = yield* input.spawner.spawn(command).pipe(
        Effect.mapError(
          (cause) =>
            new ContainerOperationError({
              operation: "seedWorkspace",
              detail: `Failed to start Host git pack-objects: ${cause.message}`,
            }),
        ),
      );

      let totalBytes = 0;
      const pumpStdout = Stream.runForEach(handle.stdout, (chunk) =>
        Effect.gen(function* () {
          if (chunk.length === 0) return;
          totalBytes += chunk.length;
          if (totalBytes > maxPackBytes) {
            return yield* new ContainerOperationError({
              operation: "seedWorkspace",
              detail: `Repository base snapshot exceeded the ${formatMiB(maxPackBytes)} Inside Docker seed size limit. Retry with a higher limit or switch workspace storage to Shared with this Mac.`,
            });
          }
          const buf = Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
          for (let offset = 0; offset < buf.length; offset += PACK_FRAME_CHUNK_BYTES) {
            const slice = buf.subarray(
              offset,
              Math.min(buf.length, offset + PACK_FRAME_CHUNK_BYTES),
            );
            yield* writeFrame(
              ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_STDIN, slice),
            );
          }
        }).pipe(
          Effect.mapError((err) =>
            err._tag === "ContainerOperationError"
              ? err
              : new ContainerOperationError({
                  operation: "seedWorkspace",
                  detail: String(err),
                }),
          ),
        ),
      ).pipe(
        Effect.mapError((err) =>
          err._tag === "ContainerOperationError"
            ? err
            : new ContainerOperationError({
                operation: "seedWorkspace",
                detail: `Host git pack-objects stream failed: ${err.message}`,
              }),
        ),
      );

      const [stderrText, exitCode] = yield* Effect.all(
        [
          collectBoundedText(handle.stderr, STDERR_CAPTURE_MAX_BYTES),
          handle.exitCode.pipe(
            Effect.mapError(
              (cause) =>
                new ContainerOperationError({
                  operation: "seedWorkspace",
                  detail: `Host git pack-objects failed: ${cause.message}`,
                }),
            ),
          ),
          pumpStdout,
        ],
        { concurrency: "unbounded" },
      );

      if (exitCode !== 0) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Host git pack-objects exited with status ${exitCode}: ${stderrText.trim()}`,
        });
      }
      if (totalBytes === 0) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: "Host git pack-objects produced an empty pack for the approved base commit.",
        });
      }

      yield* writeFrame(ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EOF));
      yield* Deferred.await(remoteDone);

      const indexPackErr = Buffer.concat(remoteStderr, remoteStderrBytes).toString("utf8").trim();
      if (remoteError !== null) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Container git index-pack failed: ${remoteError}${indexPackErr ? ` (${indexPackErr})` : ""}`,
        });
      }
      if (remoteExitCode !== 0) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Container git index-pack --strict exited with status ${String(remoteExitCode)}${indexPackErr ? `: ${indexPackErr}` : ""}`,
        });
      }

      return { bytesTransferred: totalBytes };
    }),
  ).pipe(
    Effect.timeoutOrElse({
      duration: Duration.millis(timeoutMs),
      orElse: () =>
        Effect.fail(
          new ContainerOperationError({
            operation: "seedWorkspace",
            detail: `Inside Docker workspace seed timed out after ${Math.max(1, Math.round(timeoutMs / 1000))}s. Try again or switch workspace storage to Shared with this Mac.`,
          }),
        ),
    }),
    Effect.ensuring(
      Effect.sync(() => {
        socket.off("data", onSocketData);
        socket.off("error", onSocketError);
        socket.off("close", onSocketClose);
        if (!socket.destroyed) {
          try {
            socket.write(
              ContainerBroker.encodeExecFrame(
                ContainerBroker.EXEC_FRAME_SIGNAL,
                Buffer.from("TERM", "utf8"),
              ),
            );
          } catch {
            // Ignore teardown write errors.
          }
          socket.destroy();
        }
      }),
    ),
  );

  return yield* transfer;
});

export class ContainerWorkspaceSeed extends Context.Service<
  ContainerWorkspaceSeed,
  {
    /**
     * Crash-safe non-root seeding for `workspace_mode = 'volume'` threads (Plan §6.2 & Addendum §3).
     * Never reseeds an already-seeded volume; pins `refs/noli/bases/<slug>`, streams only objects
     * reachable from the approved base into container-side `git index-pack --strict` running as
     * `harness_user`, checks out `/workspace`, verifies integrity, and commits `workspace_seeded_at`.
     */
    readonly seedWorkspace: (
      input: SeedVolumeWorkspaceInput,
    ) => Effect.Effect<
      SeededVolumeWorkspace,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
  }
>()("noli/containers/ContainerWorkspaceSeed") {}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const seedConcurrency = yield* Semaphore.make(MAX_CONCURRENT_WORKSPACE_SEEDS);

  const runHostGitChecked = Effect.fnUntraced(function* (
    operation: string,
    projectRootPath: string,
    args: ReadonlyArray<string>,
    timeout: Duration.Input = Duration.seconds(30),
  ) {
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner
          .spawn(
            ChildProcess.make(
              "git",
              ["-C", projectRootPath, ...HARDENED_HOST_SEED_GIT_ARGS, ...args],
              {
                cwd: projectRootPath,
                extendEnv: true,
                env: HARDENED_HOST_SEED_GIT_ENV,
                stdin: "ignore",
                stdout: "pipe",
                stderr: "pipe",
              },
            ),
          )
          .pipe(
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
            collectBoundedText(handle.stdout, STDERR_CAPTURE_MAX_BYTES),
            collectBoundedText(handle.stderr, STDERR_CAPTURE_MAX_BYTES),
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
              detail: `Host git ${operation} timed out.`,
            }),
          ),
      }),
    );
  });

  const runHarnessSeedCommand = Effect.fnUntraced(function* (input: {
    readonly execThreadId: ThreadId;
    readonly harnessUser: string;
    readonly workingDir: string;
    readonly cmd: ReadonlyArray<string>;
    readonly env?: ReadonlyArray<string> | undefined;
    readonly stdin?: string | Uint8Array | undefined;
    readonly timeoutMs: number;
    readonly operation: string;
  }) {
    const socket = yield* broker.openExecStream({
      threadId: input.execThreadId,
      user: input.harnessUser,
      workingDir: input.workingDir,
      env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, ...(input.env ?? [])],
      cmd: input.cmd,
    });
    const res = yield* ContainerInspector.runFramedExecOnSocket({
      socket,
      stdin: input.stdin,
      timeoutMs: input.timeoutMs,
    });
    if (res.exitCode !== 0) {
      return yield* new ContainerOperationError({
        operation: input.operation,
        detail: `${input.operation} exited with status ${res.exitCode}: ${(res.stderr || res.stdout).trim()}`,
      });
    }
    return res.stdout;
  });

  const seedWorkspace = Effect.fn("ContainerWorkspaceSeed.seedWorkspace")(function* (
    input: SeedVolumeWorkspaceInput,
  ): Effect.fn.Return<
    SeededVolumeWorkspace,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    const existingRecord = yield* store.get(input.threadId);
    const existingMeta = yield* store.getRuntimeMeta(input.threadId);

    const workspaceVolume =
      existingMeta?.workspaceVolume ?? ContainerRuntime.workspaceVolumeName(input.threadId);
    const gitdirVolume =
      existingRecord?.gitdirVolume ?? ContainerRuntime.gitdirVolumeName(input.threadId);
    const baseRef = ContainerGit.hostBaseKeepRef(input.threadId);
    const expectedEngine = ContainerRuntime.normalizeExpectedEngineIdentity(input.expectedEngineId);

    // 1. Never reseed an existing ready workspace (Plan §6.2).
    if (
      existingRecord !== null &&
      existingMeta?.workspaceSeededAt !== null &&
      existingMeta?.workspaceSeededAt !== undefined &&
      existingRecord.baseCommit !== null
    ) {
      if (existingRecord.engineId === null || existingRecord.engineId.trim().length === 0) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Seeded Inside Docker workspace for thread ${input.threadId} is missing its owning engine identity.`,
        });
      }
      if (expectedEngine !== null && expectedEngine.engineId !== existingRecord.engineId) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Requested container engine (${expectedEngine.engineId}) does not match owning engine (${existingRecord.engineId}) for seeded thread ${input.threadId}.`,
        });
      }
      const verifyFn = runtime.verifyVolumesExist;
      if (verifyFn === undefined) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: "Container runtime cannot verify existing seeded volume presence.",
        });
      }
      const existence = yield* verifyFn([workspaceVolume, gitdirVolume], existingRecord.engineId);
      if (existence.missing.length > 0) {
        return yield* new ContainerOperationError({
          operation: "seedWorkspace",
          detail: `Required volume(s) missing for seeded Inside Docker workspace: ${existence.missing.join(", ")}.`,
        });
      }
      const hostGitPointerFile = yield* git.ensureGitPointerFile(input.threadId);
      return {
        engineId: existingRecord.engineId,
        workspaceVolume,
        gitdirVolume,
        baseRef,
        baseCommit: existingRecord.baseCommit,
        threadBranch: existingMeta.threadBranch,
        hostGitPointerFile,
        workspaceSeededAt: existingMeta.workspaceSeededAt,
        reusedExisting: true,
      };
    }

    // 2. Refuse to overwrite any uncertain or previously exposed volume (Plan §6.2).
    if (!canRecreateInterruptedSeed(existingRecord, existingMeta)) {
      return yield* new ContainerOperationError({
        operation: "seedWorkspace",
        detail: `Volume workspace for thread ${input.threadId} was previously exposed and cannot be reseeded automatically. Inspect or rebuild its existing volumes.`,
      });
    }

    const createSeedHelper = runtime.createAndStartSeedContainer;
    if (createSeedHelper === undefined) {
      return yield* new ContainerOperationError({
        operation: "seedWorkspace",
        detail: "Container runtime does not support Inside Docker volume seeding.",
      });
    }

    const maxPackBytes = input.budget?.maxPackBytes ?? DEFAULT_WORKSPACE_SEED_MAX_PACK_BYTES;
    const timeoutMs = input.budget?.timeoutMs ?? DEFAULT_WORKSPACE_SEED_TIMEOUT_MS;
    const requestedBranch = input.threadBranch ?? existingMeta?.threadBranch ?? null;
    const validBranch =
      requestedBranch !== null && ContainerVolumeInit.isValidSeedBranchName(requestedBranch)
        ? requestedBranch.trim()
        : null;

    return yield* seedConcurrency.withPermits(1)(
      Effect.gen(function* () {
        const deadlineMs = (yield* Clock.currentTimeMillis) + timeoutMs;
        const remainingTimeoutMs = (
          capMs?: number,
        ): Effect.Effect<number, ContainerOperationError> =>
          Effect.flatMap(Clock.currentTimeMillis, (nowMs) => {
            const remaining = deadlineMs - nowMs;
            if (remaining <= 0) {
              return Effect.fail(
                new ContainerOperationError({
                  operation: "seedWorkspace",
                  detail: `Inside Docker workspace seed timed out after ${Math.max(1, Math.round(timeoutMs / 1000))}s. Try again or switch workspace storage to Shared with host.`,
                }),
              );
            }
            return Effect.succeed(capMs === undefined ? remaining : Math.min(capMs, remaining));
          });

        // 3. Detect Host repo object format and verify immutable base commit (hooks/ext disabled).
        const detectedFormatRaw = yield* runHostGitChecked(
          "detectObjectFormat",
          input.projectRootPath,
          ["rev-parse", "--show-object-format"],
          Duration.millis(yield* remainingTimeoutMs(30_000)),
        );
        const objectFormat: "sha1" | "sha256" = detectedFormatRaw === "sha256" ? "sha256" : "sha1";
        if (detectedFormatRaw !== "sha1" && detectedFormatRaw !== "sha256") {
          return yield* new ContainerOperationError({
            operation: "detectObjectFormat",
            detail: `Unsupported Host Git object format "${detectedFormatRaw}" in ${input.projectRootPath}.`,
          });
        }
        const shaPattern = objectFormat === "sha256" ? SHA256_PATTERN : SHA1_PATTERN;
        const emptyTreeOid = objectFormat === "sha256" ? EMPTY_TREE_SHA256 : EMPTY_TREE_SHA1;

        const candidateBase =
          existingRecord?.baseCommit ??
          input.existingBaseCommit ??
          (input.baseRef !== undefined && input.baseRef !== null && input.baseRef.trim().length > 0
            ? input.baseRef.trim()
            : "HEAD");
        const baseCommit = yield* runHostGitChecked(
          "resolveBaseCommit",
          input.projectRootPath,
          ["rev-parse", "--verify", "--end-of-options", `${candidateBase}^{commit}`],
          Duration.millis(yield* remainingTimeoutMs(30_000)),
        );
        if (!shaPattern.test(baseCommit)) {
          return yield* new ContainerOperationError({
            operation: "resolveBaseCommit",
            detail: `Could not resolve a valid ${objectFormat} base commit from "${candidateBase}" in ${input.projectRootPath}.`,
          });
        }

        // 4. Pin refs/noli/bases/<threadSlug> to the approved base commit before external resource creation.
        yield* runHostGitChecked(
          "pinBaseRef",
          input.projectRootPath,
          ["update-ref", baseRef, baseCommit],
          Duration.millis(yield* remainingTimeoutMs(30_000)),
        );

        // 5. Connect engine (preferring recorded engineId and rejecting mismatch) and persist metadata BEFORE creation.
        if (
          existingRecord?.engineId !== null &&
          existingRecord?.engineId !== undefined &&
          expectedEngine !== null &&
          expectedEngine.engineId !== existingRecord.engineId
        ) {
          return yield* new ContainerOperationError({
            operation: "seedWorkspace",
            detail: `Requested container engine (${expectedEngine.engineId}) does not match recorded engine (${existingRecord.engineId}) for thread ${input.threadId}.`,
          });
        }
        const connected = yield* runtime.connectEngine(
          existingRecord?.engineId ?? input.expectedEngineId,
        );
        const engineId = connected.connection.info.id;
        const nowPre = DateTime.formatIso(yield* DateTime.now);
        const recreateInterrupted =
          existingRecord !== null &&
          existingMeta?.workspaceSeededAt === null &&
          (existingMeta.workspaceVolume !== null || existingRecord.engineId !== null);

        yield* store.updateState(input.threadId, {
          engineId,
          projectRootPath: input.projectRootPath,
          worktreePath: null,
          workspaceVolume,
          gitdirVolume,
          homeVolume: existingRecord?.homeVolume ?? ContainerRuntime.homeVolumeName(input.threadId),
          baseRef,
          baseCommit,
          threadBranch: validBranch,
          actualState: "creating",
          lastError: null,
          updatedAt: nowPre,
        });

        const hostGitPointerFile = yield* git.ensureGitPointerFile(input.threadId);
        const remotes =
          input.sanitizedRemotes ??
          (yield* git.readHostRemotes(input.projectRootPath).pipe(
            Effect.map((list) =>
              list.map((r) => ({ name: r.name, fetchUrl: r.sanitizedHttpsUrl })),
            ),
            Effect.orElseSucceed(() => []),
          ));

        const rand = NodeCrypto.randomBytes(4).toString("hex");
        const seedExecThreadId = ThreadId.make(`${input.threadId}:ws-seed:${rand}`);
        const containerNameOverride = `${ContainerRuntime.workspaceSeedContainerName(input.threadId)}-${rand}`;

        // 6-12. Acquire isolated, network-disabled pinned-image seed helper with interrupt-safe teardown,
        // executing ALL Git work strictly as non-root `harnessUser`.
        yield* Effect.acquireUseRelease(
          createSeedHelper({
            threadId: input.threadId,
            projectId: input.projectId,
            workspaceVolume,
            gitdirVolume,
            expectedEngineId: engineId,
            recreateVolumes: recreateInterrupted,
            containerNameOverride,
          }),
          (helper) =>
            Effect.gen(function* () {
              yield* broker.ensureRunning(helper.dockerEndpoint);
              const attached = yield* broker.attach({
                dockerEndpoint: helper.dockerEndpoint,
                threadId: seedExecThreadId,
                containerId: helper.containerId,
                generation: existingRecord?.generation ?? 1,
                bridgeUser: helper.identity.bridgeUser,
                harnessUser: helper.identity.harnessUser,
                allowedHosts: [],
                gatewayHosts: [],
              });
              if (!attached.ok) {
                return yield* new ContainerOperationError({
                  operation: "seedWorkspace",
                  detail: attached.error ?? "Failed to attach bridge to workspace seed container.",
                });
              }

              const harnessUser = helper.identity.harnessUser;
              const gitConfigBody = buildVolumeGitConfig(remotes, objectFormat);

              // Step 8: Initialize private /noli/gitdir as non-root harness_user (no alternates!).
              yield* runHarnessSeedCommand({
                execThreadId: seedExecThreadId,
                harnessUser,
                workingDir: "/tmp",
                cmd: [
                  "/bin/sh",
                  "-c",
                  [
                    "set -eu",
                    `git -c core.hooksPath=/dev/null -c hook.reference-transaction.enabled=false -c core.fsmonitor=false init --bare --object-format=${objectFormat} /noli/gitdir >/dev/null`,
                    "rm -f /noli/gitdir/objects/info/alternates",
                    "cat > /noli/gitdir/config",
                  ].join("\n"),
                ],
                stdin: gitConfigBody,
                timeoutMs: yield* remainingTimeoutMs(30_000),
                operation: "initVolumeGitdir",
              });

              // Step 9: Stream ONLY objects reachable from approved baseCommit into index-pack --strict as harness_user.
              const indexPackTimeoutMs = yield* remainingTimeoutMs();
              const indexPackSocket = yield* broker.openExecStream({
                threadId: seedExecThreadId,
                user: harnessUser,
                workingDir: "/noli/gitdir",
                env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_DIR=/noli/gitdir"],
                cmd: [
                  "git",
                  ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                  "--git-dir=/noli/gitdir",
                  "index-pack",
                  "--strict",
                  "--stdin",
                ],
              });
              yield* streamPackToContainerIndexPack({
                spawner,
                projectRootPath: input.projectRootPath,
                baseCommit,
                socket: indexPackSocket,
                maxPackBytes,
                timeoutMs: indexPackTimeoutMs,
              });

              // Step 10: Create private branch/HEAD and checkout pinned tree into /workspace as harness_user.
              if (validBranch !== null) {
                const branchRef = `refs/heads/${validBranch}`;
                yield* runHarnessSeedCommand({
                  execThreadId: seedExecThreadId,
                  harnessUser,
                  workingDir: "/workspace",
                  cmd: [
                    "git",
                    ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                    "--git-dir=/noli/gitdir",
                    "update-ref",
                    branchRef,
                    baseCommit,
                  ],
                  timeoutMs: yield* remainingTimeoutMs(30_000),
                  operation: "createSeedBranch",
                });
                yield* runHarnessSeedCommand({
                  execThreadId: seedExecThreadId,
                  harnessUser,
                  workingDir: "/workspace",
                  cmd: [
                    "git",
                    ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                    "--git-dir=/noli/gitdir",
                    "symbolic-ref",
                    "HEAD",
                    branchRef,
                  ],
                  timeoutMs: yield* remainingTimeoutMs(30_000),
                  operation: "setSeedHead",
                });
              } else {
                yield* runHarnessSeedCommand({
                  execThreadId: seedExecThreadId,
                  harnessUser,
                  workingDir: "/workspace",
                  cmd: [
                    "git",
                    ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                    "--git-dir=/noli/gitdir",
                    "update-ref",
                    "--no-deref",
                    "HEAD",
                    baseCommit,
                  ],
                  timeoutMs: yield* remainingTimeoutMs(30_000),
                  operation: "setDetachedSeedHead",
                });
              }

              yield* runHarnessSeedCommand({
                execThreadId: seedExecThreadId,
                harnessUser,
                workingDir: "/workspace",
                env: ["GIT_LFS_SKIP_SMUDGE=1"],
                cmd: [
                  "git",
                  ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                  "-c",
                  "core.attributesFile=/dev/null",
                  "-c",
                  `attr.tree=${emptyTreeOid}`,
                  "-c",
                  "core.autocrlf=false",
                  "-c",
                  "core.safecrlf=false",
                  "-c",
                  "submodule.recurse=false",
                  "--git-dir=/noli/gitdir",
                  "--work-tree=/workspace",
                  "read-tree",
                  "--reset",
                  "-u",
                  "HEAD",
                ],
                timeoutMs: yield* remainingTimeoutMs(),
                operation: "checkoutSeedTree",
              });

              // Step 12: Verify base commit, self-contained object store, ownership, and clean checkout as harness_user.
              const verifiedHead = (yield* runHarnessSeedCommand({
                execThreadId: seedExecThreadId,
                harnessUser,
                workingDir: "/workspace",
                cmd: [
                  "git",
                  ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                  "--git-dir=/noli/gitdir",
                  "rev-parse",
                  "--verify",
                  "HEAD^{commit}",
                ],
                timeoutMs: yield* remainingTimeoutMs(30_000),
                operation: "verifySeedHead",
              })).trim();
              if (verifiedHead !== baseCommit) {
                return yield* new ContainerOperationError({
                  operation: "verifySeedHead",
                  detail: `Seeded workspace HEAD (${verifiedHead}) did not match approved base commit (${baseCommit}).`,
                });
              }

              const statusOut = yield* runHarnessSeedCommand({
                execThreadId: seedExecThreadId,
                harnessUser,
                workingDir: "/workspace",
                cmd: [
                  "git",
                  ...HARDENED_CONTAINER_SEED_GIT_ARGS,
                  "-c",
                  "core.attributesFile=/dev/null",
                  "-c",
                  `attr.tree=${emptyTreeOid}`,
                  "-c",
                  "core.autocrlf=false",
                  "-c",
                  "core.safecrlf=false",
                  "--git-dir=/noli/gitdir",
                  "--work-tree=/workspace",
                  "status",
                  "--porcelain=v1",
                  "-z",
                ],
                timeoutMs: yield* remainingTimeoutMs(30_000),
                operation: "verifySeedClean",
              });
              if (statusOut.length > 0) {
                return yield* new ContainerOperationError({
                  operation: "verifySeedClean",
                  detail: "Seeded workspace failed clean-tree verification after checkout.",
                });
              }

              yield* runHarnessSeedCommand({
                execThreadId: seedExecThreadId,
                harnessUser,
                workingDir: "/workspace",
                cmd: [
                  "/bin/sh",
                  "-c",
                  [
                    "set -eu",
                    "if [ -e /noli/gitdir/objects/info/alternates ] || [ -L /noli/gitdir/objects/info/alternates ]; then exit 2; fi",
                    "if [ -L /workspace/.git ] || [ -d /workspace/.git ]; then rm -rf -- /workspace/.git; fi",
                    ": > /workspace/.git",
                  ].join("\n"),
                ],
                timeoutMs: yield* remainingTimeoutMs(30_000),
                operation: "verifySeedTopology",
              });
            }),
          (helper) =>
            broker
              .detach(seedExecThreadId)
              .pipe(
                Effect.ignore,
                Effect.andThen(
                  runtime.stopContainer(helper.containerId, engineId).pipe(Effect.ignore),
                ),
                Effect.andThen(
                  runtime.removeContainer(helper.containerId, engineId).pipe(Effect.ignore),
                ),
              ),
        );

        // Step 13: Commit workspace_seeded_at and reset actualState when no work container exists yet.
        const seededAt = DateTime.formatIso(yield* DateTime.now);
        yield* store.updateState(input.threadId, {
          engineId,
          workspaceVolume,
          gitdirVolume,
          workspaceSeededAt: seededAt,
          gitdirSeededAt: seededAt,
          uncommittedFiles: 0,
          baseRef,
          baseCommit,
          threadBranch: validBranch,
          ...(existingRecord === null || existingRecord.containerId === null
            ? { actualState: "absent" as const }
            : {}),
          lastError: null,
          updatedAt: seededAt,
        });

        return {
          engineId,
          workspaceVolume,
          gitdirVolume,
          baseRef,
          baseCommit,
          threadBranch: validBranch,
          hostGitPointerFile,
          workspaceSeededAt: seededAt,
          reusedExisting: false,
        } satisfies SeededVolumeWorkspace;
      }),
    );
  });

  return ContainerWorkspaceSeed.of({ seedWorkspace });
});

export const layer = Layer.effect(ContainerWorkspaceSeed, make);

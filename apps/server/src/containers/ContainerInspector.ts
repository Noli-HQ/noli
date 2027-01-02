import type * as NodeNet from "node:net";

import { ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

const INSPECT_IDLE_TTL_MS = 60_000;
const INSPECT_CONCURRENCY_LIMIT = 6;
const DEFAULT_EXEC_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;

/** Centralized hardened Git `-c` flags neutralizing repository hooks, fsmonitor, and pager (ext-diff/textconv disabled per command). */
export const HARDENED_CONTAINER_GIT_CONFIG_ARGS: ReadonlyArray<string> = [
  "-c",
  "safe.directory=/workspace",
  "-c",
  "core.hooksPath=/dev/null",
  "-c",
  "core.fsmonitor=false",
  "-c",
  "core.untrackedCache=false",
  "-c",
  "core.pager=cat",
  "-c",
  "protocol.ext.allow=never",
  "-c",
  "diff.relative=false",
];

/** Centralized hardened Git env disabling system/global config and interactive prompts. */
export const HARDENED_CONTAINER_GIT_ENV: ReadonlyArray<string> = [
  "GIT_CONFIG_NOSYSTEM=1",
  "GIT_CONFIG_GLOBAL=/dev/null",
  "GIT_TERMINAL_PROMPT=0",
];

export type InspectClass = "C" | "W";
export type ContainerExecClass = "C" | "W" | "R";

export interface ContainerExecCommandInput {
  readonly threadId: ThreadId;
  readonly executionClass: ContainerExecClass;
  readonly cmd: ReadonlyArray<string>;
  readonly workingDir?: string | undefined;
  readonly env?: ReadonlyArray<string> | undefined;
  readonly stdin?: string | Uint8Array | undefined;
  readonly timeoutMs?: number | null | undefined;
  readonly maxOutputBytes?: number | undefined;
}

export interface ContainerExecCommandOutput {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
  readonly stdoutTruncated: boolean;
  readonly stderrTruncated: boolean;
}

interface PooledInspectContainer {
  readonly key: string;
  readonly threadId: ThreadId;
  readonly inspectClass: InspectClass;
  readonly brokerThreadId: ThreadId;
  readonly containerId: string;
  readonly engineId: string | null;
  readonly harnessUser: string;
  readonly semaphore: Semaphore.Semaphore;
  activeCount: number;
  idleFiber: Fiber.Fiber<void> | null;
  closed: boolean;
}

const poolKey = (threadId: ThreadId, inspectClass: InspectClass): string =>
  `${threadId}:${inspectClass}`;

/**
 * Runs a single framed `exec_stdio` command directly over a paused broker control socket,
 * collecting bounded stdout/stderr and returning the remote exit code without spawning a host
 * subprocess (Noli Rule #4).
 */
export const runFramedExecOnSocket = (input: {
  readonly socket: NodeNet.Socket;
  readonly stdin?: string | Uint8Array | undefined;
  readonly timeoutMs?: number | null | undefined;
  readonly maxOutputBytes?: number | undefined;
}): Effect.Effect<ContainerExecCommandOutput, ContainerOperationError> => {
  const execEffect = Effect.callback<ContainerExecCommandOutput, ContainerOperationError>(
    (resume) => {
      const { socket } = input;
      const maxBytes = input.maxOutputBytes ?? DEFAULT_MAX_OUTPUT_BYTES;
      const decoder = new ContainerBroker.ExecFrameDecoder();
      const stdoutChunks: Array<Buffer> = [];
      const stderrChunks: Array<Buffer> = [];
      let stdoutBytes = 0;
      let stderrBytes = 0;
      let stdoutTruncated = false;
      let stderrTruncated = false;
      let settled = false;

      const finish = (eff: Effect.Effect<ContainerExecCommandOutput, ContainerOperationError>) => {
        if (settled) return;
        settled = true;
        socket.off("data", onData);
        socket.off("error", onError);
        socket.off("close", onClose);
        socket.destroy();
        resume(eff);
      };

      const appendBounded = (
        target: Array<Buffer>,
        chunk: Buffer,
        currentTotal: number,
      ): { readonly nextTotal: number; readonly truncated: boolean } => {
        if (currentTotal >= maxBytes) {
          return { nextTotal: currentTotal, truncated: true };
        }
        const remaining = maxBytes - currentTotal;
        if (chunk.length > remaining) {
          target.push(chunk.subarray(0, remaining));
          return { nextTotal: maxBytes, truncated: true };
        }
        target.push(chunk);
        return { nextTotal: currentTotal + chunk.length, truncated: false };
      };

      const onData = (chunk: Buffer) => {
        let frames: ReadonlyArray<ContainerBroker.DecodedExecFrame>;
        try {
          frames = decoder.push(chunk);
        } catch (err) {
          finish(
            Effect.fail(
              new ContainerOperationError({
                operation: "exec_stdio",
                detail: err instanceof Error ? err.message : String(err),
              }),
            ),
          );
          return;
        }
        for (const frame of frames) {
          if (frame.kind === ContainerBroker.EXEC_FRAME_STDOUT) {
            const res = appendBounded(stdoutChunks, frame.payload, stdoutBytes);
            stdoutBytes = res.nextTotal;
            if (res.truncated) stdoutTruncated = true;
          } else if (frame.kind === ContainerBroker.EXEC_FRAME_STDERR) {
            const res = appendBounded(stderrChunks, frame.payload, stderrBytes);
            stderrBytes = res.nextTotal;
            if (res.truncated) stderrTruncated = true;
          } else if (frame.kind === ContainerBroker.EXEC_FRAME_EXIT) {
            const exitCode = frame.payload.length >= 4 ? frame.payload.readUInt32BE(0) : 1;
            finish(
              Effect.succeed({
                exitCode,
                stdout: Buffer.concat(stdoutChunks, stdoutBytes).toString("utf8"),
                stderr: Buffer.concat(stderrChunks, stderrBytes).toString("utf8"),
                stdoutTruncated,
                stderrTruncated,
              }),
            );
            return;
          }
        }
      };

      const onError = (err: Error) =>
        finish(
          Effect.fail(
            new ContainerOperationError({
              operation: "exec_stdio",
              detail: err.message,
            }),
          ),
        );

      const onClose = () =>
        finish(
          Effect.fail(
            new ContainerOperationError({
              operation: "exec_stdio",
              detail: "broker exec_stdio stream closed before exit frame",
            }),
          ),
        );

      socket.on("data", onData);
      socket.on("error", onError);
      socket.on("close", onClose);
      socket.resume();

      // Send optional stdin followed by EOF frame.
      try {
        if (input.stdin !== undefined) {
          const bytes =
            typeof input.stdin === "string"
              ? Buffer.from(input.stdin, "utf8")
              : Buffer.from(input.stdin.buffer, input.stdin.byteOffset, input.stdin.byteLength);
          const chunkSize = 64 * 1024;
          for (let offset = 0; offset < bytes.length; offset += chunkSize) {
            socket.write(
              ContainerBroker.encodeExecFrame(
                ContainerBroker.EXEC_FRAME_STDIN,
                bytes.subarray(offset, Math.min(bytes.length, offset + chunkSize)),
              ),
            );
          }
        }
        socket.write(ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EOF));
      } catch (err) {
        onError(err instanceof Error ? err : new Error(String(err)));
      }

      return Effect.sync(() => {
        settled = true;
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
      });
    },
  );

  if (input.timeoutMs === null) return execEffect;
  const limitMs = input.timeoutMs ?? DEFAULT_EXEC_TIMEOUT_MS;
  return Effect.gen(function* () {
    const result = yield* execEffect.pipe(Effect.timeoutOption(Duration.millis(limitMs)));
    if (Option.isNone(result)) {
      return yield* new ContainerOperationError({
        operation: "exec_stdio",
        detail: `in-container command timed out after ${limitMs}ms`,
      });
    }
    return result.value;
  });
};

export class ContainerInspector extends Context.Service<
  ContainerInspector,
  {
    /**
     * Executes a command in the appropriate execution class (Server v2 §6.1):
     * - Class C / W: reuses the thread's running container when already running; otherwise starts
     *   a read-only inspect container that closes after 60 idle seconds without starting the thread.
     * - Class R: ensures the thread container is running via `ContainerReconciler`.
     */
    readonly execCommand: (
      input: ContainerExecCommandInput,
    ) => Effect.Effect<
      ContainerExecCommandOutput,
      ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
    >;
    /** Tears down any pooled inspect containers for a thread (e.g. on delete/rebuild/start). */
    readonly invalidateThread: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerInspector") {}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const broker = yield* ContainerBroker.ContainerBroker;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;

  const pool = new Map<string, PooledInspectContainer>();
  const startingFlights = new Map<string, Deferred.Deferred<void>>();
  const cleanupScope = yield* Scope.make();

  const destroyEntry = Effect.fnUntraced(function* (entry: PooledInspectContainer) {
    if (entry.closed) return;
    entry.closed = true;
    const fiber = entry.idleFiber;
    entry.idleFiber = null;
    if (fiber !== null) {
      yield* Fiber.interrupt(fiber).pipe(Effect.ignore);
    }
    if (pool.get(entry.key) === entry) {
      pool.delete(entry.key);
    }
    yield* broker.detach(entry.brokerThreadId).pipe(Effect.ignore);
    yield* runtime.stopContainer(entry.containerId, entry.engineId).pipe(Effect.ignore);
    yield* runtime.removeContainer(entry.containerId, entry.engineId).pipe(Effect.ignore);
  });

  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const entries = [...pool.values()];
      pool.clear();
      for (const entry of entries) {
        yield* destroyEntry(entry);
      }
      yield* Scope.close(cleanupScope, Exit.void);
    }),
  );

  const scheduleIdleClose = Effect.fnUntraced(function* (entry: PooledInspectContainer) {
    if (entry.closed || entry.activeCount > 0) return;
    const prev = entry.idleFiber;
    entry.idleFiber = null;
    if (prev !== null) {
      yield* Fiber.interrupt(prev).pipe(Effect.ignore);
    }
    const fiber = yield* Effect.sleep(Duration.millis(INSPECT_IDLE_TTL_MS)).pipe(
      Effect.andThen(
        Effect.suspend(() => {
          if (entry.closed || entry.activeCount > 0) return Effect.void;
          // Clear idleFiber BEFORE calling destroyEntry so the idle fiber never interrupts itself.
          entry.idleFiber = null;
          return destroyEntry(entry);
        }),
      ),
      Effect.ignore,
      Effect.forkIn(cleanupScope),
    );
    entry.idleFiber = fiber;
  });

  const invalidateThread = Effect.fn("ContainerInspector.invalidateThread")(function* (
    threadId: ThreadId,
  ) {
    for (const cls of ["C", "W"] as const) {
      const entry = pool.get(poolKey(threadId, cls));
      if (entry !== undefined) {
        yield* destroyEntry(entry);
      }
    }
  });

  const unregisterLifecycle = reconciler.registerLifecycleListener((threadId) =>
    invalidateThread(threadId),
  );
  yield* Effect.addFinalizer(() => Effect.sync(unregisterLifecycle));

  const acquireInspectContainer = Effect.fnUntraced(function* (
    record: ContainerRecord,
    inspectClass: InspectClass,
  ) {
    const key = poolKey(record.threadId, inspectClass);
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        while (true) {
          const existing = pool.get(key);
          if (existing !== undefined && !existing.closed) {
            const idleFiber = existing.idleFiber;
            existing.idleFiber = null;
            if (idleFiber !== null) {
              yield* Fiber.interrupt(idleFiber).pipe(Effect.ignore);
            }
            existing.activeCount += 1;
            return existing;
          }
          const inflight = startingFlights.get(key);
          if (inflight !== undefined) {
            yield* restore(Deferred.await(inflight));
            continue;
          }
          const gate = yield* Deferred.make<void>();
          startingFlights.set(key, gate);
          return yield* restore(
            Effect.gen(function* () {
              if (record.gitdirVolume === null || record.projectRootPath === null) {
                return yield* new ContainerOperationError({
                  operation: "acquireInspectContainer",
                  detail: `Thread ${record.threadId} is missing gitdirVolume or projectRootPath.`,
                });
              }
              const hostObjectsDir = yield* git.resolveHostObjectsDir(record.projectRootPath);
              const brokerThreadId = ThreadId.make(
                `${record.threadId}:inspect-${inspectClass.toLowerCase()}`,
              );

              let created: ContainerRuntime.CreatedGitInspectContainer;
              if (inspectClass === "W") {
                if (record.worktreePath === null) {
                  return yield* new ContainerOperationError({
                    operation: "acquireInspectContainer",
                    detail: `Thread ${record.threadId} has no worktreePath for Class W inspection.`,
                  });
                }
                const hostGitPointerFile = yield* git.ensureGitPointerFile(record.threadId);
                created = yield* runtime.createAndStartWorkspaceInspectContainer({
                  threadId: record.threadId,
                  image: record.image,
                  gitdirVolume: record.gitdirVolume,
                  hostObjectsDir,
                  worktreePath: record.worktreePath,
                  hostGitPointerFile,
                  expectedEngineId: record.engineId,
                });
              } else {
                created = yield* runtime.createAndStartGitInspectContainer({
                  threadId: record.threadId,
                  image: record.image,
                  gitdirVolume: record.gitdirVolume,
                  hostObjectsDir,
                  expectedEngineId: record.engineId,
                  containerNameOverride: ContainerRuntime.pooledClassCInspectContainerName(
                    record.threadId,
                  ),
                });
              }

              // Clean up created inspect container if broker startup/attach fails or is interrupted.
              const attached = yield* Effect.onError(
                Effect.gen(function* () {
                  yield* broker.ensureRunning(created.dockerEndpoint);
                  return yield* broker.attach({
                    dockerEndpoint: created.dockerEndpoint,
                    threadId: brokerThreadId,
                    containerId: created.containerId,
                    generation: record.generation,
                    bridgeUser: created.identity.bridgeUser,
                    harnessUser: created.identity.harnessUser,
                    allowedHosts: [],
                    gatewayHosts: [],
                  });
                }),
                () =>
                  broker
                    .detach(brokerThreadId)
                    .pipe(
                      Effect.ignore,
                      Effect.andThen(
                        runtime
                          .stopContainer(created.containerId, record.engineId)
                          .pipe(Effect.ignore),
                      ),
                      Effect.andThen(
                        runtime
                          .removeContainer(created.containerId, record.engineId)
                          .pipe(Effect.ignore),
                      ),
                    ),
              );
              if (!attached.ok) {
                yield* broker.detach(brokerThreadId).pipe(Effect.ignore);
                yield* runtime
                  .stopContainer(created.containerId, record.engineId)
                  .pipe(Effect.ignore);
                yield* runtime
                  .removeContainer(created.containerId, record.engineId)
                  .pipe(Effect.ignore);
                return yield* new ContainerOperationError({
                  operation: "attachInspectContainer",
                  detail: attached.error ?? "failed to attach inspect container bridge",
                });
              }

              const entry: PooledInspectContainer = {
                key,
                threadId: record.threadId,
                inspectClass,
                brokerThreadId,
                containerId: created.containerId,
                engineId: record.engineId,
                harnessUser: created.identity.harnessUser,
                semaphore: Semaphore.makeUnsafe(INSPECT_CONCURRENCY_LIMIT),
                activeCount: 1,
                idleFiber: null,
                closed: false,
              };
              pool.set(key, entry);
              return entry;
            }),
          ).pipe(
            Effect.ensuring(
              Effect.gen(function* () {
                if (startingFlights.get(key) === gate) {
                  startingFlights.delete(key);
                }
                yield* Deferred.succeed(gate, undefined);
              }),
            ),
          );
        }
      }),
    );
  });

  const execCommand = Effect.fn("ContainerInspector.execCommand")(function* (
    input: ContainerExecCommandInput,
  ) {
    const record = yield* store.get(input.threadId);
    if (record === null || record.executionTarget !== "container") {
      return yield* new ContainerOperationError({
        operation: "execCommand",
        detail: `Thread ${input.threadId} is not a registered container thread.`,
      });
    }

    // Class R always ensures the thread container is running.
    if (input.executionClass === "R") {
      const handle = yield* reconciler.ensureRunning(input.threadId);
      const workingDir = input.workingDir ?? "/workspace";
      const socket = yield* broker.openExecStream({
        threadId: input.threadId,
        user: handle.harnessUser,
        workingDir,
        env: input.env ?? [],
        cmd: input.cmd,
      });
      return yield* runFramedExecOnSocket({
        socket,
        stdin: input.stdin,
        timeoutMs: input.timeoutMs,
        maxOutputBytes: input.maxOutputBytes,
      });
    }

    // Class C and W NEVER call reconciler.ensureRunning (Server v2 §6.1): if the thread is
    // currently running, try broker.openExecStream directly and fall back to the read-only inspect
    // pool on not_attached or stopped state.
    if (record.actualState === "running" && record.containerId !== null) {
      const connected = yield* runtime
        .connectEngine(record.engineId)
        .pipe(Effect.orElseSucceed(() => null));
      if (connected !== null) {
        const directSocket = yield* broker
          .openExecStream({
            threadId: input.threadId,
            user: connected.identity.harnessUser,
            workingDir: input.workingDir ?? "/workspace",
            env: input.env ?? [],
            cmd: input.cmd,
          })
          .pipe(Effect.orElseSucceed(() => null));
        if (directSocket !== null) {
          return yield* runFramedExecOnSocket({
            socket: directSocket,
            stdin: input.stdin,
            timeoutMs: input.timeoutMs,
            maxOutputBytes: input.maxOutputBytes,
          });
        }
      }
    }

    // Stopped / archived / not-attached thread: use pooled read-only inspect container (Class C or W).
    const entry = yield* acquireInspectContainer(record, input.executionClass);
    return yield* Effect.ensuring(
      entry.semaphore.withPermits(1)(
        Effect.gen(function* () {
          const workingDir =
            input.workingDir ?? (input.executionClass === "W" ? "/workspace" : "/tmp");
          const baseEnv =
            input.executionClass === "W"
              ? ["GIT_OPTIONAL_LOCKS=0", ...(input.env ?? [])]
              : (input.env ?? []);
          const socket = yield* broker
            .openExecStream({
              threadId: entry.brokerThreadId,
              user: entry.harnessUser,
              workingDir,
              env: baseEnv,
              cmd: input.cmd,
            })
            .pipe(Effect.tapError(() => destroyEntry(entry)));
          return yield* runFramedExecOnSocket({
            socket,
            stdin: input.stdin,
            timeoutMs: input.timeoutMs,
            maxOutputBytes: input.maxOutputBytes,
          });
        }),
      ),
      Effect.gen(function* () {
        entry.activeCount = Math.max(0, entry.activeCount - 1);
        yield* scheduleIdleClose(entry);
      }),
    );
  });

  return ContainerInspector.of({
    execCommand,
    invalidateThread,
  });
});

export const layer = Layer.effect(ContainerInspector, make);

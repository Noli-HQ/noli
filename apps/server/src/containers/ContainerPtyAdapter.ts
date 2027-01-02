import type * as NodeNet from "node:net";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import * as PtyAdapter from "@noli/shared/PtyAdapter";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import {
  registerActiveContainerTerminal,
  unregisterActiveContainerTerminal,
} from "./confinedWorktreeRegistry.ts";
import { CONTAINER_TMP_DIR } from "./overlayTargets.ts";

const CONTAINER_EGRESS_PROXY_URL = "http://127.0.0.1:18080";
const DEFAULT_CONTAINER_SHELL = "/bin/bash";
const MAX_PTY_STDIN_CHUNK_BYTES = 64 * 1024;

/** Non-secret display/terminal runtime env keys safe to forward into a container shell. */
const SAFE_CONTAINER_TERMINAL_RUNTIME_KEYS: ReadonlySet<string> = new Set([
  "TERM",
  "LANG",
  "LC_ALL",
  "LC_CTYPE",
  "TZ",
  "NO_COLOR",
  "FORCE_COLOR",
  "COLORTERM",
  "EDITOR",
  "VISUAL",
  "PAGER",
]);

/** Tracks synthetic PTY processes owned by ContainerPtyAdapter so TerminalManager skips host ps/kill. */
const containerPtyProcesses = new WeakSet<PtyAdapter.PtyProcess>();

export const isContainerPtyProcess = (process: PtyAdapter.PtyProcess): boolean =>
  containerPtyProcesses.has(process);

let nextVirtualPid = 1_000_000_001;
const allocateVirtualPid = (): number => {
  const pid = nextVirtualPid;
  nextVirtualPid = nextVirtualPid >= 2_000_000_000 ? 1_000_000_001 : nextVirtualPid + 1;
  return pid;
};

const signalNameFor = (signal?: string): "HUP" | "INT" | "QUIT" | "KILL" | "TERM" => {
  switch ((signal ?? "SIGTERM").toUpperCase()) {
    case "SIGHUP":
    case "HUP":
      return "HUP";
    case "SIGINT":
    case "INT":
      return "INT";
    case "SIGQUIT":
    case "QUIT":
      return "QUIT";
    case "SIGKILL":
    case "KILL":
      return "KILL";
    case "SIGTERM":
    case "TERM":
    default:
      return "TERM";
  }
};

/**
 * Builds a clean, secret-free container terminal environment (Server v2 §6.3, §7.1, §8.3).
 * Never inherits host credentials, `DOCKER_HOST`, `ForgeAgentReach` tokens, or host paths.
 */
export function buildContainerTerminalEnv(input: {
  readonly runtimeEnv?: Readonly<Record<string, string>> | null | undefined;
  readonly gitConfigEnv?: Readonly<Record<string, string>> | undefined;
}): Record<string, string> {
  const env: Record<string, string> = {
    HOME: "/noli/home",
    TMPDIR: CONTAINER_TMP_DIR,
    CLAUDE_CODE_TMPDIR: CONTAINER_TMP_DIR,
    PATH: "/noli/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    TERM: "xterm-256color",
    LANG: "C.UTF-8",
    HTTPS_PROXY: CONTAINER_EGRESS_PROXY_URL,
    HTTP_PROXY: CONTAINER_EGRESS_PROXY_URL,
    NO_PROXY: "127.0.0.1,localhost",
    SSL_CERT_FILE: "/noli/ca/combined.crt",
    NODE_EXTRA_CA_CERTS: "/noli/ca/ca.pem",
    NOLI_WORKTREE_PATH: "/workspace",
    NOLI_PROJECT_ROOT: "/workspace",
  };

  if (input.runtimeEnv) {
    for (const [key, value] of Object.entries(input.runtimeEnv)) {
      if (SAFE_CONTAINER_TERMINAL_RUNTIME_KEYS.has(key)) {
        env[key] = value;
      }
    }
  }

  if (input.gitConfigEnv) {
    Object.assign(env, input.gitConfigEnv);
  }

  return env;
}

export interface ContainerPtySpawnInput {
  readonly threadId: ThreadId;
  readonly workingDir: string;
  readonly cols: number;
  readonly rows: number;
  readonly runtimeEnv?: Readonly<Record<string, string>> | null | undefined;
  readonly cmd?: ReadonlyArray<string> | undefined;
}

/**
 * Wraps an open broker `exec_stdio --tty` control stream into Noli's `PtyProcess` interface
 * with zero extra host processes and 4-byte `uint16 BE` Frame 7 resizes (Server v2 §7.1).
 */
export function makeContainerPtyProcess(
  socket: NodeNet.Socket,
  pidOrOptions?:
    | number
    | {
        readonly pid?: number | undefined;
        readonly onExitCleanup?: (() => void) | undefined;
      },
): PtyAdapter.PtyProcess {
  const pid =
    typeof pidOrOptions === "number" ? pidOrOptions : (pidOrOptions?.pid ?? allocateVirtualPid());
  const onExitCleanup = typeof pidOrOptions === "object" ? pidOrOptions.onExitCleanup : undefined;
  const dataListeners = new Set<(data: string) => void>();
  const exitListeners = new Set<(event: PtyAdapter.PtyExitEvent) => void>();
  const decoder = new TextDecoder("utf-8", { fatal: false });
  const frameDecoder = new ContainerBroker.ExecFrameDecoder();
  let exited = false;
  let exitEvent: PtyAdapter.PtyExitEvent | null = null;

  const emitExit = (event: PtyAdapter.PtyExitEvent) => {
    if (exited) return;
    exited = true;
    exitEvent = event;
    onExitCleanup?.();
    const tail = decoder.decode();
    if (tail.length > 0) {
      for (const listener of dataListeners) listener(tail);
    }
    for (const listener of exitListeners) listener(event);
    socket.destroy();
  };

  socket.on("data", (chunk: Buffer) => {
    let frames: ReadonlyArray<ContainerBroker.DecodedExecFrame>;
    try {
      frames = frameDecoder.push(chunk);
    } catch {
      emitExit({ exitCode: 1, signal: null });
      return;
    }
    for (const frame of frames) {
      if (
        frame.kind === ContainerBroker.EXEC_FRAME_STDOUT ||
        frame.kind === ContainerBroker.EXEC_FRAME_STDERR
      ) {
        if (frame.payload.length > 0) {
          const text = decoder.decode(frame.payload, { stream: true });
          if (text.length > 0) {
            for (const listener of dataListeners) listener(text);
          }
        }
      } else if (frame.kind === ContainerBroker.EXEC_FRAME_EXIT) {
        const exitCode = frame.payload.length >= 4 ? frame.payload.readUInt32BE(0) : 0;
        emitExit({ exitCode, signal: null });
      }
    }
  });

  socket.on("error", () => {
    emitExit({ exitCode: 1, signal: null });
  });

  socket.on("close", () => {
    emitExit({ exitCode: 1, signal: null });
  });

  socket.resume();

  const pty: PtyAdapter.PtyProcess = {
    pid,
    write(data) {
      if (exited || socket.destroyed) return;
      const bytes = typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
      if (bytes.length === 0) return;
      for (let offset = 0; offset < bytes.length; offset += MAX_PTY_STDIN_CHUNK_BYTES) {
        const slice = bytes.subarray(
          offset,
          Math.min(bytes.length, offset + MAX_PTY_STDIN_CHUNK_BYTES),
        );
        socket.write(ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_STDIN, slice));
      }
    },
    resize(cols, rows) {
      if (exited || socket.destroyed) return;
      socket.write(ContainerBroker.encodeExecResizeFrame(cols, rows));
    },
    kill(signal) {
      if (exited || socket.destroyed) return;
      const sigName = signalNameFor(signal);
      const frame = ContainerBroker.encodeExecFrame(
        ContainerBroker.EXEC_FRAME_SIGNAL,
        Buffer.from(sigName, "utf8"),
      );
      if (sigName === "KILL") {
        // Flush the SIGKILL frame to the broker before destroying the control socket.
        socket.write(frame, () => {
          socket.destroy();
        });
      } else {
        socket.write(frame);
      }
    },
    onData(callback) {
      dataListeners.add(callback);
      return () => {
        dataListeners.delete(callback);
      };
    },
    onExit(callback) {
      exitListeners.add(callback);
      if (exitEvent !== null) {
        callback(exitEvent);
      }
      return () => {
        exitListeners.delete(callback);
      };
    },
  };

  containerPtyProcesses.add(pty);
  return pty;
}

export class ContainerPtyAdapter extends Context.Service<
  ContainerPtyAdapter,
  {
    readonly spawnForThread: (input: ContainerPtySpawnInput) => Effect.Effect<
      {
        readonly process: PtyAdapter.PtyProcess;
        readonly shell: string;
        readonly shellLabel: string;
      },
      PtyAdapter.PtySpawnError
    >;
  }
>()("noli/containers/ContainerPtyAdapter") {}

const make = Effect.gen(function* () {
  const broker = yield* ContainerBroker.ContainerBroker;
  const reconciler = yield* ContainerReconciler.ContainerReconciler;
  const gitAuthz = yield* Effect.serviceOption(ContainerGitAuthz.ContainerGitAuthz);

  const spawnForThread = Effect.fn("ContainerPtyAdapter.spawnForThread")(function* (
    input: ContainerPtySpawnInput,
  ) {
    const handle = yield* reconciler.ensureRunning(input.threadId).pipe(
      Effect.mapError(
        (cause) =>
          new PtyAdapter.PtySpawnError({
            adapter: "container-pty",
            shell: DEFAULT_CONTAINER_SHELL,
            cause,
          }),
      ),
    );

    const gitConfigEnv =
      Option.isSome(gitAuthz) && handle.record.projectRootPath !== null
        ? (yield* gitAuthz.value
            .getActiveGitContext({
              threadId: input.threadId,
              projectRootPath: handle.record.projectRootPath,
            })
            .pipe(Effect.orElseSucceed(() => null)))?.gitConfigEnv
        : undefined;

    const envMap = buildContainerTerminalEnv({
      runtimeEnv: input.runtimeEnv,
      gitConfigEnv,
    });
    const envPairs = Object.entries(envMap).map(([k, v]) => `${k}=${v}`);
    const cmd = input.cmd && input.cmd.length > 0 ? input.cmd : [DEFAULT_CONTAINER_SHELL];

    const stream = yield* broker
      .openPty({
        threadId: input.threadId,
        user: handle.harnessUser,
        workingDir: input.workingDir,
        env: envPairs,
        cmd,
        cols: input.cols,
        rows: input.rows,
      })
      .pipe(
        Effect.mapError(
          (cause) =>
            new PtyAdapter.PtySpawnError({
              adapter: "container-pty",
              shell: cmd[0] ?? DEFAULT_CONTAINER_SHELL,
              cause,
            }),
        ),
      );

    registerActiveContainerTerminal(input.threadId);
    const process = makeContainerPtyProcess(stream, {
      onExitCleanup: () => unregisterActiveContainerTerminal(input.threadId),
    });
    return {
      process,
      shell: cmd[0] ?? DEFAULT_CONTAINER_SHELL,
      shellLabel: "bash",
    };
  });

  return ContainerPtyAdapter.of({ spawnForThread });
});

export const layer = Layer.effect(ContainerPtyAdapter, make);

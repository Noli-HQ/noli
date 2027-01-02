// oxlint-disable effecttsgo/node-builtin-import -- supervises the Go container broker daemon over an owner-only Unix socket / pipe.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_RESERVED_PORTS,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerTaintReason,
} from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import { meshEndpointAddress } from "../mesh/meshEndpoint.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const RPC_TIMEOUT_MS = 15_000;
const STARTUP_WAIT_MS = 5_000;
const STOP_GRACE = Duration.seconds(3);
const STOP_KILL_WAIT = Duration.seconds(1);
const MAX_CONTROL_HEADER_LINE_BYTES = 1536 * 1024;

export const BROKER_BRIDGE_PROTOCOL_VERSION = 2;
export const BROKER_CONTROL_API_VERSION = 2;
export const MAX_SPEC_STDIN_BYTES = 256 * 1024;

export const EXEC_FRAME_STDIN = 1;
export const EXEC_FRAME_STDOUT = 2;
export const EXEC_FRAME_STDERR = 3;
export const EXEC_FRAME_SIGNAL = 4;
export const EXEC_FRAME_EXIT = 5;
export const EXEC_FRAME_EOF = 6;
export const EXEC_FRAME_RESIZE = 7;
export const MAX_EXEC_FRAME_BYTES = 8 * 1024 * 1024;

export const MIN_PTY_COLS = 1;
export const MAX_PTY_COLS = 1000;
export const MIN_PTY_ROWS = 1;
export const MAX_PTY_ROWS = 500;

export const DEFAULT_FS_ROOTS: Readonly<Record<string, string>> = {
  workspace: "/workspace",
  home: "/noli/home",
};

const RESTRICTED_ENV_CONTROL_CHAR = /[\x00-\x1f\x7f]/;
const RESTRICTED_ENV_CANONICAL_INDEX = /^(?:0|[1-9][0-9]*)$/;
const RESTRICTED_ENV_MAX_CONFIG_COUNT = 256;
const RESTRICTED_ENV_MAX_VALUE_BYTES = 4096;
const C2C_GRANT_ID_HEX_RE = /^[0-9a-f]{64}$/;

/**
 * Formats per-thread restricted env pairs matching `container-broker` PR #3's strict allowlist:
 * `GIT_TERMINAL_PROMPT=0`, canonical `GIT_CONFIG_COUNT <= 256`, and paired `GIT_CONFIG_KEY/VALUE_<n>`
 * (<= 4096 UTF-8 bytes); drops `GIT_CONFIG_PARAMETERS/GLOBAL/SYSTEM/NOSYSTEM` and orphaned keys.
 */
export function buildRestrictedGitEnv(
  envMap: Readonly<Record<string, string>>,
): ReadonlyArray<string> {
  const out: Array<string> = [];
  const rawPrompt = envMap.GIT_TERMINAL_PROMPT;
  if (rawPrompt === "0") {
    out.push("GIT_TERMINAL_PROMPT=0");
  }

  const rawCount = envMap.GIT_CONFIG_COUNT;
  if (rawCount === undefined || !RESTRICTED_ENV_CANONICAL_INDEX.test(rawCount)) {
    return out;
  }
  const configCount = Number.parseInt(rawCount, 10);
  if (
    !Number.isInteger(configCount) ||
    configCount < 0 ||
    configCount > RESTRICTED_ENV_MAX_CONFIG_COUNT
  ) {
    return out;
  }

  const pairs: Array<string> = [`GIT_CONFIG_COUNT=${configCount}`];
  for (let i = 0; i < configCount; i += 1) {
    const keyName = `GIT_CONFIG_KEY_${i}`;
    const valueName = `GIT_CONFIG_VALUE_${i}`;
    const keyVal = envMap[keyName];
    const valueVal = envMap[valueName];
    if (
      keyVal === undefined ||
      valueVal === undefined ||
      keyVal.length === 0 ||
      RESTRICTED_ENV_CONTROL_CHAR.test(keyVal) ||
      RESTRICTED_ENV_CONTROL_CHAR.test(valueVal) ||
      Buffer.byteLength(keyVal, "utf8") > RESTRICTED_ENV_MAX_VALUE_BYTES ||
      Buffer.byteLength(valueVal, "utf8") > RESTRICTED_ENV_MAX_VALUE_BYTES
    ) {
      return out;
    }
    pairs.push(`${keyName}=${keyVal}`, `${valueName}=${valueVal}`);
  }
  return [...pairs, ...out].sort();
}

interface BrokerControlRequest {
  readonly version?: number;
  readonly op: string;
  readonly thread_id?: string;
  readonly container_id?: string;
  readonly generation?: number;
  readonly bridge_user?: string;
  readonly harness_user?: string;
  readonly fs_roots?: Readonly<Record<string, string>>;
  readonly allowed_hosts?: ReadonlyArray<string>;
  readonly gateway_hosts?: ReadonlyArray<string>;
  readonly git_hosts?: ReadonlyArray<string>;
  readonly restricted_env?: ReadonlyArray<string>;
  readonly server_id?: string;
  readonly grant_id?: string;
  readonly mode?: "local" | "mesh";
  readonly source_thread_id?: string;
  readonly source_generation?: number;
  readonly target_thread_id?: string;
  readonly target_generation?: number;
  readonly target_port?: number;
  readonly mesh_c2c_endpoint?: string;
  readonly user?: string;
  readonly working_dir?: string;
  readonly env?: ReadonlyArray<string>;
  readonly cmd?: ReadonlyArray<string>;
  readonly tty?: boolean;
  readonly cols?: number;
  readonly rows?: number;
  readonly port?: number;
  readonly root?: string;
  readonly path?: string;
  readonly cursor?: string;
  readonly max_entries?: number;
  readonly stat_entries?: boolean;
  readonly offset?: number;
  readonly from_end_bytes?: number;
  readonly expected_ino?: number;
  readonly max_bytes?: number;
  readonly follow?: boolean;
  readonly max_duration_ms?: number;
}

export interface BrokerC2CBindingInfo {
  readonly grant_id: string;
  readonly listen_port: number;
}

export interface BrokerC2CListResult {
  readonly bulk_epoch: number;
  readonly bindings: ReadonlyArray<BrokerC2CBindingInfo>;
}

export interface BrokerC2CWatchFrame {
  readonly ok?: boolean | undefined;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly type?: "snapshot" | "update" | undefined;
  readonly generation?: number | undefined;
  readonly bulk_epoch?: number | undefined;
  readonly bindings?: ReadonlyArray<BrokerC2CBindingInfo> | undefined;
}

export type BrokerC2CBindInput =
  | {
      readonly grantId: string;
      readonly mode: "local";
      readonly sourceThreadId: ThreadId;
      readonly sourceGeneration: number;
      readonly targetThreadId: ThreadId;
      readonly targetGeneration: number;
      readonly targetPort: number;
    }
  | {
      readonly grantId: string;
      readonly mode: "mesh";
      readonly sourceThreadId: ThreadId;
      readonly sourceGeneration: number;
      readonly meshC2cEndpoint: string;
    };

export interface BrokerC2CBindResult {
  readonly listenPort: number;
  readonly bulkEpoch?: number | undefined;
}

export interface BrokerRestrictedProbeResult {
  readonly ok: boolean;
  readonly meshBrokerApi?: number | undefined;
  readonly ops?: ReadonlyArray<string> | undefined;
  readonly error?: string | undefined;
}

export interface BrokerPreviewBinding {
  readonly thread_id: string;
  readonly container_port: number;
  readonly host: string;
  readonly host_port: number;
  readonly url: string;
}

export interface BrokerContainerStateInfo {
  readonly thread_id: string;
  readonly container_id: string;
  readonly generation: number;
  readonly tainted: boolean;
  readonly taint_reason?: string;
  readonly bulk_epoch?: number;
  readonly c2c_bindings?: ReadonlyArray<BrokerC2CBindingInfo>;
}

interface BrokerControlResponse {
  readonly ok: boolean;
  readonly error?: string;
  readonly error_code?: string;
  readonly version?: string;
  readonly control_api_version?: number;
  readonly protocol_version?: number;
  readonly ca_pem?: string;
  readonly bridge_version?: string;
  readonly capabilities?: Readonly<Record<string, boolean>>;
  readonly tainted?: boolean;
  readonly taint_reason?: string;
  readonly containers?: ReadonlyArray<BrokerContainerStateInfo>;
  readonly preview?: BrokerPreviewBinding;
  readonly previews?: ReadonlyArray<BrokerPreviewBinding>;
  readonly listen_port?: number;
  readonly bulk_epoch?: number;
  readonly c2c_bindings?: ReadonlyArray<BrokerC2CBindingInfo>;
  readonly mesh_broker_api?: number;
  readonly ops?: ReadonlyArray<string>;
}

export interface BrokerPingResult {
  readonly ok: boolean;
  readonly version?: string | undefined;
  readonly controlApiVersion?: number | undefined;
  readonly protocolVersion?: number | undefined;
  readonly capabilities?: Readonly<Record<string, boolean>> | undefined;
}

export interface BrokerStatusResult extends BrokerPingResult {
  readonly containers: ReadonlyArray<BrokerContainerStateInfo>;
}

export interface BrokerAttachInput {
  readonly dockerEndpoint: string;
  readonly threadId: ThreadId;
  readonly containerId: string;
  readonly generation: number;
  readonly bridgeUser: string;
  /** Required in Broker v2 (Amendment #6): strict numeric `uid:gid` distinct from bridge UID. */
  readonly harnessUser: string;
  readonly fsRoots?: Readonly<Record<string, string>> | undefined;
  readonly allowedHosts: ReadonlyArray<string>;
  readonly gatewayHosts: ReadonlyArray<string>;
  readonly gitHosts?: ReadonlyArray<string> | undefined;
  readonly restrictedEnv?: ReadonlyArray<string> | undefined;
}

export interface BrokerAttachResult {
  readonly ok: boolean;
  readonly caPem?: string | undefined;
  readonly bridgeVersion?: string | undefined;
  readonly controlApiVersion?: number | undefined;
  readonly protocolVersion?: number | undefined;
  readonly capabilities?: Readonly<Record<string, boolean>> | undefined;
  readonly tainted: boolean;
  readonly taintReason?: ContainerTaintReason | undefined;
  readonly error?: string | undefined;
}

export interface ExecStdioSpec {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  /** Set when `specStdin: true`; write this JSON line + `\n` before piping ordinary stdin bytes. */
  readonly stdinSpecLine?: string | undefined;
}

export interface BrokerFSStatResponse {
  readonly ok: boolean;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly exists: boolean;
  readonly kind?: "file" | "directory" | "symlink" | "other" | undefined;
  readonly size?: number | undefined;
  readonly mtime_ms?: number | undefined;
  readonly mode?: number | undefined;
  readonly dev?: number | undefined;
  readonly ino?: number | undefined;
}

export interface BrokerFSDirEntry {
  readonly name: string;
  readonly kind: "file" | "directory" | "symlink" | "other";
  readonly size?: number | undefined;
  readonly mtime_ms?: number | undefined;
}

export interface BrokerFSReaddirResponse {
  readonly ok: boolean;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly entries: ReadonlyArray<BrokerFSDirEntry>;
  readonly next_cursor?: string | undefined;
  readonly truncated: boolean;
}

export interface BrokerFSReadHeader {
  readonly ok: boolean;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly bytes_read: number;
  readonly total_size: number;
  readonly next_offset: number;
  readonly eof: boolean;
  readonly mtime_ms?: number | undefined;
  readonly dev?: number | undefined;
  readonly ino?: number | undefined;
}

export interface BrokerFSReadResult {
  readonly header: BrokerFSReadHeader;
  readonly data: Buffer;
}

export interface BrokerFSTailEvent {
  readonly ok: boolean;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly event?: "chunk" | "reset" | undefined;
  readonly reason?: "" | "truncated" | "replaced" | undefined;
  readonly data_base64?: string | undefined;
  readonly bytes_read?: number | undefined;
  readonly offset?: number | undefined;
  readonly next_offset?: number | undefined;
  readonly size?: number | undefined;
  readonly eof?: boolean | undefined;
  readonly mtime_ms?: number | undefined;
  readonly dev?: number | undefined;
  readonly ino?: number | undefined;
}

export interface BrokerBlockedHostEntry {
  readonly host: string;
  readonly port: number;
  readonly reason: string;
  readonly count: number;
  readonly last_at: string;
}

export interface BrokerBlockedWatchFrame {
  readonly ok?: boolean | undefined;
  readonly error?: string | undefined;
  readonly error_code?: string | undefined;
  readonly type?: "snapshot" | "update" | undefined;
  readonly generation?: number | undefined;
  readonly entries?: ReadonlyArray<BrokerBlockedHostEntry> | undefined;
  readonly overflow?: number | undefined;
}

export interface OpenedControlStream<THeader> {
  readonly header: THeader;
  /** Paused socket with any bytes received after the first `\n` preserved via `unshift(rest)`. */
  readonly socket: NodeNet.Socket;
}

export interface DecodedExecFrame {
  readonly kind: number;
  readonly payload: Buffer;
}

export const encodeExecFrame = (kind: number, payload?: Uint8Array): Buffer => {
  const bodyLen = payload?.byteLength ?? 0;
  if (bodyLen > MAX_EXEC_FRAME_BYTES) {
    throw new Error(`exec frame payload exceeds ${MAX_EXEC_FRAME_BYTES} bytes`);
  }
  const buf = Buffer.allocUnsafe(5 + bodyLen);
  buf[0] = kind & 0xff;
  buf.writeUInt32BE(bodyLen, 1);
  if (payload !== undefined && bodyLen > 0) {
    Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength).copy(buf, 5);
  }
  return buf;
};

/** Encodes a Frame 7 (`ExecFrameResize`) payload as 4-byte `uint16 BE` `cols || rows`. */
export const encodeExecResizeFrame = (cols: number, rows: number): Buffer => {
  const safeCols = Number.isFinite(cols) ? Math.trunc(cols) : 80;
  const safeRows = Number.isFinite(rows) ? Math.trunc(rows) : 24;
  const clampedCols = Math.max(MIN_PTY_COLS, Math.min(MAX_PTY_COLS, safeCols));
  const clampedRows = Math.max(MIN_PTY_ROWS, Math.min(MAX_PTY_ROWS, safeRows));
  const payload = Buffer.allocUnsafe(4);
  payload.writeUInt16BE(clampedCols, 0);
  payload.writeUInt16BE(clampedRows, 2);
  return encodeExecFrame(EXEC_FRAME_RESIZE, payload);
};

/** Stateful decoder for 5-byte binary `exec_stdio` frames streamed from `noli-container-broker`. */
export class ExecFrameDecoder {
  private buf: Buffer<ArrayBufferLike> = Buffer.alloc(0);

  push(chunk: Buffer): ReadonlyArray<DecodedExecFrame> {
    if (chunk.length > 0) {
      this.buf = this.buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buf, chunk]);
    }
    const frames: Array<DecodedExecFrame> = [];
    while (this.buf.length >= 5) {
      const kind = this.buf[0]!;
      const len = this.buf.readUInt32BE(1);
      if (len > MAX_EXEC_FRAME_BYTES) {
        throw new Error(`exec frame length ${len} exceeds maximum ${MAX_EXEC_FRAME_BYTES}`);
      }
      if (this.buf.length < 5 + len) break;
      const payload = this.buf.subarray(5, 5 + len);
      frames.push({ kind, payload: Buffer.from(payload) });
      this.buf = this.buf.subarray(5 + len);
    }
    return frames;
  }
}

export const buildExecStdioSpec = (input: {
  readonly brokerBin: string;
  readonly controlSocketPath: string;
  readonly threadId: ThreadId;
  readonly user: string;
  readonly workingDir: string;
  readonly env: ReadonlyArray<string>;
  readonly cmd: ReadonlyArray<string>;
  readonly maxStdoutBytes?: number | undefined;
  /** When true, pass `--spec-stdin` and emit `{ env, cmd }` as a single stdin JSON line (A2). */
  readonly specStdin?: boolean | undefined;
}): ExecStdioSpec => {
  if (input.user.trim().length === 0) {
    throw new Error("exec-stdio requires a non-empty numeric harness user");
  }
  const args: Array<string> = [
    "exec-stdio",
    "--control",
    input.controlSocketPath,
    "--thread",
    input.threadId,
    "--user",
    input.user,
    "--workdir",
    input.workingDir,
  ];
  if (input.maxStdoutBytes !== undefined && input.maxStdoutBytes > 0) {
    args.push("--max-stdout-bytes", String(Math.trunc(input.maxStdoutBytes)));
  }
  if (input.specStdin === true) {
    const specLine = `${JSON.stringify({ env: input.env, cmd: input.cmd })}\n`;
    if (Buffer.byteLength(specLine, "utf8") > MAX_SPEC_STDIN_BYTES) {
      throw new Error(`exec-stdio --spec-stdin line exceeds ${MAX_SPEC_STDIN_BYTES} byte limit`);
    }
    args.push("--spec-stdin");
    return { command: input.brokerBin, args, stdinSpecLine: specLine };
  }
  for (const pair of input.env) {
    args.push("--env", pair);
  }
  args.push("--", ...input.cmd);
  return { command: input.brokerBin, args };
};

/**
 * Opens a streaming control connection, parses the first `\n`-delimited JSON header without
 * decoding trailing bytes, and pauses before unshifting `rest` (Broker Addendum #8).
 */
export const openControlStream = <THeader>(
  socketAddress: string,
  request: BrokerControlRequest,
  options?: {
    readonly timeoutMs?: number | undefined;
    readonly maxHeaderBytes?: number | undefined;
    readonly signal?: AbortSignal | undefined;
  },
): Promise<OpenedControlStream<THeader>> =>
  new Promise((resolve, reject) => {
    if (options?.signal?.aborted) {
      reject(new Error(`broker control stream ${request.op} aborted`));
      return;
    }
    const socket = NodeNet.createConnection(socketAddress);
    const timeoutMs = options?.timeoutMs ?? RPC_TIMEOUT_MS;
    const maxHeaderBytes = options?.maxHeaderBytes ?? MAX_CONTROL_HEADER_LINE_BYTES;
    let settled = false;
    let received: Buffer<ArrayBufferLike> = Buffer.alloc(0);

    const onAbort = () => fail(new Error(`broker control stream ${request.op} aborted`));
    options?.signal?.addEventListener("abort", onAbort, { once: true });

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      options?.signal?.removeEventListener("abort", onAbort);
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
      socket.off("timeout", onTimeout);
      socket.destroy();
      reject(err);
    };

    const onTimeout = () => fail(new Error(`broker control stream ${request.op} timed out`));
    const onError = (err: Error) => fail(err);
    const onClose = () =>
      fail(new Error(`broker closed connection before ${request.op} response header`));

    const onData = (chunk: Buffer) => {
      received = received.length === 0 ? Buffer.from(chunk) : Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if (newline < 0) {
        if (received.length > maxHeaderBytes) {
          fail(new Error(`broker ${request.op} response header exceeded ${maxHeaderBytes} bytes`));
        }
        return;
      }
      if (newline > maxHeaderBytes) {
        fail(new Error(`broker ${request.op} response header exceeded ${maxHeaderBytes} bytes`));
        return;
      }
      // Pause BEFORE removing handshake listeners and unshifting trailing binary bytes (Addendum #8).
      socket.pause();
      socket.setTimeout(0);
      options?.signal?.removeEventListener("abort", onAbort);
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
      socket.off("timeout", onTimeout);
      // Keep an error listener attached so a socket error before the caller attaches never crashes Node.
      socket.on("error", () => {});

      let header: THeader;
      try {
        header = JSON.parse(received.subarray(0, newline).toString("utf8")) as THeader;
      } catch (err) {
        settled = true;
        socket.destroy();
        reject(err instanceof Error ? err : new Error(String(err)));
        return;
      }

      const rest = received.subarray(newline + 1);
      if (rest.length > 0) {
        socket.unshift(rest);
      }
      settled = true;
      resolve({ header, socket });
    };

    socket.setTimeout(timeoutMs);
    socket.on("timeout", onTimeout);
    socket.on("error", onError);
    socket.on("close", onClose);
    socket.on("data", onData);
    socket.once("connect", () => {
      socket.write(`${JSON.stringify(request)}\n`);
    });
  });

const readExactBytesFromSocket = (
  socket: NodeNet.Socket,
  expectedBytes: number,
  timeoutMs: number,
): Effect.Effect<Buffer, ContainerOperationError> =>
  Effect.callback<Buffer, ContainerOperationError>((resume) => {
    if (expectedBytes <= 0) {
      socket.destroy();
      resume(Effect.succeed(Buffer.alloc(0)));
      return;
    }
    const chunks: Array<Buffer> = [];
    let total = 0;
    let settled = false;

    const finish = (eff: Effect.Effect<Buffer, ContainerOperationError>) => {
      if (settled) return;
      settled = true;
      socket.off("data", onData);
      socket.off("end", onEnd);
      socket.off("close", onClose);
      socket.off("error", onError);
      socket.off("timeout", onTimeout);
      socket.destroy();
      resume(eff);
    };

    const onData = (chunk: Buffer) => {
      const remaining = expectedBytes - total;
      if (chunk.length >= remaining) {
        chunks.push(chunk.subarray(0, remaining));
        total += remaining;
        finish(Effect.succeed(Buffer.concat(chunks, expectedBytes)));
        return;
      }
      chunks.push(chunk);
      total += chunk.length;
    };

    const onEnd = () => {
      if (total === expectedBytes) {
        finish(Effect.succeed(Buffer.concat(chunks, expectedBytes)));
      } else {
        finish(
          Effect.fail(
            new ContainerOperationError({
              operation: "fs_read",
              detail: `broker closed stream early (${total} of ${expectedBytes} bytes read)`,
            }),
          ),
        );
      }
    };

    const onClose = () => onEnd();
    const onError = (err: Error) =>
      finish(
        Effect.fail(new ContainerOperationError({ operation: "fs_read", detail: err.message })),
      );
    const onTimeout = () =>
      finish(
        Effect.fail(
          new ContainerOperationError({
            operation: "fs_read",
            detail: "timed out reading file payload from broker",
          }),
        ),
      );

    socket.setTimeout(timeoutMs);
    socket.on("timeout", onTimeout);
    socket.on("error", onError);
    socket.on("end", onEnd);
    socket.on("close", onClose);
    socket.on("data", onData);
    socket.resume();

    return Effect.sync(() => {
      settled = true;
      socket.destroy();
    });
  });

/** Turns a paused broker NDJSON socket into an Effect Stream that destroys the socket on cancel. */
const streamNdjsonSocket = <TFrame>(
  socket: NodeNet.Socket,
  operation: string,
  maxLineBytes = MAX_CONTROL_HEADER_LINE_BYTES,
): Stream.Stream<TFrame, ContainerOperationError> =>
  Stream.callback<TFrame, ContainerOperationError>((queue) =>
    Effect.sync(() => {
      let received: Buffer<ArrayBufferLike> = Buffer.alloc(0);
      let ended = false;

      const fail = (detail: string) => {
        if (ended) return;
        ended = true;
        socket.destroy();
        Queue.failCauseUnsafe(
          queue,
          Cause.fail(new ContainerOperationError({ operation, detail })),
        );
      };

      const finish = () => {
        if (ended) return;
        ended = true;
        socket.destroy();
        Queue.endUnsafe(queue);
      };

      const onData = (chunk: Buffer) => {
        if (ended) return;
        received = received.length === 0 ? Buffer.from(chunk) : Buffer.concat([received, chunk]);
        while (true) {
          const newline = received.indexOf(0x0a);
          if (newline < 0) {
            if (received.length > maxLineBytes) {
              fail(`NDJSON frame exceeded ${maxLineBytes} bytes`);
            }
            return;
          }
          if (newline > maxLineBytes) {
            fail(`NDJSON frame exceeded ${maxLineBytes} bytes`);
            return;
          }
          const line = received.subarray(0, newline).toString("utf8").trim();
          received = received.subarray(newline + 1);
          if (line.length === 0) continue;
          try {
            const parsed = JSON.parse(line) as TFrame;
            Queue.offerUnsafe(queue, parsed);
          } catch (err) {
            fail(err instanceof Error ? err.message : String(err));
            return;
          }
        }
      };

      socket.on("data", onData);
      socket.once("end", finish);
      socket.once("close", finish);
      socket.once("error", (err) => fail(err.message));
      socket.resume();

      return Effect.sync(() => {
        ended = true;
        socket.destroy();
      });
    }),
  );

export class ContainerBroker extends Context.Service<
  ContainerBroker,
  {
    readonly ensureRunning: (
      dockerEndpoint: string,
    ) => Effect.Effect<string, ContainerEngineUnavailable | ContainerOperationError>;
    readonly ping: () => Effect.Effect<BrokerPingResult, ContainerOperationError>;
    readonly status: () => Effect.Effect<BrokerStatusResult, ContainerOperationError>;
    readonly prepareCA: (
      dockerEndpoint: string,
      threadId: ThreadId,
      generation: number,
    ) => Effect.Effect<string, ContainerEngineUnavailable | ContainerOperationError>;
    readonly attach: (
      input: BrokerAttachInput,
    ) => Effect.Effect<BrokerAttachResult, ContainerEngineUnavailable | ContainerOperationError>;
    readonly detach: (threadId: ThreadId) => Effect.Effect<void>;
    readonly updatePolicy: (input: {
      readonly threadId: ThreadId;
      readonly allowedHosts: ReadonlyArray<string>;
      readonly gatewayHosts: ReadonlyArray<string>;
      readonly gitHosts?: ReadonlyArray<string> | undefined;
      readonly restrictedEnv?: ReadonlyArray<string> | undefined;
    }) => Effect.Effect<void, ContainerOperationError>;
    readonly execStdioSpec: (input: {
      readonly threadId: ThreadId;
      readonly user: string;
      readonly workingDir: string;
      readonly env: ReadonlyArray<string>;
      readonly cmd: ReadonlyArray<string>;
      readonly maxStdoutBytes?: number | undefined;
      readonly specStdin?: boolean | undefined;
    }) => Effect.Effect<ExecStdioSpec, ContainerEngineUnavailable | ContainerOperationError>;
    /** Opens a streaming `exec_stdio` control socket (non-TTY or TTY). Returns paused socket. */
    readonly openExecStream: (input: {
      readonly threadId: ThreadId;
      readonly user: string;
      readonly workingDir: string;
      readonly env: ReadonlyArray<string>;
      readonly cmd: ReadonlyArray<string>;
      readonly tty?: boolean | undefined;
      readonly cols?: number | undefined;
      readonly rows?: number | undefined;
    }) => Effect.Effect<NodeNet.Socket, ContainerOperationError>;
    /** Opens a PTY session over `exec_stdio` (`tty: true`) returning the paused binary-frame socket. */
    readonly openPty: (input: {
      readonly threadId: ThreadId;
      readonly user: string;
      readonly workingDir: string;
      readonly env: ReadonlyArray<string>;
      readonly cmd: ReadonlyArray<string>;
      readonly cols: number;
      readonly rows: number;
    }) => Effect.Effect<NodeNet.Socket, ContainerOperationError>;
    readonly fsStat: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
    }) => Effect.Effect<BrokerFSStatResponse, ContainerOperationError>;
    readonly fsExists: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
    }) => Effect.Effect<boolean, ContainerOperationError>;
    readonly fsReaddir: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
      readonly cursor?: string | undefined;
      readonly maxEntries?: number | undefined;
      readonly statEntries?: boolean | undefined;
    }) => Effect.Effect<BrokerFSReaddirResponse, ContainerOperationError>;
    readonly fsRead: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
      readonly offset?: number | undefined;
      readonly maxBytes?: number | undefined;
    }) => Effect.Effect<BrokerFSReadResult, ContainerOperationError>;
    readonly fsTailOneShot: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
      readonly offset?: number | undefined;
      readonly fromEndBytes?: number | undefined;
      readonly expectedIno?: number | undefined;
      readonly maxBytes?: number | undefined;
    }) => Effect.Effect<BrokerFSTailEvent, ContainerOperationError>;
    readonly fsTailStream: (input: {
      readonly threadId: ThreadId;
      readonly root: string;
      readonly path: string;
      readonly offset?: number | undefined;
      readonly fromEndBytes?: number | undefined;
      readonly expectedIno?: number | undefined;
      readonly maxBytes?: number | undefined;
      readonly maxDurationMs?: number | undefined;
    }) => Stream.Stream<BrokerFSTailEvent, ContainerOperationError>;
    readonly dialLocal: (input: {
      readonly threadId: ThreadId;
      readonly port: number;
      readonly generation?: number | undefined;
    }) => Effect.Effect<NodeNet.Socket, ContainerOperationError>;
    readonly previewBind: (input: {
      readonly threadId: ThreadId;
      readonly port: number;
    }) => Effect.Effect<BrokerPreviewBinding, ContainerOperationError>;
    readonly previewUnbind: (input: {
      readonly threadId: ThreadId;
      readonly port: number;
    }) => Effect.Effect<void, ContainerOperationError>;
    readonly previewList: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<BrokerPreviewBinding>, ContainerOperationError>;
    readonly blockedSnapshot: (input: {
      readonly threadId: ThreadId;
      readonly generation: number;
    }) => Effect.Effect<BrokerBlockedWatchFrame, ContainerOperationError>;
    readonly watchBlocked: (input: {
      readonly threadId: ThreadId;
      readonly generation: number;
    }) => Stream.Stream<BrokerBlockedWatchFrame, ContainerOperationError>;
    /**
     * Subscribes to broker process exit/replacement notifications so cached broker-owned
     * resources (such as preview host-port bindings) are invalidated immediately.
     */
    readonly onBrokerReset?: (listener: () => void) => Effect.Effect<void, never, Scope.Scope>;
    /**
     * Subscribes to broker startup/readiness notifications invoked when `ensureRunning`
     * brings a broker process live so dependent services reconcile event-driven without polling.
     */
    readonly onBrokerReady?: (listener: () => void) => Effect.Effect<void, never, Scope.Scope>;
    /** Owner-only restricted socket path passed via `--restricted-socket` for Mesh IPC 10. */
    readonly restrictedSocketPath?: string | undefined;
    /** Probes the restricted broker socket (`mesh_broker_api` and supported `ops`). */
    readonly probeRestrictedSocket?: () => Effect.Effect<
      BrokerRestrictedProbeResult,
      ContainerOperationError
    >;
    /** Cancels active model-gateway streams for a thread/generation (`model_revoke`). */
    readonly modelRevoke?: (input: {
      readonly threadId: ThreadId;
      readonly generation?: number | undefined;
      readonly serverId?: string | undefined;
    }) => Effect.Effect<void, ContainerOperationError>;
    /** Binds a generation-pinned local or Mesh-backed C2C listener inside the source container. */
    readonly c2cBind?: (
      input: BrokerC2CBindInput,
    ) => Effect.Effect<BrokerC2CBindResult, ContainerOperationError>;
    /** Removes a C2C listener and terminates active streams for `grantId`. */
    readonly c2cUnbind?: (input: {
      readonly grantId: string;
    }) => Effect.Effect<{ readonly drainTimeout: boolean }, ContainerOperationError>;
    /** Lists installed C2C listeners and the current `bulk_epoch` for a thread/generation. */
    readonly c2cList?: (input: {
      readonly threadId: ThreadId;
      readonly generation: number;
    }) => Effect.Effect<BrokerC2CListResult, ContainerOperationError>;
    /** Watches C2C binding updates and `bulk_epoch` transitions for a thread/generation. */
    readonly c2cWatch?: (input: {
      readonly threadId: ThreadId;
      readonly generation: number;
    }) => Stream.Stream<BrokerC2CWatchFrame, ContainerOperationError>;
  }
>()("noli/containers/ContainerBroker") {}

const toTaintReason = (raw: string | undefined): ContainerTaintReason | undefined => {
  if (raw === "port_squat" || raw === "version_mismatch" || raw === "bridge_error") return raw;
  return undefined;
};

const signalChild = (
  proc: NodeChildProcess.ChildProcess,
  sig: NodeJS.Signals,
): Effect.Effect<void> =>
  Effect.sync(() => {
    try {
      proc.kill(sig);
    } catch {
      // Child already exited.
    }
  });

const awaitExitWithin = (exited: Promise<void>, timeout: Duration.Input): Effect.Effect<boolean> =>
  Effect.promise(() => exited).pipe(Effect.timeoutOption(timeout), Effect.map(Option.isSome));

const sendControlRpc = async <TResponse = BrokerControlResponse>(
  socketAddress: string,
  request: BrokerControlRequest,
): Promise<TResponse> => {
  const { header, socket } = await openControlStream<TResponse>(socketAddress, request);
  socket.destroy();
  return header;
};

const asarBundledBrokerPath = (dirname: string, name: string): string | undefined => {
  const parts = dirname.split(NodePath.sep);
  const asarIndex = parts.findIndex((part) => part === "app.asar" || part === "server.asar");
  if (asarIndex <= 0) return undefined;
  return NodePath.join(parts.slice(0, asarIndex).join(NodePath.sep) || NodePath.sep, "mesh", name);
};

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const paths = yield* ContainerPaths.ContainerPaths;
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const isExecutable = yield* HostProcess.IsExecutable;
  const executablePath = yield* HostProcess.ExecutablePath;
  const restrictedSocketPath = MeshPaths.restrictedBrokerSocketPath(paths.controlSocketPath);
  const startupLock = Semaphore.makeUnsafe(1);
  const resetListeners = new Set<() => void>();
  const readyListeners = new Set<() => void>();
  const notifyBrokerReset = () => {
    for (const listener of resetListeners) {
      try {
        listener();
      } catch {
        // Reset listeners are best-effort invalidation hooks.
      }
    }
  };
  const notifyBrokerReady = () => {
    for (const listener of readyListeners) {
      try {
        listener();
      } catch {
        // Ready listeners are best-effort wake hooks.
      }
    }
  };

  let child: NodeChildProcess.ChildProcess | null = null;
  let childExit: Promise<void> | null = null;
  let activeDockerEndpoint: string | null = null;

  // Wait for the previous broker to exit before spawning a replacement so its deferred
  // `os.Remove(controlSocket)` cannot unlink the new broker's socket.
  const stopChildAndWait = Effect.fnUntraced(function* () {
    const current = child;
    const exited = childExit;
    child = null;
    childExit = null;
    activeDockerEndpoint = null;
    if (current === null) return;
    notifyBrokerReset();
    if (current.exitCode === null && current.signalCode === null) {
      current.stdin?.end();
      yield* signalChild(current, "SIGTERM");
    }
    if (exited === null) return;
    const stopped = yield* awaitExitWithin(exited, STOP_GRACE);
    if (!stopped && current.exitCode === null && current.signalCode === null) {
      yield* signalChild(current, "SIGKILL");
      yield* awaitExitWithin(exited, STOP_KILL_WAIT);
    }
  });

  yield* Effect.addFinalizer(() => stopChildAndWait());

  const resolveBrokerBinary = Effect.fnUntraced(function* () {
    const exeName = platform === "win32" ? "noli-container-broker.exe" : "noli-container-broker";
    const accessMode = platform === "win32" ? NodeFS.constants.F_OK : NodeFS.constants.X_OK;
    const siblingCandidates: Array<string> = [];
    if (isExecutable) {
      const dirs = new Set<string>([NodePath.dirname(executablePath)]);
      const real = yield* Effect.promise(() =>
        NodeFSP.realpath(executablePath).catch(() => executablePath),
      );
      dirs.add(NodePath.dirname(real));
      for (const dir of dirs) siblingCandidates.push(NodePath.join(dir, exeName));
    }
    const candidates = [
      env.NOLI_CONTAINER_BROKER_BIN?.trim(),
      config.meshHelperPath
        ? NodePath.join(NodePath.dirname(config.meshHelperPath), exeName)
        : undefined,
      ...siblingCandidates,
      asarBundledBrokerPath(import.meta.dirname, exeName),
      NodePath.join(config.stateDir, "bin", exeName),
      NodePath.resolve(import.meta.dirname, "../../../containers/staged", exeName),
      NodePath.resolve(import.meta.dirname, "../../../../containers/staged", exeName),
    ].filter((value): value is string => Boolean(value));

    for (const candidate of candidates) {
      const ok = yield* Effect.promise(() =>
        NodeFSP.stat(candidate)
          .then((st) =>
            st.isFile() ? NodeFSP.access(candidate, accessMode).then(() => true) : false,
          )
          .catch(() => false),
      );
      if (ok) return candidate;
    }
    return yield* new ContainerEngineUnavailable({
      reason:
        "Executable noli-container-broker binary was not found. Run `node containers/stage-broker.ts` (or set NOLI_CONTAINER_BROKER_BIN).",
    });
  });

  const controlAddress = Effect.fnUntraced(function* (operation: string) {
    return yield* meshEndpointAddress(paths.controlSocketPath).pipe(
      Effect.mapError(
        (err) =>
          new ContainerOperationError({
            operation,
            detail: err.message,
          }),
      ),
    );
  });

  const rpc = Effect.fnUntraced(function* <TResponse = BrokerControlResponse>(
    request: BrokerControlRequest,
  ) {
    const address = yield* controlAddress(request.op);
    return yield* Effect.tryPromise({
      try: () => sendControlRpc<TResponse>(address, request),
      catch: (cause) =>
        new ContainerOperationError({
          operation: request.op,
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const openStream = Effect.fnUntraced(function* <THeader>(request: BrokerControlRequest) {
    const address = yield* controlAddress(request.op);
    return yield* Effect.callback<OpenedControlStream<THeader>, ContainerOperationError>(
      (resume) => {
        const ac = new AbortController();
        let interrupted = false;
        void openControlStream<THeader>(address, request, { signal: ac.signal }).then(
          (opened) => {
            if (interrupted) {
              opened.socket.destroy();
              return;
            }
            resume(Effect.succeed(opened));
          },
          (cause) => {
            if (interrupted) return;
            resume(
              Effect.fail(
                new ContainerOperationError({
                  operation: request.op,
                  detail: cause instanceof Error ? cause.message : String(cause),
                }),
              ),
            );
          },
        );
        return Effect.sync(() => {
          interrupted = true;
          ac.abort();
        });
      },
    );
  });

  const verifyBrokerVersions = (resp: BrokerControlResponse): string | null => {
    if (resp.control_api_version !== BROKER_CONTROL_API_VERSION) {
      return `broker control API version ${String(resp.control_api_version)} != required ${BROKER_CONTROL_API_VERSION}`;
    }
    if (resp.protocol_version !== BROKER_BRIDGE_PROTOCOL_VERSION) {
      return `broker bridge protocol version ${String(resp.protocol_version)} != required ${BROKER_BRIDGE_PROTOCOL_VERSION}`;
    }
    return null;
  };

  const ping = Effect.fn("ContainerBroker.ping")(function* () {
    const resp = yield* rpc({ op: "ping" });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "ping",
        detail: resp.error ?? "broker ping failed",
      });
    }
    const versionErr = verifyBrokerVersions(resp);
    if (versionErr !== null) {
      return yield* new ContainerOperationError({
        operation: "ping",
        detail: versionErr,
      });
    }
    return {
      ok: resp.ok,
      version: resp.version,
      controlApiVersion: resp.control_api_version,
      protocolVersion: resp.protocol_version,
      capabilities: resp.capabilities,
    } satisfies BrokerPingResult;
  });

  const status = Effect.fn("ContainerBroker.status")(function* () {
    const resp = yield* rpc({ op: "status" });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "status",
        detail: resp.error ?? "broker status failed",
      });
    }
    const versionErr = verifyBrokerVersions(resp);
    if (versionErr !== null) {
      return yield* new ContainerOperationError({
        operation: "status",
        detail: versionErr,
      });
    }
    return {
      ok: resp.ok,
      version: resp.version,
      controlApiVersion: resp.control_api_version,
      protocolVersion: resp.protocol_version,
      capabilities: resp.capabilities,
      containers: resp.containers ?? [],
    } satisfies BrokerStatusResult;
  });

  const ensureRunning = Effect.fn("ContainerBroker.ensureRunning")(function* (
    dockerEndpoint: string,
  ) {
    const binPath = yield* resolveBrokerBinary();
    return yield* startupLock.withPermits(1)(
      Effect.gen(function* () {
        if (child !== null && child.exitCode === null && activeDockerEndpoint === dockerEndpoint) {
          const pinged = yield* rpc({ op: "ping" }).pipe(Effect.orElseSucceed(() => null));
          if (pinged?.ok === true) {
            const versionErr = verifyBrokerVersions(pinged);
            if (versionErr !== null) {
              yield* stopChildAndWait();
              return yield* new ContainerEngineUnavailable({
                engineKind: "broker_error",
                reason: `Incompatible noli-container-broker version: ${versionErr}`,
              });
            }
            return binPath;
          }
          yield* stopChildAndWait();
        } else if (child !== null) {
          yield* stopChildAndWait();
        }

        const restrictedPathCheck = MeshPaths.validateUnixSocketPath(
          restrictedSocketPath,
          platform,
        );
        if (!restrictedPathCheck.ok) {
          return yield* new ContainerEngineUnavailable({
            engineKind: "broker_error",
            reason: `Restricted broker socket path invalid: ${restrictedPathCheck.reason}`,
          });
        }

        const ingressAddr = yield* meshEndpointAddress(paths.ingressSocketPath).pipe(
          Effect.orElseSucceed(() => paths.ingressSocketPath),
        );
        const proc = NodeChildProcess.spawn(
          binPath,
          [
            "serve",
            "--control",
            paths.controlSocketPath,
            "--restricted-socket",
            restrictedSocketPath,
            "--ingress",
            ingressAddr,
            "--docker",
            dockerEndpoint,
          ],
          {
            cwd: paths.stateDir,
            stdio: ["pipe", "ignore", "pipe"],
            windowsHide: true,
          },
        );
        let stderrTail = "";
        const spawnState: { error: Error | null } = { error: null };
        let resolveExit!: () => void;
        const exitPromise = new Promise<void>((resolve) => {
          resolveExit = resolve;
        });
        proc.stderr?.on("data", (chunk: Buffer) => {
          stderrTail = (stderrTail + chunk.toString("utf8")).slice(-2048);
        });
        proc.once("error", (err) => {
          spawnState.error = err;
          if (child === proc) {
            child = null;
            childExit = null;
            activeDockerEndpoint = null;
            notifyBrokerReset();
          }
          resolveExit();
        });
        proc.once("exit", () => {
          if (child === proc) {
            child = null;
            childExit = null;
            activeDockerEndpoint = null;
            notifyBrokerReset();
          }
          resolveExit();
        });
        child = proc;
        childExit = exitPromise;
        activeDockerEndpoint = dockerEndpoint;

        const deadline = (yield* Clock.currentTimeMillis) + STARTUP_WAIT_MS;
        while ((yield* Clock.currentTimeMillis) < deadline) {
          if (spawnState.error !== null) {
            yield* stopChildAndWait();
            return yield* new ContainerEngineUnavailable({
              engineKind: "broker_error",
              reason: `Failed to spawn noli-container-broker: ${spawnState.error.message}`,
            });
          }
          if (proc.exitCode !== null) {
            yield* stopChildAndWait();
            return yield* new ContainerEngineUnavailable({
              engineKind: "broker_error",
              reason: `noli-container-broker exited during startup (code ${proc.exitCode}): ${stderrTail.trim()}`,
            });
          }
          const pong = yield* rpc({ op: "ping" }).pipe(Effect.orElseSucceed(() => null));
          if (pong?.ok === true) {
            const versionErr = verifyBrokerVersions(pong);
            if (versionErr !== null) {
              yield* stopChildAndWait();
              return yield* new ContainerEngineUnavailable({
                engineKind: "broker_error",
                reason: `Incompatible noli-container-broker version: ${versionErr}`,
              });
            }
            notifyBrokerReady();
            return binPath;
          }
          yield* Effect.sleep("50 millis");
        }
        yield* stopChildAndWait();
        return yield* new ContainerEngineUnavailable({
          engineKind: "broker_error",
          reason: `Timed out waiting for noli-container-broker control socket (${stderrTail.trim()}).`,
        });
      }),
    );
  });

  const prepareCA = Effect.fn("ContainerBroker.prepareCA")(function* (
    dockerEndpoint: string,
    threadId: ThreadId,
    generation: number,
  ) {
    yield* ensureRunning(dockerEndpoint);
    const resp = yield* rpc({ op: "prepare_ca", thread_id: threadId, generation });
    if (!resp.ok || !resp.ca_pem) {
      return yield* new ContainerOperationError({
        operation: "prepareCA",
        detail: resp.error ?? "broker returned empty CA certificate",
      });
    }
    return resp.ca_pem;
  });

  const attach = Effect.fn("ContainerBroker.attach")(function* (input: BrokerAttachInput) {
    if (input.harnessUser.trim().length === 0) {
      return yield* new ContainerOperationError({
        operation: "attach",
        detail: "harness_user is required on broker attach",
      });
    }
    yield* ensureRunning(input.dockerEndpoint);
    const resp = yield* rpc({
      op: "attach",
      thread_id: input.threadId,
      container_id: input.containerId,
      generation: input.generation,
      bridge_user: input.bridgeUser,
      harness_user: input.harnessUser,
      fs_roots: input.fsRoots ?? DEFAULT_FS_ROOTS,
      allowed_hosts: input.allowedHosts,
      gateway_hosts: input.gatewayHosts,
      ...(input.gitHosts === undefined ? {} : { git_hosts: input.gitHosts }),
      ...(input.restrictedEnv === undefined || input.restrictedEnv.length === 0
        ? {}
        : { restricted_env: input.restrictedEnv }),
    });
    if (
      resp.ok &&
      (resp.protocol_version !== BROKER_BRIDGE_PROTOCOL_VERSION ||
        resp.control_api_version !== BROKER_CONTROL_API_VERSION)
    ) {
      return {
        ok: false,
        controlApiVersion: resp.control_api_version,
        protocolVersion: resp.protocol_version,
        tainted: true,
        taintReason: "version_mismatch",
        error: `Broker protocol mismatch (control=${String(resp.control_api_version)}, bridge=${String(resp.protocol_version)})`,
      } satisfies BrokerAttachResult;
    }
    return {
      ok: resp.ok,
      caPem: resp.ca_pem,
      bridgeVersion: resp.bridge_version,
      controlApiVersion: resp.control_api_version,
      protocolVersion: resp.protocol_version,
      capabilities: resp.capabilities,
      tainted: resp.tainted === true,
      taintReason: toTaintReason(resp.taint_reason ?? resp.error_code),
      error: resp.error,
    } satisfies BrokerAttachResult;
  });

  const detach = Effect.fn("ContainerBroker.detach")(function* (threadId: ThreadId) {
    if (child === null || child.exitCode !== null) return;
    yield* rpc({ op: "detach", thread_id: threadId }).pipe(Effect.ignore);
  });

  const updatePolicy = Effect.fn("ContainerBroker.updatePolicy")(function* (input: {
    readonly threadId: ThreadId;
    readonly allowedHosts: ReadonlyArray<string>;
    readonly gatewayHosts: ReadonlyArray<string>;
    readonly gitHosts?: ReadonlyArray<string> | undefined;
    readonly restrictedEnv?: ReadonlyArray<string> | undefined;
  }) {
    if (child === null || child.exitCode !== null) return;
    const resp = yield* rpc({
      op: "update_policy",
      thread_id: input.threadId,
      allowed_hosts: input.allowedHosts,
      gateway_hosts: input.gatewayHosts,
      ...(input.gitHosts === undefined ? {} : { git_hosts: input.gitHosts }),
      ...(input.restrictedEnv === undefined ? {} : { restricted_env: input.restrictedEnv }),
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "updatePolicy",
        detail: resp.error ?? "failed to update container egress policy",
      });
    }
  });

  const execStdioSpec = Effect.fn("ContainerBroker.execStdioSpec")(function* (input: {
    readonly threadId: ThreadId;
    readonly user: string;
    readonly workingDir: string;
    readonly env: ReadonlyArray<string>;
    readonly cmd: ReadonlyArray<string>;
    readonly maxStdoutBytes?: number | undefined;
    readonly specStdin?: boolean | undefined;
  }) {
    const brokerBin = yield* resolveBrokerBinary();
    return yield* Effect.try({
      try: () =>
        buildExecStdioSpec({
          brokerBin,
          controlSocketPath: paths.controlSocketPath,
          ...input,
        }),
      catch: (cause) =>
        new ContainerOperationError({
          operation: "execStdioSpec",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const openExecStream = Effect.fn("ContainerBroker.openExecStream")(function* (input: {
    readonly threadId: ThreadId;
    readonly user: string;
    readonly workingDir: string;
    readonly env: ReadonlyArray<string>;
    readonly cmd: ReadonlyArray<string>;
    readonly tty?: boolean | undefined;
    readonly cols?: number | undefined;
    readonly rows?: number | undefined;
  }) {
    if (input.user.trim().length === 0) {
      return yield* new ContainerOperationError({
        operation: "exec_stdio",
        detail: "harness user is required for exec_stdio",
      });
    }
    const { header, socket } = yield* openStream<BrokerControlResponse>({
      op: "exec_stdio",
      thread_id: input.threadId,
      user: input.user,
      working_dir: input.workingDir,
      env: input.env,
      cmd: input.cmd,
      ...(input.tty === undefined ? {} : { tty: input.tty }),
      ...(input.cols === undefined ? {} : { cols: input.cols }),
      ...(input.rows === undefined ? {} : { rows: input.rows }),
    });
    if (!header.ok) {
      socket.destroy();
      return yield* new ContainerOperationError({
        operation: "exec_stdio",
        detail: header.error ?? header.error_code ?? "exec_stdio rejected by broker",
      });
    }
    return socket;
  });

  const openPty = Effect.fn("ContainerBroker.openPty")(function* (input: {
    readonly threadId: ThreadId;
    readonly user: string;
    readonly workingDir: string;
    readonly env: ReadonlyArray<string>;
    readonly cmd: ReadonlyArray<string>;
    readonly cols: number;
    readonly rows: number;
  }) {
    return yield* openExecStream({
      ...input,
      tty: true,
    });
  });

  const fsStat = Effect.fn("ContainerBroker.fsStat")(function* (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
  }) {
    return yield* rpc<BrokerFSStatResponse>({
      op: "fs_stat",
      thread_id: input.threadId,
      root: input.root,
      path: input.path,
    });
  });

  const fsExists = Effect.fn("ContainerBroker.fsExists")(function* (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
  }) {
    const stat = yield* fsStat(input);
    if (!stat.ok) {
      return yield* new ContainerOperationError({
        operation: "fs_exists",
        detail: stat.error ?? stat.error_code ?? "fs_stat failed",
      });
    }
    return stat.exists;
  });

  const fsReaddir = Effect.fn("ContainerBroker.fsReaddir")(function* (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
    readonly cursor?: string | undefined;
    readonly maxEntries?: number | undefined;
    readonly statEntries?: boolean | undefined;
  }) {
    return yield* rpc<BrokerFSReaddirResponse>({
      op: "fs_readdir",
      thread_id: input.threadId,
      root: input.root,
      path: input.path,
      ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
      ...(input.maxEntries === undefined ? {} : { max_entries: input.maxEntries }),
      ...(input.statEntries === undefined ? {} : { stat_entries: input.statEntries }),
    });
  });

  const fsRead = Effect.fn("ContainerBroker.fsRead")(function* (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
    readonly offset?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) {
    const { header, socket } = yield* openStream<BrokerFSReadHeader>({
      op: "fs_read",
      thread_id: input.threadId,
      root: input.root,
      path: input.path,
      ...(input.offset === undefined ? {} : { offset: input.offset }),
      ...(input.maxBytes === undefined ? {} : { max_bytes: input.maxBytes }),
    });
    if (!header.ok) {
      socket.destroy();
      return { header, data: Buffer.alloc(0) } satisfies BrokerFSReadResult;
    }
    if (
      !Number.isInteger(header.bytes_read) ||
      header.bytes_read < 0 ||
      header.bytes_read > 1024 * 1024
    ) {
      socket.destroy();
      return yield* new ContainerOperationError({
        operation: "fs_read",
        detail: `invalid fs_read bytes_read=${String(header.bytes_read)}`,
      });
    }
    const data = yield* readExactBytesFromSocket(socket, header.bytes_read, RPC_TIMEOUT_MS);
    return { header, data } satisfies BrokerFSReadResult;
  });

  const fsTailOneShot = Effect.fn("ContainerBroker.fsTailOneShot")(function* (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
  }) {
    return yield* rpc<BrokerFSTailEvent>({
      op: "fs_tail",
      thread_id: input.threadId,
      root: input.root,
      path: input.path,
      follow: false,
      ...(input.offset === undefined ? {} : { offset: input.offset }),
      ...(input.fromEndBytes === undefined ? {} : { from_end_bytes: input.fromEndBytes }),
      ...(input.expectedIno === undefined ? {} : { expected_ino: input.expectedIno }),
      ...(input.maxBytes === undefined ? {} : { max_bytes: input.maxBytes }),
    });
  });

  const fsTailStream = (input: {
    readonly threadId: ThreadId;
    readonly root: string;
    readonly path: string;
    readonly offset?: number | undefined;
    readonly fromEndBytes?: number | undefined;
    readonly expectedIno?: number | undefined;
    readonly maxBytes?: number | undefined;
    readonly maxDurationMs?: number | undefined;
  }): Stream.Stream<BrokerFSTailEvent, ContainerOperationError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const { header, socket } = yield* openStream<BrokerFSTailEvent>({
          op: "fs_tail",
          thread_id: input.threadId,
          root: input.root,
          path: input.path,
          follow: true,
          ...(input.offset === undefined ? {} : { offset: input.offset }),
          ...(input.fromEndBytes === undefined ? {} : { from_end_bytes: input.fromEndBytes }),
          ...(input.expectedIno === undefined ? {} : { expected_ino: input.expectedIno }),
          ...(input.maxBytes === undefined ? {} : { max_bytes: input.maxBytes }),
          ...(input.maxDurationMs === undefined ? {} : { max_duration_ms: input.maxDurationMs }),
        });
        if (!header.ok) {
          socket.destroy();
          return yield* new ContainerOperationError({
            operation: "fs_tail",
            detail: header.error ?? header.error_code ?? "fs_tail stream rejected",
          });
        }
        return streamNdjsonSocket<BrokerFSTailEvent>(socket, "fs_tail");
      }),
    );

  const dialLocal = Effect.fn("ContainerBroker.dialLocal")(function* (input: {
    readonly threadId: ThreadId;
    readonly port: number;
    readonly generation?: number | undefined;
  }) {
    const { header, socket } = yield* openStream<BrokerControlResponse>({
      op: "dial_local",
      thread_id: input.threadId,
      port: input.port,
      ...(input.generation === undefined ? {} : { generation: input.generation }),
    });
    if (!header.ok) {
      socket.destroy();
      return yield* new ContainerOperationError({
        operation: "dial_local",
        detail: header.error ?? header.error_code ?? "dial_local failed",
      });
    }
    return socket;
  });

  const previewBind = Effect.fn("ContainerBroker.previewBind")(function* (input: {
    readonly threadId: ThreadId;
    readonly port: number;
  }) {
    const resp = yield* rpc({
      op: "preview_bind",
      thread_id: input.threadId,
      port: input.port,
    });
    if (!resp.ok || resp.preview === undefined) {
      return yield* new ContainerOperationError({
        operation: "preview_bind",
        detail: resp.error ?? resp.error_code ?? "preview_bind failed",
      });
    }
    return resp.preview;
  });

  const previewUnbind = Effect.fn("ContainerBroker.previewUnbind")(function* (input: {
    readonly threadId: ThreadId;
    readonly port: number;
  }) {
    const resp = yield* rpc({
      op: "preview_unbind",
      thread_id: input.threadId,
      port: input.port,
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "preview_unbind",
        detail: resp.error ?? resp.error_code ?? "preview_unbind failed",
      });
    }
  });

  const previewList = Effect.fn("ContainerBroker.previewList")(function* (threadId: ThreadId) {
    const resp = yield* rpc({
      op: "preview_list",
      thread_id: threadId,
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "preview_list",
        detail: resp.error ?? resp.error_code ?? "preview_list failed",
      });
    }
    return resp.previews ?? [];
  });

  const blockedSnapshot = Effect.fn("ContainerBroker.blockedSnapshot")(function* (input: {
    readonly threadId: ThreadId;
    readonly generation: number;
  }) {
    const resp = yield* rpc<BrokerBlockedWatchFrame>({
      op: "blocked_watch",
      thread_id: input.threadId,
      generation: input.generation,
      follow: false,
    });
    if (resp.ok === false) {
      return yield* new ContainerOperationError({
        operation: "blocked_watch",
        detail: resp.error ?? resp.error_code ?? "blocked_watch snapshot failed",
      });
    }
    return resp;
  });

  const watchBlocked = (input: {
    readonly threadId: ThreadId;
    readonly generation: number;
  }): Stream.Stream<BrokerBlockedWatchFrame, ContainerOperationError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const { header, socket } = yield* openStream<BrokerBlockedWatchFrame>({
          op: "blocked_watch",
          thread_id: input.threadId,
          generation: input.generation,
          follow: true,
        });
        if (header.ok === false) {
          socket.destroy();
          return yield* new ContainerOperationError({
            operation: "blocked_watch",
            detail: header.error ?? header.error_code ?? "blocked_watch stream rejected",
          });
        }
        return Stream.concat(
          Stream.make(header),
          streamNdjsonSocket<BrokerBlockedWatchFrame>(socket, "blocked_watch"),
        );
      }),
    );

  const onBrokerReset = Effect.fn("ContainerBroker.onBrokerReset")(function* (
    listener: () => void,
  ) {
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        resetListeners.add(listener);
      }),
      () =>
        Effect.sync(() => {
          resetListeners.delete(listener);
        }),
    );
  });

  const onBrokerReady = Effect.fn("ContainerBroker.onBrokerReady")(function* (
    listener: () => void,
  ) {
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        readyListeners.add(listener);
      }),
      () =>
        Effect.sync(() => {
          readyListeners.delete(listener);
        }),
    );
  });

  const probeRestrictedSocket = Effect.fn("ContainerBroker.probeRestrictedSocket")(function* () {
    const address = yield* meshEndpointAddress(restrictedSocketPath).pipe(
      Effect.mapError(
        (err) =>
          new ContainerOperationError({
            operation: "restricted_capabilities",
            detail: err.message,
          }),
      ),
    );
    const resp = yield* Effect.tryPromise({
      try: () => sendControlRpc<BrokerControlResponse>(address, { version: 1, op: "capabilities" }),
      catch: (cause) =>
        new ContainerOperationError({
          operation: "restricted_capabilities",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
    return {
      ok: resp.ok,
      meshBrokerApi: resp.mesh_broker_api,
      ops: resp.ops,
      error: resp.error,
    } satisfies BrokerRestrictedProbeResult;
  });

  const modelRevoke = Effect.fn("ContainerBroker.modelRevoke")(function* (input: {
    readonly threadId: ThreadId;
    readonly generation?: number | undefined;
    readonly serverId?: string | undefined;
  }) {
    const resp = yield* rpc({
      op: "model_revoke",
      thread_id: input.threadId,
      ...(input.generation === undefined ? {} : { generation: input.generation }),
      ...(input.serverId === undefined ? {} : { server_id: input.serverId }),
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "model_revoke",
        detail: resp.error ?? resp.error_code ?? "model_revoke failed",
      });
    }
  });

  const c2cBind = Effect.fn("ContainerBroker.c2cBind")(function* (input: BrokerC2CBindInput) {
    if (input.grantId.trim().length === 0) {
      return yield* new ContainerOperationError({
        operation: "c2c_bind",
        detail: "grant_id is required",
      });
    }
    if (input.mode === "local") {
      if (
        !Number.isInteger(input.targetPort) ||
        input.targetPort < 1 ||
        input.targetPort > 65535 ||
        CONTAINER_RESERVED_PORTS.has(input.targetPort)
      ) {
        return yield* new ContainerOperationError({
          operation: "c2c_bind",
          detail: `target port ${input.targetPort} is invalid or reserved`,
        });
      }
    } else {
      if (!C2C_GRANT_ID_HEX_RE.test(input.grantId)) {
        return yield* new ContainerOperationError({
          operation: "c2c_bind",
          detail: "mesh C2C grant_id must be 64 lowercase hexadecimal characters",
        });
      }
      const endpointCheck = MeshPaths.validateUnixSocketPath(input.meshC2cEndpoint, platform);
      if (!endpointCheck.ok) {
        return yield* new ContainerOperationError({
          operation: "c2c_bind",
          detail: endpointCheck.reason,
        });
      }
    }
    const resp = yield* rpc({
      op: "c2c_bind",
      grant_id: input.grantId,
      mode: input.mode,
      source_thread_id: input.sourceThreadId,
      source_generation: input.sourceGeneration,
      ...(input.mode === "local"
        ? {
            target_thread_id: input.targetThreadId,
            target_generation: input.targetGeneration,
            target_port: input.targetPort,
          }
        : {
            mesh_c2c_endpoint: input.meshC2cEndpoint,
          }),
    });
    if (
      !resp.ok ||
      resp.listen_port === undefined ||
      !Number.isInteger(resp.listen_port) ||
      resp.listen_port < 1 ||
      resp.listen_port > 65535
    ) {
      return yield* new ContainerOperationError({
        operation: "c2c_bind",
        detail: resp.error ?? resp.error_code ?? "c2c_bind failed",
      });
    }
    return {
      listenPort: resp.listen_port,
      bulkEpoch: resp.bulk_epoch,
    } satisfies BrokerC2CBindResult;
  });

  const c2cUnbind = Effect.fn("ContainerBroker.c2cUnbind")(function* (input: {
    readonly grantId: string;
  }) {
    const resp = yield* rpc({
      op: "c2c_unbind",
      grant_id: input.grantId,
    });
    if (!resp.ok) {
      if (resp.error_code === "drain_timeout") {
        return { drainTimeout: true };
      }
      return yield* new ContainerOperationError({
        operation: "c2c_unbind",
        detail: resp.error ?? resp.error_code ?? "c2c_unbind failed",
      });
    }
    return { drainTimeout: false };
  });

  const c2cList = Effect.fn("ContainerBroker.c2cList")(function* (input: {
    readonly threadId: ThreadId;
    readonly generation: number;
  }) {
    const resp = yield* rpc({
      op: "c2c_list",
      thread_id: input.threadId,
      generation: input.generation,
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "c2c_list",
        detail: resp.error ?? resp.error_code ?? "c2c_list failed",
      });
    }
    return {
      bulk_epoch: resp.bulk_epoch ?? 0,
      bindings: resp.c2c_bindings ?? [],
    } satisfies BrokerC2CListResult;
  });

  const c2cWatch = (input: {
    readonly threadId: ThreadId;
    readonly generation: number;
  }): Stream.Stream<BrokerC2CWatchFrame, ContainerOperationError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const { header, socket } = yield* openStream<BrokerC2CWatchFrame>({
          op: "c2c_watch",
          thread_id: input.threadId,
          generation: input.generation,
        });
        if (header.ok === false) {
          socket.destroy();
          return yield* new ContainerOperationError({
            operation: "c2c_watch",
            detail: header.error ?? header.error_code ?? "c2c_watch stream rejected",
          });
        }
        return Stream.concat(
          Stream.make(header),
          streamNdjsonSocket<BrokerC2CWatchFrame>(socket, "c2c_watch"),
        );
      }),
    );

  return ContainerBroker.of({
    ensureRunning,
    ping,
    status,
    prepareCA,
    attach,
    detach,
    updatePolicy,
    execStdioSpec,
    openExecStream,
    openPty,
    fsStat,
    fsExists,
    fsReaddir,
    fsRead,
    fsTailOneShot,
    fsTailStream,
    dialLocal,
    previewBind,
    previewUnbind,
    previewList,
    blockedSnapshot,
    watchBlocked,
    onBrokerReset,
    onBrokerReady,
    restrictedSocketPath,
    probeRestrictedSocket,
    modelRevoke,
    c2cBind,
    c2cUnbind,
    c2cList,
    c2cWatch,
  });
});

export const layer = Layer.effect(ContainerBroker, make);

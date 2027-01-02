import type * as NodeNet from "node:net";

import { ContainerOperationError } from "@noli/contracts/containers";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ContainerBroker from "./ContainerBroker.ts";

const DEFAULT_EXEC_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;

export interface ContainerExecCommandOutput {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
  readonly stdoutTruncated: boolean;
  readonly stderrTruncated: boolean;
}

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

// oxlint-disable effecttsgo/node-builtin-import -- stands in for a node:net socket, so it is a Node stream.
/** A broker `exec_stdio` socket that answers from a function, over the real frame protocol. */
import type * as NodeNet from "node:net";
import * as NodeStream from "node:stream";

import * as ContainerBroker from "./ContainerBroker.ts";

const STDOUT_FRAME_BYTES = 1024 * 1024;

export interface FakeExecResult {
  readonly exitCode?: number;
  readonly stdout?: string;
  readonly stderr?: string;
}

/** `run` gets what the caller wrote to the command's input. Null never answers. */
export const fakeExecSocket = (run: (stdin: string) => FakeExecResult | null): NodeNet.Socket => {
  const decoder = new ContainerBroker.ExecFrameDecoder();
  const input: Array<Buffer> = [];
  const socket = new NodeStream.Duplex({
    read: () => {},
    write: (chunk: Buffer, _encoding, done) => {
      for (const frame of decoder.push(chunk)) {
        if (frame.kind === ContainerBroker.EXEC_FRAME_STDIN) input.push(frame.payload);
        if (frame.kind !== ContainerBroker.EXEC_FRAME_EOF) continue;
        const result = run(Buffer.concat(input).toString("utf8"));
        if (result === null) continue;
        const exit = Buffer.alloc(4);
        exit.writeUInt32BE(result.exitCode ?? 0);
        const stdout = Buffer.from(result.stdout ?? "");
        const frames: Array<Buffer> = [];
        for (let offset = 0; offset < stdout.length; offset += STDOUT_FRAME_BYTES) {
          frames.push(
            ContainerBroker.encodeExecFrame(
              ContainerBroker.EXEC_FRAME_STDOUT,
              stdout.subarray(offset, offset + STDOUT_FRAME_BYTES),
            ),
          );
        }
        socket.push(
          Buffer.concat([
            ...frames,
            ContainerBroker.encodeExecFrame(
              ContainerBroker.EXEC_FRAME_STDERR,
              Buffer.from(result.stderr ?? ""),
            ),
            ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EXIT, exit),
          ]),
        );
      }
      done();
    },
  });
  return socket as unknown as NodeNet.Socket;
};

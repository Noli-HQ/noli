import * as NodeNet from "node:net";

import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as MeshControl from "./MeshControl.ts";
import { meshEndpointAddress } from "./meshEndpoint.ts";

const MAX_REPLY_BYTES = 1 << 20;
/** The helper's own ceiling for reaching a container on another machine is 15 seconds. */
const DIAL_TIMEOUT = "30 seconds";
const CONTAINER_SSH_API = 1;

const THREAD_SLUG = /^[0-9a-f]{24}$/;

/** What `containerThreadSlug` makes of a thread id: the only form that reaches a command line. */
export const isContainerThreadSlug = (value: string): boolean => THREAD_SLUG.test(value);

const decodeReply = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Union([
      Schema.Struct({
        ok: Schema.Literal(true),
        value: Schema.Struct({
          container_ssh_api: Schema.Number,
          instance_id: Schema.String,
          target_slug: Schema.String,
        }),
      }),
      Schema.Struct({ ok: Schema.Literal(false), error: Schema.String }),
    ]),
  ),
);

/**
 * One request line, one reply line; what follows it belongs to the SSH stream and is put back.
 * `opened` gets the socket as soon as there is one, for the caller to close on any way out.
 */
const exchange = (address: string, request: object, opened: (socket: NodeNet.Socket) => void) =>
  Effect.callback<
    { readonly line: string; readonly socket: NodeNet.Socket },
    MeshControl.MeshControlError
  >((resume) => {
    const socket = NodeNet.createConnection(address);
    opened(socket);
    let received = Buffer.alloc(0);
    const fail = (cause: unknown) => {
      socket.destroy();
      resume(Effect.fail(new MeshControl.MeshHelperUnavailableError({ cause })));
    };
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if ((newline < 0 ? received.length : newline) > MAX_REPLY_BYTES) {
        socket.destroy();
        resume(Effect.fail(new MeshControl.MeshHelperProtocolError({})));
        return;
      }
      if (newline < 0) return;
      socket.off("data", onData);
      socket.off("error", fail);
      socket.off("close", fail);
      socket.pause();
      const rest = received.subarray(newline + 1);
      if (rest.length > 0) socket.unshift(rest);
      resume(Effect.succeed({ line: received.subarray(0, newline).toString("utf8"), socket }));
    };
    socket.once("connect", () => socket.write(`${JSON.stringify(request)}\n`));
    socket.on("data", onData);
    socket.once("error", fail);
    socket.once("close", fail);
    return Effect.sync(() => socket.destroy());
  });

/**
 * One SSH stream to a thread's container, on this machine or a paired one. The helper has to name
 * the machine and the container it bound before a byte is relayed, and nothing here ever falls
 * back to `ssh_dial`, which would hand an editor the machine itself.
 */
export const dialContainerSsh = Effect.fn("containerSshDial.dial")(function* (
  controlPath: string,
  instanceId: string,
  threadSlug: string,
) {
  if (!isContainerThreadSlug(threadSlug)) {
    return yield* new MeshControl.MeshHelperRejectedError({
      detail: "That is not a container's SSH name.",
    });
  }
  let opened: NodeNet.Socket | undefined;
  return yield* Effect.gen(function* () {
    const { line, socket } = yield* meshEndpointAddress(controlPath).pipe(
      Effect.mapError((cause) => new MeshControl.MeshHelperUnavailableError({ cause })),
      Effect.flatMap((address) =>
        exchange(
          address,
          {
            op: "ssh_container_dial",
            instance_id: instanceId,
            payload: { target_slug: threadSlug },
          },
          (created) => {
            opened = created;
          },
        ),
      ),
      Effect.timeoutOrElse({
        duration: DIAL_TIMEOUT,
        orElse: () => Effect.fail(new MeshControl.MeshHelperUnavailableError({})),
      }),
    );
    const reply = yield* decodeReply(line).pipe(
      Effect.mapError((cause) => new MeshControl.MeshHelperProtocolError({ cause })),
    );
    if (!reply.ok) {
      const refusal = MeshControl.helperRefusal(reply.error);
      return yield* MeshControl.isUnsupportedControlError(refusal)
        ? new MeshControl.MeshHelperRejectedError({
            detail:
              "The running Noli Mesh helper is too old to reach containers. Update or restart Noli, then try again.",
          })
        : refusal;
    }
    const { value } = reply;
    if (
      value.container_ssh_api !== CONTAINER_SSH_API ||
      value.instance_id !== instanceId ||
      value.target_slug !== threadSlug
    ) {
      return yield* new MeshControl.MeshHelperProtocolError({});
    }
    return socket;
  }).pipe(
    // Interrupted too: nobody would be left to close it.
    Effect.onError(() => Effect.sync(() => opened?.destroy())),
  );
});

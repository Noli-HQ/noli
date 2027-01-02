// oxlint-disable effecttsgo/node-builtin-import -- the SSH proxy pipes raw node:net sockets and checks absolute paths.
import * as NodePath from "node:path";
import type * as NodeNet from "node:net";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import { dialContainerSsh, isContainerThreadSlug } from "./containerSshDial.ts";
import * as MeshControl from "./MeshControl.ts";
import * as MeshPaths from "./MeshPaths.ts";

const INSTANCE_ID = /^[0-9a-f]{64}$/;

const containerArgs = (threadSlug: string | undefined) =>
  threadSlug === undefined ? [] : ["--container", threadSlug];

/**
 * The CLI arguments OpenSSH's ProxyCommand runs to reach a machine's SSH service, or with
 * `threadSlug` the container of one thread on it.
 */
export const sshProxyArgs = (controlPath: string, instanceId: string, threadSlug?: string) => [
  "mesh",
  "ssh-proxy",
  "--control",
  controlPath,
  ...containerArgs(threadSlug),
  instanceId,
];

/** The same for the helper itself: Mesh Core 0.2.3+, or `reportsContainerSsh` for a container. */
export const sshStdioArgs = (controlPath: string, instanceId: string, threadSlug?: string) => [
  "ssh-stdio",
  "--control",
  controlPath,
  ...containerArgs(threadSlug),
  instanceId,
];

/**
 * The control socket, machine and container named after `mesh ssh-proxy`, or undefined. Only the
 * helper's own absolute socket, a canonical instance id and a thread's slug, in the one order
 * `sshProxyArgs` writes: nothing here names an address, and a container asked for in any other way
 * is refused, never taken for its machine.
 */
export const parseSshProxyArgs = (args: ReadonlyArray<string>) => {
  const [flag, controlPath, ...target] = args;
  if (flag !== "--control" || controlPath === undefined || !NodePath.isAbsolute(controlPath)) {
    return undefined;
  }
  const inContainer = target[0] === "--container";
  const [instanceId, ...rest] = inContainer ? target.slice(2) : target;
  if (instanceId === undefined || !INSTANCE_ID.test(instanceId) || rest.length > 0) {
    return undefined;
  }
  if (!inContainer) return { controlPath, instanceId };
  const threadSlug = target[1]!;
  return isContainerThreadSlug(threadSlug) ? { controlPath, instanceId, threadSlug } : undefined;
};

/** The SSH stream broke before the paired server closed it. */
export class SshProxyStreamError extends Schema.TaggedError<SshProxyStreamError>()(
  "SshProxyStreamError",
  { code: Schema.String },
) {
  override get message(): string {
    return `The Noli Mesh SSH stream to the paired machine broke (${this.code}).`;
  }
}

/**
 * Bridges this process's standard input and output to a dialled SSH stream until the stream
 * closes. End of input half-closes the stream so the server still sends what it owes; the
 * stream closing ends the process even while input stays open, once its output is flushed.
 */
const relayStdio = (socket: NodeNet.Socket) =>
  Effect.callback<void, SshProxyStreamError>((resume) => {
    const { stdin, stdout } = process;
    let broken: SshProxyStreamError | undefined;
    socket.pipe(stdout, { end: false });
    // A Windows pipe has no half-close: Node flushes it, then closes it once nothing arrives. SSH
    // ends a session's input with its own message, so OpenSSH closes this one only when it is done.
    stdin.pipe(socket);
    socket.on("error", (error: NodeJS.ErrnoException) => {
      broken ??= new SshProxyStreamError({ code: error.code ?? error.name });
      socket.destroy();
    });
    // OpenSSH closed its end: nothing more can be delivered.
    stdout.on("error", () => socket.destroy());
    socket.once("close", () => {
      stdin.unpipe(socket);
      stdin.destroy();
      // An empty write's callback runs once everything written before it is flushed.
      stdout.write("", () => resume(broken === undefined ? Effect.void : Effect.fail(broken)));
    });
    // The dial hands the socket over paused.
    socket.resume();
    return Effect.sync(() => socket.destroy());
  });

/**
 * `mesh ssh-proxy`: one SSH connection to a paired server through the helper's `ssh_dial`, or to
 * one thread's container through its `ssh_container_dial`.
 */
export const sshProxy = (controlPath: string, instanceId: string, threadSlug?: string) =>
  (threadSlug === undefined
    ? MeshControl.MeshControl.pipe(Effect.flatMap((control) => control.sshDial(instanceId)))
    : dialContainerSsh(controlPath, instanceId, threadSlug)
  ).pipe(
    Effect.flatMap(relayStdio),
    Effect.provide(
      MeshControl.layer.pipe(
        Layer.provide(
          Layer.succeed(
            MeshPaths.MeshPaths,
            MeshPaths.MeshPaths.of({
              stateDir: "",
              controlPath,
              ingressPath: "",
            }),
          ),
        ),
      ),
    ),
  );

/** The fast path: OpenSSH starts one of these per connection, so it skips the full CLI. */
export async function runSshProxy(args: ReadonlyArray<string>): Promise<void> {
  const { stderr } = process;
  const parsed = parseSshProxyArgs(args);
  if (parsed === undefined) {
    stderr.write(
      "mesh ssh-proxy requires --control <absolute socket path> [--container <thread slug>] <instance id>.\n",
    );
    process.exitCode = 2;
    return;
  }
  await Effect.runPromise(
    sshProxy(parsed.controlPath, parsed.instanceId, parsed.threadSlug).pipe(
      Effect.catch((error) =>
        Effect.sync(() => {
          stderr.write(`${error.message}\n`);
          process.exitCode = 1;
        }),
      ),
    ),
  );
}

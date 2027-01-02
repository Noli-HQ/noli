// oxlint-disable effecttsgo/node-builtin-import -- plays the broker on a real control socket.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { expect, it } from "@effect/vitest";
import { ThreadId } from "@noli/contracts/baseSchemas";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";

import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPreviews from "./ContainerPreviews.ts";

interface Request {
  readonly op: string;
  readonly thread_id: string;
  readonly port: number;
}

const thread = ThreadId.make("thread:one");
const other = ThreadId.make("thread:two");

/** Answers each control request as the broker does, and echoes what a dialled stream carries. */
const startBroker = (
  answer: (request: Request) => object = ({ op, thread_id, port }) =>
    op === "preview_bind"
      ? {
          ok: true,
          preview: {
            thread_id,
            container_port: port,
            host: ContainerPreviews.containerPreviewHost(ThreadId.make(thread_id)),
            host_port: 40_000 + (port % 1000),
            url: "http://ignored",
          },
        }
      : { ok: true },
) =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-pv-"));
      const paths = ContainerPaths.deriveContainerPaths({
        platform: HostProcess.Platform.defaultValue(),
        stateDir: root,
        runtimeDir: root,
      });
      NodeFS.mkdirSync(NodePath.dirname(paths.controlSocketPath), { recursive: true });
      const requests: Array<string> = [];
      const sockets = new Set<NodeNet.Socket>();
      const server = NodeNet.createServer((socket) => {
        sockets.add(socket);
        socket.on("close", () => sockets.delete(socket)).on("error", () => undefined);
        let line = "";
        const onData = (chunk: Buffer) => {
          line += chunk.toString("utf8");
          if (!line.includes("\n")) return;
          socket.off("data", onData);
          const request = JSON.parse(line) as Request;
          requests.push(`${request.op}:${request.port}`);
          const reply = `${JSON.stringify(answer(request))}\n`;
          if (request.op !== "dial_local") return void socket.write(reply);
          // The reply arrives in pieces, the last one with the stream's first bytes behind it.
          socket.write(reply.slice(0, 4));
          setImmediate(() =>
            socket.write(Buffer.concat([Buffer.from(reply.slice(4)), Buffer.from([0xff, 0, 1])])),
          );
          socket.on("data", (data: Buffer) => socket.write(data));
        };
        socket.on("data", onData);
      });
      await new Promise<void>((resolve) => server.listen(paths.controlSocketPath, resolve));
      return { root, server, sockets, requests, paths };
    }),
    ({ root, server, sockets, paths }) =>
      Effect.promise(async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
        NodeFS.rmSync(root, { recursive: true, force: true });
        NodeFS.rmSync(NodePath.dirname(paths.controlSocketPath), { recursive: true, force: true });
      }),
  ).pipe(
    Effect.map((broker) => ({
      requests: broker.requests,
      layer: ContainerPreviews.layer.pipe(
        Layer.provide(ContainerPreviews.layerBrokerSocket),
        Layer.provide(Layer.succeed(ContainerPaths.ContainerPaths, broker.paths)),
      ),
    })),
  );

const code = <A>(effect: Effect.Effect<A, ContainerPreviews.ContainerPreviewError, Scope.Scope>) =>
  effect.pipe(
    Effect.flip,
    Effect.map((error) => error.code),
  );

it.live("serves a container port at the thread's own origin and nowhere else", () =>
  Effect.gen(function* () {
    const broker = yield* startBroker();
    yield* Effect.gen(function* () {
      const previews = yield* ContainerPreviews.ContainerPreviews;
      const one = yield* previews.bind({ threadId: thread, port: 3000 });
      const two = yield* previews.bind({ threadId: other, port: 3000 });
      expect(one.host).toMatch(/^[0-9a-f]{24}\.localhost$/);
      expect(one.url).toBe(`http://${one.host}:${one.hostPort}`);
      expect(two.host).not.toBe(one.host);
      expect(yield* previews.bind({ threadId: thread, port: 3000 })).toEqual(one);
      expect(broker.requests).toEqual(["preview_bind:3000", "preview_bind:3000"]);

      expect(previews.isOwnOrigin(thread, one.host.toUpperCase(), one.hostPort)).toBe(true);
      // Every `.localhost` name reaches this machine, so its port must be one of the previews too.
      expect(previews.isOwnOrigin(thread, one.host, 3773)).toBe(false);
      expect(previews.isOwnOrigin(thread, "localhost", one.hostPort)).toBe(false);
      expect(previews.isOwnOrigin(thread, two.host, two.hostPort)).toBe(false);

      for (const port of [0, 65_536, 1.5]) {
        expect(yield* code(previews.bind({ threadId: thread, port }))).toBe("invalid_port");
      }
      expect(yield* code(previews.dial({ threadId: thread, port: 18_081 }))).toBe("reserved_port");
      for (let port = 3001; port < 3016; port++) yield* previews.bind({ threadId: thread, port });
      expect(yield* code(previews.bind({ threadId: thread, port: 3016 }))).toBe(
        "preview_limit_exceeded",
      );
    }).pipe(Effect.provide(broker.layer));
  }).pipe(Effect.scoped),
);

it.live("refuses a preview the broker reports for another origin", () =>
  Effect.gen(function* () {
    const broker = yield* startBroker(({ op }) =>
      op === "preview_bind"
        ? {
            ok: true,
            preview: {
              thread_id: thread,
              container_port: 3000,
              host: "localhost",
              host_port: 3773,
            },
          }
        : { ok: true },
    );
    yield* Effect.gen(function* () {
      const previews = yield* ContainerPreviews.ContainerPreviews;
      expect(yield* code(previews.bind({ threadId: thread, port: 3000 }))).toBe(
        "broker_unavailable",
      );
      expect(previews.list(thread)).toEqual([]);
      expect(broker.requests).toEqual(["preview_bind:3000", "preview_unbind:3000"]);
    }).pipe(Effect.provide(broker.layer));
  }).pipe(Effect.scoped),
);

it.live("a tunnel loses no byte, and its budget comes back when it closes", () =>
  Effect.gen(function* () {
    const broker = yield* startBroker();
    yield* Effect.gen(function* () {
      const previews = yield* ContainerPreviews.ContainerPreviews;
      const received: Array<number> = [];
      yield* Effect.gen(function* () {
        const { reader, writer } = yield* previews.dial({ threadId: thread, port: 5173 });
        const readTo = Effect.fnUntraced(function* (length: number) {
          while (received.length < length) {
            for (const chunk of yield* reader.pull) {
              received.push(...(typeof chunk === "string" ? Buffer.from(chunk) : chunk));
            }
          }
        });
        yield* readTo(3);
        yield* writer.write(Uint8Array.of(9, 8));
        yield* readTo(5);
      }).pipe(Effect.scoped);
      expect(received).toEqual([0xff, 0, 1, 9, 8]);

      const scope = yield* Scope.make();
      const dial = (threadId: ThreadId) =>
        previews.dial({ threadId, port: 5173 }).pipe(Scope.provide(scope));
      yield* Effect.replicateEffect(dial(thread), 32);
      expect(yield* code(previews.dial({ threadId: thread, port: 5173 }))).toBe(
        "stream_limit_exceeded",
      );
      yield* Effect.replicateEffect(dial(other), 32);
      expect(
        yield* code(previews.dial({ threadId: ThreadId.make("thread:three"), port: 5173 })),
      ).toBe("stream_limit_exceeded");
      yield* Scope.close(scope, Exit.void);
      yield* previews.dial({ threadId: thread, port: 5173 }).pipe(Effect.scoped);
    }).pipe(Effect.provide(broker.layer));
  }).pipe(Effect.scoped),
);

it.effect("what an earlier container's preview was waiting for never touches the next one's", () =>
  Effect.gen(function* () {
    const asked = yield* Queue.unbounded<{
      readonly op: string;
      readonly answer: Deferred.Deferred<void>;
    }>();
    const unbound: Array<number> = [];
    const broker = Layer.succeed(
      ContainerPreviews.ContainerPreviewBroker,
      ContainerPreviews.ContainerPreviewBroker.of({
        open: ({ op, port }) =>
          Effect.gen(function* () {
            if (op === "preview_unbind") unbound.push(port);
            else {
              const answer = yield* Deferred.make<void>();
              yield* Queue.offer(asked, { op, answer });
              yield* Deferred.await(answer);
            }
            const preview = {
              thread_id: thread,
              container_port: port,
              host: ContainerPreviews.containerPreviewHost(thread),
              host_port: 40_000,
            };
            return { reply: { ok: true, preview }, socket: new NodeNet.Socket() };
          }),
      }),
    );
    yield* Effect.gen(function* () {
      const previews = yield* ContainerPreviews.ContainerPreviews;
      const fork = <A>(effect: Effect.Effect<A, ContainerPreviews.ContainerPreviewError>) =>
        effect.pipe(Effect.result, Effect.forkChild({ startImmediately: true }));
      const bind = previews.bind({ threadId: thread, port: 3000 });
      const closed = { _tag: "Failure", failure: { code: "container_closed" } };

      // The thread's next container asks for the port before the broker answers the first.
      const first = yield* fork(bind);
      const firstAsk = yield* Queue.take(asked);
      yield* previews.closeThread(thread);
      const second = yield* fork(bind);
      const secondAsk = yield* Queue.take(asked);
      yield* Deferred.succeed(firstAsk.answer, undefined);
      expect(yield* Fiber.join(first)).toMatchObject(closed);
      yield* Deferred.succeed(secondAsk.answer, undefined);
      expect(yield* Fiber.join(second)).toMatchObject({ _tag: "Success" });
      expect(unbound).toEqual([]);
      expect(previews.list(thread)).toHaveLength(1);

      // Same race when the replacement completes first and reuses the same host port.
      yield* previews.closeThread(thread);
      unbound.length = 0;
      const stale = yield* fork(bind);
      const staleAsk = yield* Queue.take(asked);
      yield* previews.closeThread(thread);
      const replacement = yield* fork(bind);
      const replacementAsk = yield* Queue.take(asked);
      yield* Deferred.succeed(replacementAsk.answer, undefined);
      expect(yield* Fiber.join(replacement)).toMatchObject({ _tag: "Success" });
      yield* Deferred.succeed(staleAsk.answer, undefined);
      expect(yield* Fiber.join(stale)).toMatchObject(closed);
      expect(unbound).toEqual([]);
      expect(previews.list(thread)).toHaveLength(1);

      // With no next container, a late listener is closed again.
      yield* previews.closeThread(thread);
      const alone = yield* fork(bind);
      const aloneAsk = yield* Queue.take(asked);
      yield* previews.closeThread(thread);
      yield* Deferred.succeed(aloneAsk.answer, undefined);
      expect(yield* Fiber.join(alone)).toMatchObject(closed);
      expect(unbound).toEqual([3000, 3000]);

      const dialled = yield* fork(
        previews.dial({ threadId: thread, port: 3000 }).pipe(Effect.scoped),
      );
      const dialAsk = yield* Queue.take(asked);
      yield* previews.closeThread(thread);
      yield* Deferred.succeed(dialAsk.answer, undefined);
      expect(yield* Fiber.join(dialled)).toMatchObject(closed);
    }).pipe(Effect.provide(ContainerPreviews.layer.pipe(Layer.provide(broker))));
  }),
);

it.live("closing a thread ends its previews and viewers at once, and no other thread's", () =>
  Effect.gen(function* () {
    const broker = yield* startBroker();
    yield* Effect.gen(function* () {
      const previews = yield* ContainerPreviews.ContainerPreviews;
      const preview = yield* previews.bind({ threadId: thread, port: 3000 });
      yield* previews.bind({ threadId: other, port: 3000 });
      const viewer = yield* Effect.flatten(previews.watchClosed(thread)).pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      const otherViewer = yield* Effect.flatten(previews.watchClosed(other)).pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      yield* previews.closeThread(thread);
      yield* Fiber.join(viewer);
      expect(otherViewer.pollUnsafe()).toBeUndefined();
      expect(previews.list(thread)).toEqual([]);
      expect(previews.isOwnOrigin(thread, preview.host, preview.hostPort)).toBe(false);
      expect(previews.list(other)).toHaveLength(1);
      expect(broker.requests.at(-1)).toBe("preview_unbind:3000");
      // The next container of the thread starts clean.
      yield* previews.bind({ threadId: thread, port: 3000 });
      expect(previews.list(thread)).toHaveLength(1);
    }).pipe(Effect.provide(broker.layer));
  }).pipe(Effect.scoped),
);

it.effect(
  "invalidates all cached bindings and wakes all watchers on broker reset without unbinding the dead broker",
  () =>
    Effect.gen(function* () {
      const resetListeners = new Set<() => void>();
      const ops: Array<string> = [];
      let nextHostPort = 42_000;
      const broker = Layer.succeed(
        ContainerPreviews.ContainerPreviewBroker,
        ContainerPreviews.ContainerPreviewBroker.of({
          open: ({ op, thread_id, port }) =>
            Effect.sync(() => {
              ops.push(`${op}:${thread_id}:${port}`);
              return {
                reply: {
                  ok: true,
                  preview: {
                    thread_id,
                    container_port: port,
                    host: ContainerPreviews.containerPreviewHost(thread_id),
                    host_port: nextHostPort++,
                  },
                },
                socket: new NodeNet.Socket(),
              };
            }),
          onBrokerReset: (listener) =>
            Effect.acquireRelease(
              Effect.sync(() => {
                resetListeners.add(listener);
              }),
              () =>
                Effect.sync(() => {
                  resetListeners.delete(listener);
                }),
            ),
        }),
      );

      yield* Effect.gen(function* () {
        const previews = yield* ContainerPreviews.ContainerPreviews;
        const first = yield* previews.bind({ threadId: thread, port: 3000 });
        const second = yield* previews.bind({ threadId: other, port: 5173 });
        const viewerA = yield* Effect.flatten(previews.watchClosed(thread)).pipe(
          Effect.forkScoped({ startImmediately: true }),
        );
        const viewerB = yield* Effect.flatten(previews.watchClosed(other)).pipe(
          Effect.forkScoped({ startImmediately: true }),
        );

        expect(previews.isOwnOrigin(thread, first.host, first.hostPort)).toBe(true);
        expect(previews.isOwnOrigin(other, second.host, second.hostPort)).toBe(true);

        // Simulate broker process exit/restart.
        for (const listener of resetListeners) listener();
        yield* Fiber.join(viewerA);
        yield* Fiber.join(viewerB);

        expect(previews.list(thread)).toEqual([]);
        expect(previews.list(other)).toEqual([]);
        expect(previews.isOwnOrigin(thread, first.host, first.hostPort)).toBe(false);
        expect(previews.isOwnOrigin(other, second.host, second.hostPort)).toBe(false);
        // Never calls preview_unbind on the dead broker.
        expect(ops).toEqual([`preview_bind:${thread}:3000`, `preview_bind:${other}:5173`]);
      }).pipe(Effect.provide(ContainerPreviews.layer.pipe(Layer.provide(broker))));
    }).pipe(Effect.scoped),
);

/**
 * Local previews of a container's dev servers. A container publishes no port: the broker listens
 * at `http://<slug>.localhost:<port>` for this machine, and carries raw connections for others.
 */
import * as NodeNet from "node:net";

import * as NodeSocket from "@effect/platform-node/NodeSocket";
import type { ThreadId } from "@noli/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import type * as Socket from "effect/socket/Socket";

import { meshEndpointAddress } from "../mesh/meshEndpoint.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

/** The broker's own limit, kept here too so a busy container is refused without a round trip. */
const MAX_BINDINGS_PER_THREAD = 16;
/** Half of the broker's streams per container; the others stay for its local previews. */
const MAX_TUNNELS_PER_THREAD = 32;
const MAX_TUNNELS = 64;
/** The bridge's egress proxy, MCP and Git gateway: the container's way out, not a dev server. */
const RESERVED_PORTS: ReadonlySet<number> = new Set([18_080, 18_081, 18_082]);
/** Above the broker's own 6 seconds, so its answer names the reason. */
const REPLY_TIMEOUT_MS = 8_000;
const REPLY_LIMIT_BYTES = 64 * 1024;
/** Server v2 §9.2: Node pauses tunnel reads once 256 KiB is queued toward the container. */
const CONTAINER_SEND_HIGH_WATER_BYTES = 256 * 1024;
const CLOSE_TIMEOUT = "2 seconds";

const ERROR_CODES = [
  "not_attached",
  "invalid_port",
  "reserved_port",
  "preview_limit_exceeded",
  "stream_limit_exceeded",
  "bulk_lane_unavailable",
  "bind_failed",
  "dial_failed",
  "dial_timeout",
  /** The container was stopped, rebuilt or deleted while the request ran. */
  "container_closed",
  /** The broker did not answer, or answered something that is not this preview. */
  "broker_unavailable",
] as const;
const ErrorCode = Schema.Literals(ERROR_CODES);
type ErrorCode = typeof ErrorCode.Type;
const isErrorCode = Schema.is(ErrorCode);

export class ContainerPreviewError extends Schema.TaggedError<ContainerPreviewError>()(
  "ContainerPreviewError",
  { code: ErrorCode, port: Schema.Number, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    switch (this.code) {
      case "preview_limit_exceeded":
      case "stream_limit_exceeded":
        return "Too many previews of this container are open. Close one and try again.";
      case "invalid_port":
      case "reserved_port":
        return `Port ${this.port} cannot be previewed.`;
      case "not_attached":
      case "container_closed":
        return "This thread's container is not running.";
      case "dial_failed":
      case "dial_timeout":
        return `Nothing in the container answered on port ${this.port}.`;
      case "bulk_lane_unavailable":
      case "bind_failed":
      case "broker_unavailable":
        return "The container broker could not open this preview.";
    }
  }
}

const BrokerReply = Schema.Struct({
  ok: Schema.Boolean,
  error_code: Schema.optional(Schema.String),
  preview: Schema.optional(
    Schema.Struct({
      thread_id: Schema.String,
      container_port: Schema.Int,
      host: Schema.String,
      host_port: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_535 })),
    }),
  ),
});
type BrokerReply = typeof BrokerReply.Type;
const decodeReply = Schema.decodeUnknownOption(Schema.fromJsonString(BrokerReply));

export interface PreviewBrokerRequest {
  readonly op: "preview_bind" | "preview_unbind" | "dial_local";
  readonly thread_id: ThreadId;
  readonly port: number;
}

/** The broker operations previews use, over its control socket. */
export class ContainerPreviewBroker extends Context.Service<
  ContainerPreviewBroker,
  {
    /**
     * Sends one request and reads its reply line. The socket is handed over paused, with any bytes
     * that came behind the reply put back, and closes with the scope.
     */
    readonly open: (
      request: PreviewBrokerRequest,
    ) => Effect.Effect<
      { readonly reply: BrokerReply; readonly socket: NodeNet.Socket },
      ContainerPreviewError,
      Scope.Scope
    >;
    /** Invoked whenever the broker process exits or restarts, invalidating all bound ports. */
    readonly onBrokerReset?: (listener: () => void) => Effect.Effect<void, never, Scope.Scope>;
  }
>()("noli/containers/ContainerPreviews/ContainerPreviewBroker") {}

const readReply = (address: string, request: PreviewBrokerRequest) =>
  Effect.callback<
    { readonly reply: BrokerReply; readonly socket: NodeNet.Socket },
    ContainerPreviewError
  >((resume) => {
    const socket = NodeNet.createConnection(address);
    let received = Buffer.alloc(0);
    const stop = () => {
      // Paused first: a flowing socket would drop what arrives while nobody listens.
      socket.pause();
      socket.setTimeout(0);
      socket.off("data", onData).off("error", onEnd).off("close", onEnd).off("timeout", onEnd);
      // The next reader brings its own listener; until then an error must not end the process.
      socket.on("error", () => undefined);
    };
    const fail = (cause?: unknown) => {
      stop();
      socket.destroy();
      resume(
        Effect.fail(
          new ContainerPreviewError({ code: "broker_unavailable", port: request.port, cause }),
        ),
      );
    };
    const onEnd = (cause?: unknown) => fail(cause);
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const end = received.indexOf(0x0a);
      if (end === -1) {
        if (received.length > REPLY_LIMIT_BYTES) fail();
        return;
      }
      const reply = decodeReply(received.subarray(0, end).toString("utf8"));
      if (Option.isNone(reply)) return fail();
      stop();
      const rest = received.subarray(end + 1);
      if (rest.length > 0) socket.unshift(rest);
      resume(Effect.succeed({ reply: reply.value, socket }));
    };
    socket.setTimeout(REPLY_TIMEOUT_MS);
    socket.on("data", onData).on("error", onEnd).on("close", onEnd).on("timeout", onEnd);
    socket.once("connect", () => socket.write(`${JSON.stringify(request)}\n`));
    return Effect.sync(() => {
      stop();
      socket.destroy();
    });
  });

export const layerBrokerSocket = Layer.effect(
  ContainerPreviewBroker,
  Effect.gen(function* () {
    const paths = yield* ContainerPaths.ContainerPaths;
    const broker = yield* Effect.serviceOption(ContainerBroker.ContainerBroker);
    return ContainerPreviewBroker.of({
      open: Effect.fn("ContainerPreviewBroker.open")(function* (request) {
        const address = yield* meshEndpointAddress(paths.controlSocketPath).pipe(
          Effect.mapError(
            (cause) =>
              new ContainerPreviewError({ code: "broker_unavailable", port: request.port, cause }),
          ),
        );
        return yield* Effect.acquireRelease(readReply(address, request), ({ socket }) =>
          Effect.sync(() => socket.destroy()),
        );
      }),
      ...(Option.isSome(broker) && broker.value.onBrokerReset !== undefined
        ? { onBrokerReset: broker.value.onBrokerReset }
        : {}),
    });
  }),
);

export interface ContainerPreview {
  readonly threadId: ThreadId;
  readonly containerPort: number;
  readonly host: string;
  readonly hostPort: number;
  readonly url: string;
}

/** The one host name a thread's previews answer to, so threads never share cookies or an origin. */
export const containerPreviewHost = (threadId: ThreadId) =>
  `${ContainerPaths.containerThreadSlug(threadId)}.localhost`;

export class ContainerPreviews extends Context.Service<
  ContainerPreviews,
  {
    /** Serves a container port on this machine. Binding it again gives the same preview. */
    readonly bind: (input: {
      readonly threadId: ThreadId;
      readonly port: number;
    }) => Effect.Effect<ContainerPreview, ContainerPreviewError>;
    readonly unbind: (input: {
      readonly threadId: ThreadId;
      readonly port: number;
    }) => Effect.Effect<void>;
    readonly list: (threadId: ThreadId) => ReadonlyArray<ContainerPreview>;
    /** Whether an address is one of the thread's own previews: all its pages may reach here. */
    readonly isOwnOrigin: (threadId: ThreadId, host: string, port: number) => boolean;
    /** A raw connection to a container port, for a viewer on another machine. */
    readonly dial: (input: { readonly threadId: ThreadId; readonly port: number }) => Effect.Effect<
      {
        readonly reader: Socket.Reader;
        readonly writer: Socket.Writer;
        /** Waits while buffered bytes toward the container exceed the 256 KiB budget. */
        readonly drained: Effect.Effect<void>;
      },
      ContainerPreviewError,
      Scope.Scope
    >;
    /**
     * Subscribes now. The returned effect completes when the thread's previews close, and whatever
     * shows one ends with it.
     */
    readonly watchClosed: (
      threadId: ThreadId,
    ) => Effect.Effect<Effect.Effect<void>, never, Scope.Scope>;
    /**
     * Closes every preview and tunnel of a thread at once: its container is stopping, settled,
     * archived, deleted, rebuilt or tainted.
     */
    readonly closeThread: (threadId: ThreadId) => Effect.Effect<void>;
    /**
     * Drops every cached preview binding across all threads and wakes all watchers (e.g. when
     * the broker exits or restarts) without contacting the dead broker.
     */
    readonly invalidateAll?: Effect.Effect<void>;
  }
>()("noli/containers/ContainerPreviews") {}

interface ThreadPreviews {
  readonly bound: Map<number, ContainerPreview>;
  readonly watchers: Set<Deferred.Deferred<void>>;
  tunnels: number;
  /** Ports the broker has not answered for yet, with how many asked. */
  readonly pending: Map<number, number>;
  /** Set when the container closed, for work that began before. */
  closed: boolean;
}

const make = Effect.gen(function* () {
  const broker = yield* ContainerPreviewBroker;
  const threads = new Map<ThreadId, ThreadPreviews>();
  let tunnels = 0;

  const invalidateAllSync = () => {
    const snapshot = [...threads.values()];
    threads.clear();
    for (const previews of snapshot) {
      previews.closed = true;
      previews.bound.clear();
      for (const closed of previews.watchers) Deferred.doneUnsafe(closed, Effect.void);
    }
  };

  if (broker.onBrokerReset !== undefined) {
    yield* broker.onBrokerReset(invalidateAllSync);
  }

  const previewsOf = (threadId: ThreadId) => {
    let previews = threads.get(threadId);
    if (previews === undefined) {
      previews = {
        bound: new Map(),
        watchers: new Set(),
        tunnels: 0,
        pending: new Map(),
        closed: false,
      };
      threads.set(threadId, previews);
    }
    return previews;
  };
  const forgetEmpty = (threadId: ThreadId, previews: ThreadPreviews) => {
    if (
      threads.get(threadId) === previews &&
      previews.bound.size === 0 &&
      previews.watchers.size === 0 &&
      previews.tunnels === 0 &&
      previews.pending.size === 0
    ) {
      threads.delete(threadId);
    }
  };

  const checkPort = (port: number) =>
    !Number.isInteger(port) || port < 1 || port > 65_535
      ? Effect.fail(new ContainerPreviewError({ code: "invalid_port", port }))
      : RESERVED_PORTS.has(port)
        ? Effect.fail(new ContainerPreviewError({ code: "reserved_port", port }))
        : Effect.void;

  const requireOk = (reply: BrokerReply, port: number) =>
    reply.ok
      ? Effect.void
      : Effect.fail(
          new ContainerPreviewError({
            code: isErrorCode(reply.error_code) ? reply.error_code : "broker_unavailable",
            port,
          }),
        );

  const release = (threadId: ThreadId, port: number) =>
    broker.open({ op: "preview_unbind", thread_id: threadId, port }).pipe(
      Effect.scoped,
      // A broker that is gone, or has detached the container, has closed the listener itself.
      Effect.ignore,
    );

  const isPortReplaced = (
    threadId: ThreadId,
    owner: ThreadPreviews,
    port: number,
    expectedHostPort?: number,
  ): boolean => {
    const current = threads.get(threadId);
    if (current === undefined || current === owner) return false;
    if (current.pending.has(port)) return true;
    const active = current.bound.get(port);
    return (
      active !== undefined &&
      (expectedHostPort === undefined || active.hostPort !== expectedHostPort)
    );
  };

  const releaseIfUnreplaced = (
    threadId: ThreadId,
    owner: ThreadPreviews,
    port: number,
    expectedHostPort?: number,
  ) =>
    Effect.suspend(() =>
      isPortReplaced(threadId, owner, port, expectedHostPort)
        ? Effect.void
        : release(threadId, port),
    );

  const requestBind = Effect.fnUntraced(function* (
    previews: ThreadPreviews,
    threadId: ThreadId,
    port: number,
  ) {
    if (previews.closed || threads.get(threadId) !== previews) {
      return yield* new ContainerPreviewError({ code: "container_closed", port });
    }
    const { reply } = yield* broker
      .open({ op: "preview_bind", thread_id: threadId, port })
      .pipe(Effect.scoped);
    yield* requireOk(reply, port);
    const host = containerPreviewHost(threadId);
    const bound = reply.preview;
    const answersThis =
      bound?.thread_id === threadId && bound.host === host && bound.container_port === port;
    if (!answersThis || previews.closed || threads.get(threadId) !== previews) {
      // The thread's next container may have bound the port by now, and then it is that one's.
      if (!isPortReplaced(threadId, previews, port, bound?.host_port)) {
        yield* release(threadId, port);
      }
      return yield* new ContainerPreviewError({
        code: answersThis ? "container_closed" : "broker_unavailable",
        port,
      });
    }
    const preview = {
      threadId,
      containerPort: port,
      host,
      hostPort: bound.host_port,
      url: `http://${host}:${bound.host_port}`,
    };
    previews.bound.set(port, preview);
    return preview;
  });

  const bind: ContainerPreviews["Service"]["bind"] = Effect.fn("ContainerPreviews.bind")(
    function* ({ threadId, port }) {
      yield* checkPort(port);
      const previews = previewsOf(threadId);
      const existing = previews.bound.get(port);
      if (existing !== undefined) return existing;
      const asked = [...previews.pending.values()].reduce((sum, count) => sum + count, 0);
      if (previews.bound.size + asked >= MAX_BINDINGS_PER_THREAD) {
        return yield* new ContainerPreviewError({ code: "preview_limit_exceeded", port });
      }
      previews.pending.set(port, (previews.pending.get(port) ?? 0) + 1);
      return yield* requestBind(previews, threadId, port).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            const left = (previews.pending.get(port) ?? 1) - 1;
            if (left === 0) previews.pending.delete(port);
            else previews.pending.set(port, left);
            forgetEmpty(threadId, previews);
          }),
        ),
      );
    },
    // A listener the broker opened is always recorded or released.
    Effect.uninterruptible,
  );

  const unbind: ContainerPreviews["Service"]["unbind"] = Effect.fn("ContainerPreviews.unbind")(
    function* ({ threadId, port }) {
      const previews = threads.get(threadId);
      if (previews === undefined) return;
      const existing = previews.bound.get(port);
      if (existing === undefined) return;
      previews.bound.delete(port);
      forgetEmpty(threadId, previews);
      yield* releaseIfUnreplaced(threadId, previews, port, existing.hostPort);
    },
  );

  const openTunnel = Effect.fnUntraced(function* ({
    threadId,
    port,
  }: {
    readonly threadId: ThreadId;
    readonly port: number;
  }) {
    yield* checkPort(port);
    const opening = yield* Effect.acquireRelease(
      Effect.suspend(() => {
        const previews = previewsOf(threadId);
        if (tunnels >= MAX_TUNNELS || previews.tunnels >= MAX_TUNNELS_PER_THREAD) {
          return Effect.fail(new ContainerPreviewError({ code: "stream_limit_exceeded", port }));
        }
        tunnels += 1;
        previews.tunnels += 1;
        return Effect.succeed(previews);
      }),
      (previews) =>
        Effect.sync(() => {
          tunnels -= 1;
          previews.tunnels -= 1;
          forgetEmpty(threadId, previews);
        }),
    );
    const { reply, socket } = yield* broker.open({ op: "dial_local", thread_id: threadId, port });
    yield* requireOk(reply, port);
    // Closed while the broker connected it: what is on the other end is gone or being replaced.
    if (opening.closed) return yield* new ContainerPreviewError({ code: "container_closed", port });
    const duplex = yield* NodeSocket.fromDuplex(Effect.succeed(socket), {
      disableReconnects: true,
    });
    const drained = Effect.callback<void>((resume) => {
      if (socket.writableLength <= CONTAINER_SEND_HIGH_WATER_BYTES || socket.destroyed) {
        return resume(Effect.void);
      }
      const stopWaiting = () => socket.off("drain", done).off("close", done);
      const done = () => {
        stopWaiting();
        resume(Effect.void);
      };
      socket.on("drain", done).on("close", done);
      return Effect.sync(stopWaiting);
    });
    const { reader, writer } = yield* Effect.all({
      reader: duplex.reader,
      writer: duplex.writer,
    }).pipe(
      Effect.mapError((cause) => new ContainerPreviewError({ code: "dial_failed", port, cause })),
    );
    return { reader, writer, drained };
  });

  const dial: ContainerPreviews["Service"]["dial"] = Effect.fn("ContainerPreviews.dial")(
    function* (input) {
      // Its own scope, so a tunnel that fails to open gives its place back at once.
      const tunnel = yield* Scope.fork(yield* Effect.scope);
      return yield* openTunnel(input).pipe(
        Scope.provide(tunnel),
        Effect.onError((cause) => Scope.close(tunnel, Exit.failCause(cause))),
      );
    },
  );

  const watchClosed: ContainerPreviews["Service"]["watchClosed"] = Effect.fn(
    "ContainerPreviews.watchClosed",
  )(function* (threadId) {
    const closed = yield* Deferred.make<void>();
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        const previews = previewsOf(threadId);
        previews.watchers.add(closed);
        return previews;
      }),
      (previews) =>
        Effect.sync(() => {
          previews.watchers.delete(closed);
          forgetEmpty(threadId, previews);
        }),
    );
    return Deferred.await(closed);
  });

  const closeThread: ContainerPreviews["Service"]["closeThread"] = Effect.fn(
    "ContainerPreviews.closeThread",
  )(function* (threadId) {
    const previews = threads.get(threadId);
    if (previews === undefined) return;
    threads.delete(threadId);
    previews.closed = true;
    const evicted = [...previews.bound.entries()];
    previews.bound.clear();
    // Viewers first: what shows a page must not wait for the broker.
    for (const closed of previews.watchers) Deferred.doneUnsafe(closed, Effect.void);
    // Detaching the container closes these too, so a broker that hangs does not hold up its stop.
    yield* Effect.forEach(
      evicted,
      ([port, preview]) => releaseIfUnreplaced(threadId, previews, port, preview.hostPort),
      {
        concurrency: "unbounded",
        discard: true,
      },
    ).pipe(Effect.timeoutOption(CLOSE_TIMEOUT));
  });

  return ContainerPreviews.of({
    bind,
    unbind,
    list: (threadId) => [...(threads.get(threadId)?.bound.values() ?? [])],
    isOwnOrigin: (threadId, host, port) =>
      host.toLowerCase() === containerPreviewHost(threadId) &&
      [...(threads.get(threadId)?.bound.values() ?? [])].some(
        (preview) => preview.hostPort === port,
      ),
    dial,
    watchClosed,
    closeThread,
    invalidateAll: Effect.sync(invalidateAllSync),
  });
});

export const layer = Layer.effect(ContainerPreviews, make);

import packageJson from "../../package.json" with { type: "json" };
import {
  acceptTokenBucket,
  globalJoinLimiter,
  joinLimiter,
  readerCredential,
  roomForRequest,
  transferUploads,
} from "./admission.ts";
// oxlint-disable effecttsgo/node-builtin-import -- Mesh Core and local Cloudflare tunnel pass HTTP connections over private local sockets.
import * as CommandOutputHub from "../orchestration-v2/CommandOutputHub.ts";
import { readAsset } from "./assets.ts";
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as Clock from "effect/Clock";
import * as NodePath from "node:path";

import { CommandId, GuestMessageId, GuestShareId, TurnItemId } from "@noli/contracts/baseSchemas";
import type { ChatAttachment } from "@noli/contracts/chatAttachment";
import {
  FriendSuggestion,
  FriendName,
  FriendCredential,
  FriendListing,
  FriendAssetRequest,
} from "@noli/contracts/friends";
import {
  GUEST_PENDING_ATTACHMENT_BYTES_LIMIT,
  GUEST_PENDING_MESSAGE_LIMIT,
} from "@noli/contracts/guestShare";
import {
  OrchestrationV2GetTurnItemResult,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadStreamItem,
  type OrchestrationV2AppThread,
} from "@noli/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as FiberSet from "effect/FiberSet";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Result from "effect/Result";
import * as ServerConfig from "../config.ts";
import { listenAtMeshEndpoint } from "../mesh/meshEndpoint.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import { projectTurnItemForDetail } from "../orchestration-v2/WireProjection.ts";
import { subscribeOrchestrationV2Thread } from "../ws.ts";
import { classifyGuestUploads } from "../guest/guestAttachments.ts";
import {
  createAttachmentId,
  attachmentFileExtension,
  resolveAttachmentPath,
  removeAttachmentFiles,
} from "../attachmentStore.ts";
import { FriendStore, Join, attemptId, failure, unavailable } from "./FriendStore.ts";
import type { RemoteShares } from "./RemoteShares.ts";
import { forwardedLines, inventoryFrames } from "./shareTransport.ts";
import { invitation, inviteHeaders } from "./invitation.ts";
import { belongsToShare, sharedEntry, sharedHistory, sharedItem } from "./timeline.ts";

const preface = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ address: Schema.String })),
);
const privatePreface = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ gateway: FriendCredential })),
);
const isName = Schema.is(FriendName);
const assetInput = Schema.decodeUnknownOption(FriendAssetRequest);
const decodeJoin = Schema.decodeUnknownEffect(Schema.fromJsonString(Join));
const encodeSuggestion = Schema.encodeEffect(Schema.fromJsonString(FriendSuggestion));
const decodeSuggestion = Schema.decodeUnknownEffect(Schema.fromJsonString(FriendSuggestion));
const encodeListing = Schema.encodeEffect(Schema.fromJsonString(FriendListing));
const encodeEntry = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadStreamItem)),
);
const encodeHistory = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadHistoryPage)),
);
const encodeItem = Schema.encodeEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2GetTurnItemResult)),
);

const normalizeIp = (address: string | undefined): string =>
  address === undefined ? "" : address.startsWith("::ffff:") ? address.slice(7) : address;

export const matchesExpectedHost = (
  hostHeader: string | string[] | undefined,
  expectedHostname: string,
): boolean => {
  if (typeof hostHeader !== "string") return false;
  const trimmed = hostHeader.trim().toLowerCase();
  if (!trimmed) return false;
  const stripped = trimmed.replace(/:(?:443|80)$/, "");
  return stripped === expectedHostname.trim().toLowerCase();
};

export const parseCfConnectingIp = (header: string | string[] | undefined): string | null => {
  if (typeof header !== "string") return null;
  if (!header || header.includes(",") || header.trim() !== header) return null;
  const normalized = normalizeIp(header);
  return NodeNet.isIP(normalized) !== 0 ? normalized : null;
};

const timingSafeEqualUtf8 = (left: string, right: string): boolean => {
  const a = Buffer.from(left, "utf8");
  const b = Buffer.from(right, "utf8");
  return a.length === b.length && NodeCrypto.timingSafeEqual(a, b);
};

const body = (req: NodeHttp.IncomingMessage, limit: number) =>
  Effect.tryPromise({
    try: async () => {
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > limit) throw failure("invalid");
        chunks.push(chunk);
      }
      return Buffer.concat(chunks).toString("utf8");
    },
    catch: () => failure("invalid"),
  });

const suggest = Effect.fn("Friends.suggest")(function* (
  thread: OrchestrationV2AppThread,
  name: string,
  input: FriendSuggestion,
) {
  const share = thread.guestShare;
  if (!share) return yield* failure("changed");
  const threads = yield* ThreadManagement.ThreadManagementService;
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const guestMessageId = GuestMessageId.make(share.id + ":" + input.id);
  if (share.messages.some((m) => m.id === guestMessageId)) return;
  if (!input.text.trim() && !input.files.length) return yield* failure("invalid");
  const bytes = input.files.map((f) => Buffer.from(f.data, "base64"));
  const classified = classifyGuestUploads(
    input.files.map((file, i) => ({
      name: file.name,
      contentType: file.mimeType,
      sizeBytes: bytes[i]!.length,
      header: bytes[i]!.subarray(0, 12),
    })),
  );
  if (!classified.ok) return yield* failure("invalid");
  const attachments: ChatAttachment[] = [];
  const paths: string[] = [];
  const waiting = share.messages.filter((m) => m.status === "pending");
  const total = [...waiting.flatMap((m) => m.attachments ?? []), ...classified.attachments].reduce(
    (n, f) => n + f.sizeBytes,
    0,
  );
  if (waiting.length >= GUEST_PENDING_MESSAGE_LIMIT || total > GUEST_PENDING_ATTACHMENT_BYTES_LIMIT)
    return yield* failure("busy");
  const base = { threadId: thread.id, shareId: share.id };
  if (!share.guestName)
    yield* threads.dispatch({
      ...base,
      type: "thread.guest-share.redeem",
      guestName: name,
      commandId: CommandId.make("friend-redeem:" + share.id),
    });
  yield* transferUploads(
    Effect.gen(function* () {
      for (const draft of classified.attachments) {
        const id = createAttachmentId(
          thread.id,
          draft.type === "file" ? attachmentFileExtension(draft.name) : undefined,
        );
        if (!id) return yield* failure("invalid");
        const attachment = { ...draft, id };
        const path = resolveAttachmentPath({ attachmentsDir: config.attachmentsDir, attachment });
        if (!path) return yield* failure("invalid");
        yield* fs.makeDirectory(NodePath.dirname(path), { recursive: true });
        paths.push(path);
        yield* fs.writeFile(path, bytes[attachments.length]!, { flag: "wx", mode: 0o600 });
        attachments.push(attachment);
      }
      return attachments;
    }),
    (files) =>
      threads.dispatch({
        ...base,
        type: "thread.guest-message.submit",
        commandId: attemptId(),
        guestMessageId,
        text: input.text,
        attachments: files,
      }),
    Effect.suspend(() =>
      Effect.forEach(paths, (p) => removeAttachmentFiles(fs, p).pipe(Effect.ignore)),
    ),
  ).pipe(Effect.mapError(() => failure("busy")));
});

interface LoopbackConfig {
  readonly expectedHostname: string;
  readonly getProbeNonce?: (() => string | null) | undefined;
  readonly maxActivePerIp?: number | undefined;
  readonly globalJoinLimit?: number | undefined;
}

const makeIngressRuntime = Effect.fn("Friends.makeIngressRuntime")(function* (input: {
  readonly enabled: () => boolean;
  readonly remote: RemoteShares;
  readonly privateRoute: boolean;
  readonly loopback?: LoopbackConfig | undefined;
}) {
  const { enabled, remote, privateRoute, loopback } = input;
  const store = yield* FriendStore;
  const commands = yield* CommandOutputHub.CommandOutputHub;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const env = yield* Effect.context<
    | Effect.Services<ReturnType<typeof subscribeOrchestrationV2Thread>>
    | Effect.Services<ReturnType<typeof readAsset>>
    | Effect.Services<ReturnType<typeof suggest>>
  >();
  const jobs = yield* FiberSet.make<void, never>();
  const run = yield* FiberSet.runtime(jobs)<never>();
  const pending = new Set<NodeNet.Socket>();
  const active = new Map<NodeNet.Socket, { friend: string; share: string; route: string }>();
  const activePerIp = new Map<string, number>();
  const admitJoin = joinLimiter();
  const admitGlobalJoin = globalJoinLimiter(loopback?.globalJoinLimit ?? 30, 60_000);
  const maxActivePerIp = loopback?.maxActivePerIp ?? 48;
  const grants = yield* Stream.tick("30 seconds").pipe(
    Stream.drop(1),
    Stream.mapEffect(() => {
      const readers = new Set([...active.values()].map((r) => r.friend));
      return store
        .recheck(readers)
        .pipe(Effect.andThen(privateRoute ? Effect.void : remote.recheck(readers)));
    }),
    Stream.share({ capacity: 1, strategy: "sliding", idleTimeToLive: 0 }),
  );
  const caller = new WeakMap<NodeNet.Socket, string>();
  const disconnect = (friend?: string, share?: string) => {
    for (const [socket, row] of active)
      if (
        (!friend || friend === row.friend) &&
        (!share || (share === row.share && row.route !== "/leave" && row.route !== "/end"))
      )
        socket.destroy();
    if (!friend && !share) for (const socket of pending) socket.destroy();
  };

  const deadlines = new WeakMap<NodeNet.Socket, () => void>();
  const handle = Effect.fn("Friends.http")(function* (
    req: NodeHttp.IncomingMessage,
    res: NodeHttp.ServerResponse,
  ) {
    const socket = req.socket;
    res.setHeader("cache-control", "no-store, no-transform");
    res.setHeader("connection", "close");
    res.setHeader("x-content-type-options", "nosniff");
    const answer = (status: number, data = "") => {
      if (!res.headersSent) res.writeHead(status, { "content-type": "application/json" });
      res.end(data);
    };
    let ip: string | undefined;
    if (loopback) {
      if (!enabled() || !pending.has(socket)) return answer(404);
      if (!matchesExpectedHost(req.headers.host, loopback.expectedHostname)) return answer(404);
      const cfRay = req.headers["cf-ray"];
      if (typeof cfRay !== "string" || cfRay.trim().length === 0) return answer(404);
      const cfIp = parseCfConnectingIp(req.headers["cf-connecting-ip"]);
      if (cfIp === null) return answer(404);
      if ((activePerIp.get(cfIp) ?? 0) >= maxActivePerIp) return answer(429);
      if (socket.destroyed) return;
      deadlines.get(socket)?.();
      socket.setTimeout(75_000);
      activePerIp.set(cfIp, (activePerIp.get(cfIp) ?? 0) + 1);
      let released = false;
      const releaseIp = () => {
        if (released) return;
        released = true;
        const left = (activePerIp.get(cfIp) ?? 1) - 1;
        if (left <= 0) activePerIp.delete(cfIp);
        else activePerIp.set(cfIp, left);
      };
      socket.once("close", releaseIp);
      if (socket.destroyed) {
        releaseIp();
        return;
      }
      ip = cfIp;
    } else {
      deadlines.get(socket)?.();
      ip = caller.get(socket);
      if (!ip || !enabled() || !pending.has(socket)) return answer(privateRoute ? 503 : 404);
    }
    const [route, query] = req.url?.split("?", 2) ?? [];
    if (!privateRoute && route === "/join" && req.method === "GET") {
      const expectedNonce = loopback?.getProbeNonce?.() ?? null;
      const candidateNonce =
        expectedNonce && query ? new URLSearchParams(query).get("probe") : null;
      const probeMatched =
        expectedNonce !== null &&
        expectedNonce.length > 0 &&
        candidateNonce !== null &&
        candidateNonce.length > 0 &&
        timingSafeEqualUtf8(expectedNonce, candidateNonce);
      res.writeHead(
        200,
        probeMatched ? { ...inviteHeaders, "x-noli-friends-probe": expectedNonce } : inviteHeaders,
      );
      res.end(invitation);
      return;
    }
    if (req.headers.origin || req.headers.expect) return answer(404);
    if (!privateRoute && route === "/join" && req.method === "POST") {
      const now = yield* Clock.currentTimeMillis;
      if (!admitJoin(ip, now)) return answer(429);
      if (loopback && !admitGlobalJoin(now)) return answer(429);
      const input = yield* body(req, 4096).pipe(
        Effect.timeout("10 seconds"),
        Effect.flatMap(decodeJoin),
        Effect.mapError(() => failure("invalid")),
      );
      yield* store.join(input);
      return answer(204);
    }
    if (!route) return answer(404);
    const gateway = privateRoute ? ip : undefined;
    const token = readerCredential(route, req.method, req.headers.authorization);
    if (privateRoute) {
      if (
        ![
          "/list",
          "/thread",
          "/history",
          "/item",
          "/output",
          "/asset",
          "/check",
          "/end",
          "/suggest",
        ].includes(route) ||
        req.method !== (route === "/end" || route === "/suggest" ? "POST" : "GET")
      )
        return answer(404);
    } else if (!token) return answer(404);
    const friend = gateway ?? store.authenticate(token!);
    if (!friend) return answer(401);
    const supportsForwarding = !privateRoute && req.headers["noli-friend-mesh"] === "1";
    if (supportsForwarding) res.setHeader("noli-friend-mesh", "1");
    const params = new URLSearchParams(query);
    const share = route === "/list" ? "" : (params.get("share") ?? "");
    const other = [...active.values()].filter((r) => r.friend === friend);
    if (
      privateRoute
        ? other.length >= 64 ||
          (route === "/thread" && other.filter((r) => r.route === route).length >= 32)
        : !roomForRequest(other, route)
    )
      return answer(429);
    pending.delete(socket);
    active.set(socket, { friend, share, route });
    const live = Effect.fn("Friends.stream")(function* <E>(stream: Stream.Stream<string, E>) {
      res.writeHead(200, { "content-type": "application/x-ndjson" });
      res.flushHeaders();

      yield* stream.pipe(
        Stream.interruptWhen(Stream.runDrain(grants)),
        Stream.merge(Stream.tick("20 seconds").pipe(Stream.map(() => "")), {
          haltStrategy: "left",
        }),
        Stream.runForEach((line) =>
          res.write(line + "\n")
            ? Effect.void
            : Effect.callback<void>((resume) => {
                const drain = () => resume(Effect.void);
                res.once("drain", drain);
                return Effect.sync(() => {
                  res.off("drain", drain);
                });
              }),
        ),
      );
      res.end();
    });
    if (gateway && route === "/end") {
      yield* store.stop(share, gateway);
      return answer(204);
    }
    if (gateway && route === "/check") {
      yield* store.admit(friend, share, gateway);
      return answer(204);
    }
    if (gateway && route === "/list") {
      const encode = inventoryFrames();
      const listing = store.listChanges(gateway).pipe(
        Stream.mapEffect(() => store.list(undefined, undefined, gateway)),
        Stream.takeUntil((rows) => rows.length === 0),
        Stream.flatMap((rows) => Stream.fromIterable(encode(rows))),
        Stream.rechunk(1),
        Stream.throttle({
          units: 1,
          duration: "75 millis",
          strategy: "shape",
          cost: ([line]) =>
            line.startsWith('{"update":') || line.startsWith('{"remove":') ? 1 : 0,
        }),
      );
      return yield* live(listing);
    }
    if (route === "/list") {
      yield* remote.view(friend);
      yield* store.ownerChanged;
      const listing = Effect.gen(function* () {
        const prefs = yield* store.settings;
        if (!prefs?.enabled) return yield* failure("unavailable");
        const rows = yield* store.list(friend);
        const forwarded = yield* remote.listing(friend);
        const threads = rows.map(({ shareId, title, updatedAt, answers }) => ({
          shareId,
          title,
          updatedAt,
          ...(answers ? { answers } : {}),
        }));
        return yield* encodeListing({
          version: packageJson.version,
          name: prefs.name,
          ...(supportsForwarding
            ? { threads, forwarded }
            : { threads: [...forwarded, ...threads] }),
        });
      });
      return yield* live(
        store.listChanges(friend).pipe(
          Stream.mapEffect(() => listing),
          Stream.changes,
        ),
      );
    }
    const readSuggestion = Effect.gen(function* () {
      const input = yield* body(req, 14_100_000).pipe(
        Effect.timeout("75 seconds"),
        Effect.flatMap(decodeSuggestion),
        Effect.mapError(() => failure("invalid")),
      );
      const header = req.headers["noli-friend"];
      const name = gateway
        ? yield* Effect.try({
            try: () => (typeof header === "string" ? decodeURIComponent(header) : null),
            catch: () => failure("invalid"),
          })
        : (yield* store.readFriends).find((r) => r.id === friend)?.name;
      if (!isName(name)) return yield* failure("invalid");
      return { input, name };
    });
    if (!gateway && !store.has(share)) {
      const suggestion = route === "/suggest" ? yield* readSuggestion : undefined;
      const response = yield* remote.forward(
        friend,
        share,
        route,
        params,
        suggestion ? yield* encodeSuggestion(suggestion.input) : undefined,
        suggestion?.name,
      );
      if (!response || route === "/suggest") return answer(204);
      const lines = forwardedLines(response, route, params);
      if (route === "/item" || route === "/history") {
        const first = yield* Stream.runHead(lines);
        if (first._tag === "None") return answer(503);
        return answer(200, first.value);
      }
      return yield* live(lines);
    }
    const thread = yield* store.admit(friend, share, gateway);
    const threadId = thread.id;
    if (route === "/thread") {
      const stream = yield* subscribeOrchestrationV2Thread({
        threadId,
        acceptBoundedSnapshot: true,
        acceptTextDeltas: true,
        acceptCompactItemBodies: true,
      }).pipe(Effect.provide(env));
      return yield* live(
        stream.pipe(
          Stream.takeWhile((e) => belongsToShare(e, share)),
          Stream.filterMap((e) => {
            const out = sharedEntry(e);
            return out ? Result.succeed(out) : Result.failVoid;
          }),
          Stream.mapEffect((e) => encodeEntry(e)),
        ),
      );
    }
    if (route === "/history") {
      const cursor = params.get("cursor");
      if (!cursor || cursor.length > 4096) return answer(404);
      const page = yield* threads.getThreadHistoryPage(threadId, cursor);
      return answer(200, yield* encodeHistory(sharedHistory(page)));
    }
    if (route === "/item" || route === "/asset" || route === "/output") {
      const key = params.get("item");
      if (!key) return answer(404);
      const itemId = TurnItemId.make(key);
      let { item } = yield* threads.getTurnItem({ threadId, itemId });
      if (!item && thread.forkedFrom) {
        const source = (yield* threads.getTimelinePage(threadId, { itemId, limit: 1 })).items[0]
          ?.item;
        if (source?.id === itemId) item = projectTurnItemForDetail(source);
      }
      if (route === "/asset") {
        const input = assetInput({
          itemId,
          kind: params.get("kind"),
          source: params.get("source"),
        });
        if (!item || item.id !== itemId || input._tag === "None") return answer(404);
        const bytes = yield* readAsset(thread, item, input.value).pipe(Effect.provide(env));
        yield* store.admit(friend, share, gateway);
        return yield* live(bytes);
      }
      if (route === "/output") {
        if (item?.id !== itemId || item.type !== "command_execution") return answer(404);
        yield* store.admit(friend, share, gateway);
        return yield* live(
          commands
            .subscribe({ threadId: item.threadId, itemId })
            .pipe(Stream.map((frame) => JSON.stringify(frame))),
        );
      }
      return answer(
        200,
        yield* encodeItem({ item: item?.id === itemId ? sharedItem(item) : null }),
      );
    }
    if (route === "/leave")
      yield* store.resolve({ type: "stop", shareId: GuestShareId.make(share), threadId });
    if (route === "/suggest") {
      const { input, name } = yield* readSuggestion;
      yield* suggest(yield* store.admit(friend, share, gateway), name, input).pipe(
        Effect.provide(env),
      );
    }
    answer(204);
  });
  const http = NodeHttp.createServer(
    {
      maxHeaderSize: 16384,
      headersTimeout: 10000,
      requestTimeout: 75000,
      connectionsCheckingInterval: 1000,
    },
    (req, res) => {
      const job = run(
        handle(req, res).pipe(
          Effect.scoped,
          Effect.catch((error) =>
            Effect.sync(() => {
              if (res.headersSent) {
                res.destroy();
                return;
              }
              const reason = unavailable(error).reason;
              res.writeHead(
                reason === "used"
                  ? 410
                  : reason === "known"
                    ? 409
                    : reason === "busy"
                      ? 429
                      : reason === "invalid"
                        ? 400
                        : reason === "changed"
                          ? 404
                          : 503,
              );
              res.end();
            }),
          ),
          Effect.catchCause(() =>
            Effect.sync(() => {
              if (res.headersSent) res.destroy();
              else {
                res.writeHead(503);
                res.end();
              }
            }),
          ),
        ),
      );
      res.on("close", () => job.interruptUnsafe());
    },
  );
  http.maxRequestsPerSocket = 1;
  http.on("checkContinue", (req) => req.destroy());
  return { store, run, pending, active, activePerIp, caller, deadlines, disconnect, http };
});

export const bind = Effect.fn("Friends.bind")(function* (
  enabled: () => boolean,
  remote: RemoteShares,
  privateRoute = false,
) {
  const path = (yield* MeshPaths.MeshPaths).ingressPath + (privateRoute ? ".share" : ".friends");
  const { store, run, pending, active, caller, deadlines, disconnect, http } =
    yield* makeIngressRuntime({ enabled, remote, privateRoute });
  const accept = (socket: NodeNet.Socket) => {
    if (!enabled() || pending.size >= 32) {
      socket.destroy();
      return;
    }
    pending.add(socket);
    const deadline = run(
      Effect.sleep("10 seconds").pipe(
        Effect.map(() => {
          socket.destroy();
        }),
      ),
    );
    deadlines.set(socket, () => deadline.interruptUnsafe());
    socket.once("error", () => socket.destroy());
    socket.once("close", () => {
      deadline.interruptUnsafe();
      pending.delete(socket);
      const listing = active.get(socket)?.route === "/list";
      active.delete(socket);
      if (listing && !privateRoute) run(store.ownerChanged);
    });
    socket.on("timeout", () => socket.destroy());
    socket.setTimeout(10000);
    let data = Buffer.alloc(0);
    const read = (part: Buffer) => {
      data = Buffer.concat([data, part]);
      const i = data.indexOf(10);
      if (i < 0 && data.length < 128) return;
      const line = (privateRoute ? privatePreface : preface)(data.subarray(0, i).toString());
      if (
        i < 0 ||
        i > 128 ||
        line._tag === "None" ||
        ("address" in line.value && !NodeNet.isIP(line.value.address))
      ) {
        socket.destroy();
        return;
      }
      socket.off("data", read);
      socket.setTimeout(75000);
      caller.set(socket, "address" in line.value ? line.value.address : line.value.gateway);
      if (data.length > i + 1) socket.unshift(data.subarray(i + 1));
      http.emit("connection", socket);
    };
    socket.on("data", read);
  };
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      store.subscribers.delete(disconnect);
      disconnect();
      http.close();
    }),
  );
  yield* listenAtMeshEndpoint(path, accept).pipe(Effect.mapError(() => failure("unavailable")));
  store.subscribers.add(disconnect);
  return {
    count: () => new Set([...active.values()].map((v) => v.friend)).size,
    disconnect: () => disconnect(),
  };
});

export interface BindLoopbackInput {
  readonly enabled: () => boolean;
  readonly remote: RemoteShares;
  readonly port: number;
  readonly expectedHostname: string;
  readonly host?: string | undefined;
  readonly getProbeNonce?: (() => string | null) | undefined;
  readonly onListenerError?: ((error: Error) => void) | undefined;
  readonly maxActivePerIp?: number | undefined;
  readonly globalJoinLimit?: number | undefined;
  readonly acceptRatePerSecond?: number | undefined;
  readonly acceptBurst?: number | undefined;
  readonly nowMonotonicMs?: (() => number) | undefined;
}

export const bindLoopback = Effect.fn("Friends.bindLoopback")(function* (input: BindLoopbackInput) {
  const host = input.host ?? "127.0.0.1";
  if (host !== "127.0.0.1") return yield* failure("invalid");
  if (
    !Number.isInteger(input.port) ||
    (input.port !== 0 && (input.port < 1024 || input.port > 65535))
  )
    return yield* failure("invalid");
  const { store, run, pending, active, activePerIp, deadlines, disconnect, http } =
    yield* makeIngressRuntime({
      enabled: input.enabled,
      remote: input.remote,
      privateRoute: false,
      loopback: {
        expectedHostname: input.expectedHostname,
        getProbeNonce: input.getProbeNonce,
        maxActivePerIp: input.maxActivePerIp,
        globalJoinLimit: input.globalJoinLimit,
      },
    });
  const admitAccept = acceptTokenBucket(input.acceptRatePerSecond ?? 20, input.acceptBurst ?? 20);
  const nowMonotonicMs = input.nowMonotonicMs ?? (() => performance.now());
  const acceptLoopback = (socket: NodeNet.Socket) => {
    if (
      !input.enabled() ||
      normalizeIp(socket.remoteAddress) !== "127.0.0.1" ||
      pending.size >= 32 ||
      pending.size + active.size >= 256 ||
      !admitAccept(nowMonotonicMs())
    ) {
      socket.destroy();
      return;
    }
    pending.add(socket);
    const deadline = run(
      Effect.sleep("10 seconds").pipe(
        Effect.map(() => {
          socket.destroy();
        }),
      ),
    );
    deadlines.set(socket, () => deadline.interruptUnsafe());
    socket.once("error", () => socket.destroy());
    socket.once("close", () => {
      deadline.interruptUnsafe();
      pending.delete(socket);
      const listing = active.get(socket)?.route === "/list";
      active.delete(socket);
      if (listing) run(store.ownerChanged);
    });
    socket.on("timeout", () => socket.destroy());
    socket.setTimeout(10_000);
    http.emit("connection", socket);
  };

  const netServer = yield* Effect.acquireRelease(
    Effect.callback<NodeNet.Server, ReturnType<typeof failure>>((resume) => {
      let settled = false;
      const server = NodeNet.createServer(acceptLoopback);
      const onStartupError = () => {
        if (settled) return;
        settled = true;
        resume(Effect.fail(failure("unavailable")));
      };
      server.once("error", onStartupError);
      server.listen(input.port, "127.0.0.1", () => {
        if (settled) return;
        settled = true;
        server.off("error", onStartupError);
        server.on("error", (err) => {
          input.onListenerError?.(err);
        });
        resume(Effect.succeed(server));
      });
    }),
    (server) =>
      Effect.gen(function* () {
        store.subscribers.delete(disconnect);
        disconnect();
        http.close();
        yield* Effect.callback<void>((resume) => {
          if (!server.listening) {
            resume(Effect.void);
            return;
          }
          server.close(() => resume(Effect.void));
        });
      }),
  );

  store.subscribers.add(disconnect);
  const address = netServer.address();
  const boundPort = typeof address === "object" && address !== null ? address.port : input.port;
  return {
    port: boundPort,
    count: () => new Set([...active.values()].map((v) => v.friend)).size,
    activeIpCount: (ip: string) => activePerIp.get(ip) ?? 0,
    disconnect: () => disconnect(),
  };
});

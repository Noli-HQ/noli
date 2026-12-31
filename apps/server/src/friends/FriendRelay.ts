// oxlint-disable effecttsgo/node-builtin-import -- Pin a checked address in the TLS connection while retaining the original certificate name.
import packageJson from "../../package.json" with { type: "json" };
import { makeDelivery } from "./FriendDelivery.ts";
import * as NodeCrypto from "node:crypto";
import * as NodeDns from "node:dns";
import * as NodeHttps from "node:https";
import type * as NodeHttp from "node:http";
import { GuestShareId } from "@noli/contracts/baseSchemas";
import {
  FriendAddress,
  FriendAssetChunk,
  FriendSuggestion,
  FriendListing,
  FriendsError,
  type FriendAssetInput,
  type FriendsAction,
  type FriendsState,
  type FriendHistoryInput,
  type FriendItemInput,
  type FriendThreadInput,
} from "@noli/contracts/friends";
import {
  OrchestrationV2GetTurnItemResult,
  OrchestrationV2CommandOutputFrame,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadStreamItem,
} from "@noli/contracts/orchestrationV2";
import { readOnly } from "@noli/shared/nodeSqliteClient";
import * as Arr from "effect/Array";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import { isGloballyRoutable } from "../mcp/McpWebhookTransport.ts";
import { sharedEntry, sharedHistory, sharedItem } from "./timeline.ts";
import { initialAndChanges, failure, unavailable, Join } from "./FriendStore.ts";

const validAddress = Schema.is(FriendAddress);
// Keep existing filenames for addresses <=150 chars; hash longer FQDNs to stay well under 255-byte fs limits.
export const friendSecretKey = (prefix: "friend" | "joining", address: string): string =>
  address.length <= 150
    ? `${prefix}-${address}`
    : `${prefix}-h-${NodeCrypto.createHash("sha256").update(address).digest("hex")}`;
export const publicAnswers = (ips: readonly { address: string }[]) =>
  ips.length > 0 && ips.every((ip) => isGloballyRoutable(ip.address));
const encodePending = Schema.encodeEffect(Schema.fromJsonString(Join));
const encodeSuggestion = Schema.encodeEffect(Schema.fromJsonString(FriendSuggestion));
const decodePending = Schema.decodeUnknownEffect(Schema.fromJsonString(Join));
const decodeListing = Schema.decodeUnknownEffect(Schema.fromJsonString(FriendListing));
const decodeChunk = Schema.decodeUnknownEffect(Schema.fromJsonString(FriendAssetChunk));
const decodeFrame = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2CommandOutputFrame),
);
const decodeEntry = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadStreamItem)),
);
const decodeHistory = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadHistoryPage)),
);
const decodeItem = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2GetTurnItemResult)),
);
const isFailure = Schema.is(FriendsError);

export const acquireResponse = (
  request: (signal: AbortSignal) => Promise<NodeHttp.IncomingMessage>,
  duration: "75 seconds" | "10 seconds",
) =>
  Effect.acquireRelease(
    Effect.tryPromise({
      try: request,
      catch: (cause) => (isFailure(cause) ? cause : failure("offline")),
    }).pipe(
      Effect.timeoutOrElse({
        duration,
        orElse: () => Effect.fail(failure("offline")),
      }),
    ),
    (response) =>
      Effect.sync(() => {
        response.destroy();
      }),
    { interruptible: true },
  );

const open = Effect.fn("FriendRelay.open")(function* (
  address: string,
  path: string,
  credential: string | undefined,
  body?: string,
  purpose?: "delivery",
) {
  if (!validAddress(address)) return yield* failure("invalid");
  const response = yield* acquireResponse(
    async (signal) => {
      const ips = await NodeDns.promises.lookup(address, { all: true });
      signal.throwIfAborted();
      if (!publicAnswers(ips)) throw failure("offline");
      const { promise, resolve, reject } = Promise.withResolvers<NodeHttp.IncomingMessage>();
      const req = NodeHttps.request(
        {
          hostname: address,
          path,
          agent: false,
          signal,
          method: body === undefined ? "GET" : "POST",
          headers: {
            "accept-encoding": "identity",
            "noli-version": packageJson.version,
            "noli-friend-mesh": "1",
            ...(credential ? { authorization: "Bearer " + credential } : {}),
            ...(body === undefined
              ? {}
              : {
                  "content-type": "application/json",
                  "content-length": Buffer.byteLength(body),
                }),
          },
          lookup: (_name, options, cb) =>
            options.all ? cb(null, ips) : cb(null, ips[0]!.address, ips[0]!.family),
        },
        resolve,
      );
      req.once("error", reject);
      req.setTimeout(75000, () => req.destroy());
      req.end(body);
      return await promise;
    },
    body && body.length > 4096 ? "75 seconds" : "10 seconds",
  );
  switch (response.statusCode) {
    case 200:
    case 204:
      return response;
    case 400:
      return yield* failure("invalid");
    case 401:
      return yield* failure("removed");
    case 410:
      return yield* failure("used");
    case 409:
      return yield* failure("known");
    case 429:
      return yield* failure("busy");
    case 404:
      if (purpose === "delivery" && response.headers["noli-friend-mesh"] !== "1")
        return yield* failure("update");
      return yield* failure("changed");
    default:
      return yield* failure("offline");
  }
});

export async function* records(res: NodeHttp.IncomingMessage, limit = 16 * 1024 * 1024) {
  let line = "";
  let bytes = 0;
  res.setEncoding("utf8");
  for await (const chunk of res) {
    const parts = String(chunk).split("\n");
    for (let i = 0; i < parts.length; i++) {
      line += parts[i];
      bytes += Buffer.byteLength(parts[i]!);
      if (bytes > limit) throw failure("invalid");
      if (i < parts.length - 1) {
        if (line) yield line;
        line = "";
        bytes = 0;
      }
    }
  }
  if (line) yield line;
}

type Connection = FriendsState["connections"][number] & {
  forwarded?: ReadonlySet<GuestShareId> | undefined;
};
export function terminalStatus(status: Connection["status"], reason: FriendsError["reason"]) {
  if (reason === "removed") return "removed";
  if (status === "joining" && reason === "used") return "used";
  return null;
}
export const readerEntries = (stream: Stream.Stream<string, FriendsError>) =>
  Stream.suspend(() => {
    let started = false;
    return stream.pipe(
      Stream.mapEffect((line) => {
        const out = decodeEntry(line);
        const entry = Option.isSome(out) ? sharedEntry(out.value) : null;
        if (entry?.kind === "snapshot") started = true;
        if (!started) return Effect.fail(failure("update"));
        return Effect.succeed(entry);
      }),
      Stream.filterMap((entry) => (entry ? Result.succeed(entry) : Result.failVoid)),
      Stream.concat(Stream.fail(failure("offline"))),
    );
  });
export const readMarkers = Effect.gen(function* () {
  const { sql } = yield* FleetDatabase.FleetDatabase;
  const load = Effect.gen(function* () {
    const rows = yield* readOnly(
      sql<{ address: string; share: string; forwarded: number | null }>`
        SELECT o.address,o.share,f.forwarded
        FROM friend_opened o LEFT JOIN friend_forwarded_reads f USING(address,share)`,
    );
    const result = new Map<
      string,
      { opened: GuestShareId[]; forwarded: Set<GuestShareId>; unknown: Set<GuestShareId> }
    >();
    for (const row of rows) {
      let saved = result.get(row.address);
      if (!saved) {
        saved = { opened: [], forwarded: new Set(), unknown: new Set() };
        result.set(row.address, saved);
      }
      const id = GuestShareId.make(row.share);
      saved.opened.push(id);
      if (row.forwarded === null) saved.unknown.add(id);
      else if (row.forwarded) saved.forwarded.add(id);
    }
    return result;
  });
  const mark = Effect.fn("FriendRelay.markOpened")(function* (
    address: string,
    id: GuestShareId,
    forwarded: boolean,
  ) {
    const insert = sql`INSERT OR IGNORE INTO friend_opened(address,share) VALUES(${address},${id})`;
    return yield* sql.withTransaction(
      insert.pipe(
        Effect.andThen(
          sql`INSERT OR IGNORE INTO friend_forwarded_reads(address,share,forwarded)
            VALUES(${address},${id},${forwarded ? 1 : 0})`,
        ),
      ),
    );
  });
  const classify = Effect.fn("FriendRelay.classifyReads")(function* (
    address: string,
    unknown: Set<GuestShareId>,
    shared: ReadonlySet<GuestShareId>,
    forwarded: ReadonlySet<GuestShareId> | undefined,
  ) {
    const local: GuestShareId[] = [];
    const remote: GuestShareId[] = [];
    for (const id of unknown) {
      if (forwarded?.has(id)) remote.push(id);
      else if (shared.has(id)) local.push(id);
    }
    for (const [ids, flag] of [
      [local, 0],
      [remote, 1],
    ] as const) {
      for (const batch of Arr.chunksOf(ids, 500)) {
        yield* sql`INSERT OR IGNORE INTO friend_forwarded_reads(address,share,forwarded)
          SELECT address,share,${flag} FROM friend_opened WHERE address=${address} AND share IN ${sql.in(batch)}`;
        for (const id of batch) unknown.delete(id);
      }
    }
    if (forwarded) unknown.clear();
  });
  const end = Effect.fn("FriendRelay.endConnection")(function* (
    address: string,
    status: "removed" | "used",
  ) {
    yield* sql.withTransaction(
      sql`UPDATE friend_connections SET status=${status} WHERE address=${address}`.pipe(
        Effect.andThen(sql`DELETE FROM friend_opened WHERE address=${address}`),
      ),
    );
  });
  return { load, mark, classify, end };
});
const make = Effect.gen(function* () {
  const { sql } = yield* FleetDatabase.FleetDatabase;
  const markers = yield* readMarkers;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const changed = yield* PubSub.sliding<void>(1);
  const refresh = yield* PubSub.sliding<void>(1);
  const views = new Map<string, Connection>();
  const load = readOnly(
    sql<{
      address: string;
      name: string;
      status: Connection["status"];
    }>`SELECT * FROM friend_connections`,
  );
  const credential = Effect.fn("FriendRelay.credential")(function* (address: string) {
    const value = yield* secrets.get(friendSecretKey("friend", address));
    if (Option.isNone(value)) return yield* failure("removed");
    return Buffer.from(value.value).toString("hex");
  });
  const delivery = yield* makeDelivery(
    Effect.fn("FriendRelay.deliver")(function* (address, share, suggestion) {
      const token = yield* credential(address);
      yield* open(
        address,
        (suggestion ? "/suggest?" : "/leave?") + new URLSearchParams({ share }),
        token,
        suggestion ? yield* encodeSuggestion(suggestion) : "{}",
        "delivery",
      ).pipe(Effect.scoped);
    }, Effect.mapError(unavailable)),
    PubSub.publish(changed, undefined),
  );
  const connect = Effect.fn("FriendRelay.connect")(function* (
    row: Connection,
    unknown: Set<GuestShareId>,
  ) {
    const address = row.address;
    const token = yield* credential(address);
    if (row.status === "joining") {
      const pending = yield* secrets.get(friendSecretKey("joining", address));
      if (Option.isNone(pending)) return yield* failure("invalid");
      const data = yield* decodePending(Buffer.from(pending.value).toString());
      yield* open(address, "/join", undefined, yield* encodePending(data)).pipe(
        Effect.scoped,
        Effect.catchIf(
          (e) => e.reason === "known",
          () => Effect.void,
        ),
      );
      yield* sql`UPDATE friend_connections SET status='offline' WHERE address=${address} AND status='joining'`;
      if (views.get(address) === row) views.set(address, { ...row, status: "offline" });
      yield* secrets.remove(friendSecretKey("joining", address));
    }
    const res = yield* open(address, "/list", token);
    yield* Stream.fromAsyncIterable(records(res), () => failure("offline")).pipe(
      Stream.mapEffect((line) => decodeListing(line)),
      Stream.runForEach((list) =>
        Effect.gen(function* () {
          if (!views.has(address)) return;
          const forwarded =
            list.forwarded && new Set(list.forwarded.map((thread) => thread.shareId));
          const threads = list.forwarded ? [...list.forwarded, ...list.threads] : list.threads;
          yield* delivery.reconcile(address, threads, forwarded);
          const shared = new Set(threads.map((thread) => thread.shareId));
          if (unknown.size) yield* markers.classify(address, unknown, shared, forwarded);
          const latest = views.get(address);
          if (!latest) return;
          // A legacy gateway cannot confirm the end of a share that might be forwarded.
          if (!forwarded) {
            for (const id of unknown) shared.add(id);
            if (latest.forwarded) for (const id of latest.forwarded) shared.add(id);
          }
          const opened = latest.opened.filter((id) => shared.has(id));
          views.set(address, {
            ...latest,
            ...list,
            threads,
            forwarded: forwarded ?? latest.forwarded,
            localVersion: packageJson.version,
            status: "online",
            opened,
          });
          if (opened.length !== latest.opened.length) {
            const retired = latest.opened.filter((id) => !shared.has(id));
            for (const batch of Arr.chunksOf(retired, 500))
              yield* sql`DELETE FROM friend_opened WHERE address=${address} AND share IN ${sql.in(batch)}`;
          }
          yield* PubSub.publish(changed, undefined);
        }),
      ),
    );
    return yield* failure("offline");
  });
  const follow = Effect.fn("FriendRelay.follow")(function* (
    initial: Connection,
    unknown: Set<GuestShareId>,
  ) {
    let delay = 1;
    const address = initial.address;
    for (;;) {
      const row = views.get(address);
      if (!row || row.status === "removed" || row.status === "used") return;
      const result = yield* connect(row, unknown).pipe(
        Effect.scoped,
        Effect.mapError(unavailable),
        Effect.result,
      );
      if (Result.isSuccess(result)) return;
      const current = views.get(address);
      if (!current) return;
      const status = terminalStatus(current.status, result.failure.reason);
      if (status) {
        yield* markers.end(address, status);
        const latest = views.get(address);
        if (!latest) return;
        views.set(address, { ...latest, status, threads: [], opened: [], forwarded: undefined });
        yield* delivery.reconcile(address, [], new Set());
        yield* PubSub.publish(changed, undefined);
        return;
      }
      if (current.status === "online") delay = 1;
      if (current.status !== "offline") {
        views.set(address, {
          ...current,
          status: current.status === "joining" ? "joining" : "offline",
        });
        yield* PubSub.publish(changed, undefined);
      }
      yield* Effect.sleep(delay * 1000);
      delay = Math.min(delay * 2, 300);
    }
  });
  const lists = Stream.unwrap(
    Effect.gen(function* () {
      const updates = yield* PubSub.subscribe(changed);
      const rows = yield* load;
      const opened = yield* markers.load;
      for (const address of views.keys())
        if (!rows.some((r) => r.address === address)) views.delete(address);
      for (const row of rows)
        views.set(row.address, {
          ...row,
          threads: views.get(row.address)?.threads ?? [],
          forwarded: views.get(row.address)?.forwarded ?? opened.get(row.address)?.forwarded,
          opened: opened.get(row.address)?.opened ?? [],
        });
      yield* Effect.forEach([...views.values()], (row) =>
        Effect.forkScoped(follow(row, opened.get(row.address)?.unknown ?? new Set())),
      );
      return Stream.fromSubscription(updates).pipe(
        Stream.prepend([undefined]),
        Stream.mapEffect(() =>
          delivery.snapshot.pipe(
            Effect.map((all) =>
              [...views.values()].map(({ forwarded: _, ...c }) => ({
                ...c,
                deliveries: all.filter((r) => r.address === c.address).map((r) => r.delivery),
              })),
            ),
          ),
        ),
      );
    }),
  );
  const connections = yield* initialAndChanges(refresh, undefined).pipe(
    Stream.switchMap(() => lists),
    Stream.share({ capacity: 1, strategy: "sliding", replay: 1, idleTimeToLive: "1 minute" }),
  );
  const action = Effect.fn("FriendRelay.action")(function* (a: FriendsAction) {
    if (a.type === "join") {
      const { address, secret, name } = a.invite;
      const prior = (yield* load).find((row) => row.address === address);
      if (prior && (prior.status === "offline" || prior.status === "online")) return;
      const bytes = yield* secrets.getOrCreateRandom(friendSecretKey("friend", address), 32);
      const pending = { secret, credential: Buffer.from(bytes).toString("hex"), name: a.name };
      yield* secrets.set(
        friendSecretKey("joining", address),
        Buffer.from(yield* encodePending(pending)),
      );
      yield* sql`INSERT INTO friend_connections(address,name,status) VALUES(${address},${name},'joining') ON CONFLICT(address) DO UPDATE SET status='joining',name=excluded.name`;
      yield* PubSub.publish(refresh, undefined);
      return;
    }
    if (a.type === "forget") {
      const { address } = a;
      views.delete(address);
      yield* sql`DELETE FROM friend_connections WHERE address=${address}`;
      yield* delivery.forget(address);
      yield* PubSub.publish(refresh, undefined);
      yield* secrets.remove(friendSecretKey("friend", address));
      yield* secrets.remove(friendSecretKey("joining", address));
      return;
    }
    if (a.type === "retry" || a.type === "discard") return yield* delivery.edit(a);
    if (a.type !== "suggest" && a.type !== "leave" && a.type !== "opened")
      return yield* failure("denied");
    const { address, shareId } = a;
    const current = views.get(address);
    const target = current?.threads.find((t) => t.shareId === shareId);
    if (!current || !target) return yield* failure("changed");
    if (a.type === "opened") {
      if (!current.opened.includes(shareId)) {
        yield* markers.mark(address, shareId, !!current.forwarded?.has(shareId));
        const latest = views.get(address);
        if (
          !latest ||
          (!latest.forwarded?.has(shareId) &&
            !latest.threads.some((thread) => thread.shareId === shareId))
        ) {
          yield* sql`DELETE FROM friend_opened WHERE address=${address} AND share=${shareId}`;
          return;
        }
        if (latest.opened.includes(shareId)) return;
        views.set(address, { ...latest, opened: [...latest.opened, shareId] });
        yield* PubSub.publish(changed, undefined);
      }
      return;
    }
    yield* delivery.enqueue(
      a.type === "suggest" ? a : { type: "leave", address, shareId },
      target.title,
      current.forwarded?.has(shareId),
    );
  }, Effect.uninterruptible);
  const read = Effect.fn("FriendRelay.read")(function* (
    input: typeof FriendThreadInput.Type,
    route: string,
    params: Record<string, string> = {},
  ) {
    const current = views.get(input.address);
    if (!current?.threads.some((t) => t.shareId === input.shareId))
      return yield* failure("changed");
    const token = yield* credential(input.address);
    return yield* open(
      input.address,
      "/" + route + "?" + new URLSearchParams({ share: input.shareId, ...params }),
      token,
    );
  });
  const entries = (input: typeof FriendThreadInput.Type) =>
    Stream.unwrap(
      read(input, "thread").pipe(
        Effect.map((res) =>
          readerEntries(Stream.fromAsyncIterable(records(res), () => failure("offline"))),
        ),
      ),
    ).pipe(Stream.mapError(unavailable));
  const detail = Effect.fn("FriendRelay.detail")(function* (
    input: typeof FriendThreadInput.Type,
    route: string,
    params: Record<string, string>,
  ) {
    const res = yield* read(input, route, params);
    const line = yield* Stream.fromAsyncIterable(records(res), () => failure("offline")).pipe(
      Stream.runHead,
    );
    if (Option.isNone(line)) return yield* failure("invalid");
    return line.value;
  }, Effect.scoped);
  return {
    connections,
    resume: delivery.resume,
    action,
    entries,
    asset: (input: typeof FriendAssetInput.Type) =>
      Stream.unwrap(
        Effect.gen(function* () {
          const res = yield* read(input, "asset", {
            item: input.itemId,
            kind: input.kind,
            source: input.source,
          });
          let length = 0;
          return Stream.fromAsyncIterable(records(res), () => failure("offline")).pipe(
            Stream.mapEffect((line) =>
              Effect.gen(function* () {
                const chunk = yield* decodeChunk(line);
                length += Buffer.byteLength(chunk.data, "base64");
                if (!chunk.data || length > 104857600) return yield* failure("invalid");
                return chunk;
              }),
            ),
          );
        }),
      ).pipe(Stream.mapError(unavailable)),
    output: (input: typeof FriendItemInput.Type) =>
      Stream.unwrap(
        read(input, "output", { item: input.itemId }).pipe(
          Effect.map((res) => Stream.fromAsyncIterable(records(res), () => failure("offline"))),
        ),
      ).pipe(
        Stream.mapEffect((line) => decodeFrame(line)),
        Stream.mapError(unavailable),
      ),
    history: (input: typeof FriendHistoryInput.Type) =>
      detail(input, "history", { cursor: input.cursor }).pipe(
        Effect.flatMap(decodeHistory),
        Effect.map(sharedHistory),
        Effect.mapError(unavailable),
      ),
    item: (input: typeof FriendItemInput.Type) =>
      detail(input, "item", { item: input.itemId }).pipe(
        Effect.flatMap(decodeItem),
        Effect.map(({ item }) => ({ item: item ? sharedItem(item) : null })),
        Effect.mapError(unavailable),
      ),
  };
});
export class FriendRelay extends Context.Service<FriendRelay, Effect.Success<typeof make>>()(
  "noli/friends/FriendRelay",
) {}
export const layer = Layer.effect(FriendRelay, make);

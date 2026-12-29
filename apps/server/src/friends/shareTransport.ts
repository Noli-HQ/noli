// oxlint-disable effecttsgo/node-builtin-import -- HTTP runs over an already authenticated Mesh socket.
import * as NodeHttp from "node:http";
import { GuestShareId } from "@noli/contracts/baseSchemas";
import { FriendAssetChunk, type FriendsError } from "@noli/contracts/friends";
import {
  GUEST_PENDING_MESSAGE_LIMIT,
  GUEST_RESOLVED_MESSAGE_LIMIT,
} from "@noli/contracts/guestShare";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { matchesImageSignature } from "../guest/guestAttachments.ts";
import type { MeshControl } from "../mesh/MeshControl.ts";
import { acquireResponse, records } from "./FriendRelay.ts";
import { failure, unavailable } from "./FriendStore.ts";

const id = Schema.String.check(Schema.isUUID());
const info = Schema.Struct({
  shareId: id,
  title: Schema.String.check(Schema.isMaxLength(200)),
  updatedAt: Schema.String.check(Schema.isMaxLength(40)),
});
const answers = Schema.Array(
  Schema.Struct({
    id: Schema.String.check(Schema.isMaxLength(80)),
    status: Schema.Literals(["pending", "sent", "dismissed"]),
  }),
).check(Schema.isMaxLength(GUEST_PENDING_MESSAGE_LIMIT + GUEST_RESOLVED_MESSAGE_LIMIT));
const summary = Schema.Struct({ ...info.fields, answers: Schema.optionalKey(answers) });
export type Summary = typeof summary.Type;
type Change = { snapshot: readonly Summary[] } | { update: Summary } | { remove: string };
const wireChange = Schema.Union([
  Schema.Struct({ receipts: id, answers }),
  Schema.Struct({ snapshot: Schema.Array(info).check(Schema.isMaxLength(500)) }),
  Schema.Struct({ update: summary }),
  Schema.Struct({ remove: id }),
]);
const decodeChange = Schema.decodeUnknownEffect(Schema.fromJsonString(wireChange));
const inventoryBytes = ({ shareId, title, updatedAt }: Summary) =>
  Buffer.byteLength(JSON.stringify({ shareId, title, updatedAt })) + 1;
const budget = 65536 - 16;

// Keep every id in a full list, even when the titles cannot all fit.
function boundedTitle(row: Summary, allowance: number) {
  const title = row.title.slice(0, 200);
  if (inventoryBytes({ ...row, title }) <= allowance) return title;
  let left = allowance - inventoryBytes({ ...row, title: "" });
  let result = "";
  for (const char of title) {
    left -= Buffer.byteLength(JSON.stringify(char)) - 2;
    if (left < 0) break;
    result += char;
  }
  return result;
}
export function inventoryFrames() {
  let previous: Map<string, Summary> | undefined;
  return (rows: readonly Summary[]) => {
    const current = new Map<string, Summary>();
    const frames: string[] = [];
    const growth: string[] = [];
    const allowance = Math.floor(budget / rows.length);
    for (const row of rows) {
      const value: Summary = {
        shareId: row.shareId,
        title: boundedTitle(row, allowance),
        updatedAt: row.updatedAt,
        ...(row.answers?.length ? { answers: row.answers } : {}),
      };
      current.set(value.shareId, value);
    }
    if (!previous) {
      // Answer history has a separate bound per share. Finish assembling it
      // before the first authoritative snapshot can cause removals.
      const snapshot = [];
      for (const { answers, ...item } of current.values()) {
        if (answers) frames.push(JSON.stringify({ receipts: item.shareId, answers }));
        snapshot.push(item);
      }
      frames.push(JSON.stringify({ snapshot }));
    } else {
      for (const key of previous.keys())
        if (!current.has(key)) frames.push(JSON.stringify({ remove: key }));
      for (const [key, value] of current) {
        const prior = previous.get(key);
        if (prior && JSON.stringify(prior) === JSON.stringify(value)) continue;
        const out = prior && inventoryBytes(value) <= inventoryBytes(prior) ? frames : growth;
        out.push(JSON.stringify({ update: value }));
      }
    }
    previous = current;
    return frames.concat(growth);
  };
}

export function decodeInventory(lines: Stream.Stream<string, FriendsError>) {
  const pending = new Map<string, typeof answers.Type>();
  let started = false;
  return lines.pipe(
    Stream.mapEffect((line) =>
      Effect.gen(function* () {
        const frame = yield* decodeChange(line).pipe(Effect.mapError(() => failure("invalid")));
        if ("receipts" in frame) {
          if (started || pending.size >= 500 || pending.has(frame.receipts))
            return yield* failure("invalid");
          pending.set(frame.receipts, frame.answers);
          return null;
        }
        if ("snapshot" in frame) {
          if (started) return yield* failure("invalid");
          started = true;
          const snapshot = frame.snapshot.map((item) => {
            const values = pending.get(item.shareId);
            pending.delete(item.shareId);
            return values ? { ...item, answers: values } : item;
          });
          if (pending.size) return yield* failure("invalid");
          return { snapshot };
        }
        if (!started) return yield* failure("invalid");
        return frame;
      }),
    ),
    Stream.filter((frame) => frame !== null),
  );
}
const encodeChunk = Schema.encodeEffect(Schema.fromJsonString(FriendAssetChunk));
const decodeChunk = Schema.decodeUnknownEffect(Schema.fromJsonString(FriendAssetChunk));

export function inventory() {
  let rows: Map<string, Summary> | undefined;
  const times: number[] = [];
  let size = 0;
  const bytes = inventoryBytes;
  return (event: Change, now: number) => {
    if ("snapshot" in event) {
      if (rows) return null;
      rows = new Map(event.snapshot.map((r) => [r.shareId, r]));
      if (rows.size !== event.snapshot.length) return null;
      size = event.snapshot.reduce((n, r) => n + bytes(r), 0);
    } else {
      if (!rows) return null;
      while (times.length && times[0]! <= now - 1000) times.shift();
      if (times.length >= 20) return null;
      times.push(now);
      const prior = rows.get("remove" in event ? event.remove : event.update.shareId);
      if (prior) size -= bytes(prior);
      if ("remove" in event) rows.delete(event.remove);
      else {
        rows.set(event.update.shareId, event.update);
        size += bytes(event.update);
      }
    }
    if (rows.size > 500 || size > budget) return null;
    return rows;
  };
}

export function inventoryStream(response: NodeHttp.IncomingMessage) {
  return decodeInventory(lines(response, 65536));
}

export const shareRequest = Effect.fn("RemoteShares.request")(function* (
  control: MeshControl["Service"],
  key: string,
  path: string,
  body?: string,
  name?: string,
) {
  const socket = yield* Effect.acquireRelease(
    control
      .shareDial(key)
      .pipe(
        Effect.mapError((error) =>
          failure(
            error._tag === "MeshHelperRejectedError" && error.detail.includes("requires an update")
              ? "update"
              : "offline",
          ),
        ),
      ),
    (socket) =>
      Effect.sync(() => {
        socket.destroy();
      }),
    { interruptible: true },
  );
  return yield* acquireResponse(
    async (signal) => {
      const { promise, resolve, reject } = Promise.withResolvers<NodeHttp.IncomingMessage>();
      const req = NodeHttp.request(
        {
          createConnection: () => socket,
          path,
          method: body === undefined ? "GET" : "POST",
          signal,
          headers: {
            host: "mesh.invalid",
            connection: "close",
            "content-length": String(Buffer.byteLength(body ?? "")),
            ...(name ? { "noli-friend": encodeURIComponent(name) } : {}),
          },
        },
        resolve,
      );
      req.once("error", reject);
      req.setTimeout(75000, () => req.destroy());
      req.end(body);
      socket.resume();
      return await promise;
    },
    body ? "75 seconds" : "10 seconds",
  );
});

function lines(response: NodeHttp.IncomingMessage, limit: number) {
  return Stream.fromAsyncIterable(records(response, limit), (error) => {
    const e = unavailable(error);
    return e.reason === "invalid" ? e : failure("offline");
  });
}

export function validateAssets(kind: string | null) {
  let total = 0;
  let type: string | undefined;
  return (mime: string, data: string) => {
    if (!data || (type && type !== mime)) return false;
    const bytes = Buffer.from(data, "base64");
    if (!bytes.length || bytes.length > 65536 || bytes.toString("base64") !== data) return false;
    if (!type) {
      if (mime.startsWith("image/")) {
        if (kind === "visual" || !matchesImageSignature(mime, bytes)) return false;
      } else if (
        kind === "visual"
          ? mime !== "text/html"
          : (kind !== "attachment" && kind !== "reply") ||
            (!(kind === "attachment" && mime === "application/octet-stream") &&
              !/^(audio|video)\/[a-zA-Z0-9.+-]+$/.test(mime))
      )
        return false;
      type = mime;
    }
    total += bytes.length;
    return total <= 104857600;
  };
}
export function forwardedLines(
  response: NodeHttp.IncomingMessage,
  route: string,
  params: URLSearchParams,
): Stream.Stream<string, FriendsError> {
  if (route !== "/asset") return lines(response, 16777216);
  const valid = validateAssets(params.get("kind"));
  return lines(response, 91000).pipe(
    Stream.mapEffect((line) =>
      Effect.gen(function* () {
        const chunk = yield* decodeChunk(line).pipe(Effect.mapError(() => failure("invalid")));
        if (!valid(chunk.mimeType, chunk.data)) return yield* failure("invalid");
        return yield* encodeChunk(chunk).pipe(Effect.mapError(() => failure("invalid")));
      }),
    ),
  );
}

export const summaryThread = (row: Summary) => ({
  ...row,
  shareId: GuestShareId.make(row.shareId),
});

// oxlint-disable effecttsgo/node-builtin-import -- HTTP runs over an already authenticated Mesh socket.
import * as NodeHttp from "node:http";
import { FriendAssetChunk, FriendListing, GuestShareId, type FriendsError } from "@noli/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { matchesImageSignature } from "../guest/guestAttachments.ts";
import type { MeshControl } from "../mesh/MeshControl.ts";
import { acquireResponse, records } from "./FriendRelay.ts";
import { failure, unavailable } from "./FriendStore.ts";

const summary = Schema.Struct({
  shareId: Schema.String.check(Schema.isUUID()),
  title: Schema.String.check(Schema.isMaxLength(200)),
  updatedAt: Schema.String.check(Schema.isMaxLength(40)),
  answers: FriendListing.fields.threads.value.fields.answers,
});
export type Summary = typeof summary.Type;
const change = Schema.Union([
  Schema.Struct({ snapshot: Schema.Array(summary).check(Schema.isMaxLength(500)) }),
  Schema.Struct({ update: summary }),
  Schema.Struct({ remove: Schema.String.check(Schema.isUUID()) }),
]);
const decodeChange = Schema.decodeUnknownEffect(Schema.fromJsonString(change));
const encodeChunk = Schema.encodeEffect(Schema.fromJsonString(FriendAssetChunk));
const decodeChunk = Schema.decodeUnknownEffect(Schema.fromJsonString(FriendAssetChunk));

export function inventory() {
  let rows: Map<string, Summary> | undefined;
  const times: number[] = [];
  let size = 0;
  const bytes = (row: Summary) => Buffer.byteLength(JSON.stringify(row)) + 1;
  return (event: typeof change.Type, now: number) => {
    if ("snapshot" in event) {
      if (rows) return null;
      rows = new Map(event.snapshot.map((r) => [r.shareId, r]));
      if (rows.size !== event.snapshot.length) return null;
      size = event.snapshot.reduce((n, r) => n + bytes(r), 1);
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
    if (rows.size > 500 || size > 65536) return null;
    return rows;
  };
}

export function inventoryStream(response: NodeHttp.IncomingMessage) {
  return lines(response, 65536).pipe(
    Stream.mapEffect((line) => decodeChange(line).pipe(Effect.mapError(() => failure("invalid")))),
  );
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
          : kind !== "attachment" ||
            (mime !== "application/octet-stream" && !/^(audio|video)\/[a-zA-Z0-9.+-]+$/.test(mime))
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

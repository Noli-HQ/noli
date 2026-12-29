import { GuestShareId } from "@noli/contracts/baseSchemas";
import type {
  FriendDelivery,
  FriendsAction,
  FriendListing,
  FriendSuggestion,
  FriendsError,
} from "@noli/contracts/friends";
import { readOnly } from "@noli/shared/nodeSqliteClient";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as RcMap from "effect/RcMap";
import * as Schedule from "effect/Schedule";
import * as Result from "effect/Result";
import * as Semaphore from "effect/Semaphore";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import { failure } from "./FriendStore.ts";

// Migration 024 and older readers both write zero before the share's origin is known.
const origin = { unknown: 0, forwarded: 1, local: 2 } as const;

type Row = {
  address: string;
  share: string;
  id: string;
  text: string;
  title: string;
  status: FriendDelivery["status"];
  forwarded: (typeof origin)[keyof typeof origin];
};
type Key = Pick<Row, "address" | "share" | "id">;
type Deliver = (
  address: string,
  share: string,
  suggestion: FriendSuggestion | null,
) => Effect.Effect<void, FriendsError>;

export function deliveryStatus(row: Row, threads: FriendListing["threads"]) {
  const remote = threads.find((t) => t.shareId === row.share);
  if (!remote) return row.id === "leave" ? null : "unsent";
  const answer = remote.answers?.find((a) => a.id === row.share + ":" + row.id);
  if (!answer) return row.status;
  return answer.status === "pending" ? "waiting" : null;
}

export const makeDelivery = Effect.fn("FriendDelivery.make")(function* (
  send: Deliver,
  changed: Effect.Effect<unknown>,
) {
  const { sql } = yield* FleetDatabase.FleetDatabase;
  const jobs = yield* FiberMap.make<Key, void, never>();
  const slots = yield* Semaphore.make(4);
  const uploads = yield* RcMap.make({ lookup: (_address: string) => Semaphore.make(1) });
  const where = ({ address, share, id }: Key) =>
    sql`address=${address} AND share=${share} AND id=${id}`;
  const rows = readOnly(sql<Row>`SELECT * FROM friend_delivery`);
  const snapshot = Effect.gen(function* () {
    const pending = yield* rows;
    const files = pending.length
      ? yield* readOnly(
          sql<Key & { name: string }>`SELECT address,share,id,name FROM friend_delivery_files`,
        )
      : [];
    return pending.map((r) => ({
      address: r.address,
      delivery: {
        shareId: GuestShareId.make(r.share),
        id: r.id,
        title: r.title,
        status: r.status,
        text: r.text,
        files: files
          .filter((f) => f.address === r.address && f.share === r.share && f.id === r.id)
          .map((f) => f.name),
      },
    }));
  });
  const transition = Effect.fn("FriendDelivery.transition")(function* (
    row: Row,
    status: Row["status"] | null,
  ) {
    if (row.status === status) return;
    if (!status) yield* sql`DELETE FROM friend_delivery WHERE ${where(row)}`;
    else {
      const updated =
        yield* sql`UPDATE friend_delivery SET status=${status} WHERE ${where(row)} AND status=${row.status} RETURNING id`;
      if (updated.length && (status === "waiting" || status === "unsent"))
        yield* sql`UPDATE friend_delivery_files SET data='' WHERE ${where(row)} AND data<>''`;
    }
  });
  const deliver = Effect.fn("FriendDelivery.deliver")(function* (row: Row) {
    const [pending] = yield* readOnly(
      sql<
        Pick<Row, "forwarded">
      >`SELECT forwarded FROM friend_delivery WHERE ${where(row)} AND status='pending'`,
    );
    if (!pending) return;
    const files = yield* readOnly(
      sql<
        FriendSuggestion["files"][number]
      >`SELECT name,mime AS mimeType,data FROM friend_delivery_files WHERE ${where(row)} ORDER BY ordinal`,
    );
    const result = yield* send(
      row.address,
      row.share,
      row.id === "leave" ? null : { id: row.id, text: row.text, files },
    ).pipe(Effect.result);
    const legacyMiss = Result.isFailure(result) && result.failure.reason === "update";
    if (legacyMiss && pending.forwarded !== origin.local) return "wait";
    if (Result.isFailure(result) && result.failure.reason === "offline" && row.id !== "leave")
      return yield* result.failure;
    const ended =
      legacyMiss ||
      (Result.isFailure(result) &&
        (result.failure.reason === "removed" || result.failure.reason === "changed"));
    const next = ended
      ? row.id === "leave"
        ? null
        : "unsent"
      : Result.isFailure(result)
        ? "failed"
        : row.id === "leave"
          ? null
          : "waiting";
    yield* sql.withTransaction(transition(row, next));
    yield* changed;
  });
  const attempt = Effect.fn("FriendDelivery.attempt")(function* (row: Row) {
    const run = slots.withPermits(1)(deliver(row));
    if (row.id === "leave") return yield* run;
    // Each gateway admits one suggestion per friend. Wait before taking a global slot.
    const gateway = yield* RcMap.get(uploads, row.address);
    return yield* gateway.withPermits(1)(run);
  }, Effect.scoped);
  // A rolled-back gateway cannot say whether a remote share ended. Subscribe
  // before posting so a restored listing racing the 404 cannot be missed.
  const listings = new Map<Row, Deferred.Deferred<void>>();
  const upload = Effect.fn("FriendDelivery.upload")(function* (row: Row) {
    for (;;) {
      const ready = Deferred.makeUnsafe<void>();
      listings.set(row, ready);
      if ((yield* attempt(row)) !== "wait") return;
      yield* Deferred.await(ready);
    }
  });
  const start = (r: Row) =>
    FiberMap.run(
      jobs,
      { address: r.address, share: r.share, id: r.id },
      upload(r).pipe(
        Effect.ensuring(Effect.sync(() => listings.delete(r))),
        Effect.interruptible,
        Effect.retry({
          schedule: Schedule.exponential("1 second"),
          times: 6,
          while: (e) => e._tag === "FriendsError" && e.reason === "offline",
        }),
        Effect.catch(() => transition(r, "failed").pipe(Effect.andThen(changed), Effect.ignore)),
      ),
    );
  const retry = (id: Key) =>
    sql<Row>`UPDATE friend_delivery SET status='pending' WHERE ${where(id)} AND status='failed' RETURNING *`;
  const enqueue = Effect.fn("FriendDelivery.enqueue")(function* (
    a:
      | Extract<FriendsAction, { type: "suggest" }>
      | { type: "leave"; address: string; shareId: GuestShareId },
    title: string,
    forwarded = false,
  ) {
    const suggestion = a.type === "suggest" ? a.suggestion : null;
    const files = suggestion?.files ?? [];
    if (files.reduce((sum, f) => sum + f.data.length, 0) > 14_000_000)
      return yield* failure("invalid");
    const { address, shareId: share } = a;
    const row: Row = {
      address,
      share,
      title,
      id: suggestion?.id ?? "leave",
      text: suggestion?.text ?? "",
      status: "pending",
      forwarded: forwarded ? origin.forwarded : origin.local,
    };
    const inserted = yield* sql.withTransaction(
      Effect.gen(function* () {
        const [exists] = yield* sql`SELECT 1 FROM friend_delivery WHERE ${where(row)}`;
        if (exists) return !suggestion && (yield* retry(row)).length > 0;
        const [full] = yield* sql`SELECT 1 FROM friend_delivery LIMIT 1 OFFSET 31`;
        if (full) return yield* failure("busy");
        if (suggestion) {
          const [blocked] =
            yield* sql`SELECT 1 FROM friend_delivery WHERE address=${address} AND share=${share} LIMIT 1 OFFSET 2`;
          if (blocked) return yield* failure("busy");
        }
        yield* sql`INSERT INTO friend_delivery(address,share,id,text,title,status,forwarded) VALUES(${address},${share},${row.id},${row.text},${title},'pending',${row.forwarded})`;
        for (const [index, file] of files.entries())
          yield* sql`INSERT INTO friend_delivery_files(address,share,id,ordinal,name,mime,data) VALUES(${address},${share},${row.id},${index},${file.name},${file.mimeType},${file.data})`;
        return true;
      }),
    );
    if (inserted) {
      yield* changed;
      yield* start(row);
    }
  }, Effect.uninterruptible);
  const edit = Effect.fn("FriendDelivery.edit")(function* (
    a: Extract<FriendsAction, { type: "retry" | "discard" }>,
  ) {
    const id = { address: a.address, share: a.shareId, id: a.id };
    if (a.type === "discard") {
      yield* sql`DELETE FROM friend_delivery WHERE ${where(id)} AND status IN ('unsent','failed')`;
    } else {
      const [row] = yield* retry(id);
      if (row) yield* start(row);
    }
    yield* changed;
  }, Effect.uninterruptible);
  return {
    snapshot,
    enqueue,
    edit,
    resume: Effect.gen(function* () {
      for (const row of yield* rows) if (row.status === "pending") yield* start(row);
    }),
    forget: Effect.fn("FriendDelivery.forget")(function* (address: string) {
      // A listing can confirm or retire a delivery before its HTTP reply arrives.
      for (const [key] of Array.from(jobs))
        if (key.address === address) yield* FiberMap.remove(jobs, key);
    }),
    reconcile: Effect.fn("FriendDelivery.reconcile")(function* (
      address: string,
      threads: FriendListing["threads"],
      forwarded: ReadonlySet<string> | undefined,
    ) {
      const pending = yield* readOnly(
        sql<Row>`SELECT * FROM friend_delivery WHERE address=${address} AND status<>'unsent'`,
      );
      const local = new Set<string>();
      const remote = new Set<string>();
      for (const row of pending) {
        if (row.forwarded !== origin.unknown) continue;
        if (forwarded?.has(row.share)) remote.add(row.share);
        else if (threads.some((t) => t.shareId === row.share)) local.add(row.share);
      }
      for (const [shares, value] of [
        [local, origin.local],
        [remote, origin.forwarded],
      ] as const) {
        if (shares.size)
          yield* sql`UPDATE friend_delivery SET forwarded=${value} WHERE address=${address}
            AND forwarded=${origin.unknown} AND share IN ${sql.in([...shares])}`;
      }
      for (const row of pending) {
        // A legacy gateway can confirm its own shares but knows nothing about forwarded ones.
        if (!forwarded && row.forwarded !== origin.local && !local.has(row.share)) continue;
        const next = deliveryStatus(row, threads);
        if (next !== row.status) yield* sql.withTransaction(transition(row, next));
      }
      for (const [row, ready] of listings)
        if (row.address === address && (forwarded || local.has(row.share)))
          yield* Deferred.succeed(ready, undefined);
    }),
  };
});

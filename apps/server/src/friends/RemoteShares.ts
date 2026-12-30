import { GuestShareId } from "@noli/contracts/baseSchemas";
import {
  waitingSuggestions,
  type FriendsAction,
  type FriendsState,
  type FriendListing,
} from "@noli/contracts/friends";
import { readOnly } from "@noli/shared/nodeSqliteClient";
import * as Arr from "effect/Array";
import * as DateTime from "effect/DateTime";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import type { MeshPeer } from "../mesh/MeshIngress.ts";
import {
  attemptRetention,
  FriendStore,
  failure,
  initialAndChanges,
  unavailable,
} from "./FriendStore.ts";
import {
  inventory,
  inventoryStream,
  shareRequest,
  summaryThread,
  type Summary,
} from "./shareTransport.ts";

type Row = {
  id: string;
  machine: string;
  label: string;
  thread: string;
  friend: string | null;
  controller: string | null;
  generation: string | null;
  created: number;
  ended: number | null;
  reported: number;
  title: string;
  gateway: string;
  tailnet: string;
  phase: "reserved" | "checking" | "ready" | "failed";
};
type State = NonNullable<FriendsState["mesh"]>;
type Status = State["remote"][number]["status"];
const grace = 600000;
const waiting = (item: Summary | undefined) =>
  item?.answers?.reduce((n, answer) => (answer.status === "pending" ? n + 1 : n), 0) ?? 0;
export function reconcileShare(
  row: Pick<Row, "friend" | "created" | "reported" | "phase"> | undefined,
  present: boolean,
  now: number,
) {
  if (!row) return present ? "end" : "ignore";
  if (!row.friend) return present ? "end" : now - row.created >= grace ? "delete" : "ignore";
  if (present) return row.phase === "ready" ? "show" : "ignore";
  if (row.phase === "checking") return "ignore";
  return row.reported || now - row.created >= grace ? "delete" : "ignore";
}

// Ignore helper startup and its initial empty discovery. Count failures only
// while Mesh can give a definite answer about this route.
export function checkDecision(code: number | undefined, discovered: boolean, elapsed: number) {
  if (code === 204) return "ready";
  if (code === 404 || code === 403) return "failed";
  if (code === 429 || code === 503) return "retry";
  return elapsed >= (discovered ? 7000 : 45000) ? "failed" : "retry";
}
type TitleRow = Pick<Row, "id" | "machine" | "title" | "reported">;
export const makeRemoteTitles = Effect.fn("RemoteShares.makeTitles")(function* <E>(
  write: (row: TitleRow, title: string) => Effect.Effect<unknown, E>,
) {
  const cache = new Map<string, { current: string; saved: string; at: number; waiting: number }>();
  const jobs = yield* FiberMap.make<string, void, never>();
  const report = Effect.fn("RemoteShares.reportTitle")(function* (
    row: TitleRow,
    title: string,
    pending = 0,
  ) {
    if (!row.reported) {
      // The first report makes the share visible. Later renames can wait.
      yield* write(row, title);
      cache.set(row.id, {
        current: title,
        saved: title,
        waiting: pending,
        at: yield* Clock.currentTimeMillis,
      });
      return;
    }
    const entry = cache.get(row.id) ?? {
      current: row.title,
      saved: row.title,
      waiting: 0,
      at: -Infinity,
    };
    entry.current = title;
    entry.waiting = pending;
    cache.set(row.id, entry);
    if (entry.current === entry.saved) return;
    const flush = Effect.gen(function* () {
      while (cache.get(row.id) === entry && entry.current !== entry.saved) {
        const wait = entry.at + 60000 - (yield* Clock.currentTimeMillis);
        if (wait > 0) {
          yield* Effect.sleep(wait);
          continue;
        }
        const latest = entry.current;
        yield* write(row, latest);
        entry.saved = latest;
        entry.at = yield* Clock.currentTimeMillis;
      }
    });
    yield* FiberMap.run(jobs, row.id, flush.pipe(Effect.ignore), { onlyIfMissing: true });
  });
  return {
    report,
    get: (row: TitleRow) => cache.get(row.id)?.current ?? row.title,
    waiting: (row: Pick<TitleRow, "id">) => cache.get(row.id)?.waiting ?? 0,
    forget: Effect.fn("RemoteShares.forgetTitle")(function* (id: string) {
      if (cache.delete(id)) yield* FiberMap.remove(jobs, id);
    }),
  };
});

export const makeRemote = Effect.fn("RemoteShares.make")(function* (
  gateway: {
    helperChanges: Stream.Stream<MeshControl.HelperStatus | null>;
    enabled: () => boolean;
  } | null,
) {
  const { sql } = yield* FleetDatabase.FleetDatabase;
  const store = yield* FriendStore;
  const control = yield* MeshControl.MeshControl;
  const all = readOnly(sql<Row>`SELECT * FROM friend_remote`);
  const one = (id: string) =>
    readOnly(sql<Row>`SELECT * FROM friend_remote WHERE id=${id}`).pipe(
      Effect.map((rows) => rows[0]),
    );
  const viewers = new Map<string, number>();
  const graceJobs = yield* FiberMap.make<string, void, never>();
  const lists = yield* FiberMap.make<string, void, never>();
  const endings = yield* FiberMap.make<string, void, never>();
  const checks = yield* FiberMap.make<string, void, never>();
  const transitions = yield* PubSub.sliding<void>(1);
  const wake = PubSub.publish(transitions, undefined);
  const changed = store.changed.pipe(Effect.andThen(wake), Effect.asVoid);
  const statuses = new Map<string, Status>();
  const live = new Map<string, Map<string, Summary>>();
  const titles = yield* makeRemoteTitles(
    (row, title) =>
      sql`UPDATE friend_remote SET reported=1,title=${title} WHERE id=${row.id} AND machine=${row.machine} AND friend IS NOT NULL AND (reported=0 OR title IS NOT ${title})`,
  );
  const retryEnds = new Set<string>();
  const newlyOnline = new Set<string>();
  const active = new Map<string, number>();
  const readState = (row: Row): Status =>
    row.phase === "failed"
      ? "failed"
      : row.phase !== "ready"
        ? "checking"
        : (statuses.get(row.machine) ?? "ready");
  const retire = Effect.fn("RemoteShares.retire")(function* (id: string) {
    const now = yield* Clock.currentTimeMillis;
    const [old] =
      yield* sql<Row>`UPDATE friend_remote SET friend=NULL,ended=${now} WHERE id=${id} AND friend IS NOT NULL RETURNING machine`;
    if (old) {
      retryEnds.add(old.machine);
      store.disconnect(undefined, id);
      yield* changed;
    }
  }, Effect.uninterruptible);
  const verify = Effect.fn("RemoteShares.verify")(function* (
    row: Row,
    snapshot?: MeshControl.HelperStatus,
  ) {
    if (!row.friend || row.phase !== "ready") return false;
    if (row.controller && !(yield* store.verify(row, snapshot))) {
      yield* retire(row.id);
      return false;
    }
    return true;
  });
  const pending = (row: Pick<Row, "id" | "machine" | "phase">) => ({
    waiting: titles.waiting(row),
    ...(row.phase === "ready" && !live.get(row.machine)?.has(row.id) ? { waitingStale: true } : {}),
  });
  const owner = Effect.fn("RemoteShares.owner")(function* (currentKey?: string) {
    const rows = yield* all;
    const disabled = yield* readOnly(
      sql<State["disabled"][number]>`SELECT friend AS friendId,machine,label FROM friend_disabled`,
    );
    const remote: State["remote"][number][] = [];
    let snapshot: MeshControl.HelperStatus | null | undefined;
    for (const row of rows) {
      if (!row.friend) continue;
      if (row.controller && row.phase === "ready") {
        // A delayed status event may predate a new grant. Verify once against the current helper.
        if (snapshot === undefined)
          snapshot = yield* control.status.pipe(Effect.orElseSucceed(() => null));
        if (snapshot?.enabled && snapshot.state === "online" && !(yield* verify(row, snapshot)))
          continue;
      }
      remote.push({
        friendId: row.friend,
        shareId: GuestShareId.make(row.id),
        ...(currentKey !== row.gateway ? { gateway: row.gateway } : {}),
        machine: row.machine,
        label: row.label,
        title: titles.get(row),
        status: readState(row),
        ...pending(row),
      });
    }
    return { disabled, remote };
  });
  const listing = Effect.fn("RemoteShares.listing")(function* (friend: string) {
    const rows = yield* readOnly(
      sql<Row>`SELECT * FROM friend_remote WHERE friend=${friend} AND phase='ready' AND reported=1`,
    );
    const result: FriendListing["threads"][number][] = [];
    let status: MeshControl.HelperStatus | undefined;
    for (const row of rows) {
      if (row.controller) status ??= yield* control.status;
      if (!(yield* verify(row, status))) continue;
      const item = live.get(row.machine)?.get(row.id);
      result.push(
        item
          ? summaryThread(item)
          : {
              shareId: GuestShareId.make(row.id),
              title: titles.get(row),
              updatedAt: DateTime.formatIso(DateTime.makeUnsafe(row.created)),
              unavailable: true,
            },
      );
    }
    return result;
  });
  const end = Effect.fn("RemoteShares.end")(function* (machine: string, id: string) {
    const response = yield* shareRequest(
      control,
      machine,
      "/end?share=" + encodeURIComponent(id),
      "",
    );
    if (response.statusCode !== 204) return yield* failure("offline");
  }, Effect.scoped);
  const flush = Effect.fn("RemoteShares.flush")(function* (machine: string) {
    const rows = yield* readOnly(
      sql<Row>`SELECT * FROM friend_remote WHERE machine=${machine} AND friend IS NULL`,
    );
    const now = yield* Clock.currentTimeMillis;
    if (rows.some((r) => r.ended === null))
      yield* sql`UPDATE friend_remote SET ended=${now} WHERE machine=${machine} AND friend IS NULL AND ended IS NULL`;
    for (const row of rows) {
      if (!row.ended || now - row.ended < attemptRetention) {
        yield* end(machine, row.id);
        if (now - row.created < grace) continue;
      }
      yield* sql`DELETE FROM friend_remote WHERE id=${row.id} AND machine=${machine} AND friend IS NULL`;
      yield* titles.forget(row.id);
    }
    return rows.some((row) => now - row.created < grace) ? 1 : 0;
  });
  const deliverEnds = Effect.fn("RemoteShares.deliverEnds")(function* (machine: string) {
    let delay = 1000;
    while (true) {
      const result = yield* flush(machine).pipe(Effect.result);
      if (result._tag === "Success" && result.success === 0) {
        yield* wake;
        return;
      }
      yield* Effect.sleep(result._tag === "Success" ? grace : delay);
      delay = Math.min(delay * 2, 300000);
    }
  });
  const apply = Effect.fn("RemoteShares.apply")(function* (
    machine: string,
    items: Map<string, Summary>,
    now: number,
    delta?: string,
  ) {
    const rows = yield* readOnly(
      sql<Row>`SELECT * FROM friend_remote WHERE machine=${machine} ${delta ? sql`AND id=${delta}` : sql``}`,
    );
    const known = new Map(rows.map((r) => [r.id, r]));
    const next = delta
      ? (live.get(machine) ?? new Map<string, Summary>())
      : new Map<string, Summary>();
    const previous = delta ? next.get(delta) : undefined;
    const refreshMachine = !!live.get(machine)?.size || statuses.get(machine) !== "ready";
    let removed = false;
    let retry = false;
    for (const id of delta ? [delta] : new Set([...known.keys(), ...items.keys()])) {
      const row = known.get(id);
      const item = items.get(id);
      const decision = reconcileShare(row, !!item, now);
      next.delete(id);
      if (decision === "end") {
        if (!row) yield* end(machine, id);
        else retry = true;
        continue;
      }
      if (!row) continue;
      if (decision === "delete") {
        const [gone] =
          yield* sql`DELETE FROM friend_remote WHERE machine=${machine} AND id=${id} AND phase=${row.phase} AND created=${row.created} AND friend IS ${row.friend} RETURNING id`.pipe(
            Effect.tap(([deleted]) =>
              deleted && row.friend && row.phase !== "ready" ? store.friendRemoved : Effect.void,
            ),
            Effect.uninterruptible,
          );
        if (!gone) continue;
        removed = true;
        store.disconnect(undefined, id);
        yield* titles.forget(id);
        yield* wake;
      } else if (decision === "show" && item) {
        yield* titles.report(row, item.title, waiting(item));
        next.set(id, item);
      }
    }
    if (next.size) live.set(machine, next);
    else live.delete(machine);
    statuses.set(machine, "ready");
    if (retry) {
      retryEnds.add(machine);
      yield* wake;
    }
    if (delta) {
      const friend = known.get(delta)?.friend;
      const current = next.get(delta);
      if (friend && (previous || current || removed))
        yield* store.listChanged(
          friend,
          !previous ||
            !current ||
            previous.title !== current.title ||
            waiting(previous) !== waiting(current),
        );
    } else if (refreshMachine || removed || next.size) yield* store.changed;
  });
  const follow = Effect.fn("RemoteShares.follow")(function* (machine: string) {
    const requestedAt = yield* Clock.currentTimeMillis;
    const response = yield* shareRequest(control, machine, "/list");
    if (response.statusCode !== 200) return yield* failure("offline");
    const accept = inventory();
    let empty = false;
    yield* inventoryStream(response).pipe(
      Stream.runForEach((event) =>
        Effect.gen(function* () {
          const now = yield* Clock.currentTimeMillis;
          const items = accept(event, now);
          if (!items) return yield* failure("invalid");
          empty = items.size === 0;
          yield* apply(
            machine,
            items,
            "snapshot" in event ? requestedAt : now,
            "snapshot" in event
              ? undefined
              : "remove" in event
                ? event.remove
                : event.update.shareId,
          );
        }),
      ),
    );
    if (!empty) return yield* failure("offline");
  }, Effect.scoped);
  const listen = Effect.fn("RemoteShares.listen")(function* (machine: string) {
    let delay = 1000;
    while (true) {
      const result = yield* follow(machine).pipe(Effect.result);
      if (result._tag === "Failure") {
        const reason = unavailable(result.failure).reason;
        const status = reason === "invalid" ? "attention" : reason === "update" ? "update" : "away";
        if (live.delete(machine)) delay = 1000;
        if (statuses.get(machine) !== status) {
          statuses.set(machine, status);
          yield* store.changed;
        }
      }
      yield* Effect.sleep(delay);
      delay = Math.min(300000, 2 * delay);
    }
  });
  const check = Effect.fn("RemoteShares.check")(function* (row: Row) {
    let delay = 1000;
    let onlineSince: number | undefined;
    let ready = false;
    while (gateway?.enabled()) {
      const helper = yield* control.status.pipe(Effect.orElseSucceed(() => null));
      if (!gateway.enabled()) return;
      if (
        MeshControl.isTailscaleTransportOnline(helper) &&
        helper?.share_api === 1 &&
        helper.tailnet
      ) {
        if (helper.instance_id !== row.gateway || helper.tailnet !== row.tailnet) break;
        const now = yield* Clock.currentTimeMillis;
        onlineSince ??= now;
        const discovered = helper.peers.some(
          (p) => p.instance_id === row.machine && MeshControl.isPeerTailscaleOnline(helper, p),
        );
        const code = yield* shareRequest(
          control,
          row.machine,
          "/check?share=" + encodeURIComponent(row.id),
        ).pipe(
          Effect.map((r) => r.statusCode),
          Effect.scoped,
          Effect.orElseSucceed(() => undefined),
        );
        const decision = checkDecision(code, discovered, now - onlineSince);
        if (decision !== "retry") {
          ready = decision === "ready";
          break;
        }
      } else onlineSince = undefined;
      yield* Effect.sleep(delay);
      delay = Math.min(10000, delay * 2);
    }
    if (!gateway?.enabled()) return;
    const [updated] =
      yield* sql`UPDATE friend_remote SET phase=${ready ? "ready" : "failed"} WHERE id=${row.id} AND friend IS NOT NULL AND phase='checking' RETURNING id`;
    if (updated) {
      if (ready) {
        statuses.delete(row.machine);
        // A live List may already have sent the new row before Check committed.
        // Only its next authoritative snapshot can mark that row as reported.
        yield* FiberMap.remove(lists, row.machine);
      }
      yield* changed;
    }
  });
  const refresh = Effect.fn("RemoteShares.refresh")(function* () {
    const online = new Set(newlyOnline);
    newlyOnline.clear();
    const retries = new Set(retryEnds);
    retryEnds.clear();
    const rows = yield* all;
    const desired = new Set<string>();
    const knownMachines = new Set(rows.map((row) => row.machine));
    for (const key of statuses.keys()) if (!knownMachines.has(key)) statuses.delete(key);
    for (const key of live.keys()) if (!knownMachines.has(key)) live.delete(key);
    const toEnd = new Set<string>();
    const enabled = gateway?.enabled();
    const checking = new Set(
      rows.filter((r) => enabled && r.friend && r.phase === "checking").map((r) => r.id),
    );
    for (const [id] of Array.from(checks))
      if (!checking.has(id)) yield* FiberMap.remove(checks, id);
    for (const row of rows) {
      if (!row.friend) {
        yield* titles.forget(row.id);
        toEnd.add(row.machine);
      } else if (!enabled) continue;
      else if (row.phase === "checking")
        yield* FiberMap.run(checks, row.id, check(row).pipe(Effect.ignore), {
          onlyIfMissing: true,
        });
      else if (row.phase !== "failed" && viewers.has(row.friend)) desired.add(row.machine);
    }
    for (const [key] of Array.from(lists))
      if (!desired.has(key) || online.has(key)) {
        yield* FiberMap.remove(lists, key);
        if (live.delete(key)) yield* store.ownerChanged;
      }
    for (const key of desired)
      yield* FiberMap.run(lists, key, listen(key), { onlyIfMissing: true });
    for (const [key] of Array.from(endings))
      if (!toEnd.has(key) || online.has(key) || retries.has(key))
        yield* FiberMap.remove(endings, key);
    for (const key of toEnd)
      yield* FiberMap.run(endings, key, deliverEnds(key), { onlyIfMissing: true });
    return desired.size + toEnd.size;
  });
  if (gateway) {
    let watching = false;
    const observations = yield* FiberMap.make<string, void, never>();
    yield* initialAndChanges(transitions, undefined).pipe(
      Stream.runForEach(() =>
        Effect.gen(function* () {
          const count = yield* refresh();
          if (!count && watching) {
            watching = false;
            yield* FiberMap.clear(observations);
          }
          if (count && !watching) {
            watching = true;
            let previous: Set<string> | undefined;
            yield* FiberMap.run(
              observations,
              "mesh",
              gateway.helperChanges.pipe(
                Stream.runForEach((status) => {
                  const current = new Set(
                    status
                      ? status.peers
                          .filter((p) => MeshControl.isPeerTailscaleOnline(status, p))
                          .map((p) => p.instance_id)
                      : [],
                  );
                  if (previous)
                    for (const key of current) if (!previous.has(key)) newlyOnline.add(key);
                  previous = current;
                  return newlyOnline.size ? wake : Effect.void;
                }),
              ),
            );
          }
        }).pipe(Effect.ignore),
      ),
      Effect.forkScoped,
    );
  }
  const view = (friend: string) =>
    Effect.acquireRelease(
      Effect.gen(function* () {
        yield* FiberMap.remove(graceJobs, friend);
        viewers.set(friend, (viewers.get(friend) ?? 0) + 1);
        yield* wake;
      }),
      () =>
        Effect.gen(function* () {
          const left = (viewers.get(friend) ?? 1) - 1;
          viewers.set(friend, left);
          if (!left)
            yield* FiberMap.run(
              graceJobs,
              friend,
              Effect.sleep(60000).pipe(
                Effect.andThen(
                  Effect.suspend(() => {
                    if (viewers.get(friend) !== 0) return Effect.void;
                    viewers.delete(friend);
                    return wake.pipe(Effect.asVoid);
                  }),
                ),
              ),
            );
        }),
    );
  type Change = Extract<FriendsAction, { type: "reserve" | "confirm" | "cancel" | "allowMachine" }>;
  const change = Effect.fn("RemoteShares.change")(function* (input: Change, peer?: MeshPeer) {
    const invitedBy = yield* Effect.interruptible(store.manager(peer));
    const controller = peer?.controllerId ?? null;
    const generation = peer?.generation ?? null;
    const now = yield* Clock.currentTimeMillis;
    if (input.type === "reserve" || input.type === "confirm") {
      const status = yield* Effect.interruptible(store.inTailnet(input.tailnet));
      if (status.instance_id !== input.gateway || input.gateway === input.machine)
        return yield* failure("changed");
    }
    const ended = yield* sql.withTransaction(
      Effect.gen(function* () {
        if (input.type === "allowMachine") {
          if (input.allowed) {
            yield* sql`DELETE FROM friend_disabled WHERE machine=${input.machine} AND friend=${input.friendId}`;
            return [];
          }
          yield* sql`INSERT INTO friend_disabled(friend,machine,label) VALUES(${input.friendId},${input.machine},${input.label}) ON CONFLICT DO NOTHING`;
          return yield* sql<Row>`UPDATE friend_remote SET friend=NULL,ended=${now} WHERE machine=${input.machine} AND friend=${input.friendId} RETURNING *`;
        }
        const [row] = yield* sql<Row>`SELECT * FROM friend_remote WHERE id=${input.id}`;
        if (input.type === "cancel") {
          if (!row?.friend || input.gateway !== row.gateway) return [];
          yield* sql`UPDATE friend_remote SET friend=NULL,ended=${now} WHERE id=${row.id}`;
          if (row.phase === "ready" && input.inviteHash)
            yield* sql`DELETE FROM friends WHERE id=${row.friend} AND invite=${input.inviteHash} AND joined IS NULL
          AND NOT EXISTS (SELECT 1 FROM friend_shares WHERE friend=${row.friend})
          AND NOT EXISTS (SELECT 1 FROM friend_remote WHERE friend=${row.friend})`;
          return [row];
        }
        if (
          row &&
          (!row.friend ||
            row.gateway !== input.gateway ||
            row.machine !== input.machine ||
            row.tailnet !== input.tailnet ||
            row.controller !== controller ||
            row.generation !== generation ||
            row.phase === "failed")
        )
          return yield* failure("changed");
        if (input.type === "confirm") {
          if (!row) return yield* failure("changed");
          if (row.phase !== "reserved") return [];
          yield* sql`UPDATE friend_remote SET phase='checking' WHERE id=${input.id}`;
          if (!input.replaces || input.replaces === row.id) return [];
          return yield* sql<Row>`UPDATE friend_remote SET friend=NULL,ended=${now}
            WHERE id=${input.replaces} AND machine=${row.machine} AND gateway=${row.gateway}
            AND thread=${row.thread} AND friend IS NOT NULL RETURNING *`;
        }
        if (row) {
          if (row.thread !== input.threadId || row.friend !== input.friendId)
            return yield* failure("changed");
          if (row.phase === "reserved") {
            // A saved offer cannot outlive the source's cancellation record.
            const [attempt] =
              yield* sql`SELECT 1 FROM friend_attempts WHERE id=${row.id} AND created>=${now - attemptRetention}`;
            if (!attempt) return yield* failure("changed");
            // Protect Host against an older List in flight when this retry was accepted.
            if (now - row.created >= grace / 2)
              yield* sql`UPDATE friend_remote SET created=${now} WHERE id=${row.id}`;
          }
          return [];
        }
        if (
          Math.abs(now - input.issued) > 86400000 ||
          store.has(input.id) ||
          (yield* sql`SELECT 1 FROM friend_disabled WHERE friend=${input.friendId} AND machine=${input.machine}`)
            .length ||
          (yield* sql`SELECT 1 FROM friend_remote WHERE machine=${input.machine} LIMIT 1 OFFSET 499`)
            .length
        )
          return yield* failure("denied");
        yield* sql`DELETE FROM friend_attempts WHERE created<${now - attemptRetention}`;
        const [fresh] =
          yield* sql`INSERT INTO friend_attempts(id,created) VALUES(${input.id},${now}) ON CONFLICT DO NOTHING RETURNING id`;
        if (!fresh) return yield* failure("changed");
        if (input.inviteHash) {
          if ((yield* sql`SELECT 1 FROM friends WHERE id=${input.friendId}`).length)
            return yield* failure("changed");
          yield* sql`INSERT INTO friends(id,invite,expires,controller,generation,invited_by) VALUES(${input.friendId},${input.inviteHash},${now + 604800000},${controller},${generation},${invitedBy})`;
        } else if (
          !(yield* sql`SELECT 1 FROM friends WHERE id=${input.friendId} AND joined IS NOT NULL`)
            .length
        )
          return yield* failure("changed");
        yield* sql`INSERT INTO friend_remote(id,machine,label,thread,friend,title,controller,generation,created,gateway,tailnet)
        VALUES(${input.id},${input.machine},${input.label},${input.threadId},${input.friendId},${input.title},${controller},${generation},${now},${input.gateway},${input.tailnet})`;
        return [];
      }),
    );
    if (ended.length) yield* store.friendRemoved;
    for (const row of ended) {
      retryEnds.add(row.machine);
      store.disconnect(undefined, row.id);
    }
    yield* changed;
  });
  const reserving = new Set<{ id: string; machine: string; controller: string | undefined }>();
  const manage = Effect.fn("RemoteShares.manage")(function* (input: Change, peer?: MeshPeer) {
    if (input.type !== "reserve") return yield* change(input, peer);
    const attempt = { id: input.id, machine: input.machine, controller: peer?.controllerId };
    reserving.add(attempt);
    yield* change(input, peer).pipe(Effect.ensuring(Effect.sync(() => reserving.delete(attempt))));
  }, Effect.uninterruptible);
  const stopAll = Effect.fn("RemoteShares.stopAll")(function* (key: string | undefined) {
    const now = yield* Clock.currentTimeMillis;
    const pending: { id: string; created: number }[] = [];
    for (const attempt of reserving)
      if (!key || attempt.machine === key || attempt.controller === key)
        pending.push({ id: attempt.id, created: now });
    const end = sql<Row>`UPDATE friend_remote SET friend=NULL,ended=${now} WHERE friend IS NOT NULL ${key ? sql`AND (machine=${key} OR controller=${key})` : sql``} RETURNING *`;
    // Consume in-flight reserve IDs in the same write that ends existing reservations.
    const ended = yield* pending.length
      ? sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`DELETE FROM friend_attempts WHERE created<${now - attemptRetention}`;
            for (const batch of Arr.chunksOf(pending, 500))
              yield* sql`INSERT INTO friend_attempts ${sql.insert(batch)} ON CONFLICT DO NOTHING`;
            return yield* end;
          }),
        )
      : end;
    if (ended.length) yield* store.friendRemoved;
    for (const row of ended) {
      retryEnds.add(row.machine);
      store.disconnect(undefined, row.id);
    }
    yield* changed;
    yield* store.stopAll(key);
  }, Effect.uninterruptible);
  const recheck = Effect.fn("RemoteShares.recheck")(function* (readers: ReadonlySet<string>) {
    if (!readers.size) return;
    const grants = yield* readOnly(
      sql<Row>`SELECT * FROM friend_remote WHERE friend IN ${sql.in([...readers])} AND phase='ready' AND controller IS NOT NULL`,
    );
    if (!grants.length) return;
    const status = yield* control.status.pipe(Effect.orElseSucceed(() => null));
    if (!status?.enabled || status.state !== "online") return;
    for (const row of grants) yield* verify(row, status);
  });
  const forward = Effect.fn("RemoteShares.forward")(function* (
    friend: string,
    id: string,
    route: string,
    params: URLSearchParams,
    body?: string,
    name?: string,
  ) {
    const row = yield* one(id);
    if (!row || row.friend !== friend || !row.reported || !(yield* verify(row)))
      return yield* failure("changed");
    if (route === "/leave") {
      yield* retire(id);
      return;
    }
    const machine = row.machine;
    yield* Effect.acquireRelease(
      Effect.suspend(() => {
        const count = active.get(machine) ?? 0;
        if (count >= 62) return Effect.fail(failure("busy"));
        active.set(machine, count + 1);
        return Effect.void;
      }),
      () =>
        Effect.sync(() => {
          const count = (active.get(machine) ?? 1) - 1;
          if (count) active.set(machine, count);
          else active.delete(machine);
        }),
    );
    const response = yield* shareRequest(
      control,
      machine,
      route + "?" + params.toString(),
      body,
      name,
    );
    const kept = yield* one(id);
    if (!kept || kept.friend !== friend || !(yield* verify(kept))) return yield* failure("changed");
    if (response.statusCode === 429) return yield* failure("busy");
    if (response.statusCode === 400) return yield* failure("invalid");
    if (response.statusCode !== (route === "/suggest" ? 204 : 200))
      return yield* failure("offline");
    return response;
  });
  return {
    owner,
    totals: readOnly(
      sql<
        Pick<Row, "id" | "machine" | "phase">
      >`SELECT id,machine,phase FROM friend_remote WHERE friend IS NOT NULL`,
    ).pipe(
      Effect.map((rows) => ({
        hosted: rows.length,
        waiting: waitingSuggestions(rows.map(pending)),
      })),
    ),
    view,
    manage,
    listing,
    recheck,
    forward,
    stopAll,
    changed,
    sharingChanged: wake,
    removed: Effect.suspend(() => {
      for (const [key] of endings) retryEnds.add(key);
      return changed;
    }),
  };
});
export type RemoteShares = Effect.Success<ReturnType<typeof makeRemote>>;

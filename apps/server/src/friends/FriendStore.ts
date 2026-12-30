// oxlint-disable effecttsgo/node-builtin-import -- Only fixed-size random invitation and credential bytes are hashed.
import * as NodeCrypto from "node:crypto";
import { CommandId, GuestShareId, MessageId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  FriendAddress,
  FriendCredential,
  FriendName,
  FriendPublicName,
  FriendSecret,
  FriendsError,
  type FriendEntranceProvider,
  type FriendsAction,
  type FriendsState,
} from "@noli/contracts/friends";
import { pendingGuestMessageCount } from "@noli/contracts/guestShare";
import type { OrchestrationV2AppThread } from "@noli/contracts/orchestrationV2";
import { readOnly } from "@noli/shared/nodeSqliteClient";
import * as Arr from "effect/Array";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as DateTime from "effect/DateTime";
import * as SqlClient from "effect/sql/SqlClient";
import * as Clock from "effect/Clock";
import { MCP_APPROVAL_SUBJECT_PREFIX } from "../persistence/AuthPairingLinks.ts";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import { meshRoleMayLink, type MeshPeer } from "../mesh/MeshIngress.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";

export const Join = Schema.Struct({
  secret: FriendSecret,
  credential: FriendCredential,
  name: FriendName,
});
export const attemptRetention = 30 * 86400000;
const stoppedAttempt = (id: string) => "stop:" + id;
export const attemptId = () => CommandId.make(NodeCrypto.randomUUID());

export const initialAndChanges = <A>(source: PubSub.PubSub<A>, initial: A) =>
  Stream.unwrap(
    PubSub.subscribe(source).pipe(
      Effect.map((subscription) =>
        Stream.fromSubscription(subscription).pipe(Stream.prepend([initial])),
      ),
    ),
  );

const digest = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");
export const failure = (reason: FriendsError["reason"]) => new FriendsError({ reason });
const isFriendsError = Schema.is(FriendsError);
const isValidPublicName = Schema.is(FriendPublicName);
const isValidFriendAddress = Schema.is(FriendAddress);
export const unavailable = (cause: unknown) =>
  isFriendsError(cause) ? cause : failure("unavailable");
type Permissions = Pick<AuthenticatedSession, "subject" | "meshController" | "scopes">;
export const human = (session: Pick<AuthenticatedSession, "subject">) =>
  session.subject !== "mcp-client" && !session.subject.startsWith(MCP_APPROVAL_SUBJECT_PREFIX);
export const canOperate = (session: Permissions) =>
  human(session) && session.scopes.includes("orchestration:operate");
export function canManage(session: Permissions) {
  const peer = session.meshController;
  return (
    canOperate(session) &&
    session.scopes.includes("settings:write") &&
    (peer
      ? Boolean(peer.generation) && meshRoleMayLink(peer.role)
      : session.scopes.includes("access:write"))
  );
}
type Grant = { controller: string | null; generation: string | null };
type Friend = Grant & {
  id: string;
  name: string | null;
  credential: string | null;
  invite: string | null;
  expires: number;
  joined: number | null;
  seen: number;
  invited_by: string | null;
};
type Share = Grant & {
  id: string;
  thread: string;
  friend: string;
  gateway?: string;
  tailnet?: string;
};
export type Preferences = {
  name: string;
  enabled: number;
  cleanup_pending: number;
  cleanup_revision: number;
  provider: FriendEntranceProvider;
  public_name: string;
  custom_hostname: string | null;
  loopback_port: number;
  issued_address: string | null;
  prior_address: string | null;
};

export type NoteAddressExpected =
  | { readonly provider: "tailscale_funnel"; readonly publicName: string }
  | { readonly provider: "cloudflared"; readonly customHostname: string };

export interface EffectiveSharingConfig {
  readonly provider: FriendEntranceProvider;
  readonly publicName: string;
  readonly customHostname: string | null;
  readonly loopbackPort: number;
}
const make = Effect.gen(function* () {
  const { sql } = yield* FleetDatabase.FleetDatabase;
  const state = yield* SqlClient.SqlClient;
  const control = yield* MeshControl.MeshControl;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
  const updates = yield* PubSub.sliding<void>(1);
  const ownerChanged = PubSub.publish(updates, undefined);
  const removals = yield* PubSub.sliding<void>(1);
  const friendRemoved = PubSub.publish(removals, undefined);
  const listings = new Map<string, Set<() => void>>();
  const listChanges = (key: string) =>
    Stream.callback<void>(
      (queue) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            const listeners = listings.get(key) ?? new Set<() => void>();
            const notify = () => Queue.offerUnsafe(queue, undefined);
            listings.set(key, listeners);
            listeners.add(notify);
            notify();
            return notify;
          }),
          (notify) =>
            Effect.sync(() => {
              const listeners = listings.get(key);
              listeners?.delete(notify);
              if (!listeners?.size) listings.delete(key);
            }),
        ),
      { bufferSize: 1, strategy: "sliding" },
    );
  const listChanged = (key?: string, owner = true) =>
    Effect.suspend(() => {
      if (key) {
        for (const notify of listings.get(key) ?? []) notify();
      } else {
        for (const listeners of listings.values()) for (const notify of listeners) notify();
      }
      return owner ? ownerChanged : Effect.void;
    });
  const changed = listChanged();
  const credentials = new Map<string, string>();
  let removalRevision = 0;
  type Summary = Pick<OrchestrationV2AppThread, "id" | "title" | "updatedAt" | "guestShare">;
  const summaries = new WeakMap<Share, { current?: Summary }>();
  const active = new Map<string, Share>();
  const byThread = new Map<string, Share>();
  const settings = readOnly(sql<Preferences>`SELECT * FROM friend_settings`).pipe(
    Effect.map((rows) => rows[0]),
  );
  const readFriends = readOnly(sql<Friend>`SELECT * FROM friends`);
  const readShares = readOnly(sql<Share>`SELECT * FROM friend_shares`);
  for (const row of yield* readFriends) if (row.credential) credentials.set(row.credential, row.id);
  const subscribers = new Set<(friend?: string, share?: string) => void>();
  const disconnect = (friend: string | undefined, share?: string) => {
    for (const f of subscribers) f(friend, share);
  };
  const drop = Effect.fn("FriendStore.drop")(function* (row: Share) {
    summaries.delete(row);
    active.delete(row.id);
    if (byThread.get(row.thread)?.id === row.id) byThread.delete(row.thread);
    disconnect(row.gateway ?? row.friend, row.id);
    if (row.gateway) yield* sql`DELETE FROM friend_host_grants WHERE id=${row.id}`;
    else yield* sql`DELETE FROM friend_shares WHERE id=${row.id}`;
    yield* listChanged(row.gateway ?? row.friend);
  });
  const track = (row: Share) => {
    active.set(row.id, row);
    byThread.set(row.thread, row);
  };
  // The fleet and thread databases can be restored independently. The partial index
  // limits startup recovery to shared threads even on a machine with a large history.
  const projected = (threadId?: string) =>
    readOnly(state<{ thread: string; id: string; friend: string; host: string }>`
    SELECT thread_id AS thread, json_extract(payload_json, '$.guestShare.id') AS id,
           json_extract(payload_json, '$.guestShare.friendId') AS friend,
           json_extract(payload_json, '$.guestShare.host') AS host
    FROM orchestration_v2_projection_threads
    WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.guestShare.friendId') END IS NOT NULL
    ${threadId ? state`AND thread_id=${threadId}` : state``}
  `);
  const end = Effect.fn("FriendStore.end")(function* (thread: string, id: string) {
    yield* threads
      .dispatch({
        type: "thread.guest-share.close",
        threadId: ThreadId.make(thread),
        shareId: GuestShareId.make(id),
        commandId: CommandId.make("friend-stop:" + id),
      })
      .pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            if ((yield* projected(thread)).some((row) => row.id === id)) return yield* error;
          }),
        ),
      );
  });
  const close = Effect.fn("FriendStore.close")(function* (row: Share) {
    disconnect(row.gateway ?? row.friend, row.id);
    yield* end(row.thread, row.id);
    yield* drop(row);
  });
  const paired = (grant: Grant, status: MeshControl.HelperStatus) =>
    status.controllers.some(
      (c) =>
        c.controller_id === grant.controller &&
        c.generation === grant.generation &&
        meshRoleMayLink(c.role),
    );
  const verify = Effect.fn("FriendStore.verify")(function* (
    grant: Grant,
    snapshot?: MeshControl.HelperStatus,
  ) {
    if (!grant.controller) return true;
    const status = snapshot ?? (yield* control.status);
    if (status.state !== "online" || !status.enabled) return yield* failure("unavailable");
    if (paired(grant, status)) return true;
    yield* sql`UPDATE friends SET invite=NULL WHERE controller=${grant.controller} AND generation=${grant.generation} AND joined IS NULL AND invite IS NOT NULL`;
    for (const row of active.values())
      if (row.controller === grant.controller && row.generation === grant.generation)
        yield* close(row);
    return false;
  });
  const record = Effect.fn("FriendStore.record")(function* (row: Share) {
    const { thread } = yield* threads.getThreadRecords(ThreadId.make(row.thread), []);
    return thread.guestShare?.id === row.id &&
      thread.guestShare.friendId === row.friend &&
      thread.guestShare.host === (row.gateway ?? "self") &&
      !thread.deletedAt &&
      !thread.archivedAt &&
      thread.handoff?.state !== "departed"
      ? thread
      : null;
  });
  const inTailnet = Effect.fn("FriendStore.inTailnet")(function* (tailnet?: string) {
    const status = yield* control.status;
    if (
      !tailnet ||
      !status.tailnet ||
      !MeshControl.isTailscaleTransportOnline(status) ||
      status.share_api !== 1
    )
      return yield* failure("unavailable");
    if (status.tailnet !== tailnet) return yield* failure("changed");
    return status;
  });
  const admit = Effect.fn("FriendStore.admit")(function* (
    friend: string,
    id: string,
    gateway?: string,
  ) {
    const row = active.get(id);
    if (
      !row ||
      row.gateway !== gateway ||
      (!gateway && row.friend !== friend) ||
      !(yield* verify(row))
    )
      return yield* failure("changed");
    if (gateway) yield* inTailnet(row.tailnet);
    const thread = yield* record(row);
    if (!thread || !active.has(id)) return yield* failure("changed");
    return thread;
  });
  const changedThread = Effect.fn("FriendStore.threadChanged")(function* (
    thread: OrchestrationV2AppThread,
  ) {
    const row = byThread.get(thread.id);
    if (!row) return;
    summaries.delete(row);
    if (
      thread.guestShare?.id !== row.id ||
      thread.deletedAt ||
      thread.archivedAt ||
      thread.handoff?.state === "departed"
    ) {
      // A queued older event may predate an immediately following replacement.
      if (!(yield* record(row))) yield* drop(row);
    } else yield* listChanged(row.gateway ?? row.friend);
  });
  yield* threads.streamDomainEvents.pipe(
    Stream.runForEach((event) => {
      switch (event.type) {
        case "run.created":
        case "run.updated": {
          const activeRow = byThread.get(event.threadId);
          if (!activeRow) return Effect.void;
          summaries.delete(activeRow);
          return listChanged(activeRow.gateway ?? activeRow.friend).pipe(Effect.asVoid);
        }
        case "thread.guest-share-updated":
        case "thread.archived":
        case "thread.deleted":
        case "thread.metadata-updated":
          return byThread.has(event.threadId)
            ? changedThread(event.payload).pipe(Effect.ignore)
            : Effect.void;
        default:
          return Effect.void;
      }
    }),
    Effect.forkScoped,
  );
  const shares = new Map((yield* readShares).map((row) => [row.id, row]));
  const hosted = new Map(
    (yield* readOnly(sql<Share>`SELECT * FROM friend_host_grants`)).map((row) => [row.id, row]),
  );
  for (const row of yield* projected()) {
    const source = row.host === "self" ? shares : hosted;
    const saved = source.get(row.id);
    if (
      saved &&
      (saved.gateway ?? "self") === row.host &&
      saved.thread === row.thread &&
      saved.friend === row.friend
    ) {
      track(saved);
      source.delete(saved.id);
    } else yield* end(row.thread, row.id);
  }
  for (const row of [...shares.values(), ...hosted.values()]) yield* drop(row);
  // An invitation for a new remote friend stays provisional until Check succeeds.
  const checked = (friend: string) =>
    sql`NOT EXISTS (SELECT 1 FROM friend_remote WHERE friend=${friend} AND phase<>'ready')`;
  const join = Effect.fn("FriendStore.join")(function* (input: typeof Join.Type) {
    const token = digest(input.credential),
      hash = digest(input.secret);
    const revision = removalRevision;
    const [friend] = yield* readOnly(sql<Friend>`SELECT * FROM friends WHERE invite=${hash}`);
    if (!friend) return yield* failure("used");
    const retry = friend.credential === token;
    if (retry && credentials.get(token) === friend.id) return;
    if (!retry && credentials.has(token)) return yield* failure("known");
    const now = yield* Clock.currentTimeMillis;
    if (!retry && (friend.joined !== null || friend.expires <= now || !(yield* verify(friend))))
      return yield* failure("used");
    // A disconnected caller can lose its reply but must never strand a committed
    // redemption outside the admission cache. A concurrent removal always wins.
    yield* Effect.uninterruptible(
      Effect.gen(function* () {
        const [won] = retry
          ? []
          : yield* sql`UPDATE friends SET credential=${token},name=${input.name},joined=${now} WHERE id=${friend.id} AND invite=${hash} AND joined IS NULL AND expires>${now} AND ${checked(friend.id)} RETURNING id`;
        if (!won || revision !== removalRevision) {
          const before = removalRevision;
          const [same] = yield* readOnly(
            sql`SELECT id FROM friends WHERE id=${friend.id} AND credential=${token} AND invite=${hash}`,
          );
          if (!same) return yield* failure("used");
          if (before !== removalRevision) return yield* failure("unavailable");
        }
        credentials.set(token, friend.id);
        yield* changed;
      }),
    );
  });
  const manager = Effect.fn("FriendStore.manager")(function* (peer?: MeshPeer) {
    if (!peer) return null;
    const controller = (yield* control.status).controllers.find(
      (c) =>
        c.controller_id === peer.controllerId &&
        c.generation === peer.generation &&
        meshRoleMayLink(c.role),
    );
    if (!controller?.name) return yield* failure("denied");
    return controller.name;
  });
  const switches = yield* Semaphore.make(1);
  const setSharing = Effect.fn("FriendStore.setSharing")(function* (
    action: Extract<FriendsAction, { type: "enable" | "disable" }>,
    peer: MeshPeer | undefined,
    publish: (saved: Preferences | undefined) => Effect.Effect<void>,
    options?: {
      readonly validate?: (effective: EffectiveSharingConfig) => FriendsError | null;
    },
  ) {
    yield* manager(peer);
    // Validate and commit atomically under `switches`, then publish after commit so
    // a rolled-back transaction never desynchronizes in-memory state.
    yield* Effect.gen(function* () {
      const saved = yield* sql.withTransaction(
        Effect.gen(function* () {
          const [previous] = yield* sql<Preferences>`SELECT * FROM friend_settings`;
          if (action.type === "disable") {
            const [updated] = yield* sql<Preferences>`
              UPDATE friend_settings
              SET enabled = 0,
                  cleanup_pending = CASE WHEN provider = 'tailscale_funnel' THEN 1 ELSE cleanup_pending END,
                  cleanup_revision = CASE WHEN provider = 'tailscale_funnel' THEN cleanup_revision + 1 ELSE cleanup_revision END
              WHERE enabled = 1
              RETURNING *`;
            return updated;
          }
          const provider: FriendEntranceProvider =
            action.provider ?? previous?.provider ?? "tailscale_funnel";
          const publicName = action.publicName ?? previous?.public_name ?? "";
          const customHostname = action.customHostname ?? previous?.custom_hostname ?? null;
          const loopbackPort = action.loopbackPort ?? previous?.loopback_port ?? 7444;

          if (provider === "tailscale_funnel") {
            if (!isValidPublicName(publicName)) return yield* failure("invalid");
          } else {
            if (
              customHostname === null ||
              !isValidFriendAddress(customHostname) ||
              !Number.isInteger(loopbackPort) ||
              loopbackPort < 1024 ||
              loopbackPort > 65535
            ) {
              return yield* failure("invalid");
            }
          }

          const baselineProvider: FriendEntranceProvider = previous?.provider ?? "tailscale_funnel";
          const baselineHostname = previous?.custom_hostname ?? null;
          const baselinePort = previous?.loopback_port ?? 7444;
          if (
            peer !== undefined &&
            (provider !== baselineProvider ||
              customHostname !== baselineHostname ||
              loopbackPort !== baselinePort)
          ) {
            return yield* failure("denied");
          }

          const hasFriends = (yield* sql`SELECT 1 FROM friends LIMIT 1`).length > 0;
          if (previous && hasFriends) {
            if (
              previous.provider !== provider ||
              (provider === "tailscale_funnel" && previous.public_name !== publicName) ||
              (provider === "cloudflared" && previous.custom_hostname !== customHostname)
            ) {
              return yield* failure("changed");
            }
          }

          const extraError = options?.validate?.({
            provider,
            publicName,
            customHostname,
            loopbackPort,
          });
          if (extraError) return yield* extraError;

          const [updated] = yield* sql<Preferences>`
            INSERT INTO friend_settings(
              singleton, enabled, cleanup_pending, cleanup_revision,
              name, provider, public_name, custom_hostname, loopback_port
            )
            VALUES(1, 1, 0, 0, ${action.name}, ${provider}, ${publicName}, ${customHostname}, ${loopbackPort})
            ON CONFLICT(singleton) DO UPDATE SET
              enabled = 1,
              name = excluded.name,
              provider = excluded.provider,
              public_name = excluded.public_name,
              custom_hostname = excluded.custom_hostname,
              loopback_port = excluded.loopback_port,
              cleanup_pending = CASE
                WHEN excluded.provider = 'tailscale_funnel' THEN 0
                WHEN friend_settings.provider = 'tailscale_funnel' AND friend_settings.enabled = 1 THEN 1
                ELSE friend_settings.cleanup_pending
              END,
              cleanup_revision = CASE
                WHEN excluded.provider <> 'tailscale_funnel' AND friend_settings.provider = 'tailscale_funnel' AND friend_settings.enabled = 1
                  THEN friend_settings.cleanup_revision + 1
                ELSE friend_settings.cleanup_revision
              END,
              issued_address = CASE
                WHEN friend_settings.provider = excluded.provider
                  AND friend_settings.public_name = excluded.public_name
                  AND friend_settings.custom_hostname IS excluded.custom_hostname
                  THEN friend_settings.issued_address
                ELSE NULL
              END,
              prior_address = CASE
                WHEN friend_settings.provider = excluded.provider
                  AND friend_settings.public_name = excluded.public_name
                  AND friend_settings.custom_hostname IS excluded.custom_hostname
                  THEN friend_settings.prior_address
                ELSE NULL
              END
            WHERE friend_settings.enabled <> 1
               OR friend_settings.name <> excluded.name
               OR friend_settings.provider <> excluded.provider
               OR friend_settings.public_name <> excluded.public_name
               OR friend_settings.custom_hostname IS NOT excluded.custom_hostname
               OR friend_settings.loopback_port <> excluded.loopback_port
            RETURNING *`;
          return updated;
        }),
      );
      yield* publish(saved);
      yield* changed;
    }).pipe(Effect.uninterruptible, switches.withPermits(1));
  });
  /**
   * Atomically disables sharing only when currently enabled on `provider`, serialized under the
   * same `switches` permit as `setSharing` so token removal cannot race a concurrent enable.
   */
  const disableIfProvider = Effect.fn("FriendStore.disableIfProvider")(function* (
    provider: FriendEntranceProvider,
    publish: (saved: Preferences | undefined) => Effect.Effect<void>,
  ) {
    yield* Effect.gen(function* () {
      const saved = yield* sql.withTransaction(
        Effect.gen(function* () {
          const [updated] = yield* sql<Preferences>`
            UPDATE friend_settings
            SET enabled = 0,
                cleanup_pending = CASE
                  WHEN provider = 'tailscale_funnel' THEN 1
                  ELSE cleanup_pending
                END,
                cleanup_revision = CASE
                  WHEN provider = 'tailscale_funnel' THEN cleanup_revision + 1
                  ELSE cleanup_revision
                END
            WHERE singleton = 1 AND enabled = 1 AND provider = ${provider}
            RETURNING *`;
          return updated;
        }),
      );
      yield* publish(saved);
      if (saved !== undefined) yield* changed;
    }).pipe(Effect.uninterruptible, switches.withPermits(1));
  });
  // The two local databases and the live share indexes must agree even if the
  // caller disconnects after Open commits. Only pre-write Mesh lookups are interruptible.
  const commit = Effect.fn("FriendStore.commit")(function* (
    action: FriendsAction,
    peer: MeshPeer | undefined,
    pending?: { stopped: boolean },
  ) {
    const invitedBy = yield* Effect.interruptible(manager(peer));
    if (pending?.stopped) return yield* failure("changed");
    const controller = peer?.controllerId ?? null,
      generation = peer?.generation ?? null;
    const expires = (yield* Clock.currentTimeMillis) + 7 * 86400000;
    switch (action.type) {
      case "seen":
        yield* sql`UPDATE friends SET seen=1 WHERE id=${action.friendId} AND seen=0`;
        break;
      case "renew": {
        const [updated] =
          yield* sql`UPDATE friends SET invite=${digest(action.secret)},expires=${expires},controller=${controller},generation=${generation},invited_by=${invitedBy} WHERE id=${action.friendId} AND joined IS NULL AND ${checked(action.friendId)} RETURNING id`;
        if (!updated) return yield* failure("changed");
        break;
      }
      case "remove": {
        const id = action.friendId;
        // Delete the durable authority first. A concurrent Open has to confirm its row
        // after registering, and recovery closes any interrupted compensating close.
        const now = yield* Clock.currentTimeMillis;
        const [removed] = yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`UPDATE friend_remote SET ended=${now} WHERE friend=${id} AND ended IS NULL`;
            return yield* sql<{
              credential: string | null;
            }>`DELETE FROM friends WHERE id=${id} RETURNING credential`;
          }),
        );
        if (removed) removalRevision++;
        if (removed?.credential) credentials.delete(removed.credential);
        disconnect(id);
        if (removed) yield* friendRemoved;
        for (const row of active.values()) if (!row.gateway && row.friend === id) yield* close(row);
        break;
      }
      case "host":
      case "share": {
        const id = action.id,
          friend = action.friendId;
        const commandId = CommandId.make("friend-open:" + id);
        const row: Share = {
          id,
          friend,
          thread: action.threadId,
          controller,
          generation,
          ...(action.type === "host" ? { gateway: action.gateway, tailnet: action.tailnet } : {}),
        };
        let created = false;
        const current = active.get(id);
        if (
          current &&
          (current.gateway !== row.gateway ||
            current.thread !== row.thread ||
            current.friend !== friend)
        )
          return yield* failure("changed");
        if (
          current &&
          (current.controller !== controller ||
            current.generation !== generation ||
            current.tailnet !== row.tailnet)
        )
          return yield* failure("changed");
        if (!current && Option.isSome(yield* receipts.getByCommandId(commandId)))
          return yield* failure("changed");
        if (action.type === "host") {
          const status = yield* Effect.interruptible(inTailnet(action.tailnet));
          if (status.instance_id !== action.machine || action.machine === action.gateway)
            return yield* failure("changed");
          if (current) {
            if (!(yield* record(current)) || active.get(id) !== current)
              return yield* failure("changed");
            return;
          }
          const [saved] =
            yield* sql<Share>`INSERT INTO friend_host_grants(id,gateway,thread,friend,controller,generation,tailnet)
            SELECT ${id},${action.gateway},${row.thread},${friend},${controller},${generation},${action.tailnet}
            WHERE NOT EXISTS (SELECT 1 FROM friend_attempts WHERE id=${stoppedAttempt(id)})
            ON CONFLICT(id) DO NOTHING RETURNING *`;
          if (!saved) return yield* failure("changed");
        } else {
          yield* sql.withTransaction(
            Effect.gen(function* () {
              if ((yield* sql`SELECT 1 FROM friend_attempts WHERE id=${stoppedAttempt(id)}`).length)
                return yield* failure("changed");
              const [existing] = yield* sql<Friend>`SELECT * FROM friends WHERE id=${friend}`;
              if (existing && action.secret && existing.invite !== digest(action.secret))
                return yield* failure("changed");
              if (!action.secret && !existing?.joined) return yield* failure("changed");
              if (action.secret && !existing) {
                if (current) return yield* failure("changed");
                yield* sql`INSERT INTO friends(id,invite,expires,controller,generation,invited_by) VALUES(${friend},${digest(action.secret)},${expires},${controller},${generation},${invitedBy})`;
                created = true;
              }
              yield* sql`INSERT INTO friend_shares(id,thread,friend,controller,generation) VALUES(${id},${action.threadId},${friend},${controller},${generation}) ON CONFLICT(id) DO NOTHING`;
              const [saved] = yield* sql<Share>`SELECT * FROM friend_shares WHERE id=${id}`;
              if (
                !saved ||
                saved.friend !== friend ||
                saved.thread !== row.thread ||
                saved.controller !== controller ||
                saved.generation !== generation
              )
                return yield* failure("changed");
            }),
          );
        }
        const open = threads.dispatch({
          type: "thread.guest-share.open",
          commandId,
          threadId: action.threadId,
          shareId: GuestShareId.make(id),
          friendId: friend,
          host: row.gateway ?? "self",
          ...(action.type === "host" && action.name ? { guestName: action.name } : {}),
          expiresAt: "9999-12-31T23:59:59.000Z",
          ...(action.replaces ? { replaces: action.replaces } : {}),
          ...(invitedBy ? { invitedBy } : {}),
        });
        yield* Effect.andThen(pending?.stopped ? failure("changed") : Effect.void, open).pipe(
          Effect.tapError(() =>
            Effect.gen(function* () {
              if (!active.has(row.id)) yield* drop(row);
              if (created) {
                yield* sql`DELETE FROM friends WHERE id=${friend} AND joined IS NULL AND NOT EXISTS (SELECT 1 FROM friend_shares WHERE friend=${friend}) AND NOT EXISTS (SELECT 1 FROM friend_remote WHERE friend=${friend})`;
                yield* friendRemoved;
              }
            }),
          ),
          Effect.mapError(() => failure("changed")),
        );
        if (!(yield* record(row))) {
          yield* drop(row);
          return yield* failure("changed");
        }
        const old = byThread.get(row.thread);
        if (old && old.id !== id) yield* drop(old);
        if (!current && !pending?.stopped) track(row);
        const [kept] = row.gateway
          ? [true]
          : yield* readOnly(
              sql`SELECT 1 FROM friend_shares WHERE id=${id} AND thread=${row.thread} AND friend=${friend}`,
            );
        if (!kept || !active.has(id) || pending?.stopped) {
          yield* close(row);
          return yield* failure("changed");
        }
        break;
      }
      default:
        return yield* failure("denied");
    }
    yield* changed;
  });
  type CommitError = Effect.Error<ReturnType<typeof commit>>;
  const opening = new Map<
    string,
    {
      done: Deferred.Deferred<void, CommitError>;
      thread: string;
      gateway: string | undefined;
      controller: string | undefined;
      stopped: boolean;
    }
  >();
  const manage = Effect.fn("FriendStore.manage")(function* (
    action: FriendsAction,
    peer?: MeshPeer,
  ) {
    if (action.type !== "share" && action.type !== "host") return yield* commit(action, peer);
    // Stop must be able to cancel an Open even during the first controller lookup.
    const pending = opening.get(action.id);
    if (pending) {
      yield* Deferred.await(pending.done);
      return yield* commit(action, peer);
    }
    const done = Deferred.makeUnsafe<void, CommitError>();
    const attempt = {
      done,
      thread: action.threadId,
      gateway: action.type === "host" ? action.gateway : undefined,
      controller: peer?.controllerId,
      stopped: false,
    };
    opening.set(action.id, attempt);
    yield* Deferred.into(commit(action, peer, attempt), done).pipe(
      Effect.ensuring(Effect.sync(() => opening.delete(action.id))),
    );
    return yield* Deferred.await(done);
  }, Effect.uninterruptible);
  const cancelPending = Effect.fn("FriendStore.cancelPending")(function* (ids: string[]) {
    const cancelled: string[] = [];
    for (const id of ids) {
      const pending = opening.get(id);
      if (!pending || active.has(id)) continue;
      pending.stopped = true;
      cancelled.push(id);
    }
    if (!cancelled.length) return;
    // A crash may leave Open committed but not yet registered. Remove its
    // recovery grant and bar a delayed grant insert or retry in the same write.
    const created = yield* Clock.currentTimeMillis;
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`DELETE FROM friend_attempts WHERE created<${created - attemptRetention}`;
        for (const batch of Arr.chunksOf(cancelled, 500)) {
          const stops = Arr.map(batch, (id) => ({ id: stoppedAttempt(id), created }));
          yield* sql`INSERT INTO friend_attempts ${sql.insert(stops)} ON CONFLICT DO NOTHING`;
          yield* sql`DELETE FROM friend_host_grants WHERE id IN ${sql.in(batch)}`;
          yield* sql`DELETE FROM friend_shares WHERE id IN ${sql.in(batch)}`;
        }
      }),
    );
  }, Effect.uninterruptible);
  const resolve = Effect.fn("FriendStore.resolve")(function* (
    a: Extract<FriendsAction, { type: "send" | "dismiss" | "stop" }>,
  ) {
    if (a.type === "stop" && opening.get(a.shareId)?.thread === a.threadId)
      yield* cancelPending([a.shareId]);
    const row = active.get(a.shareId);
    if (a.type === "stop" && !row) {
      const [orphan] = yield* projected(a.threadId);
      if (orphan?.id === a.shareId) yield* end(a.threadId, a.shareId);
      return;
    }
    if (!row || row.thread !== a.threadId) return yield* failure("changed");
    if (a.type === "stop") return yield* close(row);
    if (!(yield* verify(row))) return yield* failure("changed");
    const id = "friend-" + a.type + ":" + a.shareId + ":" + a.guestMessageId;
    const base = {
      threadId: a.threadId,
      shareId: a.shareId,
      guestMessageId: a.guestMessageId,
      commandId: attemptId(),
    };
    yield* threads.dispatch(
      a.type === "send"
        ? { ...base, type: "thread.guest-message.send", messageId: MessageId.make(id) }
        : { ...base, type: "thread.guest-message.dismiss" },
    );
  });
  const fetchStatus = control.status.pipe(Effect.orElseSucceed(() => null));
  const list = Effect.fn("FriendStore.list")(function* (
    friend?: string,
    snapshot?: MeshControl.HelperStatus | null,
    gateway?: string,
  ) {
    const shares: (FriendsState["shares"][number] & {
      answers?: { id: string; status: "pending" | "sent" | "dismissed" }[];
    })[] = [];
    for (const row of active.values()) {
      if ((gateway !== "*" && row.gateway !== gateway) || (friend && row.friend !== friend))
        continue;
      if (gateway && gateway !== "*") {
        snapshot ??= yield* fetchStatus;
        if (
          !MeshControl.isTailscaleTransportOnline(snapshot) ||
          !snapshot?.tailnet ||
          snapshot.tailnet !== row.tailnet
        )
          return yield* failure("unavailable");
      }
      if (row.controller) {
        if (snapshot === undefined) snapshot = yield* fetchStatus;
        if (!snapshot || !snapshot.enabled || snapshot.state !== "online") {
          if (friend || (gateway && gateway !== "*")) return yield* failure("unavailable");
        } else if (!(yield* verify(row, snapshot))) continue;
      }
      // An event during the read detaches this slot, so a late result cannot
      // refill the cache after invalidation.
      const slot = summaries.get(row) ?? {};
      if (!slot.current) summaries.set(row, slot);
      const thread = slot.current ?? (yield* record(row));
      if (thread && active.get(row.id) === row) {
        slot.current ??= {
          id: thread.id,
          title: thread.title,
          updatedAt: thread.updatedAt,
          guestShare: thread.guestShare,
        };
        shares.push({
          threadId: thread.id,
          shareId: GuestShareId.make(row.id),
          friendId: row.friend,
          ...(row.gateway ? { gateway: row.gateway } : {}),
          title: thread.title,
          updatedAt: DateTime.formatIso(thread.updatedAt),
          waiting: pendingGuestMessageCount(thread.guestShare),
          ...(friend || (gateway && gateway !== "*")
            ? {
                answers:
                  thread.guestShare?.messages.map((m) => ({ id: m.id, status: m.status })) ?? [],
              }
            : {}),
        });
      }
    }
    return shares;
  });
  return {
    settings,
    friendRemoved,
    removals,
    pendingCleanup: readOnly(
      sql<{ forget: number; revision: number }>`
        SELECT (provider <> 'tailscale_funnel' OR NOT EXISTS (SELECT 1 FROM friends)) AS forget,
               cleanup_revision AS revision
        FROM friend_settings
        WHERE cleanup_pending = 1 AND (enabled = 0 OR provider <> 'tailscale_funnel')`,
    ).pipe(
      Effect.map(([row]) => (row ? { forget: !!row.forget, revision: row.revision } : undefined)),
    ),
    // A stop that kept the Funnel name cannot acknowledge the last friend's concurrent removal.
    confirmCleanup: (forgot: boolean, revision: number) =>
      sql`
        UPDATE friend_settings
        SET cleanup_pending = 0
        WHERE cleanup_pending = 1
          AND cleanup_revision = ${revision}
          AND (enabled = 0 OR provider <> 'tailscale_funnel')
          AND (${forgot ? 1 : 0} OR (provider = 'tailscale_funnel' AND EXISTS (SELECT 1 FROM friends)))
        RETURNING singleton`.pipe(Effect.map((rows) => rows.length > 0)),
    noteAddress: Effect.fn("FriendStore.noteAddress")(function* (
      address: string,
      expected: NoteAddressExpected,
    ) {
      const [updated] =
        expected.provider === "tailscale_funnel"
          ? yield* sql<{ issued_address: string | null; prior_address: string | null }>`
              UPDATE friend_settings
              SET prior_address = issued_address, issued_address = ${address}
              WHERE enabled = 1
                AND provider = 'tailscale_funnel'
                AND public_name = ${expected.publicName}
                AND issued_address IS NOT ${address}
              RETURNING issued_address, prior_address`
          : yield* sql<{ issued_address: string | null; prior_address: string | null }>`
              UPDATE friend_settings
              SET prior_address = issued_address, issued_address = ${address}
              WHERE enabled = 1
                AND provider = 'cloudflared'
                AND custom_hostname IS ${expected.customHostname}
                AND issued_address IS NOT ${address}
              RETURNING issued_address, prior_address`;
      return updated;
    }),
    readFriends,
    owner: Effect.fn("FriendStore.owner")(function* (includeHosted: boolean) {
      const rows = yield* readFriends;
      const snapshot = rows.some((row) => row.controller) ? yield* fetchStatus : undefined;
      const shares = yield* list(undefined, snapshot, includeHosted ? "*" : undefined);
      const friends = rows.map((f) => ({
        id: f.id,
        name: f.name,
        invitedBy: f.invited_by,
        ...(f.controller && snapshot?.enabled && snapshot.state === "online" && !paired(f, snapshot)
          ? { unpaired: true }
          : {}),
        joinedAt: f.joined,
        expiresAt: f.expires,
        seen: !!f.seen,
      }));
      return { friends, shares };
    }),
    manage,
    verify,
    paired,
    manager,
    inTailnet,
    count: () => active.size,
    has: (id: string, gateway?: string) => active.get(id)?.gateway === gateway && active.has(id),
    stop: Effect.fn("FriendStore.stop")(function* (id: string, gateway: string) {
      if (opening.get(id)?.gateway === gateway) yield* cancelPending([id]);
      const row = active.get(id);
      if (row?.gateway === gateway) yield* close(row);
    }, Effect.uninterruptible),
    stopAll: Effect.fn("FriendStore.stopAll")(function* (machine: string | undefined) {
      const ids: string[] = [];
      for (const [id, pending] of opening)
        if (!machine || pending.gateway === machine || pending.controller === machine) ids.push(id);
      yield* cancelPending(ids);
      for (const row of active.values())
        if (!machine || row.gateway === machine || row.controller === machine) yield* close(row);
    }, Effect.uninterruptible),
    setSharing,
    disableIfProvider,
    resolve,
    admit,
    list,
    join,
    recheck: Effect.fn("FriendStore.recheck")(function* (readers: ReadonlySet<string>) {
      const checked = new Set<string>();
      let snapshot: MeshControl.HelperStatus | null | undefined;
      for (const row of active.values()) {
        if (!row.controller || !readers.has(row.gateway ?? row.friend)) continue;
        // This tick is shared by every live reader. Only an authoritative
        // controller list can revoke a grant. New requests still require verify.
        snapshot ??= yield* fetchStatus;
        if (!snapshot?.enabled || snapshot.state !== "online") return;
        const key = row.controller + "\0" + row.generation;
        if (checked.has(key)) continue;
        checked.add(key);
        yield* verify(row, snapshot);
      }
    }),
    changed,
    listChanges,
    listChanged,
    ownerChanged,
    disconnect,
    subscribers,
    updates,
    authenticate: (token: string) => credentials.get(digest(token)),
  };
});
export class FriendStore extends Context.Service<FriendStore, Effect.Success<typeof make>>()(
  "noli/friends/FriendStore",
) {}
export const layer = Layer.effect(FriendStore, make).pipe(Layer.provide(CommandReceiptStore.layer));

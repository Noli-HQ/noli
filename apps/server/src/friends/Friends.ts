import {
  type FriendsAction,
  type FriendsState,
  type FriendEntrance,
  waitingSuggestions,
} from "@noli/contracts/friends";
import { managedCapabilityDenial } from "@noli/contracts/managedPolicy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import { makeRemote } from "./RemoteShares.ts";
import { MeshSessions } from "../mesh/MeshSessions.ts";
import { Mesh } from "../mesh/Mesh.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as FriendRelay from "./FriendRelay.ts";
import * as FriendStore from "./FriendStore.ts";
import { bind } from "./ingress.ts";

const { failure, unavailable, canManage, canOperate, human, initialAndChanges } = FriendStore;
export const stopEntrance = Effect.fn("Friends.stopEntrance")(function* (
  control: Pick<MeshControl.MeshControl["Service"], "status" | "statusAfter" | "statusWait">,
  forgetName: boolean,
) {
  // IPC 4 has no public listener or friends_off operation.
  if (!(yield* control.status).friends) return;
  const response = yield* control.statusAfter({
    op: "friends_off",
    ...(forgetName ? { public_name: "" } : {}),
  });
  let status = response.friends;
  let seq = 0;
  while (status?.state === "stopping") {
    const reply = yield* control.statusWait(seq, MeshControl.MAX_STATUS_WAIT_MS);
    if (!reply.status) return yield* failure("unavailable");
    status = reply.status.friends;
    seq = reply.seq;
  }
  if (status?.state !== "off") return yield* failure("unavailable");
});
const make = Effect.gen(function* () {
  const store = yield* FriendStore.FriendStore;
  const relay = yield* FriendRelay.FriendRelay;
  const control = yield* MeshControl.MeshControl;
  const policy = (yield* ServerSettings.ServerSettingsService).managedPolicy;
  const allowed =
    !managedCapabilityDenial(policy, "connect") &&
    !managedCapabilityDenial(policy, "remoteClients");
  const mesh = yield* Mesh;
  let prefs = yield* store.settings;
  let enabled = allowed && prefs?.enabled === 1;
  const remote = yield* makeRemote(
    allowed ? { helperChanges: mesh.helperChanges, enabled: () => enabled } : null,
  );
  const sessions = yield* MeshSessions;
  const endMachine = (key: string) => remote.stopAll(key).pipe(Effect.mapError(unavailable));
  sessions.beforeRemoval.add(endMachine);
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      sessions.beforeRemoval.delete(endMachine);
    }),
  );
  if (allowed) {
    yield* relay.resume;
    yield* bind(() => allowed, remote, true).pipe(
      Effect.catch(() =>
        Effect.logWarning("Private thread sharing is unavailable on this machine."),
      ),
    );
  }
  const entrance = yield* SubscriptionRef.make<FriendEntrance>({
    state: enabled ? "starting" : "off",
  });
  const switchChanged = yield* PubSub.sliding<boolean>(1);
  let publicListener: Effect.Success<ReturnType<typeof bind>> | undefined;
  const display = (status: MeshControl.HelperStatus): FriendEntrance =>
    status.friends?.state === "needs_login" && status.auth_url
      ? { ...status.friends, approval_url: status.auth_url }
      : (status.friends ?? { state: "unavailable" });
  const show = Effect.fn("Friends.show")(function* (status: MeshControl.HelperStatus) {
    const next = display(status);
    if (next.address && next.address !== prefs?.issued_address)
      prefs = yield* store.noteAddress(next.address);
    yield* SubscriptionRef.set(entrance, {
      ...next,
      ...(prefs?.prior_address ? { previousAddress: prefs.prior_address } : {}),
    });
  });
  const cleanup = Effect.gen(function* () {
    let delay = 1000;
    while (!enabled) {
      const forgetName = yield* store.pendingCleanup;
      if (forgetName === undefined) break;
      if (delay === 1000) yield* SubscriptionRef.set(entrance, { state: "stopping" });
      const stopped = yield* stopEntrance(control, forgetName).pipe(Effect.result);
      if (stopped._tag === "Success") {
        if (yield* store.confirmCleanup(forgetName)) break;
        delay = 1000;
        continue;
      }
      yield* SubscriptionRef.set(entrance, { state: "cleanup_failed" });
      yield* Effect.sleep(delay);
      delay = Math.min(delay * 2, 60000);
    }
    if (!enabled) yield* SubscriptionRef.set(entrance, { state: "off" });
  });
  const follow = Effect.fn("Friends.follow")(function* (explicit: boolean | null) {
    if (!prefs) return yield* SubscriptionRef.set(entrance, { state: "off" });
    if (!enabled)
      return yield* initialAndChanges(store.removals, undefined).pipe(
        Stream.runForEach(() => cleanup),
      );
    publicListener = yield* bind(() => enabled, remote);
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        publicListener = undefined;
      }),
    );
    let loginRequested = explicit === true;
    let seq = 0;
    let delay = 250;
    while (enabled) {
      const result = yield* control
        .statusWait(seq, MeshControl.MAX_STATUS_WAIT_MS)
        .pipe(Effect.option);
      if (result._tag === "None") {
        yield* SubscriptionRef.set(entrance, { state: "unavailable" });
        yield* Effect.sleep(delay);
        delay = Math.min(delay * 2, 30000);
        seq = 0;
        continue;
      }
      const { status } = result.value;
      if (!status) continue;
      if (!status.friends) {
        yield* SubscriptionRef.set(entrance, { state: "unavailable" });
      } else if (!status.enabled && !loginRequested) {
        yield* SubscriptionRef.set(entrance, { state: "needs_login" });
      } else if (
        seq === 0 ||
        status.friends.state === "off" ||
        (loginRequested && status.state !== "starting")
      ) {
        const started = yield* control
          .statusAfter({ op: "friends_on", public_name: prefs.public_name })
          .pipe(Effect.option);
        if (started._tag === "None") {
          yield* SubscriptionRef.set(entrance, { state: "unavailable" });
          yield* Effect.sleep(delay);
          delay = Math.min(delay * 2, 30000);
          seq = 0;
          continue;
        }
        if (loginRequested && (!started.value.enabled || started.value.state === "needs_login"))
          yield* control.request({ op: "login" }).pipe(Effect.ignore);
        // Renaming restarts tsnet non-interactively. Wait for the new run to
        // report whether it needs login before consuming the user's request.
        loginRequested =
          loginRequested && started.value.enabled && started.value.state === "starting";
        yield* show(started.value);
      } else yield* show(status);
      delay = 250;
      seq = result.value.seq;
    }
  });
  if (allowed) {
    const switches = yield* PubSub.subscribe(switchChanged);
    yield* Stream.fromSubscription(switches).pipe(
      Stream.prepend([null]),
      Stream.switchMap((explicit) =>
        Stream.fromEffect(
          follow(explicit).pipe(
            Effect.scoped,
            Effect.tapError(() => SubscriptionRef.set(entrance, { state: "unavailable" })),
            Effect.retry({ schedule: Schedule.spaced("30 seconds"), times: 3 }),
            Effect.ignore,
          ),
        ),
      ),
      Stream.runDrain,
      Effect.forkScoped,
    );
  }
  const action = Effect.fn("Friends.action")(function* (
    session: AuthenticatedSession,
    input: FriendsAction,
  ) {
    if (!allowed || !canOperate(session)) return yield* failure("denied");
    switch (input.type) {
      // A person who can stop a thread can also end all sharing on this machine.
      case "stopAll":
        return yield* remote.stopAll(undefined);
      case "send":
      case "dismiss":
      case "stop":
        return yield* store.resolve(input);
      case "forget":
      case "join":
        if (!session.scopes.includes("access:write")) return yield* failure("denied");
        if (
          input.type === "join" &&
          (yield* SubscriptionRef.get(entrance)).address === input.invite.address
        )
          return yield* failure("invalid");
        return yield* relay.action(input);
      case "retry":
      case "discard":
      case "suggest":
      case "leave":
      case "opened":
        if (!session.scopes.includes("orchestration:read")) return yield* failure("denied");
        return yield* relay.action(input);
      default:
        if (!canManage(session)) return yield* failure("denied");
        if (
          (input.type === "share" ||
            input.type === "renew" ||
            input.type === "reserve" ||
            input.type === "confirm") &&
          (!enabled || (yield* SubscriptionRef.get(entrance)).state !== "on")
        )
          return yield* failure("unavailable");
        if (
          input.type === "reserve" ||
          input.type === "confirm" ||
          input.type === "allowMachine" ||
          input.type === "cancel"
        )
          return yield* remote.manage(input, session.meshController);
        if (input.type === "enable" || input.type === "disable")
          return yield* store.setSharing(input, session.meshController, (saved) =>
            Effect.gen(function* () {
              const renameOnly =
                enabled &&
                input.type === "enable" &&
                prefs?.public_name === input.publicName &&
                prefs.name !== input.name;
              prefs = saved ?? prefs;
              const wasEnabled = enabled;
              enabled = input.type === "enable";
              if (wasEnabled !== enabled) yield* remote.sharingChanged;
              if (!enabled) {
                publicListener?.disconnect();
                yield* SubscriptionRef.set(entrance, { state: "stopping" });
              }
              if (!renameOnly) yield* PubSub.publish(switchChanged, enabled);
            }),
          );
        return yield* store.manage(input, session.meshController).pipe(
          Effect.tap(() => (input.type === "remove" ? remote.removed : Effect.void)),
          Effect.uninterruptible,
        );
    }
  }, Effect.mapError(unavailable));
  const watch = (session: AuthenticatedSession, acceptMesh = false) => {
    const manage = allowed && human(session) && canManage(session);
    const join = allowed && human(session) && session.scopes.includes("access:write");
    const details = acceptMesh && allowed && human(session);
    const operate = allowed && canOperate(session);
    const identity = (details ? mesh.helperChanges : Stream.succeed(null)).pipe(
      Stream.map((helper) => ({
        machine:
          helper?.share_api === 1
            ? {
                key: helper.instance_id,
                tailnet: helper.tailnet ?? "",
                online: helper.enabled && helper.state === "online" && !!helper.tailnet,
              }
            : null,
        controllers: manage ? helper?.controllers : undefined,
      })),
      Stream.changes,
    );
    const owner = Effect.fn("Friends.owner")(function* (key?: string) {
      const local = manage ? yield* store.owner(details) : { friends: [], shares: [] };
      const info = details && manage ? yield* remote.owner(key) : { disabled: [], remote: [] };
      if (details && !manage && operate) {
        // A chat-only operator can stop all shares, but cannot see any individual grant.
        const totals = yield* remote.totals;
        const shares = yield* store.list(undefined, undefined, "*");
        const hosted = store.count() + totals.hosted;
        return {
          ...local,
          info,
          hosted,
          waiting: {
            count: waitingSuggestions(shares).count + totals.waiting.count,
            uncertain: totals.waiting.uncertain || shares.length !== store.count(),
          },
        };
      }
      return { ...local, info, hosted: store.count() + info.remote.length };
    });
    return Stream.zipLatestAll(
      initialAndChanges(store.updates, undefined).pipe(
        Stream.zipLatest(identity),
        Stream.mapEffect(([, { machine }]) =>
          owner(machine?.key).pipe(Effect.map((data) => ({ ...data, machine }))),
        ),
      ),
      SubscriptionRef.changes(entrance),
      operate ? relay.connections : Stream.succeed([]),
    ).pipe(
      Stream.map(([{ info, hosted, machine, ...data }, status, connections]): FriendsState => ({
        ...(details && operate && !machine ? { hosted } : {}),
        ...(!machine && (info.remote.length || info.disabled.length)
          ? { offlineAccess: info }
          : {}),
        ...(machine
          ? {
              mesh: {
                ...machine,
                hosted: operate ? hosted : 0,
                ...info,
              },
            }
          : {}),
        allowed,
        manage,
        join,
        enabled,
        entrance: manage
          ? { ...status, ...(prefs?.public_name ? { public_name: prefs.public_name } : {}) }
          : { state: "off" },
        name: manage ? (prefs?.name ?? "") : "",
        connected: manage ? (publicListener?.count() ?? 0) : 0,
        ...data,
        connections,
      })),
      Stream.mapError(unavailable),
    );
  };
  return {
    watch,
    action,
    relay,
    mayRead: (session: AuthenticatedSession) =>
      allowed && canOperate(session) && session.scopes.includes("orchestration:read"),
  };
});
export class Friends extends Context.Service<Friends, Effect.Success<typeof make>>()(
  "noli/friends/Friends",
) {}
export const layer = Layer.effect(Friends, make).pipe(
  Layer.provide(FriendStore.layer),
  Layer.provide(FriendRelay.layer.pipe(Layer.provide(ServerSecretStore.layer))),
);

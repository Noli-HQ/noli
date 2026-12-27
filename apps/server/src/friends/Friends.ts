import {
  type FriendsAction,
  type FriendsState,
  type FriendEntrance,
  managedCapabilityDenial,
} from "@noli/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { MCP_APPROVAL_SUBJECT_PREFIX } from "../persistence/AuthPairingLinks.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as FriendRelay from "./FriendRelay.ts";
import * as FriendStore from "./FriendStore.ts";
import { bind } from "./ingress.ts";

const { failure, unavailable, canManage } = FriendStore;
const human = (session: AuthenticatedSession) =>
  session.subject !== "mcp-client" && !session.subject.startsWith(MCP_APPROVAL_SUBJECT_PREFIX);
const make = Effect.gen(function* () {
  const store = yield* FriendStore.FriendStore;
  const relay = yield* FriendRelay.FriendRelay;
  const control = yield* MeshControl.MeshControl;
  const policy = (yield* ServerSettings.ServerSettingsService).managedPolicy;
  const allowed =
    !managedCapabilityDenial(policy, "connect") &&
    !managedCapabilityDenial(policy, "remoteClients");
  let prefs = yield* store.settings;
  let enabled = allowed && prefs?.enabled === 1;
  const entrance = yield* SubscriptionRef.make<FriendEntrance>({
    state: enabled ? "starting" : "off",
  });
  const switchChanged = yield* PubSub.sliding<void>(1);
  const count = allowed ? yield* bind(() => enabled) : () => 0;
  const follow = Effect.gen(function* () {
    if (!enabled || !prefs) {
      yield* SubscriptionRef.set(entrance, { state: "off" });
      if (prefs && allowed)
        yield* control
          .request({
            op: "friends_off",
            ...((yield* store.readFriends).length ? {} : { public_name: "" }),
          })
          .pipe(Effect.ignore);
      return;
    }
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
      delay = 250;
      const { status } = result.value;
      if (!status) continue;
      if (!status.friends) {
        yield* SubscriptionRef.set(entrance, { state: "unavailable" });
        return;
      }
      if (seq === 0 || status.friends.state === "off") {
        const started = yield* control
          .statusAfter({ op: "friends_on", public_name: prefs.public_name })
          .pipe(Effect.option);
        if (started._tag === "None") {
          yield* SubscriptionRef.set(entrance, { state: "unavailable" });
          return;
        }
        if (!started.value.enabled || started.value.state === "needs_login")
          yield* control.request({ op: "login" }).pipe(Effect.ignore);
        yield* SubscriptionRef.set(
          entrance,
          started.value.friends ?? { state: "unavailable" as const },
        );
      } else
        yield* SubscriptionRef.set(
          entrance,
          status.friends.state === "needs_login" && status.auth_url
            ? { ...status.friends, approval_url: status.auth_url }
            : status.friends,
        );
      seq = result.value.seq;
    }
  });
  if (allowed)
    yield* Stream.fromPubSub(switchChanged).pipe(
      Stream.prepend([undefined]),
      Stream.switchMap(() => Stream.fromEffect(follow)),
      Stream.runDrain,
      Effect.forkScoped,
    );
  const action = Effect.fn("Friends.action")(function* (
    session: AuthenticatedSession,
    input: FriendsAction,
  ) {
    if (!allowed || !human(session) || !session.scopes.includes("orchestration:operate"))
      return yield* failure("denied");
    switch (input.type) {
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
      case "suggest":
      case "leave":
      case "opened":
        if (!session.scopes.includes("orchestration:read")) return yield* failure("denied");
        return yield* relay.action(input);
      default:
        if (!canManage(session)) return yield* failure("denied");
        if (
          (input.type === "share" || input.type === "renew") &&
          (!enabled || (yield* SubscriptionRef.get(entrance)).state !== "on")
        )
          return yield* failure("unavailable");
        yield* store.manage(input, session.meshController);
        if (
          input.type === "enable" ||
          input.type === "disable" ||
          (!enabled && input.type === "remove")
        ) {
          prefs = yield* store.settings;
          enabled = prefs?.enabled === 1;
          if (!enabled) store.disconnect();
          yield* PubSub.publish(switchChanged, undefined);
          yield* store.changed;
        }
    }
  }, Effect.mapError(unavailable));
  const watch = (session: AuthenticatedSession) => {
    const manage = allowed && human(session) && canManage(session);
    const join = allowed && human(session) && session.scopes.includes("access:write");
    const owner = Effect.gen(function* () {
      const friends = manage ? yield* store.readFriends : [];
      const shares = manage ? yield* store.list().pipe(Effect.orElseSucceed(() => [])) : [];
      return {
        friends: friends.map((f) => ({
          id: f.id,
          name: f.name,
          invitedBy: f.invited_by,
          joinedAt: f.joined,
          expiresAt: f.expires,
          seen: !!f.seen,
        })),
        shares,
      };
    });
    return Stream.zipLatestAll(
      Stream.fromPubSub(store.updates).pipe(
        Stream.prepend([undefined]),
        Stream.mapEffect(() => owner),
      ),
      SubscriptionRef.changes(entrance),
      allowed && human(session) && session.scopes.includes("orchestration:operate")
        ? relay.connections
        : Stream.succeed([]),
    ).pipe(
      Stream.map(([data, status, connections]): FriendsState => ({
        allowed,
        manage,
        join,
        enabled,
        entrance: manage
          ? { ...status, ...(prefs?.public_name ? { public_name: prefs.public_name } : {}) }
          : { state: "off" },
        name: manage ? (prefs?.name ?? "") : "",
        connected: manage ? count() : 0,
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
      allowed &&
      human(session) &&
      session.scopes.includes("orchestration:operate") &&
      session.scopes.includes("orchestration:read"),
  };
});
export class Friends extends Context.Service<Friends, Effect.Success<typeof make>>()(
  "noli/friends/Friends",
) {}
export const layer = Layer.effect(Friends, make).pipe(
  Layer.provide(FriendStore.layer),
  Layer.provide(FriendRelay.layer.pipe(Layer.provide(ServerSecretStore.layer))),
);

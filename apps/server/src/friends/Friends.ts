import {
  isLegacyTailscaleFriendAddress,
  type FriendsAction,
  type FriendsState,
  type FriendEntrance,
  waitingSuggestions,
} from "@noli/contracts/friends";
import { managedCapabilityDenial } from "@noli/contracts/managedPolicy";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import * as ManagedTools from "../managedTools/ManagedTools.ts";
import {
  CLOUDFLARED_TOKEN_SECRET,
  CloudflaredTunnel,
  layer as cloudflaredTunnelLayer,
  parseAndCanonicalizeCloudflaredToken,
  type CloudflaredListenerHandle,
  type CloudflaredTunnelState,
} from "../publicIngress/CloudflaredTunnel.ts";
import { makeRemote } from "./RemoteShares.ts";
import { MeshSessions } from "../mesh/MeshSessions.ts";
import {
  type FriendHelperSlice,
  type FriendsHelperUpdate,
  Mesh,
  projectFriendsSlice,
} from "../mesh/Mesh.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as FriendRelay from "./FriendRelay.ts";
import * as FriendStore from "./FriendStore.ts";
import { bind, bindLoopback } from "./ingress.ts";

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
  if (status?.state !== "off" && status?.state !== "unsupported") {
    return yield* failure("unavailable");
  }
});
const LEGACY_UNSUPPORTED_STATES = new Set<FriendEntrance["state"]>([
  "unsupported",
  "tool_missing",
  "tool_damaged",
  "auth_error",
  "bind_error",
]);

/** Projects a FriendsState for older clients that did not opt into `publicIngress`. */
export const projectLegacyFriendsState = (state: FriendsState): FriendsState => {
  const { entrance } = state;
  const keepStopped = entrance.state === "off" || entrance.state === "stopping";
  const hasIncompatibleAddress =
    entrance.address !== undefined && !isLegacyTailscaleFriendAddress(entrance.address);
  const mappedState: FriendEntrance["state"] = keepStopped
    ? entrance.state
    : entrance.provider === "cloudflared" ||
        hasIncompatibleAddress ||
        LEGACY_UNSUPPORTED_STATES.has(entrance.state)
      ? "unavailable"
      : entrance.state;
  const legacyEntrance: FriendEntrance = {
    state: mappedState,
    ...(entrance.public_name ? { public_name: entrance.public_name } : {}),
    ...(entrance.address && isLegacyTailscaleFriendAddress(entrance.address)
      ? { address: entrance.address }
      : {}),
    ...(entrance.approval_url && mappedState === entrance.state
      ? { approval_url: entrance.approval_url }
      : {}),
    ...(entrance.previousAddress && isLegacyTailscaleFriendAddress(entrance.previousAddress)
      ? { previousAddress: entrance.previousAddress }
      : {}),
    ...(entrance.check && mappedState === entrance.state ? { check: entrance.check } : {}),
  };
  const { canConfigureLocalIngress: _localIngress, mesh, connections, ...rest } = state;
  const legacyMesh =
    mesh === undefined
      ? undefined
      : {
          key: mesh.key,
          tailnet: mesh.tailnet,
          online: mesh.online,
          hosted: mesh.hosted,
          disabled: mesh.disabled,
          remote: mesh.remote,
        };
  return {
    ...rest,
    ...(legacyMesh !== undefined ? { mesh: legacyMesh } : {}),
    entrance: legacyEntrance,
    connections: connections.filter((c) => isLegacyTailscaleFriendAddress(c.address)),
  };
};

export const makeFriendsGenerations = () => {
  let funnel = 0;
  let cloudflared = 0;
  return {
    funnel: () => funnel,
    cloudflared: () => cloudflared,
    bumpFunnel: () => ++funnel,
    bumpCloudflared: () => ++cloudflared,
    onTokenChanged: () => ++cloudflared,
    isFunnelCurrent: (expected: number) => expected === funnel,
    isCloudflaredCurrent: (expected: number) => expected === cloudflared,
  };
};

export const mergeNotedAddress = (
  prefs: FriendStore.Preferences | undefined,
  updated:
    | { readonly issued_address: string | null; readonly prior_address: string | null }
    | undefined,
): FriendStore.Preferences | undefined =>
  prefs && updated
    ? {
        ...prefs,
        issued_address: updated.issued_address,
        prior_address: updated.prior_address,
      }
    : prefs;

export interface FunnelCleanupSnapshot {
  readonly forget: boolean;
  readonly revision: number;
}

/**
 * Serializes Funnel helper mutations (`friends_on`, `friends_off`, `login`) behind one
 * uninterruptible semaphore (never holding `FriendStore.switches`) and records ambiguous
 * transport/timeout outcomes so undesired Funnel stays reconciled.
 */
export const makeFunnelIpcCoordinator = Effect.fn("Friends.makeFunnelIpcCoordinator")(function* (
  control: Pick<
    MeshControl.MeshControl["Service"],
    "status" | "statusAfter" | "statusWait" | "request"
  >,
) {
  const gate = yield* Semaphore.make(1);
  let ambiguous = false;
  const runSerialized = <A, E>(effect: Effect.Effect<A, E>) =>
    gate.withPermits(1)(
      Effect.uninterruptible(
        effect.pipe(
          Effect.tap(() =>
            Effect.sync(() => {
              ambiguous = false;
            }),
          ),
          Effect.tapError(() =>
            Effect.sync(() => {
              ambiguous = true;
            }),
          ),
        ),
      ),
    );
  const serializedControl: Pick<
    MeshControl.MeshControl["Service"],
    "status" | "statusAfter" | "statusWait" | "request"
  > = {
    status: control.status,
    statusWait: control.statusWait,
    statusAfter: (request) => runSerialized(control.statusAfter(request)),
    request: (request) => runSerialized(control.request(request)),
  };
  return {
    control: serializedControl,
    isAmbiguous: () => ambiguous,
    markAmbiguous: () => {
      ambiguous = true;
    },
    clearAmbiguous: () => {
      ambiguous = false;
    },
  };
});

/**
 * Continuously observes friend removals and helper frames whenever Funnel is undesired
 * (`!enabled || provider !== "tailscale_funnel"`). Zero IPC at rest when settled and helper
 * reports `off`/`unsupported`; immediately stops late timed-out `friends_on` mutations.
 */
export const watchUndesiredFunnel = Effect.fn("Friends.watchUndesiredFunnel")(function* (input: {
  readonly coordinator: Effect.Success<ReturnType<typeof makeFunnelIpcCoordinator>>;
  readonly removals: Stream.Stream<void>;
  readonly friendsHelperChanges: Stream.Stream<FriendsHelperUpdate>;
  readonly isFunnelUndesired: () => boolean;
  readonly pendingCleanup: Effect.Effect<FunnelCleanupSnapshot | undefined>;
  readonly confirmCleanup: (forgot: boolean, revision: number) => Effect.Effect<boolean>;
  readonly fallbackForgetName: Effect.Effect<boolean>;
  readonly onCleanupState: (state: "idle" | "stopping" | "cleanup_failed") => Effect.Effect<void>;
}) {
  let settled = false;
  let lastHelperFriends: FriendEntrance | null | undefined = undefined;
  let lastFriendsSeq: number | null = null;
  const triggerStream = Stream.merge(
    input.removals.pipe(Stream.map(() => ({ kind: "removal" as const }))),
    input.friendsHelperChanges.pipe(Stream.map((update) => ({ kind: "helper" as const, update }))),
  );
  yield* triggerStream.pipe(
    Stream.runForEach((event) =>
      Effect.gen(function* () {
        if (!input.isFunnelUndesired()) {
          settled = false;
          lastHelperFriends = undefined;
          lastFriendsSeq = null;
          return;
        }
        const helperFriends = event.kind === "helper" ? event.update.helper?.friends : undefined;
        const helperUnexpectedlyOn =
          helperFriends !== undefined &&
          helperFriends.state !== "off" &&
          helperFriends.state !== "unsupported";
        if (event.kind === "helper") {
          const nextFriends = helperFriends ?? null;
          if (
            settled &&
            !helperUnexpectedlyOn &&
            !input.coordinator.isAmbiguous() &&
            event.update.friendsSeq === lastFriendsSeq &&
            Equal.equals(nextFriends, lastHelperFriends)
          ) {
            return;
          }
          lastHelperFriends = nextFriends;
          lastFriendsSeq = event.update.friendsSeq;
        } else {
          settled = false;
        }
        const initialPending = yield* input.pendingCleanup;
        const needsAmbiguousCheck =
          input.coordinator.isAmbiguous() &&
          (event.kind === "removal" || event.update.helper !== null);

        if (initialPending === undefined && !helperUnexpectedlyOn && !needsAmbiguousCheck) {
          settled = true;
          yield* input.onCleanupState("idle");
          return;
        }

        settled = false;
        lastHelperFriends = undefined;
        lastFriendsSeq = null;
        let delay = 1000;
        while (input.isFunnelUndesired()) {
          const pending = yield* input.pendingCleanup;
          if (pending === undefined && !helperUnexpectedlyOn && !input.coordinator.isAmbiguous()) {
            break;
          }
          if (delay === 1000) yield* input.onCleanupState("stopping");
          const forgetName = pending ? pending.forget : yield* input.fallbackForgetName;
          const stopped = yield* stopEntrance(input.coordinator.control, forgetName).pipe(
            Effect.result,
          );
          if (Result.isSuccess(stopped)) {
            input.coordinator.clearAmbiguous();
            if (pending) {
              const confirmed = yield* input.confirmCleanup(pending.forget, pending.revision);
              if (!confirmed) {
                delay = 1000;
                continue;
              }
            }
            break;
          }
          yield* input.onCleanupState("cleanup_failed");
          yield* Effect.sleep(delay);
          delay = Math.min(delay * 2, 60_000);
        }
        if (input.isFunnelUndesired()) {
          settled = true;
          yield* input.onCleanupState("idle");
        }
      }),
    ),
  );
});

export const followFriendsEntrance = Effect.fn("Friends.followEntrance")(function* <E>(input: {
  readonly control: Pick<MeshControl.MeshControl["Service"], "statusAfter" | "request">;
  readonly friendsHelperChanges: Stream.Stream<FriendsHelperUpdate>;
  readonly publicName: string;
  readonly initialLoginRequested: boolean;
  readonly isEnabled: () => boolean;
  readonly isAmbiguous?: () => boolean;
  readonly clearAmbiguous?: () => void;
  readonly setEntrance: (next: FriendEntrance) => Effect.Effect<void>;
  readonly show: (status: FriendHelperSlice) => Effect.Effect<void, E>;
}) {
  let loginRequested = input.initialLoginRequested;
  let helperGen = 0;
  let sliceVersion = 0;
  let latest: {
    readonly gen: number;
    readonly version: number;
    readonly slice: FriendHelperSlice | null;
    readonly friendsSeq: number;
  } = { gen: 0, version: 0, slice: null, friendsSeq: 0 };
  let retryWake = yield* Deferred.make<void>();
  let seenGen = -1;
  let handledVersion = 0;
  let announced = false;
  let offSent = false;
  let offSentFriendsSeq = -1;
  let delay = 250;

  // Share Mesh's single helper stream instead of opening a second IPC stream; `friendsSeq` is
  // tracked synchronously before MeshControl's sliding(1) buffer so collapsed transitions survive.
  yield* input.friendsHelperChanges.pipe(
    Stream.map(({ helper, friendsSeq }) => ({
      slice: projectFriendsSlice(helper),
      friendsSeq,
    })),
    Stream.changesWith((prev, next) => Equal.equals(prev, next)),
    Stream.tap(({ slice, friendsSeq }) =>
      Effect.gen(function* () {
        if (slice === null) helperGen += 1;
        sliceVersion += 1;
        latest = { gen: helperGen, version: sliceVersion, slice, friendsSeq };
        const wake = retryWake;
        retryWake = yield* Deferred.make<void>();
        yield* Deferred.succeed(wake, undefined);
      }),
    ),
    Stream.buffer({ capacity: 1, strategy: "sliding" }),
    Stream.runForEach(() =>
      Effect.gen(function* () {
        const target = latest;
        if (target.version === handledVersion) return;
        handledVersion = target.version;
        if (target.gen !== seenGen) {
          seenGen = target.gen;
          announced = false;
          offSent = false;
          offSentFriendsSeq = -1;
          delay = 250;
        }
        if (offSent && target.friendsSeq > offSentFriendsSeq) {
          offSent = false;
        }
        const slice = target.slice;
        if (slice === null) {
          announced = false;
          offSent = false;
          offSentFriendsSeq = -1;
          delay = 250;
          yield* input.setEntrance({ state: "unavailable" });
          return;
        }
        if (!slice.friends) {
          delay = 250;
          yield* input.setEntrance({ state: "unavailable" });
          return;
        }
        if (slice.friends.state === "unsupported") {
          delay = 250;
          if (slice.controlUrl !== "") {
            loginRequested = false;
            yield* input.show(slice);
            return;
          }
          if (!slice.enabled) {
            if (loginRequested) {
              loginRequested = false;
              announced = false;
              yield* input.control.request({ op: "login" }).pipe(Effect.ignore);
              yield* input.setEntrance({ state: "starting" });
              return;
            }
            yield* input.setEntrance({ state: "needs_login" });
            return;
          }
          yield* input.show(slice);
          return;
        }
        const needsFriendsOn =
          !announced ||
          input.isAmbiguous?.() === true ||
          (slice.friends.state === "off" && !offSent) ||
          (loginRequested && slice.state !== "starting");
        if (!needsFriendsOn) {
          delay = 250;
          if (offSent && slice.friends.state === "off" && target.friendsSeq <= offSentFriendsSeq) {
            return;
          }
          if (!slice.enabled && !loginRequested && slice.friends.state === "off") {
            yield* input.setEntrance({ state: "needs_login" });
          } else {
            yield* input.show(slice);
          }
          return;
        }
        while (input.isEnabled() && latest.version === target.version) {
          const attemptFriendsSeq = target.friendsSeq;
          // Pre-arm `friends_on` before `enable` too so Mesh Core v0.2.3 starts at 1280 MTU
          // directly; on a disabled helper `SetFriends(true)` arms state without starting tsnet.
          const started = yield* input.control
            .statusAfter({ op: "friends_on", public_name: input.publicName })
            .pipe(Effect.option);
          if (started._tag === "None") {
            yield* input.setEntrance({ state: "unavailable" });
            const wake = retryWake;
            if (latest.version !== target.version) break;
            const waitMs = delay;
            delay = Math.min(delay * 2, 30_000);
            yield* Deferred.await(wake).pipe(
              Effect.timeoutOrElse({ duration: waitMs, orElse: () => Effect.void }),
            );
            continue;
          }
          const startedSlice = projectFriendsSlice(started.value)!;
          input.clearAmbiguous?.();
          delay = 250;
          if (startedSlice.friends?.state === "unsupported") {
            if (startedSlice.controlUrl !== "") {
              announced = true;
              loginRequested = false;
              yield* input.show(startedSlice);
              break;
            }
            if (!startedSlice.enabled) {
              if (loginRequested) {
                loginRequested = false;
                announced = false;
                yield* input.control.request({ op: "login" }).pipe(Effect.ignore);
                yield* input.setEntrance({ state: "starting" });
              } else {
                yield* input.setEntrance({ state: "needs_login" });
              }
              break;
            }
            announced = true;
            yield* input.show(startedSlice);
            break;
          }
          announced = true;
          if (slice.friends.state === "off" && startedSlice.friends?.state === "off") {
            offSent = true;
            offSentFriendsSeq = attemptFriendsSeq;
          } else {
            offSent = false;
          }
          if (loginRequested && (!startedSlice.enabled || startedSlice.state === "needs_login")) {
            yield* input.control.request({ op: "login" }).pipe(Effect.ignore);
          }
          // Renaming restarts tsnet non-interactively. Wait for the new run to
          // report whether it needs login before consuming the user's request.
          loginRequested =
            loginRequested && startedSlice.enabled && startedSlice.state === "starting";
          if (!startedSlice.enabled && !loginRequested && startedSlice.friends?.state === "off") {
            yield* input.setEntrance({ state: "needs_login" });
          } else {
            yield* input.show(startedSlice);
          }
          break;
        }
      }),
    ),
  );
});

const make = Effect.gen(function* () {
  const store = yield* FriendStore.FriendStore;
  const relay = yield* FriendRelay.FriendRelay;
  const control = yield* MeshControl.MeshControl;
  const managedTools = yield* ManagedTools.ManagedTools;
  const cloudflaredTunnel = yield* CloudflaredTunnel;
  const secrets = yield* ServerSecretStore.ServerSecretStore;
  const policy = (yield* ServerSettings.ServerSettingsService).managedPolicy;
  const allowed =
    !managedCapabilityDenial(policy, "connect") &&
    !managedCapabilityDenial(policy, "remoteClients");
  const mesh = yield* Mesh;
  const ingressEnv =
    yield* Effect.context<Exclude<Effect.Services<ReturnType<typeof bindLoopback>>, Scope.Scope>>();

  // Always reap orphaned cloudflared processes on startup, even when Friends is disabled.
  let startupOrphanError = false;
  yield* cloudflaredTunnel.reapOrphanOnStartup().pipe(
    Effect.catch(() =>
      Effect.sync(() => {
        startupOrphanError = true;
      }),
    ),
  );

  let hasToken = Option.isSome(
    yield* secrets
      .get(CLOUDFLARED_TOKEN_SECRET)
      .pipe(Effect.orElseSucceed(() => Option.none<Uint8Array>())),
  );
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

  const gens = makeFriendsGenerations();
  let funnelState: FriendEntrance = {
    state: enabled && prefs?.provider === "tailscale_funnel" ? "starting" : "off",
  };
  let funnelCleanupState: "idle" | "stopping" | "cleanup_failed" = "idle";
  let cloudflaredState: CloudflaredTunnelState | null =
    enabled && prefs?.provider === "cloudflared" ? { state: "starting", protocol: "quic" } : null;
  let cloudflaredStopping = false;
  let cloudflaredDrainDepth = 0;
  let funnelListener: Effect.Success<ReturnType<typeof bind>> | undefined;
  let cloudflaredListener: CloudflaredListenerHandle | undefined;
  let cloudflaredActiveDone: Deferred.Deferred<void> | null = null;

  const projectEntrance = (): FriendEntrance => {
    const provider = prefs?.provider ?? "tailscale_funnel";
    const base = {
      provider,
      ...(prefs?.public_name ? { public_name: prefs.public_name } : {}),
      ...(prefs?.custom_hostname ? { hostname: prefs.custom_hostname } : {}),
      loopbackPort: prefs?.loopback_port ?? 7444,
      hasToken,
      ...(enabled && prefs?.prior_address ? { previousAddress: prefs.prior_address } : {}),
    };
    if (enabled && provider === "cloudflared") {
      if (cloudflaredDrainDepth > 0) return { ...base, state: "starting" };
      if (startupOrphanError) return { ...base, state: "bind_error" };
      if (cloudflaredState) return { ...base, ...cloudflaredState };
      return { ...base, state: "starting" };
    }
    if (enabled && provider === "tailscale_funnel") {
      return { ...base, ...funnelState };
    }
    if (cloudflaredStopping || funnelCleanupState === "stopping") {
      return { ...base, state: "stopping" };
    }
    if (funnelCleanupState === "cleanup_failed") {
      return { ...base, state: "cleanup_failed" };
    }
    return { ...base, state: "off" };
  };

  const entrance = yield* SubscriptionRef.make<FriendEntrance>(projectEntrance());
  const publishEntrance = () => SubscriptionRef.set(entrance, projectEntrance());
  const funnelSwitch = yield* PubSub.sliding<boolean>(1);
  const cloudflaredSwitch = yield* PubSub.sliding<void>(1);
  const funnelCoordinator = yield* makeFunnelIpcCoordinator(control);

  const display = (status: FriendHelperSlice): FriendEntrance =>
    status.friends?.state === "needs_login" && status.auth_url
      ? { ...status.friends, approval_url: status.auth_url }
      : (status.friends ?? { state: "unavailable" });

  const followFunnel = Effect.fn("Friends.followFunnel")(function* (explicit: boolean | null) {
    if (!enabled || prefs?.provider !== "tailscale_funnel") {
      funnelState = { state: "off" };
      yield* publishEntrance();
      return yield* watchUndesiredFunnel({
        coordinator: funnelCoordinator,
        removals: initialAndChanges(store.removals, undefined),
        friendsHelperChanges: mesh.friendsHelperChanges,
        isFunnelUndesired: () => !enabled || prefs?.provider !== "tailscale_funnel",
        pendingCleanup: store.pendingCleanup.pipe(Effect.orElseSucceed(() => undefined)),
        confirmCleanup: (forgot, revision) =>
          store.confirmCleanup(forgot, revision).pipe(Effect.orElseSucceed(() => false)),
        fallbackForgetName: Effect.gen(function* () {
          if (prefs?.provider !== "tailscale_funnel") return true;
          return (yield* store.readFriends.pipe(Effect.orElseSucceed(() => []))).length === 0;
        }),
        onCleanupState: Effect.fn("Friends.onCleanupState")(function* (state) {
          if (funnelCleanupState === state) return;
          funnelCleanupState = state;
          yield* publishEntrance();
        }),
      });
    }

    const expectedGen = gens.funnel();
    const expectedPublicName = prefs.public_name;
    const ownListener = yield* bind(
      () => enabled && prefs?.provider === "tailscale_funnel" && gens.isFunnelCurrent(expectedGen),
      remote,
    );
    funnelListener = ownListener;
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        if (funnelListener === ownListener) funnelListener = undefined;
      }),
    );

    const show = Effect.fn("Friends.showFunnel")(function* (status: FriendHelperSlice) {
      if (!gens.isFunnelCurrent(expectedGen)) return;
      const next = display(status);
      if (next.address && next.address !== prefs?.issued_address) {
        const updated = yield* Effect.uninterruptible(
          store.noteAddress(next.address, {
            provider: "tailscale_funnel",
            publicName: expectedPublicName,
          }),
        );
        if (!gens.isFunnelCurrent(expectedGen)) return;
        prefs = mergeNotedAddress(prefs, updated);
      }
      if (!gens.isFunnelCurrent(expectedGen)) return;
      funnelState = next;
      yield* publishEntrance();
    });

    yield* followFriendsEntrance({
      control: funnelCoordinator.control,
      friendsHelperChanges: mesh.friendsHelperChanges,
      publicName: expectedPublicName,
      initialLoginRequested: explicit === true,
      isEnabled: () =>
        enabled && prefs?.provider === "tailscale_funnel" && gens.isFunnelCurrent(expectedGen),
      isAmbiguous: funnelCoordinator.isAmbiguous,
      clearAmbiguous: funnelCoordinator.clearAmbiguous,
      setEntrance: Effect.fn("Friends.setFunnelEntrance")(function* (next) {
        if (!gens.isFunnelCurrent(expectedGen)) return;
        funnelState = next;
        yield* publishEntrance();
      }),
      show,
    });
  });

  const followCloudflared = Effect.fn("Friends.followCloudflared")(function* () {
    if (!enabled || prefs?.provider !== "cloudflared" || cloudflaredDrainDepth > 0) {
      cloudflaredState = null;
      cloudflaredStopping = false;
      yield* publishEntrance();
      return;
    }
    const expectedGen = gens.cloudflared();
    const hostname = prefs.custom_hostname;
    const loopbackPort = prefs.loopback_port;
    if (!hostname) {
      cloudflaredState = { state: "unavailable" };
      yield* publishEntrance();
      return;
    }
    const storedToken = yield* secrets
      .get(CLOUDFLARED_TOKEN_SECRET)
      .pipe(Effect.orElseSucceed(() => Option.none<Uint8Array>()));
    if (Option.isNone(storedToken)) {
      hasToken = false;
      cloudflaredState = { state: "auth_error" };
      yield* publishEntrance();
      return;
    }
    const canonical = parseAndCanonicalizeCloudflaredToken(
      Buffer.from(storedToken.value).toString("utf8"),
    );
    if (Result.isFailure(canonical)) {
      cloudflaredState = { state: "auth_error" };
      yield* publishEntrance();
      return;
    }

    const runFinished = yield* Deferred.make<void>();
    cloudflaredActiveDone = runFinished;
    let ownListener: CloudflaredListenerHandle | undefined;
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        if (ownListener && cloudflaredListener === ownListener) {
          cloudflaredListener = undefined;
        }
        cloudflaredStopping = false;
        if (cloudflaredActiveDone === runFinished) cloudflaredActiveDone = null;
        Deferred.doneUnsafe(runFinished, Effect.void);
        yield* publishEntrance();
      }),
    );

    startupOrphanError = false;
    yield* cloudflaredTunnel.run({
      hostname,
      loopbackPort,
      canonicalToken: canonical.success,
      bindListener: ({ port, expectedHostname, getProbeNonce, onListenerError }) =>
        bindLoopback({
          enabled: () =>
            enabled && prefs?.provider === "cloudflared" && gens.isCloudflaredCurrent(expectedGen),
          remote,
          port,
          expectedHostname,
          getProbeNonce,
          onListenerError,
        }).pipe(Effect.provide(ingressEnv)),
      onListener: (listener) => {
        if (listener) {
          ownListener = listener;
          cloudflaredListener = listener;
        } else if (ownListener && cloudflaredListener === ownListener) {
          cloudflaredListener = undefined;
          ownListener = undefined;
        }
      },
      onStatus: Effect.fn("Friends.onCloudflaredStatus")(function* (status) {
        if (!gens.isCloudflaredCurrent(expectedGen)) return;
        if (status.state !== "bind_error") startupOrphanError = false;
        cloudflaredState = status;
        yield* publishEntrance();
      }),
      onReady: Effect.fn("Friends.onCloudflaredReady")(function* (readyHost) {
        if (!gens.isCloudflaredCurrent(expectedGen)) return;
        const updated = yield* Effect.uninterruptible(
          store
            .noteAddress(readyHost, {
              provider: "cloudflared",
              customHostname: hostname,
            })
            .pipe(Effect.orElseSucceed(() => undefined)),
        );
        if (!gens.isCloudflaredCurrent(expectedGen)) return;
        prefs = mergeNotedAddress(prefs, updated);
      }),
    });
  });

  yield* managedTools.registerSwapBarrier("cloudflared", (swap) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        cloudflaredDrainDepth += 1;
        const waiting = cloudflaredActiveDone;
        yield* PubSub.publish(cloudflaredSwitch, undefined);
        if (waiting) yield* restore(Deferred.await(waiting));
        return yield* restore(swap);
      }).pipe(
        Effect.ensuring(
          Effect.gen(function* () {
            cloudflaredDrainDepth = Math.max(0, cloudflaredDrainDepth - 1);
            yield* PubSub.publish(cloudflaredSwitch, undefined);
          }),
        ),
      ),
    ),
  );

  if (allowed) {
    const funnelSub = yield* PubSub.subscribe(funnelSwitch);
    yield* Stream.fromSubscription(funnelSub).pipe(
      Stream.prepend([null]),
      Stream.switchMap((explicit) =>
        Stream.fromEffect(
          followFunnel(explicit).pipe(
            Effect.scoped,
            Effect.tapError(() =>
              Effect.gen(function* () {
                funnelState = { state: "unavailable" };
                yield* publishEntrance();
              }),
            ),
            Effect.retry({ schedule: Schedule.spaced("30 seconds"), times: 3 }),
            Effect.ignore,
          ),
        ),
      ),
      Stream.runDrain,
      Effect.forkScoped,
    );

    const cloudflaredSub = yield* PubSub.subscribe(cloudflaredSwitch);
    yield* Stream.fromSubscription(cloudflaredSub).pipe(
      Stream.prepend([undefined]),
      Stream.switchMap(() =>
        Stream.fromEffect(
          followCloudflared().pipe(
            Effect.scoped,
            Effect.tapError(() =>
              Effect.gen(function* () {
                cloudflaredState = { state: "unavailable" };
                yield* publishEntrance();
              }),
            ),
            Effect.ignore,
          ),
        ),
      ),
      Stream.runDrain,
      Effect.forkScoped,
    );
  }

  const applySharingChange = (
    input: Extract<FriendsAction, { type: "enable" | "disable" }>,
    peer: AuthenticatedSession["meshController"],
  ) =>
    store.setSharing(
      input,
      peer,
      (saved) =>
        Effect.gen(function* () {
          const renameOnly =
            enabled &&
            input.type === "enable" &&
            prefs !== undefined &&
            saved !== undefined &&
            prefs.name !== input.name &&
            prefs.provider === saved.provider &&
            prefs.public_name === saved.public_name &&
            prefs.custom_hostname === saved.custom_hostname &&
            prefs.loopback_port === saved.loopback_port;
          const prevProvider = prefs?.provider;
          const wasEnabled = enabled;
          prefs = saved ?? prefs;
          enabled = input.type === "enable";
          if (wasEnabled !== enabled) yield* remote.sharingChanged;
          if (!renameOnly) {
            const touchesFunnel =
              prevProvider === "tailscale_funnel" ||
              prefs?.provider === "tailscale_funnel" ||
              !enabled;
            const touchesCloudflared =
              prevProvider === "cloudflared" || prefs?.provider === "cloudflared" || !enabled;
            if (touchesFunnel) gens.bumpFunnel();
            if (touchesCloudflared) gens.bumpCloudflared();
            if (!enabled) {
              funnelListener?.disconnect();
              cloudflaredListener?.disconnect();
              if (prevProvider === "cloudflared") cloudflaredStopping = true;
              if (prevProvider === "tailscale_funnel") funnelCleanupState = "stopping";
              yield* publishEntrance();
            }
            if (touchesFunnel) {
              yield* PubSub.publish(
                funnelSwitch,
                enabled && prefs?.provider === "tailscale_funnel",
              );
            }
            if (touchesCloudflared) {
              yield* PubSub.publish(cloudflaredSwitch, undefined);
            }
          } else {
            yield* publishEntrance();
          }
        }),
      {
        validate: (effective) =>
          effective.provider === "cloudflared" && !hasToken ? failure("invalid") : null,
      },
    );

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
      case "setCloudflaredToken": {
        if (!canManage(session) || session.meshController !== undefined) {
          return yield* failure("denied");
        }
        const canonical = parseAndCanonicalizeCloudflaredToken(Redacted.value(input.token));
        if (Result.isFailure(canonical)) return yield* failure("invalid");
        yield* secrets.set(CLOUDFLARED_TOKEN_SECRET, Buffer.from(canonical.success, "utf8"));
        hasToken = true;
        gens.onTokenChanged();
        if (enabled && prefs?.provider === "cloudflared") {
          yield* PubSub.publish(cloudflaredSwitch, undefined);
        } else {
          yield* publishEntrance();
        }
        return;
      }
      case "clearCloudflaredToken": {
        if (!canManage(session) || session.meshController !== undefined) {
          return yield* failure("denied");
        }
        yield* Effect.uninterruptible(
          Effect.gen(function* () {
            yield* secrets.remove(CLOUDFLARED_TOKEN_SECRET);
            hasToken = false;
            gens.onTokenChanged();
            // Serialized under FriendStore's switches semaphore so a concurrent enable(cloudflared)
            // that passed validation before removal is immediately disabled after committing.
            yield* store.disableIfProvider("cloudflared", (saved) =>
              Effect.gen(function* () {
                if (saved !== undefined) {
                  const wasEnabled = enabled;
                  prefs = saved;
                  enabled = false;
                  if (wasEnabled) yield* remote.sharingChanged;
                  gens.bumpCloudflared();
                  cloudflaredListener?.disconnect();
                  cloudflaredStopping = true;
                  yield* publishEntrance();
                  yield* PubSub.publish(cloudflaredSwitch, undefined);
                } else {
                  yield* publishEntrance();
                }
              }),
            );
          }),
        );
        return;
      }
      case "clearCloudflaredOrphanRecord": {
        if (!canManage(session) || session.meshController !== undefined) {
          return yield* failure("denied");
        }
        yield* cloudflaredTunnel.clearOrphanRecord();
        startupOrphanError = false;
        gens.bumpCloudflared();
        if (enabled && prefs?.provider === "cloudflared") {
          yield* PubSub.publish(cloudflaredSwitch, undefined);
        } else {
          yield* publishEntrance();
        }
        return;
      }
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
        if (input.type === "enable" || input.type === "disable") {
          return yield* applySharingChange(input, session.meshController);
        }
        return yield* store.manage(input, session.meshController).pipe(
          Effect.tap(() => (input.type === "remove" ? remote.removed : Effect.void)),
          Effect.uninterruptible,
        );
    }
  }, Effect.mapError(unavailable));
  const watch = (session: AuthenticatedSession, acceptMesh = false, publicIngress = false) => {
    const manage = allowed && human(session) && canManage(session);
    const canConfigureLocalIngress = manage && session.meshController === undefined;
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
                online: MeshControl.isTailscaleTransportOnline(helper) && !!helper.tailnet,
                tailscaleOnline: MeshControl.isTailscaleTransportOnline(helper),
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
      Stream.map(([{ info, hosted, machine, ...data }, status, connections]): FriendsState => {
        const rawEntrance: FriendEntrance = manage ? status : { state: "off" };
        const fullState: FriendsState = {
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
          canConfigureLocalIngress,
          join,
          enabled,
          entrance: rawEntrance,
          name: manage ? (prefs?.name ?? "") : "",
          connected: manage
            ? (funnelListener?.count() ?? 0) + (cloudflaredListener?.count() ?? 0)
            : 0,
          ...data,
          connections,
        };
        return publicIngress ? fullState : projectLegacyFriendsState(fullState);
      }),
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
  Layer.provide(cloudflaredTunnelLayer),
);

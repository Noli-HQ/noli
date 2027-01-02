/**
 * Leases for opening a thread's container in an editor or over SSH. The helper ends every SSH
 * connection on this machine and enforces the lease it was given; this service decides who gets
 * one, keeps it across restarts, and takes it back when the container or the pairing changes.
 */
import type { IsoDateTime, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerOperationError,
  type ContainerEditorAttachmentWire,
  type ContainerEditorStatusResult,
  type ContainerError,
  type ContainerGrantEditorInput,
  type ContainerRenewEditorInput,
  type ContainerRevokeEditorInput,
  type ContainerRevokeEditorResult,
} from "@noli/contracts/containers";
import { managedCapabilityDenial } from "@noli/contracts/managedPolicy";
import type { MeshError } from "@noli/contracts/mesh";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { containerEditorUri, interactiveSshCommand } from "../mesh/MeshEditorLaunch.ts";
import * as MeshHelper from "../mesh/MeshHelper.ts";
import * as MeshIngress from "../mesh/MeshIngress.ts";
import * as MeshSsh from "../mesh/MeshSsh.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import {
  type ContainerEditorDirection,
  type ContainerEditorGrant,
  type ContainerEditorKind,
  ContainerEditorStore,
  isLiveEditorGrant,
} from "./ContainerEditorStore.ts";
import { containerThreadSlug } from "./ContainerPaths.ts";

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;
const CONTAINER_EDITOR_DEFAULT_LIFETIME_MS = 4 * HOUR_MS;
/** The helper refuses a longer lease too. */
const CONTAINER_EDITOR_MAX_LIFETIME_MS = 24 * HOUR_MS;
/** How long a grant outlives its last connection. */
const CONTAINER_EDITOR_DISCONNECT_GRACE_MS = 30 * MINUTE_MS;
/** How long a new grant waits for its first one, which may have to install the editor's server. */
const CONTAINER_EDITOR_CONNECT_WINDOW_MS = 30 * MINUTE_MS;
/** An ended grant is kept past its lease, so a late delivery of it still finds that it ended. */
const ENDED_KEPT_MS = 24 * HOUR_MS;
/** Timers stand still while the machine sleeps, so a deadline is checked against the clock this often. */
const SLEEP_SLICE_MS = MINUTE_MS;

const isoAt = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));
const msAt = (iso: string) => DateTime.toEpochMillis(DateTime.makeUnsafe(iso));

export type ContainerEditorStatus =
  | "preparing"
  | "ready"
  | "attached"
  | "disconnected"
  | "expired"
  | "revoked";

/** What a client may know of a grant. It names no secret: only the helper's pairing admits anyone. */
export interface ContainerEditorAttachment {
  readonly grantId: string;
  readonly threadId: ThreadId;
  readonly generation: number;
  /** The machine the container runs on. */
  readonly instanceId: string;
  readonly threadSlug: string;
  readonly workspace: "/workspace";
  readonly hardExpiresAt: string;
  /** Absent while an editor is connected. */
  readonly disconnectExpiresAt?: string;
  readonly status: ContainerEditorStatus;
}

/** No helper or policy lets an editor open a container here. `reason` is for the user. */
export class ContainerEditorUnavailableError extends Schema.TaggedError<ContainerEditorUnavailableError>()(
  "ContainerEditorUnavailableError",
  { reason: Schema.String },
) {
  override get message(): string {
    return this.reason;
  }
}

export class ContainerEditorLeaseError extends Schema.TaggedError<ContainerEditorLeaseError>()(
  "ContainerEditorLeaseError",
  { requestedMs: Schema.Number, maxMs: Schema.Number },
) {
  override get message(): string {
    return `An editor can open a container for at most ${Math.floor(this.maxMs / MINUTE_MS)} minutes at a time.`;
  }
}

/** The thread has no running container, or not the one that was asked for. */
export class ContainerEditorNotRunningError extends Schema.TaggedError<ContainerEditorNotRunningError>()(
  "ContainerEditorNotRunningError",
  { threadId: Schema.String },
) {
  override get message(): string {
    return "This thread's container is not running. Start it, then open it in an editor.";
  }
}

export class ContainerEditorConflictError extends Schema.TaggedError<ContainerEditorConflictError>()(
  "ContainerEditorConflictError",
  { grantId: Schema.String },
) {
  override get message(): string {
    return "That editor session was already opened for something else.";
  }
}

export class ContainerEditorEndedError extends Schema.TaggedError<ContainerEditorEndedError>()(
  "ContainerEditorEndedError",
  { grantId: Schema.String },
) {
  override get message(): string {
    return "This editor session has ended. Open the container again.";
  }
}

/** The other machine or its pairing is not named as Mesh names them. */
export class ContainerEditorRouteError extends Schema.TaggedError<ContainerEditorRouteError>()(
  "ContainerEditorRouteError",
  { grantId: Schema.String },
) {
  override get message(): string {
    return "Noli can't tell which machine this editor session is for.";
  }
}

/** `refused`: the helper will never take it. `unavailable`: it may once its session is back. */
export class ContainerEditorMeshError extends Schema.TaggedError<ContainerEditorMeshError>()(
  "ContainerEditorMeshError",
  { reason: Schema.Literals(["unavailable", "refused"]), detail: Schema.String },
) {
  override get message(): string {
    return this.detail;
  }
}

export interface ContainerEditorBinding {
  readonly grantId: string;
  readonly direction: ContainerEditorDirection;
  readonly controllerInstanceId: string;
  readonly targetInstanceId: string;
  readonly threadId: ThreadId;
  readonly threadSlug: string;
  readonly generation: number;
  /** The pairing it was authorized under, null for a local one. The helper checks its own record. */
  readonly pairingIdentity: string | null;
  readonly expiresAtMs: number;
}

/** What this machine and a paired one agree on now. */
export interface ContainerEditorPairing {
  readonly identity: string;
  /** False for a role that allows no SSH. */
  readonly allowsEditors: boolean;
}

/**
 * From the helper's `container_policy` session, in order. It counts an editor's connections
 * itself: `attached` is its first and `detached` its last, so one channel of several closing is
 * never reported.
 */
export type ContainerEditorMeshEvent =
  /** A new session, which starts with no grants. Names who this machine is to its helper now. */
  | { readonly _tag: "SessionReady"; readonly policyEpoch: number; readonly instanceId: string }
  /** The helper or its broker went away, and with it every connection. */
  | { readonly _tag: "SessionLost" }
  | {
      readonly _tag: "GrantState";
      readonly policyEpoch: number;
      readonly grantId: string;
      readonly state: "attached" | "detached" | "retired";
      readonly reason: string;
    };

/** The helper's policy session. None of these waits for a helper that is not there. */
export class ContainerEditorMeshPort extends Context.Service<
  ContainerEditorMeshPort,
  {
    /** Why no helper can serve container editors here, or null. */
    readonly unavailable: Effect.Effect<string | null>;
    /** This machine's instance id as last seen, or null before its helper first answered. */
    readonly localInstanceId: Effect.Effect<string | null>;
    /**
     * The pairing that lets `peer` reach this machine (`inbound`) or this one reach it
     * (`outbound`), or null when there is none. Asked only while a session is up, so it never
     * guesses for a helper that is away.
     */
    readonly currentPairing: (
      direction: "inbound" | "outbound",
      peerInstanceId: string,
    ) => Effect.Effect<ContainerEditorPairing | null, ContainerEditorMeshError>;
    /** Asks for a helper where none runs yet. */
    readonly requestHelper: Effect.Effect<void>;
    /** Registering one binding twice in a session is one registration. */
    readonly register: (
      binding: ContainerEditorBinding,
    ) => Effect.Effect<void, ContainerEditorMeshError>;
    /** Moves the lease's end without closing a connection. */
    readonly renew: (
      grantId: string,
      expiresAtMs: number,
    ) => Effect.Effect<void, ContainerEditorMeshError>;
    readonly revoke: (grantId: string) => Effect.Effect<void, ContainerEditorMeshError>;
    /** Starts with `SessionReady` when a session is already up. */
    readonly events: Stream.Stream<ContainerEditorMeshEvent>;
  }
>()("noli/containers/ContainerEditor/ContainerEditorMeshPort") {}

interface SshTarget {
  readonly instanceId: string;
  readonly threadSlug: string;
}

/** The managed OpenSSH aliases on the machine the editor runs on (`MeshContainerSsh`). */
export class ContainerEditorSshPort extends Context.Service<
  ContainerEditorSshPort,
  {
    readonly aliasFor: (target: SshTarget) => Effect.Effect<string, MeshError>;
    readonly lookupAlias?: (target: SshTarget) => Effect.Effect<string | null>;
    readonly drop: (target: SshTarget) => Effect.Effect<void>;
    readonly retain: (targets: ReadonlyArray<SshTarget>) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerEditor/ContainerEditorSshPort") {}

export class ContainerEditorThreadPort extends Context.Service<
  ContainerEditorThreadPort,
  {
    /** The generation of the thread's container while it runs here and may be opened, else null. */
    readonly runningGeneration: (threadId: ThreadId) => Effect.Effect<number | null>;
  }
>()("noli/containers/ContainerEditor/ContainerEditorThreadPort") {}

/** The longest lease this machine gives. A policy can only lower it. */
export const ContainerEditorMaxLifetime = Context.Reference<number>(
  "noli/containers/ContainerEditor/ContainerEditorMaxLifetime",
  { defaultValue: () => CONTAINER_EDITOR_MAX_LIFETIME_MS },
);

export interface OpenContainerEditorInput {
  /** The caller's own id for this request: a repeated one answers the same grant. */
  readonly grantId: string;
  readonly threadId: ThreadId;
  readonly editor: ContainerEditorKind;
  /** Four hours when unset. One past the limit is refused, never shortened. */
  readonly lifetimeMs?: number;
  readonly route:
    | { readonly direction: "local" }
    | {
        readonly direction: "inbound";
        readonly controllerInstanceId: string;
        readonly pairingIdentity: string;
      }
    | {
        readonly direction: "outbound";
        readonly targetInstanceId: string;
        readonly pairingIdentity: string;
        /** The target's answer: this machine has no such thread to ask about. */
        readonly generation: number;
      };
}

export type OpenContainerEditorError =
  | ContainerEditorUnavailableError
  | ContainerEditorLeaseError
  | ContainerEditorNotRunningError
  | ContainerEditorRouteError
  | ContainerEditorConflictError;

interface ContainerEditorRpcCaller {
  readonly meshController?: MeshIngress.MeshPeer | undefined;
}

export class ContainerEditor extends Context.Service<
  ContainerEditor,
  {
    /**
     * Records a grant and answers at once, `preparing` until `changes` says it is `ready`. A
     * container this controller can already open answers the grant it has.
     */
    readonly open: (
      input: OpenContainerEditorInput,
    ) => Effect.Effect<ContainerEditorAttachment, OpenContainerEditorError>;
    /** Gives a live grant a later end. Open connections stay; an ended grant stays ended. */
    readonly renew: (
      grantId: string,
      lifetimeMs?: number,
    ) => Effect.Effect<
      ContainerEditorAttachment,
      ContainerEditorLeaseError | ContainerEditorEndedError
    >;
    /** Final. Answers once it is recorded; the helper is told right after. */
    readonly revoke: (grantId: string) => Effect.Effect<void>;
    readonly get: (grantId: string) => Effect.Effect<ContainerEditorAttachment | null>;
    readonly list: (threadId: ThreadId) => Effect.Effect<ReadonlyArray<ContainerEditorAttachment>>;
    /** The OpenSSH alias that opens a live grant's container from this machine. */
    readonly sshAlias: (
      grantId: string,
    ) => Effect.Effect<string, ContainerEditorEndedError | MeshError>;
    /** Flat WS RPC handler: enforces trust & SSH-config consent, opens grant, resolves alias/URI. */
    readonly grantEditor: (
      input: ContainerGrantEditorInput,
      caller?: ContainerEditorRpcCaller,
    ) => Effect.Effect<ContainerEditorAttachmentWire, ContainerError>;
    /** Flat WS RPC handler: renews an active editor lease and returns its flat wire attachment. */
    readonly renewEditor: (
      input: ContainerRenewEditorInput,
    ) => Effect.Effect<ContainerEditorAttachmentWire, ContainerError>;
    /** Flat WS RPC handler: revokes an editor lease immediately. */
    readonly revokeEditor: (
      input: ContainerRevokeEditorInput,
    ) => Effect.Effect<ContainerRevokeEditorResult, ContainerError>;
    /** Flat read-only WS RPC handler: active attachments, availability, and managed policy state. */
    readonly editorStatus: (
      threadId: ThreadId,
    ) => Effect.Effect<ContainerEditorStatusResult, ContainerError>;
    /** Live event-driven stream of `ContainerEditorStatusResult` for a thread (zero polling). */
    readonly subscribeEditor: (
      threadId: ThreadId,
    ) => Stream.Stream<ContainerEditorStatusResult, ContainerError>;
    /** The thread's container is gone or replaced: ends every grant to it. */
    readonly endForThread: (
      threadId: ThreadId,
      reason:
        | "settled"
        | "archived"
        | "rebuilt"
        | "deleted"
        | "container_stopped"
        | "generation_changed",
    ) => Effect.Effect<void>;
    /** The pairing no longer allows it: ends every grant made under it. */
    readonly endForPairing: (
      pairingIdentity: string,
      reason: "role_lost" | "pairing_replaced" | "unpaired",
    ) => Effect.Effect<void>;
    readonly onMeshEvent: (event: ContainerEditorMeshEvent) => Effect.Effect<void>;
    /** Every attachment as it changes. */
    readonly changes: Stream.Stream<ContainerEditorAttachment>;
  }
>()("noli/containers/ContainerEditor") {}

const sshTarget = (grant: ContainerEditorGrant): SshTarget => ({
  instanceId: grant.targetInstanceId,
  threadSlug: containerThreadSlug(grant.threadId),
});

const binding = (grant: ContainerEditorGrant): ContainerEditorBinding => ({
  grantId: grant.id,
  direction: grant.direction,
  controllerInstanceId: grant.controllerInstanceId,
  targetInstanceId: grant.targetInstanceId,
  threadId: grant.threadId,
  threadSlug: containerThreadSlug(grant.threadId),
  generation: grant.generation,
  pairingIdentity: grant.pairingIdentity,
  expiresAtMs: msAt(grant.hardExpiresAt),
});

/** What an alias and the helper tell grants apart by: two live ones never share it. */
const bindingKey = (grant: ContainerEditorGrant) =>
  JSON.stringify([grant.controllerInstanceId, grant.targetInstanceId, grant.threadId]);

const INSTANCE_ID = /^[0-9a-f]{64}$/;

const isRoute = (route: OpenContainerEditorInput["route"]) => {
  switch (route.direction) {
    case "local":
      return true;
    case "inbound":
      return INSTANCE_ID.test(route.controllerInstanceId) && route.pairingIdentity.trim() !== "";
    case "outbound":
      return (
        INSTANCE_ID.test(route.targetInstanceId) &&
        route.pairingIdentity.trim() !== "" &&
        Number.isSafeInteger(route.generation) &&
        route.generation > 0
      );
  }
};

const isPastDue = (grant: ContainerEditorGrant, now: string) =>
  grant.hardExpiresAt <= now ||
  (grant.disconnectExpiresAt !== null && grant.disconnectExpiresAt <= now);

const make = Effect.gen(function* () {
  const store = yield* ContainerEditorStore;
  const mesh = yield* ContainerEditorMeshPort;
  const ssh = yield* ContainerEditorSshPort;
  const threads = yield* ContainerEditorThreadPort;
  const managedPolicy = yield* Effect.serviceOption(ManagedPolicy.ManagedPolicy);
  const meshSsh = yield* Effect.serviceOption(MeshSsh.MeshSsh);
  const meshLocalHelper = yield* Effect.serviceOption(MeshHelper.MeshLocalHelper);
  const serverEnvironment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironment);
  const maxLifetimeMs = Math.min(
    yield* ContainerEditorMaxLifetime,
    CONTAINER_EDITOR_MAX_LIFETIME_MS,
  );
  const scope = yield* Scope.Scope;
  const installs = yield* FiberMap.make<string, void>();
  const changed = yield* PubSub.sliding<ContainerEditorAttachment>(256);
  const deadlinesMoved = yield* Queue.sliding<void>(1);

  let session: { readonly policyEpoch: number; readonly instanceId: string } | null = null;
  let retaining: Fiber.Fiber<void> | null = null;
  /** Grants the current session holds. A row that says `active` proves nothing about the helper. */
  const installed = new Set<string>();
  /** Grants that ended while something may still be installing them. */
  const ending = new Set<string>();
  /** Grants being taken back, by `bindingKey`. The helper refuses a second one for a container. */
  const dismantling = new Map<string, Fiber.Fiber<void>>();
  /** Grants opened via `grantEditor` while preparing whose SSH alias waits for `SessionReady`. */
  const pendingAliasGrants = new Map<string, { readonly allowRefresh: boolean }>();

  const nowIso = Effect.map(Clock.currentTimeMillis, isoAt);

  const attachmentAt = (grant: ContainerEditorGrant, now: string): ContainerEditorAttachment => ({
    grantId: grant.id,
    threadId: grant.threadId,
    generation: grant.generation,
    instanceId: grant.targetInstanceId,
    threadSlug: containerThreadSlug(grant.threadId),
    workspace: "/workspace",
    hardExpiresAt: grant.hardExpiresAt,
    ...(grant.disconnectExpiresAt === null
      ? {}
      : { disconnectExpiresAt: grant.disconnectExpiresAt }),
    status:
      grant.state === "revoked" || grant.state === "expired"
        ? grant.state
        : isPastDue(grant, now)
          ? "expired"
          : !installed.has(grant.id)
            ? "preparing"
            : grant.disconnectExpiresAt === null
              ? "attached"
              : grant.lastDisconnectedAt === null
                ? "ready"
                : "disconnected",
  });
  const attachment = (grant: ContainerEditorGrant) =>
    Effect.map(nowIso, (now) => attachmentAt(grant, now));
  const publish = (grant: ContainerEditorGrant) =>
    attachment(grant).pipe(
      Effect.flatMap((value) => PubSub.publish(changed, value)),
      Effect.asVoid,
    );

  const inBackground = (effect: Effect.Effect<void>) => Effect.forkIn(effect, scope);

  /** An alias names a container, not a grant, so one that a newer grant uses stays. */
  const dropAlias = Effect.fn("ContainerEditor.dropAlias")(function* (grant: ContainerEditorGrant) {
    if (grant.direction === "inbound") return;
    const key = bindingKey(grant);
    const live = yield* store.listLive({ threadId: grant.threadId });
    if (!live.some((other) => bindingKey(other) === key)) yield* ssh.drop(sshTarget(grant));
  });

  /**
   * After a grant ended in the store: closes its connections and takes its alias away. The caller
   * waits for neither.
   */
  const dismantle = Effect.fn("ContainerEditor.dismantle")(function* (
    grant: ContainerEditorGrant,
    heldByHelper: boolean,
  ) {
    ending.add(grant.id);
    installed.delete(grant.id);
    pendingAliasGrants.delete(grant.id);
    yield* Queue.offer(deadlinesMoved, undefined);
    yield* publish(grant);
    // Even one never seen installed is revoked: its registration may have been on its way.
    const revoke = heldByHelper
      ? mesh.revoke(grant.id).pipe(
          Effect.catch((error) =>
            error.reason === "unavailable"
              ? Effect.void
              : Effect.logWarning("The Mesh helper did not revoke an editor session", {
                  grantId: grant.id,
                  detail: error.detail,
                }),
          ),
        )
      : Effect.void;
    const key = bindingKey(grant);
    const earlier = dismantling.get(key);
    const fiber = yield* inBackground(
      FiberMap.remove(installs, grant.id).pipe(
        Effect.andThen(Effect.sync(() => ending.delete(grant.id))),
        Effect.andThen(revoke),
        Effect.andThen(dropAlias(grant)),
        // Whoever waits for this one waits for all that came before it. It waits for none itself
        // until its own connections are closed.
        Effect.andThen(earlier === undefined ? Effect.void : Fiber.await(earlier)),
        Effect.asVoid,
      ),
    );
    dismantling.set(key, fiber);
    fiber.addObserver(() => {
      if (dismantling.get(key) === fiber) dismantling.delete(key);
    });
  });

  const endGrant = Effect.fn("ContainerEditor.endGrant")(function* (
    grantId: string,
    state: "revoked" | "expired",
    reason: string,
    heldByHelper = true,
  ) {
    const ended = yield* store.end({ id: grantId, state, reason, now: yield* nowIso });
    if (ended !== null) yield* dismantle(ended, heldByHelper);
  });

  /** Tells the helper a later end. Losing it costs the extension, never the grant. */
  const extendLease = (grantId: string, expiresAtMs: number) =>
    mesh.renew(grantId, expiresAtMs).pipe(
      Effect.catch((error) =>
        Effect.logWarning("The Mesh helper did not renew an editor session", {
          grantId,
          detail: error.detail,
        }),
      ),
    );

  /** Why a grant may no longer be used, whoever it was given to and whatever happened since. */
  const ownershipLost = Effect.fn("ContainerEditor.ownershipLost")(function* (
    grant: ContainerEditorGrant,
  ) {
    if (
      grant.direction !== "outbound" &&
      (yield* threads.runningGeneration(grant.threadId)) !== grant.generation
    ) {
      return "container_changed";
    }
    if (grant.direction === "local") return null;
    const pairing = yield* mesh.currentPairing(
      grant.direction,
      grant.direction === "inbound" ? grant.controllerInstanceId : grant.targetInstanceId,
    );
    if (pairing === null) return "unpaired";
    if (pairing.identity !== grant.pairingIdentity) return "pairing_replaced";
    return pairing.allowsEditors ? null : "role_lost";
  });

  const resolveSshAlias: ContainerEditor["Service"]["sshAlias"] = Effect.fn(
    "ContainerEditor.sshAlias",
  )(function* (grantId) {
    const grant = yield* store.get(grantId);
    if (
      grant === null ||
      grant.direction === "inbound" ||
      !isLiveEditorGrant(grant) ||
      isPastDue(grant, yield* nowIso)
    ) {
      return yield* new ContainerEditorEndedError({ grantId });
    }
    // Both take aliases away, and could take this one right after it was written.
    if (retaining !== null) yield* Fiber.await(retaining);
    const earlier = dismantling.get(bindingKey(grant));
    if (earlier !== undefined) yield* Fiber.await(earlier);
    const alias = yield* ssh.aliasFor(sshTarget(grant));
    // Ended while the alias was being written: what ended it found none to drop.
    const current = yield* store.get(grantId);
    if (current === null || !isLiveEditorGrant(current)) {
      yield* dropAlias(grant);
      return yield* new ContainerEditorEndedError({ grantId });
    }
    return alias;
  });

  const materializeAliasForGrant = Effect.fn("ContainerEditor.materializeAlias")(function* (
    grantId: string,
    allowRefresh: boolean,
    refreshFirst: boolean,
  ) {
    const sshService = Option.getOrUndefined(meshSsh);
    if (refreshFirst && allowRefresh && sshService !== undefined) {
      yield* sshService.refresh;
    }
    return yield* resolveSshAlias(grantId).pipe(
      Effect.catchIf(
        (err) =>
          err._tag === "MeshError" &&
          err.reason === "ssh_config_consent" &&
          allowRefresh &&
          sshService !== undefined,
        () => sshService!.refresh.pipe(Effect.andThen(resolveSshAlias(grantId))),
      ),
    );
  });

  /**
   * Hands one grant to the helper, with the lease it was given and never a new one. Ownership is
   * checked here too: the container or the pairing may have changed since the grant was recorded,
   * or while the server was down.
   */
  const install = Effect.fn("ContainerEditor.install")(
    function* (grantId: string) {
      const during = session;
      const grant = yield* store.get(grantId);
      if (grant === null || !isLiveEditorGrant(grant) || isPastDue(grant, yield* nowIso)) return;
      const lost = yield* ownershipLost(grant);
      if (lost !== null) return yield* endGrant(grantId, "revoked", lost);
      const earlier = dismantling.get(bindingKey(grant));
      if (earlier !== undefined) yield* Fiber.await(earlier);
      // Ended while it waited its turn: the helper never hears of it.
      if (ending.has(grantId)) return;
      yield* mesh.register(binding(grant));
      const now = yield* nowIso;
      const current = yield* store.activate(grantId, now);
      // What ended it takes it back from the helper as well.
      if (current === null) return;
      const pendingAlias = pendingAliasGrants.get(grantId);
      if (pendingAlias !== undefined && current.direction !== "inbound") {
        const sshService = Option.getOrUndefined(meshSsh);
        const materialized = yield* Effect.gen(function* () {
          let refreshFirst = false;
          if (pendingAlias.allowRefresh && sshService !== undefined) {
            const sshStatus = yield* sshService.status;
            refreshFirst = sshStatus.config === "absent" || sshStatus.config === "moved";
          }
          yield* materializeAliasForGrant(grantId, pendingAlias.allowRefresh, refreshFirst);
          return "ok" as const;
        }).pipe(
          Effect.catch((err) =>
            err._tag === "MeshError" && err.reason === "unavailable"
              ? Effect.succeed("retry" as const)
              : Effect.logWarning(
                  "Could not materialize container SSH alias after helper started",
                  {
                    grantId,
                    detail: err instanceof Error ? err.message : String(err),
                  },
                ).pipe(Effect.as("done" as const)),
          ),
        );
        if (materialized !== "retry") {
          pendingAliasGrants.delete(grantId);
        }
      }
      // In one step: `ready` must never follow the `revoked` of a grant that ended meanwhile, nor
      // be said of a session that is gone.
      const told = yield* Effect.sync(() => {
        if (session !== during || ending.has(grantId)) return null;
        installed.add(grantId);
        return PubSub.publishUnsafe(changed, attachmentAt(current, now));
      });
      if (told === null) return;
      // Full: this one makes room by dropping the oldest.
      if (!told) yield* publish(current);
      // Renewed on its way, before anyone could know the helper had to be told.
      const latest = yield* store.get(grantId);
      if (
        latest !== null &&
        isLiveEditorGrant(latest) &&
        latest.hardExpiresAt !== grant.hardExpiresAt
      ) {
        yield* extendLease(grantId, msAt(latest.hardExpiresAt));
      }
    },
    (effect, grantId) =>
      effect.pipe(
        Effect.catch((error) =>
          error.reason === "unavailable"
            ? // The next session takes it up.
              Effect.void
            : Effect.logWarning("The Mesh helper refused an editor session", {
                grantId,
                detail: error.detail,
              }).pipe(Effect.andThen(endGrant(grantId, "revoked", "helper_refused"))),
        ),
      ),
  );

  const startInstall = (grantId: string) =>
    session === null
      ? Effect.void
      : Effect.asVoid(FiberMap.run(installs, grantId, install(grantId)));

  const leaseError = (requestedMs: number) =>
    new ContainerEditorLeaseError({ requestedMs, maxMs: maxLifetimeMs });
  const checkLifetime = (lifetimeMs: number | undefined) =>
    lifetimeMs === undefined
      ? Effect.succeed(Math.min(CONTAINER_EDITOR_DEFAULT_LIFETIME_MS, maxLifetimeMs))
      : Number.isSafeInteger(lifetimeMs) && lifetimeMs > 0 && lifetimeMs <= maxLifetimeMs
        ? Effect.succeed(lifetimeMs)
        : Effect.fail(leaseError(lifetimeMs));

  const open: ContainerEditor["Service"]["open"] = Effect.fn("ContainerEditor.open")(
    function* (input) {
      const { route, threadId } = input;
      const lifetimeMs = yield* checkLifetime(input.lifetimeMs);
      if (!isRoute(route)) return yield* new ContainerEditorRouteError({ grantId: input.grantId });
      const unavailable = yield* mesh.unavailable;
      if (unavailable !== null) {
        return yield* new ContainerEditorUnavailableError({ reason: unavailable });
      }
      if (session === null) yield* mesh.requestHelper;
      const self = yield* mesh.localInstanceId;
      if (self === null) {
        return yield* new ContainerEditorUnavailableError({
          reason: "Noli is starting what editors connect through. Try again in a moment.",
        });
      }
      const generation =
        route.direction === "outbound"
          ? route.generation
          : yield* threads.runningGeneration(threadId);
      if (generation === null) return yield* new ContainerEditorNotRunningError({ threadId });

      const now = yield* Clock.currentTimeMillis;
      const hardExpiresAt = now + lifetimeMs;
      const requested = {
        id: input.grantId,
        threadId,
        generation,
        controllerInstanceId: route.direction === "inbound" ? route.controllerInstanceId : self,
        targetInstanceId: route.direction === "outbound" ? route.targetInstanceId : self,
        direction: route.direction,
        pairingIdentity: route.direction === "local" ? null : route.pairingIdentity,
        editor: input.editor,
        issuedAt: isoAt(now),
        hardExpiresAt: isoAt(hardExpiresAt),
        disconnectExpiresAt: isoAt(
          Math.min(now + CONTAINER_EDITOR_CONNECT_WINDOW_MS, hardExpiresAt),
        ),
      };
      let inserted = yield* store.insert(requested);
      if (inserted.outcome === "bound") {
        const { grant } = inserted;
        if (
          grant.generation === generation &&
          grant.pairingIdentity === requested.pairingIdentity &&
          !isPastDue(grant, requested.issuedAt)
        ) {
          return yield* attachment(grant);
        }
        // For a container or a pairing that is gone, or one the timer is about to end.
        yield* endGrant(grant.id, "revoked", "superseded");
        inserted = yield* store.insert(requested);
      }
      if (inserted.outcome === "conflict" || inserted.outcome === "bound") {
        return yield* new ContainerEditorConflictError({ grantId: input.grantId });
      }
      const { grant } = inserted;
      if (inserted.outcome === "inserted") {
        yield* store.pruneEnded(isoAt(now - ENDED_KEPT_MS));
        yield* Queue.offer(deadlinesMoved, undefined);
        yield* publish(grant);
        yield* startInstall(grant.id);
      }
      return yield* attachment(grant);
    },
  );

  const renew: ContainerEditor["Service"]["renew"] = Effect.fn("ContainerEditor.renew")(
    function* (grantId, requestedMs) {
      const lifetimeMs = yield* checkLifetime(requestedMs);
      const ended = new ContainerEditorEndedError({ grantId });
      // The second try is for a connection that came or went in between.
      for (const _attempt of [0, 1]) {
        const grant = yield* store.get(grantId);
        const now = yield* Clock.currentTimeMillis;
        if (grant === null || !isLiveEditorGrant(grant) || isPastDue(grant, isoAt(now))) {
          return yield* ended;
        }
        const hardExpiresAt = now + lifetimeMs;
        if (hardExpiresAt <= msAt(grant.hardExpiresAt)) return yield* attachment(grant);
        const renewed = yield* store.renew({
          id: grantId,
          revision: grant.revision,
          now: isoAt(now),
          hardExpiresAt: isoAt(hardExpiresAt),
          // The grace keeps running; only a lease that cut it short stops doing so.
          disconnectExpiresAt:
            grant.lastDisconnectedAt === null
              ? grant.disconnectExpiresAt
              : isoAt(
                  Math.min(
                    msAt(grant.lastDisconnectedAt) + CONTAINER_EDITOR_DISCONNECT_GRACE_MS,
                    hardExpiresAt,
                  ),
                ),
        });
        if (renewed === null) continue;
        yield* Queue.offer(deadlinesMoved, undefined);
        yield* publish(renewed);
        if (installed.has(grantId)) yield* inBackground(extendLease(grantId, hardExpiresAt));
        return yield* attachment(renewed);
      }
      return yield* ended;
    },
  );

  const endAll = Effect.fn("ContainerEditor.endAll")(function* (
    filter: { readonly threadId: ThreadId } | { readonly pairingIdentity: string },
    reason: string,
  ) {
    for (const grant of yield* store.listLive(filter)) {
      yield* endGrant(grant.id, "revoked", reason);
    }
  });

  const markDetached = Effect.fn("ContainerEditor.markDetached")(function* (grantId: string) {
    const now = yield* Clock.currentTimeMillis;
    const grant = yield* store.markDetached(
      grantId,
      isoAt(now),
      isoAt(now + CONTAINER_EDITOR_DISCONNECT_GRACE_MS),
    );
    if (grant === null) return;
    yield* Queue.offer(deadlinesMoved, undefined);
    yield* publish(grant);
  });

  /** Every connection closed with the session. The grants stay, for the next one to take up. */
  const loseSession = Effect.fn("ContainerEditor.loseSession")(function* () {
    session = null;
    yield* FiberMap.clear(installs);
    installed.clear();
    for (const grant of yield* store.listLive()) {
      if (grant.disconnectExpiresAt === null) yield* markDetached(grant.id);
      else yield* publish(grant);
    }
  });

  const onMeshEvent: ContainerEditor["Service"]["onMeshEvent"] = Effect.fn(
    "ContainerEditor.onMeshEvent",
  )(function* (event) {
    switch (event._tag) {
      case "SessionLost":
        return yield* loseSession();
      case "SessionReady": {
        if (session !== null) yield* loseSession();
        session = { policyEpoch: event.policyEpoch, instanceId: event.instanceId };
        for (const grant of yield* store.listLive()) {
          const self =
            grant.direction === "outbound" ? grant.controllerInstanceId : grant.targetInstanceId;
          // Signing out of Mesh gives this machine another identity, and no grant carries over.
          if (self !== event.instanceId) {
            yield* endGrant(grant.id, "revoked", "identity_replaced");
          } else {
            yield* startInstall(grant.id);
          }
        }
        return;
      }
      case "GrantState": {
        if (event.policyEpoch !== session?.policyEpoch) return;
        if (event.state === "retired") {
          yield* event.reason === "expired"
            ? endGrant(event.grantId, "expired", "lease_ended", false)
            : endGrant(event.grantId, "revoked", event.reason || "helper_retired", false);
        } else if (event.state === "detached") {
          yield* markDetached(event.grantId);
        } else {
          const grant = yield* store.markAttached(event.grantId, yield* nowIso);
          if (grant !== null) yield* publish(grant);
        }
      }
    }
  });

  const expireDue = Effect.fn("ContainerEditor.expireDue")(function* () {
    for (const grant of yield* store.expireDue(yield* nowIso)) {
      yield* dismantle(grant, true);
    }
  });

  const sleepUntil = Effect.fnUntraced(function* (dueMs: number) {
    for (;;) {
      const remaining = dueMs - (yield* Clock.currentTimeMillis);
      if (remaining <= 0) return;
      yield* Effect.sleep(Math.min(remaining, SLEEP_SLICE_MS));
    }
  });

  /** Asks the store only when a deadline passed or moved; with no live grant it waits for one. */
  const expireWorker = Effect.gen(function* () {
    for (;;) {
      const due = yield* store.nextDueExpiry();
      const moved = Queue.take(deadlinesMoved);
      if (due === null) {
        yield* moved;
        continue;
      }
      const passed = yield* Effect.raceFirst(
        sleepUntil(msAt(due)).pipe(Effect.as(true)),
        moved.pipe(Effect.as(false)),
      );
      if (passed) yield* expireDue();
    }
  });

  // A grant that was connected when the last server died has no record of when it stopped being so,
  // and a guess could outlast the real grace. An orderly stop records it in the finalizer below.
  yield* expireDue();
  let recovers = false;
  for (const grant of yield* store.listLive()) {
    if (grant.disconnectExpiresAt === null) {
      yield* endGrant(grant.id, "revoked", "disconnect_unproven");
    } else {
      recovers = true;
    }
  }
  if (recovers) yield* mesh.requestHelper;
  // Reads what is live when it runs, and every new alias waits for it.
  retaining = yield* inBackground(
    Effect.gen(function* () {
      const live = yield* store.listLive();
      yield* ssh.retain(live.filter((grant) => grant.direction !== "inbound").map(sshTarget));
    }),
  );

  // Before the workers, so it runs once they have stopped.
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      for (const grant of yield* store.listLive()) {
        if (grant.disconnectExpiresAt === null) yield* markDetached(grant.id);
      }
    }),
  );
  yield* Effect.forkScoped(expireWorker);
  yield* Effect.forkScoped(Stream.runForEach(mesh.events, onMeshEvent));

  const toWireAttachment = (
    grant: ContainerEditorGrant,
    now: string,
    alias: string | null,
    editorOverride?: ContainerEditorKind,
  ): ContainerEditorAttachmentWire => {
    const base = attachmentAt(grant, now);
    const isLive = base.status !== "expired" && base.status !== "revoked";
    const effectiveAlias = isLive && grant.direction !== "inbound" ? alias : null;
    const effectiveEditor = editorOverride ?? grant.editor;
    return {
      grantId: base.grantId,
      threadId: base.threadId,
      generation: base.generation,
      instanceId: base.instanceId,
      threadSlug: base.threadSlug,
      workspace: base.workspace,
      editor: effectiveEditor,
      hardExpiresAt: base.hardExpiresAt as IsoDateTime,
      ...(base.disconnectExpiresAt === undefined
        ? {}
        : { disconnectExpiresAt: base.disconnectExpiresAt as IsoDateTime }),
      status: base.status,
      sshAlias: effectiveAlias,
      sshCommand: effectiveAlias === null ? null : interactiveSshCommand(effectiveAlias),
      editorUri:
        effectiveAlias === null ? null : containerEditorUri(effectiveEditor, effectiveAlias),
    };
  };

  const mapEditorError = (
    operation: string,
    error:
      | OpenContainerEditorError
      | ContainerEditorEndedError
      | ContainerEditorMeshError
      | MeshError,
  ): ContainerError => {
    switch (error._tag) {
      case "ContainerEditorUnavailableError":
        return new ContainerConfinementError({
          code: "editor_unavailable",
          reason: error.message,
        });
      case "ContainerEditorLeaseError":
        return new ContainerConfinementError({
          code: "lease_exceeds_maximum",
          reason: error.message,
        });
      case "ContainerEditorConflictError":
        return new ContainerConfinementError({
          code: "connection_conflict",
          reason: error.message,
        });
      case "ContainerEditorEndedError":
        return new ContainerConfinementError({
          code: "connection_expired",
          reason: error.message,
        });
      case "ContainerEditorMeshError":
        return new ContainerConfinementError({
          code: error.reason === "unavailable" ? "mesh_unavailable" : "editor_unavailable",
          reason: error.message,
        });
      case "MeshError":
        return error.reason === "ssh_config_consent"
          ? new ContainerConfinementError({
              code: "editor_consent_required",
              reason: error.message,
            })
          : new ContainerOperationError({ operation, detail: error.message });
      case "ContainerEditorNotRunningError":
      case "ContainerEditorRouteError":
        return new ContainerOperationError({ operation, detail: error.message });
    }
  };

  const lookupReadOnlyAlias = (grant: ContainerEditorGrant): Effect.Effect<string | null> =>
    grant.direction === "inbound" || ssh.lookupAlias === undefined
      ? Effect.succeed(null)
      : ssh.lookupAlias(sshTarget(grant));

  const grantEditor: ContainerEditor["Service"]["grantEditor"] = Effect.fn(
    "ContainerEditor.grantEditor",
  )(function* (input, caller) {
    if (input.trustContainer !== true) {
      return yield* new ContainerConfinementError({
        code: "editor_consent_required",
        reason: "Trust this container before opening it in an editor or over SSH.",
      });
    }
    if (
      (input.editor === "vscode" || input.editor === "cursor") &&
      input.manageSshConfig !== true
    ) {
      return yield* new ContainerConfinementError({
        code: "editor_consent_required",
        reason:
          "Allow Noli to manage its OpenSSH config block before opening this container in an editor.",
      });
    }

    let route: OpenContainerEditorInput["route"];
    if (caller?.meshController !== undefined) {
      if (!MeshIngress.meshRoleMayLink(caller.meshController.role)) {
        return yield* new ContainerConfinementError({
          code: "editor_unavailable",
          reason: "This paired device is not allowed to open container editors on this machine.",
        });
      }
      const controllerGen = caller.meshController.generation?.trim();
      let pairingIdentity: string;
      if (controllerGen !== undefined && controllerGen.length > 0) {
        pairingIdentity = `${caller.meshController.controllerId}:${controllerGen}`;
      } else {
        const pairing = yield* mesh
          .currentPairing("inbound", caller.meshController.controllerId)
          .pipe(Effect.mapError((err) => mapEditorError("grantEditor", err)));
        if (pairing === null || !pairing.allowsEditors) {
          return yield* new ContainerConfinementError({
            code: "editor_unavailable",
            reason: "This paired device is not allowed to open container editors on this machine.",
          });
        }
        pairingIdentity = pairing.identity;
      }
      route = {
        direction: "inbound",
        controllerInstanceId: caller.meshController.controllerId,
        pairingIdentity,
      };
    } else if (input.remoteTarget !== undefined) {
      const pairing = yield* mesh
        .currentPairing("outbound", input.remoteTarget.instanceId)
        .pipe(Effect.mapError((err) => mapEditorError("grantEditor", err)));
      if (pairing === null) {
        return yield* new ContainerConfinementError({
          code: "mesh_unavailable",
          reason: "This machine is not paired with the target container's machine.",
        });
      }
      route = {
        direction: "outbound",
        targetInstanceId: input.remoteTarget.instanceId,
        pairingIdentity: pairing.identity,
        generation: input.remoteTarget.generation,
      };
    } else {
      route = { direction: "local" };
    }

    // Check `~/.ssh/config` consent locally before opening, but defer `sshService.refresh` until
    // AFTER `open()` triggers `mesh.requestHelper` so `local_only` cold start never deadlocks.
    const sshService = Option.getOrUndefined(meshSsh);
    let needsSshRefresh = false;
    if (route.direction !== "inbound" && sshService !== undefined) {
      const sshStatus = yield* sshService.status;
      if (sshStatus.config === "absent" || sshStatus.config === "moved") {
        if (input.manageSshConfig !== true) {
          return yield* new ContainerConfinementError({
            code: "editor_consent_required",
            reason:
              "Allow Noli to manage its OpenSSH config block before creating a container SSH alias.",
          });
        }
        needsSshRefresh = true;
      }
    }

    const existingLiveBefore = new Set(
      (yield* store.listLive({ threadId: input.threadId })).map((item) => item.id),
    );
    const opened = yield* open({
      grantId: input.commandId,
      threadId: input.threadId,
      editor: input.editor,
      ...(input.lifetimeMs === undefined ? {} : { lifetimeMs: input.lifetimeMs }),
      route,
    }).pipe(Effect.mapError((err) => mapEditorError("grantEditor", err)));

    const grant = yield* store.get(opened.grantId);
    if (grant === null) {
      return yield* new ContainerOperationError({
        operation: "grantEditor",
        detail: "The editor session ended immediately after opening.",
      });
    }
    const createdNewGrant =
      opened.grantId === input.commandId &&
      !existingLiveBefore.has(opened.grantId) &&
      isLiveEditorGrant(grant);

    let alias: string | null = null;
    if (route.direction !== "inbound") {
      const allowRefresh = input.manageSshConfig === true;
      alias = yield* materializeAliasForGrant(opened.grantId, allowRefresh, needsSshRefresh).pipe(
        Effect.catchIf(
          // Helper may still be starting lazily in local_only mode; defer alias until SessionReady.
          (err) =>
            err._tag === "MeshError" &&
            err.reason === "unavailable" &&
            opened.status === "preparing",
          () =>
            Effect.gen(function* () {
              pendingAliasGrants.set(opened.grantId, { allowRefresh });
              // If SessionReady already raced ahead and finished `install()`, materialize immediately.
              if (installed.has(opened.grantId)) {
                const retried = yield* materializeAliasForGrant(
                  opened.grantId,
                  allowRefresh,
                  needsSshRefresh,
                ).pipe(
                  Effect.tap(() => Effect.sync(() => pendingAliasGrants.delete(opened.grantId))),
                  Effect.orElseSucceed(() => null),
                );
                if (retried !== null) {
                  const fresh = yield* store.get(opened.grantId);
                  if (fresh !== null) yield* publish(fresh);
                  return retried;
                }
              }
              return null;
            }),
        ),
        Effect.catch((err) =>
          Effect.gen(function* () {
            if (createdNewGrant) {
              yield* endGrant(opened.grantId, "revoked", "alias_failed");
            }
            return yield* mapEditorError("grantEditor", err);
          }),
        ),
      );
    }

    const latestGrant = (yield* store.get(opened.grantId)) ?? grant;
    return toWireAttachment(latestGrant, yield* nowIso, alias, input.editor);
  });

  const renewEditor: ContainerEditor["Service"]["renewEditor"] = Effect.fn(
    "ContainerEditor.renewEditor",
  )(function* (input) {
    yield* renew(input.grantId, input.lifetimeMs).pipe(
      Effect.mapError((err) => mapEditorError("renewEditor", err)),
    );
    const grant = yield* store.get(input.grantId);
    if (grant === null) {
      return yield* new ContainerConfinementError({
        code: "connection_expired",
        reason: "This editor session has ended. Open the container again.",
      });
    }
    const alias = yield* lookupReadOnlyAlias(grant);
    return toWireAttachment(grant, yield* nowIso, alias);
  });

  const revokeEditor: ContainerEditor["Service"]["revokeEditor"] = Effect.fn(
    "ContainerEditor.revokeEditor",
  )(function* (input) {
    yield* endGrant(input.grantId, "revoked", "revoked");
    return { commandId: input.commandId, revoked: true as const };
  });

  const editorStatus: ContainerEditor["Service"]["editorStatus"] = Effect.fn(
    "ContainerEditor.editorStatus",
  )(function* (threadId) {
    const managedPolicyAllowsEditors =
      Option.isNone(managedPolicy) ||
      managedCapabilityDenial(managedPolicy.value.summary, "containerEditors") === undefined;
    const unavailableReason = yield* mesh.unavailable;
    const editorSshAvailable = managedPolicyAllowsEditors && unavailableReason === null;
    const now = yield* nowIso;
    const live = yield* store.listLive({ threadId });
    const attachments = yield* Effect.forEach(live, (grant) =>
      lookupReadOnlyAlias(grant).pipe(Effect.map((alias) => toWireAttachment(grant, now, alias))),
    );
    return {
      attachments,
      editorSshAvailable,
      unavailableReason,
      managedPolicyAllowsEditors,
    } satisfies ContainerEditorStatusResult;
  });

  const subscribeEditor: ContainerEditor["Service"]["subscribeEditor"] = (threadId) =>
    Stream.unwrap(
      Effect.gen(function* () {
        // Subscribe to attachment, capability, and local-helper state changes before reading initial state.
        const attachmentSub = yield* PubSub.subscribe(changed);
        const capStream =
          Option.isSome(serverEnvironment) &&
          serverEnvironment.value.subscribeContainerCapabilities !== undefined
            ? Stream.as(yield* serverEnvironment.value.subscribeContainerCapabilities, undefined)
            : Stream.empty;
        const initialLocalState = Option.isSome(meshLocalHelper)
          ? yield* SubscriptionRef.get(meshLocalHelper.value.state)
          : null;
        let sawInitialLocalState = false;
        const localHelperStream = Option.isSome(meshLocalHelper)
          ? SubscriptionRef.changes(meshLocalHelper.value.state).pipe(
              Stream.filter((state) => {
                if (
                  !sawInitialLocalState &&
                  initialLocalState !== null &&
                  state.mode === initialLocalState.mode &&
                  state.epoch === initialLocalState.epoch &&
                  state.unavailable === initialLocalState.unavailable
                ) {
                  sawInitialLocalState = true;
                  return false;
                }
                sawInitialLocalState = true;
                return true;
              }),
              Stream.as(undefined),
            )
          : Stream.empty;
        const initial = yield* editorStatus(threadId);
        const attachmentTriggers = Stream.fromSubscription(attachmentSub).pipe(
          Stream.filter((item) => item.threadId === threadId),
          Stream.as(undefined),
        );
        const updates = Stream.merge(
          Stream.merge(attachmentTriggers, capStream),
          localHelperStream,
        ).pipe(Stream.mapEffect(() => editorStatus(threadId)));
        return Stream.concat(Stream.make(initial), updates);
      }),
    );

  return ContainerEditor.of({
    open,
    renew,
    revoke: Effect.fn("ContainerEditor.revoke")((grantId) =>
      endGrant(grantId, "revoked", "revoked"),
    ),
    get: Effect.fn("ContainerEditor.get")(function* (grantId) {
      const grant = yield* store.get(grantId);
      return grant === null ? null : yield* attachment(grant);
    }),
    list: Effect.fn("ContainerEditor.list")(function* (threadId) {
      const now = yield* nowIso;
      return (yield* store.listLive({ threadId })).map((grant) => attachmentAt(grant, now));
    }),
    sshAlias: resolveSshAlias,
    grantEditor,
    renewEditor,
    revokeEditor,
    editorStatus,
    subscribeEditor,
    endForThread: Effect.fn("ContainerEditor.endForThread")((threadId, reason) =>
      endAll({ threadId }, reason),
    ),
    endForPairing: Effect.fn("ContainerEditor.endForPairing")((pairingIdentity, reason) =>
      endAll({ pairingIdentity }, reason),
    ),
    onMeshEvent,
    changes: Stream.fromPubSub(changed),
  });
});

export const layer = Layer.effect(ContainerEditor, make);

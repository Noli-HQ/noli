import { createEnvironmentRpcSubscriptionAtomFamily } from "@noli/client-runtime/state/runtime";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { MeshPairing, MeshStatus } from "@noli/contracts/mesh";
import { WS_METHODS } from "@noli/contracts/rpc";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import { connectionAtomRuntime } from "../connection/runtime";
import * as MeshApi from "./api";

/**
 * This machine's Mesh status, pushed by its own server as the helper reports changes; an
 * incoming pairing request appears without anything here asking for it. Subscribed only while
 * something shows it.
 */
const meshStatusAtom = createEnvironmentRpcSubscriptionAtomFamily(connectionAtomRuntime, {
  label: "environment-data:mesh:status",
  tag: WS_METHODS.subscribeMeshStatus,
  idleTtlMs: 5_000,
});

const NO_MESH_STATUS = Atom.make<AsyncResult.AsyncResult<MeshStatus, unknown>>(
  AsyncResult.initial(),
).pipe(Atom.withLabel("mesh:status:none"));

/** Expired pairing requests the user dismissed. */
export const meshPairingsDismissedAtom = Atom.make<ReadonlySet<string>>(new Set<string>()).pipe(
  Atom.keepAlive,
  Atom.withLabel("mesh:pairings:dismissed"),
);

const isUnderWay = (pairing: MeshPairing) =>
  pairing.state === "pending" || pairing.state === "approved";

/**
 * Keeps a request this client saw expire, after the helper forgets it and through a helper
 * outage, until the user dismisses it or a newer request with the same machine replaces it. One
 * that expired before this client saw it under way, or left without expiring, is not shown.
 */
function keepExpiredPairings(
  previous: MeshStatus | null,
  next: MeshStatus,
  dismissed: ReadonlySet<string>,
): MeshStatus {
  const seen = new Set(
    (previous?.pairings ?? [])
      .filter((pairing) => isUnderWay(pairing) || pairing.state === "expired")
      .map((pairing) => pairing.requestId),
  );
  const present = new Set(next.pairings.map((pairing) => pairing.requestId));
  // A newer request closes later: each one stays open for the same time.
  const shownExpired = (pairing: MeshPairing) =>
    seen.has(pairing.requestId) &&
    !dismissed.has(pairing.requestId) &&
    !next.pairings.some(
      (other) =>
        (other.instanceId && pairing.instanceId
          ? other.instanceId === pairing.instanceId
          : other.peerId === pairing.peerId) && other.expiresMs > pairing.expiresMs,
    );
  // A helper outage keeps the notices; turning Mesh off drops them.
  const kept =
    previous === null || (next.available && !next.enabled)
      ? []
      : previous.pairings
          .filter((pairing) => pairing.state === "expired" && !present.has(pairing.requestId))
          .filter(shownExpired);
  const current = next.pairings.filter(
    (pairing) => pairing.state !== "expired" || shownExpired(pairing),
  );
  return kept.length === 0 && current.length === next.pairings.length
    ? next
    : { ...next, pairings: [...current, ...kept] };
}

/** `source` with the expired requests it showed kept until dismissed. */
export const keepingExpiredPairings = (
  source: Atom.Atom<AsyncResult.AsyncResult<MeshStatus, unknown>>,
) =>
  Atom.make((get): AsyncResult.AsyncResult<MeshStatus, unknown> => {
    const prior = Option.getOrNull(
      Option.flatMap(get.self<AsyncResult.AsyncResult<MeshStatus, unknown>>(), AsyncResult.value),
    );
    const dismissed = get(meshPairingsDismissedAtom);
    return AsyncResult.map(get(source), (status) => keepExpiredPairings(prior, status, dismissed));
  }).pipe(Atom.withLabel("mesh:status:shown"));

const meshStatusShownAtom = Atom.family((environmentId: EnvironmentId) =>
  keepingExpiredPairings(meshStatusAtom({ environmentId, input: {} })),
);

interface IncomingDecisions {
  readonly waiting: ReadonlySet<string>;
  /** Expired while waiting for this machine's decision, not after it approved. */
  readonly expiredUndecided: ReadonlySet<string>;
}

const NO_DECISIONS: IncomingDecisions = { waiting: new Set(), expiredUndecided: new Set() };

/**
 * Follows `source` for incoming requests that expired undecided, wherever the approval came from
 * (this tab, another client, or one whose answer was lost).
 */
export const incomingDecisions = (
  source: Atom.Atom<AsyncResult.AsyncResult<MeshStatus, unknown>>,
) =>
  Atom.make((get): IncomingDecisions => {
    const prior = Option.getOrElse(get.self<IncomingDecisions>(), () => NO_DECISIONS);
    const status = Option.getOrNull(AsyncResult.value(get(source)));
    if (status === null) return prior;
    const incoming = status.pairings.filter((pairing) => pairing.direction === "incoming");
    return {
      waiting: new Set(
        incoming.filter((pairing) => pairing.state === "pending").map((p) => p.requestId),
      ),
      expiredUndecided: new Set(
        incoming
          .filter(
            (pairing) =>
              pairing.state === "expired" &&
              (prior.waiting.has(pairing.requestId) ||
                prior.expiredUndecided.has(pairing.requestId)),
          )
          .map((pairing) => pairing.requestId),
      ),
    };
  }).pipe(Atom.withLabel("mesh:pairings:decisions"));

const meshIncomingDecisionsAtom = Atom.family((environmentId: EnvironmentId) =>
  incomingDecisions(meshStatusShownAtom(environmentId)),
);

const NO_INCOMING_DECISIONS = Atom.make(NO_DECISIONS).pipe(Atom.withLabel("mesh:decisions:none"));

export const meshIncomingDecisionsAtomFor = (
  primaryEnvironmentId: EnvironmentId | null,
): Atom.Atom<IncomingDecisions> =>
  primaryEnvironmentId === null
    ? NO_INCOMING_DECISIONS
    : meshIncomingDecisionsAtom(primaryEnvironmentId);

/** The status from this machine's own server, the primary environment. */
export const meshStatusAtomFor = (
  primaryEnvironmentId: EnvironmentId | null,
): Atom.Atom<AsyncResult.AsyncResult<MeshStatus, unknown>> =>
  primaryEnvironmentId === null ? NO_MESH_STATUS : meshStatusShownAtom(primaryEnvironmentId);

/**
 * Incoming pairing requests the user closed without deciding: they stay pending, and their
 * prompt opens again only when something clears them here.
 */
export const meshPairingsSetAsideAtom = Atom.make<ReadonlySet<string>>(new Set<string>()).pipe(
  Atom.keepAlive,
  Atom.withLabel("mesh:pairings:set-aside"),
);

export interface MeshPairingWindowOwner {
  readonly owner: "qr" | "manual";
  readonly token: number;
}

let pairingWindowTokenSeq = 0;

/** Allocates a monotonic token so stale close callbacks cannot close a newer pairing window. */
export const nextPairingWindowToken = (): number => {
  pairingWindowTokenSeq += 1;
  return pairingWindowTokenSeq;
};

export const meshPairingWindowOwnerAtom = Atom.make<MeshPairingWindowOwner | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("mesh:pairing-window:owner"),
);

let pairingWindowQueue: Promise<unknown> = Promise.resolve();
let inFlightPairingWindowClose: Promise<void> | null = null;
let lastClosedPairingWindowUntilMs: number | null = null;
const closedPairingTokens = new Set<number>();
const liveQrTokens = new Set<number>();

function markTokenClosed(token: number): void {
  closedPairingTokens.add(token);
  if (closedPairingTokens.size > 64) {
    const oldest = closedPairingTokens.values().next().value;
    if (oldest !== undefined) closedPairingTokens.delete(oldest);
  }
}

export function registerLiveQrToken(token: number): void {
  liveQrTokens.add(token);
}

export function unregisterLiveQrToken(token: number): void {
  liveQrTokens.delete(token);
}

export function isLiveQrToken(token: number): boolean {
  return liveQrTokens.has(token);
}

/** Resets module-level pairing-window lifecycle markers between isolated browser tests. */
export function resetPairingWindowStateForTests(): void {
  pairingWindowQueue = Promise.resolve();
  inFlightPairingWindowClose = null;
  lastClosedPairingWindowUntilMs = null;
  closedPairingTokens.clear();
  liveQrTokens.clear();
}

/** Serializes LAN pairing-window helper mutations so open and close never overtake each other. */
export function serializePairingWindowOp<T>(operation: () => Promise<T>): Promise<T> {
  const next = pairingWindowQueue.then(operation, operation);
  pairingWindowQueue = next.then(
    () => undefined,
    () => undefined,
  );
  return next;
}

/**
 * Waits for any in-flight close request before deciding whether an existing window can be borrowed.
 * Returns `true` when an in-flight close was actually awaited (so a stale pre-close status push
 * must not be mistaken for a live window).
 */
export async function awaitPairingWindowClose(): Promise<boolean> {
  if (inFlightPairingWindowClose === null) return false;
  await inFlightPairingWindowClose;
  return true;
}

/** True when `untilMs` matches the expiry of a window we just closed, before the status push lands. */
export function isRecentlyClosedPairingWindow(untilMs: number | null): boolean {
  return untilMs !== null && lastClosedPairingWindowUntilMs === untilMs;
}

/** Clears the recently-closed marker once a fresh window opens. */
export function noteOpenedPairingWindow(): void {
  lastClosedPairingWindowUntilMs = null;
}

/** Dispatches a serialized close of the helper's LAN pairing window and tracks it in-flight. */
export function closeMeshPairingWindow(closedUntilMs?: number | null) {
  if (closedUntilMs != null) {
    lastClosedPairingWindowUntilMs = closedUntilMs;
  }
  const runPromise = serializePairingWindowOp(() =>
    Effect.runPromiseExit(MeshApi.run({ _tag: "closePairingWindow" })),
  );
  const tracked = runPromise
    .then((exit) => {
      if (
        Exit.isFailure(exit) &&
        closedUntilMs != null &&
        lastClosedPairingWindowUntilMs === closedUntilMs
      ) {
        lastClosedPairingWindowUntilMs = null;
      }
    })
    .finally(() => {
      if (inFlightPairingWindowClose === tracked) inFlightPairingWindowClose = null;
    });
  inFlightPairingWindowClose = tracked;
  return runPromise;
}

/**
 * Ensures a late-completing `openPairingWindow` for `token` is closed at most once when no
 * replacement owner claimed the window. No-ops if `releaseMeshPairingWindow` already queued a
 * serialized close for `token`.
 */
export function ensurePairingWindowClosedForToken(
  registry: AtomRegistry.AtomRegistry,
  ownerKind: MeshPairingWindowOwner["owner"],
  token: number,
  closedUntilMs?: number | null,
): void {
  if (closedUntilMs != null) {
    lastClosedPairingWindowUntilMs = closedUntilMs;
  }
  if (closedPairingTokens.has(token)) return;
  const owner = registry.get(meshPairingWindowOwnerAtom);
  if (owner === null || (owner.owner === ownerKind && owner.token === token)) {
    if (owner !== null) registry.set(meshPairingWindowOwnerAtom, null);
    markTokenClosed(token);
    void closeMeshPairingWindow(closedUntilMs);
  }
}

/** Closes the helper's LAN pairing window only when `ownerKind` + `token` still own it. */
export function releaseMeshPairingWindow(
  registry: AtomRegistry.AtomRegistry,
  ownerKind: MeshPairingWindowOwner["owner"],
  token: number | null,
  keepalive = false,
  closedUntilMs?: number | null,
): void {
  if (token === null) return;
  const owner = registry.get(meshPairingWindowOwnerAtom);
  if (owner?.owner !== ownerKind || owner.token !== token) return;
  registry.set(meshPairingWindowOwnerAtom, null);
  markTokenClosed(token);
  if (keepalive) {
    if (closedUntilMs != null) lastClosedPairingWindowUntilMs = closedUntilMs;
    MeshApi.closePairingWindowKeepalive();
  } else {
    void closeMeshPairingWindow(closedUntilMs);
  }
}

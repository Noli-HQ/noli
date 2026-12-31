import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import { encodeMeshPairingHint, MESH_PAIRING_HINT_LIFETIME_MS } from "@noli/contracts/mesh";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { getMessages, msg, T, useGT } from "gt-react";
import { useContext, useEffect, useRef, useState } from "react";

import { Button } from "~/components/ui/button";
import { QRCodeSvg } from "~/components/ui/qr-code";
import { useDeadlinePassed } from "~/hooks/useDeadline";
import { useClientSettings } from "~/hooks/useSettings";
import { formatShortTimestamp } from "~/timestampFormat";
import * as MeshApi from "./api";
import {
  awaitPairingWindowClose,
  closeMeshPairingWindow,
  ensurePairingWindowClosedForToken,
  isLiveQrToken,
  isRecentlyClosedPairingWindow,
  meshPairingWindowOwnerAtom,
  nextPairingWindowToken,
  noteOpenedPairingWindow,
  registerLiveQrToken,
  releaseMeshPairingWindow,
  serializePairingWindowOp,
  unregisterLiveQrToken,
} from "./state";

interface ShownHint {
  readonly payload: string;
  readonly expiresMs: number;
  readonly ownerToken: number | null;
  /** True when the QR borrowed an already-open manual or external/CLI LAN pairing window. */
  readonly borrowed: boolean;
  /** True when this QR relies on a LAN pairing window (borrowed OR opened by QR). */
  readonly lanWindowDependent: boolean;
  /** The helper window expiry this QR belongs to, so a stale push from an older window is ignored. */
  readonly expectedWindowUntilMs: number | null;
}

export interface ManualLanPairingWindowController {
  readonly busy: boolean;
  readonly error: string | null;
  readonly open: () => Promise<void>;
  readonly close: () => Promise<void>;
}

/**
 * Section-level manual LAN pairing window ownership. Mounted outside the drill-in Pair view so
 * opening/closing Pair never kills an explicit "Let another machine pair" window, while still
 * cleaning up on pagehide, unmount, or loss of manage permission.
 */
export function useManualLanPairingWindow(
  enabled: boolean,
  pairingWindowUntilMs: number | null = null,
): ManualLanPairingWindowController {
  const registry = useContext(RegistryContext);
  const manualTokenRef = useRef<number | null>(null);
  const mountedRef = useRef(true);
  const enabledRef = useRef(enabled);
  const latestUntilRef = useRef<number | null>(pairingWindowUntilMs);
  const openedUntilRef = useRef<number | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- keep latest enabled/until refs readable after async awaits
  useEffect(() => {
    enabledRef.current = enabled;
    latestUntilRef.current = pairingWindowUntilMs;
  }, [enabled, pairingWindowUntilMs]);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- release manual LAN pairing window ownership on unmount, pagehide, or permission loss
  useEffect(() => {
    mountedRef.current = true;
    if (!enabled) {
      const token = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(
        registry,
        "manual",
        token,
        false,
        openedUntilRef.current ?? latestUntilRef.current,
      );
      openedUntilRef.current = null;
      return () => {
        mountedRef.current = false;
      };
    }
    const onPageHide = () => {
      const token = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(
        registry,
        "manual",
        token,
        true,
        openedUntilRef.current ?? latestUntilRef.current,
      );
      openedUntilRef.current = null;
    };
    window.addEventListener("pagehide", onPageHide);
    return () => {
      mountedRef.current = false;
      window.removeEventListener("pagehide", onPageHide);
      const token = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(
        registry,
        "manual",
        token,
        false,
        openedUntilRef.current ?? latestUntilRef.current,
      );
      openedUntilRef.current = null;
    };
  }, [enabled, registry]);

  const open = async () => {
    if (!enabledRef.current || !mountedRef.current) return;
    setBusy(true);
    setError(null);
    const prevOwner = registry.get(meshPairingWindowOwnerAtom);
    const token = nextPairingWindowToken();
    manualTokenRef.current = token;
    registry.set(meshPairingWindowOwnerAtom, { owner: "manual", token });

    const exit = await serializePairingWindowOp(async () => {
      if (!mountedRef.current || !enabledRef.current || manualTokenRef.current !== token) {
        return null;
      }
      const ownerBefore = registry.get(meshPairingWindowOwnerAtom);
      if (ownerBefore?.owner !== "manual" || ownerBefore.token !== token) {
        return null;
      }
      noteOpenedPairingWindow();
      return Effect.runPromiseExit(MeshApi.run({ _tag: "openPairingWindow" }));
    });

    if (mountedRef.current) setBusy(false);

    if (exit === null) {
      const currentOwner = registry.get(meshPairingWindowOwnerAtom);
      if (currentOwner?.owner === "manual" && currentOwner.token === token) {
        registry.set(meshPairingWindowOwnerAtom, null);
      }
      return;
    }

    if (Exit.isFailure(exit)) {
      if (manualTokenRef.current === token) manualTokenRef.current = null;
      const currentOwner = registry.get(meshPairingWindowOwnerAtom);
      if (currentOwner?.owner === "manual" && currentOwner.token === token) {
        // Restore prior live QR ownership so leaving Pair still closes its window; if the QR
        // unmounted while promotion failed, close the orphaned window cleanly right away.
        if (prevOwner?.owner === "qr") {
          if (isLiveQrToken(prevOwner.token)) {
            registry.set(meshPairingWindowOwnerAtom, prevOwner);
          } else {
            registry.set(meshPairingWindowOwnerAtom, null);
            void closeMeshPairingWindow(latestUntilRef.current);
          }
        } else {
          registry.set(meshPairingWindowOwnerAtom, null);
        }
      }
      if (mountedRef.current) {
        const m = await getMessages();
        setError(
          thrownErrorMessage(Cause.squash(exit.cause), m) ??
            m(msg("Could not open the local pairing window.")),
        );
      }
      return;
    }

    const windowUntil = exit.value.lan?.pairingWindowUntilMs ?? null;
    openedUntilRef.current = windowUntil;

    const afterOwner = registry.get(meshPairingWindowOwnerAtom);
    const stillValid =
      mountedRef.current &&
      enabledRef.current &&
      manualTokenRef.current === token &&
      afterOwner?.owner === "manual" &&
      afterOwner.token === token;
    if (!stillValid) {
      if (manualTokenRef.current === token) manualTokenRef.current = null;
      ensurePairingWindowClosedForToken(
        registry,
        "manual",
        token,
        windowUntil ?? latestUntilRef.current,
      );
    }
  };

  const close = async () => {
    manualTokenRef.current = null;
    registry.set(meshPairingWindowOwnerAtom, null);
    setBusy(true);
    setError(null);
    const untilToClose = openedUntilRef.current ?? latestUntilRef.current;
    openedUntilRef.current = null;
    const exit = await closeMeshPairingWindow(untilToClose);
    if (mountedRef.current) {
      setBusy(false);
      if (Exit.isFailure(exit)) {
        const m = await getMessages();
        setError(
          thrownErrorMessage(Cause.squash(exit.cause), m) ??
            m(msg("Could not close the local pairing window.")),
        );
      }
    }
  };

  return { busy, error, open, close };
}

/**
 * Shared QR pairing hint lifecycle: when a LAN pairing window is already open in the future
 * (manual or external/CLI), borrows it without overwriting ownership and expires if that window
 * closes; otherwise opens and owns a QR-scoped LAN window through the serialized queue and closes
 * it on hide/expiry/unmount (idempotent per token, even if unmounted mid-open).
 */
function useQrPairingHint({
  instanceId,
  ipc9,
  lanOnline,
  pairingWindowUntilMs,
  autoShow,
}: {
  readonly instanceId: string;
  readonly ipc9: boolean;
  readonly lanOnline: boolean;
  readonly pairingWindowUntilMs: number | null;
  readonly autoShow: boolean;
}) {
  const registry = useContext(RegistryContext);
  const [shown, setShown] = useState<ShownHint | null>(null);
  const [opening, setOpening] = useState(false);
  const [expired, setExpired] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [sawWindowOpenForHint, setSawWindowOpenForHint] = useState(false);
  const activeTokenRef = useRef<number | null>(null);
  const mountedRef = useRef(true);
  const latestWindowUntilRef = useRef<number | null>(pairingWindowUntilMs);
  const openedUntilRef = useRef<number | null>(null);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- keep latest pushed pairingWindowUntilMs readable after async awaits
  useEffect(() => {
    latestWindowUntilRef.current = pairingWindowUntilMs;
  }, [pairingWindowUntilMs]);

  if (
    shown !== null &&
    pairingWindowUntilMs !== null &&
    !sawWindowOpenForHint &&
    (shown.expectedWindowUntilMs === null || pairingWindowUntilMs === shown.expectedWindowUntilMs)
  ) {
    setSawWindowOpenForHint(true);
  }

  // Permanently latch QR expiry if the LAN window it depended on transitions to closed so
  // reopening another window later never resurrects the old expired QR.
  const lanWindowClosed =
    shown !== null &&
    shown.lanWindowDependent &&
    ipc9 &&
    lanOnline &&
    !opening &&
    pairingWindowUntilMs === null &&
    (shown.borrowed || sawWindowOpenForHint);
  if (lanWindowClosed && !expired) {
    setExpired(true);
  }
  const isExpired = expired || lanWindowClosed;

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- drop QR ownership immediately once expiry latches so a later CLI window is not attributed to this expired QR
  useEffect(() => {
    if (!isExpired) return;
    const token = activeTokenRef.current;
    if (token === null) return;
    activeTokenRef.current = null;
    unregisterLiveQrToken(token);
    const owner = registry.get(meshPairingWindowOwnerAtom);
    if (owner?.owner === "qr" && owner.token === token) {
      registry.set(meshPairingWindowOwnerAtom, null);
    }
    openedUntilRef.current = null;
  }, [isExpired, registry]);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- track mount lifetime and release QR-owned LAN window on unmount or pagehide
  useEffect(() => {
    mountedRef.current = true;
    const onPageHide = () => {
      const token = activeTokenRef.current;
      activeTokenRef.current = null;
      if (token !== null) unregisterLiveQrToken(token);
      releaseMeshPairingWindow(
        registry,
        "qr",
        token,
        true,
        openedUntilRef.current ?? latestWindowUntilRef.current,
      );
      openedUntilRef.current = null;
    };
    window.addEventListener("pagehide", onPageHide);
    return () => {
      mountedRef.current = false;
      window.removeEventListener("pagehide", onPageHide);
      const token = activeTokenRef.current;
      activeTokenRef.current = null;
      if (token !== null) unregisterLiveQrToken(token);
      releaseMeshPairingWindow(
        registry,
        "qr",
        token,
        false,
        openedUntilRef.current ?? latestWindowUntilRef.current,
      );
      openedUntilRef.current = null;
    };
  }, [registry]);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- single timer to QR expiry while visible
  useEffect(() => {
    if (shown === null || isExpired) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const follow = () => {
      clearTimeout(timer);
      timer = undefined;
      if (document.visibilityState !== "visible") return;
      const left = shown.expiresMs - Date.now();
      if (left <= 0) {
        setExpired(true);
        const token = activeTokenRef.current;
        activeTokenRef.current = null;
        if (token !== null) unregisterLiveQrToken(token);
        releaseMeshPairingWindow(
          registry,
          "qr",
          token,
          false,
          openedUntilRef.current ?? latestWindowUntilRef.current,
        );
        openedUntilRef.current = null;
      } else {
        timer = setTimeout(follow, Math.min(left, 2 ** 31 - 1));
      }
    };
    follow();
    document.addEventListener("visibilitychange", follow);
    return () => {
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", follow);
    };
  }, [shown, isExpired, registry]);

  const show = async () => {
    // Clear the previous hint before clearing expired so its old deadline can never re-fire the
    // expiry timer or reappear if opening a replacement window is deferred or fails.
    setShown(null);
    setExpired(false);
    setError(null);
    setSawWindowOpenForHint(false);
    if (ipc9 && lanOnline) {
      setOpening(true);
      const waitedForClose = await awaitPairingWindowClose();
      if (!mountedRef.current) return;

      const now = Date.now();
      const existingUntil = latestWindowUntilRef.current;
      const currentOwner = registry.get(meshPairingWindowOwnerAtom);
      const canBorrow =
        !waitedForClose &&
        existingUntil !== null &&
        existingUntil > now &&
        !isRecentlyClosedPairingWindow(existingUntil) &&
        currentOwner?.owner !== "qr";

      if (canBorrow) {
        // Borrow manual or external/CLI window without overwriting ownership or calling open.
        if (activeTokenRef.current !== null) unregisterLiveQrToken(activeTokenRef.current);
        activeTokenRef.current = null;
        openedUntilRef.current = null;
        setOpening(false);
        const lifetimeMs = Math.min(existingUntil - now, MESH_PAIRING_HINT_LIFETIME_MS);
        const hint = encodeMeshPairingHint(instanceId, now, lifetimeMs);
        if (hint === null) return;
        setShown({
          payload: hint.text,
          expiresMs: hint.expiresMs,
          ownerToken: null,
          borrowed: true,
          lanWindowDependent: true,
          expectedWindowUntilMs: existingUntil,
        });
        return;
      }

      if (activeTokenRef.current !== null) unregisterLiveQrToken(activeTokenRef.current);
      const token = nextPairingWindowToken();
      activeTokenRef.current = token;
      registerLiveQrToken(token);
      registry.set(meshPairingWindowOwnerAtom, { owner: "qr", token });

      const exit = await serializePairingWindowOp(async () => {
        if (!mountedRef.current || activeTokenRef.current !== token) {
          return null;
        }
        const ownerBefore = registry.get(meshPairingWindowOwnerAtom);
        if (ownerBefore?.owner !== "qr" || ownerBefore.token !== token) {
          return null;
        }
        noteOpenedPairingWindow();
        return Effect.runPromiseExit(MeshApi.run({ _tag: "openPairingWindow" }));
      });

      if (exit === null) {
        unregisterLiveQrToken(token);
        const currentOwnerAfter = registry.get(meshPairingWindowOwnerAtom);
        if (currentOwnerAfter?.owner === "qr" && currentOwnerAfter.token === token) {
          registry.set(meshPairingWindowOwnerAtom, null);
        }
        if (mountedRef.current && activeTokenRef.current === token) {
          activeTokenRef.current = null;
          setOpening(false);
        }
        return;
      }

      if (Exit.isFailure(exit)) {
        unregisterLiveQrToken(token);
        const isCurrent = mountedRef.current && activeTokenRef.current === token;
        if (activeTokenRef.current === token) activeTokenRef.current = null;
        const currentOwnerAfter = registry.get(meshPairingWindowOwnerAtom);
        if (currentOwnerAfter?.owner === "qr" && currentOwnerAfter.token === token) {
          registry.set(meshPairingWindowOwnerAtom, null);
        }
        if (isCurrent) {
          setOpening(false);
          const m = await getMessages();
          setError(
            thrownErrorMessage(Cause.squash(exit.cause), m) ??
              m(msg("Could not open the local pairing window.")),
          );
        }
        return;
      }

      const windowUntil = exit.value.lan?.pairingWindowUntilMs ?? null;
      const afterOwner = registry.get(meshPairingWindowOwnerAtom);
      const stillOwnedByQr =
        mountedRef.current &&
        activeTokenRef.current === token &&
        afterOwner?.owner === "qr" &&
        afterOwner.token === token;
      if (!stillOwnedByQr) {
        unregisterLiveQrToken(token);
        const wasCurrent = mountedRef.current && activeTokenRef.current === token;
        if (activeTokenRef.current === token) activeTokenRef.current = null;
        ensurePairingWindowClosedForToken(
          registry,
          "qr",
          token,
          windowUntil ?? latestWindowUntilRef.current,
        );
        if (wasCurrent) setOpening(false);
        return;
      }

      openedUntilRef.current = windowUntil;
      setOpening(false);
      const afterNow = Date.now();
      const lifetimeMs =
        windowUntil !== null && windowUntil > afterNow
          ? Math.min(windowUntil - afterNow, MESH_PAIRING_HINT_LIFETIME_MS)
          : MESH_PAIRING_HINT_LIFETIME_MS;
      const hint = encodeMeshPairingHint(instanceId, afterNow, lifetimeMs);
      if (hint === null) {
        activeTokenRef.current = null;
        unregisterLiveQrToken(token);
        releaseMeshPairingWindow(registry, "qr", token, false, windowUntil);
        openedUntilRef.current = null;
        return;
      }
      setShown({
        payload: hint.text,
        expiresMs: hint.expiresMs,
        ownerToken: token,
        borrowed: false,
        lanWindowDependent: true,
        expectedWindowUntilMs: windowUntil,
      });
      return;
    }

    const hint = encodeMeshPairingHint(instanceId, Date.now());
    if (hint === null) return;
    setShown({
      payload: hint.text,
      expiresMs: hint.expiresMs,
      ownerToken: null,
      borrowed: false,
      lanWindowDependent: false,
      expectedWindowUntilMs: null,
    });
  };

  const hide = () => {
    const token = activeTokenRef.current;
    activeTokenRef.current = null;
    if (token !== null) unregisterLiveQrToken(token);
    releaseMeshPairingWindow(
      registry,
      "qr",
      token,
      false,
      openedUntilRef.current ?? latestWindowUntilRef.current,
    );
    openedUntilRef.current = null;
    setShown(null);
    setExpired(false);
    setError(null);
  };

  const showRef = useRef(show);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- keep latest show callback readable from the mount-only autoShow effect
  useEffect(() => {
    showRef.current = show;
  });

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- auto-generate the QR code once when entering the dedicated Pair view
  useEffect(() => {
    if (!autoShow) return;
    void showRef.current();
  }, [autoShow]);

  return { shown, opening, expired: isExpired, error, show, hide };
}

/**
 * Dedicated Pair screen panel for Settings → Noli Mesh → Pair (zero accordions).
 * Uses section-level `manualWindow` ownership so leaving this view keeps a manual LAN pairing
 * window open while closing a QR-owned window cleanly on unmount.
 */
export function MeshPairingPanel({
  instanceId,
  ipc9 = false,
  lanOnline = false,
  pairingWindowUntilMs = null,
  manualWindow,
}: {
  readonly instanceId: string;
  readonly ipc9?: boolean;
  readonly lanOnline?: boolean;
  readonly pairingWindowUntilMs?: number | null;
  readonly manualWindow: ManualLanPairingWindowController;
}) {
  const gt = useGT();
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const windowOwner = useAtomValue(meshPairingWindowOwnerAtom);
  const windowExpired = useDeadlinePassed(pairingWindowUntilMs);
  const qr = useQrPairingHint({
    instanceId,
    ipc9,
    lanOnline,
    pairingWindowUntilMs,
    autoShow: true,
  });

  const visible = qr.shown !== null && !qr.expired;
  const qrTime =
    qr.shown === null
      ? ""
      : formatShortTimestamp(new Date(qr.shown.expiresMs).toISOString(), timestampFormat);
  const hasFutureWindow = ipc9 && lanOnline && pairingWindowUntilMs !== null && !windowExpired;
  const isManualOrExternalWindow = hasFutureWindow && windowOwner?.owner !== "qr";
  const windowTime =
    hasFutureWindow && pairingWindowUntilMs !== null
      ? formatShortTimestamp(new Date(pairingWindowUntilMs).toISOString(), timestampFormat)
      : null;
  const activeError = qr.error ?? manualWindow.error;

  return (
    <div className="space-y-6">
      {activeError ? (
        <p role="alert" className="px-3 pt-3 text-xs text-destructive sm:px-4">
          {activeError}
        </p>
      ) : null}

      <div className="flex flex-col gap-5 px-3 py-4 sm:flex-row sm:items-center sm:px-4">
        <div className="flex shrink-0 items-center justify-center rounded-xl border border-border bg-white p-2.5">
          {visible && qr.shown !== null ? (
            <QRCodeSvg
              value={qr.shown.payload}
              size={168}
              level="M"
              marginSize={2}
              title={gt`Pairing code for Noli Mobile`}
            />
          ) : (
            <div className="flex size-42 items-center justify-center text-center text-xs text-muted-foreground">
              {qr.opening ? gt`Preparing code…` : gt`Code expired`}
            </div>
          )}
        </div>
        <div className="min-w-0 flex-1 space-y-2.5">
          <h3 className="text-sm font-medium text-foreground">{gt`Scan with Noli Mobile`}</h3>
          <p className="max-w-lg text-xs leading-relaxed text-muted-foreground">
            {qr.expired
              ? gt`That code expired. Show a new one to pair a phone.`
              : qr.shown?.borrowed && windowTime !== null
                ? gt`Using your open local pairing window until ${{ time: windowTime }}. Leaving this view keeps that window open.`
                : gt`Compare the emoji on both screens before you approve the phone here.`}
          </p>
          {visible ? (
            <p className="font-chrome text-xs text-muted-foreground">
              {gt`Valid until ${{ time: qrTime }}.`}
            </p>
          ) : null}
          {!visible ? (
            <Button
              size="sm"
              variant="outline"
              disabled={qr.opening}
              onClick={() => void qr.show()}
            >
              {qr.expired ? <T>Show a new code</T> : <T>Show code</T>}
            </Button>
          ) : null}
        </div>
      </div>

      {ipc9 && lanOnline ? (
        <div className="flex flex-wrap items-center justify-between gap-4 border-t border-border/60 px-3 py-3 sm:px-4">
          <div className="min-w-0 flex-1 space-y-1">
            <h3 className="text-sm font-medium text-foreground">
              {gt`Pair another computer on this local network`}
            </h3>
            <p className="text-xs text-muted-foreground">
              {isManualOrExternalWindow && windowTime !== null
                ? gt`Pairing window open until ${{ time: windowTime }}. Stays open if you return to Noli Mesh.`
                : gt`Temporarily allow another computer on this local network to find and request pairing with this machine.`}
            </p>
          </div>
          {isManualOrExternalWindow ? (
            <Button
              size="sm"
              variant="outline"
              disabled={manualWindow.busy}
              onClick={() => void manualWindow.close()}
            >
              {gt`Close pairing window`}
            </Button>
          ) : (
            <Button
              size="sm"
              variant="outline"
              disabled={manualWindow.busy || qr.opening}
              onClick={() => void manualWindow.open()}
            >
              {gt`Let another machine pair`}
            </Button>
          )}
        </div>
      ) : null}
    </div>
  );
}

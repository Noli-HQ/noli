import { RegistryContext } from "@effect/atom-react";
import { encodeMeshPairingHint, MESH_PAIRING_HINT_LIFETIME_MS } from "@noli/contracts/mesh";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { T, useGT } from "gt-react";
import { type ComponentType, useContext, useEffect, useRef, useState } from "react";

import { Button } from "~/components/ui/button";
import { QRCodeSvg } from "~/components/ui/qr-code";
import { useClientSettings } from "~/hooks/useSettings";
import { formatShortTimestamp } from "~/timestampFormat";
import * as MeshApi from "./api";
import type { MeshRowProps } from "./MeshPairingRows";
import {
  meshPairingWindowOwnerAtom,
  nextPairingWindowToken,
  releaseMeshPairingWindow,
} from "./state";

interface ShownHint {
  readonly payload: string;
  readonly expiresMs: number;
  readonly ownerToken: number | null;
}

/**
 * "Pair a phone": the QR pairing hint for Noli Mobile, shown on request and gone at its expiry. It
 * only names this machine; the phone still compares the emoji, and this machine still approves.
 * On IPC 9 with LAN online, showing the code opens the timed LAN pairing window and hiding or
 * leaving closes it if this view still owns the window.
 */
export function MeshPairingHintRow({
  instanceId,
  ipc9 = false,
  lanOnline = false,
  pairingWindowUntilMs = null,
  row: Row,
}: {
  readonly instanceId: string;
  readonly ipc9?: boolean;
  readonly lanOnline?: boolean;
  readonly pairingWindowUntilMs?: number | null;
  readonly row: ComponentType<MeshRowProps>;
}) {
  const gt = useGT();
  const registry = useContext(RegistryContext);
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const [shown, setShown] = useState<ShownHint | null>(null);
  const [opening, setOpening] = useState(false);
  const [expired, setExpired] = useState(false);
  const activeTokenRef = useRef<number | null>(null);
  const manualTokenRef = useRef<number | null>(null);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- one timer to the code's expiry while the page is visible, plus pagehide/unmount cleanup for the helper's timed LAN pairing window
  useEffect(() => {
    if (shown === null || expired) return;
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
        releaseMeshPairingWindow(registry, "qr", token);
      } else {
        // Clamped to setTimeout's limit, which a far-backward clock would overflow.
        timer = setTimeout(follow, Math.min(left, 2 ** 31 - 1));
      }
    };
    const onPageHide = () => {
      const token = activeTokenRef.current;
      activeTokenRef.current = null;
      releaseMeshPairingWindow(registry, "qr", token, true);
      const manualToken = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(registry, "manual", manualToken, true);
    };
    follow();
    document.addEventListener("visibilitychange", follow);
    window.addEventListener("pagehide", onPageHide);
    return () => {
      clearTimeout(timer);
      document.removeEventListener("visibilitychange", follow);
      window.removeEventListener("pagehide", onPageHide);
    };
  }, [shown, expired, registry]);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- close a manual LAN pairing window on pagehide or unmount while holding ownership
  useEffect(() => {
    const onPageHide = () => {
      const manualToken = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(registry, "manual", manualToken, true);
    };
    window.addEventListener("pagehide", onPageHide);
    return () => {
      window.removeEventListener("pagehide", onPageHide);
      const token = activeTokenRef.current;
      activeTokenRef.current = null;
      releaseMeshPairingWindow(registry, "qr", token);
      const manualToken = manualTokenRef.current;
      manualTokenRef.current = null;
      releaseMeshPairingWindow(registry, "manual", manualToken);
    };
  }, [registry]);

  const show = async () => {
    setExpired(false);
    if (ipc9 && lanOnline) {
      const token = nextPairingWindowToken();
      activeTokenRef.current = token;
      registry.set(meshPairingWindowOwnerAtom, { owner: "qr", token });
      setOpening(true);
      const exit = await Effect.runPromiseExit(MeshApi.run({ _tag: "openPairingWindow" }));
      setOpening(false);
      // Dismissed, unmounted, or taken over by a manual pairing window while the open call was in flight.
      const currentOwner = registry.get(meshPairingWindowOwnerAtom);
      if (activeTokenRef.current !== token || currentOwner?.token !== token) {
        if (currentOwner === null || currentOwner.token === token) {
          registry.set(meshPairingWindowOwnerAtom, null);
          void Effect.runPromiseExit(MeshApi.run({ _tag: "closePairingWindow" }));
        }
        return;
      }
      const now = Date.now();
      const windowUntil =
        Exit.isSuccess(exit) && exit.value.lan?.pairingWindowUntilMs
          ? exit.value.lan.pairingWindowUntilMs
          : null;
      const lifetimeMs =
        windowUntil !== null && windowUntil > now
          ? Math.min(windowUntil - now, MESH_PAIRING_HINT_LIFETIME_MS)
          : MESH_PAIRING_HINT_LIFETIME_MS;
      const hint = encodeMeshPairingHint(instanceId, now, lifetimeMs);
      if (hint === null) {
        activeTokenRef.current = null;
        releaseMeshPairingWindow(registry, "qr", token);
        return;
      }
      setShown({ payload: hint.text, expiresMs: hint.expiresMs, ownerToken: token });
      return;
    }
    const hint = encodeMeshPairingHint(instanceId, Date.now());
    if (hint === null) return;
    setShown({ payload: hint.text, expiresMs: hint.expiresMs, ownerToken: null });
  };

  const hide = () => {
    const token = activeTokenRef.current;
    activeTokenRef.current = null;
    releaseMeshPairingWindow(registry, "qr", token);
    setShown(null);
    setExpired(false);
  };
  const openManualPairingWindow = async () => {
    const token = nextPairingWindowToken();
    manualTokenRef.current = token;
    registry.set(meshPairingWindowOwnerAtom, { owner: "manual", token });
    setOpening(true);
    await Effect.runPromiseExit(MeshApi.run({ _tag: "openPairingWindow" }));
    setOpening(false);
    // Unmounted, closed, or taken over by a QR pairing window while the open call was in flight.
    const currentOwner = registry.get(meshPairingWindowOwnerAtom);
    if (manualTokenRef.current !== token || currentOwner?.token !== token) {
      if (currentOwner === null || currentOwner.token === token) {
        registry.set(meshPairingWindowOwnerAtom, null);
        void Effect.runPromiseExit(MeshApi.run({ _tag: "closePairingWindow" }));
      }
    }
  };

  const closeManualPairingWindow = async () => {
    manualTokenRef.current = null;
    registry.set(meshPairingWindowOwnerAtom, null);
    setOpening(true);
    await Effect.runPromiseExit(MeshApi.run({ _tag: "closePairingWindow" }));
    setOpening(false);
  };

  const visible = shown !== null && !expired;
  const time =
    shown === null
      ? ""
      : formatShortTimestamp(new Date(shown.expiresMs).toISOString(), timestampFormat);
  const manualWindowUntil =
    !visible && ipc9 && lanOnline && pairingWindowUntilMs !== null
      ? formatShortTimestamp(new Date(pairingWindowUntilMs).toISOString(), timestampFormat)
      : null;

  return (
    <Row
      title={gt`Pair a phone`}
      description={
        expired
          ? gt`That code expired. Show a new one to pair a phone.`
          : manualWindowUntil !== null
            ? gt`Pairing window open until ${{ time: manualWindowUntil }}.`
            : gt`Show a code for Noli Mobile to scan when it pairs a machine. It only names this machine: compare the emoji on both screens before you approve the phone here.`
      }
      control={
        <div className="flex flex-wrap justify-end gap-2">
          {ipc9 && lanOnline && !visible ? (
            manualWindowUntil !== null ? (
              <Button
                size="sm"
                variant="outline"
                disabled={opening}
                onClick={() => void closeManualPairingWindow()}
              >
                {gt`Close pairing window`}
              </Button>
            ) : (
              <Button
                size="sm"
                variant="outline"
                disabled={opening}
                onClick={() => void openManualPairingWindow()}
              >
                {gt`Let another machine pair`}
              </Button>
            )
          ) : null}
          {visible ? (
            <Button size="sm" variant="outline" onClick={hide}>
              <T>Hide code</T>
            </Button>
          ) : (
            <Button size="sm" variant="outline" disabled={opening} onClick={() => void show()}>
              {expired ? <T>Show a new code</T> : <T>Show code</T>}
            </Button>
          )}
        </div>
      }
    >
      {visible ? (
        <div className="mt-3 flex flex-col items-start gap-2 pb-2">
          <QRCodeSvg
            value={shown.payload}
            size={192}
            level="M"
            marginSize={4}
            title={gt`Pairing code for Noli Mobile`}
          />
          <p className="text-muted-foreground text-xs">{gt`Valid until ${{ time }}.`}</p>
        </div>
      ) : null}
    </Row>
  );
}

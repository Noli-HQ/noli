import { RegistryContext } from "@effect/atom-react";
import { AuthAccessWriteScope } from "@noli/contracts/auth";
import type { MeshCommand, MeshStatus } from "@noli/contracts/mesh";
import { isSafeMeshAuthUrl } from "@noli/shared/meshControlUrl";
import { T, useGT } from "gt-react";
import { MonitorIcon, NetworkIcon, WifiIcon } from "lucide-react";
import { useContext, useEffect, useRef } from "react";

import { FleetPeerSync } from "../components/settings/FleetSync";
import { TailscaleMark } from "./SetupArtwork";
import { Button, InlineButton } from "../components/ui/button";
import { useClientSettings } from "../hooks/useSettings";
import { ensureLocalApi } from "../localApi";
import {
  MeshPairingRequests,
  MeshPeerRows,
  type MeshRowProps,
  useDescribeMeshState,
  useMeshCommand,
} from "../mesh/MeshPairingRows";
import {
  MeshControllerDeviceIcon,
  MeshControllerPresenceText,
  MeshServerMachineIcon,
  MeshServerPresenceText,
} from "../mesh/MeshPresenceText";
import { useMeshPresence, useMeshServerEnvironments } from "../mesh/presence";
import { meshControllerPresence } from "../mesh/presence.logic";
import {
  meshPairingWindowOwnerAtom,
  nextPairingWindowToken,
  releaseMeshPairingWindow,
} from "../mesh/state";
import { usePrimaryEnvironmentId } from "../state/environments";
import { useEnvironmentScope } from "../state/session";
import { formatShortTimestamp } from "../timestampFormat";
import { FirstRunBand, FirstRunNote, FirstRunRow } from "./FirstRunLayout";
import type { MeshStepPhase } from "./firstRunSteps.logic";

function MeshRow({ title, description, control, children }: MeshRowProps) {
  return (
    <FirstRunRow
      icon={<MonitorIcon className="size-4" />}
      title={title}
      detail={description}
      trailing={control}
    >
      {children}
    </FirstRunRow>
  );
}

/**
 * This machine on Noli Mesh: turn it on over LAN or Tailscale, then find and pair the other
 * machines, sharing accounts and sign-ins with the ones that sync. Skippable; Settings →
 * Environments does the same later.
 */
export function MeshStep({
  status,
  phase,
  skipped,
  onSkippedChange,
}: {
  readonly status: MeshStatus;
  readonly phase: MeshStepPhase;
  readonly skipped: boolean;
  readonly onSkippedChange: (skipped: boolean) => void;
}) {
  const gt = useGT();
  const registry = useContext(RegistryContext);
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const canManage = useEnvironmentScope(usePrimaryEnvironmentId(), AuthAccessWriteScope);
  const { pending, failure, run } = useMeshCommand();
  const describeState = useDescribeMeshState();
  const presence = useMeshPresence();
  const serverEnvironments = useMeshServerEnvironments();
  const pairingTokenRef = useRef<number | null>(null);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- close a manual LAN pairing window opened in first-run on pagehide or unmount
  useEffect(() => {
    const onPageHide = () => {
      const token = pairingTokenRef.current;
      pairingTokenRef.current = null;
      releaseMeshPairingWindow(registry, "manual", token, true);
    };
    window.addEventListener("pagehide", onPageHide);
    return () => {
      window.removeEventListener("pagehide", onPageHide);
      const token = pairingTokenRef.current;
      pairingTokenRef.current = null;
      releaseMeshPairingWindow(registry, "manual", token, false);
    };
  }, [registry]);

  const action = (label: string, command: MeshCommand, destructive = false) => (
    <Button
      size="xs"
      variant={destructive ? "destructive-outline" : "outline"}
      disabled={pending || !canManage}
      onClick={() => void run(command)}
    >
      {label}
    </Button>
  );

  if (skipped) {
    return (
      <FirstRunBand title={gt`Machines`}>
        <FirstRunRow
          icon={<NetworkIcon className="size-4" />}
          title={gt`Only this machine for now`}
          detail={gt`Pair your other machines any time in Settings → Environments.`}
          trailing={
            <InlineButton tone="muted" onClick={() => onSkippedChange(false)}>
              <T>Set up Noli Mesh</T>
            </InlineButton>
          }
        />
      </FirstRunBand>
    );
  }

  const isIpc9 = (status.ipcVersion ?? 8) >= 9;
  const controlUrl = status.tailscale?.controlUrl ?? "";
  const rawAuthUrl = isIpc9 ? (status.tailscale?.authUrl ?? status.authUrl) : status.authUrl;
  const safeAuthUrl =
    rawAuthUrl !== null && isSafeMeshAuthUrl(rawAuthUrl, controlUrl) ? rawAuthUrl : null;
  const turnOff =
    status.enabled && phase !== "online" && canManage ? (
      <Button
        size="xs"
        variant="ghost"
        disabled={pending}
        onClick={() => void run({ _tag: "disconnect" }, () => onSkippedChange(true))}
      >
        {gt`Only this machine for now`}
      </Button>
    ) : null;
  const fleetControllers = status.controllers.filter(
    (controller) => controller.role === "control_fleet_sync",
  );
  const untrustedNetworks = isIpc9
    ? (status.lan?.currentNetworks ?? []).filter((network) => !network.trusted)
    : [];
  const lanOnline = isIpc9 && status.lan?.state === "online";
  const pairingOpenUntil =
    isIpc9 &&
    status.lan?.pairingWindowUntilMs !== null &&
    status.lan?.pairingWindowUntilMs !== undefined
      ? formatShortTimestamp(
          new Date(status.lan.pairingWindowUntilMs).toISOString(),
          timestampFormat,
        )
      : null;
  const needsTailscaleSignIn =
    isIpc9 &&
    (status.tailscale?.state === "disabled" ||
      status.tailscale?.state === "needs_login" ||
      status.tailscale?.state === "error");

  if (phase === "off" || phase === "needsLogin") {
    return (
      <div className="flex flex-col items-center gap-3">
        <div className="flex flex-wrap items-center justify-center gap-2">
          <Button
            disabled={!canManage || pending || (phase === "needsLogin" && !safeAuthUrl)}
            onClick={() => {
              if (phase === "off") {
                void run({ _tag: isIpc9 ? "signInTailscale" : "connect" });
              } else if (safeAuthUrl) {
                void ensureLocalApi().shell.openExternal(safeAuthUrl);
              }
            }}
          >
            <TailscaleMark />
            {phase === "off"
              ? isIpc9
                ? gt`Sign in with Tailscale`
                : gt`Turn on Noli Mesh`
              : gt`Sign in with Tailscale`}
          </Button>
          {isIpc9 && !status.lan?.enabled ? (
            <Button
              variant="outline"
              disabled={!canManage || pending}
              onClick={() =>
                void run({ _tag: "setLanEnabled", enabled: true, trustCurrentNetwork: true })
              }
            >
              <WifiIcon className="size-4" aria-hidden />
              {gt`Turn on local network`}
            </Button>
          ) : null}
        </div>
        <p className="text-center text-xs text-muted-foreground">
          {!canManage
            ? gt`This connection cannot change Noli Mesh.`
            : phase === "needsLogin" && !safeAuthUrl
              ? gt`Waiting for the Tailscale sign-in link…`
              : gt`You can set this up later in Settings.`}
        </p>
        {turnOff}
        {failure ? <p role="alert">{failure}</p> : null}
      </div>
    );
  }

  const discoverCommand: MeshCommand =
    isIpc9 && status.tailscale?.state !== "online" && lanOnline
      ? { _tag: "discoverLan" }
      : { _tag: "discover" };

  return (
    <FirstRunBand title={gt`Machines`}>
      <FirstRunRow
        icon={<NetworkIcon className="size-4" />}
        title={gt`This machine on Noli Mesh`}
        detail={describeState(status)}
        trailing={
          <div className="flex flex-wrap justify-end gap-2">
            {needsTailscaleSignIn ? (
              status.tailscale?.state === "needs_login" && safeAuthUrl !== null ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={!canManage || pending}
                  onClick={() => void ensureLocalApi().shell.openExternal(safeAuthUrl)}
                >
                  {gt`Sign in`}
                </Button>
              ) : (
                action(gt`Sign in with Tailscale`, { _tag: "signInTailscale" })
              )
            ) : null}
            {phase === "online" ? action(gt`Find machines`, discoverCommand) : null}
            {status.enabled ? turnOff : action(gt`Turn on`, { _tag: "connect" })}
          </div>
        }
      />
      {untrustedNetworks.map((network) => (
        <FirstRunRow
          key={network.id}
          icon={<WifiIcon className="size-4" />}
          title={
            <span dir="ltr" className="font-chrome">
              {network.subnet}
            </span>
          }
          detail={
            network.winCategory === "public" ? (
              <span className="text-(--instrument-warn)">
                {gt`Windows marks this network Public. Switch it to Private in Windows Settings before trusting it.`}
              </span>
            ) : network.virtualRouter ? (
              <span className="text-(--instrument-warn)">
                {gt`Shared router address detected. Trust only networks you control.`}
              </span>
            ) : (
              gt`Paused on this network`
            )
          }
          trailing={
            network.winCategory === "public"
              ? null
              : action(gt`Allow on this network`, {
                  _tag: "trustNetwork",
                  networkId: network.id,
                  label: network.subnet,
                })
          }
        />
      ))}
      {lanOnline && canManage ? (
        <FirstRunRow
          icon={<WifiIcon className="size-4" />}
          title={gt`Pair over local network`}
          detail={
            pairingOpenUntil !== null
              ? gt`Pairing window open until ${{ time: pairingOpenUntil }}.`
              : gt`Opens for 5 minutes so another machine on this network can find this one.`
          }
          trailing={
            pairingOpenUntil !== null ? (
              <Button
                size="xs"
                variant="outline"
                disabled={pending}
                onClick={() => {
                  pairingTokenRef.current = null;
                  registry.set(meshPairingWindowOwnerAtom, null);
                  void run({ _tag: "closePairingWindow" });
                }}
              >
                {gt`Close pairing window`}
              </Button>
            ) : (
              <Button
                size="xs"
                variant="outline"
                disabled={pending}
                onClick={() => {
                  const token = nextPairingWindowToken();
                  pairingTokenRef.current = token;
                  registry.set(meshPairingWindowOwnerAtom, { owner: "manual", token });
                  void run({ _tag: "openPairingWindow" }, () => {
                    const currentOwner = registry.get(meshPairingWindowOwnerAtom);
                    if (pairingTokenRef.current !== token || currentOwner?.token !== token) {
                      if (currentOwner === null || currentOwner.token === token) {
                        registry.set(meshPairingWindowOwnerAtom, null);
                        void run({ _tag: "closePairingWindow" });
                      }
                    }
                  });
                }}
              >
                {gt`Let another machine pair`}
              </Button>
            )
          }
        />
      ) : null}
      {failure ? (
        <p role="alert" className="pl-8 text-xs text-destructive">
          {failure}
        </p>
      ) : null}
      <MeshPairingRequests
        status={status}
        action={action}
        canReview={canManage}
        buttonSize="xs"
        row={MeshRow}
      />
      {status.servers.map((server) => {
        const environment = serverEnvironments.get(server.instanceId);
        return (
          <FirstRunRow
            key={server.instanceId}
            icon={<MeshServerMachineIcon environment={environment} />}
            title={server.name}
            detail={
              <MeshServerPresenceText
                status={status}
                presence={presence}
                instanceId={server.instanceId}
                environment={environment}
              />
            }
          >
            <FleetPeerSync transport={`server.${server.instanceId}`} />
          </FirstRunRow>
        );
      })}
      {/* A machine paired both ways is shown once, under the machine this one uses. */}
      {fleetControllers
        .filter(
          (controller) =>
            !status.servers.some((server) => server.instanceId === controller.controllerId),
        )
        .map((controller) => {
          const device = meshControllerPresence(status, presence, controller.controllerId);
          return (
            <FirstRunRow
              key={controller.controllerId}
              icon={<MeshControllerDeviceIcon device={device} />}
              title={controller.name}
              detail={gt`Full control. It can use this machine and sync with it.`}
            >
              <MeshControllerPresenceText device={device} />
              <FleetPeerSync transport={`controller.${controller.controllerId}`} />
            </FirstRunRow>
          );
        })}
      <MeshPeerRows status={status} action={action} row={MeshRow} />
      {canManage ? null : (
        <FirstRunNote>{gt`This connection cannot change Noli Mesh.`}</FirstRunNote>
      )}
    </FirstRunBand>
  );
}

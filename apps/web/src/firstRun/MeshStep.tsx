import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { fleetMachineTransports, type FleetView } from "@noli/contracts/fleet";
import type { MeshCommand, MeshStatus } from "@noli/contracts/mesh";
import type { MeshPresence } from "@noli/contracts/meshPresence";
import { T, useGT } from "gt-react";
import { ChevronLeftIcon, ChevronRightIcon, WifiIcon } from "lucide-react";
import { type ReactNode, useEffect, useRef } from "react";

import {
  controlServerHost,
  isMeshIpc9,
  remoteProviderLabel,
  type UnifiedMachineItem,
} from "../components/settings/EnvironmentsModel.logic";
import { MeshIcon } from "../components/MeshIcon";
import { FleetPeerSync } from "../components/settings/FleetSync";
import { MeshMap } from "../components/settings/MeshMap";
import { Button, InlineButton } from "../components/ui/button";
import { useDeadlinePassed } from "../hooks/useDeadline";
import { useClientSettings } from "../hooks/useSettings";
import { KeyChangedAlert, MachineTransportBadge } from "../mesh/MeshMachineSummary";
import { MeshPairingPanel, useManualLanPairingWindow } from "../mesh/MeshPairingHint";
import {
  hasDiscoverableUnpairedPeers,
  hasShownMeshPairings,
  MeshPairingRequests,
  MeshPeerRows,
  type MeshRowProps,
  useMeshCommand,
} from "../mesh/MeshPairingRows";
import {
  MeshControllerPresenceText,
  MeshDeviceIcon,
  MeshServerPresenceText,
} from "../mesh/MeshPresenceText";
import { MeshRemoteAccessPanel } from "../mesh/MeshRemoteAccessPanel";
import { isRecentlyClosedPairingWindow, meshPairingWindowOwnerAtom } from "../mesh/state";
import { textDirection } from "../textDirection";
import { formatShortTimestamp } from "../timestampFormat";
import { FirstRunBand, FirstRunRow } from "./FirstRunLayout";
import type { MeshStepPhase } from "./firstRunSteps.logic";

export type MeshStepView =
  | { readonly kind: "overview" }
  | { readonly kind: "remote" }
  | { readonly kind: "pair" }
  | { readonly kind: "machine"; readonly id: string };

function focusHeading(node: HTMLHeadingElement | null) {
  node?.focus();
}

function OnboardingSubViewHeader({
  viewKey,
  title,
  onBack,
  actions,
}: {
  readonly viewKey: string;
  readonly title: string;
  readonly onBack: () => void;
  readonly actions?: ReactNode;
}) {
  const gt = useGT();
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border/60 pb-3">
      <div className="flex min-w-0 items-center gap-1.5 text-sm">
        <button
          type="button"
          onClick={onBack}
          className="inline-flex shrink-0 items-center gap-1 rounded-sm px-1.5 py-0.5 font-chrome text-xs text-muted-foreground transition-colors hover:bg-muted/60 hover:text-foreground focus-visible:outline-2 focus-visible:outline-dotted focus-visible:outline-(--instrument-focus)"
        >
          <ChevronLeftIcon className="size-3.5" aria-hidden />
          {gt`Noli Mesh`}
        </button>
        <span aria-hidden className="text-muted-foreground/60">
          /
        </span>
        <h1
          key={viewKey}
          tabIndex={-1}
          ref={focusHeading}
          className="truncate text-base font-semibold text-foreground outline-none"
          dir={textDirection(title)}
        >
          {title}
        </h1>
      </div>
      {actions ? <div className="flex shrink-0 items-center gap-2">{actions}</div> : null}
    </div>
  );
}

function OnboardingMeshListRow({ title, description, control, children }: MeshRowProps) {
  return (
    <div className="px-3 py-2.5 sm:px-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="min-w-0 flex-1 space-y-0.5">
          <div className="text-sm font-medium text-foreground">{title}</div>
          {description ? <div className="text-xs text-muted-foreground">{description}</div> : null}
        </div>
        {control ? <div className="shrink-0">{control}</div> : null}
      </div>
      {children ? <div className="mt-2">{children}</div> : null}
    </div>
  );
}

/**
 * First-run Noli Mesh step: unified spatial network map (Local network ↔ Internet ↔
 * Tailscale / Headscale), in-place Remote access and Pair a device drill-ins, and unified
 * 1-row-per-machine roster with Machine detail drill-in for fleet sync controls.
 */
export function MeshStep({
  environmentId,
  status,
  phase,
  skipped,
  view,
  canManage,
  canShowRemote,
  canShowPair,
  meshMachines,
  pairedMachines,
  selectedMachine,
  presence,
  fleetView,
  onViewChange,
  onSkippedChange,
}: {
  readonly environmentId: EnvironmentId;
  readonly status: MeshStatus;
  readonly phase: MeshStepPhase;
  readonly skipped: boolean;
  readonly view: MeshStepView;
  readonly canManage: boolean;
  readonly canShowRemote: boolean;
  readonly canShowPair: boolean;
  readonly meshMachines: ReadonlyArray<UnifiedMachineItem>;
  readonly pairedMachines: ReadonlyArray<UnifiedMachineItem>;
  readonly selectedMachine: UnifiedMachineItem | null;
  readonly presence: MeshPresence | null;
  readonly fleetView: FleetView | null;
  readonly onViewChange: (next: MeshStepView) => void;
  readonly onSkippedChange: (skipped: boolean) => void;
}) {
  const gt = useGT();
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const windowOwner = useAtomValue(meshPairingWindowOwnerAtom);
  const { pending, failure, clearFailure, run } = useMeshCommand();

  const isIpc9 = isMeshIpc9(status);
  const lanOnline = isIpc9 && status.lan?.state === "online";
  const pairingWindowUntilMs = status.lan?.pairingWindowUntilMs ?? null;
  const pairingWindowExpired = useDeadlinePassed(pairingWindowUntilMs);
  const manualWindow = useManualLanPairingWindow(
    status.available && status.state === "online" && isIpc9 && lanOnline && canManage,
    pairingWindowUntilMs,
  );

  const viewKey = view.kind === "machine" ? `machine:${view.id}` : view.kind;
  const prevViewKeyRef = useRef(viewKey);
  const clearFailureRef = useRef(clearFailure);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- keep latest clearFailure callback readable from view transition effect
  useEffect(() => {
    clearFailureRef.current = clearFailure;
  });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- invalidate in-flight Mesh commands on every view transition
  useEffect(() => {
    if (prevViewKeyRef.current !== viewKey) {
      prevViewKeyRef.current = viewKey;
      clearFailureRef.current();
    }
  }, [viewKey]);

  const disabled = pending || !canManage;
  const goOverview = () => onViewChange({ kind: "overview" });
  const action = (label: string, command: MeshCommand, destructive = false) => (
    <Button
      size="xs"
      variant={destructive ? "destructive-outline" : "outline"}
      disabled={disabled}
      onClick={() => void run(command)}
    >
      {label}
    </Button>
  );

  if (view.kind === "remote") {
    const host = controlServerHost(status.tailscale?.controlUrl ?? "");
    return (
      <div className="space-y-5">
        <OnboardingSubViewHeader
          viewKey={viewKey}
          title={gt`Remote access`}
          onBack={goOverview}
          actions={
            status.tailscale?.enabled ? (
              <Button
                size="xs"
                variant="destructive-outline"
                disabled={disabled}
                onClick={() => void run({ _tag: "tailscaleSignOut" })}
              >
                {host ? gt`Sign out of ${{ host }}` : gt`Sign out of Tailscale`}
              </Button>
            ) : null
          }
        />

        {failure ? (
          <p role="alert" className="text-xs text-destructive">
            {failure}
          </p>
        ) : null}

        <section className="space-y-2.5">
          <h2 className="font-chrome text-xs text-muted-foreground">{gt`Tailscale or Headscale`}</h2>
          <div className="rounded-xl border border-border bg-card/40">
            <MeshRemoteAccessPanel status={status} disabled={disabled} onRunCommand={run} />
          </div>
        </section>

        {canManage ? null : (
          <p className="text-xs text-muted-foreground">{gt`This connection cannot change Noli Mesh.`}</p>
        )}
      </div>
    );
  }

  if (view.kind === "pair") {
    return (
      <div className="space-y-5">
        <OnboardingSubViewHeader viewKey={viewKey} title={gt`Pair a device`} onBack={goOverview} />
        <div className="rounded-xl border border-border bg-card/40">
          <MeshPairingPanel
            key={status.instanceId}
            instanceId={status.instanceId}
            ipc9={isIpc9}
            lanOnline={lanOnline}
            pairingWindowUntilMs={pairingWindowUntilMs}
            manualWindow={manualWindow}
          />
        </div>
      </div>
    );
  }

  if (view.kind === "machine" && selectedMachine !== null) {
    const remoteLabel = remoteProviderLabel(status);
    const version = selectedMachine.environment?.serverConfig?.environment.serverVersion ?? null;
    const outboundLine =
      selectedMachine.kind === "controller_only"
        ? null
        : selectedMachine.serverState === "online"
          ? selectedMachine.outbound === "lan_and_remote"
            ? gt`Local network preferred, ${{ remote: remoteLabel }} available`
            : selectedMachine.outbound === "lan_only"
              ? gt`Available on Local network`
              : selectedMachine.outbound === "remote_only" ||
                  selectedMachine.outbound === "legacy_remote"
                ? gt`Available on ${{ remote: remoteLabel }}`
                : gt`Online.`
          : null;
    const inboundLine =
      selectedMachine.inbound === "connected_lan"
        ? gt`Connected here over Local network`
        : selectedMachine.inbound === "connected_remote"
          ? gt`Connected here over ${{ remote: remoteLabel }}`
          : selectedMachine.inbound === "connected_both"
            ? gt`Connected here over Local network and ${{ remote: remoteLabel }}`
            : selectedMachine.inbound === "connected_unknown"
              ? gt`Connected here`
              : null;
    const hasFleetSyncPeer =
      fleetView !== null &&
      selectedMachine.fleetTransport !== null &&
      fleetMachineTransports(selectedMachine.fleetTransport).some((candidate) =>
        fleetView.status.peers.some((peer) => peer.transport === candidate),
      );
    const showFleetControls = hasFleetSyncPeer && selectedMachine.fleetTransport !== null;
    const hasPresenceDetails =
      version !== null ||
      outboundLine !== null ||
      (selectedMachine.server !== null && selectedMachine.serverState !== "online") ||
      inboundLine !== null ||
      (selectedMachine.controllerPresence !== null && selectedMachine.kind === "controller_only");

    return (
      <div className="space-y-5">
        <OnboardingSubViewHeader
          viewKey={viewKey}
          title={selectedMachine.label}
          onBack={goOverview}
        />

        <div className="flex items-start gap-3 rounded-xl border border-border bg-muted/20 p-3.5">
          <MeshDeviceIcon
            kind={selectedMachine.deviceKind}
            aria-hidden
            className="mt-0.5 size-5 shrink-0 text-muted-foreground"
          />
          <div className="min-w-0 flex-1 space-y-1 text-xs text-muted-foreground">
            {version ? <p className="font-chrome text-muted-foreground">v{version}</p> : null}
            {outboundLine ? <p className="text-foreground">{outboundLine}</p> : null}
            {selectedMachine.server !== null && selectedMachine.serverState !== "online" ? (
              <p>
                <MeshServerPresenceText
                  status={status}
                  presence={presence}
                  instanceId={selectedMachine.server.instanceId}
                  environment={selectedMachine.environment ?? undefined}
                />
              </p>
            ) : null}
            {inboundLine ? <p>{inboundLine}</p> : null}
            {selectedMachine.controllerPresence !== null &&
            selectedMachine.kind === "controller_only" ? (
              <div>
                <MeshControllerPresenceText device={selectedMachine.controllerPresence} />
              </div>
            ) : null}
            {hasPresenceDetails ? null : <p>{gt`Paired with this machine.`}</p>}
          </div>
        </div>

        {showFleetControls && selectedMachine.fleetTransport !== null ? (
          <div className="rounded-xl border border-border px-3 py-3 text-xs text-muted-foreground sm:px-4">
            <FleetPeerSync transport={selectedMachine.fleetTransport} />
          </div>
        ) : null}
      </div>
    );
  }

  if (skipped) {
    return (
      <FirstRunBand title={gt`Machines`}>
        <FirstRunRow
          icon={<MeshIcon className="size-4" />}
          title={gt`Only this machine for now`}
          detail={gt`Pair your other machines any time in Settings → Noli Mesh.`}
          trailing={
            <InlineButton tone="muted" onClick={() => onSkippedChange(false)}>
              <T>Set up Noli Mesh</T>
            </InlineButton>
          }
        />
      </FirstRunBand>
    );
  }

  const discoverCommand: MeshCommand =
    isIpc9 && status.tailscale?.state !== "online" && lanOnline
      ? { _tag: "discoverLan" }
      : { _tag: "discover" };
  const hasFutureWindow =
    isIpc9 &&
    lanOnline &&
    pairingWindowUntilMs !== null &&
    !pairingWindowExpired &&
    !isRecentlyClosedPairingWindow(pairingWindowUntilMs);
  const showManualBanner = hasFutureWindow && windowOwner?.owner !== "qr";
  const manualWindowTime =
    showManualBanner && pairingWindowUntilMs !== null
      ? formatShortTimestamp(new Date(pairingWindowUntilMs).toISOString(), timestampFormat)
      : null;
  const showFallbackOpenLan =
    phase === "online" && !canShowPair && isIpc9 && lanOnline && canManage && !hasFutureWindow;
  const showTurnOffEscape = status.enabled && phase !== "online" && canManage;
  const showActionStrip =
    phase === "online" || canShowPair || showFallbackOpenLan || showTurnOffEscape;

  const topLevelError =
    status.state === "error"
      ? status.error
        ? status.error !== status.lan?.error && status.error !== status.tailscale?.error
          ? status.error
          : null
        : !isIpc9 || (!status.lan?.error && !status.tailscale?.error)
          ? gt`Noli Mesh stopped with an error.`
          : null
      : null;
  const activeError = failure ?? manualWindow.error;
  const showPairingRequests = hasShownMeshPairings(status);
  const showUnpairedPeers = hasDiscoverableUnpairedPeers(status);

  return (
    <div className="space-y-4">
      <MeshMap
        status={status}
        machines={meshMachines}
        fleetView={fleetView}
        showLayerToggle={false}
        selfInteractive={false}
        showLegacyConnect
        commandDisabled={disabled}
        onRunCommand={run}
        onSelectMachine={(id) => onViewChange({ kind: "machine", id })}
        onOpenRemote={canShowRemote ? () => onViewChange({ kind: "remote" }) : undefined}
      />

      {showActionStrip ? (
        <div className="flex flex-wrap items-center gap-2">
          {phase === "online" ? action(gt`Find machines`, discoverCommand) : null}
          {canShowPair ? (
            <Button
              size="xs"
              variant="outline"
              disabled={disabled}
              onClick={() => onViewChange({ kind: "pair" })}
            >
              {gt`Pair a device`}
            </Button>
          ) : showFallbackOpenLan ? (
            <Button
              size="xs"
              variant="outline"
              disabled={manualWindow.busy || disabled}
              onClick={() => void manualWindow.open()}
            >
              {gt`Let another machine pair`}
            </Button>
          ) : null}
          {showTurnOffEscape ? (
            <Button
              size="xs"
              variant="ghost"
              disabled={pending}
              onClick={() =>
                void run({ _tag: "disconnect" }, () => onSkippedChange(true), {
                  keepSuccessOnViewChange: true,
                })
              }
            >
              {gt`Only this machine for now`}
            </Button>
          ) : null}
        </div>
      ) : null}

      {showManualBanner && manualWindowTime !== null ? (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-border bg-muted/20 px-3 py-2 text-xs">
          <span className="flex items-center gap-2 text-foreground">
            <WifiIcon className="size-3.5 text-success-foreground" aria-hidden />
            {gt`Local pairing window open until ${{ time: manualWindowTime }}.`}
          </span>
          {canManage ? (
            <Button
              size="xs"
              variant="outline"
              disabled={manualWindow.busy}
              onClick={() => void manualWindow.close()}
            >
              {gt`Close pairing window`}
            </Button>
          ) : null}
        </div>
      ) : null}

      {topLevelError ? (
        <p role="alert" className="text-xs text-destructive">
          {topLevelError}
        </p>
      ) : null}

      {activeError ? (
        <p role="alert" className="text-xs text-destructive">
          {activeError}
        </p>
      ) : null}

      {showPairingRequests ? (
        <section className="space-y-2">
          <h2 className="font-chrome text-xs text-muted-foreground">{gt`Pairing requests`}</h2>
          <div className="divide-y divide-border/60 rounded-xl border border-border">
            <MeshPairingRequests
              status={status}
              action={action}
              canReview={canManage}
              buttonSize="xs"
              row={OnboardingMeshListRow}
            />
          </div>
        </section>
      ) : null}

      {showUnpairedPeers ? (
        <section className="space-y-2">
          <h2 className="font-chrome text-xs text-muted-foreground">{gt`Discovered machines`}</h2>
          <div className="divide-y divide-border/60 rounded-xl border border-border">
            <MeshPeerRows status={status} action={action} row={OnboardingMeshListRow} />
          </div>
        </section>
      ) : null}

      {pairedMachines.length > 0 ? (
        <section className="space-y-2">
          <h2 className="font-chrome text-xs text-muted-foreground">{gt`Machines`}</h2>
          <div className="divide-y divide-border/60 rounded-xl border border-border">
            {pairedMachines.map((machine) => (
              <div key={machine.id}>
                <button
                  type="button"
                  onClick={() => onViewChange({ kind: "machine", id: machine.id })}
                  className="flex w-full items-center justify-between gap-3 px-3 py-2.5 text-left transition-colors hover:bg-muted/40 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) sm:px-4"
                >
                  <span className="flex min-w-0 items-center gap-2.5">
                    <MeshDeviceIcon
                      kind={machine.deviceKind}
                      aria-hidden
                      className="size-4 shrink-0 text-muted-foreground"
                    />
                    <span
                      className="truncate text-sm font-medium text-foreground"
                      dir={textDirection(machine.label)}
                    >
                      {machine.label}
                    </span>
                  </span>
                  <span className="flex shrink-0 items-center gap-2">
                    <MachineTransportBadge machine={machine} status={status} presence={presence} />
                    <ChevronRightIcon
                      className="size-4 shrink-0 text-muted-foreground/70"
                      aria-hidden
                    />
                  </span>
                </button>
                {machine.keyChangedPeers.length > 0 ? (
                  <div className="border-t border-border/40 px-3 py-2 sm:px-4">
                    <KeyChangedAlert environmentId={environmentId} machine={machine} />
                  </div>
                ) : null}
              </div>
            ))}
          </div>
        </section>
      ) : null}

      {canManage ? null : (
        <p className="text-xs text-muted-foreground">{gt`This connection cannot change Noli Mesh.`}</p>
      )}
    </div>
  );
}

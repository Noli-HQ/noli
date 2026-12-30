import type { FleetView } from "@noli/contracts/fleet";
import type { MeshCommand, MeshStatus } from "@noli/contracts/mesh";
import { isSafeMeshAuthUrl } from "@noli/shared/meshControlUrl";
import { useGT } from "gt-react";
import { GlobeIcon, WifiIcon } from "lucide-react";
import { useState } from "react";

import { useMediaQuery } from "~/hooks/useMediaQuery";
import { cn } from "~/lib/utils";
import { ensureLocalApi } from "~/localApi";
import { MeshDeviceIcon } from "~/mesh/MeshPresenceText";
import { textDirection } from "~/textDirection";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Switch } from "../ui/switch";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import {
  isMeshIpc9,
  remoteProviderLabel,
  type MachineControlDirection,
  type UnifiedMachineItem,
} from "./EnvironmentsModel.logic";
import {
  buildMeshSharingTopology,
  buildMeshSpatialTopology,
  hasActiveFleetPeers,
  MESH_MAP_LAYERS,
  type MeshMapLayer,
  type MeshSharingEdgeState,
} from "./MeshMap.logic";

const DIRECTION_GLYPH: Record<MachineControlDirection, string> = {
  both: "↔",
  uses_it: "→",
  uses_this: "←",
};

const SHARING_STROKE_CLASS: Record<MeshSharingEdgeState, string> = {
  both: "text-(--instrument-lit)",
  waiting_there: "text-(--instrument-warn)",
  off_here: "text-(--instrument-dim)",
  unknown: "text-(--instrument-dim)",
  relayed: "text-(--instrument-dim)",
};

const SHARING_TEXT_CLASS: Record<MeshSharingEdgeState, string> = {
  both: "text-(--instrument-lit-ink)",
  waiting_there: "text-(--instrument-warn)",
  off_here: "text-(--instrument-dim)",
  unknown: "text-(--instrument-dim)",
  relayed: "text-(--instrument-dim)",
};

const PEER_ROW_HEIGHT = 36;
const PEER_ROW_GAP = 8;

function NodeChip({
  machine,
  remoteLabel,
  self = false,
  dimmed = false,
  interactive = true,
  onSelect,
}: {
  readonly machine: UnifiedMachineItem;
  readonly remoteLabel: string;
  readonly self?: boolean;
  readonly dimmed?: boolean;
  readonly interactive?: boolean;
  readonly onSelect: (machineId: string) => void;
}) {
  const gt = useGT();
  const dualTooltip = machine.dualPath
    ? machine.outbound === "lan_and_remote"
      ? gt`Local network preferred, ${{ remote: remoteLabel }} available`
      : gt`Connected here over Local network and ${{ remote: remoteLabel }}`
    : null;
  const content = (
    <>
      <MeshDeviceIcon
        kind={machine.deviceKind}
        aria-hidden
        className={cn("size-3.5 shrink-0", self ? "text-success" : "text-muted-foreground")}
      />
      <span className="min-w-0 flex-1">
        <span
          className="block truncate font-medium text-foreground"
          dir={textDirection(machine.label)}
        >
          {machine.label}
        </span>
        {self ? (
          <span className="block font-chrome text-2xs text-muted-foreground">
            {gt`This machine`}
          </span>
        ) : null}
      </span>
      {machine.dualPath ? (
        <GlobeIcon aria-hidden className="size-3 shrink-0 text-info-foreground opacity-85" />
      ) : null}
      {machine.controlDirection !== null && !self ? (
        <span aria-hidden className="shrink-0 font-chrome text-2xs text-muted-foreground">
          {DIRECTION_GLYPH[machine.controlDirection]}
        </span>
      ) : null}
    </>
  );
  const chipClass = cn(
    "flex w-full items-center gap-2 rounded-xl border bg-background px-2.5 text-left text-xs text-foreground",
    interactive &&
      "transition-colors hover:border-muted-foreground/60 hover:bg-muted/40 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)",
    self ? "min-h-12 border-success/70 border-s-2 border-s-success py-1.5" : "h-9 border-border",
    dimmed && "border-dashed bg-transparent opacity-64",
  );
  const node = interactive ? (
    <button type="button" onClick={() => onSelect(machine.id)} className={chipClass}>
      {content}
    </button>
  ) : (
    <div className={chipClass}>{content}</div>
  );
  return dualTooltip !== null ? <SharedTooltipTrigger label={dualTooltip} render={node} /> : node;
}

/**
 * Spatial network map for Settings → Noli Mesh: places This machine and local peers inside the
 * Local network zone, bridges across Internet into the Tailscale / Headscale remote zone, and
 * keeps offline/inactive machines outside active zones. Controls live directly in zone headers.
 */
export function MeshMap({
  status,
  machines,
  fleetView,
  showLayerToggle = true,
  selfInteractive = true,
  showLegacyConnect = false,
  commandDisabled,
  onRunCommand,
  onSelectMachine,
  onOpenRemote,
}: {
  readonly status: MeshStatus;
  readonly machines: ReadonlyArray<UnifiedMachineItem>;
  readonly fleetView: FleetView | null;
  readonly showLayerToggle?: boolean;
  readonly selfInteractive?: boolean;
  readonly showLegacyConnect?: boolean;
  readonly commandDisabled: boolean;
  readonly onRunCommand: (command: MeshCommand) => Promise<void>;
  readonly onSelectMachine: (machineId: string) => void;
  readonly onOpenRemote?: (() => void) | undefined;
}) {
  const gt = useGT();
  const isNarrow = useMediaQuery("(width < 40rem)");
  const [layer, setLayer] = useState<MeshMapLayer>("connections");
  const fleetActive = showLayerToggle && hasActiveFleetPeers(fleetView);
  const activeLayer: MeshMapLayer = fleetActive ? layer : "connections";

  const ipc9 = isMeshIpc9(status);
  const lan = status.lan;
  const tailscale = status.tailscale;
  const remoteLabel = remoteProviderLabel(status);
  const lanOnline = ipc9 && lan?.state === "online";
  const lanEnabled = ipc9 && lan?.enabled === true;
  const lanPaused = ipc9 && lanEnabled && lan?.state === "suspended_unrecognized";
  const lanError = ipc9 && lanEnabled && Boolean(lan?.error);
  const remoteOnline = ipc9 ? tailscale?.state === "online" : status.state === "online";
  const remoteNeedsLogin = ipc9
    ? tailscale?.state === "needs_login"
    : status.state === "needs_login";
  const remoteNeedsApproval = ipc9
    ? tailscale?.state === "needs_approval"
    : status.state === "needs_approval";
  const rawAuthUrl = ipc9 ? (tailscale?.authUrl ?? status.authUrl) : status.authUrl;
  const safeAuthUrl =
    rawAuthUrl && isSafeMeshAuthUrl(rawAuthUrl, tailscale?.controlUrl ?? "") ? rawAuthUrl : null;

  const activeSubnet = lan?.currentNetworks.find((net) => net.trusted)?.subnet ?? null;
  const untrustedNetworks = lanEnabled
    ? (lan?.currentNetworks.filter((net) => !net.trusted) ?? [])
    : [];
  const desktopPlatform =
    typeof window === "undefined" ? undefined : window.desktopBridge?.getClientPlatform();

  const spatial = buildMeshSpatialTopology(machines);
  const layerLabels: Record<MeshMapLayer, string> = {
    connections: gt({ context: "mesh map lens: physical connections" })`Connections`,
    "fleet.policy": gt({ context: "mesh map layer" })`Settings`,
    "fleet.accounts": gt({ context: "mesh map layer" })`Accounts`,
    "fleet.secrets": gt({ context: "mesh map layer" })`Sign-ins`,
    "fleet.usage": gt({ context: "mesh map layer" })`Usage`,
    "fleet.members": gt({ context: "mesh map layer" })`Members`,
    "fleet.skills": gt({ context: "mesh map layer" })`Skills`,
  };

  const lanPeerCount = spatial.lanPeers.length;
  const lanCanvasHeight = Math.max(
    48,
    lanPeerCount * PEER_ROW_HEIGHT + Math.max(0, lanPeerCount - 1) * PEER_ROW_GAP,
  );
  const lanSelfY = lanCanvasHeight / 2;

  return (
    <div role="region" aria-label={gt`Noli Mesh network map`} className="space-y-3">
      {fleetActive ? (
        <div className="flex flex-wrap items-center justify-end gap-2">
          <ToggleGroup
            aria-label={gt`Mesh map view`}
            variant="segmented"
            value={[activeLayer]}
            onValueChange={(next) => {
              const found = MESH_MAP_LAYERS.find((candidate) => candidate === next[0]);
              if (found !== undefined) setLayer(found);
            }}
          >
            {MESH_MAP_LAYERS.map((candidate) => (
              <Toggle key={candidate} value={candidate}>
                {layerLabels[candidate]}
              </Toggle>
            ))}
          </ToggleGroup>
        </div>
      ) : null}

      {activeLayer === "connections" ? (
        <div className="space-y-2.5">
          <div
            className={cn(
              "grid items-stretch gap-2",
              isNarrow ? "grid-cols-1" : "grid-cols-[1.28fr_3.75rem_1fr] gap-0",
            )}
          >
            {/* Local network physical zone */}
            <div
              className={cn(
                "flex flex-col rounded-xl border",
                lanOnline
                  ? "border-success/55 bg-success/5"
                  : lanPaused || lanError
                    ? "border-warning/60 bg-warning/5"
                    : "border-dashed border-border bg-muted/20",
              )}
            >
              <div className="flex min-h-10 items-center justify-between gap-2 border-b border-border/50 px-3 py-2">
                <div className="flex min-w-0 items-center gap-2">
                  <WifiIcon
                    aria-hidden
                    className={cn(
                      "size-3.5 shrink-0",
                      lanOnline
                        ? "text-success"
                        : lanPaused || lanError
                          ? "text-(--instrument-warn)"
                          : "text-muted-foreground",
                    )}
                  />
                  <span
                    className={cn(
                      "truncate font-chrome text-xs font-medium",
                      lanOnline
                        ? "text-success-foreground"
                        : lanPaused || lanError
                          ? "text-(--instrument-warn)"
                          : "text-muted-foreground",
                    )}
                  >
                    {gt`Local network`}
                  </span>
                  {lanOnline && activeSubnet ? (
                    <span dir="ltr" className="truncate font-chrome text-2xs text-muted-foreground">
                      {activeSubnet}
                    </span>
                  ) : !ipc9 ? null : (
                    <span className="truncate font-chrome text-2xs text-muted-foreground">
                      {!lanEnabled
                        ? gt`Off`
                        : lanPaused
                          ? gt`Paused`
                          : lan?.state === "starting"
                            ? gt`Starting`
                            : ""}
                    </span>
                  )}
                </div>
                {ipc9 && lan !== undefined ? (
                  <Switch
                    size="sm"
                    aria-label={gt`Local network`}
                    checked={lan.enabled}
                    disabled={commandDisabled}
                    onCheckedChange={(checked) =>
                      void onRunCommand({
                        _tag: "setLanEnabled",
                        enabled: Boolean(checked),
                        ...(checked ? { trustCurrentNetwork: true } : {}),
                      })
                    }
                  />
                ) : null}
              </div>

              <div className="flex flex-1 flex-col justify-center gap-2 p-2.5">
                {!isNarrow && spatial.self !== null && lanPeerCount > 0 ? (
                  <div className="grid grid-cols-[9rem_1.75rem_minmax(0,1fr)] items-center">
                    <NodeChip
                      machine={spatial.self}
                      remoteLabel={remoteLabel}
                      self
                      interactive={selfInteractive}
                      onSelect={onSelectMachine}
                    />
                    <svg
                      aria-hidden="true"
                      viewBox={`0 0 28 ${lanCanvasHeight}`}
                      width={28}
                      height={lanCanvasHeight}
                      className="block overflow-visible text-success rtl:-scale-x-100"
                    >
                      {spatial.lanPeers.map((peer, index) => {
                        const peerStackHeight =
                          lanPeerCount * PEER_ROW_HEIGHT +
                          Math.max(0, lanPeerCount - 1) * PEER_ROW_GAP;
                        const peerOffsetY = (lanCanvasHeight - peerStackHeight) / 2;
                        const peerY =
                          peerOffsetY +
                          index * (PEER_ROW_HEIGHT + PEER_ROW_GAP) +
                          PEER_ROW_HEIGHT / 2;
                        return (
                          <path
                            key={peer.id}
                            d={`M 0 ${lanSelfY} C 14 ${lanSelfY}, 14 ${peerY}, 28 ${peerY}`}
                            fill="none"
                            stroke="currentColor"
                            strokeWidth={1.75}
                          />
                        );
                      })}
                    </svg>
                    <div className="flex flex-col gap-2">
                      {spatial.lanPeers.map((peer) => (
                        <NodeChip
                          key={peer.id}
                          machine={peer}
                          remoteLabel={remoteLabel}
                          onSelect={onSelectMachine}
                        />
                      ))}
                    </div>
                  </div>
                ) : (
                  <div className="flex flex-col gap-2">
                    {spatial.self !== null ? (
                      <NodeChip
                        machine={spatial.self}
                        remoteLabel={remoteLabel}
                        self
                        interactive={selfInteractive}
                        onSelect={onSelectMachine}
                      />
                    ) : null}
                    {spatial.lanPeers.map((peer) => (
                      <NodeChip
                        key={peer.id}
                        machine={peer}
                        remoteLabel={remoteLabel}
                        onSelect={onSelectMachine}
                      />
                    ))}
                    {lanPeerCount === 0 && ipc9 && !(lan?.state === "error" && lan.error) ? (
                      <p className="px-1 text-xs text-muted-foreground">
                        {lanOnline
                          ? gt`No peers on this local network.`
                          : lanPaused
                            ? gt`Paused on this network.`
                            : !lanEnabled
                              ? gt`Local discovery is off.`
                              : lan?.state === "error"
                                ? gt`Local network error.`
                                : gt`Starting local network…`}
                      </p>
                    ) : null}
                  </div>
                )}

                {untrustedNetworks.map((network) => (
                  <div
                    key={network.id}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-sm border border-warning/40 bg-background px-2.5 py-1.5 text-xs"
                  >
                    <div className="min-w-0">
                      <span dir="ltr" className="font-chrome text-foreground">
                        {network.subnet}
                      </span>{" "}
                      <span className="text-muted-foreground">({network.ifaceName})</span>
                      {network.winCategory === "public" ? (
                        <p className="text-(--instrument-warn)">
                          {gt`Windows marks this network Public. Switch it to Private in Windows Settings before allowing it.`}
                        </p>
                      ) : network.virtualRouter ? (
                        <p className="text-(--instrument-warn)">
                          {gt`Shared router address detected. Allow only networks you control.`}
                        </p>
                      ) : null}
                    </div>
                    {network.winCategory === "public" ? null : (
                      <Button
                        size="xs"
                        variant="outline"
                        disabled={commandDisabled}
                        onClick={() =>
                          void onRunCommand({
                            _tag: "trustNetwork",
                            networkId: network.id,
                            label: network.subnet,
                          })
                        }
                      >
                        {gt`Allow on this network`}
                      </Button>
                    )}
                  </div>
                ))}

                {lan?.error ? (
                  <p role="alert" className="px-1 text-xs text-destructive">
                    {lan.error}
                  </p>
                ) : null}

                {(lanPaused || lanError) && desktopPlatform === "darwin" ? (
                  <div>
                    <Button
                      size="xs"
                      variant="outline"
                      onClick={() =>
                        void ensureLocalApi().shell.openSystemSettings("local-network")
                      }
                    >
                      {gt`Open Local Network settings`}
                    </Button>
                  </div>
                ) : null}
              </div>
            </div>

            {/* Internet transit bridge */}
            <div
              aria-hidden="true"
              className={cn(
                "flex items-center justify-center",
                isNarrow ? "gap-2 py-0.5 text-info" : "flex-col text-info",
              )}
            >
              {isNarrow ? (
                <>
                  <span className="h-3.5 border-s border-dashed border-current" />
                  <span className="font-chrome text-2xs text-info-foreground">{gt`Internet`}</span>
                </>
              ) : (
                <>
                  <svg viewBox="0 0 60 32" width={60} height={32} className="overflow-visible">
                    <line
                      x1={0}
                      y1={16}
                      x2={60}
                      y2={16}
                      stroke="currentColor"
                      strokeWidth={1.6}
                      strokeDasharray="5 3"
                    />
                    <circle
                      cx={30}
                      cy={16}
                      r={9}
                      className="fill-background"
                      stroke="currentColor"
                      strokeWidth={1.4}
                    />
                  </svg>
                  <span className="-mt-1 font-chrome text-2xs text-muted-foreground">
                    {gt`Internet`}
                  </span>
                </>
              )}
            </div>

            {/* Remote access zone (Tailscale or Headscale — visually identical) */}
            <div
              className={cn(
                "flex flex-col rounded-xl border border-dashed",
                remoteOnline
                  ? "border-info/55 bg-info/5"
                  : remoteNeedsLogin || remoteNeedsApproval
                    ? "border-warning/60 bg-warning/5"
                    : "border-border bg-muted/20",
              )}
            >
              <div className="flex min-h-10 items-center justify-between gap-2 border-b border-border/50 px-3 py-2">
                <div className="flex min-w-0 items-center gap-2">
                  <GlobeIcon
                    aria-hidden
                    className={cn(
                      "size-3.5 shrink-0",
                      remoteOnline
                        ? "text-info-foreground"
                        : remoteNeedsLogin || remoteNeedsApproval
                          ? "text-(--instrument-warn)"
                          : "text-muted-foreground",
                    )}
                  />
                  <span
                    className={cn(
                      "truncate font-chrome text-xs font-medium",
                      remoteOnline
                        ? "text-info-foreground"
                        : remoteNeedsLogin || remoteNeedsApproval
                          ? "text-(--instrument-warn)"
                          : "text-muted-foreground",
                    )}
                  >
                    {remoteLabel}
                  </span>
                </div>
                <div className="flex shrink-0 items-center gap-1.5">
                  {remoteNeedsLogin ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={commandDisabled || safeAuthUrl === null}
                      onClick={() => {
                        if (safeAuthUrl !== null) {
                          void ensureLocalApi().shell.openExternal(safeAuthUrl);
                        }
                      }}
                    >
                      {gt`Sign in`}
                    </Button>
                  ) : ipc9 && (tailscale?.state === "disabled" || tailscale?.state === "error") ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={commandDisabled}
                      onClick={() => void onRunCommand({ _tag: "signInTailscale" })}
                    >
                      {gt`Sign in`}
                    </Button>
                  ) : showLegacyConnect && !ipc9 && !status.enabled ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={commandDisabled}
                      onClick={() => void onRunCommand({ _tag: "connect" })}
                    >
                      {gt`Turn on Noli Mesh`}
                    </Button>
                  ) : null}
                  {ipc9 && tailscale !== undefined && onOpenRemote !== undefined ? (
                    <Button size="xs" variant="outline" onClick={onOpenRemote}>
                      {gt`Configure`}
                    </Button>
                  ) : null}
                </div>
              </div>

              <div className="flex flex-1 flex-col justify-center gap-2 p-2.5">
                {spatial.remotePeers.map((peer) => (
                  <NodeChip
                    key={peer.id}
                    machine={peer}
                    remoteLabel={remoteLabel}
                    onSelect={onSelectMachine}
                  />
                ))}
                {spatial.remotePeers.length === 0 ? (
                  <p className="px-1 text-xs text-muted-foreground">
                    {remoteOnline
                      ? spatial.lanPeers.length > 0
                        ? gt`All active peers reached locally.`
                        : gt`Connected through ${{ remote: remoteLabel }}.`
                      : remoteNeedsLogin
                        ? safeAuthUrl === null
                          ? gt`Waiting for the ${{ remote: remoteLabel }} sign-in link…`
                          : gt`Sign in required.`
                        : remoteNeedsApproval
                          ? gt`Waiting for network administrator approval.`
                          : (ipc9 ? tailscale?.state === "starting" : status.state === "starting")
                            ? gt`Starting…`
                            : gt`Not connected.`}
                  </p>
                ) : null}
                {tailscale?.error ? (
                  <p role="alert" className="px-1 text-xs text-destructive">
                    {tailscale.error}
                  </p>
                ) : null}
              </div>
            </div>
          </div>

          {/* Connected peers whose specific transport wasn't reported (legacy IPC 8 / pre-discovery) — live, never dimmed */}
          {spatial.liveUnknownPeers.length > 0 ? (
            <div className="flex flex-wrap items-center gap-2 rounded-xl border border-border bg-muted/20 px-3 py-2">
              <span className="font-chrome text-2xs text-foreground">{gt`Connected`}</span>
              {spatial.liveUnknownPeers.map((peer) => (
                <button
                  key={peer.id}
                  type="button"
                  onClick={() => onSelectMachine(peer.id)}
                  className="inline-flex items-center gap-1.5 rounded-sm border border-border bg-background px-2 py-1 text-xs text-foreground hover:bg-muted/40 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
                >
                  <MeshDeviceIcon kind={peer.deviceKind} aria-hidden className="size-3.5" />
                  <span dir={textDirection(peer.label)}>{peer.label}</span>
                </button>
              ))}
            </div>
          ) : null}

          {/* Offline / attention machines — explicitly outside active transport zones */}
          {spatial.inactivePeers.length > 0 ? (
            <div className="flex flex-wrap items-center gap-2 rounded-xl border border-dashed border-border px-3 py-2">
              <span className="font-chrome text-2xs text-muted-foreground">{gt`Inactive`}</span>
              {spatial.inactivePeers.map((peer) => (
                <button
                  key={peer.id}
                  type="button"
                  onClick={() => onSelectMachine(peer.id)}
                  className="inline-flex items-center gap-1.5 rounded-sm border border-border/70 px-2 py-1 text-xs text-muted-foreground hover:bg-muted/40 hover:text-foreground focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
                >
                  <MeshDeviceIcon kind={peer.deviceKind} aria-hidden className="size-3.5" />
                  <span dir={textDirection(peer.label)}>{peer.label}</span>
                  {peer.serverState === "needs_update" ? (
                    <span className="font-chrome text-2xs text-(--instrument-warn)">
                      {gt`Update`}
                    </span>
                  ) : peer.serverState === "connecting" ? (
                    <span className="font-chrome text-2xs">{gt`Connecting`}</span>
                  ) : peer.serverState === "not_discovered" ? (
                    <span className="font-chrome text-2xs">{gt`Not discovered`}</span>
                  ) : peer.serverState === "mesh_off" ? (
                    <span className="font-chrome text-2xs">{gt`Mesh off`}</span>
                  ) : peer.serverState === "not_answering" ? (
                    <span className="font-chrome text-2xs">{gt`Not answering`}</span>
                  ) : (
                    <span className="font-chrome text-2xs">{gt`Not connected`}</span>
                  )}
                </button>
              ))}
            </div>
          ) : null}
        </div>
      ) : (
        <MeshSharingLensView
          status={status}
          machines={machines}
          fleetView={fleetView}
          domain={activeLayer}
          onSelectMachine={onSelectMachine}
        />
      )}
    </div>
  );
}

function MeshSharingLensView({
  status,
  machines,
  fleetView,
  domain,
  onSelectMachine,
}: {
  readonly status: MeshStatus;
  readonly machines: ReadonlyArray<UnifiedMachineItem>;
  readonly fleetView: FleetView | null;
  readonly domain: Exclude<MeshMapLayer, "connections">;
  readonly onSelectMachine: (machineId: string) => void;
}) {
  const gt = useGT();
  const sharing = buildMeshSharingTopology(machines, status, fleetView, domain);
  const stateLabels: Record<MeshSharingEdgeState, string> = {
    both: gt`Both ways`,
    waiting_there: gt`Waiting on them`,
    off_here: gt`Off here`,
    unknown: gt`Not checked yet`,
    relayed: gt`Through another machine`,
  };
  if (sharing.rows.length === 0) {
    return (
      <p className="rounded-xl border border-dashed border-border px-3 py-4 text-xs text-muted-foreground">
        {gt`No machines are sharing this category yet.`}
      </p>
    );
  }
  return (
    <div className="space-y-2.5 rounded-xl border border-border bg-muted/15 p-3">
      <div className="space-y-2">
        {sharing.rows.map((row) => (
          <div key={row.machine.id} className="flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={() => onSelectMachine(row.machine.id)}
              className="flex min-w-44 flex-1 items-center justify-between gap-2 rounded-xl border border-border bg-background px-2.5 py-2 text-left text-xs hover:bg-muted/40 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
            >
              <span className="flex min-w-0 items-center gap-2">
                <MeshDeviceIcon
                  kind={row.machine.deviceKind}
                  aria-hidden
                  className="size-3.5 shrink-0 text-muted-foreground"
                />
                <span className="truncate font-medium" dir={textDirection(row.machine.label)}>
                  {row.machine.label}
                </span>
              </span>
              <span className={cn("shrink-0 font-chrome text-2xs", SHARING_TEXT_CLASS[row.state])}>
                {stateLabels[row.state]}
              </span>
            </button>
            {row.relayed.map((relayed) => (
              <span
                key={relayed.id}
                className="inline-flex items-center gap-1.5 rounded-xl border border-dashed border-border bg-muted/30 px-2.5 py-2 text-xs text-muted-foreground"
              >
                <span aria-hidden className="font-chrome text-2xs">
                  →
                </span>
                <MeshDeviceIcon
                  kind={relayed.machine ?? "server"}
                  aria-hidden
                  className="size-3.5 shrink-0"
                />
                <span dir={textDirection(relayed.name)}>{relayed.name}</span>
                <span className="font-chrome text-2xs">{gt`Relayed`}</span>
              </span>
            ))}
          </div>
        ))}
      </div>
      <div className="flex flex-wrap gap-x-4 gap-y-1 font-chrome text-2xs text-muted-foreground">
        {sharing.presentStates.map((state) => (
          <span key={state} className="inline-flex items-center gap-1.5">
            <span
              className={cn("inline-block h-0.5 w-3.5 bg-current", SHARING_STROKE_CLASS[state])}
            />
            {stateLabels[state]}
          </span>
        ))}
      </div>
    </div>
  );
}

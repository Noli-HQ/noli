import { useAtomValue } from "@effect/atom-react";
import { connectionStatusTitle } from "@noli/client-runtime/connection";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { AuthAccessWriteScope } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { fleetMachineTransports, type FleetView } from "@noli/contracts/fleet";
import type { ManagedToolKey } from "@noli/contracts/managedTools";
import {
  type MeshCommand,
  type MeshController,
  type MeshStatus,
  type MeshUpdateStatus,
  MeshControllerRole,
  isMeshPairingHintInstanceId,
  meshControllerOffersFleetSync,
} from "@noli/contracts/mesh";
import { isSafeMeshAuthUrl, normalizeMeshControlUrl } from "@noli/shared/meshControlUrl";
import { useLocation } from "@tanstack/react-router";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { T, useGT, useMessages } from "gt-react";
import {
  BanIcon,
  ChevronLeftIcon,
  ChevronRightIcon,
  EllipsisIcon,
  GlobeIcon,
  LogOutIcon,
  ServerIcon,
  WifiIcon,
} from "lucide-react";
import { type ReactNode, useEffect, useId, useRef, useState } from "react";

import { TailscaleIcon } from "../Icons";

import { environmentCatalog } from "~/connection/catalog";
import { useDeadlinePassed } from "~/hooks/useDeadline";
import { useClientSettings } from "~/hooks/useSettings";
import { cn } from "~/lib/utils";
import { ensureLocalApi } from "~/localApi";
import { fleet as fleetApi } from "~/mesh/fleet";
import { MeshPairingPanel, useManualLanPairingWindow } from "~/mesh/MeshPairingHint";
import {
  MeshPairingRequests,
  MeshPeerRows,
  useDescribeMeshState,
  useMeshCommand,
} from "~/mesh/MeshPairingRows";
import {
  MeshControllerPresenceText,
  MeshDeviceIcon,
  MeshServerPresenceText,
} from "~/mesh/MeshPresenceText";
import { useMeshPresence } from "~/mesh/presence";
import { meshPairingWindowOwnerAtom, meshStatusAtomFor } from "~/mesh/state";
import type { AskedCheck } from "~/mesh/followUpdate";
import { meshRequestUpdate, meshServerUpdateAtom, serverCheckAskedAtom } from "~/mesh/updates";
import { useEnvironments, usePrimaryEnvironmentId } from "~/state/environments";
import { usePeerLinkHosts } from "~/state/peerLinks";
import { useEnvironmentScope } from "~/state/session";
import { useAtomCommand } from "~/state/use-atom-command";
import { textDirection } from "~/textDirection";
import { formatShortTimestamp } from "~/timestampFormat";
import { getDesktopUpdatesBridge } from "~/updates/desktopUpdates";
import {
  InstallToolView,
  MachineToolsPanel,
  NoliUpdatesDetailView,
  ToolDetailView,
  UpdatesAndToolsOverviewSection,
  UpdateSettingsView,
  useManagedToolsFleet,
} from "~/updates/ManagedToolsSettingsSection";
import { Badge } from "../ui/badge";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Menu, MenuItem, MenuPopup, MenuSeparator, MenuTrigger } from "../ui/menu";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { VersionSkewNotice } from "./ConnectionDiagnosisDetails";
import { EnvironmentIconPickerBar } from "./EnvironmentIconPicker";
import {
  buildUnifiedMachines,
  controlServerHost,
  isMeshIpc9,
  remoteProviderLabel,
  type UnifiedMachineItem,
} from "./EnvironmentsModel.logic";
import { useFleetView } from "./FleetScopeMarker";
import { FleetConflictRows, FleetPeerSync } from "./FleetSync";
import { MachineAgentLinks } from "./LinkedEnvironmentsSettings";
import { MeshMap } from "./MeshMap";
import {
  type MeshServerUpdateController,
  MeshServerUpdateAction,
  MeshServerUpdateText,
  meshUpdateOffered,
  OwnUpdate,
  updateFailureKey,
  useMeshServerUpdate,
} from "./MeshServerUpdate";
import {
  SettingsRow,
  SettingsSearchTarget,
  SettingsSection,
  useSettingsSearchTargetId,
} from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";

declare module "@tanstack/react-router" {
  interface HistoryState {
    /** Explicit tool-install intent passed from Source Control → Install. */
    installManagedTool?: {
      readonly machine: EnvironmentId;
      readonly tool?: ManagedToolKey;
    };
  }
}

type MeshSettingsView =
  | { readonly kind: "overview" }
  | { readonly kind: "machine"; readonly id: string }
  | { readonly kind: "tool"; readonly tool: ManagedToolKey }
  | {
      readonly kind: "install-tool";
      readonly preselectedMachine?: EnvironmentId;
      readonly preselectedTool?: ManagedToolKey;
    }
  | { readonly kind: "pair" }
  | { readonly kind: "remote" }
  | { readonly kind: "noli-updates" }
  | { readonly kind: "update-settings" };

const isControllerRole = Schema.is(MeshControllerRole);

function SubViewHeader({
  title,
  onBack,
  actions,
}: {
  readonly title: string;
  readonly onBack: () => void;
  readonly actions?: ReactNode;
}) {
  const gt = useGT();
  return (
    <div className="mx-3 flex flex-wrap items-center justify-between gap-3 border-b border-border/60 pb-3 sm:mx-4">
      <div className="flex min-w-0 items-center gap-1.5 text-sm">
        <Button size="xs" variant="ghost-muted" className="-ms-2" onClick={onBack}>
          <ChevronLeftIcon className="size-3.5" aria-hidden />
          {gt`Noli Mesh`}
        </Button>
        <span aria-hidden className="font-chrome text-muted-foreground/60">
          /
        </span>
        <h2 className="truncate font-medium text-foreground" dir={textDirection(title)}>
          {title}
        </h2>
      </div>
      {actions ? <div className="flex flex-wrap items-center gap-2">{actions}</div> : null}
    </div>
  );
}

/** A connection no keyring could save lives until Noli quits; Remember saves it once one exists. */
function SessionOnlyNotice({ environmentId }: { readonly environmentId: EnvironmentId }) {
  const messages = useMessages();
  const remember = useAtomCommand(environmentCatalog.remember, { reportFailure: false });
  const [saving, setSaving] = useState(false);
  const [failure, setFailure] = useState<string | null>(null);
  const save = async () => {
    setSaving(true);
    setFailure(null);
    const result = await remember(environmentId);
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      setFailure(thrownErrorMessage(squashAtomCommandFailure(result), messages));
    }
    setSaving(false);
  };
  return (
    <div className="grid gap-1 text-xs">
      <div className="flex flex-wrap items-center gap-2">
        <p className="text-muted-foreground">
          <T>
            Not remembered: no keyring is available, so Noli will forget this connection when it
            quits.
          </T>
        </p>
        <Button size="compact" variant="outline" disabled={saving} onClick={() => void save()}>
          <T context="button, saves a connection so it survives a restart">Remember</T>
        </Button>
      </div>
      {failure ? (
        <p role="alert" className="text-destructive">
          {failure}
        </p>
      ) : null}
    </div>
  );
}

function MeshControllerAccess({
  status,
  controller,
  disabled,
}: {
  readonly status: MeshStatus;
  readonly controller: MeshController;
  readonly disabled: boolean;
}) {
  const gt = useGT();
  const { pending, failure, run } = useMeshCommand();
  const [choice, setChoice] = useState<{
    readonly from: string;
    readonly to: MeshControllerRole;
  } | null>(null);
  if (choice !== null && choice.from !== controller.role) setChoice(null);
  const shown =
    choice !== null && failure === null && choice.from === controller.role
      ? choice.to
      : controller.role;
  const labels: Record<MeshControllerRole, string> = {
    control_fleet_sync: gt`Full control and sharing`,
    control: gt`Full control`,
    control_no_ssh: gt`Chat only`,
  };
  const roles: ReadonlyArray<MeshControllerRole> = [
    ...(controller.role === "control_fleet_sync" ||
    meshControllerOffersFleetSync(status, controller.controllerId)
      ? (["control_fleet_sync"] as const)
      : []),
    "control",
    "control_no_ssh",
  ];
  return (
    <div className="flex flex-col items-end gap-1">
      <Select
        value={shown}
        disabled={disabled || pending}
        onValueChange={(value) => {
          if (!isControllerRole(value) || value === shown) return;
          setChoice({ from: controller.role, to: value });
          void run({
            _tag: "setControllerRole",
            controllerId: controller.controllerId,
            role: value,
          });
        }}
      >
        <SelectTrigger
          size="sm"
          className="w-full sm:w-56"
          aria-label={gt`What ${{ name: controller.name }} may do`}
        >
          <SelectValue>
            {(value: string) => (isControllerRole(value) ? labels[value] : value)}
          </SelectValue>
        </SelectTrigger>
        <SelectPopup align="end" alignItemWithTrigger={false}>
          {roles.map((role) => (
            <SelectItem hideIndicator key={role} value={role}>
              {labels[role]}
            </SelectItem>
          ))}
        </SelectPopup>
      </Select>
      {failure === null ? null : (
        <span role="alert" className="block text-xs text-destructive">
          {failure}
        </span>
      )}
    </div>
  );
}

/** Inline urgent key-changed prompt surfaced on collapsed machine rows for both transports. */
function KeyChangedAlert({
  environmentId,
  machine,
}: {
  readonly environmentId: EnvironmentId;
  readonly machine: UnifiedMachineItem;
}) {
  const gt = useGT();
  const canApprove = useAtomValue(fleetApi.approveKey.permissionAtom(environmentId));
  const approveKey = useAtomCommand(fleetApi.approveKey);
  const [pending, setPending] = useState(false);
  if (machine.keyChangedPeers.length === 0) return null;
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
      <span className="text-(--instrument-warn)">
        {gt`Its fleet key changed. Approve the new key to keep syncing.`}
      </span>
      {canApprove ? (
        <Button
          size="xs"
          variant="outline"
          disabled={pending}
          onClick={async () => {
            setPending(true);
            await Promise.all(
              machine.keyChangedPeers.map((peer) =>
                approveKey({
                  environmentId,
                  input: {
                    transport: peer.transport,
                    ...(peer.pendingAuthor === undefined
                      ? {}
                      : { pendingAuthor: peer.pendingAuthor }),
                  },
                }),
              ),
            );
            setPending(false);
          }}
        >
          {gt`Approve new key`}
        </Button>
      ) : null}
    </div>
  );
}

function MachineTransportBadge({
  machine,
  status,
  presence,
}: {
  readonly machine: UnifiedMachineItem;
  readonly status: MeshStatus | null;
  readonly presence: ReturnType<typeof useMeshPresence>;
}) {
  const gt = useGT();
  const messages = useMessages();
  const remoteLabel = remoteProviderLabel(status);

  if (machine.kind === "this_machine") {
    const version = machine.environment?.serverConfig?.environment.serverVersion;
    return (
      <span className="flex shrink-0 items-center gap-2.5 font-chrome text-xs">
        {status !== null && status.available ? (
          <span
            className={cn(
              status.state === "online"
                ? "text-success-foreground"
                : status.state === "error" || status.state === "suspended_unrecognized"
                  ? "text-(--instrument-warn)"
                  : "text-muted-foreground",
            )}
          >
            {status.state === "online"
              ? gt`Online`
              : status.state === "starting"
                ? gt`Starting`
                : status.state === "disabled"
                  ? gt`Off`
                  : gt`Attention`}
          </span>
        ) : null}
        {version ? <span className="text-muted-foreground">v{version}</span> : null}
      </span>
    );
  }

  if (machine.kind === "wsl") {
    const phaseLabel = machine.environment
      ? connectionStatusTitle(machine.environment.connection, messages)
      : null;
    return (
      <span className="font-chrome text-xs text-muted-foreground">
        {phaseLabel ? gt`WSL · ${{ status: phaseLabel }}` : "WSL"}
      </span>
    );
  }

  if (machine.kind === "controller_only") {
    if (machine.inbound === "connected_lan") {
      return (
        <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-success-foreground">
          <WifiIcon className="size-3.5" aria-hidden />
          {gt`Local network`}
        </span>
      );
    }
    if (machine.inbound === "connected_both") {
      return (
        <SharedTooltipTrigger
          label={gt`Connected here over Local network and ${{ remote: remoteLabel }}`}
          render={
            <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-success-foreground">
              <WifiIcon className="size-3.5" aria-hidden />
              {gt`Local network`}
              <GlobeIcon className="size-3 text-info-foreground opacity-85" aria-hidden />
            </span>
          }
        />
      );
    }
    if (machine.inbound === "connected_remote") {
      return (
        <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-info-foreground">
          <GlobeIcon className="size-3.5" aria-hidden />
          {remoteLabel}
        </span>
      );
    }
    if (machine.controllerPresence !== null) {
      return (
        <span className="text-xs text-muted-foreground">
          <MeshControllerPresenceText device={machine.controllerPresence} />
        </span>
      );
    }
    return null;
  }

  // Paired server or catalog environment
  if (status === null || !status.available) {
    return (
      <span className="font-chrome text-xs text-muted-foreground">
        {machine.environment
          ? connectionStatusTitle(machine.environment.connection, messages)
          : gt`Not connected`}
      </span>
    );
  }

  if (machine.serverState === "online") {
    if (machine.outbound === "lan_and_remote") {
      return (
        <SharedTooltipTrigger
          label={gt`Local network preferred, ${{ remote: remoteLabel }} available`}
          render={
            <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-success-foreground">
              <WifiIcon className="size-3.5" aria-hidden />
              {gt`Local network`}
              <GlobeIcon className="size-3 text-info-foreground opacity-85" aria-hidden />
            </span>
          }
        />
      );
    }
    if (machine.outbound === "lan_only") {
      return (
        <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-success-foreground">
          <WifiIcon className="size-3.5" aria-hidden />
          {gt`Local network`}
        </span>
      );
    }
    if (machine.outbound === "remote_only" || machine.outbound === "legacy_remote") {
      return (
        <span className="inline-flex shrink-0 items-center gap-1.5 font-chrome text-xs text-info-foreground">
          <GlobeIcon className="size-3.5" aria-hidden />
          {remoteLabel}
        </span>
      );
    }
    return <span className="font-chrome text-xs text-success-foreground">{gt`Online.`}</span>;
  }

  if (machine.meshInstanceId !== null && machine.server !== null) {
    return (
      <span className="flex flex-col items-end gap-0.5 text-right text-xs text-muted-foreground">
        <span>
          <MeshServerPresenceText
            status={status}
            presence={presence}
            instanceId={machine.meshInstanceId}
            environment={machine.environment ?? undefined}
          />
        </span>
        {machine.inbound !== "disconnected" ? (
          <span className="font-chrome text-2xs text-success-foreground">
            {machine.inbound === "connected_lan"
              ? gt`Connected here over Local network`
              : machine.inbound === "connected_remote"
                ? gt`Connected here over ${{ remote: remoteLabel }}`
                : machine.inbound === "connected_both"
                  ? gt`Connected here over Local network and ${{ remote: remoteLabel }}`
                  : gt`Connected here`}
          </span>
        ) : null}
      </span>
    );
  }

  return (
    <span className="font-chrome text-xs text-muted-foreground">
      {machine.environment
        ? connectionStatusTitle(machine.environment.connection, messages)
        : gt`Not connected`}
    </span>
  );
}

const IDLE_SERVER_UPDATE_ATOM = Atom.make<AsyncResult.AsyncResult<MeshUpdateStatus, unknown>>(
  AsyncResult.initial(),
);
const IDLE_SERVER_CHECK_ASKED_ATOM = Atom.make<AskedCheck | null>(null);

function MachineDetailView({
  machine,
  status,
  presence,
  fleetView,
  primaryEnvironmentId,
  canManage,
  commandDisabled,
  commandFailure,
  canShowAgentLinks,
  isFirstPeerLinkHost,
  fleet,
  serverUpdates,
  onRunCommand,
  onBack,
  onInstallForMachine,
}: {
  readonly machine: UnifiedMachineItem;
  readonly status: MeshStatus | null;
  readonly presence: ReturnType<typeof useMeshPresence>;
  readonly fleetView: FleetView | null;
  readonly primaryEnvironmentId: EnvironmentId | null;
  readonly canManage: boolean;
  readonly commandDisabled: boolean;
  readonly commandFailure: string | null;
  readonly canShowAgentLinks: boolean;
  readonly isFirstPeerLinkHost: boolean;
  readonly fleet: ReturnType<typeof useManagedToolsFleet>;
  readonly serverUpdates: MeshServerUpdateController;
  readonly onRunCommand: (command: MeshCommand, onSuccess?: () => void) => Promise<void>;
  readonly onBack: () => void;
  readonly onInstallForMachine: (environmentId: EnvironmentId) => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const remoteLabel = remoteProviderLabel(status);
  const environment = machine.environment;
  const mayUpdatePaired = useAtomValue(meshRequestUpdate.permissionAtom(primaryEnvironmentId));
  const mayUpdateThis = useAtomValue(meshRequestUpdate.permissionAtom(primaryEnvironmentId, {}));
  const shouldFetchPairedUpdate =
    primaryEnvironmentId !== null && machine.server !== null && mayUpdatePaired;
  const pairedUpdateResult = useAtomValue(
    shouldFetchPairedUpdate
      ? meshServerUpdateAtom(primaryEnvironmentId, machine.server.instanceId)
      : IDLE_SERVER_UPDATE_ATOM,
  );
  const pairedUpdateAsked = useAtomValue(
    shouldFetchPairedUpdate
      ? serverCheckAskedAtom(primaryEnvironmentId, machine.server.instanceId)
      : IDLE_SERVER_CHECK_ASKED_ATOM,
  );

  const outboundLine =
    machine.kind === "this_machine"
      ? gt`This machine`
      : machine.kind === "wsl"
        ? environment
          ? gt`WSL · ${{ status: connectionStatusTitle(environment.connection, messages) }}`
          : "WSL"
        : machine.kind === "controller_only"
          ? null
          : status === null || !status.available
            ? environment
              ? connectionStatusTitle(environment.connection, messages)
              : null
            : machine.serverState === "online"
              ? machine.outbound === "lan_and_remote"
                ? gt`Local network preferred, ${{ remote: remoteLabel }} available`
                : machine.outbound === "lan_only"
                  ? gt`Available on Local network`
                  : machine.outbound === "remote_only" || machine.outbound === "legacy_remote"
                    ? gt`Available on ${{ remote: remoteLabel }}`
                    : gt`Online.`
              : null;

  const hasFleetSyncPeer =
    fleetView !== null &&
    machine.fleetTransport !== null &&
    fleetMachineTransports(machine.fleetTransport).some((candidate) =>
      fleetView.status.peers.some((peer) => peer.transport === candidate),
    );
  const showOwnUpdateSection = getDesktopUpdatesBridge() !== undefined || mayUpdateThis;

  const inboundLine =
    machine.inbound === "connected_lan"
      ? gt`Connected here over Local network`
      : machine.inbound === "connected_remote"
        ? gt`Connected here over ${{ remote: remoteLabel }}`
        : machine.inbound === "connected_both"
          ? gt`Connected here over Local network and ${{ remote: remoteLabel }}`
          : machine.inbound === "connected_unknown"
            ? gt`Connected here`
            : null;

  const version = environment?.serverConfig?.environment.serverVersion ?? null;
  const serverFailure =
    machine.server !== null
      ? serverUpdates.failures[updateFailureKey(machine.server.instanceId)]
      : undefined;

  return (
    <div className="space-y-6">
      <SubViewHeader
        title={machine.label}
        onBack={onBack}
        actions={
          <>
            {canManage && machine.controller !== null ? (
              <Button
                size="xs"
                variant="destructive-outline"
                disabled={commandDisabled}
                onClick={() =>
                  void onRunCommand(
                    { _tag: "revokeController", controllerId: machine.controller!.controllerId },
                    machine.server === null ? onBack : undefined,
                  )
                }
              >
                {gt`Revoke`}
              </Button>
            ) : null}
            {canManage && machine.server !== null ? (
              <Button
                size="xs"
                variant="destructive-outline"
                disabled={commandDisabled}
                onClick={() =>
                  void onRunCommand(
                    { _tag: "forgetServer", instanceId: machine.server!.instanceId },
                    machine.controller === null ? onBack : undefined,
                  )
                }
              >
                {gt`Forget`}
              </Button>
            ) : null}
          </>
        }
      />

      {commandFailure ? (
        <p role="alert" className="px-3 text-xs text-destructive sm:px-4">
          {commandFailure}
        </p>
      ) : null}

      {/* Identity & Connection Hero */}
      <div className="mx-3 flex flex-wrap items-center justify-between gap-4 rounded-xl border border-border bg-muted/20 p-3.5 sm:mx-4">
        <div className="flex min-w-0 items-start gap-3">
          <MeshDeviceIcon
            kind={machine.deviceKind}
            aria-hidden
            className="mt-0.5 size-5 shrink-0 text-muted-foreground"
          />
          <div className="min-w-0 space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <h3
                className="truncate text-base font-medium text-foreground"
                dir={textDirection(machine.label)}
              >
                {machine.label}
              </h3>
              {version ? (
                <span className="font-chrome text-xs text-muted-foreground">v{version}</span>
              ) : null}
            </div>
            <div className="space-y-0.5 text-xs text-muted-foreground">
              {outboundLine ? <p>{outboundLine}</p> : null}
              {status !== null && machine.server !== null && machine.serverState !== "online" ? (
                <p>
                  <MeshServerPresenceText
                    status={status}
                    presence={presence}
                    instanceId={machine.server.instanceId}
                    environment={environment ?? undefined}
                  />
                </p>
              ) : null}
              {inboundLine ? <p>{inboundLine}</p> : null}
              {machine.controllerPresence !== null && machine.kind === "controller_only" ? (
                <div>
                  <MeshControllerPresenceText device={machine.controllerPresence} />
                </div>
              ) : null}
            </div>
          </div>
        </div>
        {environment !== null ? (
          <EnvironmentIconPickerBar
            environmentId={environment.environmentId}
            serverConfig={environment.serverConfig}
          />
        ) : null}
      </div>

      {environment?.entry.sessionOnly === true ? (
        <SessionOnlyNotice environmentId={environment.environmentId} />
      ) : null}
      {environment?.connection.versionSkew !== undefined ? (
        <VersionSkewNotice
          skew={environment.connection.versionSkew}
          serverUpdateAction={
            <MeshServerUpdateAction target={environment.entry.target} controller={serverUpdates} />
          }
        />
      ) : null}

      {/* Access & Fleet Sharing */}
      {status !== null && (machine.controller !== null || hasFleetSyncPeer) ? (
        <SettingsSection title={gt`Access & sharing`}>
          {machine.controller !== null ? (
            <SettingsRow
              title={gt`What ${{ name: machine.label }} may do here`}
              description={
                machine.controller.role === "control_fleet_sync"
                  ? gt`Full control. It can use this machine and sync with it.`
                  : machine.controller.role === "control"
                    ? gt`Full control. It can use this machine.`
                    : gt`Chat only. No terminals, files, previews or SSH on this machine.`
              }
              control={
                <MeshControllerAccess
                  status={status}
                  controller={machine.controller}
                  disabled={commandDisabled}
                />
              }
            />
          ) : null}
          {hasFleetSyncPeer && machine.fleetTransport !== null ? (
            <div className="px-3 py-3 text-xs text-muted-foreground sm:px-4">
              <FleetPeerSync transport={machine.fleetTransport} />
            </div>
          ) : null}
        </SettingsSection>
      ) : null}

      {/* Agent links — lazily queried ONLY while this machine's detail view is open */}
      {environment !== null && canShowAgentLinks ? (
        <MachineAgentLinks
          environmentId={environment.environmentId}
          machineLabel={machine.label}
          isSearchTarget={isFirstPeerLinkHost}
        />
      ) : null}

      {/* Noli update status for this machine */}
      {machine.kind === "this_machine" ? (
        showOwnUpdateSection ? (
          <SettingsSection title={gt`Noli`}>
            <SettingsRow
              title={gt`This machine`}
              status={<OwnUpdate controller={serverUpdates} />}
            />
          </SettingsSection>
        ) : null
      ) : machine.server !== null && mayUpdatePaired && primaryEnvironmentId !== null ? (
        <SettingsSection title={gt`Noli`}>
          <SettingsRow
            title={machine.label}
            status={
              <>
                <MeshServerUpdateText result={pairedUpdateResult} asked={pairedUpdateAsked} />
                {serverFailure ? (
                  <span role="alert" className="block text-destructive">
                    {serverFailure}
                  </span>
                ) : null}
              </>
            }
            control={
              meshUpdateOffered(pairedUpdateResult) ? (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={serverUpdates.pending}
                  onClick={() => void serverUpdates.start([machine.server!.instanceId])}
                >
                  {gt({ context: "verb, installs a newer version" })`Update`}
                </Button>
              ) : null
            }
          />
        </SettingsSection>
      ) : null}

      {/* Managed tools on this machine */}
      {environment !== null ? (
        <MachineToolsPanel
          environmentId={environment.environmentId}
          machineLabel={machine.label}
          fleet={fleet}
          onInstallForMachine={() => onInstallForMachine(environment.environmentId)}
        />
      ) : null}
    </div>
  );
}

function RemoteAccessView({
  status,
  disabled,
  commandFailure,
  onRunCommand,
  onBack,
}: {
  readonly status: MeshStatus;
  readonly disabled: boolean;
  readonly commandFailure: string | null;
  readonly onRunCommand: (command: MeshCommand, onSuccess?: () => void) => Promise<void>;
  readonly onBack: () => void;
}) {
  const gt = useGT();
  const tailscale = status.tailscale;
  const lan = status.lan;
  const controlUrlId = useId();
  const authKeyId = useId();
  const [controlDraft, setControlDraft] = useState<{
    readonly value: string;
    readonly forControlUrl: string;
  } | null>(null);
  const [controlError, setControlError] = useState<string | null>(null);
  const [authKeyDraft, setAuthKeyDraft] = useState<{
    readonly value: string;
    readonly forControlUrl: string;
  } | null>(null);
  const [authKeyError, setAuthKeyError] = useState<string | null>(null);

  const savedControlUrl = tailscale?.controlUrl ?? "";
  const host = controlServerHost(savedControlUrl);
  const savedProvider: "tailscale" | "headscale" = host !== null ? "headscale" : "tailscale";
  const [pickedProvider, setPickedProvider] = useState<{
    readonly provider: "tailscale" | "headscale";
    readonly forSaved: "tailscale" | "headscale";
  } | null>(null);
  const activeProvider =
    pickedProvider !== null && pickedProvider.forSaved === savedProvider
      ? pickedProvider.provider
      : savedProvider;

  const activeControlDraft =
    controlDraft !== null && controlDraft.forControlUrl === savedControlUrl
      ? controlDraft.value
      : null;
  const shownControlUrl = activeControlDraft ?? savedControlUrl;
  const canonicalControlDraft =
    activeControlDraft === null ? null : normalizeMeshControlUrl(activeControlDraft.trim());
  const hasUnsavedHeadscaleUrl =
    savedProvider === "headscale" &&
    activeControlDraft !== null &&
    (canonicalControlDraft === null || canonicalControlDraft !== savedControlUrl);
  const activeAuthKeyDraft =
    authKeyDraft !== null && authKeyDraft.forControlUrl === savedControlUrl
      ? authKeyDraft.value
      : "";
  const safeAuthUrl =
    tailscale?.authUrl && isSafeMeshAuthUrl(tailscale.authUrl, tailscale.controlUrl)
      ? tailscale.authUrl
      : null;
  const desktopPlatform =
    typeof window === "undefined" ? undefined : window.desktopBridge?.getClientPlatform();

  const selectProvider = (provider: "tailscale" | "headscale") => {
    setPickedProvider({ provider, forSaved: savedProvider });
    if (controlDraft !== null && controlDraft.forControlUrl !== savedControlUrl) {
      setControlDraft(null);
    }
    setControlError(null);
    setAuthKeyError(null);
  };

  const switchToTailscale = () => {
    setControlError(null);
    setAuthKeyError(null);
    void onRunCommand({ _tag: "setControlServer", controlUrl: "" }, () => {
      setControlDraft(null);
      setAuthKeyDraft(null);
    });
  };

  const saveHeadscaleServer = () => {
    const trimmed = shownControlUrl.trim();
    if (!trimmed) {
      setControlError(gt`Enter your Headscale server URL.`);
      return;
    }
    const canonical = normalizeMeshControlUrl(trimmed);
    if (canonical === null || canonical === "") {
      setControlError(gt`Enter a valid HTTPS Headscale server URL.`);
      return;
    }
    setControlError(null);
    setAuthKeyError(null);
    void onRunCommand({ _tag: "setControlServer", controlUrl: canonical }, () => {
      setAuthKeyDraft(null);
      if (canonical === savedControlUrl) setControlDraft(null);
    });
  };

  const connectWithAuthKey = () => {
    if (hasUnsavedHeadscaleUrl) return;
    const trimmed = activeAuthKeyDraft.trim();
    if (!trimmed) {
      setAuthKeyError(gt`Enter a pre-auth key.`);
      return;
    }
    if (trimmed.startsWith("tskey-client-")) {
      setAuthKeyError(gt`OAuth client secrets are not supported here. Use a pre-auth key.`);
      return;
    }
    setAuthKeyError(null);
    void onRunCommand({ _tag: "enableWithAuthKey", authKey: Redacted.make(trimmed) }, () => {
      setAuthKeyDraft(null);
    });
  };

  const connectionStateLabel =
    tailscale?.state === "online"
      ? gt`Connected`
      : tailscale?.state === "needs_login"
        ? gt`Sign in required`
        : tailscale?.state === "needs_approval"
          ? gt`Waiting for network administrator approval.`
          : tailscale?.state === "starting"
            ? gt`Starting`
            : gt`Not connected`;

  const cardStatusBadge = (provider: "tailscale" | "headscale") => {
    if (tailscale === undefined || savedProvider !== provider) return null;
    if (tailscale.state === "online") {
      return (
        <span className="shrink-0 font-chrome text-xs text-success-foreground">{gt`Connected`}</span>
      );
    }
    if (tailscale.state === "needs_login") {
      return (
        <span className="shrink-0 font-chrome text-xs text-(--instrument-warn)">{gt`Sign in`}</span>
      );
    }
    if (tailscale.state === "needs_approval") {
      return (
        <span className="shrink-0 font-chrome text-xs text-(--instrument-warn)">{gt`Pending`}</span>
      );
    }
    if (tailscale.state === "starting") {
      return (
        <span className="shrink-0 font-chrome text-xs text-muted-foreground">{gt`Starting`}</span>
      );
    }
    return null;
  };

  const signInControl = (controlDisabled: boolean) => {
    if (tailscale === undefined) return null;
    if (tailscale.state === "needs_login" && safeAuthUrl !== null) {
      return (
        <Button
          size="sm"
          variant="outline"
          disabled={controlDisabled}
          onClick={() => void ensureLocalApi().shell.openExternal(safeAuthUrl)}
        >
          {gt`Sign in`}
        </Button>
      );
    }
    if (tailscale.state === "disabled" || tailscale.state === "error") {
      return (
        <Button
          size="sm"
          variant="outline"
          disabled={disabled || controlDisabled}
          onClick={() => void onRunCommand({ _tag: "signInTailscale" })}
        >
          {gt`Sign in`}
        </Button>
      );
    }
    return null;
  };

  const authKeyForm = (formDisabled: boolean) =>
    tailscale !== undefined &&
    tailscale.state !== "online" &&
    tailscale.state !== "needs_approval" ? (
      <div className="space-y-1.5 border-t border-border/50 px-3 py-3 sm:px-4">
        <label htmlFor={authKeyId} className="block text-xs font-medium text-foreground">
          {gt`Pre-auth key`}
        </label>
        <div className="flex flex-wrap items-center gap-2">
          <Input
            id={authKeyId}
            type="password"
            dir="ltr"
            autoComplete="off"
            className="max-w-md"
            placeholder="tskey-auth-…"
            value={activeAuthKeyDraft}
            disabled={disabled || formDisabled}
            onChange={(event) => {
              setAuthKeyDraft({ value: event.target.value, forControlUrl: savedControlUrl });
              setAuthKeyError(null);
            }}
          />
          <Button
            size="sm"
            variant="outline"
            disabled={disabled || formDisabled || activeAuthKeyDraft.trim().length === 0}
            onClick={connectWithAuthKey}
          >
            {gt`Connect with key`}
          </Button>
        </div>
        {authKeyError ? (
          <p role="alert" className="text-xs text-destructive">
            {authKeyError}
          </p>
        ) : null}
      </div>
    ) : null;

  return (
    <div className="space-y-6">
      <SubViewHeader
        title={gt`Remote access`}
        onBack={onBack}
        actions={
          tailscale?.enabled ? (
            <Button
              size="xs"
              variant="destructive-outline"
              disabled={disabled}
              onClick={() => void onRunCommand({ _tag: "tailscaleSignOut" })}
            >
              {host ? gt`Sign out of ${{ host }}` : gt`Sign out of Tailscale`}
            </Button>
          ) : null
        }
      />

      {commandFailure ? (
        <p role="alert" className="px-3 text-xs text-destructive sm:px-4">
          {commandFailure}
        </p>
      ) : null}

      {tailscale !== undefined ? (
        <SettingsSection title={gt`Tailscale or Headscale`}>
          <div className="grid grid-cols-1 gap-2 px-3 py-3 sm:grid-cols-2 sm:px-4">
            <button
              type="button"
              aria-pressed={activeProvider === "tailscale"}
              disabled={disabled}
              onClick={() => selectProvider("tailscale")}
              className={cn(
                "flex items-center gap-3 rounded-xl border px-3 py-2.5 text-left transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) disabled:pointer-events-none disabled:opacity-60",
                activeProvider === "tailscale"
                  ? "border-(--instrument-lit) bg-(--instrument-lit)/8"
                  : "border-border bg-background hover:bg-muted/40",
              )}
            >
              <TailscaleIcon className="size-5 shrink-0 text-foreground" />
              <span className="min-w-0 flex-1">
                <span className="block text-sm font-medium text-foreground">Tailscale</span>
                <span className="block truncate text-xs text-muted-foreground">tailscale.com</span>
              </span>
              {cardStatusBadge("tailscale")}
            </button>

            <button
              type="button"
              aria-pressed={activeProvider === "headscale"}
              disabled={disabled}
              onClick={() => selectProvider("headscale")}
              className={cn(
                "flex items-center gap-3 rounded-xl border px-3 py-2.5 text-left transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) disabled:pointer-events-none disabled:opacity-60",
                activeProvider === "headscale"
                  ? "border-(--instrument-lit) bg-(--instrument-lit)/8"
                  : "border-border bg-background hover:bg-muted/40",
              )}
            >
              <ServerIcon className="size-5 shrink-0 text-foreground" aria-hidden />
              <span className="min-w-0 flex-1">
                <span className="block text-sm font-medium text-foreground">{gt`Headscale`}</span>
                <span className="block truncate text-xs text-muted-foreground" dir="ltr">
                  {host ?? gt`Self-hosted control server`}
                </span>
              </span>
              {cardStatusBadge("headscale")}
            </button>
          </div>

          {activeProvider === "tailscale" ? (
            savedProvider === "tailscale" ? (
              <>
                <SettingsRow
                  title="Tailscale"
                  description={connectionStateLabel}
                  status={
                    tailscale.error ? (
                      <span role="alert" className="block text-destructive">
                        {tailscale.error}
                      </span>
                    ) : null
                  }
                  control={signInControl(false)}
                />
                {authKeyForm(false)}
              </>
            ) : (
              <SettingsRow
                title={gt`Switch to Tailscale`}
                description={gt`Currently using Headscale (${{ host: host ?? "" }}). Switching disconnects Headscale so you can sign in with Tailscale.`}
                control={
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={disabled}
                    onClick={switchToTailscale}
                  >
                    {gt`Use Tailscale`}
                  </Button>
                }
              />
            )
          ) : (
            <>
              <div className="space-y-1.5 border-t border-border/50 px-3 py-3 sm:px-4">
                <label htmlFor={controlUrlId} className="block text-xs font-medium text-foreground">
                  {gt`Headscale server URL`}
                </label>
                {savedProvider === "tailscale" ? (
                  <p className="text-xs text-muted-foreground">
                    {tailscale.state === "online"
                      ? gt`Saving disconnects Tailscale so you can sign in or connect with a pre-auth key on Headscale.`
                      : gt`Save your Headscale server URL to sign in or connect with a pre-auth key.`}
                  </p>
                ) : null}
                <div className="flex flex-wrap items-center gap-2">
                  <Input
                    id={controlUrlId}
                    dir="ltr"
                    className="max-w-md"
                    placeholder="https://headscale.example.com"
                    value={shownControlUrl}
                    disabled={disabled}
                    onChange={(event) => {
                      setControlDraft({
                        value: event.target.value,
                        forControlUrl: savedControlUrl,
                      });
                      setControlError(null);
                    }}
                  />
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={disabled}
                    onClick={saveHeadscaleServer}
                  >
                    {gt`Save server`}
                  </Button>
                </div>
                {controlError ? (
                  <p role="alert" className="text-xs text-destructive">
                    {controlError}
                  </p>
                ) : null}
              </div>

              {savedProvider === "headscale" ? (
                <>
                  <SettingsRow
                    title={host ?? gt`Headscale`}
                    description={
                      hasUnsavedHeadscaleUrl
                        ? gt`Save the new Headscale server URL before signing in.`
                        : connectionStateLabel
                    }
                    status={
                      tailscale.error ? (
                        <span role="alert" className="block text-destructive">
                          {tailscale.error}
                        </span>
                      ) : null
                    }
                    control={signInControl(hasUnsavedHeadscaleUrl)}
                  />
                  {authKeyForm(hasUnsavedHeadscaleUrl)}
                </>
              ) : null}
            </>
          )}
        </SettingsSection>
      ) : null}

      {lan !== undefined ? (
        <SettingsSection title={gt`Trusted local networks`}>
          {lan.trustedNetworks.length === 0 ? (
            <SettingsRow
              title={gt`No trusted networks`}
              description={gt`Networks you allow for local discovery appear here.`}
            />
          ) : (
            lan.trustedNetworks.map((network) => (
              <SettingsRow
                key={network.id}
                title={
                  network.label && network.label !== network.subnet ? network.label : network.subnet
                }
                description={
                  network.label && network.label !== network.subnet ? (
                    <span dir="ltr" className="font-chrome">
                      {network.subnet}
                    </span>
                  ) : undefined
                }
                control={
                  <Button
                    size="xs"
                    variant="destructive-outline"
                    disabled={disabled}
                    onClick={() =>
                      void onRunCommand({ _tag: "forgetNetwork", networkId: network.id })
                    }
                  >
                    {gt`Forget`}
                  </Button>
                }
              />
            ))
          )}
          {desktopPlatform === "darwin" ? (
            <SettingsRow
              title={gt`macOS Local Network permission`}
              description={gt`Open System Settings if other machines on your network cannot reach this Mac.`}
              control={
                <Button
                  size="sm"
                  variant="outline"
                  onClick={() => void ensureLocalApi().shell.openSystemSettings("local-network")}
                >
                  {gt`Open Local Network settings`}
                </Button>
              }
            />
          ) : null}
          {desktopPlatform === "win32" ? (
            <SettingsRow
              title={gt`Windows Defender Firewall`}
              description={gt`If another machine cannot reach this PC over Local network, allow Noli Mesh on Private networks in Windows Defender Firewall.`}
            />
          ) : null}
        </SettingsSection>
      ) : null}
    </div>
  );
}

/**
 * Unified Settings → Noli Mesh page: spatial Network map, 1-entry-per-machine roster,
 * consolidated Updates & tools, and zero-accordion breadcrumb drill-in views.
 */
export function MeshSettings() {
  const gt = useGT();
  const setting = useSearchableSetting();
  const searchTargetId = useSettingsSearchTargetId();
  const locationState = useLocation({ select: (location) => location.state });
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const { environments } = useEnvironments();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const peerLinkHosts = usePeerLinkHosts();
  const status = AsyncResult.getOrElse(
    useAtomValue(meshStatusAtomFor(primaryEnvironmentId)),
    () => null,
  );
  const canManage = useEnvironmentScope(primaryEnvironmentId, AuthAccessWriteScope);
  const fleetView = useFleetView(primaryEnvironmentId);
  const presence = useMeshPresence();
  const windowOwner = useAtomValue(meshPairingWindowOwnerAtom);
  const { pending, failure, clearFailure, run } = useMeshCommand();
  const describeState = useDescribeMeshState();
  const serverUpdates = useMeshServerUpdate(primaryEnvironmentId);

  // Latch explicit Source Control → Install intent synchronously on initial render before clearTargetHash wipes location.state.
  const [view, setView] = useState<MeshSettingsView>(() => {
    const intent = locationState?.installManagedTool;
    if (intent !== undefined) {
      return {
        kind: "install-tool",
        preselectedMachine: intent.machine,
        ...(intent.tool === undefined ? {} : { preselectedTool: intent.tool }),
      };
    }
    return { kind: "overview" };
  });
  const [filteredToolMachine, setFilteredToolMachine] = useState<EnvironmentId | null>(
    () => locationState?.installManagedTool?.machine ?? null,
  );
  const [lastSearchTarget, setLastSearchTarget] = useState<string | null>(searchTargetId);
  const [linkedPending, setLinkedPending] = useState(
    () => searchTargetId === "linked-environments",
  );

  const navigateView = (next: MeshSettingsView) => {
    clearFailure();
    setLinkedPending(false);
    setView(next);
  };

  const viewKey =
    view.kind === "machine"
      ? `machine:${view.id}`
      : view.kind === "tool"
        ? `tool:${view.tool}`
        : view.kind;
  const prevViewKeyRef = useRef(viewKey);
  const clearFailureRef = useRef(clearFailure);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- keep latest clearFailure callback readable from view transition effect
  useEffect(() => {
    clearFailureRef.current = clearFailure;
  });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- invalidate in-flight Mesh commands on every view transition (including search/reset transitions)
  useEffect(() => {
    if (prevViewKeyRef.current !== viewKey) {
      prevViewKeyRef.current = viewKey;
      clearFailureRef.current();
    }
  }, [viewKey]);

  const fleet = useManagedToolsFleet();
  const unifiedMachines = buildUnifiedMachines({
    environments,
    primaryEnvironmentId,
    status,
    presence,
    fleetView,
  });

  const isIpc9 = isMeshIpc9(status);
  const lanOnline = isIpc9 && status?.lan?.state === "online";
  const pairingWindowUntilMs = status?.lan?.pairingWindowUntilMs ?? null;
  const pairingWindowExpired = useDeadlinePassed(pairingWindowUntilMs);
  const manualWindow = useManualLanPairingWindow(
    status !== null &&
      status.available &&
      status.state === "online" &&
      isIpc9 &&
      lanOnline &&
      canManage,
    pairingWindowUntilMs,
  );

  const peerLinkHostIds = new Set(peerLinkHosts.map((host) => host.environmentId));
  const firstPeerLinkHostId = peerLinkHosts[0]?.environmentId ?? null;
  const firstPeerLinkMachine =
    firstPeerLinkHostId === null
      ? null
      : (unifiedMachines.find((m) => m.environment?.environmentId === firstPeerLinkHostId) ?? null);

  if (searchTargetId !== lastSearchTarget) {
    setLastSearchTarget(searchTargetId);
    if (searchTargetId === "linked-environments") {
      setLinkedPending(true);
    } else if (searchTargetId !== null) {
      setLinkedPending(false);
      setView({ kind: "overview" });
    }
  }
  if (linkedPending && firstPeerLinkMachine !== null) {
    setLinkedPending(false);
    setView({ kind: "machine", id: firstPeerLinkMachine.id });
  }

  const canShowPair =
    status !== null &&
    status.available &&
    status.state === "online" &&
    isMeshPairingHintInstanceId(status.instanceId) &&
    canManage;
  const canShowRemote = status !== null && status.available && isIpc9;
  const selectedMachine =
    view.kind === "machine"
      ? (unifiedMachines.find((candidate) => candidate.id === view.id) ?? null)
      : null;

  // Reset invalid drill-in state so restoring availability later never snaps back unexpectedly.
  if (
    (view.kind === "machine" && selectedMachine === null) ||
    (view.kind === "pair" && !canShowPair) ||
    (view.kind === "remote" && !canShowRemote)
  ) {
    setView({ kind: "overview" });
  }

  const disabled = pending || !canManage;
  const action = (label: string, command: MeshCommand, destructive = false) => (
    <Button
      size="sm"
      variant={destructive ? "destructive-outline" : "outline"}
      disabled={disabled}
      onClick={() => void run(command)}
    >
      {label}
    </Button>
  );

  if (view.kind === "machine" && selectedMachine !== null) {
    return (
      <MachineDetailView
        machine={selectedMachine}
        status={status}
        presence={presence}
        fleetView={fleetView}
        primaryEnvironmentId={primaryEnvironmentId}
        canManage={canManage}
        commandDisabled={disabled}
        commandFailure={failure}
        canShowAgentLinks={
          selectedMachine.environment !== null &&
          peerLinkHostIds.has(selectedMachine.environment.environmentId)
        }
        isFirstPeerLinkHost={
          selectedMachine.environment !== null &&
          selectedMachine.environment.environmentId === firstPeerLinkHostId
        }
        fleet={fleet}
        serverUpdates={serverUpdates}
        onRunCommand={run}
        onBack={() => navigateView({ kind: "overview" })}
        onInstallForMachine={(environmentId) =>
          navigateView({ kind: "install-tool", preselectedMachine: environmentId })
        }
      />
    );
  }

  if (view.kind === "tool") {
    const toolDisplayLabel =
      fleet.machines
        .flatMap((machine) => machine.state?.tools ?? [])
        .find((entry) => entry.tool === view.tool)?.label ?? view.tool;
    return (
      <div className="space-y-6">
        <SubViewHeader title={toolDisplayLabel} onBack={() => navigateView({ kind: "overview" })} />
        <ToolDetailView tool={view.tool} fleet={fleet} />
      </div>
    );
  }

  if (view.kind === "install-tool") {
    return (
      <SettingsSearchTarget id="managed-tools">
        <div className="space-y-6">
          <SubViewHeader
            title={gt`Install tool`}
            onBack={() => navigateView({ kind: "overview" })}
          />
          <InstallToolView
            fleet={fleet}
            {...(view.preselectedMachine ? { preselectedMachine: view.preselectedMachine } : {})}
            {...(view.preselectedTool ? { preselectedTool: view.preselectedTool } : {})}
            onDone={(installedTool) =>
              navigateView(
                installedTool === undefined
                  ? { kind: "overview" }
                  : { kind: "tool", tool: installedTool },
              )
            }
          />
        </div>
      </SettingsSearchTarget>
    );
  }

  if (view.kind === "noli-updates") {
    return (
      <div className="space-y-6">
        <SubViewHeader title={gt`Noli updates`} onBack={() => navigateView({ kind: "overview" })} />
        <NoliUpdatesDetailView status={status} serverUpdates={serverUpdates} />
      </div>
    );
  }

  if (view.kind === "update-settings") {
    return (
      <div className="space-y-6">
        <SubViewHeader
          title={gt`Update settings`}
          onBack={() => navigateView({ kind: "overview" })}
        />
        <UpdateSettingsView fleet={fleet} />
      </div>
    );
  }

  if (view.kind === "pair" && canShowPair) {
    return (
      <div className="space-y-6">
        <SubViewHeader title={gt`Pair`} onBack={() => navigateView({ kind: "overview" })} />
        <SettingsSection title={gt`Pair a device`}>
          <MeshPairingPanel
            key={status.instanceId}
            instanceId={status.instanceId}
            ipc9={isIpc9}
            lanOnline={lanOnline}
            pairingWindowUntilMs={pairingWindowUntilMs}
            manualWindow={manualWindow}
          />
        </SettingsSection>
      </div>
    );
  }

  if (view.kind === "remote" && canShowRemote) {
    return (
      <RemoteAccessView
        status={status}
        disabled={disabled}
        commandFailure={failure}
        onRunCommand={run}
        onBack={() => navigateView({ kind: "overview" })}
      />
    );
  }

  const remoteLabel = remoteProviderLabel(status);
  const tailscaleOnline = isIpc9 && status?.tailscale?.state === "online";
  const discoverCommand: MeshCommand =
    isIpc9 && !tailscaleOnline && lanOnline ? { _tag: "discoverLan" } : { _tag: "discover" };
  const canShowOverflow =
    status !== null &&
    status.available &&
    canManage &&
    (status.enabled || status.tailscale?.enabled === true);
  const showManualPairingStrip =
    status !== null &&
    status.available &&
    isIpc9 &&
    lanOnline &&
    pairingWindowUntilMs !== null &&
    !pairingWindowExpired &&
    windowOwner?.owner !== "qr";
  const manualWindowUntil =
    showManualPairingStrip && pairingWindowUntilMs !== null
      ? formatShortTimestamp(new Date(pairingWindowUntilMs).toISOString(), timestampFormat)
      : null;
  const rawLegacyAuthUrl = status !== null && !isIpc9 ? status.authUrl : null;
  const safeLegacyAuthUrl =
    rawLegacyAuthUrl && isSafeMeshAuthUrl(rawLegacyAuthUrl, "") ? rawLegacyAuthUrl : null;

  return (
    <>
      {/* Section 1: Network (Spatial Map + dynamic pairing / discovery / conflicts) */}
      <SettingsSection
        id={setting("connections-mesh").id}
        title={gt`Network`}
        variant="plain"
        headerAction={
          status === null || !status.available ? null : (
            <div className="flex flex-wrap items-center justify-end gap-1.5">
              {status.state === "online" ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={disabled}
                  onClick={() => void run(discoverCommand)}
                >
                  {gt`Find machines`}
                </Button>
              ) : null}
              {status.state === "online" &&
              isMeshPairingHintInstanceId(status.instanceId) &&
              canManage ? (
                <Button size="xs" variant="outline" onClick={() => navigateView({ kind: "pair" })}>
                  {gt`Pair`}
                </Button>
              ) : null}
              {!status.enabled ? (
                <Button size="xs" disabled={disabled} onClick={() => void run({ _tag: "connect" })}>
                  {gt`Turn on Noli Mesh`}
                </Button>
              ) : null}
              {canShowOverflow ? (
                <Menu>
                  <MenuTrigger
                    render={
                      <Button
                        type="button"
                        variant="outline"
                        size="icon-xs"
                        aria-label={gt`More Noli Mesh actions`}
                      />
                    }
                  >
                    <EllipsisIcon className="size-3.5" />
                  </MenuTrigger>
                  <MenuPopup align="end">
                    {isIpc9 ? (
                      <MenuItem onClick={() => navigateView({ kind: "remote" })}>
                        <GlobeIcon className="size-3.5" />
                        {gt`Remote access (${{ remote: remoteLabel }})`}
                      </MenuItem>
                    ) : null}
                    {isIpc9 && status.tailscale?.enabled ? (
                      <MenuItem
                        variant="destructive"
                        disabled={disabled}
                        onClick={() => void run({ _tag: "tailscaleSignOut" })}
                      >
                        <LogOutIcon className="size-3.5" />
                        {remoteLabel === "Tailscale"
                          ? gt`Sign out of Tailscale`
                          : gt`Sign out of ${{ host: remoteLabel }}`}
                      </MenuItem>
                    ) : null}
                    {status.enabled ? (
                      <>
                        {isIpc9 ? <MenuSeparator /> : null}
                        <MenuItem
                          variant="destructive"
                          disabled={disabled}
                          onClick={() => void run({ _tag: "disconnect" })}
                        >
                          <BanIcon className="size-3.5" />
                          {gt`Turn off Noli Mesh`}
                        </MenuItem>
                      </>
                    ) : null}
                  </MenuPopup>
                </Menu>
              ) : null}
            </div>
          )
        }
      >
        <div className="space-y-3 px-3 sm:px-4">
          {(failure ?? manualWindow.error) ? (
            <p role="alert" className="text-xs text-destructive">
              {failure ?? manualWindow.error}
            </p>
          ) : null}

          {status === null || !status.available ? (
            <div className="rounded-xl border border-border/60 px-3 py-3 text-xs text-muted-foreground">
              {status === null
                ? gt`Checking Noli Mesh…`
                : (status.error ?? gt`The Noli Mesh helper is not running on this machine.`)}
            </div>
          ) : (
            <>
              {status.state === "error" && status.error ? (
                <p role="alert" className="text-xs text-destructive">
                  {status.error}
                </p>
              ) : null}

              {!isIpc9 ? (
                <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-border/60 px-3 py-2.5 text-xs">
                  <span className="text-muted-foreground">{describeState(status)}</span>
                  {status.state === "needs_login" && safeLegacyAuthUrl !== null ? (
                    <Button
                      size="xs"
                      onClick={() => void ensureLocalApi().shell.openExternal(safeLegacyAuthUrl)}
                    >
                      <T>Sign in</T>
                    </Button>
                  ) : null}
                </div>
              ) : null}

              {showManualPairingStrip && manualWindowUntil !== null ? (
                <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-success/50 bg-success/8 px-3 py-2 text-xs">
                  <span className="inline-flex items-center gap-2 text-foreground">
                    <WifiIcon className="size-3.5 text-success-foreground" aria-hidden />
                    {gt`Local pairing window open until ${{ time: manualWindowUntil }}.`}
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

              <MeshMap
                status={status}
                machines={unifiedMachines}
                fleetView={fleetView}
                commandDisabled={disabled}
                onRunCommand={run}
                onSelectMachine={(id) => navigateView({ kind: "machine", id })}
                onOpenRemote={() => navigateView({ kind: "remote" })}
              />
            </>
          )}
        </div>

        {/* Dynamic pairing requests, discovered unpaired peers & fleet conflicts (zero height when empty) */}
        {status !== null && status.available ? (
          <div className="divide-y divide-border/50">
            <MeshPairingRequests
              status={status}
              action={action}
              canReview={canManage}
              buttonSize="sm"
              row={SettingsRow}
            />
            <MeshPeerRows status={status} action={action} row={SettingsRow} />
            <FleetConflictRows />
          </div>
        ) : null}
      </SettingsSection>

      {/* Section 2: Unified Machines (1 entry per machine, click to drill in) */}
      {unifiedMachines.length > 0 ? (
        <SettingsSection id={setting("connections-environment").id} title={gt`Machines`}>
          {unifiedMachines.map((machine) => {
            const dimmed =
              machine.kind === "wsl"
                ? machine.environment?.connection.phase !== "connected"
                : machine.kind !== "this_machine" && machine.mapZone === "inactive";
            const env = machine.environment;
            const hasUrgentBelow =
              env?.entry.sessionOnly === true ||
              env?.connection.versionSkew !== undefined ||
              (primaryEnvironmentId !== null && machine.keyChangedPeers.length > 0);
            return (
              <div key={machine.id} className="px-3 sm:px-4">
                <button
                  type="button"
                  onClick={() => navigateView({ kind: "machine", id: machine.id })}
                  className="flex w-full items-center justify-between gap-3 py-2.5 text-left transition-colors hover:bg-muted/30 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
                >
                  <span
                    className={cn(
                      "flex min-w-0 flex-1 items-center gap-2.5",
                      dimmed && "opacity-64",
                    )}
                  >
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
                    {machine.kind === "this_machine" ? (
                      <Badge variant="outline" size="sm">
                        {gt`This machine`}
                      </Badge>
                    ) : machine.kind === "controller_only" ? (
                      <Badge variant="outline" size="sm">
                        {gt`Controller`}
                      </Badge>
                    ) : null}
                  </span>
                  <span className="flex shrink-0 items-center gap-3">
                    <MachineTransportBadge machine={machine} status={status} presence={presence} />
                    <ChevronRightIcon className="size-3.5 text-muted-foreground" aria-hidden />
                  </span>
                </button>
                {hasUrgentBelow ? (
                  <div className="space-y-2 pb-2.5 ps-6">
                    {env?.entry.sessionOnly === true ? (
                      <SessionOnlyNotice environmentId={env.environmentId} />
                    ) : null}
                    {env?.connection.versionSkew !== undefined ? (
                      <VersionSkewNotice
                        skew={env.connection.versionSkew}
                        serverUpdateAction={
                          <MeshServerUpdateAction
                            target={env.entry.target}
                            controller={serverUpdates}
                          />
                        }
                      />
                    ) : null}
                    {primaryEnvironmentId !== null ? (
                      <KeyChangedAlert environmentId={primaryEnvironmentId} machine={machine} />
                    ) : null}
                  </div>
                ) : null}
              </div>
            );
          })}
        </SettingsSection>
      ) : null}

      {/* Section 3: Updates & tools (consolidated Noli + managed tools, moved from About) */}
      <UpdatesAndToolsOverviewSection
        status={status}
        fleet={fleet}
        serverUpdates={serverUpdates}
        filteredMachineId={filteredToolMachine}
        onClearMachineFilter={() => setFilteredToolMachine(null)}
        onOpenNoliUpdates={() => navigateView({ kind: "noli-updates" })}
        onOpenTool={(tool) => navigateView({ kind: "tool", tool })}
        onOpenInstallTool={() => navigateView({ kind: "install-tool" })}
        onOpenUpdateSettings={() => navigateView({ kind: "update-settings" })}
      />
    </>
  );
}

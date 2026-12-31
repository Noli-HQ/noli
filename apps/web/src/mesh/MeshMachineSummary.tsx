import { useAtomValue } from "@effect/atom-react";
import { connectionStatusTitle } from "@noli/client-runtime/connection";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { MeshStatus } from "@noli/contracts/mesh";
import type { MeshPresence } from "@noli/contracts/meshPresence";
import { useGT, useMessages } from "gt-react";
import { GlobeIcon, WifiIcon } from "lucide-react";
import { useState } from "react";

import {
  remoteProviderLabel,
  type UnifiedMachineItem,
} from "~/components/settings/EnvironmentsModel.logic";
import { Button } from "~/components/ui/button";
import { SharedTooltipTrigger } from "~/components/ui/shared-tooltip";
import { cn } from "~/lib/utils";
import { fleet as fleetApi } from "~/mesh/fleet";
import { MeshControllerPresenceText, MeshServerPresenceText } from "~/mesh/MeshPresenceText";
import { useAtomCommand } from "~/state/use-atom-command";

/** Inline urgent key-changed prompt surfaced on collapsed machine rows for both transports. */
export function KeyChangedAlert({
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

/** Concise per-row transport and presence badge shared by Settings → Noli Mesh and First Run. */
export function MachineTransportBadge({
  machine,
  status,
  presence,
}: {
  readonly machine: UnifiedMachineItem;
  readonly status: MeshStatus | null;
  readonly presence: MeshPresence | null;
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

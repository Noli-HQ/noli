import { machineLookLabel } from "@noli/client-runtime/machine-icon-labels";
import { type EnvironmentPresentation } from "@noli/client-runtime/connection";
import { type KnownMachineIconId, knownMachineLook } from "@noli/contracts/machineIcons";
import type { MeshStatus } from "@noli/contracts/mesh";
import type {
  MeshControllerPresence,
  MeshDeviceRole,
  MeshPresence,
} from "@noli/contracts/meshPresence";
import { resolveMachineBadge, resolveMachineIcon } from "@noli/contracts/server";
import { useGT, useMessages } from "gt-react";
import { SmartphoneIcon, type LucideProps } from "lucide-react";

import { EnvironmentMachineIcon, MachineBadgedIcon } from "../components/EnvironmentMachineIcon";
import { RelativeTime } from "../components/RelativeTime";
import { Badge } from "../components/ui/badge";
import { cn } from "../lib/utils";
import { meshLastSeen, type MeshServerState, meshServerState } from "./presence.logic";

/** A paired device's icon, or a phone that names none. */
export type MeshDeviceKind = KnownMachineIconId | "phone";

export interface MeshDeviceLook {
  readonly deviceKind: MeshDeviceKind;
  readonly deviceBadge: KnownMachineIconId | null;
}

/** How an environment's own server shows itself. */
export const environmentDeviceLook = (
  environment: Pick<EnvironmentPresentation, "serverConfig"> | null | undefined,
): MeshDeviceLook => ({
  deviceKind: resolveMachineIcon(environment?.serverConfig ?? null),
  deviceBadge: resolveMachineBadge(environment?.serverConfig ?? null),
});

/**
 * The icon every surface shows for a paired device, always the one it shows for itself: a server
 * this machine uses by its config, like its environment everywhere else; a device that only uses
 * this one by the look it announced, else by what its session request named.
 */
export function meshDeviceLook(
  status: Pick<MeshStatus, "servers">,
  environment: EnvironmentPresentation | undefined,
  id: string,
  controller: Pick<MeshControllerPresence, "kind" | "machine" | "look"> | undefined,
): MeshDeviceLook {
  // A server that is offline still shows the look it announced as a controller, if it did.
  if (
    status.servers.some((server) => server.instanceId === id) &&
    (controller?.look === undefined || (environment?.serverConfig ?? null) !== null)
  ) {
    return environmentDeviceLook(environment);
  }
  const mobile = controller?.kind === "mobile";
  const look = knownMachineLook(controller?.look, mobile ? null : controller?.machine);
  // An older controller names no icon; it runs the desktop app.
  return look === null
    ? { deviceKind: mobile ? "phone" : "desktop", deviceBadge: null }
    : { deviceKind: look.icon, deviceBadge: look.badge };
}

export function MeshDeviceIcon({
  kind,
  ...props
}: LucideProps & { readonly kind: MeshDeviceKind }) {
  return kind === "phone" ? (
    <SmartphoneIcon {...props} />
  ) : (
    <EnvironmentMachineIcon kind={kind} {...props} />
  );
}

/** A device's icon with its badge, on the surfaces large enough for one. */
export function MeshDeviceBadgedIcon({
  device,
  size = "md",
  className,
}: {
  readonly device: MeshDeviceLook;
  readonly size?: "sm" | "md";
  readonly className?: string;
}) {
  const resolve = useMessages();
  return device.deviceKind === "phone" ? (
    <SmartphoneIcon
      aria-hidden
      className={cn("shrink-0", size === "sm" ? "size-5" : "size-6", className)}
    />
  ) : (
    <MachineBadgedIcon
      kind={device.deviceKind}
      badge={device.deviceBadge}
      size={size}
      label={machineLookLabel({ icon: device.deviceKind, badge: device.deviceBadge }, resolve)}
      className={className}
    />
  );
}

function MeshServerStateText({ state }: { readonly state: MeshServerState }) {
  const gt = useGT();
  switch (state) {
    case "online":
      return gt`Online.`;
    case "mesh_off":
      return gt`Offline. Noli Mesh is off on this machine.`;
    case "not_answering":
      return gt`Offline. It is not answering on Noli Mesh.`;
    case "needs_update":
      return gt`Offline. One of the two machines needs an update.`;
    case "not_discovered":
      return gt`Not in the latest discovery.`;
    case "connecting":
      return gt`Connecting…`;
  }
}

/** Whether a paired server is online and, when it is not, the one reason why. */
export function MeshServerPresenceText({
  status,
  presence,
  instanceId,
  environment,
}: {
  readonly status: MeshStatus;
  readonly presence: MeshPresence | null;
  readonly instanceId: string;
  readonly environment: EnvironmentPresentation | undefined;
}) {
  const gt = useGT();
  const state = meshServerState(
    status,
    presence,
    instanceId,
    environment?.connection.phase ?? null,
  );
  const lastReachedMs =
    presence?.servers.find((server) => server.instanceId === instanceId)?.lastReachedMs ?? null;
  return (
    <>
      <MeshServerStateText state={state} />
      {state === "online" || lastReachedMs === null ? null : (
        <>
          {" "}
          {gt`Last answered`} <RelativeTime timestamp={new Date(lastReachedMs).toISOString()} />
        </>
      )}
    </>
  );
}

function MeshRoleChip({ role }: { readonly role: MeshDeviceRole }) {
  const gt = useGT();
  const label =
    role === "server_capable"
      ? gt({ context: "Mesh device role: runs a Noli server" })`Server`
      : role === "client_only"
        ? gt({ context: "Mesh device role: controls servers and runs none" })`Controller only`
        : gt({ context: "Mesh device role: not yet known" })`Client`;
  return (
    <Badge variant="outline" size="sm">
      {label}
    </Badge>
  );
}

/** A controller's role, when it was last here, and the app it named. */
export function MeshControllerPresenceText({
  device,
}: {
  readonly device: MeshControllerPresence;
}) {
  const gt = useGT();
  const seen = meshLastSeen(device);
  return (
    <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
      <MeshRoleChip role={device.role} />
      <span>
        {seen._tag === "connected" ? (
          gt`Connected now`
        ) : seen._tag === "never" ? (
          gt`Not connected since pairing`
        ) : (
          <>
            {gt`Last seen`} <RelativeTime timestamp={new Date(seen.atMs).toISOString()} />
          </>
        )}
      </span>
      {device.app === null ? null : <span>{device.app}</span>}
    </span>
  );
}

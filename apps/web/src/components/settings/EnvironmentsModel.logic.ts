import { meshInstanceId } from "@noli/client-runtime/connection";
import {
  type FleetPeerStatus,
  type FleetView,
  fleetMachineTransports,
} from "@noli/contracts/fleet";
import type { MeshController, MeshPairedServer, MeshPeer, MeshStatus } from "@noli/contracts/mesh";
import type { MeshControllerPresence, MeshPresence } from "@noli/contracts/meshPresence";
import { resolveEnvironmentMachineKind } from "@noli/contracts/server";

import { isDesktopLocalConnectionTarget } from "~/connection/desktopLocal";
import type { MeshDeviceKind } from "~/mesh/MeshPresenceText";
import { meshDeviceKind } from "~/mesh/MeshPresenceText";
import {
  type MeshServerState,
  meshControllerPresence,
  meshServerState,
} from "~/mesh/presence.logic";
import type { EnvironmentPresentation } from "~/state/environments";
import { settingsScopeEnvironmentLabel } from "./settingsScopeAxis";

/** Whether `status` carries IPC 9 sub-states (`lan`, `tailscale`, per-peer `transports`). */
export function isMeshIpc9(
  status: Pick<MeshStatus, "ipcVersion" | "tailscale" | "lan"> | null | undefined,
): boolean {
  if (status == null) return false;
  return (
    (status.ipcVersion ?? 8) >= 9 || status.tailscale !== undefined || status.lan !== undefined
  );
}

/** Extracts `host` (hostname + optional port) from a custom control server URL, or null for Tailscale. */
export function controlServerHost(controlUrl: string): string | null {
  if (!controlUrl) return null;
  try {
    return new URL(controlUrl).host || null;
  } catch {
    return null;
  }
}

/** Visual remote network name: Tailscale by default, or the Headscale server host. */
export function remoteProviderLabel(
  status: Pick<MeshStatus, "tailscale"> | null | undefined,
): string {
  return controlServerHost(status?.tailscale?.controlUrl ?? "") ?? "Tailscale";
}

/**
 * Discovered outbound paths to a paired server (`peer.transports`). Kept strictly separate from
 * connection phase and observed inbound ingress sockets so we never claim more than the wire proves.
 */
export type OutboundRouteAvailability =
  | "lan_only"
  | "remote_only"
  | "lan_and_remote"
  | "legacy_remote"
  | "unknown";

/** Live incoming socket transport(s) verified by the helper preface at this server's ingress. */
export type InboundSocketObservation =
  | "disconnected"
  | "connected_lan"
  | "connected_remote"
  | "connected_both"
  | "connected_unknown";

export type UnifiedMachineKind =
  | "this_machine"
  | "wsl"
  | "paired_server"
  | "controller_only"
  | "other_environment";

export type MachineControlDirection = "both" | "uses_it" | "uses_this";

export type MachineMapZone = "self" | "lan" | "remote" | "live_unknown" | "inactive";

export interface UnifiedMachineItem {
  readonly id: string;
  readonly kind: UnifiedMachineKind;
  readonly label: string;
  readonly deviceKind: MeshDeviceKind;
  readonly environment: EnvironmentPresentation | null;
  readonly meshInstanceId: string | null;
  readonly server: MeshPairedServer | null;
  readonly controller: MeshController | null;
  readonly controllerPresence: MeshControllerPresence | null;
  /** Always null when `status === null` or for non-paired-server entries. */
  readonly serverState: MeshServerState | null;
  /** Outbound discovery availability for paired servers when online; never inferred from ingress. */
  readonly outbound: OutboundRouteAvailability | null;
  /** Live incoming controller sockets observed at this server's ingress. */
  readonly inbound: InboundSocketObservation;
  readonly controlDirection: MachineControlDirection | null;
  /** Spatial map zone placement for the Network topology view. */
  readonly mapZone: MachineMapZone;
  /** Dual-path indicator: discovered on both LAN & remote, or live sockets open on both. */
  readonly dualPath: boolean;
  /** Fleet transports (`server.<id>` and/or `controller.<id>`) currently waiting on key approval. */
  readonly keyChangedPeers: ReadonlyArray<FleetPeerStatus>;
  readonly fleetTransport: string | null;
}

export function resolveOutboundAvailability(
  status: MeshStatus | null,
  instanceId: string,
  serverState: MeshServerState | null,
): OutboundRouteAvailability | null {
  if (status === null || serverState !== "online") return null;
  const peer: MeshPeer | undefined = status.peers.find(
    (candidate) => candidate.instanceId === instanceId && candidate.online,
  );
  if (isMeshIpc9(status)) {
    const transports = peer?.transports;
    const hasLan = transports?.includes("lan") === true;
    const hasRemote = transports?.includes("tailscale") === true;
    if (hasLan && hasRemote) return "lan_and_remote";
    if (hasLan) return "lan_only";
    if (hasRemote) return "remote_only";
    return "unknown";
  }
  return status.state === "online" ? "legacy_remote" : "unknown";
}

export function resolveInboundObservation(
  controllerPresence: MeshControllerPresence | null,
): InboundSocketObservation {
  if (controllerPresence === null || !controllerPresence.connected) return "disconnected";
  const transports = controllerPresence.transports;
  const hasLan = transports?.includes("lan") === true;
  const hasRemote = transports?.includes("tailscale") === true;
  if (hasLan && hasRemote) return "connected_both";
  if (hasLan) return "connected_lan";
  if (hasRemote) return "connected_remote";
  return "connected_unknown";
}

function keyChangedPeersFor(
  view: FleetView | null,
  transport: string | null,
): ReadonlyArray<FleetPeerStatus> {
  if (view === null || transport === null) return [];
  return fleetMachineTransports(transport).flatMap((candidate) => {
    const peer = view.status.peers.find((entry) => entry.transport === candidate);
    return peer?.problem === "key_changed" ? [peer] : [];
  });
}

function zoneFromInbound(inbound: InboundSocketObservation): {
  readonly mapZone: MachineMapZone;
  readonly dualPath: boolean;
} | null {
  switch (inbound) {
    case "connected_both":
      return { mapZone: "lan", dualPath: true };
    case "connected_lan":
      return { mapZone: "lan", dualPath: false };
    case "connected_remote":
      return { mapZone: "remote", dualPath: false };
    case "connected_unknown":
      return { mapZone: "live_unknown", dualPath: false };
    case "disconnected":
      return null;
  }
}

function zoneForPeer(input: {
  readonly serverState: MeshServerState | null;
  readonly outbound: OutboundRouteAvailability | null;
  readonly inbound: InboundSocketObservation;
  readonly isControllerOnly: boolean;
  readonly environmentConnected: boolean;
}): { readonly mapZone: MachineMapZone; readonly dualPath: boolean } {
  if (input.isControllerOnly) {
    return zoneFromInbound(input.inbound) ?? { mapZone: "inactive", dualPath: false };
  }
  if (
    input.serverState === "online" ||
    (input.serverState === null && input.environmentConnected)
  ) {
    switch (input.outbound) {
      case "lan_and_remote":
        return { mapZone: "lan", dualPath: true };
      case "lan_only":
        return { mapZone: "lan", dualPath: false };
      case "remote_only":
      case "legacy_remote":
        return { mapZone: "remote", dualPath: false };
      case "unknown":
      case null:
        return { mapZone: "live_unknown", dualPath: false };
    }
  }
  // A bidirectional machine with an active inbound socket is still live on that transport even if
  // outbound discovery is unanswered.
  return zoneFromInbound(input.inbound) ?? { mapZone: "inactive", dualPath: false };
}

/**
 * Unifies registered environments, Mesh paired servers, and Mesh controllers into exactly one
 * entry per machine/device. Outage-safe: starts from registered catalog environments so helper
 * restarts or unavailability never hide saved machines.
 */
export function buildUnifiedMachines(input: {
  readonly environments: ReadonlyArray<EnvironmentPresentation>;
  readonly primaryEnvironmentId: string | null;
  readonly status: MeshStatus | null;
  readonly presence: MeshPresence | null;
  readonly fleetView: FleetView | null;
}): ReadonlyArray<UnifiedMachineItem> {
  const { environments, primaryEnvironmentId, status, presence, fleetView } = input;
  const items: UnifiedMachineItem[] = [];
  const placedEnvironmentIds = new Set<string>();
  const envByMeshId = new Map<string, EnvironmentPresentation>();
  for (const environment of environments) {
    const id = meshInstanceId(environment.entry.target);
    if (id !== null) envByMeshId.set(id, environment);
  }

  // 1. This machine (primary environment)
  const primary =
    environments.find((environment) => environment.environmentId === primaryEnvironmentId) ??
    environments.find(
      (environment) => environment.entry.target._tag === "PrimaryConnectionTarget",
    ) ??
    null;
  if (primary !== null) {
    placedEnvironmentIds.add(primary.environmentId);
    items.push({
      id: `env:${primary.environmentId}`,
      kind: "this_machine",
      label: settingsScopeEnvironmentLabel(primary, environments),
      deviceKind: resolveEnvironmentMachineKind(primary.serverConfig),
      environment: primary,
      meshInstanceId: status?.instanceId || null,
      server: null,
      controller: null,
      controllerPresence: null,
      serverState: null,
      outbound: null,
      inbound: "disconnected",
      controlDirection: null,
      mapZone: "self",
      dualPath: false,
      keyChangedPeers: [],
      fleetTransport: null,
    });
  }

  // 2. Desktop local WSL backend(s)
  for (const environment of environments) {
    if (placedEnvironmentIds.has(environment.environmentId)) continue;
    if (!isDesktopLocalConnectionTarget(environment.entry.target)) continue;
    placedEnvironmentIds.add(environment.environmentId);
    items.push({
      id: `env:${environment.environmentId}`,
      kind: "wsl",
      label: settingsScopeEnvironmentLabel(environment, environments),
      deviceKind: resolveEnvironmentMachineKind(environment.serverConfig),
      environment,
      meshInstanceId: null,
      server: null,
      controller: null,
      controllerPresence: null,
      serverState: null,
      outbound: null,
      inbound: "disconnected",
      controlDirection: null,
      mapZone: "self",
      dualPath: false,
      keyChangedPeers: [],
      fleetTransport: null,
    });
  }

  // 3. Union of paired Mesh servers and registered Mesh environments (outage-safe)
  const serverById = new Map<string, MeshPairedServer>();
  for (const server of status?.servers ?? []) {
    serverById.set(server.instanceId, server);
  }
  const controllerById = new Map<string, MeshController>();
  for (const controller of status?.controllers ?? []) {
    controllerById.set(controller.controllerId, controller);
  }
  const allMeshIds = new Set<string>([...serverById.keys(), ...envByMeshId.keys()]);
  const meshItems: UnifiedMachineItem[] = [];

  for (const instanceId of allMeshIds) {
    const server = serverById.get(instanceId) ?? null;
    const environment = envByMeshId.get(instanceId) ?? null;
    if (environment !== null) placedEnvironmentIds.add(environment.environmentId);
    const controller = controllerById.get(instanceId) ?? null;
    const controllerPresence =
      controller !== null && status !== null
        ? meshControllerPresence(status, presence, controller.controllerId)
        : null;
    const serverState =
      status !== null && server !== null
        ? meshServerState(status, presence, instanceId, environment?.connection.phase ?? null)
        : null;
    const outbound = resolveOutboundAvailability(status, instanceId, serverState);
    const inbound = resolveInboundObservation(controllerPresence);
    const { mapZone, dualPath } = zoneForPeer({
      serverState,
      outbound,
      inbound,
      isControllerOnly: false,
      environmentConnected: environment?.connection.phase === "connected",
    });
    const label =
      server?.name ??
      (environment ? settingsScopeEnvironmentLabel(environment, environments) : instanceId);
    const deviceKind =
      status !== null
        ? meshDeviceKind(
            status,
            environment ?? undefined,
            instanceId,
            controllerPresence ?? undefined,
          )
        : resolveEnvironmentMachineKind(environment?.serverConfig ?? null);
    const fleetTransport =
      server !== null
        ? `server.${instanceId}`
        : controller?.role === "control_fleet_sync"
          ? `controller.${controller.controllerId}`
          : null;
    meshItems.push({
      id: `mesh:${instanceId}`,
      kind: "paired_server",
      label,
      deviceKind,
      environment,
      meshInstanceId: instanceId,
      server,
      controller,
      controllerPresence,
      serverState,
      outbound,
      inbound,
      controlDirection:
        server !== null && controller !== null
          ? "both"
          : server !== null
            ? "uses_it"
            : controller !== null
              ? "uses_this"
              : null,
      mapZone,
      dualPath,
      keyChangedPeers: keyChangedPeersFor(fleetView, fleetTransport),
      fleetTransport,
    });
  }
  meshItems.sort((a, b) => a.label.localeCompare(b.label) || a.id.localeCompare(b.id));
  items.push(...meshItems);

  // 4. Any remaining non-Mesh catalog environments
  for (const environment of environments) {
    if (placedEnvironmentIds.has(environment.environmentId)) continue;
    placedEnvironmentIds.add(environment.environmentId);
    items.push({
      id: `env:${environment.environmentId}`,
      kind: "other_environment",
      label: settingsScopeEnvironmentLabel(environment, environments),
      deviceKind: resolveEnvironmentMachineKind(environment.serverConfig),
      environment,
      meshInstanceId: null,
      server: null,
      controller: null,
      controllerPresence: null,
      serverState: null,
      outbound: null,
      inbound: "disconnected",
      controlDirection: null,
      mapZone: environment.connection.phase === "connected" ? "live_unknown" : "inactive",
      dualPath: false,
      keyChangedPeers: [],
      fleetTransport: null,
    });
  }

  // 5. Controller-only devices (e.g. phones) not paired as servers
  const controllerOnlyItems: UnifiedMachineItem[] = [];
  if (status !== null) {
    for (const controller of status.controllers) {
      if (allMeshIds.has(controller.controllerId)) continue;
      const controllerPresence = meshControllerPresence(status, presence, controller.controllerId);
      const inbound = resolveInboundObservation(controllerPresence);
      const { mapZone, dualPath } = zoneForPeer({
        serverState: null,
        outbound: null,
        inbound,
        isControllerOnly: true,
        environmentConnected: false,
      });
      const fleetTransport =
        controller.role === "control_fleet_sync" ? `controller.${controller.controllerId}` : null;
      controllerOnlyItems.push({
        id: `controller:${controller.controllerId}`,
        kind: "controller_only",
        label: controller.name,
        deviceKind: meshDeviceKind(status, undefined, controller.controllerId, controllerPresence),
        environment: null,
        meshInstanceId: controller.controllerId,
        server: null,
        controller,
        controllerPresence,
        serverState: null,
        outbound: null,
        inbound,
        controlDirection: "uses_this",
        mapZone,
        dualPath,
        keyChangedPeers: keyChangedPeersFor(fleetView, fleetTransport),
        fleetTransport,
      });
    }
  }
  controllerOnlyItems.sort((a, b) => a.label.localeCompare(b.label) || a.id.localeCompare(b.id));
  items.push(...controllerOnlyItems);

  return items;
}

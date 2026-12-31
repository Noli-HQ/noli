import { type KnownMachineIconId, knownMachineLook } from "@noli/contracts/machineIcons";
import {
  FLEET_ACTIVE_DOMAINS,
  fleetPeerProblemExcludes,
  type FleetDomain,
  type FleetView,
} from "@noli/contracts/fleet";
import type { MeshStatus } from "@noli/contracts/mesh";

import type { UnifiedMachineItem } from "./EnvironmentsModel.logic";

/** What the topology shows: physical network routing (`connections`) or one fleet sharing domain. */
export type MeshMapLayer = "connections" | FleetDomain;

export const MESH_MAP_LAYERS: ReadonlyArray<MeshMapLayer> = [
  "connections",
  ...FLEET_ACTIVE_DOMAINS,
];

export type MeshSharingEdgeState = "both" | "waiting_there" | "off_here" | "unknown" | "relayed";

export interface MeshSpatialTopology {
  readonly self: UnifiedMachineItem | null;
  readonly lanPeers: ReadonlyArray<UnifiedMachineItem>;
  readonly remotePeers: ReadonlyArray<UnifiedMachineItem>;
  readonly liveUnknownPeers: ReadonlyArray<UnifiedMachineItem>;
  readonly inactivePeers: ReadonlyArray<UnifiedMachineItem>;
}

export interface MeshSharingRelayedNode {
  readonly id: string;
  readonly name: string;
  readonly viaId: string;
  readonly look: { readonly icon: KnownMachineIconId; readonly badge: KnownMachineIconId | null };
}

export interface MeshSharingRow {
  readonly machine: UnifiedMachineItem;
  readonly state: Exclude<MeshSharingEdgeState, "relayed">;
  readonly relayed: ReadonlyArray<MeshSharingRelayedNode>;
}

export interface MeshSharingTopology {
  readonly rows: ReadonlyArray<MeshSharingRow>;
  readonly presentStates: ReadonlyArray<MeshSharingEdgeState>;
}

/** Whether `view` has any active fleet peer so sharing lenses are worth offering. */
export function hasActiveFleetPeers(view: FleetView | null): boolean {
  if (view === null) return false;
  return view.status.peers.some(
    (peer) =>
      peer.author !== null && (peer.problem === null || !fleetPeerProblemExcludes(peer.problem)),
  );
}

/** Partitions unified machines into spatial network zones (never putting offline peers inside active zones). */
export function buildMeshSpatialTopology(
  machines: ReadonlyArray<UnifiedMachineItem>,
): MeshSpatialTopology {
  const self = machines.find((machine) => machine.kind === "this_machine") ?? null;
  const lanPeers: UnifiedMachineItem[] = [];
  const remotePeers: UnifiedMachineItem[] = [];
  const liveUnknownPeers: UnifiedMachineItem[] = [];
  const inactivePeers: UnifiedMachineItem[] = [];

  for (const machine of machines) {
    if (machine.kind === "this_machine" || machine.kind === "wsl") continue;
    switch (machine.mapZone) {
      case "lan":
        lanPeers.push(machine);
        break;
      case "remote":
        remotePeers.push(machine);
        break;
      case "live_unknown":
        liveUnknownPeers.push(machine);
        break;
      case "inactive":
        inactivePeers.push(machine);
        break;
      case "self":
        break;
    }
  }

  return { self, lanPeers, remotePeers, liveUnknownPeers, inactivePeers };
}

function sharingStateFor(
  view: FleetView,
  machineId: string,
  domain: FleetDomain,
): Exclude<MeshSharingEdgeState, "relayed"> | undefined {
  const transports = [`server.${machineId}`, `controller.${machineId}`];
  const peers = view.status.peers.filter(
    (peer) =>
      transports.includes(peer.transport) &&
      peer.author !== null &&
      (peer.problem === null || !fleetPeerProblemExcludes(peer.problem)),
  );
  if (peers.length === 0) return undefined;
  const syncing = peers.map((peer) => peer.transport);
  const granted = view.grants.some(
    (grant) => syncing.includes(grant.transport) && grant.domain === domain && grant.granted,
  );
  if (!granted) return "off_here";
  const known = peers.flatMap((peer) => (peer.offers === undefined ? [] : [peer.offers]));
  if (known.length === 0) return "unknown";
  return known.some((offers) => offers.includes(domain)) ? "both" : "waiting_there";
}

/** Builds clean left-to-right fleet sharing lanes (paired machines + relayed machines reached via each). */
export function buildMeshSharingTopology(
  machines: ReadonlyArray<UnifiedMachineItem>,
  status: MeshStatus | null,
  view: FleetView | null,
  domain: FleetDomain,
): MeshSharingTopology {
  if (status === null || view === null) return { rows: [], presentStates: [] };
  const relayedByVia = new Map<string, MeshSharingRelayedNode[]>();
  for (const relayed of [...(view.status.relayed ?? [])].sort((a, b) =>
    a.name.localeCompare(b.name),
  )) {
    if (!relayed.domains.includes(domain)) continue;
    const viaId = relayed.via.slice(relayed.via.indexOf(".") + 1);
    const list = relayedByVia.get(viaId) ?? [];
    list.push({
      id: `relayed:${relayed.author}`,
      name: relayed.name,
      viaId,
      look: knownMachineLook(relayed.look, relayed.machine) ?? { icon: "server", badge: null },
    });
    relayedByVia.set(viaId, list);
  }

  const rows: MeshSharingRow[] = [];
  const stateSet = new Set<MeshSharingEdgeState>();
  for (const machine of machines) {
    if (machine.meshInstanceId === null || machine.kind === "this_machine") continue;
    const state = sharingStateFor(view, machine.meshInstanceId, domain);
    if (state === undefined) continue;
    const relayed = relayedByVia.get(machine.meshInstanceId) ?? [];
    stateSet.add(state);
    if (relayed.length > 0) stateSet.add("relayed");
    rows.push({ machine, state, relayed });
  }

  return { rows, presentStates: [...stateSet] };
}

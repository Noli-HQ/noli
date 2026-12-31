import { meshConnectionId } from "@noli/client-runtime/connection";
import type { FleetPeerStatus, FleetView } from "@noli/contracts/fleet";
import type { MeshStatus } from "@noli/contracts/mesh";
import type { MeshPresence } from "@noli/contracts/meshPresence";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentPresentation } from "~/state/environments";

import { buildUnifiedMachines } from "./EnvironmentsModel.logic";
import {
  buildMeshSharingTopology,
  buildMeshSpatialTopology,
  hasActiveFleetPeers,
} from "./MeshMap.logic";

const BOTH = "a".repeat(64);
const CLOUD = "b".repeat(64);
const OFF = "c".repeat(64);
const PHONE = "d".repeat(64);

const environment = (
  name: string,
  instanceId: string,
  phase: "connected" | "connecting" | "offline",
) =>
  ({
    environmentId: `env-${name}`,
    label: name,
    entry: {
      target: { _tag: "BearerConnectionTarget", connectionId: meshConnectionId(instanceId) },
    },
    connection: { phase, error: null, traceId: null },
    serverConfig: null,
  }) as unknown as EnvironmentPresentation;

const environments = [
  environment("box", BOTH, "connected"),
  environment("cloud", CLOUD, "connected"),
  environment("nas", OFF, "offline"),
];

const status: MeshStatus = {
  available: true,
  enabled: true,
  state: "online",
  authUrl: null,
  error: null,
  instanceId: "0".repeat(64),
  name: "desk",
  ipcVersion: 9,
  lan: {
    enabled: true,
    state: "online",
    pairingWindowUntilMs: null,
    currentNetworks: [],
    trustedNetworks: [],
    error: null,
  },
  tailscale: {
    enabled: true,
    state: "online",
    controlUrl: "",
    authUrl: null,
    error: null,
  },
  peers: [
    {
      peerId: "p1",
      instanceId: BOTH,
      name: "box",
      online: true,
      paired: true,
      transports: ["lan", "tailscale"],
    },
    {
      peerId: "p2",
      instanceId: CLOUD,
      name: "cloud",
      online: true,
      paired: true,
      transports: ["tailscale"],
    },
    { peerId: "p3", instanceId: OFF, name: "nas", online: false, paired: true },
  ],
  servers: [
    { instanceId: BOTH, peerId: "p1", name: "box" },
    { instanceId: CLOUD, peerId: "p2", name: "cloud" },
    { instanceId: OFF, peerId: "p3", name: "nas" },
  ],
  controllers: [
    { controllerId: BOTH, name: "box", createdMs: 0, role: "control_fleet_sync" },
    { controllerId: PHONE, name: "phone", createdMs: 0, role: "control" },
  ],
  pairings: [],
};

const presence: MeshPresence = {
  controllers: [
    {
      controllerId: PHONE,
      role: "client_only",
      kind: "mobile",
      app: "Noli 0.2.3",
      connected: true,
      transports: ["lan"],
      lastSeenMs: null,
    },
  ],
  servers: [],
};

const peer = (transport: string, offers?: FleetPeerStatus["offers"]): FleetPeerStatus => ({
  transport,
  direction: transport.startsWith("server.") ? "server" : "controller",
  name: transport,
  author: `author-${transport}`,
  problem: null,
  lastExchangeMs: offers === undefined ? null : 1,
  ...(offers === undefined ? {} : { offers }),
});

const view = {
  status: {
    group: "fleet",
    recovering: false,
    peers: [peer(`server.${BOTH}`, ["fleet.policy"]), peer(`server.${CLOUD}`)],
    relayed: [
      { author: "author-far", name: "far", via: `server.${BOTH}`, domains: ["fleet.secrets"] },
    ],
  },
  grants: [
    { transport: `server.${BOTH}`, domain: "fleet.secrets", granted: true },
    { transport: `server.${BOTH}`, domain: "fleet.policy", granted: true },
    { transport: `server.${CLOUD}`, domain: "fleet.secrets", granted: true },
  ],
} as unknown as FleetView;

describe("mesh spatial & sharing topology", () => {
  it("groups peers cleanly by Local network, Remote, live unknown, and Offline outside active zones", () => {
    const machines = buildUnifiedMachines({
      environments,
      primaryEnvironmentId: null,
      status,
      presence,
      fleetView: view,
    });
    const spatial = buildMeshSpatialTopology(machines);
    expect(spatial.lanPeers.map((m) => m.label)).toEqual(["box", "phone"]);
    expect(spatial.remotePeers.map((m) => m.label)).toEqual(["cloud"]);
    expect(spatial.inactivePeers.map((m) => m.label)).toEqual(["nas"]);
    expect(spatial.lanPeers[0]?.dualPath).toBe(true);
  });

  it("keeps live IPC 8 or unknown-transport controllers out of the offline band", () => {
    const legacyPresence: MeshPresence = {
      controllers: [
        {
          controllerId: PHONE,
          role: "client_only",
          kind: "mobile",
          app: "Noli 0.2.0",
          connected: true,
          lastSeenMs: null,
        },
      ],
      servers: [],
    };
    const machines = buildUnifiedMachines({
      environments,
      primaryEnvironmentId: null,
      status,
      presence: legacyPresence,
      fleetView: null,
    });
    const spatial = buildMeshSpatialTopology(machines);
    expect(spatial.liveUnknownPeers.map((m) => m.label)).toEqual(["phone"]);
    expect(spatial.inactivePeers.map((m) => m.label)).toEqual(["nas"]);
  });

  it("computes sharing states and relayed nodes for each fleet domain", () => {
    const machines = buildUnifiedMachines({
      environments: [],
      primaryEnvironmentId: null,
      status,
      presence,
      fleetView: view,
    });
    expect(hasActiveFleetPeers(view)).toBe(true);
    const policy = buildMeshSharingTopology(machines, status, view, "fleet.policy");
    expect(policy.rows.map((row) => [row.machine.label, row.state])).toEqual([
      ["box", "both"],
      ["cloud", "off_here"],
    ]);

    const secrets = buildMeshSharingTopology(machines, status, view, "fleet.secrets");
    expect(secrets.rows.map((row) => [row.machine.label, row.state, row.relayed.length])).toEqual([
      ["box", "waiting_there", 1],
      ["cloud", "unknown", 0],
    ]);
    expect(secrets.rows[0]?.relayed[0]?.name).toBe("far");
    expect(secrets.presentStates).toContain("relayed");
  });
});

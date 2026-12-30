import { meshConnectionId } from "@noli/client-runtime/connection";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { MeshStatus } from "@noli/contracts/mesh";
import type { MeshPresence } from "@noli/contracts/meshPresence";
import { describe, expect, it } from "vite-plus/test";

import type { EnvironmentPresentation } from "~/state/environments";

import {
  buildUnifiedMachines,
  controlServerHost,
  remoteProviderLabel,
  resolveInboundObservation,
  resolveOutboundAvailability,
} from "./EnvironmentsModel.logic";

const PRIMARY_ID = "env-primary" as EnvironmentId;
const BOX_ID = "env-box" as EnvironmentId;
const CLOUD_ID = "env-cloud" as EnvironmentId;
const BOX_MESH = "b".repeat(64);
const CLOUD_MESH = "c".repeat(64);
const PHONE_MESH = "1".repeat(64);

const meshTarget = (instanceId: string) => ({
  _tag: "BearerConnectionTarget",
  connectionId: meshConnectionId(instanceId),
  httpBaseUrl: "http://127.0.0.1:0",
  wsUrl: "ws://127.0.0.1:0/ws",
});

const env = (
  environmentId: EnvironmentId,
  label: string,
  target: unknown,
  phase: "connected" | "offline" | "connecting" | "unsupported" = "connected",
): EnvironmentPresentation =>
  ({
    environmentId,
    label,
    entry: { target },
    connection: { phase, error: null, traceId: null },
    serverConfig: { environment: { platform: { machine: "laptop" } }, settings: {} },
  }) as unknown as EnvironmentPresentation;

const ipc9Status = (overrides: Partial<MeshStatus> = {}): MeshStatus => ({
  available: true,
  enabled: true,
  state: "online",
  authUrl: null,
  error: null,
  instanceId: "a".repeat(64),
  name: "studio-mac",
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
      peerId: "p-box",
      instanceId: BOX_MESH,
      name: "build-linux",
      online: true,
      paired: true,
      transports: ["lan", "tailscale"],
    },
    {
      peerId: "p-cloud",
      instanceId: CLOUD_MESH,
      name: "cloud-dev",
      online: true,
      paired: true,
      transports: ["tailscale"],
    },
  ],
  servers: [
    { instanceId: BOX_MESH, peerId: "p-box", name: "build-linux" },
    { instanceId: CLOUD_MESH, peerId: "p-cloud", name: "cloud-dev" },
  ],
  controllers: [
    { controllerId: BOX_MESH, name: "build-linux", createdMs: 1, role: "control_fleet_sync" },
    { controllerId: PHONE_MESH, name: "iPhone", createdMs: 1, role: "control" },
  ],
  pairings: [],
  ...overrides,
});

describe("EnvironmentsModel.logic", () => {
  it("deduplicates bidirectional machines into one entry and keeps outbound separate from inbound", () => {
    const presence: MeshPresence = {
      controllers: [
        {
          controllerId: BOX_MESH,
          role: "server_capable",
          kind: "desktop",
          app: "Noli 0.2.1",
          connected: true,
          transports: ["lan"],
          lastSeenMs: null,
        },
        {
          controllerId: PHONE_MESH,
          role: "client_only",
          kind: "mobile",
          app: "Noli 0.2.3",
          connected: true,
          transports: ["lan", "tailscale"],
          lastSeenMs: null,
        },
      ],
      servers: [],
    };
    const items = buildUnifiedMachines({
      environments: [
        env(PRIMARY_ID, "studio-mac", { _tag: "PrimaryConnectionTarget" }),
        env(BOX_ID, "build-linux", meshTarget(BOX_MESH)),
        env(CLOUD_ID, "cloud-dev", meshTarget(CLOUD_MESH)),
      ],
      primaryEnvironmentId: PRIMARY_ID,
      status: ipc9Status(),
      presence,
      fleetView: null,
    });

    expect(items.map((item) => item.label)).toEqual([
      "studio-mac",
      "build-linux",
      "cloud-dev",
      "iPhone",
    ]);
    const box = items.find((item) => item.label === "build-linux");
    expect(box?.outbound).toBe("lan_and_remote");
    expect(box?.inbound).toBe("connected_lan");
    expect(box?.controlDirection).toBe("both");
    expect(box?.mapZone).toBe("lan");
    expect(box?.dualPath).toBe(true);

    const cloud = items.find((item) => item.label === "cloud-dev");
    expect(cloud?.outbound).toBe("remote_only");
    expect(cloud?.mapZone).toBe("remote");
    expect(cloud?.dualPath).toBe(false);

    const phone = items.find((item) => item.label === "iPhone");
    expect(phone?.kind).toBe("controller_only");
    expect(phone?.inbound).toBe("connected_both");
    expect(phone?.mapZone).toBe("lan");
    expect(phone?.dualPath).toBe(true);
  });

  it("promotes a bidirectional machine with live inbound socket into its live zone when outbound is unavailable", () => {
    const presence: MeshPresence = {
      controllers: [
        {
          controllerId: BOX_MESH,
          role: "server_capable",
          kind: "desktop",
          app: "Noli 0.2.1",
          connected: true,
          transports: ["lan"],
          lastSeenMs: null,
        },
      ],
      servers: [{ instanceId: BOX_MESH, reachable: "offline", lastReachedMs: 1_000 }],
    };
    const items = buildUnifiedMachines({
      environments: [
        env(PRIMARY_ID, "studio-mac", { _tag: "PrimaryConnectionTarget" }),
        env(BOX_ID, "build-linux", meshTarget(BOX_MESH), "offline"),
      ],
      primaryEnvironmentId: PRIMARY_ID,
      status: ipc9Status({
        peers: [
          {
            peerId: "p-box",
            instanceId: BOX_MESH,
            name: "build-linux",
            online: false,
            paired: true,
            transports: [],
          },
        ],
        servers: [{ instanceId: BOX_MESH, peerId: "p-box", name: "build-linux" }],
        controllers: [
          { controllerId: BOX_MESH, name: "build-linux", createdMs: 1, role: "control_fleet_sync" },
        ],
      }),
      presence,
      fleetView: null,
    });
    const box = items.find((item) => item.label === "build-linux");
    expect(box?.serverState).toBe("not_answering");
    expect(box?.outbound).toBeNull();
    expect(box?.inbound).toBe("connected_lan");
    expect(box?.mapZone).toBe("lan");
  });

  it("keeps saved Mesh environments visible when helper status is null or unavailable", () => {
    const environments = [
      env(PRIMARY_ID, "studio-mac", { _tag: "PrimaryConnectionTarget" }),
      env(BOX_ID, "build-linux", meshTarget(BOX_MESH), "offline"),
    ];
    const whileLoading = buildUnifiedMachines({
      environments,
      primaryEnvironmentId: PRIMARY_ID,
      status: null,
      presence: null,
      fleetView: null,
    });
    expect(whileLoading.map((item) => item.label)).toEqual(["studio-mac", "build-linux"]);
    expect(whileLoading[1]?.serverState).toBeNull();
    expect(whileLoading[1]?.outbound).toBeNull();

    const whenDown = buildUnifiedMachines({
      environments,
      primaryEnvironmentId: PRIMARY_ID,
      status: ipc9Status({ available: false, servers: [], controllers: [], peers: [] }),
      presence: null,
      fleetView: null,
    });
    expect(whenDown.map((item) => item.label)).toEqual(["studio-mac", "build-linux"]);
  });

  it("never reports outbound availability from ingress or while connecting/offline", () => {
    const status = ipc9Status({
      peers: [
        {
          peerId: "p-box",
          instanceId: BOX_MESH,
          name: "build-linux",
          online: false,
          paired: true,
          transports: ["lan"],
        },
      ],
    });
    expect(resolveOutboundAvailability(status, BOX_MESH, "not_answering")).toBeNull();
    expect(resolveOutboundAvailability(status, BOX_MESH, "connecting")).toBeNull();
    expect(resolveOutboundAvailability(status, BOX_MESH, "online")).toBe("unknown");
    expect(
      resolveInboundObservation({
        controllerId: PHONE_MESH,
        role: "client_only",
        kind: "mobile",
        app: "Noli 0.2.3",
        connected: true,
        lastSeenMs: null,
      }),
    ).toBe("connected_unknown");
  });

  it("formats Tailscale and Headscale control server names identically", () => {
    expect(controlServerHost("")).toBeNull();
    expect(controlServerHost("https://headscale.example.com:8443/path")).toBe(
      "headscale.example.com:8443",
    );
    expect(remoteProviderLabel(ipc9Status())).toBe("Tailscale");
    expect(
      remoteProviderLabel(
        ipc9Status({
          tailscale: {
            enabled: true,
            state: "online",
            controlUrl: "https://headscale.example.com",
            authUrl: null,
            error: null,
          },
        }),
      ),
    ).toBe("headscale.example.com");
  });
});

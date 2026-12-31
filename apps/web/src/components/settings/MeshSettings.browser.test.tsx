import { RegistryContext } from "@effect/atom-react";
import { meshConnectionId, type EnvironmentPresentation } from "@noli/client-runtime/connection";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { DesktopUpdatesBridge, DesktopUpdateView } from "@noli/contracts/desktopUpdate";
import type { MeshStatus } from "@noli/contracts/mesh";
import type { MeshPresence } from "@noli/contracts/meshPresence";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as Effect from "effect/Effect";
import { useId, type ReactNode } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { appAtomRegistry, AppAtomRegistryProvider } from "~/rpc/atomRegistry";
import { act, render } from "../../../test/render";

const state = vi.hoisted(() => ({
  status: null as unknown,
  presence: null as MeshPresence | null,
  environments: [] as EnvironmentPresentation[],
  meshCommands: [] as unknown[],
}));

const idle = () => Atom.make(AsyncResult.initial());

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- no router needed for MeshSettings unit rendering.
vi.mock(import("@tanstack/react-router"), async (original) => ({
  ...(await original()),
  useLocation: (({
    select,
  }: { select?: (loc: { state: Record<string, unknown> }) => unknown } = {}) => {
    const loc = { state: {} };
    return select ? select(loc) : loc;
  }) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- this machine's Mesh helper, without a helper process.
vi.mock(import("~/mesh/state"), async (original) => ({
  ...(await original()),
  meshStatusAtomFor: (() => state.status) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records Mesh commands without calling a live helper HTTP endpoint.
vi.mock(import("~/mesh/api"), async (original) => ({
  ...(await original()),
  run: ((command: unknown) => {
    state.meshCommands.push(command);
    return Effect.void;
  }) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- what this machine's server saw of its paired devices.
vi.mock(import("~/mesh/presence"), async (original) => ({
  ...(await original()),
  useMeshPresence: (() => state.presence) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- no fleet, and no remote updates offered: only presence is under test.
vi.mock(import("~/mesh/fleet"), async (original) => ({
  ...(await original()),
  fleetViewAtomFor: (() => idle()) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- this session may not ask paired servers to update.
vi.mock(import("~/mesh/updates"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    meshRequestUpdate: { ...actual.meshRequestUpdate, permissionAtom: () => Atom.make(false) },
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- this machine's own server and registered environments.
vi.mock(import("~/state/environments"), async (original) => ({
  ...(await original()),
  usePrimaryEnvironmentId: (() => "primary" as EnvironmentId) as never,
  useEnvironments: (() => ({ environments: state.environments })) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- no peer link hosts in presence tests.
vi.mock(import("~/state/peerLinks"), async (original) => ({
  ...(await original()),
  usePeerLinkHosts: (() => []) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- grants the session every scope it checks.
vi.mock(import("~/state/session"), async (original) => ({
  ...(await original()),
  useEnvironmentScope: (() => true) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- plain sections and rows, without settings page router scroll context.
vi.mock(import("./settingsLayout"), async (original) => ({
  ...(await original()),
  useSettingsSearchTargetId: (() => null) as never,
  SettingsSearchTarget: (({ children }: { children: ReactNode }) => <>{children}</>) as never,
  SettingsSection: (({
    title,
    headerAction,
    children,
  }: {
    title?: ReactNode;
    headerAction?: ReactNode;
    children: ReactNode;
  }) => (
    <section>
      {title ? <h2>{title}</h2> : null}
      {headerAction}
      {children}
    </section>
  )) as never,
  SettingsRow: (({
    title,
    description,
    status,
    control,
  }: {
    title: ReactNode;
    description?: ReactNode;
    status?: ReactNode;
    control?: ReactNode;
  }) => {
    const titleId = useId();
    return (
      <div role="group" aria-labelledby={titleId}>
        <h3 id={titleId}>{title}</h3>
        <p>{description}</p>
        {status}
        {control}
      </div>
    );
  }) as never,
}));

import { MeshSettings } from "./MeshSettings";

const BOX = "b".repeat(64);
const RACK = "c".repeat(64);
const STUDIO = "d".repeat(64);
const NEW_SERVER = "e".repeat(64);
const PHONE = "1".repeat(64);
const LAPTOP = "2".repeat(64);
// A fixed past moment: the rows only need it to read as "… ago".
const SEEN_MS = Date.UTC(2026, 0, 1);

const meshStatus = (overrides: Partial<MeshStatus> = {}): MeshStatus => ({
  available: true,
  enabled: true,
  state: "online",
  authUrl: null,
  error: null,
  instanceId: "this-machine",
  name: "this-machine",
  peers: [
    { peerId: "p-box", instanceId: BOX, name: "Box", online: true, paired: true },
    { peerId: "p-rack", instanceId: RACK, name: "Rack", online: false, paired: true },
    { peerId: "p-studio", instanceId: STUDIO, name: "Studio", online: true, paired: true },
  ],
  servers: [
    { instanceId: BOX, peerId: "p-box", name: "Box" },
    { instanceId: RACK, peerId: "p-rack", name: "Rack" },
    { instanceId: STUDIO, peerId: "p-studio", name: "Studio" },
    { instanceId: NEW_SERVER, peerId: "p-new", name: "New server" },
  ],
  controllers: [
    { controllerId: PHONE, name: "Pixel", createdMs: 1, role: "control_no_ssh" },
    { controllerId: LAPTOP, name: "Laptop", createdMs: 1, role: "control" },
  ],
  pairings: [],
  ...overrides,
});

const environment = (
  environmentId: string,
  label: string,
  instanceId: string | null,
  phase: string,
  machine?: string,
) =>
  ({
    environmentId: environmentId as EnvironmentId,
    label,
    entry: {
      target:
        instanceId === null
          ? { _tag: "PrimaryConnectionTarget" }
          : {
              _tag: "BearerConnectionTarget",
              connectionId: meshConnectionId(instanceId),
              httpBaseUrl: "http://127.0.0.1:0",
              wsUrl: "ws://127.0.0.1:0/ws",
            },
    },
    connection: { phase, error: null, traceId: null },
    serverConfig:
      machine === undefined
        ? null
        : {
            environment: {
              platform: { machine },
              capabilities: { managedTools: false },
            },
            settings: {},
          },
  }) as unknown as EnvironmentPresentation;

function setup(status: MeshStatus) {
  state.status = Atom.make(AsyncResult.success(status)).pipe(Atom.keepAlive);
  state.presence = {
    controllers: [
      {
        controllerId: PHONE,
        role: "client_only",
        kind: "mobile",
        app: "Noli 0.2.0",
        connected: false,
        lastSeenMs: SEEN_MS,
      },
      {
        controllerId: LAPTOP,
        role: "unknown",
        kind: "desktop",
        app: "Noli 0.2.0",
        connected: true,
        lastSeenMs: null,
      },
    ],
    servers: [{ instanceId: RACK, reachable: "offline", lastReachedMs: SEEN_MS }],
  };
  state.environments = [
    environment("primary", "this-machine", null, "connected", "laptop"),
    environment("env-box", "Box", BOX, "connected", "mac-studio"),
    environment("env-rack", "Rack", RACK, "offline"),
    environment("env-studio", "Studio", STUDIO, "unsupported"),
  ];
}

/** Renders the page on `status`; `push` is a status the helper reports later. */
async function mountRemoteAccess(status: MeshStatus) {
  setup(status);
  const registry = AtomRegistry.make();
  const screen = await render(
    <RegistryContext.Provider value={registry}>
      <MeshSettings />
    </RegistryContext.Provider>,
  );
  const atom = state.status as Atom.Writable<AsyncResult.AsyncResult<MeshStatus>>;
  return {
    push: (next: MeshStatus) => act(() => registry.set(atom, AsyncResult.success(next))),
    [Symbol.asyncDispose]: () => screen[Symbol.asyncDispose](),
  };
}

describe("MeshSettings presence", () => {
  it("gives each paired server its state, and an offline one its reason", async () => {
    setup(meshStatus());
    await using _screen = await render(<MeshSettings />);
    await expect.element(page.getByRole("button", { name: /Box.*Tailscale/ })).toBeVisible();
    await expect
      .element(page.getByText(/Offline\. It is not answering on Noli Mesh\. Last answered/))
      .toBeVisible();
    await expect
      .element(page.getByText("Offline. One of the two machines needs an update."))
      .toBeVisible();
    // No discovery pass found it yet: not called offline.
    await expect.element(page.getByText("Not in the latest discovery.")).toBeVisible();
    await expect.element(page.getByText("Offline", { exact: true })).not.toBeInTheDocument();
  });

  it("says this machine's Mesh is off rather than blaming the servers", async () => {
    setup(meshStatus({ state: "disabled", enabled: false }));
    await using _screen = await render(<MeshSettings />);
    const meshOff = page.getByText(/^Offline\. Noli Mesh is off on this machine\./);
    await expect.element(meshOff.first()).toBeVisible();
    // Rack, Studio and the server not yet discovered; Box is connected and stays online.
    expect(meshOff.elements()).toHaveLength(3);
  });

  it("shows a phone as controller only and last seen, a laptop as connected now, and drills into a machine", async () => {
    setup(meshStatus());
    await using _screen = await render(<MeshSettings />);
    const phone = page.getByRole("button", { name: /Pixel.*Controller only/ });
    await expect.element(phone).toBeVisible();
    await expect.element(phone.getByText(/Last seen/)).toBeVisible();
    await expect.element(phone.getByText("Noli 0.2.0")).toBeVisible();
    const laptop = page.getByRole("button", { name: /Laptop.*Connected now/ });
    await expect.element(laptop).toBeVisible();
    await expect.element(laptop.getByText("Client", { exact: true })).toBeVisible();

    // Clicking a machine drills into the dedicated sub-view with breadcrumb navigation (zero accordions).
    await userEvent.click(phone);
    await expect.element(page.getByRole("button", { name: "Noli Mesh" })).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Revoke" })).toBeVisible();
  });

  it("presents Tailscale and Headscale as explicit choices in Remote access", async () => {
    await using screen = await mountRemoteAccess(
      meshStatus({
        lan: {
          enabled: true,
          state: "online",
          error: null,
          trustedNetworks: [],
          currentNetworks: [],
          pairingWindowUntilMs: null,
        },
        tailscale: {
          enabled: false,
          state: "disabled",
          controlUrl: "",
          authUrl: null,
          error: null,
        },
      }),
    );
    await userEvent.click(page.getByRole("button", { name: "Configure" }));
    await expect
      .element(page.getByRole("heading", { name: "Tailscale or Headscale" }))
      .toBeVisible();
    await expect
      .element(page.getByRole("button", { name: /^Tailscale/ }))
      .toHaveAttribute("aria-pressed", "true");
    await expect.element(page.getByRole("button", { name: "Sign in" })).toBeVisible();

    // Selecting Headscale previews the Headscale URL form without offering Tailscale Sign in.
    await userEvent.click(page.getByRole("button", { name: /^Headscale/ }));
    await expect.element(page.getByLabelText("Headscale server URL")).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Sign in" })).not.toBeInTheDocument();

    // When configured for Headscale, selecting Tailscale offers an explicit switch button.
    await screen.push(
      meshStatus({
        lan: {
          enabled: true,
          state: "online",
          error: null,
          trustedNetworks: [],
          currentNetworks: [],
          pairingWindowUntilMs: null,
        },
        tailscale: {
          enabled: true,
          state: "online",
          controlUrl: "https://hs.example.com",
          authUrl: null,
          error: null,
        },
      }),
    );
    await expect
      .element(page.getByRole("button", { name: /^Headscale/ }))
      .toHaveAttribute("aria-pressed", "true");
    await userEvent.click(page.getByRole("button", { name: /^Tailscale/ }));
    await expect.element(page.getByRole("button", { name: "Use Tailscale" })).toBeVisible();
  });

  it("clears pre-auth keys on control-server switches and holds selection until status updates", async () => {
    state.meshCommands.length = 0;
    const baseLan = {
      enabled: true,
      state: "online" as const,
      error: null,
      trustedNetworks: [],
      currentNetworks: [],
      pairingWindowUntilMs: null,
    };
    await using screen = await mountRemoteAccess(
      meshStatus({
        lan: baseLan,
        tailscale: {
          enabled: false,
          state: "disabled",
          controlUrl: "",
          authUrl: null,
          error: null,
        },
      }),
    );
    await userEvent.click(page.getByRole("button", { name: "Configure" }));

    // Enter a Tailscale pre-auth key, then switch to Headscale and save before status updates.
    const authKeyInput = page.getByLabelText("Pre-auth key");
    await userEvent.fill(authKeyInput, "tskey-auth-tailscale-secret");
    await userEvent.click(page.getByRole("button", { name: /^Headscale/ }));
    const urlInput = page.getByLabelText("Headscale server URL");
    await userEvent.fill(urlInput, "https://hs1.example.com");
    await userEvent.click(page.getByRole("button", { name: "Save server" }));

    // Before the WebSocket status push arrives, Headscale stays selected and keeps the saved URL.
    await expect
      .element(page.getByRole("button", { name: /^Headscale/ }))
      .toHaveAttribute("aria-pressed", "true");
    await expect.element(urlInput).toHaveValue("https://hs1.example.com");

    // Once status reflects hs1, the old Tailscale pre-auth key is gone.
    await screen.push(
      meshStatus({
        lan: baseLan,
        tailscale: {
          enabled: false,
          state: "disabled",
          controlUrl: "https://hs1.example.com",
          authUrl: null,
          error: null,
        },
      }),
    );
    await expect.element(page.getByLabelText("Pre-auth key")).toHaveValue("");

    // Enter a pre-auth key for hs1, then change to hs2: key is cleared and hs2 stays shown until push.
    await userEvent.fill(page.getByLabelText("Pre-auth key"), "tskey-auth-hs1-secret");
    await userEvent.clear(urlInput);
    await userEvent.fill(urlInput, "https://hs2.example.com");
    await expect.element(page.getByRole("button", { name: "Connect with key" })).toBeDisabled();
    await userEvent.click(page.getByRole("button", { name: "Save server" }));
    await expect.element(urlInput).toHaveValue("https://hs2.example.com");
    await expect.element(page.getByLabelText("Pre-auth key")).toHaveValue("");

    await screen.push(
      meshStatus({
        lan: baseLan,
        tailscale: {
          enabled: false,
          state: "disabled",
          controlUrl: "https://hs2.example.com",
          authUrl: null,
          error: null,
        },
      }),
    );
    await expect.element(page.getByLabelText("Pre-auth key")).toHaveValue("");

    // Enter a pre-auth key for hs2, then switch back to Tailscale: Tailscale stays selected and key clears.
    await userEvent.fill(page.getByLabelText("Pre-auth key"), "tskey-auth-hs2-secret");
    await userEvent.click(page.getByRole("button", { name: /^Tailscale/ }));
    await userEvent.click(page.getByRole("button", { name: "Use Tailscale" }));
    await expect
      .element(page.getByRole("button", { name: /^Tailscale/ }))
      .toHaveAttribute("aria-pressed", "true");

    await screen.push(
      meshStatus({
        lan: baseLan,
        tailscale: {
          enabled: false,
          state: "disabled",
          controlUrl: "",
          authUrl: null,
          error: null,
        },
      }),
    );
    await expect.element(page.getByLabelText("Pre-auth key")).toHaveValue("");
    expect(state.meshCommands).toEqual([
      { _tag: "setControlServer", controlUrl: "https://hs1.example.com" },
      { _tag: "setControlServer", controlUrl: "https://hs2.example.com" },
      { _tag: "setControlServer", controlUrl: "" },
    ]);
  });
});

describe("the desktop app's own update", () => {
  // Its server may be down or refuse this session, and the app can still update itself.
  it("is offered and checked without this machine's server", async () => {
    const view: DesktopUpdateView = {
      currentVersion: "1.0.0",
      install: { kind: "self", requiresAdmin: false },
      checking: false,
      checkedMs: SEEN_MS,
      checkError: null,
      offer: {
        id: "offer",
        version: "1.1.0",
        tag: "v1.1.0",
        releaseUrl: "https://example.com/v1.1.0",
        publishedMs: null,
        selfInstall: true,
      },
      operation: null,
      failure: null,
      recovery: null,
      completed: null,
      automaticChecks: { enabled: true, lockedReason: null },
    };
    const check = vi.fn(async () => view);
    const updates: DesktopUpdatesBridge = {
      getState: async () => view,
      check,
      install: async () => ({ ok: true }),
      resolveRecovery: async () => view,
      setAutomaticChecks: async () => view,
      onState: () => () => undefined,
      onSaveDrafts: () => () => undefined,
    };
    vi.stubGlobal("desktopBridge", { updates, getClientPlatform: () => "linux" });
    try {
      setup(meshStatus());
      await using _screen = await render(
        <AppAtomRegistryProvider>
          <MeshSettings />
        </AppAtomRegistryProvider>,
      );
      await expect.element(page.getByText("Noli 1.1.0 is available.")).toBeVisible();
      await expect.element(page.getByRole("button", { name: "Update and relaunch" })).toBeEnabled();
      await page.getByRole("button", { name: "Check for updates" }).click();
      expect(check).toHaveBeenCalledOnce();
    } finally {
      vi.unstubAllGlobals();
      // The app's store keeps the update view for the window's life.
      appAtomRegistry.reset();
    }
  });
});

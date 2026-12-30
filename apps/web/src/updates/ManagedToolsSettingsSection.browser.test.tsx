import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ManagedToolKey, ManagedToolStatus } from "@noli/contracts/managedTools";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../test/render";
import type { EnvironmentPresentation } from "../state/environments";
import type { ManagedToolsMachine, ManagedToolUpdateTarget } from "./managedTools.logic";
import {
  InstallToolView,
  type ManagedToolsFleetController,
  resolveSettledToolOffer,
  ToolDetailView,
  UpdateSettingsView,
} from "./ManagedToolsSettingsSection";

const LAPTOP = "laptop" as EnvironmentId;
const BOX = "box" as EnvironmentId;
const OFFER = "a".repeat(32);

const environment = (environmentId: EnvironmentId, label: string) =>
  ({
    environmentId,
    label,
    displayUrl: null,
    pinned: false,
    serverConfig: { environment: { capabilities: { managedTools: true } } },
    connection: { phase: "connected", error: null, traceId: null },
  }) as unknown as EnvironmentPresentation;

const ghReady: ManagedToolStatus = {
  tool: "gh",
  label: "GitHub CLI",
  supported: true,
  installation: "ready",
  active: { version: "2.100.0", source: "github" },
  previous: null,
  offer: { id: OFFER, version: "2.107.0" },
  checking: false,
  checkedAt: null,
  checkError: null,
  operation: null,
};

const claudeMissing: ManagedToolStatus = {
  tool: "claude-code",
  label: "Claude Code",
  supported: true,
  installation: "missing",
  active: null,
  previous: null,
  offer: null,
  checking: false,
  checkedAt: null,
  checkError: null,
  operation: null,
};

const ghMissing: ManagedToolStatus = {
  ...ghReady,
  installation: "missing",
  active: null,
  offer: null,
};

const cloudflaredMissing: ManagedToolStatus = {
  tool: "cloudflared",
  label: "Cloudflare Tunnel (cloudflared)",
  supported: true,
  installation: "missing",
  active: null,
  previous: null,
  offer: null,
  checking: false,
  checkedAt: null,
  checkError: null,
  operation: null,
};

const machine = (
  environmentId: EnvironmentId,
  label: string,
  canMaintain: boolean,
  tools: ReadonlyArray<ManagedToolStatus> | null,
): ManagedToolsMachine => ({
  environmentId,
  label,
  canMaintain,
  state: tools === null ? null : { automaticChecks: false, tools },
});

const fleetController = (
  overrides: Partial<ManagedToolsFleetController> = {},
): ManagedToolsFleetController => ({
  machines: [],
  allToolEnvironments: [environment(LAPTOP, "Laptop"), environment(BOX, "Box")],
  writableIds: [BOX],
  pending: new Set(),
  checking: false,
  checkAllTools: vi.fn(async () => undefined),
  setAutomatic: vi.fn(async () => undefined),
  installOffer: vi.fn(async (_target: ManagedToolUpdateTarget) => undefined),
  rollback: vi.fn(async () => undefined),
  cancel: vi.fn(async () => undefined),
  checkAndInstallTool: vi.fn(
    async (_tool: ManagedToolKey, _ids: ReadonlyArray<EnvironmentId>) => null,
  ),
  ...overrides,
});

describe("Managed tools drill-in views", () => {
  it("updates a tool on a paired machine and shows read-only permission notices", async () => {
    const installOffer = vi.fn(async (_target: ManagedToolUpdateTarget) => undefined);
    const makeFleet = (canMaintain: boolean) =>
      fleetController({
        machines: [machine(BOX, "Box", canMaintain, [ghReady])],
        writableIds: canMaintain ? [BOX] : [],
        installOffer,
      });

    await using screen = await render(
      <>
        <ToolDetailView tool="gh" fleet={makeFleet(true)} />
        <UpdateSettingsView fleet={makeFleet(true)} />
      </>,
    );

    await userEvent.click(screen.getByRole("button", { name: "Update", exact: true }));
    expect(installOffer).toHaveBeenCalledWith({ environmentId: BOX, tool: "gh", offerId: OFFER });

    // A chat-only session sees why it cannot install tools or toggle automatic checks.
    await screen.rerender(
      <>
        <ToolDetailView tool="gh" fleet={makeFleet(false)} />
        <UpdateSettingsView fleet={makeFleet(false)} />
      </>,
    );
    await expect
      .element(screen.getByRole("button", { name: "Update", exact: true }))
      .toBeDisabled();
    await expect
      .element(screen.getByText("This connection cannot install or update tools on Box."))
      .toBeVisible();
    await expect
      .element(screen.getByText("This connection cannot change this setting."))
      .toBeVisible();
  });

  it("shows loading on cold arrival and preserves preselectedTool and preselectedMachine once loaded", async () => {
    const checkAndInstallTool = vi.fn(async () => null);
    const onDone = vi.fn();

    await using screen = await render(
      <InstallToolView
        fleet={fleetController({
          machines: [machine(BOX, "Box", true, null)],
          checkAndInstallTool,
        })}
        preselectedMachine={BOX}
        preselectedTool="gh"
        onDone={onDone}
      />,
    );

    await expect.element(page.getByText("Loading tools…")).toBeVisible();

    await screen.rerender(
      <InstallToolView
        fleet={fleetController({
          machines: [
            machine(LAPTOP, "Laptop", true, [claudeMissing, ghReady, cloudflaredMissing]),
            machine(BOX, "Box", true, [claudeMissing, ghMissing, cloudflaredMissing]),
          ],
          checkAndInstallTool,
        })}
        preselectedMachine={BOX}
        preselectedTool="gh"
        onDone={onDone}
      />,
    );

    await expect.element(page.getByText("Harnesses", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Git providers", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Tunnels", { exact: true })).toBeVisible();
    await expect.element(page.getByText("Optional", { exact: true })).not.toBeInTheDocument();
    await expect
      .element(page.getByRole("button", { name: /GitHub CLI/ }))
      .toHaveAttribute("aria-pressed", "true");
    await userEvent.click(page.getByRole("button", { name: "Check & install" }));
    expect(checkAndInstallTool).toHaveBeenCalledWith("gh", [BOX]);
    expect(onDone).toHaveBeenCalledWith("gh");
  });

  it("distinguishes timeout/disconnect (undefined) from a completed check with no release", () => {
    expect(resolveSettledToolOffer(undefined, "GitHub CLI", "Box")).toEqual({
      ok: false,
      error: "Could not finish the release check on Box. Try again.",
    });
    expect(resolveSettledToolOffer(null, "GitHub CLI", "Box")).toEqual({
      ok: false,
      error: "No release of GitHub CLI is available for Box.",
    });
    expect(resolveSettledToolOffer(ghMissing, "GitHub CLI", "Box")).toEqual({
      ok: false,
      error: "No release of GitHub CLI is available for Box.",
    });
    expect(resolveSettledToolOffer(ghReady, "GitHub CLI", "Box")).toEqual({
      ok: true,
      offerId: OFFER,
    });
  });
});

import { describe, expect, it } from "vite-plus/test";
import { mSource, type Msg } from "gt-react";

import {
  filterAvailableSettingsSearchItems,
  getSettingsSearchTargetScope,
  isSettingsSearchScopeAvailable,
  movedSettingsPath,
  searchSettings,
  settingsNavGroups,
  SETTINGS_NAV_LABELS,
  SETTINGS_SECTION_LABELS,
  supportsSettingsSearchTarget,
  type SettingsSearchItem,
} from "./settingsSearch";

const ITEMS: ReadonlyArray<SettingsSearchItem> = [
  {
    id: "word-wrap",
    title: "Word wrap",
    to: "/settings/general",
    searchTerms: ["long lines in code previews"],
  },
  {
    id: "network-access",
    title: "Network access",
    to: "/settings/access",
    searchTerms: ["remote pairing backend"],
  },
  {
    id: "providers",
    title: "Providers",
    to: "/settings/providers",
    searchTerms: ["claude codex agents"],
  },
  {
    id: "provider-updates",
    title: "Update checks",
    to: "/settings/general",
  },
  {
    id: "automatic-updates",
    title: "Automatic updates",
    to: "/settings/general",
  },
];

describe("searchSettings", () => {
  it("matches titles, sections, and remembered setting details", () => {
    expect(searchSettings("word", ITEMS).map((item) => item.id)).toEqual(["word-wrap"]);
    expect(searchSettings("network", ITEMS).map((item) => item.id)).toEqual(["network-access"]);
    expect(searchSettings("sharing", ITEMS).map((item) => item.id)).toEqual(["network-access"]);
    expect(searchSettings("claude", ITEMS).map((item) => item.id)).toEqual(["providers"]);
    expect(searchSettings("long lines", ITEMS).map((item) => item.id)).toEqual(["word-wrap"]);
    const spanish = (message: string | Msg) =>
      message === "Word wrap" ? "Ajuste de línea" : mSource(message);
    expect(searchSettings("ajuste", ITEMS, spanish).map((item) => item.id)).toEqual(["word-wrap"]);
    const sourceControlItems: ReadonlyArray<SettingsSearchItem> = [
      { id: "commit-style", title: "Commit style", to: "/settings/source-control" },
    ];
    for (const [section, nav] of [
      ["Versionshantering och ärenden", "Versioner och ärenden"],
      ["Page title", "Navigation: localized suffix"],
    ] as const) {
      const translate = (message: string | Msg) =>
        message === SETTINGS_NAV_LABELS["/settings/source-control"]
          ? nav
          : message === SETTINGS_SECTION_LABELS["/settings/source-control"]
            ? section
            : mSource(message);
      for (const query of [section, nav]) {
        expect(
          searchSettings(query, sourceControlItems, translate).map((item) => item.id),
          query,
        ).toEqual(["commit-style"]);
      }
    }
    for (const query of ["fallback", "fallback agent", "fallback model"]) {
      expect(searchSettings(query)[0]).toMatchObject({
        id: "fallback-model",
        to: "/settings/threads",
        scope: "environment-defaults",
      });
    }
  });

  it("shows Tools in nav and search once a machine has sent its configuration", () => {
    for (const enabled of [false, true]) {
      const navPaths = settingsNavGroups(false, enabled, false).flatMap((group) => group.paths);
      const searchPaths = searchSettings(
        "mcp",
        filterAvailableSettingsSearchItems({
          hasEnvironment: enabled,
          hasProviderSettingsEnvironment: true,
          canManageLocalBackend: false,
          isWslSettingsRowVisible: false,
          hasThreadAutoSettlement: false,
          hasMcpGatewayEnvironment: enabled,
        }),
      ).map((item) => item.to);
      expect(navPaths.includes("/settings/tools")).toBe(enabled);
      expect(searchPaths.includes("/settings/tools")).toBe(enabled);
    }
  });

  it("shows the Docker page in nav and search only when a connected machine serves Docker", () => {
    for (const enabled of [false, true]) {
      const navPaths = settingsNavGroups(false, false, enabled).flatMap((group) => group.paths);
      const searchPaths = searchSettings(
        "docker",
        filterAvailableSettingsSearchItems({
          hasEnvironment: true,
          hasProviderSettingsEnvironment: true,
          canManageLocalBackend: false,
          isWslSettingsRowVisible: false,
          hasThreadAutoSettlement: false,
          hasDockerEnvironment: enabled,
        }),
      ).map((item) => item.to);
      expect(navPaths.includes("/settings/docker")).toBe(enabled);
      expect(searchPaths.includes("/settings/docker")).toBe(enabled);
      // Docker's bindable palette commands go with it.
      expect(searchPaths.includes("/settings/keybindings")).toBe(enabled);
    }
  });

  it("shows the Containers page, nav, and keybindings only when a connected machine supports containers", () => {
    for (const enabled of [false, true]) {
      const navPaths = settingsNavGroups(false, false, false, false, enabled).flatMap(
        (group) => group.paths,
      );
      const searchItems = searchSettings(
        "container",
        filterAvailableSettingsSearchItems({
          hasEnvironment: true,
          hasProviderSettingsEnvironment: true,
          canManageLocalBackend: false,
          isWslSettingsRowVisible: false,
          hasThreadAutoSettlement: false,
          hasContainersEnvironment: enabled,
        }),
      );
      const searchPaths = searchItems.map((item) => item.to);
      expect(navPaths.includes("/settings/containers")).toBe(enabled);
      expect(searchPaths.includes("/settings/containers")).toBe(enabled);
      expect(searchItems.some((item) => item.id === "keybinding-container.restart")).toBe(enabled);
      const allContainerAvailable = filterAvailableSettingsSearchItems({
        hasEnvironment: true,
        hasProviderSettingsEnvironment: true,
        canManageLocalBackend: false,
        isWslSettingsRowVisible: false,
        hasThreadAutoSettlement: false,
        hasContainersEnvironment: enabled,
      });
      expect(
        searchSettings("Inside Docker", allContainerAvailable).some(
          (item) => item.id === "container-workspace-mode",
        ),
      ).toBe(enabled);
      expect(
        searchSettings("Isolate provider sign-in", allContainerAvailable).some(
          (item) => item.id === "container-isolate-provider-auth",
        ),
      ).toBe(enabled);
      expect(
        searchSettings("Approved local model servers", allContainerAvailable).some(
          (item) => item.id === "container-model-accounts",
        ),
      ).toBe(enabled);
    }
  });

  it("shows Friends in nav, search, and keybindings only when toggled on in Labs", () => {
    for (const enabled of [false, true]) {
      const navPaths = settingsNavGroups(false, false, false, enabled).flatMap(
        (group) => group.paths,
      );
      const searchItems = searchSettings(
        "friends",
        filterAvailableSettingsSearchItems({
          hasEnvironment: true,
          hasProviderSettingsEnvironment: true,
          canManageLocalBackend: false,
          isWslSettingsRowVisible: false,
          hasThreadAutoSettlement: false,
          friendsEnabled: enabled,
        }),
      );
      const searchPaths = searchItems.map((item) => item.to);
      expect(navPaths.includes("/settings/friends")).toBe(enabled);
      expect(searchPaths.includes("/settings/friends")).toBe(enabled);
      expect(searchItems.some((item) => item.id === "keybinding-thread.shareFriend")).toBe(enabled);
      // The Labs toggle itself stays searchable so the user can turn Friends on.
      expect(
        searchItems.some((item) => item.id === "friends-beta" && item.to === "/settings/labs"),
      ).toBe(true);
    }
  });

  it("finds settings by the section heading they sit under", () => {
    const ids = (query: string) => searchSettings(query).map((item) => item.id);
    expect(ids("creation")).toEqual(
      expect.arrayContaining([
        "storage-worktrees-location",
        "worktree-submodules",
        "start-from-origin",
      ]),
    );
    expect(ids("confirmations")).toEqual(
      expect.arrayContaining(["unpin-confirmation", "terminal-close-confirmation"]),
    );
  });

  it("matches query words across fields and ranks the strongest result first", () => {
    expect(searchSettings("pairing remote", ITEMS).map((item) => item.id)).toEqual([
      "network-access",
    ]);
  });

  it("hides settings whose controls are unavailable", () => {
    const available = filterAvailableSettingsSearchItems({
      hasEnvironment: false,
      hasProviderSettingsEnvironment: false,
      canManageLocalBackend: false,
      isWslSettingsRowVisible: false,
      hasThreadAutoSettlement: false,
    });

    const gatedIds = new Set<string>([
      "follow-change-request-templates",
      "git-fetch-interval",
      "provider-health-check-interval",
      "source-control-writer-model",
      "review-guide-model",
      "review-guide-instructions",
      "source-control-writing-style",
      "wsl-backend",
      "auto-settle-inactive-threads",
      "auto-settle-merged-threads",
      "days-before-auto-settle",
      "linked-environments",
      "managed-tools",
    ]);
    expect(available.map((item) => item.id).filter((id) => gatedIds.has(id))).toEqual([]);
  });

  it("renames /settings/connections to Noli Mesh, redirects /settings/about#managed-tools, and gates managed-tools without requiredCapability", () => {
    expect(SETTINGS_SECTION_LABELS["/settings/connections"]).toBe("Noli Mesh");
    expect(movedSettingsPath("/settings/about", "managed-tools")).toBe("/settings/connections");
    expect(movedSettingsPath("/settings/about", "app-version")).toBeNull();
    expect(getSettingsSearchTargetScope("managed-tools")?.requiredCapability).toBeUndefined();
    expect(getSettingsSearchTargetScope("managed-tools")?.scope).toBe("connections");
    expect(searchSettings("environments").map((item) => item.to)).toContain(
      "/settings/connections",
    );
    const withTools = filterAvailableSettingsSearchItems({
      hasEnvironment: true,
      hasProviderSettingsEnvironment: true,
      canManageLocalBackend: false,
      isWslSettingsRowVisible: false,
      hasThreadAutoSettlement: false,
      hasManagedToolsEnvironment: true,
      hasPrimaryEnvironment: true,
    });
    expect(withTools.some((item) => item.id === "managed-tools")).toBe(true);
    expect(withTools.some((item) => item.id === "mesh-core-version")).toBe(false);

    const withMeshVersion = filterAvailableSettingsSearchItems({
      hasEnvironment: true,
      hasProviderSettingsEnvironment: true,
      canManageLocalBackend: false,
      isWslSettingsRowVisible: false,
      hasThreadAutoSettlement: false,
      hasPrimaryEnvironment: true,
      isMeshCoreVersionVisible: true,
    });
    expect(withMeshVersion.some((item) => item.id === "mesh-core-version")).toBe(true);
  });

  it("finds keybinding commands by label, command id, and default key", () => {
    expect(searchSettings("toggle sidebar")[0]?.id).toBe("keybinding-sidebar.toggle");
    expect(searchSettings("sidebar.toggle")[0]?.id).toBe("keybinding-sidebar.toggle");
    expect(searchSettings("mod+b")[0]?.id).toBe("keybinding-sidebar.toggle");
    expect(searchSettings("copy link")[0]).toMatchObject({
      id: "keybinding-thread.copyReference",
      to: "/settings/keybindings",
    });
  });

  it("restricts machine-specific Labs search results to supporting machines", () => {
    const labsItems = filterAvailableSettingsSearchItems({
      hasEnvironment: true,
      hasProviderSettingsEnvironment: true,
      canManageLocalBackend: true,
      isWslSettingsRowVisible: true,
      hasThreadAutoSettlement: true,
      hasPrimaryEnvironment: true,
      hasPeerLinkHost: true,
      capabilities: { fastWorktreeCheckout: true, deleteOldToolCalls: true },
      hasTextGeneratorsEnvironment: true,
      hasSecretProvidersEnvironment: true,
      hasMcpGatewayEnvironment: true,
    }).filter((item) => item.to === "/settings/labs");

    const blockedInAllScope = labsItems
      .filter(
        (item) =>
          !isSettingsSearchScopeAvailable(getSettingsSearchTargetScope(item.id)!.scope, "all"),
      )
      .map((item) => item.id);

    expect(blockedInAllScope).toEqual(["worktree-fast-checkout", "delete-old-tool-calls"]);

    const target = getSettingsSearchTargetScope("delete-old-tool-calls")!;
    const connected = { phase: "connected" } as const;
    const supported = { environment: { capabilities: { deleteOldToolCalls: true } } };
    const machines = [
      {
        connection: connected,
        serverConfig: { environment: { capabilities: { fastWorktreeCheckout: true } } },
      },
      { connection: { phase: "offline" } as const, serverConfig: supported },
      { connection: connected, serverConfig: supported },
    ];
    expect(machines.filter(supportsSettingsSearchTarget(target.requiredCapability))).toEqual([
      machines[2],
    ]);
  });

  it("opens commit and pull request writing targets from project and checkout scopes", () => {
    for (const id of ["source-control-writing-style", "follow-change-request-templates"]) {
      const scope = getSettingsSearchTargetScope(id)!.scope;
      expect(isSettingsSearchScopeAvailable(scope, "project")).toBe(true);
      expect(isSettingsSearchScopeAvailable(scope, "checkout")).toBe(true);
    }
  });
});

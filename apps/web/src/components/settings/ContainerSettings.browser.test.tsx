import { RegistryContext } from "@effect/atom-react";
import type { AccountRecord } from "@noli/contracts/accounts";
import {
  AuthAccessWriteScope,
  AuthSettingsWriteScope,
  AuthSourceControlWriteScope,
  AuthTerminalOperateScope,
} from "@noli/contracts/auth";
import { EnvironmentId, ProjectId } from "@noli/contracts/baseSchemas";
import { DEFAULT_CONTAINER_POLICY } from "@noli/contracts/containers";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@noli/contracts/settings";
import { resolveProjectSettings } from "@noli/shared/projectSettings";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { grantedSession } from "../../../test/grantedSession";
import { render } from "../../../test/render";

const ENV_ID = EnvironmentId.make("env-ctr-settings");
const PROJ_ID = ProjectId.make("proj-ctr-settings");

const mocks = vi.hoisted(() => ({
  session: null as unknown,
  platformOs: "darwin" as "darwin" | "linux" | "windows" | "unknown",
  projectScoped: false,
  settingsAtom: null as unknown as Atom.Writable<ServerSettings | null>,
  accountsAtomSentinel: { __sentinel: "accounts-list" } as unknown,
  accountsQuery: {
    data: { accounts: [] as ReadonlyArray<AccountRecord> } as {
      readonly accounts: ReadonlyArray<AccountRecord>;
    } | null,
    dataUpdatedAt: 1,
    error: null as string | null,
    failure: null as unknown,
    isPending: false,
    isSuccess: true,
    refresh: () => {},
  },
  savePolicy: vi.fn(),
}));

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- supplies test scopes without a live server.
vi.mock(import("@noli/client-runtime/state/session"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    createEnvironmentSessionAtoms: ((runtime: never) => ({
      ...actual.createEnvironmentSessionAtoms(runtime),
      sessionStateAtom: () => mocks.session,
    })) as never,
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- returns a tagged sentinel atom for accounts.list so query states can be driven per test.
vi.mock(import("../../state/accounts"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    accounts: {
      ...actual.accounts,
      list: (() => mocks.accountsAtomSentinel) as never,
    },
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- provides a controlled settings atom for ContainerSettingsPanel.
vi.mock(import("../../state/server"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    serverEnvironment: {
      ...actual.serverEnvironment,
      settingsValueAtom: () => mocks.settingsAtom,
    },
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- drives platform OS and container capabilities without live connections.
vi.mock(import("../../state/entities"), async (original) => ({
  ...(await original()),
  useServerConfigs: (() =>
    new Map([
      [
        ENV_ID,
        {
          environment: {
            environmentId: ENV_ID,
            label: "Studio",
            platform: { os: mocks.platformOs, arch: "arm64" },
            capabilities: { containers: true, containerStats: true },
          },
        },
      ],
    ])) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- supplies one connected container-capable environment.
vi.mock(import("../../state/environments"), async (original) => ({
  ...(await original()),
  useEnvironments: (() => ({
    environments: [
      {
        environmentId: ENV_ID,
        label: "Studio",
        connection: { phase: "connected" },
        serverConfig: {
          settings: DEFAULT_SERVER_SETTINGS,
          environment: {
            environmentId: ENV_ID,
            label: "Studio",
            platform: { os: mocks.platformOs, arch: "arm64" },
            capabilities: { containers: true, containerStats: true },
          },
        },
      },
    ],
  })) as never,
  usePrimaryEnvironmentId: () => ENV_ID,
  usePrimaryEnvironment: (() => ({
    environmentId: ENV_ID,
    label: "Studio",
    connection: { phase: "connected" },
  })) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- controls machine vs project scope cleanly.
vi.mock(import("./SettingsScopeContext"), async (original) => {
  const buildScope = () => {
    const connected = [
      {
        environmentId: ENV_ID,
        label: "Studio",
        connection: { phase: "connected" as const },
        serverConfig: {
          settings: DEFAULT_SERVER_SETTINGS,
          environment: {
            environmentId: ENV_ID,
            label: "Studio",
            platform: { os: mocks.platformOs, arch: "arm64" as const },
            capabilities: { containers: true, containerStats: true },
          },
        },
      },
    ];
    const resolvedSources = resolveProjectSettings(DEFAULT_SERVER_SETTINGS, PROJ_ID).sources;
    const scope = mocks.projectScoped
      ? {
          kind: "project" as const,
          environmentId: ENV_ID,
          environmentIds: [ENV_ID],
          members: [
            {
              id: PROJ_ID,
              environmentId: ENV_ID,
              workspaceRoot: "/work/app",
              physicalProjectKey: "env-ctr-settings:proj-ctr-settings",
            },
          ],
        }
      : {
          kind: "environment" as const,
          environmentId: ENV_ID,
          environmentIds: [ENV_ID],
          label: "Studio",
          members: [],
        };
    const resolvedTarget = {
      environmentId: ENV_ID,
      label: "Studio",
      settings: DEFAULT_SERVER_SETTINGS,
      projectId: mocks.projectScoped ? PROJ_ID : null,
      sources: resolvedSources,
    };
    return {
      scope,
      groups: [
        {
          projectKey: "app",
          displayName: "App",
          memberProjects: [{ id: PROJ_ID, environmentId: ENV_ID }],
        },
      ],
      environment: connected[0],
      environments: connected,
      connectedEnvironments: connected,
      disconnectedEnvironments: [],
      configPending: false,
      targets: [resolvedTarget],
      target: resolvedTarget,
      singleEnvironment: true,
      deviceOnly: false,
      search: {},
      selectScope: () => {},
    };
  };
  return {
    ...(await original()),
    useSettingsScope: buildScope as never,
    useOptionalSettingsScope: buildScope as never,
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- supplies default scoped settings for limits/storage sections.
vi.mock(import("./useScopedSettings"), async (original) => ({
  ...(await original()),
  useScopedSettings: (() => DEFAULT_SERVER_SETTINGS) as never,
  useUpdateScopedSettings: (() => vi.fn()) as never,
  useClearScopedSettings: (() => vi.fn()) as never,
  useClearProjectOverrides: (() => vi.fn()) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- returns controlled accounts query views without network transport.
vi.mock(import("../../state/query"), async (original) => ({
  ...(await original()),
  useEnvironmentQuery: ((atom: unknown) => {
    if (atom === mocks.accountsAtomSentinel) {
      return mocks.accountsQuery;
    }
    return {
      data: null,
      dataUpdatedAt: 1,
      error: null,
      failure: null,
      isPending: false,
      isSuccess: true,
      refresh: () => {},
    };
  }) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records container policy saves without a server connection.
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: (() => (value: unknown) => {
    mocks.savePolicy(value);
    return Promise.resolve(AsyncResult.success({ containerPolicy: DEFAULT_CONTAINER_POLICY }));
  }) as never,
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { ContainerSettingsPanel } from "./ContainerSettings";

function renderSettingsPanel() {
  const rootRoute = createRootRoute();
  const settingsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: "/settings/containers",
    component: () => (
      <RegistryContext.Provider value={appAtomRegistry}>
        <ContainerSettingsPanel />
      </RegistryContext.Provider>
    ),
  });
  const router = createRouter({
    routeTree: rootRoute.addChildren([settingsRoute]),
    history: createMemoryHistory({ initialEntries: ["/settings/containers"] }),
    disableGlobalCatchBoundary: true,
  });
  return render(<RouterProvider router={router} />, { router: false });
}

function initDefaults(overrides?: {
  readonly platformOs?: "darwin" | "linux";
  readonly projectScoped?: boolean;
  readonly modelAccounts?: ReadonlyArray<{
    readonly accountId: string;
    readonly endpointFingerprint: string;
    readonly approvedAt: string;
  }>;
}) {
  mocks.session = grantedSession([
    AuthAccessWriteScope,
    AuthSettingsWriteScope,
    AuthSourceControlWriteScope,
    AuthTerminalOperateScope,
  ]);
  mocks.platformOs = overrides?.platformOs ?? "darwin";
  mocks.projectScoped = overrides?.projectScoped ?? false;
  mocks.savePolicy.mockReset();
  const settings: ServerSettings = {
    ...DEFAULT_SERVER_SETTINGS,
    containerPolicy: {
      ...DEFAULT_CONTAINER_POLICY,
      projects:
        overrides?.modelAccounts === undefined
          ? {}
          : {
              [PROJ_ID]: {
                allowedSites: [],
                sharedFolders: [],
                modelAccounts: overrides.modelAccounts,
              },
            },
    },
  };
  mocks.settingsAtom = Atom.make<ServerSettings | null>(settings);
  mocks.accountsQuery = {
    data: { accounts: [] },
    dataUpdatedAt: 1,
    error: null,
    failure: null,
    isPending: false,
    isSuccess: true,
    refresh: () => {},
  };
}

it("renders macOS workspace storage labels on darwin and neutral host labels on linux", async () => {
  initDefaults({ platformOs: "darwin", projectScoped: false });
  {
    await using _macScreen = await renderSettingsPanel();
    await expect.element(page.getByRole("button", { name: "Shared with this Mac" })).toBeVisible();
    await expect
      .element(page.getByRole("button", { name: "Inside Docker (faster on macOS)" }))
      .toBeVisible();
  }

  initDefaults({ platformOs: "linux", projectScoped: false });
  {
    await using _linuxScreen = await renderSettingsPanel();
    await expect.element(page.getByRole("button", { name: "Shared with host" })).toBeVisible();
    await expect
      .element(page.getByRole("button", { name: "Inside Docker", exact: true }))
      .toBeVisible();
    await expect.element(page.getByText(/\bthis Mac\b/)).not.toBeInTheDocument();
  }
});

it("handles ProjectModelAccountsList loading, error, drifted non-loopback endpoint, and removed account states cleanly", async () => {
  const approvedEntries = [
    {
      accountId: "acc-drifted-1",
      endpointFingerprint: "http://127.0.0.1:11434/v1",
      approvedAt: "2027-01-01T00:00:00.000Z",
    },
    {
      accountId: "acc-deleted-uuid",
      endpointFingerprint: "http://127.0.0.1:11435/v1",
      approvedAt: "2027-01-01T00:00:00.000Z",
    },
  ];

  // 1. Pending initial load: must NOT flash raw UUIDs or "Account removed from Accounts."
  initDefaults({ platformOs: "darwin", projectScoped: true, modelAccounts: approvedEntries });
  mocks.accountsQuery = {
    ...mocks.accountsQuery,
    data: null,
    isPending: true,
    isSuccess: false,
  };
  {
    await using _pendingScreen = await renderSettingsPanel();
    await expect.element(page.getByText("Approved local model servers")).toBeVisible();
    await expect.element(page.getByText("acc-deleted-uuid")).not.toBeInTheDocument();
    await expect.element(page.getByText("Account removed from Accounts.")).not.toBeInTheDocument();
  }

  // 2. Query error: surfaces role="alert" instead of mislabeling accounts as removed.
  initDefaults({ platformOs: "darwin", projectScoped: true, modelAccounts: approvedEntries });
  mocks.accountsQuery = {
    ...mocks.accountsQuery,
    data: null,
    error: "Failed to load accounts.",
    isPending: false,
    isSuccess: false,
  };
  {
    await using _errorScreen = await renderSettingsPanel();
    await expect.element(page.getByRole("alert")).toHaveTextContent("Failed to load accounts.");
    await expect.element(page.getByText("Account removed from Accounts.")).not.toBeInTheDocument();
  }

  // 3. Loaded: drifted account keeps its label with unsupported-endpoint notice + Revoke only;
  // truly missing account shows "Account removed from Accounts." + Revoke only.
  initDefaults({ platformOs: "darwin", projectScoped: true, modelAccounts: approvedEntries });
  mocks.accountsQuery = {
    ...mocks.accountsQuery,
    data: {
      accounts: [
        {
          id: "acc-drifted-1",
          kind: "opencode-api-key",
          label: "Local Ollama",
          endpoint: { baseUrl: "https://api.example.com/v1" },
        } as unknown as AccountRecord,
      ],
    },
    isPending: false,
    isSuccess: true,
  };
  {
    await using _loadedScreen = await renderSettingsPanel();
    await expect.element(page.getByText("Local Ollama")).toBeVisible();
    await expect
      .element(page.getByText("Endpoint is no longer a local loopback address."))
      .toBeVisible();
    await expect.element(page.getByText("acc-deleted-uuid")).toBeVisible();
    await expect.element(page.getByText("Account removed from Accounts.")).toBeVisible();
    await expect.element(page.getByRole("button", { name: "Approve" })).not.toBeInTheDocument();
    await expect.element(page.getByRole("button", { name: "Revoke Local Ollama" })).toBeVisible();
    await expect
      .element(page.getByRole("button", { name: "Revoke acc-deleted-uuid" }))
      .toBeVisible();
  }
});

import { RegistryContext } from "@effect/atom-react";
import {
  type ContainerPendingOp,
  EMPTY_CONTAINER_THREAD_OPS,
} from "@noli/client-runtime/state/containers";
import { AuthOrchestrationOperateScope, AuthTerminalOperateScope } from "@noli/contracts/auth";
import { CommandId, EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerThreadSnapshot } from "@noli/contracts/containers";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { grantedSession } from "../../../test/grantedSession";
import { render } from "../../../test/render";

const state = vi.hoisted(() => ({ session: null as unknown, run: vi.fn() }));

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- a signed-in session with chosen scopes, without a server.
vi.mock(import("@noli/client-runtime/state/session"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    createEnvironmentSessionAtoms: ((runtime: never) => ({
      ...actual.createEnvironmentSessionAtoms(runtime),
      sessionStateAtom: () => state.session,
    })) as never,
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records the container commands the Wall sends.
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: ((command: { readonly label?: string }) => (value: unknown) =>
    state.run(command.label, value)) as never,
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { ContainerWall } from "./ContainerWall";

const decodeSnapshot = Schema.decodeUnknownSync(ContainerThreadSnapshot);
const at = "2027-01-02T09:00:00.000Z";
const threadRef = {
  environmentId: EnvironmentId.make("env-wall"),
  threadId: ThreadId.make("thread-wall"),
};

function snapshot(actualState: "running" | "stopped") {
  return decodeSnapshot({
    record: {
      threadId: threadRef.threadId,
      projectId: "project",
      executionTarget: "container",
      workspaceMode: "bind_worktree",
      worktreePath: "/work/fix-auth",
      projectRootPath: "/work/app",
      containerId: "c1",
      engineId: "e1",
      image: "noli/runtime",
      toolsVolume: null,
      gitdirVolume: null,
      homeVolume: null,
      baseRef: null,
      baseCommit: null,
      generation: 1,
      desiredState: actualState,
      actualState,
      taintReason: null,
      lastError: null,
      createdAt: at,
      updatedAt: at,
    },
    engineStatus: {
      status: "ready",
      product: "desktop",
      endpoint: "unix:///var/run/docker.sock",
      checkedAt: at,
    },
    startedAt: at,
    imageDigest: null,
    grants: [
      {
        id: "site:api.example.com",
        origin: "thread",
        grantId: "g1",
        kind: "site",
        target: "api.example.com",
        mode: null,
        createdAt: at,
      },
    ],
    accounts: [],
    ports: [{ port: 3000, previewUrl: "http://127.0.0.1:43000" }],
    blocked: [
      {
        id: "b1",
        hostPort: "files.example.org:443",
        count: 2,
        lastSeenAt: at,
        allowable: true,
        denyReason: null,
      },
      {
        id: "b2",
        hostPort: "api.anthropic.com:443",
        count: 1,
        lastSeenAt: at,
        allowable: false,
        denyReason: "gateway_only",
      },
    ],
    blockedTotal: 2,
    blockedNextCursor: null,
    unimportedCommits: 0,
    uncommittedFiles: 0,
    recentOperations: [],
    omitted: [],
    pendingRestart: false,
    hostFork: null,
  });
}

function setup() {
  state.session = grantedSession([AuthTerminalOperateScope, AuthOrchestrationOperateScope]);
  state.run.mockReset().mockResolvedValue(AsyncResult.success({}));
}

const wall = (
  actualState: "running" | "stopped",
  pendingOps: ReadonlyArray<ContainerPendingOp> = [],
) => (
  <RegistryContext.Provider value={appAtomRegistry}>
    <ContainerWall
      threadRef={threadRef}
      projectId={null}
      projectName={null}
      machineLabel="Studio"
      snapshot={snapshot(actualState)}
      opsState={{
        ...EMPTY_CONTAINER_THREAD_OPS,
        pendingOps: new Map(pendingOps.map((op) => [op.commandId, op])),
      }}
      threadArchived={false}
      loadingMoreBlocked={false}
      onLoadMoreBlocked={() => {}}
    />
  </RegistryContext.Provider>
);

it("revokes the exact grant, closes its bridge while that runs, and restores it when it fails", async () => {
  setup();
  await using screen = await render(wall("running"));

  await screen.getByRole("button", { name: "Revoke", exact: true }).click();
  expect(state.run).toHaveBeenCalledWith("environment-data:containers:revoke-grant", {
    environmentId: threadRef.environmentId,
    input: expect.objectContaining({ threadId: threadRef.threadId, grantId: "g1" }),
  });

  const sites = screen.getByRole("region", { name: "Sites" });
  expect(sites.element().querySelector("[data-wall-bridge]")).not.toBeNull();
  await screen.rerender(
    wall("running", [
      {
        commandId: CommandId.make("revoke-1"),
        kind: "revoke_grant",
        createdAtMs: 0,
        accepted: true,
        grantId: "g1",
      },
    ]),
  );
  await expect.element(sites.getByText("Revoking…")).toBeVisible();
  await expect.element(sites.getByRole("button", { name: "Revoke" })).not.toBeInTheDocument();
  expect(sites.element().querySelector("[data-wall-bridge]")).toBeNull();

  await screen.rerender(wall("running"));
  await expect.element(sites.getByRole("button", { name: "Revoke" })).toBeEnabled();
});

it("offers a blocked site only what this connection may grant", async () => {
  setup();
  await using screen = await render(wall("running"));
  const blocked = screen.getByRole("region", { name: "Blocked" });
  await expect.element(blocked.getByText("Goes through this machine")).toBeVisible();

  // One site may be allowed; the provider's own host never is.
  await blocked.getByRole("button", { name: "Allow…" }).click();
  await expect
    .element(page.getByRole("menuitem", { name: "Always for this project" }))
    .not.toBeInTheDocument();
  await page.getByRole("menuitem", { name: "Allow for this thread" }).click();
  expect(state.run).toHaveBeenCalledWith("environment-data:containers:grant-site", {
    environmentId: threadRef.environmentId,
    input: expect.objectContaining({ host: "files.example.org", scope: "thread" }),
  });
});

it("closes every crossing and its preview when the container is stopped", async () => {
  setup();
  await using screen = await render(wall("running"));
  const openPreview = screen
    .getByRole("region", { name: "Ports" })
    .getByRole("button", { name: "Open preview" });
  await expect.element(openPreview).toBeEnabled();

  await screen.rerender(wall("stopped"));
  await expect.element(openPreview).toBeDisabled();
  expect(screen.container.querySelector("[data-wall-bridge]")).toBeNull();
});

it("renders Inside Docker storage with closed bridge and no Host path for volume-mode threads", async () => {
  setup();
  const base = snapshot("running");
  const volumeSnapshot = decodeSnapshot({
    ...base,
    record: {
      ...base.record,
      workspaceMode: "volume",
      worktreePath: null,
    },
    workspaceVolume: "noli-ws-thread-wall",
    workspaceSeededAt: at,
  });

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerWall
        threadRef={threadRef}
        projectId={null}
        projectName={null}
        machineLabel="Studio"
        snapshot={volumeSnapshot}
        opsState={EMPTY_CONTAINER_THREAD_OPS}
        threadArchived={false}
        loadingMoreBlocked={false}
        onLoadMoreBlocked={() => {}}
      />
    </RegistryContext.Provider>,
  );

  const files = screen.getByRole("region", { name: "Files" });
  await expect.element(files.getByText("/workspace")).toBeVisible();
  await expect.element(files.getByText("Inside Docker")).toBeVisible();
  await expect.element(files.getByText("/work/fix-auth")).not.toBeInTheDocument();
  expect(files.element().querySelector("[data-wall-bridge]")).toBeNull();
});

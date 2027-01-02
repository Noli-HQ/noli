import { RegistryContext } from "@effect/atom-react";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSourceControlWriteScope,
  AuthTerminalOperateScope,
} from "@noli/contracts/auth";
import { EnvironmentId, IsoDateTime, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerThreadSnapshot,
  type ContainerDeleteConfirmation,
  type ContainerThreadDeletionPreviewResult,
} from "@noli/contracts/containers";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Schema from "effect/Schema";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { grantedSession } from "../../../test/grantedSession";
import { render } from "../../../test/render";

const mocks = vi.hoisted(() => ({
  session: null as unknown,
  currentSnapshot: null as ContainerThreadSnapshot | null,
  archivedAt: null as string | null,
  run: vi.fn(),
}));

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- supplies test environment scopes without a live server.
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
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- stubs entity lookups for isolated ContainerSurface rendering.
vi.mock(import("../../state/entities"), async (original) => ({
  ...(await original()),
  useServerConfigs: (() =>
    new Map([
      [
        EnvironmentId.make("env-surf"),
        {
          environment: {
            environmentId: EnvironmentId.make("env-surf"),
            label: "Studio",
            platform: { os: "darwin", arch: "arm64" },
            capabilities: { containers: true, containerStats: false },
          },
        },
      ],
    ])) as never,
  useQuietThreadShell: ((ref: { readonly threadId: ThreadId }) => ({
    id: ref.threadId,
    projectId: ProjectId.make("proj-surf"),
    executionTarget: "container" as const,
    archivedAt: mocks.archivedAt,
  })) as never,
  useProject: (() => ({ title: "App" })) as never,
  useEnvironmentSupportsServerBrowser: () => false,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- drives container state snapshots directly per test case.
vi.mock(import("../../state/query"), async (original) => ({
  ...(await original()),
  useEnvironmentQuery: ((atom: unknown) => ({
    data: atom === null ? null : mocks.currentSnapshot,
    dataUpdatedAt: 1,
    error: null,
    failure: null,
    isPending: false,
    isSuccess: atom !== null && mocks.currentSnapshot !== null,
    refresh: () => {},
  })) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- intercepts container commands to test async thread-switch isolation.
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: ((command: { readonly label?: string }) => (value: unknown) =>
    mocks.run(command.label, value)) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- avoids router/thread-action plumbing outside ContainerSurface scope.
vi.mock(import("../../hooks/useThreadActions"), async (original) => ({
  ...(await original()),
  useThreadActions: (() => ({
    unsettleThread: vi.fn(),
    unarchiveThread: vi.fn(),
  })) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- avoids router navigation dependency in isolated surface test.
vi.mock(import("./containerNavigation"), async (original) => ({
  ...(await original()),
  useOpenContainerSettings: () => vi.fn(),
  useOpenDockerEngineSettings: () => vi.fn(),
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { ContainerSurface } from "./ContainerSurface";

const decodeSnapshot = Schema.decodeUnknownSync(ContainerThreadSnapshot);
const envId = EnvironmentId.make("env-surf");
const threadA = ThreadId.make("thread-surf-a");
const threadB = ThreadId.make("thread-surf-b");
const at = IsoDateTime.make("2027-01-02T09:00:00.000Z");

function makeSnapshot(input: {
  readonly threadId: ThreadId;
  readonly desiredState?: "running" | "stopped" | "absent" | "deleted";
  readonly actualState?: "running" | "stopped" | "absent" | "delete_pending_import" | "deleted";
  readonly homeVolume?: string | null;
  readonly gitdirVolume?: string | null;
  readonly workspaceVolume?: string | null;
  readonly retentionBlockedReason?: string | null;
}) {
  return decodeSnapshot({
    record: {
      threadId: input.threadId,
      projectId: "proj-surf",
      executionTarget: "container",
      workspaceMode: "volume",
      worktreePath: null,
      projectRootPath: "/work/app",
      containerId: null,
      engineId: "eng-1",
      image: "buildpack-deps:noble-scm",
      toolsVolume: null,
      gitdirVolume: input.gitdirVolume === undefined ? "noli-gitdir-a" : input.gitdirVolume,
      homeVolume: input.homeVolume === undefined ? "noli-home-a" : input.homeVolume,
      baseRef: "refs/noli/bases/a",
      baseCommit: "a".repeat(40),
      generation: 1,
      desiredState: input.desiredState ?? "absent",
      actualState: input.actualState ?? "absent",
      taintReason: null,
      lastError: null,
      createdAt: at,
      updatedAt: at,
    },
    workspaceVolume: input.workspaceVolume === undefined ? "noli-ws-a" : input.workspaceVolume,
    workspaceSeededAt: input.workspaceVolume === null ? null : at,
    retentionBlockedReason: input.retentionBlockedReason ?? null,
    engineStatus: {
      status: "ready",
      product: "desktop",
      endpoint: "unix:///var/run/docker.sock",
      checkedAt: at,
    },
    startedAt: null,
    imageDigest: null,
    grants: [],
    accounts: [],
    ports: [],
    blocked: [],
    blockedTotal: 0,
    blockedNextCursor: null,
    unimportedCommits: 0,
    uncommittedFiles: 0,
    recentOperations: [],
    omitted: [],
    pendingRestart: false,
    hostFork: null,
  });
}

function setupSession() {
  mocks.session = grantedSession([
    AuthOrchestrationReadScope,
    AuthOrchestrationOperateScope,
    AuthSourceControlWriteScope,
    AuthTerminalOperateScope,
  ]);
  mocks.run.mockReset();
}

it("renders 'Archived. Container data deleted.' when all owned volumes are null", async () => {
  setupSession();
  mocks.archivedAt = at;
  mocks.currentSnapshot = makeSnapshot({
    threadId: threadA,
    desiredState: "absent",
    actualState: "absent",
    homeVolume: null,
    gitdirVolume: null,
    workspaceVolume: null,
    retentionBlockedReason: null,
  });

  await using _screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerSurface threadRef={{ environmentId: envId, threadId: threadA }} visible />
    </RegistryContext.Provider>,
  );

  await expect.element(page.getByText("Archived. Container data deleted.")).toBeVisible();
  await expect.element(page.getByText(/kept on Studio/i)).not.toBeInTheDocument();
});

it("hides retention_blocked banner when record is already delete_pending_import", async () => {
  setupSession();
  mocks.archivedAt = at;
  mocks.currentSnapshot = makeSnapshot({
    threadId: threadA,
    desiredState: "deleted",
    actualState: "delete_pending_import",
    retentionBlockedReason: "Kept because 1 uncommitted file remains.",
  });

  await using _screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerSurface threadRef={{ environmentId: envId, threadId: threadA }} visible />
    </RegistryContext.Provider>,
  );

  await expect.element(page.getByText("Archived storage kept")).not.toBeInTheDocument();
  await expect.element(page.getByText(/Container data is kept until/i)).toBeVisible();
});

it("isolates in-flight retention discard preview across thread switches so Thread A never leaks onto Thread B", async () => {
  setupSession();
  mocks.archivedAt = at;
  mocks.currentSnapshot = makeSnapshot({
    threadId: threadA,
    retentionBlockedReason: "Kept because 2 uncommitted files remain in Thread A.",
  });

  let resolvePreviewA: ((value: unknown) => void) | null = null;
  mocks.run.mockImplementation((label: string) => {
    if (label === "environment-data:containers:preview-thread-deletion") {
      return new Promise((resolve) => {
        resolvePreviewA = resolve;
      });
    }
    return Promise.resolve(AsyncResult.success({}));
  });

  await using screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerSurface threadRef={{ environmentId: envId, threadId: threadA }} visible />
    </RegistryContext.Provider>,
  );

  await page.getByRole("button", { name: "Discard volumes" }).click();
  expect(resolvePreviewA).not.toBeNull();

  // Switch to Thread B before Thread A's preview resolves.
  mocks.currentSnapshot = makeSnapshot({
    threadId: threadB,
    retentionBlockedReason: "Kept because 1 stash remains in Thread B.",
  });
  await screen.rerender(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerSurface threadRef={{ environmentId: envId, threadId: threadB }} visible />
    </RegistryContext.Provider>,
  );

  const staleConfirmation: ContainerDeleteConfirmation = {
    token: "tok-thread-a",
    previewedAt: at,
    entries: [{ threadId: threadA, generation: 1, revision: 1, contentDigest: "b".repeat(64) }],
  };
  const stalePreview: ContainerThreadDeletionPreviewResult = {
    affected: [
      {
        _tag: "ready",
        threadId: threadA,
        title: "Thread A",
        unimportedCommits: 0,
        uncommittedFilesInVolume: 2,
        ignoredFilesInVolume: 0,
        stashCount: 0,
        tagCount: 0,
        unresolvedRefCount: 0,
        hasConflicts: false,
        workspaceMode: "volume",
        machineLabel: "Studio",
        checkedAt: at,
      },
    ],
    totalUnimportedCommits: 0,
    unavailableCount: 0,
    confirmation: staleConfirmation,
  };
  resolvePreviewA!(AsyncResult.success(stalePreview));
  await Promise.resolve();

  // Thread B must never show Thread A's confirmation region or uncommitted count.
  await expect.element(page.getByText("Kept because 1 stash remains in Thread B.")).toBeVisible();
  await expect
    .element(page.getByRole("region", { name: "Confirm discarding archived volumes" }))
    .not.toBeInTheDocument();
  await expect.element(page.getByText(/2 uncommitted files/i)).not.toBeInTheDocument();
});

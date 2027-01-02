import { RegistryContext } from "@effect/atom-react";
import {
  type AuthEnvironmentScope,
  AuthOrchestrationOperateScope,
  AuthSourceControlWriteScope,
  AuthTerminalOperateScope,
} from "@noli/contracts/auth";
import { EnvironmentId, IsoDateTime, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerDeleteConfirmation } from "@noli/contracts/containers";
import * as Cause from "effect/Cause";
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
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records the import the dialog asks for.
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: ((command: { readonly label?: string }) => (value: unknown) =>
    state.run(command.label, value)) as never,
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";
import {
  aggregateContainerDeletePreviews,
  type ContainerDeletePreviewState,
  previewKeyForThread,
} from "./containerDelete.logic";
import { ContainerDeleteDialog } from "./ContainerDeleteDialog";
import {
  requestContainerDelete,
  useContainerDeleteDialogStore,
} from "./containerDeleteDialogStore";

const threadId = ThreadId.make("thread");
const at = IsoDateTime.make("2027-01-02T09:00:00.000Z");
const confirmation: ContainerDeleteConfirmation = {
  token: "token-1",
  previewedAt: at,
  entries: [{ threadId, generation: 1, revision: 2 }],
};

function previewWith(environmentId: EnvironmentId, unimportedCommits: number) {
  return aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(environmentId, threadId),
      environmentId,
      machineLabel: "Studio",
      outcome: {
        ok: true,
        result: {
          affected: [
            {
              _tag: "ready",
              threadId,
              title: "Fix login",
              unimportedCommits,
              uncommittedFilesInVolume: 0,
              workspaceMode: "bind_worktree",
              machineLabel: "Studio",
              checkedAt: at,
            },
          ],
          totalUnimportedCommits: unimportedCommits,
          unavailableCount: 0,
          confirmation,
        },
      },
    },
  ]);
}

const unavailable = (environmentId: EnvironmentId) =>
  aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(environmentId, threadId),
      environmentId,
      machineLabel: "Studio",
      outcome: { ok: false, error: "Docker is not running." },
    },
  ]);

function setup(
  initialState: ContainerDeletePreviewState,
  refreshPreview: () => Promise<ContainerDeletePreviewState>,
  scopes: ReadonlyArray<AuthEnvironmentScope>,
) {
  state.session = grantedSession(scopes);
  state.run.mockReset();
  const decided = vi.fn();
  const decision = requestContainerDelete({
    kind: "thread",
    title: "Delete thread?",
    initialState,
    refreshPreview,
  });
  void decision.then(decided);
  const pending = useContainerDeleteDialogStore.getState().pending!;
  return {
    decision,
    decided,
    ui: (
      <RegistryContext.Provider value={appAtomRegistry}>
        <ContainerDeleteDialog requestId={pending.id} request={pending.request} />
      </RegistryContext.Provider>
    ),
  };
}

const owner = [
  AuthOrchestrationOperateScope,
  AuthSourceControlWriteScope,
  AuthTerminalOperateScope,
];

it("force-deletes unimported commits only with the server's confirmation", async () => {
  const environmentId = EnvironmentId.make("env-force");
  const { decision, ui } = setup(
    previewWith(environmentId, 2),
    async () => previewWith(environmentId, 2),
    owner,
  );
  await using _screen = await render(ui);
  await page.getByRole("button", { name: "Delete without importing" }).click();
  expect(await decision).toEqual({
    action: "delete",
    forceContainerDelete: true,
    confirmations: new Map([[previewKeyForThread(environmentId, threadId), confirmation]]),
  });
});

it("deletes nothing when the import it was asked for fails", async () => {
  const environmentId = EnvironmentId.make("env-import");
  const { decided, ui } = setup(
    previewWith(environmentId, 2),
    async () => previewWith(environmentId, 2),
    owner,
  );
  state.run.mockResolvedValue(AsyncResult.failure(Cause.fail(new Error("Branch is checked out"))));
  await using _screen = await render(ui);
  await page.getByRole("button", { name: "Import and delete" }).click();
  await expect.element(page.getByRole("alert")).toHaveTextContent("Branch is checked out");
  expect(state.run).toHaveBeenCalledWith("environment-data:containers:import-commits", {
    environmentId,
    input: expect.objectContaining({ threadId }),
  });
  expect(decided).not.toHaveBeenCalled();
});

it("never offers a force-delete without terminal access", async () => {
  const environmentId = EnvironmentId.make("env-limited");
  const { ui } = setup(previewWith(environmentId, 2), async () => previewWith(environmentId, 2), [
    AuthOrchestrationOperateScope,
    AuthSourceControlWriteScope,
  ]);
  await using _screen = await render(ui);
  await expect
    .element(page.getByRole("button", { name: "Delete without importing" }))
    .toBeDisabled();
});

it("offers no delete while Docker is away, and a clean retry still asks first", async () => {
  const environmentId = EnvironmentId.make("env-away");
  const { decided, decision, ui } = setup(
    unavailable(environmentId),
    async () => previewWith(environmentId, 0),
    owner,
  );
  await using _screen = await render(ui);
  await expect.element(page.getByRole("button", { name: "Try again" })).toBeVisible();
  await expect.element(page.getByRole("button", { name: /delete/i })).not.toBeInTheDocument();

  await page.getByRole("button", { name: "Try again" }).click();
  const confirm = page.getByRole("button", { name: "Delete", exact: true });
  await expect.element(confirm).toBeVisible();
  expect(decided).not.toHaveBeenCalled();

  await confirm.click();
  expect(await decision).toEqual({
    action: "delete",
    forceContainerDelete: false,
    confirmations: new Map([[previewKeyForThread(environmentId, threadId), confirmation]]),
  });
});

it("displays non-zero Inside Docker preservation inventory and single Discard and delete button when no commits need import", async () => {
  const environmentId = EnvironmentId.make("env-vol-inventory");
  const volConfirmation: ContainerDeleteConfirmation = {
    token: "token-vol-1",
    previewedAt: at,
    entries: [{ threadId, generation: 1, revision: 3, contentDigest: "b".repeat(64) }],
  };
  const volumeState = aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(environmentId, threadId),
      environmentId,
      machineLabel: "Studio",
      outcome: {
        ok: true,
        result: {
          affected: [
            {
              _tag: "ready",
              threadId,
              title: "Fast mode work",
              unimportedCommits: 0,
              uncommittedFilesInVolume: 2,
              ignoredFilesInVolume: 3,
              stashCount: 1,
              tagCount: 0,
              unresolvedRefCount: 1,
              hasConflicts: true,
              workspaceMode: "volume",
              machineLabel: "Studio",
              checkedAt: at,
            },
          ],
          totalUnimportedCommits: 0,
          unavailableCount: 0,
          confirmation: volConfirmation,
        },
      },
    },
  ]);

  const { decision, ui } = setup(volumeState, async () => volumeState, owner);
  await using _screen = await render(ui);
  await expect.element(page.getByText("2 files inside Docker")).toBeVisible();
  await expect.element(page.getByText("3 files and folders inside Docker")).toBeVisible();
  await expect.element(page.getByText("1 stash")).toBeVisible();
  await expect.element(page.getByText("1 ref")).toBeVisible();
  await expect.element(page.getByText("Unresolved merge or rebase in progress")).toBeVisible();
  // Zero-count tags row is omitted.
  await expect.element(page.getByText("private tags")).not.toBeInTheDocument();

  await page.getByRole("button", { name: "Discard and delete" }).click();
  expect(await decision).toEqual({
    action: "delete",
    forceContainerDelete: true,
    confirmations: new Map([[previewKeyForThread(environmentId, threadId), volConfirmation]]),
  });
});

it("discloses both Host preservation and Inside Docker deletion on mixed bulk deletes and avoids misleading import copy without terminal access", async () => {
  const environmentId = EnvironmentId.make("env-mixed-bulk");
  const threadB = ThreadId.make("thread-vol-b");
  const bindConfirmation: ContainerDeleteConfirmation = {
    token: "token-bind-clean",
    previewedAt: at,
    entries: [{ threadId, generation: 1, revision: 1, requiresForce: false }],
  };
  const volConfirmation: ContainerDeleteConfirmation = {
    token: "token-vol-dirty",
    previewedAt: at,
    entries: [
      {
        threadId: threadB,
        generation: 1,
        revision: 2,
        contentDigest: "c".repeat(64),
        requiresForce: true,
      },
    ],
  };
  const mixedState = aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(environmentId, threadId),
      environmentId,
      machineLabel: "Studio",
      outcome: {
        ok: true,
        result: {
          affected: [
            {
              _tag: "ready",
              threadId,
              title: "Bind thread",
              unimportedCommits: 0,
              uncommittedFilesInVolume: null,
              workspaceMode: "bind_worktree",
              machineLabel: "Studio",
              checkedAt: at,
            },
          ],
          totalUnimportedCommits: 0,
          unavailableCount: 0,
          confirmation: bindConfirmation,
        },
      },
    },
    {
      key: previewKeyForThread(environmentId, threadB),
      environmentId,
      machineLabel: "Studio",
      outcome: {
        ok: true,
        result: {
          affected: [
            {
              _tag: "ready",
              threadId: threadB,
              title: "Volume thread",
              unimportedCommits: 0,
              uncommittedFilesInVolume: 0,
              ignoredFilesInVolume: 2,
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
          confirmation: volConfirmation,
        },
      },
    },
  ]);

  state.session = grantedSession([AuthOrchestrationOperateScope, AuthSourceControlWriteScope]);
  state.run.mockReset();
  void requestContainerDelete({
    kind: "bulk",
    title: "Delete 2 threads?",
    initialState: mixedState,
    refreshPreview: async () => mixedState,
  });
  const pending = useContainerDeleteDialogStore.getState().pending!;
  await using _screen = await render(
    <RegistryContext.Provider value={appAtomRegistry}>
      <ContainerDeleteDialog requestId={pending.id} request={pending.request} />
    </RegistryContext.Provider>,
  );

  await expect
    .element(
      page.getByText(
        /Host files stay on their machines, and Inside Docker workspaces are permanently deleted\./i,
      ),
    )
    .toBeVisible();
  await expect
    .element(
      page.getByText(
        "Discarding container workspace data requires terminal access to this machine.",
      ),
    )
    .toBeVisible();
  await expect.element(page.getByText(/Import commits first/i)).not.toBeInTheDocument();
  await expect.element(page.getByRole("button", { name: "Discard and delete" })).toBeDisabled();
});

it("falls back to unavailable mode with Try again when a volume preview has null preservation counts", async () => {
  const environmentId = EnvironmentId.make("env-vol-null-count");
  const brokenVolumeState = aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(environmentId, threadId),
      environmentId,
      machineLabel: "Studio",
      outcome: {
        ok: true,
        result: {
          affected: [
            {
              _tag: "ready",
              threadId,
              title: "Unknown volume",
              unimportedCommits: 0,
              uncommittedFilesInVolume: null,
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
          confirmation,
        },
      },
    },
  ]);

  const { ui } = setup(brokenVolumeState, async () => brokenVolumeState, owner);
  await using _screen = await render(ui);
  await expect.element(page.getByRole("button", { name: "Try again" })).toBeVisible();
  await expect.element(page.getByRole("button", { name: /delete/i })).not.toBeInTheDocument();
});

import { EnvironmentId, IsoDateTime, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  type ContainerApprovalDetail,
  type ContainerDeleteConfirmation,
  type ContainerEngineStatus,
  type ContainerThreadDeletionPreviewResult,
} from "@noli/contracts/containers";
import { describe, expect, it } from "vite-plus/test";

import { resolveContainerApprovalChoices } from "../chat/containerApproval.logic";
import {
  aggregateContainerDeletePreviews,
  canLaunchLocalDockerEngine,
  isContainerDeleteStaleError,
  needsContainerDeleteDialog,
  previewKeyForThread,
} from "./containerDelete.logic";

const envLocal = EnvironmentId.make("env-local");
const envRemote = EnvironmentId.make("env-remote");
const threadA = ThreadId.make("thread-a");
const threadB = ThreadId.make("thread-b");
const nowIso = IsoDateTime.make("2027-01-01T12:00:00.000Z");

function makeConfirmation(
  token: string,
  entries: ReadonlyArray<{
    readonly threadId: ThreadId;
    readonly generation: number;
    readonly revision: number;
  }>,
): ContainerDeleteConfirmation {
  return {
    token,
    previewedAt: nowIso,
    entries,
  };
}

describe("aggregateContainerDeletePreviews", () => {
  it("skips the delete dialog when ready with zero unimported commits and zero unavailable engines", () => {
    const confirmation = makeConfirmation("tok-clean", [
      { threadId: threadA, generation: 1, revision: 2 },
    ]);
    const preview: ContainerThreadDeletionPreviewResult = {
      affected: [
        {
          _tag: "ready",
          threadId: threadA,
          title: "Clean container",
          unimportedCommits: 0,
          uncommittedFilesInVolume: 0,
          workspaceMode: "bind_worktree",
          machineLabel: "MacBook",
          checkedAt: nowIso,
        },
      ],
      totalUnimportedCommits: 0,
      unavailableCount: 0,
      confirmation,
    };

    const state = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: { ok: true, result: preview },
      },
    ]);

    expect(needsContainerDeleteDialog(state)).toBe(false);
    expect(state.unavailableCount).toBe(0);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);
  });

  it("opens Mode 1 with server confirmation token when ready and unimported commits exist", () => {
    const confirmation = makeConfirmation("tok-dirty", [
      { threadId: threadA, generation: 1, revision: 4 },
    ]);
    const preview: ContainerThreadDeletionPreviewResult = {
      affected: [
        {
          _tag: "ready",
          threadId: threadA,
          title: "Dirty container",
          unimportedCommits: 3,
          uncommittedFilesInVolume: null,
          workspaceMode: "bind_worktree",
          machineLabel: "MacBook",
          checkedAt: nowIso,
        },
      ],
      totalUnimportedCommits: 3,
      unavailableCount: 0,
      confirmation,
    };

    const state = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: { ok: true, result: preview },
      },
    ]);

    expect(needsContainerDeleteDialog(state)).toBe(true);
    expect(state.unavailableCount).toBe(0);
    expect(state.totalUnimportedCommits).toBe(3);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);
  });

  it("opens Mode 2 and strips confirmation tokens whenever any thread is unavailable or preview fails", () => {
    const unavailablePreview: ContainerThreadDeletionPreviewResult = {
      affected: [
        {
          _tag: "unavailable",
          threadId: threadA,
          title: "Offline container",
          reason: "docker_stopped",
          detail: "Docker Desktop is stopped",
          machineLabel: "Workstation",
        },
      ],
      totalUnimportedCommits: 0,
      unavailableCount: 1,
      confirmation: null,
    };

    const unavailableState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "Workstation",
        outcome: { ok: true, result: unavailablePreview },
      },
    ]);

    expect(needsContainerDeleteDialog(unavailableState)).toBe(true);
    expect(unavailableState.unavailableCount).toBe(1);
    expect(unavailableState.confirmations).toBeNull();
    expect(unavailableState.unavailableMachineLabels).toEqual(["Workstation"]);

    const rpcErrorState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envRemote, threadB),
        environmentId: envRemote,
        machineLabel: "Linux box",
        outcome: { ok: false, error: "Connection lost" },
      },
    ]);

    expect(needsContainerDeleteDialog(rpcErrorState)).toBe(true);
    expect(rpcErrorState.unavailableCount).toBe(1);
    expect(rpcErrorState.previewError).toBe("Connection lost");
    expect(rpcErrorState.confirmations).toBeNull();
    expect(rpcErrorState.unavailableMachineLabels).toEqual(["Linux box"]);
  });

  it("deduplicates overlapping cascaded threads in bulk previews and preserves unavailable precedence", () => {
    const readyConfirmation = makeConfirmation("tok-ready", [
      { threadId: threadA, generation: 1, revision: 1 },
    ]);
    const state = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "Box A",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Shared child",
                unimportedCommits: 2,
                uncommittedFilesInVolume: 0,
                workspaceMode: "bind_worktree",
                machineLabel: "Box A",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 2,
            unavailableCount: 0,
            confirmation: readyConfirmation,
          },
        },
      },
      {
        key: previewKeyForThread(envLocal, threadB),
        environmentId: envLocal,
        machineLabel: "Box A",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "unavailable",
                threadId: threadA,
                title: "Shared child",
                reason: "docker_stopped",
                detail: "stopped",
                machineLabel: "Box A",
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 1,
            confirmation: null,
          },
        },
      },
    ]);

    expect(state.entries).toHaveLength(1);
    expect(state.entries[0]?.status).toBe("unavailable");
    expect(state.unavailableCount).toBe(1);
    expect(state.confirmations).toBeNull();
  });
});

describe("isContainerDeleteStaleError", () => {
  it("recognizes schema errors and serialized stale or raced-commit errors", () => {
    expect(
      isContainerDeleteStaleError(new ContainerDeleteConfirmationStaleError({ reason: "stale" })),
    ).toBe(true);
    expect(
      isContainerDeleteStaleError({
        _tag: "ContainerDeleteConfirmationStaleError",
        reason: "expired",
      }),
    ).toBe(true);
    expect(
      isContainerDeleteStaleError(
        new ContainerConfinementError({ code: "delete_confirmation_stale", reason: "stale" }),
      ),
    ).toBe(true);
    expect(
      isContainerDeleteStaleError(
        new ContainerConfinementError({ code: "unimported_commits", reason: "raced commit" }),
      ),
    ).toBe(true);
    expect(
      isContainerDeleteStaleError(
        new ContainerConfinementError({ code: "unsupported_driver", reason: "nope" }),
      ),
    ).toBe(false);
    expect(isContainerDeleteStaleError(new Error("boom"))).toBe(false);
  });
});

describe("canLaunchLocalDockerEngine", () => {
  const stoppedDesktop: ContainerEngineStatus = {
    status: "docker_stopped",
    product: "desktop",
    endpoint: "/var/run/docker.sock",
    canLaunchEngine: true,
    detail: null,
    retainedDeletes: 0,
    checkedAt: nowIso,
  };

  it("allows launching Docker only on the local desktop host when Docker Desktop or OrbStack is stopped", () => {
    const darwinBridge = {
      getClientPlatform: () => "darwin",
      openDockerApp: async () => ({ supported: true, opened: true }),
    };

    expect(
      canLaunchLocalDockerEngine({
        environmentId: envLocal,
        hostEnvironmentId: envLocal,
        engineStatus: stoppedDesktop,
        desktopBridge: darwinBridge,
      }),
    ).toBe(true);

    // Remote Mesh machine must never launch the local machine's Docker app.
    expect(
      canLaunchLocalDockerEngine({
        environmentId: envRemote,
        hostEnvironmentId: envLocal,
        engineStatus: stoppedDesktop,
        desktopBridge: darwinBridge,
      }),
    ).toBe(false);

    // Engines marked canLaunchEngine: false (e.g. Colima) must not offer Open Docker.
    expect(
      canLaunchLocalDockerEngine({
        environmentId: envLocal,
        hostEnvironmentId: envLocal,
        engineStatus: { ...stoppedDesktop, product: "colima", canLaunchEngine: false },
        desktopBridge: darwinBridge,
      }),
    ).toBe(false);

    // Linux desktop must not offer Open Docker.
    expect(
      canLaunchLocalDockerEngine({
        environmentId: envLocal,
        hostEnvironmentId: envLocal,
        engineStatus: stoppedDesktop,
        desktopBridge: {
          getClientPlatform: () => "linux",
          openDockerApp: async () => ({ supported: false, opened: false }),
        },
      }),
    ).toBe(false);
  });
});

describe("resolveContainerApprovalChoices", () => {
  const allPermitted = {
    decline: true,
    allowThread: true,
    allowProject: true,
    allowRo: true,
    allowRw: true,
  } as const;

  it("orders site answers with allowThread primary, omits project option without permission, and never shows allowOnce", () => {
    const siteDetail: ContainerApprovalDetail = {
      _tag: "site",
      host: "registry.npmjs.org",
      port: 443,
      answers: ["decline", "allowThread", "allowProject"],
    };

    expect(resolveContainerApprovalChoices(siteDetail, allPermitted)).toEqual({
      answers: ["decline", "allowProject", "allowThread"],
      primaryChoice: "allowThread",
    });

    // Remote Mesh viewer lacking AuthAccessWriteScope loses allowProject while keeping thread grant.
    expect(
      resolveContainerApprovalChoices(siteDetail, { ...allPermitted, allowProject: false }),
    ).toEqual({
      answers: ["decline", "allowThread"],
      primaryChoice: "allowThread",
    });
  });

  it("keeps allowRo as the primary choice for folder approvals even when rw is requested", () => {
    const folderDetail: ContainerApprovalDetail = {
      _tag: "folder",
      path: "/data/fixtures",
      requestedMode: "rw",
      answers: ["decline", "allowRo", "allowRw"],
    };

    expect(resolveContainerApprovalChoices(folderDetail, allPermitted)).toEqual({
      answers: ["decline", "allowRw", "allowRo"],
      primaryChoice: "allowRo",
    });

    // Viewer without terminal scope receives empty answers (rendering the read-only notice).
    expect(
      resolveContainerApprovalChoices(folderDetail, {
        decline: false,
        allowThread: false,
        allowProject: false,
        allowRo: false,
        allowRw: false,
      }),
    ).toEqual({
      answers: [],
      primaryChoice: "allowRo",
    });
  });
});

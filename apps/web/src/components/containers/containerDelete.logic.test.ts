import { CommandId, EnvironmentId, IsoDateTime, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  type ContainerApprovalDetail,
  type ContainerDeleteConfirmation,
  type ContainerEngineStatus,
  type ContainerThreadDeletionPreviewResult,
} from "@noli/contracts/containers";
import { OrchestrationV2DispatchCommandError } from "@noli/contracts/orchestrationV2";
import { ProjectMutationError } from "@noli/contracts/project";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { describe, expect, it } from "vite-plus/test";

import { deleteSelectedThreadEntries } from "../Sidebar.logic";
import { resolveContainerApprovalChoices } from "../chat/containerApproval.logic";
import {
  aggregateContainerDeletePreviews,
  canLaunchLocalDockerEngine,
  entryRequiresForceDelete,
  extractContainerDeleteStaleNotice,
  hasContainerThreadInCascade,
  isContainerDeleteStaleError,
  isThreadDeleteCancelled,
  mapThreadDeleteResultForBulk,
  needsContainerDeleteDialog,
  previewKeyForThread,
  resolveContainerDeleteDialogMode,
  THREAD_DELETE_CANCELLED,
} from "./containerDelete.logic";
import {
  cancelPendingContainerDelete,
  finishContainerDelete,
  requestContainerDelete,
  useContainerDeleteDialogStore,
} from "./containerDeleteDialogStore";

const envLocal = EnvironmentId.make("env-local");
const envRemote = EnvironmentId.make("env-remote");
const threadA = ThreadId.make("thread-a");
const threadB = ThreadId.make("thread-b");
const threadC = ThreadId.make("thread-c");
const cmdId = CommandId.make("cmd-delete-1");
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
    expect(resolveContainerDeleteDialogMode(state)).toBe("ready");
    expect(state.unavailableCount).toBe(0);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);
  });

  it("opens Mode 1 with server confirmation token when ready and unimported commits or volume files exist", () => {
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
    expect(resolveContainerDeleteDialogMode(state)).toBe("unimported");
    expect(state.unavailableCount).toBe(0);
    expect(state.totalUnimportedCommits).toBe(3);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);

    // Volume uncommitted files alone (0 commits) also enter Mode 1 without losing confirmation tokens.
    const volumeOnlyState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Volume-dirty container",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 4,
                workspaceMode: "volume",
                machineLabel: "MacBook",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation,
          },
        },
      },
    ]);
    expect(needsContainerDeleteDialog(volumeOnlyState)).toBe(true);
    expect(resolveContainerDeleteDialogMode(volumeOnlyState)).toBe("unimported");
    expect(volumeOnlyState.totalUncommittedFilesInVolume).toBe(4);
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
    expect(resolveContainerDeleteDialogMode(unavailableState)).toBe("unavailable");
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
    expect(resolveContainerDeleteDialogMode(rpcErrorState)).toBe("unavailable");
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

  it("fails closed as unavailable when any volume-mode preservation count is null or confirmation is missing", () => {
    const confirmation = makeConfirmation("tok-vol-null", [
      { threadId: threadA, generation: 1, revision: 1 },
    ]);
    const nullCountState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "Studio",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Partial volume",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                ignoredFilesInVolume: null,
                stashCount: 0,
                tagCount: 0,
                unresolvedRefCount: 0,
                hasConflicts: false,
                workspaceMode: "volume",
                machineLabel: "Studio",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation,
          },
        },
      },
    ]);
    expect(nullCountState.unavailableCount).toBe(1);
    expect(nullCountState.confirmations).toBeNull();
    expect(nullCountState.unavailableMachineLabels).toEqual(["Studio"]);
    expect(nullCountState.previewError).not.toBeNull();
    expect(needsContainerDeleteDialog(nullCountState)).toBe(true);
    expect(resolveContainerDeleteDialogMode(nullCountState)).toBe("unavailable");

    // Non-empty ready volume preview with confirmation: null also fails closed as unavailable.
    const missingTokenState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "Studio",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Clean volume missing token",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                ignoredFilesInVolume: 0,
                stashCount: 0,
                tagCount: 0,
                unresolvedRefCount: 0,
                hasConflicts: false,
                workspaceMode: "volume",
                machineLabel: "Studio",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation: null,
          },
        },
      },
    ]);
    expect(missingTokenState.unavailableCount).toBe(1);
    expect(missingTokenState.confirmations).toBeNull();
    expect(needsContainerDeleteDialog(missingTokenState)).toBe(true);
    expect(resolveContainerDeleteDialogMode(missingTokenState)).toBe("unavailable");
  });

  it("isolates entryRequiresForceDelete between clean bind_worktree and dirty volume entries in mixed deletes", () => {
    const bindToken = makeConfirmation("tok-bind-clean", [
      { threadId: threadA, generation: 1, revision: 1 },
    ]);
    const volToken = makeConfirmation("tok-vol-dirty", [
      { threadId: threadB, generation: 1, revision: 2 },
    ]);
    const mixed = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "Studio",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Clean bind thread",
                unimportedCommits: 0,
                uncommittedFilesInVolume: null,
                workspaceMode: "bind_worktree",
                machineLabel: "Studio",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation: bindToken,
          },
        },
      },
      {
        key: previewKeyForThread(envLocal, threadB),
        environmentId: envLocal,
        machineLabel: "Studio",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadB,
                title: "Dirty Inside Docker thread",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                ignoredFilesInVolume: 5,
                stashCount: 0,
                tagCount: 0,
                unresolvedRefCount: 0,
                hasConflicts: false,
                workspaceMode: "volume",
                machineLabel: "Studio",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation: volToken,
          },
        },
      },
    ]);

    expect(mixed.hasVolumeWorkspace).toBe(true);
    expect(needsContainerDeleteDialog(mixed)).toBe(true);
    expect(resolveContainerDeleteDialogMode(mixed)).toBe("unimported");
    const entryA = mixed.entries.find((entry) => entry.threadId === threadA)!;
    const entryB = mixed.entries.find((entry) => entry.threadId === threadB)!;
    expect(entryRequiresForceDelete(entryA)).toBe(false);
    expect(entryRequiresForceDelete(entryB)).toBe(true);
  });
});

describe("isContainerDeleteStaleError & extractContainerDeleteStaleNotice", () => {
  it("recognizes real wire OrchestrationV2DispatchCommandError and ProjectMutationError with delete_confirmation_stale", () => {
    const threadDispatchStale = new OrchestrationV2DispatchCommandError({
      commandId: cmdId,
      commandType: "thread.delete",
      message: "Container state for thread thread-a changed since preview. Review deletion again.",
      detail: "Container state for thread thread-a changed since preview. Review deletion again.",
      code: "delete_confirmation_stale",
    });
    expect(isContainerDeleteStaleError(threadDispatchStale)).toBe(true);
    expect(extractContainerDeleteStaleNotice(threadDispatchStale)).toEqual({
      activeRun: false,
      detail: "Container state for thread thread-a changed since preview. Review deletion again.",
    });

    const activeRunDispatchStale = new OrchestrationV2DispatchCommandError({
      commandId: cmdId,
      commandType: "thread.delete",
      message: "Thread thread-a has an active run; stop it and preview deletion again.",
      detail: "Thread thread-a has an active run; stop it and preview deletion again.",
      code: "delete_confirmation_stale",
    });
    expect(isContainerDeleteStaleError(activeRunDispatchStale)).toBe(true);
    expect(extractContainerDeleteStaleNotice(activeRunDispatchStale)).toEqual({
      activeRun: true,
      detail: "Thread thread-a has an active run; stop it and preview deletion again.",
    });

    const unrelatedDispatch = new OrchestrationV2DispatchCommandError({
      commandId: cmdId,
      commandType: "thread.delete",
      message: "Failed to dispatch orchestration V2 command",
    });
    expect(isContainerDeleteStaleError(unrelatedDispatch)).toBe(false);

    const projectStale = new ProjectMutationError({
      commandId: cmdId,
      message:
        "Project threads changed while preparing forced container deletion. Review and try again.",
      code: "delete_confirmation_stale",
    });
    expect(isContainerDeleteStaleError(projectStale)).toBe(true);
    expect(extractContainerDeleteStaleNotice(projectStale)).toEqual({
      activeRun: false,
      detail:
        "Project threads changed while preparing forced container deletion. Review and try again.",
    });

    const unrelatedProjectError = new ProjectMutationError({
      commandId: cmdId,
      message: "Project not found.",
    });
    expect(isContainerDeleteStaleError(unrelatedProjectError)).toBe(false);
  });

  it("walks nested cause chains and recognizes direct schema errors", () => {
    const wrapped = new Error("outer wrapper", {
      cause: new ContainerDeleteConfirmationStaleError({ reason: "Token expired." }),
    });
    expect(isContainerDeleteStaleError(wrapped)).toBe(true);
    expect(extractContainerDeleteStaleNotice(wrapped)).toEqual({
      activeRun: false,
      detail: "Token expired.",
    });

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

describe("bulk delete cancellation safety", () => {
  it("never records a cancelled thread delete in deletedThreadKeys", async () => {
    const observedDeletedBeforeThreadB: Array<string> = [];
    const { deletedThreadKeys, firstFailure } = await deleteSelectedThreadEntries({
      entries: [{ threadKey: "env-local:thread-a" }, { threadKey: "env-local:thread-b" }],
      delete: async ({ threadKey }, currentDeleted) => {
        if (threadKey === "env-local:thread-a") {
          const cancelled = AsyncResult.success(THREAD_DELETE_CANCELLED);
          expect(isThreadDeleteCancelled(cancelled)).toBe(true);
          return mapThreadDeleteResultForBulk(cancelled);
        }
        observedDeletedBeforeThreadB.push(...currentDeleted);
        return mapThreadDeleteResultForBulk(AsyncResult.success(undefined));
      },
    });

    expect(firstFailure).toBeNull();
    expect(observedDeletedBeforeThreadB).toEqual([]);
    expect([...deletedThreadKeys]).toEqual(["env-local:thread-b"]);
  });
});

describe("hasContainerThreadInCascade", () => {
  it("detects direct and transitive container side-chats/subagents while ignoring independent forks", () => {
    const candidates = [
      {
        id: threadA,
        executionTarget: "host" as const,
        lineage: { parentThreadId: null, relationshipToParent: null, sideChat: false },
      },
      {
        id: threadB,
        executionTarget: "host" as const,
        lineage: { parentThreadId: threadA, relationshipToParent: "subagent", sideChat: false },
      },
      {
        id: threadC,
        executionTarget: "container" as const,
        lineage: { parentThreadId: threadB, relationshipToParent: null, sideChat: true },
      },
    ];
    expect(hasContainerThreadInCascade(threadA, "host", candidates)).toBe(true);

    const forkOnly = [
      {
        id: threadA,
        executionTarget: "host" as const,
        lineage: { parentThreadId: null, relationshipToParent: null, sideChat: false },
      },
      {
        id: threadB,
        executionTarget: "container" as const,
        lineage: { parentThreadId: threadA, relationshipToParent: "fork", sideChat: false },
      },
    ];
    expect(hasContainerThreadInCascade(threadA, "host", forkOnly)).toBe(false);
    // A caller without the thread's shell still finds its target among the candidates.
    expect(hasContainerThreadInCascade(threadB, undefined, forkOnly)).toBe(true);
    expect(hasContainerThreadInCascade(threadA, undefined, forkOnly)).toBe(false);
  });
});

describe("containerDeleteDialogStore requestId isolation", () => {
  const emptyPreviewState = aggregateContainerDeletePreviews([
    {
      key: previewKeyForThread(envLocal, threadA),
      environmentId: envLocal,
      machineLabel: "MacBook",
      outcome: { ok: false, error: "Docker stopped" },
    },
  ]);

  it("ignores stale finishContainerDelete calls after a newer request replaces the dialog", async () => {
    cancelPendingContainerDelete();
    const firstPromise = requestContainerDelete({
      kind: "thread",
      title: "Delete A?",
      initialState: emptyPreviewState,
      refreshPreview: async () => emptyPreviewState,
    });
    const firstId = useContainerDeleteDialogStore.getState().pending?.id;
    expect(firstId).toBeDefined();

    let secondResolved = false;
    const secondPromise = requestContainerDelete({
      kind: "thread",
      title: "Delete B?",
      initialState: emptyPreviewState,
      refreshPreview: async () => emptyPreviewState,
    }).then((result) => {
      secondResolved = true;
      return result;
    });
    const secondId = useContainerDeleteDialogStore.getState().pending?.id;
    expect(secondId).toBeDefined();
    expect(secondId).not.toBe(firstId);

    // First request was cancelled immediately when superseded by the second request.
    expect(await firstPromise).toEqual({ action: "cancel" });

    // A stale async completion for request #1 must NOT resolve request #2 or clear the store.
    finishContainerDelete(firstId!, { action: "delete", forceContainerDelete: false });
    await Promise.resolve();
    expect(secondResolved).toBe(false);
    expect(useContainerDeleteDialogStore.getState().pending?.id).toBe(secondId);

    // Resolving with the matching request #2 ID completes cleanly.
    finishContainerDelete(secondId!, { action: "cancel" });
    expect(await secondPromise).toEqual({ action: "cancel" });
    expect(useContainerDeleteDialogStore.getState().pending).toBeNull();
  });

  it("keeps a Mode 2 request pending when refreshPreview recovers cleanly until explicit confirmation", async () => {
    cancelPendingContainerDelete();
    const cleanState = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Recovered container",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                workspaceMode: "bind_worktree",
                machineLabel: "MacBook",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation: makeConfirmation("tok-clean", [
              { threadId: threadA, generation: 1, revision: 2 },
            ]),
          },
        },
      },
    ]);

    let resolved = false;
    const promise = requestContainerDelete({
      kind: "project",
      title: 'Remove "App"?',
      contextDescription: 'Remove project "App" and delete its 3 threads?',
      initialState: emptyPreviewState,
      refreshPreview: async () => cleanState,
    }).then((result) => {
      resolved = true;
      return result;
    });

    const pending = useContainerDeleteDialogStore.getState().pending!;
    expect(resolveContainerDeleteDialogMode(pending.request.initialState)).toBe("unavailable");
    expect(pending.request.initialState.confirmations).toBeNull();

    const refreshed = await pending.request.refreshPreview();
    expect(resolveContainerDeleteDialogMode(refreshed)).toBe("ready");
    expect(resolved).toBe(false);
    expect(useContainerDeleteDialogStore.getState().pending?.id).toBe(pending.id);

    finishContainerDelete(pending.id, { action: "delete", forceContainerDelete: false });
    expect(await promise).toEqual({ action: "delete", forceContainerDelete: false });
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

    expect(
      canLaunchLocalDockerEngine({
        environmentId: envRemote,
        hostEnvironmentId: envLocal,
        engineStatus: stoppedDesktop,
        desktopBridge: darwinBridge,
      }),
    ).toBe(false);

    expect(
      canLaunchLocalDockerEngine({
        environmentId: envLocal,
        hostEnvironmentId: envLocal,
        engineStatus: { ...stoppedDesktop, product: "colima", canLaunchEngine: false },
        desktopBridge: darwinBridge,
      }),
    ).toBe(false);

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

describe("Inside Docker volume preservation inventory aggregation", () => {
  it("enters Mode 1 for ignored files, stashes, private tags, unresolved refs, or conflicts even with zero commits and zero uncommitted files", () => {
    const confirmation = makeConfirmation("tok-vol-inv", [
      { threadId: threadA, generation: 1, revision: 3 },
    ]);
    const state = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Fast mode thread",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                ignoredFilesInVolume: 3,
                stashCount: 2,
                tagCount: 1,
                unresolvedRefCount: 1,
                hasConflicts: true,
                workspaceMode: "volume",
                machineLabel: "MacBook",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation,
          },
        },
      },
    ]);

    expect(needsContainerDeleteDialog(state)).toBe(true);
    expect(resolveContainerDeleteDialogMode(state)).toBe("unimported");
    expect(state.hasVolumeWorkspace).toBe(true);
    expect(state.totalIgnoredFilesInVolume).toBe(3);
    expect(state.totalStashes).toBe(2);
    expect(state.totalPrivateTags).toBe(1);
    expect(state.totalUnresolvedRefs).toBe(1);
    expect(state.hasAnyConflicts).toBe(true);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);
  });

  it("retains server confirmation tokens for clean volume-mode threads so clean delete forwards contentDigest", () => {
    const confirmation: ContainerDeleteConfirmation = {
      token: "tok-vol-clean",
      previewedAt: nowIso,
      entries: [{ threadId: threadA, generation: 1, revision: 2, contentDigest: "a".repeat(64) }],
    };
    const state = aggregateContainerDeletePreviews([
      {
        key: previewKeyForThread(envLocal, threadA),
        environmentId: envLocal,
        machineLabel: "MacBook",
        outcome: {
          ok: true,
          result: {
            affected: [
              {
                _tag: "ready",
                threadId: threadA,
                title: "Clean fast mode",
                unimportedCommits: 0,
                uncommittedFilesInVolume: 0,
                ignoredFilesInVolume: 0,
                stashCount: 0,
                tagCount: 0,
                unresolvedRefCount: 0,
                hasConflicts: false,
                workspaceMode: "volume",
                machineLabel: "MacBook",
                checkedAt: nowIso,
              },
            ],
            totalUnimportedCommits: 0,
            unavailableCount: 0,
            confirmation,
          },
        },
      },
    ]);

    expect(needsContainerDeleteDialog(state)).toBe(false);
    expect(state.hasVolumeWorkspace).toBe(true);
    expect(state.confirmations?.get(previewKeyForThread(envLocal, threadA))).toEqual(confirmation);
  });
});

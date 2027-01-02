import { useAtomValue } from "@effect/atom-react";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { AuthTerminalOperateScope } from "@noli/contracts/auth";
import { CommandId } from "@noli/contracts/baseSchemas";
import { part, plural, T, useGT, useMessages, Var } from "gt-react";
import { useEffect, useRef, useState } from "react";

import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { randomUUID } from "../../lib/utils";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { containerEnvironment } from "../../state/containers";
import { hostEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { useEnvironmentQuery } from "../../state/query";
import { readEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { Fact, Facts } from "../chat/DockerApproval";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogClose,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import {
  finishContainerDelete,
  type ContainerDeleteDialogRequest,
} from "./containerDeleteDialogStore";
import {
  entryHasPreservationData,
  hasNonCommitVolumeData,
  needsContainerDeleteDialog,
  resolveContainerDeleteDialogMode,
  waitForContainerOpSettlement,
  type ContainerDeleteEntrySummary,
  type ContainerDeletePreviewState,
} from "./containerDeleteHelpers";
import {
  canLaunchLocalDockerEngine,
  openLocalDockerApp,
  useOpenDockerEngineSettings,
} from "./containerNavigation";
import { suppressContainerOperationToast } from "./containerNotifications";

const MAX_LISTED_THREADS = 6;

function formatEntryDataLabel(
  entry: ContainerDeleteEntrySummary,
  gt: ReturnType<typeof useGT>,
): string {
  const parts: Array<string> = [];
  if (entry.unimportedCommits > 0) {
    parts.push(
      gt`${plural(
        { count: entry.unimportedCommits },
        {
          one: part`${{ count: entry.unimportedCommits }} commit`,
          other: part`${{ count: entry.unimportedCommits }} commits`,
        },
      )}`,
    );
  }
  if (entry.uncommittedFilesInVolume > 0) {
    parts.push(
      gt`${plural(
        { count: entry.uncommittedFilesInVolume },
        {
          one: part`${{ count: entry.uncommittedFilesInVolume }} uncommitted file`,
          other: part`${{ count: entry.uncommittedFilesInVolume }} uncommitted files`,
        },
      )}`,
    );
  }
  if (entry.ignoredFilesInVolume > 0) {
    parts.push(
      gt`${plural(
        { count: entry.ignoredFilesInVolume },
        {
          one: part`${{ count: entry.ignoredFilesInVolume }} ignored file or folder`,
          other: part`${{ count: entry.ignoredFilesInVolume }} ignored files and folders`,
        },
      )}`,
    );
  }
  if (entry.stashCount > 0) {
    parts.push(
      gt`${plural(
        { count: entry.stashCount },
        {
          one: part`${{ count: entry.stashCount }} stash`,
          other: part`${{ count: entry.stashCount }} stashes`,
        },
      )}`,
    );
  }
  if (entry.tagCount > 0) {
    parts.push(
      gt`${plural(
        { count: entry.tagCount },
        {
          one: part`${{ count: entry.tagCount }} private tag`,
          other: part`${{ count: entry.tagCount }} private tags`,
        },
      )}`,
    );
  }
  if (entry.unresolvedRefCount > 0) {
    parts.push(
      gt`${plural(
        { count: entry.unresolvedRefCount },
        {
          one: part`${{ count: entry.unresolvedRefCount }} private ref`,
          other: part`${{ count: entry.unresolvedRefCount }} private refs`,
        },
      )}`,
    );
  }
  if (entry.hasConflicts) {
    parts.push(gt`conflicts`);
  }
  return parts.join(", ");
}

/**
 * Reconciled container deletion dialog. Mode 1 offers import-and-delete or permission-gated force
 * delete; Mode 2 (Docker unavailable or preview error) never offers force-delete.
 */
export function ContainerDeleteDialog({
  requestId,
  request,
}: {
  readonly requestId: number;
  readonly request: ContainerDeleteDialogRequest;
}) {
  const gt = useGT();
  const m = useMessages();
  const documentVisible = useDocumentVisible();
  const hostEnvironmentId = useAtomValue(hostEnvironmentIdAtom);
  const openDockerEngineSettings = useOpenDockerEngineSettings();
  const importCommits = useAtomCommand(containerEnvironment.importCommits, {
    reportFailure: false,
  });

  const abortRef = useRef<AbortController | null>(null);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- aborts in-flight import settlement and guards post-await calls when the dialog unmounts
  useEffect(() => {
    const controller = new AbortController();
    abortRef.current = controller;
    return () => {
      controller.abort();
      if (abortRef.current === controller) {
        abortRef.current = null;
      }
    };
  }, []);

  const [state, setState] = useState<ContainerDeletePreviewState>(request.initialState);
  const [busy, setBusy] = useState<"importing" | "retrying" | null>(null);
  const [error, setError] = useState<string | null>(null);

  const mode = resolveContainerDeleteDialogMode(state);
  const isUnavailable = mode === "unavailable";
  const hasUnimported = mode === "unimported";
  const singleEnvironmentId =
    state.affectedEnvironmentIds.length === 1 ? state.affectedEnvironmentIds[0]! : null;

  // Read machine engine status only while in Mode 2 on a single local host to decide `[Open Docker]`.
  const engineQuery = useEnvironmentQuery(
    documentVisible && isUnavailable && singleEnvironmentId !== null
      ? containerEnvironment.engineStatus({ environmentId: singleEnvironmentId, input: {} })
      : null,
    m,
  );

  const canLaunchLocalDocker =
    singleEnvironmentId !== null &&
    canLaunchLocalDockerEngine({
      environmentId: singleEnvironmentId,
      hostEnvironmentId,
      engineStatus: engineQuery.data,
    });

  const canForceDelete =
    !isUnavailable &&
    state.confirmations !== null &&
    state.affectedEnvironmentIds.every((environmentId) =>
      readEnvironmentScope(environmentId, AuthTerminalOperateScope),
    );
  const canImportAll = state.entries
    .filter((entry) => entry.status === "ready" && entry.unimportedCommits > 0)
    .every((entry) =>
      appAtomRegistry.get(containerEnvironment.importCommits.permissionAtom(entry.environmentId)),
    );

  const handleRetry = async () => {
    if (busy !== null) return;
    // Unmounting clears the ref, so only a signal read before the wait can report it.
    const signal = abortRef.current?.signal;
    setBusy("retrying");
    setError(null);
    const next = await request.refreshPreview();
    if (signal?.aborted) return;
    setBusy(null);
    // Never delete directly on retry: even a clean preview requires an explicit Delete click.
    setState(next);
  };

  const handleImportAndDelete = async () => {
    if (busy !== null || isUnavailable) return;
    const signal = abortRef.current?.signal;
    setBusy("importing");
    setError(null);

    const toImport = state.entries.filter(
      (entry) => entry.status === "ready" && entry.unimportedCommits > 0,
    );
    const failedThreads: Array<string> = [];

    for (const entry of toImport) {
      if (signal?.aborted) return;
      const commandId = CommandId.make(randomUUID());
      const releaseToastSuppression = suppressContainerOperationToast(commandId);
      const accepted = await importCommits({
        environmentId: entry.environmentId,
        input: {
          commandId,
          threadId: entry.threadId,
        },
      });
      if (signal?.aborted) {
        releaseToastSuppression();
        return;
      }
      if (accepted._tag === "Failure") {
        releaseToastSuppression();
        if (isAtomCommandInterrupted(accepted)) {
          setBusy(null);
          return;
        }
        const failure = squashAtomCommandFailure(accepted);
        const detail = failure instanceof Error ? failure.message : gt`Import failed.`;
        failedThreads.push(`${entry.title || entry.threadId}: ${detail}`);
        continue;
      }
      const settled = await waitForContainerOpSettlement(
        entry.environmentId,
        entry.threadId,
        commandId,
        {
          timeoutMessage: gt`Timed out waiting for container commit import to finish.`,
          failedMessage: gt`Container commit import failed.`,
          resolveMessage: m,
        },
        signal === undefined ? {} : { signal },
      );
      releaseToastSuppression();
      if (signal?.aborted) return;
      if (!settled.ok) {
        failedThreads.push(`${entry.title || entry.threadId}: ${settled.error}`);
      }
    }

    const refreshed = await request.refreshPreview();
    if (signal?.aborted) return;
    setBusy(null);

    if (failedThreads.length > 0) {
      setState(refreshed);
      setError(
        gt`Could not import commits before deleting: ${{ detail: failedThreads.join("; ") }}`,
      );
      return;
    }

    if (!needsContainerDeleteDialog(refreshed)) {
      finishContainerDelete(requestId, {
        action: "delete",
        forceContainerDelete: false,
        confirmations: refreshed.confirmations,
      });
      return;
    }

    setState(refreshed);
    if (refreshed.unavailableCount > 0 || refreshed.previewError !== null) {
      setError(gt`Docker became unavailable while confirming the import. Nothing was deleted.`);
    } else {
      setError(gt`New unimported commits or container files remain. Review before deleting.`);
    }
  };

  const handleForceDelete = () => {
    if (busy !== null || !canForceDelete || state.confirmations === null) return;
    finishContainerDelete(requestId, {
      action: "delete",
      forceContainerDelete: true,
      confirmations: state.confirmations,
    });
  };

  const unavailableMachineText =
    state.unavailableMachineLabels.length > 0
      ? state.unavailableMachineLabels.join(", ")
      : gt`this machine`;

  const primaryMachineLabel = state.entries[0]?.machineLabel ?? unavailableMachineText;

  const affectedWithData = state.entries.filter(entryHasPreservationData);
  const showVolumeInventory = !isUnavailable && hasNonCommitVolumeData(state);
  const allEntriesVolume =
    state.entries.length > 0 && state.entries.every((entry) => entry.workspaceMode === "volume");
  const isMixedWorkspace = state.hasVolumeWorkspace && !allEntriesVolume;

  const importLabel =
    busy === "importing"
      ? gt`Importing…`
      : request.kind === "thread"
        ? gt`Import and delete`
        : gt`Import all and delete`;

  const descriptionContent = (() => {
    if (isUnavailable) {
      return (
        <T>
          Can't check{" "}
          <bdi>
            <Var>{unavailableMachineText}</Var>
          </bdi>{" "}
          for unimported commits while Docker is unavailable.
        </T>
      );
    }
    if (mode === "ready") {
      if (request.kind === "thread") {
        if (isMixedWorkspace) {
          return gt`No unimported commits or workspace changes remain. Host files stay on ${{ machine: primaryMachineLabel }}, and Inside Docker workspaces are permanently deleted.`;
        }
        return allEntriesVolume
          ? gt`No unimported commits or workspace changes remain. Deletes the container, its home folder, and its Inside Docker workspace.`
          : gt`No unimported commits remain. Deletes the container and its home folder. Host files stay on ${{ machine: primaryMachineLabel }}.`;
      }
      if (request.kind === "project") {
        if (isMixedWorkspace) {
          return gt`No unimported commits or workspace changes remain in this project's containers. Host files stay on their machines, and Inside Docker workspaces are permanently deleted.`;
        }
        return allEntriesVolume
          ? gt`No unimported commits or workspace changes remain in this project's containers.`
          : gt`No unimported commits remain in this project's containers. Host files stay on their machines.`;
      }
      if (isMixedWorkspace) {
        return gt`No unimported commits or workspace changes remain in the selected containers. Host files stay on their machines, and Inside Docker workspaces are permanently deleted.`;
      }
      return allEntriesVolume
        ? gt`No unimported commits or workspace changes remain in the selected containers.`
        : gt`No unimported commits remain in the selected containers. Host files stay on their machines.`;
    }
    if (state.totalUnimportedCommits === 0 && hasNonCommitVolumeData(state)) {
      if (request.kind === "thread") {
        return isMixedWorkspace
          ? gt`Affected containers have changes stored only inside Docker. Host files stay on ${{ machine: primaryMachineLabel }}, and Inside Docker workspaces are permanently deleted.`
          : gt`This container has changes stored only inside Docker. Deleting removes them permanently.`;
      }
      return isMixedWorkspace
        ? gt`Affected containers have changes stored only inside Docker across ${plural(
            { threads: affectedWithData.length },
            {
              one: part`${{ threads: affectedWithData.length }} thread`,
              other: part`${{ threads: affectedWithData.length }} threads`,
            },
          )}. Host files stay on their machines, and Inside Docker workspaces are permanently deleted.`
        : gt`Affected containers have changes stored only inside Docker across ${plural(
            { threads: affectedWithData.length },
            {
              one: part`${{ threads: affectedWithData.length }} thread`,
              other: part`${{ threads: affectedWithData.length }} threads`,
            },
          )}. Deleting removes them permanently.`;
    }
    if (request.kind === "thread") {
      if (isMixedWorkspace) {
        return gt`Affected containers have ${plural(
          { count: state.totalUnimportedCommits },
          {
            one: part`${{ count: state.totalUnimportedCommits }} unimported commit`,
            other: part`${{ count: state.totalUnimportedCommits }} unimported commits`,
          },
        )}. Host files stay on ${{ machine: primaryMachineLabel }}, and Inside Docker workspaces are permanently deleted.`;
      }
      return allEntriesVolume
        ? gt`This container has ${plural(
            { count: state.totalUnimportedCommits },
            {
              one: part`${{ count: state.totalUnimportedCommits }} unimported commit`,
              other: part`${{ count: state.totalUnimportedCommits }} unimported commits`,
            },
          )}. Its Inside Docker workspace is removed with the container.`
        : gt`This container has ${plural(
            { count: state.totalUnimportedCommits },
            {
              one: part`${{ count: state.totalUnimportedCommits }} unimported commit`,
              other: part`${{ count: state.totalUnimportedCommits }} unimported commits`,
            },
          )}. Host files stay on ${{ machine: primaryMachineLabel }}.`;
    }
    if (isMixedWorkspace) {
      return gt`Affected containers have ${plural(
        { commits: state.totalUnimportedCommits },
        {
          one: part`${{ commits: state.totalUnimportedCommits }} unimported commit`,
          other: part`${{ commits: state.totalUnimportedCommits }} unimported commits`,
        },
      )} across ${plural(
        { threads: affectedWithData.length },
        {
          one: part`${{ threads: affectedWithData.length }} thread`,
          other: part`${{ threads: affectedWithData.length }} threads`,
        },
      )}. Host files stay on their machines, and Inside Docker workspaces are permanently deleted.`;
    }
    return allEntriesVolume
      ? gt`Affected containers have ${plural(
          { commits: state.totalUnimportedCommits },
          {
            one: part`${{ commits: state.totalUnimportedCommits }} unimported commit`,
            other: part`${{ commits: state.totalUnimportedCommits }} unimported commits`,
          },
        )} across ${plural(
          { threads: affectedWithData.length },
          {
            one: part`${{ threads: affectedWithData.length }} thread`,
            other: part`${{ threads: affectedWithData.length }} threads`,
          },
        )}. Inside Docker workspaces are removed with their containers.`
      : gt`Affected containers have ${plural(
          { commits: state.totalUnimportedCommits },
          {
            one: part`${{ commits: state.totalUnimportedCommits }} unimported commit`,
            other: part`${{ commits: state.totalUnimportedCommits }} unimported commits`,
          },
        )} across ${plural(
          { threads: affectedWithData.length },
          {
            one: part`${{ threads: affectedWithData.length }} thread`,
            other: part`${{ threads: affectedWithData.length }} threads`,
          },
        )}. Host files stay on their machines.`;
  })();

  return (
    <Dialog
      open
      onOpenChange={(next) => {
        if (!next && busy === null) finishContainerDelete(requestId, { action: "cancel" });
      }}
    >
      <DialogPopup className="max-w-lg">
        <DialogHeader>
          <DialogTitle>{request.title}</DialogTitle>
          <DialogDescription>{descriptionContent}</DialogDescription>
        </DialogHeader>

        <DialogPanel>
          {request.staleNotice !== undefined ? (
            <div
              role="status"
              className="flex flex-col gap-1 rounded-sm border border-warning/40 bg-warning-surface px-2.5 py-2 text-xs text-warning-foreground"
            >
              <p>
                {request.staleNotice.activeRun ? (
                  <T>
                    A run is still active in this container. Stop the active run first, then check
                    again before deleting.
                  </T>
                ) : (
                  <T>
                    This container changed since the last check. Review it again before you delete.
                  </T>
                )}
              </p>
              {request.staleNotice.detail !== null ? (
                <p className="text-muted-foreground wrap-anywhere">{request.staleNotice.detail}</p>
              ) : null}
            </div>
          ) : null}

          {request.contextDescription !== undefined ? (
            <p className="whitespace-pre-line text-xs text-muted-foreground">
              {request.contextDescription}
            </p>
          ) : null}

          {showVolumeInventory ? (
            <Facts>
              {state.totalUncommittedFilesInVolume > 0 ? (
                <Fact label={gt({ context: "container delete fact" })`uncommitted`}>
                  <span className="tabular-nums">
                    {gt`${plural(
                      { count: state.totalUncommittedFilesInVolume },
                      {
                        one: part`${{ count: state.totalUncommittedFilesInVolume }} file inside Docker`,
                        other: part`${{ count: state.totalUncommittedFilesInVolume }} files inside Docker`,
                      },
                    )}`}
                  </span>
                </Fact>
              ) : null}
              {state.totalIgnoredFilesInVolume > 0 ? (
                <Fact label={gt({ context: "container delete fact" })`ignored`}>
                  <span className="tabular-nums">
                    {gt`${plural(
                      { count: state.totalIgnoredFilesInVolume },
                      {
                        one: part`${{ count: state.totalIgnoredFilesInVolume }} file or folder inside Docker`,
                        other: part`${{ count: state.totalIgnoredFilesInVolume }} files and folders inside Docker`,
                      },
                    )}`}
                  </span>
                </Fact>
              ) : null}
              {state.totalStashes > 0 ? (
                <Fact label={gt({ context: "container delete fact" })`stashes`}>
                  <span className="tabular-nums">
                    {gt`${plural(
                      { count: state.totalStashes },
                      {
                        one: part`${{ count: state.totalStashes }} stash`,
                        other: part`${{ count: state.totalStashes }} stashes`,
                      },
                    )}`}
                  </span>
                </Fact>
              ) : null}
              {state.totalPrivateTags > 0 ? (
                <Fact label={gt({ context: "container delete fact" })`private tags`}>
                  <span className="tabular-nums">
                    {gt`${plural(
                      { count: state.totalPrivateTags },
                      {
                        one: part`${{ count: state.totalPrivateTags }} tag`,
                        other: part`${{ count: state.totalPrivateTags }} tags`,
                      },
                    )}`}
                  </span>
                </Fact>
              ) : null}
              {state.totalUnresolvedRefs > 0 ? (
                <Fact label={gt({ context: "container delete fact" })`private refs`}>
                  <span className="tabular-nums">
                    {gt`${plural(
                      { count: state.totalUnresolvedRefs },
                      {
                        one: part`${{ count: state.totalUnresolvedRefs }} ref`,
                        other: part`${{ count: state.totalUnresolvedRefs }} refs`,
                      },
                    )}`}
                  </span>
                </Fact>
              ) : null}
              {state.hasAnyConflicts ? (
                <Fact label={gt({ context: "container delete fact" })`git state`}>
                  <T>Unresolved merge or rebase in progress</T>
                </Fact>
              ) : null}
            </Facts>
          ) : null}

          {!isUnavailable && request.kind !== "thread" && affectedWithData.length > 0 ? (
            <ul className="flex flex-col divide-y divide-border/60 rounded-sm border border-border bg-background px-3 py-1">
              {affectedWithData.slice(0, MAX_LISTED_THREADS).map((entry) => (
                <li
                  key={entry.key}
                  className="flex min-w-0 items-baseline justify-between gap-3 py-1.5 text-xs"
                >
                  <span className="min-w-0 flex-1 truncate text-foreground">
                    <bdi>{entry.title || entry.threadId}</bdi>
                  </span>
                  <span className="shrink-0 font-chrome text-2xs tabular-nums text-muted-foreground">
                    {formatEntryDataLabel(entry, gt)}
                  </span>
                </li>
              ))}
              {affectedWithData.length > MAX_LISTED_THREADS ? (
                <li className="py-1.5 font-chrome text-2xs text-muted-foreground">
                  <T>
                    And <Var>{affectedWithData.length - MAX_LISTED_THREADS}</Var> more
                  </T>
                </li>
              ) : null}
            </ul>
          ) : null}

          {isUnavailable && state.previewError !== null ? (
            <p className="text-xs text-muted-foreground wrap-anywhere">{state.previewError}</p>
          ) : null}

          {!isUnavailable && hasUnimported && !canForceDelete ? (
            <p className="text-xs text-muted-foreground">
              {state.totalUnimportedCommits > 0 ? (
                <T>
                  Deleting without importing requires terminal access to this machine. Import
                  commits first or cancel.
                </T>
              ) : (
                <T>Discarding container workspace data requires terminal access to this machine.</T>
              )}
            </p>
          ) : null}

          {error !== null ? (
            <p role="alert" className="text-xs text-destructive-foreground wrap-anywhere">
              {error}
            </p>
          ) : null}
        </DialogPanel>

        <DialogFooter>
          <DialogClose
            render={
              <Button
                variant="outline"
                disabled={busy !== null}
                onClick={() => finishContainerDelete(requestId, { action: "cancel" })}
              />
            }
          >
            <T>Cancel</T>
          </DialogClose>

          {isUnavailable ? (
            <>
              <Button
                variant="outline"
                disabled={busy !== null}
                onClick={() => {
                  finishContainerDelete(requestId, { action: "cancel" });
                  openDockerEngineSettings(singleEnvironmentId ?? undefined);
                }}
              >
                <T>Docker settings</T>
              </Button>
              {canLaunchLocalDocker ? (
                <Button
                  variant="outline"
                  disabled={busy !== null}
                  onClick={() => {
                    const product = engineQuery.data?.product ?? null;
                    void openLocalDockerApp(product);
                  }}
                >
                  <T>Open Docker</T>
                </Button>
              ) : null}
              <Button variant="default" disabled={busy !== null} onClick={() => void handleRetry()}>
                {busy === "retrying" ? gt`Checking…` : gt`Try again`}
              </Button>
            </>
          ) : hasUnimported ? (
            state.totalUnimportedCommits > 0 ? (
              <>
                <Button
                  variant="destructive-outline"
                  disabled={busy !== null || !canForceDelete}
                  onClick={handleForceDelete}
                >
                  <T>Delete without importing</T>
                </Button>
                <Button
                  variant="default"
                  disabled={busy !== null || !canImportAll}
                  onClick={() => void handleImportAndDelete()}
                >
                  {importLabel}
                </Button>
              </>
            ) : (
              <Button
                variant="destructive"
                disabled={busy !== null || !canForceDelete}
                onClick={handleForceDelete}
              >
                <T>Discard and delete</T>
              </Button>
            )
          ) : (
            <Button
              variant="destructive"
              disabled={busy !== null || (state.hasVolumeWorkspace && state.confirmations === null)}
              onClick={() =>
                finishContainerDelete(requestId, {
                  action: "delete",
                  forceContainerDelete: false,
                  confirmations: state.confirmations,
                })
              }
            >
              <T>Delete</T>
            </Button>
          )}
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

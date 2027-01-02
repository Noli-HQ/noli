import { useAtomValue } from "@effect/atom-react";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { AuthTerminalOperateScope } from "@noli/contracts/auth";
import { CommandId } from "@noli/contracts/baseSchemas";
import { part, plural, T, useGT, useMessages, Var } from "gt-react";
import { useState } from "react";

import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { randomUUID } from "../../lib/utils";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { containerEnvironment } from "../../state/containers";
import { hostEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { useEnvironmentQuery } from "../../state/query";
import { readEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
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
  needsContainerDeleteDialog,
  waitForContainerOpSettlement,
  type ContainerDeletePreviewState,
} from "./containerDeleteHelpers";
import {
  canLaunchLocalDockerEngine,
  openLocalDockerApp,
  useOpenDockerEngineSettings,
} from "./containerNavigation";

const MAX_LISTED_THREADS = 6;

/**
 * Reconciled container deletion dialog. Mode 1 offers import-and-delete or permission-gated force
 * delete; Mode 2 (Docker unavailable or preview error) never offers force-delete.
 */
export function ContainerDeleteDialog({
  request,
}: {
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

  const [state, setState] = useState<ContainerDeletePreviewState>(request.initialState);
  const [busy, setBusy] = useState<"importing" | "retrying" | null>(null);
  const [error, setError] = useState<string | null>(null);

  const isUnavailable = state.unavailableCount > 0 || state.previewError !== null;
  const hasUnimported = state.totalUnimportedCommits > 0 || state.totalUncommittedFilesInVolume > 0;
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
    setBusy("retrying");
    setError(null);
    const next = await request.refreshPreview();
    setBusy(null);
    if (!needsContainerDeleteDialog(next)) {
      finishContainerDelete({ action: "delete", forceContainerDelete: false });
      return;
    }
    setState(next);
  };

  const handleImportAndDelete = async () => {
    if (busy !== null || isUnavailable) return;
    setBusy("importing");
    setError(null);

    const toImport = state.entries.filter(
      (entry) => entry.status === "ready" && entry.unimportedCommits > 0,
    );
    const failedThreads: Array<string> = [];

    for (const entry of toImport) {
      const commandId = CommandId.make(randomUUID());
      const accepted = await importCommits({
        environmentId: entry.environmentId,
        input: {
          commandId,
          threadId: entry.threadId,
        },
      });
      if (accepted._tag === "Failure") {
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
        },
      );
      if (!settled.ok) {
        failedThreads.push(`${entry.title || entry.threadId}: ${settled.error}`);
      }
    }

    const refreshed = await request.refreshPreview();
    setBusy(null);

    if (failedThreads.length > 0) {
      setState(refreshed);
      setError(
        gt`Could not import commits before deleting: ${{ detail: failedThreads.join("; ") }}`,
      );
      return;
    }

    if (!needsContainerDeleteDialog(refreshed)) {
      finishContainerDelete({ action: "delete", forceContainerDelete: false });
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
    finishContainerDelete({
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

  const affectedWithData = state.entries.filter(
    (entry) =>
      entry.status === "ready" &&
      (entry.unimportedCommits > 0 || entry.uncommittedFilesInVolume > 0),
  );

  const importLabel =
    busy === "importing"
      ? gt`Importing…`
      : request.kind === "thread"
        ? gt`Import and delete`
        : gt`Import all and delete`;

  return (
    <Dialog
      open
      onOpenChange={(next) => {
        if (!next && busy === null) finishContainerDelete({ action: "cancel" });
      }}
    >
      <DialogPopup className="max-w-lg">
        <DialogHeader>
          <DialogTitle>{request.title}</DialogTitle>
          <DialogDescription>
            {isUnavailable ? (
              <T>
                Can't check{" "}
                <bdi>
                  <Var>{unavailableMachineText}</Var>
                </bdi>{" "}
                for unimported commits while Docker is unavailable.
              </T>
            ) : request.kind === "thread" ? (
              gt`This container has ${plural(
                { count: state.totalUnimportedCommits },
                {
                  one: part`${{ count: state.totalUnimportedCommits }} unimported commit`,
                  other: part`${{ count: state.totalUnimportedCommits }} unimported commits`,
                },
              )}. Host files stay on ${{ machine: primaryMachineLabel }}.`
            ) : (
              gt`Affected containers have ${plural(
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
              )}. Host files stay on their machines.`
            )}
          </DialogDescription>
        </DialogHeader>

        <DialogPanel>
          {request.staleNotice ? (
            <p
              role="status"
              className="rounded-sm border border-warning/40 bg-warning-surface px-2.5 py-2 text-xs text-warning-foreground"
            >
              <T>
                Container state changed while confirming deletion. Review the updated summary before
                continuing.
              </T>
            </p>
          ) : null}

          {!isUnavailable && state.totalUncommittedFilesInVolume > 0 ? (
            <p className="text-xs text-muted-foreground">
              {gt`${plural(
                { count: state.totalUncommittedFilesInVolume },
                {
                  one: part`${{ count: state.totalUncommittedFilesInVolume }} uncommitted file inside the container volume would also be removed.`,
                  other: part`${{ count: state.totalUncommittedFilesInVolume }} uncommitted files inside container volumes would also be removed.`,
                },
              )}`}
            </p>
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
                    {gt`${plural(
                      { count: entry.unimportedCommits },
                      {
                        one: part`${{ count: entry.unimportedCommits }} commit`,
                        other: part`${{ count: entry.unimportedCommits }} commits`,
                      },
                    )}`}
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
              <T>
                Deleting without importing requires terminal access to this machine. Import commits
                first or cancel.
              </T>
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
                onClick={() => finishContainerDelete({ action: "cancel" })}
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
                  finishContainerDelete({ action: "cancel" });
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
            <>
              <Button
                variant="destructive"
                disabled={busy !== null || !canForceDelete}
                onClick={handleForceDelete}
              >
                <T>Delete without importing</T>
              </Button>
              {state.totalUnimportedCommits > 0 ? (
                <Button
                  variant="default"
                  disabled={busy !== null || !canImportAll}
                  onClick={() => void handleImportAndDelete()}
                >
                  {importLabel}
                </Button>
              ) : null}
            </>
          ) : (
            <Button
              variant="destructive"
              disabled={busy !== null}
              onClick={() =>
                finishContainerDelete({ action: "delete", forceContainerDelete: false })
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

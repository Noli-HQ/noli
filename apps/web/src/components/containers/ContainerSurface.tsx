import { useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import { scopedThreadKey } from "@noli/client-runtime/environment";
import {
  mergeContainerBlockedPage,
  projectContainerWallState,
} from "@noli/client-runtime/state/containers";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { AuthOrchestrationOperateScope, AuthTerminalOperateScope } from "@noli/contracts/auth";
import { CommandId } from "@noli/contracts/baseSchemas";
import type {
  ContainerDeleteConfirmation,
  ContainerListBlockedResult,
  ContainerTaintReason,
} from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { part, plural, T, useGT, useMessages, Var } from "gt-react";
import {
  EllipsisIcon,
  ExternalLinkIcon,
  RefreshCwIcon,
  RotateCwIcon,
  ScrollTextIcon,
  SettingsIcon,
} from "lucide-react";
import { use, useEffect, useRef, useState } from "react";

import { useThreadActions } from "../../hooks/useThreadActions";
import { formatBytes } from "../../lib/formatBytes";
import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { cn, randomUUID } from "../../lib/utils";
import { containerEnvironment } from "../../state/containers";
import { useProject, useQuietThreadShell, useServerConfigs } from "../../state/entities";
import { hostEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { useEnvironmentQuery } from "../../state/query";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { HiddenThreadContext } from "../chat/backgroundThread";
import { formatCpuPercent, memoryTone } from "../docker/DockerStats";
import { BrailleMeter } from "../motion/BrailleMeter";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuSeparator, MenuTrigger } from "../ui/menu";
import { stackedThreadToast, toastManager } from "../ui/toast";
import { containerNoticeText } from "./containerNoticeCopy";
import { ContainerLogsDialog, RebuildContainerDialog } from "./ContainerDialogs";
import { ContinueOnHostDialog } from "./ContinueOnHostDialog";
import {
  canLaunchLocalDockerEngine,
  openLocalDockerApp,
  useOpenContainerSettings,
  useOpenDockerEngineSettings,
} from "./containerNavigation";
import { suppressContainerOperationToast } from "./containerNotifications";
import {
  containerStateLabel,
  ContainerStatusGlyph,
  containerStatusToneClass,
} from "./ContainerStatusGlyph";
import { ContainerWall } from "./ContainerWall";

const BLOCKED_PAGE_LIMIT = 20;
const METER_CELLS = 4;
const NO_READING = "–";

function taintReasonText(reason: ContainerTaintReason, gt: ReturnType<typeof useGT>): string {
  switch (reason) {
    case "port_squat":
      return gt`A program in the container took a port Noli needs.`;
    case "version_mismatch":
      return gt`This container is older than a required security update.`;
    case "bridge_error":
      return gt`Noli lost contact with the container.`;
  }
}

/**
 * Right-panel `Container` tab (`R`): top instrument strip with lifecycle status, CPU/memory
 * meters, actions menu, lifecycle/fault banners, and The Wall. Subscribes strictly while visible
 * and drops all live streams immediately when hidden (`idleTtlMs: 0`).
 */
export function ContainerSurface({
  threadRef,
  visible,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly visible: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  // Call visibility hooks unconditionally before computing `live` (Rules of Hooks).
  const documentVisible = useDocumentVisible();
  const hiddenThread = use(HiddenThreadContext);
  const live = visible && documentVisible && !hiddenThread;

  const { environmentId, threadId } = threadRef;
  const currentThreadKey = scopedThreadKey(threadRef);
  const environment = useServerConfigs().get(environmentId)?.environment;
  const hostEnvironmentId = useAtomValue(hostEnvironmentIdAtom);
  const servesContainers = environment?.capabilities.containers === true;
  const servesStats = environment?.capabilities.containerStats === true;
  const machineLabel = environment?.label ?? gt`this machine`;

  const shell = useQuietThreadShell(threadRef);
  const project = useProject(shell === null ? null : { environmentId, projectId: shell.projectId });
  const threadArchived = shell?.archivedAt != null;
  const isHostThread = shell !== null && shell.executionTarget !== "container";

  const stateQuery = useEnvironmentQuery(
    live && servesContainers && !isHostThread
      ? containerEnvironment.state({ environmentId, input: { threadId } })
      : null,
    m,
  );
  const opsState = useAtomValue(containerEnvironment.pendingOps(threadRef));

  const [blockedPaging, setBlockedPaging] = useState<{
    readonly threadKey: string;
    readonly pages: ReadonlyArray<ContainerListBlockedResult>;
  }>({ threadKey: currentThreadKey, pages: [] });
  if (blockedPaging.threadKey !== currentThreadKey) {
    setBlockedPaging({ threadKey: currentThreadKey, pages: [] });
  }
  const [loadingMoreBlocked, setLoadingMoreBlocked] = useState(false);

  const [rebuildOpen, setRebuildOpen] = useState(false);
  const [logsOpen, setLogsOpen] = useState(false);
  const [continueOnHostOpen, setContinueOnHostOpen] = useState(false);
  const [retryingEngine, setRetryingEngine] = useState(false);
  const [unsettling, setUnsettling] = useState(false);
  const [retentionState, setRetentionState] = useState<{
    readonly threadKey: string;
    readonly previewing: boolean;
    readonly activeOp: {
      readonly commandId: CommandId;
      readonly kind: "import" | "retry" | "discard";
    } | null;
    readonly discardPreview: {
      readonly summaryItems: ReadonlyArray<string>;
      readonly confirmation: ContainerDeleteConfirmation;
    } | null;
    readonly error: string | null;
  }>({
    threadKey: currentThreadKey,
    previewing: false,
    activeOp: null,
    discardPreview: null,
    error: null,
  });
  if (retentionState.threadKey !== currentThreadKey) {
    setRetentionState({
      threadKey: currentThreadKey,
      previewing: false,
      activeOp: null,
      discardPreview: null,
      error: null,
    });
  }

  const activeThreadKeyRef = useRef(currentThreadKey);
  const mountedRef = useRef(true);
  const suppressedToastCleanupsRef = useRef<Set<() => void>>(new Set());
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- tracks latest rendered threadKey and releases inline toast suppressions on thread switch or unmount
  useEffect(() => {
    activeThreadKeyRef.current = currentThreadKey;
    const cleanups = suppressedToastCleanupsRef.current;
    return () => {
      for (const release of cleanups) {
        release();
      }
      cleanups.clear();
    };
  }, [currentThreadKey]);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- guards post-await retention writes when unmounting
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const baseSnapshot = stateQuery.data;
  const snapshot =
    baseSnapshot === null
      ? null
      : blockedPaging.pages.reduce(
          (current, page) => mergeContainerBlockedPage(current, page),
          baseSnapshot,
        );
  const wallState =
    snapshot === null
      ? null
      : projectContainerWallState(snapshot, opsState.pendingOps, { threadArchived });
  const displayState = wallState?.displayState ?? null;

  const statsQuery = useEnvironmentQuery(
    live && servesContainers && !isHostThread && servesStats && displayState === "running"
      ? containerEnvironment.stats({ environmentId, input: { threadId } })
      : null,
    m,
  );

  const canRestart = useAtomValue(containerEnvironment.restart.permissionAtom(environmentId));
  const canRebuild = useAtomValue(containerEnvironment.rebuild.permissionAtom(environmentId));
  const canReadLogs = useEnvironmentScope(environmentId, AuthTerminalOperateScope);
  const canOperateThread = useEnvironmentScope(environmentId, AuthOrchestrationOperateScope);
  const canRetryEngine = useAtomValue(
    containerEnvironment.retryEngine.permissionAtom(environmentId),
  );
  const canPrepareHostFork = useAtomValue(
    containerEnvironment.prepareHostFork.permissionAtom(environmentId),
  );
  const canForkToHost = useAtomValue(containerEnvironment.forkToHost.permissionAtom(environmentId));
  const canImportCommits = useAtomValue(
    containerEnvironment.importCommits.permissionAtom(environmentId),
  );
  const canRetryRetention = useAtomValue(
    containerEnvironment.importAndPurgeDeleted.permissionAtom(environmentId, {
      mode: "retry_retention",
    }),
  );
  const canDiscardRetention = useAtomValue(
    containerEnvironment.importAndPurgeDeleted.permissionAtom(environmentId, {
      mode: "discard",
    }),
  );
  const canPreviewDeletion = useAtomValue(
    containerEnvironment.previewThreadDeletion.permissionAtom(environmentId),
  );

  const restartCommand = useAtomCommand(containerEnvironment.restart, { reportFailure: true });
  const retryEngineCommand = useAtomCommand(containerEnvironment.retryEngine, {
    reportFailure: true,
  });
  const listBlockedCommand = useAtomCommand(containerEnvironment.listBlocked, {
    reportFailure: true,
  });
  const importCommitsCommand = useAtomCommand(containerEnvironment.importCommits, {
    reportFailure: false,
  });
  const importAndPurgeCommand = useAtomCommand(containerEnvironment.importAndPurgeDeleted, {
    reportFailure: false,
  });
  const previewDeletionCommand = useAtomCommand(containerEnvironment.previewThreadDeletion, {
    reportFailure: false,
  });

  const { unsettleThread, unarchiveThread } = useThreadActions();
  const openContainerSettings = useOpenContainerSettings();
  const openDockerEngineSettings = useOpenDockerEngineSettings();

  if (!servesContainers) {
    return (
      <div className="@container/container flex min-h-0 flex-1 flex-col">
        <p className="px-3 py-4 text-sm text-muted-foreground">
          <T>This machine's Noli does not support containers yet.</T>
        </p>
      </div>
    );
  }

  if (isHostThread) {
    return (
      <div className="@container/container flex min-h-0 flex-1 flex-col">
        <p className="px-3 py-4 text-sm text-muted-foreground">
          <T>This thread runs on the host.</T>
        </p>
      </div>
    );
  }

  const handleRestart = () => {
    void restartCommand({
      environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId,
      },
    });
  };

  const handleRetryEngine = async () => {
    setRetryingEngine(true);
    await retryEngineCommand({ environmentId, input: {} });
    setRetryingEngine(false);
  };

  const handleUnsettle = async () => {
    if (!canOperateThread) return;
    setUnsettling(true);
    const result = await unsettleThread(threadRef);
    setUnsettling(false);
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const failure = squashAtomCommandFailure(result);
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Failed to unsettle thread`,
          description: thrownErrorMessage(failure, m) ?? gt`An error occurred.`,
          data: { threadRef },
        }),
      );
    }
  };

  const handleUnarchive = async () => {
    if (!canOperateThread) return;
    setUnsettling(true);
    const result = await unarchiveThread(threadRef);
    setUnsettling(false);
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const failure = squashAtomCommandFailure(result);
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: gt`Failed to unarchive thread`,
          description: thrownErrorMessage(failure, m) ?? gt`An error occurred.`,
          data: { threadRef },
        }),
      );
    }
  };

  const handleLoadMoreBlocked = async () => {
    if (snapshot === null || snapshot.blockedNextCursor === null || loadingMoreBlocked) return;
    setLoadingMoreBlocked(true);
    const result = await listBlockedCommand({
      environmentId,
      input: {
        threadId,
        cursor: snapshot.blockedNextCursor,
        limit: BLOCKED_PAGE_LIMIT,
      },
    });
    setLoadingMoreBlocked(false);
    if (result._tag === "Success") {
      setBlockedPaging((current) =>
        current.threadKey === currentThreadKey
          ? { ...current, pages: [...current.pages, result.value] }
          : current,
      );
    }
  };

  const isCurrentRetentionTarget = (expectedKey: string): boolean =>
    mountedRef.current && activeThreadKeyRef.current === expectedKey;

  const activeRetentionOp = retentionState.activeOp;
  const activeRetentionPending =
    activeRetentionOp !== null && opsState.pendingOps.has(activeRetentionOp.commandId);
  const retentionBusy: "retry" | "import" | "preview" | "discard" | null = retentionState.previewing
    ? "preview"
    : activeRetentionPending && activeRetentionOp !== null
      ? activeRetentionOp.kind
      : null;
  const retentionAsyncError =
    activeRetentionOp !== null
      ? (opsState.settledErrors.get(activeRetentionOp.commandId) ?? null)
      : null;
  const displayedRetentionError = retentionState.error ?? retentionAsyncError;
  const retentionDiscardPreview = retentionState.discardPreview;

  const handleRetentionImport = async () => {
    const targetKey = currentThreadKey;
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setRetentionState({
      threadKey: targetKey,
      previewing: false,
      activeOp: { commandId, kind: "import" },
      discardPreview: null,
      error: null,
    });
    const result = await importCommitsCommand({
      environmentId,
      input: {
        commandId,
        threadId,
      },
    });
    if (result._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      if (!isCurrentRetentionTarget(targetKey)) return;
      const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
      setRetentionState((current) =>
        current.threadKey !== targetKey
          ? current
          : {
              ...current,
              activeOp: current.activeOp?.commandId === commandId ? null : current.activeOp,
              error:
                failure === null
                  ? null
                  : failure instanceof Error
                    ? failure.message
                    : gt`Could not import commits from this container.`,
            },
      );
    }
  };

  const handleRetentionRetry = async () => {
    const targetKey = currentThreadKey;
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setRetentionState({
      threadKey: targetKey,
      previewing: false,
      activeOp: { commandId, kind: "retry" },
      discardPreview: null,
      error: null,
    });
    const result = await importAndPurgeCommand({
      environmentId,
      input: {
        commandId,
        threadId,
        mode: "retry_retention",
      },
    });
    if (result._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      if (!isCurrentRetentionTarget(targetKey)) return;
      const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
      setRetentionState((current) =>
        current.threadKey !== targetKey
          ? current
          : {
              ...current,
              activeOp: current.activeOp?.commandId === commandId ? null : current.activeOp,
              error:
                failure === null
                  ? null
                  : failure instanceof Error
                    ? failure.message
                    : gt`Could not inspect archived storage.`,
            },
      );
    }
  };

  const handleRetentionPreviewDiscard = async () => {
    const targetKey = currentThreadKey;
    setRetentionState({
      threadKey: targetKey,
      previewing: true,
      activeOp: null,
      discardPreview: null,
      error: null,
    });
    const result = await previewDeletionCommand({
      environmentId,
      input: { threadId },
    });
    if (!isCurrentRetentionTarget(targetKey)) return;
    if (result._tag === "Failure") {
      const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
      setRetentionState({
        threadKey: targetKey,
        previewing: false,
        activeOp: null,
        discardPreview: null,
        error:
          failure === null
            ? null
            : failure instanceof Error
              ? failure.message
              : gt`Can't discard volumes while Docker is unavailable.`,
      });
      return;
    }
    const confirmation = result.value.confirmation;
    const targetAffected = result.value.affected.find((item) => item.threadId === threadId);
    const volumeCountsIncomplete =
      targetAffected?._tag === "ready" &&
      targetAffected.workspaceMode === "volume" &&
      (targetAffected.uncommittedFilesInVolume === null ||
        targetAffected.ignoredFilesInVolume === null ||
        targetAffected.stashCount === null ||
        targetAffected.tagCount === null ||
        targetAffected.unresolvedRefCount === null);
    if (
      confirmation === null ||
      result.value.unavailableCount > 0 ||
      targetAffected?._tag !== "ready" ||
      volumeCountsIncomplete
    ) {
      setRetentionState({
        threadKey: targetKey,
        previewing: false,
        activeOp: null,
        discardPreview: null,
        error: gt`Can't inspect container volumes while Docker is unavailable. Try again once Docker is running.`,
      });
      return;
    }
    if (confirmation.entries.length !== 1 || confirmation.entries[0]?.threadId !== threadId) {
      setRetentionState({
        threadKey: targetKey,
        previewing: false,
        activeOp: null,
        discardPreview: null,
        error: gt`Child container threads still depend on this thread. Remove or clean up those child threads first.`,
      });
      return;
    }
    const items: Array<string> = [];
    if (targetAffected.unimportedCommits > 0) {
      items.push(
        gt`${plural(
          { count: targetAffected.unimportedCommits },
          {
            one: part`${{ count: targetAffected.unimportedCommits }} unimported commit`,
            other: part`${{ count: targetAffected.unimportedCommits }} unimported commits`,
          },
        )}`,
      );
    }
    const uncommitted = targetAffected.uncommittedFilesInVolume ?? 0;
    const ignored = targetAffected.ignoredFilesInVolume ?? 0;
    const stashes = targetAffected.stashCount ?? 0;
    const privateTags = targetAffected.tagCount ?? 0;
    const unresolvedRefs = targetAffected.unresolvedRefCount ?? 0;
    const hasConflicts = targetAffected.hasConflicts === true;
    if (uncommitted > 0) {
      items.push(
        gt`${plural(
          { count: uncommitted },
          {
            one: part`${{ count: uncommitted }} uncommitted file`,
            other: part`${{ count: uncommitted }} uncommitted files`,
          },
        )}`,
      );
    }
    if (ignored > 0) {
      items.push(
        gt`${plural(
          { count: ignored },
          {
            one: part`${{ count: ignored }} ignored file or folder`,
            other: part`${{ count: ignored }} ignored files and folders`,
          },
        )}`,
      );
    }
    if (stashes > 0) {
      items.push(
        gt`${plural(
          { count: stashes },
          {
            one: part`${{ count: stashes }} stash`,
            other: part`${{ count: stashes }} stashes`,
          },
        )}`,
      );
    }
    if (privateTags > 0) {
      items.push(
        gt`${plural(
          { count: privateTags },
          {
            one: part`${{ count: privateTags }} private tag`,
            other: part`${{ count: privateTags }} private tags`,
          },
        )}`,
      );
    }
    if (unresolvedRefs > 0) {
      items.push(
        gt`${plural(
          { count: unresolvedRefs },
          {
            one: part`${{ count: unresolvedRefs }} private ref`,
            other: part`${{ count: unresolvedRefs }} private refs`,
          },
        )}`,
      );
    }
    if (hasConflicts) {
      items.push(gt`unresolved Git conflicts`);
    }
    setRetentionState({
      threadKey: targetKey,
      previewing: false,
      activeOp: null,
      discardPreview: { summaryItems: items, confirmation },
      error: null,
    });
  };

  const handleRetentionConfirmDiscard = async () => {
    if (retentionDiscardPreview === null) return;
    const targetKey = currentThreadKey;
    const { confirmation } = retentionDiscardPreview;
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setRetentionState({
      threadKey: targetKey,
      previewing: false,
      activeOp: { commandId, kind: "discard" },
      discardPreview: null,
      error: null,
    });
    const result = await importAndPurgeCommand({
      environmentId,
      input: {
        commandId,
        threadId,
        mode: "discard",
        confirmation,
      },
    });
    if (result._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      if (!isCurrentRetentionTarget(targetKey)) return;
      const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
      setRetentionState((current) =>
        current.threadKey !== targetKey
          ? current
          : {
              ...current,
              activeOp: current.activeOp?.commandId === commandId ? null : current.activeOp,
              error:
                failure === null
                  ? null
                  : failure instanceof Error
                    ? failure.message
                    : gt`Could not discard container volumes.`,
            },
      );
    }
  };

  const canLaunchLocalDocker =
    snapshot !== null &&
    canLaunchLocalDockerEngine({
      environmentId,
      hostEnvironmentId,
      engineStatus: snapshot.engineStatus,
    });

  const stats = displayState === "running" ? statsQuery.data : null;
  const cpuPercent = stats?.cpuPercent ?? 0;
  const memPercent =
    stats && stats.memoryLimitBytes > 0 ? (stats.memoryBytes / stats.memoryLimitBytes) * 100 : 0;

  const engineIssue =
    snapshot === null || snapshot.engineStatus.status === "ready"
      ? null
      : snapshot.engineStatus.status;
  const isBusy = wallState?.restarting === true || wallState?.rebuilding === true;

  const statusLabel =
    wallState?.rebuilding === true
      ? gt`Rebuilding`
      : wallState?.restarting === true
        ? gt`Restarting`
        : displayState !== null
          ? m(containerStateLabel(displayState, engineIssue))
          : gt`Loading…`;

  const actionsDisabled = displayState === null || displayState === "deleted";
  const hasTopMenuActions =
    canRestart || canRebuild || canReadLogs || (canPrepareHostFork && canForkToHost);

  return (
    <div className="@container/container flex min-h-0 flex-1 flex-col">
      {/* Top bar */}
      <div className="flex shrink-0 flex-wrap items-center gap-x-4 gap-y-1.5 border-b border-border px-3 py-2">
        <div className="flex min-w-0 items-center gap-2">
          <span
            className={cn(
              "inline-flex shrink-0 items-center",
              containerStatusToneClass(displayState),
            )}
          >
            <ContainerStatusGlyph state={displayState} busy={isBusy} />
          </span>
          <span
            className={cn(
              "font-chrome text-xs font-semibold",
              containerStatusToneClass(displayState),
            )}
          >
            {statusLabel}
          </span>
        </div>

        {servesStats ? (
          <div className="flex flex-wrap items-center gap-x-4 gap-y-1">
            <span className="flex items-center gap-1.5">
              <span className="font-chrome text-2xs text-muted-foreground">
                <T>CPU</T>
              </span>
              <BrailleMeter
                value={stats !== null ? cpuPercent : 0}
                cells={METER_CELLS}
                className="h-3 w-auto"
              />
              <span className="font-chrome text-2xs tabular-nums text-foreground">
                {stats !== null ? formatCpuPercent(cpuPercent) : NO_READING}
              </span>
            </span>
            <span className="flex items-center gap-1.5">
              <span className="font-chrome text-2xs text-muted-foreground">
                <T>Mem</T>
              </span>
              <BrailleMeter
                value={stats !== null ? memPercent : 0}
                cells={METER_CELLS}
                tone={stats !== null ? memoryTone(memPercent) : null}
                className="h-3 w-auto"
              />
              <span className="font-chrome text-2xs tabular-nums text-foreground">
                {stats !== null
                  ? gt`${{ used: formatBytes(stats.memoryBytes) }} of ${{ limit: formatBytes(stats.memoryLimitBytes) }}`
                  : NO_READING}
              </span>
            </span>
          </div>
        ) : null}

        <div className="ms-auto flex shrink-0 items-center">
          <Menu>
            <MenuTrigger
              aria-label={gt`Container actions`}
              render={<Button size="icon-xs" variant="ghost" />}
            >
              <EllipsisIcon className="size-3.5" />
            </MenuTrigger>
            <MenuPopup align="end">
              {canRestart ? (
                <MenuItem
                  disabled={actionsDisabled || wallState?.restarting || wallState?.rebuilding}
                  onClick={handleRestart}
                >
                  <RotateCwIcon />
                  {gt({ context: "verb, restarts container" })`Restart`}
                </MenuItem>
              ) : null}
              {canRebuild ? (
                <MenuItem
                  disabled={actionsDisabled || wallState?.rebuilding}
                  onClick={() => setRebuildOpen(true)}
                >
                  <RefreshCwIcon />
                  {gt({ context: "verb, opens rebuild container dialog" })`Rebuild…`}
                </MenuItem>
              ) : null}
              {canReadLogs ? (
                <MenuItem disabled={actionsDisabled} onClick={() => setLogsOpen(true)}>
                  <ScrollTextIcon />
                  {gt({ context: "noun, container log output" })`Logs`}
                </MenuItem>
              ) : null}
              {canPrepareHostFork && canForkToHost ? (
                <MenuItem disabled={actionsDisabled} onClick={() => setContinueOnHostOpen(true)}>
                  <ExternalLinkIcon />
                  <T>Continue on Host…</T>
                </MenuItem>
              ) : null}
              {hasTopMenuActions ? <MenuSeparator /> : null}
              <MenuItem
                onClick={() =>
                  openContainerSettings({
                    environmentId,
                    ...(shell === null ? {} : { projectId: shell.projectId }),
                  })
                }
              >
                <SettingsIcon />
                <T>Container settings</T>
              </MenuItem>
            </MenuPopup>
          </Menu>
        </div>
      </div>

      {/* Body */}
      <div className="min-h-0 flex-1 overflow-y-auto">
        {stateQuery.error !== null ? (
          <p role="alert" className="px-3 py-4 text-sm text-destructive-foreground">
            {stateQuery.error}
          </p>
        ) : snapshot === null || wallState === null || displayState === null ? (
          <p className="px-3 py-4 text-sm text-muted-foreground">
            <T>Loading…</T>
          </p>
        ) : (
          <>
            {/* Lifecycle & fault banners */}
            {snapshot.pendingRestart && displayState === "running" ? (
              <div
                role="status"
                className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2 text-xs"
              >
                <span className="min-w-0 flex-1 text-foreground">
                  <T>Container settings changed. Restart to apply them.</T>
                </span>
                {canRestart ? (
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={wallState.restarting}
                    onClick={handleRestart}
                  >
                    {gt({ context: "verb, restarts container" })`Restart`}
                  </Button>
                ) : null}
              </div>
            ) : null}

            {displayState === "stopped" ? (
              <div className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-border bg-muted/40 px-3 py-2 text-xs">
                <span className="min-w-0 flex-1 text-muted-foreground">
                  <T>Stopped. Unsettle this thread to start it. Running programs don't restart.</T>
                </span>
                {canOperateThread ? (
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={unsettling}
                    onClick={() => void handleUnsettle()}
                  >
                    <T>Unsettle</T>
                  </Button>
                ) : null}
              </div>
            ) : null}

            {displayState === "archived" && snapshot.retentionBlockedReason == null ? (
              <div className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-border bg-muted/40 px-3 py-2 text-xs">
                <span className="min-w-0 flex-1 text-muted-foreground">
                  {snapshot.record.homeVolume === null &&
                  snapshot.record.gitdirVolume === null &&
                  (snapshot.workspaceVolume ?? null) === null ? (
                    <T>Archived. Container data deleted.</T>
                  ) : snapshot.record.workspaceMode === "volume" ? (
                    <T>
                      Archived. Inside Docker workspace, home folder, and private Git history kept
                      on{" "}
                      <bdi>
                        <Var>{machineLabel}</Var>
                      </bdi>
                      .
                    </T>
                  ) : (
                    <T>
                      Archived. Home folder and private Git history kept on{" "}
                      <bdi>
                        <Var>{machineLabel}</Var>
                      </bdi>
                      .
                    </T>
                  )}
                </span>
                {canOperateThread ? (
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={unsettling}
                    onClick={() => void handleUnarchive()}
                  >
                    <T>Unarchive</T>
                  </Button>
                ) : null}
              </div>
            ) : null}

            {snapshot.retentionBlockedReason != null &&
            snapshot.record.desiredState !== "deleted" &&
            snapshot.record.actualState !== "delete_pending_import" &&
            snapshot.record.actualState !== "deleted" ? (
              <div
                role="status"
                className="mx-3 mt-3 flex flex-col gap-2 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2 text-xs"
              >
                <div className="flex flex-col gap-0.5">
                  <p className="font-medium text-warning-foreground">
                    <T>Archived storage kept</T>
                  </p>
                  <p className="text-muted-foreground wrap-anywhere">
                    {snapshot.retentionBlockedReason}
                  </p>
                </div>
                <div className="flex flex-wrap items-center gap-1.5">
                  {canOperateThread ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={unsettling || retentionBusy !== null}
                      onClick={() => void handleUnarchive()}
                    >
                      <T>Unarchive</T>
                    </Button>
                  ) : null}
                  {canImportCommits ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={retentionBusy !== null}
                      onClick={() => void handleRetentionImport()}
                    >
                      {retentionBusy === "import" ? gt`Importing…` : gt`Import commits`}
                    </Button>
                  ) : null}
                  {canRetryRetention ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={retentionBusy !== null}
                      onClick={() => void handleRetentionRetry()}
                    >
                      {retentionBusy === "retry" ? gt`Checking…` : gt`Retry inspection`}
                    </Button>
                  ) : null}
                  {canDiscardRetention && canPreviewDeletion ? (
                    <Button
                      size="xs"
                      variant="ghost"
                      disabled={retentionBusy !== null}
                      onClick={() => void handleRetentionPreviewDiscard()}
                    >
                      {retentionBusy === "preview"
                        ? gt`Checking…`
                        : retentionBusy === "discard"
                          ? gt`Discarding…`
                          : gt`Discard volumes`}
                    </Button>
                  ) : null}
                </div>
                {retentionDiscardPreview !== null ? (
                  <div
                    role="region"
                    aria-label={gt`Confirm discarding archived volumes`}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-sm border border-border bg-background px-2.5 py-2"
                  >
                    <p className="min-w-0 flex-1 text-xs text-foreground">
                      {retentionDiscardPreview.summaryItems.length > 0
                        ? gt`Discard these volumes and lose ${{ items: retentionDiscardPreview.summaryItems.join(", ") }}?`
                        : gt`Discard these archived volumes? No unsaved commits or workspace changes remain.`}
                    </p>
                    <div className="flex shrink-0 items-center gap-1.5">
                      <Button
                        size="xs"
                        variant="outline"
                        disabled={retentionBusy !== null}
                        onClick={() =>
                          setRetentionState((current) => ({ ...current, discardPreview: null }))
                        }
                      >
                        <T>Cancel</T>
                      </Button>
                      <Button
                        size="xs"
                        variant="destructive"
                        disabled={!canDiscardRetention || retentionBusy !== null}
                        onClick={() => void handleRetentionConfirmDiscard()}
                      >
                        <T>Discard volumes</T>
                      </Button>
                    </div>
                  </div>
                ) : null}
                {displayedRetentionError !== null ? (
                  <p role="alert" className="text-xs text-destructive-foreground wrap-anywhere">
                    {displayedRetentionError}
                  </p>
                ) : null}
              </div>
            ) : null}

            {displayState === "waiting_for_docker" ? (
              <div
                role="status"
                className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2 text-xs"
              >
                <span className="min-w-0 flex-1 text-warning-foreground">
                  {engineIssue === null
                    ? null
                    : containerNoticeText(
                        { kind: "engine", phase: "thread", issue: engineIssue },
                        machineLabel,
                        m,
                      )}
                </span>
                <div className="flex flex-wrap items-center gap-1.5">
                  <Button
                    size="xs"
                    variant="outline"
                    onClick={() => openDockerEngineSettings(environmentId)}
                  >
                    {engineIssue === "rootless_docker" ? gt`Choose engine` : gt`Docker settings`}
                  </Button>
                  {canLaunchLocalDocker ? (
                    <Button
                      size="xs"
                      variant="default"
                      onClick={() => {
                        void openLocalDockerApp(snapshot.engineStatus.product);
                      }}
                    >
                      <T>Open Docker</T>
                    </Button>
                  ) : canRetryEngine ? (
                    <Button
                      size="xs"
                      variant="default"
                      disabled={retryingEngine}
                      onClick={() => void handleRetryEngine()}
                    >
                      <T>Try again</T>
                    </Button>
                  ) : null}
                </div>
              </div>
            ) : null}

            {snapshot.record.actualState === "delete_pending_import" ? (
              <div
                role="alert"
                className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2 text-xs"
              >
                <span className="min-w-0 flex-1 text-warning-foreground">
                  <T>
                    Container data is kept until unimported commits are imported or discarded in
                    Container storage.
                  </T>
                </span>
                <Button
                  size="xs"
                  variant="outline"
                  onClick={() =>
                    openContainerSettings({
                      environmentId,
                      hash: "container-storage",
                    })
                  }
                >
                  <T>Open container storage</T>
                </Button>
              </div>
            ) : displayState === "failed" ? (
              <div
                role="alert"
                className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-destructive/50 bg-destructive/10 px-3 py-2 text-xs"
              >
                <span className="min-w-0 flex-1 text-destructive-foreground wrap-anywhere">
                  {snapshot.record.lastError ?? gt`This container failed to start.`}
                </span>
                <div className="flex flex-wrap items-center gap-1.5">
                  {canRestart ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={wallState.restarting}
                      onClick={handleRestart}
                    >
                      {gt({ context: "verb, restarts container" })`Restart`}
                    </Button>
                  ) : null}
                  {canRebuild ? (
                    <Button
                      size="xs"
                      variant="default"
                      disabled={wallState.rebuilding}
                      onClick={() => setRebuildOpen(true)}
                    >
                      {gt({ context: "verb, opens rebuild container dialog" })`Rebuild…`}
                    </Button>
                  ) : null}
                </div>
              </div>
            ) : null}

            {displayState === "needs_rebuild" ? (
              <div
                role="alert"
                className="mx-3 mt-3 flex flex-wrap items-center gap-2 rounded-sm border border-destructive/50 bg-destructive/10 px-3 py-2 text-xs"
              >
                <div className="min-w-0 flex-1 text-destructive-foreground">
                  <p>
                    <T>Noli couldn't reconnect to this container. Rebuild it to continue.</T>
                  </p>
                  {snapshot.record.taintReason !== null ? (
                    <p className="mt-0.5 text-muted-foreground">
                      {taintReasonText(snapshot.record.taintReason, gt)}
                    </p>
                  ) : null}
                </div>
                {canRebuild ? (
                  <Button
                    size="xs"
                    variant="default"
                    disabled={wallState.rebuilding}
                    onClick={() => setRebuildOpen(true)}
                  >
                    {gt({ context: "verb, opens rebuild container dialog" })`Rebuild…`}
                  </Button>
                ) : null}
              </div>
            ) : null}

            <ContainerWall
              threadRef={threadRef}
              projectId={shell?.projectId ?? null}
              projectName={project?.title ?? null}
              machineLabel={machineLabel}
              snapshot={snapshot}
              opsState={opsState}
              threadArchived={threadArchived}
              loadingMoreBlocked={loadingMoreBlocked}
              onLoadMoreBlocked={() => void handleLoadMoreBlocked()}
            />
          </>
        )}
      </div>

      {rebuildOpen ? (
        <RebuildContainerDialog threadRef={threadRef} onOpenChange={setRebuildOpen} />
      ) : null}
      {logsOpen ? (
        <ContainerLogsDialog
          threadRef={threadRef}
          containerId={snapshot?.record.containerId ?? null}
          imageDigest={snapshot?.imageDigest ?? null}
          startedAt={snapshot?.startedAt ?? null}
          onOpenChange={setLogsOpen}
        />
      ) : null}
      {continueOnHostOpen ? (
        <ContinueOnHostDialog
          threadRef={threadRef}
          fallbackCommits={snapshot?.unimportedCommits ?? null}
          fallbackUncommittedFiles={snapshot?.uncommittedFiles ?? null}
          onOpenChange={setContinueOnHostOpen}
        />
      ) : null}
    </div>
  );
}

import { scopeThreadRef } from "@noli/client-runtime/environment";
import type { CommandId, EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ContainerOperationKind } from "@noli/contracts/containers";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { getMessages, msg } from "gt-react";

import type { AppRouter } from "../../router";
import { appAtomRegistry } from "../../rpc/atomRegistry";
import { containerEnvironment } from "../../state/containers";
import { stackedThreadToast, toastManager } from "../ui/toast";

const OPERATION_FAILURE_TITLES: Readonly<Record<ContainerOperationKind, string>> = {
  restart: msg("Could not restart container"),
  rebuild: msg("Could not rebuild container"),
  import_commits: msg("Could not import container commits"),
  retry_retention: msg("Could not check archived storage"),
  discard_volumes: msg("Could not discard container data"),
  grant_site: msg("Could not allow site for container"),
  revoke_grant: msg("Could not revoke container access"),
  fork_to_host: msg("Could not start Host thread"),
  fork_to_container: msg("Could not start Container thread"),
  release_held_files: msg("Could not release held files"),
};

const suppressedOperationIds = new Set<CommandId>();
let activeOperationToastsStop: (() => void) | null = null;

/**
 * Suppresses the global operation-failure toast for an operation whose failure is already rendered
 * inline (for example, `importCommits` inside `ContainerDeleteDialog`).
 */
export function suppressContainerOperationToast(commandId: CommandId): () => void {
  suppressedOperationIds.add(commandId);
  return () => {
    suppressedOperationIds.delete(commandId);
  };
}

/**
 * Surfaces deduplicated stacked error toasts when async container operations settle as failed
 * (including failures discovered after closing and reopening the panel). Idempotent across calls.
 */
export function startContainerOperationToasts(): () => void {
  if (activeOperationToastsStop !== null) return activeOperationToastsStop;
  const unsubscribe = containerEnvironment.onOperationFailure((event) => {
    if (suppressedOperationIds.has(event.commandId)) {
      suppressedOperationIds.delete(event.commandId);
      return;
    }
    void getMessages().then((m) => {
      toastManager.add(
        stackedThreadToast({
          type: "error",
          title: m(OPERATION_FAILURE_TITLES[event.kind]),
          description: event.error,
          data: {
            threadRef: scopeThreadRef(event.environmentId, event.threadId),
          },
        }),
      );
    });
  });
  const stop = () => {
    if (activeOperationToastsStop !== stop) return;
    activeOperationToastsStop = null;
    unsubscribe();
  };
  activeOperationToastsStop = stop;
  return stop;
}

/** Shows a toast linking to Settings › Agents › Containers › Storage when delete cleanup pauses. */
export function showDeletePendingImportToast(
  environmentId: EnvironmentId,
  navigateToStorage: () => void,
): void {
  void getMessages().then((m) => {
    const toastId = toastManager.add(
      stackedThreadToast({
        type: "warning",
        title: m(msg("Container data kept until commits are imported")),
        description: m(msg("Import or discard them in Container storage.")),
        timeout: 12_000,
        actionProps: {
          children: m(msg("Open container storage")),
          onClick: () => {
            toastManager.close(toastId);
            navigateToStorage();
          },
        },
      }),
    );
  });
}

const POST_DELETE_WATCH_MS = 30_000;

interface ActivePendingImportWatcher {
  baseline: number | null;
  inFlightCount: number;
  timer: ReturnType<typeof setTimeout> | null;
  router: Pick<AppRouter, "navigate">;
  unsubscribe: (() => void) | null;
  disposed: boolean;
}

const activeWatchersByEnv = new Map<EnvironmentId, ActivePendingImportWatcher>();

function disposePendingImportWatcher(
  environmentId: EnvironmentId,
  watcher: ActivePendingImportWatcher,
): void {
  if (watcher.disposed) return;
  watcher.disposed = true;
  if (watcher.timer !== null) {
    clearTimeout(watcher.timer);
    watcher.timer = null;
  }
  watcher.unsubscribe?.();
  watcher.unsubscribe = null;
  if (activeWatchersByEnv.get(environmentId) === watcher) {
    activeWatchersByEnv.delete(environmentId);
  }
}

function readCachedRetainedDeletes(environmentId: EnvironmentId): number | null {
  const live = appAtomRegistry.get(
    containerEnvironment.engineStatusLive({ environmentId, input: {} }),
  );
  if (AsyncResult.isSuccess(live)) return live.value.retainedDeletes;
  const query = appAtomRegistry.get(
    containerEnvironment.engineStatus({ environmentId, input: {} }),
  );
  if (AsyncResult.isSuccess(query)) return query.value.retainedDeletes;
  return null;
}

export interface PendingImportWatchHandle {
  /** Keeps the watcher alive for `POST_DELETE_WATCH_MS` after a non-forced delete commits. */
  readonly arm: () => void;
  /** Releases this delete's claim immediately when the delete fails, cancels, or was forced. */
  readonly cancel: () => void;
}

/**
 * Starts (or shares) one per-environment `engineStatusLive` watcher BEFORE dispatching a
 * non-forced container delete so the pre-delete `retainedDeletes` baseline is captured without
 * racing fast background cleanup or duplicating toasts during bulk deletes.
 */
export function beginContainerDeletePendingImportWatch(
  environmentId: EnvironmentId,
  router: Pick<AppRouter, "navigate">,
): PendingImportWatchHandle {
  let watcher = activeWatchersByEnv.get(environmentId);
  if (watcher === undefined || watcher.disposed) {
    const next: ActivePendingImportWatcher = {
      baseline: readCachedRetainedDeletes(environmentId),
      inFlightCount: 0,
      timer: null,
      router,
      unsubscribe: null,
      disposed: false,
    };
    activeWatchersByEnv.set(environmentId, next);
    const dispose = appAtomRegistry.subscribe(
      containerEnvironment.engineStatusLive({ environmentId, input: {} }),
      (result) => {
        if (next.disposed || !AsyncResult.isSuccess(result)) return;
        const count = result.value.retainedDeletes;
        if (next.baseline === null) {
          next.baseline = count;
          return;
        }
        if (count > next.baseline) {
          const targetRouter = next.router;
          disposePendingImportWatcher(environmentId, next);
          showDeletePendingImportToast(environmentId, () => {
            void targetRouter.navigate({
              to: "/settings/containers",
              search: {
                project: undefined,
                machine: environmentId,
                checkout: undefined,
              },
              hash: "container-storage",
            });
          });
        }
      },
      { immediate: true },
    );
    if (next.disposed) {
      dispose();
    } else {
      next.unsubscribe = dispose;
    }
    watcher = next;
  } else {
    watcher.router = router;
  }

  const scheduleExpiry = (target: ActivePendingImportWatcher) => {
    if (target.disposed) return;
    if (target.timer !== null) clearTimeout(target.timer);
    target.timer = setTimeout(() => {
      // A delete still waiting on its dialog keeps the watcher; releasing it starts a new timer.
      if (target.inFlightCount > 0) {
        target.timer = null;
        return;
      }
      disposePendingImportWatcher(environmentId, target);
    }, POST_DELETE_WATCH_MS);
  };
  const scheduleExpiryIfIdle = (target: ActivePendingImportWatcher) => {
    if (target.inFlightCount === 0) scheduleExpiry(target);
  };

  watcher.inFlightCount += 1;
  // An armed watcher reused mid-countdown gets its full window back.
  if (watcher.timer !== null) scheduleExpiry(watcher);
  let released = false;

  return {
    arm: () => {
      if (released) return;
      released = true;
      watcher.inFlightCount = Math.max(0, watcher.inFlightCount - 1);
      scheduleExpiryIfIdle(watcher);
    },
    cancel: () => {
      if (released) return;
      released = true;
      watcher.inFlightCount = Math.max(0, watcher.inFlightCount - 1);
      if (watcher.inFlightCount === 0 && watcher.timer === null) {
        disposePendingImportWatcher(environmentId, watcher);
      }
    },
  };
}

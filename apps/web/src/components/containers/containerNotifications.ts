import { scopeThreadRef } from "@noli/client-runtime/environment";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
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
  grant_site: msg("Could not allow site for container"),
  revoke_grant: msg("Could not revoke container access"),
  fork_to_host: msg("Could not start Host thread"),
  fork_to_container: msg("Could not start Container thread"),
  release_held_files: msg("Could not release held files"),
};

/**
 * Surfaces deduplicated stacked error toasts when async container operations settle as failed
 * (including failures discovered after closing and reopening the panel).
 */
export function startContainerOperationToasts(): () => void {
  return containerEnvironment.onOperationFailure((event) => {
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
        description: m(
          msg(
            "Unimported commits could not be imported automatically during deletion. Import or discard them in Container storage.",
          ),
        ),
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

/**
 * Watches a machine's event-driven container engine status briefly after a non-forced container
 * deletion commits. If background cleanup pauses in `delete_pending_import` (`retainedDeletes`
 * rises), shows a warning toast linking to Settings › Containers › Storage and stops immediately.
 */
export function watchContainerDeletePendingImport(
  environmentId: EnvironmentId,
  router: Pick<AppRouter, "navigate">,
): void {
  let done = false;
  let baseline: number | null = null;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let unsubscribe: (() => void) | null = null;

  const stop = () => {
    if (done) return;
    done = true;
    if (timer !== null) clearTimeout(timer);
    unsubscribe?.();
  };

  timer = setTimeout(stop, POST_DELETE_WATCH_MS);
  const dispose = appAtomRegistry.subscribe(
    containerEnvironment.engineStatusLive({ environmentId, input: {} }),
    (result) => {
      if (!AsyncResult.isSuccess(result)) return;
      const count = result.value.retainedDeletes;
      if (baseline === null) {
        baseline = count;
        return;
      }
      if (count > baseline) {
        stop();
        showDeletePendingImportToast(environmentId, () => {
          void router.navigate({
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
  if (done) dispose();
  else unsubscribe = dispose;
}

import { thrownErrorMessage } from "@noli/client-runtime/errors";
import { squashAtomCommandFailure } from "@noli/client-runtime/state/runtime";
import type { CommandId, EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type { M } from "gt-react";

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { containerEnvironment } from "../../state/containers";

export {
  aggregateContainerDeletePreviews,
  entryHasPreservationData,
  entryRequiresForceDelete,
  extractContainerDeleteStaleNotice,
  hasContainerThreadInCascade,
  hasNonCommitVolumeData,
  isContainerDeleteStaleError,
  isThreadDeleteCancelled,
  mapThreadDeleteResultForBulk,
  mapWithConcurrency,
  needsContainerDeleteDialog,
  previewKeyForProject,
  previewKeyForThread,
  resolveContainerDeleteDialogMode,
  THREAD_DELETE_CANCELLED,
  type ContainerDeleteEntrySummary,
  type ContainerDeletePreviewState,
  type ContainerDeleteStaleNotice,
  type PreviewTargetOutcome,
} from "./containerDelete.logic";

const IMPORT_SETTLEMENT_TIMEOUT_MS = 60_000;

/**
 * Event-driven wait for an accepted container operation (`commandId`) to settle in
 * `recentOperations` / `settledOperations`, subscribing to the thread's container state strictly
 * for the duration of the import and releasing immediately on settlement, stream failure, or abort.
 */
export function waitForContainerOpSettlement(
  environmentId: EnvironmentId,
  threadId: ThreadId,
  commandId: CommandId,
  messages: {
    readonly timeoutMessage: string;
    readonly failedMessage: string;
    readonly resolveMessage?: M;
  },
  options: {
    readonly timeoutMs?: number;
    readonly signal?: AbortSignal;
  } = {},
): Promise<{ readonly ok: true } | { readonly ok: false; readonly error: string }> {
  const timeoutMs = options.timeoutMs ?? IMPORT_SETTLEMENT_TIMEOUT_MS;
  const signal = options.signal;
  if (signal?.aborted) {
    return Promise.resolve({ ok: false, error: messages.failedMessage });
  }

  return new Promise((resolve) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let unsubscribeState: (() => void) | null = null;
    let unsubscribeOps: (() => void) | null = null;

    const onAbort = () => {
      finish({ ok: false, error: messages.failedMessage });
    };

    const finish = (
      outcome: { readonly ok: true } | { readonly ok: false; readonly error: string },
    ) => {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      unsubscribeState?.();
      unsubscribeOps?.();
      resolve(outcome);
    };

    signal?.addEventListener("abort", onAbort, { once: true });

    const checkOps = () => {
      const opsState = appAtomRegistry.get(
        containerEnvironment.pendingOps({ environmentId, threadId }),
      );
      const settledError = opsState.settledErrors.get(commandId);
      if (settledError !== undefined) {
        finish({ ok: false, error: settledError });
        return;
      }
      if (opsState.notifiedOpIds.includes(commandId) && !opsState.pendingOps.has(commandId)) {
        finish({ ok: true });
      }
    };

    timer = setTimeout(() => {
      finish({ ok: false, error: messages.timeoutMessage });
    }, timeoutMs);

    const stopOps = appAtomRegistry.subscribe(
      containerEnvironment.pendingOps({ environmentId, threadId }),
      () => checkOps(),
      { immediate: true },
    );
    if (settled) {
      stopOps();
      return;
    }
    unsubscribeOps = stopOps;

    const stopState = appAtomRegistry.subscribe(
      containerEnvironment.state({ environmentId, input: { threadId } }),
      (result) => {
        if (AsyncResult.isFailure(result)) {
          const failure = squashAtomCommandFailure(result);
          const detail =
            messages.resolveMessage === undefined
              ? failure instanceof Error
                ? failure.message
                : undefined
              : thrownErrorMessage(failure, messages.resolveMessage);
          finish({ ok: false, error: detail ?? messages.failedMessage });
          return;
        }
        if (!AsyncResult.isSuccess(result) || result.value === null) return;
        const match = result.value.recentOperations.find((op) => op.commandId === commandId);
        if (match === undefined || match.status === "pending") return;
        if (match.status === "succeeded") {
          finish({ ok: true });
        } else {
          finish({ ok: false, error: match.error ?? messages.failedMessage });
        }
      },
      { immediate: true },
    );
    if (settled) {
      stopState();
    } else {
      unsubscribeState = stopState;
    }
  });
}

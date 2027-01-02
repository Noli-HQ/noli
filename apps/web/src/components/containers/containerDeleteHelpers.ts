import type { CommandId, EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import * as AsyncResult from "effect/reactivity/AsyncResult";

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { containerEnvironment } from "../../state/containers";

export {
  aggregateContainerDeletePreviews,
  isContainerDeleteStaleError,
  mapWithConcurrency,
  needsContainerDeleteDialog,
  previewKeyForProject,
  previewKeyForThread,
  type ContainerDeleteEntrySummary,
  type ContainerDeletePreviewState,
  type PreviewTargetOutcome,
} from "./containerDelete.logic";

const IMPORT_SETTLEMENT_TIMEOUT_MS = 60_000;

/**
 * Event-driven wait for an accepted container operation (`commandId`) to settle in
 * `recentOperations` / `settledOperations`, subscribing to the thread's container state strictly
 * for the duration of the import and releasing immediately on settlement.
 */
export function waitForContainerOpSettlement(
  environmentId: EnvironmentId,
  threadId: ThreadId,
  commandId: CommandId,
  messages: {
    readonly timeoutMessage: string;
    readonly failedMessage: string;
  },
  timeoutMs = IMPORT_SETTLEMENT_TIMEOUT_MS,
): Promise<{ readonly ok: true } | { readonly ok: false; readonly error: string }> {
  return new Promise((resolve) => {
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let unsubscribeState: (() => void) | null = null;
    let unsubscribeOps: (() => void) | null = null;

    const finish = (
      outcome: { readonly ok: true } | { readonly ok: false; readonly error: string },
    ) => {
      if (settled) return;
      settled = true;
      if (timer !== null) clearTimeout(timer);
      unsubscribeState?.();
      unsubscribeOps?.();
      resolve(outcome);
    };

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

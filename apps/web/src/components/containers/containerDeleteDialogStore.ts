import type { ContainerDeleteConfirmation } from "@noli/contracts/containers";
import { create } from "zustand";

import type {
  ContainerDeletePreviewState,
  ContainerDeleteStaleNotice,
} from "./containerDelete.logic";

export type ContainerDeleteDialogResult =
  | { readonly action: "cancel" }
  | {
      readonly action: "delete";
      readonly forceContainerDelete: false;
      readonly confirmations?: ReadonlyMap<string, ContainerDeleteConfirmation> | null;
    }
  | {
      readonly action: "delete";
      readonly forceContainerDelete: true;
      readonly confirmations: ReadonlyMap<string, ContainerDeleteConfirmation>;
    };

export interface ContainerDeleteDialogRequest {
  readonly kind: "thread" | "bulk" | "project";
  readonly title: string;
  /** Optional multi-line removal context preserved when this dialog replaces the normal prompt. */
  readonly contextDescription?: string;
  readonly initialState: ContainerDeletePreviewState;
  readonly staleNotice?: ContainerDeleteStaleNotice;
  readonly refreshPreview: () => Promise<ContainerDeletePreviewState>;
}

interface PendingContainerDeleteRequest {
  readonly id: number;
  readonly request: ContainerDeleteDialogRequest;
  readonly resolve: (result: ContainerDeleteDialogResult) => void;
}

let nextRequestId = 0;

export const useContainerDeleteDialogStore = create<{
  pending: PendingContainerDeleteRequest | null;
}>(() => ({
  pending: null,
}));

/** Opens the root-hosted 3-action ContainerDeleteDialog and resolves with the user's decision. */
export function requestContainerDelete(
  request: ContainerDeleteDialogRequest,
): Promise<ContainerDeleteDialogResult> {
  useContainerDeleteDialogStore.getState().pending?.resolve({ action: "cancel" });
  const id = ++nextRequestId;
  return new Promise((resolve) => {
    useContainerDeleteDialogStore.setState({ pending: { id, request, resolve } });
  });
}

/** Resolves only the matching request ID so a stale unmounted dialog can never resolve a newer one. */
export function finishContainerDelete(
  requestId: number,
  result: ContainerDeleteDialogResult,
): void {
  const pending = useContainerDeleteDialogStore.getState().pending;
  if (pending === null || pending.id !== requestId) return;
  useContainerDeleteDialogStore.setState({ pending: null });
  pending.resolve(result);
}

/** Cancels whichever container delete request is currently open (used on root dialog host unmount). */
export function cancelPendingContainerDelete(): void {
  const pending = useContainerDeleteDialogStore.getState().pending;
  if (pending === null) return;
  useContainerDeleteDialogStore.setState({ pending: null });
  pending.resolve({ action: "cancel" });
}

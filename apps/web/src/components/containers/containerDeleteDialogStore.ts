import type { ContainerDeleteConfirmation } from "@noli/contracts/containers";
import { create } from "zustand";

import type { ContainerDeletePreviewState } from "./containerDeleteHelpers";

export type ContainerDeleteDialogResult =
  | { readonly action: "cancel" }
  | { readonly action: "delete"; readonly forceContainerDelete: false }
  | {
      readonly action: "delete";
      readonly forceContainerDelete: true;
      readonly confirmations: ReadonlyMap<string, ContainerDeleteConfirmation>;
    };

export interface ContainerDeleteDialogRequest {
  readonly kind: "thread" | "bulk" | "project";
  readonly title: string;
  readonly initialState: ContainerDeletePreviewState;
  readonly staleNotice?: boolean;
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

export function finishContainerDelete(result: ContainerDeleteDialogResult): void {
  const pending = useContainerDeleteDialogStore.getState().pending;
  useContainerDeleteDialogStore.setState({ pending: null });
  pending?.resolve(result);
}

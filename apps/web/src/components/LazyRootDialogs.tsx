import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@noli/client-runtime/environment";
import { lazy, Suspense, useEffect } from "react";

import { finishCustomSnooze, useCustomSnoozeRequest } from "./customSnoozeDialogStore";
import {
  cancelPendingContainerDelete,
  finishContainerDelete,
  useContainerDeleteDialogStore,
} from "./containers/containerDeleteDialogStore";
import {
  closeContainerDialog,
  containerDialogRequestAtom,
} from "./containers/containerDialogStore";
import { DialogWindow } from "./DialogWindow";
import { closeDockerCleanup, dockerCleanupRequestAtom } from "./docker/dockerCleanupDialogStore";
import { mcpAppDialogRequestAtom } from "./mcp/useInAnotherAppDialogStore";

const LazyCustomSnoozeDialog = lazy(() =>
  import("./CustomSnoozeDialog").then((module) => ({ default: module.CustomSnoozeDialog })),
);
const LazyDockerCleanupDialog = lazy(() =>
  import("./settings/DockerCleanupDialog").then((module) => ({
    default: module.DockerCleanupDialog,
  })),
);
const LazyContainerDeleteDialog = lazy(() =>
  import("./containers/ContainerDeleteDialog").then((module) => ({
    default: module.ContainerDeleteDialog,
  })),
);
const LazyRebuildContainerDialog = lazy(() =>
  import("./containers/ContainerDialogs").then((module) => ({
    default: module.RebuildContainerDialog,
  })),
);
const LazyContinueOnHostDialog = lazy(() =>
  import("./containers/ContinueOnHostDialog").then((module) => ({
    default: module.ContinueOnHostDialog,
  })),
);
const LazyHeldFilesDialog = lazy(() =>
  import("./containers/HeldFiles").then((module) => ({ default: module.HeldFilesDialog })),
);
const LazyUseInAnotherAppDialog = lazy(() =>
  import("./mcp/UseInAnotherAppDialog").then((module) => ({
    default: module.UseInAnotherAppDialog,
  })),
);

export function CustomSnoozeDialogHost() {
  const request = useCustomSnoozeRequest((state) => state.request);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- resolves any pending snooze request promise with null when the dialog host unmounts
  useEffect(() => () => finishCustomSnooze(null), []);
  if (!request) return null;
  return (
    <DialogWindow onWindowClosed={() => finishCustomSnooze(null)}>
      <Suspense fallback={null}>
        <LazyCustomSnoozeDialog />
      </Suspense>
    </DialogWindow>
  );
}

/** Hosted once at the root, so Cmd-K and Settings can open it from anywhere. */
export function UseInAnotherAppDialogHost() {
  const request = useAtomValue(mcpAppDialogRequestAtom);
  if (request === null) return null;
  return (
    <Suspense fallback={null}>
      <LazyUseInAnotherAppDialog requested={request.environmentId} />
    </Suspense>
  );
}

/** Prune and Clean up, opened from the Docker map, a lane, a thread's block or Cmd-K. */
export function DockerCleanupDialogHost() {
  const request = useAtomValue(dockerCleanupRequestAtom);
  if (request === null) return null;
  return (
    <DialogWindow onWindowClosed={closeDockerCleanup}>
      <Suspense fallback={null}>
        <LazyDockerCleanupDialog key={JSON.stringify(request)} request={request} />
      </Suspense>
    </DialogWindow>
  );
}

/** Reconciled 3-action deletion confirmation for container threads, bulk deletes, and projects. */
export function ContainerDeleteDialogHost() {
  const pending = useContainerDeleteDialogStore((state) => state.pending);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- cancels any pending container delete confirmation promise when the dialog host unmounts
  useEffect(() => () => cancelPendingContainerDelete(), []);
  if (pending === null) return null;
  return (
    <DialogWindow onWindowClosed={() => finishContainerDelete(pending.id, { action: "cancel" })}>
      <Suspense fallback={null}>
        <LazyContainerDeleteDialog
          key={pending.id}
          requestId={pending.id}
          request={pending.request}
        />
      </Suspense>
    </DialogWindow>
  );
}

/** A container's rebuild, Host fork and held-files dialogs, opened from the composer or Cmd-K. */
export function ContainerDialogHost() {
  const request = useAtomValue(containerDialogRequestAtom);
  if (request === null) return null;
  const { kind, threadRef } = request;
  const close = () => closeContainerDialog(request);
  const onOpenChange = (open: boolean) => {
    if (!open) close();
  };
  // Keyed, so one thread's review can never stand in for another's.
  return (
    <DialogWindow onWindowClosed={close}>
      <Suspense key={`${kind}:${scopedThreadKey(threadRef)}`} fallback={null}>
        {kind === "rebuild" ? (
          <LazyRebuildContainerDialog threadRef={threadRef} onOpenChange={onOpenChange} />
        ) : kind === "continue-on-host" ? (
          <LazyContinueOnHostDialog
            threadRef={threadRef}
            fallbackCommits={null}
            fallbackUncommittedFiles={null}
            onOpenChange={onOpenChange}
          />
        ) : (
          <LazyHeldFilesDialog threadRef={threadRef} onOpenChange={onOpenChange} />
        )}
      </Suspense>
    </DialogWindow>
  );
}

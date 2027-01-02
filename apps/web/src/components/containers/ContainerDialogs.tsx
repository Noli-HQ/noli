import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { CommandId } from "@noli/contracts/baseSchemas";
import { DOCKER_LOG_TAIL_MAX } from "@noli/contracts/docker";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { T, useGT, useMessages } from "gt-react";
import { use, useState } from "react";

import { useRelativeTimeState } from "../../hooks/useRelativeTimeState";
import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { useUnmountSignal } from "../../lib/useUnmountSignal";
import { randomUUID } from "../../lib/utils";
import { containerEnvironment } from "../../state/containers";
import { useEnvironmentQuery } from "../../state/query";
import { useAtomCommand } from "../../state/use-atom-command";
import { HiddenThreadContext } from "../chat/backgroundThread";
import { Button } from "../ui/button";
import { Checkbox } from "../ui/checkbox";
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
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

/** Confirms rebuilding a thread's container, with an unchecked option to clear its home folder. */
export function RebuildContainerDialog({
  threadRef,
  onOpenChange,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly onOpenChange: (open: boolean) => void;
}) {
  const gt = useGT();
  const rebuild = useAtomCommand(containerEnvironment.rebuild, { reportFailure: false });
  const [clearHome, setClearHome] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const unmountSignal = useUnmountSignal();

  const handleRebuild = async () => {
    if (submitting) return;
    const signal = unmountSignal.current;
    setSubmitting(true);
    setError(null);
    const result = await rebuild({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
        clearHome,
      },
    });
    if (signal?.aborted) return;
    setSubmitting(false);
    if (result._tag === "Success") {
      onOpenChange(false);
      return;
    }
    // After an interrupted request, such as a dropped connection, Rebuild tries again.
    const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
    setError(failure instanceof Error ? failure.message : gt`Could not start container rebuild.`);
  };
  // Escape or a click outside must not hide whether the rebuild started.
  const handleOpenChange = (open: boolean) => {
    if (open || !submitting) onOpenChange(open);
  };

  return (
    <Dialog open onOpenChange={handleOpenChange}>
      <DialogPopup className="max-w-md">
        <DialogHeader>
          <DialogTitle>
            <T>Rebuild this container?</T>
          </DialogTitle>
          <DialogDescription>
            <T>
              Everything running stops. Workspace files, private Git history, and the conversation
              stay.
            </T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <label className="flex cursor-pointer items-center gap-2.5 text-sm text-foreground">
            <Checkbox
              checked={clearHome}
              disabled={submitting}
              onCheckedChange={(checked) => setClearHome(checked === true)}
            />
            <span>
              <T>Also clear the home folder</T>
            </span>
          </label>
          {error !== null ? (
            <p role="alert" className="text-sm text-destructive-foreground">
              {error}
            </p>
          ) : null}
        </DialogPanel>
        <DialogFooter>
          <DialogClose render={<Button variant="outline" disabled={submitting} />}>
            <T>Cancel</T>
          </DialogClose>
          <Button variant="default" disabled={submitting} onClick={() => void handleRebuild()}>
            {submitting ? gt`Rebuilding…` : gt({ context: "verb, rebuilds container" })`Rebuild`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function shortDigest(digest: string): string {
  const hash = digest.startsWith("sha256:") ? digest.slice("sha256:".length) : digest;
  return hash.slice(0, 12);
}

/**
 * Bounded live log stream for a thread's container. Subscribes only while open and visible, and
 * surfaces container identity/uptime metadata kept out of the panel header.
 */
export function ContainerLogsDialog({
  threadRef,
  containerId,
  imageDigest,
  startedAt,
  onOpenChange,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly containerId: string | null;
  readonly imageDigest: string | null;
  readonly startedAt: string | null;
  readonly onOpenChange: (open: boolean) => void;
}) {
  const m = useMessages();
  const documentVisible = useDocumentVisible();
  const hiddenThread = use(HiddenThreadContext);
  const live = documentVisible && !hiddenThread;
  const startedRelative = useRelativeTimeState(startedAt ?? "");
  const logs = useEnvironmentQuery(
    live
      ? containerEnvironment.logs({
          environmentId: threadRef.environmentId,
          input: {
            threadId: threadRef.threadId,
            tail: DOCKER_LOG_TAIL_MAX,
            follow: true,
          },
        })
      : null,
    m,
  );

  const hasMetadata = startedAt !== null || imageDigest !== null || containerId !== null;

  return (
    <Dialog open onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-4xl">
        <DialogHeader>
          <DialogTitle>
            <T>Container logs</T>
          </DialogTitle>
          {logs.data?.truncated ? (
            <DialogDescription>
              <T>Earlier output is left out.</T>
            </DialogDescription>
          ) : null}
        </DialogHeader>
        <DialogPanel>
          {hasMetadata ? (
            <dl className="flex flex-wrap gap-x-5 gap-y-1 border-b border-border pb-2 font-chrome text-2xs">
              {startedAt !== null && startedRelative.status === "relative" ? (
                <div className="flex items-baseline gap-1.5">
                  <dt className="text-muted-foreground">
                    <T>Started</T>
                  </dt>
                  <dd className="text-foreground">{startedRelative.label}</dd>
                </div>
              ) : null}
              {imageDigest !== null ? (
                <div className="flex items-baseline gap-1.5">
                  <dt className="text-muted-foreground">
                    <T>Image</T>
                  </dt>
                  <SharedTooltipTrigger
                    label={imageDigest}
                    render={
                      <dd dir="ltr" className="text-foreground">
                        {shortDigest(imageDigest)}
                      </dd>
                    }
                  />
                </div>
              ) : null}
              {containerId !== null ? (
                <div className="flex items-baseline gap-1.5">
                  <dt className="text-muted-foreground">
                    <T>ID</T>
                  </dt>
                  <SharedTooltipTrigger
                    label={containerId}
                    render={
                      <dd dir="ltr" className="text-foreground">
                        {containerId.slice(0, 12)}
                      </dd>
                    }
                  />
                </div>
              ) : null}
            </dl>
          ) : null}
          {logs.error !== null ? (
            <p role="alert" className="text-sm text-destructive-foreground">
              {logs.error}
            </p>
          ) : (
            <div className="flex max-h-[60vh] flex-col-reverse overflow-auto rounded-sm border border-border bg-background">
              <pre
                dir="ltr"
                className="px-3 py-2 font-mono text-xs break-all whitespace-pre-wrap text-foreground/90"
              >
                {logs.data === null || logs.data.text === "" ? (
                  <span className="text-muted-foreground">
                    <T>Waiting for output…</T>
                  </span>
                ) : (
                  logs.data.text
                )}
              </pre>
            </div>
          )}
        </DialogPanel>
        <DialogFooter>
          <DialogClose render={<Button variant="outline" />}>
            <T>Close</T>
          </DialogClose>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

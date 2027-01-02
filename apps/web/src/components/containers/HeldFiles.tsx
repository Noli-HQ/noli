import { useAtomValue } from "@effect/atom-react";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { CommandId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  type ContainerHostForkHeldEntry,
  type ContainerHostForkReview,
} from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import * as Schema from "effect/Schema";
import { T, useGT, Var } from "gt-react";
import { type ReactNode, useEffect, useEffectEvent, useState } from "react";

import { useUnmountSignal } from "../../lib/useUnmountSignal";
import { randomUUID } from "../../lib/utils";
import { containerEnvironment } from "../../state/containers";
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
import { forgetHostFork } from "./hostForkStore";

const isConfinementError = Schema.is(ContainerConfinementError);

export function isHostForkStaleError(error: unknown): boolean {
  if (isConfinementError(error)) {
    return error.code === "host_fork_stale";
  }
  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    (error as { readonly code?: unknown }).code === "host_fork_stale"
  );
}

function heldChangeLabel(
  change: ContainerHostForkHeldEntry["change"],
  gt: ReturnType<typeof useGT>,
): string {
  switch (change) {
    case "added":
      return gt({ context: "git file change status" })`added`;
    case "modified":
      return gt({ context: "git file change status" })`modified`;
    case "deleted":
      return gt({ context: "git file change status" })`deleted`;
  }
}

/** The files a Host fork holds back, with why each could run on the host by itself. */
export function HeldFilesList({
  held,
  heldMore,
  children,
}: {
  readonly held: ReadonlyArray<ContainerHostForkHeldEntry>;
  readonly heldMore: number;
  /** What holding them back means here. */
  readonly children: ReactNode;
}) {
  const gt = useGT();
  return (
    <section
      aria-label={gt`Held files`}
      className="flex flex-col gap-1.5 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2.5"
    >
      <p className="font-chrome text-xs font-semibold text-warning-foreground">
        <T>Held back for review</T>
      </p>
      <p className="text-xs text-muted-foreground">{children}</p>
      <ul className="mt-1 flex max-h-40 flex-col gap-1 overflow-y-auto">
        {held.map((entry) => (
          <li
            key={`${entry.path}:${entry.change}`}
            className="flex min-w-0 flex-col gap-0.5 border-t border-border/50 pt-1 first:border-t-0 first:pt-0"
          >
            <div className="flex min-w-0 items-baseline gap-2">
              <code
                dir="ltr"
                className="min-w-0 flex-1 truncate font-chrome text-xs text-foreground"
              >
                {entry.path}
              </code>
              <span className="shrink-0 font-chrome text-2xs text-warning-foreground">
                {heldChangeLabel(entry.change, gt)}
              </span>
            </div>
            <span className="text-xs text-muted-foreground">{entry.reason}</span>
          </li>
        ))}
      </ul>
      {heldMore > 0 ? (
        <p className="font-chrome text-2xs text-muted-foreground">
          <T>
            And <Var>{heldMore}</Var> more
          </T>
        </p>
      ) : null}
    </section>
  );
}

/**
 * Reviews what a Host thread continued from a container still holds back, then releases exactly
 * the reviewed commit. The release is refused when the branch changed since, which reviews again.
 */
export function HeldFilesDialog({
  threadRef,
  onOpenChange,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly onOpenChange: (open: boolean) => void;
}) {
  const gt = useGT();
  const { environmentId, threadId } = threadRef;
  const canReview = useAtomValue(
    containerEnvironment.prepareHostFork.permissionAtom(environmentId),
  );
  const canRelease = useAtomValue(
    containerEnvironment.releaseHeldFiles.permissionAtom(environmentId),
  );
  const permitted = canReview && canRelease;
  const prepareHostFork = useAtomCommand(containerEnvironment.prepareHostFork, {
    reportFailure: false,
  });
  const releaseHeldFiles = useAtomCommand(containerEnvironment.releaseHeldFiles, {
    reportFailure: false,
  });

  const [review, setReview] = useState<ContainerHostForkReview | null>(null);
  const [busy, setBusy] = useState<"reviewing" | "releasing" | null>("reviewing");
  const [error, setError] = useState<string | null>(null);
  const unmountSignal = useUnmountSignal();

  const fetchReview = () =>
    prepareHostFork({
      environmentId,
      input: { commandId: CommandId.make(randomUUID()), threadId },
    });
  const applyReview = (result: Awaited<ReturnType<typeof fetchReview>>) => {
    setBusy(null);
    if (result._tag === "Success") {
      setReview(result.value);
      return;
    }
    // An interrupted read, such as a dropped connection, still needs a way to try again.
    const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
    setError(failure instanceof Error ? failure.message : gt`Could not read the held files.`);
  };
  const reviewAgain = async () => {
    const signal = unmountSignal.current;
    setBusy("reviewing");
    setReview(null);
    const result = await fetchReview();
    if (!signal?.aborted) applyReview(result);
  };

  const startReview = useEffectEvent(fetchReview);
  const finishReview = useEffectEvent(applyReview);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- loads the held-files review from the server when the dialog opens
  useEffect(() => {
    if (!permitted) return;
    let active = true;
    void startReview().then((result) => {
      if (active) finishReview(result);
    });
    return () => {
      active = false;
    };
  }, [permitted]);

  const release = async () => {
    if (review === null || busy !== null) return;
    const signal = unmountSignal.current;
    setBusy("releasing");
    setError(null);
    const result = await releaseHeldFiles({
      environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId,
        operationId: review.operationId,
        confirmedCommit: review.commitSha,
        confirmedDigest: review.digest,
      },
    });
    if (result._tag === "Success") forgetHostFork(threadRef);
    if (signal?.aborted) return;
    setBusy(null);
    if (result._tag === "Success") {
      onOpenChange(false);
      return;
    }
    const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
    setError(failure instanceof Error ? failure.message : gt`Could not release the held files.`);
    if (isHostForkStaleError(failure)) await reviewAgain();
  };
  // Escape or a click outside must not hide whether the files were released.
  const handleOpenChange = (open: boolean) => {
    if (open || busy !== "releasing") onOpenChange(open);
  };

  return (
    <Dialog open onOpenChange={handleOpenChange}>
      <DialogPopup className="max-w-lg">
        <DialogHeader>
          <DialogTitle>
            <T>Release held files?</T>
          </DialogTitle>
          <DialogDescription>
            <T>
              The container's agent wrote this work. Releasing it puts the held files in this
              worktree and lets the project's scripts run here.
            </T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          {!permitted ? (
            <p className="text-xs text-muted-foreground">
              <T>
                Releasing held files requires terminal, repository, and thread permissions on this
                machine.
              </T>
            </p>
          ) : busy === "reviewing" ? (
            <p role="status" className="text-xs text-muted-foreground">
              <T>Reading the held files…</T>
            </p>
          ) : review === null ? null : review.held.length > 0 ? (
            <HeldFilesList held={review.held} heldMore={review.heldMore}>
              <T>
                These files can run on the host by themselves, for example when you open or build
                the project. Read them before you release them.
              </T>
            </HeldFilesList>
          ) : (
            <p className="text-xs text-muted-foreground">
              <T>No files are held back. The project's scripts are still off.</T>
            </p>
          )}
          {error !== null ? (
            <p role="alert" className="text-xs text-destructive-foreground wrap-anywhere">
              {error}
            </p>
          ) : null}
        </DialogPanel>
        <DialogFooter>
          <DialogClose render={<Button variant="outline" disabled={busy === "releasing"} />}>
            <T>Cancel</T>
          </DialogClose>
          {review === null && error !== null && permitted ? (
            <Button
              variant="default"
              disabled={busy !== null}
              onClick={() => {
                setError(null);
                void reviewAgain();
              }}
            >
              <T>Try again</T>
            </Button>
          ) : (
            <Button
              variant="default"
              disabled={!permitted || review === null || busy !== null}
              onClick={() => void release()}
            >
              {busy === "releasing" ? gt`Releasing…` : gt`Release files`}
            </Button>
          )}
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

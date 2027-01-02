import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@noli/client-runtime/environment";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { CommandId } from "@noli/contracts/baseSchemas";
import type { ContainerHostForkReview } from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { useNavigate } from "@tanstack/react-router";
import { part, plural, T, useGT, Var } from "gt-react";
import { useEffect, useEffectEvent, useState } from "react";

import { useUnmountSignal } from "../../lib/useUnmountSignal";
import { randomUUID } from "../../lib/utils";
import { containerEnvironment } from "../../state/containers";
import { useServerConfigs } from "../../state/entities";
import { useAtomCommand } from "../../state/use-atom-command";
import { buildThreadRouteParams } from "../../threadRoutes";
import { Fact, Facts } from "../chat/DockerApproval";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogClose,
  DialogFooter,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
} from "../ui/dialog";
import { HeldFilesList, isHostForkStaleError } from "./HeldFiles";
import { rememberHostFork } from "./hostForkStore";

/**
 * Human-initiated confirmation dialog for forking a confined Container thread into a new Host
 * thread + worktree. Reviews held files before confirming and navigates to the new thread on
 * durable acceptance.
 */
export function ContinueOnHostDialog({
  threadRef,
  fallbackCommits,
  fallbackUncommittedFiles,
  onOpenChange,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly fallbackCommits: number | null;
  readonly fallbackUncommittedFiles: number | null;
  readonly onOpenChange: (open: boolean) => void;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  const configs = useServerConfigs();
  const machineLabel = configs.get(threadRef.environmentId)?.environment.label ?? gt`this machine`;

  const canPrepare = useAtomValue(
    containerEnvironment.prepareHostFork.permissionAtom(threadRef.environmentId),
  );
  const canFork = useAtomValue(
    containerEnvironment.forkToHost.permissionAtom(threadRef.environmentId),
  );
  const prepareHostFork = useAtomCommand(containerEnvironment.prepareHostFork, {
    reportFailure: false,
  });
  const forkToHost = useAtomCommand(containerEnvironment.forkToHost, { reportFailure: false });

  const [review, setReview] = useState<ContainerHostForkReview | null>(null);
  const [prevCanPrepare, setPrevCanPrepare] = useState(canPrepare);
  const [preparing, setPreparing] = useState(canPrepare);
  const [submitting, setSubmitting] = useState(false);
  const [staleNotice, setStaleNotice] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const unmountSignal = useUnmountSignal();

  if (prevCanPrepare !== canPrepare) {
    setPrevCanPrepare(canPrepare);
    if (canPrepare && review === null) {
      setPreparing(true);
      setError(null);
    }
  }

  const fetchReview = async () => {
    const result = await prepareHostFork({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
      },
    });
    return result;
  };

  const applyReviewResult = (result: Awaited<ReturnType<typeof fetchReview>>) => {
    setPreparing(false);
    if (result._tag === "Success") {
      setReview(result.value);
      return;
    }
    // An interrupted read, such as a dropped connection, still needs a way to try again.
    const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
    setError(
      failure instanceof Error ? failure.message : gt`Could not read the container's commits.`,
    );
  };

  const runPrepare = async () => {
    if (!canPrepare) {
      setPreparing(false);
      setError(gt`Starting a Host thread requires full terminal and repository access.`);
      return;
    }
    const signal = unmountSignal.current;
    setPreparing(true);
    setError(null);
    const result = await fetchReview();
    if (!signal?.aborted) applyReviewResult(result);
  };

  const startInitialPrepare = useEffectEvent(() => fetchReview());
  const finishInitialPrepare = useEffectEvent((result: Awaited<ReturnType<typeof fetchReview>>) =>
    applyReviewResult(result),
  );
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- loads the host fork review summary and held-files list from the server when the dialog mounts
  useEffect(() => {
    if (!canPrepare) return;
    let active = true;
    void startInitialPrepare().then((result) => {
      if (active) finishInitialPrepare(result);
    });
    return () => {
      active = false;
    };
  }, [canPrepare]);

  const handleConfirm = async () => {
    if (review === null || submitting || !canFork) return;
    const signal = unmountSignal.current;
    setSubmitting(true);
    setStaleNotice(false);
    setError(null);
    const result = await forkToHost({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
        operationId: review.operationId,
        confirmedCommit: review.commitSha,
        confirmedDigest: review.digest,
      },
    });
    if (result._tag === "Success") {
      const nextRef = scopeThreadRef(threadRef.environmentId, result.value.threadId);
      rememberHostFork(nextRef, review.held.length + review.heldMore);
      if (signal?.aborted) return;
      setSubmitting(false);
      onOpenChange(false);
      void navigate({
        to: "/$environmentId/$threadId",
        params: buildThreadRouteParams(nextRef),
      });
      return;
    }
    if (signal?.aborted) return;
    setSubmitting(false);
    const failure = isAtomCommandInterrupted(result) ? null : squashAtomCommandFailure(result);
    if (isHostForkStaleError(failure)) {
      setStaleNotice(true);
      setReview(null);
      void runPrepare();
    } else {
      setError(failure instanceof Error ? failure.message : gt`Could not start Host thread.`);
    }
  };
  // Escape or a click outside must not hide whether the thread started.
  const handleOpenChange = (open: boolean) => {
    if (open || !submitting) onOpenChange(open);
  };

  const commits = review?.commits ?? fallbackCommits;
  const uncommitted = review?.uncommittedFiles ?? fallbackUncommittedFiles;
  const extraPreservedParts: Array<string> = [];
  if ((review?.ignoredFiles ?? 0) > 0) {
    const ignored = review!.ignoredFiles!;
    extraPreservedParts.push(
      gt`${plural(
        { count: ignored },
        {
          one: part`${{ count: ignored }} ignored file or folder`,
          other: part`${{ count: ignored }} ignored files and folders`,
        },
      )}`,
    );
  }
  if ((review?.stashes ?? 0) > 0) {
    const stashes = review!.stashes!;
    extraPreservedParts.push(
      gt`${plural(
        { count: stashes },
        {
          one: part`${{ count: stashes }} stash`,
          other: part`${{ count: stashes }} stashes`,
        },
      )}`,
    );
  }
  if ((review?.privateTags ?? 0) > 0) {
    const tags = review!.privateTags!;
    extraPreservedParts.push(
      gt`${plural(
        { count: tags },
        {
          one: part`${{ count: tags }} private tag`,
          other: part`${{ count: tags }} private tags`,
        },
      )}`,
    );
  }
  const hasUnknownVolumePreservedCounts =
    review !== null &&
    (review.ignoredFiles === null || review.stashes === null || review.privateTags === null);
  const staysHereParts = hasUnknownVolumePreservedCounts
    ? [...extraPreservedParts, gt`some container counts could not be checked`]
    : extraPreservedParts;
  const staysHereLabel = staysHereParts.join(", ");
  const filesSummary =
    commits !== null && uncommitted !== null
      ? gt`${plural(
          { commits },
          {
            one: part`${{ commits }} commit`,
            other: part`${{ commits }} commits`,
          },
        )} in a new worktree. ${plural(
          { uncommitted },
          {
            one: part`${{ uncommitted }} uncommitted file stays here.`,
            other: part`${{ uncommitted }} uncommitted files stay here.`,
          },
        )}`
      : commits !== null
        ? gt`${plural(
            { commits },
            {
              one: part`${{ commits }} commit`,
              other: part`${{ commits }} commits`,
            },
          )} in a new worktree. Uncommitted files stay here.`
        : uncommitted !== null
          ? gt`Committed changes move to a new worktree. ${plural(
              { uncommitted },
              {
                one: part`${{ uncommitted }} uncommitted file stays here.`,
                other: part`${{ uncommitted }} uncommitted files stay here.`,
              },
            )}`
          : gt`Committed changes move to a new worktree. Uncommitted files stay here.`;

  const permitted = canPrepare && canFork;

  return (
    <Dialog open onOpenChange={handleOpenChange}>
      <DialogPopup className="max-w-lg">
        <DialogHeader>
          <DialogTitle>
            <T>Continue this work in a Host thread?</T>
          </DialogTitle>
        </DialogHeader>
        <DialogPanel>
          <Facts>
            <Fact label={gt({ context: "Host fork fact: who commands run as" })`runs as`}>
              <T>
                You, on{" "}
                <bdi>
                  <Var>{machineLabel}</Var>
                </bdi>
              </T>
            </Fact>
            <Fact label={gt({ context: "Host fork fact: host resources accessible" })`can reach`}>
              <T>Your files, network, and signed-in tools</T>
            </Fact>
            <Fact label={gt({ context: "Host fork fact: git commits and files" })`files`}>
              {filesSummary}
            </Fact>
            {staysHereParts.length > 0 ? (
              <Fact
                label={gt({ context: "Host fork fact: data remaining in container" })`stays here`}
              >
                <span className="tabular-nums">{staysHereLabel}</span>
              </Fact>
            ) : null}
            <Fact label={gt({ context: "Host fork fact: security implication" })`after yes`}>
              <T>Builds there run code this thread wrote.</T>
            </Fact>
          </Facts>

          {preparing ? (
            <p className="text-xs text-muted-foreground">
              <T>Checking container commits and held files…</T>
            </p>
          ) : null}

          {staleNotice ? (
            <p
              role="status"
              className="rounded-sm border border-warning/40 bg-warning-surface px-2.5 py-2 text-xs text-warning-foreground"
            >
              <T>
                New changes landed while you were reviewing. Review the updated summary before
                continuing.
              </T>
            </p>
          ) : null}

          {review !== null && review.held.length > 0 ? (
            <HeldFilesList held={review.held} heldMore={review.heldMore}>
              <T>
                These files can execute automatically on the host, so they are omitted from the new
                Host worktree until you release them.
              </T>
            </HeldFilesList>
          ) : null}

          {!permitted ? (
            <p className="text-xs text-muted-foreground">
              <T>
                Continuing on the host requires terminal, repository, and thread permissions on this
                machine.
              </T>
            </p>
          ) : null}

          {error !== null ? (
            <div className="flex flex-wrap items-center gap-2">
              <p role="alert" className="min-w-0 flex-1 text-xs text-destructive-foreground">
                {error}
              </p>
              {review === null && permitted ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={preparing}
                  onClick={() => void runPrepare()}
                >
                  <T>Try again</T>
                </Button>
              ) : null}
            </div>
          ) : null}
        </DialogPanel>
        <DialogFooter className="sm:items-center">
          <span className="me-auto text-xs text-muted-foreground">
            <T>This thread stays in its container.</T>
          </span>
          <DialogClose render={<Button variant="outline" disabled={submitting} />}>
            <T>Cancel</T>
          </DialogClose>
          <Button
            variant="default"
            disabled={!permitted || preparing || submitting || review === null}
            onClick={() => void handleConfirm()}
          >
            {submitting ? gt`Starting…` : gt`Start Host thread`}
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

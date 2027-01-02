import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@noli/client-runtime/environment";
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
import { useNavigate } from "@tanstack/react-router";
import * as Schema from "effect/Schema";
import { part, plural, T, useGT, Var } from "gt-react";
import { useEffect, useEffectEvent, useState } from "react";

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

const isConfinementError = Schema.is(ContainerConfinementError);

function isHostForkStaleError(error: unknown): boolean {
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
    if (!isAtomCommandInterrupted(result)) {
      const failure = squashAtomCommandFailure(result);
      setError(
        failure instanceof Error
          ? failure.message
          : gt`Could not inspect container commits before starting a Host thread.`,
      );
    }
  };

  const runPrepare = async () => {
    if (!canPrepare) {
      setPreparing(false);
      setError(gt`Starting a Host thread requires full terminal and repository access.`);
      return;
    }
    setPreparing(true);
    setError(null);
    applyReviewResult(await fetchReview());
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
    setSubmitting(false);
    if (result._tag === "Success") {
      onOpenChange(false);
      const nextRef = scopeThreadRef(threadRef.environmentId, result.value.threadId);
      void navigate({
        to: "/$environmentId/$threadId",
        params: buildThreadRouteParams(nextRef),
      });
      return;
    }
    if (!isAtomCommandInterrupted(result)) {
      const failure = squashAtomCommandFailure(result);
      if (isHostForkStaleError(failure)) {
        setStaleNotice(true);
        setReview(null);
        void runPrepare();
      } else {
        setError(failure instanceof Error ? failure.message : gt`Could not start Host thread.`);
      }
    }
  };

  const commits = review?.commits ?? fallbackCommits;
  const uncommitted = review?.uncommittedFiles ?? fallbackUncommittedFiles;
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
    <Dialog open onOpenChange={onOpenChange}>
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
            <section
              aria-label={gt`Held files`}
              className="flex flex-col gap-1.5 rounded-sm border border-warning/40 bg-warning-surface px-3 py-2.5"
            >
              <p className="font-chrome text-xs font-semibold text-warning-foreground">
                <T>Held back for review</T>
              </p>
              <p className="text-xs text-muted-foreground">
                <T>
                  These files can execute automatically on the host, so they are omitted from the
                  new Host worktree until you release them.
                </T>
              </p>
              <ul className="mt-1 flex max-h-40 flex-col gap-1 overflow-y-auto">
                {review.held.map((entry) => (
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
              {review.heldMore > 0 ? (
                <p className="font-chrome text-2xs text-muted-foreground">
                  <T>
                    And <Var>{review.heldMore}</Var> more
                  </T>
                </p>
              ) : null}
            </section>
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

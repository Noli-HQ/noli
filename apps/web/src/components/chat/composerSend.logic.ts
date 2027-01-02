import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ThreadContextRecord } from "@noli/contracts/composerContext";
import type { ExecutionTarget } from "@noli/contracts/containers";
import type { ProviderInstanceId } from "@noli/contracts/providerInstance";
import { mSource, msg } from "gt-react";
import type { MessageResolver } from "../../i18n/messages";
import { collectInlineContextIds } from "@noli/client-runtime/composer-editor/inline-context-references";
import type { ComposerThreadDraftState } from "../../composerDraftStore";
import {
  type ContainerDraftBlock,
  type ContainerNotice,
  selectedUnsupportedAccounts,
} from "../containers/runIn.logic";

/** Where the composer's next send runs, and what stands in its way. */
export interface ComposerRunIn {
  readonly target: ExecutionTarget;
  readonly containersSupported: boolean;
  readonly machineLabel: string | null;
  /** Why an unsent Container draft cannot start here. Null for a thread that exists. */
  readonly draftBlock: ContainerDraftBlock | null;
  /** The thread's container has to be rebuilt before it can take a message. */
  readonly needsRebuild: boolean;
  /** Names of the accounts that cannot run in a container; empty on the host. */
  readonly unsupportedAccounts: ReadonlyMap<ProviderInstanceId, string>;
}

/** Why a send cannot run where the thread runs, or null. It never falls back to the host. */
export function composerRunInBlock(
  runIn: ComposerRunIn,
  selected: ReadonlyArray<ProviderInstanceId>,
): ContainerNotice | null {
  if (runIn.target !== "container") return null;
  if (runIn.draftBlock !== null) return { ...runIn.draftBlock, phase: "draft" };
  if (runIn.needsRebuild) return { kind: "needs_rebuild" };
  const names = selectedUnsupportedAccounts(runIn.unsupportedAccounts, selected);
  return names.length === 0 ? null : { kind: "account", names };
}

/**
 * Reports whether the draft's Run in choice changed since the call, for a send that waits. A draft
 * that is gone was sent or closed, and another check answers for that.
 */
export function watchDraftRunIn(
  readDraft: () => { readonly executionTarget?: ExecutionTarget } | null,
): () => boolean {
  const atStart = readDraft()?.executionTarget;
  return () => {
    const draft = readDraft();
    return draft !== null && draft.executionTarget !== atStart;
  };
}

/** Compare user content, including edited image bytes, without treating upload metadata as an edit. */
export function composerDraftContentChanged(
  before: ComposerThreadDraftState | null,
  after: ComposerThreadDraftState | null,
): boolean {
  if (before === after) return false;
  if (!before || !after) return true;
  const sameIds = (left: ReadonlyArray<{ id: string }>, right: ReadonlyArray<{ id: string }>) =>
    left.length === right.length && left.every((item, index) => item.id === right[index]?.id);
  return (
    before.prompt !== after.prompt ||
    !sameIds(before.images, after.images) ||
    before.images.some((image, index) => image.file !== after.images[index]?.file) ||
    !sameIds(before.files, after.files) ||
    before.terminalContexts !== after.terminalContexts ||
    before.previewAnnotations !== after.previewAnnotations ||
    before.reviewComments !== after.reviewComments ||
    before.threadContexts !== after.threadContexts ||
    before.environmentContexts !== after.environmentContexts ||
    before.issueContexts !== after.issueContexts ||
    before.replyTo !== after.replyTo
  );
}

/** Attached threads the prompt still links to; replacing linked text leaves stale records. */
export function referencedThreadContexts(draft: {
  readonly prompt: string;
  readonly threadContexts: ReadonlyArray<ThreadContextRecord>;
}): ReadonlyArray<ThreadContextRecord> {
  if (draft.threadContexts.length === 0) return [];
  const referenced = new Set(collectInlineContextIds(draft.prompt));
  return draft.threadContexts.filter((record) => referenced.has(record.contextId));
}

interface ThreadReaders {
  readonly threadContexts: ReadonlyArray<ThreadContextRecord>;
  readonly candidateEnvironmentIds: ReadonlyArray<EnvironmentId>;
  /** The draft's machine and the machines it links to, which the send guard also checks. */
  readonly draftEnvironmentId: EnvironmentId | null;
  readonly linkedEnvironments: ReadonlyMap<EnvironmentId, string>;
}

/**
 * The candidates whose agent can read every attached thread. A machine holding all of them
 * comes first; only without one does the draft's machine count through its links.
 */
export function environmentsReadingEveryThread(input: ThreadReaders): EnvironmentId[] {
  const owners = input.candidateEnvironmentIds.filter((environmentId) =>
    input.threadContexts.every((record) => record.environmentId === environmentId),
  );
  if (owners.length > 0) return owners;
  return input.candidateEnvironmentIds.filter(
    (environmentId) =>
      environmentId === input.draftEnvironmentId &&
      input.threadContexts.every(
        (record) =>
          record.environmentId === environmentId ||
          input.linkedEnvironments.has(record.environmentId),
      ),
  );
}

/** Why a send waits for the user to pick a machine when no machine was chosen automatically. */
export function loadBalancingSendWarning(
  input: ThreadReaders & { readonly pending: boolean },
  resolve: MessageResolver = mSource,
) {
  if (input.pending) {
    return {
      title: resolve(msg("Checking machine resources")),
      description: resolve(
        msg("Resource checks are still running. You can choose a machine in the composer."),
      ),
    };
  }
  const noMachineReadsEveryThread =
    input.threadContexts.length > 0 && environmentsReadingEveryThread(input).length === 0;
  return {
    title: resolve(msg("Choose a machine to continue")),
    description: noMachineReadsEveryThread
      ? resolve(
          msg(
            "No machine can read every attached thread. Choose a machine in the composer or remove the threads.",
          ),
        )
      : resolve(
          msg(
            "No eligible machine has available resources. Choose a machine in the composer to override.",
          ),
        ),
  };
}

/**
 * Why a multiple-model send cannot start: the server predates worktree bootstrap, or the
 * draft is not a new thread on a Git branch with at least one model.
 */
export function multipleModelSendBlock(input: {
  readonly selectionCount: number;
  readonly serverSupportsWorktreeBootstrap: boolean;
  readonly isLocalDraftThread: boolean;
  readonly isGitRepo: boolean;
  readonly branch: string | null;
}): "server-outdated" | "needs-new-git-thread" | null {
  if (!input.serverSupportsWorktreeBootstrap) return "server-outdated";
  if (
    !input.isLocalDraftThread ||
    !input.isGitRepo ||
    !input.branch ||
    input.selectionCount === 0
  ) {
    return "needs-new-git-thread";
  }
  return null;
}

/** Why a message sent over pending approvals did not go out, or null to stop quietly. */
export function approvalRedirectNotice(
  input: {
    readonly draftChanged: boolean;
    readonly declined: boolean;
    readonly approvalResponding: boolean;
    readonly approvalArrived: boolean;
  },
  resolve: MessageResolver = mSource,
): string | null {
  if (input.draftChanged) {
    return input.declined
      ? resolve(msg("Approval declined. Your message changed, so it wasn't sent."))
      : resolve(msg("Your message changed, so it wasn't sent."));
  }
  if (input.approvalResponding) {
    return resolve(msg("An approval is already being answered, so your message wasn't sent."));
  }
  if (input.declined && input.approvalArrived) {
    return resolve(msg("Another approval arrived, so your message wasn't sent."));
  }
  return null;
}

import { thrownErrorMessage } from "@noli/client-runtime/errors";
import { scopeProjectRef, scopeThreadRef } from "@noli/client-runtime/environment";
import { planProjectRemoval } from "@noli/client-runtime/state/projects";
import {
  mapAtomCommandResult,
  settlePromise,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { shellSnapshotSequence } from "@noli/client-runtime/state/shell";
import type { ContainerDeleteConfirmation } from "@noli/contracts/containers";
import { useRouter } from "@tanstack/react-router";
import { useGT, useMessages } from "gt-react";

import { requestContainerDelete } from "../components/containers/containerDeleteDialogStore";
import {
  aggregateContainerDeletePreviews,
  entryRequiresForceDelete,
  extractContainerDeleteStaleNotice,
  isContainerDeleteStaleError,
  mapWithConcurrency,
  needsContainerDeleteDialog,
  previewKeyForProject,
  type ContainerDeletePreviewState,
} from "../components/containers/containerDeleteHelpers";
import { beginContainerDeletePendingImportWatch } from "../components/containers/containerNotifications";
import { DraftId, useComposerDraftStore } from "../composerDraftStore";
import { releaseProjectDraftUploads } from "../lib/composerDraftUploads";
import { readLocalApi } from "../localApi";
import { appAtomRegistry } from "../rpc/atomRegistry";
import type { SidebarProjectGroupMember, SidebarProjectSnapshot } from "../sidebarProjectGrouping";
import { containerEnvironment } from "../state/containers";
import { readThreadShells, waitForProjectRemoval } from "../state/entities";
import { readUnloadedThreadCount } from "../state/olderSettledShelf";
import { projectEnvironment } from "../state/projects";
import { environmentServerConfigsAtom } from "../state/server";
import { environmentShell } from "../state/shell";
import { useAtomCommand } from "../state/use-atom-command";
import { useOrchestrationCommand } from "../state/use-orchestration-command";
import {
  checkProjectAccess,
  checkProjectConnection,
  reportProjectFailure,
} from "./useProjectGroupUpdate";

/**
 * Confirms, then removes `members` of `group`, which may be one machine's part of `allMembers`.
 * Resolves true once nothing of the project is left.
 */
export function useRemoveProjectMembers() {
  const gt = useGT();
  const resolveMessage = useMessages();
  const router = useRouter();
  const deleteProject = useOrchestrationCommand(projectEnvironment.delete, {
    reportFailure: false,
  });
  const previewContainerProjectDeletion = useAtomCommand(
    containerEnvironment.previewProjectDeletion,
    { reportFailure: false },
  );

  const previewMembers = async (
    targetMembers: ReadonlyArray<SidebarProjectGroupMember>,
  ): Promise<ContainerDeletePreviewState> => {
    const configs = appAtomRegistry.get(environmentServerConfigsAtom);
    const outcomes = await mapWithConcurrency(targetMembers, 4, async (member) => {
      const key = previewKeyForProject(member.environmentId, member.id);
      const machineLabel = configs.get(member.environmentId)?.environment.label ?? gt`this machine`;
      const result = await previewContainerProjectDeletion({
        environmentId: member.environmentId,
        input: { projectId: member.id },
      });
      if (result._tag === "Success") {
        return {
          key,
          environmentId: member.environmentId,
          machineLabel,
          outcome: { ok: true as const, result: result.value },
        };
      }
      const failure = squashAtomCommandFailure(result);
      return {
        key,
        environmentId: member.environmentId,
        machineLabel,
        outcome: {
          ok: false as const,
          error:
            thrownErrorMessage(failure, resolveMessage) ??
            gt`Could not check container threads for unimported commits.`,
        },
      };
    });
    return aggregateContainerDeletePreviews(outcomes);
  };

  return async (
    members: ReadonlyArray<SidebarProjectGroupMember>,
    group: Pick<SidebarProjectSnapshot, "displayName" | "memberProjects">,
    allMembers: ReadonlyArray<SidebarProjectGroupMember>,
  ): Promise<boolean> => {
    if (checkProjectAccess(members, gt`Failed to remove project`, resolveMessage)) return false;
    const api = readLocalApi();
    if (!api) return false;

    const hasOtherMembers = group.memberProjects.length < allMembers.length;
    const threads = readThreadShells();
    const { projectThreads, isWholeGroup, confirmationMessage, confirmedThreads } =
      planProjectRemoval(
        {
          members,
          groupMemberCount: group.memberProjects.length,
          hasOtherMembers,
          displayName: group.displayName,
          threads,
          unloadedThreadCount: readUnloadedThreadCount(members, threads),
          snapshotSequence: (environmentId) =>
            shellSnapshotSequence(
              appAtomRegistry.get(environmentShell.stateValueAtom(environmentId)),
            ),
        },
        resolveMessage,
      );

    const configs = appAtomRegistry.get(environmentServerConfigsAtom);
    const containerMembers = members.filter(
      (member) => configs.get(member.environmentId)?.environment.capabilities.containers === true,
    );
    let forceContainerDelete = false;
    let confirmations: ReadonlyMap<string, ContainerDeleteConfirmation> | null = null;
    const latestPreviewStateBox: { current: ContainerDeletePreviewState | null } = {
      current: null,
    };
    let confirmedByContainerDialog = false;

    if (containerMembers.length > 0) {
      if (checkProjectConnection(containerMembers, gt`Failed to remove project`, resolveMessage)) {
        return false;
      }
      const refreshMembers = async () => {
        const next = await previewMembers(containerMembers);
        latestPreviewStateBox.current = next;
        return next;
      };
      const initialPreview = await refreshMembers();
      if (needsContainerDeleteDialog(initialPreview)) {
        const choice = await requestContainerDelete({
          kind: "project",
          title: gt`Remove "${{ title: group.displayName }}"?`,
          contextDescription: confirmationMessage,
          initialState: initialPreview,
          refreshPreview: refreshMembers,
        });
        if (choice.action === "cancel") return false;
        confirmedByContainerDialog = true;
        forceContainerDelete = choice.forceContainerDelete;
        confirmations = choice.confirmations ?? null;
      } else {
        confirmations = initialPreview.confirmations;
      }
    }

    if (!confirmedByContainerDialog) {
      const promptMessage =
        latestPreviewStateBox.current?.hasVolumeWorkspace === true
          ? [
              confirmationMessage,
              gt`Inside Docker workspaces for this project's container threads are permanently deleted.`,
            ].join("\n")
          : confirmationMessage;
      const confirmed = await settlePromise(() =>
        api.dialogs.confirm(promptMessage, { variant: "destructive" }),
      );
      if (confirmed._tag === "Failure" || !confirmed.value) return false;
    }
    if (checkProjectAccess(members, gt`Failed to remove project`, resolveMessage)) return false;
    if (checkProjectConnection(members, gt`Failed to remove project`, resolveMessage)) return false;

    const draftStore = useComposerDraftStore.getState();
    const remainingMember = allMembers.find(
      (candidate) =>
        !members.some(
          (member) =>
            member.environmentId === candidate.environmentId && member.id === candidate.id,
        ),
    );
    for (const member of members) {
      if (checkProjectAccess([member], gt`Failed to remove project`, resolveMessage)) return false;
      const memberThreads = projectThreads.filter(
        (thread) => thread.environmentId === member.environmentId && thread.projectId === member.id,
      );
      const memberSupportsContainers =
        appAtomRegistry.get(environmentServerConfigsAtom).get(member.environmentId)?.environment
          .capabilities.containers === true;
      const memberKey = previewKeyForProject(member.environmentId, member.id);
      let memberConfirmation = confirmations?.get(memberKey);
      const latestPreviewState = latestPreviewStateBox.current;
      const memberNeedsForce =
        memberConfirmation !== undefined
          ? memberConfirmation.entries.some((entry) => entry.requiresForce !== false)
          : latestPreviewState !== null &&
            latestPreviewState.entries.some(
              (entry) =>
                entry.environmentId === member.environmentId && entryRequiresForceDelete(entry),
            );
      let memberForce = forceContainerDelete && memberNeedsForce;
      const runMemberDelete = () =>
        deleteProject({
          environmentId: member.environmentId,
          input: {
            projectId: member.id,
            force: true,
            ...confirmedThreads(member),
            ...(memberSupportsContainers
              ? {
                  forceContainerDelete: memberForce,
                  ...(memberConfirmation === undefined
                    ? {}
                    : { containerDeleteConfirmation: memberConfirmation }),
                }
              : {}),
          },
        });
      let pendingImportWatch =
        memberSupportsContainers && !memberForce
          ? beginContainerDeletePendingImportWatch(member.environmentId, router)
          : null;
      let rawResult = await runMemberDelete();
      while (
        rawResult._tag === "Failure" &&
        memberSupportsContainers &&
        isContainerDeleteStaleError(squashAtomCommandFailure(rawResult))
      ) {
        const staleNotice = extractContainerDeleteStaleNotice(squashAtomCommandFailure(rawResult));
        const refreshed = await previewMembers([member]);
        const choice = await requestContainerDelete({
          kind: "project",
          title: gt`Remove "${{ title: member.title }}"?`,
          contextDescription: confirmationMessage,
          initialState: refreshed,
          staleNotice,
          refreshPreview: () => previewMembers([member]),
        });
        if (choice.action === "cancel") {
          pendingImportWatch?.cancel();
          return false;
        }
        memberForce = choice.forceContainerDelete;
        memberConfirmation = choice.confirmations?.get(memberKey);
        if (memberForce) {
          pendingImportWatch?.cancel();
          pendingImportWatch = null;
        } else if (pendingImportWatch === null) {
          pendingImportWatch = beginContainerDeletePendingImportWatch(member.environmentId, router);
        }
        rawResult = await runMemberDelete();
      }
      const result = mapAtomCommandResult(rawResult, () => undefined);
      if (result._tag === "Failure") {
        pendingImportWatch?.cancel();
        reportProjectFailure(
          gt`Failed to remove "${{ title: member.title }}"`,
          result,
          resolveMessage,
        );
        return false;
      }
      pendingImportWatch?.arm();
      const projectRef = scopeProjectRef(member.environmentId, member.id);
      await waitForProjectRemoval(projectRef);
      releaseProjectDraftUploads(
        projectRef,
        memberThreads.map((thread) => scopeThreadRef(thread.environmentId, thread.id)),
      );
      // A checkout holds its ordinary draft plus one draft per thread group; move them all.
      if (remainingMember) {
        const drafts = Object.entries(useComposerDraftStore.getState().draftThreadsByThreadKey);
        for (const [draftId, draft] of drafts) {
          if (draft.environmentId !== member.environmentId || draft.projectId !== member.id) {
            continue;
          }
          if (draft.promotedTo) continue;
          draftStore.setDraftThreadContext(DraftId.make(draftId), {
            projectRef: scopeProjectRef(remainingMember.environmentId, remainingMember.id),
            environmentSelection: "manual",
            loadBalancedEnvironmentId: null,
          });
        }
      }
      draftStore.clearProjectDraftThreadId(projectRef);
    }

    return isWholeGroup && !hasOtherMembers;
  };
}

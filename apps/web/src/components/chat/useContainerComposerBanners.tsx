import { useAtomValue } from "@effect/atom-react";
import { CommandId } from "@noli/contracts/baseSchemas";
import type { ContainerEngineIssueKind } from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { STATUS_GLYPHS } from "@noli/shared/brand/glyphs";
import { part, plural, T, useGT, useMessages } from "gt-react";
import { type ReactNode, use, useState } from "react";

import type { DraftId } from "../../composerDraftStore";
import type { ComposerHandleRef } from "../../composerHandleContext";
import { useStableCallback } from "../../hooks/useStableCallback";
import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { randomUUID } from "../../lib/utils";
import { containerEnvironment } from "../../state/containers";
import { hostEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { useEnvironmentQuery } from "../../state/query";
import { useAtomCommand } from "../../state/use-atom-command";
import { openContainerDialog } from "../containers/containerDialogStore";
import {
  canLaunchLocalDockerEngine,
  openLocalDockerApp,
  useOpenDockerEngineSettings,
} from "../containers/containerNavigation";
import { containerNoticeText, waitsForDocker } from "../containers/containerNoticeCopy";
import { forgetHostFork } from "../containers/hostForkStore";
import {
  type ContainerDraftBlock,
  containerDraftBlock,
  type ContainerNotice,
  resolveContainerNotices,
} from "../containers/runIn.logic";
import {
  type useContainerThreadState,
  useUnreleasedHostFork,
} from "../containers/useContainerThreadState";
import { chooseDraftRunIn, type useRunIn } from "../containers/useRunIn";
import { BrailleGlyph, RunInGlyph } from "../motion/BrailleGlyph";
import { Button } from "../ui/button";
import { HiddenThreadContext } from "./backgroundThread";
import type { ComposerBannerStackItem } from "./ComposerBannerStack";

interface ContainerComposerBannersInput {
  readonly threadRef: ScopedThreadRef;
  /** The unsent draft to change, or null once the thread exists on the server. */
  readonly draftTarget: DraftId | ScopedThreadRef | null;
  readonly runIn: ReturnType<typeof useRunIn>;
  readonly container: ReturnType<typeof useContainerThreadState>;
  /** False once the project folder is known not to be a Git repository of its own. */
  readonly isGitProject: boolean;
  /** Names of the selected accounts that cannot run in a container. */
  readonly unsupportedAccounts: ReadonlyArray<string>;
  readonly canSwitchMachine: boolean;
  readonly composerRef: ComposerHandleRef;
}

/**
 * The composer's notices about where the thread runs, each with the way out, and why an unsent
 * Container draft cannot start yet. Nothing here moves a thread to the host by itself.
 */
export function useContainerComposerBanners(input: ContainerComposerBannersInput): {
  readonly bannerItems: ReadonlyArray<ComposerBannerStackItem>;
  readonly draftBlock: ContainerDraftBlock | null;
} {
  const { threadRef, draftTarget, runIn, container, composerRef } = input;
  const { environmentId, threadId } = threadRef;
  const gt = useGT();
  const m = useMessages();
  const machine = runIn.machine.label ?? gt`this machine`;
  const documentVisible = useDocumentVisible();
  const hiddenThread = use(HiddenThreadContext);
  const hostEnvironmentId = useAtomValue(hostEnvironmentIdAtom);
  const isDraft = draftTarget !== null;
  const draftEngineStatus = useEnvironmentQuery(
    isDraft &&
      runIn.target === "container" &&
      runIn.machine.containersSupported &&
      documentVisible &&
      !hiddenThread
      ? containerEnvironment.engineStatusLive({ environmentId, input: {} })
      : null,
    m,
  ).data;
  const canRetryEngine = useAtomValue(
    containerEnvironment.retryEngine.permissionAtom(environmentId),
  );
  const canRestart = useAtomValue(containerEnvironment.restart.permissionAtom(environmentId));
  const canRebuild = useAtomValue(containerEnvironment.rebuild.permissionAtom(environmentId));
  const retryEngine = useAtomCommand(containerEnvironment.retryEngine, { reportFailure: true });
  const restart = useAtomCommand(containerEnvironment.restart, { reportFailure: true });
  const openDockerEngineSettings = useStableCallback(useOpenDockerEngineSettings());
  const [retrying, setRetrying] = useState(false);
  const unreleasedFork = useUnreleasedHostFork(
    isDraft ? null : threadRef,
    runIn.machine.containersSupported,
  );

  const draftBlock = isDraft
    ? containerDraftBlock({
        target: runIn.target,
        containersSupported: runIn.machine.containersSupported,
        isGitProject: input.isGitProject,
        engineStatus: draftEngineStatus,
      })
    : null;
  const notices = resolveContainerNotices({
    target: runIn.target,
    draftBlock,
    thread: isDraft
      ? null
      : {
          needsRebuild: container?.displayState === "needs_rebuild" && container.busy === null,
          engineIssue: container?.engineIssue ?? null,
          pendingRestart:
            container?.pendingRestart === true &&
            container.displayState === "running" &&
            container.busy === null,
        },
    unsupportedAccounts: input.unsupportedAccounts,
  });

  const engineStatus = draftEngineStatus ?? container?.engineStatus ?? null;
  const handleRetryEngine = async () => {
    setRetrying(true);
    await retryEngine({ environmentId, input: {} });
    setRetrying(false);
  };
  const hostAction =
    draftTarget === null ? null : (
      <Button size="xs" variant="ghost" onClick={() => chooseDraftRunIn(draftTarget, "host")}>
        <T>Use Host</T>
      </Button>
    );
  const engineActions = (issue: ContainerEngineIssueKind) => (
    <>
      <Button size="xs" variant="ghost" onClick={() => openDockerEngineSettings(environmentId)}>
        {issue === "rootless_docker" ? gt`Choose engine` : gt`Docker settings`}
      </Button>
      {canLaunchLocalDockerEngine({ environmentId, hostEnvironmentId, engineStatus }) ? (
        <Button
          size="xs"
          variant="ghost"
          onClick={() => void openLocalDockerApp(engineStatus?.product ?? null)}
        >
          <T>Open Docker</T>
        </Button>
      ) : canRetryEngine ? (
        <Button
          size="xs"
          variant="ghost"
          disabled={retrying}
          onClick={() => void handleRetryEngine()}
        >
          <T>Try again</T>
        </Button>
      ) : null}
    </>
  );
  const actionsFor = (notice: ContainerNotice): ReactNode => {
    switch (notice.kind) {
      case "machine_unsupported":
        return (
          <>
            {input.canSwitchMachine ? (
              <Button
                size="xs"
                variant="ghost"
                onClick={() => composerRef.current?.openControl("composer.host")}
              >
                <T>Switch machine</T>
              </Button>
            ) : null}
            {hostAction}
          </>
        );
      case "needs_git":
        return hostAction;
      case "engine":
        return (
          <>
            {hostAction}
            {engineActions(notice.issue)}
          </>
        );
      case "account":
        return (
          <>
            {hostAction}
            <Button
              size="xs"
              variant="ghost"
              onClick={() => composerRef.current?.toggleModelPicker()}
            >
              <T>Choose account</T>
            </Button>
          </>
        );
      case "needs_rebuild":
        return canRebuild ? (
          <Button
            size="xs"
            variant="ghost"
            onClick={() => openContainerDialog({ kind: "rebuild", threadRef })}
          >
            {gt({ context: "verb, opens rebuild container dialog" })`Rebuild…`}
          </Button>
        ) : null;
      case "pending_restart":
        return canRestart ? (
          <Button
            size="xs"
            variant="ghost"
            onClick={() =>
              void restart({
                environmentId,
                input: { commandId: CommandId.make(randomUUID()), threadId },
              })
            }
          >
            {gt({ context: "verb, restarts container" })`Restart`}
          </Button>
        ) : null;
    }
  };

  const items = notices.map((notice): ComposerBannerStackItem => {
    return {
      id: `container:${notice.kind}:${environmentId}:${threadId}`,
      variant: notice.kind === "needs_rebuild" ? "error" : "warning",
      group: "environment",
      icon:
        notice.kind === "engine" ? (
          <BrailleGlyph pattern={STATUS_GLYPHS.offline} />
        ) : (
          <RunInGlyph state={notice.kind === "needs_rebuild" ? "needsRebuild" : "container"} />
        ),
      title: containerNoticeText(notice, machine, m),
      ...(waitsForDocker(notice) ? { description: gt`New messages wait until it is back.` } : {}),
      actions: actionsFor(notice),
    };
  });
  if (unreleasedFork !== null) {
    items.push({
      id: `container:held-files:${environmentId}:${threadId}`,
      variant: "warning",
      group: "environment",
      icon: <RunInGlyph state="host" />,
      title:
        unreleasedFork.heldCount === 0
          ? gt`Project scripts are off in this worktree.`
          : gt`${plural(
              { count: unreleasedFork.heldCount },
              {
                one: part`${{ count: unreleasedFork.heldCount }} file is held back from this worktree.`,
                other: part`${{ count: unreleasedFork.heldCount }} files are held back from this worktree.`,
              },
            )}`,
      actions: (
        <Button
          size="xs"
          variant="ghost"
          onClick={() => openContainerDialog({ kind: "held-files", threadRef })}
        >
          <T>Review held files</T>
        </Button>
      ),
      ...(unreleasedFork.confirmed
        ? {}
        : {
            dismissLabel: gt`Dismiss held files notice`,
            onDismiss: () => forgetHostFork(threadRef),
          }),
    });
  }
  return { bannerItems: items, draftBlock };
}

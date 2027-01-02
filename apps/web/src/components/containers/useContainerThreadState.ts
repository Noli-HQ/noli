import { useAtomValue } from "@effect/atom-react";
import {
  type ContainerDisplayState,
  resolveContainerDisplayState,
} from "@noli/client-runtime/state/containers";
import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  ContainerActualState,
  ContainerEngineIssueKind,
  ContainerEngineStatus,
} from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import * as Equal from "effect/Equal";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { use } from "react";

import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { containerEnvironment } from "../../state/containers";
import { useQuietThreadShellSelector } from "../../state/entities";
import { HiddenThreadContext } from "../chat/backgroundThread";

interface LiveContainerFacts {
  readonly actualState: ContainerActualState | null;
  readonly engineStatus: ContainerEngineStatus | null;
  readonly pendingRestart: boolean;
  readonly busy: "restarting" | "rebuilding" | null;
}

const NO_FACTS_ATOM = Atom.make<LiveContainerFacts>({
  actualState: null,
  engineStatus: null,
  pendingRestart: false,
  busy: null,
});

// Equal by value: blocked sites and grants change often and must not re-render the whole chat.
const liveContainerFactsAtom = Atom.family((key: string) => {
  const [environment, thread] = JSON.parse(key) as [string, string];
  const environmentId = EnvironmentId.make(environment);
  const threadId = ThreadId.make(thread);
  return Atom.make((get): LiveContainerFacts => {
    const snapshot = AsyncResult.getOrElse(
      get(containerEnvironment.state({ environmentId, input: { threadId } })),
      () => null,
    );
    const { pendingOps } = get(containerEnvironment.pendingOps({ environmentId, threadId }));
    const pendingKinds = [...pendingOps.values()].map((op) => op.kind);
    return {
      actualState: snapshot?.record.actualState ?? null,
      engineStatus: snapshot?.engineStatus ?? null,
      pendingRestart: snapshot?.pendingRestart === true,
      busy: pendingKinds.includes("rebuild")
        ? "rebuilding"
        : pendingKinds.includes("restart")
          ? "restarting"
          : null,
    };
  }).pipe(Atom.withEquality(Equal.equals), Atom.withLabel(`web-container-facts:${key}`));
});

interface ContainerThreadState {
  /** Null until the container's state is known. */
  readonly displayState: ContainerDisplayState | null;
  readonly engineIssue: ContainerEngineIssueKind | null;
  readonly engineStatus: ContainerEngineStatus | null;
  readonly busy: LiveContainerFacts["busy"];
  readonly pendingRestart: boolean;
}

/**
 * An open container thread's live state, or null for a Host thread. The header, the composer and
 * the thread details read one stream, which ends while the window or the thread is hidden.
 */
export function useContainerThreadState(
  threadRef: ScopedThreadRef | null,
  containersSupported: boolean,
): ContainerThreadState | null {
  const documentVisible = useDocumentVisible();
  const hiddenThread = use(HiddenThreadContext);
  const isContainer = useQuietThreadShellSelector(
    threadRef,
    (shell) => shell?.executionTarget === "container",
  );
  const threadArchived = useQuietThreadShellSelector(
    threadRef,
    (shell) => shell?.archivedAt != null,
  );
  const shellStatus = useQuietThreadShellSelector(
    threadRef,
    (shell) => shell?.containerStatus ?? null,
  );
  const live = isContainer && containersSupported && documentVisible && !hiddenThread;
  const facts = useAtomValue(
    live && threadRef !== null
      ? liveContainerFactsAtom(JSON.stringify([threadRef.environmentId, threadRef.threadId]))
      : NO_FACTS_ATOM,
  );
  if (!isContainer) return null;

  const { engineStatus } = facts;
  const engineIssue =
    engineStatus === null
      ? (shellStatus?.engineIssue ?? null)
      : engineStatus.status === "ready"
        ? null
        : engineStatus.status;
  const actualState = facts.actualState ?? shellStatus?.actualState ?? null;
  return {
    displayState:
      actualState === null
        ? null
        : resolveContainerDisplayState({ actualState, engineIssue, threadArchived }),
    engineIssue,
    engineStatus,
    busy: facts.busy,
    pendingRestart: facts.pendingRestart,
  };
}

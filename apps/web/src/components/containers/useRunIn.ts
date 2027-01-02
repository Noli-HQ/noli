import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId, ProjectId } from "@noli/contracts/baseSchemas";
import type { ExecutionTarget } from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { resolveProjectContainerPolicy } from "@noli/shared/containerPolicy";
import * as Equal from "effect/Equal";
import * as Atom from "effect/reactivity/Atom";
import { useEffect } from "react";

import {
  type DraftId,
  type DraftSessionState,
  useComposerDraftStore,
} from "../../composerDraftStore";
import { useQuietThreadShellSelector } from "../../state/entities";
import { serverEnvironment } from "../../state/server";
import { inheritedRunInChange, resolveRunInTarget } from "./runIn.logic";

interface RunInMachine {
  /** False until the machine's config has loaded, when nothing about it may be assumed. */
  readonly known: boolean;
  readonly containersSupported: boolean;
  readonly defaultTarget: ExecutionTarget;
  readonly label: string | null;
  readonly os: "darwin" | "linux" | "windows" | "unknown";
}

const UNKNOWN_MACHINE: RunInMachine = {
  known: false,
  containersSupported: false,
  defaultTarget: "host",
  label: null,
  os: "unknown",
};

// Keyed by machine and project, and equal by value: a config push must not re-render the composer.
const runInMachineAtom = Atom.family((key: string) => {
  const [environmentId, projectId] = JSON.parse(key) as [EnvironmentId, ProjectId | null];
  return Atom.make((get): RunInMachine => {
    const config = get(serverEnvironment.configValueAtom(environmentId));
    if (config == null) return UNKNOWN_MACHINE;
    const { environment, settings } = config;
    const containersSupported = environment.capabilities.containers === true;
    return {
      known: true,
      containersSupported,
      defaultTarget: containersSupported
        ? resolveProjectContainerPolicy(settings.containerPolicy, projectId).defaultExecutionTarget
        : "host",
      label: environment.label,
      os: environment.platform?.os ?? "unknown",
    };
  }).pipe(Atom.withEquality(Equal.equals), Atom.withLabel(`web-run-in-machine:${key}`));
});

export function useRunInMachine(
  environmentId: EnvironmentId,
  projectId: ProjectId | null,
): RunInMachine {
  return useAtomValue(runInMachineAtom(JSON.stringify([environmentId, projectId])));
}

/** Where a thread or draft runs, and what its machine offers. */
export function useRunIn(input: {
  readonly threadRef: ScopedThreadRef;
  readonly projectId: ProjectId | null;
  readonly draftId: DraftId | null;
}) {
  const { threadRef, projectId, draftId } = input;
  const machine = useRunInMachine(threadRef.environmentId, projectId);
  const readDraft = (store: ReturnType<typeof useComposerDraftStore.getState>) =>
    draftId === null ? store.getDraftSessionByRef(threadRef) : store.getDraftSession(draftId);
  const isDraft = useComposerDraftStore((store) => readDraft(store) !== null);
  const draftTarget = useComposerDraftStore((store) => readDraft(store)?.executionTarget);
  const shellTarget = useQuietThreadShellSelector(threadRef, (shell) =>
    shell === null ? null : (shell.executionTarget ?? "host"),
  );
  // A server thread whose shell has not loaded is no draft, so the default says nothing about it.
  const threadTarget = shellTarget ?? (isDraft ? null : "host");
  return {
    target: resolveRunInTarget({
      threadTarget,
      draftTarget,
      containersSupported: machine.containersSupported,
      defaultTarget: machine.defaultTarget,
    }),
    machine,
  };
}

/** The user's own choice for a draft, which a machine switch or a new default never replaces. */
export function chooseDraftRunIn(
  target: DraftId | ScopedThreadRef,
  executionTarget: ExecutionTarget,
): void {
  useComposerDraftStore
    .getState()
    .setDraftThreadContext(target, { executionTarget, executionTargetExplicit: true });
}

/**
 * Writes the machine and project default into an unsent draft that has no choice of its own. The
 * draft store gives a Container draft its new worktree, so the default must be stored there before
 * the branch picker and the send read the draft.
 */
export function useInheritedRunIn(
  draftId: DraftId | null,
  draft: DraftSessionState | null,
  machine: RunInMachine,
): void {
  const change =
    draft === null || draft.promotedTo != null || !machine.known
      ? undefined
      : inheritedRunInChange({
          draftTarget: draft.executionTarget,
          draftTargetExplicit: draft.executionTargetExplicit === true,
          containersSupported: machine.containersSupported,
          defaultTarget: machine.defaultTarget,
        });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- copies the machine's container default, which arrives with its server config, into the persisted draft store
  useEffect(() => {
    if (draftId === null || change === undefined) return;
    useComposerDraftStore.getState().setDraftThreadContext(draftId, {
      executionTarget: change,
      executionTargetExplicit: false,
    });
  }, [change, draftId]);
}

import { useAtomValue } from "@effect/atom-react";
import type { ExecutionTarget } from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { T, useGT, useMessages } from "gt-react";
import type { ReactNode } from "react";

import type { DraftId } from "../composerDraftStore";
import { shortcutLabelForCommand } from "../keybindings";
import { cn } from "../lib/utils";
import { primaryServerKeybindingsAtom } from "../state/server";
import { ComposerControl, ComposerSelectControl } from "./chat/ComposerControl";
import { useComposerMenuProps } from "./chat/composerEventScope";
import { ThreadDetailsControl } from "./chat/ThreadDetailsControl";
import { THREAD_DETAILS_PANEL_LOCKED_ROW_CLASS } from "./chat/threadDetailsPanelStyles";
import { ComposerContextLabel } from "./ComposerContextLabel";
import { openContainerSurface } from "./containers/containerNavigation";
import {
  containerStateLabel,
  ContainerStatusGlyph,
  containerStatusToneClass,
  EXECUTION_TARGET_LABELS,
  RUN_IN_GLYPH_SMALL_CLASS,
} from "./containers/ContainerStatusGlyph";
import { useContainerThreadState } from "./containers/useContainerThreadState";
import { chooseDraftRunIn, type useRunIn } from "./containers/useRunIn";
import { RunInGlyph } from "./motion/BrailleGlyph";
import {
  Menu,
  MenuGroup,
  MenuGroupLabel,
  MenuPopup,
  MenuRadioGroup,
  MenuRadioItem,
  MenuTrigger,
} from "./ui/menu";
import {
  Select,
  SelectGroup,
  SelectGroupLabel,
  SelectItem,
  SelectPopup,
  SelectValue,
} from "./ui/select";
import { SharedTooltipTrigger } from "./ui/shared-tooltip";

type RunIn = ReturnType<typeof useRunIn>;

const TARGETS: ReadonlyArray<ExecutionTarget> = ["container", "host"];

/** What a choice means for the thread, or why Container cannot be chosen. */
function useRunInDescription(runIn: RunIn, isGitProject: boolean) {
  const gt = useGT();
  const machine = runIn.machine.label ?? gt`this machine`;
  return (target: ExecutionTarget): string => {
    if (target === "container") {
      if (!runIn.machine.containersSupported)
        return gt`${{ machine }} doesn't support containers yet.`;
      if (!isGitProject) return gt`Containers need a Git project.`;
      return gt`Reaches this project and the sites you allow.`;
    }
    switch (runIn.machine.os) {
      case "darwin":
        return gt`Runs as you on ${{ machine }}. Needed for Xcode and other Mac tools.`;
      case "windows":
        return gt`Runs as you on ${{ machine }}. Needed for WinUI and .NET Framework tools.`;
      case "linux":
      case "unknown":
        return gt`Runs as you on ${{ machine }}.`;
    }
  };
}

function RunInChoice({
  target,
  description,
}: {
  readonly target: ExecutionTarget;
  readonly description: string;
}) {
  const m = useMessages();
  return (
    <span className="flex min-w-0 items-start gap-2">
      <RunInGlyph state={target} className={cn(RUN_IN_GLYPH_SMALL_CLASS, "mt-1")} />
      <span className="flex min-w-0 flex-col">
        <span>{m(EXECUTION_TARGET_LABELS[target])}</span>
        <span className="text-xs whitespace-normal text-muted-foreground">{description}</span>
      </span>
    </span>
  );
}

interface RunInChoiceProps {
  readonly runIn: RunIn;
  readonly draftTarget: DraftId | ScopedThreadRef;
  readonly isGitProject: boolean;
}

const canChoose = (target: ExecutionTarget, runIn: RunIn, isGitProject: boolean) =>
  target === "host" || (runIn.machine.containersSupported && isGitProject);

/**
 * Where an unsent draft will run, between its machine and its workspace. It stays visible for a
 * Container draft on a machine without containers, so the choice can still be changed.
 */
export function BranchToolbarRunInSelector({
  runIn,
  draftTarget,
  isGitProject,
  onChosen,
}: RunInChoiceProps & { readonly onChosen?: (() => void) | undefined }) {
  const gt = useGT();
  const m = useMessages();
  const composerMenuProps = useComposerMenuProps();
  const shortcutLabel = shortcutLabelForCommand(
    useAtomValue(primaryServerKeybindingsAtom),
    "composer.runIn",
  );
  const describe = useRunInDescription(runIn, isGitProject);
  return (
    <Select
      modal={false}
      value={runIn.target}
      onValueChange={(value: ExecutionTarget | null) => {
        if (value === null || value === runIn.target) return;
        chooseDraftRunIn(draftTarget, value);
        onChosen?.();
      }}
      items={TARGETS.map((target) => ({
        value: target,
        label: m(EXECUTION_TARGET_LABELS[target]),
      }))}
    >
      <SharedTooltipTrigger
        render={
          <ComposerSelectControl
            size="xs"
            className="min-w-0 shrink"
            aria-label={gt`Run in`}
            data-composer-shortcut="composer.runIn"
            data-composer-context-control
          />
        }
        label={
          <>
            <T>Run in</T>
            {shortcutLabel ? ` · ${shortcutLabel}` : null}
          </>
        }
      >
        <RunInGlyph state={runIn.target} className={RUN_IN_GLYPH_SMALL_CLASS} />
        {runIn.target === "host" ? (
          // Host keeps its name on a strip too narrow for the other labels: it is the riskier
          // choice, and its glyph alone differs from Container by two dots.
          <span className="shrink-0">
            <SelectValue />
          </span>
        ) : (
          <ComposerContextLabel>
            <SelectValue />
          </ComposerContextLabel>
        )}
      </SharedTooltipTrigger>
      <SelectPopup
        alignItemWithTrigger={false}
        {...composerMenuProps}
        className="w-[min(21rem,calc(100vw-2rem))]"
      >
        <SelectGroup>
          <SelectGroupLabel>
            <T>Run in</T>
          </SelectGroupLabel>
          {TARGETS.map((target) => (
            <SelectItem
              key={target}
              value={target}
              disabled={target !== runIn.target && !canChoose(target, runIn, isGitProject)}
            >
              <RunInChoice target={target} description={describe(target)} />
            </SelectItem>
          ))}
        </SelectGroup>
      </SelectPopup>
    </Select>
  );
}

/** The same choice inside the narrow composer's one run-context menu. */
export function RunInMenuGroup({ runIn, draftTarget, isGitProject }: RunInChoiceProps) {
  const describe = useRunInDescription(runIn, isGitProject);
  return (
    <MenuGroup>
      <MenuGroupLabel>
        <T>Run in</T>
      </MenuGroupLabel>
      <MenuRadioGroup
        value={runIn.target}
        onValueChange={(value) => chooseDraftRunIn(draftTarget, value as ExecutionTarget)}
      >
        {TARGETS.map((target) => (
          <MenuRadioItem
            key={target}
            value={target}
            closeOnClick
            disabled={target !== runIn.target && !canChoose(target, runIn, isGitProject)}
          >
            <RunInChoice target={target} description={describe(target)} />
          </MenuRadioItem>
        ))}
      </MenuRadioGroup>
    </MenuGroup>
  );
}

/** The same choice as a row of the thread details panel. */
export function RunInPanelRow(props: RunInChoiceProps) {
  const gt = useGT();
  const m = useMessages();
  const label = m(EXECUTION_TARGET_LABELS[props.runIn.target]);
  return (
    <Menu>
      <MenuTrigger
        render={<ThreadDetailsControl part="select" />}
        aria-label={gt`Run in: ${{ target: label }}`}
      >
        <RunInGlyph state={props.runIn.target} className={RUN_IN_GLYPH_SMALL_CLASS} />
        <ComposerContextLabel displayMode="panel">{label}</ComposerContextLabel>
      </MenuTrigger>
      <MenuPopup align="start" side="bottom" className="w-(--anchor-width)">
        <RunInMenuGroup {...props} />
      </MenuPopup>
    </Menu>
  );
}

/** A started container thread's fixed target, which opens its Container tab. Host shows nothing. */
export function LockedContainerControl({
  threadRef,
  containersSupported,
  layout = "toolbar",
}: {
  readonly threadRef: ScopedThreadRef;
  readonly containersSupported: boolean;
  readonly layout?: "toolbar" | "panel";
}) {
  const gt = useGT();
  const m = useMessages();
  const container = useContainerThreadState(threadRef, containersSupported);
  if (container === null) return null;
  const { displayState, busy } = container;
  const state =
    busy === "rebuilding"
      ? gt`Rebuilding`
      : busy === "restarting"
        ? gt`Restarting`
        : displayState === null
          ? null
          : m(containerStateLabel(displayState, container.engineIssue));
  const label = m(EXECUTION_TARGET_LABELS.container);
  const content: ReactNode = (
    <>
      <span className={cn("inline-flex shrink-0", containerStatusToneClass(displayState))}>
        <ContainerStatusGlyph state={displayState} busy={busy !== null} size="small" />
      </span>
      <ComposerContextLabel displayMode={layout}>{label}</ComposerContextLabel>
      {layout === "panel" && state !== null ? (
        <span className="ms-auto shrink-0 text-xs text-muted-foreground">{state}</span>
      ) : null}
    </>
  );
  const name = state === null ? gt`Open container` : gt`Open container: ${{ state }}`;
  const place = state === null ? gt`Runs in a container` : gt`Runs in a container: ${{ state }}`;
  if (layout === "panel") {
    return container.readable ? (
      <ThreadDetailsControl aria-label={name} onClick={() => openContainerSurface(threadRef)}>
        {content}
      </ThreadDetailsControl>
    ) : (
      <span className={cn("inline-flex items-center", THREAD_DETAILS_PANEL_LOCKED_ROW_CLASS)}>
        {content}
      </span>
    );
  }
  return container.readable ? (
    <SharedTooltipTrigger
      render={
        <ComposerControl
          size="xs"
          className="min-w-0 shrink"
          aria-label={name}
          data-composer-context-control
          onClick={() => openContainerSurface(threadRef)}
        />
      }
      label={name}
    >
      {content}
    </SharedTooltipTrigger>
  ) : (
    <SharedTooltipTrigger
      render={
        <span
          role="img"
          aria-label={place}
          className="inline-flex h-7 min-w-0 items-center gap-1.5 px-1.75 text-sm text-muted-foreground/70 sm:h-6 sm:text-xs"
          data-composer-context-control
        />
      }
      label={place}
    >
      {content}
    </SharedTooltipTrigger>
  );
}

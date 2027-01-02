import type { ScopedThreadRef } from "@noli/contracts/environment";
import { T, useGT, useMessages, Var } from "gt-react";

import { cn } from "../../lib/utils";
import { useQuietThreadShellSelector } from "../../state/entities";
import { RunInGlyph } from "../motion/BrailleGlyph";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { openContainerSurface } from "./containerNavigation";
import {
  containerStateLabel,
  ContainerStatusGlyph,
  containerStatusToneClass,
  EXECUTION_TARGET_LABELS,
  RUN_IN_GLYPH_CLASS,
} from "./ContainerStatusGlyph";
import { useContainerThreadState } from "./useContainerThreadState";
import { useRunInMachine } from "./useRunIn";

/** A started Host thread's mark, which says what running on the machine means. */
function HostMark({ machine }: { readonly machine: string | null }) {
  const gt = useGT();
  const m = useMessages();
  const label = machine ?? gt`this machine`;
  return (
    <Popover>
      <PopoverTrigger render={<Button size="xs" variant="ghost" data-thread-run-in="host" />}>
        <span className="inline-flex items-center gap-1.5 text-muted-foreground">
          <RunInGlyph state="host" className={RUN_IN_GLYPH_CLASS} />
          {m(EXECUTION_TARGET_LABELS.host)}
        </span>
      </PopoverTrigger>
      <PopoverPopup side="bottom" align="start" className="w-64">
        <p className="text-sm text-foreground">
          <T>
            Runs as you on{" "}
            <bdi>
              <Var>{label}</Var>
            </bdi>
            . It can read your files and use your network.
          </T>
        </p>
      </PopoverPopup>
    </Popover>
  );
}

/**
 * The header's mark for where a started thread runs, on a machine with containers. A container's
 * ring opens its Container tab and only spells out a state that needs the user.
 */
export function ThreadContainerMark({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const m = useMessages();
  const machine = useRunInMachine(threadRef.environmentId, null);
  const started = useQuietThreadShellSelector(
    threadRef,
    (shell) => shell !== null && shell.executionTarget !== "container" && shell.itemCount > 0,
  );
  const container = useContainerThreadState(threadRef, machine.containersSupported);
  if (container === null) {
    return machine.containersSupported && started ? <HostMark machine={machine.label} /> : null;
  }
  const { displayState, busy, engineIssue } = container;
  const state =
    busy === "rebuilding"
      ? gt`Rebuilding`
      : busy === "restarting"
        ? gt`Restarting`
        : displayState === null
          ? null
          : m(containerStateLabel(displayState, engineIssue));
  const label = state === null ? gt`Runs in a container` : gt`Runs in a container: ${{ state }}`;
  const spellsOut =
    busy === null &&
    (displayState === "needs_rebuild" ||
      displayState === "failed" ||
      displayState === "waiting_for_docker");
  const mark = (
    <span
      className={cn(
        "inline-flex items-center gap-1.5",
        containerStatusToneClass(busy === null ? displayState : null),
      )}
    >
      <ContainerStatusGlyph state={displayState} busy={busy !== null} />
      {spellsOut ? <span>{state}</span> : null}
    </span>
  );
  return (
    <SharedTooltipTrigger
      render={
        container.readable ? (
          <Button
            size="xs"
            variant="ghost"
            aria-label={label}
            data-thread-run-in="container"
            onClick={() => openContainerSurface(threadRef)}
          />
        ) : (
          <span
            role="img"
            aria-label={label}
            data-thread-run-in="container"
            className="inline-flex shrink-0 items-center px-2 font-chrome text-chrome"
          />
        )
      }
      label={label}
    >
      {mark}
    </SharedTooltipTrigger>
  );
}

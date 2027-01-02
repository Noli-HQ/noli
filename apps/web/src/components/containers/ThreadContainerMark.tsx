import type { ScopedThreadRef } from "@noli/contracts/environment";
import { useGT, useMessages } from "gt-react";

import { cn } from "../../lib/utils";
import { Button } from "../ui/button";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { openContainerSurface } from "./containerNavigation";
import {
  CONTAINER_DISPLAY_STATE_LABELS,
  ContainerStatusGlyph,
  containerStatusToneClass,
} from "./ContainerStatusGlyph";
import { useContainerThreadState } from "./useContainerThreadState";
import { useRunInMachine } from "./useRunIn";

/**
 * The header's mark for a thread that runs in a container, which opens its Container tab. Only a
 * container that needs the user says so in words. A Host thread shows nothing.
 */
export function ThreadContainerMark({ threadRef }: { readonly threadRef: ScopedThreadRef }) {
  const gt = useGT();
  const m = useMessages();
  const { containersSupported } = useRunInMachine(threadRef.environmentId, null);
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
          : m(CONTAINER_DISPLAY_STATE_LABELS[displayState]);
  const label = state === null ? gt`Runs in a container` : gt`Runs in a container: ${{ state }}`;
  const spellsOut =
    busy === null &&
    (displayState === "needs_rebuild" ||
      displayState === "failed" ||
      displayState === "waiting_for_docker");
  return (
    <SharedTooltipTrigger
      render={
        <Button
          size="xs"
          variant="ghost"
          aria-label={label}
          data-thread-container-mark=""
          onClick={() => openContainerSurface(threadRef)}
        />
      }
      label={label}
    >
      <span
        className={cn(
          "inline-flex items-center gap-1.5",
          containerStatusToneClass(busy === null ? displayState : null),
        )}
      >
        <ContainerStatusGlyph state={displayState} busy={busy !== null} />
        {spellsOut ? <span>{state}</span> : null}
      </span>
    </SharedTooltipTrigger>
  );
}

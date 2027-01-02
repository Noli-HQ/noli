import type { ContainerDisplayState } from "@noli/client-runtime/state/containers";
import type { ContainerEngineIssueKind, ExecutionTarget } from "@noli/contracts/containers";
import { STATUS_GLYPHS } from "@noli/shared/brand/glyphs";
import { msg, type Msg } from "gt-react";

import { BrailleSpinner } from "../motion/BrailleSpinner";
import { BrailleGlyph, RunInGlyph } from "../motion/BrailleGlyph";

export const EXECUTION_TARGET_LABELS: Readonly<Record<ExecutionTarget, string | Msg>> = {
  container: msg({ context: "where a thread runs: inside a Noli container" })`Container`,
  host: msg({ context: "where a thread runs: directly on the machine" })`Host`,
};

export const CONTAINER_DISPLAY_STATE_LABELS: Readonly<Record<ContainerDisplayState, string | Msg>> =
  {
    running: msg({ context: "container lifecycle status" })`Running`,
    starting: msg({ context: "container lifecycle status" })`Starting`,
    stopping: msg({ context: "container lifecycle status" })`Stopping`,
    stopped: msg({ context: "container lifecycle status" })`Stopped`,
    archived: msg({ context: "container lifecycle status" })`Archived`,
    waiting_for_docker: msg({ context: "container lifecycle status" })`Waiting for Docker`,
    failed: msg({ context: "container lifecycle status" })`Failed`,
    needs_rebuild: msg({ context: "container lifecycle status" })`Needs rebuild`,
    deleted: msg({ context: "container lifecycle status" })`Deleted`,
  };

/** What to call the state: only a stopped Docker is something to wait for. */
export function containerStateLabel(
  state: ContainerDisplayState,
  engineIssue: ContainerEngineIssueKind | null,
): string | Msg {
  return state === "waiting_for_docker" && engineIssue !== null && engineIssue !== "docker_stopped"
    ? msg("Docker needs attention")
    : CONTAINER_DISPLAY_STATE_LABELS[state];
}

// `size-auto` keeps a control's square icon size off these wide cells.
export const RUN_IN_GLYPH_CLASS = "size-auto h-3.5 shrink-0";
export const RUN_IN_GLYPH_SMALL_CLASS = "size-auto h-3 shrink-0";

/** The ink for a container's state; null is a container whose state has not been reported. */
export function containerStatusToneClass(state: ContainerDisplayState | null): string {
  switch (state) {
    case null:
      return "text-muted-foreground";
    case "running":
      return "text-(--instrument-lit-ink)";
    case "waiting_for_docker":
      return "text-warning-foreground";
    case "failed":
    case "needs_rebuild":
      return "text-destructive-foreground";
    case "starting":
    case "stopping":
    case "stopped":
    case "archived":
    case "deleted":
      return "text-(--instrument-dim)";
  }
}

/**
 * A container's state as one mark: the closed ring, the broken ring when it needs a rebuild, the
 * offline cell while Docker is away, and the spinner while it starts, stops or is rebuilt.
 */
export function ContainerStatusGlyph({
  state,
  busy = false,
  size = "default",
}: {
  readonly state: ContainerDisplayState | null;
  /** A restart or rebuild is under way, whatever state was last reported. */
  readonly busy?: boolean;
  readonly size?: "default" | "small";
}) {
  // The spinner has no viewBox, so it takes a square box where the cells keep their own aspect.
  if (busy || state === "starting" || state === "stopping") {
    return (
      <BrailleSpinner
        running
        className={size === "small" ? "size-3 shrink-0" : "size-3.5 shrink-0"}
        aria-hidden
      />
    );
  }
  const className = size === "small" ? RUN_IN_GLYPH_SMALL_CLASS : RUN_IN_GLYPH_CLASS;
  if (state === "waiting_for_docker") {
    return <BrailleGlyph pattern={STATUS_GLYPHS.offline} className={className} />;
  }
  return (
    <RunInGlyph
      state={state === "needs_rebuild" ? "needsRebuild" : "container"}
      className={className}
    />
  );
}

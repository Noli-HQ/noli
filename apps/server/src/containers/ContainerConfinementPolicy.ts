import {
  ContainerConfinementError,
  type ContainerConfinement,
  type ExecutionTarget,
} from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

/** Propagated over Mesh peer links so a confined agent can never escape confinement on a peer. */
export const CONTAINER_CONFINEMENT_HEADER = "noli-confinement";

/**
 * Default-deny M1 MCP tool allowlist for confined container threads.
 * Every tool absent from this set — including Docker, project mutation, MCP config, host scripts,
 * scheduled tasks, workflows, previews, devices, attachments, secret requests, forge, and thread
 * launch — is refused even when the thread runs in `full-access` mode.
 */
export const CONTAINER_M1_ALLOWED_MCP_TOOLS: ReadonlySet<string> = new Set([
  "tool_search",
  "tool_call",
  "noli_submit_output",
  "send_to_user",
  "noli_thread_list",
  "noli_thread_read",
  "noli_thread_search",
  "noli_thread_organize",
  "noli_queue",
  "noli_pending_request",
  "noli_project_list",
  "noli_project_read",
  "noli_environment_read",
  "noli_model_roles",
  "orchestrator_capabilities",
  "noli_theme_read",
]);

export const isMcpToolAllowedForConfinement = (
  confinement: ContainerConfinement | undefined,
  toolName: string,
): boolean => confinement !== "container" || CONTAINER_M1_ALLOWED_MCP_TOOLS.has(toolName);

export const assertMcpToolAllowedForConfinement = (
  confinement: ContainerConfinement | undefined,
  toolName: string,
): Effect.Effect<void, OrchestratorMcpFailure> =>
  isMcpToolAllowedForConfinement(confinement, toolName)
    ? Effect.void
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message: `Tool ${toolName} is not permitted for confined container threads.`,
        }),
      );

/**
 * Monotonic confinement rule: confinement can tighten (`host -> container`), never relax
 * (`container -> host`). A confined caller requesting `host` fails closed.
 */
export const resolveMonotonicExecutionTarget = (
  callerConfinement: ContainerConfinement | undefined,
  requestedTarget: ExecutionTarget | undefined,
): Effect.Effect<ExecutionTarget, ContainerConfinementError> => {
  if (callerConfinement === "container") {
    if (requestedTarget === "host") {
      return Effect.fail(
        new ContainerConfinementError({
          code: "confinement_escalation",
          reason: "A confined container thread cannot launch or target an unconfined host thread.",
        }),
      );
    }
    return Effect.succeed("container");
  }
  return Effect.succeed(requestedTarget ?? "host");
};

export const assertPeerSupportsConfinement = (
  confinement: ContainerConfinement | undefined,
  peerSupportsContainers: boolean,
): Effect.Effect<void, OrchestratorMcpFailure> =>
  confinement === "container" && !peerSupportsContainers
    ? Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            "The target environment does not support container confinement, so this confined call was refused.",
        }),
      )
    : Effect.void;

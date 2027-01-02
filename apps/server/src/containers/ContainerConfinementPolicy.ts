import {
  ContainerConfinementError,
  type ContainerConfinement,
  type ExecutionTarget,
} from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

/** Propagated over Mesh peer links so a confined agent can never escape confinement on a peer. */
export const CONTAINER_CONFINEMENT_HEADER = "noli-confinement";

/** Tools that exist ONLY for confined container threads; hidden from Host threads and outside clients (§11.2). */
export const CONTAINER_ONLY_MCP_TOOLS: ReadonlySet<string> = new Set([
  "container_request_site",
  "container_request_folder",
]);

/**
 * Default-deny MCP tool allowlist for confined container threads.
 * Cross-thread/project listing and search, Docker, project mutations, MCP config, host scripts,
 * scheduled tasks, workflows, previews, devices, attachments, secret requests, forge, and thread
 * launch are all refused even when the thread runs in `full-access` mode.
 */
export const CONTAINER_M1_ALLOWED_MCP_TOOLS: ReadonlySet<string> = new Set([
  "tool_search",
  "tool_call",
  "noli_submit_output",
  "send_to_user",
  "noli_thread_read",
  "noli_thread_organize",
  "noli_queue",
  "noli_pending_request",
  "noli_environment_read",
  "noli_model_roles",
  "orchestrator_capabilities",
  "noli_theme_read",
  "container_request_site",
  "container_request_folder",
]);

/**
 * Allowlisted tools whose parameters accept a `threadId`: for confined callers they MUST only
 * target the calling container thread itself so a confined agent can never read, queue, steer,
 * settle, or answer pending requests on an unconfined host thread.
 */
export const CONTAINER_SELF_THREAD_ONLY_TOOLS: ReadonlySet<string> = new Set([
  "noli_thread_read",
  "noli_thread_organize",
  "noli_queue",
  "noli_pending_request",
]);

export const isMcpToolAllowedForConfinement = (
  confinement: ContainerConfinement | undefined,
  toolName: string,
): boolean =>
  confinement === "container"
    ? CONTAINER_M1_ALLOWED_MCP_TOOLS.has(toolName)
    : !CONTAINER_ONLY_MCP_TOOLS.has(toolName);

export const assertMcpToolAllowedForConfinement = (
  confinement: ContainerConfinement | undefined,
  toolName: string,
): Effect.Effect<void, OrchestratorMcpFailure> =>
  isMcpToolAllowedForConfinement(confinement, toolName)
    ? Effect.void
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            confinement === "container"
              ? `Tool ${toolName} is not permitted for confined container threads.`
              : `Tool ${toolName} is only available inside confined container threads.`,
        }),
      );

/**
 * Enforces self-thread scoping for allowlisted thread tools when the caller is confined.
 * Fails closed if no calling thread identity is present or if any targeted thread differs.
 */
export const assertConfinedMcpParams = (
  scope: {
    readonly confinement?: ContainerConfinement | undefined;
    readonly thread?: { readonly threadId: string } | undefined;
  },
  toolName: string,
  params: unknown,
): Effect.Effect<void, OrchestratorMcpFailure> => {
  if (scope.confinement !== "container") return Effect.void;
  if (!CONTAINER_SELF_THREAD_ONLY_TOOLS.has(toolName)) return Effect.void;
  const selfThreadId = scope.thread?.threadId;
  if (selfThreadId === undefined) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "capability_denied",
        message: `Tool ${toolName} requires the calling confined thread identity.`,
      }),
    );
  }
  if (typeof params !== "object" || params === null) return Effect.void;
  const rec = params as Record<string, unknown>;
  const targetThreadId = typeof rec.threadId === "string" ? rec.threadId : undefined;
  if (targetThreadId !== undefined && targetThreadId !== selfThreadId) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "capability_denied",
        message: `Confined container thread ${selfThreadId} cannot target another thread (${targetThreadId}) with ${toolName}.`,
      }),
    );
  }
  if (Array.isArray(rec.threadIds)) {
    for (const candidate of rec.threadIds) {
      if (typeof candidate === "string" && candidate !== selfThreadId) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: `Confined container thread ${selfThreadId} cannot target another thread (${candidate}) with ${toolName}.`,
          }),
        );
      }
    }
  }
  return Effect.void;
};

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

import type { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  type ContainerConfinement,
  type ExecutionTarget,
} from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

/** Propagated over Mesh peer links so a confined agent can never escape confinement on a peer. */
export const CONTAINER_CONFINEMENT_HEADER = "noli-confinement";

/** Echoed by the receiving Noli server on initialize and every tools/call when confinement holds. */
export const CONTAINER_CONFINEMENT_ENFORCED_HEADER = "noli-confinement-enforced";

/**
 * Authenticated principal for a confined delegation arriving over a verified Noli Mesh peer link.
 * Distinct from local `scope.thread`: bound to the peer-link session, verified Mesh controller,
 * and source-side parent delegation context.
 */
export interface RemoteConfinedPrincipal {
  readonly sessionId: string;
  readonly meshControllerId: string;
  readonly meshGeneration: string;
  readonly parentEnvironmentId: EnvironmentId;
  readonly parentThreadId: ThreadId;
  readonly parentTitle?: string | undefined;
}

/** Tools that exist ONLY for confined container threads; hidden from Host threads and outside clients (§11.2). */
export const CONTAINER_ONLY_MCP_TOOLS: ReadonlySet<string> = new Set([
  "container_request_site",
  "container_request_folder",
  "container_status",
  "container_request_connection",
  "container_connection_status",
]);

/**
 * Default-deny MCP tool allowlist for confined container threads (refuses host tools even in full-access).
 * M4-A keeps local container `delegate_task` and `noli_environment_links*` fail-closed here while
 * landing the hardened remote-confinement sender/receiver path inactive until enabled (§7.6).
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
  "container_status",
  "container_request_connection",
  "container_connection_status",
]);

/**
 * Narrow MCP tool allowlist for an authenticated remote confined delegation principal (§7.6).
 * Excludes unrestricted project/thread listing, Docker, Host settings, tool_call, and Host tools.
 */
export const REMOTE_CONFINED_ALLOWED_MCP_TOOLS: ReadonlySet<string> = new Set([
  "orchestrator_capabilities",
  "noli_thread_launch",
  "noli_thread_read",
  "noli_thread_wait",
  "noli_thread_interrupt",
  "noli_thread_send",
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

export const isMcpToolAllowedForScope = (
  scope:
    | {
        readonly confinement?: ContainerConfinement | undefined;
        readonly remoteConfinedPrincipal?: RemoteConfinedPrincipal | undefined;
      }
    | undefined,
  toolName: string,
): boolean =>
  scope?.remoteConfinedPrincipal !== undefined
    ? REMOTE_CONFINED_ALLOWED_MCP_TOOLS.has(toolName)
    : isMcpToolAllowedForConfinement(scope?.confinement, toolName);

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

export const assertMcpToolAllowedForScope = (
  scope: {
    readonly confinement?: ContainerConfinement | undefined;
    readonly remoteConfinedPrincipal?: RemoteConfinedPrincipal | undefined;
  },
  toolName: string,
): Effect.Effect<void, OrchestratorMcpFailure> =>
  isMcpToolAllowedForScope(scope, toolName)
    ? Effect.void
    : Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message:
            scope.remoteConfinedPrincipal !== undefined
              ? `Tool ${toolName} is not permitted for remote confined delegations.`
              : scope.confinement === "container"
                ? `Tool ${toolName} is not permitted for confined container threads.`
                : `Tool ${toolName} is only available inside confined container threads.`,
        }),
      );

/**
 * Enforces self-thread scoping for allowlisted thread tools when the caller is confined.
 * Fails closed if no calling thread identity is present or if any targeted thread differs.
 * Authenticated remote confined principals are checked per-child by `assertRemoteConfinedChildAccess`.
 */
export const assertConfinedMcpParams = (
  scope: {
    readonly confinement?: ContainerConfinement | undefined;
    readonly thread?: { readonly threadId: string } | undefined;
    readonly remoteConfinedPrincipal?: RemoteConfinedPrincipal | undefined;
  },
  toolName: string,
  params: unknown,
): Effect.Effect<void, OrchestratorMcpFailure> => {
  if (scope.confinement !== "container") return Effect.void;
  if (scope.remoteConfinedPrincipal !== undefined) {
    if (typeof params !== "object" || params === null) return Effect.void;
    const rec = params as Record<string, unknown>;
    if (Array.isArray(rec.threadIds)) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message: `Remote confined delegation does not permit batch thread targeting on ${toolName}.`,
        }),
      );
    }
    if (toolName === "noli_thread_read") {
      if (rec.referenceId !== undefined) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Remote confined delegation cannot read attached thread references.",
          }),
        );
      }
      if (typeof rec.threadId !== "string" || rec.threadId.length === 0) {
        return Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Remote confined delegation must name the delegated child threadId.",
          }),
        );
      }
    }
    return Effect.void;
  }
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
 * Verifies that a remote confined principal may access `target`: it MUST be a container thread
 * created by this exact peer-link session and parent `(environmentId, threadId)` (§7.6).
 */
export const assertRemoteConfinedChildAccess = (
  principal: RemoteConfinedPrincipal | undefined,
  target: {
    readonly id: string;
    readonly executionTarget?: ExecutionTarget | undefined;
    readonly linkOrigin?: { readonly sessionId: string } | undefined;
    readonly delegatedFrom?:
      | { readonly environmentId: string; readonly threadId: string }
      | undefined;
  },
): Effect.Effect<void, OrchestratorMcpFailure> => {
  if (principal === undefined) return Effect.void;
  if (
    target.executionTarget !== "container" ||
    target.linkOrigin?.sessionId !== principal.sessionId ||
    target.delegatedFrom?.environmentId !== principal.parentEnvironmentId ||
    target.delegatedFrom?.threadId !== principal.parentThreadId
  ) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "capability_denied",
        message: `Remote confined delegation cannot access thread ${target.id}: target is not a container child owned by this link and parent thread.`,
      }),
    );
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
  overMesh = true,
): Effect.Effect<void, OrchestratorMcpFailure> =>
  confinement === "container" && (!overMesh || !peerSupportsContainers)
    ? Effect.fail(
        new OrchestratorMcpFailure({
          code: "capability_denied",
          message: !overMesh
            ? "Confined remote calls require a paired Noli Mesh peer link; plain loopback peer links are refused."
            : "The target environment does not support container confinement, so this confined call was refused.",
        }),
      )
    : Effect.void;

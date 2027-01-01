import * as Schema from "effect/Schema";

import {
  IsoDateTime,
  NonNegativeInt,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";

/** Where a thread executes. Fixed at thread creation; never silently downgraded to `host`. */
export const ExecutionTarget = Schema.Literals(["host", "container"]);
export type ExecutionTarget = typeof ExecutionTarget.Type;

/** Monotonic confinement marker stamped by ContainerIngress or propagated across Mesh. */
export const ContainerConfinement = Schema.Literals(["container"]);
export type ContainerConfinement = typeof ContainerConfinement.Type;

export const ContainerWorkspaceMode = Schema.Literals(["bind_worktree", "volume"]);
export type ContainerWorkspaceMode = typeof ContainerWorkspaceMode.Type;

export const ContainerDesiredState = Schema.Literals(["running", "stopped", "absent", "deleted"]);
export type ContainerDesiredState = typeof ContainerDesiredState.Type;

export const ContainerActualState = Schema.Literals([
  "creating",
  "running",
  "stopping",
  "stopped",
  "absent",
  "failed",
  "needs_rebuild",
  "deleted",
]);
export type ContainerActualState = typeof ContainerActualState.Type;

export const ContainerTaintReason = Schema.Literals([
  "port_squat",
  "version_mismatch",
  "bridge_error",
]);
export type ContainerTaintReason = typeof ContainerTaintReason.Type;

export const ContainerGrantKind = Schema.Literals(["site", "folder", "local_port"]);
export type ContainerGrantKind = typeof ContainerGrantKind.Type;

export const ContainerGrantScope = Schema.Literals(["thread", "project"]);
export type ContainerGrantScope = typeof ContainerGrantScope.Type;

export const ContainerGrantMode = Schema.Literals(["ro", "rw"]);
export type ContainerGrantMode = typeof ContainerGrantMode.Type;

export const ContainerRecord = Schema.Struct({
  threadId: ThreadId,
  projectId: ProjectId,
  executionTarget: ExecutionTarget,
  workspaceMode: ContainerWorkspaceMode,
  worktreePath: Schema.NullOr(Schema.String),
  projectRootPath: Schema.NullOr(Schema.String),
  containerId: Schema.NullOr(Schema.String),
  engineId: Schema.NullOr(Schema.String),
  image: Schema.String,
  toolsVolume: Schema.NullOr(Schema.String),
  gitdirVolume: Schema.NullOr(Schema.String),
  homeVolume: Schema.NullOr(Schema.String),
  baseRef: Schema.NullOr(Schema.String),
  baseCommit: Schema.NullOr(Schema.String),
  generation: NonNegativeInt,
  desiredState: ContainerDesiredState,
  actualState: ContainerActualState,
  taintReason: Schema.NullOr(ContainerTaintReason),
  lastError: Schema.NullOr(Schema.String),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type ContainerRecord = typeof ContainerRecord.Type;

export const ContainerGrant = Schema.Struct({
  id: TrimmedNonEmptyString,
  scope: ContainerGrantScope,
  threadId: Schema.NullOr(ThreadId),
  projectId: ProjectId,
  kind: ContainerGrantKind,
  target: TrimmedNonEmptyString,
  mode: Schema.NullOr(ContainerGrantMode),
  createdAt: IsoDateTime,
  revokedAt: Schema.NullOr(IsoDateTime),
});
export type ContainerGrant = typeof ContainerGrant.Type;

/**
 * The Docker engine or container broker is unavailable for a confined thread.
 * Always classified non-fallback: a container thread waits with this notice and never runs on host.
 */
export class ContainerEngineUnavailable extends Schema.TaggedError<ContainerEngineUnavailable>()(
  "ContainerEngineUnavailable",
  {
    reason: Schema.String,
    engineKind: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export const ContainerConfinementErrorCode = Schema.Literals([
  "local_workspace_unsupported",
  "confinement_escalation",
  "peer_unsupported",
  "unimported_commits",
  "container_tainted",
  "unsupported_driver",
]);
export type ContainerConfinementErrorCode = typeof ContainerConfinementErrorCode.Type;

export class ContainerConfinementError extends Schema.TaggedError<ContainerConfinementError>()(
  "ContainerConfinementError",
  {
    code: ContainerConfinementErrorCode,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export class ContainerOperationError extends Schema.TaggedError<ContainerOperationError>()(
  "ContainerOperationError",
  {
    operation: Schema.String,
    detail: Schema.String,
  },
) {
  override get message(): string {
    return `Container ${this.operation} failed: ${this.detail}`;
  }
}

export const ContainerError = Schema.Union([
  ContainerEngineUnavailable,
  ContainerConfinementError,
  ContainerOperationError,
]);
export type ContainerError = typeof ContainerError.Type;

/** Standard prefix in provider/turn error strings so FallbackPlan classifies it non-fallback. */
export const CONTAINER_ENGINE_UNAVAILABLE_PREFIX = "NOLI_CONTAINER_ENGINE_UNAVAILABLE:";

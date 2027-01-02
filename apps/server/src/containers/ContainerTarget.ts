import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord, ExecutionTarget } from "@noli/contracts/containers";
import type { OrchestrationV2AppThreadLineage } from "@noli/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import {
  CONTAINER_WORKSPACE_REF_PREFIX,
  containerWorkspaceRef,
  isContainerWorkspaceRef,
  parseContainerWorkspaceRef,
} from "./confinedWorktreeRegistry.ts";
import { isInsideConfinedWorktreeAsync } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";

export {
  CONTAINER_WORKSPACE_REF_PREFIX,
  containerWorkspaceRef,
  isContainerWorkspaceRef,
  parseContainerWorkspaceRef,
};

export type ThreadWorkspaceFailureReason =
  | "workspace_pending"
  | "workspace_unavailable"
  | "stale_generation"
  | "workspace_closed";

export class ThreadWorkspaceResolutionError extends Schema.TaggedError<ThreadWorkspaceResolutionError>()(
  "ThreadWorkspaceResolutionError",
  {
    threadId: ThreadId,
    reason: Schema.Literals([
      "workspace_pending",
      "workspace_unavailable",
      "stale_generation",
      "workspace_closed",
    ]),
    detail: Schema.String,
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export type ResolvedThreadWorkspace =
  | { readonly kind: "host"; readonly path: string }
  | {
      readonly kind: "container";
      readonly threadId: ThreadId;
      readonly generation: number;
    };

export interface ResolveThreadInput {
  readonly threadId: ThreadId;
  /** Caller-supplied in-memory snapshot for uncommitted threads (e.g. during thread.create / delegate_task). */
  readonly initialThread?: ThreadTargetSnapshot | undefined;
}

export interface ResolveThreadWorkspaceInput {
  readonly threadId: ThreadId;
  readonly expectedGeneration?: number | undefined;
  readonly allowPending?: boolean | undefined;
  /** Caller-supplied in-memory snapshot for uncommitted threads; ancestors still resolve from store. */
  readonly initialThread?: ThreadTargetSnapshot | undefined;
}

export type ContainerTargetUnknownReason =
  | "record_missing"
  | "inconsistent"
  | "thread_missing"
  | "read_failed";

export type ResolvedContainerTarget =
  | { readonly target: "host" }
  | {
      readonly target: "container";
      readonly ownerThreadId: ThreadId;
      readonly record: ContainerRecord;
    }
  | {
      readonly target: "unknown";
      readonly reason: ContainerTargetUnknownReason;
    };

export interface ThreadTargetSnapshot {
  readonly id: ThreadId;
  readonly projectId?: ProjectId | undefined;
  readonly worktreePath?: string | null | undefined;
  readonly deletedAt?: unknown | null | undefined;
  readonly executionTarget?: ExecutionTarget | undefined;
  readonly lineage: Pick<
    OrchestrationV2AppThreadLineage,
    "parentThreadId" | "relationshipToParent"
  >;
}

const MAX_LINEAGE_HOPS = 16;

/**
 * Pure truth-table resolver (Server v2 §4.1).
 * Unknown always fails closed: callers must treat anything other than `{ target: "host" }`
 * as ineligible for direct host execution.
 */
export function resolveTargetFromState(input: {
  readonly ownerThreadId: ThreadId;
  readonly executionTarget: ExecutionTarget | undefined;
  readonly record: ContainerRecord | null;
}): ResolvedContainerTarget {
  const { ownerThreadId, executionTarget, record } = input;
  if (executionTarget === "container") {
    return record !== null
      ? { target: "container", ownerThreadId, record }
      : { target: "unknown", reason: "record_missing" };
  }
  if (executionTarget === "host") {
    return record === null ? { target: "host" } : { target: "unknown", reason: "inconsistent" };
  }
  // Legacy M1 threads without explicit executionTarget: treat an existing container row as container.
  return record !== null ? { target: "container", ownerThreadId, record } : { target: "host" };
}

export const isDefinitelyHost = (resolved: ResolvedContainerTarget): boolean =>
  resolved.target === "host";

export class ContainerTarget extends Context.Service<
  ContainerTarget,
  {
    /**
     * Authoritative target resolver replacing `isConfinedThread`.
     * Follows native subagent lineage to the owning thread and returns `"host" | "container" | "unknown"`.
     */
    readonly resolveThread: (
      input: ThreadId | ResolveThreadInput,
    ) => Effect.Effect<ResolvedContainerTarget>;
    /**
     * Gate W1 authoritative workspace resolver. Owns the ONLY permitted Host fallback from a
     * thread worktree to its project root, exclusively inside the confirmed Host branch.
     * Container results never expose a Host cwd; unknown/missing/stale/closed fail closed.
     */
    readonly resolveThreadWorkspace: (
      input: ThreadId | ResolveThreadWorkspaceInput,
    ) => Effect.Effect<ResolvedThreadWorkspace, ThreadWorkspaceResolutionError>;
    /**
     * Untracked host queries (e.g. title generation or probes without a thread) pass an explicit
     * host purpose and check only whether `folderPath` lies inside a confined worktree.
     */
    readonly resolveHostPurpose: (input: {
      readonly purpose: "title" | "branch_name" | "probe" | "project_root" | "terminal_setup";
      readonly folderPath: string;
    }) => Effect.Effect<ResolvedContainerTarget>;
  }
>()("noli/containers/ContainerTarget") {}

export type ThreadTargetLookupResult =
  | { readonly kind: "found"; readonly thread: ThreadTargetSnapshot }
  | { readonly kind: "missing" }
  | { readonly kind: "read_failed" };

export type ProjectRootLookupResult =
  | { readonly kind: "found"; readonly workspaceRoot: string }
  | { readonly kind: "missing" }
  | { readonly kind: "read_failed" };

export const makeFromLookup = (
  readThread: (threadId: ThreadId) => Effect.Effect<ThreadTargetLookupResult>,
  store: Pick<ContainerStore.ContainerStore["Service"], "get">,
  readProjectRoot?: (projectId: ProjectId) => Effect.Effect<ProjectRootLookupResult>,
): ContainerTarget["Service"] => {
  const resolveOwnerThread = Effect.fnUntraced(function* (
    threadId: ThreadId,
    initialThread?: ThreadTargetSnapshot,
  ) {
    let currentId = threadId;
    const visited = new Set<string>();
    let requested: ThreadTargetSnapshot | undefined;
    for (let hop = 0; hop < MAX_LINEAGE_HOPS; hop += 1) {
      if (visited.has(currentId)) {
        return { kind: "unknown" as const, reason: "inconsistent" as const };
      }
      visited.add(currentId);
      const lookedUp: ThreadTargetLookupResult =
        hop === 0 && initialThread !== undefined && initialThread.id === currentId
          ? { kind: "found", thread: initialThread }
          : yield* readThread(currentId);
      if (lookedUp.kind === "read_failed") {
        return { kind: "unknown" as const, reason: "read_failed" as const };
      }
      if (lookedUp.kind === "missing") {
        return { kind: "unknown" as const, reason: "thread_missing" as const };
      }
      if (hop === 0) {
        requested = lookedUp.thread;
      }
      if (
        lookedUp.thread.lineage.relationshipToParent === "subagent" &&
        lookedUp.thread.lineage.parentThreadId !== null
      ) {
        currentId = lookedUp.thread.lineage.parentThreadId;
        continue;
      }
      return {
        kind: "found" as const,
        requested: requested ?? lookedUp.thread,
        owner: lookedUp.thread,
      };
    }
    return { kind: "unknown" as const, reason: "inconsistent" as const };
  });

  const resolveThread = Effect.fn("ContainerTarget.resolveThread")(function* (
    rawInput: ThreadId | ResolveThreadInput,
  ) {
    const threadId = typeof rawInput === "string" ? rawInput : rawInput.threadId;
    const initialThread = typeof rawInput === "string" ? undefined : rawInput.initialThread;
    const resolvedLineage = yield* resolveOwnerThread(threadId, initialThread);
    if (resolvedLineage.kind === "unknown") {
      return {
        target: "unknown",
        reason: resolvedLineage.reason,
      } satisfies ResolvedContainerTarget;
    }
    const record = yield* store.get(resolvedLineage.owner.id);
    return resolveTargetFromState({
      ownerThreadId: resolvedLineage.owner.id,
      executionTarget: resolvedLineage.owner.executionTarget,
      record,
    });
  });

  const resolveThreadWorkspace = Effect.fn("ContainerTarget.resolveThreadWorkspace")(function* (
    rawInput: ThreadId | ResolveThreadWorkspaceInput,
  ) {
    const input: ResolveThreadWorkspaceInput =
      typeof rawInput === "string" ? { threadId: rawInput } : rawInput;
    const resolvedLineage = yield* resolveOwnerThread(input.threadId, input.initialThread);
    if (resolvedLineage.kind === "unknown") {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_unavailable",
        detail: `Cannot resolve workspace for thread ${input.threadId}: ${resolvedLineage.reason}.`,
      });
    }
    const { requested, owner } = resolvedLineage;
    const record = yield* store.get(owner.id);
    const resolved = resolveTargetFromState({
      ownerThreadId: owner.id,
      executionTarget: owner.executionTarget,
      record,
    });
    if (resolved.target === "unknown") {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_unavailable",
        detail: `Cannot resolve workspace for thread ${input.threadId}: container target is unknown (${resolved.reason}).`,
      });
    }
    if (resolved.target === "container") {
      const containerRecord = resolved.record;
      if (
        owner.deletedAt != null ||
        requested.deletedAt != null ||
        containerRecord.desiredState === "deleted" ||
        containerRecord.actualState === "deleted" ||
        containerRecord.deleteBlockedReason !== null
      ) {
        return yield* new ThreadWorkspaceResolutionError({
          threadId: input.threadId,
          reason: "workspace_closed",
          detail: `Container workspace for thread ${resolved.ownerThreadId} is deleted or deletion-fenced.`,
        });
      }
      if (
        input.expectedGeneration !== undefined &&
        containerRecord.generation !== input.expectedGeneration
      ) {
        return yield* new ThreadWorkspaceResolutionError({
          threadId: input.threadId,
          reason: "stale_generation",
          detail: `Container workspace for thread ${resolved.ownerThreadId} expected generation ${input.expectedGeneration}, found ${containerRecord.generation}.`,
        });
      }
      const isPendingBind =
        containerRecord.workspaceMode === "bind_worktree" &&
        containerRecord.worktreePath === null &&
        containerRecord.containerId === null &&
        (containerRecord.actualState === "absent" || containerRecord.actualState === "creating");
      const isPendingVolume =
        containerRecord.workspaceMode === "volume" &&
        containerRecord.containerId === null &&
        (containerRecord.actualState === "absent" || containerRecord.actualState === "creating");
      if ((isPendingBind || isPendingVolume) && input.allowPending !== true) {
        return yield* new ThreadWorkspaceResolutionError({
          threadId: input.threadId,
          reason: "workspace_pending",
          detail: `Container workspace for thread ${resolved.ownerThreadId} is awaiting preparation.`,
        });
      }
      return {
        kind: "container",
        threadId: resolved.ownerThreadId,
        generation: containerRecord.generation,
      } satisfies ResolvedThreadWorkspace;
    }

    // Confirmed Host branch: resolves the REQUESTED thread's own checkout (preserving isolated
    // Host subagent worktrees) and owns the sole fallback from null worktree to project root.
    if (requested.deletedAt != null) {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_closed",
        detail: `Host workspace for thread ${requested.id} is closed.`,
      });
    }
    if (requested.worktreePath != null) {
      if (yield* Effect.promise(() => isInsideConfinedWorktreeAsync(requested.worktreePath!))) {
        return yield* new ThreadWorkspaceResolutionError({
          threadId: input.threadId,
          reason: "workspace_unavailable",
          detail: `Host thread ${requested.id} points inside a confined container worktree.`,
        });
      }
      return { kind: "host", path: requested.worktreePath } satisfies ResolvedThreadWorkspace;
    }
    if (requested.projectId === undefined || readProjectRoot === undefined) {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_unavailable",
        detail: `Host thread ${requested.id} has no worktreePath and project root lookup is unavailable.`,
      });
    }
    const project = yield* readProjectRoot(requested.projectId);
    if (project.kind !== "found") {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_unavailable",
        detail: `Host thread ${requested.id} project root could not be resolved (${project.kind}).`,
      });
    }
    if (yield* Effect.promise(() => isInsideConfinedWorktreeAsync(project.workspaceRoot))) {
      return yield* new ThreadWorkspaceResolutionError({
        threadId: input.threadId,
        reason: "workspace_unavailable",
        detail: `Host thread ${requested.id} project root lies inside a confined container worktree.`,
      });
    }
    return { kind: "host", path: project.workspaceRoot } satisfies ResolvedThreadWorkspace;
  });

  const resolveHostPurpose = Effect.fn("ContainerTarget.resolveHostPurpose")(function* (input: {
    readonly purpose: "title" | "branch_name" | "probe" | "project_root" | "terminal_setup";
    readonly folderPath: string;
  }): Effect.fn.Return<ResolvedContainerTarget> {
    if (isContainerWorkspaceRef(input.folderPath)) {
      return { target: "unknown", reason: "inconsistent" } satisfies ResolvedContainerTarget;
    }
    const confined = yield* Effect.promise(() => isInsideConfinedWorktreeAsync(input.folderPath));
    return confined
      ? ({ target: "unknown", reason: "inconsistent" } satisfies ResolvedContainerTarget)
      : ({ target: "host" } satisfies ResolvedContainerTarget);
  });

  return ContainerTarget.of({
    resolveThread,
    resolveThreadWorkspace,
    resolveHostPurpose,
  });
};

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const projections = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const projects = yield* Effect.serviceOption(ProjectStore.ProjectStoreV2);
  return makeFromLookup(
    (threadId) => {
      if (Option.isNone(projections)) {
        return Effect.succeed({ kind: "missing" });
      }
      return projections.value.getThread(threadId).pipe(
        Effect.map((thread): ThreadTargetLookupResult => ({
          kind: "found",
          thread: {
            id: thread.id,
            projectId: thread.projectId,
            worktreePath: thread.worktreePath,
            deletedAt: thread.deletedAt,
            executionTarget: thread.executionTarget,
            lineage: thread.lineage,
          },
        })),
        Effect.catchTags({
          ProjectionStoreThreadNotFoundError: () =>
            Effect.succeed({ kind: "missing" } satisfies ThreadTargetLookupResult),
        }),
        Effect.orElseSucceed((): ThreadTargetLookupResult => ({ kind: "read_failed" })),
      );
    },
    store,
    (projectId) => {
      if (Option.isNone(projects)) {
        return Effect.succeed({ kind: "missing" });
      }
      return projects.value.get(projectId, { includeDeleted: true }).pipe(
        Effect.map(
          Option.match({
            onNone: (): ProjectRootLookupResult => ({ kind: "missing" }),
            onSome: (project): ProjectRootLookupResult => ({
              kind: "found",
              workspaceRoot: project.workspaceRoot,
            }),
          }),
        ),
        Effect.orElseSucceed((): ProjectRootLookupResult => ({ kind: "read_failed" })),
      );
    },
  );
});

export const layer = Layer.effect(ContainerTarget, make);

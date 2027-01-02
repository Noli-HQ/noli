import type { ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord, ExecutionTarget } from "@noli/contracts/containers";
import type { OrchestrationV2AppThreadLineage } from "@noli/contracts/orchestrationV2";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { isInsideConfinedWorktree } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";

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
    readonly resolveThread: (threadId: ThreadId) => Effect.Effect<ResolvedContainerTarget>;
    /**
     * Untracked host queries (e.g. title generation or probes without a thread) pass an explicit
     * host purpose and check only whether `folderPath` lies inside a confined worktree.
     */
    readonly resolveHostPurpose: (input: {
      readonly purpose: "title" | "branch_name" | "probe" | "project_root";
      readonly folderPath: string;
    }) => Effect.Effect<ResolvedContainerTarget>;
  }
>()("noli/containers/ContainerTarget") {}

export type ThreadTargetLookupResult =
  | { readonly kind: "found"; readonly thread: ThreadTargetSnapshot }
  | { readonly kind: "missing" }
  | { readonly kind: "read_failed" };

export const makeFromLookup = (
  readThread: (threadId: ThreadId) => Effect.Effect<ThreadTargetLookupResult>,
  store: Pick<ContainerStore.ContainerStore["Service"], "get">,
): ContainerTarget["Service"] => {
  const resolveOwnerThread = Effect.fnUntraced(function* (threadId: ThreadId) {
    let currentId = threadId;
    const visited = new Set<string>();
    for (let hop = 0; hop < MAX_LINEAGE_HOPS; hop += 1) {
      if (visited.has(currentId)) {
        return { kind: "unknown" as const, reason: "inconsistent" as const };
      }
      visited.add(currentId);
      const lookedUp = yield* readThread(currentId);
      if (lookedUp.kind === "read_failed") {
        return { kind: "unknown" as const, reason: "read_failed" as const };
      }
      if (lookedUp.kind === "missing") {
        return { kind: "unknown" as const, reason: "thread_missing" as const };
      }
      if (
        lookedUp.thread.lineage.relationshipToParent === "subagent" &&
        lookedUp.thread.lineage.parentThreadId !== null
      ) {
        currentId = lookedUp.thread.lineage.parentThreadId;
        continue;
      }
      return { kind: "found" as const, thread: lookedUp.thread };
    }
    return { kind: "unknown" as const, reason: "inconsistent" as const };
  });

  const resolveThread = Effect.fn("ContainerTarget.resolveThread")(function* (threadId: ThreadId) {
    const owner = yield* resolveOwnerThread(threadId);
    if (owner.kind === "unknown") {
      return { target: "unknown", reason: owner.reason } satisfies ResolvedContainerTarget;
    }
    const record = yield* store.get(owner.thread.id);
    return resolveTargetFromState({
      ownerThreadId: owner.thread.id,
      executionTarget: owner.thread.executionTarget,
      record,
    });
  });

  const resolveHostPurpose = (input: {
    readonly purpose: "title" | "branch_name" | "probe" | "project_root";
    readonly folderPath: string;
  }): Effect.Effect<ResolvedContainerTarget> =>
    Effect.sync(() =>
      isInsideConfinedWorktree(input.folderPath)
        ? ({ target: "unknown", reason: "inconsistent" } satisfies ResolvedContainerTarget)
        : ({ target: "host" } satisfies ResolvedContainerTarget),
    );

  return ContainerTarget.of({
    resolveThread,
    resolveHostPurpose,
  });
};

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const projections = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  return makeFromLookup((threadId) => {
    if (Option.isNone(projections)) {
      return Effect.succeed({ kind: "missing" });
    }
    return projections.value.getThread(threadId).pipe(
      Effect.map((thread): ThreadTargetLookupResult => ({
        kind: "found",
        thread: {
          id: thread.id,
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
  }, store);
});

export const layer = Layer.effect(ContainerTarget, make);

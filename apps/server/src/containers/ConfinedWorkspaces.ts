import { ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { resolveNearestRealpathAsync, resolveNearestRealpathSync } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import {
  CONTAINER_WORKSPACE_REF_PREFIX,
  containerWorkspaceRef,
  currentConfinedWorktreeRoots,
  isContainerWorkspaceRef,
  matchConfinedWorktreeOverlap,
  matchConfinedWorktreeRoot,
  parseContainerWorkspaceRef,
  type ConfinedRootMatch,
} from "./confinedWorktreeRegistry.ts";

const isCaseInsensitivePlatform = (platform: NodeJS.Platform): boolean =>
  platform === "darwin" || platform === "win32";

const matchContainerWorkspaceRef = (targetPath: string): ConfinedRootMatch | null => {
  if (!isContainerWorkspaceRef(targetPath)) return null;
  const parsed = parseContainerWorkspaceRef(targetPath);
  if (parsed === null) {
    // Malformed container workspace ref must still fail closed (never classified as Host).
    return {
      threadId: "",
      matchedRoot: CONTAINER_WORKSPACE_REF_PREFIX,
      relativePath: "",
    };
  }
  return {
    threadId: parsed.threadId,
    matchedRoot: containerWorkspaceRef(parsed.threadId as ThreadId),
    relativePath: parsed.relativePath,
  };
};

/**
 * Synchronous O(1)-when-empty matcher mapping any host path (including symlinks pointing into a
 * confined worktree) or container workspace ref to its owning confined container thread.
 */
export const matchConfinedPathSync = (targetPath: string): ConfinedRootMatch | null => {
  const refMatch = matchContainerWorkspaceRef(targetPath);
  if (refMatch !== null) return refMatch;
  if (currentConfinedWorktreeRoots().size === 0) return null;
  const caseInsensitive = isCaseInsensitivePlatform(HostProcess.Platform.defaultValue());
  const direct = matchConfinedWorktreeRoot(targetPath, caseInsensitive);
  if (direct !== null) return direct;
  const real = resolveNearestRealpathSync(targetPath);
  return matchConfinedWorktreeRoot(real, caseInsensitive);
};

/** Async variant for hot request paths so `realpath` never blocks the event loop (Rule #4). */
export const matchConfinedPathAsync = async (
  targetPath: string,
  platform: NodeJS.Platform = HostProcess.Platform.defaultValue(),
): Promise<ConfinedRootMatch | null> => {
  const refMatch = matchContainerWorkspaceRef(targetPath);
  if (refMatch !== null) return refMatch;
  if (currentConfinedWorktreeRoots().size === 0) return null;
  const caseInsensitive = isCaseInsensitivePlatform(platform);
  const direct = matchConfinedWorktreeRoot(targetPath, caseInsensitive);
  if (direct !== null) return direct;
  const real = await resolveNearestRealpathAsync(targetPath);
  return matchConfinedWorktreeRoot(real, caseInsensitive);
};

/** Bidirectional overlap match catching ancestors of confined worktrees (rename/copy/watch/recursive remove). */
export const matchConfinedOverlapAsync = async (
  targetPath: string,
  platform: NodeJS.Platform = HostProcess.Platform.defaultValue(),
): Promise<ConfinedRootMatch | null> => {
  const refMatch = matchContainerWorkspaceRef(targetPath);
  if (refMatch !== null) return refMatch;
  if (currentConfinedWorktreeRoots().size === 0) return null;
  const caseInsensitive = isCaseInsensitivePlatform(platform);
  const direct = matchConfinedWorktreeOverlap(targetPath, caseInsensitive);
  if (direct !== null) return direct;
  const real = await resolveNearestRealpathAsync(targetPath);
  return matchConfinedWorktreeOverlap(real, caseInsensitive);
};

export type ResolvedConfinedPath =
  | { readonly kind: "host" }
  | {
      readonly kind: "container";
      readonly threadId: ThreadId;
      readonly worktreeRoot: string;
      readonly relativePath: string;
      readonly record: ContainerRecord;
    }
  | {
      readonly kind: "unknown";
      readonly threadId: ThreadId;
      readonly worktreeRoot: string;
      readonly relativePath: string;
      readonly reason: string;
    };

export class ConfinedWorkspaces extends Context.Service<
  ConfinedWorkspaces,
  {
    /**
     * Authoritatively maps a host filesystem path to `"host"`, `"container"`, or `"unknown"`.
     * Server v2 §8.2: a missing or inconsistent container record on a confined path fails closed
     * as `"unknown"`, never falling back to `"host"`.
     */
    readonly resolvePath: (targetPath: string) => Effect.Effect<ResolvedConfinedPath>;
    /** Returns the safe host project root for a confined path, or `null` if unknown/unconfined. */
    readonly hostProjectRootFor: (targetPath: string) => Effect.Effect<string | null>;
    /** Fast check returning true whenever `targetPath` is confined (including `"unknown"`). */
    readonly isConfinedPath: (targetPath: string) => Effect.Effect<boolean>;
  }
>()("noli/containers/ConfinedWorkspaces") {}

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const platform = yield* HostProcess.Platform;

  const resolvePath = Effect.fn("ConfinedWorkspaces.resolvePath")(function* (targetPath: string) {
    if (isContainerWorkspaceRef(targetPath)) {
      const parsedRef = parseContainerWorkspaceRef(targetPath);
      if (parsedRef === null) {
        return {
          kind: "unknown",
          threadId: ThreadId.make(""),
          worktreeRoot: CONTAINER_WORKSPACE_REF_PREFIX,
          relativePath: "",
          reason: "malformed_workspace_ref",
        } satisfies ResolvedConfinedPath;
      }
      const threadId = parsedRef.threadId as ThreadId;
      const worktreeRoot = containerWorkspaceRef(threadId);
      const record = yield* store.get(threadId).pipe(Effect.orElseSucceed(() => null));
      if (record === null || record.executionTarget !== "container") {
        return {
          kind: "unknown",
          threadId,
          worktreeRoot,
          relativePath: parsedRef.relativePath,
          reason: record === null ? "record_missing" : "inconsistent_target",
        } satisfies ResolvedConfinedPath;
      }
      return {
        kind: "container",
        threadId,
        worktreeRoot,
        relativePath: parsedRef.relativePath,
        record,
      } satisfies ResolvedConfinedPath;
    }
    if (currentConfinedWorktreeRoots().size === 0) {
      return { kind: "host" } satisfies ResolvedConfinedPath;
    }
    const matched = yield* Effect.promise(() => matchConfinedPathAsync(targetPath, platform));
    if (matched === null) {
      return { kind: "host" } satisfies ResolvedConfinedPath;
    }
    const threadId = matched.threadId as ThreadId;
    const record = yield* store.get(threadId).pipe(Effect.orElseSucceed(() => null));
    if (record === null || record.executionTarget !== "container") {
      return {
        kind: "unknown",
        threadId,
        worktreeRoot: matched.matchedRoot,
        relativePath: matched.relativePath,
        reason: record === null ? "record_missing" : "inconsistent_target",
      } satisfies ResolvedConfinedPath;
    }
    return {
      kind: "container",
      threadId,
      worktreeRoot: matched.matchedRoot,
      relativePath: matched.relativePath,
      record,
    } satisfies ResolvedConfinedPath;
  });

  const hostProjectRootFor = Effect.fn("ConfinedWorkspaces.hostProjectRootFor")(function* (
    targetPath: string,
  ) {
    const resolved = yield* resolvePath(targetPath);
    if (resolved.kind !== "container") return null;
    return resolved.record.projectRootPath;
  });

  const isConfinedPath = Effect.fn("ConfinedWorkspaces.isConfinedPath")(function* (
    targetPath: string,
  ) {
    const resolved = yield* resolvePath(targetPath);
    return resolved.kind !== "host";
  });

  return ConfinedWorkspaces.of({
    resolvePath,
    hostProjectRootFor,
    isConfinedPath,
  });
});

export const layer = Layer.effect(ConfinedWorkspaces, make);

export const layerNone = Layer.succeed(
  ConfinedWorkspaces,
  ConfinedWorkspaces.of({
    resolvePath: Effect.fn("ConfinedWorkspaces.resolvePath")(() =>
      Effect.succeed({ kind: "host" } satisfies ResolvedConfinedPath),
    ),
    hostProjectRootFor: Effect.fn("ConfinedWorkspaces.hostProjectRootFor")(() =>
      Effect.succeed(null),
    ),
    isConfinedPath: Effect.fn("ConfinedWorkspaces.isConfinedPath")(() => Effect.succeed(false)),
  }),
);

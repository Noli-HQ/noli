// oxlint-disable effecttsgo/node-builtin-import -- removes confined worktree directories safely without spawning host subprocesses inside the worktree.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
} from "@noli/contracts/containers";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as ChildProcess from "effect/process/ChildProcess";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";

export interface RemoveConfinedWorktreeInput {
  readonly threadId: ThreadId;
  readonly worktreePath: string;
  readonly projectRootPath: string | null;
  readonly containerId: string | null;
  readonly engineId: string | null;
  /**
   * `"delete"` marks `worktree_removed_at` on the deleted container row (releasing F5 guard and
   * enabling retention pruning); `"abort_launch"` resets the placeholder worktree binding without
   * tombstoning `desired_state = 'deleted'` so retries can re-bind cleanly.
   */
  readonly mode: "delete" | "abort_launch";
}

const samePath = (left: string, right: string): boolean =>
  NodePath.resolve(left) === NodePath.resolve(right);

const pathExists = (targetPath: string) =>
  Effect.promise(() =>
    NodeFSP.lstat(targetPath).then(
      () => true,
      (err: NodeJS.ErrnoException) => err.code !== "ENOENT",
    ),
  );

/** Returns true strictly when `lstat` reports ENOENT (absent on disk). */
export const isWorktreeAbsentOnDisk = (targetPath: string): Effect.Effect<boolean> =>
  Effect.map(pathExists(targetPath), (exists) => !exists);

/**
 * Permit-scoped F5 removal for confined worktrees: verifies Docker container absence first,
 * deletes the directory directly from Node, prunes from host root, and releases the F5 guard
 * only after confirming ENOENT on disk.
 */
export const removeConfinedWorktree = Effect.fn("ContainerWorktreeRemoval.removeConfinedWorktree")(
  function* (
    input: RemoveConfinedWorktreeInput,
    deps: {
      readonly runtime: Pick<ContainerRuntime.ContainerRuntime["Service"], "verifyContainerAbsent">;
      readonly store: Pick<
        ContainerStore.ContainerStore["Service"],
        "markWorktreeRemoved" | "resetWorktreeBinding"
      >;
      readonly spawner?: ChildProcessSpawner.ChildProcessSpawner["Service"] | undefined;
    },
  ): Effect.fn.Return<
    void,
    ContainerEngineUnavailable | ContainerConfinementError | ContainerOperationError
  > {
    const resolvedWorktree = NodePath.resolve(input.worktreePath);
    if (
      input.projectRootPath !== null &&
      samePath(resolvedWorktree, NodePath.resolve(input.projectRootPath))
    ) {
      return yield* new ContainerConfinementError({
        code: "local_workspace_unsupported",
        reason: `Refusing to remove project root path ${resolvedWorktree} as a confined worktree.`,
      });
    }

    if (input.containerId !== null) {
      const absent = yield* deps.runtime.verifyContainerAbsent(input.containerId, input.engineId);
      if (!absent) {
        return yield* new ContainerConfinementError({
          code: "container_still_present",
          reason: `Container ${input.containerId} is still present on Docker engine; refusing to remove confined worktree ${resolvedWorktree}.`,
        });
      }
    }

    yield* Effect.tryPromise({
      try: () => NodeFSP.rm(resolvedWorktree, { recursive: true, force: true }),
      catch: (cause) =>
        new ContainerOperationError({
          operation: "removeConfinedWorktree",
          detail: `Failed to remove confined worktree directory ${resolvedWorktree}: ${cause instanceof Error ? cause.message : String(cause)}`,
        }),
    });

    if (yield* pathExists(resolvedWorktree)) {
      return yield* new ContainerOperationError({
        operation: "removeConfinedWorktree",
        detail: `Confined worktree directory ${resolvedWorktree} still exists after removal; keeping guard armed.`,
      });
    }

    // Best-effort host-root prune with hooks & fsmonitor disabled; never spawns inside worktreePath.
    if (deps.spawner !== undefined && input.projectRootPath !== null) {
      const cmd = ChildProcess.make(
        "git",
        ["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", "worktree", "prune"],
        {
          cwd: input.projectRootPath,
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
          extendEnv: true,
          env: { GIT_CONFIG_NOSYSTEM: "1", GIT_TERMINAL_PROMPT: "0" },
        },
      );
      yield* deps.spawner.exitCode(cmd).pipe(Effect.ignore);
    }

    const now = DateTime.formatIso(yield* DateTime.now);
    if (input.mode === "delete") {
      yield* deps.store.markWorktreeRemoved(input.threadId, now);
    } else {
      yield* deps.store.resetWorktreeBinding(input.threadId, now);
    }
  },
);

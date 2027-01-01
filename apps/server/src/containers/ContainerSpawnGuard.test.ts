// oxlint-disable effecttsgo/node-builtin-import -- creates real temp dirs and symlinks to verify realpath confinement checks.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import {
  clearAllConfinedWorktreeRoots,
  setConfinedWorktreeRoots,
} from "./confinedWorktreeRegistry.ts";
import * as ContainerSpawnGuard from "./ContainerSpawnGuard.ts";

it.live(
  "refuses host spawns targeting confined worktrees via cwd, symlink, --flag=path, relative paths, git env, or command path",
  () =>
    Effect.gen(function* () {
      const rootDir = yield* Effect.acquireRelease(
        Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-guard-"))),
        (dir) =>
          Effect.sync(() => {
            clearAllConfinedWorktreeRoots();
            NodeFS.rmSync(dir, { recursive: true, force: true });
          }),
      );
      const worktree = NodePath.join(rootDir, "confined-wt");
      const safeDir = NodePath.join(rootDir, "host-safe");
      const symlinkToWorktree = NodePath.join(rootDir, "escape-link");
      NodeFS.mkdirSync(NodePath.join(worktree, "node_modules", ".bin"), { recursive: true });
      NodeFS.mkdirSync(safeDir, { recursive: true });
      NodeFS.symlinkSync(worktree, symlinkToWorktree);

      const realWorktree = NodeFS.realpathSync(worktree);
      setConfinedWorktreeRoots("thread-confined-1", [worktree, realWorktree]);

      expect(ContainerSpawnGuard.isInsideConfinedWorktree(worktree)).toBe(true);
      expect(ContainerSpawnGuard.isInsideConfinedWorktree(symlinkToWorktree)).toBe(true);
      expect(ContainerSpawnGuard.isInsideConfinedWorktree(safeDir)).toBe(false);

      const guard = yield* ContainerSpawnGuard.ContainerSpawnGuard;

      const blockedSpecs: ReadonlyArray<ContainerSpawnGuard.HostSpawnInspection> = [
        { command: "npx", args: ["mcp-server"], cwd: worktree },
        { command: "npx", args: ["mcp-server"], cwd: NodePath.join(worktree, "node_modules") },
        { command: "sh", args: ["-c", "id"], cwd: symlinkToWorktree },
        { command: "git", args: ["-C", worktree, "status"], cwd: safeDir },
        { command: "node", args: [`--config=${NodePath.join(worktree, "x.js")}`], cwd: safeDir },
        { command: "node", args: ["../confined-wt/evil.js"], cwd: safeDir },
        { command: "node", args: ["./confined-wt/evil.js"], cwd: rootDir },
        {
          command: "git",
          args: ["status"],
          cwd: safeDir,
          env: { GIT_DIR: NodePath.join(worktree, ".git") },
        },
        {
          command: "git",
          args: ["status"],
          cwd: safeDir,
          env: { GIT_WORK_TREE: symlinkToWorktree },
        },
        {
          command: "git",
          args: ["status"],
          cwd: safeDir,
          env: { GIT_INDEX_FILE: NodePath.join(worktree, "index") },
        },
        { command: NodePath.join(worktree, "node_modules", ".bin", "foo"), args: [], cwd: safeDir },
      ];

      for (const spec of blockedSpecs) {
        const exit = yield* Effect.exit(guard.assertHostSpawnAllowed(spec));
        expect(Exit.isFailure(exit)).toBe(true);
        expect(() => ContainerSpawnGuard.assertHostSpawnAllowedSync(spec)).toThrow();
      }

      // Unrelated host directory stays allowed.
      const safeExit = yield* Effect.exit(
        guard.assertHostSpawnAllowed({ command: "git", args: ["status"], cwd: safeDir }),
      );
      expect(Exit.isSuccess(safeExit)).toBe(true);
      expect(() =>
        ContainerSpawnGuard.assertHostSpawnAllowedSync({
          command: "git",
          args: ["status"],
          cwd: safeDir,
        }),
      ).not.toThrow();

      // Removing the thread's roots restores normal access.
      setConfinedWorktreeRoots("thread-confined-1", []);
      expect(ContainerSpawnGuard.isInsideConfinedWorktree(worktree)).toBe(false);
      const afterUntrack = yield* Effect.exit(
        guard.assertHostSpawnAllowed({ command: "git", args: ["status"], cwd: worktree }),
      );
      expect(Exit.isSuccess(afterUntrack)).toBe(true);
    }).pipe(Effect.scoped, Effect.provide(ContainerSpawnGuard.layerGlobal)),
);

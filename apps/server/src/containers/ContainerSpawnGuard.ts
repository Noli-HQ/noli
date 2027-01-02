// oxlint-disable effecttsgo/node-builtin-import -- realpath resolution walks host paths asynchronously to defeat symlink escapes.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import * as HostProcess from "@noli/shared/HostProcess";

import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as Redacted from "effect/Redacted";
import type * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerStore from "./ContainerStore.ts";
import { currentConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";

export interface HostSpawnInspection {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd?: string | undefined;
  readonly env?: Readonly<Record<string, string | undefined>> | undefined;
}

const isCaseInsensitivePlatform = (platform: NodeJS.Platform): boolean =>
  platform === "darwin" || platform === "win32";

const normalizeForCompare = (value: string, caseInsensitive: boolean): string => {
  const resolved = NodePath.resolve(value);
  return caseInsensitive ? resolved.toLowerCase() : resolved;
};

const isWithinRoot = (candidate: string, root: string, caseInsensitive: boolean): boolean => {
  const normCandidate = normalizeForCompare(candidate, caseInsensitive);
  const normRoot = normalizeForCompare(root, caseInsensitive);
  if (normCandidate === normRoot) return true;
  const prefix = normRoot.endsWith(NodePath.sep) ? normRoot : `${normRoot}${NodePath.sep}`;
  return normCandidate.startsWith(prefix);
};

const MAX_SYMLINK_HOPS = 40;

/**
 * Resolves the nearest existing ancestor via `realpath` (following dangling symlinks via
 * `lstat`/`readlink` up to 40 hops) so symlinks targeting a confined worktree are always caught.
 */
async function resolveNearestRealpath(targetPath: string, depth = 0): Promise<string> {
  const resolved = NodePath.resolve(targetPath);
  if (depth >= MAX_SYMLINK_HOPS) return resolved;
  const tail: Array<string> = [];
  let cursor = resolved;
  while (true) {
    try {
      const real = await NodeFSP.realpath(cursor);
      return tail.length === 0 ? real : NodePath.join(real, ...tail.reverse());
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | null)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") {
        try {
          const lst = await NodeFSP.lstat(cursor);
          if (lst.isSymbolicLink()) {
            const linkTarget = await NodeFSP.readlink(cursor);
            const expanded = NodePath.resolve(NodePath.dirname(cursor), linkTarget);
            const next = tail.length === 0 ? expanded : NodePath.join(expanded, ...tail.reverse());
            return resolveNearestRealpath(next, depth + 1);
          }
        } catch {
          // Cursor itself does not exist; step up to parent.
        }
      }
      const parent = NodePath.dirname(cursor);
      if (parent === cursor) return resolved;
      tail.push(NodePath.basename(cursor));
      cursor = parent;
    }
  }
}

const looksPathShaped = (value: string): boolean =>
  value.includes("/") || value.includes("\\") || value === ".." || value.startsWith(".");

const extractCandidatePaths = (spec: HostSpawnInspection): ReadonlyArray<string> => {
  const candidates: Array<string> = [];
  const baseDir = spec.cwd !== undefined ? NodePath.resolve(spec.cwd) : process.cwd();
  const pushPath = (raw: string | undefined) => {
    if (raw === undefined || raw.length === 0) return;
    if (NodePath.isAbsolute(raw)) {
      candidates.push(raw);
    } else {
      candidates.push(NodePath.resolve(baseDir, raw));
    }
  };

  if (spec.cwd !== undefined) candidates.push(baseDir);

  if (spec.env !== undefined) {
    for (const key of [
      "GIT_DIR",
      "GIT_WORK_TREE",
      "GIT_COMMON_DIR",
      "GIT_INDEX_FILE",
      "GIT_OBJECT_DIRECTORY",
      "GIT_CONFIG_GLOBAL",
    ] as const) {
      pushPath(spec.env[key]);
    }
    const alternates = spec.env.GIT_ALTERNATE_OBJECT_DIRECTORIES;
    if (alternates !== undefined && alternates.length > 0) {
      for (const part of alternates.split(NodePath.delimiter)) {
        pushPath(part);
      }
    }
  }

  // Executable path targeting a confined worktree (absolute or relative).
  if (looksPathShaped(spec.command)) {
    pushPath(spec.command);
  }

  // Inspect git flags (`-C`, `--git-dir`, `--work-tree`), `--flag=path`, and path-shaped arguments.
  for (let i = 0; i < spec.args.length; i++) {
    const arg = spec.args[i]!;
    if (arg === "-C" || arg === "--git-dir" || arg === "--work-tree") {
      pushPath(spec.args[i + 1]);
      i++;
      continue;
    }
    if (arg.startsWith("-C") && arg.length > 2) {
      pushPath(arg.slice(2));
      continue;
    }
    const eqIndex = arg.indexOf("=");
    if (arg.startsWith("-") && eqIndex > 0) {
      const value = arg.slice(eqIndex + 1);
      if (looksPathShaped(value)) pushPath(value);
      continue;
    }
    if (NodePath.isAbsolute(arg) || looksPathShaped(arg)) {
      pushPath(arg);
    }
  }

  return candidates;
};

const deniedError = (command: string, matchedPath: string) =>
  PlatformError.systemError({
    _tag: "PermissionDenied",
    module: "ChildProcess",
    method: "spawn",
    pathOrDescriptor: matchedPath,
    syscall: `spawn ${command}`,
    cause: new Error(
      `Host subprocess "${command}" refused: "${matchedPath}" is inside a confined container worktree.`,
    ),
  });

export class ContainerSpawnGuard extends Context.Service<
  ContainerSpawnGuard,
  {
    readonly assertHostSpawnAllowed: (
      spec: HostSpawnInspection,
    ) => Effect.Effect<void, PlatformError.PlatformError>;
    readonly isInsideConfinedWorktree: (targetPath: string) => Effect.Effect<boolean>;
  }
>()("noli/containers/ContainerSpawnGuard") {}

function resolveNearestRealpathSync(targetPath: string): string {
  const resolved = NodePath.resolve(targetPath);
  const tail: Array<string> = [];
  let cursor = resolved;
  while (true) {
    try {
      const real = NodeFS.realpathSync(cursor);
      return tail.length === 0 ? real : NodePath.join(real, ...tail.reverse());
    } catch {
      const parent = NodePath.dirname(cursor);
      if (parent === cursor) return resolved;
      tail.push(NodePath.basename(cursor));
      cursor = parent;
    }
  }
}

/**
 * Asynchronous O(1)-when-empty check for host directory/browse loops so checking confined
 * container worktrees never performs blocking `realpathSync` I/O on the event loop (Noli Rule #4).
 */
export async function isInsideConfinedWorktreeAsync(targetPath: string): Promise<boolean> {
  const roots = currentConfinedWorktreeRoots();
  if (roots.size === 0) return false;
  const caseInsensitive = isCaseInsensitivePlatform(HostProcess.Platform.defaultValue());
  for (const root of roots) {
    if (isWithinRoot(targetPath, root, caseInsensitive)) return true;
  }
  const real = await resolveNearestRealpath(targetPath);
  for (const root of roots) {
    if (isWithinRoot(real, root, caseInsensitive)) return true;
  }
  return false;
}

/**
 * Synchronous O(1)-when-empty check for host file/worker entry points to refuse accessing a
 * confined container worktree in M1. Resolves nearest existing realpath so symlinks are caught.
 */
export function isInsideConfinedWorktree(targetPath: string): boolean {
  const roots = currentConfinedWorktreeRoots();
  if (roots.size === 0) return false;
  const caseInsensitive = isCaseInsensitivePlatform(HostProcess.Platform.defaultValue());
  for (const root of roots) {
    if (isWithinRoot(targetPath, root, caseInsensitive)) return true;
  }
  const real = resolveNearestRealpathSync(targetPath);
  for (const root of roots) {
    if (isWithinRoot(real, root, caseInsensitive)) return true;
  }
  return false;
}

/**
 * Synchronous guard for host spawn entry points outside Effect's ChildProcessSpawner
 * (e.g. `SpawnWorker.spawnPiped`). Zero I/O when no confined container worktrees are active.
 */
export function assertHostSpawnAllowedSync(spec: HostSpawnInspection): void {
  const roots = currentConfinedWorktreeRoots();
  if (roots.size === 0) return;
  const caseInsensitive = isCaseInsensitivePlatform(HostProcess.Platform.defaultValue());
  const candidates = extractCandidatePaths(spec);
  for (const candidate of candidates) {
    for (const root of roots) {
      if (isWithinRoot(candidate, root, caseInsensitive)) {
        throw new Error(
          `Host subprocess "${spec.command}" refused: "${candidate}" is inside a confined container worktree.`,
        );
      }
    }
    const real = resolveNearestRealpathSync(candidate);
    for (const root of roots) {
      if (isWithinRoot(real, root, caseInsensitive)) {
        throw new Error(
          `Host subprocess "${spec.command}" refused: "${real}" is inside a confined container worktree.`,
        );
      }
    }
  }
}

const makeWithRoots = (getRoots: () => ReadonlySet<string>, caseInsensitive: boolean) => {
  const findMatchedWorktree = Effect.fnUntraced(function* (candidate: string) {
    const roots = getRoots();
    if (roots.size === 0) return null;
    for (const root of roots) {
      if (isWithinRoot(candidate, root, caseInsensitive)) return candidate;
    }
    const real = yield* Effect.promise(() => resolveNearestRealpath(candidate));
    for (const root of roots) {
      if (isWithinRoot(real, root, caseInsensitive)) return real;
    }
    return null;
  });

  const isInsideConfinedWorktree = Effect.fn("ContainerSpawnGuard.isInsideConfinedWorktree")(
    function* (targetPath: string) {
      return (yield* findMatchedWorktree(targetPath)) !== null;
    },
  );

  const assertHostSpawnAllowed = Effect.fn("ContainerSpawnGuard.assertHostSpawnAllowed")(function* (
    spec: HostSpawnInspection,
  ) {
    if (getRoots().size === 0) return;
    const candidates = extractCandidatePaths(spec);
    for (const candidate of candidates) {
      const matched = yield* findMatchedWorktree(candidate);
      if (matched !== null) {
        return yield* deniedError(spec.command, matched);
      }
    }
  });

  return ContainerSpawnGuard.of({
    assertHostSpawnAllowed,
    isInsideConfinedWorktree,
  });
};

const make = Effect.gen(function* () {
  const store = yield* ContainerStore.ContainerStore;
  const platform = yield* HostProcess.Platform;
  return makeWithRoots(() => store.confinedWorktreeRoots(), isCaseInsensitivePlatform(platform));
});

export const layer = Layer.effect(ContainerSpawnGuard, make);

/** Reads the process-wide registry updated by ContainerStore, with zero SQLite dependency. */
export const layerGlobal = Layer.effect(
  ContainerSpawnGuard,
  Effect.map(HostProcess.Platform, (platform) =>
    makeWithRoots(currentConfinedWorktreeRoots, isCaseInsensitivePlatform(platform)),
  ),
);

export const layerNoop = Layer.succeed(
  ContainerSpawnGuard,
  ContainerSpawnGuard.of({
    assertHostSpawnAllowed: Effect.fn("ContainerSpawnGuard.assertHostSpawnAllowed")(
      () => Effect.void,
    ),
    isInsideConfinedWorktree: Effect.fn("ContainerSpawnGuard.isInsideConfinedWorktree")(() =>
      Effect.succeed(false),
    ),
  }),
);

const unwrapString = (value: string | Redacted.Redacted<string>): string =>
  Redacted.isRedacted(value) ? Redacted.value(value) : value;

const unwrapEnv = (
  env: ChildProcess.CommandOptions["env"],
): Readonly<Record<string, string | undefined>> | undefined => {
  if (env === undefined) return undefined;
  const out: Record<string, string | undefined> = {};
  for (const [key, value] of Object.entries(env)) {
    out[key] = value === undefined ? undefined : unwrapString(value);
  }
  return out;
};

const inspectCommand = (
  guard: ContainerSpawnGuard["Service"],
  command: ChildProcess.Command,
): Effect.Effect<void, PlatformError.PlatformError> =>
  command._tag === "StandardCommand"
    ? guard.assertHostSpawnAllowed({
        command: command.command,
        args: command.args.map(unwrapString),
        cwd: command.options.cwd,
        env: unwrapEnv(command.options.env),
      })
    : inspectCommand(guard, command.left).pipe(
        Effect.andThen(inspectCommand(guard, command.right)),
      );

/**
 * Wraps the server's shared `ChildProcessSpawner` so no host subprocess (including stdio MCP
 * servers, project scripts, or Git helpers) can execute against a confined container worktree.
 */
export const guardChildProcessSpawnerLayer = Layer.effect(
  ChildProcessSpawner.ChildProcessSpawner,
  Effect.gen(function* () {
    const inner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const guard = yield* ContainerSpawnGuard;
    return ChildProcessSpawner.make(
      Effect.fn("ContainerSpawnGuard.spawn")(function* (command) {
        yield* inspectCommand(guard, command);
        return yield* inner.spawn(command);
      }),
    );
  }),
);

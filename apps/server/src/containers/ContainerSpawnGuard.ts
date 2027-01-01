// oxlint-disable effecttsgo/node-builtin-import -- realpath resolution walks host paths asynchronously to defeat symlink escapes.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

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

const isWithinRoot = (candidate: string, root: string): boolean => {
  const normCandidate = NodePath.resolve(candidate);
  const normRoot = NodePath.resolve(root);
  if (normCandidate === normRoot) return true;
  const prefix = normRoot.endsWith(NodePath.sep) ? normRoot : `${normRoot}${NodePath.sep}`;
  return normCandidate.startsWith(prefix);
};

/**
 * Resolves the nearest existing ancestor via `realpath` so symlinks targeting a confined worktree
 * (even when the leaf file does not exist yet) are caught before host execution.
 */
async function resolveNearestRealpath(targetPath: string): Promise<string> {
  const resolved = NodePath.resolve(targetPath);
  const tail: Array<string> = [];
  let cursor = resolved;
  while (true) {
    try {
      const real = await NodeFSP.realpath(cursor);
      return tail.length === 0 ? real : NodePath.join(real, ...tail.reverse());
    } catch {
      const parent = NodePath.dirname(cursor);
      if (parent === cursor) return resolved;
      tail.push(NodePath.basename(cursor));
      cursor = parent;
    }
  }
}

const extractCandidatePaths = (spec: HostSpawnInspection): ReadonlyArray<string> => {
  const candidates: Array<string> = [];
  const baseDir = spec.cwd !== undefined ? NodePath.resolve(spec.cwd) : undefined;
  const pushPath = (raw: string | undefined) => {
    if (raw === undefined || raw.length === 0) return;
    if (NodePath.isAbsolute(raw)) {
      candidates.push(raw);
    } else if (baseDir !== undefined) {
      candidates.push(NodePath.resolve(baseDir, raw));
    }
  };

  if (baseDir !== undefined) candidates.push(baseDir);

  if (spec.env !== undefined) {
    pushPath(spec.env.GIT_DIR);
    pushPath(spec.env.GIT_WORK_TREE);
    pushPath(spec.env.GIT_COMMON_DIR);
  }

  // Executable path targeting a confined worktree (e.g., `/worktree/node_modules/.bin/foo` or `./script.sh`).
  if (spec.command.includes("/") || spec.command.includes("\\")) {
    pushPath(spec.command);
  }

  // Inspect git flags (`git -C <dir>`, `--git-dir=<dir>`, `--work-tree=<dir>`) and path-shaped arguments.
  for (let i = 0; i < spec.args.length; i++) {
    const arg = spec.args[i]!;
    if (arg === "-C" || arg === "--git-dir" || arg === "--work-tree") {
      pushPath(spec.args[i + 1]);
      i++;
      continue;
    }
    if (arg.startsWith("--git-dir=")) {
      pushPath(arg.slice("--git-dir=".length));
      continue;
    }
    if (arg.startsWith("--work-tree=")) {
      pushPath(arg.slice("--work-tree=".length));
      continue;
    }
    if (arg.startsWith("-C") && arg.length > 2) {
      pushPath(arg.slice(2));
      continue;
    }
    if (NodePath.isAbsolute(arg)) {
      candidates.push(arg);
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
 * Synchronous guard for host spawn entry points outside Effect's ChildProcessSpawner
 * (e.g. `SpawnWorker.spawnPiped`). Zero I/O when no confined container worktrees are active.
 */
export function assertHostSpawnAllowedSync(spec: HostSpawnInspection): void {
  const roots = currentConfinedWorktreeRoots();
  if (roots.size === 0) return;
  const candidates = extractCandidatePaths(spec);
  for (const candidate of candidates) {
    for (const root of roots) {
      if (isWithinRoot(candidate, root)) {
        throw new Error(
          `Host subprocess "${spec.command}" refused: "${candidate}" is inside a confined container worktree.`,
        );
      }
    }
    const real = resolveNearestRealpathSync(candidate);
    for (const root of roots) {
      if (isWithinRoot(real, root)) {
        throw new Error(
          `Host subprocess "${spec.command}" refused: "${real}" is inside a confined container worktree.`,
        );
      }
    }
  }
}

const makeWithRoots = (getRoots: () => ReadonlySet<string>) => {
  const findMatchedWorktree = Effect.fnUntraced(function* (candidate: string) {
    const roots = getRoots();
    if (roots.size === 0) return null;
    for (const root of roots) {
      if (isWithinRoot(candidate, root)) return candidate;
    }
    const real = yield* Effect.promise(() => resolveNearestRealpath(candidate));
    for (const root of roots) {
      if (isWithinRoot(real, root)) return real;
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
  return makeWithRoots(() => store.confinedWorktreeRoots());
});

export const layer = Layer.effect(ContainerSpawnGuard, make);

/** Reads the process-wide registry updated by ContainerStore, with zero SQLite dependency. */
export const layerGlobal = Layer.sync(ContainerSpawnGuard, () =>
  makeWithRoots(currentConfinedWorktreeRoots),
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

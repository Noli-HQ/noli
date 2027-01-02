import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as PlatformError from "effect/PlatformError";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";

import {
  matchConfinedOverlapAsync,
  matchConfinedPathAsync,
  matchConfinedPathSync,
} from "./ConfinedWorkspaces.ts";
import {
  currentConfinedWorktreeRoots,
  isContainerWorkspaceRef,
} from "./confinedWorktreeRegistry.ts";

const makeDeniedError = (method: string, targetPath: string): PlatformError.PlatformError =>
  PlatformError.systemError({
    _tag: "PermissionDenied",
    module: "FileSystem",
    method,
    pathOrDescriptor: targetPath,
    syscall: method,
    cause: new Error(
      `Host filesystem ${method} refused: "${targetPath}" is inside a confined container worktree.`,
    ),
  });

/**
 * Async O(1)-when-empty host file backstop check for direct `node:fs` / `node:fs/promises` callers.
 */
export const assertHostPathAllowed = (
  method: string,
  targetPath: string,
): Effect.Effect<void, PlatformError.PlatformError> => {
  if (isContainerWorkspaceRef(targetPath)) {
    return Effect.fail(makeDeniedError(method, targetPath));
  }
  if (currentConfinedWorktreeRoots().size === 0) return Effect.void;
  return Effect.promise(() => matchConfinedPathAsync(targetPath)).pipe(
    Effect.flatMap((matched) =>
      matched === null ? Effect.void : Effect.fail(makeDeniedError(method, targetPath)),
    ),
  );
};

/** Refuses paths inside OR containing (ancestor of) a confined worktree (rename/copy/watch/recursive remove). */
export const assertHostPathNoOverlap = (
  method: string,
  targetPath: string,
): Effect.Effect<void, PlatformError.PlatformError> => {
  if (isContainerWorkspaceRef(targetPath)) {
    return Effect.fail(makeDeniedError(method, targetPath));
  }
  if (currentConfinedWorktreeRoots().size === 0) return Effect.void;
  return Effect.promise(() => matchConfinedOverlapAsync(targetPath)).pipe(
    Effect.flatMap((matched) =>
      matched === null ? Effect.void : Effect.fail(makeDeniedError(method, targetPath)),
    ),
  );
};

/** Synchronous host file backstop check for sync `node:fs` entry points (zero I/O when empty). */
export const assertHostPathAllowedSync = (method: string, targetPath: string): void => {
  if (isContainerWorkspaceRef(targetPath)) {
    throw new Error(
      `Host filesystem ${method} refused: "${targetPath}" is a confined container workspace reference.`,
    );
  }
  if (currentConfinedWorktreeRoots().size === 0) return;
  const matched = matchConfinedPathSync(targetPath);
  if (matched !== null) {
    throw new Error(
      `Host filesystem ${method} refused: "${targetPath}" is inside a confined container worktree.`,
    );
  }
};

/**
 * Wraps Effect's `FileSystem` service as a defense-in-depth backstop (Server v2 §8.2):
 * refuses any host filesystem read, write, stat, watch, link, or rename touching a confined
 * container worktree, with zero overhead when no confined worktrees exist.
 */
export function wrapConfinedFileSystem(inner: FileSystem.FileSystem): FileSystem.FileSystem {
  const guardOne = <A, E, R>(
    method: string,
    targetPath: string,
    eff: () => Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | PlatformError.PlatformError, R> =>
    assertHostPathAllowed(method, targetPath).pipe(Effect.andThen(Effect.suspend(eff)));

  const guardTwo = <A, E, R>(
    method: string,
    firstPath: string,
    secondPath: string,
    eff: () => Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | PlatformError.PlatformError, R> =>
    assertHostPathAllowed(method, firstPath).pipe(
      Effect.andThen(assertHostPathAllowed(method, secondPath)),
      Effect.andThen(Effect.suspend(eff)),
    );

  const guardTwoOverlap = <A, E, R>(
    method: string,
    firstPath: string,
    secondPath: string,
    eff: () => Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | PlatformError.PlatformError, R> =>
    assertHostPathNoOverlap(method, firstPath).pipe(
      Effect.andThen(assertHostPathNoOverlap(method, secondPath)),
      Effect.andThen(Effect.suspend(eff)),
    );

  return FileSystem.FileSystem.of({
    ...inner,
    access: Effect.fn("FileSystem.FileSystem.access")((path, options) =>
      guardOne("access", path, () => inner.access(path, options)),
    ),
    chmod: Effect.fn("FileSystem.FileSystem.chmod")((path, mode) =>
      guardOne("chmod", path, () => inner.chmod(path, mode)),
    ),
    chown: Effect.fn("FileSystem.FileSystem.chown")((path, uid, gid) =>
      guardOne("chown", path, () => inner.chown(path, uid, gid)),
    ),
    copy: Effect.fn("FileSystem.FileSystem.copy")((fromPath, toPath, options) =>
      guardTwoOverlap("copy", fromPath, toPath, () => inner.copy(fromPath, toPath, options)),
    ),
    copyFile: Effect.fn("FileSystem.FileSystem.copyFile")((fromPath, toPath) =>
      guardTwo("copyFile", fromPath, toPath, () => inner.copyFile(fromPath, toPath)),
    ),
    exists: Effect.fn("FileSystem.FileSystem.exists")((path) =>
      guardOne("exists", path, () => inner.exists(path)),
    ),
    link: Effect.fn("FileSystem.FileSystem.link")((fromPath, toPath) =>
      guardTwo("link", fromPath, toPath, () => inner.link(fromPath, toPath)),
    ),
    makeDirectory: Effect.fn("FileSystem.FileSystem.makeDirectory")((path, options) =>
      guardOne("makeDirectory", path, () => inner.makeDirectory(path, options)),
    ),
    makeTempDirectory: Effect.fn("FileSystem.FileSystem.makeTempDirectory")((options) =>
      options?.directory !== undefined
        ? guardOne("makeTempDirectory", options.directory, () => inner.makeTempDirectory(options))
        : inner.makeTempDirectory(options),
    ),
    makeTempDirectoryScoped: Effect.fn("FileSystem.FileSystem.makeTempDirectoryScoped")((options) =>
      options?.directory !== undefined
        ? guardOne("makeTempDirectoryScoped", options.directory, () =>
            inner.makeTempDirectoryScoped(options),
          )
        : inner.makeTempDirectoryScoped(options),
    ),
    makeTempFile: Effect.fn("FileSystem.FileSystem.makeTempFile")((options) =>
      options?.directory !== undefined
        ? guardOne("makeTempFile", options.directory, () => inner.makeTempFile(options))
        : inner.makeTempFile(options),
    ),
    makeTempFileScoped: Effect.fn("FileSystem.FileSystem.makeTempFileScoped")((options) =>
      options?.directory !== undefined
        ? guardOne("makeTempFileScoped", options.directory, () => inner.makeTempFileScoped(options))
        : inner.makeTempFileScoped(options),
    ),
    open: Effect.fn("FileSystem.FileSystem.open")((path, options) =>
      guardOne("open", path, () => inner.open(path, options)),
    ),
    readDirectory: Effect.fn("FileSystem.FileSystem.readDirectory")((path, options) =>
      guardOne("readDirectory", path, () => inner.readDirectory(path, options)),
    ),
    readDirectoryEntries: Effect.fn("FileSystem.FileSystem.readDirectoryEntries")((path) =>
      guardOne("readDirectoryEntries", path, () => inner.readDirectoryEntries(path)),
    ),
    readFile: Effect.fn("FileSystem.FileSystem.readFile")((path) =>
      guardOne("readFile", path, () => inner.readFile(path)),
    ),
    readFileString: Effect.fn("FileSystem.FileSystem.readFileString")((path, encoding) =>
      guardOne("readFileString", path, () => inner.readFileString(path, encoding)),
    ),
    readLink: Effect.fn("FileSystem.FileSystem.readLink")((path) =>
      guardOne("readLink", path, () => inner.readLink(path)),
    ),
    realPath: Effect.fn("FileSystem.FileSystem.realPath")((path) =>
      guardOne("realPath", path, () => inner.realPath(path)),
    ),
    remove: Effect.fn("FileSystem.FileSystem.remove")((path, options) =>
      options?.recursive === true
        ? assertHostPathNoOverlap("remove", path).pipe(
            Effect.andThen(Effect.suspend(() => inner.remove(path, options))),
          )
        : guardOne("remove", path, () => inner.remove(path, options)),
    ),
    rename: Effect.fn("FileSystem.FileSystem.rename")((oldPath, newPath) =>
      guardTwoOverlap("rename", oldPath, newPath, () => inner.rename(oldPath, newPath)),
    ),
    sink: (path, options) =>
      Sink.unwrap(assertHostPathAllowed("sink", path).pipe(Effect.as(inner.sink(path, options)))),
    stat: Effect.fn("FileSystem.FileSystem.stat")((path) =>
      guardOne("stat", path, () => inner.stat(path)),
    ),
    lstat: Effect.fn("FileSystem.FileSystem.lstat")((path) =>
      guardOne("lstat", path, () => inner.lstat(path)),
    ),
    stream: (path, options) =>
      Stream.unwrap(
        assertHostPathAllowed("stream", path).pipe(Effect.as(inner.stream(path, options))),
      ),
    symlink: Effect.fn("FileSystem.FileSystem.symlink")((fromPath, toPath) =>
      guardTwo("symlink", fromPath, toPath, () => inner.symlink(fromPath, toPath)),
    ),
    truncate: Effect.fn("FileSystem.FileSystem.truncate")((path, length) =>
      guardOne("truncate", path, () => inner.truncate(path, length)),
    ),
    utimes: Effect.fn("FileSystem.FileSystem.utimes")((path, atime, mtime) =>
      guardOne("utimes", path, () => inner.utimes(path, atime, mtime)),
    ),
    watch: (path, options) =>
      Stream.unwrap(
        assertHostPathNoOverlap("watch", path).pipe(Effect.as(inner.watch(path, options))),
      ),
    writeFile: Effect.fn("FileSystem.FileSystem.writeFile")((path, data, options) =>
      guardOne("writeFile", path, () => inner.writeFile(path, data, options)),
    ),
    writeFileString: Effect.fn("FileSystem.FileSystem.writeFileString")((path, data, options) =>
      guardOne("writeFileString", path, () => inner.writeFileString(path, data, options)),
    ),
  });
}

export const guardFileSystemLayer = Layer.effect(
  FileSystem.FileSystem,
  Effect.map(FileSystem.FileSystem, wrapConfinedFileSystem),
);

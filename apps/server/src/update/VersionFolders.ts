/**
 * `~/.local/lib/noli`, where a headless install lives: one folder per version, and `current`, which
 * names the one that runs. `current` is a link; on Windows it is a file holding the name, because a
 * link needs extra rights there and a junction cannot be replaced in one step.
 */
import * as NodeOS from "node:os";

import { isWindowsRenameLock, writeFileStringAtomically } from "@noli/shared/atomicWrite";
import * as HostProcess from "@noli/shared/HostProcess";
import type { InstallIdentity } from "@noli/shared/installIdentity";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";

import { serverInstallIdentity } from "../installIdentity.ts";
import * as ProcessRunner from "../processRunner.ts";
import { isProcessAlive } from "../serverRuntimeState.ts";

const LOCK_FILE = "update.lock";
/** A folder name `install.sh` accepts as a version. */
const VERSION_NAME = /^[0-9A-Za-z+-][0-9A-Za-z.+-]*$/;
/** A version folder on its way in or out, named after its version and the process that moved it. */
const LEFTOVER = /^\.(?:install|replaced|removed)-\d+\.\d+\.\d+(?:[+-][0-9A-Za-z.+-]+)?\.\d+$/;

/** `~/.local/lib/noli/update.lock`: the `noli update` that runs now, from download to health check. */
const UpdateLock = Schema.Struct({ pid: Schema.Int, to: Schema.String });
const decodeLock = Schema.decodeUnknownOption(Schema.fromJsonString(UpdateLock));
const encodeLock = Schema.encodeSync(Schema.fromJsonString(UpdateLock));

export class HeadlessUpdateFileError extends Schema.TaggedError<HeadlessUpdateFileError>()(
  "HeadlessUpdateFileError",
  { operation: Schema.String, path: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `Could not ${this.operation} ${this.path}.`;
  }
}

export class HeadlessUpdateOccupiedError extends Schema.TaggedError<HeadlessUpdateOccupiedError>()(
  "HeadlessUpdateOccupiedError",
  { path: Schema.String },
) {
  override get message(): string {
    return `${this.path} exists and is not a Noli version folder. Move it away, then try again.`;
  }
}

export class HeadlessUpdateBusyError extends Schema.TaggedError<HeadlessUpdateBusyError>()(
  "HeadlessUpdateBusyError",
  { pid: Schema.NullOr(Schema.Int) },
) {
  override get message(): string {
    return `An update is already running${this.pid === null ? "" : ` (noli update, process ${this.pid})`}. Wait for it to finish.`;
  }
}

export class HeadlessUpdateVersionError extends Schema.TaggedError<HeadlessUpdateVersionError>()(
  "HeadlessUpdateVersionError",
  {
    expected: Schema.String,
    reported: Schema.NullOr(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.reported === null
      ? `The downloaded Noli ${this.expected} did not run on this machine. Nothing was changed.`
      : `The downloaded Noli reports "${this.reported}", not "noli v${this.expected}". Nothing was changed.`;
  }
}

export type VersionFoldersError =
  | HeadlessUpdateFileError
  | HeadlessUpdateOccupiedError
  | HeadlessUpdateBusyError
  | HeadlessUpdateVersionError;

export const fileError = (operation: string, filePath: string) => (cause: unknown) =>
  new HeadlessUpdateFileError({ operation, path: filePath, cause });

/** Runs a build before anything points at it. */
export const checkVersion = Effect.fn("VersionFolders.checkVersion")(function* (
  executable: string,
  version: string,
) {
  const runner = yield* ProcessRunner.ProcessRunner;
  const result = yield* runner
    .run({
      command: executable,
      args: ["--version"],
      env: { NO_COLOR: "1" },
      // Windows scans a large program it has not seen before it runs.
      timeout: Duration.seconds(60),
    })
    .pipe(
      Effect.mapError(
        (cause) => new HeadlessUpdateVersionError({ expected: version, reported: null, cause }),
      ),
    );
  const reported = result.stdout.trim();
  if (result.code !== 0 || reported !== `noli v${version}`) {
    return yield* new HeadlessUpdateVersionError({ expected: version, reported });
  }
});

export const makeVersionFoldersFor = Effect.fn("VersionFolders.make")(function* (
  identity: Pick<InstallIdentity, "headlessLibDirName"> = serverInstallIdentity,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const homeDir = yield* HostProcess.HomeDirectory;
  const windows = (yield* HostProcess.Platform) === "win32";
  // Windows counts whole seconds, so a record from right after the start could look older.
  const bootedAt = (yield* Clock.currentTimeMillis) - NodeOS.uptime() * 1000 - 5_000;

  /**
   * Whether the process that wrote a record still runs. Windows gives ids away again quickly, so
   * after a restart of the machine another program may have it.
   */
  const stillRuns = (pid: number, writtenAt: number) =>
    (!windows || writtenAt >= bootedAt) && isProcessAlive(pid);

  const libDir = path.join(homeDir, ".local", "lib", identity.headlessLibDirName);
  const currentPath = path.join(libDir, "current");
  const lockPath = path.join(libDir, LOCK_FILE);
  const program = windows ? "noli.exe" : "noli";
  const executable = (version: string) => path.join(libDir, version, program);

  /** Windows refuses to move a folder while a scanner still reads a file in it. */
  const rename = (from: string, to: string) =>
    windows
      ? fs.rename(from, to).pipe(
          Effect.retry({
            while: isWindowsRenameLock,
            times: 40,
            schedule: Schedule.spaced("250 millis"),
          }),
        )
      : fs.rename(from, to);

  /** The version whose folder holds `file`, or null when it is not an installed program. */
  const versionOf = Effect.fnUntraced(function* (file: string) {
    const realLib = yield* fs.realPath(libDir).pipe(Effect.option);
    if (Option.isNone(realLib)) return null;
    const real = yield* fs.realPath(file).pipe(Effect.orElseSucceed(() => file));
    const parts = path.relative(realLib.value, real).split(path.sep);
    const [version, name] = parts;
    const named = windows ? name?.toLowerCase() : name;
    return parts.length === 2 &&
      named === program &&
      version !== undefined &&
      VERSION_NAME.test(version)
      ? version
      : null;
  });

  const readCurrent = (
    windows
      ? fs.readFileString(currentPath).pipe(Effect.map((text) => text.trim()))
      : fs.readLink(currentPath)
  ).pipe(
    Effect.option,
    Effect.map(Option.filter((version) => VERSION_NAME.test(version))),
    Effect.map(Option.getOrNull),
  );

  /** rename(2) replaces the link or file in one step, so `current` never goes missing. */
  const switchTo = Effect.fn("VersionFolders.switchTo")(
    function* (version: string) {
      if (windows) {
        return yield* writeFileStringAtomically({
          filePath: currentPath,
          contents: `${version}\n`,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fs),
          Effect.provideService(Path.Path, path),
        );
      }
      const next = path.join(libDir, `.current.${process.pid}`);
      yield* fs.remove(next, { force: true });
      yield* fs.symlink(version, next);
      yield* fs.rename(next, currentPath);
    },
    Effect.mapError(fileError("switch", currentPath)),
  );

  /** A folder an installer or the updater wrote, never an unrelated one that sits here. */
  const isInstalled = Effect.fn("VersionFolders.isInstalled")(function* (name: string) {
    if (!VERSION_NAME.test(name)) return false;
    const dir = path.join(libDir, name);
    if (Option.isSome(yield* fs.readLink(dir).pipe(Effect.option))) return false;
    const info = yield* fs.stat(dir).pipe(Effect.option);
    if (Option.isNone(info) || info.value.type !== "Directory") return false;
    const has = (file: string) =>
      fs.exists(path.join(dir, file)).pipe(Effect.orElseSucceed(() => false));
    return (yield* has(program)) && (yield* has(windows ? "noli-mesh.exe" : "install.sh"));
  });

  const names = fs.readDirectory(libDir).pipe(Effect.orElseSucceed((): Array<string> => []));
  const installed = names.pipe(Effect.flatMap(Effect.filter(isInstalled)));

  /** Moves a checked folder to `<version>`, replacing one an earlier install left. */
  const place = Effect.fn("VersionFolders.place")(function* (unpacked: string, version: string) {
    const versionDir = path.join(libDir, version);
    const occupied = yield* fs
      .exists(versionDir)
      .pipe(Effect.mapError(fileError("inspect", versionDir)));
    const moveIn = rename(unpacked, versionDir).pipe(
      Effect.mapError(fileError("place", versionDir)),
    );
    if (!occupied) return yield* moveIn;
    if (!(yield* isInstalled(version))) {
      return yield* new HeadlessUpdateOccupiedError({ path: versionDir });
    }
    const aside = path.join(libDir, `.replaced-${version}.${process.pid}`);
    yield* rename(versionDir, aside).pipe(Effect.mapError(fileError("replace", versionDir)));
    yield* moveIn.pipe(Effect.tapError(() => rename(aside, versionDir).pipe(Effect.ignore)));
    yield* fs.remove(aside, { recursive: true }).pipe(Effect.ignore);
  });

  /**
   * Windows refuses to move a folder whose program runs. Moving it first keeps such a folder whole
   * for a later try, where deleting would stop halfway.
   */
  const removeVersion = Effect.fnUntraced(function* (name: string) {
    const dir = path.join(libDir, name);
    if (!windows) return yield* fs.remove(dir, { recursive: true });
    const aside = path.join(libDir, `.removed-${name}.${process.pid}`);
    yield* fs.rename(dir, aside);
    yield* fs.remove(aside, { recursive: true }).pipe(Effect.ignore);
  });

  /** Keeps `keep` and removes every other version folder; a failure only leaves disk used. */
  const prune = Effect.fn("VersionFolders.prune")(function* (keep: ReadonlyArray<string>) {
    if (windows) {
      for (const name of yield* names) {
        if (!LEFTOVER.test(name)) continue;
        yield* fs.remove(path.join(libDir, name), { recursive: true }).pipe(Effect.ignore);
      }
    }
    const removed: Array<string> = [];
    for (const name of yield* installed) {
      if (keep.includes(name)) continue;
      const gone = yield* removeVersion(name).pipe(
        Effect.as(true),
        Effect.orElseSucceed(() => false),
      );
      if (gone) removed.push(name);
    }
    return removed;
  });

  /** The update lock, when the process holding it still runs. */
  const lockHolder = Effect.gen(function* () {
    const lock = Option.flatMap(yield* fs.readFileString(lockPath).pipe(Effect.option), decodeLock);
    const written = (yield* fs.stat(lockPath).pipe(Effect.option)).pipe(
      Option.flatMap((info) => info.mtime),
    );
    return Option.filter(lock, ({ pid }) =>
      stillRuns(pid, Option.match(written, { onNone: () => bootedAt, onSome: Number })),
    );
  });

  const takeLock = Effect.fn("VersionFolders.takeLock")(function* (to: string) {
    const contents = `${encodeLock({ pid: process.pid, to })}\n`;
    // A lock whose process is gone was left by a crash, and is replaced once.
    for (const replaced of [false, true]) {
      const created = yield* fs
        .writeFileString(lockPath, contents, { flag: "wx", mode: 0o600 })
        .pipe(
          Effect.as(true),
          Effect.catchIf(
            (error) => error.reason._tag === "AlreadyExists",
            () => Effect.succeed(false),
          ),
          Effect.mapError(fileError("lock", lockPath)),
        );
      if (created) return;
      const holder = yield* lockHolder;
      if (Option.isSome(holder) || replaced) {
        return yield* new HeadlessUpdateBusyError({
          pid: Option.match(holder, { onNone: () => null, onSome: (lock) => lock.pid }),
        });
      }
      yield* fs
        .remove(lockPath, { force: true })
        .pipe(Effect.mapError(fileError("remove", lockPath)));
    }
  });

  /** Removes the lock only while it is still this process's own. */
  const releaseLock = fs.readFileString(lockPath).pipe(
    Effect.option,
    Effect.flatMap((text) =>
      Option.exists(Option.flatMap(text, decodeLock), (lock) => lock.pid === process.pid)
        ? fs.remove(lockPath, { force: true })
        : Effect.void,
    ),
    Effect.ignore,
  );

  /** One update, rollback or install at a time, held from the download through the health check. */
  const withLock = <A, E, R>(to: string, effect: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      takeLock(to),
      () => effect,
      () => releaseLock,
    );

  return {
    windows,
    libDir,
    currentPath,
    /** The program's name inside a version folder. */
    program,
    executable,
    versionOf,
    readCurrent,
    switchTo,
    isInstalled,
    installed,
    place,
    prune,
    stillRuns,
    lockHolder,
    withLock,
  };
});

export const makeVersionFolders = makeVersionFoldersFor();

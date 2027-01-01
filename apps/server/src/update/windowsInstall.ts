/**
 * `noli.exe install`, what `install.sh` does on Linux and macOS: copies this unpacked folder to
 * `~/.local/lib/noli/<version>`, switches `current`, writes the `noli` command and registers the
 * service. Not a PowerShell script, which Windows blocks by default.
 */
import { writeFileStringAtomically } from "@noli/shared/atomicWrite";
import { compareFolders } from "@noli/shared/folderContents";
import * as HostProcess from "@noli/shared/HostProcess";
import { type InstallIdentity, resolveInstallIdentity } from "@noli/shared/installIdentity";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import packageJson from "../../package.json" with { type: "json" };
import * as UserService from "../service/UserService.ts";
import {
  checkVersion,
  fileError,
  HeadlessUpdateOccupiedError,
  makeVersionFoldersFor,
} from "./VersionFolders.ts";

// `endlocal` runs after its line was expanded, so the variable does not reach Noli.
const renderWindowsCommand = (
  identity: Pick<InstallIdentity, "windowsInstallCommandMarker" | "headlessLibDirName">,
) =>
  [
    "@echo off",
    identity.windowsInstallCommandMarker,
    "setlocal DisableDelayedExpansion",
    'set "NOLI_CURRENT="',
    `set /p NOLI_CURRENT=<"%~dp0..\\lib\\${identity.headlessLibDirName}\\current"`,
    `endlocal & "%~dp0..\\lib\\${identity.headlessLibDirName}\\%NOLI_CURRENT%\\noli.exe" %*`,
    "",
  ].join("\r\n");

class HeadlessInstallPlatformError extends Schema.TaggedError<HeadlessInstallPlatformError>()(
  "HeadlessInstallPlatformError",
  {},
) {
  override get message(): string {
    return "This is for Windows. Run ./install.sh from the unpacked Noli folder instead.";
  }
}

class HeadlessInstallNotPackagedError extends Schema.TaggedError<HeadlessInstallNotPackagedError>()(
  "HeadlessInstallNotPackagedError",
  { executablePath: Schema.String },
) {
  override get message(): string {
    return `${this.executablePath} is not in an unpacked Noli folder. Unpack the Noli zip and run its noli.exe install.`;
  }
}

class HeadlessInstallRefusedError extends Schema.TaggedError<HeadlessInstallRefusedError>()(
  "HeadlessInstallRefusedError",
  { path: Schema.String },
) {
  override get message(): string {
    return `${this.path} was not written by Noli. Move it away, then run this again.`;
  }
}

export interface InstallResult {
  readonly version: string;
  readonly folder: string;
  readonly command: string;
  /** The task that runs it now, or null when the service step was skipped. */
  readonly task: string | null;
}

export const installThisFolder = Effect.fn("windowsInstall.installThisFolder")(function* (input: {
  readonly skipService: boolean;
  readonly version?: string;
  readonly identity?: InstallIdentity;
}) {
  const version = input.version ?? packageJson.version;
  const identity = input.identity ?? resolveInstallIdentity(version);
  const commandMarker = identity.windowsInstallCommandMarker;
  const expectedCommand = renderWindowsCommand(identity);
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const userService = yield* UserService.UserService;
  const homeDir = yield* HostProcess.HomeDirectory;
  const executablePath = yield* HostProcess.ExecutablePath;
  const folders = yield* makeVersionFoldersFor(identity);
  const { task } = userService;
  if (task === undefined) return yield* new HeadlessInstallPlatformError();

  const source = path.dirname(executablePath);
  const exists = (file: string) =>
    fs.exists(file).pipe(Effect.mapError(fileError("inspect", file)));
  if (!(yield* HostProcess.IsExecutable) || !(yield* exists(path.join(source, "noli-mesh.exe")))) {
    return yield* new HeadlessInstallNotPackagedError({ executablePath });
  }

  const command = path.join(homeDir, ".local", "bin", identity.windowsCliCommand);
  const written = yield* fs.readFileString(command).pipe(Effect.option);
  if (
    Option.match(written, {
      onNone: () => false,
      onSome: (text) => !text.includes(commandMarker),
    }) ||
    (Option.isNone(written) && (yield* exists(command)))
  ) {
    return yield* new HeadlessInstallRefusedError({ path: command });
  }
  // Writing through a link would change a file somewhere else.
  for (const place of [folders.libDir, folders.currentPath, command]) {
    if (Option.isSome(yield* fs.readLink(place).pipe(Effect.option))) {
      return yield* new HeadlessInstallRefusedError({ path: place });
    }
  }
  const previous = yield* folders.readCurrent;
  if (previous === null && (yield* exists(folders.currentPath))) {
    return yield* new HeadlessInstallRefusedError({ path: folders.currentPath });
  }
  yield* fs
    .makeDirectory(folders.libDir, { recursive: true })
    .pipe(Effect.mapError(fileError("prepare", folders.libDir)));

  const copyIn = Effect.gen(function* () {
    const folder = path.join(folders.libDir, version);
    // Run from its own installed folder, it has nothing to copy.
    if ((yield* folders.versionOf(executablePath)) === version) return;
    const installed = yield* folders.isInstalled(version);
    if (!installed && (yield* exists(folder))) {
      return yield* new HeadlessUpdateOccupiedError({ path: folder });
    }
    // Windows cannot replace a folder whose program runs, and one that matches needs no replacing.
    if (installed) {
      const { changed, extra } = yield* Effect.tryPromise({
        try: () => compareFolders(source, folder),
        catch: fileError("compare", folder),
      });
      if (changed.length + extra.length === 0) return;
    }
    const staging = path.join(folders.libDir, `.install-${version}.${process.pid}`);
    yield* Effect.gen(function* () {
      yield* fs
        .copy(source, staging, { overwrite: true })
        .pipe(Effect.mapError(fileError("copy", source)));
      yield* checkVersion(path.join(staging, folders.program), version);
      if (!installed || input.skipService || !(yield* task.managed)) {
        return yield* folders.place(staging, version);
      }
      // The service runs from the unpacked folder meanwhile, so that it has a program to start
      // whatever happens to this one.
      yield* task.install(executablePath).pipe(
        Effect.andThen(folders.place(staging, version)),
        Effect.tapError(() =>
          // `place` puts the old folder back when it can.
          folders.isInstalled(version).pipe(
            Effect.flatMap((back) =>
              back ? task.register(folders.executable(version)) : Effect.void,
            ),
            Effect.ignore,
          ),
        ),
      );
    }).pipe(
      Effect.ensuring(fs.remove(staging, { recursive: true, force: true }).pipe(Effect.ignore)),
    );
  });

  return yield* folders.withLock(
    version,
    Effect.gen(function* () {
      yield* copyIn;
      yield* folders.switchTo(version);
      if (!Option.contains(written, expectedCommand)) {
        yield* writeFileStringAtomically({ filePath: command, contents: expectedCommand }).pipe(
          Effect.mapError(fileError("write", command)),
        );
      }
      const service = input.skipService ? null : yield* task.install(folders.executable(version));
      if (previous !== null && previous !== version) yield* folders.prune([version, previous]);
      return {
        version,
        folder: path.join(folders.libDir, version),
        command,
        task: service?.unitPath ?? null,
      } satisfies InstallResult;
    }),
  );
});

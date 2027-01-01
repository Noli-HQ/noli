import {
  canaryDefaultHomeCollisionMessage,
  type InstallIdentity,
  isPathWithinDirectory,
  resolveInstallIdentity,
} from "@noli/shared/installIdentity";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as CliError from "effect/cli/CliError";

import packageJson from "../package.json" with { type: "json" };

export const serverInstallIdentity: InstallIdentity = resolveInstallIdentity(packageJson.version);

export const configuredHomeEnvConfig = (
  identity: Pick<InstallIdentity, "homeEnvVar"> = serverInstallIdentity,
) => Config.String(identity.homeEnvVar).pipe(Config.option);

export class CanaryDefaultHomeCollisionError extends Schema.TaggedError<CanaryDefaultHomeCollisionError>()(
  "CanaryDefaultHomeCollisionError",
  {
    baseDir: Schema.String,
    defaultStandardHome: Schema.String,
  },
) {
  override get message(): string {
    return canaryDefaultHomeCollisionMessage(this.baseDir, this.defaultStandardHome);
  }

  override get [CliError.userMessage]() {
    return this.message;
  }
}

const resolveCanonicalPathEffect = Effect.fn("installIdentity.resolveCanonicalPath")(function* (
  targetPath: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let current = path.resolve(targetPath);
  const tail: Array<string> = [];
  for (;;) {
    const resolved = yield* fs.realPath(current).pipe(Effect.option);
    if (Option.isSome(resolved)) {
      return tail.length === 0 ? resolved.value : path.join(resolved.value, ...tail.reverse());
    }
    const parent = path.dirname(current);
    if (parent === current) {
      return tail.length === 0 ? current : path.join(current, ...tail.reverse());
    }
    tail.push(path.basename(current));
    current = parent;
  }
});

/** Refuses Canary opening or writing inside Stable's default `~/.noli` home. */
export const ensureCanaryNotUsingStandardHome = Effect.fn(
  "installIdentity.ensureCanaryNotUsingStandardHome",
)(function* (
  baseDir: string,
  identity: Pick<InstallIdentity, "isCanary"> = serverInstallIdentity,
  standardHomeOwner?: string,
) {
  if (!identity.isCanary) return baseDir;
  const path = yield* Path.Path;
  const home = standardHomeOwner ?? (yield* HostProcess.HomeDirectory);
  const platform = yield* HostProcess.Platform;
  const defaultStandardHome = path.join(home, ".noli");
  const [resolvedBase, resolvedStandard] = yield* Effect.all(
    [resolveCanonicalPathEffect(baseDir), resolveCanonicalPathEffect(defaultStandardHome)],
    { concurrency: "unbounded" },
  );
  if (isPathWithinDirectory(resolvedBase, resolvedStandard, platform)) {
    return yield* new CanaryDefaultHomeCollisionError({
      baseDir: resolvedBase,
      defaultStandardHome,
    });
  }
  return baseDir;
});

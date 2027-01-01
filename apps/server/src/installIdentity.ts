import {
  canaryDefaultHomeCollisionMessage,
  type InstallIdentity,
  isPathWithinDirectory,
  resolveInstallIdentity,
} from "@noli/shared/installIdentity";
import * as HostProcess from "@noli/shared/HostProcess";
import { resolveCanonicalPathEffect } from "@noli/shared/symlink";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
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
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return canaryDefaultHomeCollisionMessage(this.baseDir, this.defaultStandardHome);
  }

  override get [CliError.userMessage]() {
    return this.message;
  }
}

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
  const resolved = yield* Effect.all(
    [resolveCanonicalPathEffect(baseDir), resolveCanonicalPathEffect(defaultStandardHome)],
    { concurrency: "unbounded" },
  ).pipe(
    Effect.mapError(
      (cause) =>
        new CanaryDefaultHomeCollisionError({
          baseDir: path.resolve(baseDir),
          defaultStandardHome,
          cause,
        }),
    ),
  );
  const [resolvedBase, resolvedStandard] = resolved;
  if (isPathWithinDirectory(resolvedBase, resolvedStandard, platform)) {
    return yield* new CanaryDefaultHomeCollisionError({
      baseDir: resolvedBase,
      defaultStandardHome,
    });
  }
  return baseDir;
});

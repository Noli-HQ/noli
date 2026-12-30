import * as Console from "effect/Console";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Command from "effect/cli/Command";
import * as Flag from "effect/cli/Flag";
import * as GlobalFlag from "effect/cli/GlobalFlag";
import * as Prompt from "effect/cli/Prompt";
import * as CliError from "effect/cli/CliError";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import * as HostProcess from "@noli/shared/HostProcess";

import * as ServerConfig from "../config.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as UserService from "../service/UserService.ts";
import * as HeadlessUpdate from "../update/HeadlessUpdate.ts";
import { baseDirFlag, resolveCliAuthConfig } from "./config.ts";

const flags = {
  baseDir: baseDirFlag,
  check: Flag.Boolean("check").pipe(
    Flag.withDescription("Only report whether a newer Noli is published; change nothing."),
    Flag.withDefault(false),
  ),
  yes: Flag.Boolean("yes").pipe(
    Flag.withAlias("y"),
    Flag.withDescription("Update or roll back without asking first."),
    Flag.withDefault(false),
  ),
  release: Flag.String("release").pipe(
    Flag.withDescription("Install only this version; do nothing when the latest is another one."),
    Flag.optional,
  ),
  rollback: Flag.Boolean("rollback").pipe(
    Flag.withDescription(
      "Switch back to the previous version and restart the service. Restore the database copy a failed update names first.",
    ),
    Flag.withDefault(false),
  ),
  resolve: Flag.Boolean("resolve").pipe(
    Flag.withDescription(
      "Keep the current version and clear a failed update, so updates run again.",
    ),
    Flag.withDefault(false),
  ),
} as const;

const stepText = (version: string): Record<HeadlessUpdate.UpdateStep, string> => ({
  download: `Downloading and verifying Noli ${version}...`,
  unpack: "Unpacking and checking it...",
  switch: `Switching to Noli ${version}...`,
  restart: "Restarting the Noli service...",
  health: `Waiting for the server to report ${version} (allow ${Duration.toMinutes(HeadlessUpdate.HEALTH_TIMEOUT)} minutes, plus up to ${Duration.toHours(HeadlessUpdate.STARTUP_LIMIT)} hours for database migration)...`,
});

/** Asks in a terminal; elsewhere only `--yes` answers. */
const confirmed = Effect.fn("update.confirmed")(function* (yes: boolean, message: string) {
  if (yes) return true;
  if (!(process.stdin.isTTY && process.stdout.isTTY)) {
    return yield* new CliError.UserError({
      cause: null,
      userMessage: "Run this in a terminal to confirm, or pass --yes.",
    });
  }
  return yield* Prompt.run(Prompt.Confirm({ message, initial: false })).pipe(
    Effect.catchTags({ QuitError: () => Effect.succeed(false) }),
  );
});

const resolveAttempt = Effect.gen(function* () {
  const updates = yield* HeadlessUpdate.HeadlessUpdate;
  const attempt = yield* updates.resolve;
  yield* Console.log(
    attempt === null
      ? "There is no update attempt to clear."
      : `Cleared the update from ${attempt.from} to ${attempt.to}. Updates can run again. If the server still runs the other version, run: noli service restart`,
  );
});

const rollBack = Effect.fn("update.rollBack")(function* (yes: boolean) {
  const updates = yield* HeadlessUpdate.HeadlessUpdate;
  const status = yield* updates.status;
  if (status.unresolved !== null) yield* Console.log(`${status.unresolved.message}\n`);
  if (status.previous !== null) {
    if (status.unresolved === null) {
      const { dbPath } = yield* ServerConfig.ServerConfig;
      const windows = yield* HostProcess.isWindows;
      if (windows) {
        const stop = HeadlessUpdate.windowsStopCommand(yield* HostProcess.ExecutablePath);
        const restore = HeadlessUpdate.windowsRestoreCommand(
          `${dbPath}.pre-migration-v<number>`,
          dbPath,
        );
        yield* Console.log(
          `If a newer Noli than ${status.previous} migrated your database, ${status.previous} may not start on it. Then restore the copy from before first, in PowerShell. That loses anything done since the copy.\n  1. Stop the service and wait until the server has ended, and stop here if that fails:\n       ${stop}\n  2. Restore the copy, with its number:\n       ${restore}\n`,
        );
      } else
        yield* Console.log(
          `If a newer Noli than ${status.previous} migrated your database, ${status.previous} may not start on it. Stop the service and copy ${dbPath}.pre-migration-v<number> over ${dbPath} first; once that worked, delete ${dbPath}-wal and ${dbPath}-shm. That loses anything done since the copy.\n`,
        );
    }
    const ok = yield* confirmed(yes, `Switch Noli back to ${status.previous} and restart it?`);
    if (!ok) {
      return yield* Console.log(
        "Nothing changed. If you stopped the service, run: noli service restart",
      );
    }
  }
  const result = yield* updates.rollback((step) =>
    Console.log(stepText(status.previous ?? "")[step]),
  );
  yield* Console.log(
    result.restarted
      ? `Noli ${result.to} is running.`
      : `Switched to Noli ${result.to}. No Noli service is installed; restart noli to run it.`,
  );
});

const update = Effect.fn("update.update")(function* (input: {
  readonly check: boolean;
  readonly yes: boolean;
  readonly release: Option.Option<string>;
  /** Where the release qualification wants to read how it ended. */
  readonly result: string | undefined;
}) {
  const updates = yield* HeadlessUpdate.HeadlessUpdate;
  const status = yield* updates.status;
  if (status.unresolved !== null) {
    if (!input.check) return yield* status.unresolved;
    yield* Console.log(`${status.unresolved.message}\n`);
  }
  const offer = yield* updates.check;
  if (offer === null) return yield* Console.log(`Noli ${status.version} is up to date.`);
  yield* Console.log(`Noli ${status.version} -> ${offer.version}  ${offer.releaseUrl}`);
  if (input.check) {
    if (offer.payload === null) {
      yield* Console.log("This release has no update package for this machine.");
    }
    return;
  }
  if (Option.isSome(input.release) && input.release.value !== offer.version) {
    return yield* new CliError.UserError({
      cause: null,
      userMessage: `Noli ${offer.version} is the latest, not ${input.release.value}. Nothing changed.`,
    });
  }
  if (offer.payload !== null) {
    const ok = yield* confirmed(input.yes, `Update to Noli ${offer.version} and restart it?`);
    if (!ok) return yield* Console.log("Nothing changed.");
  }
  const result = yield* updates.install(offer, (step) =>
    Console.log(stepText(offer.version)[step]),
  );
  if (input.result !== undefined) {
    const { from, to, restarted } = result;
    const fs = yield* FileSystem.FileSystem;
    yield* fs
      .writeFileString(input.result, `${from} ${to} ${String(restarted)}`)
      .pipe(Effect.ignore);
  }
  yield* Console.log(
    result.restarted
      ? `Noli ${result.to} is running. ${result.from} stays installed for noli update --rollback.`
      : `Installed Noli ${result.to}. No Noli service is installed; restart noli to run it.`,
  );
  if (result.removed.length > 0) {
    yield* Console.log(`Removed older versions: ${result.removed.join(", ")}`);
  }
});

/**
 * What the Windows release qualification changes, only together with its loopback feed: how long
 * the new version may take, and a step after which the updater is killed or held up.
 */
const qualification = (environment: NodeJS.ProcessEnv) => {
  const defaults = {
    healthTimeout: HeadlessUpdate.HEALTH_TIMEOUT,
    healthInterval: Duration.seconds(1),
  };
  if (environment.NOLI_UPDATE_QUALIFICATION !== "1")
    return { update: defaults, service: {}, result: undefined };
  const [action, step] = (environment.NOLI_UPDATE_QUALIFICATION_AFTER ?? "").split(":");
  const after = (done: string) =>
    done !== step
      ? Effect.void
      : action === "wait"
        ? // Longer than the task's trigger takes, twice, and a slow start after it.
          Effect.sleep("150 seconds")
        : Effect.sync(() => process.kill(process.pid, "SIGKILL"));
  const seconds = Number(environment.NOLI_UPDATE_QUALIFICATION_HEALTH_SECONDS);
  return {
    result: environment.NOLI_UPDATE_QUALIFICATION_RESULT,
    update: {
      ...defaults,
      ...(seconds > 0 ? { healthTimeout: Duration.seconds(seconds) } : {}),
      qualify: after,
    },
    service: { onEnded: after("ended") },
  };
};

// The way out of a failed update must not depend on a policy file this build may refuse.
const layerNoPolicy = Layer.effect(
  ManagedPolicy.ManagedPolicy,
  ManagedPolicy.fromDocument("", undefined),
);

export const updateCommand = Command.make("update", flags).pipe(
  Command.withDescription(
    "Update an installed Noli to the latest release, verified with Noli's signing key, and restart its service.",
  ),
  Command.withHandler((input) =>
    Effect.gen(function* () {
      if ([input.check, input.rollback, input.resolve].filter(Boolean).length > 1) {
        return yield* new CliError.UserError({
          cause: null,
          userMessage: "Use only one of --check, --rollback and --resolve.",
        });
      }
      const config = yield* resolveCliAuthConfig(input, yield* GlobalFlag.LogLevel, {
        quietLogs: true,
        prepareDirectories: false,
      });
      const updating = qualification(yield* HostProcess.Environment);
      const program = input.resolve
        ? resolveAttempt
        : input.rollback
          ? rollBack(input.yes)
          : update({ ...input, result: updating.result });
      return yield* program.pipe(
        Effect.mapError((error) =>
          CliError.isCliError(error)
            ? error
            : new CliError.UserError({ cause: error, userMessage: error.message }),
        ),
        Effect.provide(
          HeadlessUpdate.layer(updating.update).pipe(
            Layer.provide(input.resolve || input.rollback ? layerNoPolicy : ManagedPolicy.layer),
            Layer.provide(
              UserService.layerWith({
                ...updating.service,
                serverRuntimeStatePath: config.serverRuntimeStatePath,
              }),
            ),
            Layer.provide(ProcessRunner.layer),
            Layer.provide(FetchHttpClient.layer),
            Layer.provideMerge(ServerConfig.layer(config)),
          ),
        ),
      );
    }),
  ),
);

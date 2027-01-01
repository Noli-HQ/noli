import * as HostProcess from "@noli/shared/HostProcess";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as CliError from "effect/cli/CliError";
import * as Command from "effect/cli/Command";

import { serverInstallIdentity } from "../installIdentity.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as UserService from "../service/UserService.ts";
import { installThisFolder } from "../update/windowsInstall.ts";

export const installCommand = Command.make("install").pipe(
  Command.withDescription(
    "On Windows, install this unpacked Noli for your account, run it as a background service and let it update itself. Elsewhere, run install.sh.",
  ),
  Command.withHandler(() =>
    Effect.gen(function* () {
      const environment = yield* HostProcess.Environment;
      const path = yield* Path.Path;
      const result = yield* installThisFolder({
        skipService: environment.NOLI_INSTALL_SKIP_SERVICE === "1",
      }).pipe(
        Effect.mapError(
          (error) => new CliError.UserError({ cause: error, userMessage: error.message }),
        ),
        Effect.provide(UserService.layer.pipe(Layer.provideMerge(ProcessRunner.layer))),
      );
      yield* Console.log(
        [
          `Installed ${serverInstallIdentity.displayName} ${result.version} in ${result.folder}.`,
          result.task === null
            ? `Skipped the service (NOLI_INSTALL_SKIP_SERVICE=1). Run: ${serverInstallIdentity.cliCommand} service install`
            : `The ${serverInstallIdentity.displayName} service (${result.task}) runs it now, and starts it when you sign in to Windows.`,
          "You can delete the folder you unpacked.",
          `Add ${path.dirname(result.command)} to your PATH to run ${serverInstallIdentity.cliCommand}, or run ${result.command}.`,
        ].join("\n"),
      );
    }),
  ),
);

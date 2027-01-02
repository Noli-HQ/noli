/**
 * Renews an Antigravity sign-in in a profile only the refresher uses, as Noli's worker does
 * (`.noli-prototype/reference/antigravity/src/provider/native_cli/antigravity.mjs:1227-1254`):
 * the client renews only a token it believes expired, and only for an authenticated request, so
 * the profile's copy is marked due and `usage --json`, its cheapest such request, runs the exchange.
 */
import type { AccountId } from "@noli/contracts/accounts";
import { collectUint8StreamText } from "@noli/provider-core/server/collectStreamText";
import * as HostProcess from "@noli/shared/HostProcess";
import { resolveSpawnCommand } from "@noli/shared/shell";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { AccountRefreshError, type HarnessRefresh } from "../accounts/harnessRefresh.ts";
import * as ServerConfig from "../config.ts";
import * as ContainerSystemRuntime from "../containers/ContainerSystemRuntime.ts";
import { ANTIGRAVITY_MANAGED_ENVIRONMENT } from "../managedTools/managedExecutable.ts";
import * as ServerSettings from "../serverSettings.ts";
import { resolveAntigravityCaBundle } from "./antigravityAuthSupport.ts";
import * as AntigravityInstallation from "./AntigravityInstallation.ts";
import {
  antigravityHomeTokenPath,
  type AntigravityTokenFile,
  decodeAntigravityCredential,
  encodeAntigravityCredential,
  encodeAntigravityTokenFile,
  parseAntigravityTokenFile,
  readAntigravityToken,
} from "./antigravitySignIn.ts";
import { ANTIGRAVITY_CREDENTIAL_NAMESPACE } from "./ProviderCredentialStore.ts";

const PROXY_VARIABLE = /^(?:https?|all|no)_proxy$/i;
// A grant Google no longer honours; anything else may pass and is retried.
const INVALID_GRANT = /invalid_grant/i;
const CONTAINER_COMMAND_LIMIT = Duration.seconds(25);
const PLEASE_SIGN_IN = /please sign in/i;

/** The access token's expiry, or null for a record the refresher cannot renew. */
export const antigravityExpiresAt = (credential: Uint8Array) => {
  const token = decodeAntigravityCredential(credential)?.token;
  if (!token?.refresh_token || token.expiry === undefined) return null;
  const expiresAt = Date.parse(token.expiry);
  return Number.isFinite(expiresAt) ? expiresAt : null;
};

/**
 * The renewed record, or undefined. Only the file proves a rotation, whatever the client's exit
 * said: a new access token that is not about to expire. The client keeps the refresh token unless
 * Google rotated it.
 */
export const provenAntigravityRotation = (
  before: AntigravityTokenFile,
  after: AntigravityTokenFile | undefined,
  now: number,
): AntigravityTokenFile | undefined => {
  const expiresAt = Date.parse(after?.token.expiry ?? "");
  if (
    after === undefined ||
    after.token.access_token === before.token.access_token ||
    !(expiresAt > now + 30_000)
  ) {
    return undefined;
  }
  const refreshToken = after.token.refresh_token || before.token.refresh_token;
  const email = after.id_token_email?.trim() ? after.id_token_email : before.id_token_email;
  return {
    ...after,
    // A session tells by it whether the account is still the one it started on.
    ...(email === undefined ? {} : { id_token_email: email }),
    token: {
      ...after.token,
      ...(refreshToken === undefined ? {} : { refresh_token: refreshToken }),
    },
  };
};

/** The record as the client's file, marked an hour past due, as Noli's worker marks it. */
const dueTokenFile = (record: AntigravityTokenFile, now: DateTime.Utc) =>
  encodeAntigravityTokenFile({
    ...record,
    token: {
      ...record.token,
      expiry: DateTime.formatIso(DateTime.subtract(now, { hours: 1 })),
      expires_in: 0,
    },
  });

export const makeAntigravityRefresh = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const installation = yield* AntigravityInstallation.AntigravityInstallation;
  const config = yield* ServerConfig.ServerConfig;
  const platform = yield* HostProcess.Platform;
  const hostEnvironment = yield* HostProcess.Environment;
  const caBundlePath = yield* resolveAntigravityCaBundle(platform, hostEnvironment);
  // Optional, as a machine that keeps sign-ins on the host needs neither, nor Docker.
  const settings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const systemRuntime = yield* Effect.serviceOption(ContainerSystemRuntime.ContainerSystemRuntime);
  const isolated = Option.isNone(settings)
    ? Effect.succeed(false)
    : settings.value.getSettings.pipe(
        Effect.map((current) => current.containerPolicy.isolateProviderAuth),
      );

  /**
   * The same exchange in a container that reaches only Google's token endpoint. The client's usage
   * request then fails, which says nothing about the sign-in: only Google refusing the grant does.
   * Whatever else goes wrong is this machine's, and leaves the account as it was.
   */
  const refreshInContainer = Effect.fn("AntigravityRefresh.refreshInContainer")(function* (
    accountId: AccountId,
    before: AntigravityTokenFile,
  ) {
    if (Option.isNone(systemRuntime)) {
      return yield* new AccountRefreshError({
        reason: "transient",
        detail:
          "This machine renews sign-ins only in a container, and it cannot run one. Turn that off in Settings, or renew on another machine.",
      });
    }
    return yield* systemRuntime.value
      .withAuthExchange(
        {
          accountId,
          purpose: "refresh",
          credentialFile: dueTokenFile(before, yield* DateTime.now),
        },
        Effect.fnUntraced(function* (exchange) {
          const child = yield* exchange.start;
          // The token is renewed first. The usage request after it can hang on the network it is
          // denied, so the command's end is not waited for beyond this.
          const ended = yield* Effect.all(
            [
              collectUint8StreamText({ stream: child.stdout, maxBytes: 256 * 1024 }),
              collectUint8StreamText({ stream: child.stderr, maxBytes: 16 * 1024 }),
              child.exitCode,
            ],
            { concurrency: "unbounded" },
          ).pipe(Effect.timeoutOption(CONTAINER_COMMAND_LIMIT));
          const file = yield* exchange.readCredentialFile;
          const renewed = provenAntigravityRotation(
            before,
            file === undefined ? undefined : parseAntigravityTokenFile(file),
            yield* Clock.currentTimeMillis,
          );
          if (renewed !== undefined) return encodeAntigravityCredential(renewed);
          const refused = Option.isSome(ended) && INVALID_GRANT.test(ended.value[1].text);
          yield* Effect.annotateCurrentSpan({
            refusal: refused ? "invalid_grant" : "none",
            exitCode: Option.isSome(ended) ? ended.value[2] : "timeout",
          });
          return yield* new AccountRefreshError({
            reason: refused ? "rejected" : "transient",
            detail: refused
              ? "Antigravity did not renew the account's sign-in."
              : "Antigravity could not renew the account's sign-in in a container.",
          });
        }),
      )
      .pipe(
        Effect.catchTags({
          ContainerOperationError: (cause) =>
            Effect.fail(
              new AccountRefreshError({ reason: "transient", detail: cause.detail, cause }),
            ),
        }),
      );
  });

  const refresh = Effect.fn("AntigravityRefresh.refresh")(
    function* (input: { readonly accountId: AccountId; readonly credential: Uint8Array }) {
      const before = decodeAntigravityCredential(input.credential);
      if (before === undefined || !before.token.refresh_token) {
        return yield* new AccountRefreshError({
          reason: "rejected",
          detail: "The account's Antigravity sign-in holds no refresh token.",
        });
      }
      // An unreadable policy fails here rather than put an isolated sign-in on the host.
      if (yield* isolated) return yield* refreshInContainer(input.accountId, before);
      const home = path.join(
        config.stateDir,
        "providers",
        "antigravity",
        "refresh",
        input.accountId,
      );
      const tokenFile = antigravityHomeTokenPath(path, home);
      const runtimeDirectory = path.join(home, "run");
      // A refresh cut off by a crash may have left the profile behind.
      yield* fs.remove(home, { recursive: true, force: true });
      yield* Effect.addFinalizer(() =>
        fs.remove(home, { recursive: true, force: true }).pipe(Effect.ignore),
      );
      for (const directory of [
        path.dirname(tokenFile),
        path.join(home, "tmp"),
        runtimeDirectory,
        path.join(home, ".config"),
        path.join(home, ".cache"),
        path.join(home, ".local", "share"),
        path.join(home, ".local", "state"),
      ]) {
        yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      }
      yield* fs.writeFileString(tokenFile, dueTokenFile(before, yield* DateTime.now), {
        mode: 0o600,
      });

      const executable = yield* installation.acquire();
      // Built from scratch: the client sees no session, keyring or ambient Google settings.
      const env: NodeJS.ProcessEnv = {
        ...Object.fromEntries(
          Object.entries(hostEnvironment).filter(([key]) => PROXY_VARIABLE.test(key)),
        ),
        HOME: home,
        USERPROFILE: home,
        PATH: [path.dirname(executable.executablePath), "/usr/bin", "/bin"].join(
          platform === "win32" ? ";" : ":",
        ),
        TMPDIR: path.join(home, "tmp"),
        XDG_CONFIG_HOME: path.join(home, ".config"),
        XDG_CACHE_HOME: path.join(home, ".cache"),
        XDG_DATA_HOME: path.join(home, ".local", "share"),
        XDG_STATE_HOME: path.join(home, ".local", "state"),
        XDG_RUNTIME_DIR: runtimeDirectory,
        DBUS_SESSION_BUS_ADDRESS: `unix:path=${path.join(runtimeDirectory, "dead-bus")}`,
        LANG: hostEnvironment.LANG || "C.UTF-8",
        TERM: "dumb",
        NO_COLOR: "1",
        ...(caBundlePath === undefined ? {} : { SSL_CERT_FILE: caBundlePath }),
        ...ANTIGRAVITY_MANAGED_ENVIRONMENT,
      };
      const resolved = yield* resolveSpawnCommand(executable.executablePath, ["usage", "--json"], {
        env,
      });
      const child = yield* spawner.spawn(
        ChildProcess.make(resolved.command, resolved.args, {
          cwd: home,
          env,
          extendEnv: false,
          shell: resolved.shell,
          stdin: "ignore",
        }),
      );
      const [, stderr, exitCode] = yield* Effect.all(
        [
          collectUint8StreamText({ stream: child.stdout, maxBytes: 256 * 1024 }),
          collectUint8StreamText({ stream: child.stderr, maxBytes: 16 * 1024 }),
          child.exitCode,
        ],
        { concurrency: "unbounded" },
      );

      const after = (yield* readAntigravityToken(tokenFile).pipe(
        Effect.provideService(FileSystem.FileSystem, fs),
      ))?.data;
      const renewed = provenAntigravityRotation(before, after, yield* Clock.currentTimeMillis);
      if (renewed === undefined) {
        // Which refusal matched goes in the trace, never stderr itself.
        const refusal = INVALID_GRANT.test(stderr.text)
          ? "invalid_grant"
          : PLEASE_SIGN_IN.test(stderr.text)
            ? "please_sign_in"
            : "none";
        yield* Effect.annotateCurrentSpan({ refusal, exitCode });
        return yield* new AccountRefreshError({
          reason: refusal === "none" ? "transient" : "rejected",
          detail: "Antigravity did not renew the account's sign-in.",
        });
      }
      return encodeAntigravityCredential(renewed);
    },
    Effect.scoped,
    Effect.timeoutOrElse({
      duration: "60 seconds",
      orElse: () =>
        Effect.fail(
          new AccountRefreshError({
            reason: "transient",
            detail: "Antigravity did not finish renewing the account's sign-in in time.",
          }),
        ),
    }),
    Effect.mapError((cause) =>
      cause._tag === "AccountRefreshError"
        ? cause
        : new AccountRefreshError({
            reason: "transient",
            detail: "Could not run Antigravity to renew the account's sign-in.",
            cause,
          }),
    ),
  );

  return {
    kind: "antigravity",
    namespace: ANTIGRAVITY_CREDENTIAL_NAMESPACE,
    // Access tokens live 60 minutes.
    margin: Duration.minutes(10),
    expiresAt: antigravityExpiresAt,
    refresh,
  } satisfies HarnessRefresh;
});

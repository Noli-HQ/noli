// oxlint-disable effecttsgo/node-builtin-import -- The payload streams from node:http into a file handle while it is verified.
/**
 * `noli update` for a headless install (port plan, section 8.4). A failure after the `current`
 * swap is recorded, never rolled back by itself: the new build may already have migrated the
 * database, so going back needs the user to restore its pre-migration copy first.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";

import { areUpdatesDisabledByPolicy } from "@noli/contracts/managedPolicy";
import { type MeshUpdateStatus, meshUpdateRunning } from "@noli/contracts/mesh";
import type { DesktopAppUpdateStatus } from "@noli/contracts/resourceTelemetry";
import { writeFileStringAtomically } from "@noli/shared/atomicWrite";
import * as HostProcess from "@noli/shared/HostProcess";
import {
  type InstallIdentity,
  installIdentityForProfile,
  resolveInstallIdentity,
} from "@noli/shared/installIdentity";
import {
  extractUpdateArchive,
  extractUpdateZip,
  isUpdateArchiveError,
  WINDOWS_ARCHIVE_LIMITS,
} from "@noli/shared/updateArchive";
import * as UpdateFeed from "@noli/shared/updateFeed";
import {
  checkPackage,
  compareVersions,
  createPayloadVerifier,
  currentUpdateTarget,
  DEFAULT_FEED_BASES,
  type UpdateChannel,
  UPDATE_REPOSITORY,
  updateChannelOf,
  UpdateManifestError,
  type VerifiedOffer,
} from "@noli/shared/updateManifest";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import packageJson from "../../package.json" with { type: "json" };
import * as ServerConfig from "../config.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as DesktopTelemetryReceiver from "../resourceTelemetry/DesktopTelemetryReceiver.ts";
import { isServerOwnershipHeld } from "../serverOwnership.ts";
import { readLiveServerRuntimeState } from "../serverRuntimeState.ts";
import * as UserService from "../service/UserService.ts";
import {
  checkVersion,
  fileError,
  HeadlessUpdateBusyError,
  HeadlessUpdateFileError,
  makeVersionFoldersFor,
  type VersionFoldersError,
} from "./VersionFolders.ts";

const ATTEMPT_FILE = "update-attempt.json";
/** Earlier one-shot launchd jobs, unloaded before the next one starts. */
const LAUNCHD_JOBS_DIR = "update-jobs";
/** How long an update asked for over Mesh reads as starting before its job takes the lock. */
const START_GRACE_MS = 60 * 1000;
const OFFER_TTL_MS = 30 * 60 * 1000;
const OFFER_RETRY_MS = 5 * 60 * 1000;
/** A check someone asks for is answered from the last one when that ended this recently. */
const CHECK_GAP_MS = 60 * 1000;
/** GitHub names a time to come back; a feed that names one further off is not believed. */
const MAX_RETRY_AFTER_MS = 6 * 60 * 60 * 1000;
/** How long a check the desktop app was asked for reads as running before the app says so. */
const DESKTOP_CHECK_GRACE_MS = 10 * 1000;
/** What follows `.pre-migration-v` in a finished copy; one being written adds `.partial` and more. */
const COPY_MIGRATION_ID = /^\d+$/;
const DOWNLOAD_TIMEOUT_MS = 15 * 60 * 1000;
export const HEALTH_TIMEOUT = Duration.minutes(15);
export const STARTUP_LIMIT = Duration.hours(2);
const PACKAGE_PREFIX_BYTES = 64;
const RELEASES_URL = `${DEFAULT_FEED_BASES.web}/${UPDATE_REPOSITORY}/releases/latest`;
const releasesUrlForChannel = (channel: UpdateChannel) =>
  channel === "stable" ? RELEASES_URL : `${DEFAULT_FEED_BASES.web}/${UPDATE_REPOSITORY}/releases`;

const UpdateAttemptPhase = Schema.Literals([
  "swapping",
  "restarting",
  "health_check",
  "health_failed",
  "interrupted",
]);

/** `~/.local/lib/noli/update-attempt.json`: an update that switched or is switching versions. */
const UpdateAttempt = Schema.Struct({
  schema: Schema.Literal(1),
  attemptId: Schema.String,
  from: Schema.String,
  to: Schema.String,
  phase: UpdateAttemptPhase,
  /** The `noli update` process; an unfinished phase whose process is gone was interrupted. */
  pid: Schema.Int,
  startedAt: Schema.String,
  updatedAt: Schema.String,
});
type UpdateAttempt = typeof UpdateAttempt.Type;
const decodeAttempt = Schema.decodeUnknownEffect(Schema.fromJsonString(UpdateAttempt));
const encodeAttempt = Schema.encodeEffect(Schema.fromJsonString(UpdateAttempt));

const decodeAttemptOption = Schema.decodeUnknownOption(Schema.fromJsonString(UpdateAttempt));

const UpdateRecovery = Schema.Struct({
  platform: Schema.String,
  /** The previous version's own executable, which still runs when the new one does not. */
  previousExecutable: Schema.String,
  /** The new version's executable. */
  executable: Schema.String,
  baseDir: Schema.String,
  databasePath: Schema.String,
  /** The copy the new build took before migrating, or null when it took none in this attempt. */
  backupPath: Schema.NullOr(Schema.String),
  isCanary: Schema.optional(Schema.Boolean),
});
type UpdateRecovery = typeof UpdateRecovery.Type;

const shellQuote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;
const powerShellQuote = (value: string) => `'${value.replaceAll("'", "''")}'`;

/**
 * For PowerShell: stops the service and waits until no server runs from any of `executables`. Not
 * for this process, which may print it and then wait for an answer.
 * Disabled first, since the task's trigger would start it again within a minute. One line, so that
 * nothing after a step that failed runs.
 */
const windowsStopCommand = (
  taskPrefix: "Noli" | "Noli Canary",
  ...executables: ReadonlyArray<string>
) =>
  [
    `$task = "${taskPrefix} server $([Security.Principal.WindowsIdentity]::GetCurrent().User.Value)"`,
    "Disable-ScheduledTask $task -ErrorAction Stop",
    "Stop-ScheduledTask $task -ErrorAction Stop",
    `while (Get-Process noli -ErrorAction SilentlyContinue | Where-Object { $_.Path -in ${executables.map(powerShellQuote).join(", ")} -and $_.Id -ne ${process.pid} }) { Start-Sleep 1 }`,
  ].join("; ");

/** For PowerShell, as one line for the same reason. Usually neither of the two files is there. */
const windowsRestoreCommand = (copy: string, database: string) =>
  `Copy-Item -Force -LiteralPath ${powerShellQuote(copy)} -Destination ${powerShellQuote(database)} -ErrorAction Stop; foreach ($file in ${powerShellQuote(`${database}-wal`)}, ${powerShellQuote(`${database}-shm`)}) { if (Test-Path -LiteralPath $file) { Remove-Item -Force -LiteralPath $file -ErrorAction Stop } }`;

/** For a database a newer version may have migrated, when no record names the copy taken before. */
export const windowsRestoreAdvice = (input: {
  readonly older: string;
  readonly database: string;
  readonly executables: ReadonlyArray<string>;
  readonly taskPrefix?: "Noli" | "Noli Canary";
}) =>
  [
    `If a newer Noli than ${input.older} migrated your database, ${input.older} may not start on it. Then restore the copy from before first, in PowerShell. That loses anything done since the copy.`,
    "  1. Stop the service and wait until the server has ended, and stop here if that fails:",
    `       ${windowsStopCommand(input.taskPrefix ?? "Noli", ...input.executables)}`,
    "  2. Restore the copy, with its number:",
    `       ${windowsRestoreCommand(`${input.database}.pre-migration-v<number>`, input.database)}`,
  ].join("\n");

/** The steps back on Windows, for PowerShell. */
function windowsRecoverySteps(
  attempt: UpdateAttempt,
  recovery: UpdateRecovery,
  identity: InstallIdentity,
) {
  const restore = (copy: string) => `       ${windowsRestoreCommand(copy, recovery.databasePath)}`;
  return [
    [
      "Stop the service and wait until the server has ended, and stop here if that fails:",
      // An update that ended early may have left either version running.
      `       ${windowsStopCommand(identity.windowsTaskPrefix, recovery.executable, recovery.previousExecutable)}`,
    ].join("\n"),
    recovery.backupPath === null
      ? [
          `Look for a database copy that finished since, one dated after ${attempt.startedAt} whose name ends in a number:`,
          `       Get-ChildItem ${powerShellQuote(`${recovery.databasePath}.pre-migration-v*`)} | Format-List FullName, LastWriteTimeUtc`,
          "     If there is none, go to the next step. If there is one, restore it, and stop here if that fails:",
          restore("<that copy>"),
        ].join("\n")
      : [
          `Restore the database copy taken before Noli ${attempt.to} migrated it, and stop here if that fails:`,
          restore(recovery.backupPath),
        ].join("\n"),
    `Switch back and restart: & ${powerShellQuote(recovery.previousExecutable)} update --rollback --base-dir ${powerShellQuote(recovery.baseDir)}`,
  ];
}

const semverOrder = (a: string, b: string) => {
  try {
    return compareVersions(a, b);
  } catch {
    return 0;
  }
};

/** Windows records going back as well, since the task and `current` change one after the other. */
const goesBack = (attempt: UpdateAttempt) => semverOrder(attempt.to, attempt.from) < 0;

/** What went wrong with an unresolved attempt, and the steps out of it. */
function recoveryText(attempt: UpdateAttempt, recovery: UpdateRecovery, cause?: unknown): string {
  const identity = installIdentityForProfile(recovery.isCanary ? "canary" : "standard");
  const systemdUnitName = identity.systemdUnit.replace(/\.service$/, "");
  const windows = recovery.platform === "win32";
  if (goesBack(attempt)) {
    return [
      `Going back from Noli ${attempt.from} to ${attempt.to} was interrupted before it finished (attempt ${attempt.attemptId}).`,
      windowsRestoreAdvice({
        older: attempt.to,
        database: recovery.databasePath,
        executables: [recovery.previousExecutable, recovery.executable],
        taskPrefix: identity.windowsTaskPrefix,
      }),
      `To finish it, in PowerShell: & ${powerShellQuote(recovery.executable)} update --rollback --base-dir ${powerShellQuote(recovery.baseDir)}`,
      `To stay on the version that is installed as the current one: ${identity.cliCommand} update --resolve`,
    ].join("\n");
  }
  const launchd = recovery.platform === "darwin";
  const database = recovery.databasePath;
  const dropWal = `       rm -f ${shellQuote(`${database}-wal`)} ${shellQuote(`${database}-shm`)}`;
  const unixSteps = () => [
    `Stop the service: ${launchd ? `launchctl bootout gui/$(id -u)/${identity.launchdLabel}` : `systemctl --user stop ${identity.systemdUnit}`}`,
    ...(recovery.backupPath === null
      ? [
          // The copy may finish, and the migration run, between this message and the stop.
          [
            `Look for a database copy that finished since, one dated after ${attempt.startedAt} whose name ends in a number:`,
            `       TZ=UTC ls -l ${shellQuote(`${database}.pre-migration-v`)}*`,
            `     If there is none, go to the next step. If there is one, restore it, and stop here if that fails:`,
            `       cp '<that copy>' ${shellQuote(database)} &&`,
            dropWal,
          ].join("\n"),
        ]
      : [
          [
            `Restore the database copy taken before Noli ${attempt.to} migrated it, and stop here if that fails:`,
            `       cp ${shellQuote(recovery.backupPath)} ${shellQuote(database)} &&`,
            dropWal,
          ].join("\n"),
        ]),
    `Switch back and restart: ${shellQuote(recovery.previousExecutable)} update --rollback --base-dir ${shellQuote(recovery.baseDir)}`,
  ];
  return [
    attempt.phase === "interrupted"
      ? `The update from Noli ${attempt.from} to ${attempt.to} was interrupted before it finished (attempt ${attempt.attemptId}).`
      : cause instanceof Error
        ? `The update from Noli ${attempt.from} to ${attempt.to} could not restart the service (attempt ${attempt.attemptId}). ${cause.message}`
        : `Noli ${attempt.to} did not come up healthy after the update from ${attempt.from} (attempt ${attempt.attemptId}).`,
    `Noli did not roll back by itself, because ${attempt.to} may already have migrated your data.`,
    ...(recovery.backupPath === null
      ? [`No database copy from this update has finished yet.`]
      : []),
    "",
    `To go back to ${attempt.from}${windows ? ", in PowerShell" : ""}:`,
    ...(windows ? windowsRecoverySteps(attempt, recovery, identity) : unixSteps()).map(
      (step, index) => `  ${index + 1}. ${step}`,
    ),
    `To keep ${attempt.to} and clear this attempt: ${identity.cliCommand} update --resolve`,
    windows
      ? `To see why it does not start: & ${powerShellQuote(recovery.executable)} serve`
      : `Logs: ${launchd ? `~/Library/Logs/${identity.launchdLabel}.log` : `journalctl --user -u ${systemdUnitName}`}`,
  ].join("\n");
}

class HeadlessUpdateNotInstalledError extends Schema.TaggedError<HeadlessUpdateNotInstalledError>()(
  "HeadlessUpdateNotInstalledError",
  {
    executablePath: Schema.String,
    windows: Schema.Boolean,
    headlessLibDirName: Schema.optional(Schema.String),
    releasesUrl: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    const libName = this.headlessLibDirName ?? "noli";
    const releasesUrl = this.releasesUrl ?? RELEASES_URL;
    if (this.windows) {
      return `This noli runs from ${this.executablePath}, not from an install under %USERPROFILE%\\.local\\lib\\${libName}, so it cannot update itself. Unpack the latest release from ${releasesUrl} and run its noli.exe install once.`;
    }
    return `This noli runs from ${this.executablePath}, not from an install under ~/.local/lib/${libName}, so it cannot update itself. Get the latest release from ${releasesUrl}`;
  }
}

class HeadlessUpdatePackagedError extends Schema.TaggedError<HeadlessUpdatePackagedError>()(
  "HeadlessUpdatePackagedError",
  { executablePath: Schema.String },
) {
  override get message(): string {
    return `This noli runs from ${this.executablePath}, which the noli-server .deb installed, so only apt replaces it. Download the newer noli-server .deb from ${RELEASES_URL}, install it with sudo apt install ./<file>, then run noli service restart.`;
  }
}

class HeadlessUpdateNotCurrentError extends Schema.TaggedError<HeadlessUpdateNotCurrentError>()(
  "HeadlessUpdateNotCurrentError",
  {
    version: Schema.String,
    current: Schema.NullOr(Schema.String),
    windows: Schema.Boolean,
    headlessLibDirName: Schema.optional(Schema.String),
    cliCommand: Schema.optional(Schema.String),
    windowsCliCommand: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    const libName = this.headlessLibDirName ?? "noli";
    const cliCommand = this.cliCommand ?? "noli";
    const windowsCliCommand = this.windowsCliCommand ?? "noli.cmd";
    if (this.windows) {
      return this.current === null
        ? `%USERPROFILE%\\.local\\lib\\${libName}\\current is missing. Run noli.exe install from the Noli ${this.version} folder, then update.`
        : `This is Noli ${this.version}, but %USERPROFILE%\\.local\\lib\\${libName}\\current is ${this.current}. Run %USERPROFILE%\\.local\\bin\\${windowsCliCommand} update instead.`;
    }
    return this.current === null
      ? `~/.local/lib/${libName}/current is missing. Run install.sh from the Noli ${this.version} folder, then update.`
      : `This is Noli ${this.version}, but ~/.local/lib/${libName}/current is ${this.current}. Run ~/.local/bin/${cliCommand} update instead.`;
  }
}

class HeadlessUpdateFeedError extends Schema.TaggedError<HeadlessUpdateFeedError>()(
  "HeadlessUpdateFeedError",
  {
    code: UpdateFeed.UpdateFeedErrorCode,
    status: Schema.NullOr(Schema.Number),
    retryAfterMs: Schema.NullOr(Schema.Number),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    switch (this.code) {
      case "qualification_incomplete":
        return "NOLI_UPDATE_QUALIFICATION=1 needs NOLI_UPDATE_QUALIFICATION_API, NOLI_UPDATE_QUALIFICATION_WEB and NOLI_UPDATE_QUALIFICATION_PUBKEY.";
      case "qualification_origin":
        return "The qualification feed must use one http://127.0.0.1 origin.";
      case "unreachable":
        return "Could not reach the Noli update feed. Check the internet connection and try again.";
      case "redirect":
        return "The update feed returned a disallowed redirect.";
      case "rate_limited":
        return this.retryAfterMs === null
          ? "GitHub has rate-limited update checks. Try again later."
          : `GitHub has rate-limited update checks. Try again in ${Math.ceil(this.retryAfterMs / 60_000)} minutes.`;
      case "http_status":
        return `The update feed returned HTTP ${this.status ?? 0}.`;
      case "over_limit":
        return "The update feed exceeded the allowed download size.";
      case "interrupted":
        return "The update download was interrupted. Try again.";
    }
  }
}

const isUpdateManifestError = Schema.is(UpdateManifestError);

class HeadlessUpdateRefusedError extends Schema.TaggedError<HeadlessUpdateRefusedError>()(
  "HeadlessUpdateRefusedError",
  { code: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `The latest release did not pass Noli's checks (${this.code}).`;
  }
}

const feedFailure = (cause: unknown) =>
  UpdateFeed.isUpdateFeedError(cause)
    ? new HeadlessUpdateFeedError({
        code: cause.code,
        status: cause.status,
        retryAfterMs: cause.retryAfterMs,
        cause,
      })
    : isUpdateManifestError(cause)
      ? new HeadlessUpdateRefusedError({ code: cause.code, cause })
      : new HeadlessUpdateFeedError({
          code: "interrupted",
          status: null,
          retryAfterMs: null,
          cause,
        });

class HeadlessUpdateManagedError extends Schema.TaggedError<HeadlessUpdateManagedError>()(
  "HeadlessUpdateManagedError",
  { organization: Schema.String, onlyStable: Schema.optional(Schema.Boolean) },
) {
  override get message(): string {
    if (this.onlyStable === true) {
      return `${this.organization} only allows stable Noli releases on this machine. Ask your administrator for access.`;
    }
    return `${this.organization} manages Noli updates on this machine. Ask your administrator for the new version.`;
  }
}

class HeadlessUpdateNoPackageError extends Schema.TaggedError<HeadlessUpdateNoPackageError>()(
  "HeadlessUpdateNoPackageError",
  { version: Schema.String, releaseUrl: Schema.String },
) {
  override get message(): string {
    return `Noli ${this.version} has no update package for this machine. Get it from ${this.releaseUrl}`;
  }
}

class HeadlessUpdateVerifyError extends Schema.TaggedError<HeadlessUpdateVerifyError>()(
  "HeadlessUpdateVerifyError",
  { code: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `The downloaded update did not pass verification (${this.code}). Nothing was changed.`;
  }
}

class HeadlessUpdateArchiveError extends Schema.TaggedError<HeadlessUpdateArchiveError>()(
  "HeadlessUpdateArchiveError",
  { code: Schema.String, entry: Schema.NullOr(Schema.String), cause: Schema.Defect() },
) {
  override get message(): string {
    return `The update archive was refused (${this.code}). Nothing was changed.`;
  }
}

class HeadlessUpdateUnresolvedError extends Schema.TaggedError<HeadlessUpdateUnresolvedError>()(
  "HeadlessUpdateUnresolvedError",
  { attempt: UpdateAttempt, recovery: UpdateRecovery },
) {
  override get message(): string {
    return `${recoveryText(this.attempt, this.recovery)}\nNew updates are refused until this attempt is resolved.`;
  }
}

class HeadlessUpdateHealthError extends Schema.TaggedError<HeadlessUpdateHealthError>()(
  "HeadlessUpdateHealthError",
  {
    attempt: UpdateAttempt,
    recovery: UpdateRecovery,
    /** The restart's failure; absent when the server did not report the new version in time. */
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return recoveryText(this.attempt, this.recovery, this.cause);
  }
}

class HeadlessUpdateNoPreviousError extends Schema.TaggedError<HeadlessUpdateNoPreviousError>()(
  "HeadlessUpdateNoPreviousError",
  {},
) {
  override get message(): string {
    return "No previous Noli version is installed to roll back to.";
  }
}

class HeadlessUpdateServiceError extends Schema.TaggedError<HeadlessUpdateServiceError>()(
  "HeadlessUpdateServiceError",
  { version: Schema.String, cause: Schema.Defect(), cliCommand: Schema.optional(Schema.String) },
) {
  override get message(): string {
    const reason = this.cause instanceof Error ? ` ${this.cause.message}` : "";
    return `Switched to Noli ${this.version}, but the service did not restart.${reason} Run: ${this.cliCommand ?? "noli"} service install`;
  }
}

class HeadlessUpdateNotHealthyError extends Schema.TaggedError<HeadlessUpdateNotHealthyError>()(
  "HeadlessUpdateNotHealthyError",
  { version: Schema.String, cliCommand: Schema.optional(Schema.String) },
) {
  override get message(): string {
    return `Switched to Noli ${this.version} and restarted the service, but the server did not report ${this.version} in time. Check: ${this.cliCommand ?? "noli"} service status`;
  }
}

/** Windows only: the update went back to the old version, which still runs. */
class HeadlessUpdateTaskError extends Schema.TaggedError<HeadlessUpdateTaskError>()(
  "HeadlessUpdateTaskError",
  { cause: Schema.Defect(), cliCommand: Schema.optional(Schema.String) },
) {
  override get message(): string {
    const reason = this.cause instanceof Error ? ` ${this.cause.message}` : "";
    const cli = this.cliCommand ?? "noli";
    return `Could not change the Noli service.${reason} Nothing was changed. If you installed the service from a window with administrator rights, run ${cli} service uninstall in one, then ${cli} service install in a normal one.`;
  }
}

class HeadlessUpdateDetachError extends Schema.TaggedError<HeadlessUpdateDetachError>()(
  "HeadlessUpdateDetachError",
  {
    command: Schema.String,
    exitCode: Schema.NullOr(Schema.Number),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.exitCode === null
      ? `Could not start the update with ${this.command}.`
      : `Could not start the update: ${this.command} exited with code ${this.exitCode}.`;
  }
}

type HeadlessUpdateError =
  | HeadlessUpdateManagedError
  | HeadlessUpdateNotInstalledError
  | HeadlessUpdatePackagedError
  | HeadlessUpdateNotCurrentError
  | HeadlessUpdateFeedError
  | HeadlessUpdateRefusedError
  | HeadlessUpdateNoPackageError
  | HeadlessUpdateVerifyError
  | HeadlessUpdateArchiveError
  | VersionFoldersError
  | HeadlessUpdateUnresolvedError
  | HeadlessUpdateHealthError
  | HeadlessUpdateNoPreviousError
  | HeadlessUpdateServiceError
  | HeadlessUpdateNotHealthyError
  | HeadlessUpdateTaskError
  | HeadlessUpdateDetachError;

interface UpdateStatus {
  readonly libDir: string;
  /** The running version, named by its folder. */
  readonly version: string;
  readonly attempt: UpdateAttempt | null;
  /** Set while `attempt` blocks new updates; its message holds the recovery steps. */
  readonly unresolved: HeadlessUpdateUnresolvedError | null;
  /** The version `--rollback` switches to, or null when none is installed. */
  readonly previous: string | null;
}

interface UpdateOffer {
  readonly version: string;
  readonly releaseUrl: string;
  /** Null when the release has no package for this machine. */
  readonly payload: VerifiedOffer | null;
}

export type UpdateStep = "download" | "unpack" | "switch" | "restart" | "health";

interface SwitchResult {
  readonly from: string;
  readonly to: string;
  /** False when no Noli service is installed to restart. */
  readonly restarted: boolean;
}

export class HeadlessUpdate extends Context.Service<
  HeadlessUpdate,
  {
    /** The install and any unresolved attempt, without the network. */
    readonly status: Effect.Effect<UpdateStatus, HeadlessUpdateError>;
    /** The newer release, or null when this is the latest. */
    readonly check: Effect.Effect<UpdateOffer | null, HeadlessUpdateError>;
    readonly install: (
      offer: UpdateOffer,
      onStep: (step: UpdateStep) => Effect.Effect<void>,
    ) => Effect.Effect<
      SwitchResult & { readonly removed: ReadonlyArray<string> },
      HeadlessUpdateError
    >;
    /** Switches `current` to the previous version, clears the attempt and restarts. */
    readonly rollback: (
      onStep: (step: UpdateStep) => Effect.Effect<void>,
    ) => Effect.Effect<SwitchResult, HeadlessUpdateError>;
    /** Clears the attempt and returns it, or null when there was none. */
    readonly resolve: Effect.Effect<UpdateAttempt | null, HeadlessUpdateError>;
    /** For a server that is up: ends the attempt that gave up waiting for it. */
    readonly settleLateStart: Effect.Effect<void>;
    /**
     * What a paired controller sees on `/api/mesh/update`. Never fails: a server that cannot
     * update itself says why.
     */
    readonly meshStatus: Effect.Effect<MeshUpdateStatus>;
    /**
     * `meshStatus` for someone who asked to look now (`?check=1`): starts a release check unless
     * one runs or just ended, and answers without waiting for it.
     */
    readonly meshCheck: Effect.Effect<MeshUpdateStatus>;
    /**
     * Starts `noli update --yes` outside the service's process tree, which a restart kills, and
     * answers as soon as it runs. A running update is answered as it is, not started twice.
     * With `release`, only that version: another offer by then is answered and nothing starts.
     */
    readonly startDetached: (
      release?: string,
    ) => Effect.Effect<MeshUpdateStatus, HeadlessUpdateDetachError>;
  }
>()("noli/update/HeadlessUpdate") {}

/** Streams the payload to `file`, checking size, digest, signature and package magic. */
async function downloadPayload(input: {
  readonly feed: UpdateFeed.UpdateFeed;
  readonly payload: VerifiedOffer;
  readonly version: string;
  readonly file: string;
  readonly signal: AbortSignal;
}): Promise<void> {
  const { platform } = input.payload;
  const verifier = createPayloadVerifier(platform, input.version, input.feed.publicKey);
  const response = await UpdateFeed.feedGet(input.feed, platform.url, platform.size, input.signal);
  const prefix = Buffer.alloc(PACKAGE_PREFIX_BYTES);
  let bytes = 0;
  const handle = await NodeFSP.open(input.file, "wx", 0o600);
  try {
    for await (const chunk of response as AsyncIterable<Buffer>) {
      if (bytes < PACKAGE_PREFIX_BYTES) chunk.copy(prefix, bytes, 0, PACKAGE_PREFIX_BYTES - bytes);
      bytes += chunk.byteLength;
      verifier.update(chunk);
      await handle.write(chunk);
    }
    await handle.sync();
  } catch (error) {
    response.destroy();
    throw error;
  } finally {
    await handle.close();
  }
  verifier.finish();
  checkPackage(input.payload.target, prefix.subarray(0, Math.min(bytes, PACKAGE_PREFIX_BYTES)));
}

const EnvironmentVersion = Schema.Struct({ serverVersion: Schema.String });

interface UpdateOptions extends HealthOptions {
  /** Override running version (tests only; defaults to package.json version). */
  readonly version?: string;
  /** Override install identity (tests only; defaults to the running build's identity). */
  readonly identity?: InstallIdentity;
  /** Runs when a release check has ended and its answer can be read. */
  readonly onCheckEnded?: Effect.Effect<void>;
  /** For the Windows release qualification, which ends an update between its steps. */
  readonly qualify?: (after: "switched" | "registered" | "back") => Effect.Effect<void>;
}

interface HealthOptions {
  readonly healthTimeout: Duration.Input;
  readonly healthInterval: Duration.Input;
}

// Only the update CLI waits here. A server migrating its database owns the directory
// before it publishes its runtime state. A live server on the wrong version is unhealthy.
export const waitForServerVersion = Effect.fn("HeadlessUpdate.waitForServerVersion")(function* (
  reportsVersion: Effect.Effect<boolean>,
  starting: Effect.Effect<boolean>,
  options: HealthOptions,
) {
  const reported = yield* Effect.gen(function* () {
    while (!(yield* reportsVersion)) yield* Effect.sleep(options.healthInterval);
  }).pipe(Effect.timeoutOption(options.healthTimeout));
  if (Option.isSome(reported)) return true;
  return yield* Effect.gen(function* () {
    while (yield* starting) yield* Effect.sleep(options.healthInterval);
    return yield* reportsVersion;
  }).pipe(Effect.timeoutOrElse({ duration: STARTUP_LIMIT, orElse: () => Effect.succeed(false) }));
});

const make = Effect.fn("HeadlessUpdate.make")(function* (options: UpdateOptions) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner.ProcessRunner;
  const userService = yield* UserService.UserService;
  const httpClient = yield* HttpClient.HttpClient;
  const config = yield* ServerConfig.ServerConfig;
  const homeDir = yield* HostProcess.HomeDirectory;
  const executablePath = yield* HostProcess.ExecutablePath;
  const platform = yield* HostProcess.Platform;
  const arch = yield* HostProcess.Architecture;
  const environment = yield* HostProcess.Environment;
  const uid = yield* HostProcess.UserId;
  // Only a server has it; `noli update` runs without one.
  const desktopApp = yield* Effect.serviceOption(DesktopTelemetryReceiver.DesktopTelemetryReceiver);
  const scope = yield* Scope.Scope;
  const runningBuildVersion = options.version ?? packageJson.version;
  const identity = options.identity ?? resolveInstallIdentity(runningBuildVersion);
  const updateChannel = updateChannelOf(runningBuildVersion);
  const releasesUrl = releasesUrlForChannel(updateChannel);
  const { document: policy } = yield* ManagedPolicy.ManagedPolicy;
  const updatesOff = areUpdatesDisabledByPolicy(policy?.limits?.updates, updateChannel);
  const onlyStable =
    policy?.limits?.updates?.mode !== "off" &&
    updateChannel === "canary" &&
    policy?.limits?.updates?.allowNightly === false;
  const assertAllowed =
    policy !== undefined && updatesOff
      ? Effect.fail(
          new HeadlessUpdateManagedError({
            organization: policy.organization,
            onlyStable,
          }),
        )
      : Effect.void;

  const folders = yield* makeVersionFoldersFor(identity);
  const { libDir, windows } = folders;
  const attemptPath = path.join(libDir, ATTEMPT_FILE);

  /** The running version, when this executable is under `~/.local/lib/<channel>/<version>/noli`. */
  const runningVersion = Effect.gen(function* () {
    const executable = yield* fs
      .realPath(executablePath)
      .pipe(Effect.orElseSucceed(() => executablePath));
    if (!identity.isCanary && UserService.isPackageExecutable(executable)) {
      return yield* new HeadlessUpdatePackagedError({ executablePath: executable });
    }
    const version = yield* folders.versionOf(executable);
    if (version === null) {
      return yield* new HeadlessUpdateNotInstalledError({
        executablePath: executable,
        windows,
        headlessLibDirName: identity.headlessLibDirName,
        releasesUrl,
      });
    }
    return version;
  });

  const writeAttempt = Effect.fn("HeadlessUpdate.writeAttempt")(
    function* (attempt: UpdateAttempt) {
      const written = { ...attempt, updatedAt: DateTime.formatIso(yield* DateTime.now) };
      const contents = yield* encodeAttempt(written);
      yield* writeFileStringAtomically({ filePath: attemptPath, contents: `${contents}\n` }).pipe(
        Effect.provideService(FileSystem.FileSystem, fs),
        Effect.provideService(Path.Path, path),
      );
      return written;
    },
    Effect.mapError(fileError("write", attemptPath)),
  );

  const clearAttempt = fs
    .remove(attemptPath, { force: true })
    .pipe(Effect.mapError(fileError("remove", attemptPath)));

  const updaterRuns = ({ pid, updatedAt }: UpdateAttempt) =>
    folders.stillRuns(
      pid,
      Option.match(DateTime.make(updatedAt), { onNone: () => 0, onSome: DateTime.toEpochMillis }),
    );

  /** The attempt on disk; an unfinished one whose process is gone becomes `interrupted`. */
  const readAttempt = Effect.gen(function* () {
    const text = yield* fs.readFileString(attemptPath).pipe(
      Effect.asSome,
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed(Option.none<string>()),
      ),
      Effect.mapError(fileError("read", attemptPath)),
    );
    if (Option.isNone(text)) return null;
    const attempt = yield* decodeAttempt(text.value).pipe(
      Effect.mapError(fileError("read", attemptPath)),
    );
    if (attempt.phase === "health_failed" || attempt.phase === "interrupted") return attempt;
    if (attempt.pid !== process.pid && updaterRuns(attempt)) {
      return yield* new HeadlessUpdateBusyError({ pid: attempt.pid });
    }
    return yield* writeAttempt({ ...attempt, phase: "interrupted" });
  });

  const recoveryFor = Effect.fn("HeadlessUpdate.recoveryFor")(function* (attempt: UpdateAttempt) {
    const directory = path.dirname(config.dbPath);
    const prefix = `${path.basename(config.dbPath)}.pre-migration-v`;
    const started = Option.match(DateTime.make(attempt.startedAt), {
      onNone: () => Number.POSITIVE_INFINITY,
      onSome: DateTime.toEpochMillis,
    });
    let backupPath: string | null = null;
    for (const name of yield* fs.readDirectory(directory).pipe(Effect.orElseSucceed(() => []))) {
      if (!name.startsWith(prefix) || !COPY_MIGRATION_ID.test(name.slice(prefix.length))) continue;
      const candidate = path.join(directory, name);
      const modified = (yield* fs.stat(candidate).pipe(Effect.option)).pipe(
        Option.flatMap((info) => info.mtime),
      );
      // An older copy predates this attempt; restoring it would lose data written since.
      if (Option.isSome(modified) && modified.value.getTime() >= started) backupPath = candidate;
    }
    return {
      platform,
      previousExecutable: folders.executable(attempt.from),
      executable: folders.executable(attempt.to),
      baseDir: config.baseDir,
      databasePath: config.dbPath,
      backupPath,
      isCanary: identity.isCanary,
    };
  });

  const unresolved = (attempt: UpdateAttempt) =>
    recoveryFor(attempt).pipe(
      Effect.map((recovery) => new HeadlessUpdateUnresolvedError({ attempt, recovery })),
    );

  const previousVersion = Effect.fn("HeadlessUpdate.previousVersion")(function* (
    current: string | null,
    attempt: UpdateAttempt | null,
  ) {
    const installed = yield* folders.installed;
    const before = attempt === null ? null : goesBack(attempt) ? attempt.to : attempt.from;
    if (before !== null && installed.includes(before)) return before;
    return (
      installed
        .filter((name) => current === null || semverOrder(name, current) < 0)
        .toSorted(semverOrder)
        .at(-1) ?? null
    );
  });

  // Windows must not take a failed look for "no service": the task would keep the old version's path.
  const serviceManaged =
    userService.task === undefined
      ? userService.status.pipe(
          Effect.map((status) => status.unit === "managed"),
          Effect.orElseSucceed(() => false),
        )
      : userService.task.managed.pipe(
          Effect.mapError(
            (cause) => new HeadlessUpdateTaskError({ cause, cliCommand: identity.cliCommand }),
          ),
        );
  const serviceInstalled = serviceManaged.pipe(Effect.orElseSucceed(() => false));

  /** Where the task and `current` can name two versions, one that runs is not enough to be done. */
  const followsCurrent = (version: string) =>
    windows
      ? folders.readCurrent.pipe(Effect.map((current) => current === version))
      : Effect.succeed(true);

  const reportsVersion = Effect.fn("HeadlessUpdate.reportsVersion")(
    function* (version: string) {
      const running = yield* readLiveServerRuntimeState(config.serverRuntimeStatePath);
      if (Option.isNone(running)) return false;
      const descriptor = yield* httpClient
        .get(`${running.value.origin}/.well-known/noli/environment`)
        .pipe(
          Effect.flatMap(HttpClientResponse.filterStatusOk),
          Effect.flatMap(HttpClientResponse.schemaBodyJson(EnvironmentVersion)),
        );
      return descriptor.serverVersion === version;
    },
    Effect.provideService(FileSystem.FileSystem, fs),
    Effect.timeout(Duration.seconds(5)),
    Effect.orElseSucceed(() => false),
  );

  const starting = readLiveServerRuntimeState(config.serverRuntimeStatePath).pipe(
    Effect.provideService(FileSystem.FileSystem, fs),
    Effect.map(
      (state) => Option.isNone(state) && isServerOwnershipHeld(config.serverRuntimeStatePath),
    ),
    Effect.orElseSucceed(() => false),
  );
  const waitForVersion = (version: string) =>
    waitForServerVersion(reportsVersion(version), starting, options);

  /**
   * The unresolved attempt. One whose version is up after all is over; only a holder of the
   * update lock removes its file, which may be a newer update's by now.
   */
  const openAttempt = Effect.gen(function* () {
    const attempt = yield* readAttempt;
    const over =
      attempt !== null &&
      (yield* followsCurrent(attempt.to)) &&
      (yield* reportsVersion(attempt.to));
    return over ? null : attempt;
  });

  /** Records `health_failed` and fails with the steps out of it. */
  const healthFailed = Effect.fn("HeadlessUpdate.healthFailed")(function* (
    attempt: UpdateAttempt,
    cause?: unknown,
  ) {
    const failed = yield* writeAttempt({ ...attempt, phase: "health_failed" });
    const recovery = yield* recoveryFor(failed);
    return yield* new HeadlessUpdateHealthError({
      attempt: failed,
      recovery,
      ...(cause === undefined ? {} : { cause }),
    });
  });

  const configuredFeed = (version: string) =>
    Effect.try({
      try: () => UpdateFeed.configuredFeed(version, environment),
      catch: feedFailure,
    });

  const status: HeadlessUpdate["Service"]["status"] = Effect.gen(function* () {
    const version = yield* runningVersion;
    const attempt = yield* openAttempt;
    const previous = yield* previousVersion((yield* folders.readCurrent) ?? version, attempt);
    const unresolvedError = attempt === null ? null : yield* unresolved(attempt);
    return { libDir, version, attempt, unresolved: unresolvedError, previous };
  }).pipe(Effect.withSpan("HeadlessUpdate.status"));

  const discover = Effect.fn("HeadlessUpdate.discover")(function* (version: string) {
    const feed = yield* configuredFeed(version);
    const target = currentUpdateTarget(platform, arch, "server");
    const found = yield* Effect.tryPromise({
      try: () => UpdateFeed.discoverRelease(feed, version, target),
      catch: feedFailure,
    });
    if (found === null) return null;
    return {
      version: found.release.version,
      releaseUrl: found.release.releaseUrl,
      payload: found.payload,
    };
  });

  const check: HeadlessUpdate["Service"]["check"] = assertAllowed.pipe(
    Effect.andThen(runningVersion),
    Effect.flatMap(discover),
    Effect.withSpan("HeadlessUpdate.check"),
  );

  // Untraced: it runs inside `install`'s span, under the lock.
  const newAttempt = Effect.fnUntraced(function* (from: string, to: string) {
    const startedAt = DateTime.formatIso(yield* DateTime.now);
    return yield* writeAttempt({
      schema: 1,
      attemptId: NodeCrypto.randomUUID(),
      from,
      to,
      phase: "swapping",
      pid: process.pid,
      startedAt,
      updatedAt: startedAt,
    });
  });

  const installLocked = Effect.fnUntraced(function* (
    from: string,
    offer: UpdateOffer,
    onStep: (step: UpdateStep) => Effect.Effect<void>,
  ) {
    // An unresolved attempt comes first: after a failed swap `current` is the new version.
    const existing = yield* openAttempt;
    if (existing !== null) {
      const blocked = yield* unresolved(existing);
      return yield* blocked;
    }
    yield* clearAttempt;
    const current = yield* folders.readCurrent;
    if (current !== from) {
      return yield* new HeadlessUpdateNotCurrentError({
        version: from,
        current,
        windows,
        headlessLibDirName: identity.headlessLibDirName,
        cliCommand: identity.cliCommand,
        windowsCliCommand: identity.windowsCliCommand,
      });
    }
    const payload = offer.payload;
    if (payload === null) {
      return yield* new HeadlessUpdateNoPackageError({
        version: offer.version,
        releaseUrl: offer.releaseUrl,
      });
    }
    const to = offer.version;
    yield* Effect.annotateCurrentSpan({ from, to });
    const feed = yield* configuredFeed(from);
    const partial = path.join(libDir, `${to}.partial`);
    const archive = path.join(partial, payload.platform.name);
    const top = payload.platform.name.slice(0, windows ? -".zip".length : -".tar.gz".length);

    yield* Effect.gen(function* () {
      yield* fs.remove(partial, { recursive: true, force: true });
      yield* fs.makeDirectory(partial, { recursive: true, mode: 0o700 });
    }).pipe(Effect.mapError(fileError("prepare", partial)));
    yield* Effect.gen(function* () {
      yield* onStep("download");
      yield* Effect.tryPromise({
        try: (signal) =>
          downloadPayload({
            feed,
            payload,
            version: to,
            file: archive,
            signal: AbortSignal.any([signal, AbortSignal.timeout(DOWNLOAD_TIMEOUT_MS)]),
          }),
        catch: (cause) =>
          isUpdateManifestError(cause)
            ? new HeadlessUpdateVerifyError({ code: cause.code, cause })
            : feedFailure(cause),
      });
      yield* onStep("unpack");
      const unpacked = yield* Effect.tryPromise({
        try: () =>
          windows
            ? extractUpdateZip(archive, partial, (name) => name === top, WINDOWS_ARCHIVE_LIMITS)
            : extractUpdateArchive(archive, partial, (name) => name === top),
        catch: (cause) =>
          isUpdateArchiveError(cause)
            ? new HeadlessUpdateArchiveError({ code: cause.code, entry: cause.path, cause })
            : new HeadlessUpdateFileError({ operation: "unpack", path: archive, cause }),
      });
      yield* checkVersion(path.join(unpacked, folders.program), to).pipe(
        Effect.provideService(ProcessRunner.ProcessRunner, runner),
      );
      yield* folders.place(unpacked, to);
    }).pipe(
      Effect.ensuring(fs.remove(partial, { recursive: true, force: true }).pipe(Effect.ignore)),
    );

    const service = yield* serviceManaged;
    const swapping = yield* newAttempt(from, to);
    yield* onStep("switch");
    yield* folders.switchTo(to);
    yield* options.qualify?.("switched") ?? Effect.void;
    if (!service) {
      yield* clearAttempt;
      return { from, to, restarted: false, removed: yield* folders.prune([from, to]) };
    }
    if (userService.task !== undefined) {
      yield* userService.task
        .register(folders.executable(to))
        .pipe(
          Effect.catch((cause) =>
            folders
              .switchTo(from)
              .pipe(
                Effect.andThen(clearAttempt),
                Effect.andThen(
                  new HeadlessUpdateTaskError({ cause, cliCommand: identity.cliCommand }),
                ),
              ),
          ),
        );
      yield* options.qualify?.("registered") ?? Effect.void;
    }

    const restarting = yield* writeAttempt({ ...swapping, phase: "restarting" });
    yield* onStep("restart");
    yield* userService.restart.pipe(Effect.catch((cause) => healthFailed(restarting, cause)));
    const checking = yield* writeAttempt({ ...restarting, phase: "health_check" });
    yield* onStep("health");
    if (!(yield* waitForVersion(to))) return yield* healthFailed(checking);
    yield* clearAttempt;
    return { from, to, restarted: true, removed: yield* folders.prune([from, to]) };
  });

  const install = Effect.fn("HeadlessUpdate.install")(function* (
    offer: UpdateOffer,
    onStep: (step: UpdateStep) => Effect.Effect<void>,
  ) {
    yield* assertAllowed;
    const from = yield* runningVersion;
    return yield* folders.withLock(offer.version, installLocked(from, offer, onStep));
  });

  const rollback = Effect.fn("HeadlessUpdate.rollback")(function* (
    onStep: (step: UpdateStep) => Effect.Effect<void>,
  ) {
    const running = yield* runningVersion;
    const attempt = yield* readAttempt;
    const from = (yield* folders.readCurrent) ?? running;
    const to = yield* previousVersion(from, attempt);
    if (to === null) return yield* new HeadlessUpdateNoPreviousError();
    yield* Effect.annotateCurrentSpan({ from, to });
    return yield* folders.withLock(
      to,
      Effect.gen(function* () {
        const service = yield* serviceManaged;
        const task = service ? userService.task : undefined;
        yield* onStep("switch");
        if (task !== undefined) {
          // Kept until the task and `current` name the same version and the old server has ended.
          // Also over a failed update's: the newer server, still up, would call that one over.
          const left =
            from !== to || attempt === null
              ? from
              : attempt.from === to
                ? attempt.to
                : attempt.from;
          yield* newAttempt(left, to);
          yield* task
            .register(folders.executable(to))
            .pipe(
              Effect.catch((cause) =>
                (attempt === null ? clearAttempt : writeAttempt(attempt)).pipe(
                  Effect.andThen(
                    new HeadlessUpdateTaskError({ cause, cliCommand: identity.cliCommand }),
                  ),
                ),
              ),
            );
          yield* options.qualify?.("back") ?? Effect.void;
        }
        yield* folders.switchTo(to);
        if (task === undefined) yield* clearAttempt;
        if (!service) return { from, to, restarted: false };
        yield* onStep("restart");
        // Install, not restart: after `launchctl bootout` the agent must be bootstrapped again.
        yield* (task === undefined ? userService.install : userService.restart).pipe(
          Effect.mapError(
            (cause) =>
              new HeadlessUpdateServiceError({
                version: to,
                cause,
                cliCommand: identity.cliCommand,
              }),
          ),
        );
        if (task !== undefined) yield* clearAttempt;
        yield* onStep("health");
        if (!(yield* waitForVersion(to))) {
          return yield* new HeadlessUpdateNotHealthyError({
            version: to,
            cliCommand: identity.cliCommand,
          });
        }
        return { from, to, restarted: true };
      }),
    );
  });

  const resolve: HeadlessUpdate["Service"]["resolve"] = Effect.gen(function* () {
    const running = yield* runningVersion;
    // An unreadable attempt is still the user's to clear.
    const attempt = readAttempt.pipe(
      Effect.catchTags({ HeadlessUpdateFileError: () => Effect.succeed(null) }),
    );
    return yield* folders.withLock(
      running,
      Effect.gen(function* () {
        const cleared = yield* attempt;
        if (userService.task !== undefined && (yield* serviceManaged)) {
          const current = yield* folders.readCurrent;
          if (current === null) {
            return yield* new HeadlessUpdateNotCurrentError({
              version: running,
              current,
              windows,
              headlessLibDirName: identity.headlessLibDirName,
              cliCommand: identity.cliCommand,
              windowsCliCommand: identity.windowsCliCommand,
            });
          }
          yield* userService.task
            .register(folders.executable(current))
            .pipe(
              Effect.mapError(
                (cause) => new HeadlessUpdateTaskError({ cause, cliCommand: identity.cliCommand }),
              ),
            );
        }
        yield* clearAttempt;
        return cleared;
      }),
    );
  }).pipe(Effect.withSpan("HeadlessUpdate.resolve"));

  /** What the release checks last found. A failed one keeps the offer and time before it. */
  let known:
    | {
        readonly offer: UpdateOffer | null;
        readonly checkedAt: number | undefined;
        readonly endedAt: number;
        readonly until: number;
        readonly error: MeshUpdateStatus["checkError"];
      }
    | undefined;
  /** The one check that runs. `asked` once someone asked for it and follows it by asking again. */
  let checking: { readonly done: Deferred.Deferred<void>; asked: boolean } | undefined;
  /** The update this server started; it restarts, and forgets it, once the update switches. */
  let requested: { readonly to: string; readonly at: number; locked: boolean } | undefined;
  /** The install the desktop app was asked for, and what it had said before that. */
  let desktopRequest:
    | { to: string; at: number; before: DesktopAppUpdateStatus | undefined }
    | undefined;
  /** The check the desktop app was asked for, and what it had said before that. */
  let desktopCheck:
    | { readonly at: number; readonly before: DesktopAppUpdateStatus; readonly sent: boolean }
    | undefined;
  const startPermit = yield* Semaphore.make(1);

  // It compares against this build's version, so a server that cannot update itself still names
  // the release.
  const releaseCheck = Effect.gen(function* () {
    const found = yield* Effect.result(discover(runningBuildVersion));
    const now = yield* Clock.currentTimeMillis;
    if (Result.isSuccess(found)) {
      const until = now + OFFER_TTL_MS;
      known = { offer: found.success, checkedAt: now, endedAt: now, until, error: undefined };
      return;
    }
    const { failure } = found;
    const feed = failure._tag === "HeadlessUpdateFeedError" ? failure : null;
    const wait = Math.min(feed?.retryAfterMs ?? 0, MAX_RETRY_AFTER_MS);
    known = {
      offer: known?.offer ?? null,
      checkedAt: known?.checkedAt,
      endedAt: now,
      until: now + Math.max(OFFER_RETRY_MS, wait),
      error: {
        code: feed === null ? "refused" : UpdateFeed.checkFailureCode(feed.code),
        ...(wait > 0 ? { retryAt: now + wait } : {}),
      },
    };
  });

  /** Runs in the server's scope: a caller that goes away does not end it for the others. */
  const startCheck = (asked: boolean) =>
    Effect.suspend(() => {
      // Two callers can get here at once; nothing yields between this look and the claim below.
      if (checking !== undefined) {
        checking.asked ||= asked;
        return Effect.void;
      }
      const done = Deferred.makeUnsafe<void>();
      checking = { done, asked };
      return releaseCheck.pipe(
        Effect.interruptible,
        Effect.ensuring(
          Effect.suspend(() => {
            checking = undefined;
            return Deferred.succeed(done, undefined);
          }),
        ),
        Effect.andThen(options.onCheckEnded ?? Effect.void),
        Effect.forkIn(scope),
        Effect.asVoid,
      );
    }).pipe(Effect.uninterruptible);

  const checkedRecently = (
    now: number,
    endedAt: number | null | undefined,
    retryAt: number | null | undefined,
  ) =>
    // A clock set back since then says nothing about how long ago it was.
    typeof endedAt === "number" &&
    now >= endedAt &&
    (now - endedAt < CHECK_GAP_MS || (typeof retryAt === "number" && now < retryAt));

  const requestCheck = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const recent = checkedRecently(now, known?.endedAt, known?.error?.retryAt);
    if (checking !== undefined || !recent) yield* startCheck(true);
  });

  /**
   * The release checks as a status shows them. An answer that is still fresh costs none. A stale
   * one waits for a new check, which older controllers need: they do not ask again soon. While a
   * check someone asked for runs, nobody waits.
   */
  const release = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    // Also when the clock was set back since: `until` then says nothing.
    const stale = known === undefined || now >= known.until || now < known.endedAt;
    if (checking === undefined && stale) yield* startCheck(false);
    if (checking !== undefined && !checking.asked) yield* Deferred.await(checking.done);
    return {
      offer: known?.offer ?? null,
      fields: {
        checking: checking !== undefined,
        ...(known?.checkedAt === undefined ? {} : { checkedAt: known.checkedAt }),
        ...(known?.error === undefined ? {} : { checkError: known.error }),
      },
    };
  });

  const storedAttempt = fs
    .readFileString(attemptPath)
    .pipe(Effect.option, Effect.map(Option.flatMap(decodeAttemptOption)));
  const hasEnded = (attempt: UpdateAttempt) =>
    attempt.phase === "health_failed" || attempt.phase === "interrupted" || !updaterRuns(attempt);

  /**
   * Finishes an ended attempt for the version this server runs, as its own updater would have.
   * Left on disk, it would come back with its database copy, by then old, the next time the
   * server is down.
   */
  const settleLateStart: HeadlessUpdate["Service"]["settleLateStart"] = Effect.gen(function* () {
    const running = yield* runningVersion;
    const over = storedAttempt.pipe(
      Effect.map(Option.filter((attempt) => hasEnded(attempt) && attempt.to === running)),
    );
    if (Option.isNone(yield* over) || !(yield* followsCurrent(running))) return;
    yield* folders.withLock(
      running,
      Effect.gen(function* () {
        const attempt = yield* over;
        if (Option.isNone(attempt) || !(yield* followsCurrent(running))) return;
        yield* clearAttempt;
        // `install.sh` may have switched to another version that waits for a restart.
        if ((yield* folders.readCurrent) !== running) return;
        yield* folders.prune([attempt.value.from, attempt.value.to]);
      }),
    );
  }).pipe(Effect.ignore, Effect.withSpan("HeadlessUpdate.settleLateStart"));

  /**
   * The running or unresolved update. An update this server started that ended before switching
   * versions reads as `failed`.
   */
  const progress = Effect.fnUntraced(function* (running: string) {
    const attempt = yield* storedAttempt;
    if (Option.isSome(attempt)) {
      const { phase, to } = attempt.value;
      const ended = hasEnded(attempt.value);
      if (!ended || to !== running || !(yield* followsCurrent(running))) {
        requested = undefined;
        return { phase: ended && phase !== "health_failed" ? "interrupted" : phase, to };
      }
    }
    // This server holds the lock only to settle an ended attempt; an update is its own process.
    const holder = Option.filter(yield* folders.lockHolder, (lock) => lock.pid !== process.pid);
    if (Option.isSome(holder)) {
      if (requested !== undefined) requested.locked = true;
      return { phase: "downloading", to: holder.value.to };
    }
    if (requested === undefined) return null;
    const now = yield* Clock.currentTimeMillis;
    return {
      phase: !requested.locked && now - requested.at < START_GRACE_MS ? "starting" : "failed",
      to: requested.to,
    };
  });

  /** The desktop app was asked for a check and has said nothing since. */
  const awaitsDesktopCheck = (app: DesktopAppUpdateStatus, now: number) =>
    desktopCheck?.before === app &&
    desktopCheck.sent &&
    now >= desktopCheck.at &&
    now - desktopCheck.at < DESKTOP_CHECK_GRACE_MS;

  /** What the desktop app said last, or what it was asked for and has not reported yet. */
  const desktopAppUpdate = Effect.gen(function* () {
    const said = Option.isNone(desktopApp)
      ? Option.none<DesktopAppUpdateStatus>()
      : yield* desktopApp.value.appUpdate;
    if (Option.isNone(said)) return null;
    const now = yield* Clock.currentTimeMillis;
    const awaited = awaitsDesktopCheck(said.value, now);
    // Asked, and the app never reacted: what it said before is no answer to that.
    const ignored = desktopCheck?.before === said.value && !awaited;
    const app: DesktopAppUpdateStatus = {
      ...said.value,
      checking: said.value.checking || awaited,
      ...(ignored ? { checkError: { code: "not_run", retryAt: null } } : {}),
    };
    const asked = desktopRequest;
    if (asked === undefined) return app;
    if ((said.value !== asked.before && app.attempt !== null) || app.offer !== asked.to) {
      desktopRequest = undefined;
      return app;
    }
    const phase = now - asked.at < START_GRACE_MS ? "starting" : "failed";
    return { ...app, attempt: { phase, to: asked.to } };
  });

  const askDesktopApp = Effect.fnUntraced(function* (to: string) {
    if (Option.isNone(desktopApp)) return;
    const before = Option.getOrUndefined(yield* desktopApp.value.appUpdate);
    yield* desktopApp.value
      .installAppUpdate(to)
      .pipe(
        Effect.mapError(
          (cause) =>
            new HeadlessUpdateDetachError({ command: "desktop app", exitCode: null, cause }),
        ),
      );
    desktopRequest = { to, at: yield* Clock.currentTimeMillis, before };
  });

  /** Asks the desktop app for a check, unless one runs, just ended, or GitHub said to wait. */
  const askDesktopCheck = Effect.gen(function* () {
    if (Option.isNone(desktopApp)) return yield* requestCheck;
    const said = yield* desktopApp.value.appUpdate;
    // Until its app says something, this server names the release from its own check.
    if (Option.isNone(said)) return yield* requestCheck;
    const app = said.value;
    const now = yield* Clock.currentTimeMillis;
    if (app.checking || awaitsDesktopCheck(app, now)) return;
    if (checkedRecently(now, app.checkEndedAt, app.checkError?.retryAt)) return;
    const sent = yield* Effect.result(desktopApp.value.checkAppUpdate);
    desktopCheck = { at: now, before: app, sent: Result.isSuccess(sent) };
  });

  const meshStatus: HeadlessUpdate["Service"]["meshStatus"] = Effect.gen(function* () {
    const base = { v: 1, version: runningBuildVersion, checking: false };
    if (updatesOff) {
      return { ...base, canUpdate: false, reason: "managed", checkError: { code: "off" } };
    }
    // The controller shows why only when there is a newer release, so every refusal names it.
    const cannot = (reason: string) =>
      release.pipe(
        Effect.map(({ offer, fields }): MeshUpdateStatus => ({
          ...base,
          canUpdate: false,
          reason,
          ...(offer === null ? {} : { offer: { version: offer.version } }),
          ...fields,
        })),
      );
    // The desktop app updates the server it bundles, and says how that stands.
    if (config.mode === "desktop") {
      const app = yield* desktopAppUpdate;
      if (app === null) return yield* cannot("desktop");
      const known = {
        ...base,
        desktop: true,
        ...(app.offer === null ? {} : { offer: { version: app.offer } }),
        ...(app.attempt === null ? {} : { attempt: app.attempt }),
        checking: app.checking,
        ...(app.checkedAt === null ? {} : { checkedAt: app.checkedAt }),
        ...(app.checkError === null
          ? {}
          : {
              checkError: {
                code: app.checkError.code,
                ...(app.checkError.retryAt === null ? {} : { retryAt: app.checkError.retryAt }),
              },
            }),
      };
      if (app.attempt !== null && app.attempt.phase !== "failed") {
        return meshUpdateRunning({ ...known, canUpdate: true })
          ? { ...known, canUpdate: true }
          : { ...known, canUpdate: false, reason: "unresolved" };
      }
      return app.canInstall
        ? { ...known, canUpdate: true }
        : { ...known, canUpdate: false, reason: "desktop" };
    }
    if (platform !== "linux" && platform !== "darwin" && !windows) {
      return yield* cannot("unsupported_platform");
    }
    const running = yield* Effect.result(runningVersion);
    if (Result.isFailure(running)) {
      return yield* cannot(
        running.failure._tag === "HeadlessUpdatePackagedError"
          ? "package_manager"
          : "not_installed",
      );
    }
    yield* settleLateStart;
    const attempt = yield* progress(running.success);
    if (attempt !== null && attempt.phase !== "failed") {
      const status: MeshUpdateStatus = { ...base, canUpdate: true, attempt };
      return meshUpdateRunning(status) ? status : { ...(yield* cannot("unresolved")), attempt };
    }
    if (!(yield* serviceInstalled)) return yield* cannot("no_service");
    const { offer, fields } = yield* release;
    const packaged = offer === null || offer.payload !== null;
    return {
      ...base,
      ...(packaged ? { canUpdate: true } : { canUpdate: false, reason: "no_package" }),
      ...(attempt === null ? {} : { attempt }),
      ...(offer === null ? {} : { offer: { version: offer.version } }),
      ...fields,
    };
  }).pipe(Effect.withSpan("HeadlessUpdate.meshStatus"));

  const meshCheck: HeadlessUpdate["Service"]["meshCheck"] = Effect.suspend(() => {
    if (updatesOff) return Effect.void;
    return config.mode === "desktop" ? askDesktopCheck : requestCheck;
  }).pipe(Effect.andThen(meshStatus), Effect.withSpan("HeadlessUpdate.meshCheck"));

  /**
   * On Linux systemd-run puts the update in a transient unit of its own. On macOS a one-shot job is
   * bootstrapped from a plist: `launchctl submit` keeps its job alive, so a failed update would
   * run again and again.
   */
  const detachCommand = Effect.fn("HeadlessUpdate.detachCommand")(function* (
    attemptId: string,
    programArguments: ReadonlyArray<string>,
  ) {
    if (platform !== "darwin") {
      return {
        command: "systemd-run",
        args: [
          "--user",
          `--unit=${identity.systemdUpdatePrefix}${attemptId}`,
          "--collect",
          "--quiet",
          "--",
          ...programArguments,
        ],
      };
    }
    const domain = `gui/${uid}`;
    const launchdJobPrefix = identity.launchdUpdatePrefix;
    const jobsDir = path.join(libDir, LAUNCHD_JOBS_DIR);
    // Earlier jobs have ended (no update runs now) but stay loaded until booted out.
    for (const name of yield* fs.readDirectory(jobsDir).pipe(Effect.orElseSucceed(() => []))) {
      if (!name.startsWith(launchdJobPrefix) || !name.endsWith(".plist")) continue;
      yield* runner
        .run({
          command: "launchctl",
          args: ["bootout", `${domain}/${name.slice(0, -".plist".length)}`],
          timeout: Duration.seconds(30),
        })
        .pipe(Effect.ignore);
      yield* fs.remove(path.join(jobsDir, name), { force: true }).pipe(Effect.ignore);
    }
    const label = `${launchdJobPrefix}${attemptId}`;
    const plistPath = path.join(jobsDir, `${label}.plist`);
    yield* fs.makeDirectory(jobsDir, { recursive: true, mode: 0o700 }).pipe(
      Effect.andThen(
        fs.writeFileString(
          plistPath,
          UserService.renderLaunchdJob({
            label,
            programArguments,
            environmentPath: environment.PATH ?? "/usr/bin:/bin",
            logPath: path.join(homeDir, "Library", "Logs", `${launchdJobPrefix}log`),
          }),
          { mode: 0o600 },
        ),
      ),
      Effect.mapError(
        (cause) => new HeadlessUpdateDetachError({ command: "launchctl", exitCode: null, cause }),
      ),
    );
    return { command: "launchctl", args: ["bootstrap", domain, plistPath] };
  });

  /** Runs `noli update --yes` where a restart of the service does not end it. */
  const detach = Effect.fnUntraced(function* (release: string) {
    // The job does not inherit a configured home set only on the service.
    const update = ["update", "--yes", "--release", release, "--base-dir", config.baseDir];
    if (userService.task !== undefined) {
      const current = (yield* folders.readCurrent) ?? runningBuildVersion;
      return yield* userService.task
        .runOnce(folders.executable(current), update)
        .pipe(
          Effect.mapError(
            (cause) =>
              new HeadlessUpdateDetachError({ command: "schtasks", exitCode: null, cause }),
          ),
        );
    }
    const { command, args } = yield* detachCommand(NodeCrypto.randomUUID(), [
      path.join(folders.currentPath, "noli"),
      ...update,
    ]);
    const result = yield* runner
      .run({ command, args, timeout: Duration.seconds(30) })
      .pipe(
        Effect.mapError(
          (cause) => new HeadlessUpdateDetachError({ command, exitCode: null, cause }),
        ),
      );
    if (result.code !== 0) {
      return yield* new HeadlessUpdateDetachError({
        command,
        exitCode: result.code === null ? null : Number(result.code),
      });
    }
  });

  const startUpdate = Effect.fnUntraced(function* (release: string | undefined) {
    // The last try failed, perhaps because the release it named is no longer the latest.
    if (requested !== undefined && known !== undefined) {
      known = { ...known, until: known.error?.retryAt ?? 0 };
    }
    const status = yield* meshStatus;
    if (!status.canUpdate || meshUpdateRunning(status) || status.offer === undefined) {
      return status;
    }
    const to = status.offer.version;
    if (release !== undefined && release !== to) return status;
    if (status.desktop === true) {
      yield* askDesktopApp(to);
      return { ...status, attempt: { phase: "starting", to } };
    }
    yield* detach(to);
    requested = { to, at: yield* Clock.currentTimeMillis, locked: false };
    return { ...status, attempt: { phase: "starting", to } };
  });
  const startDetached: HeadlessUpdate["Service"]["startDetached"] = (release) =>
    startUpdate(release).pipe(
      startPermit.withPermits(1),
      Effect.withSpan("HeadlessUpdate.startDetached"),
    );

  return HeadlessUpdate.of({
    status,
    check,
    install,
    rollback,
    resolve,
    settleLateStart,
    meshStatus,
    meshCheck,
    startDetached,
  });
});

export const layer = (
  options: UpdateOptions = { healthTimeout: HEALTH_TIMEOUT, healthInterval: Duration.seconds(1) },
) => Layer.effect(HeadlessUpdate, make(options));

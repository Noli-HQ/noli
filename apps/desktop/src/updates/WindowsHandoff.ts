// oxlint-disable effecttsgo/node-builtin-import -- Starts the helper process that replaces the app after it quits.
// oxlint-disable effecttsgo/global-timers -- The helper's deadlines run in promise code at the adapter boundary.
/** The app's side of a Windows update: prepares the installer and hands over to the helper. */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { listFiles } from "@noli/shared/folderContents";
import { msg } from "gt-i18n";

import { m } from "../i18n/messages.ts";
import { withoutAsar } from "./UpdateAsar.ts";
import type { UpdateInstall } from "./UpdateChannel.ts";
import { failHandoff, installError, type Replacement } from "./UpdateInstall.ts";
import {
  type Attempt,
  DOCS_URL,
  INSTALLER_PREFIX,
  type Journal,
  type LockedJournal,
} from "./UpdateJournal.ts";
import {
  electronEnv,
  HELPER_PROGRAM,
  HELPER_SCRIPT,
  missingSpace,
  retryBusy,
} from "./WindowsInstall.ts";
import type { AppMessage, HelperMessage } from "./WindowsUpdateHelper.ts";

const PREPARE_MS = 60_000;
const TAKE_OVER_MS = 15_000;
const EXIT_MS = 5_000;
/** The new version unpacks to about the old one's size; this leaves room for it to grow. */
const GROWTH = 1.25;

/**
 * Moves the verified installer out of staging, which is cleared before the helper runs it, and
 * checks that every volume can hold its part: a full disk midway is the likeliest failure.
 */
export async function placeInstaller(
  staged: string,
  journal: Journal,
  install: UpdateInstall,
  payloadBytes: number,
): Promise<Replacement> {
  const installed = await withoutAsar(() => listFiles(install.root));
  const appBytes = [...installed.values()].reduce((sum, size) => sum + size, 0) * GROWTH;
  const missing = await missingSpace([
    { folder: journal.path, bytes: appBytes + payloadBytes },
    { folder: install.root, bytes: appBytes },
    // The installer unpacks here first and keeps the old version here until it is done.
    { folder: NodeOS.tmpdir(), bytes: appBytes + payloadBytes },
  ]);
  if (missing !== null) {
    const megabytes = String(Math.ceil(missing / 1024 ** 2));
    throw installError(
      "install",
      m(msg`Not enough free disk space for this update. Free at least ${{ megabytes }} MB more.`),
    );
  }
  const path = NodePath.join(
    journal.path,
    `${INSTALLER_PREFIX}${NodeCrypto.randomBytes(6).toString("hex")}.exe`,
  );
  await retryBusy(() => NodeFSP.rename(staged, path));
  return { path, discard: () => NodeFSP.rm(path, { force: true }) };
}

export interface HelperHandover {
  readonly lock: LockedJournal;
  readonly attempt: Attempt;
  readonly journal: Journal;
  /** The folder the journal is kept under. */
  readonly data: string;
  readonly install: UpdateInstall;
  readonly installer: string;
  readonly switches: ReadonlyArray<string>;
  readonly env: NodeJS.ProcessEnv;
  readonly pid: number;
  readonly arch: string;
  readonly isCanary?: boolean | undefined;
}

/**
 * Starts the helper and returns once it holds the journal's lock: the app may quit then. On any
 * failure nothing was replaced, the app stays open, and the attempt is cleared or left for review.
 */
export async function handOver(input: HelperHandover): Promise<void> {
  const { attempt, install, journal } = input;
  const backup = attempt.backup_path;
  const program = NodePath.join(backup, HELPER_PROGRAM);
  const original = NodePath.join(backup, NodePath.basename(install.executable));
  let child: NodeChildProcess.ChildProcess | undefined;
  /** This app's lock, until the helper is told to take it. */
  let held: LockedJournal | null = input.lock;
  try {
    await NodeFSP.link(original, program).catch(() => NodeFSP.copyFile(original, program));
    const helper = NodeChildProcess.spawn(program, [NodePath.join(backup, HELPER_SCRIPT)], {
      // Not the install folder: a process that sits in it keeps Windows from removing it.
      cwd: journal.path,
      env: electronEnv(input.env, true),
      detached: true,
      windowsHide: true,
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    child = helper;
    const next = answers(helper);
    const send = (message: AppMessage) => helper.send(message);
    const notRestored = msg`The update to Noli ${{ version: attempt.to_version }} failed, and Noli could not put the previous version back. A copy of it is in ${{ path: backup }}. Steps: ${{ guide: DOCS_URL }}`;
    const notReopened = msg`The update to Noli ${{ version: attempt.to_version }} failed. Your previous version is still installed, but it is not open. Open Noli again.`;
    send({
      type: "start",
      input: {
        install,
        data: input.data,
        attemptId: attempt.id,
        toVersion: attempt.to_version,
        arch: input.arch,
        installer: input.installer,
        switches: input.switches,
        pid: input.pid,
        isCanary: input.isCanary === true,
        texts: {
          interrupted: m(
            msg("The installer did not finish, and Noli could not put the previous version back."),
          ),
          title: m(msg("Noli could not finish an update")),
          notRestored: m(notRestored),
          notReopened: m(notReopened),
        },
      },
    });
    await next("ready", PREPARE_MS);
    await held.release();
    held = null;
    send({ type: "take" });
    await next("locked", TAKE_OVER_MS);
    helper.disconnect();
    helper.unref();
  } catch (error) {
    if (child !== undefined) await end(child);
    const detail = error instanceof Error ? error.message : String(error);
    const failed = installError("install", m(msg`Could not start the update: ${{ detail }}`));
    held ??= await journal.lockExisting().catch(() => null);
    // Without the lock the attempt stays, and new installs are refused until the next start.
    if (held === null) throw installError(failed.stage, failed.message, true);
    try {
      // A Noli that started in between may have taken the attempt for its own review.
      const current = await held.read();
      if (current?.id !== attempt.id) throw failed;
      if (current.phase !== "handoff") {
        throw installError(failed.stage, failed.message, true, current);
      }
      throw await failHandoff(held, attempt, failed, true);
    } finally {
      await held.release();
    }
  }
}

/** Waits for the helper's messages in order. Its failure, exit or silence rejects. */
function answers(helper: NodeChildProcess.ChildProcess) {
  const failed = Promise.withResolvers<never>();
  failed.promise.catch(() => undefined);
  const heard = {
    ready: Promise.withResolvers<void>(),
    locked: Promise.withResolvers<void>(),
  };
  helper.on("message", (message: HelperMessage) => {
    if (message.type === "failed") failed.reject(new Error(message.detail));
    else heard[message.type].resolve();
  });
  helper.once("error", (error) => failed.reject(error));
  helper.once("exit", (code) => failed.reject(new Error(`the update helper ended (${code})`)));
  return async (type: "ready" | "locked", withinMs: number) => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error("the update helper did not answer in time")),
        withinMs,
      );
    });
    try {
      await Promise.race([heard[type].promise, failed.promise, late]);
    } finally {
      clearTimeout(timer);
    }
  };
}

/** Its lock goes with it, so the app can take the journal back. */
async function end(helper: NodeChildProcess.ChildProcess): Promise<void> {
  if (helper.pid === undefined || helper.exitCode !== null || helper.signalCode !== null) return;
  const exited = Promise.withResolvers<void>();
  helper.once("exit", () => exited.resolve());
  helper.kill();
  const timer = setTimeout(() => exited.resolve(), EXIT_MS);
  await exited.promise;
  clearTimeout(timer);
}

// oxlint-disable effecttsgo/node-builtin-import -- A plain Node process that outlives the app; it has no Effect runtime.
// oxlint-disable effecttsgo/global-timers, effecttsgo/global-date -- Deadlines and journal timestamps in promise code outside Effect.
/**
 * Replaces the installed Windows app while it is closed. It runs as Node from the backup copy: the
 * installer ends whatever runs from the install folder. Until the new build has been started its
 * data is untouched, so a failed install can be undone here; after that nothing rolls back.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

import { withoutAsar } from "./UpdateAsar.ts";
import type { UpdateInstall } from "./UpdateChannel.ts";
import { isJournalError, Journal, type LockedJournal } from "./UpdateJournal.ts";
import {
  compareFolders,
  electronEnv,
  exportInstallerKeys,
  importInstallerKeys,
  probeVersion,
  restoreFolder,
  retryBusy,
  verifyInstalledFiles,
} from "./WindowsInstall.ts";
import {
  endProcessesIn,
  holdProcessTree,
  loadKernel32,
  showWindowsMessage,
} from "./WindowsProcesses.ts";

export interface HelperInput {
  readonly install: UpdateInstall;
  /** The folder the journal is kept under, as `Journal.for` takes it. */
  readonly data: string;
  readonly attemptId: string;
  readonly toVersion: string;
  /** This build's CPU, as `process.arch` names it; the new build must be for the same one. */
  readonly arch: string;
  /** The verified installer; removed once it is no longer needed. */
  readonly installer: string;
  /** Command-line arguments the next build keeps. */
  readonly switches: ReadonlyArray<string>;
  /** The app's process, which must be gone before anything is replaced. */
  readonly pid: number;
  /** Worded by the app, in its language. */
  readonly texts: {
    readonly interrupted: string;
    readonly title: string;
    readonly notRestored: string;
    readonly notReopened: string;
  };
}

/** The app sends its input, then `take` once it has let go of the lock. */
export type AppMessage = { readonly type: "start"; readonly input: HelperInput } | { type: "take" };
/** `ready`: prepared, nothing changed yet. `locked`: the app may quit. */
export type HelperMessage =
  | { readonly type: "ready" }
  | { readonly type: "locked" }
  | { readonly type: "failed"; readonly detail: string };

const TAKE_LOCK_MS = 15_000;
const APP_EXIT_MS = 60_000;
const INSTALL_MS = 10 * 60_000;
const END_MS = 30_000;
/** Scanners and backup programs can hold a file that was just written for a while. */
const RESTORE_MS = 2 * 60_000;
const RESTORE_AGAIN_MS = 1_000;
const POLL_MS = 100;

/** What touches Windows itself, so the decisions below run against real folders in tests. */
export interface HelperHost {
  readonly platform: NodeJS.Platform;
  readonly send: (message: HelperMessage) => void;
  /** Resolves when the app has let go of the lock; rejects when it is gone before that. */
  readonly released: Promise<void>;
  readonly exportKeys: (folder: string) => Promise<void>;
  readonly importKeys: (folder: string) => Promise<void>;
  readonly appExited: (pid: number, withinMs: number) => Promise<boolean>;
  readonly runInstaller: (installer: string, withinMs: number) => Promise<InstallerEnd>;
  /** How long putting the old version back is tried. */
  readonly restoreMs: number;
  readonly probeVersion: (root: string, program: string) => Promise<string>;
  readonly endProcessesIn: (folder: string) => boolean;
  readonly start: (program: string, switches: ReadonlyArray<string>) => Promise<void>;
  readonly tell: (title: string, text: string) => void;
}

export interface InstallerEnd {
  /** Null when it ran out of time. */
  readonly code: number | null;
  /** Nothing it started runs any more: the old version's uninstaller must not still be deleting. */
  readonly ended: boolean;
}

async function takeLock(journal: Journal): Promise<LockedJournal> {
  const deadline = Date.now() + TAKE_LOCK_MS;
  for (;;) {
    try {
      return await journal.lockExisting();
    } catch (error) {
      const held = isJournalError(error) && error.code === "EWOULDBLOCK";
      if (!held || Date.now() > deadline) throw error;
      await NodeTimersPromises.setTimeout(POLL_MS);
    }
  }
}

/** The new version's program when it is in place and whole, otherwise null. */
async function installedProgram(input: HelperInput, host: HelperHost): Promise<string | null> {
  try {
    const { root } = input.install;
    const program = await verifyInstalledFiles(root, input.toVersion, input.arch);
    const reported = await host.probeVersion(root, program);
    return reported === `noli v${input.toVersion}` ? NodePath.join(root, program) : null;
  } catch {
    return null;
  }
}

export async function runHelper(input: HelperInput, host: HelperHost): Promise<void> {
  const { install } = input;
  const journal = Journal.for(install, input.data, host.platform);
  if (journal === null) throw new Error("no journal");
  const backup = journal.backupPath(input.attemptId);
  const keys = NodePath.dirname(backup);

  await host.exportKeys(keys);
  const { changed, extra } = await compareFolders(install.root, backup);
  if (changed.length + extra.length > 0) throw new Error("the backup is not complete");
  host.send({ type: "ready" });

  await host.released;
  const lock = await takeLock(journal);
  // Another Noli may have started in between and settled the attempt; then this one is over.
  const attempt = await lock.read();
  if (attempt?.id !== input.attemptId || attempt.phase !== "handoff") {
    await lock.release();
    throw new Error("the attempt changed");
  }
  host.send({ type: "locked" });

  // The app is gone from here on, so nothing may end without an open Noli or a message.
  try {
    await replace();
  } catch {
    // The message waits for the user, who must be able to open Noli meanwhile.
    await lock.release();
    host.tell(input.texts.title, input.texts.notRestored);
  } finally {
    await lock.release();
    await NodeFSP.rm(input.installer, { force: true }).catch(() => undefined);
  }

  async function replace(): Promise<void> {
    // An app that hangs while it quits has saved its drafts. One that cannot be ended is still
    // open, with nothing replaced; its next start says that the update was interrupted.
    if (!(await host.appExited(input.pid, APP_EXIT_MS)) && !host.endProcessesIn(install.root)) {
      return;
    }
    const { code, ended } = await host.runInstaller(input.installer, INSTALL_MS);
    const program = code === 0 ? await installedProgram(input, host) : null;
    if (program !== null) {
      await retryBusy(() => NodeFSP.rm(input.installer, { force: true })).catch(() => undefined);
    }
    // Started under the lock: nobody else can open the new build before this knows whether it ran,
    // and only one that never ran is undone. The new build waits for the lock (`isBeingReplaced`).
    if (program !== null && (await started(program))) return;
    if (ended && (await restored())) {
      await lock.release();
      // It finds the attempt at `handoff` with its own version, and says what happened.
      if (!(await started(install.executable))) {
        host.tell(input.texts.title, input.texts.notReopened);
      }
      return;
    }
    await lock
      .write({
        ...attempt!,
        phase: "interrupted",
        updated_ms: Date.now(),
        message: input.texts.interrupted,
      })
      .catch(() => undefined);
    await lock.release();
    host.tell(input.texts.title, input.texts.notRestored);
  }

  function started(program: string): Promise<boolean> {
    return host.start(program, input.switches).then(
      () => true,
      () => false,
    );
  }

  async function restored(): Promise<boolean> {
    const deadline = Date.now() + host.restoreMs;
    for (;;) {
      if (await undo().catch(() => false)) return true;
      if (Date.now() >= deadline) return false;
      await NodeTimersPromises.setTimeout(RESTORE_AGAIN_MS);
    }
  }

  async function undo(): Promise<boolean> {
    if (!host.endProcessesIn(install.root)) return false;
    if (!(await restoreFolder(backup, install.root))) return false;
    await host.importKeys(keys);
    return true;
  }
}

const isRunning = (pid: number) => {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
};

async function gone(child: NodeChildProcess.ChildProcess, withinMs: number): Promise<boolean> {
  if (child.exitCode !== null || child.signalCode !== null) return true;
  const { promise, resolve } = Promise.withResolvers<boolean>();
  child.once("exit", () => resolve(true));
  const timer = setTimeout(() => resolve(false), withinMs);
  return promise.finally(() => clearTimeout(timer));
}

function windowsHost(send: (message: HelperMessage) => void, released: Promise<void>): HelperHost {
  const ffi = loadKernel32();
  return {
    platform: "win32",
    send,
    released,
    exportKeys: exportInstallerKeys,
    importKeys: importInstallerKeys,
    appExited: async (pid, withinMs) => {
      const deadline = Date.now() + withinMs;
      while (isRunning(pid)) {
        if (Date.now() >= deadline) return false;
        await NodeTimersPromises.setTimeout(POLL_MS);
      }
      return true;
    },
    restoreMs: RESTORE_MS,
    runInstaller: async (installer, withinMs) => {
      const { promise, resolve } = Promise.withResolvers<number | null>();
      const child = NodeChildProcess.spawn(installer, ["/S", "--updated"], {
        cwd: NodeOS.homedir(),
        env: electronEnv(process.env, false),
        detached: true,
        stdio: "ignore",
      });
      child.once("error", () => resolve(1));
      child.once("exit", (code) => resolve(code ?? 1));
      if (child.pid === undefined) return { code: await promise, ended: true };
      const tree = holdProcessTree(ffi, child.pid);
      // One that cannot be watched must not start replacing anything.
      const timer = setTimeout(() => resolve(null), tree === null ? 0 : withinMs);
      const code = await promise;
      clearTimeout(timer);
      if (tree === null) {
        child.kill();
        return { code: null, ended: await gone(child, END_MS) };
      }
      try {
        return { code, ended: code === 0 || (await tree.end(END_MS)) };
      } finally {
        tree.close();
      }
    },
    probeVersion,
    endProcessesIn: (folder) => endProcessesIn(ffi, folder),
    start: async (program, switches) => {
      const { promise, resolve, reject } = Promise.withResolvers<void>();
      const child = NodeChildProcess.spawn(program, [...switches], {
        cwd: NodeOS.homedir(),
        env: electronEnv(process.env, false),
        detached: true,
        stdio: "ignore",
      });
      child.once("spawn", resolve);
      child.once("error", reject);
      await promise;
      child.unref();
    },
    tell: (title, text) => showWindowsMessage(ffi, title, text),
  };
}

/** The process `WindowsHandoff.ts` starts, talking over Node's IPC channel. */
async function main(): Promise<void> {
  const started = Promise.withResolvers<HelperInput>();
  const released = Promise.withResolvers<void>();
  released.promise.catch(() => undefined);
  process.on("message", (message: AppMessage) => {
    if (message.type === "start") started.resolve(message.input);
    else released.resolve();
  });
  // Before `take` this means the app died, and nothing may be replaced. After it, it only quit.
  process.once("disconnect", () => {
    started.reject(new Error("the app is gone"));
    released.reject(new Error("the app is gone"));
  });
  const send = (message: HelperMessage) => {
    if (process.connected) process.send?.(message);
  };
  try {
    const host = windowsHost(send, released.promise);
    const input = await started.promise;
    await withoutAsar(() => runHelper(input, host));
  } catch (error) {
    send({ type: "failed", detail: error instanceof Error ? error.message : String(error) });
    process.exitCode = 1;
  }
}

if (process.send !== undefined && process.env.ELECTRON_RUN_AS_NODE === "1") void main();

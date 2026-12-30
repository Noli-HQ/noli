// oxlint-disable effecttsgo/node-builtin-import -- Copies, hashes and system tools at the adapter boundary, shared with a helper that runs outside Electron and Effect.
/**
 * An installed Windows copy of Noli: its registry keys, its files and whether they are the build
 * they claim to be. The app and the helper that replaces it (`WindowsUpdateHelper.ts`) both use it.
 * Callers that touch an app folder run inside `withoutAsar`.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";
import * as NodeUtil from "node:util";

import {
  WINDOWS_FILE_LIST,
  WINDOWS_INSTALLER_KEYS,
  type WindowsFileList,
} from "@noli/shared/windowsInstaller";
import { windowsSystem32Path } from "@noli/shared/windowsSystem";

const execFile = NodeUtil.promisify(NodeChildProcess.execFile);

/** Beside the backup, whose files it needs. Its own name: an installer can end `Noli.exe` by name. */
export const HELPER_PROGRAM = "noli-update-helper.exe";
const REG_TIMEOUT_MS = 15_000;
const BUSY_RETRIES = 20;
const BUSY_WAIT_MS = 250;
const SERVER_ENTRY = "resources/server.asar/apps/server/dist/bin.mjs";
/** The helper's script in an install, and so in its backup. */
export const HELPER_SCRIPT =
  "resources/app.asar/apps/desktop/dist-electron/updates/WindowsUpdateHelper.cjs";
export const PROBE_TIMEOUT_MS = 60_000;

const isBusy = (error: unknown) =>
  typeof error === "object" &&
  error !== null &&
  "code" in error &&
  (error.code === "EBUSY" || error.code === "EPERM" || error.code === "EACCES");

/** Windows refuses to move or delete a file that a scanner still reads. */
export async function retryBusy<A>(run: () => Promise<A>): Promise<A> {
  for (let attempt = 0; ; attempt++) {
    try {
      return await run();
    } catch (error) {
      if (!isBusy(error) || attempt >= BUSY_RETRIES) throw error;
      await NodeTimersPromises.setTimeout(BUSY_WAIT_MS);
    }
  }
}

/** One spelling per place: Windows ignores letter case and a trailing separator. */
export const windowsPathKey = (path: string) =>
  NodePath.win32
    .normalize(path)
    .replace(/[\\/]+$/, "")
    .toLowerCase();

const registryFile = (folder: string, index: number) =>
  NodePath.join(folder, `installer-key-${index}.reg`);

const runReg = (args: ReadonlyArray<string>) =>
  execFile(windowsSystem32Path(process.env, "reg.exe"), [...args], {
    windowsHide: true,
    timeout: REG_TIMEOUT_MS,
  });

/** Saves the installer's keys in `folder`. Throws when one is missing or reg.exe is not allowed. */
export async function exportInstallerKeys(folder: string): Promise<void> {
  for (const [index, key] of WINDOWS_INSTALLER_KEYS.entries()) {
    await runReg(["export", key, registryFile(folder, index), "/y"]);
  }
}

export async function importInstallerKeys(folder: string): Promise<void> {
  for (const index of WINDOWS_INSTALLER_KEYS.keys()) {
    await runReg(["import", registryFile(folder, index)]);
  }
}

/** `InstallLocation` in an exported key: UTF-16 text, unlike what `reg query` prints. */
export function exportedInstallLocation(exported: Buffer): string | null {
  const match = /^"InstallLocation"="((?:[^"\\]|\\.)*)"/m.exec(exported.toString("utf16le"));
  return match === null ? null : match[1]!.replaceAll(/\\(.)/g, "$1");
}

/** Where the installer put this user's copy, and will put the next; null when it did not. */
export async function readInstallLocation(): Promise<string | null> {
  const folder = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-install-"));
  try {
    await runReg(["export", WINDOWS_INSTALLER_KEYS[0], registryFile(folder, 0), "/y"]);
    return exportedInstallLocation(await NodeFSP.readFile(registryFile(folder, 0)));
  } catch {
    return null;
  } finally {
    await NodeFSP.rm(folder, { recursive: true, force: true }).catch(() => undefined);
  }
}

/** The environment for an Electron program, started as Node or as the app. */
export function electronEnv(env: NodeJS.ProcessEnv, asNode: boolean): NodeJS.ProcessEnv {
  // Windows ignores the case of these names; a copy of `process.env` does not.
  const dropped = ["ELECTRON_RUN_AS_NODE", ...(asNode ? ["ELECTRON_NO_ASAR", "NODE_OPTIONS"] : [])];
  const kept = Object.entries(env).filter(([name]) => !dropped.includes(name.toUpperCase()));
  return { ...Object.fromEntries(kept), ...(asNode ? { ELECTRON_RUN_AS_NODE: "1" } : {}) };
}

async function sha256(path: string): Promise<string> {
  const hash = NodeCrypto.createHash("sha256");
  for await (const chunk of NodeFS.createReadStream(path)) hash.update(chunk as Buffer);
  return hash.digest("hex");
}

/** Every file below `root`, relative with `/`, and its size. */
export async function listFiles(root: string): Promise<ReadonlyMap<string, number>> {
  const files = new Map<string, number>();
  const walk = async (relative: string): Promise<void> => {
    const entries = await NodeFSP.readdir(NodePath.join(root, relative), { withFileTypes: true });
    for (const entry of entries) {
      const path = relative === "" ? entry.name : `${relative}/${entry.name}`;
      if (entry.isDirectory()) await walk(path);
      else files.set(path, (await NodeFSP.lstat(NodePath.join(root, path))).size);
    }
  };
  await walk("");
  return files;
}

export interface TreeDifference {
  /** In `wanted`, and missing or different in the other folder. */
  readonly changed: ReadonlyArray<string>;
  /** Only in the other folder. */
  readonly extra: ReadonlyArray<string>;
}

/** How `actual` differs from `wanted`, by content. The helper beside a backup is not part of it. */
export async function compareFolders(wanted: string, actual: string): Promise<TreeDifference> {
  const [left, right] = await Promise.all([
    listFiles(wanted),
    listFiles(actual).catch(() => new Map<string, number>()),
  ]);
  const changed: Array<string> = [];
  for (const [path, size] of left) {
    if (path === HELPER_PROGRAM) continue;
    const same =
      right.get(path) === size &&
      (await sha256(NodePath.join(wanted, path))) === (await sha256(NodePath.join(actual, path)));
    if (!same) changed.push(path);
  }
  const extra = [...right.keys()].filter((path) => path !== HELPER_PROGRAM && !left.has(path));
  return { changed, extra };
}

/** Makes `root` the backup again, file by file. True only when every file then matches. */
export async function restoreFolder(backup: string, root: string): Promise<boolean> {
  const { changed, extra } = await compareFolders(backup, root);
  for (const path of extra) {
    await retryBusy(() => NodeFSP.rm(NodePath.join(root, path), { force: true }));
  }
  for (const path of changed) {
    const target = NodePath.join(root, path);
    await NodeFSP.mkdir(NodePath.dirname(target), { recursive: true });
    // The newer version may have a folder where this one has a file.
    await retryBusy(() => NodeFSP.rm(target, { recursive: true, force: true }));
    await retryBusy(() => NodeFSP.copyFile(NodePath.join(backup, path), target));
  }
  const left = await compareFolders(backup, root);
  return left.changed.length === 0 && left.extra.length === 0;
}

const isPlainName = (name: string) => name !== "" && NodePath.win32.basename(name) === name;

/**
 * Checks the files in `root` against the list their own build shipped, and that the build is
 * `version` for this CPU. Returns its program's name, or throws what is wrong.
 */
export async function verifyInstalledFiles(
  root: string,
  version: string,
  arch: string,
): Promise<string> {
  const text = await NodeFSP.readFile(NodePath.join(root, WINDOWS_FILE_LIST), "utf8");
  const list = JSON.parse(text) as WindowsFileList;
  if (list.version !== version || list.arch !== arch) {
    throw new Error(`installed ${list.version} (${list.arch}), not ${version} (${arch})`);
  }
  if (!isPlainName(list.program) || !list.files.some((file) => file.path === list.program)) {
    throw new Error("the file list names no program");
  }
  for (const file of list.files) {
    const path = NodePath.join(root, file.path);
    const size = await NodeFSP.lstat(path).then(
      (stat) => stat.size,
      () => null,
    );
    if (size !== file.size || (await sha256(path)) !== file.sha256) {
      throw new Error(`${file.path} is missing or damaged`);
    }
  }
  return list.program;
}

/** Has the installed program load the server it ships and name its version. It opens nothing. */
export async function probeVersion(root: string, program: string): Promise<string> {
  const { stdout } = await execFile(
    NodePath.join(root, program),
    [NodePath.join(root, SERVER_ENTRY), "--version"],
    {
      cwd: NodeOS.homedir(),
      env: { ...electronEnv(process.env, true), NO_COLOR: "1" },
      timeout: PROBE_TIMEOUT_MS,
      windowsHide: true,
    },
  );
  return stdout.trim();
}

/** What an update needs free, by folder: its volume is what counts. */
export interface SpaceNeed {
  readonly folder: string;
  readonly bytes: number;
}

/** The bytes missing on the first volume that cannot hold its share, or null when all can. */
export async function missingSpace(needs: ReadonlyArray<SpaceNeed>): Promise<number | null> {
  const volumes = new Map<number, { needed: number; readonly free: number }>();
  for (const { folder, bytes } of needs) {
    const { dev } = await NodeFSP.stat(folder);
    const volume = volumes.get(dev);
    if (volume !== undefined) volume.needed += bytes;
    else {
      const { bavail, bsize } = await NodeFSP.statfs(folder);
      volumes.set(dev, { needed: bytes, free: bavail * bsize });
    }
  }
  for (const { needed, free } of volumes.values()) if (needed > free) return needed - free;
  return null;
}

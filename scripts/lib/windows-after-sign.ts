// oxlint-disable effecttsgo/node-builtin-import -- An electron-builder hook: plain promises over the unpacked app.
/**
 * electron-builder's `afterSign` hook for Windows. It runs after the packager's last edit of the
 * unpacked app (icon, fuses, and signatures when there is a certificate) and before the installer
 * is made, so the list it writes describes the files that ship. An app that updates itself checks
 * the new version against that list, since the installer can succeed without copying every file.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import { WINDOWS_FILE_LIST, type WindowsFileList } from "@noli/shared/windowsInstaller";

import { signQueuedAppFiles } from "./windows-jsign.ts";

// The packager's `Arch` enum, in order.
const ARCHES = ["ia32", "x64", "armv7l", "arm64", "universal"];

interface AfterSignContext {
  readonly appOutDir: string;
  readonly arch: number;
  readonly packager: {
    readonly appInfo: { readonly version: string; readonly productFilename: string };
  };
}

async function sha256(path: string): Promise<string> {
  const hash = NodeCrypto.createHash("sha256");
  for await (const chunk of NodeFS.createReadStream(path)) hash.update(chunk as Buffer);
  return hash.digest("hex");
}

export async function writeWindowsFileList(
  root: string,
  build: Pick<WindowsFileList, "version" | "arch" | "program">,
): Promise<void> {
  const entries = await NodeFSP.readdir(root, { recursive: true, withFileTypes: true });
  const paths = entries
    .filter((entry) => entry.isFile())
    .map((entry) =>
      NodePath.relative(root, NodePath.join(entry.parentPath, entry.name)).replaceAll("\\", "/"),
    )
    .filter((path) => path !== WINDOWS_FILE_LIST)
    .sort();
  if (!paths.includes(build.program)) throw new Error(`${build.program} is not in ${root}.`);
  const files: Array<WindowsFileList["files"][number]> = [];
  for (const path of paths) {
    const file = NodePath.join(root, path);
    files.push({ path, size: (await NodeFSP.stat(file)).size, sha256: await sha256(file) });
  }
  const list: WindowsFileList = { ...build, files };
  await NodeFSP.writeFile(NodePath.join(root, WINDOWS_FILE_LIST), `${JSON.stringify(list)}\n`);
}

export async function afterSign({ appOutDir, arch, packager }: AfterSignContext): Promise<void> {
  // Does nothing without a certificate. A signature changes the files, so the list comes last.
  await signQueuedAppFiles();
  const { version, productFilename } = packager.appInfo;
  await writeWindowsFileList(appOutDir, {
    version,
    arch: ARCHES[arch] ?? String(arch),
    program: `${productFilename}.exe`,
  });
}

// oxlint-disable effecttsgo/node-builtin-import -- The helper replaces and restores real folders and a real journal in a temp dir.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { WINDOWS_FILE_LIST } from "@noli/shared/windowsInstaller";
import { afterEach, describe, expect, it } from "vite-plus/test";

import type { UpdateInstall } from "./UpdateChannel.ts";
import { Journal } from "./UpdateJournal.ts";
import { type HelperHost, type HelperInput, runHelper } from "./WindowsUpdateHelper.ts";

const temps: Array<string> = [];
afterEach(async () => {
  for (const dir of temps.splice(0)) await NodeFSP.rm(dir, { recursive: true, force: true });
});

const read = (path: string) => NodeFSP.readFile(path, "utf8").catch(() => null);

/** Writes a build of `program` as the packager leaves it, with the list of its own files. */
async function writeBuild(root: string, version: string, program = "Noli.exe") {
  const contents = { [program]: `app ${version}`, "resources/server.asar": `server ${version}` };
  const files: Array<{ path: string; size: number; sha256: string }> = [];
  for (const [path, body] of Object.entries(contents)) {
    await NodeFSP.mkdir(NodePath.dirname(NodePath.join(root, path)), { recursive: true });
    await NodeFSP.writeFile(NodePath.join(root, path), body);
    const sha256 = NodeCrypto.createHash("sha256").update(body).digest("hex");
    files.push({ path, size: body.length, sha256 });
  }
  const list = { version, arch: "x64", program, files };
  await NodeFSP.writeFile(NodePath.join(root, WINDOWS_FILE_LIST), JSON.stringify(list));
}

/** An app at 1.0.0 whose update to 2.0.0 has been handed off, and a helper about to run it. */
async function handedOff(install2: (root: string) => Promise<number | null>, program?: string) {
  const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-helper-"));
  temps.push(dir);
  const root = NodePath.join(dir, "Programs", "noli");
  await writeBuild(root, "1.0.0", program);
  await NodeFSP.writeFile(NodePath.join(root, "old-only.dll"), "old");
  const install: UpdateInstall = {
    package: "nsis",
    root,
    executable: NodePath.join(root, program ?? "Noli.exe"),
  };
  const journal = Journal.for(install, dir, "linux")!;
  const lock = await journal.lock();
  const attempt = await lock.start("attempt", "offer", "1.0.0", "2.0.0");
  const installer = NodePath.join(journal.path, "installer-1.exe");
  await NodeFSP.writeFile(installer, "setup");
  await lock.release();
  const log: Array<string> = [];
  const host: HelperHost = {
    platform: "linux",
    send: (message) => log.push(message.type),
    released: Promise.resolve(),
    exportKeys: async () => void log.push("export keys"),
    importKeys: async () => void log.push("import keys"),
    appExited: async () => undefined,
    runInstaller: () => install2(root),
    probeVersion: async (at, name) =>
      `noli v${(await read(NodePath.join(at, name)))?.replace("app ", "")}`,
    endProcessesIn: () => true,
    start: async (path) => void log.push(`start ${NodePath.basename(path)} ${await read(path)}`),
    tell: (title) => void log.push(title),
  };
  const input: HelperInput = {
    install,
    data: dir,
    attemptId: attempt.id,
    toVersion: "2.0.0",
    arch: "x64",
    installer,
    switches: [],
    pid: 0,
    texts: { interrupted: "not restored", notRestoredTitle: "Not finished", notRestored: "" },
  };
  return { root, journal, installer, log, host, input };
}

const replaceWith = (program?: string) => async (root: string) => {
  await NodeFSP.rm(root, { recursive: true });
  await writeBuild(root, "2.0.0", program);
  return 0;
};

describe("runHelper", () => {
  // A QA build's program carries another name.
  it.each(["Noli.exe", "Noli (Nightly).exe"])("starts a whole new version of %s", async (name) => {
    const { journal, installer, log, host, input } = await handedOff(replaceWith(name), name);
    await runHelper(input, host);
    expect(log).toEqual(["export keys", "ready", "locked", `start ${name} app 2.0.0`]);
    // The new build confirms the attempt itself.
    expect((await journal.read())?.phase).toBe("handoff");
    expect(await read(installer)).toBe(null);
  });

  it.each([
    [
      "reports success over a damaged file",
      async (root: string) => {
        await replaceWith()(root);
        await NodeFSP.writeFile(NodePath.join(root, "resources/server.asar"), "half");
        return 0;
      },
    ],
    [
      "is stopped with the old version removed",
      async (root: string) => {
        await NodeFSP.rm(root, { recursive: true });
        return null;
      },
    ],
    ["leaves the old version in place", async () => 2],
  ])("puts the old version back when the installer %s", async (_, install) => {
    const { root, journal, log, host, input } = await handedOff(install);
    await runHelper(input, host);
    expect(log.slice(3)).toEqual(["import keys", "start Noli.exe app 1.0.0"]);
    expect(await read(NodePath.join(root, "resources/server.asar"))).toBe("server 1.0.0");
    expect(await read(NodePath.join(root, "old-only.dll"))).toBe("old");
    // At `handoff` with its own version, the old app shows the interrupted update.
    expect((await journal.read())?.phase).toBe("handoff");
  });

  it("starts nothing half-restored, and keeps the backup", async () => {
    const { journal, log, host, input } = await handedOff(async () => 2);
    await runHelper(input, { ...host, endProcessesIn: () => false });
    expect(log.at(-1)).toBe("Not finished");
    expect(log.filter((entry) => entry.startsWith("start"))).toEqual([]);
    const attempt = await journal.read();
    expect(attempt).toMatchObject({ phase: "interrupted", message: "not restored" });
    expect(await read(NodePath.join(attempt!.backup_path, "Noli.exe"))).toBe("app 1.0.0");
  });

  it("changes nothing when another Noli settled the attempt first", async () => {
    const { root, journal, log, host, input } = await handedOff(replaceWith());
    const settled = (async () => {
      const lock = await journal.lockExisting();
      const attempt = await lock.read();
      await lock.write({ ...attempt!, phase: "interrupted" });
      await lock.release();
    })();
    await expect(runHelper(input, { ...host, released: settled })).rejects.toThrow("changed");
    expect(log).toEqual(["export keys", "ready"]);
    expect(await read(NodePath.join(root, "Noli.exe"))).toBe("app 1.0.0");
  });
});

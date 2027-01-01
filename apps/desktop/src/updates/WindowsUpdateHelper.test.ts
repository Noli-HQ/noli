// oxlint-disable effecttsgo/node-builtin-import -- The helper replaces and restores real folders and a real journal in a temp dir.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { WINDOWS_FILE_LIST } from "@noli/shared/windowsInstaller";
import { afterEach, describe, expect, it } from "vite-plus/test";

import type { UpdateInstall } from "./UpdateChannel.ts";
import { isBeingReplaced, Journal } from "./UpdateJournal.ts";
import type { ContainedRun } from "./WindowsProcesses.ts";
import {
  type HelperHost,
  type HelperInput,
  helperInstallerKeys,
  runHelper,
} from "./WindowsUpdateHelper.ts";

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
async function handedOff(install2: (root: string) => Promise<ContainedRun>, program?: string) {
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
    appExited: async () => true,
    restoreMs: 0,
    runInstaller: () => install2(root),
    probeVersion: async (at, name) =>
      `noli v${(await read(NodePath.join(at, name)))?.replace("app ", "")}`,
    endProcessesIn: () => true,
    start: async (path) => void log.push(`start ${NodePath.basename(path)} ${await read(path)}`),
    tell: (_, text) => void log.push(text),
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
    texts: {
      interrupted: "not restored",
      title: "Not finished",
      notRestored: "Restore it",
      notReopened: "Open it",
    },
  };
  return { root, journal, installer, log, host, input };
}

const replaceWith = (program?: string) => async (root: string) => {
  await NodeFSP.rm(root, { recursive: true });
  await writeBuild(root, "2.0.0", program);
  return { code: 0, ended: true };
};

describe("runHelper", () => {
  // QA and Canary builds carry their own program names.
  it.each(["Noli.exe", "Noli (Nightly).exe", "Noli (Canary).exe"])(
    "starts a whole new version of %s",
    async (name) => {
      const { journal, installer, log, host, input } = await handedOff(replaceWith(name), name);
      await runHelper({ ...input, isCanary: name === "Noli (Canary).exe" }, host);
      expect(log).toEqual(["export keys", "ready", "locked", `start ${name} app 2.0.0`]);
      // The new build confirms the attempt itself.
      expect((await journal.read())?.phase).toBe("handoff");
      expect(await read(installer)).toBe(null);
    },
  );

  it.each([
    [
      "reports success over a damaged file",
      async (root: string) => {
        await replaceWith()(root);
        await NodeFSP.writeFile(NodePath.join(root, "resources/server.asar"), "half");
        return { code: 0, ended: true };
      },
    ],
    [
      "is stopped with the old version removed",
      async (root: string) => {
        await NodeFSP.rm(root, { recursive: true });
        return { code: null, ended: true };
      },
    ],
    ["leaves the old version in place", async () => ({ code: 2, ended: true })],
    [
      "puts folders where files were",
      async (root: string) => {
        await NodeFSP.rm(NodePath.join(root, "old-only.dll"));
        await NodeFSP.mkdir(NodePath.join(root, "old-only.dll"));
        await NodeFSP.writeFile(NodePath.join(root, "old-only.dll", "new"), "new");
        return { code: 2, ended: true };
      },
    ],
  ])("puts the old version back when the installer %s", async (_, install) => {
    const { root, journal, log, host, input } = await handedOff(install);
    await runHelper(input, host);
    expect(log.slice(3)).toEqual(["import keys", "start Noli.exe app 1.0.0"]);
    expect(await read(NodePath.join(root, "resources/server.asar"))).toBe("server 1.0.0");
    expect(await read(NodePath.join(root, "old-only.dll"))).toBe("old");
    // At `handoff` with its own version, the old app shows the interrupted update.
    expect((await journal.read())?.phase).toBe("handoff");
  });

  it("puts the old version back when the new one does not start, before anyone can open it", async () => {
    const { root, journal, log, host, input } = await handedOff(replaceWith());
    const start: HelperHost["start"] = async (path, switches, attempt) => {
      if ((await read(path)) !== "app 2.0.0") return host.start(path, switches, attempt);
      await expect(journal.lockExisting()).rejects.toMatchObject({ code: "EWOULDBLOCK" });
      throw new Error("no such program");
    };
    await runHelper(input, { ...host, start });
    expect(log.slice(3)).toEqual(["import keys", "start Noli.exe app 1.0.0"]);
    expect(await read(NodePath.join(root, "old-only.dll"))).toBe("old");
  });

  it("says so when the restored version does not open", async () => {
    const { log, host, input } = await handedOff(async () => ({ code: 2, ended: true }));
    await runHelper(input, { ...host, start: () => Promise.reject(new Error("blocked")) });
    expect(log.at(-1)).toBe("Open it");
  });

  it.each([
    // Ending the folder's programs can miss one that Windows does not let it open.
    ["the old app still runs", [false, false], true, "Open it"],
    ["another program of the old app stays", [false, true], false, "start Noli.exe app 1.0.0"],
    // It looked at the lock just before the helper took it.
    ["a second Noli stays", [true], false, "start Noli.exe app 1.0.0"],
  ])("replaces nothing while %s", async (_, exits, endsPrograms, said) => {
    const { root, log, host, input } = await handedOff(replaceWith());
    const answers = [...exits];
    await runHelper(input, {
      ...host,
      appExited: async () => answers.shift()!,
      endProcessesIn: () => endsPrograms,
    });
    expect(log).toEqual(["export keys", "ready", "locked", said]);
    expect(await read(NodePath.join(root, "Noli.exe"))).toBe("app 1.0.0");
  });

  it.each([
    ["programs in the folder cannot be ended", { code: 2, ended: true }, false],
    // Its uninstaller could delete what is put back.
    ["the installer cannot be ended", { code: null, ended: false }, true],
  ])("keeps the backup and starts nothing when %s", async (_, end, endsPrograms) => {
    const { journal, log, host, input } = await handedOff(async () => end);
    // Nothing keeps the installer from running; it is what comes after it that does not end.
    let asked = 0;
    await runHelper(input, { ...host, endProcessesIn: () => asked++ === 0 || endsPrograms });
    expect(log.at(-1)).toBe("Restore it");
    expect(log.filter((entry) => entry.startsWith("start"))).toEqual([]);
    const attempt = await journal.read();
    expect(attempt).toMatchObject({ phase: "interrupted", message: "not restored" });
    expect(await read(NodePath.join(attempt!.backup_path, "Noli.exe"))).toBe("app 1.0.0");
  });

  it("does not trust a whole new version while something of the installer still runs", async () => {
    const { journal, log, host, input } = await handedOff(async (root) => {
      await replaceWith()(root);
      return { code: 0, ended: false };
    });
    await runHelper(input, host);
    expect(log.slice(3)).toEqual(["Restore it"]);
    expect((await journal.read())?.phase).toBe("interrupted");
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

describe("isBeingReplaced", () => {
  it("holds a second Noli off while the helper works, and lets the one it started in", async () => {
    const { input, journal } = await handedOff(replaceWith());
    const asked = (startedFor: string | undefined, startedMs: number) =>
      isBeingReplaced(input.install.executable, input.data, startedFor, {
        platform: "linux",
        startedMs,
      });
    // Nobody works on it: the attempt was left behind, for this Noli to settle.
    expect(await asked(undefined, 0)).toBe(false);
    const lock = await journal.lockExisting();
    expect(await asked(undefined, 60_000)).toBe(true);
    const started = asked(input.attemptId, 60_000);
    await lock.release();
    expect(await started).toBe(false);
  });
});

describe("helperInstallerKeys", () => {
  it("selects the isolated Canary NSIS registry keys when isCanary is true", () => {
    const standard = helperInstallerKeys({});
    const canary = helperInstallerKeys({ isCanary: true });
    expect(standard).toEqual([
      "HKCU\\Software\\40eba963-2c08-5fb5-a232-8e91bbf258f4",
      "HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\40eba963-2c08-5fb5-a232-8e91bbf258f4",
    ]);
    expect(canary).toEqual([
      "HKCU\\Software\\96ae7143-850d-5dbf-b1e5-12a94eb2b637",
      "HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\96ae7143-850d-5dbf-b1e5-12a94eb2b637",
    ]);
  });
});

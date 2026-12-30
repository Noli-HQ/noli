#!/usr/bin/env node
// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-console, effecttsgo/global-fetch, effecttsgo/global-date -- A release qualification script that drives the installed server from Node.
// Qualifies a Windows headless release: `noli.exe install` puts an older archive in place, a paired
// machine's request updates it from a signed offer on a loopback feed, and it is rolled back. Then
// the updater is killed between its steps, loses a race against the task's own trigger, and meets a
// new version that does not start. Everything runs in the real scheduled tasks. It installs into
// the user's own profile and sets user environment variables: run it on a disposable machine.
import * as NodeAssert from "node:assert/strict";
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeUtil from "node:util";

import { targetAssetName, type UpdateTarget } from "@noli/shared/updateManifest";
import { windowsPowerShellPath, windowsSystem32Path } from "@noli/shared/windowsSystem";

import { ownServerUpdate } from "./lib/own-server-rpc.ts";
import { digest, type ReleaseFeed, serveRelease, until } from "./lib/update-qualification.ts";

const ARCHES: { readonly [target: string]: string } = {
  "windows-x86_64-server": "x64",
  "windows-aarch64-server": "arm64",
};
const USAGE = [
  "Usage: node scripts/qualify-headless-update.ts --target <target> --old <older zip> --new <release zip> --version <X.Y.Z> --report <report.json>",
  `  <target>: ${Object.keys(ARCHES).join(", ")}`,
].join("\n");
/** The task's trigger starts a stopped server within a minute; the start itself takes a while. */
const TRIGGER_MS = 120_000;
const UPDATE_MS = 8 * 60_000;
const USER_ENVIRONMENT = String.raw`HKCU\Environment`;

const { values } = NodeUtil.parseArgs({
  options: {
    target: { type: "string" },
    old: { type: "string" },
    new: { type: "string" },
    version: { type: "string" },
    report: { type: "string" },
  },
});

const execFile = NodeUtil.promisify(NodeChildProcess.execFile);
const exists = (path: string) =>
  NodeFSP.stat(path).then(
    () => true,
    (error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return false;
      throw error;
    },
  );
const readJson = async <T>(path: string) => JSON.parse(await NodeFSP.readFile(path, "utf8")) as T;

const system32 = (name: string) => windowsSystem32Path(process.env, name);
const powershell = async (command: string, timeout = 60_000) =>
  (
    await execFile(
      windowsPowerShellPath(process.env),
      ["-NoProfile", "-NonInteractive", "-Command", command],
      { timeout, maxBuffer: 16 * 1024 * 1024 },
    )
  ).stdout.trim();

interface Attempt {
  readonly phase: string;
  readonly pid: number;
  readonly startedAt: string;
}

async function qualify(target: UpdateTarget): Promise<void> {
  const { old, new: candidate, version, report } = values;
  NodeAssert.ok(old && candidate && version && report, USAGE);
  NodeAssert.ok(
    // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone Node tooling has no Effect runtime.
    process.platform === "win32" && process.arch === ARCHES[target],
    `${target} qualifies on ${ARCHES[target]} Windows`,
  );
  const asset = targetAssetName(target, version);
  NodeAssert.equal(NodePath.basename(candidate), asset, "The release payload needs its asset name");
  const reportPath = NodePath.resolve(report);
  NodeAssert.ok(!(await exists(reportPath)), "The report already exists");
  await NodeFSP.mkdir(NodePath.dirname(reportPath), { recursive: true });

  const lib = NodePath.join(NodeOS.homedir(), ".local", "lib", "noli");
  const command = NodePath.join(NodeOS.homedir(), ".local", "bin", "noli.cmd");
  const sid = await powershell("[Security.Principal.WindowsIdentity]::GetCurrent().User.Value");
  const taskName = `Noli server ${sid}`;
  const readTask = async () => {
    const out = await powershell(
      `$t = Get-ScheduledTask -TaskName '${taskName}' -ErrorAction SilentlyContinue; if ($t) { ConvertTo-Json -Compress @{ arguments = $t.Actions[0].Arguments; enabled = $t.Settings.Enabled; state = [int]$t.State } }`,
    );
    return out === ""
      ? null
      : (JSON.parse(out) as { arguments: string; enabled: boolean; state: number });
  };
  // Cleanup removes only what this run made, never a user's own server.
  NodeAssert.ok(!(await exists(lib)), `${lib} exists: Noli is installed on this machine`);
  NodeAssert.equal(await readTask(), null, "A Noli service is installed on this machine");

  const root = await NodeFSP.realpath(await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "nq-")));
  const home = NodePath.join(root, "noli");
  const state = NodePath.join(home, "userdata");
  const project = NodePath.join(root, "kept-project");
  const attemptPath = NodePath.join(lib, "update-attempt.json");

  // Scheduled tasks do not get this process's environment, only the user's own.
  const set = new Set<string>();
  const setUser = async (name: string, value: string) => {
    set.add(name);
    const entry = [USER_ENVIRONMENT, "/v", name, "/t", "REG_SZ", "/d", value, "/f"];
    await execFile(system32("reg.exe"), ["add", ...entry]);
  };
  const unsetUser = async (name: string) => {
    if (!set.delete(name)) return;
    await execFile(system32("reg.exe"), ["delete", USER_ENVIRONMENT, "/v", name, "/f"]);
  };

  let feed: ReleaseFeed | undefined;
  let env: NodeJS.ProcessEnv = { ...process.env, NOLI_HOME: home };
  const noli = async (program: string, ...args: ReadonlyArray<string>) => {
    const { stdout } = await execFile(program, [...args], { env, timeout: 300_000 });
    console.log(`> noli ${args.join(" ")}\n${stdout.trim()}`);
    return stdout;
  };
  const current = async () =>
    (await NodeFSP.readFile(NodePath.join(lib, "current"), "utf8")).trim();
  const programOf = (installed: string) => NodePath.join(lib, installed, "noli.exe");
  const installedNoli = async (...args: ReadonlyArray<string>) =>
    noli(programOf(await current()), ...args);

  const origin = async () =>
    (await readJson<{ origin: string }>(NodePath.join(state, "server-runtime.json"))).origin;
  const running = async () => {
    const response = await fetch(`${await origin()}/.well-known/noli/environment`, {
      signal: AbortSignal.timeout(5_000),
    });
    return ((await response.json()) as { serverVersion: string }).serverVersion;
  };
  const answers = (wanted: string, ms: number) =>
    until(
      `Noli ${wanted} to answer`,
      async () => {
        const seen = await running();
        if (seen !== wanted) throw new Error(`${seen} answers`);
        return true;
      },
      ms,
      500,
    );
  const attempt = async () =>
    (await exists(attemptPath)) ? await readJson<Attempt>(attemptPath) : null;
  const alive = (pid: number) => {
    try {
      process.kill(pid, 0);
      return true;
    } catch {
      return false;
    }
  };

  /** The task runs `wanted`, is enabled, and `current` names the same version. */
  const pointsAt = async (wanted: string) => {
    const task = await readTask();
    NodeAssert.ok(task, "The task is gone");
    NodeAssert.ok(task.enabled, "The task is disabled");
    NodeAssert.ok(
      task.arguments.includes(`"${programOf(wanted)}" serve`),
      `The task runs ${task.arguments}, not ${wanted}`,
    );
    NodeAssert.equal(await current(), wanted);
  };
  /** The project added at the start is still there, and nothing of the update is left. */
  const settled = async (wanted: string) => {
    await answers(wanted, TRIGGER_MS);
    await until("the update to be over", async () => (await attempt()) === null || undefined);
    await pointsAt(wanted);
    const database = new NodeSqlite.DatabaseSync(NodePath.join(state, "statev2.sqlite"), {
      readOnly: true,
    });
    try {
      const rows = database.prepare("SELECT * FROM projection_projects").all();
      NodeAssert.ok(JSON.stringify(rows).includes("kept-project"), "The project is gone");
    } finally {
      database.close();
    }
  };
  const ask = async (what: Parameters<typeof ownServerUpdate>[1]) => {
    const issued = await execFile(
      programOf(await current()),
      ["auth", "session", "issue", "--token-only"],
      { env },
    );
    return ownServerUpdate({ origin: await origin(), token: issued.stdout.trim() }, what);
  };

  /** What a click on Update does: the running server starts its one-shot task. */
  const requestUpdate = async () => {
    const payloads = feed!.requests.payload;
    const release = await until(
      "the offer",
      async () => {
        const status = await ask("check");
        if (status.checkError) throw new Error(`the check failed: ${status.checkError.code}`);
        if (!status.canUpdate) throw new Error(`cannot update: ${status.reason}`);
        return status.offer?.version;
      },
      120_000,
      5_000,
    );
    NodeAssert.equal(release, version);
    const started = await ask({ release });
    NodeAssert.equal(started.attempt?.phase, "starting", JSON.stringify(started));
    // Also proves that the task got this feed's address, not the real one.
    await until(
      "the update to download the release",
      async () => feed!.requests.payload === payloads + 1 || undefined,
      120_000,
    );
  };

  /** The way back a failed update prints, done as it says. Returns whether there was a copy. */
  const goBack = async (to: string) => {
    const message = await installedNoli("update", "--check");
    const lines = message.split(/\r?\n/);
    const steps = lines.filter((line) => /^ {7}\S/.test(line)).map((line) => line.trim());
    const rollback = lines.map((line) => /Switch back and restart: (.+)$/.exec(line)?.[1]);
    const last = rollback.find((line) => line !== undefined);
    NodeAssert.ok(steps[0]?.startsWith("$task ="), `No recovery steps in: ${message}`);
    NodeAssert.ok(last, "The recovery steps have no last step");
    const copied = !message.includes("<that copy>");
    // Without a copy, the steps that would restore it do not apply.
    const wanted = copied
      ? steps
      : steps.filter((line) => !/^(?:Copy-Item|Get-ChildItem) /.test(line));
    const script = ["$ErrorActionPreference = 'Stop'", ...wanted, `${last} --yes`].join("\n");
    console.log(script);
    const file = NodePath.join(root, "recover.ps1");
    await NodeFSP.writeFile(file, `\uFEFF${script}\nexit $LASTEXITCODE\n`);
    const { stdout } = await execFile(
      windowsPowerShellPath(process.env),
      ["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", file],
      { env, timeout: 300_000 },
    );
    console.log(stdout.trim());
    await settled(to);
  };
  /** From the new version back to `to`, whose database a newer one may have migrated. */
  const rollBack = async (to: string, since: number) => {
    const copies = (await NodeFSP.readdir(state)).filter((name) =>
      /^statev2\.sqlite\.pre-migration-v\d+$/.test(name),
    );
    const database = NodePath.join(state, "statev2.sqlite");
    for (const name of copies) {
      const copy = NodePath.join(state, name);
      if ((await NodeFSP.stat(copy)).mtimeMs < since) continue;
      await powershell(
        `Disable-ScheduledTask '${taskName}' | Out-Null; Stop-ScheduledTask '${taskName}'`,
      );
      await until("the server to stop", async () =>
        running().then(
          () => undefined,
          () => true,
        ),
      );
      await NodeFSP.copyFile(copy, database);
      for (const suffix of ["-wal", "-shm"])
        await NodeFSP.rm(`${database}${suffix}`, { force: true });
    }
    await installedNoli("update", "--rollback", "--yes");
    await settled(to);
  };

  const passed: Array<string> = [];
  const scenario = async (name: string, run: () => Promise<void>) => {
    const started = Date.now();
    console.log(`\n--- ${name}`);
    await run();
    passed.push(name);
    console.log(`--- passed in ${Math.round((Date.now() - started) / 1000)} s`);
  };

  try {
    feed = await serveRelease({
      target,
      version,
      candidate: NodePath.resolve(candidate),
      assets: NodePath.join(root, "assets"),
    });
    env = { ...env, ...feed.env };
    for (const [name, value] of Object.entries({ NOLI_HOME: home, ...feed.env })) {
      await setUser(name, value);
    }
    await NodeFSP.mkdir(project, { recursive: true });
    const unpacked = NodePath.join(root, "Downloads");
    await NodeFSP.mkdir(unpacked);
    await execFile(system32("tar.exe"), ["-xf", NodePath.resolve(old), "-C", unpacked]);
    const [folder] = await NodeFSP.readdir(unpacked);
    const download = NodePath.join(unpacked, folder!, "noli.exe");
    const from = (await noli(download, "--version")).trim().replace("noli v", "");
    NodeAssert.notEqual(from, version, "The older archive is the release");

    await scenario("noli.exe install", async () => {
      await noli(download, "install");
      await answers(from, UPDATE_MS);
      await installedNoli("project", "add", project);
      await settled(from);
      // The command on the PATH, and the same version again while it runs.
      const { stdout } = await execFile(system32("cmd.exe"), ["/d", "/c", command, "--version"]);
      NodeAssert.equal(stdout.trim(), `noli v${from}`);
      await noli(download, "install");
      await settled(from);
    });

    const updated = async () => {
      const since = Date.now();
      await requestUpdate();
      await answers(version, UPDATE_MS);
      await settled(version);
      return since;
    };
    await scenario("an update another machine asks for, and back", async () => {
      const since = await updated();
      NodeAssert.ok(await exists(programOf(from)), "The version before is gone");
      await rollBack(from, since);
    });

    // A crash, sign-out or restart of the machine at any step must leave a server that runs.
    for (const step of ["switched", "registered", "ended"] as const) {
      await scenario(`an updater killed after "${step}"`, async () => {
        const since = Date.now();
        await setUser("NOLI_UPDATE_QUALIFICATION_AFTER", `exit:${step}`);
        await requestUpdate();
        const left = await until(
          "the updater to be killed",
          async () => {
            const found = await attempt();
            return found !== null && !alive(found.pid) ? found : undefined;
          },
          UPDATE_MS,
        );
        await unsetUser("NOLI_UPDATE_QUALIFICATION_AFTER");
        console.log(`It left the attempt at ${left.phase}`);
        // Until the old server is ended it keeps running; after that the trigger starts the new one.
        await answers(step === "ended" ? version : from, TRIGGER_MS);
        NodeAssert.ok((await readTask())?.enabled, "The task is disabled");
        if (step !== "ended") {
          await installedNoli("update", "--resolve");
          await pointsAt(version);
          await installedNoli("service", "restart");
        }
        await settled(version);
        await rollBack(from, since);
      });
    }

    await scenario("an updater slower than the task's trigger", async () => {
      const since = Date.now();
      await setUser("NOLI_UPDATE_QUALIFICATION_AFTER", "wait:ended");
      await requestUpdate();
      await answers(version, UPDATE_MS);
      const waiting = await attempt();
      NodeAssert.ok(waiting && alive(waiting.pid), "The updater was faster than the trigger");
      await until(
        "the updater to end",
        async () => !alive(waiting.pid) || undefined,
        UPDATE_MS,
        1_000,
      );
      await unsetUser("NOLI_UPDATE_QUALIFICATION_AFTER");
      await settled(version);
      await rollBack(from, since);
    });

    await scenario("a new version that does not start", async () => {
      await setUser("NOLI_UPDATE_QUALIFICATION_HEALTH_SECONDS", "20");
      await requestUpdate();
      // The updater runs already; only servers started from now on read this and give up.
      await setUser("NOLI_PORT", "none");
      await until(
        "the failed update to be recorded",
        async () => (await attempt())?.phase === "health_failed" || undefined,
        UPDATE_MS,
        1_000,
      );
      await unsetUser("NOLI_PORT");
      await unsetUser("NOLI_UPDATE_QUALIFICATION_HEALTH_SECONDS");
      await goBack(from);
    });

    NodeAssert.deepEqual(feed.violations, [], "The updater sent an unexpected request");
    const sha = (await digest(NodePath.resolve(candidate))).toString("hex");
    NodeAssert.equal(sha, feed.sha, "The release file changed");
    await NodeFSP.writeFile(
      reportPath,
      `${JSON.stringify({ target, asset, sha256: sha, fromVersion: from, version, passed, feed: feed.requests, result: "passed" })}\n`,
      { flag: "wx" },
    );
    console.log(`\nQualified ${asset} (${sha}): ${from} -> ${version}`);
  } catch (error) {
    const show = (name: string, value: unknown) =>
      console.error(`--- ${name}\n${typeof value === "string" ? value : JSON.stringify(value)}`);
    show("task", await readTask().catch(String));
    show("installed", await NodeFSP.readdir(lib).catch(String));
    show("current", await current().catch(String));
    show("attempt", await attempt().catch(String));
    show("feed", feed?.requests ?? null);
    const logs = NodePath.join(state, "logs");
    for (const name of await NodeFSP.readdir(logs).catch(() => [])) {
      const text = await NodeFSP.readFile(NodePath.join(logs, name), "utf8").catch(() => "");
      if (text !== "") show(name, text.slice(-6_000));
    }
    throw error;
  } finally {
    feed?.close();
    // Deleting while iterating a set is well defined: each name comes up once.
    for (const name of set) await unsetUser(name).catch(console.error);
    const program = await current().then(programOf, () => null);
    if (program !== null && NodeFS.existsSync(program)) {
      await noli(program, "service", "uninstall").catch(console.error);
    }
    const remove = (path: string) =>
      NodeFSP.rm(path, { recursive: true, force: true, maxRetries: 20, retryDelay: 500 }).catch(
        console.error,
      );
    for (const path of [lib, command, root]) await remove(path);
  }
}

const target = values.target ?? "";
if (Object.hasOwn(ARCHES, target)) await qualify(target as UpdateTarget);
else {
  console.error(USAGE);
  process.exitCode = 2;
}

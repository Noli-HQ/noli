// oxlint-disable effecttsgo/node-builtin-import -- These tests install a real folder into a home on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import { installIdentityForProfile } from "@noli/shared/installIdentity";
import { WindowsTool } from "@noli/shared/ownerOnlyDirectory";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import packageJson from "../../package.json" with { type: "json" };
import * as ProcessRunner from "../processRunner.ts";
import * as UserService from "../service/UserService.ts";
import { installThisFolder } from "./windowsInstall.ts";

const { version } = packageJson;
const temps: Array<string> = [];
afterEach(() => {
  for (const dir of temps.splice(0)) NodeFS.rmSync(dir, { recursive: true, force: true });
});

function writeBuild(folder: string, reports: string, extra = "") {
  NodeFS.mkdirSync(NodePath.join(folder, "client"), { recursive: true });
  NodeFS.writeFileSync(
    NodePath.join(folder, "noli.exe"),
    `#!/bin/sh\necho "noli v${reports}"\n${extra}`,
    { mode: 0o755 },
  );
  NodeFS.writeFileSync(NodePath.join(folder, "noli-mesh.exe"), "mesh");
  NodeFS.writeFileSync(NodePath.join(folder, "client", "index.html"), "client");
}

/** A home, an unpacked download of this version, and what the service was told to do. */
function machine() {
  const root = NodeFS.realpathSync(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-windows-install-")),
  );
  temps.push(root);
  const home = NodePath.join(root, "home");
  const download = NodePath.join(root, "Downloads", "noli");
  writeBuild(download, version);
  const lib = NodePath.join(home, ".local", "lib", "noli");
  const command = NodePath.join(home, ".local", "bin", "noli.cmd");
  const calls: Array<string> = [];
  /** The version whose program the task runs. */
  const task: { version: string | null; definition: string } = { version: null, definition: "" };
  // Task Scheduler is recorded; the builds' own `--version` runs.
  const layerRunner = Layer.effect(
    ProcessRunner.ProcessRunner,
    Effect.gen(function* () {
      const real = yield* ProcessRunner.ProcessRunner;
      const answer = (stdout = "", code = 0) => ({
        stdout,
        stderr: "",
        code: ChildProcessSpawner.ExitCode(code),
        timedOut: false,
        stdoutTruncated: false,
        stderrTruncated: false,
        stdoutInvalidUtf8: false,
        stderrInvalidUtf8: false,
      });
      return ProcessRunner.ProcessRunner.of({
        run: (input) => {
          if (input.command.endsWith("powershell.exe")) return Effect.succeed(answer("4"));
          if (!input.command.endsWith("schtasks.exe")) return real.run(input);
          return Effect.sync(() => {
            const [verb] = input.args;
            if (verb === "/Query") {
              return task.version === null ? answer("", 0x80070002) : answer(task.definition);
            }
            calls.push(verb!);
            if (verb === "/Create") {
              const file = input.args[input.args.indexOf("/XML") + 1]!;
              task.definition = NodeFS.readFileSync(file, "utf16le");
              task.version = /([^/]+)\/noli\.exe" serve/.exec(task.definition)?.[1] ?? null;
            }
            return answer();
          });
        },
      });
    }),
  ).pipe(Layer.provide(ProcessRunner.layer), Layer.provide(NodeServices.layer));
  const install = (from = download, skipService = false) =>
    installThisFolder({ skipService }).pipe(
      Effect.provide(
        Layer.mergeAll(
          UserService.layer.pipe(Layer.provide(layerRunner), Layer.provide(NodeServices.layer)),
          layerRunner,
          NodeServices.layer,
        ),
      ),
      Effect.provideService(WindowsTool, () =>
        Effect.succeed('"machine\\someone","S-1-5-21-1"\r\n'),
      ),
      Effect.provideService(HostProcess.Platform, "win32"),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.provideService(HostProcess.IsExecutable, true),
      Effect.provideService(HostProcess.ExecutablePath, NodePath.join(from, "noli.exe")),
    );
  const read = (path: string) => NodeFS.readFileSync(path, "utf8");
  return { download, lib, command, calls, task, install, read };
}

describe("noli.exe install", () => {
  it.live("installs beside older versions, and keeps the one before for a rollback", () =>
    Effect.gen(function* () {
      const { lib, command, task, install, read } = machine();
      for (const older of ["0.0.1", "0.0.2"]) writeBuild(NodePath.join(lib, older), older);
      NodeFS.writeFileSync(NodePath.join(lib, "current"), "0.0.2\n");
      // One a crash left, and one Noli knows nothing about.
      for (const name of [".removed-0.0.0.12", ".install-backup"]) {
        NodeFS.mkdirSync(NodePath.join(lib, name));
      }
      yield* install();
      expect(read(NodePath.join(lib, "current")).trim()).toBe(version);
      expect(read(NodePath.join(lib, version, "client", "index.html"))).toBe("client");
      expect(read(command)).toContain(String.raw`"%~dp0..\lib\noli\%NOLI_CURRENT%\noli.exe" %*`);
      expect(task.version).toBe(version);
      expect(NodeFS.readdirSync(lib).toSorted()).toEqual(
        [version, "0.0.2", "current", ".install-backup"].toSorted(),
      );
    }),
  );

  // Windows cannot replace the folder of a program that runs.
  it.live("stops the server only to replace files of its version that differ", () =>
    Effect.gen(function* () {
      const { lib, download, calls, task, install, read } = machine();
      const restarted = ["/Create", "/End", "/Run"];
      yield* install();
      yield* install();
      yield* install(NodePath.join(lib, version));
      expect(calls).toEqual(["/Create", "/Run", ...restarted, ...restarted]);
      writeBuild(download, version, "# rebuilt\n");
      yield* install();
      // The task runs the unpacked copy while the installed one is replaced.
      expect(calls.slice(8)).toEqual([...restarted, ...restarted]);
      expect(task.version).toBe(version);
      expect(read(NodePath.join(lib, version, "noli.exe"))).toContain("# rebuilt");
    }),
  );

  it.live("refuses what Noli did not write, and a build that does not run", () =>
    Effect.gen(function* () {
      const { lib, command, download, calls, install, read } = machine();
      NodeFS.mkdirSync(NodePath.dirname(command), { recursive: true });
      NodeFS.writeFileSync(command, "@echo mine\r\n");
      expect(yield* Effect.flip(install())).toMatchObject({ path: command });
      expect(read(command)).toBe("@echo mine\r\n");
      NodeFS.rmSync(command);

      NodeFS.mkdirSync(NodePath.join(lib, version), { recursive: true });
      expect(yield* Effect.flip(install())).toMatchObject({ path: NodePath.join(lib, version) });
      NodeFS.rmSync(NodePath.join(lib, version), { recursive: true });

      writeBuild(download, "9.9.9");
      expect(yield* Effect.flip(install())).toMatchObject({ _tag: "HeadlessUpdateVersionError" });
      expect(NodeFS.readdirSync(lib)).toEqual([]);
      expect(calls).toEqual([]);
    }),
  );

  it.live("installs Canary side-by-side without modifying Stable folders, noli.cmd, or tasks", () =>
    Effect.gen(function* () {
      const root = NodeFS.realpathSync(
        NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-windows-install-canary-")),
      );
      temps.push(root);
      const home = NodePath.join(root, "home");
      const stableLib = NodePath.join(home, ".local", "lib", "noli");
      const stableBin = NodePath.join(home, ".local", "bin", "noli.cmd");
      writeBuild(NodePath.join(stableLib, "1.2.0"), "1.2.0");
      NodeFS.writeFileSync(NodePath.join(stableLib, "current"), "1.2.0\n");
      NodeFS.mkdirSync(NodePath.dirname(stableBin), { recursive: true });
      NodeFS.writeFileSync(
        stableBin,
        "@echo off\r\nrem Managed by Noli (noli.exe install). Do not edit.\r\n",
      );

      const canaryVersion = "1.2.0-canary.20261221.1";
      const canaryIdentity = installIdentityForProfile("canary");
      const download = NodePath.join(root, "Downloads", "noli-canary");
      writeBuild(download, canaryVersion);
      const createdTasks: Array<string> = [];
      const layerRunner = Layer.effect(
        ProcessRunner.ProcessRunner,
        Effect.gen(function* () {
          const real = yield* ProcessRunner.ProcessRunner;
          const answer = (stdout = "", code = 0) => ({
            stdout,
            stderr: "",
            code: ChildProcessSpawner.ExitCode(code),
            timedOut: false,
            stdoutTruncated: false,
            stderrTruncated: false,
            stdoutInvalidUtf8: false,
            stderrInvalidUtf8: false,
          });
          return ProcessRunner.ProcessRunner.of({
            run: (input) => {
              if (input.command.endsWith("powershell.exe")) return Effect.succeed(answer("4"));
              if (!input.command.endsWith("schtasks.exe")) return real.run(input);
              const [verb] = input.args;
              if (verb === "/Query") return Effect.succeed(answer("", 0x80070002));
              if (verb === "/Create") {
                createdTasks.push(input.args[input.args.indexOf("/TN") + 1]!);
              }
              return Effect.succeed(answer());
            },
          });
        }),
      ).pipe(Layer.provide(ProcessRunner.layer), Layer.provide(NodeServices.layer));

      const result = yield* installThisFolder({
        skipService: false,
        version: canaryVersion,
        identity: canaryIdentity,
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            UserService.layerWith({ identity: canaryIdentity }).pipe(
              Layer.provide(layerRunner),
              Layer.provide(NodeServices.layer),
            ),
            layerRunner,
            NodeServices.layer,
          ),
        ),
        Effect.provideService(WindowsTool, () =>
          Effect.succeed('"machine\\someone","S-1-5-21-1"\r\n'),
        ),
        Effect.provideService(HostProcess.Platform, "win32"),
        Effect.provideService(HostProcess.HomeDirectory, home),
        Effect.provideService(HostProcess.IsExecutable, true),
        Effect.provideService(HostProcess.ExecutablePath, NodePath.join(download, "noli.exe")),
      );

      // Stable install is untouched.
      expect(NodeFS.readFileSync(NodePath.join(stableLib, "current"), "utf8").trim()).toBe("1.2.0");
      expect(NodeFS.readFileSync(stableBin, "utf8")).toContain(
        "Managed by Noli (noli.exe install)",
      );

      // Canary uses its own lib folder, noli-canary.cmd, and scheduled task.
      const canaryLib = NodePath.join(home, ".local", "lib", "noli-canary");
      const canaryCmd = NodePath.join(home, ".local", "bin", "noli-canary.cmd");
      expect(result.command).toBe(canaryCmd);
      expect(result.task).toBe("Noli Canary server S-1-5-21-1");
      expect(createdTasks).toEqual(["Noli Canary server S-1-5-21-1"]);
      expect(NodeFS.readFileSync(NodePath.join(canaryLib, "current"), "utf8").trim()).toBe(
        canaryVersion,
      );
      const cmdText = NodeFS.readFileSync(canaryCmd, "utf8");
      expect(cmdText).toContain(canaryIdentity.windowsInstallCommandMarker);
      expect(cmdText).toContain(String.raw`"%~dp0..\lib\noli-canary\%NOLI_CURRENT%\noli.exe" %*`);
    }),
  );
});

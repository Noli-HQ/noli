// oxlint-disable effecttsgo/node-builtin-import -- tests stage a temporary home on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import { installIdentityForProfile } from "@noli/shared/installIdentity";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { WindowsTool } from "@noli/shared/ownerOnlyDirectory";
import * as ProcessRunner from "../processRunner.ts";
import * as UserService from "./UserService.ts";

const UID = 1000;

const output = (stdout = ""): ProcessRunner.ProcessRunOutput => ({
  stdout,
  stderr: "",
  code: ChildProcessSpawner.ExitCode(0),
  timedOut: false,
  stdoutTruncated: false,
  stderrTruncated: false,
  stdoutInvalidUtf8: false,
  stderrInvalidUtf8: false,
});

/** A home with `~/.local/lib/noli/current/noli` in place, as `install.sh` leaves it. */
const makeHome = () => {
  const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-user-service-"));
  const versionDir = NodePath.join(home, ".local", "lib", "noli", "1.2.3");
  NodeFS.mkdirSync(versionDir, { recursive: true });
  NodeFS.writeFileSync(NodePath.join(versionDir, "noli"), "#!/bin/sh\n", { mode: 0o755 });
  NodeFS.symlinkSync("1.2.3", NodePath.join(home, ".local", "lib", "noli", "current"));
  return home;
};

const withService = <A, E>(
  input: {
    readonly platform: NodeJS.Platform;
    readonly home: string;
    readonly linger?: "yes" | "no";
    readonly xdgConfigHome?: string;
    readonly executablePath?: string;
  },
  use: (service: UserService.UserService["Service"]) => Effect.Effect<A, E>,
) => {
  const calls: Array<ReadonlyArray<string>> = [];
  const run: ProcessRunner.ProcessRunner["Service"]["run"] = (request) =>
    Effect.sync(() => {
      const argv = [request.command, ...request.args];
      if (request.command === "loginctl") return output(`${input.linger ?? "yes"}\n`);
      calls.push(argv);
      return output();
    });
  return UserService.UserService.pipe(
    Effect.flatMap(use),
    Effect.provide(
      UserService.layer.pipe(
        Layer.provide(Layer.succeed(ProcessRunner.ProcessRunner, { run })),
        Layer.provide(NodeServices.layer),
      ),
    ),
    Effect.provideService(HostProcess.Platform, input.platform),
    Effect.provideService(HostProcess.HomeDirectory, input.home),
    Effect.provideService(HostProcess.UserId, UID),
    Effect.provideService(HostProcess.ExecutablePath, input.executablePath ?? process.execPath),
    Effect.provideService(HostProcess.Environment, {
      PATH: "/opt/tools/bin:/usr/bin:/bin",
      ...(input.xdgConfigHome === undefined ? {} : { XDG_CONFIG_HOME: input.xdgConfigHome }),
    }),
    Effect.map((value) => ({ value, calls })),
  );
};

const unitPath = (home: string) =>
  NodePath.join(home, ".config", "systemd", "user", "noli.service");
const plistPath = (home: string) =>
  NodePath.join(home, "Library", "LaunchAgents", "codes.noli.server.plist");

describe("UserService on Linux", () => {
  it.effect("writes a marked unit that runs the current version and starts it", () =>
    Effect.gen(function* () {
      const home = makeHome();
      const { value, calls } = yield* withService(
        { platform: "linux", home, linger: "no" },
        (s) => s.install,
      );

      const unit = NodeFS.readFileSync(unitPath(home), "utf8");
      expect(unit.split("\n")[0]).toBe("# Managed by Noli (noli service install). Do not edit.");
      expect(unit).toContain("\nExecStart=%h/.local/lib/noli/current/noli serve\n");
      expect(unit).toContain("\nRestart=always\n");
      expect(unit).toContain("\nWantedBy=default.target\n");
      expect(value).toEqual({
        manager: "systemd",
        unitPath: unitPath(home),
        replaced: false,
        lingerOff: true,
      });
      expect(calls).toEqual([
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "noli.service"],
      ]);
    }),
  );

  it.effect("restarts the service when it replaces its own unit", () =>
    Effect.gen(function* () {
      const home = makeHome();
      yield* withService({ platform: "linux", home }, (s) => s.install);
      const { value, calls } = yield* withService({ platform: "linux", home }, (s) => s.install);

      expect(value.replaced).toBe(true);
      expect(value.lingerOff).toBe(false);
      expect(calls).toEqual([
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "noli.service"],
        ["systemctl", "--user", "restart", "noli.service"],
      ]);
    }),
  );

  it.effect("follows an absolute XDG_CONFIG_HOME", () =>
    Effect.gen(function* () {
      const home = makeHome();
      const config = NodePath.join(home, "xdg");
      const { value } = yield* withService(
        { platform: "linux", home, xdgConfigHome: config },
        (s) => s.install,
      );
      expect(value.unitPath).toBe(NodePath.join(config, "systemd", "user", "noli.service"));
    }),
  );

  it.effect("refuses to overwrite or remove a unit it did not write", () =>
    Effect.gen(function* () {
      const home = makeHome();
      const foreign = "[Service]\nExecStart=/usr/bin/something-else\n";
      NodeFS.mkdirSync(NodePath.dirname(unitPath(home)), { recursive: true });
      NodeFS.writeFileSync(unitPath(home), foreign);

      const install = yield* withService({ platform: "linux", home }, (s) =>
        Effect.flip(s.install),
      );
      const uninstall = yield* withService({ platform: "linux", home }, (s) =>
        Effect.flip(s.uninstall),
      );

      expect(install.value._tag).toBe("UserServiceUnmanagedError");
      expect(uninstall.value._tag).toBe("UserServiceUnmanagedError");
      expect(install.calls).toEqual([]);
      expect(uninstall.calls).toEqual([]);
      expect(NodeFS.readFileSync(unitPath(home), "utf8")).toBe(foreign);
    }),
  );

  it.effect("refuses to replace a symlinked unit, even one pointing at a managed file", () =>
    Effect.gen(function* () {
      const home = makeHome();
      yield* withService({ platform: "linux", home }, (s) => s.install);
      const elsewhere = NodePath.join(home, "elsewhere.service");
      NodeFS.renameSync(unitPath(home), elsewhere);
      NodeFS.symlinkSync(elsewhere, unitPath(home));

      const { value } = yield* withService({ platform: "linux", home }, (s) =>
        Effect.flip(s.install),
      );
      expect(value._tag).toBe("UserServiceUnmanagedError");
    }),
  );

  it.effect("refuses when Noli is not installed under ~/.local/lib/noli/current", () =>
    Effect.gen(function* () {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-user-service-"));
      const { value, calls } = yield* withService({ platform: "linux", home }, (s) =>
        Effect.flip(s.install),
      );
      expect(value._tag).toBe("UserServiceExecutableMissingError");
      expect(calls).toEqual([]);
      expect(NodeFS.existsSync(unitPath(home))).toBe(false);
    }),
  );

  it.effect("runs /usr/bin/noli for the .deb install, which needs nothing under ~/.local", () =>
    Effect.gen(function* () {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-user-service-"));
      const { calls } = yield* withService(
        { platform: "linux", home, executablePath: "/usr/lib/noli/noli" },
        (s) => s.install,
      );
      const unit = NodeFS.readFileSync(unitPath(home), "utf8");
      expect(unit).toContain("\nExecStart=/usr/bin/noli serve\n");
      expect(unit).not.toContain(".local");
      expect(calls).toEqual([
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", "noli.service"],
      ]);
    }),
  );

  it.effect("uninstall stops, removes the unit and reloads", () =>
    Effect.gen(function* () {
      const home = makeHome();
      yield* withService({ platform: "linux", home }, (s) => s.install);
      const { value, calls } = yield* withService({ platform: "linux", home }, (s) => s.uninstall);

      expect(value).toBe(true);
      expect(NodeFS.existsSync(unitPath(home))).toBe(false);
      expect(calls).toEqual([
        ["systemctl", "--user", "disable", "--now", "noli.service"],
        ["systemctl", "--user", "daemon-reload"],
      ]);
      const again = yield* withService({ platform: "linux", home }, (s) => s.uninstall);
      expect(again.value).toBe(false);
      expect(again.calls).toEqual([]);
    }),
  );
});

describe("UserService on macOS", () => {
  it.effect("writes a marked launch agent and bootstraps it", () =>
    Effect.gen(function* () {
      const home = makeHome();
      const { value, calls } = yield* withService({ platform: "darwin", home }, (s) => s.install);

      const plist = NodeFS.readFileSync(plistPath(home), "utf8");
      expect(plist).toContain("\n<!-- Managed by Noli (noli service install). Do not edit. -->\n");
      expect(plist).toContain("<string>codes.noli.server</string>");
      expect(plist).toContain(
        `<string>${home}/.local/lib/noli/current/noli</string>\n    <string>serve</string>`,
      );
      expect(plist).toContain("<string>/opt/tools/bin:/usr/bin:/bin</string>");
      expect(plist).toContain("<key>KeepAlive</key>\n  <true/>");
      expect(value).toEqual({
        manager: "launchd",
        unitPath: plistPath(home),
        replaced: false,
        lingerOff: false,
      });
      expect(calls).toEqual([
        ["launchctl", "enable", `gui/${UID}/codes.noli.server`],
        ["launchctl", "bootstrap", `gui/${UID}`, plistPath(home)],
      ]);
    }),
  );

  it.effect("boots out the previous agent before replacing it, and on uninstall", () =>
    Effect.gen(function* () {
      const home = makeHome();
      yield* withService({ platform: "darwin", home }, (s) => s.install);
      const reinstall = yield* withService({ platform: "darwin", home }, (s) => s.install);
      expect(reinstall.calls).toEqual([
        ["launchctl", "bootout", `gui/${UID}/codes.noli.server`],
        ["launchctl", "enable", `gui/${UID}/codes.noli.server`],
        ["launchctl", "bootstrap", `gui/${UID}`, plistPath(home)],
      ]);

      const uninstall = yield* withService({ platform: "darwin", home }, (s) => s.uninstall);
      expect(uninstall.value).toBe(true);
      expect(uninstall.calls).toEqual([["launchctl", "bootout", `gui/${UID}/codes.noli.server`]]);
      expect(NodeFS.existsSync(plistPath(home))).toBe(false);
    }),
  );

  it.effect("refuses to overwrite a plist it did not write", () =>
    Effect.gen(function* () {
      const home = makeHome();
      NodeFS.mkdirSync(NodePath.dirname(plistPath(home)), { recursive: true });
      NodeFS.writeFileSync(plistPath(home), "<plist/>\n");
      const { value, calls } = yield* withService({ platform: "darwin", home }, (s) =>
        Effect.flip(s.install),
      );
      expect(value._tag).toBe("UserServiceUnmanagedError");
      expect(calls).toEqual([]);
    }),
  );
});

describe("UserService on Windows", () => {
  const SID = "S-1-5-21-1-2-3-1001";
  const TASK = `Noli server ${SID}`;
  const NOLI = String.raw`C:\Users\R&D\noli-1.2.3-win32-x64\noli.exe`;
  const MARKER = "Managed by Noli (noli service install). Do not edit.";
  const SCHTASKS = String.raw`C:\Windows\System32\schtasks.exe`;

  /** `registered` is the description of the task Task Scheduler holds, or null for none. */
  const withTask = <A, E>(
    input: {
      registered: string | null;
      state?: string;
      /** Task Scheduler takes the definition, and the command fails all the same. */
      createTimesOut?: boolean;
      createRefused?: boolean;
      packaged?: boolean;
      /** Prepares the home before the service is used. */
      home?: (home: string) => void;
      ended?: (home: string) => void;
      executable?: (home: string) => string;
    },
    use: (service: UserService.UserService["Service"]) => Effect.Effect<A, E>,
  ) => {
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-windows-service-"));
    input.home?.(home);
    const calls: Array<string> = [];
    let definition = "";
    const run: ProcessRunner.ProcessRunner["Service"]["run"] = (request) =>
      Effect.sync(() => {
        const [verb, ...rest] = request.args;
        if (request.command !== SCHTASKS) return output(`${input.state ?? "3"}\r\n`);
        if (verb === "/Query") {
          return input.registered === null
            ? { ...output(), code: ChildProcessSpawner.ExitCode(0x80070002) }
            : output(
                definition ||
                  (input.registered.includes("<Task")
                    ? input.registered
                    : `<Task><Description>${input.registered}</Description></Task>`),
              );
        }
        const file = rest[rest.indexOf("/XML") + 1];
        if (verb === "/Create" && input.createRefused === true) {
          return { ...output(), code: ChildProcessSpawner.ExitCode(1) };
        }
        if (verb === "/Create") definition = NodeFS.readFileSync(file!, "utf16le");
        if (verb === "/End") input.ended?.(home);
        if (verb === "/Create" && input.createTimesOut === true) {
          return { ...output(), code: ChildProcessSpawner.ExitCode(1) };
        }
        calls.push(request.args.filter((arg) => arg !== file || verb !== "/Create").join(" "));
        return output();
      });
    return UserService.UserService.pipe(
      Effect.flatMap(use),
      Effect.provide(
        UserService.layer.pipe(
          Layer.provide(Layer.succeed(ProcessRunner.ProcessRunner, { run })),
          Layer.provide(NodeServices.layer),
        ),
      ),
      Effect.provideService(WindowsTool, () => Effect.succeed(`"machine\\someone","${SID}"\r\n`)),
      Effect.provideService(HostProcess.Platform, "win32"),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.provideService(HostProcess.ExecutablePath, input.executable?.(home) ?? NOLI),
      Effect.provideService(HostProcess.IsExecutable, input.packaged ?? true),
      Effect.provideService(HostProcess.Environment, { SystemRoot: String.raw`C:\Windows` }),
      Effect.map((value) => ({ value, calls, definition })),
    );
  };

  it.effect("registers a hidden, unelevated task for this user and starts it", () =>
    Effect.gen(function* () {
      const { value, calls, definition } = yield* withTask({ registered: null }, (s) => s.install);
      expect(value).toEqual({
        manager: "schtasks",
        unitPath: TASK,
        replaced: false,
        lingerOff: false,
      });
      expect(calls).toEqual([`/Create /TN ${TASK} /XML /F`, `/Run /TN ${TASK}`]);
      // schtasks reads UTF-16 only with its byte order mark.
      expect(definition.startsWith("\uFEFF<Task ")).toBe(true);
      expect(definition).toContain(MARKER);
      expect(definition.split(`<UserId>${SID}</UserId>`)).toHaveLength(3);
      expect(definition).toContain("<RunLevel>LeastPrivilege</RunLevel>");
      expect(definition).toContain(String.raw`<Command>C:\Windows\System32\conhost.exe</Command>`);
      expect(definition).toContain(
        `<Arguments>--headless "${NOLI.replace("&", "&amp;")}" serve</Arguments>`,
      );
    }),
  );

  it.effect("replaces the task before it ends the old server, and ends it before removing", () =>
    Effect.gen(function* () {
      const replaced = yield* withTask({ registered: MARKER }, (s) => s.install);
      expect(replaced.value.replaced).toBe(true);
      // Its trigger starts the new program from then on, whatever happens to this one.
      expect(replaced.calls).toEqual([
        `/Create /TN ${TASK} /XML /F`,
        `/End /TN ${TASK}`,
        `/Run /TN ${TASK}`,
      ]);

      const removed = yield* withTask({ registered: MARKER }, (s) => s.uninstall);
      // Disabled first, or the repeating trigger starts it again.
      expect(removed.calls).toEqual([
        `/Change /TN ${TASK} /DISABLE`,
        `/End /TN ${TASK}`,
        `/Delete /TN ${TASK} /F`,
        `/Delete /TN ${TASK.replace("server", "update")} /F`,
      ]);
    }),
  );

  it.live("waits for the old server's end, which a new server may have followed already", () =>
    Effect.gen(function* () {
      const record = (home: string, ownerId: string) => {
        const dir = NodePath.join(home, ".noli", "userdata");
        NodeFS.mkdirSync(dir, { recursive: true });
        NodeFS.writeFileSync(
          NodePath.join(dir, "server-runtime.json"),
          JSON.stringify({
            version: 1,
            pid: process.pid,
            ownerId,
            port: 1,
            origin: "http://127.0.0.1:1",
            startedAt: "2026-01-01T00:00:00.000Z",
          }),
        );
        return NodePath.join(dir, "server-owner.sqlite");
      };
      let lock: NodeSqlite.DatabaseSync | undefined;
      const { calls } = yield* withTask(
        {
          registered: MARKER,
          home: (home) => {
            lock = new NodeSqlite.DatabaseSync(record(home, "old"));
            lock.exec("BEGIN EXCLUSIVE");
          },
          // The trigger was faster than this look, so the home stays held.
          ended: (home) => void record(home, "new"),
        },
        (s) => s.restart,
      ).pipe(Effect.ensuring(Effect.sync(() => lock?.close())));
      expect(calls.at(-1)).toBe(`/Run /TN ${TASK}`);
    }),
  );

  it.effect("runs the current version, whichever installed one asks", () =>
    Effect.gen(function* () {
      const program = (home: string, version: string) =>
        NodePath.join(home, ".local", "lib", "noli", version, "noli.exe");
      const { definition } = yield* withTask(
        {
          registered: null,
          home: (home) => {
            for (const version of ["1.0.0", "2.0.0"]) {
              NodeFS.mkdirSync(NodePath.dirname(program(home, version)), { recursive: true });
              NodeFS.writeFileSync(program(home, version), "");
              NodeFS.writeFileSync(
                NodePath.join(NodePath.dirname(program(home, version)), "noli-mesh.exe"),
                "",
              );
            }
            NodeFS.writeFileSync(NodePath.join(home, ".local/lib/noli/current"), "2.0.0\r\n");
          },
          executable: (home) => program(home, "1.0.0"),
        },
        (s) => s.install,
      );
      expect(definition).toContain(`${NodePath.join("noli", "2.0.0", "noli.exe")}" serve`);
    }),
  );

  it.effect("reads the task before it calls a failed change a failure", () =>
    Effect.gen(function* () {
      const timedOut = yield* withTask({ registered: MARKER, createTimesOut: true }, (s) =>
        s.task!.register(NOLI),
      );
      expect(timedOut.definition).toContain("noli.exe");
      // The same program, but switched off by hand: the change that would enable it did fail.
      const disabled = timedOut.definition.replace(
        "<Settings>",
        "<Settings><Enabled>false</Enabled>",
      );
      const refused = yield* withTask({ registered: disabled, createRefused: true }, (s) =>
        Effect.flip(s.task!.register(NOLI)),
      );
      expect(refused.value._tag).toBe("UserServiceCommandError");
    }),
  );

  it.effect("runs an update in a second task that nothing starts by itself", () =>
    Effect.gen(function* () {
      const { calls, definition } = yield* withTask({ registered: null }, (s) =>
        s.task!.runOnce(NOLI, ["update", "--release", "2.0.0", "--base-dir", "D:\\"]),
      );
      const name = TASK.replace("server", "update");
      expect(calls).toEqual([`/Create /TN ${name} /XML /F`, `/Run /TN ${name}`]);
      expect(definition).not.toContain("<Triggers>");
      expect(definition).toContain(
        String.raw`&amp;D\noli-1.2.3-win32-x64\noli.exe" update --release 2.0.0 --base-dir "D:\\"</Arguments>`,
      );
    }),
  );

  it.effect("leaves someone else's task alone, and refuses the desktop app's own server", () =>
    Effect.gen(function* () {
      const other = yield* withTask({ registered: "A backup" }, (s) => Effect.flip(s.uninstall));
      expect(other.value._tag).toBe("UserServiceUnmanagedError");
      expect(other.calls).toEqual([]);
      const app = yield* withTask({ registered: null, packaged: false }, (s) =>
        Effect.flip(s.install),
      );
      expect(app.value._tag).toBe("UserServiceNotPackagedError");
    }),
  );

  it.effect("reads the task's state without its translated text", () =>
    Effect.gen(function* () {
      const status = (state: string) =>
        withTask({ registered: MARKER, state }, (s) => s.status).pipe(Effect.map((r) => r.value));
      expect(yield* status("4")).toMatchObject({ unit: "managed", enabled: true, running: true });
      expect(yield* status("1")).toMatchObject({ enabled: false, running: false });
      const absent = yield* withTask({ registered: null }, (s) => s.status);
      expect(absent.value).toMatchObject({ unit: "absent", enabled: false, running: false });
    }),
  );
});

describe("UserService side-by-side Canary isolation", () => {
  const canaryIdentity = installIdentityForProfile("canary");

  it.effect(
    "installs Linux noli-canary.service and macOS launchd plist without touching Stable",
    () =>
      Effect.gen(function* () {
        const home = makeHome();
        const canaryDir = NodePath.join(
          home,
          ".local",
          "lib",
          "noli-canary",
          "1.2.3-canary.20261221.1",
        );
        NodeFS.mkdirSync(canaryDir, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(canaryDir, "noli"), "#!/bin/sh\n", { mode: 0o755 });
        NodeFS.symlinkSync(
          "1.2.3-canary.20261221.1",
          NodePath.join(home, ".local", "lib", "noli-canary", "current"),
        );

        yield* withService({ platform: "linux", home }, (s) => s.install);
        const stableUnitBefore = NodeFS.readFileSync(unitPath(home), "utf8");

        const canaryCalls: Array<ReadonlyArray<string>> = [];
        const runCanary: ProcessRunner.ProcessRunner["Service"]["run"] = (request) =>
          Effect.sync(() => {
            if (request.command === "loginctl") return output("yes\n");
            canaryCalls.push([request.command, ...request.args]);
            return output();
          });

        const linuxCanary = yield* UserService.UserService.pipe(
          Effect.flatMap((s) => s.install),
          Effect.provide(
            UserService.layerWith({ identity: canaryIdentity }).pipe(
              Layer.provide(Layer.succeed(ProcessRunner.ProcessRunner, { run: runCanary })),
              Layer.provide(NodeServices.layer),
            ),
          ),
          Effect.provideService(HostProcess.Platform, "linux"),
          Effect.provideService(HostProcess.HomeDirectory, home),
          Effect.provideService(HostProcess.UserId, UID),
          Effect.provideService(HostProcess.ExecutablePath, NodePath.join(canaryDir, "noli")),
          Effect.provideService(HostProcess.Environment, { PATH: "/usr/bin:/bin" }),
        );

        const canaryUnitPath = NodePath.join(
          home,
          ".config",
          "systemd",
          "user",
          "noli-canary.service",
        );
        expect(linuxCanary.unitPath).toBe(canaryUnitPath);
        expect(NodeFS.readFileSync(unitPath(home), "utf8")).toBe(stableUnitBefore);
        const canaryUnit = NodeFS.readFileSync(canaryUnitPath, "utf8");
        expect(canaryUnit).toContain(`# ${canaryIdentity.serviceManagedMarker}`);
        expect(canaryUnit).toContain("\nDescription=Noli (Canary) server\n");
        expect(canaryUnit).toContain("\nExecStart=%h/.local/lib/noli-canary/current/noli serve\n");
        expect(canaryCalls).toEqual([
          ["systemctl", "--user", "daemon-reload"],
          ["systemctl", "--user", "enable", "--now", "noli-canary.service"],
        ]);

        const macCanary = yield* UserService.UserService.pipe(
          Effect.flatMap((s) => s.install),
          Effect.provide(
            UserService.layerWith({ identity: canaryIdentity }).pipe(
              Layer.provide(Layer.succeed(ProcessRunner.ProcessRunner, { run: runCanary })),
              Layer.provide(NodeServices.layer),
            ),
          ),
          Effect.provideService(HostProcess.Platform, "darwin"),
          Effect.provideService(HostProcess.HomeDirectory, home),
          Effect.provideService(HostProcess.UserId, UID),
          Effect.provideService(HostProcess.ExecutablePath, NodePath.join(canaryDir, "noli")),
          Effect.provideService(HostProcess.Environment, { PATH: "/usr/bin:/bin" }),
        );

        const canaryPlistPath = NodePath.join(
          home,
          "Library",
          "LaunchAgents",
          "codes.noli.canary.server.plist",
        );
        expect(macCanary.unitPath).toBe(canaryPlistPath);
        const plist = NodeFS.readFileSync(canaryPlistPath, "utf8");
        expect(plist).toContain(`<!-- ${canaryIdentity.serviceManagedMarker} -->`);
        expect(plist).toContain("<string>codes.noli.canary.server</string>");
        expect(plist).toContain(".local/lib/noli-canary/current/noli</string>");
        expect(plist).toContain("Library/Logs/codes.noli.canary.server.log</string>");
        expect(NodeFS.existsSync(plistPath(home))).toBe(false);
      }),
  );
});

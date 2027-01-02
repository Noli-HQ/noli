// oxlint-disable effecttsgo/node-builtin-import -- the tests stage real SSH config files in a temp home and run real ssh and sh.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerConfig from "../config.ts";
import { WindowsTool } from "@noli/shared/ownerOnlyDirectory";
import * as MeshControl from "./MeshControl.ts";
import * as MeshControlTestkit from "./MeshControl.testkit.ts";
import { containerThreadSlug } from "../containers/ContainerPaths.ts";
import * as MeshPaths from "./MeshPaths.ts";
import * as MeshSsh from "./MeshSsh.ts";

const BUILD_BOX = "a".repeat(64);
const LAPTOP = "b".repeat(64);
const CHAT_ONLY = "c".repeat(64);
// Quotes and percent signs must survive both OpenSSH's token expansion and the shell.
const CONTROL = "/run/user/1000/noli mesh/it's%h.sock";
const WINDOWS_CONTROL = "C:\\Users\\R&D\\.noli\\userdata\\mesh.sock";
const EXECUTABLE = "/opt/Noli/noli";
const HAS_SSH = NodeFS.existsSync("/usr/bin/ssh");

const hostKey = (byte: number) =>
  `ssh-ed25519 ${Buffer.concat([
    Buffer.from("\0\0\0\x0bssh-ed25519\0\0\0\x20", "latin1"),
    Buffer.alloc(32, byte),
  ]).toString("base64")}`;

interface Fixture {
  servers: Array<{ instance_id: string; peer_id: string; name: string }>;
  keys: Map<string, string>;
  helperDown: boolean;
  /** What the helper says of a server that serves no key. */
  refusal: string;
  /** This machine's own instance id. */
  self?: string;
}

const newFixture = (): Fixture => ({
  servers: [
    { instance_id: BUILD_BOX, peer_id: "p1", name: "Build Box" },
    { instance_id: LAPTOP, peer_id: "p2", name: "laptop" },
    { instance_id: CHAT_ONLY, peer_id: "p3", name: "Phone relay" },
  ],
  keys: new Map([
    [BUILD_BOX, hostKey(1)],
    [LAPTOP, hostKey(2)],
  ]),
  helperDown: false,
  refusal: "the paired server does not allow SSH for this device",
});

const helperStatus = (fixture: Fixture): MeshControl.HelperStatus => ({
  enabled: true,
  state: "online",
  auth_url: null,
  error: null,
  instance_id: fixture.self ?? "this-machine",
  name: "this-machine",
  peers: [],
  servers: fixture.servers,
  controllers: [],
  pairings: [],
});

/** One Noli home's alias managers over the temporary `home`, never the real `~/.ssh`. */
const sshFor = (
  home: string,
  fixture: Fixture,
  options: {
    readonly stateDir?: string;
    readonly controlPath?: string;
    readonly environment?: NodeJS.ProcessEnv;
    /** The System32 commands a Windows home ran. */
    readonly windows?: Array<ReadonlyArray<string>>;
    /** The script `noli` runs from, when it is not one executable. */
    readonly entrypoint?: string;
    /** Stubbed `noli-mesh --version` output; null simulates no 0.2.3+ helper (default). */
    readonly helperVersion?: string | null;
    /** Virtual files (path -> realpath) reported as existing outside `os.tmpdir()`. */
    readonly virtualFiles?: Readonly<Record<string, string>>;
    /** Privately provided `ServerConfig.meshHelperPath` (mirrors `cli/mesh.ts`). */
    readonly meshHelperPath?: string;
  } = {},
) => {
  const spawner = ChildProcessSpawner.make(() =>
    Effect.succeed(
      ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(options.helperVersion ? 0 : 1)),
        exitStatus: Effect.succeed({
          _tag: "Exited" as const,
          code: ChildProcessSpawner.ExitCode(options.helperVersion ? 0 : 1),
        }),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: options.helperVersion
          ? Stream.encodeText(Stream.make(options.helperVersion))
          : Stream.empty,
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      }),
    ),
  );
  const baseServices =
    options.virtualFiles === undefined
      ? NodeServices.layer
      : Layer.mergeAll(
          NodeServices.layer,
          Layer.effect(
            FileSystem.FileSystem,
            Effect.map(FileSystem.FileSystem, (realFs) => ({
              ...realFs,
              exists: (filePath) =>
                Object.hasOwn(options.virtualFiles!, filePath)
                  ? Effect.succeed(true)
                  : realFs.exists(filePath),
              realPath: (filePath) =>
                Object.hasOwn(options.virtualFiles!, filePath)
                  ? Effect.succeed(options.virtualFiles![filePath]!)
                  : realFs.realPath(filePath),
            })),
          ).pipe(Layer.provide(NodeServices.layer)),
        );
  const serverConfigLayer =
    options.meshHelperPath === undefined
      ? Layer.empty
      : Layer.effect(
          ServerConfig.ServerConfig,
          Effect.map(ServerConfig.ServerConfig, (config) => ({
            ...config,
            meshHelperPath: options.meshHelperPath,
          })),
        ).pipe(
          Layer.provide(ServerConfig.layerTest(home, home)),
          Layer.provide(NodeServices.layer),
          Layer.orDie,
        );
  return Effect.all([MeshSsh.MeshSsh, MeshSsh.MeshContainerSsh]).pipe(
    Effect.map(([ssh, containers]) => ({ ...ssh, containers })),
    Effect.provide(
      MeshSsh.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            baseServices,
            serverConfigLayer,
            MeshControlTestkit.layer(
              Effect.suspend(() =>
                fixture.helperDown
                  ? Effect.fail(new MeshControl.MeshHelperUnavailableError({}))
                  : Effect.succeed(helperStatus(fixture)),
              ),
              {
                sshInfo: (instanceId) => {
                  const key = fixture.keys.get(instanceId);
                  return key === undefined
                    ? Effect.fail(MeshControl.helperRefusal(fixture.refusal))
                    : Effect.succeed(key);
                },
              },
            ),
            Layer.succeed(
              MeshPaths.MeshPaths,
              MeshPaths.MeshPaths.of({
                stateDir: options.stateDir ?? NodePath.join(home, ".noli"),
                controlPath:
                  options.controlPath ??
                  (options.windows === undefined ? CONTROL : WINDOWS_CONTROL),
                ingressPath: "",
              }),
            ),
            Layer.succeed(HostProcess.HomeDirectory, home),
            Layer.succeed(HostProcess.Platform, options.windows === undefined ? "linux" : "win32"),
            Layer.succeed(WindowsTool, (tool, args) =>
              Effect.sync(() => {
                options.windows?.push([tool, ...args]);
                return tool === "whoami.exe" ? `"box\\me","S-1-5-21-1-2-3-1001"\r\n` : "";
              }),
            ),
            Layer.succeed(HostProcess.ExecutablePath, EXECUTABLE),
            Layer.succeed(HostProcess.IsExecutable, options.entrypoint === undefined),
            Layer.succeed(HostProcess.Arguments, [EXECUTABLE, options.entrypoint ?? EXECUTABLE]),
            Layer.succeed(HostProcess.Environment, options.environment ?? {}),
            Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
          ),
        ),
      ),
    ),
  );
};

/** A temporary home, removed afterwards. */
const withHome = <A, E>(use: (home: string) => Effect.Effect<A, E>) =>
  Effect.acquireUseRelease(
    Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-mesh-ssh-"))),
    use,
    (home) => Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true })),
  );

const sshPath = (home: string, ...parts: Array<string>) => NodePath.join(home, ".ssh", ...parts);
const read = (home: string, ...parts: Array<string>) =>
  NodeFS.readFileSync(sshPath(home, ...parts), "utf8");

/** The one per-home folder under `~/.ssh/noli`. */
const homeFolders = (home: string) =>
  NodeFS.readdirSync(sshPath(home, "noli")).filter((entry) => entry !== "lock");
const managed = (home: string, file: "hosts.conf" | "known_hosts") => {
  const [folder, ...others] = homeFolders(home);
  expect(others).toEqual([]);
  return read(home, "noli", folder!, file);
};

const USER_CONFIG = [
  "# my own config\r",
  "User original",
  "Host ordinary",
  "  Port 2202",
  "Host *",
  "  StrictHostKeyChecking no",
  "  RemoteCommand tmux new -A",
  "  RequestTTY force",
  "  Port 2222",
  "# no trailing newline",
].join("\n");

const writeUserConfig = (home: string, content: string | Buffer = USER_CONFIG) => {
  NodeFS.mkdirSync(sshPath(home), { mode: 0o700, recursive: true });
  NodeFS.writeFileSync(sshPath(home, "config"), content, { mode: 0o644 });
};

const includeBlock = (home: string) =>
  [
    MeshSsh.MESH_SSH_INCLUDE_MARKER,
    "Host noli-*",
    `    Include "${home}/.ssh/noli/*/hosts.conf"`,
    "Host *",
    "",
  ].join("\n");

/** `ssh -G`: how OpenSSH itself reads an alias from `~/.ssh/config`, without connecting. */
const sshG = (home: string, host: string) =>
  new Map(
    NodeChildProcess.execFileSync("/usr/bin/ssh", ["-G", "-F", sshPath(home, "config"), host], {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    })
      .trim()
      .split("\n")
      .map((line) => {
        const space = line.indexOf(" ");
        return [line.slice(0, space), line.slice(space + 1)] as const;
      }),
  );

describe("MeshSsh", () => {
  it.effect("writes an alias for each paired server and the Include once, leaving the rest", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const ssh = yield* sshFor(home, newFixture());
        const status = yield* ssh.refresh;
        // The chat-only server serves no SSH, so it gets no alias.
        expect(status).toEqual({
          supported: true,
          config: "included",
          includeLines: includeBlock(home),
          aliases: [
            { instanceId: BUILD_BOX, host: "noli-build-box" },
            { instanceId: LAPTOP, host: "noli-laptop" },
          ],
        });
        expect(read(home, "config")).toBe(`${includeBlock(home)}${USER_CONFIG}`);
        expect(NodeFS.statSync(sshPath(home, "config")).mode & 0o777).toBe(0o644);

        const [folder] = homeFolders(home);
        const knownHostsFile = sshPath(home, "noli", folder!, "known_hosts");
        const aliases = managed(home, "hosts.conf");
        expect(aliases).toContain(
          [
            "Host noli-build-box",
            `    HostName noli-${BUILD_BOX}`,
            "    User noli",
            "    Port 22",
            `    ProxyCommand /usr/bin/env ELECTRON_RUN_AS_NODE=1 '${EXECUTABLE}' 'mesh' 'ssh-proxy' '--control' '/run/user/1000/noli mesh/it'\\''s%%h.sock' '${BUILD_BOX}'`,
            "    ProxyJump none",
            `    HostKeyAlias noli-${BUILD_BOX}`,
            "    HostKeyAlgorithms ssh-ed25519",
            "    StrictHostKeyChecking yes",
            `    UserKnownHostsFile "${knownHostsFile}"`,
            "    GlobalKnownHostsFile /dev/null",
            "    KnownHostsCommand none",
          ].join("\n"),
        );
        expect(aliases).toContain("    RemoteCommand none\n    RequestTTY no\n");
        expect(aliases).toContain("Host noli-laptop\n");
        expect(aliases).not.toContain(CHAT_ONLY);
        expect(managed(home, "known_hosts")).toBe(
          `# noli-alias ${BUILD_BOX} noli-build-box\nnoli-${BUILD_BOX} ${hostKey(1)}\n` +
            `# noli-alias ${LAPTOP} noli-laptop\nnoli-${LAPTOP} ${hostKey(2)}\n`,
        );
        expect(NodeFS.statSync(sshPath(home, "noli")).mode & 0o777).toBe(0o700);
        expect(NodeFS.statSync(sshPath(home, "noli", folder!)).mode & 0o777).toBe(0o700);
        expect(NodeFS.statSync(knownHostsFile).mode & 0o777).toBe(0o600);

        // Idempotent: a second refresh changes nothing and adds no second Include.
        yield* ssh.refresh;
        expect(read(home, "config")).toBe(`${includeBlock(home)}${USER_CONFIG}`);
        expect(managed(home, "hosts.conf")).toBe(aliases);
      }),
    ),
  );

  it.effect.skipIf(!HAS_SSH)(
    "keeps the user's own Host * options out of an alias, as OpenSSH reads it",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          yield* (yield* sshFor(home, newFixture())).refresh;
          const alias = sshG(home, "noli-build-box");
          expect(alias.get("user")).toBe("noli");
          expect(alias.get("port")).toBe("22");
          expect(alias.get("hostname")).toBe(`noli-${BUILD_BOX}`);
          expect(alias.get("hostkeyalias")).toBe(`noli-${BUILD_BOX}`);
          expect(alias.get("stricthostkeychecking")).toBe("true");
          expect(alias.get("requesttty")).toBe("false");
          expect(alias.has("remotecommand")).toBe(false);
          expect(alias.get("batchmode")).toBe("yes");
          expect(alias.get("identityfile")).toBe("none");
          // The user's own hosts still read their own options.
          expect(sshG(home, "ordinary").get("port")).toBe("2202");
          expect(sshG(home, "ordinary").get("remotecommand")).toBe("tmux new -A");
        }),
      ),
  );

  it.effect.skipIf(!HAS_SSH)(
    "passes the ProxyCommand's arguments through OpenSSH and the shell unchanged",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          yield* (yield* sshFor(home, newFixture())).refresh;
          const proxyCommand = sshG(home, "noli-laptop").get("proxycommand")!;
          // OpenSSH expands `%` tokens when it connects; `%%` is a literal `%`.
          const expanded = proxyCommand.replaceAll("%%", "%");
          const argv = NodeChildProcess.execFileSync(
            "/bin/sh",
            ["-c", `printf '%s\\0' ${expanded}`],
            { encoding: "utf8" },
          )
            .split("\0")
            .slice(0, -1);
          expect(argv).toEqual([
            "/usr/bin/env",
            "ELECTRON_RUN_AS_NODE=1",
            EXECUTABLE,
            "mesh",
            "ssh-proxy",
            "--control",
            CONTROL,
            LAPTOP,
          ]);
        }),
      ),
  );

  it.effect("runs the proxy through the desktop's stable noli launcher when there is one", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const shim = NodePath.join(home, "bin", "noli");
        NodeFS.mkdirSync(NodePath.dirname(shim));
        NodeFS.writeFileSync(shim, "#!/bin/sh\n", { mode: 0o755 });
        const fixture = newFixture();
        // An AppImage mount path: gone after a restart.
        yield* (yield* sshFor(home, fixture)).refresh;
        expect(managed(home, "hosts.conf")).toContain(`'${EXECUTABLE}' 'mesh' 'ssh-proxy'`);

        // The next run rewrites what is stored, without the helper.
        fixture.helperDown = true;
        yield* (yield* sshFor(home, fixture, { environment: { NOLI_CLI_PATH: shim } })).rewrite;
        const hosts = managed(home, "hosts.conf");
        expect(hosts).toContain(
          `    ProxyCommand '${shim}' 'mesh' 'ssh-proxy' '--control' '/run/user/1000/noli mesh/it'\\''s%%h.sock' '${BUILD_BOX}'`,
        );
        expect(hosts).not.toContain(EXECUTABLE);
        expect(hosts).toContain("Host noli-laptop\n");
      }),
    ),
  );

  it.effect("asks before its first change to ~/.ssh/config, and writes nothing until then", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const ssh = yield* sshFor(home, newFixture());
        expect((yield* ssh.status).config).toBe("absent");
        const refused = yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip);
        expect(refused.reason).toBe("ssh_config_consent");
        expect(read(home, "config")).toBe(USER_CONFIG);
        expect(NodeFS.existsSync(sshPath(home, "noli"))).toBe(false);
        // Nothing stored: a prune or a restart adds nothing either.
        yield* ssh.prune;
        yield* ssh.rewrite;
        expect(NodeFS.existsSync(sshPath(home, "noli"))).toBe(false);

        yield* ssh.refresh;
        expect(yield* ssh.aliasFor(BUILD_BOX)).toBe("noli-build-box");
      }),
    ),
  );

  it.effect("removes a server's alias and pin when its pairing goes", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = newFixture();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        const userConfig = read(home, "config");

        fixture.servers = fixture.servers.filter((server) => server.instance_id !== BUILD_BOX);
        yield* ssh.prune;

        expect(managed(home, "hosts.conf")).not.toContain("noli-build-box");
        expect(managed(home, "hosts.conf")).toContain("Host noli-laptop\n");
        expect(managed(home, "known_hosts")).toBe(
          `# noli-alias ${LAPTOP} noli-laptop\nnoli-${LAPTOP} ${hostKey(2)}\n`,
        );
        expect(read(home, "config")).toBe(userConfig);
        expect((yield* ssh.status).aliases.map((alias) => alias.host)).toEqual(["noli-laptop"]);
      }),
    ),
  );

  it.effect("drops the alias of a server that now refuses SSH, and keeps its pin", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = newFixture();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;

        // The host changed this device's grant to chat only.
        fixture.keys.delete(LAPTOP);
        const chatOnly = yield* ssh.aliasFor(LAPTOP).pipe(Effect.flip);
        expect(chatOnly.reason).toBe("chat_only");
        expect(managed(home, "hosts.conf")).not.toContain("noli-laptop");
        expect(managed(home, "known_hosts")).toContain(
          `# noli-alias ${LAPTOP} noli-laptop off\nnoli-${LAPTOP} ${hostKey(2)}\n`,
        );
        expect((yield* ssh.status).aliases.map((alias) => alias.host)).toEqual(["noli-build-box"]);
        // A restart does not bring it back.
        yield* ssh.rewrite;
        expect(managed(home, "hosts.conf")).not.toContain("noli-laptop");

        // Full control again: the same alias returns.
        fixture.keys.set(LAPTOP, hostKey(2));
        yield* ssh.refresh;
        expect(managed(home, "hosts.conf")).toContain("Host noli-laptop\n");
      }),
    ),
  );

  it.effect("never re-pins a host key that changed", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = newFixture();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        fixture.keys.set(BUILD_BOX, hostKey(9));
        const changed = yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip);
        expect(changed.detail).toContain("host key changed");
        expect(managed(home, "known_hosts")).toContain(`noli-${BUILD_BOX} ${hostKey(1)}\n`);

        // Nor does it keep the user from repairing the file for the other machines.
        writeUserConfig(home, `User bob\n${read(home, "config")}`);
        expect((yield* ssh.refresh).config).toBe("included");
        expect(yield* ssh.aliasFor(LAPTOP)).toBe("noli-laptop");
        expect(managed(home, "known_hosts")).toContain(`noli-${BUILD_BOX} ${hostKey(1)}\n`);
      }),
    ),
  );

  it.effect("keeps an alias's name when the server is renamed, and never takes another's", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = newFixture();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;

        fixture.servers = fixture.servers.map((server) =>
          server.instance_id === BUILD_BOX ? { ...server, name: "laptop" } : server,
        );
        const status = yield* ssh.refresh;
        expect(status.aliases).toEqual([
          { instanceId: BUILD_BOX, host: "noli-build-box" },
          { instanceId: LAPTOP, host: "noli-laptop" },
        ]);

        const newcomer = "d".repeat(64);
        fixture.servers.push({ instance_id: newcomer, peer_id: "p4", name: "Laptop" });
        fixture.keys.set(newcomer, hostKey(4));
        expect(yield* ssh.aliasFor(newcomer)).toBe(`noli-laptop-${newcomer.slice(0, 8)}`);
      }),
    ),
  );

  it.effect("keeps two homes' aliases apart, with one Include, even when they write at once", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const desktop = yield* sshFor(home, newFixture(), {
          stateDir: NodePath.join(home, ".noli"),
        });
        const headlessFixture = newFixture();
        headlessFixture.servers = [{ instance_id: LAPTOP, peer_id: "p2", name: "laptop" }];
        const headless = yield* sshFor(home, headlessFixture, {
          stateDir: NodePath.join(home, ".noli-headless"),
        });

        yield* Effect.all([desktop.refresh, headless.refresh, desktop.refresh], {
          concurrency: "unbounded",
        });

        expect(read(home, "config")).toBe(`${includeBlock(home)}${USER_CONFIG}`);
        expect(homeFolders(home)).toHaveLength(2);
        const desktopHosts = (yield* desktop.status).aliases.map((alias) => alias.host);
        const headlessHosts = (yield* headless.status).aliases.map((alias) => alias.host);
        expect(desktopHosts).toContain("noli-build-box");
        // Whichever home pinned the laptop first keeps its plain name; the other's never shadows it.
        expect(new Set([...desktopHosts, ...headlessHosts]).size).toBe(3);

        // A prune in one home leaves the other's aliases.
        yield* desktop.prune;
        expect((yield* headless.status).aliases).toHaveLength(1);
      }),
    ),
  );

  it.effect("updates an earlier build's block in place, still first", () =>
    withHome((home) =>
      Effect.gen(function* () {
        const earlier = [
          MeshSsh.MESH_SSH_INCLUDE_MARKER,
          "Host noli-*",
          `    Include "${home}/.ssh/noli/config"`,
          "Host *",
          "",
        ].join("\n");
        writeUserConfig(home, `${earlier}${USER_CONFIG}`);
        const ssh = yield* sshFor(home, newFixture());
        expect((yield* ssh.status).config).toBe("included");
        expect(yield* ssh.aliasFor(LAPTOP)).toBe("noli-laptop");
        expect(read(home, "config")).toBe(`${includeBlock(home)}${USER_CONFIG}`);
      }),
    ),
  );

  // What each file becomes once the user agrees; `block` is the text Noli keeps first.
  const displaced: ReadonlyArray<{
    readonly name: string;
    readonly folder?: string;
    readonly before: (block: string) => string;
    readonly after: (block: string) => string;
  }> = [
    {
      name: "below another tool's Include",
      before: (block) => `# Ajouté par un outil\nInclude ~/.tool/config\n\n${block}${USER_CONFIG}`,
      after: (block) =>
        `${block}# Ajouté par un outil\nInclude ~/.tool/config\n\nHost *\n${USER_CONFIG}`,
    },
    {
      name: "at the end, with no final newline",
      before: (block) => `Host=work\n  Port 2200\n${block.trimEnd()}`,
      after: (block) => `${block}Host=work\n  Port 2200\nHost *`,
    },
    {
      name: "from an earlier build, in a home with a non-ASCII name",
      folder: "josé",
      before: (block) => `User bob\n${block.replace("/*/hosts.conf", "/config")}Port 2200\n`,
      after: (block) => `${block}User bob\nHost *\nPort 2200\n`,
    },
    {
      name: "with the user's own path on its Include line",
      before: (block) => block.replace('hosts.conf"', 'hosts.conf" ~/.ssh/work'),
      after: (block) => `${block}${block.replace('hosts.conf"', 'hosts.conf" ~/.ssh/work')}`,
    },
    {
      name: "saved with CRLF line endings",
      before: (block) => block.replaceAll("\n", "\r\n"),
      after: (block) => `${block}${block.replaceAll("\n", "\r\n")}`,
    },
  ];
  it.effect.each(displaced)(
    "asks before it puts its block first again: $name",
    ({ folder, before, after }) =>
      withHome((root) =>
        Effect.gen(function* () {
          const home = folder === undefined ? root : NodePath.join(root, folder);
          const moved = before(includeBlock(home));
          writeUserConfig(home, moved);
          const ssh = yield* sshFor(home, newFixture());
          expect((yield* ssh.status).config).toBe("moved");
          expect((yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip)).reason).toBe(
            "ssh_config_consent",
          );
          expect(read(home, "config")).toBe(moved);

          expect((yield* ssh.refresh).config).toBe("included");
          expect(read(home, "config")).toBe(after(includeBlock(home)));
          expect(yield* ssh.aliasFor(BUILD_BOX)).toBe("noli-build-box");

          // Displaced again: a background write leaves it there, and exact copies never pile up.
          const again = `Include ~/.tool/config\n${read(home, "config")}`;
          NodeFS.writeFileSync(sshPath(home, "config"), again);
          yield* ssh.rewrite;
          yield* ssh.prune;
          expect(read(home, "config")).toBe(again);
          yield* ssh.refresh;
          expect(read(home, "config").startsWith(includeBlock(home))).toBe(true);
          expect(read(home, "config").split(MeshSsh.MESH_SSH_INCLUDE_MARKER)).toHaveLength(
            after(includeBlock(home)).split(MeshSsh.MESH_SSH_INCLUDE_MARKER).length,
          );
        }),
      ),
  );

  it.effect.skipIf(!HAS_SSH)("keeps what the user's lines mean when it moves its block", () =>
    withHome((home) =>
      Effect.gen(function* () {
        // Not UTF-8: the user's bytes must survive as they are.
        const comment = Buffer.from("# caf\xe9\n", "latin1");
        writeUserConfig(
          home,
          Buffer.concat([
            comment,
            Buffer.from(
              `  host work\n  User bob\n${includeBlock(home)}ServerAliveInterval 7\nHost *\n  User carol\n`,
            ),
          ]),
        );
        const ssh = yield* sshFor(home, newFixture());
        const hosts = ["work", "elsewhere"];
        const earlier = hosts.map((host) => sshG(home, host));
        yield* ssh.refresh;
        expect(NodeFS.readFileSync(sshPath(home, "config")).includes(comment)).toBe(true);
        expect(hosts.map((host) => sshG(home, host))).toEqual(earlier);
        expect(earlier.map((options) => options.get("serveraliveinterval"))).toEqual(["7", "7"]);
        expect(sshG(home, "noli-build-box").get("user")).toBe("noli");
      }),
    ),
  );

  it.effect("leaves a linked ~/.ssh/config alone, and uses it once it has the block", () =>
    withHome((home) =>
      Effect.gen(function* () {
        const target = NodePath.join(home, "dotfiles-ssh-config");
        NodeFS.mkdirSync(sshPath(home), { mode: 0o700 });
        NodeFS.writeFileSync(target, USER_CONFIG);
        NodeFS.symlinkSync(target, sshPath(home, "config"));
        const ssh = yield* sshFor(home, newFixture());

        expect((yield* ssh.status).config).toBe("linked");
        const refused = yield* ssh.refresh.pipe(Effect.flip);
        expect(refused.detail).toContain("is a link");
        expect(NodeFS.readFileSync(target, "utf8")).toBe(USER_CONFIG);

        // A link stays a link even when it has the block, but not first.
        NodeFS.writeFileSync(target, `User bob\n${includeBlock(home)}`);
        expect((yield* ssh.status).config).toBe("linked");
        expect((yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip)).reason).toBe("rejected");

        // The user pasted the lines into their own file.
        NodeFS.writeFileSync(target, `${includeBlock(home)}${USER_CONFIG}`);
        expect((yield* ssh.status).config).toBe("included");
        expect(yield* ssh.aliasFor(BUILD_BOX)).toBe("noli-build-box");
        expect(NodeFS.lstatSync(sshPath(home, "config")).isSymbolicLink()).toBe(true);
      }),
    ),
  );

  it.effect("refuses a hard-linked config and linked managed files", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        NodeFS.linkSync(sshPath(home, "config"), NodePath.join(home, "config-copy"));
        const ssh = yield* sshFor(home, newFixture());
        const hardLinked = yield* ssh.refresh.pipe(Effect.flip);
        expect(hardLinked.detail).toContain("another hard link");
        expect(read(home, "config")).toBe(USER_CONFIG);

        NodeFS.rmSync(NodePath.join(home, "config-copy"));
        yield* ssh.refresh;
        const [folder] = homeFolders(home);
        const hostsFile = sshPath(home, "noli", folder!, "hosts.conf");
        const elsewhere = NodePath.join(home, "elsewhere.conf");
        NodeFS.writeFileSync(elsewhere, "Host *\n");
        NodeFS.rmSync(hostsFile);
        NodeFS.symlinkSync(elsewhere, hostsFile);
        const linked = yield* ssh.refresh.pipe(Effect.flip);
        expect(linked.detail).toContain("is not a plain file");
        expect(NodeFS.readFileSync(elsewhere, "utf8")).toBe("Host *\n");
      }),
    ),
  );

  it.effect("refuses an ~/.ssh others can write to", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        NodeFS.chmodSync(sshPath(home), 0o777);
        const refused = yield* (yield* sshFor(home, newFixture())).refresh.pipe(Effect.flip);
        expect(refused.detail).toContain("others can write");
        expect(NodeFS.existsSync(sshPath(home, "noli"))).toBe(false);
      }),
    ),
  );

  it.effect("tells an older Windows helper without SSH apart, and drops its alias", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = newFixture();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        fixture.keys.delete(LAPTOP);
        fixture.refusal = "the paired server's operating system does not support SSH";
        expect((yield* ssh.aliasFor(LAPTOP).pipe(Effect.flip)).reason).toBe("ssh_unsupported");
        expect((yield* ssh.status).aliases.map((alias) => alias.host)).toEqual(["noli-build-box"]);
        // Updated there: the same alias returns.
        fixture.keys.set(LAPTOP, hostKey(2));
        expect(yield* ssh.aliasFor(LAPTOP)).toBe("noli-laptop");
      }),
    ),
  );
});

// Windows OpenSSH's own rules, on files a POSIX system can hold: ssh.exe is not here to read them.
describe("MeshSsh on Windows", () => {
  const block = [
    MeshSsh.MESH_SSH_INCLUDE_MARKER,
    "Host noli-*",
    '    Include "~/.ssh/noli/*/hosts.conf"',
    "Host *",
    "",
  ];

  it.effect("writes aliases every OpenSSH there reads, in folders closed to other accounts", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home, "Host work\n  Port 2200\n");
        const tools: Array<ReadonlyArray<string>> = [];
        const ssh = yield* sshFor(home, newFixture(), { windows: tools });
        expect((yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip)).reason).toBe(
          "ssh_config_consent",
        );
        expect(yield* ssh.refresh).toMatchObject({
          supported: true,
          config: "included",
          includeLines: block.join("\n"),
          aliases: [{ host: "noli-build-box" }, { host: "noli-laptop" }],
        });
        expect(read(home, "config")).toBe(`${block.join("\n")}Host work\n  Port 2200\n`);

        const [folder] = homeFolders(home);
        expect(managed(home, "hosts.conf")).toContain(
          [
            "Host noli-build-box",
            "    IgnoreUnknown *",
            `    HostName noli-${BUILD_BOX}`,
            "    User noli",
            "    Port 22",
          ].join("\n"),
        );
        expect(managed(home, "hosts.conf")).toContain(
          `    UserKnownHostsFile "~/.ssh/noli/${folder}/known_hosts"\n`,
        );
        const secured = tools.filter((call) => call.includes("/inheritance:r"));
        expect(secured.map((call) => call[1])).toEqual([
          sshPath(home, "noli"),
          sshPath(home, "noli", folder!),
        ]);
        // Once a process: each write would otherwise start three more.
        yield* ssh.prune;
        expect(tools.filter((call) => call.includes("/inheritance:r"))).toHaveLength(2);
      }),
    ),
  );

  it.effect("starts the proxy without a shell, whichever way Noli runs", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const shim = NodePath.join(home, "noli.cmd");
        NodeFS.writeFileSync(shim, "");
        const proxy = (options: Parameters<typeof sshFor>[2]) =>
          sshFor(home, newFixture(), {
            ...options,
            windows: [],
          }).pipe(
            Effect.flatMap((ssh) => ssh.refresh),
            Effect.map(() => /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]),
          );
        const words = `"mesh" "ssh-proxy" "--control" "${WINDOWS_CONTROL}" "${BUILD_BOX}"`;
        expect(yield* proxy({})).toBe(`"${EXECUTABLE}" ${words}`);
        expect(yield* proxy({ environment: { NOLI_CLI_PATH: shim } })).toBe(`"${shim}" ${words}`);
        expect(
          yield* proxy({ entrypoint: "/app/bin.mjs", environment: { SystemRoot: "C:\\Windows" } }),
        ).toBe(
          `"C:\\Windows\\System32\\cmd.exe" /d /s /c "set ELECTRON_RUN_AS_NODE=1&& "${EXECUTABLE}" "/app/bin.mjs" ${words}"`,
        );
        // cmd.exe would expand it.
        const refused = yield* sshFor(home, newFixture(), {
          controlPath: "C:\\100%\\mesh.sock",
          windows: [],
        }).pipe(
          Effect.flatMap((ssh) => ssh.refresh),
          Effect.flip,
        );
        expect(refused.detail).toContain("characters an SSH configuration cannot hold");
      }),
    ),
  );

  it.effect(
    "keeps a CRLF file CRLF, and its block recognised whichever way an editor saves it",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          const own = "Host work\r\n  Port 2200\r\n";
          writeUserConfig(home, `\ufeff${own}`);
          const ssh = yield* sshFor(home, newFixture(), { windows: [] });
          yield* ssh.refresh;
          // A byte order mark is only skipped at the start of the file, so it cannot stay behind it.
          expect(read(home, "config")).toBe(`${block.join("\r\n")}${own}`);
          expect((yield* ssh.status).config).toBe("included");
          writeUserConfig(home, read(home, "config").replaceAll("\r\n", "\n"));
          expect((yield* ssh.status).config).toBe("included");

          // Below other lines it is Noli's own in either form: moved, never copied.
          writeUserConfig(home, `User bob\r\n${block.join("\r\n")}${own}`);
          expect((yield* ssh.status).config).toBe("moved");
          yield* ssh.refresh;
          expect(read(home, "config")).toBe(`${block.join("\r\n")}User bob\r\nHost *\r\n${own}`);
        }),
      ),
  );

  it.effect.skipIf(!HAS_SSH)("writes hosts OpenSSH accepts", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        yield* (yield* sshFor(home, newFixture(), { windows: [] })).refresh;
        const [folder] = homeFolders(home);
        const parsed = NodeChildProcess.execFileSync(
          "/usr/bin/ssh",
          ["-G", "-F", sshPath(home, "noli", folder!, "hosts.conf"), "noli-build-box"],
          { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
        );
        expect(parsed).toContain(`hostkeyalias noli-${BUILD_BOX}\n`);
        expect(parsed).toContain(`proxycommand "${EXECUTABLE}" "mesh" "ssh-proxy"`);
      }),
    ),
  );
});

describe("direct noli-mesh ssh-stdio ProxyCommand", () => {
  it.effect(
    "uses noli-mesh ssh-stdio directly for a stable 0.2.3+ helper and preserves stable symlinks",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          const stableLink = "/opt/Noli/current/noli-mesh";
          const ssh = yield* sshFor(home, newFixture(), {
            environment: { NOLI_MESH_BINARY: stableLink },
            helperVersion: "noli-mesh 0.2.3\n",
            virtualFiles: { [stableLink]: "/opt/Noli/0.2.3/noli-mesh" },
          });
          yield* ssh.refresh;
          const line = /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]!;
          // Persists the stable symlink, never dereferencing to a versioned path or wrapping env.
          expect(line).toContain(`'${stableLink}' 'ssh-stdio' '--control'`);
          expect(line).not.toContain("ELECTRON_RUN_AS_NODE");
          expect(line).not.toContain("/0.2.3/");
        }),
      ),
  );

  it.effect(
    "refuses AppImage, temp mounts, relative paths, and pre-0.2.3 helpers, falling back cleanly",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          const shim = NodePath.join(home, "noli-shim");
          NodeFS.writeFileSync(shim, "");
          const stable = "/opt/Noli/mesh/noli-mesh";
          const tempHelper = NodePath.join(home, "noli-mesh");
          NodeFS.writeFileSync(tempHelper, "");

          const proxyFor = (
            environment: NodeJS.ProcessEnv,
            helperVersion = "noli-mesh 0.2.3\n",
            virtualFiles: Readonly<Record<string, string>> = { [stable]: stable },
          ) =>
            sshFor(home, newFixture(), { environment, helperVersion, virtualFiles }).pipe(
              Effect.flatMap((ssh) => ssh.refresh),
              Effect.map(() => /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]!),
            );

          // APPIMAGE and APPDIR must never persist a helper path.
          expect(
            yield* proxyFor({
              APPIMAGE: "/opt/Noli.AppImage",
              NOLI_CLI_PATH: shim,
              NOLI_MESH_BINARY: stable,
            }),
          ).toContain("ssh-proxy");
          expect(
            yield* proxyFor({
              APPDIR: "/tmp/.mount_Noli123",
              NOLI_CLI_PATH: shim,
              NOLI_MESH_BINARY: stable,
            }),
          ).toContain("ssh-proxy");
          // Helper under os.tmpdir() or /.mount_ falls back.
          expect(yield* proxyFor({ NOLI_CLI_PATH: shim, NOLI_MESH_BINARY: tempHelper })).toContain(
            "ssh-proxy",
          );
          expect(
            yield* proxyFor(
              { NOLI_CLI_PATH: shim, NOLI_MESH_BINARY: stable },
              "noli-mesh 0.2.3\n",
              {
                [stable]: "/var/tmp/.mount_Noli/noli-mesh",
              },
            ),
          ).toContain("ssh-proxy");
          // Relative NOLI_MESH_BINARY and older 0.2.2 helpers fall back.
          expect(
            yield* proxyFor(
              { NOLI_CLI_PATH: shim, NOLI_MESH_BINARY: "./noli-mesh" },
              "noli-mesh 0.2.3\n",
              { "./noli-mesh": "/opt/Noli/noli-mesh" },
            ),
          ).toContain("ssh-proxy");
          expect(
            yield* proxyFor({ NOLI_CLI_PATH: shim, NOLI_MESH_BINARY: stable }, "noli-mesh 0.2.2\n"),
          ).toContain("ssh-proxy");
        }),
      ),
  );

  it.effect(
    "uses direct ssh-stdio on Windows without cmd.exe, and falls back when helper path has %",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          const helper = "C:\\Program Files\\Noli\\mesh\\noli-mesh.exe";
          const ssh = yield* sshFor(home, newFixture(), {
            windows: [],
            entrypoint: "/app/bin.mjs",
            environment: { NOLI_MESH_BINARY: helper, SystemRoot: "C:\\Windows" },
            helperVersion: "noli-mesh 0.2.3\n",
            virtualFiles: { [helper]: helper },
          });
          yield* ssh.refresh;
          const directLine = /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]!;
          expect(directLine).toBe(
            `"${helper}" "ssh-stdio" "--control" "${WINDOWS_CONTROL}" "${BUILD_BOX}"`,
          );
          expect(directLine).not.toContain("cmd.exe");

          // An unsafe `%` in the helper path falls back to the safe launcher instead of failing.
          const unsafeHelper = "C:\\100%\\noli-mesh.exe";
          const fallbackSsh = yield* sshFor(home, newFixture(), {
            windows: [],
            environment: { NOLI_MESH_BINARY: unsafeHelper },
            helperVersion: "noli-mesh 0.2.3\n",
            virtualFiles: { [unsafeHelper]: unsafeHelper },
          });
          yield* fallbackSsh.refresh;
          const fallbackLine = /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]!;
          expect(fallbackLine).toContain('"mesh" "ssh-proxy"');
        }),
      ),
  );

  it.effect(
    "preserves privately provided ServerConfig.meshHelperPath across lazy Effect.cached strategy lookup",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          const bundledHelper = "/opt/Noli/resources/mesh/noli-mesh";
          const ssh = yield* sshFor(home, newFixture(), {
            meshHelperPath: bundledHelper,
            helperVersion: "noli-mesh 0.2.3\n",
            virtualFiles: { [bundledHelper]: bundledHelper },
          });
          yield* ssh.refresh;
          const line = /ProxyCommand (.*)/.exec(managed(home, "hosts.conf"))![1]!;
          expect(line).toContain(`'${bundledHelper}' 'ssh-stdio' '--control'`);
        }),
      ),
  );
});

describe("container aliases", () => {
  const SELF = "e".repeat(64);
  // Both characters are legal in a thread id, and neither survives a command line everywhere.
  const SLUG = containerThreadSlug("delegated:child%3A1");
  const LOCAL = { instanceId: SELF, threadSlug: SLUG };
  const LOCAL_HOST = `noli-container-this-machine-${SLUG}`;

  const withSelf = (): Fixture => {
    const fixture = newFixture();
    fixture.self = SELF;
    fixture.keys.set(SELF, hostKey(5));
    return fixture;
  };

  it.effect("gives this machine's container an alias with no pairing, and keeps it", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = withSelf();
        fixture.servers = [];
        const ssh = yield* sshFor(home, fixture);
        // The same consent as for a machine: nothing is written before it.
        expect((yield* ssh.containers.aliasFor(LOCAL).pipe(Effect.flip)).reason).toBe(
          "ssh_config_consent",
        );
        expect(read(home, "config")).toBe(USER_CONFIG);
        yield* ssh.refresh;

        expect(yield* ssh.containers.aliasFor(LOCAL)).toBe(LOCAL_HOST);
        const hosts = managed(home, "hosts.conf");
        expect(hosts).toContain(`Host ${LOCAL_HOST}\n    HostName noli-${SELF}\n    User noli\n`);
        expect(hosts).toContain(`'--container' '${SLUG}' '${SELF}'\n`);
        for (const option of [
          "StrictHostKeyChecking yes",
          "IdentityAgent none",
          "ForwardAgent no",
          "ForwardX11 no",
          "ControlMaster no",
          "ControlPersist no",
        ]) {
          expect(hosts).toContain(`    ${option}\n`);
        }
        const pin = `# noli-container-pin ${SELF}\nnoli-${SELF} ${hostKey(5)}\n`;
        expect(managed(home, "known_hosts")).toBe(pin);
        // It is no machine: nothing offers it as one, and it never gets a machine's alias.
        expect((yield* ssh.status).aliases).toEqual([]);

        // This machine is never in the list of paired ones, which is all a prune goes by.
        yield* ssh.prune;
        yield* ssh.refresh;
        fixture.helperDown = true;
        yield* (yield* sshFor(home, fixture)).rewrite;
        expect(managed(home, "hosts.conf")).toBe(hosts);
        expect(managed(home, "known_hosts")).toBe(pin);

        yield* ssh.containers.drop(LOCAL);
        expect(managed(home, "hosts.conf")).not.toContain("Host ");
        expect(managed(home, "known_hosts")).toBe("");
      }),
    ),
  );

  it.effect("drops a paired machine's containers with its pairing, and no one else's", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = withSelf();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        const machines = managed(home, "hosts.conf");
        const other = containerThreadSlug("thread-2");
        const remote = { instanceId: BUILD_BOX, threadSlug: SLUG };
        yield* ssh.containers.aliasFor(LOCAL);
        expect(yield* ssh.containers.aliasFor(remote)).toBe(`noli-container-build-box-${SLUG}`);
        yield* ssh.containers.aliasFor({ instanceId: BUILD_BOX, threadSlug: other });
        // The machine's pin serves its containers too.
        expect(managed(home, "known_hosts").split(hostKey(1))).toHaveLength(2);

        yield* ssh.containers.retain([LOCAL, remote]);
        expect(managed(home, "hosts.conf")).not.toContain(other);
        expect(managed(home, "hosts.conf")).toContain(`Host noli-container-build-box-${SLUG}\n`);
        expect(managed(home, "hosts.conf").startsWith(machines)).toBe(true);

        fixture.servers = fixture.servers.filter((server) => server.instance_id !== BUILD_BOX);
        yield* ssh.prune;
        expect(managed(home, "hosts.conf")).not.toContain(BUILD_BOX);
        expect(managed(home, "hosts.conf")).toContain(`Host ${LOCAL_HOST}\n`);
        expect(managed(home, "hosts.conf")).toContain("Host noli-laptop\n");
        expect((yield* ssh.containers.aliasFor(remote).pipe(Effect.flip)).reason).toBe("rejected");

        // A key that changed is never pinned again.
        fixture.keys.set(SELF, hostKey(9));
        expect((yield* ssh.containers.aliasFor(LOCAL).pipe(Effect.flip)).detail).toContain(
          "host key changed",
        );
        const unnamed = { instanceId: "this-machine", threadSlug: SLUG };
        expect((yield* ssh.containers.aliasFor(unnamed).pipe(Effect.flip)).reason).toBe("rejected");
      }),
    ),
  );

  it.effect("never pins a machine to another key than its container was reached with", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const fixture = withSelf();
        const servers = fixture.servers;
        fixture.servers = [];
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        // The machine is seen first through a container on it.
        fixture.servers = servers;
        yield* ssh.containers.aliasFor({ instanceId: BUILD_BOX, threadSlug: SLUG });
        const pin = `# noli-container-pin ${BUILD_BOX}\nnoli-${BUILD_BOX} ${hostKey(1)}\n`;
        expect(managed(home, "known_hosts")).toBe(pin);

        fixture.keys.set(BUILD_BOX, hostKey(9));
        expect((yield* ssh.aliasFor(BUILD_BOX).pipe(Effect.flip)).detail).toContain(
          "host key changed",
        );
        const status = yield* ssh.refresh;
        expect(status.aliases.map((alias) => alias.instanceId)).toEqual([LAPTOP]);
        expect(managed(home, "known_hosts")).toContain(pin);
        expect(managed(home, "known_hosts")).not.toContain(hostKey(9));

        // The key it was first seen with is still good for both.
        fixture.keys.set(BUILD_BOX, hostKey(1));
        expect(yield* ssh.aliasFor(BUILD_BOX)).toBe("noli-build-box");
      }),
    ),
  );

  it.effect("keeps noli-container- for containers without renaming a machine that has it", () =>
    withHome((home) =>
      Effect.gen(function* () {
        const choose = (name: string, taken: ReadonlyArray<string> = []) =>
          MeshSsh.chooseMeshSshHost(
            { instanceId: BUILD_BOX, name },
            new Set(taken),
            "0".repeat(16),
          );
        expect(choose("Container")).toBe("noli-machine-container");
        expect(choose("container this-machine")).toBe("noli-machine-container-this-machine");
        expect(choose("Containership")).toBe("noli-containership");

        writeUserConfig(home);
        const fixture = withSelf();
        const ssh = yield* sshFor(home, fixture);
        yield* ssh.refresh;
        // An earlier build gave a machine exactly the name this container would get.
        const [folder] = homeFolders(home);
        const pins = sshPath(home, "noli", folder!, "known_hosts");
        NodeFS.writeFileSync(
          pins,
          managed(home, "known_hosts").replace("noli-laptop", LOCAL_HOST),
          { mode: 0o600 },
        );
        const host = `noli-container-this-machine-${SELF.slice(0, 8)}-${SLUG}`;
        expect(yield* ssh.containers.aliasFor(LOCAL)).toBe(host);
        expect(yield* ssh.aliasFor(LAPTOP)).toBe(LOCAL_HOST);
        expect(yield* ssh.containers.aliasFor(LOCAL)).toBe(host);
      }),
    ),
  );

  it.effect.skipIf(!HAS_SSH)(
    "names the container to the proxy as OpenSSH and the shell read it",
    () =>
      withHome((home) =>
        Effect.gen(function* () {
          writeUserConfig(home);
          const ssh = yield* sshFor(home, withSelf());
          yield* ssh.refresh;
          yield* ssh.containers.aliasFor(LOCAL);
          const alias = sshG(home, LOCAL_HOST);
          expect(alias.get("requesttty")).toBe("false");
          expect(alias.get("hostkeyalias")).toBe(`noli-${SELF}`);
          const argv = NodeChildProcess.execFileSync(
            "/bin/sh",
            ["-c", `printf '%s\\0' ${alias.get("proxycommand")!.replaceAll("%%", "%")}`],
            { encoding: "utf8" },
          ).split("\0");
          expect(argv.slice(3, -1)).toEqual([
            "mesh",
            "ssh-proxy",
            "--control",
            CONTROL,
            "--container",
            SLUG,
            SELF,
          ]);
          // The copied command's `-t` outranks the alias.
          const interactive = NodeChildProcess.execFileSync(
            "/usr/bin/ssh",
            ["-G", "-t", "-F", sshPath(home, "config"), LOCAL_HOST],
            { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] },
          );
          expect(interactive).toMatch(/^requesttty (?:true|yes|force)$/m);
        }),
      ),
  );

  it.effect("runs a helper directly only when it can reach containers, on Windows too", () =>
    withHome((home) =>
      Effect.gen(function* () {
        writeUserConfig(home);
        const helper = "/opt/Noli/mesh/noli-mesh";
        const proxiesWith = (helperVersion: string, windows?: Array<ReadonlyArray<string>>) =>
          Effect.gen(function* () {
            const ssh = yield* sshFor(home, withSelf(), {
              environment: { NOLI_MESH_BINARY: helper },
              virtualFiles: { [helper]: helper },
              helperVersion,
              ...(windows === undefined ? {} : { windows }),
            });
            yield* ssh.refresh;
            yield* ssh.containers.aliasFor(LOCAL);
            const proxies = [...managed(home, "hosts.conf").matchAll(/ProxyCommand (.*)/g)];
            return { machine: proxies[0]![1]!, container: proxies.at(-1)![1]! };
          });

        const older = yield* proxiesWith("noli-mesh 0.2.6\n");
        expect(older.machine).toContain("'ssh-stdio'");
        expect(older.container).toContain("'mesh' 'ssh-proxy'");
        expect(older.container).toContain(`'--container' '${SLUG}'`);

        // cmd.exe would expand the launcher's path, which only the container's line would hold.
        const expanded = "/opt/100%/noli";
        const unsafe = yield* sshFor(home, withSelf(), {
          environment: { NOLI_MESH_BINARY: helper, NOLI_CLI_PATH: expanded },
          virtualFiles: { [helper]: helper, [expanded]: expanded },
          helperVersion: "noli-mesh 0.2.6\n",
          windows: [],
        });
        yield* unsafe.refresh;
        expect((yield* unsafe.containers.aliasFor(LOCAL).pipe(Effect.flip)).detail).toContain(
          "characters an SSH configuration cannot hold",
        );
        expect(managed(home, "hosts.conf")).toContain("Host noli-build-box\n");
        expect(managed(home, "hosts.conf")).not.toContain("%");

        const current = yield* proxiesWith("noli-mesh 0.2.7\n");
        expect(current.container).toContain(`'${helper}' 'ssh-stdio' '--control'`);
        expect(current.container).toContain(`'--container' '${SLUG}' '${SELF}'`);

        expect((yield* proxiesWith("noli-mesh 0.2.7\n", [])).container).toBe(
          `"${helper}" "ssh-stdio" "--control" "${WINDOWS_CONTROL}" "--container" "${SLUG}" "${SELF}"`,
        );
      }),
    ),
  );
});

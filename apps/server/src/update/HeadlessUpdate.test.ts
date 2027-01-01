// oxlint-disable effecttsgo/node-builtin-import -- These tests stage a home, a signed release feed on loopback and real version executables on disk.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import { installIdentityForProfile } from "@noli/shared/installIdentity";
import {
  feedUrls,
  MANIFEST_ASSET,
  MANIFEST_SCHEMA,
  serializeManifest,
  targetAssetName,
  UPDATE_REPOSITORY,
} from "@noli/shared/updateManifest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { ManagedPolicyDocument } from "@noli/contracts/managedPolicy";

import * as ServerConfig from "../config.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as UserService from "../service/UserService.ts";
import * as HeadlessUpdate from "./HeadlessUpdate.ts";
import { makeVersionFoldersFor } from "./VersionFolders.ts";

const TAG = "v2.0.0";
const ARCHIVE = targetAssetName("linux-x86_64-server", "2.0.0");
const DARWIN_ARCHIVE = targetAssetName("darwin-aarch64-server", "2.0.0");
const WINDOWS_ARCHIVE = targetAssetName("windows-x86_64-server", "2.0.0");
const TOP = "noli-2.0.0-linux-x64";
const WINDOWS_TOP = "noli-2.0.0-win32-x64";
const UID = 501;
// No process has this id, so an unfinished attempt it wrote reads as interrupted.
const DEAD_PID = 2_147_483_646;

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).toReversed()) await cleanup();
});

interface Keys {
  readonly privateKey: NodeCrypto.KeyObject;
  readonly keyId: Buffer;
  readonly wrapped: string;
}

// A minimal prehashed minisign signer, matching what Tauri's signer emits.
function generateKeys(): Keys {
  const { privateKey, publicKey } = NodeCrypto.generateKeyPairSync("ed25519");
  const keyId = NodeCrypto.randomBytes(8);
  const raw = Buffer.from(publicKey.export({ format: "jwk" }).x!, "base64url");
  const encoded = Buffer.concat([Buffer.from("Ed"), keyId, raw]).toString("base64");
  const wrapped = Buffer.from(`untrusted comment: minisign public key\n${encoded}\n`).toString(
    "base64",
  );
  return { privateKey, keyId, wrapped };
}

function sign(keys: Keys, bytes: Uint8Array, name: string, version: string): string {
  const comment = `timestamp:1700000000\tfile:${name}\tversion:${version}`;
  const prehash = NodeCrypto.createHash("blake2b512").update(bytes).digest();
  const signature = NodeCrypto.sign(null, prehash, keys.privateKey);
  const global = NodeCrypto.sign(
    null,
    Buffer.concat([signature, Buffer.from(comment)]),
    keys.privateKey,
  );
  const line = Buffer.concat([Buffer.from("ED"), keys.keyId, signature]).toString("base64");
  return Buffer.from(
    `untrusted comment: signature from tauri secret key\n${line}\ntrusted comment: ${comment}\n${global.toString("base64")}\n`,
  ).toString("base64");
}

interface Entry {
  readonly name: string;
  readonly type: "0" | "5";
  readonly body?: string;
  readonly mode: number;
}

const octal = (value: number, length: number) => `${value.toString(8).padStart(length - 1, "0")}\0`;

function tarGz(entries: ReadonlyArray<Entry>): Buffer {
  const parts: Array<Buffer> = [];
  for (const entry of entries) {
    const body = Buffer.from(entry.body ?? "");
    const header = Buffer.alloc(512);
    header.write(entry.name, 0, 100);
    header.write(octal(entry.mode, 8), 100);
    header.write(octal(0, 8), 108);
    header.write(octal(0, 8), 116);
    header.write(octal(body.length, 12), 124);
    header.write(octal(0, 12), 136);
    header.write("        ", 148);
    header.write(entry.type, 156);
    header.write("ustar\0", 257);
    header.write("00", 263);
    let sum = 0;
    for (const byte of header) sum += byte;
    header.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
    parts.push(header, body, Buffer.alloc((512 - (body.length % 512)) % 512));
  }
  parts.push(Buffer.alloc(1024));
  return NodeZlib.gzipSync(Buffer.concat(parts));
}

/** Stored entries only, as every zip tool can write them. */
function zip(files: Readonly<Record<string, string>>): Buffer {
  const locals: Array<Buffer> = [];
  const central: Array<Buffer> = [];
  let offset = 0;
  for (const [name, body] of Object.entries(files)) {
    const bytes = Buffer.from(body);
    const head = Buffer.alloc(30);
    head.writeUInt32LE(0x04034b50, 0);
    head.writeUInt16LE(name.length, 26);
    const entry = Buffer.alloc(46);
    entry.writeUInt32LE(0x02014b50, 0);
    entry.writeUInt16LE(3 << 8, 4);
    entry.writeUInt32LE(NodeZlib.crc32(bytes), 16);
    entry.writeUInt32LE(bytes.length, 20);
    entry.writeUInt32LE(bytes.length, 24);
    entry.writeUInt16LE(name.length, 28);
    entry.writeUInt32LE((0o100755 << 16) >>> 0, 38);
    entry.writeUInt32LE(offset, 42);
    locals.push(head, Buffer.from(name), bytes);
    central.push(entry, Buffer.from(name));
    offset += 30 + name.length + bytes.length;
  }
  const directory = Buffer.concat(central);
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50, 0);
  end.writeUInt16LE(central.length / 2, 8);
  end.writeUInt16LE(central.length / 2, 10);
  end.writeUInt32LE(directory.length, 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...locals, directory, end]);
}

const versionScript = (version: string) => `#!/bin/sh\necho "noli v${version}"\n`;

/** An installed version folder as `install.sh` or `noli.exe install` leaves it. */
function installVersion(lib: string, version: string, windows = false): void {
  const dir = NodePath.join(lib, version);
  NodeFS.mkdirSync(dir, { recursive: true });
  const [program, other] = windows ? ["noli.exe", "noli-mesh.exe"] : ["noli", "install.sh"];
  NodeFS.writeFileSync(NodePath.join(dir, program!), versionScript(version), { mode: 0o755 });
  NodeFS.writeFileSync(NodePath.join(dir, other!), "#!/bin/sh\n", { mode: 0o755 });
}

interface FixtureOptions {
  /** The manifest's digest or the payload's signature does not match the archive. */
  readonly tamper?: "digest" | "signature";
  /** The restarted service comes up on the new version. */
  readonly healthy?: boolean;
  /** The restarted service is still copying the database when the health check ends. */
  readonly copying?: boolean;
  /** Runs `noli` from outside `~/.local/lib/noli`, or from where the `.deb` puts it. */
  readonly executable?: "installed" | "elsewhere" | "package";
  /** The system the server runs on; the release has a package for each. */
  readonly system?: "linux" | "darwin" | "win32";
  readonly policy?: ManagedPolicyDocument;
}

async function fixture(options: FixtureOptions = {}) {
  const root = NodeFS.realpathSync(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-headless-update-")),
  );
  cleanups.push(() => NodeFS.rmSync(root, { recursive: true, force: true }));
  const home = NodePath.join(root, "home");
  const lib = NodePath.join(home, ".local", "lib", "noli");
  const system = options.system ?? "linux";
  const windows = system === "win32";
  installVersion(lib, "0.9.0", windows);
  installVersion(lib, "1.0.0", windows);
  if (windows) NodeFS.writeFileSync(NodePath.join(lib, "current"), "1.0.0\n");
  else NodeFS.symlinkSync("1.0.0", NodePath.join(lib, "current"));
  const baseDir = NodePath.join(root, "noli-home");
  const stateDir = NodePath.join(baseDir, "userdata");
  NodeFS.mkdirSync(stateDir, { recursive: true });

  const keys = generateKeys();
  const archive = tarGz([
    { name: `${TOP}/`, type: "5", mode: 0o755 },
    { name: `${TOP}/noli`, type: "0", body: versionScript("2.0.0"), mode: 0o755 },
    { name: `${TOP}/install.sh`, type: "0", body: "#!/bin/sh\n", mode: 0o755 },
  ]);
  const windowsArchive = zip({
    [`${WINDOWS_TOP}/noli.exe`]: versionScript("2.0.0"),
    [`${WINDOWS_TOP}/noli-mesh.exe`]: "mesh",
  });
  const signed = options.tamper === "signature" ? Buffer.from("other bytes") : archive;
  const digested = options.tamper === "digest" ? Buffer.from("other bytes") : archive;

  const served = { version: "1.0.0" };
  const routes = new Map<string, () => Buffer>();
  /** How the release feed answers, and how often it was asked for the latest release. */
  const feed: {
    asked: number;
    opens: Promise<void> | undefined;
    refusal: { readonly status: number; readonly headers?: Record<string, string> } | undefined;
  } = { asked: 0, opens: undefined, refusal: undefined };
  const server = NodeHttp.createServer(async (request, response) => {
    if (request.url === latestPath) {
      feed.asked += 1;
      await feed.opens;
      if (feed.refusal !== undefined) {
        response.writeHead(feed.refusal.status, feed.refusal.headers).end();
        return;
      }
    }
    if (request.url === "/.well-known/noli/environment") {
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ serverVersion: served.version }));
      return;
    }
    const body = routes.get(request.url ?? "");
    if (body === undefined) response.writeHead(404).end();
    else response.writeHead(200, { "content-length": String(body().length) }).end(body());
  });
  const listening = Promise.withResolvers<void>();
  server.listen(0, "127.0.0.1", () => listening.resolve());
  await listening.promise;
  cleanups.push(async () => {
    const closed = Promise.withResolvers<void>();
    server.closeAllConnections();
    server.close(() => closed.resolve());
    await closed.promise;
  });
  const origin = `http://127.0.0.1:${(server.address() as NodeNet.AddressInfo).port}`;
  const bases = { api: `${origin}/api`, web: `${origin}/web` };
  const urls = feedUrls(bases);
  const manifest = Buffer.from(
    serializeManifest({
      version: "2.0.0",
      notes: urls.releasePage(TAG),
      pub_date: "2026-01-01T00:00:00Z",
      platforms: {
        "linux-x86_64-server": {
          url: urls.asset(TAG, ARCHIVE),
          signature: sign(keys, signed, ARCHIVE, "2.0.0"),
          name: ARCHIVE,
          size: archive.length,
          sha256: NodeCrypto.createHash("sha256").update(digested).digest("hex"),
        },
        "darwin-aarch64-server": {
          url: urls.asset(TAG, DARWIN_ARCHIVE),
          signature: sign(keys, archive, DARWIN_ARCHIVE, "2.0.0"),
          name: DARWIN_ARCHIVE,
          size: archive.length,
          sha256: NodeCrypto.createHash("sha256").update(archive).digest("hex"),
        },
        "windows-x86_64-server": {
          url: urls.asset(TAG, WINDOWS_ARCHIVE),
          signature: sign(keys, windowsArchive, WINDOWS_ARCHIVE, "2.0.0"),
          name: WINDOWS_ARCHIVE,
          size: windowsArchive.length,
          sha256: NodeCrypto.createHash("sha256").update(windowsArchive).digest("hex"),
        },
      },
      noli: { schema: MANIFEST_SCHEMA, repository: UPDATE_REPOSITORY, tag: TAG, channel: "stable" },
    }),
  );
  const release = Buffer.from(
    JSON.stringify({
      tag_name: TAG,
      draft: false,
      prerelease: false,
      published_at: "2026-01-01T00:00:00Z",
      html_url: urls.releasePage(TAG),
      assets: [
        [MANIFEST_ASSET, manifest],
        [ARCHIVE, archive],
        [DARWIN_ARCHIVE, archive],
        [WINDOWS_ARCHIVE, windowsArchive],
      ].map(([name, bytes]) => ({
        name,
        size: (bytes as Buffer).length,
        state: "uploaded",
        browser_download_url: urls.asset(TAG, name as string),
      })),
    }),
  );
  const path = (url: string) => new URL(url).pathname;
  const latestPath = path(urls.latestRelease);
  routes.set(latestPath, () => release);
  routes.set(path(urls.asset(TAG, MANIFEST_ASSET)), () => manifest);
  routes.set(path(urls.asset(TAG, ARCHIVE)), () => archive);
  routes.set(path(urls.asset(TAG, DARWIN_ARCHIVE)), () => archive);
  routes.set(path(urls.asset(TAG, WINDOWS_ARCHIVE)), () => windowsArchive);

  NodeFS.writeFileSync(
    NodePath.join(stateDir, "server-runtime.json"),
    JSON.stringify({
      version: 1,
      pid: process.pid,
      port: Number(new URL(origin).port),
      origin,
      startedAt: "2026-01-01T00:00:00.000Z",
    }),
  );

  const calls: Array<string> = [];
  // Starting an update in the background is recorded, not run; every other command runs.
  const detached: Array<ReadonlyArray<string>> = [];
  const current = () => currentOf(lib);
  /** The version whose program the scheduled task runs. */
  const task = { version: "1.0.0" };
  const scheduler: { refuses: boolean; sawAttempt?: ReturnType<typeof attemptOf> } = {
    refuses: false,
  };
  const versionAt = (executablePath: string) => NodePath.basename(NodePath.dirname(executablePath));
  const userService: UserService.UserService["Service"] = {
    install: Effect.sync(() => {
      calls.push("install");
      served.version = current();
      return { manager: "systemd", unitPath: "noli.service", replaced: true, lingerOff: false };
    }),
    uninstall: Effect.die("not used"),
    status: Effect.succeed({
      manager: "systemd",
      unitPath: "noli.service",
      unit: "managed",
      running: true,
    }),
    restart: Effect.sync(() => {
      calls.push("restart");
      // The new build backs the database up before migrating it.
      const copy = NodePath.join(stateDir, "statev2.sqlite.pre-migration-v40");
      if (options.copying === true) {
        NodeFS.writeFileSync(`${copy}.partial`, "co");
        NodeFS.writeFileSync(`${copy}.partial-journal`, "");
      } else NodeFS.writeFileSync(copy, "copy");
      if (options.healthy !== false) served.version = windows ? task.version : current();
    }),
    ...(windows
      ? {
          task: {
            managed: Effect.succeed(true),
            register: (executablePath) =>
              Effect.suspend(() => {
                calls.push(`register ${versionAt(executablePath)}`);
                scheduler.sawAttempt = attemptOf(lib);
                if (scheduler.refuses) return refused;
                task.version = versionAt(executablePath);
                return Effect.void;
              }),
            install: () => Effect.die("only noli.exe install and the service command use it"),
            runOnce: (executablePath, args) =>
              Effect.sync(() => void detached.push([versionAt(executablePath), ...args])),
          } satisfies UserService.WindowsTaskControl,
        }
      : {}),
  };

  const program = windows ? "noli.exe" : "noli";
  const executable =
    options.executable === "elsewhere"
      ? NodePath.join(root, "elsewhere", "noli")
      : options.executable === "package"
        ? "/usr/lib/noli/noli"
        : undefined;
  const layerRunner = Layer.effect(
    ProcessRunner.ProcessRunner,
    Effect.gen(function* () {
      const real = yield* ProcessRunner.ProcessRunner;
      return ProcessRunner.ProcessRunner.of({
        run: (input) =>
          input.command === "systemd-run" || input.command === "launchctl"
            ? Effect.sync(() => {
                detached.push([input.command, ...input.args]);
                return {
                  stdout: "",
                  stderr: "",
                  code: ChildProcessSpawner.ExitCode(0),
                  timedOut: false,
                  stdoutTruncated: false,
                  stderrTruncated: false,
                  stdoutInvalidUtf8: false,
                  stderrInvalidUtf8: false,
                };
              })
            : real.run(input),
      });
    }),
  ).pipe(Layer.provide(ProcessRunner.layer));
  const checksEnded: Array<() => void> = [];
  const provide = <A, E>(
    use: (updates: HeadlessUpdate.HeadlessUpdate["Service"]) => Effect.Effect<A, E>,
    version = "1.0.0",
  ) =>
    HeadlessUpdate.HeadlessUpdate.pipe(
      Effect.flatMap(use),
      Effect.provide(
        HeadlessUpdate.layer({
          healthTimeout: "400 millis",
          healthInterval: "20 millis",
          onCheckEnded: Effect.sync(() => checksEnded.shift()?.()),
        }).pipe(
          Layer.provide(Layer.succeed(UserService.UserService, userService)),
          Layer.provide(layerRunner),
          Layer.provide(FetchHttpClient.layer),
          Layer.provide(ServerConfig.layerTest(root, baseDir)),
          Layer.provide(ManagedPolicy.layerTest(options.policy)),
          Layer.provide(NodeServices.layer),
        ),
      ),
      Effect.provideService(HostProcess.HomeDirectory, home),
      Effect.provideService(
        HostProcess.ExecutablePath,
        executable ?? NodePath.join(lib, version, program),
      ),
      Effect.provideService(HostProcess.Platform, system),
      Effect.provideService(HostProcess.Architecture, system === "darwin" ? "arm64" : "x64"),
      Effect.provideService(HostProcess.UserId, UID),
      Effect.provideService(HostProcess.Environment, {
        PATH: "/usr/bin:/bin",
        NOLI_UPDATE_QUALIFICATION: "1",
        NOLI_UPDATE_QUALIFICATION_API: bases.api,
        NOLI_UPDATE_QUALIFICATION_WEB: bases.web,
        NOLI_UPDATE_QUALIFICATION_PUBKEY: keys.wrapped,
      }),
    );
  /** The restarted service finishes a start that outlasted the health check. */
  const comeUp = () => {
    served.version = current();
  };
  /** Asks for a check and answers with the status once that check has ended. */
  const checked = (updates: HeadlessUpdate.HeadlessUpdate["Service"]) =>
    Effect.gen(function* () {
      const ended = Promise.withResolvers<void>();
      checksEnded.push(ended.resolve);
      yield* updates.meshCheck;
      yield* Effect.promise(() => ended.promise);
      return yield* updates.meshStatus;
    });
  return { home, lib, baseDir, calls, detached, provide, comeUp, feed, checked, task, scheduler };
}

const listing = (lib: string) => NodeFS.readdirSync(lib).toSorted();
/** A link, or on Windows a file. */
const currentOf = (lib: string) => {
  const path = NodePath.join(lib, "current");
  return NodeFS.lstatSync(path).isSymbolicLink()
    ? NodeFS.readlinkSync(path)
    : NodeFS.readFileSync(path, "utf8").trim();
};
const attemptOf = (lib: string) =>
  JSON.parse(NodeFS.readFileSync(NodePath.join(lib, "update-attempt.json"), "utf8")) as {
    readonly phase: string;
    readonly from: string;
    readonly to: string;
  };

const writeLock = (lib: string, pid: number) =>
  NodeFS.writeFileSync(NodePath.join(lib, "update.lock"), JSON.stringify({ pid, to: "2.0.0" }));
const lockOf = (lib: string): unknown =>
  JSON.parse(NodeFS.readFileSync(NodePath.join(lib, "update.lock"), "utf8"));

const refused = new UserService.UserServiceStillRunningError();

/** Checks for the release, then installs it. */
const update = (updates: HeadlessUpdate.HeadlessUpdate["Service"], steps: Array<string> = []) =>
  updates.check.pipe(
    Effect.flatMap((offer) =>
      offer === null
        ? Effect.die("no offer")
        : updates.install(offer, (step) => Effect.sync(() => steps.push(step))),
    ),
  );

describe("a release check a paired machine asks for", () => {
  it.effect("is answered before the feed is, shared, and not repeated within a minute", () =>
    Effect.gen(function* () {
      const { provide, feed, checked } = yield* Effect.promise(() => fixture());
      const open = Promise.withResolvers<void>();
      feed.opens = open.promise;
      yield* provide((updates) =>
        Effect.gen(function* () {
          const first = yield* updates.meshCheck;
          expect(first).toMatchObject({ canUpdate: true, checking: true });
          expect(first).not.toHaveProperty("offer");
          expect(yield* updates.meshStatus).toMatchObject({ checking: true });

          // The second caller joins the check that runs.
          const joined = yield* checked(updates).pipe(Effect.forkChild);
          open.resolve();
          const answer = yield* Fiber.join(joined);
          expect(answer).toMatchObject({ offer: { version: "2.0.0" }, checkedAt: 0 });
          expect(answer).not.toHaveProperty("checkError");
          expect(feed.asked).toBe(1);

          yield* TestClock.adjust("59 seconds");
          expect(yield* updates.meshCheck).toEqual(answer);
          yield* TestClock.adjust("1 second");
          yield* checked(updates);
          expect(feed.asked).toBe(2);
        }),
      );
    }),
  );

  it.effect("says why it failed, keeps the last offer and waits as long as GitHub asks", () =>
    Effect.gen(function* () {
      const { provide, feed, checked } = yield* Effect.promise(() => fixture());
      yield* provide((updates) =>
        Effect.gen(function* () {
          yield* checked(updates);

          feed.refusal = { status: 503 };
          yield* TestClock.adjust("1 minute");
          const failed = yield* checked(updates);
          expect(failed).toMatchObject({
            offer: { version: "2.0.0" },
            checkedAt: 0,
            checkError: { code: "unreachable" },
          });
          // A failure counts as a check that just ended.
          expect(yield* updates.meshCheck).toEqual(failed);
          expect(feed.asked).toBe(2);

          feed.refusal = { status: 429, headers: { "retry-after": "600" } };
          yield* TestClock.adjust("1 minute");
          expect(yield* checked(updates)).toMatchObject({
            checkError: { code: "rate_limited", retryAt: 720_000 },
          });
          yield* TestClock.adjust("9 minutes");
          yield* updates.meshCheck;
          yield* updates.meshStatus;
          expect(feed.asked).toBe(3);
          feed.refusal = undefined;
          yield* TestClock.adjust("1 minute");
          expect(yield* checked(updates)).not.toHaveProperty("checkError");
        }),
      );
    }),
  );

  it.effect("neither checks nor installs where the managed policy turns updates off", () =>
    Effect.gen(function* () {
      const { provide, feed, detached } = yield* Effect.promise(() =>
        fixture({
          policy: { schemaVersion: 1, organization: "Acme", limits: { updates: { mode: "off" } } },
        }),
      );
      yield* provide((updates) =>
        Effect.gen(function* () {
          const off = { canUpdate: false, reason: "managed", checkError: { code: "off" } };
          expect(yield* updates.meshCheck).toMatchObject(off);
          expect(yield* updates.startDetached("2.0.0")).toMatchObject(off);
          expect(yield* updates.check.pipe(Effect.flip)).toMatchObject({
            _tag: "HeadlessUpdateManagedError",
          });
        }),
      );
      expect(feed.asked).toBe(0);
      expect(detached).toEqual([]);
    }),
  );
});

describe("HeadlessUpdate", () => {
  it.effect("extends the health check only while startup is in progress, with a deadline", () =>
    Effect.gen(function* () {
      let starting = true;
      const wait = HeadlessUpdate.waitForServerVersion(
        Effect.sync(() => !starting),
        Effect.sync(() => starting),
        { healthTimeout: "1 minute", healthInterval: "1 minute" },
      );
      const slow = yield* wait.pipe(Effect.forkScoped);
      yield* TestClock.adjust("3 minutes");
      starting = false;
      yield* TestClock.adjust("1 minute");
      expect(yield* Fiber.join(slow)).toBe(true);
      starting = true;
      const stuck = yield* wait.pipe(Effect.forkScoped);
      yield* TestClock.adjust("122 minutes");
      expect(yield* Fiber.join(stuck)).toBe(false);
    }),
  );

  it.live("installs a verified release, swaps current and keeps the previous version", () =>
    Effect.gen(function* () {
      const { lib, calls, provide } = yield* Effect.promise(() => fixture());
      const steps: Array<string> = [];
      const result = yield* provide((updates) => update(updates, steps));

      expect(result).toEqual({ from: "1.0.0", to: "2.0.0", restarted: true, removed: ["0.9.0"] });
      expect(steps).toEqual(["download", "unpack", "switch", "restart", "health"]);
      expect(calls).toEqual(["restart"]);
      expect(currentOf(lib)).toBe("2.0.0");
      expect(listing(lib)).toEqual(["1.0.0", "2.0.0", "current"]);
      expect(NodeFS.readFileSync(NodePath.join(lib, "2.0.0", "noli"), "utf8")).toBe(
        versionScript("2.0.0"),
      );
      expect((NodeFS.statSync(NodePath.join(lib, "2.0.0", "noli")).mode & 0o111) !== 0).toBe(true);
    }),
  );

  it.live.each(["digest", "signature"] as const)(
    "leaves everything untouched when the %s does not verify",
    (tamper) =>
      Effect.gen(function* () {
        const { lib, calls, provide } = yield* Effect.promise(() => fixture({ tamper }));
        const before = listing(lib);
        const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);

        expect(error).toMatchObject({
          _tag: "HeadlessUpdateVerifyError",
          code: tamper === "digest" ? "digest_mismatch" : "signature",
        });
        expect(listing(lib)).toEqual(before);
        expect(currentOf(lib)).toBe("1.0.0");
        expect(calls).toEqual([]);
      }),
  );

  it.live("records health_failed without rolling back and refuses the next update", () =>
    Effect.gen(function* () {
      const { lib, baseDir, provide } = yield* Effect.promise(() => fixture({ healthy: false }));
      const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);

      expect(error).toMatchObject({ _tag: "HeadlessUpdateHealthError" });
      const backup = NodePath.join(baseDir, "userdata", "statev2.sqlite.pre-migration-v40");
      expect((error as Error).message).toContain(`cp '${backup}' `);
      expect((error as Error).message).toContain(
        `'${NodePath.join(lib, "1.0.0", "noli")}' update --rollback --base-dir '${baseDir}'`,
      );
      expect(currentOf(lib)).toBe("2.0.0");
      expect(listing(lib)).toEqual(["0.9.0", "1.0.0", "2.0.0", "current", "update-attempt.json"]);
      expect(attemptOf(lib)).toMatchObject({ phase: "health_failed", from: "1.0.0", to: "2.0.0" });

      const status = yield* provide((updates) => updates.status);
      expect(status.unresolved).not.toBeNull();
      expect(status.previous).toBe("1.0.0");
      const refused = yield* provide((updates) => update(updates)).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "HeadlessUpdateUnresolvedError" });
    }),
  );

  it.live("ends a failed attempt once the new version is up after all", () =>
    Effect.gen(function* () {
      const { lib, provide, comeUp } = yield* Effect.promise(() =>
        fixture({ healthy: false, copying: true }),
      );
      const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);
      // Restoring the unfinished copy or its journal would destroy the database.
      expect((error as Error).message).not.toContain(".partial");
      expect((yield* provide((updates) => updates.meshStatus)).reason).toBe("unresolved");

      comeUp();
      const status = yield* provide((updates) => updates.status, "2.0.0");
      expect(status).toMatchObject({ attempt: null, unresolved: null, previous: "1.0.0" });
      // Another process may be updating: without the lock, the file is not this one's to remove.
      writeLock(lib, process.ppid);
      yield* provide((updates) => updates.settleLateStart, "2.0.0");
      const busy = yield* provide((updates) => updates.resolve, "2.0.0").pipe(Effect.flip);
      expect(busy).toMatchObject({ _tag: "HeadlessUpdateBusyError" });
      expect(listing(lib)).toContain("update-attempt.json");
      NodeFS.rmSync(NodePath.join(lib, "update.lock"));
      const overMesh = yield* provide((updates) => updates.meshStatus, "2.0.0");
      expect(overMesh).toMatchObject({ canUpdate: true });
      expect(overMesh).not.toHaveProperty("attempt");
      expect(listing(lib)).toEqual(["1.0.0", "2.0.0", "current"]);
    }),
  );

  it.live("keeps a version installed by hand when a late start settles", () =>
    Effect.gen(function* () {
      const { lib, provide } = yield* Effect.promise(() => fixture({ healthy: false }));
      yield* provide((updates) => update(updates)).pipe(Effect.flip);
      installVersion(lib, "3.0.0");
      NodeFS.rmSync(NodePath.join(lib, "current"));
      NodeFS.symlinkSync("3.0.0", NodePath.join(lib, "current"));

      yield* provide((updates) => updates.settleLateStart, "2.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");
      expect(listing(lib)).toContain("3.0.0");
    }),
  );

  it.live("rolls back to the previous version and clears the attempt", () =>
    Effect.gen(function* () {
      const { lib, calls, provide } = yield* Effect.promise(() => fixture({ healthy: false }));
      yield* provide((updates) => update(updates)).pipe(Effect.flip);

      const result = yield* provide((updates) => updates.rollback(() => Effect.void));
      expect(result).toEqual({ from: "2.0.0", to: "1.0.0", restarted: true });
      expect(calls).toEqual(["restart", "install"]);
      expect(currentOf(lib)).toBe("1.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");
    }),
  );

  it.live("resolves a failed attempt and reads an abandoned one as interrupted", () =>
    Effect.gen(function* () {
      const { lib, provide } = yield* Effect.promise(() => fixture({ healthy: false }));
      yield* provide((updates) => update(updates)).pipe(Effect.flip);

      const cleared = yield* provide((updates) => updates.resolve);
      expect(cleared).toMatchObject({ phase: "health_failed", to: "2.0.0" });
      expect(currentOf(lib)).toBe("2.0.0");
      expect((yield* provide((updates) => updates.status)).attempt).toBeNull();

      NodeFS.writeFileSync(
        NodePath.join(lib, "update-attempt.json"),
        JSON.stringify({
          schema: 1,
          attemptId: "abandoned",
          from: "1.0.0",
          to: "2.0.0",
          phase: "swapping",
          pid: DEAD_PID,
          startedAt: "2026-01-01T00:00:00.000Z",
          updatedAt: "2026-01-01T00:00:00.000Z",
        }),
      );
      const status = yield* provide((updates) => updates.status);
      expect(status.attempt).toMatchObject({ attemptId: "abandoned", phase: "interrupted" });
      expect(attemptOf(lib).phase).toBe("interrupted");
    }),
  );

  it.live(
    "refuses to run outside the installed layout, and still names the release over Mesh",
    () =>
      Effect.gen(function* () {
        const { lib, provide } = yield* Effect.promise(() => fixture({ executable: "elsewhere" }));
        const before = listing(lib);
        const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);
        expect(error).toMatchObject({ _tag: "HeadlessUpdateNotInstalledError" });
        expect((error as Error).message).toContain("https://github.com/Noli-HQ/noli/releases");
        expect(listing(lib)).toEqual(before);
        const status = yield* provide((updates) => updates.meshStatus);
        expect(status).toMatchObject({
          canUpdate: false,
          reason: "not_installed",
          offer: { version: "2.0.0" },
        });
      }),
  );

  it.live("leaves a .deb install to apt", () =>
    Effect.gen(function* () {
      const { lib, calls, provide } = yield* Effect.promise(() =>
        fixture({ executable: "package" }),
      );
      const before = listing(lib);
      const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);
      expect(error).toMatchObject({ _tag: "HeadlessUpdatePackagedError" });
      expect((error as Error).message).toContain("sudo apt install");
      expect(listing(lib)).toEqual(before);
      expect(calls).toEqual([]);
      const status = yield* provide((updates) => updates.meshStatus);
      expect(status).toMatchObject({
        canUpdate: false,
        reason: "package_manager",
        offer: { version: "2.0.0" },
      });
    }),
  );

  it.live("holds the update lock through the health check and replaces a stale one", () =>
    Effect.gen(function* () {
      const { lib, provide } = yield* Effect.promise(() => fixture());
      writeLock(lib, DEAD_PID);
      const held: Array<readonly [string, unknown]> = [];
      yield* provide((updates) =>
        updates.check.pipe(
          Effect.flatMap((offer) =>
            offer === null
              ? Effect.die("no offer")
              : updates.install(offer, (step) => Effect.sync(() => held.push([step, lockOf(lib)]))),
          ),
        ),
      );

      const lock = { pid: process.pid, to: "2.0.0" };
      expect(held).toEqual(
        ["download", "unpack", "switch", "restart", "health"].map((step) => [step, lock]),
      );
      expect(listing(lib)).not.toContain("update.lock");
    }),
  );

  it.live("refuses a second update while another one holds the lock", () =>
    Effect.gen(function* () {
      const { lib, calls, provide } = yield* Effect.promise(() => fixture());
      // The test runner's parent: alive, and not this process.
      writeLock(lib, process.ppid);
      const error = yield* provide((updates) => update(updates)).pipe(Effect.flip);

      expect(error).toMatchObject({ _tag: "HeadlessUpdateBusyError", pid: process.ppid });
      expect((error as Error).message).toContain("An update is already running");
      expect(currentOf(lib)).toBe("1.0.0");
      expect(calls).toEqual([]);
      expect(lockOf(lib)).toEqual({ pid: process.ppid, to: "2.0.0" });
      const status = yield* provide((updates) => updates.meshStatus);
      expect(status).toMatchObject({
        canUpdate: true,
        attempt: { phase: "downloading", to: "2.0.0" },
      });
    }),
  );

  it.live("starts a requested update in a systemd unit of its own, once, and follows it", () =>
    Effect.gen(function* () {
      const { lib, baseDir, detached, provide } = yield* Effect.promise(() => fixture());
      const [first, second, running, ended] = yield* provide((updates) =>
        Effect.gen(function* () {
          const first = yield* updates.startDetached();
          const second = yield* updates.startDetached();
          // The job takes the lock, then gives up before switching versions.
          writeLock(lib, process.ppid);
          const running = yield* updates.meshStatus;
          NodeFS.rmSync(NodePath.join(lib, "update.lock"));
          const ended = yield* updates.meshStatus;
          return [first, second, running, ended] as const;
        }),
      );

      expect(first).toMatchObject({
        v: 1,
        canUpdate: true,
        offer: { version: "2.0.0" },
        attempt: { phase: "starting", to: "2.0.0" },
      });
      expect(second.attempt).toEqual({ phase: "starting", to: "2.0.0" });
      expect(detached).toEqual([
        [
          "systemd-run",
          "--user",
          expect.stringMatching(/^--unit=noli-update-[0-9a-f-]{36}$/),
          "--collect",
          "--quiet",
          "--",
          NodePath.join(lib, "current", "noli"),
          "update",
          "--yes",
          "--release",
          "2.0.0",
          "--base-dir",
          baseDir,
        ],
      ]);
      expect(running.attempt).toEqual({ phase: "downloading", to: "2.0.0" });
      expect(ended).toMatchObject({
        canUpdate: true,
        offer: { version: "2.0.0" },
        attempt: { phase: "failed", to: "2.0.0" },
      });
    }),
  );

  it.live("starts nothing for a release that is no longer the one offered", () =>
    Effect.gen(function* () {
      const { detached, provide } = yield* Effect.promise(() => fixture());
      const status = yield* provide((updates) => updates.startDetached("1.9.0"));
      expect(status.offer).toEqual({ version: "2.0.0" });
      expect(status).not.toHaveProperty("attempt");
      expect(detached).toEqual([]);
    }),
  );

  it.live("starts a requested update on macOS as a one-shot launchd job", () =>
    Effect.gen(function* () {
      const { home, lib, baseDir, detached, provide } = yield* Effect.promise(() =>
        fixture({ system: "darwin" }),
      );
      const status = yield* provide((updates) => updates.startDetached());

      expect(status.attempt).toEqual({ phase: "starting", to: "2.0.0" });
      expect(detached).toHaveLength(1);
      const [command, verb, domain, plistPath = ""] = detached[0] ?? [];
      expect([command, verb, domain]).toEqual(["launchctl", "bootstrap", `gui/${UID}`]);
      expect(NodePath.dirname(plistPath)).toBe(NodePath.join(lib, "update-jobs"));
      const label = NodePath.basename(plistPath, ".plist");
      expect(label).toMatch(/^codes\.noli\.update\.[0-9a-f-]{36}$/);
      const plist = NodeFS.readFileSync(plistPath, "utf8");
      expect(plist).toContain(`<string>${label}</string>`);
      expect(plist).toContain(
        [
          NodePath.join(lib, "current", "noli"),
          "update",
          "--yes",
          "--release",
          "2.0.0",
          "--base-dir",
          baseDir,
        ]
          .map((argument) => `    <string>${argument}</string>`)
          .join("\n"),
      );
      expect(plist).toContain("<key>KeepAlive</key>\n  <false/>");
      expect(plist).toContain(NodePath.join(home, "Library", "Logs", "codes.noli.update.log"));
    }),
  );
});

describe("HeadlessUpdate on Windows", () => {
  it.live("points the task at the new version before the old server ends", () =>
    Effect.gen(function* () {
      const { lib, calls, provide } = yield* Effect.promise(() => fixture({ system: "win32" }));
      const result = yield* provide((updates) => update(updates));
      expect(result).toEqual({ from: "1.0.0", to: "2.0.0", restarted: true, removed: ["0.9.0"] });
      expect(calls).toEqual(["register 2.0.0", "restart"]);
      expect(currentOf(lib)).toBe("2.0.0");
      expect(listing(lib)).toEqual(["1.0.0", "2.0.0", "current"]);
    }),
  );

  it.live("changes nothing when the task cannot be changed", () =>
    Effect.gen(function* () {
      const { lib, calls, provide, scheduler } = yield* Effect.promise(() =>
        fixture({ system: "win32" }),
      );
      scheduler.refuses = true;
      const error = yield* provide((updates) => update(updates).pipe(Effect.flip));
      expect(error).toMatchObject({ _tag: "HeadlessUpdateTaskError" });
      expect(calls).toEqual(["register 2.0.0"]);
      expect(currentOf(lib)).toBe("1.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");
    }),
  );

  // Otherwise the task runs one version for good, while every check looks at the other.
  it.live("makes the task follow current when an update that ended early is settled", () =>
    Effect.gen(function* () {
      const { lib, calls, provide, task, scheduler } = yield* Effect.promise(() =>
        fixture({ system: "win32" }),
      );
      installVersion(lib, "2.0.0", true);
      const interrupted = (from: string, to: string, current: string) => {
        NodeFS.writeFileSync(NodePath.join(lib, "current"), `${current}\n`);
        NodeFS.writeFileSync(
          NodePath.join(lib, "update-attempt.json"),
          JSON.stringify({
            schema: 1,
            attemptId: "a",
            from,
            to,
            phase: "swapping",
            pid: DEAD_PID,
            startedAt: "2026-01-01T00:00:00.000Z",
            updatedAt: "2026-01-01T00:00:00.000Z",
          }),
        );
      };
      interrupted("1.0.0", "2.0.0", "2.0.0");
      const { unresolved } = yield* provide((updates) => updates.status);
      const steps = unresolved!.message.split("\n");
      // Its trigger would start the new version while someone restores the database.
      expect(steps.findIndex((line) => line.includes("Disable-ScheduledTask"))).toBeLessThan(
        steps.findIndex((line) => line.includes("Get-ChildItem")),
      );
      yield* provide((updates) => updates.resolve, "2.0.0");
      expect(calls).toEqual(["register 2.0.0"]);
      expect(listing(lib)).not.toContain("update-attempt.json");

      // Going back stopped after the task was changed, and the older server runs already.
      interrupted("2.0.0", "1.0.0", "2.0.0");
      const running = yield* provide(
        (updates) => updates.settleLateStart.pipe(Effect.andThen(updates.meshStatus)),
        "1.0.0",
      );
      expect(running).toMatchObject({ canUpdate: false, attempt: { phase: "interrupted" } });

      // The newer server still runs, so the update's own record would soon read as settled.
      interrupted("1.0.0", "2.0.0", "2.0.0");
      scheduler.refuses = true;
      yield* provide((updates) => Effect.flip(updates.rollback(() => Effect.void)), "2.0.0");
      expect(scheduler.sawAttempt).toMatchObject({ from: "2.0.0", to: "1.0.0" });
      expect(attemptOf(lib)).toMatchObject({ from: "1.0.0", to: "2.0.0", phase: "interrupted" });
      scheduler.refuses = false;
      // It got to `current`, and the older server came up later than the rollback waited.
      interrupted("2.0.0", "1.0.0", "1.0.0");
      yield* provide((updates) => updates.settleLateStart, "1.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");

      interrupted("2.0.0", "1.0.0", "2.0.0");
      const back = yield* provide((updates) => updates.rollback(() => Effect.void), "2.0.0");
      expect(back).toEqual({ from: "2.0.0", to: "1.0.0", restarted: true });
      expect(task.version).toBe("1.0.0");
      expect(currentOf(lib)).toBe("1.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");
    }),
  );

  it.live("goes back with the task first, and changes nothing when that fails", () =>
    Effect.gen(function* () {
      const { lib, calls, provide, scheduler } = yield* Effect.promise(() =>
        fixture({ system: "win32" }),
      );
      const back = (updates: HeadlessUpdate.HeadlessUpdate["Service"]) =>
        updates.rollback(() => Effect.void);
      scheduler.refuses = true;
      expect(yield* provide((updates) => Effect.flip(back(updates)))).toMatchObject({
        _tag: "HeadlessUpdateTaskError",
      });
      expect(currentOf(lib)).toBe("1.0.0");
      expect(listing(lib)).not.toContain("update-attempt.json");
      scheduler.refuses = false;
      expect(yield* provide(back)).toMatchObject({ from: "1.0.0", to: "0.9.0" });
      expect(calls).toEqual(["register 0.9.0", "register 0.9.0", "restart"]);
      expect(currentOf(lib)).toBe("0.9.0");
    }),
  );

  it.effect("starts an update a paired machine asks for in a task of its own", () =>
    Effect.gen(function* () {
      const { baseDir, detached, provide, checked } = yield* Effect.promise(() =>
        fixture({ system: "win32" }),
      );
      yield* provide((updates) =>
        checked(updates).pipe(Effect.andThen(updates.startDetached("2.0.0"))),
      );
      expect(detached).toEqual([
        ["1.0.0", "update", "--yes", "--release", "2.0.0", "--base-dir", baseDir],
      ]);
    }),
  );
});

describe("HeadlessUpdate Canary isolation and policy", () => {
  const canaryIdentity = installIdentityForProfile("canary");
  const canaryVersion = "1.0.0-canary.20261221.1";

  it.effect(
    "isolates Canary VersionFolders switchTo and prune from a populated Stable layout",
    () =>
      Effect.gen(function* () {
        const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-vf-canary-"));
        cleanups.push(() => NodeFS.rmSync(home, { recursive: true, force: true }));
        const stableLib = NodePath.join(home, ".local", "lib", "noli");
        const canaryLib = NodePath.join(home, ".local", "lib", "noli-canary");
        installVersion(stableLib, "1.0.0");
        installVersion(stableLib, "1.1.0");
        NodeFS.symlinkSync("1.1.0", NodePath.join(stableLib, "current"));
        installVersion(canaryLib, "1.0.0-canary.20261221.1");
        installVersion(canaryLib, "1.0.0-canary.20261221.2");
        installVersion(canaryLib, "1.0.0-canary.20261221.3");

        const folders = yield* makeVersionFoldersFor(canaryIdentity).pipe(
          Effect.provide(NodeServices.layer),
          Effect.provideService(HostProcess.HomeDirectory, home),
          Effect.provideService(HostProcess.Platform, "linux"),
        );
        yield* folders.switchTo("1.0.0-canary.20261221.3");
        const removed = yield* folders.prune([
          "1.0.0-canary.20261221.2",
          "1.0.0-canary.20261221.3",
        ]);
        expect(removed).toEqual(["1.0.0-canary.20261221.1"]);
        expect(currentOf(canaryLib)).toBe("1.0.0-canary.20261221.3");
        // Stable's layout and `current` link are completely untouched.
        expect(currentOf(stableLib)).toBe("1.1.0");
        expect(listing(stableLib)).toEqual(["1.0.0", "1.1.0", "current"]);
      }),
  );

  it.effect(
    "blocks Canary updates under managed allowNightly: false while leaving Nightly unchanged",
    () =>
      Effect.gen(function* () {
        const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-policy-canary-"));
        cleanups.push(() => NodeFS.rmSync(root, { recursive: true, force: true }));
        const home = NodePath.join(root, "home");
        const baseDir = NodePath.join(root, "canary-home");
        const canaryLib = NodePath.join(home, ".local", "lib", "noli-canary");
        installVersion(canaryLib, canaryVersion);
        NodeFS.symlinkSync(canaryVersion, NodePath.join(canaryLib, "current"));
        const policy: ManagedPolicyDocument = {
          schemaVersion: 1,
          organization: "Acme Corp",
          limits: { updates: { mode: "auto", allowNightly: false } },
        };
        const userService: UserService.UserService["Service"] = {
          install: Effect.succeed({
            manager: "systemd",
            unitPath: "noli-canary.service",
            replaced: false,
            lingerOff: false,
          }),
          uninstall: Effect.succeed(false),
          status: Effect.succeed({
            manager: "systemd",
            unitPath: "noli-canary.service",
            unit: "managed",
            enabled: true,
            running: true,
            linger: true,
          }),
          restart: Effect.void,
        };
        const runWith = <A, E>(
          version: string,
          identity: typeof canaryIdentity,
          execPath: string,
          use: (updates: HeadlessUpdate.HeadlessUpdate["Service"]) => Effect.Effect<A, E>,
        ) =>
          HeadlessUpdate.HeadlessUpdate.pipe(
            Effect.flatMap(use),
            Effect.provide(
              HeadlessUpdate.layer({
                version,
                identity,
                healthTimeout: "400 millis",
                healthInterval: "20 millis",
              }).pipe(
                Layer.provide(Layer.succeed(UserService.UserService, userService)),
                Layer.provide(ProcessRunner.layer),
                Layer.provide(FetchHttpClient.layer),
                Layer.provide(ServerConfig.layerTest(root, baseDir)),
                Layer.provide(ManagedPolicy.layerTest(policy)),
                Layer.provide(NodeServices.layer),
              ),
            ),
            Effect.provideService(HostProcess.HomeDirectory, home),
            Effect.provideService(HostProcess.ExecutablePath, execPath),
            Effect.provideService(HostProcess.Platform, "linux"),
            Effect.provideService(HostProcess.Architecture, "x64"),
            Effect.provideService(HostProcess.UserId, UID),
            Effect.provideService(HostProcess.Environment, { PATH: "/usr/bin:/bin" }),
          );

        const canaryDenied = yield* runWith(
          canaryVersion,
          canaryIdentity,
          NodePath.join(canaryLib, canaryVersion, "noli"),
          (u) => Effect.flip(u.check),
        );
        expect(canaryDenied).toMatchObject({
          _tag: "HeadlessUpdateManagedError",
          organization: "Acme Corp",
          onlyStable: true,
        });
        expect(canaryDenied.message).toContain("only allows stable Noli releases");

        const canaryMesh = yield* runWith(
          canaryVersion,
          canaryIdentity,
          NodePath.join(canaryLib, canaryVersion, "noli"),
          (u) => u.meshStatus,
        );
        expect(canaryMesh).toMatchObject({
          canUpdate: false,
          reason: "managed",
          checkError: { code: "off" },
        });

        // Unresolved Canary attempt prints Canary-specific service and CLI commands.
        NodeFS.writeFileSync(
          NodePath.join(canaryLib, "update-attempt.json"),
          JSON.stringify({
            schema: 1,
            attemptId: "canary-a1",
            from: canaryVersion,
            to: "1.0.0-canary.20261221.2",
            phase: "health_failed",
            pid: DEAD_PID,
            startedAt: "2026-12-21T00:00:00.000Z",
            updatedAt: "2026-12-21T00:00:00.000Z",
          }),
        );
        const status = yield* runWith(
          canaryVersion,
          canaryIdentity,
          NodePath.join(canaryLib, canaryVersion, "noli"),
          (u) => u.status,
        );
        const recovery = status.unresolved!.message;
        expect(recovery).toContain("systemctl --user stop noli-canary.service");
        expect(recovery).toContain("noli-canary update --resolve");
        expect(recovery).toContain("journalctl --user -u noli-canary");
      }),
  );
});

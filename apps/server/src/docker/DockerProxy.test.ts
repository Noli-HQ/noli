import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import { DockerEngineId, DockerEngineUnavailable } from "@noli/contracts/docker";
import type { RuntimeMode } from "@noli/contracts/providerPolicy";
import * as AgentThreadEnvironment from "@noli/provider-core/server/AgentThreadEnvironment";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as NodeNet from "node:net";
import * as NodeTls from "node:tls";

import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import { WindowsTool } from "@noli/shared/ownerOnlyDirectory";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DockerApprovals from "./DockerApprovals.ts";
import { DockerCli, dockerCliPaths } from "./DockerDialStdio.ts";
import * as DockerEngine from "./DockerEngine.ts";
import * as DockerInventory from "./DockerInventory.ts";
import {
  DockerProxy,
  classicBuildSteps,
  dockerAgentEnvironment,
  dockerEventsBounded,
  dockerLogText,
  dockerQueryFlag,
  layer as layerDockerProxy,
  layerAgentThreadEnvironment,
  normalizeImageReference,
  resolveNearest,
  trustedWindowsWorktreeRoot,
  trustedWorktreeRoot,
} from "./DockerProxy.ts";
import * as DockerResources from "./DockerResources.ts";
import * as DockerVolumeFiles from "./DockerVolumeFiles.ts";
import { WindowsFiles } from "./DockerWindowsPaths.ts";

describe("classicBuildSteps", () => {
  it("counts only the step images a classic build made, not its base or cache hits", () => {
    const steps = classicBuildSteps();
    for (const stream of [
      "Step 1/4 : FROM alpine:3.20\n",
      " ---> d9e853e87e55\n",
      "Step 2/4 : LABEL a=b\n",
      " ---> Using cache\n ---> e240dc1cf7a1\n",
      "Step 3/4 : RUN echo one > /one\n",
      " ---> Running in d3c31dabb383\n",
      " ---> Removed intermediate container d3c31dabb383\n",
      " ---> 49c1d1ce9ad3\n",
      "Step 4/4 : RUN echo two > /two\n ---> Running in f6796975f032\n ---> c3b32df5f65b\n",
      "Successfully built c3b32df5f65b\n",
    ]) {
      steps.read(stream);
    }
    expect([...steps.made]).toEqual(["49c1d1ce9ad3", "c3b32df5f65b"]);
  });
});

describe("normalizeImageReference", () => {
  it.each([
    // The CLI sends every spelling of `alpine` this way; Testcontainers sends names as written.
    ["docker.io/library/alpine", "latest", "alpine:latest"],
    ["alpine:3.20", "", "alpine:3.20"],
    ["testcontainers/ryuk", "0.14.0", "testcontainers/ryuk:0.14.0"],
    ["tianon/true:latest", "oci", "tianon/true:oci"],
    ["ghcr.io/org/app", "1", "ghcr.io/org/app:1"],
    ["localhost:5000/app", "dev", "localhost:5000/app:dev"],
    ["docker.io/tianon/sleeping-beauty", "sha256:1b19", "tianon/sleeping-beauty@sha256:1b19"],
    // Neither a tag nor a digest: every tag, which can't be keyed before Docker applies them.
    ["docker.io/tianon/true", "", null],
    ["localhost:5000/app", "", null],
  ] as const)("%s + %s", (fromImage, tag, expected) => {
    expect(normalizeImageReference(fromImage, tag)).toBe(expected);
  });
});

describe("dockerQueryFlag", () => {
  // Docker's form parsing: whether a `logs`, `stats` or `events` call streams turns on it.
  it.each([
    ["follow=yes", "follow", false, true],
    ["follow=1", "follow", false, true],
    ["follow=no", "follow", false, false],
    ["follow=", "follow", false, false],
    ["stdout=1", "follow", false, false],
    ["stream=no", "stream", true, false],
    ["stream=None", "stream", true, false],
    ["stream=false", "stream", true, false],
    ["", "stream", true, true],
    // Go's TrimSpace keeps U+FEFF, so to Docker this is a value, and on.
    ["follow=%EF%BB%BF", "follow", false, true],
    ["follow=%20no%20", "follow", false, false],
  ] as const)("%s: %s", (search, key, fallback, expected) => {
    expect(dockerQueryFlag(new URLSearchParams(search), key, fallback)).toBe(expected);
  });

  it.each([
    ["", false],
    ["until=", false],
    // Go's zero time is no `until` to Docker.
    ["until=-62135596800", false],
    ["until=0001-01-01T00:00:00Z", false],
    ["until=0", true],
    ["until=1700000000.5", true],
    ["until=2026-12-20T00:00:00Z", true],
  ] as const)("events %j ends by itself: %s", (search, expected) => {
    expect(dockerEventsBounded(new URLSearchParams(search))).toBe(expected);
  });
});

describe("dockerAgentEnvironment", () => {
  it("gives Ryuk the thread's socket where the engine forwards it, and turns it off elsewhere", () => {
    expect(dockerAgentEnvironment("linux", "/run/t.sock")).toEqual({
      DOCKER_HOST: "unix:///run/t.sock",
      TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE: "/run/t.sock",
      TESTCONTAINERS_RYUK_CONTAINER_PRIVILEGED: "false",
    });
    expect(dockerAgentEnvironment("orbstack", "/tmp/t.sock")).toEqual({
      DOCKER_HOST: "unix:///tmp/t.sock",
      TESTCONTAINERS_RYUK_DISABLED: "true",
    });
  });
});

describe("dockerLogText", () => {
  const frame = (stream: 1 | 2, text: string) => {
    const payload = Buffer.from(text);
    const header = Buffer.alloc(8);
    header[0] = stream;
    header.writeUInt32BE(payload.length, 4);
    return Buffer.concat([header, payload]);
  };

  it("joins stdout and stderr frames in order, and keeps a TTY's bytes as they are", () => {
    const framed = Buffer.concat([
      frame(1, "ready\n"),
      frame(2, "warn: slow\n"),
      frame(1, "done\n"),
    ]);
    expect(dockerLogText(framed, false, { lines: 200, bytes: 65536 })).toEqual({
      logs: "ready\nwarn: slow\ndone\n",
      truncated: false,
    });
    expect(dockerLogText(Buffer.from("a\r\nb\r\n"), true, { lines: 200, bytes: 65536 }).logs).toBe(
      "a\r\nb\r\n",
    );
  });

  it("keeps the last lines, then the last bytes from a line start", () => {
    const text = "one\ntwo\nthree\nfour\n";
    expect(dockerLogText(Buffer.from(text), true, { lines: 2, bytes: 65536 })).toEqual({
      logs: "three\nfour\n",
      truncated: true,
    });
    expect(dockerLogText(Buffer.from(text), true, { lines: 200, bytes: 10 })).toEqual({
      logs: "four\n",
      truncated: true,
    });
  });
});

type EngineSend = DockerEngine.DockerConnection["send"];

/** An engine listing only the containers given, which never emits an event; `send` answers what a test asks. */
const fakeEngine = (
  send: EngineSend = () => Effect.die("unused"),
  socketPath = "/var/run/docker.sock",
  containers: ReadonlyArray<unknown> = [],
) => {
  const endpoint = { socketPath, source: "known" as const };
  return DockerEngine.DockerEngine.of({
    discover: () => Effect.succeed({ candidates: [endpoint], selected: endpoint }),
    connect: () =>
      Effect.succeed({
        endpoint,
        info: {
          id: DockerEngineId.make("engine-1"),
          name: "host",
          product: "linux",
          operatingSystem: "Ubuntu",
          architecture: "x86_64",
          serverVersion: "29.10.2",
          apiVersion: "1.47",
        },
        machine: { cpus: 8, memoryBytes: 16 * 1024 ** 3 },
        rootless: false,
        windowsContainers: false,
        get: (_operation, path) =>
          Effect.succeed(
            path.startsWith("/volumes")
              ? { Volumes: [], Warnings: [] }
              : path.startsWith("/containers")
                ? containers
                : [],
          ),
        send,
        call: () => Effect.die("unused"),
        read: () => Effect.die("unused"),
        openStream: () => Effect.die("unused"),
        openEvents: () => Effect.succeed(Stream.never),
      }),
  });
};

const projectId = ProjectId.make("project-1");
const knownThread = ThreadId.make("thread-1");

/** Only the reads binding makes: the thread's project, its roots and its runtime mode. */
const threadStores = (runtimeMode: RuntimeMode, worktreePath: string | null) =>
  Layer.mergeAll(
    Layer.succeed(ProjectionStore.ProjectionStoreV2, {
      getThreadShell: (threadId: ThreadId) =>
        Effect.succeed(threadId === knownThread ? { projectId, worktreePath, runtimeMode } : null),
      getThreadWorktreePaths: () => Effect.succeed([]),
    } as unknown as ProjectionStore.ProjectionStoreV2["Service"]),
    Layer.succeed(ProjectStore.ProjectStoreV2, {
      get: () => Effect.succeedNone,
    } as unknown as ProjectStore.ProjectStoreV2["Service"]),
  );

const buildProxy = (
  runtimeDir: string,
  options: {
    readonly closedThreads?: Array<ThreadId>;
    readonly engine?: DockerEngine.DockerEngine["Service"];
    readonly runtimeMode?: RuntimeMode;
    readonly worktreePath?: string;
    readonly tmpDir?: string;
    /** Every question raised, by prompt; each is declined. */
    readonly asked?: Array<string>;
    /** Answers questions instead, when given. */
    readonly ask?: DockerApprovals.DockerApprovals["Service"]["ask"];
    readonly notice?: DockerApprovals.DockerApprovals["Service"]["notice"];
    /** Replaces the default test environment when provided. */
    readonly environment?: NodeJS.ProcessEnv;
  } = {},
) =>
  Layer.build(
    layerAgentThreadEnvironment.pipe(
      Layer.provideMerge(layerDockerProxy),
      Layer.provide(
        Layer.succeed(
          DockerApprovals.DockerApprovals,
          DockerApprovals.DockerApprovals.of({
            ask:
              options.ask ??
              ((input) =>
                Effect.sync(() => {
                  options.asked?.push(input.prompt ?? input.detail.operation);
                  return { kind: "refused", message: "Noli: you declined." } as const;
                })),
            askCodex: () => Effect.die("unused"),
            answer: () => Effect.die("unused"),
            closeThread: (threadId) =>
              Effect.sync(() => void options.closedThreads?.push(threadId)),
            notice: options.notice ?? (() => Effect.void),
          }),
        ),
      ),
      Layer.provideMerge(DockerVolumeFiles.layer),
      Layer.provideMerge(DockerInventory.layer),
      Layer.provideMerge(
        DockerResources.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
      ),
      Layer.provide(Layer.succeed(DockerEngine.DockerEngine, options.engine ?? fakeEngine())),
      Layer.provide(
        threadStores(options.runtimeMode ?? "approval-required", options.worktreePath ?? null),
      ),
      Layer.provide(
        Layer.succeed(
          ServerEnvironment.ServerEnvironment,
          ServerEnvironment.ServerEnvironment.of({
            getEnvironmentId: Effect.succeed(EnvironmentId.make("environment-1")),
            getDescriptor: Effect.die("unused"),
          }),
        ),
      ),
      Layer.provideMerge(ServerSettings.ServerSettingsService.layerTest()),
    ),
  ).pipe(
    Effect.provideService(
      HostProcess.Environment,
      options.environment ?? {
        XDG_RUNTIME_DIR: runtimeDir,
        LOCALAPPDATA: runtimeDir,
        ...(options.tmpDir === undefined ? {} : { TMPDIR: options.tmpDir }),
      },
    ),
  );

it.layer(NodeServices.layer)("DockerProxy sockets", (it) => {
  it.effect("a thread's socket stays bound until its last session or terminal lets go", () =>
    Effect.gen(function* () {
      const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
        prefix: "noli-docker-proxy-",
      });
      const closedThreads: Array<ThreadId> = [];
      const context = yield* buildProxy(runtimeDir, { closedThreads });
      const proxy = Context.get(context, DockerProxy);
      const environment = Context.get(context, AgentThreadEnvironment.AgentThreadEnvironment);
      const path = proxy.socketPath(knownThread);

      // Composed for every agent and terminal: the thread's id beside its socket.
      expect(yield* environment.hold(knownThread, "session:a")).toEqual({
        NOLI_THREAD_ID: knownThread,
        ...dockerAgentEnvironment("linux", path),
      });
      expect(yield* proxy.hold(knownThread, "terminal:1")).toEqual({
        socketPath: path,
        environment: dockerAgentEnvironment("linux", path),
      });
      // Holding again for the same holder counts once.
      yield* proxy.hold(knownThread, "session:a");

      yield* proxy.release(knownThread, "session:a");
      expect(proxy.boundSocket(knownThread)).toBe(path);
      expect(closedThreads).toEqual([]);

      yield* proxy.release(knownThread, "terminal:1");
      expect(proxy.boundSocket(knownThread)).toBeNull();
      // Unbinding cancels what the thread's requests were waiting on.
      expect(closedThreads).toEqual([knownThread]);

      // Archive and delete unbind whatever still holds the socket; a late release is a no-op.
      yield* proxy.hold(knownThread, "session:b");
      yield* proxy.unbind(knownThread);
      expect(proxy.boundSocket(knownThread)).toBeNull();
      yield* proxy.release(knownThread, "session:b");
      expect(closedThreads).toEqual([knownThread, knownThread]);

      // A terminal that belongs to no thread gets no socket, and neither does anyone once
      // "Give agents a Docker socket" is off.
      expect(yield* proxy.hold(ThreadId.make("sign-in"), "terminal:2")).toBeNull();
      yield* Context.get(context, ServerSettings.ServerSettingsService).updateDockerPolicy(
        (policy) => ({ ...policy, agentSockets: false }),
      );
      expect(yield* environment.hold(knownThread, "session:c")).toEqual({
        NOLI_THREAD_ID: knownThread,
      });
      expect(proxy.boundSocket(knownThread)).toBeNull();
    }).pipe(Effect.scoped),
  );

  it.effect("a session that starts before the engine answers still gets the thread's socket", () =>
    Effect.gen(function* () {
      const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
        prefix: "noli-docker-proxy-",
      });
      const starting = DockerEngine.DockerEngine.of({
        ...fakeEngine(),
        connect: (endpoint) =>
          Effect.fail(new DockerEngineUnavailable({ endpoint: endpoint.socketPath })),
      });
      const context = yield* buildProxy(runtimeDir, { engine: starting });
      const proxy = Context.get(context, DockerProxy);
      const path = proxy.socketPath(knownThread);

      // Its environment is read once, at spawn: without the socket its Docker calls would go
      // straight to the engine, unchecked, for the whole session.
      expect(yield* proxy.hold(knownThread, "session:a")).toEqual({
        socketPath: path,
        environment: dockerAgentEnvironment("unknown", path),
      });
    }).pipe(Effect.scoped),
  );

  it.effect(
    "a finite event stream ends, and a client that leaves a quiet one frees the engine's connection",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const enginePath = `${runtimeDir}/engine.sock`;
        let engineLetGo: () => void = () => undefined;
        const engineClosed = new Promise<void>((resolve) => {
          engineLetGo = resolve;
        });
        // `/events` with `until` sends its end at once; without, only its headers.
        const server = NodeNet.createServer((socket) => {
          socket.once("data", (data) => {
            socket.write(
              "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n",
            );
            if (data.toString("latin1").includes("until=")) socket.write("0\r\n\r\n");
            else socket.once("close", () => engineLetGo());
          });
        });
        yield* Effect.acquireRelease(
          Effect.promise(() => new Promise<void>((resolve) => server.listen(enginePath, resolve))),
          () => Effect.sync(() => server.close()),
        );
        const context = yield* buildProxy(runtimeDir, {
          engine: fakeEngine(undefined, enginePath),
        });
        const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");
        const socketPath = binding!.socketPath;
        /** Sends `target` and reads until `done` holds; the client then leaves. */
        const call = (target: string, done: (received: string) => boolean) =>
          Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                const client = NodeNet.connect(socketPath);
                let received = "";
                client.on("data", (chunk: Buffer) => {
                  received += chunk.toString("latin1");
                  if (!done(received)) return;
                  client.destroy();
                  resolve(received);
                });
                client.write(`GET ${target} HTTP/1.1\r\nHost: docker\r\n\r\n`);
              }),
          );

        const finite = yield* call("/v1.47/events?until=0", (received) =>
          received.endsWith("\r\n0\r\n\r\n"),
        );
        expect(finite).toMatch(/^HTTP\/1\.1 200 OK\r\n/);
        yield* call("/v1.47/events", (received) => received.includes("\r\n\r\n"));
        yield* Effect.promise(() => engineClosed);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "a failed create removes the volumes it made one by one, even one unanswered, never one made in their place",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const enginePath = `${runtimeDir}/engine.sock`;
        const made = "2026-12-20T00:00:00Z";
        // Each volume as Docker keeps it.
        const volumes = new Map<string, { Labels: Record<string, unknown>; CreatedAt: string }>();
        const sent: Array<string> = [];
        const engineSaw: Array<string> = [];
        // The forwarded create: while it runs, someone replaces `swapped` with theirs and
        // `recreated` with a volume of the same labels made later; then Docker refuses.
        const server = NodeNet.createServer((socket) => {
          let buffered = "";
          socket.on("data", (chunk: Buffer) => {
            buffered += chunk.toString("latin1");
            const end = buffered.indexOf("\r\n\r\n");
            if (end < 0) return;
            const length = Number(/content-length: (\d+)/i.exec(buffered.slice(0, end))?.[1] ?? 0);
            if (buffered.length < end + 4 + length) return;
            engineSaw.push(buffered.slice(0, buffered.indexOf(" HTTP/1.1")));
            buffered = buffered.slice(end + 4 + length);
            volumes.set("swapped", { Labels: { "codes.noli.nonce": "theirs" }, CreatedAt: made });
            const recreated = volumes.get("recreated")!;
            volumes.set("recreated", { ...recreated, CreatedAt: "2026-12-20T00:00:01Z" });
            const body = `{"message":"No such image: app:dev"}`;
            socket.write(
              `HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`,
            );
          });
        });
        yield* Effect.acquireRelease(
          Effect.promise(() => new Promise<void>((resolve) => server.listen(enginePath, resolve))),
          () => Effect.sync(() => server.close()),
        );
        const engine = fakeEngine(
          (_operation, method, path, body) =>
            Effect.sync(() => {
              sent.push(`${method} ${path}`);
              if (method === "POST" && path === "/volumes/create") {
                const { Name, Labels } = body as { Name: string; Labels: Record<string, unknown> };
                volumes.set(Name, { Labels, CreatedAt: made });
                // Made, but the answer that says so is lost on the way.
                if (Name === "broken") return { status: 500, body: { message: "driver failed" } };
                return { status: 201, body: { Name, Labels, CreatedAt: made } };
              }
              const name = decodeURIComponent(/^\/volumes\/([^/?]+)$/.exec(path)?.[1] ?? "");
              const volume = volumes.get(name);
              if (method === "GET" && volume !== undefined) {
                return { status: 200, body: { Name: name, ...volume } };
              }
              if (method === "DELETE" && name === "busy") {
                return { status: 409, body: { message: "volume is in use" } };
              }
              if (method === "DELETE" && volume !== undefined) {
                volumes.delete(name);
                return { status: 204, body: null };
              }
              return { status: 404, body: { message: "not found" } };
            }),
          enginePath,
        );
        const context = yield* buildProxy(runtimeDir, { engine, runtimeMode: "full-access" });
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        const resources = Context.get(context, DockerResources.DockerResources);
        yield* inventory.acquire;
        yield* inventory.ready;
        const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");

        const post = (binds: ReadonlyArray<string>) =>
          Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                const create = JSON.stringify({ Image: "app:dev", HostConfig: { Binds: binds } });
                const client = NodeNet.connect(binding!.socketPath);
                let received = "";
                client.on("data", (chunk: Buffer) => {
                  received += chunk.toString("latin1");
                  const end = received.indexOf("\r\n\r\n");
                  const length = Number(/content-length: (\d+)/i.exec(received)?.[1] ?? -1);
                  if (end < 0 || length < 0 || received.length < end + 4 + length) return;
                  client.destroy();
                  resolve(received);
                });
                client.write(
                  `POST /v1.47/containers/create?name=app HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nContent-Length: ${create.length}\r\n\r\n${create}`,
                );
              }),
          );
        const rows = Effect.map(resources.rows("engine-1"), (found) =>
          [...found.keys()].filter((key) => key.startsWith("volume:")).sort(),
        );

        const answer = yield* post(["kept:/kept", "swapped:/swapped", "recreated:/recreated"]);
        expect(answer).toMatch(/^HTTP\/1\.1 404 /);
        expect(engineSaw).toEqual(["POST /v1.47/containers/create?name=app"]);
        expect(sent.some((line) => line.includes("prune"))).toBe(false);
        // Only the names it set out to make are candidates, each inspected just before its own
        // unforced delete; no list, so a volume given its labels under another name is never one.
        expect(sent.some((line) => line.startsWith("GET /volumes?"))).toBe(false);
        expect(sent.lastIndexOf("DELETE /volumes/kept")).toBeGreaterThan(
          sent.lastIndexOf("GET /volumes/kept"),
        );
        // Replaced while the create ran: the volume and the record of it are someone else's now.
        expect(sent).not.toContain("DELETE /volumes/swapped");
        // Same labels, but made after the one Docker answered for: not the request's, so it stays.
        expect(sent).not.toContain("DELETE /volumes/recreated");
        expect([...volumes.keys()]).toEqual(["swapped", "recreated"]);
        expect(yield* rows).toEqual(["volume:recreated", "volume:swapped"]);

        // A volume Docker won't make refuses the create with Docker's error, and the ones made
        // before it go, the failed one too if Docker made it after all: passed on, the create
        // would have Docker make it itself and no one would own it. One Docker keeps (in use)
        // doesn't stop the rest.
        const refused = yield* post(["busy:/busy", "first:/first", "broken:/broken"]);
        expect(refused).toMatch(/^HTTP\/1\.1 500 /);
        expect(refused).toContain("driver failed");
        expect(engineSaw).toHaveLength(1);
        expect(sent).toContain("DELETE /volumes/busy");
        expect(sent).toContain("DELETE /volumes/first");
        expect(sent).toContain("DELETE /volumes/broken");
        expect(sent).not.toContain("DELETE /volumes/swapped");
        expect([...volumes.keys()]).toEqual(["swapped", "recreated", "busy"]);
        expect(yield* rows).toEqual(["volume:busy", "volume:recreated", "volume:swapped"]);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "a cleanup leaves a container that started since its preview, and a failed inspect keeps the row",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const states: Record<string, { readonly status: number; readonly running?: boolean }> = {
          started: { status: 200, running: true },
          exited: { status: 200, running: false },
          flaky: { status: 500 },
        };
        const sent: Array<string> = [];
        const engine = fakeEngine((_operation, method, path) =>
          Effect.sync(() => {
            sent.push(`${method} ${path}`);
            const inspect = /^\/containers\/([^/?]+)\/json$/.exec(path);
            if (method === "GET" && inspect !== null) {
              const state = states[inspect[1]!] ?? { status: 404 };
              return {
                status: state.status,
                body:
                  state.status === 200
                    ? { Id: inspect[1], Name: `/${inspect[1]}`, State: { Running: state.running } }
                    : { message: "engine trouble" },
              };
            }
            return { status: method === "GET" ? 404 : 204, body: null };
          }),
        );
        const context = yield* buildProxy(runtimeDir, { engine });
        const proxy = Context.get(context, DockerProxy);
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        const resources = Context.get(context, DockerResources.DockerResources);
        // Listed first, so the inventory's reconcile doesn't drop the rows written below.
        yield* inventory.acquire;
        yield* inventory.ready;

        const row = (dockerId: string): DockerResources.DockerResourceRow => ({
          engineId: "engine-1",
          kind: "container",
          dockerId,
          createdAtMs: 0,
          owner: { kind: "thread", threadId: knownThread, projectId },
          origin: "agent",
          adopted: false,
          shared: false,
          keep: null,
          stoppedBy: null,
          removeAfterMs: 1,
          tags: [],
          startChecked: false,
          bindRoots: [],
          intermediates: [],
          updatedAtMs: 0,
        });
        for (const id of Object.keys(states)) yield* resources.record(row(id));

        expect(yield* proxy.removePlanned(row("started"))).toEqual({
          kind: "kept",
          reason: "in use",
        });
        expect(yield* proxy.removePlanned(row("exited"))).toEqual({ kind: "removed" });
        // Only a 404 means the container is gone; maintenance retries the rest later.
        expect(yield* proxy.removeRecorded(row("flaky"), 2)).toEqual({ kind: "unavailable" });
        expect(sent).toEqual([
          "GET /containers/started/json",
          "GET /containers/exited/json",
          "DELETE /containers/exited?v=false&force=false",
          "GET /containers/flaky/json",
        ]);
        // Deletion rules still stop before removing.
        states.flaky = { status: 200, running: true };
        expect(yield* proxy.removeRecorded(row("flaky"), 2)).toEqual({ kind: "removed" });
        expect(sent.slice(4)).toEqual([
          "GET /containers/flaky/json",
          "POST /containers/flaky/stop",
          "DELETE /containers/flaky?v=false&force=false",
        ]);
      }).pipe(Effect.scoped),
  );
  /** One of yours: a container no row records, which answers inspect and stop. */
  const yours = (sent: Array<string>) =>
    fakeEngine((_operation, method, path) =>
      Effect.sync(() => {
        sent.push(`${method} ${path}`);
        if (method === "GET" && path === "/containers/web/json") {
          return { status: 200, body: { Id: yoursId, Name: "/web", Config: { Env: [] } } };
        }
        return { status: method === "POST" ? 204 : 404, body: null };
      }),
    );
  const yoursId = "c0ffee".padEnd(64, "0");
  const agent = { kind: "agent", threadId: knownThread, projectId, projectScope: false } as const;
  const accessTo = (resources: DockerResources.DockerResources["Service"], id: string) =>
    resources
      .access("engine-1")
      .pipe(Effect.map((access) => [...(access.get(`container:${id}`)?.keys() ?? [])]));

  it.effect(
    "a Full access thread acts on one of yours with no question, recording the access",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const sent: Array<string> = [];
        const asked: Array<string> = [];
        const context = yield* buildProxy(runtimeDir, {
          engine: yours(sent),
          runtimeMode: "full-access",
          asked,
        });
        const proxy = Context.get(context, DockerProxy);

        expect(yield* proxy.containerAction("stop", "web", agent)).toBe("Stopped web.");
        expect(asked).toEqual([]);
        expect(sent).toEqual(["GET /containers/web/json", `POST /containers/${yoursId}/stop`]);
        // As Allow for this thread would have, so ownership and access show it.
        expect(
          yield* accessTo(Context.get(context, DockerResources.DockerResources), yoursId),
        ).toEqual([knownThread]);
      }).pipe(Effect.scoped),
  );

  /** One of yours the thread was given, with the inventory listed first so it keeps it. */
  const grantedYours = Effect.fnUntraced(function* () {
    const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
      prefix: "noli-docker-proxy-",
    });
    const context = yield* buildProxy(runtimeDir, { engine: yours([]) });
    const inventory = Context.get(context, DockerInventory.DockerInventory);
    const resources = Context.get(context, DockerResources.DockerResources);
    const sql = Context.get(context, SqlClient.SqlClient);
    yield* inventory.acquire;
    yield* inventory.ready;
    const grant: DockerResources.DockerAccessRow = {
      engineId: "engine-1",
      threadId: knownThread,
      kind: "container",
      dockerId: yoursId,
      createdAtMs: 0,
      grantedAtMs: 0,
      startChecked: false,
      bindRoots: [],
      replacementOf: null,
    };
    yield* resources.grantAccess([grant]);
    const saved = sql<{ readonly thread_id: string; readonly start_checked: number }>`
      SELECT thread_id, start_checked FROM docker_access
    `.pipe(Effect.orDie);
    return { proxy: Context.get(context, DockerProxy), resources, sql, grant, saved };
  });

  it.effect("a Revoke the database missed is recorded when it is tried again", () =>
    Effect.gen(function* () {
      const { proxy, resources, sql, saved } = yield* grantedYours();
      const revoke = proxy.revokeAccess({ threadId: knownThread });

      yield* sql`ALTER TABLE docker_access RENAME TO docker_access_away`;
      expect((yield* Effect.exit(revoke))._tag).toBe("Failure");
      yield* sql`ALTER TABLE docker_access_away RENAME TO docker_access`;
      expect(yield* accessTo(resources, yoursId)).toEqual([]);
      expect(yield* saved).toEqual([{ thread_id: knownThread, start_checked: 0 }]);

      expect(yield* revoke).toEqual({ stops: [] });
      expect(yield* saved).toEqual([]);
    }).pipe(Effect.scoped),
  );

  it.effect(
    "Revoke ends access even when Docker can't answer for a user, and tells the thread what it couldn't check or stop",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const networkId = "beef".padEnd(64, "0");
        const owned = ["broken", "stuck", "gone", "user"];
        const sent: Array<string> = [];
        const engine = fakeEngine(
          (_operation, method, path) =>
            Effect.suspend(() => {
              sent.push(`${method} ${path}`);
              if (path === "/containers/stuck/json") {
                return Effect.fail(new DockerEngineUnavailable({ endpoint: null }));
              }
              return Effect.succeed(
                path === "/containers/user/json"
                  ? {
                      status: 200,
                      body: {
                        Id: "user",
                        NetworkSettings: { Networks: { shared: { NetworkID: networkId } } },
                        Config: { StopTimeout: 60 },
                      },
                    }
                  : { status: path === "/containers/gone/json" ? 404 : 500, body: null },
              );
            }),
          undefined,
          owned.map((id) => ({ Id: id, Names: [`/${id}`], State: "running", Labels: {} })),
        );
        const notices = yield* Queue.unbounded<string>();
        const context = yield* buildProxy(runtimeDir, {
          engine,
          notice: (_threadId, message) => Queue.offer(notices, message),
        });
        const proxy = Context.get(context, DockerProxy);
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        const resources = Context.get(context, DockerResources.DockerResources);
        for (const id of owned) {
          yield* resources.record({
            engineId: "engine-1",
            kind: "container",
            dockerId: id,
            createdAtMs: 0,
            owner: { kind: "thread", threadId: knownThread, projectId },
            origin: "agent",
            adopted: false,
            shared: false,
            keep: null,
            stoppedBy: null,
            removeAfterMs: null,
            tags: [],
            startChecked: false,
            bindRoots: [],
            intermediates: [],
            updatedAtMs: 0,
          });
        }
        yield* inventory.acquire;
        yield* inventory.ready;
        yield* resources.grantAccess([
          {
            engineId: "engine-1",
            threadId: knownThread,
            kind: "network",
            dockerId: networkId,
            createdAtMs: 0,
            grantedAtMs: 0,
            startChecked: false,
            bindRoots: [],
            replacementOf: null,
          },
        ]);

        expect(yield* proxy.revokeAccess({ threadId: knownThread })).toEqual({
          stops: [{ id: "user", name: "user" }],
        });
        expect([
          ...((yield* resources.access("engine-1")).get(`network:${networkId}`)?.keys() ?? []),
        ]).toEqual([]);
        expect(yield* Queue.takeN(notices, 3)).toEqual([
          "Couldn't check container broken; it may still use what you revoked.",
          "Couldn't check container stuck; it may still use what you revoked.",
          "Couldn't stop container user; it still uses what you revoked.",
        ]);
        // Its own 60 s stop timeout is capped, so the stop answers within the engine's timeout.
        expect(sent).toContain("POST /containers/user/stop?t=20");
      }).pipe(Effect.scoped),
  );

  it.effect("a start-check update read before a Revoke or a new grant changes neither", () =>
    Effect.gen(function* () {
      const { proxy, resources, grant, saved } = yield* grantedYours();

      yield* proxy.revokeAccess({ threadId: knownThread });
      yield* resources.updateAccess(grant, { startChecked: true });
      expect(yield* accessTo(resources, yoursId)).toEqual([]);
      expect(yield* saved).toEqual([]);

      yield* resources.grantAccess([{ ...grant, grantedAtMs: 1 }]);
      yield* resources.updateAccess(grant, { startChecked: true });
      expect(yield* saved).toEqual([{ thread_id: knownThread, start_checked: 0 }]);
    }).pipe(Effect.scoped),
  );

  it.effect("a start-checked grant the database missed still keeps the start watcher", () =>
    Effect.gen(function* () {
      const { resources, sql, grant } = yield* grantedYours();

      yield* sql`ALTER TABLE docker_access RENAME TO docker_access_away`;
      const update = resources.updateAccess(grant, { startChecked: true });
      expect((yield* Effect.exit(update))._tag).toBe("Failure");
      // Answered from the pending grant: the database can't be read here at all.
      expect(yield* resources.anyStartChecked).toBe(true);
      yield* sql`ALTER TABLE docker_access_away RENAME TO docker_access`;
    }).pipe(Effect.scoped),
  );

  /** The services with no engine listed, so no engine's access is loaded yet. */
  const unlisted = Effect.fnUntraced(function* () {
    const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
      prefix: "noli-docker-proxy-",
    });
    const context = yield* buildProxy(runtimeDir);
    return {
      resources: Context.get(context, DockerResources.DockerResources),
      sql: Context.get(context, SqlClient.SqlClient),
    };
  });

  it.effect("an access read that fails is an error, never an empty list kept for later", () =>
    Effect.gen(function* () {
      const { resources, sql } = yield* unlisted();
      yield* sql`
        INSERT INTO docker_access (
          engine_id, thread_id, kind, docker_id, created_at, granted_at
        ) VALUES ('engine-1', ${knownThread}, 'container', ${yoursId}, 0, 0)
      `;

      yield* sql`ALTER TABLE docker_access RENAME TO docker_access_away`;
      expect((yield* Effect.exit(resources.access("engine-1")))._tag).toBe("Failure");
      yield* sql`ALTER TABLE docker_access_away RENAME TO docker_access`;
      expect(yield* accessTo(resources, yoursId)).toEqual([knownThread]);
    }).pipe(Effect.scoped),
  );

  it.effect("every end of a bulk Revoke the database missed is recorded on retry", () =>
    Effect.gen(function* () {
      const { resources, sql } = yield* unlisted();
      // More than the 1024 pending changes the old cap kept.
      const grants = Array.from({ length: 1100 }, (_, index): DockerResources.DockerAccessRow => ({
        engineId: "engine-1",
        threadId: knownThread,
        kind: "container",
        dockerId: String(index).padStart(64, "0"),
        createdAtMs: 0,
        grantedAtMs: 0,
        startChecked: false,
        bindRoots: [],
        replacementOf: null,
      }));
      yield* resources.grantAccess(grants);

      yield* sql`ALTER TABLE docker_access RENAME TO docker_access_away`;
      const persist = yield* resources.endAccessNow(knownThread, grants);
      expect((yield* Effect.exit(persist))._tag).toBe("Failure");
      yield* sql`ALTER TABLE docker_access_away RENAME TO docker_access`;

      yield* resources.flushAccess;
      expect(
        yield* sql<{ readonly remaining: number }>`SELECT COUNT(*) AS remaining FROM docker_access`,
      ).toEqual([{ remaining: 0 }]);
    }).pipe(Effect.scoped),
  );

  it.effect("reading one of yours asks nothing and gives no access; acting on it still asks", () =>
    Effect.gen(function* () {
      const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
        prefix: "noli-docker-proxy-",
      });
      const sent: Array<string> = [];
      const asked: Array<string> = [];
      const context = yield* buildProxy(runtimeDir, { engine: yours(sent), asked });
      const proxy = Context.get(context, DockerProxy);
      const resources = Context.get(context, DockerResources.DockerResources);

      expect(yield* proxy.inspect({ kind: "container", id: "web" }, agent)).toEqual({
        inspect: { Id: yoursId, Name: "/web", Config: { Env: [] } },
        truncated: false,
      });
      expect(asked).toEqual([]);
      expect(yield* accessTo(resources, yoursId)).toEqual([]);

      const stopped = yield* Effect.exit(proxy.containerAction("stop", "web", agent));
      expect(stopped._tag).toBe("Failure");
      expect(asked).toEqual(["Give this thread access to your container web?"]);
      expect(sent).not.toContain(`POST /containers/${yoursId}/stop`);
    }).pipe(Effect.scoped),
  );

  it.effect(
    "a rebuild whose original is revoked while its access question waits is refused, never made the thread's",
    () =>
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const enginePath = `${runtimeDir}/engine.sock`;
        const engineSaw: Array<string> = [];
        const server = NodeNet.createServer((socket) => {
          let buffered = "";
          socket.on("data", (chunk: Buffer) => {
            buffered += chunk.toString("latin1");
            const end = buffered.indexOf("\r\n\r\n");
            if (end < 0) return;
            const length = Number(/content-length: (\d+)/i.exec(buffered.slice(0, end))?.[1] ?? 0);
            if (buffered.length < end + 4 + length) return;
            const line = buffered.slice(0, buffered.indexOf(" HTTP/1.1"));
            engineSaw.push(line);
            buffered = buffered.slice(end + 4 + length);
            if (line.startsWith("DELETE ")) {
              socket.write("HTTP/1.1 204 No Content\r\n\r\n");
              return;
            }
            const body = `{"Id":"${"5ca1ab1e".padEnd(64, "0")}","Warnings":[]}`;
            socket.write(
              `HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`,
            );
          });
        });
        yield* Effect.acquireRelease(
          Effect.promise(() => new Promise<void>((resolve) => server.listen(enginePath, resolve))),
          () => Effect.sync(() => server.close()),
        );
        const engine = fakeEngine(
          (_operation, method, path) =>
            Effect.sync(() => {
              if (method === "GET" && path === "/containers/web/json") {
                return { status: 200, body: { Id: yoursId, Name: "/web", Config: { Env: [] } } };
              }
              if (method === "GET" && path === "/volumes/data") {
                return {
                  status: 200,
                  body: { Name: "data", CreatedAt: "2026-12-20T00:00:00Z", Labels: {} },
                };
              }
              return { status: 404, body: { message: "not found" } };
            }),
          enginePath,
        );
        const accessAsked = yield* Deferred.make<void>();
        const answered = yield* Deferred.make<void>();
        const context = yield* buildProxy(runtimeDir, {
          engine,
          ask: (input) =>
            Effect.gen(function* () {
              if (input.allowance.kind === "access") {
                yield* Deferred.succeed(accessAsked, undefined);
                yield* Deferred.await(answered);
                yield* input.allowance.grant;
                return { kind: "allowed", answer: "allowThread" } as const;
              }
              return { kind: "allowed", answer: "allowOnce" } as const;
            }),
        });
        const proxy = Context.get(context, DockerProxy);
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        const resources = Context.get(context, DockerResources.DockerResources);
        // Listed first, so the inventory's reconcile doesn't drop the access granted below.
        yield* inventory.acquire;
        yield* inventory.ready;
        yield* resources.grantAccess([
          {
            engineId: "engine-1",
            threadId: knownThread,
            kind: "container",
            dockerId: yoursId,
            createdAtMs: 0,
            grantedAtMs: 0,
            startChecked: false,
            bindRoots: [],
            replacementOf: null,
          },
        ]);
        const binding = yield* proxy.hold(knownThread, "session:a");
        const call = (method: string, target: string, body = "") =>
          Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                const client = NodeNet.connect(binding!.socketPath);
                let received = "";
                client.on("data", (chunk: Buffer) => {
                  received += chunk.toString("latin1");
                  const end = received.indexOf("\r\n\r\n");
                  if (end < 0) return;
                  const length = Number(/content-length: (\d+)/i.exec(received)?.[1] ?? 0);
                  if (received.length < end + 4 + length) return;
                  client.destroy();
                  resolve(received);
                });
                client.write(
                  `${method} ${target} HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`,
                );
              }),
          );

        // Removing it opens the rebuild's slot; the create of its name asks for the volume it adds.
        expect(yield* call("DELETE", "/v1.47/containers/web")).toMatch(/^HTTP\/1\.1 204 /);
        const creating = yield* Effect.forkChild(
          call(
            "POST",
            "/v1.47/containers/create?name=web",
            JSON.stringify({ Image: "app:dev", HostConfig: { Binds: ["data:/data"] } }),
          ),
        );
        yield* Deferred.await(accessAsked);
        yield* proxy.revokeAccess({
          threadId: knownThread,
          resources: [{ kind: "container", id: yoursId }],
        });
        yield* Deferred.succeed(answered, undefined);

        expect(yield* Fiber.join(creating)).toContain("changed while it was checked");
        expect(engineSaw).toEqual([`DELETE /v1.47/containers/${yoursId}?v=false`]);
        const owned = yield* resources.rows("engine-1");
        expect([...owned.keys()].filter((key) => key.startsWith("container:"))).toEqual([]);
        expect(yield* accessTo(resources, yoursId)).toEqual([]);
      }).pipe(Effect.scoped),
  );

  it.effect("a link the user can't follow counts as where it points, not where it sits", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const base = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "noli-docker-links-" }),
      );
      const [project, closed, outside] = [`${base}/project`, `${base}/closed`, `${base}/outside`];
      yield* fs.makeDirectory(project);
      yield* fs.makeDirectory(`${closed}/secret`, { recursive: true });
      yield* fs.makeDirectory(outside);
      yield* fs.symlink("../closed/secret", `${project}/link`);
      yield* fs.symlink("link", `${project}/hop`);
      yield* fs.symlink("loop", `${project}/loop`);
      yield* fs.symlink(outside, `${project}/escape`);
      yield* fs.symlink(`/host_mnt${project}`, `${project}/via-host`);
      yield* fs.symlink(`/socket_mnt${project}`, `${project}/via-sock`);
      // Interior `..` after a named segment in a symlink target must fail closed rather than collapsing lexically.
      yield* fs.symlink(`/host_mnt${project}/escape/../secret`, `${project}/parent-escape`);
      yield* fs.symlink(`/socket_mnt${project}/escape/../secret`, `${project}/sock-parent-escape`);
      // Self-expanding symlink target to exercise path-growth fail-closed capping.
      yield* fs.symlink(`/host_mnt${project}/grow/${"a".repeat(200)}`, `${project}/grow`);
      // Nonexistent terminal target so the 41-hop chain exercises LINKS_MAX even when running as root.
      yield* fs.symlink("../missing/secret", `${project}/c0`);
      for (let i = 1; i <= 41; i++) {
        yield* fs.symlink(`c${i - 1}`, `${project}/c${i}`);
      }
      yield* Effect.acquireRelease(fs.chmod(closed, 0o000), () =>
        fs.chmod(closed, 0o700).pipe(Effect.orDie),
      );
      const leads = (path: string) => Effect.promise(() => resolveNearest(path));

      expect(yield* leads(`${project}/link`)).toBe(`${closed}/secret`);
      expect(yield* leads(`${project}/hop/new`)).toBe(`${closed}/secret/new`);
      // A folder that doesn't exist yet is still inside the project.
      expect(yield* leads(`${project}/new/data`)).toBe(`${project}/new/data`);
      // Unresolvable symlink loops and over-budget chains fail closed to `/`.
      expect(yield* leads(`${project}/loop`)).toBe("/");
      expect(yield* leads(`${project}/c41`)).toBe("/");
      // On macOS, Docker Desktop's `/host_mnt` and `/socket_mnt` strip once before symlink resolution.
      const darwinLeads = (path: string) => Effect.promise(() => resolveNearest(path, true));
      expect(yield* darwinLeads(`/host_mnt${project}/link`)).toBe(`${closed}/secret`);
      expect(yield* darwinLeads(`/host_mnt${project}/new/data`)).toBe(`${project}/new/data`);
      expect(yield* darwinLeads("/host_mnt")).toBe("/");
      expect(yield* darwinLeads(`/socket_mnt${project}/link`)).toBe(`${closed}/secret`);
      expect(yield* darwinLeads(`/socket_mnt${project}/new/data`)).toBe(`${project}/new/data`);
      expect(yield* darwinLeads("/socket_mnt")).toBe("/");
      expect(yield* darwinLeads(`/socket_mnt/host_mnt${project}/new/data`)).toBe(
        `/host_mnt${project}/new/data`,
      );
      expect(yield* darwinLeads(`/host_mnt/socket_mnt${project}/new/data`)).toBe(
        `/socket_mnt${project}/new/data`,
      );
      expect(yield* darwinLeads(`/socket_mnt/socket_mnt${project}/new/data`)).toBe(
        `/socket_mnt${project}/new/data`,
      );
      // Symlinked VM prefix followed by a tail symlink must still resolve the tail.
      expect(yield* darwinLeads(`${project}/via-host/escape`)).toBe(outside);
      expect(yield* darwinLeads(`${project}/via-sock/escape`)).toBe(outside);
      expect(yield* darwinLeads(`${project}/via-host/link`)).toBe(`${closed}/secret`);
      expect(yield* darwinLeads(`${project}/via-sock/link`)).toBe(`${closed}/secret`);
      expect(yield* darwinLeads(`${project}/parent-escape`)).toBe("/");
      expect(yield* darwinLeads(`${project}/sock-parent-escape`)).toBe("/");
      expect(yield* darwinLeads(`${project}/parent-escape${project}/ok`)).toBe("/");
      expect(yield* darwinLeads(`${project}/grow`)).toBe("/");
      expect(yield* darwinLeads(`${project}/via-host/${"a/".repeat(2050)}escape`)).toBe("/");
      expect(yield* leads(`/host_mnt${project}/new/data`)).toBe(`/host_mnt${project}/new/data`);
      expect(yield* leads(`/socket_mnt${project}/new/data`)).toBe(`/socket_mnt${project}/new/data`);
    }).pipe(Effect.scoped),
  );

  it.effect(
    "on macOS, create, start rechecks, and adopt breaks handle /host_mnt and /socket_mnt while blocking escapes and socket swaps",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        // Short `/tmp` base so the symlinked `TMPDIR` keeps Unix socket paths under macOS's 103-byte cap.
        const shortBase = yield* fs.makeTempDirectoryScoped({ directory: "/tmp", prefix: "nd-" });
        const realShortBase = yield* fs.realPath(shortBase);
        const realTmpDir = `${realShortBase}/r`;
        const linkTmpDir = `${shortBase}/t`;
        const worktree = `${realShortBase}/wt`;
        const outside = `${realShortBase}/out`;
        const runtimeDir = `${realShortBase}/rt`;
        const homeDir = `${realShortBase}/home`;
        const enginePath = `${realShortBase}/eng.sock`;
        yield* fs.makeDirectory(realTmpDir, { recursive: true });
        yield* fs.symlink(realTmpDir, linkTmpDir);
        yield* fs.makeDirectory(`${worktree}/src`, { recursive: true });
        yield* fs.makeDirectory(outside, { recursive: true });
        yield* fs.makeDirectory(runtimeDir, { recursive: true });
        // A self-looping engine-socket candidate verifies `engineSocketSet` drops `/` rather than blocking all binds.
        yield* fs.makeDirectory(`${homeDir}/.colima`, { recursive: true });
        yield* fs.symlink("docker.sock", `${homeDir}/.colima/docker.sock`);
        yield* fs.symlink(outside, `${worktree}/escape`);
        yield* fs.symlink(`/host_mnt${worktree}`, `${worktree}/via-host`);
        yield* fs.symlink(`/socket_mnt${worktree}`, `${worktree}/via-sock`);
        yield* fs.symlink(`/host_mnt${worktree}/escape/../secret`, `${worktree}/parent-escape`);

        const engineCreates: Array<string> = [];
        const engineServer = NodeNet.createServer((socket) => {
          let buffered = "";
          socket.on("data", (chunk: Buffer) => {
            buffered += chunk.toString("latin1");
            const end = buffered.indexOf("\r\n\r\n");
            if (end < 0) return;
            const length = Number(/content-length: (\d+)/i.exec(buffered.slice(0, end))?.[1] ?? 0);
            if (buffered.length < end + 4 + length) return;
            engineCreates.push(buffered.slice(end + 4, end + 4 + length));
            buffered = buffered.slice(end + 4 + length);
            const body = '{"message":"policy-passed"}';
            socket.write(
              `HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`,
            );
          });
        });
        yield* Effect.acquireRelease(
          Effect.promise(
            () => new Promise<void>((resolve) => engineServer.listen(enginePath, resolve)),
          ),
          () => Effect.sync(() => engineServer.close()),
        );

        const id = (tag: string) => tag.padEnd(64, "0");
        const adoptSocketId = id("a101");
        const adoptOwnSockId = id("a102");
        const hostConfigsById = new Map<string, Record<string, unknown>>();
        const sent: Array<string> = [];
        const engine = fakeEngine(
          (_operation, method, path) =>
            Effect.sync(() => {
              sent.push(`${method} ${path}`);
              const inspect = /^\/containers\/([^/?]+)\/json$/.exec(path);
              if (method === "GET" && inspect !== null) {
                const targetId = inspect[1]!;
                const hostConfig = hostConfigsById.get(targetId);
                if (hostConfig !== undefined) {
                  return {
                    status: 200,
                    body: {
                      Id: targetId,
                      Name: `/${targetId.slice(0, 4)}`,
                      HostConfig: hostConfig,
                    },
                  };
                }
              }
              return { status: method === "POST" ? 204 : 404, body: null };
            }),
          enginePath,
          [
            { Id: adoptSocketId, Names: ["/adopt-sock"], State: "exited", Labels: {} },
            { Id: adoptOwnSockId, Names: ["/adopt-own"], State: "exited", Labels: {} },
          ],
        );
        const context = yield* buildProxy(runtimeDir, {
          engine,
          worktreePath: worktree,
          tmpDir: linkTmpDir,
          runtimeMode: "approval-required",
        }).pipe(Effect.provideService(HostProcess.HomeDirectory, homeDir));
        const proxy = Context.get(context, DockerProxy);
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        const resources = Context.get(context, DockerResources.DockerResources);
        const settings = Context.get(context, ServerSettings.ServerSettingsService);
        // Listed first, so inventory reconciliation doesn't drop the synthetic rows below.
        yield* inventory.acquire;
        yield* inventory.ready;

        const ownSocket = proxy.socketPath(knownThread);
        const realOwnSocket = yield* Effect.promise(() => resolveNearest(ownSocket));
        expect(ownSocket).not.toBe(realOwnSocket);

        // 1. Proxy HTTP POST /containers/create: assert policy acceptance & forwarding separately from Docker runtime.
        const binding = yield* proxy.hold(knownThread, "session:a");
        const postCreate = (hostConfig: Record<string, unknown>) =>
          Effect.promise(
            () =>
              new Promise<string>((resolve, reject) => {
                const payload = JSON.stringify({ Image: "alpine", HostConfig: hostConfig });
                const client = NodeNet.connect(binding!.socketPath);
                let received = "";
                let settled = false;
                client.on("data", (chunk: Buffer) => {
                  received += chunk.toString("latin1");
                  const end = received.indexOf("\r\n\r\n");
                  const length = Number(/content-length: (\d+)/i.exec(received)?.[1] ?? -1);
                  if (end < 0 || length < 0 || received.length < end + 4 + length) return;
                  settled = true;
                  client.destroy();
                  resolve(received);
                });
                client.once("error", (error) => {
                  if (!settled) reject(error);
                });
                client.once("close", () => {
                  if (!settled) reject(new Error(`proxy closed before full response: ${received}`));
                });
                client.write(
                  `POST /v1.47/containers/create HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nContent-Length: ${payload.length}\r\n\r\n${payload}`,
                );
              }),
          );
        expect(
          yield* postCreate({ Binds: [`/socket_mnt${ownSocket}:/var/run/docker.sock`] }),
        ).toContain("policy-passed");
        expect(
          yield* postCreate({
            Mounts: [
              {
                Type: "bind",
                Source: `/socket_mnt${realOwnSocket}`,
                Target: "/var/run/docker.sock",
              },
            ],
          }),
        ).toContain("policy-passed");
        expect(engineCreates).toHaveLength(2);
        for (const hostConfig of [
          { Binds: [`${worktree}/via-sock/escape:/x`] },
          { Binds: [`/socket_mnt/host_mnt${worktree}/src:/x`] },
        ]) {
          expect(yield* postCreate(hostConfig)).toMatch(/^HTTP\/1\.1 403 /);
        }
        // Engine sockets stay hard-refused even with bindMounts=allow.
        yield* settings.updateDockerPolicy((policy) => ({
          ...policy,
          rules: { ...policy.rules, bindMounts: "allow" },
        }));
        for (const [hostConfig, expectedText] of [
          [
            { Binds: [`/socket_mnt${homeDir}/.docker/run/docker.sock:/d.sock`] },
            `mount the Docker engine's socket /socket_mnt${homeDir}/.docker/run/docker.sock`,
          ],
          [
            { Binds: ["/host_mnt/socket_mnt/var/run/docker.sock:/d.sock"] },
            "mount the Docker engine's socket /host_mnt/socket_mnt/var/run/docker.sock",
          ],
          [
            {
              Mounts: [
                { Type: "bind", Source: "/socket_mnt/var/run/docker.sock", Target: "/d.sock" },
              ],
            },
            "mount the Docker engine's socket /socket_mnt/var/run/docker.sock",
          ],
        ] as const) {
          const response = yield* postCreate(hostConfig);
          expect(response).toMatch(/^HTTP\/1\.1 403 /);
          expect(response).toContain(expectedText);
        }
        expect(engineCreates).toHaveLength(2);
        yield* proxy.unbind(knownThread);
        // Restore default bindMounts=ask before adopt/start checks.
        yield* settings.updateDockerPolicy((policy) => ({
          ...policy,
          rules: { ...policy.rules, bindMounts: "ask" },
        }));

        // 2. Adopt break reporting (`describeBreaks`) on `/socket_mnt` sources.
        hostConfigsById.set(adoptSocketId, {
          Binds: [`/socket_mnt${homeDir}/.docker/run/docker.sock:/d.sock`],
        });
        hostConfigsById.set(adoptOwnSockId, {
          Binds: [`/socket_mnt${ownSocket}:/var/run/docker.sock`],
        });
        expect(
          yield* proxy.previewAdopt({
            target: { type: "resource", kind: "container", id: adoptSocketId },
            to: { kind: "thread", threadId: knownThread },
          }),
        ).toEqual({
          items: [
            {
              kind: "container",
              id: adoptSocketId,
              name: "adopt-sock",
              breaks: [
                `mount the Docker engine's socket /socket_mnt${homeDir}/.docker/run/docker.sock`,
              ],
            },
          ],
        });
        expect(
          yield* proxy.previewAdopt({
            target: { type: "resource", kind: "container", id: adoptOwnSockId },
            to: { kind: "thread", threadId: knownThread },
          }),
        ).toEqual({
          items: [{ kind: "container", id: adoptOwnSockId, name: "adopt-own", breaks: [] }],
        });

        // 3. Start rechecks (`containerAction("start")`) across allowed, escaped, engine, nested, and granted-root cases.
        const startCases: ReadonlyArray<{
          readonly tag: string;
          readonly hostConfig: Record<string, unknown>;
          readonly bindRoots: ReadonlyArray<string>;
          readonly allowed: boolean;
        }> = [
          {
            tag: "1111",
            hostConfig: { Binds: [`/host_mnt${worktree}/src:/src:ro`] },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1112",
            hostConfig: {
              Mounts: [{ Type: "bind", Source: `/host_mnt${worktree}/src`, Target: "/src" }],
            },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1113",
            hostConfig: { Binds: [`/socket_mnt${worktree}/app.sock:/s`] },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1114",
            hostConfig: {
              Mounts: [{ Type: "bind", Source: `/socket_mnt${worktree}/app.sock`, Target: "/s" }],
            },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1115",
            hostConfig: { Binds: [`/socket_mnt${ownSocket}:/var/run/docker.sock`] },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1116",
            hostConfig: {
              Mounts: [
                { Type: "bind", Source: `/socket_mnt${ownSocket}`, Target: "/var/run/docker.sock" },
              ],
            },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "1117",
            hostConfig: { Binds: [`/socket_mnt${realOwnSocket}:/var/run/docker.sock`] },
            bindRoots: [],
            allowed: true,
          },
          {
            tag: "2221",
            hostConfig: { Binds: [`/host_mnt${worktree}/escape:/x`] },
            bindRoots: [],
            allowed: false,
          },
          {
            tag: "2222",
            hostConfig: { Binds: [`/socket_mnt${worktree}/escape:/x`] },
            bindRoots: [],
            allowed: false,
          },
          {
            tag: "2223",
            hostConfig: { Binds: [`${worktree}/via-host/escape:/x`] },
            bindRoots: [],
            allowed: false,
          },
          {
            tag: "2224",
            hostConfig: { Binds: [`${worktree}/via-sock/escape:/x`] },
            bindRoots: [],
            allowed: false,
          },
          {
            tag: "2225",
            hostConfig: { Binds: [`${worktree}/parent-escape:/x`] },
            bindRoots: [],
            allowed: false,
          },
          // Grant `/` so only prefix stripping + `matchEngineSocket` can refuse these engine sockets.
          {
            tag: "3331",
            hostConfig: { Binds: ["/host_mnt/var/run/docker.sock:/d.sock"] },
            bindRoots: ["/"],
            allowed: false,
          },
          {
            tag: "3332",
            hostConfig: { Binds: ["/socket_mnt/var/run/docker.sock:/d.sock"] },
            bindRoots: ["/"],
            allowed: false,
          },
          {
            tag: "3333",
            hostConfig: { Binds: [`/socket_mnt${homeDir}/.docker/run/docker.sock:/d.sock`] },
            bindRoots: ["/"],
            allowed: false,
          },
          {
            tag: "3334",
            hostConfig: { Binds: ["/host_mnt/socket_mnt/var/run/docker.sock:/d.sock"] },
            bindRoots: ["/"],
            allowed: false,
          },
          {
            tag: "4441",
            hostConfig: { Binds: [`/socket_mnt/host_mnt${worktree}/src:/x`] },
            bindRoots: [],
            allowed: false,
          },
          {
            tag: "4442",
            hostConfig: { Binds: [`/host_mnt/socket_mnt${worktree}/src:/x`] },
            bindRoots: [],
            allowed: false,
          },
          // Prefixed roots stay literal so stale `/socket_mnt` or `/host_mnt` grants never promote to host paths.
          {
            tag: "5551",
            hostConfig: { Binds: [`${outside}:/x`] },
            bindRoots: [`/socket_mnt${outside}`],
            allowed: false,
          },
          {
            tag: "5552",
            hostConfig: { Binds: [`/socket_mnt${outside}:/x`] },
            bindRoots: [`/socket_mnt${outside}`],
            allowed: false,
          },
          {
            tag: "5553",
            hostConfig: { Binds: [`${outside}:/x`] },
            bindRoots: [`/host_mnt${outside}`],
            allowed: false,
          },
        ];
        for (const item of startCases) {
          const dockerId = id(item.tag);
          hostConfigsById.set(dockerId, item.hostConfig);
          yield* resources.record({
            engineId: "engine-1",
            kind: "container",
            dockerId,
            createdAtMs: 0,
            owner: { kind: "thread", threadId: knownThread, projectId },
            origin: "agent",
            adopted: false,
            shared: false,
            keep: null,
            stoppedBy: null,
            removeAfterMs: null,
            tags: [],
            startChecked: false,
            bindRoots: [...item.bindRoots],
            intermediates: [],
            updatedAtMs: 0,
          });
        }
        for (const item of startCases) {
          const dockerId = id(item.tag);
          if (item.allowed) {
            expect(yield* proxy.containerAction("start", dockerId, agent)).toBe(
              `Started ${item.tag}.`,
            );
            expect(sent).toContain(`POST /containers/${dockerId}/start`);
          } else {
            const refused = yield* Effect.flip(proxy.containerAction("start", dockerId, agent));
            expect(refused.message).toContain("which now leads outside what it may mount");
            expect(sent).not.toContain(`POST /containers/${dockerId}/start`);
          }
        }

        // 4. Swapping `ownSocket` for a symlink outside the project must not grant access to `ownSocket` or its target.
        yield* fs.makeDirectory(ownSocket.slice(0, ownSocket.lastIndexOf("/")), {
          recursive: true,
        });
        yield* fs.symlink(outside, ownSocket);
        for (const [tag, source] of [
          ["6661", ownSocket],
          ["6662", `/socket_mnt${ownSocket}`],
          ["6663", outside],
        ] as const) {
          const dockerId = id(tag);
          hostConfigsById.set(dockerId, { Binds: [`${source}:/x`] });
          yield* resources.record({
            engineId: "engine-1",
            kind: "container",
            dockerId,
            createdAtMs: 0,
            owner: { kind: "thread", threadId: knownThread, projectId },
            origin: "agent",
            adopted: false,
            shared: false,
            keep: null,
            stoppedBy: null,
            removeAfterMs: null,
            tags: [],
            startChecked: false,
            bindRoots: [],
            intermediates: [],
            updatedAtMs: 0,
          });
          const refused = yield* Effect.flip(proxy.containerAction("start", dockerId, agent));
          expect(refused.message).toContain(source);
          expect(refused.message).toContain("which now leads outside what it may mount");
          expect(sent).not.toContain(`POST /containers/${dockerId}/start`);
        }
      }).pipe(Effect.provideService(HostProcess.Platform, "darwin"), Effect.scoped),
  );

  it.effect(
    "on Linux, blocks rootless runtime socket dirs across create and start while allowing unrelated XDG subdirs",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        // Keep the proxy socket path short to stay under macOS's 104-byte sun_path limit.
        const runtimeDir = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ directory: "/tmp", prefix: "ndp-" }),
        );
        const base = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ directory: "/tmp", prefix: "ndr-" }),
        );
        const worktree = `${base}/wt`;
        const enginePath = `${base}/e.sock`;
        yield* fs.makeDirectory(worktree, { recursive: true });
        yield* fs.makeDirectory(`${runtimeDir}/pulse`, { recursive: true });
        yield* fs.symlink(`${runtimeDir}/docker/containerd`, `${worktree}/escape-containerd`);

        const engineSaw: Array<string> = [];
        const server = NodeNet.createServer((socket) => {
          let buffered = "";
          socket.on("data", (chunk: Buffer) => {
            buffered += chunk.toString("latin1");
            const end = buffered.indexOf("\r\n\r\n");
            if (end < 0) return;
            const length = Number(/content-length: (\d+)/i.exec(buffered.slice(0, end))?.[1] ?? 0);
            if (buffered.length < end + 4 + length) return;
            engineSaw.push(buffered.slice(end + 4, end + 4 + length));
            buffered = buffered.slice(end + 4 + length);
            const body = '{"message":"forwarded"}';
            socket.write(
              `HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n${body}`,
            );
          });
        });
        yield* Effect.acquireRelease(
          Effect.promise(() => new Promise<void>((resolve) => server.listen(enginePath, resolve))),
          () => Effect.sync(() => server.close()),
        );

        const context = yield* buildProxy(runtimeDir, {
          engine: fakeEngine(undefined, enginePath),
          worktreePath: worktree,
          runtimeMode: "full-access",
        });
        yield* Context.get(context, ServerSettings.ServerSettingsService).updateDockerPolicy(
          (policy) => ({ ...policy, rules: { ...policy.rules, bindMounts: "allow" } }),
        );
        const inventory = Context.get(context, DockerInventory.DockerInventory);
        yield* inventory.acquire;
        yield* inventory.ready;
        const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");
        const createOverProxy = (binds: ReadonlyArray<string>) =>
          Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                const payload = JSON.stringify({ Image: "alpine", HostConfig: { Binds: binds } });
                const client = NodeNet.connect(binding!.socketPath);
                let received = "";
                client.on("data", (chunk: Buffer) => {
                  received += chunk.toString("latin1");
                  const end = received.indexOf("\r\n\r\n");
                  const length = Number(/content-length: (\d+)/i.exec(received)?.[1] ?? -1);
                  if (end < 0 || length < 0 || received.length < end + 4 + length) return;
                  client.destroy();
                  resolve(received);
                });
                client.write(
                  `POST /v1.47/containers/create HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(payload)}\r\n\r\n${payload}`,
                );
              }),
          );

        for (const [source, expectedText] of [
          [`${runtimeDir}/docker`, "which contains the Docker engine's socket"],
          [`${runtimeDir}/docker/containerd`, "which contains the Docker engine's socket"],
          [`${runtimeDir}/docker/containerd/containerd.sock`, "mount the Docker engine's socket"],
          [`${runtimeDir}/dockerd-rootless`, "which contains the Docker engine's socket"],
          [`${runtimeDir}/podman/other.sock`, "mount the Docker engine's socket"],
          [`${runtimeDir}/containerd/containerd.sock`, "mount the Docker engine's socket"],
          [`${worktree}/escape-containerd`, "which contains the Docker engine's socket"],
        ] as const) {
          const answer = yield* createOverProxy([`${source}:/x`]);
          expect(answer).toMatch(/^HTTP\/1\.1 403 /);
          expect(answer).toContain(expectedText);
        }
        expect(engineSaw).toEqual([]);

        // Unrelated XDG subdirs and the thread's own proxy socket pass through.
        for (const allowed of [`${runtimeDir}/pulse`, binding!.socketPath]) {
          expect(yield* createOverProxy([`${allowed}:/x`])).toContain("forwarded");
        }
        expect(engineSaw).toHaveLength(2);

        // Start recheck with `bindRoots: ["/"]` proves engineSocket refusal for symlinked XDG,
        // unset-XDG `/run/user/<uid>` fallback, symlinked endpoints, and relative endpoints.
        const recordRows = (
          resources: DockerResources.DockerResources["Service"],
          ids: ReadonlyArray<string>,
        ) =>
          Effect.forEach(ids, (dockerId) =>
            resources.record({
              engineId: "engine-1",
              kind: "container",
              dockerId,
              createdAtMs: 0,
              owner: { kind: "thread", threadId: knownThread, projectId },
              origin: "agent",
              adopted: false,
              shared: false,
              keep: null,
              stoppedBy: null,
              removeAfterMs: null,
              tags: [],
              startChecked: false,
              bindRoots: ["/"],
              intermediates: [],
              updatedAtMs: 0,
            }),
          );
        const startEngine = (
          socketPath: string,
          bindsById: Readonly<Record<string, ReadonlyArray<string>>>,
          sent: Array<string>,
        ) =>
          fakeEngine(
            (_operation, method, path) =>
              Effect.sync(() => {
                sent.push(`${method} ${path}`);
                const inspect = /^\/containers\/([^/?]+)\/json$/.exec(path);
                if (method === "GET" && inspect !== null) {
                  const id = inspect[1]!;
                  const binds = bindsById[id];
                  if (binds !== undefined) {
                    return {
                      status: 200,
                      body: { Id: id, Name: `/${id.slice(0, 4)}`, HostConfig: { Binds: binds } },
                    };
                  }
                }
                return { status: method === "POST" ? 204 : 404, body: null };
              }),
            socketPath,
          );

        const xdgLink = `${base}/xdg-link`;
        yield* fs.symlink(runtimeDir, xdgLink);
        const symlinkSent: Array<string> = [];
        const idXdgRefused = "a111".padEnd(64, "0");
        const idXdgAllowed = "a222".padEnd(64, "0");
        const symlinkCtx = yield* buildProxy(runtimeDir, {
          engine: startEngine(
            "/var/run/docker.sock",
            {
              [idXdgRefused]: [`${runtimeDir}/docker/containerd:/x`],
              [idXdgAllowed]: [`${runtimeDir}/pulse:/x`],
            },
            symlinkSent,
          ),
          environment: { XDG_RUNTIME_DIR: xdgLink },
          runtimeMode: "full-access",
        });
        yield* Context.get(symlinkCtx, DockerInventory.DockerInventory).acquire;
        yield* Context.get(symlinkCtx, DockerInventory.DockerInventory).ready;
        yield* recordRows(Context.get(symlinkCtx, DockerResources.DockerResources), [
          idXdgRefused,
          idXdgAllowed,
        ]);
        const symlinkProxy = Context.get(symlinkCtx, DockerProxy);
        expect(
          (yield* Effect.exit(symlinkProxy.containerAction("start", idXdgRefused, agent)))._tag,
        ).toBe("Failure");
        expect(yield* symlinkProxy.containerAction("start", idXdgAllowed, agent)).toBe(
          "Started a222.",
        );
        expect(symlinkSent).not.toContain(`POST /containers/${idXdgRefused}/start`);
        expect(symlinkSent).toContain(`POST /containers/${idXdgAllowed}/start`);

        const linkedEndpoint = `${base}/linked-endpoint.sock`;
        yield* fs.symlink("/run/user/9999/docker.sock", linkedEndpoint);
        const unsetSent: Array<string> = [];
        const idUidFallback = "b111".padEnd(64, "0");
        const idEndpointUid = "b222".padEnd(64, "0");
        const idUnsetAllowed = "b333".padEnd(64, "0");
        const unsetCtx = yield* buildProxy(runtimeDir, {
          engine: startEngine(
            linkedEndpoint,
            {
              [idUidFallback]: ["/run/user/42424/docker/containerd:/x"],
              [idEndpointUid]: ["/run/user/9999/docker/containerd:/x"],
              [idUnsetAllowed]: [`${runtimeDir}/pulse:/x`],
            },
            unsetSent,
          ),
          environment: {},
          runtimeMode: "full-access",
        });
        yield* Context.get(unsetCtx, DockerInventory.DockerInventory).acquire;
        yield* Context.get(unsetCtx, DockerInventory.DockerInventory).ready;
        yield* recordRows(Context.get(unsetCtx, DockerResources.DockerResources), [
          idUidFallback,
          idEndpointUid,
          idUnsetAllowed,
        ]);
        const unsetProxy = Context.get(unsetCtx, DockerProxy);
        expect(
          (yield* Effect.exit(unsetProxy.containerAction("start", idUidFallback, agent)))._tag,
        ).toBe("Failure");
        expect(
          (yield* Effect.exit(unsetProxy.containerAction("start", idEndpointUid, agent)))._tag,
        ).toBe("Failure");
        expect(yield* unsetProxy.containerAction("start", idUnsetAllowed, agent)).toBe(
          "Started b333.",
        );
        expect(unsetSent).not.toContain(`POST /containers/${idUidFallback}/start`);
        expect(unsetSent).not.toContain(`POST /containers/${idEndpointUid}/start`);
        expect(unsetSent).toContain(`POST /containers/${idUnsetAllowed}/start`);

        const relativeEndpoint = "noli-test-relative-docker.sock";
        const resolvedRelativeEndpoint = yield* Effect.promise(() =>
          resolveNearest(relativeEndpoint),
        );
        const relSent: Array<string> = [];
        const idRelEndpoint = "c111".padEnd(64, "0");
        const relCtx = yield* buildProxy(runtimeDir, {
          engine: startEngine(
            relativeEndpoint,
            { [idRelEndpoint]: [`${resolvedRelativeEndpoint}:/d.sock`] },
            relSent,
          ),
          environment: {},
          runtimeMode: "full-access",
        });
        yield* Context.get(relCtx, DockerInventory.DockerInventory).acquire;
        yield* Context.get(relCtx, DockerInventory.DockerInventory).ready;
        yield* recordRows(Context.get(relCtx, DockerResources.DockerResources), [idRelEndpoint]);
        expect(
          (yield* Effect.exit(
            Context.get(relCtx, DockerProxy).containerAction("start", idRelEndpoint, agent),
          ))._tag,
        ).toBe("Failure");
        expect(relSent).not.toContain(`POST /containers/${idRelEndpoint}/start`);
      }).pipe(
        Effect.provideService(HostProcess.Platform, "linux"),
        Effect.provideService(HostProcess.UserId, 42424),
        Effect.provideService(HostProcess.HomeDirectory, "/home/test-user"),
        Effect.scoped,
      ),
  );

  it.effect(
    "on macOS, probes explicit XDG_RUNTIME_DIR sockets without expanding Linux runtime dirs",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const xdgDir = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "noli-docker-mac-xdg-" }),
        );
        const idXdgRoot = "d111".padEnd(64, "0");
        const idXdgDockerSock = "d222".padEnd(64, "0");
        const idXdgPodmanDir = "d333".padEnd(64, "0");
        const idXdgPodmanOther = "d444".padEnd(64, "0");
        const idRunUserSock = "d555".padEnd(64, "0");
        const idRunUserRoot = "d666".padEnd(64, "0");
        const idRunUserContainerd = "d777".padEnd(64, "0");
        const bindsById: Readonly<Record<string, ReadonlyArray<string>>> = {
          [idXdgRoot]: [`${xdgDir}:/x`],
          [idXdgDockerSock]: [`${xdgDir}/docker.sock:/x`],
          [idXdgPodmanDir]: [`${xdgDir}/podman:/x`],
          [idXdgPodmanOther]: [`${xdgDir}/podman/other.sock:/x`],
          [idRunUserSock]: ["/run/user/1000/docker.sock:/x"],
          [idRunUserRoot]: ["/run/user/1000:/x"],
          [idRunUserContainerd]: ["/run/user/1000/docker/containerd:/x"],
        };
        const makeStartProxy = (socketPath: string, sent: Array<string>) =>
          Effect.gen(function* () {
            const engine = fakeEngine(
              (_operation, method, path) =>
                Effect.sync(() => {
                  sent.push(`${method} ${path}`);
                  const inspect = /^\/containers\/([^/?]+)\/json$/.exec(path);
                  if (method === "GET" && inspect !== null) {
                    const id = inspect[1]!;
                    const binds = bindsById[id];
                    if (binds !== undefined) {
                      return {
                        status: 200,
                        body: { Id: id, Name: `/${id.slice(0, 4)}`, HostConfig: { Binds: binds } },
                      };
                    }
                  }
                  return { status: method === "POST" ? 204 : 404, body: null };
                }),
              socketPath,
            );
            const context = yield* buildProxy(xdgDir, {
              engine,
              environment: { XDG_RUNTIME_DIR: xdgDir },
              runtimeMode: "full-access",
            });
            const inventory = Context.get(context, DockerInventory.DockerInventory);
            const resources = Context.get(context, DockerResources.DockerResources);
            yield* inventory.acquire;
            yield* inventory.ready;
            for (const dockerId of Object.keys(bindsById)) {
              yield* resources.record({
                engineId: "engine-1",
                kind: "container",
                dockerId,
                createdAtMs: 0,
                owner: { kind: "thread", threadId: knownThread, projectId },
                origin: "agent",
                adopted: false,
                shared: false,
                keep: null,
                stoppedBy: null,
                removeAfterMs: null,
                tags: [],
                startChecked: false,
                bindRoots: ["/"],
                intermediates: [],
                updatedAtMs: 0,
              });
            }
            return Context.get(context, DockerProxy);
          });

        const sent: Array<string> = [];
        const proxy = yield* makeStartProxy("/var/run/docker.sock", sent);
        // No socket files exist under XDG_RUNTIME_DIR yet, so mounting XDG_RUNTIME_DIR is not refused.
        expect(yield* proxy.containerAction("start", idXdgRoot, agent)).toBe("Started d111.");
        expect(yield* proxy.containerAction("start", idXdgPodmanDir, agent)).toBe("Started d333.");

        // Once XDG_RUNTIME_DIR/docker.sock exists, both it and XDG_RUNTIME_DIR are refused.
        yield* fs.writeFileString(`${xdgDir}/docker.sock`, "");
        expect(
          (yield* Effect.exit(proxy.containerAction("start", idXdgDockerSock, agent)))._tag,
        ).toBe("Failure");
        expect((yield* Effect.exit(proxy.containerAction("start", idXdgRoot, agent)))._tag).toBe(
          "Failure",
        );

        // Once XDG_RUNTIME_DIR/podman/podman.sock exists, both podman dir and sibling sockets are refused.
        yield* fs.makeDirectory(`${xdgDir}/podman`, { recursive: true });
        yield* fs.writeFileString(`${xdgDir}/podman/podman.sock`, "");
        expect(
          (yield* Effect.exit(proxy.containerAction("start", idXdgPodmanDir, agent)))._tag,
        ).toBe("Failure");
        expect(
          (yield* Effect.exit(proxy.containerAction("start", idXdgPodmanOther, agent)))._tag,
        ).toBe("Failure");
        expect(sent).not.toContain(`POST /containers/${idXdgDockerSock}/start`);
        expect(sent).not.toContain(`POST /containers/${idXdgPodmanOther}/start`);
        expect(
          sent.filter((line) => line === `POST /containers/${idXdgPodmanDir}/start`),
        ).toHaveLength(1);

        // An endpoint under /run/user/<uid> refuses itself and its ancestor, without Linux dir expansion.
        const runUserSent: Array<string> = [];
        const runUserProxy = yield* makeStartProxy("/run/user/1000/docker.sock", runUserSent);
        expect(
          (yield* Effect.exit(runUserProxy.containerAction("start", idRunUserSock, agent)))._tag,
        ).toBe("Failure");
        expect(
          (yield* Effect.exit(runUserProxy.containerAction("start", idRunUserRoot, agent)))._tag,
        ).toBe("Failure");
        expect(yield* runUserProxy.containerAction("start", idRunUserContainerd, agent)).toBe(
          "Started d777.",
        );
        expect(runUserSent).not.toContain(`POST /containers/${idRunUserSock}/start`);
        expect(runUserSent).not.toContain(`POST /containers/${idRunUserRoot}/start`);
        expect(runUserSent).toContain(`POST /containers/${idRunUserContainerd}/start`);
      }).pipe(
        Effect.provideService(HostProcess.Platform, "darwin"),
        Effect.provideService(HostProcess.UserId, 1000),
        Effect.provideService(HostProcess.HomeDirectory, "/Users/test-user"),
        Effect.scoped,
      ),
  );

  it.effect("a thread worktree replaced by a symlink is no bind root", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const base = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "noli-docker-worktrees-" }),
      );
      const real = `${base}/real`;
      yield* fs.makeDirectory(real);
      yield* fs.symlink("/", `${base}/to-root`);
      yield* fs.symlink(real, `${base}/to-real`);
      const homes = new Set([`${base}/home`]);
      yield* fs.makeDirectory(`${base}/home`);
      const trusted = (path: string) => Effect.promise(() => trustedWorktreeRoot(path, homes));

      expect(yield* trusted(real)).toBe(real);
      expect(yield* trusted(`${base}/to-root`)).toBeNull();
      expect(yield* trusted(`${base}/to-real`)).toBeNull();
      expect(yield* trusted(`${base}/gone`)).toBeNull();
      expect(yield* trusted(`${base}/home`)).toBeNull();
      expect(yield* trusted("/")).toBeNull();
    }).pipe(Effect.scoped),
  );
});

const failure = (code: string) => Object.assign(new Error(code), { code });
/** A disk with one worktree and, in it, a junction to a folder outside. */
const windowsDisk: Readonly<Record<string, string>> = {
  "c:\\": "C:\\",
  "c:\\work\\tree": "C:\\work\\tree",
  "c:\\work": "C:\\work",
  "c:\\work\\tree\\out": "C:\\Windows",
  "c:\\windows": "C:\\Windows",
};
const windowsFiles: WindowsFiles = {
  realpath: (path) => {
    const real = windowsDisk[path.toLowerCase()];
    return real === undefined ? Promise.reject(failure("ENOENT")) : Promise.resolve(real);
  },
  lstat: (path) =>
    windowsDisk[path.toLowerCase()] === undefined
      ? Promise.reject(failure("ENOENT"))
      : Promise.resolve({ isDirectory: () => !path.toLowerCase().endsWith("\\out") }),
};
const onWindows = <A, E, R>(effect: Effect.Effect<A, E, R>, cli: string | null) =>
  effect.pipe(
    Effect.provideService(HostProcess.Platform, "win32"),
    Effect.provideService(HostProcess.HomeDirectory, "C:\\Users\\me"),
    Effect.provideService(WindowsTool, (tool) =>
      Effect.succeed(tool === "whoami.exe" ? '"box\\me","S-1-5-21-1"' : ""),
    ),
    Effect.provideService(DockerCli, () => Promise.resolve(cli)),
    Effect.provideService(WindowsFiles, windowsFiles),
    Effect.scoped,
    Effect.provide(NodeServices.layer),
  );

/** What `docker system dial-stdio` does: its stdio is the connection, each end carried over. */
const fakeCli = (node: string) => `#!${node}
const [, , flag, host, ...command] = process.argv;
if (flag !== "--host" || command.join(" ") !== "system dial-stdio") process.exit(2);
const engine = require("node:net").connect({ path: host.replace("unix://", ""), allowHalfOpen: true });
process.stdin.pipe(engine);
engine.pipe(process.stdout);
engine.on("end", () => process.exit(0));
`;

describe("DockerProxy on a Windows host", () => {
  const connect = Effect.fnUntraced(function* (environment: Readonly<Record<string, string>>) {
    const fs = yield* FileSystem.FileSystem;
    const read = (name: string) =>
      fs.readFileString(`${environment.DOCKER_CERT_PATH!.replaceAll("\\", "/")}/${name}`);
    const keys = {
      ca: yield* read("ca.pem"),
      cert: yield* read("cert.pem"),
      key: yield* read("key.pem"),
    };
    return () =>
      NodeTls.connect({
        host: "127.0.0.1",
        port: Number(new URL(environment.DOCKER_HOST!).port),
        ...keys,
      });
  });
  /** All a client hears until `done` holds or the proxy ends the connection. */
  const heard = (socket: NodeTls.TLSSocket, done: (received: string) => boolean = () => false) =>
    Effect.promise(
      () =>
        new Promise<string>((resolve) => {
          let received = "";
          const finish = () => resolve(received);
          socket.on("data", (chunk: Buffer) => {
            received += chunk.toString("latin1");
            if (!done(received)) return;
            socket.destroy();
            finish();
          });
          socket.once("close", finish);
          socket.once("error", finish);
        }),
    );
  const post = (path: string, body: unknown) => {
    const json = JSON.stringify(body);
    return `POST ${path} HTTP/1.1\r\nHost: docker\r\nContent-Type: application/json\r\nContent-Length: ${json.length}\r\n\r\n${json}`;
  };
  const listening = (enginePath: string, serve: (socket: NodeNet.Socket) => void) => {
    const server = NodeNet.createServer({ allowHalfOpen: true }, serve);
    return Effect.acquireRelease(
      Effect.promise(() => new Promise<void>((resolve) => server.listen(enginePath, resolve))),
      () => Effect.sync(() => server.close()),
    );
  };

  it.live("gives Docker the folder it checked, and never the engine's pipe", () =>
    onWindows(
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const enginePath = `${runtimeDir}/engine.sock`;
        const created: Array<string> = [];
        yield* listening(enginePath, (socket) => {
          let request = "";
          socket.on("data", (chunk: Buffer) => {
            request += chunk.toString("latin1");
            const at = request.indexOf("\r\n\r\n");
            const length = Number(/content-length: (\d+)/i.exec(request)?.[1] ?? 0);
            if (at < 0 || request.length < at + 4 + length) return;
            created.push(request.slice(at + 4, at + 4 + length));
            request = "";
            socket.write(
              'HTTP/1.1 400 Bad Request\r\nContent-Length: 20\r\n\r\n{"message":"enough"}',
            );
          });
        });
        const asked: Array<string> = [];
        const context = yield* buildProxy(runtimeDir, {
          engine: fakeEngine(undefined, enginePath),
          worktreePath: "c:\\Work\\tree",
          ask: (input) =>
            Effect.sync(() => {
              asked.push(...input.detail.breaks);
              return { kind: "refused", message: "Noli: you declined." } as const;
            }),
        });
        const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");
        expect(binding!.environment).toEqual({
          DOCKER_HOST: binding!.socketPath,
          DOCKER_TLS_VERIFY: "1",
          DOCKER_CERT_PATH: expect.stringContaining(runtimeDir),
          TESTCONTAINERS_RYUK_DISABLED: "true",
        });
        const dial = yield* connect(binding!.environment);
        const create = (Binds: ReadonlyArray<string>) => {
          const socket = dial();
          socket.write(post("/v1.47/containers/create", { Image: "app", HostConfig: { Binds } }));
          return heard(socket, (received) => received.endsWith("}"));
        };

        expect(yield* create(["/c/WORK/tree/src:/src:ro"])).toContain("enough");
        expect(created).toHaveLength(1);
        expect(JSON.parse(created[0]!)).toMatchObject({
          HostConfig: { Binds: ["C:\\work\\tree\\src:/src:ro"] },
        });
        const pipe = "\\\\.\\pipe\\docker_engine";
        expect(yield* create([`${pipe}:${pipe}`])).toMatch(/^HTTP\/1\.1 403 /);
        expect(yield* create(["C:\\work\\tree\\out:/x"])).toMatch(/^HTTP\/1\.1 403 /);
        expect(asked).toEqual(["mount C:\\work\\tree\\out from outside the project"]);
        expect(created).toHaveLength(1);
      }),
      null,
    ),
  );

  it.live("leaves Docker out of reach when the thread's key can't be kept private", () =>
    onWindows(
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const told: Array<string> = [];
        const context = yield* buildProxy(runtimeDir, {
          notice: (_threadId, message) => Effect.sync(() => void told.push(message)),
        });
        const proxy = Context.get(context, DockerProxy);
        const binding = yield* proxy
          .hold(knownThread, "session:a")
          .pipe(Effect.provideService(WindowsTool, () => Effect.succeed("no user here")));
        // Without a `DOCKER_HOST` the session's Docker would go straight to the engine's pipe.
        expect(binding?.environment.DOCKER_HOST).toBe("tcp://127.0.0.1:0");
        expect(told).toHaveLength(1);
        expect(proxy.boundSocket(knownThread)).toBeNull();
      }),
      null,
    ),
  );

  it("takes no junction put in a worktree's place for a bind root", async () => {
    const trusted = (path: string) =>
      trustedWindowsWorktreeRoot(path, new Set(["C:\\Windows"]), windowsFiles);
    expect(await trusted("c:/WORK/tree")).toBe("C:\\work\\tree");
    expect(await trusted("C:\\work\\tree\\out")).toBeNull();
    expect(await trusted("C:\\work\\gone")).toBeNull();
    expect(await trusted("C:\\Windows")).toBeNull();
    expect(await trusted("C:\\")).toBeNull();
  });

  it("runs only a Docker CLI named by a full path, Docker's own folders first", () => {
    expect(
      dockerCliPaths({
        ProgramFiles: "C:\\Program Files",
        PATH: '.;bin;;"D:\\tools";\\\\server\\share;C:\\bin',
      }),
    ).toEqual([
      "C:\\Program Files\\Docker\\Docker\\resources\\bin\\docker.exe",
      "C:\\Program Files\\Docker\\docker.exe",
      "D:\\tools\\docker.exe",
      "C:\\bin\\docker.exe",
    ]);
  });

  /** A session's `attach`-like call: BuildKit's, which names no container to look up. */
  const session =
    "POST /v1.47/session HTTP/1.1\r\nHost: docker\r\nConnection: Upgrade\r\nUpgrade: tcp\r\nX-Docker-Expose-Session-Uuid: s1\r\n\r\n";

  it.live("carries the end of each side's output through Docker's own CLI", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const runtimeDir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-docker-proxy-" });
      const enginePath = `${runtimeDir}/engine.sock`;
      const cli = `${runtimeDir}/docker`;
      yield* fs.writeFileString(cli, fakeCli(yield* HostProcess.ExecutablePath), { mode: 0o755 });
      // The engine speaks again only once the client's input has ended, then ends itself.
      yield* listening(enginePath, (socket) => {
        let request = "";
        socket.on("data", (chunk: Buffer) => {
          const upgraded = request.includes("\r\n\r\n");
          request += chunk.toString("latin1");
          if (!upgraded && request.includes("\r\n\r\n")) {
            socket.write("HTTP/1.1 101 UPGRADED\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n");
          }
        });
        socket.on("end", () => socket.end(`heard ${request.split("\r\n\r\n")[1]}`));
      });
      yield* onWindows(
        Effect.gen(function* () {
          const context = yield* buildProxy(runtimeDir, {
            engine: fakeEngine(undefined, enginePath),
          });
          const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");
          const socket = (yield* connect(binding!.environment))();
          socket.write(session);
          socket.end("typed");
          expect(yield* heard(socket)).toMatch(/^HTTP\/1\.1 101 [^]*\r\n\r\nheard typed$/);
        }),
        cli,
      );
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live("says why when there is no Docker CLI to carry it", () =>
    onWindows(
      Effect.gen(function* () {
        const runtimeDir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped({
          prefix: "noli-docker-proxy-",
        });
        const context = yield* buildProxy(runtimeDir);
        const binding = yield* Context.get(context, DockerProxy).hold(knownThread, "session:a");
        const socket = (yield* connect(binding!.environment))();
        socket.write(session);
        expect(yield* heard(socket, (received) => received.endsWith("}"))).toContain("docker.exe");
      }),
      null,
    ),
  );
});

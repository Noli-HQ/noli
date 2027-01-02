// oxlint-disable effecttsgo/node-builtin-import -- stands in for an engine: HTTP on a Unix socket in a temporary folder.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PlatformError from "effect/PlatformError";

import * as DockerEngine from "./DockerEngine.ts";
import {
  dockerEndpointCandidates,
  dockerEngineProduct,
  dockerPipeCandidates,
  negotiateApiVersion,
  selectDockerEndpoint,
} from "./DockerEngine.ts";

describe("Docker engine discovery", () => {
  it("looks in DOCKER_HOST, then the context, then the known sockets, Unix sockets only", () => {
    const candidates = dockerEndpointCandidates({
      dockerHost: "unix:///run/user/1000/podman.sock",
      contextHost: "unix:///home/u/.colima/default/docker.sock",
      home: "/home/u",
      xdgRuntimeDir: "/run/user/1000",
      platform: "linux",
    });
    expect(candidates).toEqual([
      { socketPath: "/run/user/1000/podman.sock", source: "env" },
      // The context names a known socket: it is listed once, where the context put it.
      { socketPath: "/home/u/.colima/default/docker.sock", source: "context" },
      { socketPath: "/var/run/docker.sock", source: "known" },
      { socketPath: "/run/user/1000/docker.sock", source: "known" },
      { socketPath: "/home/u/.docker/run/docker.sock", source: "known" },
      { socketPath: "/home/u/.orbstack/run/docker.sock", source: "known" },
      // Last: a Docker that is there keeps being the one Noli picks.
      { socketPath: "/run/user/1000/podman/podman.sock", source: "known" },
    ]);

    // TCP and SSH endpoints never make Docker a second remote route.
    const remote = dockerEndpointCandidates({
      dockerHost: "tcp://10.0.0.2:2376",
      contextHost: "ssh://builder",
      home: "/Users/u",
      xdgRuntimeDir: undefined,
      platform: "darwin",
    });
    expect(remote.map(({ source }) => source)).toEqual(["known", "known", "known", "known"]);
  });

  it("looks for this machine's named pipes on Windows, and no other machine's", () => {
    const pipe = (name: string) => `\\\\.\\pipe\\${name}`;
    expect(
      dockerPipeCandidates({
        dockerHost: "npipe:////./pipe/podman",
        contextHost: "npipe:////./pipe/DockerDesktopLinuxEngine",
      }),
    ).toEqual([
      { socketPath: pipe("podman"), source: "env" },
      { socketPath: pipe("DockerDesktopLinuxEngine"), source: "context" },
      { socketPath: pipe("docker_engine"), source: "known" },
      { socketPath: pipe("dockerDesktopWindowsEngine"), source: "known" },
    ]);
    const remote = dockerPipeCandidates({
      dockerHost: "npipe:////builder/pipe/docker_engine",
      contextHost: "tcp://127.0.0.1:2375",
    });
    expect(remote.map(({ source }) => source)).toEqual(["known", "known", "known"]);
  });

  it("uses the setting even when its socket is missing, and otherwise the first found", () => {
    const found = [
      { socketPath: "/var/run/docker.sock", source: "known" as const },
      { socketPath: "/home/u/.colima/default/docker.sock", source: "known" as const },
    ];
    expect(selectDockerEndpoint("", found)).toEqual(found[0]);
    expect(selectDockerEndpoint("/home/u/.colima/default/docker.sock", found)).toEqual(found[1]);
    expect(selectDockerEndpoint("/gone.sock", found)).toEqual({
      socketPath: "/gone.sock",
      source: "setting",
    });
    expect(selectDockerEndpoint("", [])).toBeNull();
  });

  it("tells the engines apart from /info, as Ryuk and the socket rules need", () => {
    const info = (operatingSystem: string, name = "host") => ({
      operatingSystem,
      name,
      osType: "linux",
    });
    expect(dockerEngineProduct(info("Ubuntu 24.04.5 LTS"), "linux")).toBe("linux");
    expect(dockerEngineProduct(info("Docker Desktop"), "darwin")).toBe("desktop");
    // Docker Desktop for Linux is untested.
    expect(dockerEngineProduct(info("Docker Desktop"), "linux")).toBe("unknown");
    expect(dockerEngineProduct(info("Ubuntu 24.04 LTS", "colima"), "darwin")).toBe("colima");
    expect(dockerEngineProduct(info("OrbStack", "orbstack"), "darwin")).toBe("orbstack");
    expect(dockerEngineProduct(info("Alpine Linux"), "darwin")).toBe("unknown");
  });

  it("speaks an older daemon's API and never below a newer daemon's minimum", () => {
    expect(negotiateApiVersion({ apiVersion: "1.52", minApiVersion: "1.44" })).toBe("1.47");
    expect(negotiateApiVersion({ apiVersion: "1.43", minApiVersion: "1.12" })).toBe("1.43");
    expect(negotiateApiVersion({ apiVersion: "1.60", minApiVersion: "1.50" })).toBe("1.50");
  });
});

// Real sockets, which Windows has no files for. What the store is made of is not real.
describe.skipIf(HostProcess.Platform.defaultValue() === "win32")("Docker engine connection", () => {
  const DOCKER_VERSION = { ApiVersion: "1.47", Components: [{ Name: "Engine" }] };
  const PODMAN_VERSION = {
    ApiVersion: "1.41",
    Components: [{ Name: "Podman Engine" }, { Name: "Conmon" }],
  };
  const INFO = { OSType: "linux", Architecture: "x86_64", ServerVersion: "1", Name: "box" };
  const OWNER = 1000;
  const STORE = "/home/me/.local/share/containers/storage";

  interface Folder {
    readonly type?: "Directory" | "File";
    readonly uid?: number;
    readonly ino: bigint;
    readonly created?: number;
    /** Where a link leads. */
    readonly realPath?: string;
  }

  /**
   * An engine that answers GETs by path, without its version prefix, and records what was asked, on
   * a Linux machine called `box` with `folders`.
   */
  const withEngine = <A, E>(
    machine: {
      readonly answers: (path: string) => unknown;
      readonly folders?: Map<string, Folder>;
      readonly platform?: NodeJS.Platform;
    },
    use: (engine: {
      readonly connect: ReturnType<DockerEngine.DockerEngine["Service"]["connect"]>;
      readonly asked: ReadonlyArray<string>;
    }) => Effect.Effect<A, E>,
  ) =>
    Effect.gen(function* () {
      const folder = yield* Effect.acquireRelease(
        Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-eng-"))),
        (path) => Effect.sync(() => NodeFS.rmSync(path, { recursive: true, force: true })),
      );
      const socketPath = NodePath.join(folder, "e.sock");
      const asked: Array<string> = [];
      yield* Effect.acquireRelease(
        Effect.callback<NodeHttp.Server>((resume) => {
          const server = NodeHttp.createServer((request, response) => {
            const path = request.url!.replace(/^\/v[\d.]+/, "");
            asked.push(path);
            const answer = machine.answers(path);
            response.statusCode = answer === undefined ? 404 : 200;
            response.end(JSON.stringify(answer ?? { message: "not found" }));
          });
          server.listen(socketPath, () => resume(Effect.succeed(server)));
        }),
        (server) =>
          Effect.sync(() => {
            server.closeAllConnections();
            server.close();
          }),
      );
      const missing = (method: string, path: string) =>
        Effect.fail(
          PlatformError.systemError({
            _tag: "NotFound",
            module: "FileSystem",
            method,
            pathOrDescriptor: path,
          }),
        );
      const layerFiles = FileSystem.layerNoop({
        realPath: (path) => {
          const found = machine.folders?.get(path);
          return found === undefined
            ? missing("realPath", path)
            : Effect.succeed(found.realPath ?? path);
        },
        stat: (path) => {
          const found = machine.folders?.get(path);
          return found === undefined
            ? missing("stat", path)
            : Effect.succeed({
                type: found.type ?? "Directory",
                uid: Option.some(found.uid ?? OWNER),
                ino: Option.some(found.ino),
                birthtime: Option.some(
                  DateTime.toDateUtc(DateTime.makeUnsafe(found.created ?? 1_700_000_000_000)),
                ),
              } as FileSystem.File.Info);
        },
      });
      return yield* use({
        connect: Effect.flatMap(DockerEngine.DockerEngine, (engine) =>
          engine.connect({ socketPath, source: "env" }),
        ).pipe(
          Effect.provide(DockerEngine.layer.pipe(Layer.provide(layerFiles))),
          Effect.provideService(HostProcess.Platform, machine.platform ?? "linux"),
          Effect.provideService(HostProcess.Hostname, "box"),
        ),
        asked,
      });
    }).pipe(Effect.scoped);

  /** A rootless Podman whose `/info.ID` is new for every request, or what `id` says. */
  const podman = (
    options: { id?: string; hostname?: string; version?: unknown; graphRoot?: string } = {},
  ) => {
    const graphRoot = options.graphRoot ?? STORE;
    let requests = 0;
    const map = [
      { container_id: 0, host_id: OWNER, size: 1 },
      { container_id: 1, host_id: 100_000, size: 65_536 },
    ];
    return (path: string) => {
      if (path === "/version") return options.version ?? PODMAN_VERSION;
      if (path === "/info") {
        requests += 1;
        const ID = options.id ?? `random-${requests}`;
        return { ...INFO, ID, SecurityOptions: ["name=rootless"] };
      }
      if (path !== "/libpod/info") return undefined;
      return {
        host: {
          hostname: options.hostname ?? "box",
          security: { rootless: true, selinuxEnabled: false },
          cgroupVersion: "v2",
          cgroupControllers: ["cpu", "memory", "pids"],
          idMappings: { uidmap: map, gidmap: map },
        },
        store: { graphRoot, graphDriverName: "overlay", volumePath: `${graphRoot}/volumes` },
      };
    };
  };
  const store = (): Map<string, Folder> =>
    new Map([
      [STORE, { ino: 1n }],
      [`${STORE}/volumes`, { ino: 2n }],
    ]);

  it.live("knows Docker from its version alone, rootless or not", () =>
    withEngine(
      {
        answers: (path) =>
          path === "/version"
            ? DOCKER_VERSION
            : path === "/info"
              ? { ...INFO, ID: "docker-id", SecurityOptions: ["name=seccomp", "name=rootless"] }
              : undefined,
      },
      ({ connect, asked }) =>
        Effect.gen(function* () {
          const connection = yield* connect;
          expect(connection.info).toMatchObject({
            id: "docker-id",
            family: "docker",
            rootless: true,
            workspaceModes: [],
          });
          expect(connection.rootless).toBe(true);
          // No request more than before there was a second family.
          expect(asked).toEqual(["/version", "/info"]);
        }),
    ),
  );

  it.live("names a rootless Podman by its store, whose own ID changes with every request", () => {
    const folders = store();
    return withEngine({ answers: podman(), folders }, ({ connect }) =>
      Effect.gen(function* () {
        const first = yield* connect;
        expect(first.info).toMatchObject({
          family: "podman",
          rootless: true,
          selinux: "disabled",
          workspaceModes: ["bind_worktree", "volume"],
        });
        expect(first.info.id).toMatch(/^podman:[0-9a-f]{32}$/);
        expect((yield* connect).info.id).toBe(first.info.id);

        // Reset where it was, down to the inode: another store.
        folders.set(`${STORE}/volumes`, { ino: 2n, created: 1_800_000_000_000 });
        const reset = yield* connect;
        expect(reset.info.id).toMatch(/^podman:/);
        expect(reset.info.id).not.toBe(first.info.id);
      }),
    );
  });

  it.live("names a Podman that reports no ID at all", () =>
    withEngine({ answers: podman({ id: "" }), folders: store() }, ({ connect }) =>
      Effect.gen(function* () {
        expect((yield* connect).info.id).toMatch(/^podman:/);
      }),
    ),
  );

  it.live("names a store the same by a link to it and by where it is", () =>
    Effect.gen(function* () {
      const folders = new Map<string, Folder>([
        ["/data/storage", { ino: 1n }],
        ["/data/storage/volumes", { ino: 2n }],
        [STORE, { ino: 9n, realPath: "/data/storage" }],
        [`${STORE}/volumes`, { ino: 9n, realPath: "/data/storage/volumes" }],
      ]);
      const idOf = (graphRoot: string) =>
        withEngine({ answers: podman({ graphRoot }), folders }, ({ connect }) =>
          Effect.map(connect, ({ info }) => info.id),
        );
      const direct = yield* idOf("/data/storage");
      expect(direct).toMatch(/^podman:/);
      expect(yield* idOf(STORE)).toBe(direct);
    }),
  );

  it.live.each([
    ["its store is not on this machine", podman(), new Map<string, Folder>(), "linux"],
    [
      "another user has the store here",
      podman(),
      store().set(STORE, { ino: 1n, uid: 1001 }),
      "linux",
    ],
    [
      "its volumes are a file here",
      podman(),
      store().set(`${STORE}/volumes`, { ino: 2n, type: "File" }),
      "linux",
    ],
    ["it runs on another machine", podman({ hostname: "other" }), store(), "linux"],
    ["it runs in this Mac's VM", podman(), store(), "darwin"],
  ] as const)("refuses a Podman for containers when %s", ([, answers, folders, platform]) =>
    withEngine({ answers, folders, platform }, ({ connect }) =>
      Effect.gen(function* () {
        const connection = yield* connect;
        expect(connection.containerEngine).toEqual({
          kind: "refused",
          refusal: "podman_identity",
        });
        expect(connection.info).toMatchObject({ family: "podman", workspaceModes: [] });
      }),
    ),
  );

  it.live("gives no family to an engine that claims both", () =>
    withEngine(
      {
        answers: podman({
          version: {
            ApiVersion: "1.41",
            Components: [...DOCKER_VERSION.Components, ...PODMAN_VERSION.Components],
          },
        }),
        folders: store(),
      },
      ({ connect }) =>
        Effect.gen(function* () {
          const { containerEngine, info } = yield* connect;
          expect(containerEngine).toEqual({ kind: "refused", refusal: "contradictory" });
          expect(info).not.toHaveProperty("family");
        }),
    ),
  );

  it.live("still refuses an engine nothing names", () =>
    withEngine(
      {
        answers: (path) =>
          path === "/version" ? DOCKER_VERSION : path === "/info" ? INFO : undefined,
      },
      ({ connect }) =>
        Effect.gen(function* () {
          expect(yield* connect.pipe(Effect.flip)).toMatchObject({ _tag: "DockerRequestError" });
        }),
    ),
  );
});

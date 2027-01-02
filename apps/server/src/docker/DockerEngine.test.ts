// oxlint-disable effecttsgo/node-builtin-import -- stands in for an engine: HTTP on a Unix socket, and a store that is a real folder.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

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

describe("Docker engine connection", () => {
  const DOCKER_VERSION = { ApiVersion: "1.47", Components: [{ Name: "Engine" }] };
  const PODMAN_VERSION = {
    ApiVersion: "1.41",
    Components: [{ Name: "Podman Engine" }, { Name: "Conmon" }],
  };
  const INFO = { OSType: "linux", Architecture: "x86_64", ServerVersion: "1", Name: "box" };

  /** An engine that answers GETs by path, without its version prefix, and records what was asked. */
  const withEngine = <A, E>(
    answers: (path: string) => unknown,
    use: (engine: {
      readonly connect: ReturnType<DockerEngine.DockerEngine["Service"]["connect"]>;
      readonly asked: ReadonlyArray<string>;
      readonly folder: string;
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
            const answer = answers(path);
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
      return yield* use({
        connect: Effect.flatMap(DockerEngine.DockerEngine, (engine) =>
          engine.connect({ socketPath, source: "env" }),
        ).pipe(
          Effect.provide(
            DockerEngine.layer.pipe(
              Layer.provide(NodeServices.layer),
              Layer.provideMerge(Layer.succeed(HostProcess.Platform, "linux")),
            ),
          ),
        ),
        asked,
        folder,
      });
    }).pipe(Effect.scoped);

  it.effect("knows Docker from its version alone, rootless or not", () =>
    withEngine(
      (path) =>
        path === "/version"
          ? DOCKER_VERSION
          : path === "/info"
            ? { ...INFO, ID: "docker-id", SecurityOptions: ["name=seccomp", "name=rootless"] }
            : undefined,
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

  it.effect("names a rootless Podman by its store, whose own ID changes with every request", () => {
    let requests = 0;
    let graphRoot = "";
    const owner = process.getuid!();
    return withEngine(
      (path) => {
        if (path === "/version") return PODMAN_VERSION;
        if (path === "/info") {
          requests += 1;
          return { ...INFO, ID: `random-${requests}`, SecurityOptions: ["name=rootless"] };
        }
        if (path !== "/libpod/info") return undefined;
        const map = [
          { container_id: 0, host_id: owner, size: 1 },
          { container_id: 1, host_id: 100_000, size: 65_536 },
        ];
        return {
          host: {
            security: { rootless: true, selinuxEnabled: false },
            cgroupVersion: "v2",
            cgroupControllers: ["cpu", "memory", "pids"],
            idMappings: { uidmap: map, gidmap: map },
          },
          store: { graphRoot, graphDriverName: "overlay", volumePath: `${graphRoot}/volumes` },
        };
      },
      ({ connect, folder }) =>
        Effect.gen(function* () {
          graphRoot = NodePath.join(folder, "storage");
          NodeFS.mkdirSync(graphRoot);
          const first = yield* connect;
          expect(first.info).toMatchObject({
            family: "podman",
            rootless: true,
            selinux: "disabled",
            workspaceModes: ["bind_worktree", "volume"],
          });
          expect(first.info.id).toMatch(/^podman:[0-9a-f]{32}$/);
          expect((yield* connect).info.id).toBe(first.info.id);

          // Another store is another engine.
          graphRoot = NodePath.join(folder, "other");
          NodeFS.mkdirSync(graphRoot);
          expect((yield* connect).info.id).not.toBe(first.info.id);
          // One that is not on this machine, as in a VM, can't be told from the next VM's.
          graphRoot = NodePath.join(folder, "elsewhere");
          const remote = yield* connect;
          expect(remote.containerEngine).toEqual({ kind: "refused", refusal: "podman_identity" });
          expect(remote.info.workspaceModes).toEqual([]);
        }),
    );
  });

  it.effect("still refuses an engine with no ID", () =>
    withEngine(
      (path) => (path === "/version" ? DOCKER_VERSION : path === "/info" ? INFO : undefined),
      ({ connect }) =>
        Effect.gen(function* () {
          expect(yield* connect.pipe(Effect.flip)).toMatchObject({ _tag: "DockerRequestError" });
        }),
    ),
  );
});

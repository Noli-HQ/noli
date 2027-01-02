// oxlint-disable effecttsgo/node-builtin-import -- spells the paths the policy compares as this machine does.
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as PlatformError from "effect/PlatformError";

import {
  type ContainerEngineDetection,
  type ContainerEngineProfile,
  type ContainerRole,
  containerHostConfig,
  containerWorkspaceModes,
  detectContainerEngine,
  keepIdHostId,
  type PodmanStore,
  parseLibpodInfo,
  podmanEngineId,
  qualifyContainerEngine,
} from "./ContainerEnginePolicy.ts";
import { containerThreadSlug, helperMetadataPaths, threadMetadataPaths } from "./ContainerPaths.ts";

const DOCKER = { Components: [{ Name: "Engine" }, { Name: "containerd" }] };
const PODMAN = { Components: [{ Name: "Podman Engine" }, { Name: "Conmon" }] };
const IDENTITY = { uid: 1000, gid: 1000 };
const GRAPH_ROOT = "/home/me/.local/share/containers/storage";
const folder = (path: string, inode: bigint, createdAtMs = 1_700_000_000_000) => ({
  path,
  ownerUid: 1000,
  inode,
  createdAtMs,
});
const STORE: PodmanStore = {
  graphRoot: folder(GRAPH_ROOT, 77n),
  volumes: folder(`${GRAPH_ROOT}/volumes`, 78n),
};

const libpodBody = (
  options: {
    readonly rootless?: boolean;
    readonly selinuxEnabled?: boolean;
    readonly cgroupVersion?: string;
    readonly cgroupControllers?: ReadonlyArray<string>;
    readonly subordinateIds?: number;
    readonly owner?: number;
    readonly transientStore?: boolean;
  } = {},
) => {
  const map = [
    { container_id: 0, host_id: options.owner ?? 1000, size: 1 },
    { container_id: 1, host_id: 100_000, size: options.subordinateIds ?? 65_536 },
  ];
  return {
    host: {
      hostname: "box",
      security: {
        rootless: options.rootless ?? true,
        selinuxEnabled: options.selinuxEnabled ?? false,
      },
      cgroupVersion: options.cgroupVersion ?? "v2",
      cgroupControllers: options.cgroupControllers ?? ["cpu", "io", "memory", "pids"],
      idMappings: { uidmap: map, gidmap: map },
    },
    store: {
      graphRoot: GRAPH_ROOT,
      graphDriverName: "overlay",
      volumePath: `${GRAPH_ROOT}/volumes`,
      transientStore: options.transientStore ?? false,
    },
  };
};

const detect = (
  version: unknown,
  libpod: Parameters<typeof libpodBody>[0] | null,
  options: { readonly id?: string; readonly enforce?: string | null } = {},
) =>
  detectContainerEngine({
    version,
    info: { ID: options.id ?? "compat-id", SecurityOptions: ["name=rootless"] },
    libpod: libpod === null ? null : parseLibpodInfo(libpodBody(libpod)),
    store: STORE,
    selinuxEnforce: options.enforce ?? null,
  });

/**
 * Qualifies an engine whose volumes are on this machine, or `elsewhere` behind a forwarded socket.
 * `sent` gets each request it was sent.
 */
const qualify = (
  detection: ContainerEngineDetection | undefined,
  workspaceMode: "bind_worktree" | "volume" = "volume",
  identity = IDENTITY,
  { elsewhere = false, sent = [] as Array<string> } = {},
) => {
  const here = new Set<string>();
  return qualifyContainerEngine({
    connection: {
      ...(detection === undefined ? {} : { containerEngine: detection }),
      windowsContainers: false,
      send: (_operation, method, path, body) =>
        Effect.sync(() => {
          sent.push(`${method} ${path}`);
          if (method === "POST" && !elsewhere) {
            here.add(NodePath.join(GRAPH_ROOT, "volumes", (body as { Name: string }).Name));
          }
          return { status: method === "POST" ? 201 : 204, body: null };
        }),
    },
    workspaceMode,
    identity,
  }).pipe(
    Effect.provide(
      FileSystem.layerNoop({
        stat: (path) =>
          here.has(path)
            ? Effect.succeed({ type: "Directory" } as FileSystem.File.Info)
            : Effect.fail(
                PlatformError.systemError({
                  _tag: "NotFound",
                  module: "FileSystem",
                  method: "stat",
                  pathOrDescriptor: path,
                }),
              ),
      }),
    ),
  );
};

describe("detectContainerEngine", () => {
  it("settles the family before it reads name=rootless, which both list", () => {
    expect(detect(DOCKER, null)).toEqual({
      kind: "profile",
      profile: { family: "docker", engineId: "compat-id", rootless: true },
    });
    expect(detect(PODMAN, {})).toMatchObject({
      kind: "profile",
      profile: { family: "podman", rootless: true, keepId: true, selinux: "disabled" },
    });
  });

  it.each([
    ["rootful Podman", PODMAN, { rootless: false }, "rootful_podman"],
    ["Podman without its own API", PODMAN, null, "podman_identity"],
    ["Podman that forgets its store", PODMAN, { transientStore: true }, "podman_identity"],
    ["Podman of another user", PODMAN, { owner: 1001 }, "podman_identity"],
    ["Docker that answers Podman's API", DOCKER, {}, "contradictory"],
    [
      "both at once",
      { Components: [...DOCKER.Components, ...PODMAN.Components] },
      {},
      "contradictory",
    ],
    ["neither", { ApiVersion: "1.47" }, null, "unknown"],
  ] as const)("refuses %s", (_name, version, libpod, refusal) => {
    expect(detect(version, libpod)).toEqual({ kind: "refused", refusal });
  });

  it("never names Podman by the ID it makes up for each request", () => {
    const first = detect(PODMAN, {}, { id: "random-1" });
    expect(detect(PODMAN, {}, { id: "random-2" })).toEqual(first);
    expect(detect(PODMAN, {}, { id: "" })).toEqual(first);
  });

  it("tells a store from another one, and from itself after a reset", () => {
    const libpod = parseLibpodInfo(libpodBody())!;
    const id = podmanEngineId(libpod, STORE);
    expect(id).toMatch(/^podman:[0-9a-f]{32}$/);
    expect(podmanEngineId(libpod, structuredClone(STORE))).toBe(id);
    const { graphRoot, volumes } = STORE;
    for (const other of [
      { graphRoot: { ...graphRoot, path: "/srv/containers" }, volumes },
      { graphRoot: { ...graphRoot, inode: 79n }, volumes },
      // A reset that left the store's folder in place, and one on btrfs or with a reused inode.
      { graphRoot, volumes: { ...volumes, inode: 79n } },
      { graphRoot, volumes: { ...volumes, createdAtMs: volumes.createdAtMs + 1 } },
      { graphRoot: { ...graphRoot, createdAtMs: graphRoot.createdAtMs + 1 }, volumes },
    ]) {
      expect(podmanEngineId(libpod, other)).toMatch(/^podman:/);
      expect(podmanEngineId(libpod, other)).not.toBe(id);
    }
    for (const unproven of [
      null,
      { graphRoot, volumes: { ...volumes, ownerUid: 1001 } },
      // No creation time to tell a reset by.
      { graphRoot: { ...graphRoot, createdAtMs: 0 }, volumes },
    ]) {
      expect(podmanEngineId(libpod, unproven)).toBeNull();
    }
  });

  it("offers no workspace on a Podman that could not run one", () => {
    for (const lacking of [
      { cgroupVersion: "v1" },
      { cgroupControllers: ["memory", "pids"] },
      { subordinateIds: 1000 },
    ]) {
      expect(containerWorkspaceModes(detect(PODMAN, lacking))).toEqual([]);
    }
  });

  it("reads no map with IDs that can't be", () => {
    const entry = (container_id: number, host_id: number, size: number) => {
      const body = libpodBody();
      return parseLibpodInfo({
        ...body,
        host: { ...body.host, idMappings: { uidmap: [{ container_id, host_id, size }] } },
      })!.uidMap;
    };
    expect(entry(0, 1000, 1)).toHaveLength(1);
    for (const map of [entry(-1, 1000, 1), entry(0, -1, 1), entry(0, 1000, 0)]) {
      expect(map).toEqual([]);
    }
  });

  it.each([
    ["1\n", "enforcing", ["volume"]],
    ["0\n", "permissive", ["bind_worktree", "volume"]],
    // On, and no word of how: the strict reading.
    [null, "enforcing", ["volume"]],
  ] as const)("reads SELinux's %j as %s", (enforce, selinux, modes) => {
    const detection = detect(PODMAN, { selinuxEnabled: true }, { enforce });
    expect(detection).toMatchObject({ profile: { selinux } });
    expect(containerWorkspaceModes(detection)).toEqual(modes);
  });
});

describe("qualifyContainerEngine", () => {
  it.effect("refuses rootless Docker for either kind of workspace", () =>
    Effect.gen(function* () {
      for (const mode of ["bind_worktree", "volume"] as const) {
        const refused = yield* qualify(detect(DOCKER, null), mode).pipe(Effect.flip);
        expect(refused.engineKind).toBe("rootless_docker");
      }
      // An engine nobody looked at is not assumed to be a good one.
      expect((yield* qualify(undefined).pipe(Effect.flip)).reason).toContain("doesn't recognize");
    }),
  );

  it.effect.each([
    ["rootful", { rootless: false }, "runs as root"],
    ["without cgroups v2", { cgroupVersion: "v1" }, "cgroups v2"],
    ["without a CPU limit", { cgroupControllers: ["memory", "pids"] }, "limit a container's cpu"],
    ["with too few IDs for the bridge", { subordinateIds: 65_531 }, "too few subordinate IDs"],
  ] as const)("refuses Podman %s", ([, libpod, reason]) =>
    Effect.gen(function* () {
      const refused = yield* qualify(detect(PODMAN, libpod)).pipe(Effect.flip);
      expect(refused.reason).toContain(reason);
    }),
  );

  it.effect("takes rootless Podman, in a volume only where SELinux enforces", () =>
    Effect.gen(function* () {
      expect((yield* qualify(detect(PODMAN, {}), "bind_worktree")).family).toBe("podman");
      const enforcing = detect(PODMAN, { selinuxEnabled: true }, { enforce: "1" });
      expect((yield* qualify(enforcing)).family).toBe("podman");
      expect((yield* qualify(enforcing, "bind_worktree").pipe(Effect.flip)).reason).toContain(
        "SELinux",
      );
      // It was asked for a volume only once all else was settled, and keeps none.
      const sent: Array<string> = [];
      yield* qualify(enforcing, "bind_worktree", IDENTITY, { sent }).pipe(Effect.flip);
      expect(sent).toEqual([]);
      yield* qualify(enforcing, "volume", IDENTITY, { sent });
      expect(sent[0]).toBe("POST /volumes/create");
      expect(sent[1]).toMatch(/^DELETE \/volumes\/noli-engine-probe-[0-9a-f]{32}$/);
      // The harness has to be the engine's user, and no one the container keeps for itself.
      for (const uid of [0, 1001, 65_532]) {
        yield* qualify(detect(PODMAN, {}), "volume", { uid, gid: 1000 }).pipe(Effect.flip);
      }
    }),
  );
});

describe("an engine behind a forwarded socket", () => {
  it.effect("is refused, though it describes a store that is here as well", () =>
    Effect.gen(function* () {
      const sent: Array<string> = [];
      const refused = yield* qualify(detect(PODMAN, {}), "volume", IDENTITY, {
        elsewhere: true,
        sent,
      }).pipe(Effect.flip);
      expect(refused.reason).toContain("storage apart");
      expect(sent.map((request) => request.split(" ")[0])).toEqual(["POST", "DELETE"]);
    }),
  );
});

describe("keepIdHostId", () => {
  const map = parseLibpodInfo(libpodBody())!.uidMap;

  it("maps IDs as Podman's keep-id does", () => {
    // `podman unshare cat /proc/self/uid_map` for user 1000, and a keep-id container's own map.
    expect(keepIdHostId(map, 1000, 0)).toBe(100_000);
    expect(keepIdHostId(map, 1000, 999)).toBe(100_999);
    expect(keepIdHostId(map, 1000, 1000)).toBe(1000);
    expect(keepIdHostId(map, 1000, 1001)).toBe(101_000);
    expect(keepIdHostId(map, 1000, 65_532)).toBe(165_531);
    expect(keepIdHostId(map, 1000, 65_536)).toBe(165_535);
    expect(keepIdHostId(map, 1000, 65_537)).toBeNull();
    // A directory user's ID can lie past every subordinate one.
    const directory = [{ containerId: 0, hostId: 500_000, size: 1 }, map[1]!];
    expect(keepIdHostId(directory, 500_000, 500_000)).toBe(500_000);
    expect(keepIdHostId(directory, 500_000, 65_532)).toBe(165_532);
    expect(keepIdHostId(directory, 500_000, 65_536)).toBeNull();
  });
});

describe("containerHostConfig", () => {
  const podman = (selinux: "enforcing" | "disabled"): ContainerEngineProfile => ({
    family: "podman",
    engineId: "podman:1" as ContainerEngineProfile["engineId"],
    rootless: true,
    keepId: true,
    selinux,
  });
  const docker: ContainerEngineProfile = {
    family: "docker",
    engineId: "docker-1" as ContainerEngineProfile["engineId"],
    rootless: false,
  };
  const volume = { Type: "volume", Source: "noli-ws", Target: "/workspace", ReadOnly: false };
  const bind = (Source: string, Target = "/x", ReadOnly = true) => ({
    Type: "bind",
    Source,
    Target,
    ReadOnly,
  });

  it.effect("gives every role on Podman one user mapping, and Docker's what they had", () =>
    Effect.gen(function* () {
      const roles: ReadonlyArray<ContainerRole> = [
        "volume_init",
        "seed",
        "tools",
        "inspect",
        "import",
        "work",
        "system",
        "repair",
      ];
      const base = { NetworkMode: "none", Mounts: [volume] };
      for (const role of roles) {
        expect(yield* containerHostConfig(podman("disabled"), role, base)).toEqual({
          ...base,
          UsernsMode: "keep-id",
        });
        expect(yield* containerHostConfig(docker, role, base)).toEqual(base);
      }
      yield* containerHostConfig(podman("disabled"), "work", { UsernsMode: "host" }).pipe(
        Effect.flip,
      );
    }),
  );

  it.effect("never relabels or takes over a folder it was asked to share", () =>
    Effect.gen(function* () {
      for (const profile of [docker, podman("disabled"), podman("enforcing")]) {
        for (const option of ["z", "Z", "U", "ro,Z", "ro, z", "ro:U"]) {
          const refused = yield* containerHostConfig(profile, "work", {
            Binds: [`/home/me/repo/.git/objects:/noli/git-objects:${option}`],
          }).pipe(Effect.flip);
          expect(refused.detail).toContain("may not relabel");
        }
      }
    }),
  );

  it.effect("keeps every container confined, and every share whole", () =>
    Effect.gen(function* () {
      for (const profile of [docker, podman("disabled"), podman("enforcing")]) {
        for (const option of ["label=disable", "label:disable", "disable", "label=type:spc_t"]) {
          yield* containerHostConfig(profile, "work", { SecurityOpt: [option] }).pipe(Effect.flip);
        }
        yield* containerHostConfig(profile, "repair", { Privileged: true }).pipe(Effect.flip);
        yield* containerHostConfig(profile, "work", { SecurityOpt: ["no-new-privileges:true"] });
      }
      for (const source of ["./repo", "repo/src", "..", ""]) {
        yield* containerHostConfig(podman("disabled"), "work", {
          Binds: [`${source}:/x`],
        }).pipe(Effect.flip);
      }
      expect(
        yield* containerHostConfig(podman("enforcing"), "work", { Binds: ["noli-ws:/workspace"] }),
      ).toMatchObject({ Binds: ["noli-ws:/workspace"] });
    }),
  );

  describe("where SELinux enforces", () => {
    const stateDir = NodePath.join("/home/me/.noli/userdata/containers");
    const mine = threadMetadataPaths(stateDir, "delegated:child%3A1");
    const sibling = threadMetadataPaths(stateDir, "thread-2");
    const helper = helperMetadataPaths(stateDir, "delegated:child%3A1", "noli-inspect-1");
    const setup = (
      role: ContainerRole,
      mount: ReturnType<typeof bind>,
      roots: ReadonlyArray<string>,
    ) => containerHostConfig(podman("enforcing"), role, { Mounts: [volume, mount] }, roots);

    it.effect("relabels what was generated for the thread's container, for it alone", () =>
      Effect.gen(function* () {
        expect(mine.directory).toBe(
          NodePath.join(stateDir, "threads", containerThreadSlug("delegated:child%3A1")),
        );
        for (const path of [
          mine.passwdPath,
          mine.groupPath,
          mine.gitPointerPath,
          mine.caDir,
          NodePath.join(mine.overlaysDir, "digest", "settings.json"),
          mine.inputsDir,
        ]) {
          expect(yield* setup("work", bind(path, "/etc/file"), [mine.directory])).toEqual({
            UsernsMode: "keep-id",
            Mounts: [volume],
            Binds: [`${path}:/etc/file:ro,Z`],
          });
        }
        for (const mount of [
          bind(NodePath.join("/home/me/repo")),
          bind(sibling.caDir),
          bind(`${mine.directory}/../${containerThreadSlug("thread-2")}/ca`),
          // The whole folder, a way to write to it, and targets and sources that are no paths.
          bind(mine.directory),
          bind(mine.caDir, "/x", false),
          bind(mine.caDir, "x"),
          bind("ca"),
        ]) {
          expect(
            (yield* setup("work", mount, [mine.directory]).pipe(Effect.flip)).detail,
          ).toContain("SELinux is enforcing");
        }
        // No folder was generated for it, or one that is nowhere in particular.
        yield* setup("work", bind(mine.caDir), []).pipe(Effect.flip);
        yield* setup("work", bind(mine.caDir), ["threads"]).pipe(Effect.flip);
      }),
    );

    it.effect("gives a helper its own copies, never what the running container holds", () =>
      Effect.gen(function* () {
        expect(NodePath.relative(mine.directory, helper.directory)).toBe(
          NodePath.join("helpers", "noli-inspect-1"),
        );
        for (const role of ["seed", "inspect", "import", "repair"] as const) {
          const files = yield* setup(role, bind(helper.passwdPath, "/etc/passwd"), [
            helper.directory,
          ]);
          expect(files).toMatchObject({ Binds: [`${helper.passwdPath}:/etc/passwd:ro,Z`] });
          // A second private label would take the file from the container that has the first.
          for (const roots of [[helper.directory], [mine.directory]]) {
            yield* setup(role, bind(mine.passwdPath, "/etc/passwd"), roots).pipe(Effect.flip);
          }
        }
        yield* setup("work", bind(helper.passwdPath), [mine.directory]).pipe(Effect.flip);
        yield* setup("work", bind(helper.passwdPath), [helper.directory]).pipe(Effect.flip);

        // A name can't lead out of the folder.
        const named = helperMetadataPaths(stateDir, "thread-2", "../../ca").directory;
        expect(NodePath.dirname(named)).toBe(NodePath.join(sibling.directory, "helpers"));
      }),
    );
  });
});

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import {
  type ContainerEngineDetection,
  type ContainerEngineProfile,
  type ContainerRole,
  containerHostConfig,
  containerWorkspaceModes,
  detectContainerEngine,
  keepIdHostId,
  parseLibpodInfo,
  podmanEngineId,
  qualifyContainerEngine,
} from "./ContainerEnginePolicy.ts";
import { containerThreadSlug, threadMetadataPaths } from "./ContainerPaths.ts";

const DOCKER = { Components: [{ Name: "Engine" }, { Name: "containerd" }] };
const PODMAN = { Components: [{ Name: "Podman Engine" }, { Name: "Conmon" }] };
const IDENTITY = { uid: 1000, gid: 1000 };
const STORE = { inode: 77n, ownerUid: 1000 };

const libpodBody = (
  options: {
    readonly rootless?: boolean;
    readonly selinuxEnabled?: boolean;
    readonly cgroupVersion?: string;
    readonly cgroupControllers?: ReadonlyArray<string>;
    readonly subordinateIds?: number;
    readonly owner?: number;
    readonly graphRoot?: string;
    readonly transientStore?: boolean;
  } = {},
) => {
  const map = [
    { container_id: 0, host_id: options.owner ?? 1000, size: 1 },
    { container_id: 1, host_id: 100_000, size: options.subordinateIds ?? 65_536 },
  ];
  return {
    host: {
      security: {
        rootless: options.rootless ?? true,
        selinuxEnabled: options.selinuxEnabled ?? false,
      },
      cgroupVersion: options.cgroupVersion ?? "v2",
      cgroupControllers: options.cgroupControllers ?? ["cpu", "io", "memory", "pids"],
      idMappings: { uidmap: map, gidmap: map },
    },
    store: {
      graphRoot: options.graphRoot ?? "/home/me/.local/share/containers/storage",
      graphDriverName: "overlay",
      volumePath: "/home/me/.local/share/containers/storage/volumes",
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
    storage: STORE,
    selinuxEnforce: options.enforce ?? null,
  });

const qualify = (
  detection: ContainerEngineDetection | undefined,
  workspaceMode: "bind_worktree" | "volume" = "volume",
  identity = IDENTITY,
) => qualifyContainerEngine({ detection, windowsContainers: false, workspaceMode, identity });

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
    const other = detect(PODMAN, { graphRoot: "/srv/containers" });
    expect(other).toMatchObject({ kind: "profile" });
    expect(other).not.toEqual(first);
    // A store that was reset in place holds none of the volumes Noli recorded.
    const libpod = parseLibpodInfo(libpodBody())!;
    expect(podmanEngineId(libpod, { ...STORE, inode: 78n })).not.toBe(
      podmanEngineId(libpod, STORE),
    );
    expect(podmanEngineId(libpod, null)).toBeNull();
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
      // The harness has to be the engine's user, and no one the container keeps for itself.
      for (const uid of [0, 1001, 65_532]) {
        yield* qualify(detect(PODMAN, {}), "volume", { uid, gid: 1000 }).pipe(Effect.flip);
      }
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
        for (const option of ["z", "Z", "U", "ro,Z"]) {
          const refused = yield* containerHostConfig(profile, "work", {
            Binds: [`/home/me/repo/.git/objects:/noli/git-objects:${option}`],
          }).pipe(Effect.flip);
          expect(refused.detail).toContain("may not relabel");
        }
      }
    }),
  );

  it.effect("relabels one thread's generated files for it alone where SELinux enforces", () =>
    Effect.gen(function* () {
      const stateDir = "/home/me/.noli/userdata/containers";
      const mine = threadMetadataPaths(stateDir, "delegated:child%3A1");
      const sibling = threadMetadataPaths(stateDir, "thread-2");
      expect(mine.directory).toBe(
        `${stateDir}/threads/${containerThreadSlug("delegated:child%3A1")}`,
      );
      const setup = (mount: ReturnType<typeof bind>) =>
        containerHostConfig(
          podman("enforcing"),
          "work",
          { Mounts: [volume, mount] },
          mine.directory,
        );
      for (const path of [mine.passwdPath, mine.groupPath, mine.gitPointerPath, mine.caDir]) {
        expect(yield* setup(bind(path, "/etc/file"))).toEqual({
          UsernsMode: "keep-id",
          Mounts: [volume],
          Binds: [`${path}:/etc/file:ro,Z`],
        });
      }
      for (const mount of [
        bind("/home/me/repo"),
        bind(sibling.caDir),
        bind(`${mine.directory}/../${containerThreadSlug("thread-2")}/ca`),
        // The whole folder, or a way to write to it.
        bind(mine.directory),
        bind(mine.caDir, "/x", false),
      ]) {
        expect((yield* setup(mount).pipe(Effect.flip)).detail).toContain("SELinux is enforcing");
      }
    }),
  );
});

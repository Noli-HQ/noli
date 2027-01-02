// oxlint-disable effecttsgo/node-builtin-import -- a Podman engine's identity is a digest of its store, its proof a random name, and mount sources are compared as paths.
/**
 * Which engine answered, and how containers have to be created on it. Podman speaks Docker's API
 * and lists the same `name=rootless` option, so the family is settled before anything else is read.
 */
import * as NodeCrypto from "node:crypto";
import * as NodePath from "node:path";

import {
  type ContainerEngineFamily,
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import { DockerEngineId, type DockerEngineSelinux } from "@noli/contracts/docker";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import type { DockerConnection } from "../docker/DockerEngine.ts";
import { HELPER_METADATA_FOLDER } from "./ContainerPaths.ts";

/** The bridge's own user in every container (`ContainerToolsVolume.CONTAINER_BRIDGE_UID`). */
const BRIDGE_UID = 65532;
const REQUIRED_CGROUP_CONTROLLERS = ["cpu", "memory", "pids"] as const;

export type ContainerEngineProfile =
  | {
      readonly family: "docker";
      readonly engineId: DockerEngineId;
      readonly rootless: boolean;
    }
  | {
      readonly family: "podman";
      readonly engineId: DockerEngineId;
      readonly rootless: true;
      readonly keepId: true;
      readonly selinux: DockerEngineSelinux;
    };

interface IdMapEntry {
  readonly containerId: number;
  readonly hostId: number;
  readonly size: number;
}

/** What `/libpod/info`, which only Podman answers, says about the engine. */
export interface LibpodInfo {
  readonly hostname: string;
  readonly rootless: boolean;
  readonly selinuxEnabled: boolean;
  readonly cgroupVersion: string;
  readonly cgroupControllers: ReadonlyArray<string>;
  /** The engine user's own namespace: entry 0 is that user, the rest its subordinate IDs. */
  readonly uidMap: ReadonlyArray<IdMapEntry>;
  readonly gidMap: ReadonlyArray<IdMapEntry>;
  readonly graphRoot: string;
  readonly graphDriver: string;
  readonly volumePath: string;
  /** Containers and volumes are forgotten on a restart. */
  readonly transientStore: boolean;
}

/** A folder of the store as this machine has it, with every link in its path followed. */
export interface PodmanStoreFolder {
  readonly path: string;
  readonly ownerUid: number;
  readonly inode: bigint;
  readonly createdAtMs: number;
}

/** Where an engine says it keeps things, found on this machine. */
export interface PodmanStore {
  readonly graphRoot: PodmanStoreFolder;
  readonly volumes: PodmanStoreFolder;
}

type ContainerEngineRefusal = "rootful_podman" | "podman_identity" | "contradictory" | "unknown";

export type ContainerEngineDetection =
  | {
      readonly kind: "profile";
      readonly profile: ContainerEngineProfile;
      /** Podman's own account of itself, for the checks that need the harness user. */
      readonly libpod?: LibpodInfo;
    }
  | { readonly kind: "refused"; readonly refusal: ContainerEngineRefusal };

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
const text = (value: unknown): string => (typeof value === "string" ? value : "");
const list = (value: unknown): ReadonlyArray<unknown> => (Array.isArray(value) ? value : []);

/** What `/version` calls its components. Noli's supported Docker engines all name `Engine`. */
export function engineFamilyHint(
  version: unknown,
): ContainerEngineFamily | "contradictory" | "unknown" {
  const names = list(record(version).Components).map((component) => text(record(component).Name));
  const podman = names.some((name) => /^podman\b/i.test(name));
  const docker = names.includes("Engine");
  if (podman && docker) return "contradictory";
  return podman ? "podman" : docker ? "docker" : "unknown";
}

const idMap = (value: unknown): ReadonlyArray<IdMapEntry> =>
  list(value).flatMap((item) => {
    const { container_id: containerId, host_id: hostId, size } = record(item);
    return Number.isSafeInteger(containerId) &&
      Number.isSafeInteger(hostId) &&
      Number.isSafeInteger(size) &&
      Number(containerId) >= 0 &&
      Number(hostId) >= 0 &&
      Number(size) > 0
      ? [{ containerId: Number(containerId), hostId: Number(hostId), size: Number(size) }]
      : [];
  });

/** Null for anything that is not Podman's answer, whoever gave it. */
export function parseLibpodInfo(body: unknown): LibpodInfo | null {
  const host = record(record(body).host);
  const store = record(record(body).store);
  const security = record(host.security);
  const mappings = record(host.idMappings);
  const graphRoot = text(store.graphRoot);
  const volumePath = text(store.volumePath);
  const graphDriver = text(store.graphDriverName);
  if (
    typeof security.rootless !== "boolean" ||
    !graphRoot.startsWith("/") ||
    !volumePath.startsWith("/") ||
    graphDriver === ""
  ) {
    return null;
  }
  return {
    hostname: text(host.hostname),
    rootless: security.rootless,
    selinuxEnabled: security.selinuxEnabled === true,
    cgroupVersion: text(host.cgroupVersion),
    cgroupControllers: list(host.cgroupControllers).map(text),
    uidMap: idMap(mappings.uidmap),
    gidMap: idMap(mappings.gidmap),
    graphRoot,
    graphDriver,
    volumePath,
    transientStore: store.transientStore === true,
  };
}

const engineUser = (map: ReadonlyArray<IdMapEntry>) =>
  map.find((entry) => entry.containerId === 0)?.hostId ?? null;

/**
 * Podman's `/info.ID` is random for every request, so its identity is its user and both folders of
 * its store. Inode and creation time outlive a reboot, and together not a reset: ext4 reuses an
 * inode, and every btrfs subvolume has 256. A forwarded socket can describe folders that are here
 * as well, so this names a store and proves no engine: `qualifyContainerEngine` does.
 */
export function podmanEngineId(
  libpod: LibpodInfo,
  store: PodmanStore | null,
): DockerEngineId | null {
  const owner = engineUser(libpod.uidMap);
  if (owner === null || store === null || libpod.transientStore) return null;
  const folders = [store.graphRoot, store.volumes];
  // A file system that keeps no creation time reports none, or the epoch.
  if (folders.some((folder) => folder.ownerUid !== owner || !(folder.createdAtMs > 0))) return null;
  const digest = NodeCrypto.createHash("sha256")
    .update(
      JSON.stringify([
        owner,
        libpod.graphDriver,
        ...folders.map((folder) => [folder.path, folder.inode.toString(), folder.createdAtMs]),
      ]),
    )
    .digest("hex");
  return DockerEngineId.make(`podman:${digest.slice(0, 32)}`);
}

/** The engine's profile, or why Noli can't tell it is one it supports. */
export function detectContainerEngine(input: {
  readonly version: unknown;
  /** Docker's `/info`. */
  readonly info: unknown;
  /** `/libpod/info`, null when the engine has none. */
  readonly libpod: LibpodInfo | null;
  /** Null when the store it names is not one on this machine. */
  readonly store: PodmanStore | null;
  /** `/sys/fs/selinux/enforce`, null when it can't be read. */
  readonly selinuxEnforce: string | null;
}): ContainerEngineDetection {
  const hint = engineFamilyHint(input.version);
  const { libpod } = input;
  if (hint === "contradictory" || (hint !== "podman" && libpod !== null)) {
    return { kind: "refused", refusal: "contradictory" };
  }
  if (hint === "podman") {
    if (libpod === null) return { kind: "refused", refusal: "podman_identity" };
    if (!libpod.rootless) return { kind: "refused", refusal: "rootful_podman" };
    const engineId = podmanEngineId(libpod, input.store);
    if (engineId === null) return { kind: "refused", refusal: "podman_identity" };
    return {
      kind: "profile",
      libpod,
      profile: {
        family: "podman",
        engineId,
        rootless: true,
        keepId: true,
        // Podman says only that SELinux is on. Unless the kernel says it is permissive, it enforces.
        selinux: !libpod.selinuxEnabled
          ? "disabled"
          : input.selinuxEnforce?.trim() === "0"
            ? "permissive"
            : "enforcing",
      },
    };
  }
  const info = record(input.info);
  const id = text(info.ID).trim();
  if (hint === "unknown" || id === "") return { kind: "refused", refusal: "unknown" };
  return {
    kind: "profile",
    profile: {
      family: "docker",
      engineId: DockerEngineId.make(id),
      rootless: list(info.SecurityOptions).some((option) => text(option).includes("name=rootless")),
    },
  };
}

/** Where a container thread's files can live on this engine; empty when it can't run one. */
export function containerWorkspaceModes(
  detection: ContainerEngineDetection,
): ReadonlyArray<ContainerWorkspaceMode> {
  if (detection.kind === "refused") return [];
  const { profile, libpod } = detection;
  if (profile.family === "docker") return profile.rootless ? [] : ["bind_worktree", "volume"];
  const user = libpod === undefined ? null : engineUser(libpod.uidMap);
  const group = libpod === undefined ? null : engineUser(libpod.gidMap);
  if (
    libpod === undefined ||
    user === null ||
    group === null ||
    podmanProblem(libpod, { uid: user, gid: group }) !== null
  ) {
    return [];
  }
  // A bound worktree needs the repository relabelled, `.git/objects` with it.
  return profile.selinux === "enforcing" ? ["volume"] : ["bind_worktree", "volume"];
}

/**
 * The host ID that `--userns=keep-id` gives `id`, or null when it gives none. Podman maps the
 * engine's user to itself and lays its subordinate IDs, in order, around that one.
 */
export function keepIdHostId(
  map: ReadonlyArray<IdMapEntry>,
  keptId: number,
  id: number,
): number | null {
  const subordinates = map.reduce(
    (total, entry) => (entry.containerId > 0 ? total + entry.size : total),
    0,
  );
  const inner =
    id === keptId
      ? 0
      : id < keptId
        ? id < subordinates
          ? id + 1
          : null
        : id <= subordinates
          ? id
          : null;
  if (inner === null) return null;
  const entry = map.find(
    ({ containerId, size }) => inner >= containerId && inner < containerId + size,
  );
  return entry === undefined ? null : entry.hostId + inner - entry.containerId;
}

/** Why keep-id can't keep root, the harness and the bridge apart here, or null when it does. */
function keepIdMappingProblem(
  libpod: Pick<LibpodInfo, "uidMap" | "gidMap">,
  identity: { readonly uid: number; readonly gid: number },
): string | null {
  const { uid, gid } = identity;
  if (uid === 0 || gid === 0 || uid === BRIDGE_UID) {
    return "Noli runs as a user that a container needs for itself.";
  }
  if (engineUser(libpod.uidMap) !== uid || engineUser(libpod.gidMap) !== gid) {
    return "Podman runs as a different user than Noli.";
  }
  const users = [0, uid, BRIDGE_UID].map((id) => keepIdHostId(libpod.uidMap, uid, id));
  const groups = [0, gid].map((id) => keepIdHostId(libpod.gidMap, gid, id));
  const apart = (ids: ReadonlyArray<number | null>) =>
    !ids.includes(null) && new Set(ids).size === ids.length;
  return apart(users) && apart(groups)
    ? null
    : "This user has too few subordinate IDs. Give it at least 65,536 in /etc/subuid and /etc/subgid, then run `podman system migrate`.";
}

/** Why this Podman can't run a container for the harness user, whatever its storage; or null. */
function podmanProblem(
  libpod: LibpodInfo,
  identity: { readonly uid: number; readonly gid: number },
): string | null {
  if (libpod.cgroupVersion !== "v2") {
    return "Podman needs cgroups v2 to limit a container's memory, processes and CPU.";
  }
  const missing = REQUIRED_CGROUP_CONTROLLERS.filter(
    (controller) => !libpod.cgroupControllers.includes(controller),
  );
  if (missing.length > 0) {
    return `Podman can't limit a container's ${missing.join(", ")} here. Delegate those cgroup controllers to your user.`;
  }
  return keepIdMappingProblem(libpod, identity);
}

const REFUSALS: Record<ContainerEngineRefusal, string> = {
  rootful_podman:
    "This Podman runs as root. Noli Containers need rootless Podman: start `podman.socket` as your own user.",
  podman_identity:
    "Noli can't tell this Podman engine's storage apart from another one's. Use a rootless Podman that runs on this machine.",
  contradictory: "This engine answers as both Docker and Podman, so Noli can't use it safely.",
  unknown: "Noli doesn't recognize this container engine.",
};

/** What to tell the user about an engine no container may run on, or null for one not refused. */
export const containerEngineRefusal = (
  detection: ContainerEngineDetection | undefined,
): string | null => (detection?.kind === "refused" ? REFUSALS[detection.refusal] : null);

/**
 * Whether the engine writes to the volumes folder this machine has: a volume made through its API,
 * with a name nobody can guess, has to appear there. Nothing it says about itself can show that,
 * since a forwarded socket's engine can have the same user, host name and paths.
 */
const provePodmanStore = Effect.fn("ContainerEnginePolicy.provePodmanStore")(function* (
  connection: Pick<DockerConnection, "send">,
  libpod: LibpodInfo,
) {
  const fs = yield* FileSystem.FileSystem;
  const name = `noli-engine-probe-${NodeCrypto.randomBytes(16).toString("hex")}`;
  const transient = (reason: string) =>
    new ContainerEngineUnavailable({ engineKind: "docker_stopped", reason });
  return yield* Effect.acquireUseRelease(
    connection
      .send("createEngineProbe", "POST", "/volumes/create", {
        Name: name,
        Labels: { "noli.managed": "engine-probe", "codes.noli.owner": "runtime" },
      })
      .pipe(Effect.mapError((cause) => transient(cause.message))),
    ({ status }) =>
      status >= 500
        ? Effect.fail(
            transient(`Podman engine returned HTTP ${status} while probing local storage.`),
          )
        : status >= 300
          ? Effect.succeed(false)
          : fs.stat(NodePath.join(libpod.volumePath, name)).pipe(
              Effect.map((info) => info.type === "Directory"),
              Effect.orElseSucceed(() => false),
            ),
    () => connection.send("removeEngineProbe", "DELETE", `/volumes/${name}`).pipe(Effect.ignore),
  );
});

/**
 * The gate: no container is created on an engine that did not pass it for its workspace and the
 * harness user. Only here is a Podman proven to keep its volumes on this machine. That takes a
 * volume, so a caller keeps the answer while the socket and the engine's ID stay the same.
 */
export const qualifyContainerEngine = Effect.fn("ContainerEnginePolicy.qualifyContainerEngine")(
  function* (input: {
    readonly connection: Pick<DockerConnection, "containerEngine" | "windowsContainers" | "send">;
    readonly workspaceMode: ContainerWorkspaceMode;
    readonly identity: { readonly uid: number; readonly gid: number };
  }) {
    const { containerEngine: detection, windowsContainers } = input.connection;
    if (windowsContainers) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "windows_containers",
        reason: "Switch Docker to Linux containers to run Noli Container threads.",
      });
    }
    if (detection === undefined || detection.kind === "refused") {
      return yield* new ContainerEngineUnavailable({
        reason: containerEngineRefusal(detection) ?? REFUSALS.unknown,
      });
    }
    const { profile, libpod } = detection;
    if (profile.family === "docker") {
      if (!profile.rootless) return profile;
      return yield* new ContainerEngineUnavailable({
        engineKind: "rootless_docker",
        reason:
          "This Docker engine runs in rootless mode, which can't keep a container's users apart. Use rootful Docker or rootless Podman.",
      });
    }
    if (libpod === undefined) {
      return yield* new ContainerEngineUnavailable({ reason: REFUSALS.podman_identity });
    }
    const problem = podmanProblem(libpod, input.identity);
    if (problem !== null) return yield* new ContainerEngineUnavailable({ reason: problem });
    if (!containerWorkspaceModes(detection).includes(input.workspaceMode)) {
      return yield* new ContainerEngineUnavailable({
        reason:
          "SELinux is enforcing on this machine, so a container can't use the project's folder without relabelling it. Choose Inside Docker for the workspace.",
      });
    }
    if (!(yield* provePodmanStore(input.connection, libpod))) {
      return yield* new ContainerEngineUnavailable({ reason: REFUSALS.podman_identity });
    }
    return profile;
  },
);

/** Every purpose Noli creates a container for. All of them share one user mapping per engine. */
export type ContainerRole =
  | "volume_init"
  | "seed"
  | "tools"
  | "inspect"
  | "import"
  | "work"
  | "system"
  | "repair";

const CHANGES_SOURCE = new Set(["z", "Z", "U"]);
const VOLUME_NAME = /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/;
/** `label=disable`, its bare and colon forms, and a type of the caller's own, as `spc_t` is. */
const LOOSENS_SELINUX = /^(?:label[=:])?disable$|^label[=:]type[:=]/i;

/** Whether `path` is inside `root` and is not `root` itself; both absolute. */
const isStrictlyInside = (root: string, path: string) => {
  const inside = NodePath.relative(root, path);
  return inside !== "" && !inside.startsWith("..") && !NodePath.isAbsolute(inside);
};

const HELPER_ROOT = new RegExp(`[/\\\\]${HELPER_METADATA_FOLDER}[/\\\\][^/\\\\]+[/\\\\]?$`);

/**
 * `hostConfig` as this engine needs it. One user mapping for every role is what lets each of them
 * read what another wrote to a volume. Where SELinux enforces, a bind is something Noli generated
 * for this one container, relabelled for it alone, or it is refused: nothing of the owner's is ever
 * relabelled or chowned, and no helper is given what the thread's running container holds.
 */
export const containerHostConfig = Effect.fn("ContainerEnginePolicy.containerHostConfig")(
  function* (
    profile: ContainerEngineProfile,
    role: ContainerRole,
    hostConfig: Readonly<Record<string, unknown>>,
    /**
     * The folders generated for this container: `threadMetadataPaths(…).directory` for the
     * thread's own, `helperMetadataPaths(…).directory` for any other.
     */
    metadataDirectories: ReadonlyArray<string> = [],
  ) {
    const refuse = (detail: string) =>
      new ContainerOperationError({ operation: `${role} container setup`, detail });
    const binds = list(hostConfig.Binds).map((bind) => text(bind).split(":"));
    // A source or target holds no colon in what Noli writes, so all that follows is options.
    const changesSource = binds.some(([, , ...rest]) =>
      rest.flatMap((part) => part.split(",")).some((option) => CHANGES_SOURCE.has(option.trim())),
    );
    if (changesSource) {
      return yield* refuse("A mount may not relabel or take over the files it shares.");
    }
    if (
      hostConfig.Privileged === true ||
      list(hostConfig.SecurityOpt).some((option) => LOOSENS_SELINUX.test(text(option).trim()))
    ) {
      return yield* refuse("A container may not be taken out of SELinux's confinement.");
    }
    if (profile.family === "docker") return hostConfig;
    const userns = text(hostConfig.UsernsMode);
    if (userns !== "" && userns !== "keep-id") {
      return yield* refuse("Every container on Podman shares one user mapping.");
    }
    // Podman takes a relative source for a folder, and would find it wherever its service runs.
    const shares = binds.map(([source = ""]) => source);
    if (shares.some((source) => !source.startsWith("/") && !VOLUME_NAME.test(source))) {
      return yield* refuse("A mount names neither a volume nor a whole path.");
    }
    const mapped = { ...hostConfig, UsernsMode: "keep-id" };
    if (profile.selinux !== "enforcing") return mapped;

    if (shares.some((source) => source.startsWith("/"))) {
      return yield* refuse("SELinux is enforcing, so host folders can't be shared.");
    }
    const mounts = list(hostConfig.Mounts).map(record);
    const relabelled: Array<string> = [];
    for (const mount of mounts) {
      if (mount.Type !== "bind") continue;
      const source = text(mount.Source);
      const target = text(mount.Target);
      const generated =
        NodePath.isAbsolute(source) &&
        metadataDirectories.some(
          (root) =>
            NodePath.isAbsolute(root) &&
            isStrictlyInside(root, source) &&
            (role === "work"
              ? !HELPER_ROOT.test(root) &&
                source !== NodePath.join(root, HELPER_METADATA_FOLDER) &&
                !isStrictlyInside(NodePath.join(root, HELPER_METADATA_FOLDER), source)
              : HELPER_ROOT.test(root)),
        );
      if (
        !generated ||
        mount.ReadOnly !== true ||
        !target.startsWith("/") ||
        source.includes(":") ||
        target.includes(":")
      ) {
        return yield* refuse(
          `SELinux is enforcing, so ${target || "a host folder"} can't be shared from this machine.`,
        );
      }
      // Docker's `Mounts` has no field for a label; only the short form does.
      relabelled.push(`${source}:${target}:ro,Z`);
    }
    const volumes = binds.map((bind) => bind.join(":"));
    return {
      ...mapped,
      Mounts: mounts.filter((mount) => mount.Type !== "bind"),
      ...(volumes.length + relabelled.length === 0 ? {} : { Binds: [...volumes, ...relabelled] }),
    };
  },
);

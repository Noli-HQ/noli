// oxlint-disable effecttsgo/node-builtin-import -- a Podman engine's identity is a digest of where its store is, and mount sources are compared as paths.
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

/** The store's folder as this machine sees it, which ties the engine's answer to a real store. */
export interface ContainerStorageStat {
  readonly inode: bigint;
  readonly ownerUid: number;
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
      Number.isSafeInteger(size)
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
  map.find((entry) => entry.containerId === 0 && entry.size > 0)?.hostId ?? null;

/**
 * A rootless Podman's identity. Its `/info.ID` is a new random one for every request, so the
 * identity is the user who runs it and the store it keeps, and only when that store is a folder of
 * that user's on this machine: two engines in VMs can name the same path. The folder's inode tells
 * a store that was reset from the one whose containers and volumes Noli recorded.
 */
export function podmanEngineId(
  libpod: LibpodInfo,
  storage: ContainerStorageStat | null,
): DockerEngineId | null {
  const owner = engineUser(libpod.uidMap);
  if (owner === null || storage === null || storage.ownerUid !== owner || libpod.transientStore) {
    return null;
  }
  const digest = NodeCrypto.createHash("sha256")
    .update(
      JSON.stringify([
        owner,
        libpod.graphRoot,
        libpod.graphDriver,
        libpod.volumePath,
        storage.inode.toString(),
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
  readonly storage: ContainerStorageStat | null;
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
    const engineId = podmanEngineId(libpod, input.storage);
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
  const { profile } = detection;
  if (profile.family === "docker") return profile.rootless ? [] : ["bind_worktree", "volume"];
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

const REFUSALS: Record<ContainerEngineRefusal, string> = {
  rootful_podman:
    "This Podman runs as root. Noli Containers need rootless Podman: start `podman.socket` as your own user.",
  podman_identity:
    "Noli can't tell this Podman engine's storage apart from another one's. Use a rootless Podman that runs on this machine.",
  contradictory: "This engine answers as both Docker and Podman, so Noli can't use it safely.",
  unknown: "Noli doesn't recognize this container engine.",
};

/**
 * The engine's profile when it can run container threads in `workspaceMode`, for the user the
 * harness runs as. Everything else is refused with what to change.
 */
export const qualifyContainerEngine = Effect.fn("ContainerEnginePolicy.qualifyContainerEngine")(
  function* (input: {
    readonly detection: ContainerEngineDetection | undefined;
    readonly windowsContainers: boolean;
    readonly workspaceMode: ContainerWorkspaceMode;
    readonly identity: { readonly uid: number; readonly gid: number };
  }) {
    if (input.windowsContainers) {
      return yield* new ContainerEngineUnavailable({
        engineKind: "windows_containers",
        reason: "Switch Docker to Linux containers to run Noli Container threads.",
      });
    }
    const { detection } = input;
    if (detection === undefined || detection.kind === "refused") {
      return yield* new ContainerEngineUnavailable({
        reason: REFUSALS[detection?.refusal ?? "unknown"],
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
    const missing = REQUIRED_CGROUP_CONTROLLERS.filter(
      (controller) => !libpod.cgroupControllers.includes(controller),
    );
    if (libpod.cgroupVersion !== "v2" || missing.length > 0) {
      return yield* new ContainerEngineUnavailable({
        reason:
          libpod.cgroupVersion === "v2"
            ? `Podman can't limit a container's ${missing.join(", ")} here. Delegate those cgroup controllers to your user.`
            : "Podman needs cgroups v2 to limit a container's memory, processes and CPU.",
      });
    }
    const problem = keepIdMappingProblem(libpod, input.identity);
    if (problem !== null) return yield* new ContainerEngineUnavailable({ reason: problem });
    if (!containerWorkspaceModes(detection).includes(input.workspaceMode)) {
      return yield* new ContainerEngineUnavailable({
        reason:
          "SELinux is enforcing on this machine, so a container can't use the project's folder without relabelling it. Choose Inside Docker for the workspace.",
      });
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

const RELABELS_OR_CHOWNS = new Set(["z", "Z", "U"]);

/** Whether a bind's options would relabel its source (`z`, `Z`) or change its owner (`U`). */
const bindOptionsChangeSource = (options: string): boolean =>
  options.split(",").some((option) => RELABELS_OR_CHOWNS.has(option.trim()));

/**
 * `hostConfig` as this engine needs it. One user mapping for every role is what lets each of them
 * read what another wrote to a volume. Where SELinux enforces, a bind is Noli's own per-thread
 * metadata, relabelled for this container alone, or it is refused: nothing of the owner's is ever
 * relabelled or chowned.
 */
export const containerHostConfig = Effect.fn("ContainerEnginePolicy.containerHostConfig")(
  function* (
    profile: ContainerEngineProfile,
    role: ContainerRole,
    hostConfig: Readonly<Record<string, unknown>>,
    /** `threadMetadataPaths(…).directory` of the container's own thread, if it has one. */
    metadataDirectory: string | null = null,
  ) {
    const refuse = (detail: string) =>
      new ContainerOperationError({ operation: `${role} container setup`, detail });
    const binds = list(hostConfig.Binds).map(text);
    // The third field on is options; a source or target never holds a colon in what Noli writes.
    if (binds.some((bind) => bindOptionsChangeSource(bind.split(":").slice(2).join(":")))) {
      return yield* refuse("A mount may not relabel or take over the files it shares.");
    }
    if (profile.family === "docker") return hostConfig;
    const userns = text(hostConfig.UsernsMode);
    if (userns !== "" && userns !== "keep-id") {
      return yield* refuse("Every container on Podman shares one user mapping.");
    }
    const mapped = { ...hostConfig, UsernsMode: "keep-id" };
    if (profile.selinux !== "enforcing") return mapped;

    if (binds.some((bind) => bind.startsWith("/"))) {
      return yield* refuse("SELinux is enforcing, so host folders can't be shared.");
    }
    const mounts = list(hostConfig.Mounts).map(record);
    const relabelled: Array<string> = [];
    for (const mount of mounts) {
      if (mount.Type !== "bind") continue;
      const source = text(mount.Source);
      const target = text(mount.Target);
      const inside =
        metadataDirectory === null ? ".." : NodePath.relative(metadataDirectory, source);
      if (
        inside === "" ||
        inside.startsWith("..") ||
        NodePath.isAbsolute(inside) ||
        mount.ReadOnly !== true ||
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
    return {
      ...mapped,
      Mounts: mounts.filter((mount) => mount.Type !== "bind"),
      ...(binds.length + relabelled.length === 0 ? {} : { Binds: [...binds, ...relabelled] }),
    };
  },
);

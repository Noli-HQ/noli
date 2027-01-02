// oxlint-disable effecttsgo/node-builtin-import -- paths are derived synchronously from stateDir and hashed thread IDs.
import * as NodeCrypto from "node:crypto";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as HostProcess from "@noli/shared/HostProcess";
import { makeOwnerOnly } from "@noli/shared/ownerOnlyDirectory";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import { restrictedBrokerSocketPath } from "../mesh/MeshPaths.ts";

// sockaddr_un holds 108 bytes on Linux and 104 on macOS, terminator included.
const MAX_SOCKET_PATH_BYTES = 100;

export const containerThreadSlug = (threadId: string): string =>
  NodeCrypto.createHash("sha256").update(threadId, "utf8").digest("hex").slice(0, 24);

export const overlaysRootDir = (stateDir: string): string => NodePath.join(stateDir, "overlays");

export const overlaysDirFor = (stateDir: string, threadId: string): string =>
  threadMetadataPaths(stateDir, threadId).overlaysDir;

export const overlaySnapshotDirFor = (stateDir: string, threadId: string, digest: string): string =>
  NodePath.join(overlaysDirFor(stateDir, threadId), digest);

export const inputsRootDir = (stateDir: string): string => NodePath.join(stateDir, "inputs");

export const inputsDirFor = (stateDir: string, threadId: string): string =>
  threadMetadataPaths(stateDir, threadId).inputsDir;

export const transcriptMirrorsRootDir = (stateDir: string): string =>
  NodePath.join(stateDir, "transcripts");

export const transcriptMirrorsDirFor = (stateDir: string, threadId: string): string =>
  NodePath.join(transcriptMirrorsRootDir(stateDir), containerThreadSlug(threadId));

const threadMetadataRootDir = (stateDir: string): string => NodePath.join(stateDir, "threads");

/**
 * What Noli generates for one thread's own container, all in a folder of that thread's. Where
 * SELinux enforces, sharing a file relabels it for a single container, and replacing a CA swaps a
 * whole folder; neither may reach another thread's.
 */
export const threadMetadataPaths = (stateDir: string, threadId: string) => {
  const slug = containerThreadSlug(threadId);
  const directory = NodePath.join(threadMetadataRootDir(stateDir), slug);
  return {
    directory,
    gitPointerPath: NodePath.join(directory, "git-pointers", `${slug}.gitfile`),
    passwdPath: NodePath.join(directory, "passwd"),
    groupPath: NodePath.join(directory, "group"),
    caDir: NodePath.join(directory, "ca"),
    overlaysDir: NodePath.join(directory, "overlays"),
    inputsDir: NodePath.join(directory, "inputs"),
  };
};

/** Pre-M4 top-level per-thread metadata paths kept for upgrade migration and delete cleanup. */
export const legacyThreadMetadataPaths = (stateDir: string, threadId: string) => {
  const slug = containerThreadSlug(threadId);
  return {
    caDir: NodePath.join(stateDir, "ca", slug),
    gitPointerPath: NodePath.join(stateDir, "git-pointers", `${slug}.gitfile`),
    passwdPath: NodePath.join(stateDir, "identities", `${slug}.passwd`),
    groupPath: NodePath.join(stateDir, "identities", `${slug}.group`),
    overlaysDir: NodePath.join(overlaysRootDir(stateDir), slug),
    inputsDir: NodePath.join(inputsRootDir(stateDir), slug),
  };
};

/** The folder under a thread's that holds what its helper containers are given. */
export const HELPER_METADATA_FOLDER = "helpers";
const CONTAINER_NAME = /^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/;

/**
 * The same for one helper container (a seed, an inspection, an import, a repair) that runs beside
 * the thread's own. It gets copies: sharing the running container's files with a second one would
 * relabel them, and take them away from the first.
 */
export const helperMetadataPaths = (stateDir: string, threadId: string, containerName: string) => {
  const directory = NodePath.join(
    threadMetadataPaths(stateDir, threadId).directory,
    HELPER_METADATA_FOLDER,
    CONTAINER_NAME.test(containerName) ? containerName : containerThreadSlug(containerName),
  );
  return {
    directory,
    gitPointerPath: NodePath.join(directory, "workspace.gitfile"),
    passwdPath: NodePath.join(directory, "passwd"),
    groupPath: NodePath.join(directory, "group"),
  };
};

export class ContainerPaths extends Context.Service<
  ContainerPaths,
  {
    readonly stateDir: string;
    readonly controlSocketPath: string;
    readonly ingressSocketPath: string;
    readonly caRootDir: string;
    readonly gitPointersDir: string;
    readonly identitiesDir: string;
    readonly caDirFor: (threadId: string) => string;
    readonly gitPointerPathFor: (threadId: string) => string;
    readonly passwdPathFor: (threadId: string) => string;
    readonly groupPathFor: (threadId: string) => string;
  }
>()("noli/containers/ContainerPaths") {}

export function deriveContainerPaths(input: {
  readonly platform: NodeJS.Platform;
  readonly stateDir: string;
  readonly runtimeDir: string | undefined;
}): ContainerPaths["Service"] {
  const root = NodePath.join(input.stateDir, "containers");
  const caRootDir = NodePath.join(root, "ca");
  const gitPointersDir = NodePath.join(root, "git-pointers");
  const identitiesDir = NodePath.join(root, "identities");

  const makeService = (socketDir: string): ContainerPaths["Service"] => ({
    stateDir: root,
    controlSocketPath: NodePath.join(socketDir, "broker.sock"),
    ingressSocketPath: NodePath.join(socketDir, "ingress.sock"),
    caRootDir,
    gitPointersDir,
    identitiesDir,
    caDirFor: (threadId) => threadMetadataPaths(root, threadId).caDir,
    gitPointerPathFor: (threadId) => threadMetadataPaths(root, threadId).gitPointerPath,
    passwdPathFor: (threadId) => threadMetadataPaths(root, threadId).passwdPath,
    groupPathFor: (threadId) => threadMetadataPaths(root, threadId).groupPath,
  });

  if (input.platform === "win32") {
    return makeService(NodePath.join(root, "ipc"));
  }

  const key = NodeCrypto.createHash("sha256").update(input.stateDir).digest("hex").slice(0, 16);
  const candidates = [input.runtimeDir, NodeOS.tmpdir(), "/tmp"]
    .filter((dir): dir is string => Boolean(dir))
    .map((dir) => NodePath.join(dir, `noli-ctr-${key}`));

  const socketDir =
    candidates.find(
      (dir) =>
        Buffer.byteLength(NodePath.join(dir, "ingress.sock")) <= MAX_SOCKET_PATH_BYTES &&
        Buffer.byteLength(restrictedBrokerSocketPath(NodePath.join(dir, "broker.sock"))) <=
          MAX_SOCKET_PATH_BYTES,
    ) ?? candidates.at(-1)!;

  return makeService(socketDir);
}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const paths = deriveContainerPaths({
    platform: yield* HostProcess.Platform,
    stateDir: config.stateDir,
    runtimeDir: (yield* HostProcess.Environment).XDG_RUNTIME_DIR,
  });

  for (const directory of [
    paths.stateDir,
    paths.caRootDir,
    paths.gitPointersDir,
    paths.identitiesDir,
    overlaysRootDir(paths.stateDir),
    inputsRootDir(paths.stateDir),
    transcriptMirrorsRootDir(paths.stateDir),
    threadMetadataRootDir(paths.stateDir),
    NodePath.dirname(paths.controlSocketPath),
  ]) {
    yield* fileSystem.makeDirectory(directory, { recursive: true, mode: 0o700 });
    yield* makeOwnerOnly(directory);
  }

  return ContainerPaths.of(paths);
});

export const layer = Layer.effect(ContainerPaths, make);

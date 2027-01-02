// oxlint-disable effecttsgo/node-builtin-import -- streams binary SHA-256 digests off the event loop and writes POSIX tar / 0444 passwd files.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import { ContainerEngineUnavailable, ContainerOperationError } from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ServerConfig from "../config.ts";
import type { DockerConnection } from "../docker/DockerEngine.ts";
import { dockerHelperArchitecture, loadDockerHelperImage } from "../docker/DockerVolumeFiles.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as LinuxHarnesses from "../managedTools/LinuxHarnesses.ts";
import {
  ELF_PROGRAM_HEADERS_BYTES,
  isStaticLinuxExecutable,
  type LinuxHarness,
} from "../managedTools/linuxHarness.ts";
import { ANTIGRAVITY_CLOUD_CODE_MANIFEST, isCloudCodeQualified } from "./cloudCodeManifest.ts";
import { containerEngineRefusal, containerHostConfig } from "./ContainerEnginePolicy.ts";
import type * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerStore from "./ContainerStore.ts";

const TAR_BLOCK = 512;
const NEVER_STARTED_CMD = "/noli-tools-helper-never-started";
const TOOLS_READY_MARKER = ".noli-tools-ready";

export const CONTAINER_BRIDGE_UID = 65532;
/** Bumped whenever the tools volume file layout or POSIX modes change (F15). */
export const CONTAINER_TOOLS_LAYOUT_VERSION = "v3";
export const CONTAINER_BRIDGE_MODE_OCTAL = "0000711";
export const CONTAINER_CLAUDE_MODE_OCTAL = "0000755";
export const CONTAINER_CODEX_MODE_OCTAL = "0000755";
export const CONTAINER_OPENCODE_MODE_OCTAL = "0000755";
export const CONTAINER_ANTIGRAVITY_MODE_OCTAL = "0000755";
export const CONTAINER_SQLITE3_MODE_OCTAL = "0000755";
const CONTAINER_SFTP_SERVER_MODE_OCTAL = "0000755";
export const CONTAINER_READY_MODE_OCTAL = "0000444";

/**
 * The static `sqlite3` Noli ships for reading session logs inside a container, by digest. A staged
 * file is used only when it matches. Null until a build is published for that CPU: no other copy,
 * the image's own included, stands in for it.
 */
export const CONTAINER_SQLITE3_SHA256: Readonly<Record<"arm64" | "amd64", string | null>> = {
  arm64: null,
  amd64: null,
};

/**
 * The static `sftp-server` an editor's file transfers run on, by digest, under the same rule: an
 * image's own is not where every image keeps it, and is not ours to trust.
 */
const CONTAINER_SFTP_SERVER_SHA256: Readonly<Record<"arm64" | "amd64", string | null>> = {
  arm64: null,
  amd64: null,
};

const asarBundledContainerPath = (dirname: string, name: string): string | undefined => {
  const parts = dirname.split(NodePath.sep);
  const asarIndex = parts.findIndex((part) => part === "app.asar" || part === "server.asar");
  if (asarIndex <= 0) return undefined;
  return NodePath.join(parts.slice(0, asarIndex).join(NodePath.sep) || NodePath.sep, "mesh", name);
};

const record = (value: unknown): Record<string, unknown> =>
  typeof value === "object" && value !== null ? (value as Record<string, unknown>) : {};

function buildUstarHeader(name: string, size: number, modeOctal: string): Buffer {
  const header = Buffer.alloc(TAR_BLOCK);
  header.write(name, 0, 100, "utf8");
  header.write(`${modeOctal}\0`, 100);
  header.write("0000000\0", 108);
  header.write("0000000\0", 116);
  header.write(`${size.toString(8).padStart(11, "0")}\0`, 124);
  header.write("00000000000\0", 136);
  header.write("        ", 148);
  header.write("0", 156);
  header.write("ustar\0", 257);
  header.write("00", 263);
  let sum = 0;
  for (const byte of header) sum += byte;
  header.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
  return header;
}

export function packExecutableTar(
  entries: ReadonlyArray<{
    readonly name: string;
    readonly bytes: Uint8Array;
    readonly modeOctal?: string;
  }>,
): Buffer {
  const parts: Array<Buffer> = [];
  for (const entry of entries) {
    const data = Buffer.from(entry.bytes);
    parts.push(buildUstarHeader(entry.name, data.length, entry.modeOctal ?? "0000755"), data);
    const pad = (TAR_BLOCK - (data.length % TAR_BLOCK)) % TAR_BLOCK;
    if (pad > 0) parts.push(Buffer.alloc(pad));
  }
  parts.push(Buffer.alloc(TAR_BLOCK * 2));
  return Buffer.concat(parts);
}

/**
 * Computes the tools volume digest over layout version, content digests, and entry POSIX modes
 * so a permission change alone (e.g. `noli-bridge` 0755 -> 0711) never reuses an old volume (F15).
 */
export function computeToolsVolumeDigest(input: {
  readonly layoutVersion?: string;
  readonly bridgeSha: string;
  readonly bridgeModeOctal?: string;
  readonly claudeSha: string;
  readonly claudeModeOctal?: string;
  readonly codexSha?: string;
  readonly codexModeOctal?: string;
  readonly opencodeSha?: string;
  readonly opencodeModeOctal?: string;
  readonly antigravitySha?: string;
  readonly sqlite3Sha?: string;
  readonly sftpServerSha?: string;
}): string {
  const layoutVersion = input.layoutVersion ?? CONTAINER_TOOLS_LAYOUT_VERSION;
  const bridgeMode = input.bridgeModeOctal ?? CONTAINER_BRIDGE_MODE_OCTAL;
  const claudeMode = input.claudeModeOctal ?? CONTAINER_CLAUDE_MODE_OCTAL;
  const codexMode = input.codexModeOctal ?? CONTAINER_CODEX_MODE_OCTAL;
  const codexSha = input.codexSha ?? "";
  const opencodeMode = input.opencodeModeOctal ?? CONTAINER_OPENCODE_MODE_OCTAL;
  const opencodeSha = input.opencodeSha ?? "";
  const opencodeSegment =
    input.opencodeSha !== undefined || input.opencodeModeOctal !== undefined
      ? `opencode:${opencodeMode}:${opencodeSha}\n`
      : "";
  const antigravitySegment =
    (input.antigravitySha === undefined
      ? ""
      : `antigravity:${CONTAINER_ANTIGRAVITY_MODE_OCTAL}:${input.antigravitySha}\n`) +
    (input.sqlite3Sha === undefined
      ? ""
      : `sqlite3:${CONTAINER_SQLITE3_MODE_OCTAL}:${input.sqlite3Sha}\n`);
  const sftpServerSegment =
    input.sftpServerSha === undefined
      ? ""
      : `sftp-server:${CONTAINER_SFTP_SERVER_MODE_OCTAL}:${input.sftpServerSha}\n`;
  return NodeCrypto.createHash("sha256")
    .update(
      `layout:${layoutVersion}\nnoli-bridge:${bridgeMode}:${input.bridgeSha}\nclaude:${claudeMode}:${input.claudeSha}\ncodex:${codexMode}:${codexSha}\n${opencodeSegment}${antigravitySegment}${sftpServerSegment}`,
    )
    .digest("hex");
}

export const toolsVolumeName = (arch: "arm64" | "amd64", digestHex: string): string =>
  `noli-tools-linux-${arch}-${digestHex.slice(0, 12)}`;

/**
 * Streams a file through SHA-256 asynchronously in chunks so large binaries never block the
 * event loop or allocate duplicate buffers during digest computation.
 */
function hashFileStreaming(filePath: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const hash = NodeCrypto.createHash("sha256");
    const stream = NodeFS.createReadStream(filePath, { highWaterMark: 256 * 1024 });
    stream.on("data", (chunk) => hash.update(chunk));
    stream.once("error", reject);
    stream.once("end", () => resolve(hash.digest("hex")));
  });
}

/**
 * Writes host-synthesized read-only `/etc/passwd` and `/etc/group` files at caller-chosen paths
 * so each thread or ephemeral helper container owns its own SELinux-relabellable identity files.
 */
export const writeIdentityFilesAt = Effect.fn("ContainerToolsVolume.writeIdentityFilesAt")(
  function* (passwdPath: string, groupPath: string, uid: number, gid: number) {
    const passwd = [
      "root:x:0:0:root:/root:/bin/sh",
      `noli-agent:x:${uid}:${gid}:Noli Agent:/noli/home:/bin/bash`,
      `noli-bridge:x:${CONTAINER_BRIDGE_UID}:${gid}:Noli Bridge:/nonexistent:/usr/sbin/nologin`,
      "nobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin",
      "",
    ].join("\n");
    const group = [
      "root:x:0:",
      `noli-agent:x:${gid}:noli-agent,noli-bridge`,
      "nogroup:x:65534:",
      "",
    ].join("\n");

    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.mkdir(NodePath.dirname(passwdPath), { recursive: true, mode: 0o700 });
        await NodeFSP.mkdir(NodePath.dirname(groupPath), { recursive: true, mode: 0o700 });
        await NodeFSP.rm(passwdPath, { force: true });
        await NodeFSP.writeFile(passwdPath, passwd, { mode: 0o444 });
        await NodeFSP.chmod(passwdPath, 0o444);
        await NodeFSP.rm(groupPath, { force: true });
        await NodeFSP.writeFile(groupPath, group, { mode: 0o444 });
        await NodeFSP.chmod(groupPath, 0o444);
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "writeIdentityFiles",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });

    return { passwdPath, groupPath };
  },
);

/**
 * Writes host-synthesized read-only `/etc/passwd` and `/etc/group` files so dynamic host UIDs
 * and the distinct `noli-bridge` UID (`65532`) resolve inside the container without mutating images.
 */
export const ensureIdentityFiles = Effect.fn("ContainerToolsVolume.ensureIdentityFiles")(function* (
  paths: ContainerPaths.ContainerPaths["Service"],
  threadId: string,
  uid: number,
  gid: number,
) {
  return yield* writeIdentityFilesAt(
    paths.passwdPathFor(threadId),
    paths.groupPathFor(threadId),
    uid,
    gid,
  );
});

const isStaticExecutableFile = async (filePath: string, arch: "arm64" | "amd64") => {
  const handle = await NodeFSP.open(filePath, "r").catch(() => null);
  if (handle === null) return false;
  try {
    const head = Buffer.alloc(ELF_PROGRAM_HEADERS_BYTES);
    const { bytesRead } = await handle.read(head, 0, head.length, 0);
    return isStaticLinuxExecutable(head.subarray(0, bytesRead), arch);
  } catch {
    return false;
  } finally {
    await handle.close();
  }
};

export class ContainerToolsVolume extends Context.Service<
  ContainerToolsVolume,
  {
    readonly ensureToolsVolume: (
      conn: DockerConnection,
    ) => Effect.Effect<
      { readonly volumeName: string; readonly arch: "arm64" | "amd64" },
      ContainerEngineUnavailable | ContainerOperationError
    >;
  }
>()("noli/containers/ContainerToolsVolume") {}

interface CachedFileDigest {
  readonly mtimeMs: number;
  readonly size: number;
  readonly sha256: string;
}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const env = yield* HostProcess.Environment;
  const isExecutable = yield* HostProcess.IsExecutable;
  const executablePath = yield* HostProcess.ExecutablePath;
  const containerStore = yield* Effect.serviceOption(ContainerStore.ContainerStore);
  const linuxHarnesses = yield* Effect.serviceOption(LinuxHarnesses.LinuxHarnesses);
  const environmentIdentity = yield* Effect.serviceOption(
    ServerEnvironment.ServerEnvironmentIdentity,
  );
  const environmentId = Option.isSome(environmentIdentity)
    ? yield* environmentIdentity.value.getEnvironmentId.pipe(Effect.orElseSucceed(() => null))
    : null;

  const runtimeLabels = (managed: string, extra?: Record<string, string>) => ({
    "noli.managed": managed,
    "codes.noli.owner": "runtime",
    ...(environmentId === null ? {} : { "codes.noli.environment": environmentId }),
    ...extra,
  });

  // Cache per-file streaming SHA-256 by (path, mtimeMs, size) so repeated launches skip re-hashing.
  const digestCache = new Map<string, CachedFileDigest>();
  // Coordinate concurrent initialization per volumeName with single-flight Deferreds so no
  // lock/semaphore is ever held across slow Docker calls (Rule #3).
  const volumeFlights = new Map<string, Deferred.Deferred<void>>();
  // Track volumes verified complete in this server lifetime to avoid helper container round-trips.
  const verifiedVolumes = new Set<string>();

  const withVolumeLock = Effect.fnUntraced(function* <A, E, R>(
    volumeName: string,
    effect: Effect.Effect<A, E, R>,
  ) {
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        while (true) {
          const active = volumeFlights.get(volumeName);
          if (active === undefined) break;
          yield* restore(Deferred.await(active));
        }
        const done = yield* Deferred.make<void>();
        volumeFlights.set(volumeName, done);
        return yield* restore(effect).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              if (volumeFlights.get(volumeName) === done) {
                volumeFlights.delete(volumeName);
              }
              yield* Deferred.succeed(done, undefined);
            }),
          ),
        );
      }),
    );
  });

  const fileDigest = Effect.fnUntraced(function* (filePath: string) {
    return yield* Effect.tryPromise({
      try: async () => {
        const st = await NodeFSP.stat(filePath);
        const cached = digestCache.get(filePath);
        if (cached !== undefined && cached.mtimeMs === st.mtimeMs && cached.size === st.size) {
          return cached.sha256;
        }
        const sha256 = await hashFileStreaming(filePath);
        digestCache.set(filePath, { mtimeMs: st.mtimeMs, size: st.size, sha256 });
        return sha256;
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "hashToolsBinary",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const resolveSiblingExecutableCandidates = Effect.fnUntraced(function* (fileName: string) {
    if (!isExecutable) return [] as ReadonlyArray<string>;
    const dirs = new Set<string>([NodePath.dirname(executablePath)]);
    const real = yield* Effect.promise(() =>
      NodeFSP.realpath(executablePath).catch(() => executablePath),
    );
    dirs.add(NodePath.dirname(real));
    return [...dirs].map((dir) => NodePath.join(dir, fileName));
  });

  const resolveBridgeBinaryPath = Effect.fnUntraced(function* (arch: "arm64" | "amd64") {
    const bridgeFile = `noli-bridge-linux-${arch}`;
    const siblingCandidates = yield* resolveSiblingExecutableCandidates(bridgeFile);
    const candidates = [
      env[`NOLI_CONTAINER_BRIDGE_BIN_${arch.toUpperCase()}`]?.trim(),
      env.NOLI_CONTAINER_BRIDGE_BIN?.trim(),
      config.meshHelperPath
        ? NodePath.join(NodePath.dirname(config.meshHelperPath), bridgeFile)
        : undefined,
      ...siblingCandidates,
      asarBundledContainerPath(import.meta.dirname, bridgeFile),
      NodePath.join(config.stateDir, "bin", bridgeFile),
      NodePath.resolve(import.meta.dirname, "../../../containers/staged", bridgeFile),
      NodePath.resolve(import.meta.dirname, "../../../../containers/staged", bridgeFile),
    ].filter((value): value is string => Boolean(value));

    for (const candidate of candidates) {
      const exists = yield* Effect.promise(() =>
        NodeFSP.stat(candidate)
          .then((st) => st.isFile())
          .catch(() => false),
      );
      if (exists) return candidate;
    }
    return yield* new ContainerEngineUnavailable({
      reason: `Linux noli-bridge binary (${arch}) was not found. Run \`node containers/stage-broker.ts\` (or set NOLI_CONTAINER_BRIDGE_BIN).`,
    });
  });

  const resolveLocalHarnessBinaryPath = Effect.fnUntraced(function* (
    candidates: ReadonlyArray<string | undefined>,
  ) {
    for (const candidate of candidates) {
      if (!candidate) continue;
      const exists = yield* Effect.promise(() =>
        NodeFSP.stat(candidate)
          .then((st) => st.isFile())
          .catch(() => false),
      );
      if (exists) return candidate;
    }
    return null;
  });

  const resolveOptionalHarnessBinaryPath = Effect.fnUntraced(function* (
    harness: LinuxHarness,
    arch: "arm64" | "amd64",
  ) {
    const name = harness === "claude-code" ? "claude" : harness;
    const envPrefix = `NOLI_CONTAINER_${name.toUpperCase()}_BIN`;
    const localName = `${name}-linux-${arch}`;
    const envOverride = yield* resolveLocalHarnessBinaryPath([
      env[`${envPrefix}_${arch.toUpperCase()}`]?.trim(),
      env[envPrefix]?.trim(),
    ]);
    if (envOverride !== null) return envOverride;
    if (Option.isSome(linuxHarnesses)) {
      const leased = yield* linuxHarnesses.value.lease(harness, arch).pipe(
        Effect.map((lease) => lease.executablePath),
        Effect.catchCause((cause) =>
          Effect.logWarning("container-tools-volume.linux-harness-lease-failed", {
            harness,
            arch,
            cause,
          }).pipe(Effect.as(null)),
        ),
      );
      if (leased !== null) return leased;
    }
    return yield* resolveLocalHarnessBinaryPath([NodePath.join(config.stateDir, "bin", localName)]);
  });

  // Off until Antigravity may run in a container at all, so other threads' volumes stay as they are.
  const antigravityWanted = (arch: "arm64" | "amd64") =>
    isCloudCodeQualified(ANTIGRAVITY_CLOUD_CODE_MANIFEST) ||
    Boolean(
      env[`NOLI_CONTAINER_ANTIGRAVITY_BIN_${arch.toUpperCase()}`]?.trim() ||
      env.NOLI_CONTAINER_ANTIGRAVITY_BIN?.trim(),
    );

  /** A pinned static tool, or null. A developer's override skips the pin, not the ELF check. */
  const resolvePinnedToolPath = Effect.fnUntraced(function* (
    tool: "sqlite3" | "sftp-server",
    arch: "arm64" | "amd64",
  ) {
    const fileName = `noli-${tool}-linux-${arch}`;
    const envPrefix = `NOLI_CONTAINER_${tool.toUpperCase().replace("-", "_")}_BIN`;
    const override = yield* resolveLocalHarnessBinaryPath([
      env[`${envPrefix}_${arch.toUpperCase()}`]?.trim(),
      env[envPrefix]?.trim(),
    ]);
    const pin = (tool === "sqlite3" ? CONTAINER_SQLITE3_SHA256 : CONTAINER_SFTP_SERVER_SHA256)[
      arch
    ];
    const candidate =
      override ??
      (pin === null
        ? null
        : yield* resolveLocalHarnessBinaryPath([
            ...(yield* resolveSiblingExecutableCandidates(fileName)),
            asarBundledContainerPath(import.meta.dirname, fileName),
            NodePath.join(config.stateDir, "bin", fileName),
            NodePath.resolve(import.meta.dirname, "../../../containers/staged", fileName),
            NodePath.resolve(import.meta.dirname, "../../../../containers/staged", fileName),
          ]));
    if (candidate === null) return null;
    const usable =
      (yield* Effect.promise(() => isStaticExecutableFile(candidate, arch))) &&
      (override !== null || (yield* fileDigest(candidate)) === pin);
    if (usable) return candidate;
    yield* Effect.logWarning(`container-tools-volume.${tool}-refused`, { arch });
    return null;
  });

  const createToolsHelper = Effect.fnUntraced(function* (
    conn: DockerConnection,
    arch: "arm64" | "amd64",
    volumeName: string,
  ) {
    const now = DateTime.formatIso(yield* DateTime.now);
    const loaded = yield* loadDockerHelperImage(conn).pipe(
      Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })),
    );
    const helperImage = loaded.id;
    if (helperImage === null) {
      return yield* new ContainerOperationError({
        operation: "loadHelperImage",
        detail: `Failed to load empty helper image (HTTP ${loaded.status}).`,
      });
    }

    // The files are written as the container's root, which every later container has to map alike.
    const baseHostConfig = {
      NetworkMode: "none",
      Mounts: [{ Type: "volume", Source: volumeName, Target: "/tools", ReadOnly: false }],
    };
    const hostConfig =
      conn.containerEngine?.kind === "profile"
        ? yield* containerHostConfig(conn.containerEngine.profile, "tools", baseHostConfig)
        : baseHostConfig;

    const helperName = `noli-tools-helper-${NodeCrypto.randomBytes(6).toString("hex")}`;
    if (Option.isSome(containerStore)) {
      yield* containerStore.value.registerRuntimeResource({
        engineId: conn.info.id,
        kind: "image",
        name: helperImage,
        role: "tools-helper-image",
        threadId: null,
        dockerId: helperImage,
        createdAt: now,
      });
      yield* containerStore.value.registerRuntimeResource({
        engineId: conn.info.id,
        kind: "container",
        name: helperName,
        role: "tools-helper",
        threadId: null,
        dockerId: null,
        createdAt: now,
      });
    }

    const createdHelper = yield* conn
      .send(
        "createToolsHelper",
        "POST",
        `/containers/create?name=${encodeURIComponent(helperName)}`,
        {
          Image: helperImage,
          Cmd: [NEVER_STARTED_CMD],
          Labels: runtimeLabels("tools-helper"),
          HostConfig: hostConfig,
        },
      )
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    const helperId =
      typeof record(createdHelper.body).Id === "string"
        ? (record(createdHelper.body).Id as string)
        : null;
    if (createdHelper.status >= 300 || helperId === null) {
      if (Option.isSome(containerStore)) {
        yield* containerStore.value.removeRuntimeResource({
          engineId: conn.info.id,
          kind: "container",
          name: helperName,
        });
      }
      return yield* new ContainerOperationError({
        operation: "createToolsHelper",
        detail: `Failed to create never-started helper container (HTTP ${createdHelper.status}).`,
      });
    }
    if (Option.isSome(containerStore)) {
      yield* containerStore.value.setRuntimeResourceDockerId({
        engineId: conn.info.id,
        kind: "container",
        name: helperName,
        dockerId: helperId,
      });
    }
    return { helperId, helperName };
  });

  const ensureToolsVolume = Effect.fn("ContainerToolsVolume.ensureToolsVolume")(function* (
    conn: DockerConnection,
  ) {
    // Before anything is sent: an image or volume on it would belong to an engine Noli can't name.
    const refusal = containerEngineRefusal(conn.containerEngine);
    if (refusal !== null) return yield* new ContainerEngineUnavailable({ reason: refusal });
    const arch = dockerHelperArchitecture(conn.info.architecture);
    if (arch === null) {
      return yield* new ContainerEngineUnavailable({
        reason: `Unsupported Docker engine architecture for Noli Containers: ${conn.info.architecture}.`,
      });
    }

    // Scope keeps leased Linux harness binaries pinned on disk until hashing and tar upload finish.
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const bridgePath = yield* resolveBridgeBinaryPath(arch);
        const withAntigravity = antigravityWanted(arch);
        const [claudePath, codexPath, opencodePath, antigravityPath, sqlite3Path, sftpServerPath] =
          yield* Effect.all(
            [
              resolveOptionalHarnessBinaryPath("claude-code", arch),
              resolveOptionalHarnessBinaryPath("codex", arch),
              resolveOptionalHarnessBinaryPath("opencode", arch),
              withAntigravity
                ? resolveOptionalHarnessBinaryPath("antigravity", arch)
                : Effect.succeed(null),
              withAntigravity ? resolvePinnedToolPath("sqlite3", arch) : Effect.succeed(null),
              resolvePinnedToolPath("sftp-server", arch),
            ],
            { concurrency: "unbounded" },
          );

        const [
          bridgeSha,
          claudeSha,
          codexSha,
          opencodeSha,
          antigravitySha,
          sqlite3Sha,
          sftpServerSha,
        ] = yield* Effect.all(
          [
            fileDigest(bridgePath),
            claudePath === null ? Effect.succeed("") : fileDigest(claudePath),
            codexPath === null ? Effect.succeed("") : fileDigest(codexPath),
            opencodePath === null ? Effect.succeed("") : fileDigest(opencodePath),
            antigravityPath === null ? Effect.succeed("") : fileDigest(antigravityPath),
            sqlite3Path === null ? Effect.succeed("") : fileDigest(sqlite3Path),
            sftpServerPath === null ? Effect.succeed("") : fileDigest(sftpServerPath),
          ],
          { concurrency: "unbounded" },
        );
        const combinedDigest = computeToolsVolumeDigest({
          bridgeSha,
          claudeSha,
          codexSha,
          ...(opencodeSha.length > 0 ? { opencodeSha } : {}),
          ...(antigravitySha.length > 0 ? { antigravitySha } : {}),
          ...(sqlite3Sha.length > 0 ? { sqlite3Sha } : {}),
          ...(sftpServerSha.length > 0 ? { sftpServerSha } : {}),
        });
        const volumeName = toolsVolumeName(arch, combinedDigest);
        const verifiedKey = `${conn.info.id}:${volumeName}`;

        return yield* withVolumeLock(
          verifiedKey,
          Effect.gen(function* () {
            const now = DateTime.formatIso(yield* DateTime.now);
            if (Option.isSome(containerStore)) {
              yield* containerStore.value.registerRuntimeResource({
                engineId: conn.info.id,
                kind: "volume",
                name: volumeName,
                role: "tools-volume",
                threadId: null,
                dockerId: volumeName,
                createdAt: now,
              });
            }
            const inspect = yield* conn
              .send("inspectToolsVolume", "GET", `/volumes/${encodeURIComponent(volumeName)}`)
              .pipe(
                Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })),
              );

            if (inspect.status === 200 && verifiedVolumes.has(verifiedKey)) {
              return { volumeName, arch };
            }

            if (inspect.status !== 200) {
              const createVol = yield* conn
                .send("createToolsVolume", "POST", "/volumes/create", {
                  Name: volumeName,
                  Labels: runtimeLabels("tools-volume", { "noli.arch": arch }),
                })
                .pipe(
                  Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })),
                );
              if (createVol.status >= 300) {
                return yield* new ContainerOperationError({
                  operation: "createToolsVolume",
                  detail: `Docker returned HTTP ${createVol.status} creating ${volumeName}.`,
                });
              }
            }

            const { helperId, helperName } = yield* createToolsHelper(conn, arch, volumeName);
            yield* Effect.ensuring(
              Effect.gen(function* () {
                // Verify `.noli-tools-ready` marker written last in the archive: an interrupted prior
                // upload lacks this marker and will be re-uploaded cleanly instead of poisoning reuse.
                if (inspect.status === 200) {
                  const markerCheck = yield* conn
                    .call(
                      "checkToolsReadyMarker",
                      "HEAD",
                      `/containers/${encodeURIComponent(helperId)}/archive?path=${encodeURIComponent(`/tools/${TOOLS_READY_MARKER}`)}`,
                    )
                    .pipe(
                      Effect.mapError(
                        (err) => new ContainerEngineUnavailable({ reason: err.message }),
                      ),
                    );
                  if (markerCheck.status === 200) {
                    verifiedVolumes.add(verifiedKey);
                    return;
                  }
                }

                const bridgeBytes = yield* Effect.tryPromise({
                  try: () => NodeFSP.readFile(bridgePath),
                  catch: (cause) =>
                    new ContainerOperationError({
                      operation: "readBridgeBinary",
                      detail: cause instanceof Error ? cause.message : String(cause),
                    }),
                });
                const entries: Array<{
                  readonly name: string;
                  readonly bytes: Uint8Array;
                  readonly modeOctal?: string;
                }> = [
                  {
                    name: "noli-bridge",
                    bytes: bridgeBytes,
                    modeOctal: CONTAINER_BRIDGE_MODE_OCTAL,
                  },
                ];

                if (claudePath !== null) {
                  const claudeBytes = yield* Effect.tryPromise({
                    try: () => NodeFSP.readFile(claudePath),
                    catch: (cause) =>
                      new ContainerOperationError({
                        operation: "readClaudeBinary",
                        detail: cause instanceof Error ? cause.message : String(cause),
                      }),
                  });
                  entries.push({
                    name: "claude",
                    bytes: claudeBytes,
                    modeOctal: CONTAINER_CLAUDE_MODE_OCTAL,
                  });
                }
                if (codexPath !== null) {
                  const codexBytes = yield* Effect.tryPromise({
                    try: () => NodeFSP.readFile(codexPath),
                    catch: (cause) =>
                      new ContainerOperationError({
                        operation: "readCodexBinary",
                        detail: cause instanceof Error ? cause.message : String(cause),
                      }),
                  });
                  entries.push({
                    name: "codex",
                    bytes: codexBytes,
                    modeOctal: CONTAINER_CODEX_MODE_OCTAL,
                  });
                }
                if (opencodePath !== null) {
                  const opencodeBytes = yield* Effect.tryPromise({
                    try: () => NodeFSP.readFile(opencodePath),
                    catch: (cause) =>
                      new ContainerOperationError({
                        operation: "readOpencodeBinary",
                        detail: cause instanceof Error ? cause.message : String(cause),
                      }),
                  });
                  entries.push({
                    name: "opencode",
                    bytes: opencodeBytes,
                    modeOctal: CONTAINER_OPENCODE_MODE_OCTAL,
                  });
                }
                for (const tool of [
                  {
                    name: "antigravity",
                    path: antigravityPath,
                    modeOctal: CONTAINER_ANTIGRAVITY_MODE_OCTAL,
                  },
                  { name: "sqlite3", path: sqlite3Path, modeOctal: CONTAINER_SQLITE3_MODE_OCTAL },
                  {
                    name: "sftp-server",
                    path: sftpServerPath,
                    modeOctal: CONTAINER_SFTP_SERVER_MODE_OCTAL,
                  },
                ]) {
                  const toolPath = tool.path;
                  if (toolPath === null) continue;
                  const bytes = yield* Effect.tryPromise({
                    try: () => NodeFSP.readFile(toolPath),
                    catch: (cause) =>
                      new ContainerOperationError({
                        operation: "readToolBinary",
                        detail: cause instanceof Error ? cause.message : String(cause),
                      }),
                  });
                  entries.push({ name: tool.name, bytes, modeOctal: tool.modeOctal });
                }
                // Ready marker goes LAST so partial uploads can never look complete.
                entries.push({
                  name: TOOLS_READY_MARKER,
                  bytes: Buffer.from(`${combinedDigest}\n`, "utf8"),
                  modeOctal: CONTAINER_READY_MODE_OCTAL,
                });

                const tarBytes = packExecutableTar(entries);
                const put = yield* conn
                  .call(
                    "uploadToolsArchive",
                    "PUT",
                    `/containers/${encodeURIComponent(helperId)}/archive?path=%2Ftools`,
                    {
                      bytes: tarBytes,
                      contentType: "application/x-tar",
                    },
                  )
                  .pipe(
                    Effect.mapError(
                      (err) => new ContainerEngineUnavailable({ reason: err.message }),
                    ),
                  );
                if (put.status >= 300) {
                  return yield* new ContainerOperationError({
                    operation: "uploadToolsArchive",
                    detail: `Failed to upload tools archive (HTTP ${put.status}).`,
                  });
                }
                verifiedVolumes.add(verifiedKey);
              }),
              conn
                .send(
                  "removeToolsHelper",
                  "DELETE",
                  `/containers/${encodeURIComponent(helperId)}?force=true`,
                )
                .pipe(
                  Effect.ignore,
                  Effect.andThen(
                    Option.isSome(containerStore)
                      ? containerStore.value
                          .removeRuntimeResource({
                            engineId: conn.info.id,
                            kind: "container",
                            name: helperName,
                          })
                          .pipe(Effect.ignore)
                      : Effect.void,
                  ),
                ),
            );

            return { volumeName, arch };
          }),
        );
      }),
    );
  });

  return ContainerToolsVolume.of({
    ensureToolsVolume,
  });
});

export const layer = Layer.effect(ContainerToolsVolume, make);

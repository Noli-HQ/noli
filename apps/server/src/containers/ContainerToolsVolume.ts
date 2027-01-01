// oxlint-disable effecttsgo/node-builtin-import -- computes tool digests, writes POSIX tar archives, and writes 0444 passwd/group files.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import { ContainerEngineUnavailable, ContainerOperationError } from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import type { DockerConnection } from "../docker/DockerEngine.ts";
import {
  dockerHelperArchitecture,
  dockerHelperImageTar,
  dockerLoadedImageId,
} from "../docker/DockerVolumeFiles.ts";
import type * as ContainerPaths from "./ContainerPaths.ts";

const TAR_BLOCK = 512;
const NEVER_STARTED_CMD = "/noli-tools-helper-never-started";

export const CONTAINER_BRIDGE_UID = 65532;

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
  entries: ReadonlyArray<{ readonly name: string; readonly bytes: Uint8Array }>,
): Buffer {
  const parts: Array<Buffer> = [];
  for (const entry of entries) {
    const data = Buffer.from(entry.bytes);
    parts.push(buildUstarHeader(entry.name, data.length, "0000755"), data);
    const pad = (TAR_BLOCK - (data.length % TAR_BLOCK)) % TAR_BLOCK;
    if (pad > 0) parts.push(Buffer.alloc(pad));
  }
  parts.push(Buffer.alloc(TAR_BLOCK * 2));
  return Buffer.concat(parts);
}

export const toolsVolumeName = (arch: "arm64" | "amd64", digestHex: string): string =>
  `noli-tools-linux-${arch}-${digestHex.slice(0, 12)}`;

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
  const passwdPath = paths.passwdPathFor(threadId);
  const groupPath = paths.groupPathFor(threadId);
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
});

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

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const env = yield* HostProcess.Environment;

  const resolveBridgeBinaryPath = Effect.fnUntraced(function* (arch: "arm64" | "amd64") {
    const candidates = [
      env[`NOLI_CONTAINER_BRIDGE_BIN_${arch.toUpperCase()}`]?.trim(),
      env.NOLI_CONTAINER_BRIDGE_BIN?.trim(),
      config.meshHelperPath
        ? NodePath.join(NodePath.dirname(config.meshHelperPath), `noli-bridge-linux-${arch}`)
        : undefined,
      NodePath.join(config.stateDir, "bin", `noli-bridge-linux-${arch}`),
    ].filter((value): value is string => Boolean(value));

    for (const candidate of candidates) {
      const exists = yield* Effect.promise(() =>
        NodeFSP.access(candidate)
          .then(() => true)
          .catch(() => false),
      );
      if (exists) return candidate;
    }
    return yield* new ContainerEngineUnavailable({
      reason: `Linux noli-bridge binary (${arch}) was not found. Build or stage noli-bridge-linux-${arch} (or set NOLI_CONTAINER_BRIDGE_BIN).`,
    });
  });

  const resolveOptionalClaudeBinaryPath = Effect.fnUntraced(function* (arch: "arm64" | "amd64") {
    const candidates = [
      env[`NOLI_CONTAINER_CLAUDE_BIN_${arch.toUpperCase()}`]?.trim(),
      env.NOLI_CONTAINER_CLAUDE_BIN?.trim(),
      NodePath.join(config.stateDir, "bin", `claude-linux-${arch}`),
    ].filter((value): value is string => Boolean(value));
    for (const candidate of candidates) {
      const exists = yield* Effect.promise(() =>
        NodeFSP.access(candidate)
          .then(() => true)
          .catch(() => false),
      );
      if (exists) return candidate;
    }
    return null;
  });

  const ensureToolsVolume = Effect.fn("ContainerToolsVolume.ensureToolsVolume")(function* (
    conn: DockerConnection,
  ) {
    const arch = dockerHelperArchitecture(conn.info.architecture);
    if (arch === null) {
      return yield* new ContainerEngineUnavailable({
        reason: `Unsupported Docker engine architecture for Noli Containers: ${conn.info.architecture}.`,
      });
    }

    const bridgePath = yield* resolveBridgeBinaryPath(arch);
    const claudePath = yield* resolveOptionalClaudeBinaryPath(arch);

    const bridgeBytes = yield* Effect.tryPromise({
      try: () => NodeFSP.readFile(bridgePath),
      catch: (cause) =>
        new ContainerOperationError({
          operation: "readBridgeBinary",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });

    const entries: Array<{ readonly name: string; readonly bytes: Uint8Array }> = [
      { name: "noli-bridge", bytes: bridgeBytes },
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
      entries.push({ name: "claude", bytes: claudeBytes });
    }

    const hash = NodeCrypto.createHash("sha256");
    for (const entry of entries) {
      hash.update(entry.name);
      hash.update("\0");
      hash.update(entry.bytes);
    }
    const volumeName = toolsVolumeName(arch, hash.digest("hex"));

    // Reuse existing content-addressed volume without ever mutating it in place.
    const inspect = yield* conn
      .send("inspectToolsVolume", "GET", `/volumes/${encodeURIComponent(volumeName)}`)
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (inspect.status === 200) {
      return { volumeName, arch };
    }

    const createVol = yield* conn
      .send("createToolsVolume", "POST", "/volumes/create", {
        Name: volumeName,
        Labels: {
          "noli.managed": "tools-volume",
          "noli.arch": arch,
        },
      })
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    if (createVol.status >= 300) {
      return yield* new ContainerOperationError({
        operation: "createToolsVolume",
        detail: `Docker returned HTTP ${createVol.status} creating ${volumeName}.`,
      });
    }

    // Load empty scratch helper image and populate the volume via a never-started container + PUT /archive.
    const loaded = yield* conn
      .call("loadHelperImage", "POST", "/images/load?quiet=1", {
        bytes: dockerHelperImageTar(arch),
        contentType: "application/x-tar",
      })
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    const helperImage = dockerLoadedImageId(loaded.bytes.toString("utf8"));
    if (loaded.status >= 300 || helperImage === null) {
      return yield* new ContainerOperationError({
        operation: "loadHelperImage",
        detail: `Failed to load empty helper image (HTTP ${loaded.status}).`,
      });
    }

    const createdHelper = yield* conn
      .send("createToolsHelper", "POST", "/containers/create", {
        Image: helperImage,
        Cmd: [NEVER_STARTED_CMD],
        Labels: { "noli.managed": "tools-helper" },
        HostConfig: {
          NetworkMode: "none",
          Mounts: [
            {
              Type: "volume",
              Source: volumeName,
              Target: "/tools",
              ReadOnly: false,
            },
          ],
        },
      })
      .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
    const helperId =
      typeof record(createdHelper.body).Id === "string"
        ? (record(createdHelper.body).Id as string)
        : null;
    if (createdHelper.status >= 300 || helperId === null) {
      return yield* new ContainerOperationError({
        operation: "createToolsHelper",
        detail: `Failed to create never-started helper container (HTTP ${createdHelper.status}).`,
      });
    }

    yield* Effect.ensuring(
      Effect.gen(function* () {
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
          .pipe(Effect.mapError((err) => new ContainerEngineUnavailable({ reason: err.message })));
        if (put.status >= 300) {
          return yield* new ContainerOperationError({
            operation: "uploadToolsArchive",
            detail: `Failed to upload tools archive (HTTP ${put.status}).`,
          });
        }
      }),
      conn
        .send(
          "removeToolsHelper",
          "DELETE",
          `/containers/${encodeURIComponent(helperId)}?force=true`,
        )
        .pipe(Effect.ignore),
    );

    return { volumeName, arch };
  });

  return ContainerToolsVolume.of({
    ensureToolsVolume,
  });
});

export const layer = Layer.effect(ContainerToolsVolume, make);

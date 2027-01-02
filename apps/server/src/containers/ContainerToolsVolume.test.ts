import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import type { DockerConnection } from "../docker/DockerEngine.ts";
import type { ContainerEngineProfile } from "./ContainerEnginePolicy.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";

/** The head of a 64-bit arm64 ELF with one program header: `PT_LOAD`, or one naming a loader. */
const elf = (segment: "load" | "interpreter") => {
  const bytes = Buffer.alloc(120);
  bytes.set([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1]);
  bytes.writeUInt16LE(2, 16);
  bytes.writeUInt16LE(183, 18);
  bytes.writeBigUInt64LE(64n, 32);
  bytes.writeUInt16LE(56, 54);
  bytes.writeUInt16LE(1, 56);
  bytes.writeUInt32LE(segment === "load" ? 1 : 3, 64);
  return bytes;
};

const tarNames = (tar: Buffer) => {
  const names: Array<string> = [];
  for (let offset = 0; offset + 512 <= tar.length && tar[offset] !== 0;) {
    const field = (start: number, length: number) =>
      tar
        .subarray(offset + start, offset + start + length)
        .toString("utf8")
        .replace(/\0.*$/, "");
    names.push(`${field(0, 100)} ${field(100, 8)}`);
    offset += 512 + Math.ceil(Number.parseInt(field(124, 12), 8) / 512) * 512;
  }
  return names;
};

const podman: ContainerEngineProfile = {
  family: "podman",
  engineId: "podman:1" as ContainerEngineProfile["engineId"],
  rootless: true,
  keepId: true,
  selinux: "enforcing",
};

/** Populates a tools volume from `env`'s binaries and answers what the engine was sent. */
const populate = Effect.fnUntraced(function* (
  env: (folder: string) => Readonly<Record<string, string>>,
  files: Readonly<Record<string, Uint8Array>>,
  profile?: ContainerEngineProfile,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const folder = yield* fs.makeTempDirectoryScoped({ prefix: "noli-tools-" });
  for (const [name, bytes] of Object.entries({ bridge: Buffer.from("bridge"), ...files })) {
    yield* fs.writeFile(path.join(folder, name), bytes);
  }
  const sent = { helper: null as unknown, tools: [] as ReadonlyArray<string> };
  const connection: Pick<DockerConnection, "info" | "send" | "call" | "containerEngine"> = {
    info: { id: "engine", architecture: "aarch64" } as DockerConnection["info"],
    ...(profile === undefined ? {} : { containerEngine: { kind: "profile", profile } }),
    send: (operation, _method, _path, body) =>
      Effect.sync(() => {
        if (operation === "createToolsHelper") sent.helper = body;
        return operation === "inspectToolsVolume"
          ? { status: 404, body: null }
          : { status: 201, body: { Id: "helper" } };
      }),
    call: (operation, _method, _path, body) =>
      Effect.sync(() => {
        if (operation === "uploadToolsArchive") sent.tools = tarNames(Buffer.from(body!.bytes));
        return {
          status: 200,
          headers: {},
          bytes: Buffer.from(`{"stream":"Loaded image ID: sha256:${"a".repeat(64)}"}`),
        };
      }),
  };
  const { volumeName } = yield* Effect.flatMap(ContainerToolsVolume.ContainerToolsVolume, (tools) =>
    tools.ensureToolsVolume(connection as DockerConnection),
  ).pipe(
    Effect.provide(
      ContainerToolsVolume.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            ServerConfig.layerTest(folder, { prefix: "noli-tools-config-" }),
            Layer.succeed(HostProcess.Environment, {
              NOLI_CONTAINER_BRIDGE_BIN: path.join(folder, "bridge"),
              ...env(folder),
            }),
            Layer.succeed(HostProcess.IsExecutable, false),
          ),
        ),
        Layer.provide(NodeServices.layer),
      ),
    ),
  );
  return { ...sent, volumeName };
});

describe("ContainerToolsVolume", () => {
  it.effect("stages a static sftp-server, and no other kind", () =>
    Effect.gen(function* () {
      const none = yield* populate(() => ({}), {});
      const env = (folder: string) => ({ NOLI_CONTAINER_SFTP_SERVER_BIN: `${folder}/sftp` });
      const staged = yield* populate(env, { sftp: elf("load") });
      expect(none.tools).toEqual(["noli-bridge 0000711", ".noli-tools-ready 0000444"]);
      expect(staged.tools).toEqual([
        "noli-bridge 0000711",
        "sftp-server 0000755",
        ".noli-tools-ready 0000444",
      ]);
      // Volumes are never changed once made, so a new tool has to be a new volume.
      expect(staged.volumeName).not.toBe(none.volumeName);

      // It would need a loader the container's image may not have.
      const dynamic = yield* populate(env, { sftp: elf("interpreter") });
      expect(dynamic.tools).toEqual(none.tools);
      expect(dynamic.volumeName).toBe(none.volumeName);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("writes the tools under the user mapping their containers will have", () =>
    Effect.gen(function* () {
      const onPodman = yield* populate(() => ({}), {}, podman);
      expect(onPodman.helper).toMatchObject({
        HostConfig: { NetworkMode: "none", UsernsMode: "keep-id" },
      });
      const onDocker = yield* populate(() => ({}), {});
      expect(onDocker.helper).not.toHaveProperty("HostConfig.UsernsMode");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});

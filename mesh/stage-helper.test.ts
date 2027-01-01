// oxlint-disable effecttsgo/node-builtin-import -- Exercises real archive extraction, SHA-256 verification, and staged cache directories on disk.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import { afterEach, describe, expect, it } from "vite-plus/test";

import {
  DEFAULT_MESH_RELEASE_PIN,
  isValidMeshReleaseTag,
  meshRegistryForPin,
  resolvePinnedArtifact,
  stageMeshHelper,
  type MeshReleasePin,
} from "./stage-helper.ts";

const temps: Array<string> = [];
afterEach(async () => {
  for (const dir of temps.splice(0)) {
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
});

const sha256 = (bytes: Uint8Array) => NodeCrypto.createHash("sha256").update(bytes).digest("hex");
const octal = (value: number, length: number) => `${value.toString(8).padStart(length - 1, "0")}\0`;

function buildTarGz(
  entries: ReadonlyArray<{ readonly name: string; readonly body: Buffer }>,
): Buffer {
  const blocks: Array<Buffer> = [];
  for (const entry of entries) {
    const header = Buffer.alloc(512);
    header.write(entry.name, 0, 100, "ascii");
    header.write(octal(0o644, 8), 100, 8, "ascii");
    header.write(octal(0, 8), 108, 8, "ascii");
    header.write(octal(0, 8), 116, 8, "ascii");
    header.write(octal(entry.body.length, 12), 124, 12, "ascii");
    header.write(octal(0, 12), 136, 12, "ascii");
    header.write("        ", 148, 8, "ascii");
    header[156] = 48;
    header.write("ustar\0", 257, 6, "ascii");
    header.write("00", 263, 2, "ascii");
    let checksum = 0;
    for (const byte of header) checksum += byte;
    header.write(`${checksum.toString(8).padStart(6, "0")}\0 `, 148, 8, "ascii");
    blocks.push(header, entry.body);
    const pad = (512 - (entry.body.length % 512)) % 512;
    if (pad > 0) blocks.push(Buffer.alloc(pad));
  }
  blocks.push(Buffer.alloc(1024));
  return NodeZlib.gzipSync(Buffer.concat(blocks));
}

function makeFixture(pin: MeshReleasePin, target = "linux-amd64") {
  const executableName = target.startsWith("windows-") ? "noli-mesh.exe" : "noli-mesh";
  const executableBody = Buffer.from(`#!/bin/sh\necho ${pin.version}\n`);
  const licenseBody = Buffer.from("AGPL-3.0-only\n");
  const sbomBody = Buffer.from('{"spdxVersion":"SPDX-2.3"}\n');
  const noticeBody = Buffer.from("Third-party notice\n");
  const archive = buildTarGz([
    { name: executableName, body: executableBody },
    { name: "LICENSE", body: licenseBody },
    { name: "sbom.spdx.json", body: sbomBody },
    { name: "notices/LICENSE", body: noticeBody },
  ]);
  const pinFile = (filename: string, body: Buffer) => ({
    filename,
    sha256: sha256(body),
    size: body.byteLength,
  });
  const contracts = pin.contracts ?? { desktop_ipc: 9, mesh_wire: 1, state: 3 };
  const lock = {
    registry: meshRegistryForPin(pin),
    tag: pin.tag,
    schema_version: 1,
    version: pin.version,
    source_commit: pin.sourceCommit,
    contracts,
    artifacts: [
      {
        target,
        tag: pin.tag,
        schema_version: 1,
        version: pin.version,
        source_commit: pin.sourceCommit,
        contracts,
        archive: pinFile(`noli-mesh-${target}.tar.gz`, archive),
        executable: pinFile(executableName, executableBody),
        license: pinFile("LICENSE", licenseBody),
        sbom: pinFile("sbom.spdx.json", sbomBody),
        notices: [pinFile("notices/LICENSE", noticeBody)],
      },
    ],
  };
  return { archive, lock, executableName };
}

describe("Mesh Core lockfile tooling", () => {
  it("validates stable, nightly, and canary release tags and rejects malformed or cross-channel pins", () => {
    expect(isValidMeshReleaseTag("v0.2.6", "0.2.6")).toBe(true);
    expect(isValidMeshReleaseTag("nightly-20261221.1", "0.2.7-nightly.20261221.1")).toBe(true);
    expect(
      isValidMeshReleaseTag("nightly-0.2.7-nightly.20261221.1", "0.2.7-nightly.20261221.1"),
    ).toBe(true);
    expect(isValidMeshReleaseTag("canary-20261221.1", "0.2.7-canary.20261221.1")).toBe(true);
    expect(isValidMeshReleaseTag("canary-0.2.7-canary.20261221.1", "0.2.7-canary.20261221.1")).toBe(
      true,
    );

    for (const [tag, version] of [
      ["", "0.2.6"],
      ["v0.2.7", "0.2.6"],
      ["nightly-", "0.2.7-nightly.1"],
      ["canary-", "0.2.7-canary.1"],
      ["canary-../escape", "0.2.7-canary.1"],
      ["canary-a/b", "0.2.7-canary.1"],
      ["canary-a..b", "0.2.7-canary.1"],
      ["canary-1", "0.2.7"],
      ["canary-1", "0.2.7-nightly.1"],
      ["nightly-1", "0.2.7-canary.1"],
      ["canary-1", "0.2.7-canary..1"],
      ["canary-1", "0.2.7-canary.01"],
      ["canary-1", "0.2.7-canary.20261221.01"],
      ["qa-0.2.7-nightly.1", "0.2.7-nightly.1"],
    ] as const) {
      expect(isValidMeshReleaseTag(tag, version)).toBe(false);
    }
  });

  it("validates the committed stable mesh-core.lock.json under DEFAULT_MESH_RELEASE_PIN", async () => {
    const raw = await NodeFSP.readFile(
      NodePath.join(import.meta.dirname, "mesh-core.lock.json"),
      "utf8",
    );
    const lock = JSON.parse(raw);
    const artifact = resolvePinnedArtifact(lock, "linux-amd64", DEFAULT_MESH_RELEASE_PIN);
    expect(artifact.tag).toBe(DEFAULT_MESH_RELEASE_PIN.tag);
    expect(artifact.version).toBe(DEFAULT_MESH_RELEASE_PIN.version);
  });

  it.each([
    {
      name: "nightly",
      pin: {
        tag: "nightly-20261221.1",
        version: "0.2.7-nightly.20261221.1",
        sourceCommit: "a".repeat(40),
      },
    },
    {
      name: "canary",
      pin: {
        tag: "canary-0.2.7-canary.20261221.2",
        version: "0.2.7-canary.20261221.2",
        sourceCommit: "b".repeat(40),
      },
    },
  ])(
    "stages and verifies pinned $name prereleases keyed by tag and rejects tampering",
    async ({ pin }) => {
      const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-mesh-stage-"));
      temps.push(root);
      const lockPath = NodePath.join(root, "mesh-core.lock.json");
      const stagedDir = NodePath.join(root, "staged");
      const { archive, lock } = makeFixture(pin, "linux-amd64");
      await NodeFSP.writeFile(lockPath, JSON.stringify(lock, null, 2));

      let fetchCount = 0;
      const fetchImpl: typeof fetch = async (url) => {
        fetchCount++;
        expect(String(url)).toBe(`${meshRegistryForPin(pin)}/noli-mesh-linux-amd64.tar.gz`);
        return new Response(new Uint8Array(archive), {
          status: 200,
          headers: { "content-length": String(archive.byteLength) },
        });
      };

      const stagedPath = await stageMeshHelper("linux-amd64", {
        pin,
        lockPath,
        stagedDir,
        fetchImpl,
      });
      expect(stagedPath).toBe(NodePath.join(stagedDir, pin.tag, "linux-amd64", "noli-mesh"));
      expect(fetchCount).toBe(1);

      // Warm cache hit verifies inventory without downloading again.
      const cachedPath = await stageMeshHelper("linux-amd64", {
        pin,
        lockPath,
        stagedDir,
        fetchImpl,
      });
      expect(cachedPath).toBe(stagedPath);
      expect(fetchCount).toBe(1);

      // Corrupting the cached executable fails closed rather than silently re-downloading.
      await NodeFSP.writeFile(stagedPath, "tampered");
      await expect(
        stageMeshHelper("linux-amd64", { pin, lockPath, stagedDir, fetchImpl }),
      ).rejects.toThrow("integrity mismatch");
      expect(fetchCount).toBe(1);
    },
  );

  it("rejects mismatched artifact tags, registry URLs, source commits, and altered notices", () => {
    const pin: MeshReleasePin = {
      tag: "canary-20261221.3",
      version: "0.2.7-canary.20261221.3",
      sourceCommit: "c".repeat(40),
    };
    const { lock } = makeFixture(pin, "linux-amd64");

    expect(() =>
      resolvePinnedArtifact(
        {
          ...lock,
          artifacts: [{ ...lock.artifacts[0]!, tag: "canary-20261221.99" }],
        },
        "linux-amd64",
        pin,
      ),
    ).toThrow("incompatible release");

    expect(() =>
      resolvePinnedArtifact(
        { ...lock, registry: "https://example.invalid/download/canary-20261221.3" },
        "linux-amd64",
        pin,
      ),
    ).toThrow("Invalid Mesh Core registry pin");

    expect(() =>
      resolvePinnedArtifact({ ...lock, source_commit: "d".repeat(40) }, "linux-amd64", pin),
    ).toThrow("incompatible release");

    expect(() =>
      resolvePinnedArtifact({ ...lock, source_commit: "not-a-full-sha" }, "linux-amd64", {
        ...pin,
        sourceCommit: "not-a-full-sha",
      }),
    ).toThrow("incompatible release");

    expect(() =>
      resolvePinnedArtifact(
        {
          ...lock,
          artifacts: [
            {
              ...lock.artifacts[0]!,
              notices: [{ ...lock.artifacts[0]!.notices[0]!, filename: "../escape" }],
            },
          ],
        },
        "linux-amd64",
        pin,
      ),
    ).toThrow("Invalid Mesh Core artifact inventory");
  });
});

// oxlint-disable effecttsgo/node-builtin-import -- Exercises real archive extraction, SHA-256 verification, and staged cache directories on disk.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import { afterEach, describe, expect, it } from "vite-plus/test";

import {
  DEFAULT_BROKER_RELEASE_PIN,
  brokerRegistryForPin,
  isValidBrokerReleaseTag,
  resolvePinnedBrokerArtifact,
  stageBrokerBinary,
  type BrokerLock,
  type BrokerReleasePin,
} from "./stage-broker.ts";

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

describe("containers/stage-broker", () => {
  it("validates the committed container-broker.lock.json across all 8 artifacts", async () => {
    const lock: BrokerLock = JSON.parse(
      await NodeFSP.readFile(
        NodePath.join(import.meta.dirname, "container-broker.lock.json"),
        "utf8",
      ),
    );
    const hostTargets = [
      "darwin-arm64",
      "darwin-amd64",
      "linux-arm64",
      "linux-amd64",
      "windows-arm64",
      "windows-amd64",
    ];
    for (const target of hostTargets) {
      const artifact = resolvePinnedBrokerArtifact(
        lock,
        "noli-container-broker",
        target,
        DEFAULT_BROKER_RELEASE_PIN,
      );
      expect(artifact.id).toBe(`noli-container-broker-${target}`);
    }
    for (const target of ["linux-arm64", "linux-amd64"]) {
      const artifact = resolvePinnedBrokerArtifact(
        lock,
        "noli-bridge",
        target,
        DEFAULT_BROKER_RELEASE_PIN,
      );
      expect(artifact.id).toBe(`noli-bridge-${target}`);
    }
  });

  it("validates stable and prerelease channel tags", () => {
    expect(isValidBrokerReleaseTag("v0.0.0", "0.0.0")).toBe(true);
    expect(
      isValidBrokerReleaseTag("nightly-0.0.0-nightly.20270101.1", "0.0.0-nightly.20270101.1"),
    ).toBe(true);
    expect(
      isValidBrokerReleaseTag("canary-0.0.0-canary.20270101.1", "0.0.0-canary.20270101.1"),
    ).toBe(true);
    expect(
      isValidBrokerReleaseTag("nightly-0.0.0-canary.20270101.1", "0.0.0-canary.20270101.1"),
    ).toBe(false);
    expect(isValidBrokerReleaseTag("../v0.0.0", "0.0.0")).toBe(false);
  });

  it("verifies downloaded archives in memory and fails closed on cached tampering", async () => {
    const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-stage-broker-"));
    temps.push(root);
    const exeBytes = Buffer.from("#!/bin/sh\necho ok\n");
    const licenseBytes = Buffer.from("MIT\n");
    const noticeBytes = Buffer.from("go-license\n");
    const archiveBytes = buildTarGz([
      { name: "noli-bridge", body: exeBytes },
      { name: "LICENSE", body: licenseBytes },
      { name: "notices/GO-LICENSE", body: noticeBytes },
    ]);
    const pin: BrokerReleasePin = {
      tag: "v0.0.0",
      version: "0.0.0",
      sourceCommit: "a".repeat(40),
      contracts: { bridge_protocol: 1 },
    };
    const lock: BrokerLock = {
      registry: brokerRegistryForPin(pin),
      manifest_sha256: "b".repeat(64),
      repository: "Noli-HQ/container-broker",
      schema_version: 1,
      tag: pin.tag,
      version: pin.version,
      source_commit: pin.sourceCommit,
      contracts: { bridge_protocol: 1 },
      artifacts: [
        {
          id: "noli-bridge-linux-arm64",
          binary: "noli-bridge",
          target: "linux-arm64",
          goos: "linux",
          goarch: "arm64",
          archive: {
            filename: "noli-bridge-linux-arm64.tar.gz",
            sha256: sha256(archiveBytes),
            size: archiveBytes.byteLength,
          },
          executable: {
            filename: "noli-bridge",
            sha256: sha256(exeBytes),
            size: exeBytes.byteLength,
          },
          license: {
            filename: "LICENSE",
            sha256: sha256(licenseBytes),
            size: licenseBytes.byteLength,
          },
          notices: [
            {
              filename: "notices/GO-LICENSE",
              sha256: sha256(noticeBytes),
              size: noticeBytes.byteLength,
            },
          ],
        },
      ],
    };
    const lockPath = NodePath.join(root, "container-broker.lock.json");
    const stagedDir = NodePath.join(root, "staged");
    await NodeFSP.writeFile(lockPath, JSON.stringify(lock));

    let fetches = 0;
    const fakeFetch: typeof fetch = async () => {
      fetches += 1;
      return new Response(new Uint8Array(archiveBytes), {
        status: 200,
        headers: { "content-length": String(archiveBytes.byteLength) },
      });
    };

    const staged = await stageBrokerBinary("noli-bridge", "linux-arm64", {
      pin,
      lockPath,
      stagedDir,
      fetchImpl: fakeFetch,
    });
    expect(fetches).toBe(1);
    expect(await NodeFSP.readFile(staged)).toEqual(exeBytes);

    // Second call uses verified cache without re-fetching.
    await stageBrokerBinary("noli-bridge", "linux-arm64", {
      pin,
      lockPath,
      stagedDir,
      fetchImpl: fakeFetch,
    });
    expect(fetches).toBe(1);

    // Tampered cache fails closed.
    await NodeFSP.writeFile(staged, Buffer.from("#!/bin/sh\necho NO\n"));
    await expect(
      stageBrokerBinary("noli-bridge", "linux-arm64", {
        pin,
        lockPath,
        stagedDir,
        fetchImpl: fakeFetch,
      }),
    ).rejects.toThrow(/integrity mismatch/i);
  });
});

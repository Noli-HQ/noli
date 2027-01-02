/// <reference types="node" />
// Stages the pinned Noli Container Broker and Linux noli-bridge binaries. Mirrors
// mesh/stage-helper.ts: the lock file is the trust root, every byte is verified in memory
// before writing to disk, and a corrupt cache fails closed rather than fetching unpinned bytes.
// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-console -- Standalone build script with no Effect runtime.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

export interface PinnedFile {
  readonly filename: string;
  readonly sha256: string;
  readonly size: number;
}

export interface BrokerContracts {
  readonly bridge_protocol: number;
}

export type BrokerBinaryKind = "noli-container-broker" | "noli-bridge";

export interface BrokerArtifact {
  readonly id: string;
  readonly binary: BrokerBinaryKind;
  readonly target: string;
  readonly goos: string;
  readonly goarch: string;
  readonly archive: PinnedFile;
  readonly executable: PinnedFile;
  readonly license: PinnedFile;
  readonly notices: ReadonlyArray<PinnedFile>;
}

export interface BrokerLock {
  readonly registry: string;
  readonly manifest_sha256: string;
  readonly repository: string;
  readonly schema_version: number;
  readonly tag: string;
  readonly version: string;
  readonly source_commit: string;
  readonly contracts: BrokerContracts;
  readonly artifacts: ReadonlyArray<BrokerArtifact>;
}

export interface BrokerReleasePin {
  readonly tag: string;
  readonly version: string;
  readonly sourceCommit: string;
  readonly manifestSha256?: string;
  readonly registryBase?: string;
  readonly contracts?: BrokerContracts;
}

const DEFAULT_REGISTRY_BASE = "https://github.com/Noli-HQ/container-broker/releases/download";
const DEFAULT_CONTRACTS: BrokerContracts = {
  bridge_protocol: 2,
};

export const DEFAULT_BROKER_RELEASE_PIN: BrokerReleasePin = {
  tag: "canary-0.0.0-canary.20270102.1",
  version: "0.0.0-canary.20270102.1",
  sourceCommit: "7efa7b82caadf1bd1243f19fbaee6d42ed71f590",
  manifestSha256: "1f683db25bda2d0d14c4d3ca9383fadc699358964f24f96ea965febeb0f5aba5",
  registryBase: DEFAULT_REGISTRY_BASE,
  contracts: DEFAULT_CONTRACTS,
};

const containersDirectory = import.meta.dirname;
const stagedDirectory = NodePath.join(containersDirectory, "staged");

const STABLE_VERSION_PATTERN = /^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$/;
const PRERELEASE_TAG_PATTERN = /^(nightly|canary)-([0-9A-Za-z][0-9A-Za-z._-]*)$/;
const PRERELEASE_IDENTIFIER_PATTERN = /^(?:0|[1-9][0-9]*|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)$/;
const SOURCE_COMMIT_PATTERN = /^[a-f0-9]{40}$/;
const TARGET_PATTERN = /^[a-z0-9]+-[a-z0-9]+$/;

export function isValidBrokerReleaseTag(tag: string, version: string): boolean {
  if (!tag || !version || tag.includes("..")) return false;
  if (STABLE_VERSION_PATTERN.test(version)) {
    return tag === `v${version}`;
  }
  const tagMatch = PRERELEASE_TAG_PATTERN.exec(tag);
  if (!tagMatch) return false;
  const channel = tagMatch[1]!;
  const dashIndex = version.indexOf("-");
  if (dashIndex <= 0) return false;
  const core = version.slice(0, dashIndex);
  const prerelease = version.slice(dashIndex + 1);
  if (!STABLE_VERSION_PATTERN.test(core)) return false;
  const identifiers = prerelease.split(".");
  if (identifiers.some((part) => !PRERELEASE_IDENTIFIER_PATTERN.test(part))) return false;
  return prerelease === channel || prerelease.startsWith(`${channel}.`);
}

export function brokerRegistryForPin(pin: BrokerReleasePin): string {
  if (!isValidBrokerReleaseTag(pin.tag, pin.version)) {
    throw new Error(
      `Invalid container-broker release tag/version pin: ${pin.tag} (${pin.version})`,
    );
  }
  const base = (pin.registryBase ?? DEFAULT_REGISTRY_BASE).replace(/\/+$/, "");
  return `${base}/${pin.tag}`;
}

const inventory = (artifact: BrokerArtifact): ReadonlyArray<PinnedFile> => [
  artifact.executable,
  artifact.license,
  ...artifact.notices,
];

const safeMember = (filename: string) =>
  /^[\x21-\x7e]+$/.test(filename) &&
  !filename.includes("\\") &&
  !filename.includes(":") &&
  filename.split("/").every((part) => part !== "" && part !== "." && part !== "..");

function validateLockRelease(lock: BrokerLock, pin: BrokerReleasePin) {
  const contracts = pin.contracts ?? DEFAULT_CONTRACTS;
  if (
    !SOURCE_COMMIT_PATTERN.test(pin.sourceCommit) ||
    lock.schema_version !== 1 ||
    lock.repository !== "Noli-HQ/container-broker" ||
    lock.tag !== pin.tag ||
    lock.version !== pin.version ||
    lock.source_commit !== pin.sourceCommit ||
    lock.contracts?.bridge_protocol !== contracts.bridge_protocol ||
    !/^[a-f0-9]{64}$/.test(lock.manifest_sha256) ||
    (pin.manifestSha256 !== undefined && lock.manifest_sha256 !== pin.manifestSha256)
  ) {
    throw new Error("Container Broker lock has an incompatible release or contract");
  }
}

export function resolvePinnedBrokerArtifact(
  lock: BrokerLock,
  binary: BrokerBinaryKind,
  target: string,
  pin: BrokerReleasePin = DEFAULT_BROKER_RELEASE_PIN,
): BrokerArtifact {
  if (!TARGET_PATTERN.test(target)) {
    throw new Error(`Invalid Container Broker target: ${target}`);
  }
  const expectedRegistry = brokerRegistryForPin(pin);
  validateLockRelease(lock, pin);
  if (lock.registry !== expectedRegistry || !Array.isArray(lock.artifacts)) {
    throw new Error("Invalid Container Broker registry pin");
  }
  const expectedId = `${binary}-${target}`;
  const matches = lock.artifacts.filter(
    (artifact) => artifact.binary === binary && artifact.target === target,
  );
  const artifact = matches[0];
  if (matches.length !== 1 || artifact === undefined) {
    throw new Error(`No unique pinned Container Broker artifact for ${expectedId}`);
  }
  const executable =
    binary === "noli-container-broker" && target.startsWith("windows-") ? `${binary}.exe` : binary;
  if (
    artifact.id !== expectedId ||
    `${artifact.goos}-${artifact.goarch}` !== target ||
    (binary === "noli-bridge" && artifact.goos !== "linux") ||
    artifact.archive.filename !== `${expectedId}.tar.gz` ||
    artifact.executable.filename !== executable ||
    artifact.license.filename !== "LICENSE" ||
    !Array.isArray(artifact.notices) ||
    artifact.notices.length === 0 ||
    artifact.notices.some((file: PinnedFile) => !file.filename.startsWith("notices/"))
  ) {
    throw new Error(`Invalid Container Broker artifact inventory for ${expectedId}`);
  }
  const files = [artifact.archive, ...inventory(artifact)];
  if (
    new Set(files.map((file) => file.filename)).size !== files.length ||
    files.some(
      (file) =>
        !safeMember(file.filename) ||
        !/^[a-f0-9]{64}$/.test(file.sha256) ||
        !Number.isSafeInteger(file.size) ||
        file.size <= 0,
    )
  ) {
    throw new Error(`Invalid Container Broker file pin for ${expectedId}`);
  }
  return artifact;
}

function verifyBytes(bytes: Uint8Array, file: PinnedFile) {
  if (
    bytes.byteLength !== file.size ||
    NodeCrypto.createHash("sha256").update(bytes).digest("hex") !== file.sha256
  ) {
    throw new Error(`Container Broker integrity mismatch: ${file.filename}`);
  }
}

async function exists(path: string): Promise<boolean> {
  try {
    await NodeFSP.lstat(path);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
}

async function regularFile(path: string): Promise<Buffer> {
  if (!(await NodeFSP.lstat(path)).isFile()) {
    throw new Error(`Container Broker cache contains a non-regular file: ${path}`);
  }
  return NodeFSP.readFile(path);
}

async function verifyCache(directory: string, artifact: BrokerArtifact) {
  if (!(await NodeFSP.lstat(directory)).isDirectory()) {
    throw new Error("Container Broker cache is not a regular directory");
  }
  const expected = new Map(
    [artifact.archive, ...inventory(artifact)].map((file) => [file.filename, file]),
  );
  const directories = new Set<string>();
  for (const filename of expected.keys()) {
    const parts = filename.split("/");
    for (let i = 1; i < parts.length; i++) directories.add(parts.slice(0, i).join("/"));
  }
  const walk = async (prefix: string) => {
    for (const entry of await NodeFSP.readdir(NodePath.resolve(directory, prefix), {
      withFileTypes: true,
    })) {
      const filename = prefix ? `${prefix}/${entry.name}` : entry.name;
      const file = expected.get(filename);
      if (entry.isDirectory() && directories.delete(filename)) await walk(filename);
      else if (entry.isFile() && file !== undefined) {
        verifyBytes(await regularFile(NodePath.resolve(directory, filename)), file);
        expected.delete(filename);
      } else throw new Error(`Unexpected Container Broker cache member: ${filename}`);
    }
  };
  await walk("");
  if (expected.size || directories.size) {
    throw new Error("Container Broker cache inventory is incomplete");
  }
  if (
    // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone build script has no Effect runtime.
    process.platform !== "win32" &&
    ((await NodeFSP.lstat(NodePath.resolve(directory, artifact.executable.filename))).mode &
      0o100) !==
      0o100
  ) {
    throw new Error("Container Broker cached executable lost execute permissions");
  }
}

async function boundedBody(body: ReadableStream<Uint8Array>, size: number): Promise<Buffer> {
  const reader = body.getReader();
  const bytes = Buffer.alloc(size);
  let offset = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      if (offset + value.byteLength > size) {
        throw new Error("Container Broker archive exceeds pinned size");
      }
      bytes.set(value, offset);
      offset += value.byteLength;
    }
    return bytes.subarray(0, offset);
  } catch {
    throw new Error("Container Broker archive download failed or exceeded pinned size");
  } finally {
    await reader.cancel().catch(() => {});
  }
}

async function download(
  artifact: BrokerArtifact,
  registryUrl: string,
  fetchImpl: typeof fetch = fetch,
): Promise<Buffer> {
  let url = new URL(`${registryUrl}/${artifact.archive.filename}`);
  const signal = AbortSignal.timeout(120_000);
  for (let redirects = 0; ; redirects++) {
    if (url.protocol !== "https:" || url.username || url.password) {
      throw new Error("Container Broker download requires an anonymous HTTPS URL");
    }
    let response: Response;
    try {
      response = await fetchImpl(url.href, { credentials: "omit", redirect: "manual", signal });
    } catch {
      throw new Error("Container Broker registry request failed");
    }
    if ([301, 302, 303, 307, 308].includes(response.status)) {
      await response.body?.cancel();
      if (redirects >= 5) throw new Error("Container Broker download exceeded redirect limit");
      const location = response.headers.get("location");
      if (!location) throw new Error("Container Broker download redirect has no location");
      url = new URL(location, url);
      continue;
    }
    if (response.status !== 200) {
      await response.body?.cancel();
      throw new Error(`Container Broker registry returned HTTP ${response.status}`);
    }
    const length = response.headers.get("content-length");
    if (length !== null && Number(length) !== artifact.archive.size) {
      await response.body?.cancel();
      throw new Error("Container Broker archive size mismatch");
    }
    if (!response.body) throw new Error("Container Broker registry returned an empty response");
    return boundedBody(response.body, artifact.archive.size);
  }
}

function tarText(header: Buffer, start: number, length: number): string {
  const field = header.subarray(start, start + length);
  const zero = field.indexOf(0);
  const bytes = zero < 0 ? field : field.subarray(0, zero);
  if (zero >= 0 && field.subarray(zero).some((byte) => byte !== 0)) {
    throw new Error("Invalid Container Broker tar text field");
  }
  if (bytes.some((byte) => byte < 0x20 || byte > 0x7e)) {
    throw new Error("Invalid Container Broker tar filename encoding");
  }
  return bytes.toString("ascii");
}

function tarOctal(header: Buffer, start: number, length: number): number {
  const field = header.subarray(start, start + length).toString("ascii");
  if (!/^[0-7]+[\0 ]*$/.test(field)) throw new Error("Invalid Container Broker tar numeric field");
  const value = Number.parseInt(field, 8);
  if (!Number.isSafeInteger(value)) throw new Error("Oversized Container Broker tar member");
  return value;
}

/** Parses and verifies the whole archive in memory; tar never touches the filesystem. */
function archiveFiles(archive: Buffer, artifact: BrokerArtifact): Map<string, Buffer> {
  verifyBytes(archive, artifact.archive);
  const files = inventory(artifact);
  const maxOutputLength =
    files.reduce((size, file) => size + Math.ceil(file.size / 512) * 512 + 512, 0) + 1024 * 1024;
  const tar = NodeZlib.gunzipSync(archive, { maxOutputLength });
  if (tar.length % 512 !== 0) throw new Error("Invalid Container Broker tar alignment");
  const expected = new Map(files.map((file) => [file.filename, file]));
  const result = new Map<string, Buffer>();
  let offset = 0;
  while (offset + 512 <= tar.length) {
    const header = tar.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) break;
    const checksum = tarOctal(header, 148, 8);
    const actual = header.reduce(
      (sum, byte, index) => sum + (index >= 148 && index < 156 ? 32 : byte),
      0,
    );
    if (
      actual !== checksum ||
      !header.subarray(257, 265).equals(Buffer.from([117, 115, 116, 97, 114, 0, 48, 48]))
    ) {
      throw new Error("Invalid Container Broker tar header");
    }
    if (header[156] !== 48 && header[156] !== 0) {
      throw new Error("Container Broker tar contains a non-regular member");
    }
    if (tarText(header, 157, 100)) throw new Error("Container Broker tar contains a link target");
    const name = tarText(header, 0, 100);
    const prefix = tarText(header, 345, 155);
    const filename = prefix ? `${prefix}/${name}` : name;
    const file = expected.get(filename);
    if (!safeMember(filename) || !file || result.has(filename)) {
      throw new Error(`Unexpected Container Broker archive member: ${filename}`);
    }
    const size = tarOctal(header, 124, 12);
    if (size !== file.size || offset + 512 + size > tar.length) {
      throw new Error(`Invalid Container Broker member size: ${filename}`);
    }
    const bytes = tar.subarray(offset + 512, offset + 512 + size);
    verifyBytes(bytes, file);
    result.set(filename, bytes);
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  if (
    result.size !== expected.size ||
    tar.length - offset < 1024 ||
    tar.subarray(offset).some((byte) => byte !== 0)
  ) {
    throw new Error("Container Broker archive inventory or terminator is invalid");
  }
  return result;
}

export function hostBrokerTarget(): string {
  const targets: Record<string, string> = {
    "darwin/arm64": "darwin-arm64",
    "darwin/x64": "darwin-amd64",
    "linux/x64": "linux-amd64",
    "linux/arm64": "linux-arm64",
    "win32/x64": "windows-amd64",
    "win32/arm64": "windows-arm64",
  };
  // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone build script has no Effect runtime.
  const target = targets[`${process.platform}/${process.arch}`];
  if (!target) {
    // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone build script has no Effect runtime.
    throw new Error(`Unsupported Container Broker target: ${process.platform}/${process.arch}`);
  }
  return target;
}

export interface StageBrokerOptions {
  readonly pin?: BrokerReleasePin;
  readonly lockPath?: string;
  readonly stagedDir?: string;
  readonly fetchImpl?: typeof fetch;
}

export async function stageBrokerBinary(
  binary: BrokerBinaryKind,
  target: string,
  options: StageBrokerOptions = {},
): Promise<string> {
  const pin = options.pin ?? DEFAULT_BROKER_RELEASE_PIN;
  const lockPath =
    options.lockPath ?? NodePath.join(containersDirectory, "container-broker.lock.json");
  const stagedRoot = options.stagedDir ?? stagedDirectory;
  const registryUrl = brokerRegistryForPin(pin);
  const lock: BrokerLock = JSON.parse(await NodeFSP.readFile(lockPath, "utf8"));
  const artifact = resolvePinnedBrokerArtifact(lock, binary, target, pin);
  const artifactDirectory = NodePath.join(stagedRoot, pin.tag, artifact.id);
  if (await exists(artifactDirectory)) {
    await verifyCache(artifactDirectory, artifact);
  } else {
    const archive = await download(artifact, registryUrl, options.fetchImpl);
    const files = archiveFiles(archive, artifact);
    const parent = NodePath.dirname(artifactDirectory);
    await NodeFSP.mkdir(parent, { recursive: true });
    const temporary = await NodeFSP.mkdtemp(NodePath.join(parent, `.${artifact.id}-`));
    try {
      await NodeFSP.writeFile(NodePath.join(temporary, artifact.archive.filename), archive, {
        flag: "wx",
        mode: 0o644,
      });
      for (const [filename, bytes] of files) {
        const destination = NodePath.join(temporary, filename);
        const isExecutable = filename === artifact.executable.filename;
        await NodeFSP.mkdir(NodePath.dirname(destination), { recursive: true });
        await NodeFSP.writeFile(destination, bytes, {
          flag: "wx",
          mode: isExecutable ? 0o755 : 0o644,
        });
        // Explicit chmod ensures restrictive POSIX umasks (e.g. 0077) do not strip execute bits.
        // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone build script has no Effect runtime.
        if (isExecutable && process.platform !== "win32") {
          await NodeFSP.chmod(destination, 0o755);
        }
      }
      await verifyCache(temporary, artifact);
      try {
        await NodeFSP.rename(temporary, artifactDirectory);
      } catch (error) {
        if (!(await exists(artifactDirectory))) throw error;
        await verifyCache(artifactDirectory, artifact);
      }
    } finally {
      await NodeFSP.rm(temporary, { recursive: true, force: true });
    }
  }
  return NodePath.join(artifactDirectory, artifact.executable.filename);
}

export interface StagedContainerBinaries {
  readonly broker: string;
  readonly bridgeLinuxArm64: string;
  readonly bridgeLinuxAmd64: string;
}

export async function stageContainerBinaries(
  target = hostBrokerTarget(),
  options: StageBrokerOptions = {},
): Promise<StagedContainerBinaries> {
  const results = await Promise.allSettled([
    stageBrokerBinary("noli-container-broker", target, options),
    stageBrokerBinary("noli-bridge", "linux-arm64", options),
    stageBrokerBinary("noli-bridge", "linux-amd64", options),
  ]);
  for (const result of results) {
    if (result.status === "rejected") {
      throw result.reason;
    }
  }
  return {
    broker: (results[0] as PromiseFulfilledResult<string>).value,
    bridgeLinuxArm64: (results[1] as PromiseFulfilledResult<string>).value,
    bridgeLinuxAmd64: (results[2] as PromiseFulfilledResult<string>).value,
  };
}

export interface PublishLinkOptions {
  readonly platform?: NodeJS.Platform;
  readonly symlinkImpl?: typeof NodeFSP.symlink;
  readonly linkImpl?: typeof NodeFSP.link;
  readonly copyFileImpl?: typeof NodeFSP.copyFile;
}

/**
 * Atomically publishes `linkPath` pointing to `targetPath` via a sibling temp path + rename so an
 * interrupted publish never deletes a previously working binary. Falls back to hardlink/copy on
 * Windows (or EPERM) where unprivileged file symlinks are disallowed.
 */
export async function publishStagedLink(
  linkPath: string,
  targetPath: string,
  options: PublishLinkOptions = {},
): Promise<void> {
  // oxlint-disable-next-line noli/no-global-process-runtime -- Standalone build script has no Effect runtime.
  const platform = options.platform ?? process.platform;
  const symlinkImpl = options.symlinkImpl ?? NodeFSP.symlink;
  const linkImpl = options.linkImpl ?? NodeFSP.link;
  const copyFileImpl = options.copyFileImpl ?? NodeFSP.copyFile;
  const directory = NodePath.dirname(linkPath);
  const baseName = NodePath.basename(linkPath);
  const tempPath = NodePath.join(directory, `.${baseName}.${NodeCrypto.randomUUID()}.tmp`);

  await NodeFSP.mkdir(directory, { recursive: true });
  try {
    if (platform === "win32") {
      try {
        await linkImpl(targetPath, tempPath);
      } catch {
        await copyFileImpl(targetPath, tempPath);
      }
    } else {
      try {
        await symlinkImpl(NodePath.relative(directory, targetPath), tempPath);
      } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        if (code !== "EPERM" && code !== "EACCES") throw error;
        try {
          await linkImpl(targetPath, tempPath);
        } catch {
          await copyFileImpl(targetPath, tempPath);
        }
      }
    }
    await NodeFSP.rename(tempPath, linkPath);
  } finally {
    // Also cleans up tempPath when POSIX rename(2) is a no-op between hardlinks to the same inode.
    await NodeFSP.rm(tempPath, { force: true }).catch(() => {});
  }
}

function tryHostBrokerTarget(): string | null {
  try {
    return hostBrokerTarget();
  } catch {
    return null;
  }
}

if (import.meta.main) {
  const requestedTarget = process.argv[2];
  const hostTarget = requestedTarget ? tryHostBrokerTarget() : hostBrokerTarget();
  const target = requestedTarget ?? hostTarget!;
  const staged = await stageContainerBinaries(target);
  const bridgeArm64Link = NodePath.join(stagedDirectory, "noli-bridge-linux-arm64");
  const bridgeAmd64Link = NodePath.join(stagedDirectory, "noli-bridge-linux-amd64");
  await publishStagedLink(bridgeArm64Link, staged.bridgeLinuxArm64);
  await publishStagedLink(bridgeAmd64Link, staged.bridgeLinuxAmd64);
  if (hostTarget !== null && target === hostTarget) {
    const brokerLink = NodePath.join(stagedDirectory, NodePath.basename(staged.broker));
    await publishStagedLink(brokerLink, staged.broker);
    console.log(brokerLink);
  } else {
    console.log(staged.broker);
  }
  console.log(bridgeArm64Link);
  console.log(bridgeAmd64Link);
}

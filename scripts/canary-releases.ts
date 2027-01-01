#!/usr/bin/env node
// oxlint-disable effecttsgo/node-builtin-import -- Standalone GitHub Actions helper with zero third-party dependencies.
import * as NodeFS from "node:fs";

export interface GithubReleaseSummary {
  readonly tag_name?: unknown;
  readonly draft?: unknown;
  readonly prerelease?: unknown;
  readonly published_at?: unknown;
  readonly created_at?: unknown;
  readonly assets?: ReadonlyArray<{ readonly name?: unknown }> | undefined;
}

const CANARY_VERSION_RE =
  /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-canary\.([1-9][0-9]{7})\.(0|[1-9][0-9]*)$/;
const MANIFEST_ASSET = "noli-updater.json";

export type CanaryVersionParts = readonly [number, number, number, number, number];

export function parseCanaryVersion(version: string): CanaryVersionParts | null {
  const match = CANARY_VERSION_RE.exec(version);
  if (!match) return null;
  return [Number(match[1]), Number(match[2]), Number(match[3]), Number(match[4]), Number(match[5])];
}

export function compareCanaryVersions(a: CanaryVersionParts, b: CanaryVersionParts): number {
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return a[i]! - b[i]!;
  }
  return 0;
}

/**
 * Parses `gh api --paginate --slurp` output (an array of page arrays) or a single JSON release
 * array. Fails closed on empty or malformed input so an API error can never masquerade as "no
 * prior releases".
 */
export function parseSlurpedReleasePages(raw: string): ReadonlyArray<GithubReleaseSummary> {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    throw new Error("Empty GitHub releases response; refusing to continue.");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (error) {
    throw new Error(
      `Invalid GitHub releases JSON: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
  if (!Array.isArray(parsed)) {
    throw new Error("Expected a JSON array of GitHub releases or paginated release pages.");
  }
  const flattened: Array<GithubReleaseSummary> = [];
  for (const entry of parsed) {
    if (Array.isArray(entry)) {
      for (const item of entry) {
        if (item === null || typeof item !== "object" || Array.isArray(item)) {
          throw new Error("Unexpected entry in GitHub releases payload.");
        }
        flattened.push(item as GithubReleaseSummary);
      }
    } else if (entry !== null && typeof entry === "object") {
      flattened.push(entry as GithubReleaseSummary);
    } else {
      throw new Error("Unexpected entry in GitHub releases payload.");
    }
  }
  return flattened;
}

/**
 * True only for published canonical Canary prereleases (`canary-X.Y.Z-canary.YYYYMMDD.N`) that
 * carry the signed updater manifest. Unrelated `canary-*` prereleases are ignored by both the
 * monotonicity guard and retention pruning.
 */
export function isCanonicalSignedCanaryRelease(
  release: GithubReleaseSummary,
): release is GithubReleaseSummary & { readonly tag_name: string } {
  if (release.draft !== false || release.prerelease !== true) return false;
  if (typeof release.tag_name !== "string" || !release.tag_name.startsWith("canary-")) return false;
  const version = release.tag_name.slice("canary-".length);
  if (parseCanaryVersion(version) === null) return false;
  return (
    Array.isArray(release.assets) &&
    release.assets.some((asset) => asset !== null && asset?.name === MANIFEST_ASSET)
  );
}

export function assertMonotonicCanaryVersion(
  nextVersion: string,
  releases: ReadonlyArray<GithubReleaseSummary>,
): void {
  const nextParts = parseCanaryVersion(nextVersion);
  if (nextParts === null) {
    throw new Error(`Invalid Canary version: ${nextVersion}`);
  }
  let highestVersion: string | null = null;
  let highestParts: CanaryVersionParts | null = null;
  for (const release of releases) {
    if (!isCanonicalSignedCanaryRelease(release)) continue;
    const version = release.tag_name.slice("canary-".length);
    const parts = parseCanaryVersion(version);
    if (parts === null) continue;
    if (highestParts === null || compareCanaryVersions(parts, highestParts) > 0) {
      highestVersion = version;
      highestParts = parts;
    }
  }
  if (highestParts !== null && compareCanaryVersions(nextParts, highestParts) <= 0) {
    throw new Error(
      `Refusing Canary ${nextVersion}: signed Canary ${highestVersion} is already published and clients only offer strictly higher versions.`,
    );
  }
}

function releaseTimestampMs(release: GithubReleaseSummary): number {
  for (const candidate of [release.published_at, release.created_at]) {
    if (typeof candidate === "string" && candidate.length > 0) {
      const parsed = Date.parse(candidate);
      if (!Number.isNaN(parsed)) return parsed;
    }
  }
  return 0;
}

export function selectCanaryTagsToPrune(
  releases: ReadonlyArray<GithubReleaseSummary>,
  currentTag: string,
  keep: number,
): ReadonlyArray<string> {
  if (!Number.isInteger(keep) || keep < 1) {
    throw new Error(`Invalid retention count: ${String(keep)}`);
  }
  const canonicalOthers = releases
    .filter(isCanonicalSignedCanaryRelease)
    .filter((release) => release.tag_name !== currentTag)
    .toSorted((left, right) => {
      const timeDiff = releaseTimestampMs(right) - releaseTimestampMs(left);
      if (timeDiff !== 0) return timeDiff;
      const leftParts = parseCanaryVersion(left.tag_name.slice("canary-".length))!;
      const rightParts = parseCanaryVersion(right.tag_name.slice("canary-".length))!;
      return compareCanaryVersions(rightParts, leftParts);
    });
  return canonicalOthers.slice(Math.max(0, keep - 1)).map((release) => release.tag_name);
}

export function runCanaryReleasesCli(args: ReadonlyArray<string>, stdinText: string): string {
  const [command, ...rest] = args;
  const releases = parseSlurpedReleasePages(stdinText);
  if (command === "check-monotonic") {
    const [version] = rest;
    if (!version) throw new Error("Usage: canary-releases.ts check-monotonic <version>");
    assertMonotonicCanaryVersion(version, releases);
    return "";
  }
  if (command === "prune-tags") {
    const [currentTag, rawKeep] = rest;
    if (!currentTag || !rawKeep) {
      throw new Error("Usage: canary-releases.ts prune-tags <currentTag> <keep>");
    }
    const tags = selectCanaryTagsToPrune(releases, currentTag, Number(rawKeep));
    return tags.length === 0 ? "" : `${tags.join("\n")}\n`;
  }
  throw new Error(`Unknown command: ${command ?? "(missing)"}`);
}

if (import.meta.main) {
  try {
    const output = runCanaryReleasesCli(process.argv.slice(2), NodeFS.readFileSync(0, "utf8"));
    if (output.length > 0) process.stdout.write(output);
  } catch (error) {
    process.stderr.write(
      `canary-releases: ${error instanceof Error ? error.message : String(error)}\n`,
    );
    process.exitCode = 1;
  }
}

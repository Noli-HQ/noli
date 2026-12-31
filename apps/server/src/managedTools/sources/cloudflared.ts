/**
 * `cloudflared` from `cloudflare/cloudflared` GitHub releases (`onDemand: true`).
 * Discovers the latest CalVer tag via the unauthenticated `/releases/latest` redirect before
 * fetching tag metadata, and verifies `asset.digest` cross-checked against the release body.
 */
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  digestFromHex,
  fetchGithubRedirectLocation,
  type ManagedToolDigest,
} from "../managedToolFetch.ts";
import { makeOffer } from "../offer.ts";
import {
  escapeRegExp,
  executableName,
  fetchJson,
  type ManagedToolRelease,
  type ManagedToolSource,
  ManagedToolSourceError,
  managedToolTarget,
  type ManagedToolTarget,
  PAYLOAD_LIMIT,
} from "./common.ts";

const TOOL = "cloudflared";
const REPOSITORY = "cloudflare/cloudflared";
const CALVER_TAG = /^\d{4}\.\d{1,2}\.\d{1,3}$/u;
const ASSET_DIGEST_SHA256 = /^sha256:([0-9a-f]{64})$/iu;
const CACHE_LIMIT = 16;

type CloudflaredTarget = Exclude<ManagedToolTarget, "win32-arm64">;

const ASSETS: Record<CloudflaredTarget, { readonly asset: string; readonly archive: boolean }> = {
  "linux-x64": { asset: "cloudflared-linux-amd64", archive: false },
  "linux-arm64": { asset: "cloudflared-linux-arm64", archive: false },
  "darwin-x64": { asset: "cloudflared-darwin-amd64.tgz", archive: true },
  "darwin-arm64": { asset: "cloudflared-darwin-arm64.tgz", archive: true },
  "win32-x64": { asset: "cloudflared-windows-amd64.exe", archive: false },
};

const CloudflaredAsset = Schema.Struct({
  name: Schema.String,
  browser_download_url: Schema.String,
  digest: Schema.optionalKey(Schema.NullOr(Schema.String)),
});

const decodeCloudflaredRelease = Schema.decodeEffect(
  Schema.fromJsonString(
    Schema.Struct({
      tag_name: Schema.String,
      draft: Schema.Boolean,
      prerelease: Schema.Boolean,
      body: Schema.optionalKey(Schema.NullOr(Schema.String)),
      assets: Schema.Array(CloudflaredAsset),
    }),
  ),
);

interface CachedReleasePlan {
  readonly url: string;
  readonly digestHex: string;
  readonly digest: ManagedToolDigest;
}

const releaseCache = new Map<string, CachedReleasePlan>();

/** Test helper to clear the bounded tag metadata cache between runs. */
export const clearCloudflaredSourceCache = (): void => {
  releaseCache.clear();
};

const cacheSet = (key: string, value: CachedReleasePlan) => {
  if (releaseCache.has(key)) releaseCache.delete(key);
  releaseCache.set(key, value);
  while (releaseCache.size > CACHE_LIMIT) {
    const oldest = releaseCache.keys().next().value;
    if (oldest === undefined) break;
    releaseCache.delete(oldest);
  }
};

/**
 * Extracts a SHA-256 hex digest anchored strictly to `asset` on the same line of a GitHub release
 * body (so `cloudflared-linux-amd64` never matches `cloudflared-linux-amd64.deb`). Returns
 * `"conflict"` when multiple lines report different hashes for `asset`.
 */
export function extractAnchoredBodySha256(
  body: string | null | undefined,
  asset: string,
): string | "conflict" | null {
  if (!body) return null;
  const assetBoundary = new RegExp(`(?:^|[\\s\`|])${escapeRegExp(asset)}(?:[\\s\`|:]|$)`, "u");
  let found: string | null = null;
  for (const line of body.split(/\r?\n/u)) {
    if (!assetBoundary.test(line)) continue;
    const hashes = [...line.matchAll(/\b([0-9a-f]{64})\b/giu)].map((match) =>
      match[1]!.toLowerCase(),
    );
    if (hashes.length !== 1) {
      if (hashes.length > 1) return "conflict";
      continue;
    }
    const candidate = hashes[0]!;
    if (found !== null && found !== candidate) return "conflict";
    found = candidate;
  }
  return found;
}

function resolveVerifiedDigest(input: {
  readonly assetDigest: string | null | undefined;
  readonly releaseBody: string | null | undefined;
  readonly asset: string;
}): { readonly hex: string; readonly digest: ManagedToolDigest } | null {
  let primaryHex: string | null = null;
  if (input.assetDigest !== undefined && input.assetDigest !== null) {
    const match = ASSET_DIGEST_SHA256.exec(input.assetDigest.trim());
    if (match === null) return null;
    primaryHex = match[1]!.toLowerCase();
  }
  const bodyHex = extractAnchoredBodySha256(input.releaseBody, input.asset);
  if (bodyHex === "conflict") return null;
  if (primaryHex !== null && bodyHex !== null && primaryHex !== bodyHex) return null;
  const hex = primaryHex ?? bodyHex;
  if (hex === null) return null;
  const digest = digestFromHex("sha256", hex);
  return digest === null ? null : { hex, digest };
}

function tagFromLatestRedirect(location: URL, githubWeb: string): string | null {
  if (location.search !== "" || location.hash !== "") return null;
  const prefix = `${githubWeb}/${REPOSITORY}/releases/tag/`;
  if (!location.href.startsWith(prefix)) return null;
  const rawTag = location.href.slice(prefix.length);
  return CALVER_TAG.test(rawTag) ? rawTag : null;
}

function buildRelease(
  host: CloudflaredTarget,
  version: string,
  cached: CachedReleasePlan,
  feed: Parameters<ManagedToolSource["check"]>[0]["feed"],
): ManagedToolRelease {
  const { archive } = ASSETS[host];
  const offer = makeOffer(TOOL, version, [cached.url, cached.digestHex]);
  const escaped = escapeRegExp(version);
  return {
    offer,
    plan: {
      tool: TOOL,
      version,
      offerId: offer.id,
      source: "github",
      feed,
      url: cached.url,
      redirects: "github",
      digest: cached.digest,
      maxBytes: PAYLOAD_LIMIT,
      payload: archive ? { _tag: "Archive", format: "tar.gz", top: null } : { _tag: "Executable" },
      executable: executableName(host, "cloudflared"),
      versionOutput: new RegExp(`^cloudflared version ${escaped} \\(built .+\\)$`, "u"),
    },
  };
}

export const cloudflaredSource: ManagedToolSource = {
  tool: TOOL,
  label: "Cloudflare Tunnel (cloudflared)",
  onDemand: true,
  supports: (host) => {
    const target = managedToolTarget(host);
    return target !== null && target !== "win32-arm64";
  },
  check: Effect.fn("ManagedToolSource.cloudflared")(function* (context) {
    const target = managedToolTarget(context.host);
    if (target === null || target === "win32-arm64") {
      return yield* new ManagedToolSourceError({ tool: TOOL, reason: "unsupported_platform" });
    }
    const location = yield* fetchGithubRedirectLocation({
      feed: context.feed,
      url: `${context.endpoints.githubWeb}/${REPOSITORY}/releases/latest`,
    });
    const version = tagFromLatestRedirect(location, context.endpoints.githubWeb);
    if (version === null) {
      return yield* new ManagedToolSourceError({ tool: TOOL, reason: "identity" });
    }
    if (!context.compatibility.offerable(TOOL, version)) return null;

    const cacheKey = `${context.endpoints.githubApi}|${context.endpoints.githubWeb}|${target}|${version}`;
    const existing = releaseCache.get(cacheKey);
    if (existing !== undefined) {
      return buildRelease(target, version, existing, context.feed);
    }

    const release = yield* fetchJson(TOOL, context, {
      url: `${context.endpoints.githubApi}/repos/${REPOSITORY}/releases/tags/${version}`,
      redirects: "github",
      decode: decodeCloudflaredRelease,
    });
    if (release.draft || release.prerelease || release.tag_name !== version) {
      return yield* new ManagedToolSourceError({ tool: TOOL, reason: "identity" });
    }

    const { asset } = ASSETS[target];
    const expectedUrl = `${context.endpoints.githubWeb}/${REPOSITORY}/releases/download/${version}/${asset}`;
    const matchedAsset = release.assets.find((entry) => entry.name === asset);
    if (matchedAsset === undefined || matchedAsset.browser_download_url !== expectedUrl) {
      return yield* new ManagedToolSourceError({ tool: TOOL, reason: "identity" });
    }

    const verified = resolveVerifiedDigest({
      assetDigest: matchedAsset.digest,
      releaseBody: release.body,
      asset,
    });
    if (verified === null) {
      return yield* new ManagedToolSourceError({ tool: TOOL, reason: "checksum" });
    }

    const cached: CachedReleasePlan = {
      url: expectedUrl,
      digestHex: verified.hex,
      digest: verified.digest,
    };
    cacheSet(cacheKey, cached);
    return buildRelease(target, version, cached, context.feed);
  }),
};

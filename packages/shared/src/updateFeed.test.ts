// oxlint-disable effecttsgo/node-builtin-import -- These adapter tests serve a loopback feed to check headers, redirects and limits.
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";

import { afterEach, describe, expect, it } from "@effect/vitest";

import {
  allowedRedirect,
  configuredFeed,
  discoverRelease,
  feedGet,
  feedRead,
  qualificationFeed,
  rateLimitDelayMs,
  type UpdateFeed,
} from "./updateFeed.ts";
import {
  CANARY_PUBLIC_KEY,
  DEFAULT_FEED_BASES,
  feedUrls,
  MANIFEST_ASSET,
  MANIFEST_SCHEMA,
  NIGHTLY_PUBLIC_KEY,
  PRODUCTION_PUBLIC_KEY,
  targetAssetName,
  UPDATE_REPOSITORY,
  type UpdateChannel,
  type UpdateTarget,
} from "./updateManifest.ts";

const servers: Array<NodeHttp.Server> = [];
afterEach(async () => {
  for (const server of servers.splice(0)) await close(server);
});

async function close(server: NodeHttp.Server): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  server.closeAllConnections();
  server.close(() => resolve());
  await promise;
}

interface Seen {
  readonly path: string;
  readonly headers: NodeHttp.IncomingHttpHeaders;
}

async function serve(
  reply: (path: string, response: NodeHttp.ServerResponse) => void,
  channel: UpdateChannel = "stable",
): Promise<{ readonly origin: string; readonly feed: UpdateFeed; readonly seen: Array<Seen> }> {
  const seen: Array<Seen> = [];
  const server = NodeHttp.createServer((request, response) => {
    seen.push({ path: request.url ?? "", headers: request.headers });
    reply(request.url ?? "", response);
  });
  servers.push(server);
  const { promise, resolve } = Promise.withResolvers<void>();
  server.listen(0, "127.0.0.1", () => resolve());
  await promise;
  const origin = `http://127.0.0.1:${(server.address() as NodeNet.AddressInfo).port}`;
  return {
    origin,
    feed: qualificationFeed(
      "1.0.0",
      { api: `${origin}/api`, web: `${origin}/web` },
      "throwaway",
      channel,
    ),
    seen,
  };
}

describe("rateLimitDelayMs", () => {
  it("takes the longer of Retry-After and X-RateLimit-Reset", () => {
    expect(rateLimitDelayMs({ "retry-after": "3600" }, 0)).toBe(3_600_000);
    expect(rateLimitDelayMs({ "retry-after": "Thu, 01 Jan 1970 00:01:00 GMT" }, 0)).toBe(60_000);
    expect(rateLimitDelayMs({ "x-ratelimit-reset": "120" }, 60_000)).toBe(60_000);
    expect(rateLimitDelayMs({ "retry-after": "10", "x-ratelimit-reset": "120" }, 0)).toBe(120_000);
    expect(rateLimitDelayMs({}, 0)).toBeNull();
  });
});

describe("allowedRedirect", () => {
  it("allows only GitHub's release hosts over https on 443, without credentials", () => {
    for (const url of [
      "https://github.com/Noli-HQ/noli/releases/download/v2.0.0/x",
      "https://objects.githubusercontent.com/x",
      "https://release-assets.githubusercontent.com/x",
    ]) {
      expect(allowedRedirect(new URL(url), null)).toBe(true);
    }
    for (const url of [
      "http://github.com/x",
      "https://github.com:8443/x",
      "https://user@github.com/x",
      "https://example.com/x",
      "https://api.github.com.evil.example/x",
    ]) {
      expect(allowedRedirect(new URL(url), null)).toBe(false);
    }
  });

  it("keeps a qualification feed on its loopback origin", () => {
    expect(allowedRedirect(new URL("http://127.0.0.1:4000/web/x"), 4000)).toBe(true);
    expect(allowedRedirect(new URL("http://127.0.0.1:4001/web/x"), 4000)).toBe(false);
    expect(allowedRedirect(new URL("https://github.com/x"), 4000)).toBe(false);
  });
});

describe("configuredFeed", () => {
  const qualification = {
    NOLI_UPDATE_QUALIFICATION_API: "http://127.0.0.1:4000/api",
    NOLI_UPDATE_QUALIFICATION_WEB: "http://127.0.0.1:4000/web",
    NOLI_UPDATE_QUALIFICATION_PUBKEY: "throwaway",
  };

  it("uses the qualification feed only when it is switched on", () => {
    expect(configuredFeed("1.0.0", qualification)).toMatchObject({
      bases: DEFAULT_FEED_BASES,
      publicKey: PRODUCTION_PUBLIC_KEY,
      userAgent: "Noli/1.0.0",
      qualificationPort: null,
    });
    expect(
      configuredFeed("1.0.0", { ...qualification, NOLI_UPDATE_QUALIFICATION: "1" }),
    ).toMatchObject({ publicKey: "throwaway", qualificationPort: 4000 });
  });

  it("gives a QA build the nightly channel and key, a Canary build the canary ones, and any other build the stable ones", () => {
    expect(configuredFeed("2.0.0-nightly.20261221.4", {})).toMatchObject({
      channel: "nightly",
      publicKey: NIGHTLY_PUBLIC_KEY,
    });
    expect(configuredFeed("2.0.0-canary.20261221.4", {})).toMatchObject({
      channel: "canary",
      publicKey: CANARY_PUBLIC_KEY,
    });
    expect(
      configuredFeed("2.0.0-canary.20261221.4", {
        ...qualification,
        NOLI_UPDATE_QUALIFICATION: "1",
      }),
    ).toMatchObject({
      channel: "canary",
      publicKey: "throwaway",
      qualificationPort: 4000,
    });
    expect(
      configuredFeed("2.0.0-nightly.20261221.4", {
        ...qualification,
        NOLI_UPDATE_QUALIFICATION: "1",
      }),
    ).toMatchObject({
      channel: "nightly",
      publicKey: "throwaway",
      qualificationPort: 4000,
    });
    for (const version of ["2.0.0", "2.0.0-rc.1", "2.0.0-preview.20261221.4"]) {
      expect(configuredFeed(version, {})).toMatchObject({
        channel: "stable",
        publicKey: PRODUCTION_PUBLIC_KEY,
      });
    }
  });

  it("refuses a partial or non-loopback qualification feed by code", () => {
    expect(() =>
      configuredFeed("1.0.0", {
        NOLI_UPDATE_QUALIFICATION: "1",
        NOLI_UPDATE_QUALIFICATION_API: "http://127.0.0.1:4000/api",
      }),
    ).toThrow(expect.objectContaining({ code: "qualification_incomplete" }));
    expect(() =>
      configuredFeed("1.0.0", {
        ...qualification,
        NOLI_UPDATE_QUALIFICATION: "1",
        NOLI_UPDATE_QUALIFICATION_WEB: "http://127.0.0.1:4001/web",
      }),
    ).toThrow(expect.objectContaining({ code: "qualification_origin" }));
  });

  it("refuses any pinned release public key in qualification mode across all channels", () => {
    const canaryKeyLine = Buffer.from(CANARY_PUBLIC_KEY, "base64").toString("utf8").split("\n")[1]!;
    const rewrappedCanary = Buffer.from(
      `untrusted comment: rewrapped\n${canaryKeyLine}\n`,
    ).toString("base64");
    const retaggedBytes = Buffer.from(canaryKeyLine, "base64");
    retaggedBytes[1] = 0x44; // ED instead of Ed, same key ID + Ed25519 key material
    const retaggedCanary = Buffer.from(
      `untrusted comment: retagged\n${retaggedBytes.toString("base64")}\n`,
    ).toString("base64");
    for (const pinnedKey of [
      PRODUCTION_PUBLIC_KEY,
      NIGHTLY_PUBLIC_KEY,
      CANARY_PUBLIC_KEY,
      rewrappedCanary,
      retaggedCanary,
    ]) {
      expect(() =>
        qualificationFeed(
          "1.0.0",
          { api: "http://127.0.0.1:4000/api", web: "http://127.0.0.1:4000/web" },
          pinnedKey,
        ),
      ).toThrow(expect.objectContaining({ code: "public_key" }));
      for (const version of ["1.0.0", "1.0.0-nightly.20261221.1", "1.0.0-canary.20261221.1"]) {
        expect(() =>
          configuredFeed(version, {
            ...qualification,
            NOLI_UPDATE_QUALIFICATION: "1",
            NOLI_UPDATE_QUALIFICATION_PUBKEY: pinnedKey,
          }),
        ).toThrow(expect.objectContaining({ code: "public_key" }));
      }
    }
    const throwawayKey = Buffer.from(
      `untrusted comment: minisign public key: 0011223344556677\n${Buffer.concat([Buffer.from("Ed"), Buffer.alloc(40, 7)]).toString("base64")}\n`,
    ).toString("base64");
    expect(
      configuredFeed("1.0.0-canary.20261221.1", {
        ...qualification,
        NOLI_UPDATE_QUALIFICATION: "1",
        NOLI_UPDATE_QUALIFICATION_PUBKEY: throwawayKey,
      }),
    ).toMatchObject({ channel: "canary", publicKey: throwawayKey, qualificationPort: 4000 });
  });
});

describe("feedGet", () => {
  it("sends only the Noli user agent and names rate limits, redirects, limits and offline", async () => {
    const { origin, feed, seen } = await serve((path, response) => {
      if (path === "/limited") {
        response.writeHead(403, { "retry-after": "3600", "content-length": "0" }).end();
      } else if (path === "/missing") {
        response.writeHead(404, { "content-length": "0" }).end();
      } else if (path === "/redirect") {
        response.writeHead(302, { location: "https://example.com/", "content-length": "0" }).end();
      } else if (path === "/hop") {
        response.writeHead(302, { location: "/hop", "content-length": "0" }).end();
      } else if (path === "/large") {
        response.writeHead(200, { "content-length": "8" }).end("12345678");
      } else if (path === "/chunked") {
        response.writeHead(200);
        response.end("12345678");
      } else {
        response.writeHead(200, { "content-length": "4" }).end("file");
      }
    });
    const signal = new AbortController().signal;

    const ok = await feedGet(feed, `${origin}/ok`, 4, signal);
    ok.resume();
    expect(seen[0]?.headers["user-agent"]).toBe("Noli/1.0.0");
    expect(seen[0]?.headers.authorization).toBeUndefined();
    expect(seen[0]?.headers.referer).toBeUndefined();
    expect(new TextDecoder().decode(await feedRead(feed, `${origin}/ok`, 4))).toBe("file");

    await expect(feedGet(feed, `${origin}/limited`, 4, signal)).rejects.toMatchObject({
      code: "rate_limited",
      retryAfterMs: 3_600_000,
    });
    await expect(feedGet(feed, `${origin}/missing`, 4, signal)).rejects.toMatchObject({
      code: "http_status",
      status: 404,
    });
    await expect(feedGet(feed, `${origin}/redirect`, 4, signal)).rejects.toMatchObject({
      code: "redirect",
    });
    // Three redirects are followed; the fourth is refused.
    const before = seen.length;
    await expect(feedGet(feed, `${origin}/hop`, 4, signal)).rejects.toMatchObject({
      code: "redirect",
    });
    expect(seen.length - before).toBe(4);
    await expect(feedGet(feed, `${origin}/large`, 4, signal)).rejects.toMatchObject({
      code: "over_limit",
    });
    // Without a declared length the bound applies while reading.
    await expect(feedRead(feed, `${origin}/chunked`, 4)).rejects.toMatchObject({
      code: "over_limit",
    });

    await close(servers.pop()!);
    await expect(feedGet(feed, `${origin}/ok`, 4, signal)).rejects.toMatchObject({
      code: "unreachable",
    });
  });
});

describe("discoverRelease", () => {
  it("returns null when the latest release is not newer", async () => {
    const { feed, seen } = await serve((_, response) => {
      const body = JSON.stringify({
        tag_name: "v1.0.0",
        draft: false,
        prerelease: false,
        html_url: feedUrls(feed.bases).releasePage("v1.0.0"),
        assets: [],
      });
      response.writeHead(200, { "content-type": "application/json" }).end(body);
    });
    await expect(discoverRelease(feed, "1.0.0", "linux-x86_64-server")).resolves.toBeNull();
    expect(seen.map((request) => request.path)).toEqual([
      "/api/repos/Noli-HQ/noli/releases/latest",
    ]);
  });

  it("finds a nightly install's update in the release list, never a stable release", async () => {
    const { feed, seen } = await serve((_, response) => {
      const urls = feedUrls(feed.bases);
      const release = (tag: string, prerelease: boolean, signed: boolean) => ({
        tag_name: tag,
        draft: false,
        prerelease,
        html_url: urls.releasePage(tag),
        assets: signed
          ? [
              {
                name: MANIFEST_ASSET,
                size: 42,
                state: "uploaded",
                browser_download_url: urls.asset(tag, MANIFEST_ASSET),
              },
            ]
          : [],
      });
      const body = JSON.stringify([
        release("qa-2.0.0-nightly.20261221.11", true, false),
        release("v3.0.0", false, true),
        release("qa-2.0.0-nightly.20261221.10", true, true),
        release("qa-2.0.0-nightly.20261221.9", true, true),
      ]);
      response.writeHead(200, { "content-type": "application/json" }).end(body);
    }, "nightly");
    const found = await discoverRelease(feed, "2.0.0-nightly.20261220.1", null);
    expect(found?.release.tag).toBe("qa-2.0.0-nightly.20261221.10");
    expect(seen.map((request) => request.path)).toEqual([
      "/api/repos/Noli-HQ/noli/releases?per_page=100",
    ]);
    await expect(discoverRelease(feed, "2.0.0-nightly.20261221.10", null)).resolves.toBeNull();
  });

  it("finds a Canary install's update in the release list, ignoring stable and nightly releases", async () => {
    const { feed, seen } = await serve((_, response) => {
      const urls = feedUrls(feed.bases);
      const release = (tag: string, prerelease: boolean, signed: boolean) => ({
        tag_name: tag,
        draft: false,
        prerelease,
        html_url: urls.releasePage(tag),
        assets: signed
          ? [
              {
                name: MANIFEST_ASSET,
                size: 42,
                state: "uploaded",
                browser_download_url: urls.asset(tag, MANIFEST_ASSET),
              },
            ]
          : [],
      });
      const body = JSON.stringify([
        release("canary-2.0.0-canary.20261221.11", true, false),
        release("v3.0.0", false, true),
        release("qa-2.0.0-nightly.20261221.99", true, true),
        release("canary-2.0.0-canary.20261221.10", true, true),
        release("canary-2.0.0-canary.20261221.9", true, true),
      ]);
      response.writeHead(200, { "content-type": "application/json" }).end(body);
    }, "canary");
    const found = await discoverRelease(feed, "2.0.0-canary.20261220.1", null);
    expect(found?.release.tag).toBe("canary-2.0.0-canary.20261221.10");
    expect(seen.map((request) => request.path)).toEqual([
      "/api/repos/Noli-HQ/noli/releases?per_page=100",
    ]);
    await expect(discoverRelease(feed, "2.0.0-canary.20261221.10", null)).resolves.toBeNull();
  });

  it("gives legacy darwin-x86_64-app installs a link-only offer while serving darwin-x86_64-macos13-app and other targets", async () => {
    const version = "2.0.0";
    const tag = `v${version}`;
    const intelAsset = targetAssetName("darwin-x86_64-macos13-app", version);
    const armAsset = targetAssetName("darwin-aarch64-app", version);
    const sig = Buffer.from("signature").toString("base64");
    const { feed } = await serve((path, response) => {
      const urls = feedUrls(feed.bases);
      const manifestBody = JSON.stringify({
        version,
        notes: urls.releasePage(tag),
        pub_date: "2026-01-01T00:00:00Z",
        platforms: {
          "darwin-aarch64-app": {
            url: urls.asset(tag, armAsset),
            signature: sig,
            name: armAsset,
            size: 200,
            sha256: "a".repeat(64),
          },
          "darwin-x86_64-macos13-app": {
            url: urls.asset(tag, intelAsset),
            signature: sig,
            name: intelAsset,
            size: 200,
            sha256: "b".repeat(64),
          },
        },
        noli: {
          schema: MANIFEST_SCHEMA,
          repository: UPDATE_REPOSITORY,
          tag,
          channel: "stable",
        },
      });
      if (path.endsWith("/releases/latest")) {
        const body = JSON.stringify({
          tag_name: tag,
          draft: false,
          prerelease: false,
          html_url: urls.releasePage(tag),
          assets: [
            {
              name: MANIFEST_ASSET,
              size: Buffer.byteLength(manifestBody),
              state: "uploaded",
              browser_download_url: urls.asset(tag, MANIFEST_ASSET),
            },
            {
              name: intelAsset,
              size: 200,
              state: "uploaded",
              browser_download_url: urls.asset(tag, intelAsset),
            },
            {
              name: armAsset,
              size: 200,
              state: "uploaded",
              browser_download_url: urls.asset(tag, armAsset),
            },
          ],
        });
        response.writeHead(200, { "content-type": "application/json" }).end(body);
        return;
      }
      response.writeHead(200, { "content-type": "application/json" }).end(manifestBody);
    });

    // Legacy v0.2.1 Intel Monterey/Ventura clients look up `darwin-x86_64-app` and get a safe
    // link-only offer instead of self-installing a macOS 13+ bundle.
    const legacyIntel = await discoverRelease(feed, "0.2.1", "darwin-x86_64-app" as UpdateTarget);
    expect(legacyIntel?.release.tag).toBe(tag);
    expect(legacyIntel?.payload).toBeNull();

    // macOS 13+ Intel installs (0.2.2+) and existing ARM installs resolve their exact payloads.
    const macos13Intel = await discoverRelease(feed, "0.2.2", "darwin-x86_64-macos13-app");
    expect(macos13Intel?.payload?.target).toBe("darwin-x86_64-macos13-app");
    expect(macos13Intel?.payload?.platform.name).toBe(intelAsset);

    const arm = await discoverRelease(feed, "0.2.1", "darwin-aarch64-app");
    expect(arm?.payload?.target).toBe("darwin-aarch64-app");
    expect(arm?.payload?.platform.name).toBe(armAsset);
  });
});

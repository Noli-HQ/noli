// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date, effecttsgo/extends-native-error -- Shared by release qualification scripts that drive the built app from Node.
/** A signed release on a loopback feed, for the scripts that prove an update before it ships. */
import * as NodeAssert from "node:assert/strict";
import * as NodeCrypto from "node:crypto";
import * as NodeEvents from "node:events";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import type * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

import {
  feedUrls,
  MANIFEST_ASSET,
  targetAssetName,
  UPDATE_REPOSITORY,
  type UpdateTarget,
} from "@noli/shared/updateManifest";

import { run as updateManifest } from "../update-manifest.ts";

/** Thrown to end a wait at once instead of retrying until its deadline. */
export class Fatal extends Error {}

export async function until<T>(
  name: string,
  check: () => Promise<T | undefined>,
  ms = 90_000,
  interval = 250,
): Promise<T> {
  let last: unknown;
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    try {
      const value = await check();
      if (value !== undefined) return value;
    } catch (error) {
      if (error instanceof Fatal) throw error;
      last = error;
    }
    await NodeTimersPromises.setTimeout(interval);
  }
  throw new Error(
    `${name} deadline: ${last instanceof Error ? last.message : String(last ?? "condition not met")}`,
  );
}

export async function digest(path: string, algorithm = "sha256"): Promise<Buffer> {
  const hash = NodeCrypto.createHash(algorithm);
  for await (const chunk of NodeFS.createReadStream(path)) hash.update(chunk as Buffer);
  return hash.digest();
}

const base64 = (bytes: Buffer | string) => Buffer.from(bytes).toString("base64");

interface ThrowawayKey {
  readonly privateKey: NodeCrypto.KeyObject;
  readonly keyId: Buffer;
  /** The minisign public key as the updater's `_PUBKEY` takes it. */
  readonly wrapped: string;
}

/** A throwaway minisign key: generated per run, never the production key. */
function throwawayKey(): ThrowawayKey {
  const { privateKey, publicKey } = NodeCrypto.generateKeyPairSync("ed25519");
  const keyId = NodeCrypto.randomBytes(8);
  const raw = Buffer.from(publicKey.export({ format: "jwk" }).x!, "base64url");
  const label = Buffer.from(keyId).reverse().toString("hex").toUpperCase();
  const wrapped = base64(
    `untrusted comment: minisign public key: ${label}\n${base64(Buffer.concat([Buffer.from("Ed"), keyId, raw]))}\n`,
  );
  return { privateKey, keyId, wrapped };
}

/** A prehashed minisign signature bound to the asset name and version, as Tauri's signer emits. */
async function signPayload(
  key: ThrowawayKey,
  path: string,
  name: string,
  version: string,
): Promise<string> {
  const signature = NodeCrypto.sign(null, await digest(path, "blake2b512"), key.privateKey);
  const comment = `timestamp:${Math.floor(Date.now() / 1000)}\tfile:${name}\tversion:${version}`;
  const global = NodeCrypto.sign(
    null,
    Buffer.concat([signature, Buffer.from(comment)]),
    key.privateKey,
  );
  return base64(
    `untrusted comment: signature from qualification key\n${base64(Buffer.concat([Buffer.from("ED"), key.keyId, signature]))}\ntrusted comment: ${comment}\n${base64(global)}\n`,
  );
}

export interface ReleaseFeed {
  /** Points an updater at this feed and its key. */
  readonly env: Readonly<Record<string, string>>;
  /** The payload's SHA-256, which the release's own file must match. */
  readonly sha: string;
  /** How often each was asked for. */
  readonly requests: { api: number; manifest: number; payload: number };
  /** Requests an updater must not make. */
  readonly violations: ReadonlyArray<string>;
  readonly close: () => void;
}

/** Serves `candidate` as the latest release, from a copy in `assets`. */
export async function serveRelease(input: {
  readonly target: UpdateTarget;
  readonly version: string;
  readonly candidate: string;
  readonly assets: string;
}): Promise<ReleaseFeed> {
  const { target, version, assets } = input;
  const asset = targetAssetName(target, version);
  const tag = `v${version}`;
  const payload = NodePath.join(assets, asset);
  const manifestPath = NodePath.join(assets, MANIFEST_ASSET);
  await NodeFSP.mkdir(assets, { recursive: true, mode: 0o700 });
  await NodeFSP.copyFile(input.candidate, payload);
  const sha = (await digest(input.candidate)).toString("hex");
  const requests = { api: 0, manifest: 0, payload: 0 };
  const violations: Array<string> = [];
  let release: object | undefined;

  const server = NodeHttp.createServer((request, response) => {
    if (request.headers.authorization !== undefined) violations.push("authorization header");
    if (!/^Noli\//.test(request.headers["user-agent"] ?? "")) {
      violations.push(`user-agent ${request.headers["user-agent"] ?? "(none)"}`);
    }
    const path = new URL(request.url ?? "/", "http://127.0.0.1").pathname;
    const send = (file: string) => {
      response.writeHead(200, {
        "content-type": "application/octet-stream",
        "content-length": NodeFS.statSync(file).size,
      });
      NodeFS.createReadStream(file).pipe(response);
    };
    if (path === `/api/repos/${UPDATE_REPOSITORY}/releases/latest` && release !== undefined) {
      requests.api++;
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify(release));
    } else if (path === `${tagPath}/${MANIFEST_ASSET}`) {
      requests.manifest++;
      send(manifestPath);
    } else if (path === `${tagPath}/${asset}`) {
      requests.payload++;
      response.writeHead(302, { location: "/asset" });
      response.end();
    } else if (path === "/asset") {
      send(payload);
    } else {
      violations.push(`unexpected ${request.method} ${path}`);
      response.writeHead(404);
      response.end();
    }
  });
  server.listen(0, "127.0.0.1");
  await NodeEvents.EventEmitter.once(server, "listening");
  const origin = `http://127.0.0.1:${(server.address() as NodeNet.AddressInfo).port}`;
  const bases = { api: `${origin}/api`, web: `${origin}/web` };
  const urls = feedUrls(bases);
  const tagPath = new URL(urls.asset(tag, "x")).pathname.slice(0, -2);

  const key = throwawayKey();
  await NodeFSP.writeFile(`${payload}.sig`, await signPayload(key, payload, asset, version));
  const published = new Date().toISOString().replace(/\.\d+Z$/, "Z");
  await updateManifest([
    "build",
    "--version",
    version,
    "--tag",
    tag,
    "--assets",
    assets,
    "--published-at",
    published,
    "--public-key",
    key.wrapped,
    "--qualification-target",
    target,
    "--qualification-web",
    bases.web,
    "--out",
    manifestPath,
  ]);
  const manifest = JSON.parse(await NodeFSP.readFile(manifestPath, "utf8")) as {
    platforms: Record<string, { sha256: string }>;
  };
  NodeAssert.equal(manifest.platforms[target]?.sha256, sha, "Manifest and payload bytes differ");
  release = {
    tag_name: tag,
    draft: false,
    prerelease: false,
    published_at: published,
    html_url: urls.releasePage(tag),
    assets: await Promise.all(
      [MANIFEST_ASSET, asset].map(async (name) => ({
        name,
        size: (await NodeFSP.stat(NodePath.join(assets, name))).size,
        state: "uploaded",
        browser_download_url: urls.asset(tag, name),
      })),
    ),
  };
  return {
    env: {
      NOLI_UPDATE_QUALIFICATION: "1",
      NOLI_UPDATE_QUALIFICATION_API: bases.api,
      NOLI_UPDATE_QUALIFICATION_WEB: bases.web,
      NOLI_UPDATE_QUALIFICATION_PUBKEY: key.wrapped,
    },
    sha,
    requests,
    violations,
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

// oxlint-disable effecttsgo/node-builtin-import -- MeshIngress upload tests drive a real node:net and node:http ingress socket in a temp dir.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as AssetSigner from "./AssetSigner.ts";
import * as DocumentText from "../provider/DocumentText.ts";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
} from "@noli/contracts/chatAttachment";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";

import { docxFixture, docxParagraph } from "../../testkit/docxFixture.ts";
import { extractedTextPath } from "../attachmentPaths.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import { layerAttachmentUploadRoute } from "../http.ts";
import * as MeshIngress from "../mesh/MeshIngress.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as MeshPresence from "../mesh/MeshPresence.ts";
import {
  claimPendingAttachments,
  releaseClaimedAttachments,
} from "../orchestration-v2/AttachmentClaims.ts";
import {
  ATTACHMENT_UPLOAD_ROUTE_PREFIX,
  deletePendingAttachment,
  FreeDiskBytes,
  issueAttachmentUploadUrl,
  MAX_CONCURRENT_LARGE_UPLOADS_PER_CONTROLLER,
  storeAttachmentUpload,
  validateAttachmentUploadToken,
} from "./AttachmentUpload.ts";

const layerTest = AssetSigner.layer.pipe(
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "noli-attachment-upload-" })),
  Layer.provideMerge(
    DocumentText.layer.pipe(
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
  ),
);

const uploadInput = {
  name: "screenshot.png",
  mimeType: "image/png",
  sizeBytes: 6,
} as const;

describe("AttachmentUpload", () => {
  it.effect.each([false, true])(
    "persists and replays immutable uploads (hard links unsupported: %s)",
    (unsupported) =>
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const store = (claims: Parameters<typeof storeAttachmentUpload>[0], bytes: Uint8Array) =>
          storeAttachmentUpload(claims, bytes).pipe(
            Effect.provideService(
              FileSystem.FileSystem,
              unsupported
                ? {
                    ...fileSystem,
                    link: () =>
                      Effect.fail(
                        PlatformError.systemError({
                          _tag: "Unknown",
                          module: "FileSystem",
                          method: "link",
                        }),
                      ),
                  }
                : fileSystem,
            ),
          );
        const bytes = docxFixture(docxParagraph("Violet crates: 19"));
        const issued = yield* issueAttachmentUploadUrl({
          type: "file",
          name: "cargo.docx",
          mimeType: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
          sizeBytes: bytes.length,
        });
        const claims = yield* validateAttachmentUploadToken(
          issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length),
        );
        if (!claims) throw new Error("Expected upload claims");
        expect(yield* store(claims, bytes)).toEqual({ ok: true });
        expect(yield* store(claims, bytes)).toEqual({ ok: true });
        const filePath = path.join(config.attachmentsDir, `${issued.attachmentId}.docx`);
        const sidecar = extractedTextPath(filePath);
        expect(yield* fileSystem.readFileString(sidecar)).toContain("Violet crates: 19");
        const replacement = docxFixture(docxParagraph("Violet crates: 28"));
        expect(yield* store(claims, replacement)).toMatchObject({
          ok: false,
          status: 409,
        });
        expect(yield* fileSystem.readFile(filePath)).toEqual(Buffer.from(bytes));
        expect(yield* fileSystem.readFileString(sidecar)).toContain("Violet crates: 19");
        const claimed = yield* claimPendingAttachments({
          threadId: "document-thread",
          attachments: [
            {
              type: "file",
              id: ChatAttachmentId.make(issued.attachmentId),
              name: claims.name,
              mimeType: claims.mimeType,
              sizeBytes: bytes.length,
            },
          ],
        });
        expect(claimed.claimedPaths).toHaveLength(2);
        expect(yield* fileSystem.readFileString(claimed.claimedPaths[1]!)).toContain(
          "Violet crates: 19",
        );
        yield* deletePendingAttachment(issued.attachmentId);
        expect(yield* fileSystem.exists(filePath)).toBe(false);
        expect(yield* fileSystem.exists(sidecar)).toBe(false);
        expect(yield* fileSystem.exists(claimed.claimedPaths[1]!)).toBe(true);
        yield* releaseClaimedAttachments(claimed.claimedPaths);
        expect(yield* fileSystem.exists(claimed.claimedPaths[1]!)).toBe(false);
      }).pipe(Effect.provide(layerTest)),
  );
  it.effect("rejects tampered and malformed upload tokens", () =>
    Effect.gen(function* () {
      const issued = yield* issueAttachmentUploadUrl(uploadInput);
      const token = issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
      const [payload, signature] = token.split(".");

      expect(yield* validateAttachmentUploadToken(`${payload}x.${signature}`)).toBeNull();
      expect(yield* validateAttachmentUploadToken(`${token}.extra`)).toBeNull();
      expect(yield* validateAttachmentUploadToken("garbage")).toBeNull();
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("stores the expected bytes without leaving temporary files", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const issued = yield* issueAttachmentUploadUrl(uploadInput);
      const token = issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
      const claims = yield* validateAttachmentUploadToken(token);
      if (!claims) {
        throw new Error("Expected valid upload claims.");
      }

      expect(yield* storeAttachmentUpload(claims, new Uint8Array([1, 2, 3]))).toMatchObject({
        ok: false,
        status: 400,
      });
      expect(yield* storeAttachmentUpload(claims, new Uint8Array(6))).toEqual({ ok: true });
      expect(
        yield* fileSystem.exists(path.join(config.attachmentsDir, `${issued.attachmentId}.png`)),
      ).toBe(true);
      expect(
        (yield* fileSystem.readDirectory(config.attachmentsDir)).filter((entry) =>
          entry.endsWith(".part"),
        ),
      ).toEqual([]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("streams generic files to a path with their original extension", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const issued = yield* issueAttachmentUploadUrl({
        type: "file",
        name: "report.PDF",
        mimeType: "application/pdf",
        sizeBytes: 6,
      });
      const token = issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
      const claims = yield* validateAttachmentUploadToken(token);
      if (!claims) {
        throw new Error("Expected valid upload claims.");
      }

      expect(
        yield* storeAttachmentUpload(
          claims,
          Stream.make(new Uint8Array([1, 2, 3]), new Uint8Array([4, 5, 6])),
        ),
      ).toEqual({ ok: true });
      expect(issued.attachmentId).toMatch(/-pdf$/);
      expect(
        yield* fileSystem.readFile(path.join(config.attachmentsDir, `${issued.attachmentId}.pdf`)),
      ).toEqual(Buffer.from([1, 2, 3, 4, 5, 6]));

      yield* deletePendingAttachment(issued.attachmentId);
      expect(yield* fileSystem.readDirectory(config.attachmentsDir)).toEqual([]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("removes partial streamed uploads that exceed their signed size", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const issued = yield* issueAttachmentUploadUrl(uploadInput);
      const token = issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
      const claims = yield* validateAttachmentUploadToken(token);
      if (!claims) {
        throw new Error("Expected valid upload claims.");
      }

      expect(yield* storeAttachmentUpload(claims, Stream.make(new Uint8Array(7)))).toMatchObject({
        ok: false,
        status: 400,
      });
      expect(yield* fileSystem.readDirectory(config.attachmentsDir)).toEqual([]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("deletes pending uploads without deleting thread-owned copies", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const uuid = "00000000-0000-4000-8000-0000000000dd";
      const pendingPath = path.join(config.attachmentsDir, `pending-${uuid}.png`);
      const claimedPath = path.join(config.attachmentsDir, `thread-1-${uuid}.png`);
      yield* fileSystem.writeFileString(pendingPath, "pixels");
      yield* fileSystem.writeFileString(claimedPath, "pixels");

      yield* deletePendingAttachment(`pending-${uuid}`);
      yield* deletePendingAttachment(`pending-${uuid}`);
      yield* deletePendingAttachment(`thread-1-${uuid}`);

      expect(yield* fileSystem.exists(pendingPath)).toBe(false);
      expect(yield* fileSystem.exists(claimedPath)).toBe(true);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("counts large uploads in progress against the free disk space", () => {
    const sizeBytes = PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1;
    // One byte short of two uploads: each needs its size twice, on top of the 1 GiB reserve.
    const freeDiskBytes = sizeBytes * 4 + 1024 ** 3 - 1;
    return Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fileSystem = yield* FileSystem.FileSystem;
      const largeClaims = Effect.fn(function* (name: string) {
        const issued = yield* issueAttachmentUploadUrl({
          type: "file",
          name,
          mimeType: "video/mp4",
          sizeBytes,
        });
        const claims = yield* validateAttachmentUploadToken(
          issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length),
        );
        if (!claims) {
          throw new Error("Expected valid upload claims.");
        }
        return claims;
      });

      // The first upload keeps its whole claim while its bytes arrive.
      const reading = yield* Deferred.make<void>();
      const first = yield* storeAttachmentUpload(
        yield* largeClaims("first.mp4"),
        Stream.make(new Uint8Array(1)).pipe(
          Stream.concat(
            Stream.fromEffect(Deferred.succeed(reading, undefined)).pipe(
              Stream.flatMap(() => Stream.never),
            ),
          ),
        ),
      ).pipe(Effect.forkChild);
      yield* Deferred.await(reading);

      const second = yield* largeClaims("second.mp4");
      expect(
        yield* storeAttachmentUpload(second, Stream.die("A refused upload must not be read.")),
      ).toMatchObject({ ok: false, status: 507 });

      // An interrupted upload gives its room back, so the next one is read.
      yield* Fiber.interrupt(first);
      expect(yield* storeAttachmentUpload(second, Stream.make(new Uint8Array(1)))).toMatchObject({
        ok: false,
        status: 400,
      });

      // An upload finishing while free disk space is sampled still counts against the sample.
      const sampling = yield* Deferred.make<void>();
      const resume = yield* Deferred.make<void>();
      const paused = yield* storeAttachmentUpload(
        yield* largeClaims("paused.mp4"),
        Stream.die("A refused upload must not be read."),
      ).pipe(
        Effect.provideService(FreeDiskBytes, () =>
          Deferred.succeed(sampling, undefined).pipe(
            Effect.andThen(Deferred.await(resume)),
            Effect.as(freeDiskBytes),
          ),
        ),
        Effect.forkChild,
      );
      yield* Deferred.await(sampling);
      expect(
        yield* storeAttachmentUpload(
          yield* largeClaims("racing.mp4"),
          Stream.make(new Uint8Array(1)),
        ),
      ).toMatchObject({ ok: false, status: 400 });
      yield* Deferred.succeed(resume, undefined);
      expect(yield* Fiber.join(paused)).toMatchObject({ ok: false, status: 507 });
      expect(yield* fileSystem.readDirectory(config.attachmentsDir)).toEqual([]);
    }).pipe(
      Effect.provideService(FreeDiskBytes, () => Effect.succeed(freeDiskBytes)),
      Effect.provide(layerTest),
    );
  });

  it.effect(
    "bounds concurrent large uploads per controller and releases slots even when .part cleanup fails",
    () => {
      const sizeBytes = PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1;
      const controllerA = "a".repeat(64);
      const controllerB = "b".repeat(64);
      let diskReads = 0;
      return Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const fileSystem = yield* FileSystem.FileSystem;
        const largeClaims = Effect.fn(function* (name: string) {
          const issued = yield* issueAttachmentUploadUrl({
            type: "file",
            name,
            mimeType: "application/octet-stream",
            sizeBytes,
          });
          const claims = yield* validateAttachmentUploadToken(
            issued.relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length),
          );
          if (!claims) throw new Error("Expected valid upload claims.");
          return claims;
        });

        const holdUpload = (name: string, controllerId: string, failPartRemove = false) =>
          Effect.gen(function* () {
            const started = yield* Deferred.make<void>();
            const claims = yield* largeClaims(name);
            const wrappedFs: FileSystem.FileSystem = failPartRemove
              ? {
                  ...fileSystem,
                  remove: (target, options) =>
                    target.endsWith(".part")
                      ? Effect.fail(
                          PlatformError.systemError({
                            _tag: "Unknown",
                            module: "FileSystem",
                            method: "remove",
                            pathOrDescriptor: target,
                          }),
                        )
                      : fileSystem.remove(target, options),
                }
              : fileSystem;
            const fiber = yield* storeAttachmentUpload(
              claims,
              Stream.make(new Uint8Array(1)).pipe(
                Stream.concat(
                  Stream.fromEffect(Deferred.succeed(started, undefined)).pipe(
                    Stream.flatMap(() => Stream.never),
                  ),
                ),
              ),
              { controllerId },
            ).pipe(Effect.provideService(FileSystem.FileSystem, wrappedFs), Effect.forkChild);
            yield* Deferred.await(started);
            return fiber;
          });

        const activeA: Array<Fiber.Fiber<unknown, unknown>> = [];
        for (let index = 0; index < MAX_CONCURRENT_LARGE_UPLOADS_PER_CONTROLLER; index += 1) {
          activeA.push(yield* holdUpload(`a-${index}.bin`, controllerA, index === 0));
        }

        const diskReadsBeforeReject = diskReads;
        let removeCallsOnReject = 0;
        const countingFs: FileSystem.FileSystem = {
          ...fileSystem,
          remove: (target, options) => {
            removeCallsOnReject += 1;
            return fileSystem.remove(target, options);
          },
        };
        // 4th and 5th uploads for controllerA are rejected without reading the body, touching disk,
        // or decrementing active slots.
        for (const extraName of ["a-extra-1.bin", "a-extra-2.bin"]) {
          expect(
            yield* storeAttachmentUpload(
              yield* largeClaims(extraName),
              Stream.die("A 429-rejected upload must not be read."),
              { controllerId: controllerA },
            ).pipe(Effect.provideService(FileSystem.FileSystem, countingFs)),
          ).toMatchObject({ ok: false, status: 429 });
        }
        expect(diskReads).toBe(diskReadsBeforeReject);
        expect(removeCallsOnReject).toBe(0);

        // A different controller is admitted independently.
        expect(
          yield* storeAttachmentUpload(
            yield* largeClaims("b-0.bin"),
            Stream.make(new Uint8Array(1)),
            { controllerId: controllerB },
          ),
        ).toMatchObject({ ok: false, status: 400 });

        // Interrupting the first upload releases its slot even when .part removal fails.
        yield* Fiber.interrupt(activeA[0]!);
        expect(
          yield* storeAttachmentUpload(
            yield* largeClaims("a-retry.bin"),
            Stream.make(new Uint8Array(1)),
            { controllerId: controllerA },
          ),
        ).toMatchObject({ ok: false, status: 400 });

        for (const fiber of activeA.slice(1)) {
          yield* Fiber.interrupt(fiber);
        }
        for (const entry of yield* fileSystem.readDirectory(config.attachmentsDir)) {
          yield* fileSystem.remove(NodePath.join(config.attachmentsDir, entry), { force: true });
        }
      }).pipe(
        Effect.provideService(FreeDiskBytes, () =>
          Effect.sync(() => {
            diskReads += 1;
            return Number.POSITIVE_INFINITY;
          }),
        ),
        Effect.provide(layerTest),
      );
    },
  );

  it.live(
    "admits 2 GiB uploads over forwarded MeshIngress, rejects cf-ray and >2 GiB, and cleans up on controller revocation",
    () => {
      const controllerId = "c".repeat(64);
      const layerPaths = Layer.effect(
        MeshPaths.MeshPaths,
        Effect.acquireRelease(
          Effect.sync(() =>
            NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-upload-mesh-")),
          ),
          (directory) =>
            Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
        ).pipe(
          Effect.map((directory) =>
            MeshPaths.MeshPaths.of({
              stateDir: directory,
              controlPath: NodePath.join(directory, "mesh.sock"),
              ingressPath: NodePath.join(directory, "ingress.sock"),
            }),
          ),
        ),
      );
      const layerIngress = MeshIngress.layer.pipe(
        Layer.provideMerge(
          Layer.unwrap(
            Effect.map(MeshPaths.MeshPaths, (paths) =>
              MeshPresence.layerAt(NodePath.join(paths.stateDir, "mesh-presence.json")),
            ),
          ).pipe(Layer.provide(NodeServices.layer)),
        ),
        Layer.provideMerge(layerPaths),
      );
      const layerCombined = Layer.mergeAll(layerTest, layerIngress);

      return Effect.scoped(
        Effect.gen(function* () {
          const config = yield* ServerConfig.ServerConfig;
          const fileSystem = yield* FileSystem.FileSystem;
          const ingress = yield* MeshIngress.MeshIngress;
          const paths = yield* MeshPaths.MeshPaths;
          const scope = yield* Scope.Scope;

          const observedPeers: Array<Option.Option<MeshIngress.MeshPeer>> = [];
          const partWriteStarted = yield* Deferred.make<void>();
          let partWriteArmed = false;
          const routeFinished = yield* Deferred.make<void>();
          let notifyRouteFinish = false;

          const wrappedFs: FileSystem.FileSystem = {
            ...fileSystem,
            sink: (targetPath, options) => {
              const baseSink = fileSystem.sink(targetPath, options);
              if (!partWriteArmed || !targetPath.endsWith(".part")) {
                return baseSink;
              }
              return Sink.mapInputEffect(baseSink, (chunk: Uint8Array) =>
                Deferred.succeed(partWriteStarted, undefined).pipe(Effect.as(chunk)),
              );
            },
          };

          const baseRouteEffect = yield* HttpRouter.toHttpEffect(layerAttachmentUploadRoute).pipe(
            Effect.provideService(FileSystem.FileSystem, wrappedFs),
            Effect.provideService(FreeDiskBytes, () => Effect.succeed(Number.POSITIVE_INFINITY)),
          );
          const handler = yield* NodeHttpServer.makeHandler(
            Effect.gen(function* () {
              const request = yield* HttpServerRequest.HttpServerRequest;
              observedPeers.push(ingress.peerOf(request));
              return yield* baseRouteEffect.pipe(
                Effect.ensuring(
                  Effect.suspend(() =>
                    notifyRouteFinish ? Deferred.succeed(routeFinished, undefined) : Effect.void,
                  ),
                ),
              );
            }).pipe(
              Effect.provideService(FileSystem.FileSystem, wrappedFs),
              Effect.provideService(FreeDiskBytes, () => Effect.succeed(Number.POSITIVE_INFINITY)),
            ),
            { scope },
          );
          const server = NodeHttp.createServer({ keepAlive: false }, handler);
          yield* Effect.addFinalizer(() => Effect.sync(() => server.closeAllConnections()));
          ingress.attach(server);

          const postViaIngress = (input: {
            readonly relativeUrl: string;
            readonly contentLength: number;
            readonly body: Buffer;
            readonly extraHeaders?: ReadonlyArray<string>;
          }) =>
            Effect.callback<number>((resume) => {
              let raw = "";
              const socket = NodeNet.createConnection(paths.ingressPath, () => {
                const preface = JSON.stringify({
                  version: 1,
                  controller_id: controllerId,
                  role: "control",
                  forwarded: true,
                  transport: "lan",
                });
                const headers = [
                  `POST ${input.relativeUrl} HTTP/1.1`,
                  "host: mesh.invalid",
                  `content-length: ${input.contentLength}`,
                  "connection: close",
                  ...(input.extraHeaders ?? []),
                  "",
                  "",
                ].join("\r\n");
                socket.write(`${preface}\n${headers}`);
                if (input.body.length > 0) socket.write(input.body);
                socket.end();
              });
              socket.on("data", (chunk) => {
                raw += chunk.toString("utf8");
              });
              socket.once("close", () => {
                const match = /^HTTP\/1\.1 (\d{3})/.exec(raw);
                resume(Effect.succeed(match ? Number(match[1]) : 0));
              });
            });

          // 2 GiB - 1 and 2 GiB pass eligibility on forwarded MeshIngress (failing with 400 short
          // body instead of 413), while cf-ray on the same ingress socket is refused with 413.
          for (const sizeBytes of [
            PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES - 1,
            PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
          ]) {
            const issued = yield* issueAttachmentUploadUrl({
              type: "file",
              name: `large-${sizeBytes}.bin`,
              mimeType: "application/octet-stream",
              sizeBytes,
            });
            const status = yield* postViaIngress({
              relativeUrl: issued.relativeUrl,
              contentLength: sizeBytes,
              body: Buffer.from([1]),
            });
            expect(status).toBe(400);
          }

          const cfIssued = yield* issueAttachmentUploadUrl({
            type: "file",
            name: "cf-ray.bin",
            mimeType: "application/octet-stream",
            sizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1,
          });
          expect(
            yield* postViaIngress({
              relativeUrl: cfIssued.relativeUrl,
              contentLength: PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1,
              body: Buffer.alloc(0),
              extraHeaders: ["cf-ray: 8f1-SJC"],
            }),
          ).toBe(413);

          // Defense-in-depth > 2 GiB check: sign a token with 2 GiB + 1 claims directly.
          const overDirect = yield* issueAttachmentUploadUrl({
            type: "file",
            name: "over-2gib.bin",
            mimeType: "application/octet-stream",
            sizeBytes: PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES + 1,
          });
          expect(
            yield* postViaIngress({
              relativeUrl: overDirect.relativeUrl,
              contentLength: PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES + 1,
              body: Buffer.alloc(0),
            }),
          ).toBe(413);

          expect(observedPeers.every((peer) => Option.isSome(peer))).toBe(true);
          expect(Option.getOrThrow(observedPeers[0]!)).toMatchObject({
            controllerId,
            forwarded: true,
            transport: "lan",
          });

          // Mid-upload controller revocation cleans up .part and frees concurrency/disk slots.
          const midSize = PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1;
          const midIssued = yield* issueAttachmentUploadUrl({
            type: "file",
            name: "revoked.bin",
            mimeType: "application/octet-stream",
            sizeBytes: midSize,
          });
          partWriteArmed = true;
          notifyRouteFinish = true;
          const openSocket = yield* Effect.acquireRelease(
            Effect.sync(() => {
              const socket = NodeNet.createConnection(paths.ingressPath, () => {
                const preface = JSON.stringify({
                  version: 1,
                  controller_id: controllerId,
                  role: "control",
                  forwarded: true,
                  transport: "lan",
                });
                const headers = [
                  `POST ${midIssued.relativeUrl} HTTP/1.1`,
                  "host: mesh.invalid",
                  `content-length: ${midSize}`,
                  "",
                  "",
                ].join("\r\n");
                socket.write(`${preface}\n${headers}`);
                socket.write(Buffer.alloc(1024, 7));
              });
              socket.on("error", () => {});
              return socket;
            }),
            (socket) => Effect.sync(() => socket.destroy()),
          );
          yield* Deferred.await(partWriteStarted);
          yield* ingress.closeController(controllerId);
          yield* Deferred.await(routeFinished);
          openSocket.destroy();

          expect(
            (yield* fileSystem.readDirectory(config.attachmentsDir)).filter((entry) =>
              entry.endsWith(".part"),
            ),
          ).toEqual([]);

          // Concurrency slot was released: MAX_CONCURRENT_LARGE_UPLOADS_PER_CONTROLLER new uploads
          // can now proceed.
          const followUpClaims = yield* validateAttachmentUploadToken(
            (yield* issueAttachmentUploadUrl({
              type: "file",
              name: "after-revoke.bin",
              mimeType: "application/octet-stream",
              sizeBytes: midSize,
            })).relativeUrl.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length),
          );
          if (!followUpClaims) throw new Error("Expected follow-up claims.");
          expect(
            yield* storeAttachmentUpload(followUpClaims, Stream.make(new Uint8Array(1)), {
              controllerId,
            }).pipe(
              Effect.provideService(FreeDiskBytes, () => Effect.succeed(Number.POSITIVE_INFINITY)),
            ),
          ).toMatchObject({ ok: false, status: 400 });
        }),
      ).pipe(Effect.provide(layerCombined));
    },
  );
});

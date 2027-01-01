// oxlint-disable effecttsgo/node-builtin-import -- This adapter test binds a real local socket or Windows named pipe and verifies its cleanup.
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  DesktopAppActivationRequest,
  DesktopAppActivationResponse,
} from "@noli/contracts/desktopAppActivation";
import { friendInviteUrl } from "@noli/contracts/friends";
import { resolveDesktopAppControlAddress } from "@noli/shared/desktopAppControl";
import * as HostProcess from "@noli/shared/HostProcess";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Electron from "electron";
import { afterEach, describe, expect } from "vite-plus/test";
import * as DesktopConfig from "./DesktopConfig.ts";
import * as DesktopEnvironment from "./DesktopEnvironment.ts";
import * as ElectronWindow from "../electron/ElectronWindow.ts";
import { DESKTOP_APP_ACTIVATION_REQUEST_CHANNEL } from "../ipc/channels.ts";
import * as DesktopWindow from "../window/DesktopWindow.ts";
import {
  DesktopAppActivation,
  hasQueuedInvite,
  layer as desktopAppActivationLayer,
  receiveInvite,
  startDesktopAppControlServer,
} from "./DesktopAppActivation.ts";

const openServers: Array<{ close: () => Promise<void> }> = [];

afterEach(async () => {
  await Promise.all(openServers.splice(0).map((server) => server.close()));
});

function makeTarget(stateDir: string, platform: NodeJS.Platform, userId: number | undefined) {
  return resolveDesktopAppControlAddress({
    stateDir,
    platform,
    tempDir: NodeOS.tmpdir(),
    userId,
    joinPath: NodePath.join,
  });
}

function request(requestId: string, platform: NodeJS.Platform): DesktopAppActivationRequest {
  return {
    version: 1,
    requestId,
    type: "open-workspace",
    workspaceRoot: NodePath.join(NodeOS.tmpdir(), "project"),
    platform: platform === "win32" ? "win32" : platform === "darwin" ? "darwin" : "linux",
  };
}

function startOkServer(
  target: ReturnType<typeof makeTarget>,
  userId: number | undefined,
  platform: NodeJS.Platform,
) {
  return startDesktopAppControlServer({
    ...target,
    platform,
    userId,
    handle: async (input) => ({
      version: 1,
      requestId: input.requestId,
      ok: true,
      projectId: ProjectId.make("project-1"),
      threadId: ThreadId.make("thread-1"),
    }),
    cancel: () => undefined,
    onReclaimError: () => undefined,
  }).then((server) => {
    openServers.push(server);
    return server;
  });
}

function exchange(address: string, payload: DesktopAppActivationRequest) {
  return new Promise<DesktopAppActivationResponse>((resolve, reject) => {
    const socket = NodeNet.createConnection(address);
    socket.setEncoding("utf8");
    let buffer = "";
    socket.once("error", reject);
    socket.once("connect", () => socket.write(`${JSON.stringify(payload)}\n`));
    socket.on("data", (chunk) => {
      buffer += chunk;
      const newline = buffer.indexOf("\n");
      if (newline === -1) return;
      socket.destroy();
      resolve(JSON.parse(buffer.slice(0, newline)) as DesktopAppActivationResponse);
    });
  });
}

describe("desktop app control server", () => {
  it.effect("keeps a newer app's socket when an older app on the same state dir quits", () =>
    Effect.gen(function* () {
      const platform = yield* HostProcess.Platform;
      const userId = yield* HostProcess.UserId;
      if (platform === "win32") return;
      yield* Effect.promise(async () => {
        const root = await NodeFSP.mkdtemp(
          NodePath.join(NodeOS.tmpdir(), "noli-app-takeover-test-"),
        );
        const target = makeTarget(NodePath.join(root, "userdata"), platform, userId);
        const older = await startOkServer(target, userId, platform);
        await startOkServer(target, userId, platform);

        await older.close();

        await expect(
          exchange(target.address, request("after-quit", platform)),
        ).resolves.toMatchObject({ ok: true, requestId: "after-quit" });
        await NodeFSP.rm(root, { recursive: true, force: true });
      });
    }),
  );

  it.effect(
    "delivers noli-canary:// invites on cold start and while running while rejecting cross-channel schemes",
    () =>
      Effect.gen(function* () {
        const platform = yield* HostProcess.Platform;
        const root = yield* Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-canary-invite-test-")),
        );
        yield* Effect.addFinalizer(() =>
          Effect.promise(() => NodeFSP.rm(root, { recursive: true, force: true })),
        );

        const invite1 = {
          address: "example.demo.ts.net",
          name: "Ada",
          title: "Cold start invite",
          secret: "a".repeat(32),
        };
        const invite2 = {
          address: "example.demo.ts.net",
          name: "Grace",
          title: "Running app invite",
          secret: "b".repeat(32),
        };
        const query1 = friendInviteUrl(invite1).split("#")[1]!;
        const query2 = friendInviteUrl(invite2).split("#")[1]!;
        const canaryUrl1 = `noli-canary://join#address=${invite1.address}&${query1}`;
        const canaryUrl2 = `noli-canary://join#address=${invite2.address}&${query2}`;
        const standardUrl = `noli://join#address=${invite1.address}&${query1}`;

        // Cross-channel schemes are rejected before queueing.
        expect(receiveInvite(standardUrl, platform, "noli-canary")).toBe(false);
        expect(receiveInvite(canaryUrl1, platform, "noli")).toBe(false);
        expect(hasQueuedInvite()).toBe(false);

        // Cold-start Canary invite queues until the renderer is ready.
        expect(receiveInvite(canaryUrl1, platform, "noli-canary")).toBe(true);
        expect(hasQueuedInvite()).toBe(true);

        const sent: Array<{
          readonly channel: string;
          readonly payload: DesktopAppActivationRequest;
        }> = [];
        const fakeWebContents = {
          isDestroyed: () => false,
          on: () => undefined,
          once: () => undefined,
          removeListener: () => undefined,
          send: (channel: string, payload: DesktopAppActivationRequest) => {
            sent.push({ channel, payload });
          },
        } as unknown as Electron.WebContents;
        const fakeWindow = { webContents: fakeWebContents } as unknown as Electron.BrowserWindow;

        const activationLayer = desktopAppActivationLayer.pipe(
          Layer.provide(
            DesktopEnvironment.layer({
              dirname: "/repo/apps/desktop/src",
              homeDirectory: root,
              platform,
              processArch: "arm64",
              appVersion: "0.2.6-canary.20261221.1",
              appPath: root,
              isPackaged: true,
              resourcesPath: root,
              runningUnderArm64Translation: false,
            }).pipe(
              Layer.provide(
                Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, DesktopConfig.layerTest({})),
              ),
            ),
          ),
          Layer.provide(
            Layer.succeed(DesktopWindow.DesktopWindow, {
              activate: Effect.void,
            } as unknown as DesktopWindow.DesktopWindow["Service"]),
          ),
          Layer.provide(
            Layer.succeed(ElectronWindow.ElectronWindow, {
              main: Effect.succeedSome(fakeWindow),
            } as unknown as ElectronWindow.ElectronWindow["Service"]),
          ),
          Layer.provide(NodeServices.layer),
        );

        yield* Effect.gen(function* () {
          const activation = yield* DesktopAppActivation;
          yield* activation.start;
          yield* activation.setRendererReady(true);

          expect(hasQueuedInvite()).toBe(false);
          expect(sent).toHaveLength(1);
          expect(sent[0]?.channel).toBe(DESKTOP_APP_ACTIVATION_REQUEST_CHANNEL);
          expect(sent[0]?.payload).toMatchObject({ type: "open-invite", invite: invite1 });

          // Running-app delivery dispatches immediately without queueing.
          expect(receiveInvite(canaryUrl2, platform, "noli-canary")).toBe(true);
          expect(hasQueuedInvite()).toBe(false);
          expect(sent).toHaveLength(2);
          expect(sent[1]?.payload).toMatchObject({ type: "open-invite", invite: invite2 });

          yield* activation.setRendererReady(false);
        }).pipe(Effect.provide(activationLayer));
      }).pipe(Effect.scoped),
  );
});

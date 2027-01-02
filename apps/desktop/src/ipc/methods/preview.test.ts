import { it as effectIt } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  DEFAULT_BROWSER_PROFILE_ID,
  INCOGNITO_BROWSER_PROFILE_ID,
} from "@noli/contracts/browserProfile";
import { PreviewCaptureFailure } from "@noli/contracts/previewCapture";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { beforeEach, describe, expect, it, vi } from "vite-plus/test";

import * as DesktopEnvironment from "../../app/DesktopEnvironment.ts";
import * as LoopbackTunnel from "../../preview/LoopbackTunnel.ts";
import * as PreviewManager from "../../preview/Manager.ts";
import * as PreviewIpc from "./preview.ts";
import * as DesktopIpc from "../DesktopIpc.ts";
import * as DesktopClientSettings from "../../settings/DesktopClientSettings.ts";

const { fromPartition } = vi.hoisted(() => ({
  fromPartition: vi.fn(() => {
    throw new Error("Session can only be received when app is ready");
  }),
}));

vi.mock("electron", () => ({
  BrowserWindow: {
    getAllWindows: vi.fn(() => []),
  },
  session: {
    fromPartition,
  },
  webContents: {
    fromId: vi.fn(() => null),
  },
}));

const decodeCaptureFailure = Schema.decodeUnknownEffect(PreviewCaptureFailure);

describe("preview IPC methods", () => {
  const invokeCapture = (
    method: typeof PreviewIpc.startRecording | typeof PreviewIpc.captureScreenshot,
    manager: Partial<PreviewManager.PreviewManager["Service"]>,
  ) =>
    Effect.scoped(
      Effect.gen(function* () {
        let listener: DesktopIpc.DesktopIpcHandleListener | undefined;
        const ipc = DesktopIpc.make(
          {
            removeHandler: vi.fn(),
            handle: (_channel, registered) => {
              listener = registered;
            },
            removeAllListeners: vi.fn(),
            on: vi.fn(),
          },
          () => Effect.succeed(true),
        );
        yield* ipc.handle(method);
        return yield* Effect.promise(async () =>
          structuredClone(await listener!({ sender: { id: 7 } }, { tabId: "capture-tab" })),
        );
      }).pipe(
        Effect.provideService(
          PreviewManager.PreviewManager,
          manager as PreviewManager.PreviewManager["Service"],
        ),
        Effect.provideService(DesktopClientSettings.DesktopClientSettings, {
          get: Effect.succeedNone,
          set: () => Effect.void,
        }),
      ),
    );

  effectIt.effect.each([
    {
      cause: new Error("Current display surface not available for capture"),
      reason: "capture-unavailable",
      guidance: ["target tab", "unlocked", "display is on", "window is restored"],
    },
  ])(
    "transports a safe $reason screenshot diagnostic through registered IPC",
    ({ cause, reason, guidance }) =>
      Effect.gen(function* () {
        const result = yield* invokeCapture(PreviewIpc.captureScreenshot, {
          captureScreenshot: (tabId) =>
            Effect.fail(
              new PreviewManager.PreviewOperationError({
                operation: "captureScreenshot.capturePage",
                tabId,
                artifactPath: "/private/capture.png",
                cause,
              }),
            ),
        });
        expect(result).toEqual({
          _tag: "PreviewCaptureFailure",
          reason,
          stage: "capture-page",
        });
        const failure = yield* decodeCaptureFailure(result);
        for (const phrase of guidance) expect(failure.message).toContain(phrase);
      }),
  );

  beforeEach(() => {
    fromPartition.mockClear();
  });

  it("keeps the legacy default partition scope and incognito persistence", () => {
    expect(PreviewIpc.resolvePartitionScope("environment::legacy", undefined)).toEqual({
      scope: "environment::legacy",
      persistent: true,
    });
    expect(
      PreviewIpc.resolvePartitionScope("environment::legacy", DEFAULT_BROWSER_PROFILE_ID),
    ).toEqual({ scope: "environment::legacy", persistent: true });
    expect(
      PreviewIpc.resolvePartitionScope("environment::legacy", INCOGNITO_BROWSER_PROFILE_ID),
    ).toEqual({
      scope: '["environment::legacy","incognito"]',
      persistent: false,
      namespace: "profile",
    });
    expect(
      PreviewIpc.resolvePartitionScope("environment::legacy", DEFAULT_BROWSER_PROFILE_ID, {
        threadId: ThreadId.make("thread:1"),
        host: "0123456789abcdef01234567.localhost",
      }),
    ).toEqual({
      scope: '["container","environment::legacy","thread:1"]',
      persistent: false,
      namespace: "container",
    });
  });

  effectIt.effect(
    "forces tunnelled SOCKS isolation for same-machine container previews and forwards container close",
    () => {
      const routed: Array<Parameters<LoopbackTunnel.LoopbackTunnel["Service"]["route"]>[0]> = [];
      const closed: Array<
        Parameters<LoopbackTunnel.LoopbackTunnel["Service"]["closeContainer"]>[0]
      > = [];
      const fakeSession = { id: "container-session" } as unknown as Electron.Session;
      return Effect.scoped(
        Effect.gen(function* () {
          const handlers = new Map<string, DesktopIpc.DesktopIpcHandleListener>();
          const ipc = DesktopIpc.make(
            {
              removeHandler: vi.fn(),
              handle: (channel, registered) => {
                handlers.set(channel, registered);
              },
              removeAllListeners: vi.fn(),
              on: vi.fn(),
            },
            () => Effect.succeed(true),
          );
          const environmentId = EnvironmentId.make("environment::local");
          const threadId = ThreadId.make("thread:contained");
          const container = {
            threadId,
            host: "0123456789abcdef01234567.localhost",
          };

          yield* ipc.handle(PreviewIpc.getPreviewConfig);
          yield* ipc.handle(PreviewIpc.closeContainerPreview);

          const configHandler = handlers.get(PreviewIpc.getPreviewConfig.channel)!;
          const closeHandler = handlers.get(PreviewIpc.closeContainerPreview.channel)!;

          const configResult = yield* Effect.promise(async () =>
            configHandler(
              { sender: { id: 9 } },
              {
                environmentId,
                profileId: DEFAULT_BROWSER_PROFILE_ID,
                tunnelLoopback: false,
                container,
              },
            ),
          );
          expect(configResult).toMatchObject({
            partition: "preview:container:thread:contained",
          });
          expect(routed).toEqual([
            {
              environmentId,
              session: fakeSession,
              tunnelled: true,
              container,
            },
          ]);

          yield* Effect.promise(async () =>
            closeHandler({ sender: { id: 9 } }, { environmentId, threadId }),
          );
          expect(closed).toEqual([{ environmentId, threadId }]);
        }).pipe(
          Effect.provideService(PreviewManager.PreviewManager, {
            getBrowserSession: () => Effect.succeed(fakeSession),
            getBrowserPartition: () => Effect.succeed("preview:container:thread:contained"),
          } as unknown as PreviewManager.PreviewManager["Service"]),
          Effect.provideService(
            LoopbackTunnel.LoopbackTunnel,
            LoopbackTunnel.LoopbackTunnel.of({
              route: (input) => Effect.sync(() => void routed.push(input)),
              closeContainer: (input) => Effect.sync(() => void closed.push(input)),
              resolveAccess: () => Effect.void,
              forward: ({ environmentId: id }) =>
                Effect.fail(
                  new LoopbackTunnel.LoopbackTunnelUnavailableError({ environmentId: id }),
                ),
              stopForward: () => Effect.void,
              forwards: Effect.succeed([]),
              sharesLoopback: () => Effect.succeed(false),
              subscribeForwards: () => Effect.void,
            }),
          ),
          Effect.provideService(DesktopEnvironment.DesktopEnvironment, {
            previewPickPreloadPath: "/app/preview-pick.js",
          } as unknown as DesktopEnvironment.DesktopEnvironment["Service"]),
        ),
      );
    },
  );
});

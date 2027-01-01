import * as NodePath from "@effect/platform-node/NodePath";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as DesktopEnvironment from "./DesktopEnvironment.ts";
import * as DesktopConfig from "./DesktopConfig.ts";

const defaultInput = {
  dirname: "/repo/apps/desktop/dist-electron",
  homeDirectory: "/Users/alice",
  platform: "darwin",
  processArch: "arm64",
  appVersion: "0.0.22",
  appPath: "/Applications/Noli.app/Contents/Resources/app.asar",
  isPackaged: false,
  resourcesPath: "/Applications/Noli.app/Contents/Resources",
  runningUnderArm64Translation: false,
} satisfies DesktopEnvironment.MakeDesktopEnvironmentInput;

const layerEnvironment = (
  overrides: Partial<DesktopEnvironment.MakeDesktopEnvironmentInput> = {},
  env: Record<string, string | undefined> = {},
) =>
  DesktopEnvironment.layer({
    ...defaultInput,
    ...overrides,
  }).pipe(
    Layer.provide(
      Layer.mergeAll(NodeServices.layer, NodePath.layerPosix, DesktopConfig.layerTest(env)),
    ),
  );

const makeEnvironment = (
  overrides: Partial<DesktopEnvironment.MakeDesktopEnvironmentInput> = {},
  env: Record<string, string | undefined> = {},
) => DesktopEnvironment.DesktopEnvironment.pipe(Effect.provide(layerEnvironment(overrides, env)));

describe("DesktopEnvironment", () => {
  it.effect("uses the packaged Windows server sidecar as the backend root", () =>
    Effect.gen(function* () {
      const environment = yield* makeEnvironment({
        platform: "win32",
        isPackaged: true,
        appPath: "/install/resources/app.asar",
        resourcesPath: "/install/resources",
      });

      assert.equal(environment.appRoot, "/install/resources/app.asar");
      assert.equal(environment.serverRoot, "/install/resources/server.asar");
      assert.equal(
        environment.backendEntryPath,
        "/install/resources/server.asar/apps/server/dist/bin.mjs",
      );
      assert.equal(
        environment.clientAssetsDir,
        "/install/resources/server.asar/apps/server/dist/client",
      );
    }),
  );

  it.effect("keeps implicit development state separate from production state", () =>
    Effect.gen(function* () {
      const development = yield* makeEnvironment(
        {},
        { VITE_DEV_SERVER_URL: "http://localhost:5173" },
      );
      const production = yield* makeEnvironment();

      assert.equal(development.stateDir, "/Users/alice/.noli/dev");
      assert.equal(production.stateDir, "/Users/alice/.noli/userdata");
    }),
  );

  it.effect(
    "isolates packaged Canary home, stage label, and platform ids from inherited NOLI_HOME",
    () =>
      Effect.gen(function* () {
        const canaryVersion = "0.2.6-canary.20261221.1";
        const canary = yield* makeEnvironment(
          { appVersion: canaryVersion, isPackaged: true, platform: "linux" },
          { NOLI_HOME: "/data/production" },
        );
        assert.equal(canary.isCanary, true);
        assert.equal(canary.branding.stageLabel, "Canary");
        assert.equal(canary.displayName, "Noli (Canary)");
        assert.equal(canary.baseDir, "/Users/alice/.noli-canary");
        assert.equal(canary.stateDir, "/Users/alice/.noli-canary/userdata");
        assert.equal(canary.appUserModelId, "codes.noli.canary");
        assert.equal(canary.linuxDesktopEntryName, "com.noli.Noli.Canary.desktop");

        const canaryCustom = yield* makeEnvironment(
          { appVersion: canaryVersion, isPackaged: true },
          { NOLI_HOME: "/data/production", NOLI_CANARY_HOME: "/data/canary" },
        );
        assert.equal(canaryCustom.baseDir, "/data/canary");

        const canaryDev = yield* makeEnvironment(
          { appVersion: canaryVersion, isPackaged: false },
          { VITE_DEV_SERVER_URL: "http://localhost:5173" },
        );
        assert.equal(canaryDev.isCanary, false);
        assert.equal(canaryDev.stateDir, "/Users/alice/.noli/dev");
      }),
  );
});

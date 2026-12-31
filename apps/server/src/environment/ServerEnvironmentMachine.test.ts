import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@noli/shared/HostProcess";
import { assert, describe, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as ProcessRunner from "../processRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ServerMachine from "./ServerEnvironmentMachine.ts";

const windows = (output: Effect.Effect<string>, settings = {}) =>
  ServerMachine.layerProbed.pipe(
    Layer.provide(
      Layer.succeed(
        ProcessRunner.ProcessRunner,
        ProcessRunner.ProcessRunner.of({
          run: () =>
            Effect.map(output, (stdout) => ({
              stdout,
              stderr: "",
              code: 0 as never,
              timedOut: false,
              stdoutTruncated: false,
              stderrTruncated: false,
              stdoutInvalidUtf8: false,
              stderrInvalidUtf8: false,
            })),
        }),
      ),
    ),
    Layer.provide(ServerSettings.layerTest(settings)),
    Layer.provide(Layer.succeed(HostProcess.Platform, "win32")),
    Layer.provideMerge(NodeServices.layer),
  );

describe("ServerMachine on Windows", () => {
  it.effect("answers without waiting for the probe, then says what it found", () =>
    Effect.gen(function* () {
      const probe = yield* Deferred.make<string>();
      yield* Effect.gen(function* () {
        const machine = yield* ServerMachine.ServerMachine;
        assert.isNull(yield* machine.detectedNow);
        assert.isNull(yield* machine.shown);
        yield* Deferred.succeed(
          probe,
          JSON.stringify({
            chassis: 10,
            vendor: "LENOVO",
            product: "20XW",
            version: "ThinkPad X1",
          }),
        );
        const [shown] = yield* machine.shownChanges.pipe(Stream.take(1), Stream.runCollect);
        assert.deepEqual(shown, {
          kind: "laptop",
          look: { icon: "thinkpad", badge: "windows" },
        });
        assert.deepEqual(yield* machine.shown, shown);
      }).pipe(Effect.provide(windows(Deferred.await(probe))));
    }),
  );

  it.effect(
    "keeps what it learned when a query failed, and sends a badge from a newer version",
    () =>
      Effect.gen(function* () {
        const machine = yield* ServerMachine.ServerMachine;
        assert.deepEqual(yield* machine.detected, {
          kind: null,
          look: { icon: "dell", badge: "windows" },
        });
        const shown = yield* machine.shown;
        assert.deepEqual(shown?.look, { icon: "dell", badge: "from-the-future" });
      }).pipe(
        Effect.provide(
          windows(
            Effect.succeed(JSON.stringify({ chassis: null, vendor: "Dell Inc.", product: null })),
            { environmentBadge: "from-the-future" },
          ),
        ),
      ),
  );
});

import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";

import * as MeshControl from "./MeshControl.ts";
import * as MeshControlTestkit from "./MeshControl.testkit.ts";
import * as MeshForward from "./MeshForward.ts";

it.effect(
  "delegates portFor and close to the helper without caching ports or closing on exit",
  () =>
    Effect.gen(function* () {
      const opened = yield* Ref.make<ReadonlyArray<string>>([]);
      const closed = yield* Ref.make<ReadonlyArray<string>>([]);
      const nextPort = yield* Ref.make(41_000);
      const server = "a".repeat(64);
      const layer = MeshForward.layer.pipe(
        Layer.provide(
          MeshControlTestkit.layer(Effect.die("status is not reached"), {
            forwardOpen: (instanceId) =>
              Ref.update(opened, (all) => [...all, instanceId]).pipe(
                Effect.andThen(Ref.updateAndGet(nextPort, (port) => port + 1)),
              ),
            forwardClose: (instanceId) =>
              Ref.update(closed, (all) => [...all, instanceId]).pipe(
                Effect.andThen(Effect.fail(new MeshControl.MeshHelperUnavailableError({}))),
              ),
          }),
        ),
      );

      yield* Effect.gen(function* () {
        const forward = yield* MeshForward.MeshForward;
        // Each call queries the helper so a helper restart's new port is picked up immediately.
        expect(yield* forward.portFor(server)).toBe(41_001);
        expect(yield* forward.portFor(server)).toBe(41_002);
        // close ignores helper errors so forgetServer never fails if the helper is already down.
        yield* forward.close(server);
      }).pipe(Effect.scoped, Effect.provide(layer));

      expect(yield* Ref.get(opened)).toEqual([server, server]);
      // Scope teardown must NOT call forwardClose: short-lived CLI commands share the running helper.
      expect(yield* Ref.get(closed)).toEqual([server]);
    }),
);

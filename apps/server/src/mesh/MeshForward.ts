import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as MeshControl from "./MeshControl.ts";

/**
 * Carries this machine's ordinary HTTP and WebSocket traffic to a paired server through helper-
 * owned loopback listeners (`forward_open` / `forward_close`). The helper dials each accepted
 * loopback connection as forwarded so the paired server grants nothing on this device's identity
 * alone over it.
 */
export class MeshForward extends Context.Service<
  MeshForward,
  {
    readonly portFor: (instanceId: string) => Effect.Effect<number, MeshControl.MeshControlError>;
    readonly close: (instanceId: string) => Effect.Effect<void>;
  }
>()("noli/mesh/MeshForward") {}

const make = Effect.gen(function* () {
  const control = yield* MeshControl.MeshControl;

  // No local port cache and no shutdown finalizer: the helper owns listener retirement on
  // disconnect/denial/restart, and short-lived CLI commands share the running server's helper.
  return MeshForward.of({
    portFor: Effect.fn("MeshForward.portFor")(function* (instanceId) {
      return yield* control.forwardOpen(instanceId);
    }),
    close: Effect.fn("MeshForward.close")(function* (instanceId) {
      yield* control.forwardClose(instanceId).pipe(Effect.ignore);
    }),
  });
});

export const layer = Layer.effect(MeshForward, make);

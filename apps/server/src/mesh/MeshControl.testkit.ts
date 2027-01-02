import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as MeshControl from "./MeshControl.ts";
import * as MeshForward from "./MeshForward.ts";

type Shape = MeshControl.MeshControl["Service"];

const unavailable = () => Effect.fail(new MeshControl.MeshHelperUnavailableError({}));

/**
 * A helper that reports `status` and reaches no server: it accepts every request, its status
 * never changes, and pairing or dialing fails as if the helper were down. `overrides` replace any
 * of these.
 */
export const layer = (
  status: Effect.Effect<MeshControl.HelperStatus, MeshControl.MeshControlError>,
  overrides: Partial<Shape> = {},
) => {
  const defaultStatusStream: Shape["statusStream"] = (options) =>
    overrides.statusWait !== undefined
      ? Stream.fail(MeshControl.helperRefusal("unknown control operation"))
      : Stream.concat(
          Stream.fromEffect(
            Effect.map(status, (current) => {
              const update: MeshControl.HelperStatusUpdate = { seq: 1, status: current };
              options?.onFrame?.(update);
              return update;
            }),
          ),
          Stream.never,
        );
  return Layer.succeed(
    MeshControl.MeshControl,
    MeshControl.MeshControl.of({
      request: () => Effect.succeed(null),
      status,
      statusAfter: () => status,
      startPairing: unavailable,
      dial: unavailable,
      sshInfo: unavailable,
      shareDial: unavailable,
      sshDial: unavailable,
      contextRequest: unavailable,
      forwardOpen: unavailable,
      forwardClose: unavailable,
      forwardList: unavailable(),
      statusWait: (afterSeq) =>
        afterSeq === 0
          ? Effect.map(status, (current) => ({ seq: 1, status: current }))
          : Effect.never,
      statusStream: defaultStatusStream,
      containerCapabilities: unavailable,
      openContainerPolicy: unavailable,
      c2cRegister: (session, input) => session.c2cRegister(input),
      editorRegister: (session, input) => session.editorRegister(input),
      grantRenew: (session, input) => session.grantRenew(input),
      grantRevoke: (session, input) => session.grantRevoke(input),
      brokerState: (session, input) => session.brokerState(input),
      attachmentInvalidate: (session, input) => session.attachmentInvalidate(input),
      sshContainerDial: unavailable,
      sshInfoSelf: unavailable,
      ...overrides,
    }),
  );
};

/** No helper and no forward ports: for tests whose links never go over Mesh. */
export const layerNoMesh = Layer.merge(
  layer(unavailable()),
  Layer.mock(MeshForward.MeshForward)({}),
);

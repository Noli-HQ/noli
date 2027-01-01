import * as Layer from "effect/Layer";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerClaudeLaunch from "./ContainerClaudeLaunch.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerSpawnGuard from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";

/** Transport-only container layers (no SQLite dependency) for attaching ContainerIngress to HTTP. */
export const layerTransport = ContainerIngress.layer.pipe(Layer.provideMerge(ContainerPaths.layer));

/** Wraps ChildProcessSpawner below SQLite using the live registry hydrated by ContainerStore. */
export const layerGuardedSpawner = ContainerSpawnGuard.guardChildProcessSpawnerLayer.pipe(
  Layer.provideMerge(ContainerSpawnGuard.layerGlobal),
);

/** Composes all M1 container services so `noliServerLayers.ts` wires them in one seam. */
export const layer = (() => {
  const store = ContainerStore.layer;
  const git = ContainerGit.layer.pipe(Layer.provide(layerTransport));
  const tools = ContainerToolsVolume.layer;
  const broker = ContainerBroker.layer.pipe(Layer.provide(layerTransport));
  const runtime = ContainerRuntime.layer.pipe(Layer.provide(Layer.mergeAll(layerTransport, tools)));
  const reconciler = ContainerReconciler.layer.pipe(
    Layer.provide(Layer.mergeAll(layerTransport, store, git, runtime, broker)),
  );
  const claudeLaunch = ContainerClaudeLaunch.layer.pipe(
    Layer.provide(Layer.mergeAll(layerTransport, store, reconciler, broker)),
  );

  return Layer.mergeAll(
    layerTransport,
    store,
    git,
    tools,
    broker,
    runtime,
    reconciler,
    claudeLaunch,
  );
})();

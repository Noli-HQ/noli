import * as Layer from "effect/Layer";

import * as ConfinedWorkspaces from "./ConfinedWorkspaces.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerClaudeLaunch from "./ContainerClaudeLaunch.ts";
import * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerGitCredentials from "./ContainerGitCredentials.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPtyAdapter from "./ContainerPtyAdapter.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerSpawnGuard from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerTranscripts from "./ContainerTranscripts.ts";
import * as ConfinedFileSystem from "./confinedFileSystem.ts";

/** Transport-only container layers (no SQLite dependency) for attaching ContainerIngress to HTTP. */
export const layerTransport = ContainerIngress.layer.pipe(Layer.provideMerge(ContainerPaths.layer));

/** Wraps ChildProcessSpawner below SQLite using the live registry hydrated by ContainerStore. */
export const layerGuardedSpawner = ContainerSpawnGuard.guardChildProcessSpawnerLayer.pipe(
  Layer.provideMerge(ContainerSpawnGuard.layerGlobal),
);

/** Defense-in-depth FileSystem wrapper refusing host paths inside confined container worktrees. */
export const layerGuardedFileSystem = ConfinedFileSystem.guardFileSystemLayer;

/** Single memoized ContainerStore layer shared by ContainerLayers and Docker hiding (F7). */
export const layerStore = ContainerStore.layer;

/** Composes all container services so `noliServerLayers.ts` wires them in one seam. */
export const layer = (() => {
  const stage0 = Layer.mergeAll(layerTransport, layerStore, ContainerGitCredentials.layer);
  const stage1 = Layer.mergeAll(
    ContainerTarget.layer,
    ConfinedWorkspaces.layer,
    ContainerGit.layer,
    ContainerOverlays.layer,
    ContainerInputs.layer,
    ContainerToolsVolume.layer,
    ContainerBroker.layer,
  ).pipe(Layer.provideMerge(stage0));
  const stage2 = Layer.mergeAll(ContainerGitAuthz.layer, ContainerRuntime.layer).pipe(
    Layer.provideMerge(stage1),
  );
  const stage3 = ContainerApprovals.layer.pipe(Layer.provideMerge(stage2));
  const stage4 = ContainerReconciler.layer.pipe(Layer.provideMerge(stage3));
  const stage5 = Layer.mergeAll(
    ContainerInspector.layer,
    ContainerPtyAdapter.layer,
    ContainerClaudeLaunch.layer,
  ).pipe(Layer.provideMerge(stage4));
  const stage6 = ContainerFiles.layer.pipe(Layer.provideMerge(stage5));
  return ContainerTranscripts.layer.pipe(Layer.provideMerge(stage6));
})();

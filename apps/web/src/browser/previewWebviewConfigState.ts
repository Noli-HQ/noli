import { useAtomValue } from "@effect/atom-react";
import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type {
  DesktopPreviewBridge,
  DesktopPreviewContainerInput,
  DesktopPreviewWebviewConfig,
} from "@noli/contracts/ipc";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

import { previewBridge } from "~/components/preview/previewBridge";
import { environmentCatalog } from "~/connection/catalog";
import { containerEnvironment } from "~/state/containers";

import { tunnelsEnvironmentLoopback } from "./browserTargetResolver";
import { containerPreviewHost } from "./previewContainer";

const PREVIEW_CONFIG_STALE_TIME_MS = 5 * 60_000;
const PREVIEW_CONFIG_IDLE_TTL_MS = 10 * 60_000;

export class PreviewWebviewBridgeUnavailableError extends Schema.TaggedError<PreviewWebviewBridgeUnavailableError>()(
  "PreviewWebviewBridgeUnavailableError",
  { environmentId: Schema.String },
) {
  override get message(): string {
    return `Desktop preview configuration is unavailable for environment "${this.environmentId}".`;
  }
}

export class PreviewWebviewConfigLoadError extends Schema.TaggedError<PreviewWebviewConfigLoadError>()(
  "PreviewWebviewConfigLoadError",
  {
    environmentId: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Failed to load desktop preview configuration for environment "${this.environmentId}".`;
  }
}

export const PreviewWebviewConfigError = Schema.Union([
  PreviewWebviewBridgeUnavailableError,
  PreviewWebviewConfigLoadError,
]);
export type PreviewWebviewConfigError = typeof PreviewWebviewConfigError.Type;

type PreviewConfigBridge = Pick<DesktopPreviewBridge, "getPreviewConfig">;

const loadPreviewWebviewConfig = (
  environmentId: EnvironmentId,
  profileId: string | undefined,
  tunnelLoopback: boolean,
  container?: DesktopPreviewContainerInput,
  bridge: PreviewConfigBridge | null = previewBridge,
): Effect.Effect<DesktopPreviewWebviewConfig, PreviewWebviewConfigError> => {
  if (bridge === null) {
    return Effect.fail(new PreviewWebviewBridgeUnavailableError({ environmentId }));
  }

  return Effect.tryPromise({
    try: () => bridge.getPreviewConfig(environmentId, profileId, tunnelLoopback, container),
    catch: (cause) => new PreviewWebviewConfigLoadError({ environmentId, cause }),
  });
};

// Atom.family needs a primitive key; keep profile last so delimiter-containing ids round-trip.
const CONFIG_KEY_DELIMITER = "\u0000";

const configKey = (environmentId: EnvironmentId, profileId: string | undefined): string =>
  `${environmentId}${CONFIG_KEY_DELIMITER}${profileId ?? ""}`;

const parseConfigKey = (key: string): { environmentId: EnvironmentId; profileId?: string } => {
  const delimiter = key.indexOf(CONFIG_KEY_DELIMITER);
  const environmentId = (delimiter === -1 ? key : key.slice(0, delimiter)) as EnvironmentId;
  const profileId = delimiter === -1 ? "" : key.slice(delimiter + CONFIG_KEY_DELIMITER.length);
  return {
    environmentId,
    ...(profileId === "" ? {} : { profileId }),
  };
};

const previewWebviewConfigAtom = Atom.family((key: string) => {
  const { environmentId, profileId } = parseConfigKey(key);
  // The catalog knows the target before the environment connects, and a change re-routes the partition.
  return Atom.make((get) =>
    loadPreviewWebviewConfig(
      environmentId,
      profileId,
      tunnelsEnvironmentLoopback(
        get(environmentCatalog.catalogValueAtom).entries.get(environmentId)?.target,
      ),
    ),
  ).pipe(
    Atom.swr({
      staleTime: PREVIEW_CONFIG_STALE_TIME_MS,
      revalidateOnMount: true,
    }),
    Atom.setIdleTTL(PREVIEW_CONFIG_IDLE_TTL_MS),
    Atom.withLabel(`preview:webview-config:${key}`),
  );
});

const containerStoppedAtom = Atom.family((key: string) => {
  const [environment, thread] = JSON.parse(key) as [string, string];
  const environmentId = EnvironmentId.make(environment);
  const threadId = ThreadId.make(thread);
  return Atom.make((get): boolean => {
    if (!get(containerEnvironment.listBlocked.permissionAtom(environmentId))) return false;
    const snapshot = AsyncResult.getOrElse(
      get(containerEnvironment.state({ environmentId, input: { threadId } })),
      () => null,
    );
    return snapshot !== null && snapshot.record.actualState !== "running";
  }).pipe(Atom.withLabel(`preview:container-stopped:${key}`));
});

/**
 * One container's session, which every tab of it shares whatever its profile. The desktop's way
 * into the container closes with the container or its last tab, and opens again when it restarts.
 */
const containerWebviewConfigAtom = Atom.family((key: string) => {
  const [environment, thread] = JSON.parse(key) as [string, string];
  const environmentId = EnvironmentId.make(environment);
  const threadId = ThreadId.make(thread);
  return Atom.make((get) => {
    const stopped = get(containerStoppedAtom(key));
    const open = Option.exists(
      get.self<AsyncResult.AsyncResult<DesktopPreviewWebviewConfig, PreviewWebviewConfigError>>(),
      AsyncResult.isSuccess,
    );
    // Never settling keeps the tab's page while its container is down; the earlier
    // running build's finalizer already closed the container preview on stop.
    if (stopped && open) return Effect.never;
    get.addFinalizer(() => {
      void previewBridge?.closeContainerPreview?.(environmentId, threadId).catch(() => undefined);
    });
    return loadPreviewWebviewConfig(environmentId, undefined, true, {
      threadId,
      host: containerPreviewHost(threadId),
    });
  }).pipe(Atom.setIdleTTL(0), Atom.withLabel(`preview:container-webview-config:${key}`));
});

export function usePreviewWebviewConfig(
  environmentId: EnvironmentId,
  profileId: string | undefined,
  container: ThreadId | null,
): DesktopPreviewWebviewConfig | null {
  const result = useAtomValue(
    container === null
      ? previewWebviewConfigAtom(configKey(environmentId, profileId))
      : containerWebviewConfigAtom(JSON.stringify([environmentId, container])),
  );
  return AsyncResult.getOrElse(result, () => null);
}

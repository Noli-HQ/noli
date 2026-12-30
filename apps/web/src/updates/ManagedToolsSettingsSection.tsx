import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import { formatRelativeTimeLabel } from "@noli/client-runtime/relative-time";
import { squashAtomCommandFailure } from "@noli/client-runtime/state/runtime";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ManagedToolKey, ManagedToolStatus } from "@noli/contracts/managedTools";
import { type MeshStatus, meshUpdateRunning } from "@noli/contracts/mesh";
import { ProviderDriverKind } from "@noli/contracts/providerInstance";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { mSource, msg, T, useGT, useMessages, Var } from "gt-react";
import { ChevronRightIcon, PlusIcon, SlidersHorizontalIcon } from "lucide-react";
import { type ReactNode, useContext, useEffect, useRef, useState } from "react";

import { NoliLogo } from "../components/brand/NoliLogo";
import { ProviderPackageIcon } from "../components/chat/ProviderPackageIcon";
import {
  AntigravityIcon,
  ClaudeCodeIcon,
  CloudflareIcon,
  CodexIcon,
  GiteaIcon,
} from "../components/Icons";
import { providerClients } from "../components/settings/providerDriverMeta";
import {
  isVisibleServerUpdateFailure,
  type MeshServerUpdateController,
  MeshServerUpdateText,
  meshUpdateChecking,
  meshUpdateOffered,
  OwnUpdate,
  updateFailureKey,
} from "../components/settings/MeshServerUpdate";
import {
  SettingsRow,
  SettingsSearchTarget,
  SettingsSection,
} from "../components/settings/settingsLayout";
import { Badge } from "../components/ui/badge";
import { Button } from "../components/ui/button";
import { Checkbox } from "../components/ui/checkbox";
import { Switch } from "../components/ui/switch";
import { clientSettleBudgetMs, releaseCheckAnswered } from "../firstRun/firstRunSteps.logic";
import { useNowMinute } from "../hooks/useNowMinute";
import { cn, randomUUID } from "../lib/utils";
import { checkForServerUpdates, meshRequestUpdate, meshServerUpdatesAtom } from "../mesh/updates";
import { getSourceControlPresentationForKind } from "../sourceControlPresentation";
import { environmentAtomList, environmentIdsKey } from "../state/environmentAtomList";
import {
  type EnvironmentPresentation,
  useEnvironments,
  usePrimaryEnvironmentId,
} from "../state/environments";
import { serverEnvironment } from "../state/server";
import { useAtomCommand } from "../state/use-atom-command";
import { waitForQuerySettled } from "../state/waitForQuerySettled";
import { textDirection } from "../textDirection";
import {
  checkForDesktopUpdate,
  desktopUpdatesAtom,
  getDesktopUpdatesBridge,
  installDesktopUpdate,
} from "./desktopUpdates";
import {
  canCheckForDesktopUpdate,
  canInstallDesktopUpdate,
  currentFailure,
  describeOffer,
  desktopUpdateProgress,
} from "./desktopUpdates.logic";
import { DesktopUpdateRecoveryRow, DesktopUpdateSettingsRows } from "./DesktopUpdateSettings";
import type { MessageResolver } from "../i18n/messages";
import {
  type InstallableToolCandidate,
  installableToolCandidates,
  installedToolSummaries,
  lastManagedToolsCheck,
  MANAGED_TOOL_CATEGORIES,
  type ManagedToolCategory,
  managedToolGroups,
  managedToolProgressLabel,
  type ManagedToolRow,
  type ManagedToolsMachine,
  type ManagedToolUpdateTarget,
} from "./managedTools.logic";
import {
  managedToolsMaintainAtom,
  managedToolsStateAtom,
  managedToolsStatesAtom,
} from "./useManagedTool";

const managedToolsSettingsWriteAtom = environmentAtomList(
  "web-managed-tools-settings-write",
  serverEnvironment.updateSettings.permissionAtom,
);

const GitHubToolIcon = getSourceControlPresentationForKind("github").Icon;
const GitLabToolIcon = getSourceControlPresentationForKind("gitlab").Icon;
const CursorOriginToolIcon = getSourceControlPresentationForKind("cursor-origin").Icon;
const GitCafeToolIcon = getSourceControlPresentationForKind("gitcafe").Icon;
const openCodeToolIcon = providerClients.get(ProviderDriverKind.make("opencode"))?.icon ?? null;

export function ManagedToolIcon({
  tool,
  className,
}: {
  readonly tool: ManagedToolKey;
  readonly className?: string;
}) {
  const size = cn("size-5 shrink-0", className);
  switch (tool) {
    case "claude-code":
      return <ClaudeCodeIcon className={size} aria-hidden />;
    case "codex":
      return <CodexIcon className={cn("text-foreground", size)} aria-hidden />;
    case "antigravity":
      return <AntigravityIcon className={size} aria-hidden />;
    case "opencode":
      return openCodeToolIcon ? (
        <ProviderPackageIcon icon={openCodeToolIcon} className={size} aria-hidden />
      ) : null;
    case "gh":
      return <GitHubToolIcon className={cn("text-foreground", size)} />;
    case "glab":
      return <GitLabToolIcon className={size} />;
    case "origin":
      return <CursorOriginToolIcon className={cn("text-foreground", size)} />;
    case "gt":
      return <GiteaIcon className={size} aria-hidden />;
    case "cafe":
      return <GitCafeToolIcon className={size} />;
    case "cloudflared":
      return <CloudflareIcon className={size} aria-hidden />;
  }
}

type ManagedToolTarget = Pick<ManagedToolUpdateTarget, "environmentId" | "tool">;

const pendingKey = (target: ManagedToolTarget) => `${target.environmentId}:${target.tool}`;

/**
 * Classifies the result of `waitForQuerySettled` for a single tool release check.
 * `undefined` means the query aborted/timed out or failed before settling, distinct from a
 * completed check with no available release (`null` or `offer === null`).
 */
export function resolveSettledToolOffer(
  settled: ManagedToolStatus | null | undefined,
  fallbackToolLabel: string,
  machineLabel: string,
  resolve: MessageResolver = mSource,
):
  | { readonly ok: true; readonly offerId: string }
  | { readonly ok: false; readonly error: string } {
  if (settled === undefined) {
    return {
      ok: false,
      error: resolve(
        msg`Could not finish the release check on ${{ machine: machineLabel }}. Try again.`,
      ),
    };
  }
  if (settled?.offer?.id) {
    return { ok: true, offerId: settled.offer.id };
  }
  return {
    ok: false,
    error:
      settled?.checkError ??
      resolve(
        msg`No release of ${{ tool: settled?.label ?? fallbackToolLabel }} is available for ${{ machine: machineLabel }}.`,
      ),
  };
}

export interface ManagedToolsFleetController {
  readonly machines: ReadonlyArray<ManagedToolsMachine>;
  readonly allToolEnvironments: ReadonlyArray<EnvironmentPresentation>;
  readonly writableIds: ReadonlyArray<EnvironmentId>;
  readonly pending: ReadonlySet<string>;
  readonly checking: boolean;
  readonly checkAllTools: () => Promise<void>;
  readonly setAutomatic: (environmentId: EnvironmentId, enabled: boolean) => Promise<unknown>;
  readonly installOffer: (target: ManagedToolUpdateTarget) => Promise<void>;
  readonly rollback: (target: ManagedToolTarget) => Promise<void>;
  readonly cancel: (target: ManagedToolTarget) => Promise<unknown>;
  readonly checkAndInstallTool: (
    tool: ManagedToolKey,
    targetEnvironmentIds: ReadonlyArray<EnvironmentId>,
  ) => Promise<string | null>;
}

/**
 * Loads managed-tools state and commands across all connected machines. Shared across
 * Settings → Noli Mesh views with a synchronous per-(machine, tool) single-flight admission guard.
 */
export function useManagedToolsFleet(): ManagedToolsFleetController {
  const gt = useGT();
  const messages = useMessages();
  const registry = useContext(RegistryContext);
  const { environments } = useEnvironments();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const [pending, setPending] = useState<ReadonlySet<string>>(new Set());
  const [checking, setChecking] = useState(false);
  const inFlightRef = useRef<Set<string>>(new Set());

  const allToolEnvironments = environments
    .filter((environment) => environment.serverConfig?.environment.capabilities.managedTools)
    .toSorted(
      (a, b) =>
        Number(b.environmentId === primaryEnvironmentId) -
        Number(a.environmentId === primaryEnvironmentId),
    );
  const served = allToolEnvironments.filter(
    (environment) => environment.connection.phase === "connected",
  );
  const idsKey = environmentIdsKey(served.map((environment) => environment.environmentId));
  const states = useAtomValue(managedToolsStatesAtom(idsKey));
  const maintain = useAtomValue(managedToolsMaintainAtom(idsKey));
  const settingsWrite = useAtomValue(managedToolsSettingsWriteAtom(idsKey));
  const checkAllCmd = useAtomCommand(
    serverEnvironment.checkManagedTools,
    gt`Check for tool updates`,
  );
  const checkSilent = useAtomCommand(serverEnvironment.checkManagedTools, { reportFailure: false });
  const install = useAtomCommand(serverEnvironment.installManagedTool, gt`Install tool`);
  const installSilent = useAtomCommand(serverEnvironment.installManagedTool, {
    reportFailure: false,
  });
  const rollbackCmd = useAtomCommand(serverEnvironment.rollbackManagedTool, gt`Roll back tool`);
  const cancelCmd = useAtomCommand(serverEnvironment.cancelManagedTool, gt`Cancel tool update`);
  const updateSettings = useAtomCommand(
    serverEnvironment.updateSettings,
    gt`Change automatic tool checks`,
  );

  const machines: ManagedToolsMachine[] = served.map((environment, index) => {
    const result = states[index];
    return {
      environmentId: environment.environmentId,
      label:
        environment.environmentId === primaryEnvironmentId
          ? gt`${{ machine: environment.label }} (this machine)`
          : environment.label,
      state: result !== undefined && AsyncResult.isSuccess(result) ? result.value : null,
      canMaintain: maintain[index] === true,
    };
  });
  const writableIds = served.flatMap((environment, index) =>
    settingsWrite[index] === true ? [environment.environmentId] : [],
  );

  const markPending = (key: string, active: boolean) => {
    if (active) {
      inFlightRef.current.add(key);
      setPending((current) => new Set(current).add(key));
    } else {
      inFlightRef.current.delete(key);
      setPending((current) => {
        if (!current.has(key)) return current;
        const next = new Set(current);
        next.delete(key);
        return next;
      });
    }
  };

  const track = async (target: ManagedToolTarget, run: () => Promise<unknown>) => {
    const key = pendingKey(target);
    if (inFlightRef.current.has(key)) return;
    markPending(key, true);
    try {
      await run();
    } finally {
      markPending(key, false);
    }
  };

  const installOffer = (target: ManagedToolUpdateTarget) =>
    track(target, () =>
      install({
        environmentId: target.environmentId,
        input: { tool: target.tool, offerId: target.offerId, operationId: randomUUID() },
      }),
    );

  const rollback = (target: ManagedToolTarget) =>
    track(target, () =>
      rollbackCmd({ environmentId: target.environmentId, input: { tool: target.tool } }),
    );

  const cancel = (target: ManagedToolTarget) =>
    cancelCmd({ environmentId: target.environmentId, input: { tool: target.tool } });

  const checkAllTools = async () => {
    if (machines.length === 0) return;
    setChecking(true);
    try {
      await Promise.all(
        machines.map((machine) => checkAllCmd({ environmentId: machine.environmentId, input: {} })),
      );
    } finally {
      setChecking(false);
    }
  };

  const setAutomatic = (environmentId: EnvironmentId, enabled: boolean) =>
    updateSettings({ environmentId, input: { patch: { managedToolChecks: enabled } } });

  const checkAndInstallTool = async (
    tool: ManagedToolKey,
    targetEnvironmentIds: ReadonlyArray<EnvironmentId>,
  ): Promise<string | null> => {
    let firstError: string | null = null;
    await Promise.all(
      targetEnvironmentIds.map(async (environmentId) => {
        const env = allToolEnvironments.find((entry) => entry.environmentId === environmentId);
        const machine = machines.find((entry) => entry.environmentId === environmentId);
        const status = machine?.state?.tools.find((entry) => entry.tool === tool) ?? null;
        if (env === undefined || machine === undefined || !machine.canMaintain) {
          firstError ??= gt`${{ machine: env?.label ?? environmentId }} is no longer available to install tools.`;
          return;
        }

        const key = pendingKey({ environmentId, tool });
        if (inFlightRef.current.has(key)) {
          firstError ??= gt`An install for this tool is already in progress.`;
          return;
        }
        markPending(key, true);

        try {
          const capabilities = env.serverConfig?.environment.capabilities;
          const includeSourceControl = capabilities?.managedSourceControl === true;
          const includePublicIngress = capabilities?.friendsPublicIngress === true;

          let offerId = status?.offer?.id ?? null;
          if (offerId === null) {
            const prevCheckedAt = status?.checkedAt ?? null;
            if (!status?.checking) {
              const checked = await checkSilent({
                environmentId,
                input: {
                  tool,
                  ...(includeSourceControl ? { includeSourceControl: true } : {}),
                  ...(includePublicIngress ? { includePublicIngress: true } : {}),
                },
              });
              if (checked._tag !== "Success") {
                const cause = squashAtomCommandFailure(checked);
                firstError ??=
                  cause instanceof Error
                    ? (thrownErrorMessage(cause, messages) ?? cause.message)
                    : gt`Could not check for updates.`;
                return;
              }
            }

            const settled = await waitForQuerySettled({
              registry,
              atom: managedToolsStateAtom(environmentId, {
                includeSourceControl,
                includePublicIngress,
              }),
              settle: (managedState) => {
                if (managedState === null) return undefined;
                const current = managedState.tools.find((entry) => entry.tool === tool);
                return releaseCheckAnswered(current, prevCheckedAt) ? (current ?? null) : undefined;
              },
              signal: AbortSignal.timeout(clientSettleBudgetMs(tool)),
            });
            const resolved = resolveSettledToolOffer(
              settled,
              status?.label ?? tool,
              machine.label,
              messages,
            );
            if (!resolved.ok) {
              firstError ??= resolved.error;
              return;
            }
            offerId = resolved.offerId;
          }

          const admitted = await installSilent({
            environmentId,
            input: { tool, offerId, operationId: randomUUID() },
          });
          if (admitted._tag !== "Success") {
            const cause = squashAtomCommandFailure(admitted);
            firstError ??=
              cause instanceof Error
                ? (thrownErrorMessage(cause, messages) ?? cause.message)
                : gt`Could not install tool.`;
          }
        } finally {
          markPending(key, false);
        }
      }),
    );
    return firstError;
  };

  return {
    machines,
    allToolEnvironments,
    writableIds,
    pending,
    checking,
    checkAllTools,
    setAutomatic,
    installOffer,
    rollback,
    cancel,
    checkAndInstallTool,
  };
}

const NO_SERVER_UPDATES = Atom.make<
  ReadonlyArray<{
    readonly instanceId: string | null;
    readonly result: AsyncResult.AsyncResult<
      import("@noli/contracts/mesh").MeshUpdateStatus,
      unknown
    >;
    readonly asked: import("../mesh/followUpdate").AskedCheck | null;
  }>
>([]).pipe(Atom.withLabel("mesh:updates:none"));

function useNoliUpdatableMachines(status: MeshStatus | null) {
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const mayUpdatePaired = useAtomValue(meshRequestUpdate.permissionAtom(primaryEnvironmentId));
  const mayUpdateThis = useAtomValue(meshRequestUpdate.permissionAtom(primaryEnvironmentId, {}));
  const desktop = getDesktopUpdatesBridge() !== undefined;
  const machines: ReadonlyArray<string | null> =
    primaryEnvironmentId === null
      ? []
      : [
          ...(mayUpdateThis && !desktop ? [null] : []),
          ...(mayUpdatePaired ? (status?.servers.map((server) => server.instanceId) ?? []) : []),
        ];
  return { primaryEnvironmentId, desktop, machines };
}

/**
 * Compact, zero-accordion Updates & tools section rendered on the Settings → Noli Mesh overview.
 * Surfaces actionable Noli updates directly, summarizes each installed tool to one row with
 * drill-in detail, and keeps Noli's `Update all` strictly separate from per-tool `Update all`.
 */
export function UpdatesAndToolsOverviewSection({
  status,
  fleet,
  serverUpdates,
  filteredMachineId,
  onClearMachineFilter,
  onOpenNoliUpdates,
  onOpenTool,
  onOpenInstallTool,
  onOpenUpdateSettings,
}: {
  readonly status: MeshStatus | null;
  readonly fleet: ManagedToolsFleetController;
  readonly serverUpdates: MeshServerUpdateController;
  readonly filteredMachineId: EnvironmentId | null;
  readonly onClearMachineFilter: () => void;
  readonly onOpenNoliUpdates: () => void;
  readonly onOpenTool: (tool: ManagedToolKey) => void;
  readonly onOpenInstallTool: () => void;
  readonly onOpenUpdateSettings: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const registry = useContext(RegistryContext);
  const now = Date.parse(`${useNowMinute()}:00Z`);
  const {
    primaryEnvironmentId,
    desktop,
    machines: noliMachines,
  } = useNoliUpdatableMachines(status);
  const app = useAtomValue(desktopUpdatesAtom);
  const serverUpdateResults = useAtomValue(
    primaryEnvironmentId !== null && noliMachines.length > 0
      ? meshServerUpdatesAtom(primaryEnvironmentId, noliMachines)
      : NO_SERVER_UPDATES,
  );

  const overviewMachines =
    filteredMachineId === null
      ? fleet.machines
      : fleet.machines.filter((machine) => machine.environmentId === filteredMachineId);
  const installedSummaries = installedToolSummaries(overviewMachines, messages);
  const installCandidates = installableToolCandidates(fleet.machines);
  const anyToolChecking =
    fleet.checking ||
    fleet.machines.some((machine) => machine.state?.tools.some((tool) => tool.checking));
  const anyNoliChecking =
    app.local.checking ||
    app.view?.checking === true ||
    serverUpdateResults.some(({ result, asked }) => meshUpdateChecking(result, asked));
  const checking = anyToolChecking || anyNoliChecking;

  const showNoliRow = desktop || noliMachines.length > 0;
  const showUpdateSettings = desktop || fleet.allToolEnvironments.length > 0;
  const canCheckAnything =
    (desktop && canCheckForDesktopUpdate(app)) ||
    noliMachines.length > 0 ||
    fleet.machines.length > 0;
  if (!showNoliRow && fleet.allToolEnvironments.length === 0) {
    return null;
  }

  const offeredServers = serverUpdateResults.filter(({ result }) => meshUpdateOffered(result));
  const desktopCard = app.view === null ? null : describeOffer(app.view);
  const desktopProgress = app.view === null ? null : desktopUpdateProgress(app.view, app.local);
  const desktopFailure = app.view === null ? null : currentFailure(app.view);
  const ownOffer =
    desktopCard !== null &&
    desktopCard.action !== null &&
    desktopCard.note === null &&
    canInstallDesktopUpdate(app, desktopCard.offer.id)
      ? desktopCard.offer.id
      : null;

  const updateAllNoli = async () => {
    await serverUpdates.start(offeredServers.map(({ instanceId }) => instanceId));
    // Desktop restarts this window, so it always goes last.
    if (ownOffer !== null) await installDesktopUpdate(ownOffer);
  };

  const serverAttentionEntries = serverUpdateResults.filter(({ instanceId, result, asked }) => {
    if (serverUpdates.failures[updateFailureKey(instanceId)] !== undefined) return true;
    if (meshUpdateChecking(result, asked)) return true;
    if (isVisibleServerUpdateFailure(result, asked, instanceId === null)) return true;
    if (!AsyncResult.isSuccess(result)) return false;
    const value = result.value;
    return (
      value.offer !== undefined || value.attempt !== undefined || value.checkError !== undefined
    );
  });
  const desktopHasRealError =
    app.local.error !== null &&
    app.local.error.kind !== "settings" &&
    app.local.error.kind !== "resolve";
  const desktopHasAttention =
    desktop &&
    app.view !== null &&
    (desktopProgress !== null ||
      desktopCard !== null ||
      app.view.checkError !== null ||
      desktopFailure !== null ||
      desktopHasRealError);
  const desktopHasWarning =
    desktop &&
    app.view !== null &&
    (app.view.checkError !== null ||
      desktopFailure !== null ||
      desktopHasRealError ||
      app.view.recovery !== null);
  const serverHasWarning = serverUpdateResults.some(
    ({ instanceId, result, asked }) =>
      serverUpdates.failures[updateFailureKey(instanceId)] !== undefined ||
      isVisibleServerUpdateFailure(result, asked, instanceId === null) ||
      (AsyncResult.isSuccess(result) &&
        (result.value.checkError !== undefined ||
          (result.value.attempt !== undefined && !meshUpdateRunning(result.value)))),
  );
  const noliUpdating =
    desktopProgress !== null ||
    serverUpdateResults.some(
      ({ result }) => AsyncResult.isSuccess(result) && meshUpdateRunning(result.value),
    );
  const noliHasWarning = desktopHasWarning || serverHasWarning;
  const allNoliCheckedUpToDate =
    showNoliRow &&
    !anyNoliChecking &&
    !noliUpdating &&
    !noliHasWarning &&
    (!desktop || (app.view !== null && app.view.checkedMs !== null && desktopCard === null)) &&
    serverUpdateResults.every(
      ({ result }) =>
        AsyncResult.isSuccess(result) &&
        result.value.checkedAt !== undefined &&
        result.value.offer === undefined &&
        result.value.attempt === undefined &&
        result.value.checkError === undefined,
    );

  const noliOfferTotal = offeredServers.length + (ownOffer === null ? 0 : 1);
  const filteredEnv =
    filteredMachineId === null
      ? null
      : (fleet.allToolEnvironments.find((entry) => entry.environmentId === filteredMachineId) ??
        null);
  const latestToolCheck = lastManagedToolsCheck(fleet.machines);
  const latestCheckedMs = Math.max(
    latestToolCheck ?? 0,
    app.view?.checkedMs ?? 0,
    ...serverUpdateResults.map(({ result }) =>
      AsyncResult.isSuccess(result) ? (result.value.checkedAt ?? 0) : 0,
    ),
  );
  const checkedLabel =
    latestCheckedMs > 0
      ? gt`Checked ${{
          time: formatRelativeTimeLabel(new Date(latestCheckedMs).toISOString(), messages, now),
        }}`
      : null;

  const nameOfServer = (instanceId: string | null) => {
    if (instanceId === null) return status?.name ?? gt`This machine`;
    return status?.servers.find((server) => server.instanceId === instanceId)?.name ?? instanceId;
  };

  return (
    <SettingsSection
      title={gt`Updates & tools`}
      headerAction={
        <div className="flex flex-wrap items-center justify-end gap-1.5">
          {installCandidates.length > 0 ? (
            <Button size="xs" variant="outline" onClick={onOpenInstallTool}>
              <PlusIcon className="size-3" aria-hidden />
              {gt`Install tool`}
            </Button>
          ) : null}
          {canCheckAnything ? (
            <Button
              size="xs"
              variant="outline"
              disabled={checking}
              onClick={() => {
                if (desktop && canCheckForDesktopUpdate(app)) void checkForDesktopUpdate();
                if (primaryEnvironmentId !== null && noliMachines.length > 0) {
                  checkForServerUpdates(registry, primaryEnvironmentId, noliMachines);
                }
                void fleet.checkAllTools();
              }}
            >
              {checking ? gt`Checking…` : gt`Check for updates`}
            </Button>
          ) : null}
          {showUpdateSettings ? (
            <Button
              size="icon-xs"
              variant="outline"
              aria-label={gt`Update settings`}
              onClick={onOpenUpdateSettings}
            >
              <SlidersHorizontalIcon className="size-3.5" aria-hidden />
            </Button>
          ) : null}
        </div>
      }
    >
      <DesktopUpdateRecoveryRow />

      {showNoliRow ? (
        <SettingsSearchTarget id="noli-updates">
          <div className="divide-y divide-border/50">
            <div
              className={cn(
                "px-3 sm:px-4",
                noliOfferTotal > 1 ? "grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2" : "",
              )}
            >
              <button
                type="button"
                onClick={onOpenNoliUpdates}
                // The logo is 4px wider than the tool icons: start 8px early so the names line up
                // and the logo stays clear of the focus ring.
                className="-ml-2 flex w-[calc(100%+0.5rem)] min-w-0 items-center justify-between gap-3 py-3 pl-1 text-left transition-colors hover:bg-muted/30 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
              >
                <span className="flex min-w-0 flex-wrap items-center gap-x-2.5 gap-y-0.5">
                  <span className="flex items-center gap-2">
                    <NoliLogo variant="glyph" size={11.2} />
                    <span className="text-sm font-medium text-foreground">Noli</span>
                  </span>
                  {noliOfferTotal > 0 ? (
                    <span className="font-chrome text-xs text-success-foreground">
                      {gt`${{ count: noliOfferTotal }} available`}
                    </span>
                  ) : noliUpdating ? (
                    <span className="font-chrome text-xs text-(--instrument-lit-ink)">
                      {gt`Updating…`}
                    </span>
                  ) : anyNoliChecking ? (
                    <span className="text-xs text-muted-foreground">{gt`Checking…`}</span>
                  ) : noliHasWarning ? (
                    <span className="font-chrome text-xs text-(--instrument-warn)">
                      {gt`Needs attention`}
                    </span>
                  ) : allNoliCheckedUpToDate ? (
                    <span className="text-xs text-muted-foreground">{gt`Up to date`}</span>
                  ) : null}
                </span>
                <span className="flex shrink-0 items-center gap-2.5">
                  {checkedLabel ? (
                    <span className="hidden text-xs text-muted-foreground sm:inline">
                      {checkedLabel}
                    </span>
                  ) : null}
                  <ChevronRightIcon className="size-3.5 text-muted-foreground" aria-hidden />
                </span>
              </button>
              {noliOfferTotal > 1 ? (
                <Button
                  size="xs"
                  disabled={serverUpdates.pending || app.local.pending !== null}
                  onClick={() => void updateAllNoli()}
                >
                  {gt`Update all`}
                </Button>
              ) : null}
            </div>

            {desktopHasAttention ? (
              <div className="px-3 py-2.5 sm:px-4">
                <OwnUpdate controller={serverUpdates} />
              </div>
            ) : null}

            {serverAttentionEntries.map(({ instanceId, result, asked }) => {
              const failure = serverUpdates.failures[updateFailureKey(instanceId)];
              const offered = meshUpdateOffered(result);
              return (
                <div
                  key={instanceId ?? "self"}
                  className="flex flex-wrap items-center justify-between gap-2 px-3 py-2.5 text-xs sm:px-4"
                >
                  <div className="min-w-0 space-y-0.5">
                    <span
                      className="font-medium text-foreground"
                      dir={textDirection(nameOfServer(instanceId))}
                    >
                      {nameOfServer(instanceId)}
                    </span>
                    <div className="text-muted-foreground">
                      <MeshServerUpdateText
                        result={result}
                        asked={asked}
                        own={instanceId === null}
                      />
                    </div>
                    {failure ? (
                      <p role="alert" className="text-destructive">
                        {failure}
                      </p>
                    ) : null}
                  </div>
                  {offered ? (
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={serverUpdates.pending}
                      onClick={() => void serverUpdates.start([instanceId])}
                    >
                      {gt({ context: "verb, installs a newer version" })`Update`}
                    </Button>
                  ) : null}
                </div>
              );
            })}
          </div>
        </SettingsSearchTarget>
      ) : null}

      {/* Subgroup B: Installed tools (1 clean row per tool, drill-in on click) */}
      <SettingsSearchTarget id="managed-tools">
        {filteredEnv !== null ? (
          <div className="flex items-center justify-between gap-2 bg-muted/25 px-3 py-2 text-xs sm:px-4">
            <span className="text-muted-foreground">
              <T>
                Showing tools on <Var>{filteredEnv.label}</Var>
              </T>
            </span>
            <Button size="xs" variant="ghost-muted" onClick={onClearMachineFilter}>
              {gt`Show all`}
            </Button>
          </div>
        ) : null}
        {fleet.allToolEnvironments.length > 0 && fleet.machines.length === 0 ? (
          <p className="px-3 py-3 text-xs text-muted-foreground sm:px-4">
            {gt`Reconnect a machine to manage its tools.`}
          </p>
        ) : installedSummaries.length === 0 && installCandidates.length > 0 ? (
          <p className="px-3 py-3 text-xs text-muted-foreground sm:px-4">
            {gt`No managed tools installed yet.`}
          </p>
        ) : (
          <div className="divide-y divide-border/50">
            {installedSummaries.map((summary) => {
              const { group } = summary;
              const multipleMachines = fleet.machines.length > 1;
              const canUpdate = group.updateAll.length > 0;
              const busy = group.updateAll.some((target) => fleet.pending.has(pendingKey(target)));
              return (
                <div
                  key={group.tool}
                  className={cn(
                    "px-3 sm:px-4",
                    canUpdate ? "grid grid-cols-[minmax(0,1fr)_auto] items-center gap-2" : "",
                  )}
                >
                  <button
                    type="button"
                    onClick={() => onOpenTool(group.tool)}
                    className="flex w-full min-w-0 items-center justify-between gap-3 py-3 text-left transition-colors hover:bg-muted/30 focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)"
                  >
                    <span className="flex min-w-0 flex-wrap items-center gap-2">
                      <ManagedToolIcon tool={group.tool} className="size-4" />
                      <span className="truncate text-sm font-medium text-foreground">
                        {group.label}
                      </span>
                      {group.skewed ? (
                        <Badge variant="warning" size="sm">
                          <T>Versions differ</T>
                        </Badge>
                      ) : null}
                      {summary.hasDamaged ? (
                        <Badge variant="destructive" size="sm">
                          <T>Repair needed</T>
                        </Badge>
                      ) : summary.hasFailure && !summary.hasRunning ? (
                        <Badge variant="destructive" size="sm">
                          <T>Failed</T>
                        </Badge>
                      ) : null}
                      {summary.hasRunning ? (
                        <span className="font-chrome text-xs text-(--instrument-lit-ink)">
                          {gt`Updating…`}
                        </span>
                      ) : null}
                    </span>
                    <span className="flex shrink-0 items-center gap-3">
                      {summary.versionSummary ? (
                        <span dir="ltr" className="font-chrome text-xs text-muted-foreground">
                          v{summary.versionSummary}
                        </span>
                      ) : null}
                      {multipleMachines ? (
                        <span className="hidden text-xs text-muted-foreground sm:inline">
                          {gt`${{ installed: summary.installedCount }} of ${{ total: summary.supportedCount }} machines`}
                        </span>
                      ) : null}
                      <ChevronRightIcon className="size-3.5 text-muted-foreground" aria-hidden />
                    </span>
                  </button>
                  {canUpdate ? (
                    <Button
                      size="xs"
                      variant={group.updateAll.length > 1 ? "default" : "outline"}
                      disabled={busy}
                      onClick={() =>
                        void Promise.all(
                          group.updateAll.map((target) => fleet.installOffer(target)),
                        )
                      }
                    >
                      {group.updateAll.length > 1 ? <T>Update all</T> : <T>Update</T>}
                    </Button>
                  ) : null}
                </div>
              );
            })}
          </div>
        )}
      </SettingsSearchTarget>
    </SettingsSection>
  );
}

/** Drill-in view: `← Noli Mesh / <Tool>` showing per-machine versions, updates, installs & rollback. */
export function ToolDetailView({
  tool,
  fleet,
}: {
  readonly tool: ManagedToolKey;
  readonly fleet: ManagedToolsFleetController;
}) {
  const gt = useGT();
  const messages = useMessages();
  const group = managedToolGroups(fleet.machines, messages).find((entry) => entry.tool === tool);
  if (group === undefined) {
    return (
      <SettingsSection title={tool}>
        <p className="px-3 py-3 text-sm text-muted-foreground sm:px-4">
          {gt`No connected machine reports this tool right now.`}
        </p>
      </SettingsSection>
    );
  }
  const multipleMachines = fleet.machines.length > 1;
  return (
    <SettingsSection
      title={group.label}
      icon={<ManagedToolIcon tool={group.tool} className="size-4" />}
      description={
        group.skewed
          ? gt`Machines run different versions. A sign-in saved by a newer version may not load in an older one.`
          : undefined
      }
      headerAction={
        multipleMachines && group.updateAll.length > 0 ? (
          <Button
            size="xs"
            disabled={group.updateAll.some((target) => fleet.pending.has(pendingKey(target)))}
            onClick={() =>
              void Promise.all(group.updateAll.map((target) => fleet.installOffer(target)))
            }
          >
            <T>Update all machines</T>
          </Button>
        ) : null
      }
    >
      <ul className="divide-y divide-border/60 px-3 sm:px-4">
        {group.rows.map((row) => {
          const target = { environmentId: row.environmentId, tool: group.tool };
          return (
            <ManagedToolMachineRow
              key={row.environmentId}
              row={row}
              showMachine={multipleMachines}
              busy={fleet.pending.has(pendingKey(target))}
              onInstall={(offerId) => void fleet.installOffer({ ...target, offerId })}
              onRollback={() => void fleet.rollback(target)}
              onCancel={() => void fleet.cancel(target)}
            />
          );
        })}
      </ul>
    </SettingsSection>
  );
}

/** Drill-in view: `← Noli Mesh / Install tool` for adding new tools onto one or more machines. */
export function InstallToolView({
  fleet,
  preselectedMachine,
  preselectedTool,
  onDone,
}: {
  readonly fleet: ManagedToolsFleetController;
  readonly preselectedMachine?: EnvironmentId;
  readonly preselectedTool?: ManagedToolKey;
  readonly onDone: (installedTool?: ManagedToolKey) => void;
}) {
  const gt = useGT();
  const candidates = installableToolCandidates(fleet.machines);
  const defaultCandidate =
    preselectedMachine === undefined
      ? (candidates[0] ?? null)
      : (candidates.find((c) => c.targets.some((t) => t.environmentId === preselectedMachine)) ??
        candidates[0] ??
        null);

  const [userSelectedTool, setUserSelectedTool] = useState<ManagedToolKey | null>(null);
  const [chosenMachines, setChosenMachines] = useState<ReadonlySet<EnvironmentId> | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [submittedCandidate, setSubmittedCandidate] = useState<InstallableToolCandidate | null>(
    null,
  );
  const [error, setError] = useState<string | null>(null);
  const mountedRef = useRef(true);

  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- guard late onDone navigation after user leaves Install tool
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  const isLoading =
    fleet.machines.some((m) => m.canMaintain && m.state === null) ||
    (preselectedMachine !== undefined &&
      fleet.allToolEnvironments.some(
        (env) => env.environmentId === preselectedMachine && env.connection.phase === "connected",
      ) &&
      fleet.machines.some((m) => m.environmentId === preselectedMachine && m.state === null));

  const requestedTool = userSelectedTool ?? preselectedTool ?? null;
  const requestedMissing =
    !submitting &&
    requestedTool !== null &&
    userSelectedTool === null &&
    !candidates.some((c) => c.tool === requestedTool);

  const liveCandidate =
    requestedTool !== null
      ? (candidates.find((c) => c.tool === requestedTool) ?? null)
      : defaultCandidate;
  // Hold the submitted candidate while checkAndInstallTool runs so starting an install doesn't
  // flash an empty state or jump to the next tool before navigation completes.
  const activeCandidate =
    submitting && submittedCandidate !== null ? submittedCandidate : liveCandidate;

  if (isLoading && activeCandidate === null) {
    return (
      <SettingsSection title={gt`Install tool`}>
        <p role="status" className="px-3 py-3 text-sm text-muted-foreground sm:px-4">
          {gt`Loading tools…`}
        </p>
      </SettingsSection>
    );
  }

  if (requestedMissing && preselectedTool !== undefined) {
    return (
      <SettingsSection title={gt`Install tool`}>
        <div className="flex flex-wrap items-center justify-between gap-3 px-3 py-3 sm:px-4">
          <p className="text-sm text-muted-foreground">
            {gt`${{ tool: preselectedTool }} is already installed or unavailable on your connected machines.`}
          </p>
          {candidates.length > 0 ? (
            <Button
              size="sm"
              variant="outline"
              onClick={() => setUserSelectedTool((defaultCandidate ?? candidates[0]!).tool)}
            >
              {gt`Choose another tool`}
            </Button>
          ) : null}
        </div>
      </SettingsSection>
    );
  }

  if (activeCandidate === null) {
    return (
      <SettingsSection title={gt`Install tool`}>
        <p className="px-3 py-3 text-sm text-muted-foreground sm:px-4">
          {gt`Every supported tool is already installed on your connected machines.`}
        </p>
      </SettingsSection>
    );
  }

  const defaultMachines = new Set<EnvironmentId>(
    preselectedMachine !== undefined
      ? activeCandidate.targets.some((t) => t.environmentId === preselectedMachine)
        ? [preselectedMachine]
        : []
      : activeCandidate.targets[0]
        ? [activeCandidate.targets[0].environmentId]
        : [],
  );
  const selectedIds = chosenMachines ?? defaultMachines;

  const toggleMachine = (environmentId: EnvironmentId, checked: boolean) => {
    const next = new Set(selectedIds);
    if (checked) next.add(environmentId);
    else next.delete(environmentId);
    setChosenMachines(next);
    setError(null);
  };

  const selectTool = (tool: ManagedToolKey) => {
    setUserSelectedTool(tool);
    setChosenMachines(null);
    setError(null);
  };

  const categoryLabel = (category: ManagedToolCategory) => {
    switch (category) {
      case "harness":
        return gt`Harnesses`;
      case "git":
        return gt`Git providers`;
      case "tunnel":
        return gt`Tunnels`;
    }
  };
  const categorizedGroups = MANAGED_TOOL_CATEGORIES.map((category) => ({
    category,
    label: categoryLabel(category),
    items: candidates.filter((candidate) => candidate.category === category),
  })).filter((group) => group.items.length > 0);

  const validSelectedIds = activeCandidate.targets
    .map((t) => t.environmentId)
    .filter((id) => selectedIds.has(id));
  const anyTargetInFlight = validSelectedIds.some((environmentId) =>
    fleet.pending.has(pendingKey({ environmentId, tool: activeCandidate.tool })),
  );
  const busy = submitting || anyTargetInFlight;

  const submit = async () => {
    if (validSelectedIds.length === 0 || busy) return;
    setSubmitting(true);
    setSubmittedCandidate(activeCandidate);
    setError(null);
    const failure = await fleet.checkAndInstallTool(activeCandidate.tool, validSelectedIds);
    if (!mountedRef.current) return;
    setSubmitting(false);
    setSubmittedCandidate(null);
    if (failure !== null) {
      setError(failure);
      return;
    }
    onDone(activeCandidate.tool);
  };

  return (
    <div className="space-y-4">
      <SettingsSection title={gt`Choose a tool`}>
        <div className="space-y-3.5 px-3 py-2.5 sm:px-4">
          {categorizedGroups.map((group) => (
            <div key={group.category} className="space-y-1.5">
              <p className="font-chrome text-xs text-muted-foreground">{group.label}</p>
              <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                {group.items.map((candidate) => {
                  const active = candidate.tool === activeCandidate.tool;
                  return (
                    <button
                      key={candidate.tool}
                      type="button"
                      aria-pressed={active}
                      disabled={submitting}
                      onClick={() => selectTool(candidate.tool)}
                      className={cn(
                        "flex items-center gap-3 rounded-xl border px-3 py-2 text-left transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) disabled:pointer-events-none disabled:opacity-60",
                        active
                          ? "border-(--instrument-lit) bg-(--instrument-lit)/8"
                          : "border-border bg-background hover:bg-muted/40",
                      )}
                    >
                      <ManagedToolIcon tool={candidate.tool} className="size-5" />
                      <span className="min-w-0 flex-1">
                        <span className="block truncate text-sm font-medium text-foreground">
                          {candidate.label}
                        </span>
                        {fleet.machines.length > 1 ? (
                          <span className="block text-xs text-muted-foreground">
                            {gt`Available on ${{ count: candidate.targets.length }}`}
                          </span>
                        ) : null}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>
          ))}
        </div>
      </SettingsSection>

      <SettingsSection title={gt`Install on`}>
        <div className="divide-y divide-border/50">
          {activeCandidate.targets.map((target) => {
            const checked = selectedIds.has(target.environmentId);
            return (
              <label
                key={target.environmentId}
                className="flex cursor-pointer items-center justify-between gap-3 px-3 py-2.5 text-sm sm:px-4"
              >
                <span className="truncate text-foreground" dir={textDirection(target.machineLabel)}>
                  {target.machineLabel}
                </span>
                <Checkbox
                  checked={checked}
                  disabled={busy}
                  onCheckedChange={(next) => toggleMachine(target.environmentId, Boolean(next))}
                />
              </label>
            );
          })}
        </div>
        {error ? (
          <p role="alert" className="px-3 py-2 text-xs text-destructive sm:px-4">
            {error}
          </p>
        ) : null}
        <div className="flex items-center justify-end gap-2 px-3 py-3 sm:px-4">
          <Button size="sm" variant="outline" disabled={submitting} onClick={() => onDone()}>
            <T>Cancel</T>
          </Button>
          <Button
            size="sm"
            disabled={busy || validSelectedIds.length === 0}
            onClick={() => void submit()}
          >
            {busy ? gt`Checking & installing…` : gt`Check & install`}
          </Button>
        </div>
      </SettingsSection>
    </div>
  );
}

/** Per-machine tools & Noli update panel rendered inside `← Noli Mesh / <machine>`. */
export function MachineToolsPanel({
  environmentId,
  machineLabel,
  fleet,
  onInstallForMachine,
}: {
  readonly environmentId: EnvironmentId;
  readonly machineLabel: string;
  readonly fleet: ManagedToolsFleetController;
  readonly onInstallForMachine: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const machine = fleet.machines.find((entry) => entry.environmentId === environmentId);
  if (machine === undefined) return null;
  const groups = installedToolSummaries([machine], messages);
  const canInstallMore = installableToolCandidates([machine]).length > 0;

  return (
    <SettingsSection
      title={gt`Tools on ${{ machine: machineLabel }}`}
      headerAction={
        canInstallMore ? (
          <Button size="xs" variant="outline" onClick={onInstallForMachine}>
            <PlusIcon className="size-3" aria-hidden />
            {gt`Install tool`}
          </Button>
        ) : null
      }
    >
      {groups.length === 0 ? (
        <SettingsRow
          title={gt`No managed tools installed`}
          description={gt`Install agent or source-control tools for this machine.`}
        />
      ) : (
        <ul className="divide-y divide-border/60 px-3 sm:px-4">
          {groups.map(({ group }) => {
            const row = group.rows[0];
            if (row === undefined) return null;
            const target = { environmentId: row.environmentId, tool: group.tool };
            return (
              <ManagedToolMachineRow
                key={group.tool}
                icon={<ManagedToolIcon tool={group.tool} className="size-4" />}
                row={{ ...row, machineLabel: group.label }}
                showMachine
                busy={fleet.pending.has(pendingKey(target))}
                onInstall={(offerId) => void fleet.installOffer({ ...target, offerId })}
                onRollback={() => void fleet.rollback(target)}
                onCancel={() => void fleet.cancel(target)}
              />
            );
          })}
        </ul>
      )}
    </SettingsSection>
  );
}

/** Drill-in view: `← Noli Mesh / Noli updates` showing all machines' Noli versions & update actions. */
export function NoliUpdatesDetailView({
  status,
  serverUpdates,
}: {
  readonly status: MeshStatus | null;
  readonly serverUpdates: MeshServerUpdateController;
}) {
  const gt = useGT();
  const registry = useContext(RegistryContext);
  const { primaryEnvironmentId, desktop, machines } = useNoliUpdatableMachines(status);
  const app = useAtomValue(desktopUpdatesAtom);
  const updates = useAtomValue(
    primaryEnvironmentId !== null && machines.length > 0
      ? meshServerUpdatesAtom(primaryEnvironmentId, machines)
      : NO_SERVER_UPDATES,
  );
  const checking =
    app.local.checking ||
    app.view?.checking === true ||
    updates.some(({ result, asked }) => meshUpdateChecking(result, asked));
  const offered = updates.filter(({ result }) => meshUpdateOffered(result));
  const desktopCard = app.view === null ? null : describeOffer(app.view);
  const ownOffer =
    desktopCard !== null &&
    desktopCard.action !== null &&
    desktopCard.note === null &&
    canInstallDesktopUpdate(app, desktopCard.offer.id)
      ? desktopCard.offer.id
      : null;

  const updateAll = async () => {
    await serverUpdates.start(offered.map(({ instanceId }) => instanceId));
    if (ownOffer !== null) await installDesktopUpdate(ownOffer);
  };

  const nameOf = (instanceId: string | null) => {
    if (instanceId === null) return status?.name ?? gt`This machine`;
    return status?.servers.find((server) => server.instanceId === instanceId)?.name ?? instanceId;
  };

  return (
    <SettingsSection
      title={gt`Noli updates`}
      icon={<NoliLogo variant="glyph" size={11.2} />}
      headerAction={
        <div className="flex flex-wrap items-center gap-2">
          <Button
            size="xs"
            variant="outline"
            disabled={checking}
            onClick={() => {
              if (desktop && canCheckForDesktopUpdate(app)) void checkForDesktopUpdate();
              if (primaryEnvironmentId !== null && machines.length > 0) {
                checkForServerUpdates(registry, primaryEnvironmentId, machines);
              }
            }}
          >
            {gt`Check for updates`}
          </Button>
          {offered.length + (ownOffer === null ? 0 : 1) > 1 ? (
            <Button
              size="xs"
              disabled={serverUpdates.pending || app.local.pending !== null}
              onClick={() => void updateAll()}
            >
              {gt`Update all`}
            </Button>
          ) : null}
        </div>
      }
    >
      <DesktopUpdateRecoveryRow />
      {desktop ? (
        <SettingsRow
          title={gt`${{ machine: status?.name ?? gt`This machine` }} (this machine)`}
          status={<OwnUpdate controller={serverUpdates} />}
        />
      ) : null}
      {updates.map(({ instanceId, result, asked }) => {
        const failure = serverUpdates.failures[updateFailureKey(instanceId)];
        return (
          <SettingsRow
            key={instanceId ?? "self"}
            title={
              instanceId === null
                ? gt`${{ machine: nameOf(null) }} (this machine)`
                : nameOf(instanceId)
            }
            status={
              <>
                <MeshServerUpdateText result={result} asked={asked} own={instanceId === null} />
                {failure ? (
                  <span role="alert" className="block text-destructive">
                    {failure}
                  </span>
                ) : null}
              </>
            }
            control={
              meshUpdateOffered(result) ? (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={serverUpdates.pending}
                  onClick={() => void serverUpdates.start([instanceId])}
                >
                  {gt({ context: "verb, installs a newer version" })`Update`}
                </Button>
              ) : null
            }
          />
        );
      })}
    </SettingsSection>
  );
}

/** Drill-in view: `← Noli Mesh / Update settings` keeping Desktop and Managed Tools switches strictly separate. */
export function UpdateSettingsView({ fleet }: { readonly fleet: ManagedToolsFleetController }) {
  const gt = useGT();
  const reporting = fleet.machines.filter((machine) => machine.state !== null);
  const automatic = reporting.map((machine) => machine.state?.automaticChecks === true);
  const automaticChecked = automatic.length > 0 && automatic.every(Boolean);
  const automaticMixed = automatic.some(Boolean) && !automaticChecked;
  const managedOrg = fleet.allToolEnvironments
    .map((environment) => environment.serverConfig?.managedPolicy)
    .find((policy) => policy?.lockedSettings?.includes("managedToolChecks"))?.organization;

  return (
    <SettingsSection title={gt`Update settings`}>
      <DesktopUpdateSettingsRows />
      {fleet.allToolEnvironments.length > 0 ? (
        <SettingsRow
          title={gt`Check for tool updates automatically`}
          description={gt`Look for new releases of the tools Noli runs. A release installs only when you choose it.`}
          managed={
            managedOrg === undefined ? undefined : gt`Managed by ${{ organization: managedOrg }}.`
          }
          status={
            automaticMixed
              ? gt`Mixed across machines`
              : reporting.length > 0 && fleet.writableIds.length === 0
                ? gt`This connection cannot change this setting.`
                : undefined
          }
          control={
            <Switch
              checked={automaticChecked}
              disabled={fleet.writableIds.length === 0 || managedOrg !== undefined}
              onCheckedChange={(checked) =>
                void Promise.all(
                  fleet.writableIds.map((environmentId) =>
                    fleet.setAutomatic(environmentId, Boolean(checked)),
                  ),
                )
              }
              aria-label={gt`Check for tool updates automatically`}
            />
          }
        />
      ) : null}
    </SettingsSection>
  );
}

function ManagedToolMachineRow(props: {
  readonly icon?: ReactNode;
  readonly row: ManagedToolRow;
  readonly showMachine: boolean;
  readonly busy: boolean;
  readonly onInstall: (offerId: string) => void;
  readonly onRollback: () => void;
  readonly onCancel: () => void;
}) {
  const gt = useGT();
  const messages = useMessages();
  const { row } = props;
  const { status } = row;
  const offer = status.offer;
  const installed = status.active?.version ?? null;
  const disabled = props.busy || !row.canMaintain;
  const hasAction =
    row.running !== null ||
    (offer !== null && row.action !== null) ||
    (row.canRollback && status.previous !== null);
  return (
    <li className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5 py-2.5 text-xs">
      <div className="flex min-w-0 items-start gap-2.5">
        {props.icon ? <span className="mt-0.5 shrink-0">{props.icon}</span> : null}
        <div className="flex min-w-0 flex-col gap-0.5">
          <span className="text-foreground">
            {props.showMachine ? `${row.machineLabel}: ` : ""}
            {installed === null
              ? gt`Not installed`
              : status.installation === "damaged"
                ? gt`Version ${{ version: installed }} is damaged`
                : gt`Version ${{ version: installed }}`}
          </span>
          {row.running ? (
            <span className="text-muted-foreground" role="status">
              {managedToolProgressLabel(row.running, messages)}
            </span>
          ) : offer && row.action !== null ? (
            <span className="text-muted-foreground">
              {row.action === "repair"
                ? gt`Reinstall ${{ version: offer.version }} to repair it.`
                : gt`Version ${{ version: offer.version }} is available.`}
            </span>
          ) : null}
          {hasAction && !row.canMaintain ? (
            <span className="text-muted-foreground">
              {gt`This connection cannot install or update tools on ${{ machine: row.machineLabel }}.`}
            </span>
          ) : null}
          {row.failure ? (
            <span className="text-destructive-foreground" role="alert">
              {row.failure}
            </span>
          ) : null}
          {status.checkError ? (
            <span className="text-destructive-foreground" role="alert">
              <T>
                Could not check for updates: <Var>{status.checkError}</Var>
              </T>
            </span>
          ) : null}
        </div>
      </div>
      <div className="flex flex-wrap items-center gap-2">
        {row.running ? (
          <Button size="xs" variant="outline" disabled={!row.canMaintain} onClick={props.onCancel}>
            <T>Cancel</T>
          </Button>
        ) : null}
        {offer && row.action !== null ? (
          <Button
            size="xs"
            variant="outline"
            disabled={disabled}
            onClick={() => props.onInstall(offer.id)}
          >
            {row.action === "install" ? (
              <T>Install</T>
            ) : row.action === "repair" ? (
              <T>Repair</T>
            ) : (
              <T>Update</T>
            )}
          </Button>
        ) : null}
        {row.canRollback && status.previous ? (
          <Button size="xs" variant="ghost" disabled={disabled} onClick={props.onRollback}>
            <T>
              Roll back to <Var>{status.previous.version}</Var>
            </T>
          </Button>
        ) : null}
      </div>
    </li>
  );
}

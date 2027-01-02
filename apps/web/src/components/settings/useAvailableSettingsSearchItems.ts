import { useAtomValue } from "@effect/atom-react";
import { useMessages } from "gt-react";
import { hasFeatureFlag } from "@noli/client-runtime/state/server";
import { AuthAccessWriteScope, AuthEnvironmentMaintainScope } from "@noli/contracts/auth";
import * as AsyncResult from "effect/reactivity/AsyncResult";

import { isElectron } from "~/env";
import { useClientSettings } from "~/hooks/useSettings";
import { meshStatusAtomFor } from "~/mesh/state";
import { desktopWslStateAtom } from "~/state/desktopWslState";
import { useEnvironments, usePrimaryEnvironmentId } from "~/state/environments";
import { usePeerLinkHosts } from "~/state/peerLinks";
import { useEnvironmentQuery } from "~/state/query";
import { useEnvironmentScope } from "~/state/session";
import { isWslSettingsRowVisible } from "./ConnectionsSettings.logic";
import { isProviderSettingsEnvironmentAvailable } from "@noli/client-runtime/provider-instance-settings";
import { filterAvailableSettingsSearchItems, supportsSettingsSearchTarget } from "./settingsSearch";

/** Any environment whose server enables secret providers; gates the Secrets page, nav and search. */
export function useHasSecretProvidersEnvironment() {
  const { environments } = useEnvironments();
  return environments.some((environment) =>
    hasFeatureFlag(environment.serverConfig, "secretProviders"),
  );
}

export function useHasMcpGatewayEnvironment() {
  return useEnvironments().environments.some(({ serverConfig }) => serverConfig !== null);
}

/** Any connected machine whose server serves Docker; gates the Docker page, nav and search. */
export function useHasDockerEnvironment() {
  const { environments } = useEnvironments();
  return environments.some(
    (environment) =>
      environment.connection.phase === "connected" &&
      environment.serverConfig?.environment.capabilities.docker === true,
  );
}

/** Any connected machine whose server supports Noli Containers; gates the Containers page, nav and search. */
export function useHasContainersEnvironment() {
  const { environments } = useEnvironments();
  return environments.some(
    (environment) =>
      environment.connection.phase === "connected" &&
      environment.serverConfig?.environment.capabilities.containers === true,
  );
}

export function useAvailableSettingsSearchItems(active = true) {
  const { environments } = useEnvironments();
  // Explicit booleans keep flags out of the filter cache so environment updates do not rebuild the list.
  const hasEnvironment =
    environments.some((environment) => environment.serverConfig !== null) === true;
  const hasProviderSettingsEnvironment =
    environments.some((environment) =>
      isProviderSettingsEnvironmentAvailable({
        connectionPhase: environment.connection.phase,
        hasServerConfig: environment.serverConfig !== null,
      }),
    ) === true;
  const fastWorktreeCheckout = environments.some(
    supportsSettingsSearchTarget("fastWorktreeCheckout"),
  );
  const deleteOldToolCalls = environments.some(supportsSettingsSearchTarget("deleteOldToolCalls"));
  const hasTextGeneratorsEnvironment =
    environments.some(
      (environment) =>
        environment.serverConfig !== null &&
        environment.serverConfig.managedPolicy?.limits?.providers?.allowedDrivers === undefined,
    ) === true;
  const hasSecretProvidersEnvironment = useHasSecretProvidersEnvironment();
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  const hasThreadAutoSettlement = environments.some(supportsSettingsSearchTarget());
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const canMaintain = useEnvironmentScope(primaryEnvironmentId, AuthEnvironmentMaintainScope);
  const canReadMesh = useEnvironmentScope(primaryEnvironmentId, AuthAccessWriteScope);
  const meshStatus = AsyncResult.getOrElse(
    useAtomValue(meshStatusAtomFor(active && canReadMesh ? primaryEnvironmentId : null)),
    () => null,
  );
  const isMeshCoreVersionVisible = meshStatus?.coreVersion !== undefined;
  const hasPeerLinkHost = usePeerLinkHosts().length > 0;
  const hasManagedToolsEnvironment =
    environments.some(
      (environment) => environment.serverConfig?.environment.capabilities.managedTools === true,
    ) === true;
  const canManageLocalBackend = canMaintain;
  const desktopWsl = useEnvironmentQuery(
    isElectron && canManageLocalBackend ? desktopWslStateAtom : null,
    useMessages(),
  );
  const wslSettingsRowVisible =
    isWslSettingsRowVisible({ state: desktopWsl.data, error: desktopWsl.error }) === true;

  return filterAvailableSettingsSearchItems({
    hasEnvironment,
    hasProviderSettingsEnvironment,
    canManageLocalBackend,
    isWslSettingsRowVisible: wslSettingsRowVisible,
    hasThreadAutoSettlement,
    hasPeerLinkHost,
    hasManagedToolsEnvironment,
    capabilities: { fastWorktreeCheckout, deleteOldToolCalls },
    hasTextGeneratorsEnvironment,
    hasPrimaryEnvironment: primaryEnvironmentId !== null,
    isMeshCoreVersionVisible,
    hasSecretProvidersEnvironment,
    hasMcpGatewayEnvironment: useHasMcpGatewayEnvironment(),
    hasDockerEnvironment: useHasDockerEnvironment(),
    hasContainersEnvironment: useHasContainersEnvironment(),
    friendsEnabled,
  });
}

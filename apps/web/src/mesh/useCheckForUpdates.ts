import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { meshInstanceId } from "@noli/client-runtime/connection";
import { useContext } from "react";

import { useEnvironments, usePrimaryEnvironmentId } from "../state/environments";
import { checkForDesktopUpdate, getDesktopUpdatesBridge } from "../updates/desktopUpdates";
import { checkForServerUpdates, meshRequestUpdate } from "./updates";

/**
 * Has this desktop app and every machine this session may update look for a newer Noli, or null
 * when there is none. Settings > Environments shows what they find.
 */
export function useCheckForUpdates(): (() => void) | null {
  const registry = useContext(RegistryContext);
  const environmentId = usePrimaryEnvironmentId();
  const { environments } = useEnvironments();
  const mayUpdatePaired = useAtomValue(meshRequestUpdate.permissionAtom(environmentId));
  const mayUpdateThis = useAtomValue(meshRequestUpdate.permissionAtom(environmentId, {}));
  if (environmentId === null || !(mayUpdatePaired || mayUpdateThis)) {
    return getDesktopUpdatesBridge() ? () => void checkForDesktopUpdate() : null;
  }
  return () => {
    void checkForDesktopUpdate();
    const paired = environments.flatMap(({ entry }) => meshInstanceId(entry.target) ?? []);
    checkForServerUpdates(registry, environmentId, [
      ...(mayUpdateThis && !getDesktopUpdatesBridge() ? [null] : []),
      ...(mayUpdatePaired ? paired : []),
    ]);
  };
}

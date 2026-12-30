import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { meshInstanceId } from "@noli/client-runtime/connection";
import { useContext } from "react";

import { useEnvironments, usePrimaryEnvironmentId } from "../state/environments";
import { checkForServerUpdates, meshRequestUpdate } from "./updates";

/**
 * Has every machine this session may update look for a newer Noli, or null when it may update
 * none. Settings > Environments shows what they find.
 */
export function useCheckForUpdates(): (() => void) | null {
  const registry = useContext(RegistryContext);
  const environmentId = usePrimaryEnvironmentId();
  const { environments } = useEnvironments();
  const mayUpdatePaired = useAtomValue(meshRequestUpdate.permissionAtom(environmentId));
  const mayUpdateThis = useAtomValue(meshRequestUpdate.permissionAtom(environmentId, {}));
  if (environmentId === null || !(mayUpdatePaired || mayUpdateThis)) return null;
  return () => {
    const paired = environments.flatMap(({ entry }) => meshInstanceId(entry.target) ?? []);
    checkForServerUpdates(registry, environmentId, [
      ...(mayUpdateThis ? [null] : []),
      ...(mayUpdatePaired ? paired : []),
    ]);
  };
}

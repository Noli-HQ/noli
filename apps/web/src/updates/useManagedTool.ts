import { useAtomValue } from "@effect/atom-react";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import {
  isOnDemandTool,
  isProfileCliTool,
  type ManagedToolKey,
} from "@noli/contracts/managedTools";
import * as Atom from "effect/reactivity/Atom";
import { useMessages } from "gt-react";

import { environmentAtomList } from "../state/environmentAtomList";
import { useEnvironmentQuery } from "../state/query";
import { serverEnvironment } from "../state/server";
import { managedToolGroups } from "./managedTools.logic";

export interface ManagedToolsStateQueryOptions {
  readonly includeSourceControl?: boolean;
  readonly includePublicIngress?: boolean;
}

/** One machine's managed-tools state; the subscription ends once nothing reads it. */
export const managedToolsStateAtom = (
  environmentId: EnvironmentId,
  options: boolean | ManagedToolsStateQueryOptions = false,
) => {
  const normalized: ManagedToolsStateQueryOptions =
    typeof options === "boolean" ? { includeSourceControl: options } : options;
  return serverEnvironment.managedToolsState({
    environmentId,
    input: {
      ...(normalized.includeSourceControl ? { includeSourceControl: true } : {}),
      ...(normalized.includePublicIngress ? { includePublicIngress: true } : {}),
    },
  });
};

// Each family drops its subscription once nothing shows it (`idleTtlMs: 0`).
export const managedToolsStatesAtom = environmentAtomList(
  "web-managed-tools-states",
  (environmentId) =>
    Atom.make((get) => {
      const capabilities = get(serverEnvironment.configValueAtom(environmentId))?.environment
        ?.capabilities;
      return get(
        managedToolsStateAtom(environmentId, {
          includeSourceControl: capabilities?.managedSourceControl === true,
          includePublicIngress: capabilities?.friendsPublicIngress === true,
        }),
      );
    }),
);
// Install, rollback and cancel all need `environment:maintain`.
export const managedToolsMaintainAtom = environmentAtomList(
  "web-managed-tools-maintain",
  serverEnvironment.installManagedTool.permissionAtom,
);
/**
 * One machine's row for one managed tool, as Settings → Noli Mesh → Tools shows it: its release, the
 * offer this machine published, and a running or failed install. `row` is null while the state
 * loads and where the tool is not supported.
 */
export function useManagedTool(environmentId: EnvironmentId, tool: ManagedToolKey | null) {
  const messages = useMessages();
  const capabilities = useAtomValue(serverEnvironment.configValueAtom(environmentId))?.environment
    ?.capabilities;
  const includeSourceControl =
    tool !== null && isProfileCliTool(tool) && capabilities?.managedSourceControl === true;
  const includePublicIngress =
    tool !== null && isOnDemandTool(tool) && capabilities?.friendsPublicIngress === true;
  const query = useEnvironmentQuery(
    tool === null
      ? null
      : managedToolsStateAtom(environmentId, {
          includeSourceControl,
          includePublicIngress,
        }),
    messages,
  );
  // Install and cancel need `environment:maintain`.
  const canMaintain = useAtomValue(
    serverEnvironment.installManagedTool.permissionAtom(environmentId),
  );
  const status = query.data?.tools.find((candidate) => candidate.tool === tool) ?? null;
  const row =
    status === null
      ? null
      : (managedToolGroups(
          [
            {
              environmentId,
              label: "",
              state: { automaticChecks: false, tools: [status] },
              canMaintain,
            },
          ],
          messages,
        )[0]?.rows[0] ?? null);
  return {
    status,
    row,
    loaded: query.data !== null,
    error: query.error,
    refresh: query.refresh,
  };
}

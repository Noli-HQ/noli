import { scopeThreadRef } from "@noli/client-runtime/environment";
import type { EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { DockerEngineProduct } from "@noli/contracts/docker";
import { useNavigate } from "@tanstack/react-router";

import { readLocalApi } from "../../localApi";
import { useRightPanelStore } from "../../rightPanelStore";
import { readThreadShells } from "../../state/entities";
import { useSettingsProjectGroups } from "../settings/useSettingsProjectGroups";

export { canLaunchLocalDockerEngine } from "./containerDelete.logic";

/**
 * Opens the Container tab in the thread's right panel. Without `environmentId`, the thread is
 * looked up among the loaded threads.
 */
export function openContainerSurface(target: {
  readonly threadId: ThreadId;
  readonly environmentId?: EnvironmentId;
}): void {
  const environmentId =
    target.environmentId ??
    readThreadShells().find((shell) => shell.id === target.threadId)?.environmentId;
  if (environmentId === undefined) return;
  useRightPanelStore.getState().openContainer(scopeThreadRef(environmentId, target.threadId));
}

/**
 * Navigates to Settings › Agents › Containers, scoped to a machine and project when given.
 */
export function useOpenContainerSettings() {
  const navigate = useNavigate();
  const groups = useSettingsProjectGroups();
  return (target?: {
    readonly environmentId?: EnvironmentId;
    readonly projectId?: ProjectId;
    readonly hash?: string;
  }) => {
    const group =
      target?.projectId === undefined
        ? undefined
        : groups.find((candidate) =>
            candidate.memberProjects.some(
              (member) =>
                member.id === target.projectId &&
                (target.environmentId === undefined ||
                  member.environmentId === target.environmentId),
            ),
          );
    void navigate({
      to: "/settings/containers",
      search: {
        project: group?.projectKey,
        machine: target?.environmentId,
        checkout: undefined,
      },
      ...(target?.hash !== undefined ? { hash: target.hash } : {}),
    });
  };
}

/** Navigates to Settings › Docker › Engine for a machine. */
export function useOpenDockerEngineSettings() {
  const navigate = useNavigate();
  return (environmentId?: EnvironmentId) => {
    void navigate({
      to: "/settings/docker",
      search: {
        tab: undefined,
        project: undefined,
        machine: environmentId,
        checkout: undefined,
      },
      hash: "docker-engine",
    });
  };
}

/** Launches the local desktop Docker engine application when supported. */
export async function openLocalDockerApp(
  product?: DockerEngineProduct | null,
): Promise<{ readonly supported: boolean; readonly opened: boolean }> {
  const api = readLocalApi();
  if (!api) return { supported: false, opened: false };
  return api.shell.openDockerApp(product ? { product } : undefined);
}

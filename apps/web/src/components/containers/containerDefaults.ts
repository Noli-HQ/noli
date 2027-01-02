import type { EnvironmentId, ProjectId } from "@noli/contracts/baseSchemas";
import type { ExecutionTarget } from "@noli/contracts/containers";
import * as Equal from "effect/Equal";
import * as Atom from "effect/reactivity/Atom";

import { environmentServerConfigsAtom } from "../../state/server";

interface MachineRunInDefaults {
  readonly machine: ExecutionTarget;
  readonly projects: Readonly<Record<string, ExecutionTarget>>;
}

/**
 * Where new threads run by default, for each machine that serves containers. Equal by value, so
 * the sidebar reads it once for all its rows and only renders again when a default changes.
 */
export const runInDefaultsAtom = Atom.make((get): Readonly<Record<string, MachineRunInDefaults>> =>
  Object.fromEntries(
    [...get(environmentServerConfigsAtom)].flatMap(([environmentId, config]) => {
      const policy = config.settings?.containerPolicy;
      if (config.environment?.capabilities?.containers !== true || policy === undefined) return [];
      const projects = Object.fromEntries(
        Object.entries(policy.projects).flatMap(([projectId, project]) =>
          project.defaultExecutionTarget === undefined
            ? []
            : [[projectId, project.defaultExecutionTarget]],
        ),
      );
      return [[environmentId, { machine: policy.defaultExecutionTarget, projects }]];
    }),
  ),
).pipe(Atom.withEquality(Equal.equals), Atom.withLabel("web-run-in-defaults"));

/** Whether the project's new threads run in a container, which makes its Host threads the exception. */
export function defaultsToContainer(
  defaults: Readonly<Record<string, MachineRunInDefaults>>,
  environmentId: EnvironmentId,
  projectId: ProjectId,
): boolean {
  const machine = defaults[environmentId];
  return machine !== undefined && (machine.projects[projectId] ?? machine.machine) === "container";
}

import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { McpStartupFailure, ServerProvider } from "@noli/contracts/server";
import type { ServerSettings } from "@noli/contracts/settings";
import { isAgentMcpServerOff } from "@noli/shared/agentTools";
import * as Atom from "effect/reactivity/Atom";
import type { EnvironmentPresentation } from "./connection/presentation.ts";

export interface McpServerFailure extends McpStartupFailure {
  readonly instanceId: ProviderInstanceId;
  readonly provider: string;
}

/** What the environment's enabled agents couldn't start, without the servers turned off since. */
function mcpServerFailures(
  settings: ServerSettings,
  providers: ReadonlyArray<ServerProvider>,
): ReadonlyArray<McpServerFailure> {
  return providers.flatMap((provider) =>
    !provider.enabled
      ? []
      : (provider.mcpStartupFailures ?? [])
          .filter(({ name }) => !isAgentMcpServerOff(settings, name))
          .map((failure) => ({
            ...failure,
            instanceId: provider.instanceId,
            provider: provider.displayName ?? provider.driver,
          })),
  );
}

export interface EnvironmentMcpFailures {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly failures: ReadonlyArray<McpServerFailure>;
}

/** The connected environments with servers that need attention. */
export function createMcpFailuresAtom(input: {
  readonly presentationsAtom: Atom.Atom<ReadonlyMap<EnvironmentId, EnvironmentPresentation>>;
  readonly providersByEnvironmentAtom: Atom.Atom<
    ReadonlyMap<EnvironmentId, ReadonlyArray<ServerProvider>>
  >;
}): Atom.Atom<ReadonlyArray<EnvironmentMcpFailures>> {
  return Atom.make((get) => {
    const presentations = get(input.presentationsAtom);
    return [...get(input.providersByEnvironmentAtom)].flatMap(([environmentId, providers]) => {
      const environment = presentations.get(environmentId);
      const settings = environment?.serverConfig?.settings;
      if (environment?.connection.phase !== "connected" || !settings) return [];
      const failures = mcpServerFailures(settings, providers);
      return failures.length === 0
        ? []
        : [{ environmentId, label: environment.entry.target.label, failures }];
    });
  }).pipe(Atom.withLabel("environment-mcp-failures"));
}

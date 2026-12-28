import { RegistryContext, useAtomValue } from "@effect/atom-react";
import {
  linkableMachines,
  linkedEnvironmentName,
  linkedEnvironmentNames,
  offersLinkedEnvironments,
} from "@noli/client-runtime/link-request";
import { createPeerLinkEnvironmentAtoms } from "@noli/client-runtime/state/peerLinks";
import { AuthAccessReadScope } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import * as Atom from "effect/reactivity/Atom";
import { useContext, useEffect } from "react";

import { connectionAtomRuntime } from "../connection/runtime";
import { environmentAtomList } from "./environmentAtomList";
import { useEnvironmentIdentities, useEnvironmentLabel, useEnvironments } from "./environments";
import { environmentPresentations } from "./presentation";
import { useEnvironmentQuery } from "./query";
import { useEnvironmentsWithScope } from "./session";

export const peerLinkEnvironment = createPeerLinkEnvironmentAtoms(connectionAtomRuntime);

/** Each environment's link list as the settings list loads it, in the order of the ids. */
export const peerLinkListsAtom = environmentAtomList("peer-links:lists", (environmentId) =>
  peerLinkEnvironment.list({ environmentId, input: {} }),
);

/** Whether `environmentId` offers links, so its threads may name another machine. */
export const offersLinkedEnvironmentsAtom = Atom.family((environmentId: EnvironmentId) =>
  Atom.make((get) =>
    offersLinkedEnvironments(get(environmentPresentations.serverConfigsAtom).get(environmentId)),
  ).pipe(Atom.withLabel(`peer-links:offered:${environmentId}`)),
);

const offersNoLinksAtom = Atom.make(false).pipe(Atom.withLabel("peer-links:offered:none"));

/**
 * The machines `environmentId` links to, by name, while it offers links, and none otherwise.
 * Its agents can read threads there, and so can a client allowed to read threads on it.
 * A `wanted` machine the names lack makes them reread.
 */
export function useLinkedEnvironments(
  environmentId: EnvironmentId | null,
  wanted?: EnvironmentId,
): ReadonlyMap<EnvironmentId, string> {
  const offered = useAtomValue(
    environmentId === null ? offersNoLinksAtom : offersLinkedEnvironmentsAtom(environmentId),
  );
  const identities = useEnvironmentIdentities();
  const links = useEnvironmentQuery(
    offered && environmentId !== null
      ? peerLinkEnvironment.names({ environmentId, input: {} })
      : null,
  );
  const registry = useContext(RegistryContext);
  const queried = offered ? environmentId : null;
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- links made outside this client are not pushed, so meeting an unknown machine asks the server again
  useEffect(() => {
    if (queried === null || wanted === undefined) return;
    peerLinkEnvironment.refreshNamesLacking(registry, queried, [wanted]);
  }, [registry, queried, wanted]);
  return linkedEnvironmentNames({
    links: offered ? (links.data?.links ?? []) : [],
    environments: identities,
  });
}

/**
 * The display name for `targetEnvironmentId` when `environmentId` links to it, or `undefined`.
 * Subscribes only to `targetEnvironmentId`'s catalog label so unrelated environment changes do not re-render.
 */
export function useLinkedEnvironmentLabel(
  environmentId: EnvironmentId | null,
  targetEnvironmentId: EnvironmentId,
): string | undefined {
  const offered = useAtomValue(
    environmentId === null ? offersNoLinksAtom : offersLinkedEnvironmentsAtom(environmentId),
  );
  const active = offered && environmentId !== null;
  const links = useEnvironmentQuery(
    active ? peerLinkEnvironment.names({ environmentId, input: {} }) : null,
  );
  const localLabel = useEnvironmentLabel(active ? targetEnvironmentId : null);
  const registry = useContext(RegistryContext);
  const queried = active ? environmentId : null;
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- links made outside this client are not pushed, so meeting an unknown machine asks the server again
  useEffect(() => {
    if (queried === null) return;
    peerLinkEnvironment.refreshNamesLacking(registry, queried, [targetEnvironmentId]);
  }, [registry, queried, targetEnvironmentId]);
  if (!active) return undefined;
  return linkedEnvironmentName({
    links: links.data?.links ?? [],
    environmentId: targetEnvironmentId,
    localLabel,
  });
}

export function usePeerLinkHosts() {
  const { environments } = useEnvironments();
  const supported = environments.filter(
    (environment) =>
      environment.connection.phase === "connected" &&
      offersLinkedEnvironments(environment.serverConfig),
  );
  const readable = useEnvironmentsWithScope(supported, AuthAccessReadScope);
  return supported.filter((environment) => readable.has(environment.environmentId));
}

/**
 * The paired servers `environmentId` could link to, over Noli Mesh. Reads its links only while
 * `enabled`, since listing them asks every linked machine whether it answers.
 */
export function useLinkableMachines(environmentId: EnvironmentId, enabled: boolean) {
  const { environments } = useEnvironments();
  const links = useEnvironmentQuery(
    enabled ? peerLinkEnvironment.list({ environmentId, input: {} }) : null,
  );
  return {
    machines: linkableMachines({
      environments,
      threadEnvironmentId: environmentId,
      links: links.data?.links ?? [],
    }),
    loading: enabled && links.data === null && links.error === null,
  };
}

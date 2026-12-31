import * as Hash from "effect/Hash";
import { base64Bytes } from "../lib/base64";
import { useAtomValue } from "@effect/atom-react";
import { createFriendsAtoms, type FriendTarget } from "@noli/client-runtime/state/friends";
import { sessionDeniesScope } from "@noli/client-runtime/state/session";
import { AuthOrchestrationReadScope, type AuthSessionState } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import {
  canShareThreadLineage,
  type FriendsAction,
  type FriendInvite,
} from "@noli/contracts/friends";
import type { OrchestrationV2AppThreadLineage } from "@noli/contracts/orchestrationV2";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useGT } from "gt-react";
import { create } from "zustand";
import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { getClientSettings, useClientSettings } from "../hooks/useSettings";
import { toastManager } from "../components/ui/toast";
import { environmentAtomList, environmentIdsKey } from "./environmentAtomList";
import { environmentPresentations } from "./presentation";
import { meshInstanceId } from "@noli/client-runtime/connection";
import { readEnvironment, useEnvironments } from "./environments";
import { environmentSessionStatesAtom, sessionHasScope, useEnvironmentsWithScope } from "./session";
import { useAtomCommand } from "./use-atom-command";

export const friends = createFriendsAtoms(
  connectionAtomRuntime,
  base64Bytes,
  (id) => !!readEnvironment(id)?.serverConfig?.environment.capabilities.friendsMesh,
  (id) => readEnvironment(id)?.serverConfig?.environment.capabilities.friendsPublicIngress === true,
);
const states = environmentAtomList("friends", friends.watch);
export type FriendHostStatus = "loading" | "ready" | "error";

function friendHostStatus(result: AsyncResult.AsyncResult<unknown, unknown>): FriendHostStatus {
  if (AsyncResult.isFailure(result)) return "error";
  if (AsyncResult.isSuccess(result)) return "ready";
  return "loading";
}

export function useFriendHosts() {
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  const { environments } = useEnvironments();
  const supported = friendsEnabled
    ? environments.filter(
        (e) =>
          e.connection.phase === "connected" && e.serverConfig?.environment.capabilities.friends,
      )
    : [];
  const readable = useEnvironmentsWithScope(supported, AuthOrchestrationReadScope);
  const hosts = supported.filter((e) => readable.has(e.environmentId));
  const results = useAtomValue(states(environmentIdsKey(hosts.map((e) => e.environmentId))));
  return hosts.map(({ environmentId, label, entry }, i) => {
    const result = results[i]!;
    const state = AsyncResult.getOrElse(result, () => null);
    const status = friendHostStatus(result);
    const key = meshInstanceId(entry.target) ?? state?.mesh?.key;
    return { environmentId, label, key, state, status };
  });
}

export interface FriendsShutdownCandidate<Env> {
  readonly env: Env;
  readonly session: AsyncResult.AsyncResult<AuthSessionState, unknown>;
}

export function classifyFriendsShutdownEnvironments<
  Env extends {
    readonly label: string;
    readonly connection: { readonly phase: string };
    readonly serverConfig: {
      readonly environment: { readonly capabilities: { readonly friends?: boolean } };
    } | null;
  },
>(friendsEnabled: boolean, environments: ReadonlyArray<Env>) {
  if (!friendsEnabled) {
    return { supported: [] as Env[], unresolvedConfigLabels: [] as string[] };
  }
  const supported: Env[] = [];
  const unresolvedConfigLabels: string[] = [];
  for (const env of environments) {
    if (env.connection.phase !== "connected") continue;
    if (env.serverConfig === null) {
      unresolvedConfigLabels.push(env.label);
    } else if (env.serverConfig.environment.capabilities.friends) {
      supported.push(env);
    }
  }
  return { supported, unresolvedConfigLabels };
}

export function classifyFriendsShutdownSessions<Env extends { readonly label: string }>(
  candidates: ReadonlyArray<FriendsShutdownCandidate<Env>>,
) {
  const readable: Env[] = [];
  const loadingLabels: string[] = [];
  const failedLabels: string[] = [];
  for (const { env, session } of candidates) {
    if (sessionDeniesScope(session, AuthOrchestrationReadScope)) continue;
    if (AsyncResult.isFailure(session)) {
      failedLabels.push(env.label);
    } else if (sessionHasScope(session, AuthOrchestrationReadScope)) {
      readable.push(env);
    } else {
      loadingLabels.push(env.label);
    }
  }
  return { readable, loadingLabels, failedLabels };
}

export function useFriendsShutdownState() {
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  const { environments } = useEnvironments();
  const { supported, unresolvedConfigLabels } = classifyFriendsShutdownEnvironments(
    friendsEnabled,
    environments,
  );
  const sessionStates = useAtomValue(
    environmentSessionStatesAtom(environmentIdsKey(supported.map((e) => e.environmentId))),
  );
  const {
    readable,
    loadingLabels: sessionLoadingLabels,
    failedLabels,
  } = classifyFriendsShutdownSessions(
    supported.map((env, i) => ({ env, session: sessionStates[i]! })),
  );
  const loadingLabels = [...unresolvedConfigLabels, ...sessionLoadingLabels];
  const results = useAtomValue(states(environmentIdsKey(readable.map((e) => e.environmentId))));
  const hosts = readable.map(({ environmentId, label, entry }, i) => {
    const result = results[i]!;
    const state = AsyncResult.getOrElse(result, () => null);
    const status = friendHostStatus(result);
    if (status === "loading") loadingLabels.push(label);
    else if (status === "error") failedLabels.push(label);
    const key = meshInstanceId(entry.target) ?? state?.mesh?.key;
    return { environmentId, label, key, state, status };
  });
  return { hosts, loadingLabels, failedLabels };
}
export function friendThreadListed(target: FriendTarget) {
  const state = AsyncResult.getOrElse(
    appAtomRegistry.get(friends.watch(target.environmentId)),
    () => null,
  );
  const owner = state?.connections.find((c) => c.address === target.address);
  return (
    !!owner?.threads.some((t) => t.shareId === target.shareId) &&
    !owner.deliveries?.some(
      (d) => d.shareId === target.shareId && d.id === "leave" && d.status === "pending",
    )
  );
}
export function canShare(environmentId: EnvironmentId, lineage: OrchestrationV2AppThreadLineage) {
  if (!getClientSettings().friendsEnabled) return false;
  if (!canShareThreadLineage(lineage)) return false;
  const state = AsyncResult.getOrElse(
    appAtomRegistry.get(friends.watch(environmentId)),
    () => null,
  );
  if (state?.enabled && state.manage) return true;
  if (!state?.mesh) return false;
  for (const [id, env] of appAtomRegistry.get(environmentPresentations.presentationsAtom)) {
    if (
      id === environmentId ||
      env.connection.phase !== "connected" ||
      !env.serverConfig?.environment.capabilities.friendsMesh
    )
      continue;
    const other = AsyncResult.getOrElse(appAtomRegistry.get(friends.watch(id)), () => null);
    if (other?.enabled && other.mesh) return true;
  }
  return false;
}
export function useFriendAction(environmentId: EnvironmentId) {
  const gt = useGT();
  const operate = useAtomValue(friends.action.permissionAtom(environmentId));
  const send = useAtomCommand(friends.action, { label: "friends", reportFailure: false });
  const act = async (input: FriendsAction) => {
    const result = await send({ environmentId, input });
    if (result._tag === "Success") return true;
    toastManager.add({
      type: "error",
      title:
        input.type === "suggest"
          ? gt`Couldn’t send your suggestion. Check the connection and file types, then try again.`
          : gt`Couldn’t update sharing. Check your access and try again.`,
    });
    return false;
  };
  return { act, operate };
}
type Surface =
  | { type: "share"; thread: ScopedThreadRef; title: string }
  | { type: "join"; environmentId?: EnvironmentId; invite?: FriendInvite; requestId?: string };
export const useFriendsDialog = create<{ surface: Surface | null }>(() => ({ surface: null }));
export function openFriends(surface: Surface | null) {
  useFriendsDialog.setState({ surface });
}
export function shareWithFriend(thread: ScopedThreadRef, title: string) {
  openFriends({ type: "share", thread, title });
}

// A share id is scoped to its host. Keep hostnames and invitation credentials out of navigation.
export function friendRouteId(address: string, shareId: string) {
  return Hash.string(address).toString(36) + "." + shareId;
}
export function friendLocation(target: FriendTarget) {
  return {
    to: "/shared/$viaEnvironmentId/$sharedId" as const,
    params: {
      viaEnvironmentId: target.environmentId,
      sharedId: friendRouteId(target.address, target.shareId),
    },
  };
}

import {
  type FriendAssetInput,
  type EnvironmentId,
  type GuestShareId,
  WS_METHODS,
} from "@noli/contracts";
import { applyCommandOutputFrame, EMPTY_COMMAND_OUTPUT } from "./commandOutput.ts";
import * as Stream from "effect/Stream";
import { Atom } from "effect/reactivity";
import type { EnvironmentRegistry } from "../connection/registry.ts";
import { followLinkedThread } from "../linkedThread.ts";
import { request, subscribe, runStream } from "../rpc/client.ts";
import {
  createEnvironmentRpcCommand,
  createEnvironmentCommand,
  createEnvironmentRpcSubscriptionAtomFamily,
  createEnvironmentRpcQueryAtomFamily,
  followStreamInEnvironment,
} from "./runtime.ts";

export interface FriendTarget {
  readonly environmentId: EnvironmentId;
  readonly address: string;
  readonly shareId: GuestShareId;
}

export function createFriendsAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
  decodeBytes: (encoded: string) => Uint8Array<ArrayBuffer>,
) {
  const watch = Atom.family((environmentId: EnvironmentId) =>
    runtime
      .atom(() => followStreamInEnvironment(environmentId, subscribe(WS_METHODS.friendsWatch, {})))
      .pipe(Atom.setIdleTTL(0), Atom.withLabel("friends:watch")),
  );
  const thread = Atom.family((key: string) => {
    const { environmentId, address, shareId } = JSON.parse(key) as FriendTarget;
    return runtime
      .atom(() =>
        followStreamInEnvironment(
          environmentId,
          Stream.suspend(() =>
            followLinkedThread({
              items: () => subscribe(WS_METHODS.friendsThread, { address, shareId }),
              historyPage: (cursor) =>
                request(WS_METHODS.friendsHistory, { address, shareId, cursor }),
            }),
          ),
        ),
      )
      .pipe(Atom.setIdleTTL(0), Atom.withLabel("friends:thread"));
  });
  return {
    watch,
    thread: (target: FriendTarget) => thread(JSON.stringify(target)),
    action: createEnvironmentRpcCommand(runtime, {
      label: "friends:action",
      tag: WS_METHODS.friendsAction,
    }),
    asset: createEnvironmentCommand(runtime, {
      label: "friends:asset",
      execute: (input: typeof FriendAssetInput.Type) =>
        runStream(WS_METHODS.friendsAsset, input).pipe(
          Stream.runFold(
            () => ({ mimeType: "", chunks: [] as Uint8Array<ArrayBuffer>[] }),
            (state, frame) => {
              state.mimeType = frame.mimeType;
              state.chunks.push(decodeBytes(frame.data));
              return state;
            },
          ),
        ),
    }),
    output: createEnvironmentRpcSubscriptionAtomFamily(runtime, {
      label: "friends:output",
      tag: WS_METHODS.friendsOutput,
      idleTtlMs: 0,
      transform: (frames) =>
        frames.pipe(
          Stream.scan(() => EMPTY_COMMAND_OUTPUT, applyCommandOutputFrame),
          Stream.filter((view) => view !== EMPTY_COMMAND_OUTPUT),
        ),
    }),
    item: createEnvironmentRpcQueryAtomFamily(runtime, {
      label: "friends:item",
      tag: WS_METHODS.friendsItem,
      idleTtlMs: 0,
    }),
  };
}

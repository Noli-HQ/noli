import type { EnvironmentId, GuestShareId, GuestMessageId } from "@noli/contracts/baseSchemas";
import type { FriendAssetInput, FriendsState } from "@noli/contracts/friends";
import type { ThreadGuestShare } from "@noli/contracts/guestShare";
import type {
  OrchestrationV2TurnItem,
  OrchestrationV2ThreadStreamItem,
} from "@noli/contracts/orchestrationV2";
import { WS_METHODS } from "@noli/contracts/rpc";
import { applyCommandOutputFrame, EMPTY_COMMAND_OUTPUT } from "./commandOutput.ts";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Atom from "effect/reactivity/Atom";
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

type ShareRequest = "reserve" | "host" | "confirm" | "undo" | "cancel";
type ShareMachine = Pick<NonNullable<FriendsState["mesh"]>, "online"> | undefined;

export function canAdvanceShareOffer(
  step: ShareRequest | "waiting",
  source: ShareMachine,
  gateway: ShareMachine,
  accepting: boolean,
) {
  if (step === "undo") return !!source;
  if (step === "cancel") return !!gateway;
  return !!(accepting && source?.online && gateway?.online);
}

export const shareOfferRetryDelay = (previous = 0) =>
  Math.min(60000, previous ? previous * 2 : 1000);

export async function advanceShareOffer(
  step: ShareRequest | "waiting",
  status: NonNullable<FriendsState["mesh"]>["remote"][number]["status"] | undefined,
  request: (action: ShareRequest) => Promise<"accepted" | "refused" | "retry">,
) {
  if (step === "waiting") {
    if (!status || status === "checking") return null;
    return status === "failed" ? "undo" : "done";
  }
  // A saved Host can outlive its reservation. Check with the gateway again
  // before allowing the source to replace an existing friend's share.
  if (step === "reserve" || step === "host") {
    const reserved = await request("reserve");
    if (reserved === "retry") return null;
    // Either saved step can follow a lost Host reply. Stop only this offer's
    // share id, which is a no-op if the source never opened it.
    if (reserved === "refused") return "undo";
    const hosted = await request("host");
    if (hosted === "retry") return null;
    return hosted === "accepted" ? "confirm" : "cancel";
  }
  const result = await request(step);
  if (result === "retry") return null;
  if (step === "confirm") return result === "accepted" ? "waiting" : "undo";
  return step === "undo" ? "cancel" : "failed";
}

export interface FriendTarget {
  readonly environmentId: EnvironmentId;
  readonly address: string;
  readonly shareId: GuestShareId;
}

// A bounded snapshot omits old turns. Only show resolutions this reader saw waiting,
// or a queued message that has yet to get a timeline row.
export function trackSuggestions() {
  const waiting = new Set<GuestMessageId>();
  const placed = (item: OrchestrationV2TurnItem) => {
    if (item.type === "user_message" && item.context?.guest)
      waiting.delete(item.context.guest.guestMessageId);
  };
  const pending = (share: ThreadGuestShare | null | undefined) => {
    const messages = share?.messages ?? [];
    for (const id of waiting) if (!messages.some((m) => m.id === id)) waiting.delete(id);
    for (const m of messages) if (m.status === "pending") waiting.add(m.id);
  };
  return {
    entry(item: OrchestrationV2ThreadStreamItem) {
      if (item.kind === "snapshot") {
        const p = item.projection;
        pending(p.thread.guestShare);
        const queued = new Set(p.runs.filter((r) => r.status === "queued").map((r) => r.id));
        for (const m of p.messages)
          if (m.context?.guest && m.runId && queued.has(m.runId))
            waiting.add(m.context.guest.guestMessageId);
        for (const row of p.visibleTurnItems) placed(row.item);
      } else if (item.kind === "event") {
        const e = item.event;
        if (e.type === "thread.guest-share-updated") pending(e.payload.guestShare);
        if (e.type === "turn-item.updated") placed(e.payload);
      }
      return item;
    },
    placed,
    remaining: (share: ThreadGuestShare | null | undefined) =>
      share?.messages.filter((m) => m.status === "pending" || waiting.has(m.id)) ?? [],
  };
}

export function createFriendsAtoms<R, E>(
  runtime: Atom.AtomRuntime<EnvironmentRegistry | R, E>,
  decodeBytes: (encoded: string) => Uint8Array<ArrayBuffer>,
  meshSupported: (environmentId: EnvironmentId) => boolean = () => false,
  publicIngressSupported: (environmentId: EnvironmentId) => boolean = () => false,
) {
  const watch = Atom.family((environmentId: EnvironmentId) =>
    runtime
      .atom(() =>
        followStreamInEnvironment(
          environmentId,
          subscribe(WS_METHODS.friendsWatch, {
            ...(meshSupported(environmentId) ? { mesh: true } : {}),
            ...(publicIngressSupported(environmentId) ? { publicIngress: true } : {}),
          }),
        ),
      )
      .pipe(Atom.setIdleTTL(0), Atom.withLabel("friends:watch")),
  );
  const thread = Atom.family((key: string) => {
    const { environmentId, address, shareId } = JSON.parse(key) as FriendTarget;
    return runtime
      .atom(() =>
        followStreamInEnvironment(
          environmentId,
          Stream.suspend(() => {
            const suggestions = trackSuggestions();
            return followLinkedThread({
              items: () =>
                subscribe(WS_METHODS.friendsThread, { address, shareId }).pipe(
                  Stream.map(suggestions.entry),
                ),
              historyPage: (cursor) =>
                request(WS_METHODS.friendsHistory, { address, shareId, cursor }).pipe(
                  Effect.map((page) => {
                    for (const row of page.items) suggestions.placed(row.item);
                    return page;
                  }),
                ),
            }).pipe(
              Stream.map((view) => ({
                ...view,
                suggestions: suggestions.remaining(view.thread.projection?.thread.guestShare),
              })),
            );
          }),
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

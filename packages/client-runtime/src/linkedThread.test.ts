import {
  EventId,
  GuestMessageId,
  GuestShareId,
  MessageId,
  RunId,
  TurnItemId,
} from "@noli/contracts/baseSchemas";
import type { ThreadGuestShare } from "@noli/contracts/guestShare";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadStreamItem,
  OrchestrationV2TurnItem,
} from "@noli/contracts/orchestrationV2";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  followLinkedThread,
  LINKED_THREAD_RETRY_MS,
  type LinkedThreadView,
} from "./linkedThread.ts";
import {
  advanceShareOffer,
  canAdvanceShareOffer,
  shareOfferRetryDelay,
  trackSuggestions,
} from "./state/friends.ts";
import { v2MessageRow, v2Now, v2Projection } from "./state/orchestrationV2TestFixtures.ts";

const snapshot = (
  snapshotSequence: number,
  historyCursor: string | null = null,
): OrchestrationV2ThreadStreamItem => ({
  kind: "snapshot",
  snapshotSequence,
  projection: v2Projection,
  historyCursor,
  hasMoreHistory: historyCursor !== null,
});

const retitled = (sequence: number, title: string): OrchestrationV2ThreadStreamItem => ({
  kind: "event",
  sequence,
  event: {
    id: EventId.make(`event:${sequence}`),
    type: "thread.metadata-updated",
    threadId: v2Projection.thread.id,
    occurredAt: v2Now,
    payload: { ...v2Projection.thread, title },
  },
});

const failure = (reason: string) => ({ _tag: "PeerLinkThreadReadError", reason });
const titleOf = (view: LinkedThreadView) => view.thread.projection?.thread.title ?? null;

it.effect.each([failure("unreachable"), { _tag: "FriendsError", reason: "offline" }])(
  "keeps what it read on $reason and asks again",
  (transient) =>
    Effect.gen(function* () {
      const attempts = [
        Stream.make(snapshot(1), retitled(2, "Renamed")).pipe(
          Stream.concat(Stream.fail(transient)),
        ),
        Stream.make(snapshot(5)).pipe(Stream.concat(Stream.fail(failure("expired")))),
      ];
      let opened = 0;
      const views = yield* Queue.unbounded<LinkedThreadView>();
      const following = yield* followLinkedThread({
        items: () => Stream.suspend(() => attempts[opened++]!),
        historyPage: () => Effect.die("unused"),
      }).pipe(
        Stream.runForEach((view) => Queue.offer(views, view)),
        Effect.flip,
        Effect.forkChild,
      );

      expect(titleOf(yield* Queue.take(views))).toBe(v2Projection.thread.title);
      expect(titleOf(yield* Queue.take(views))).toBe("Renamed");
      // Out of reach: the thread stays as read, with the reason beside it.
      const waiting = yield* Queue.take(views);
      expect([titleOf(waiting), waiting.error]).toEqual(["Renamed", transient]);
      expect(opened).toBe(1);

      yield* TestClock.adjust(LINKED_THREAD_RETRY_MS);
      // It answers again: its snapshot replaces the thread and clears the reason.
      const back = yield* Queue.take(views);
      expect([titleOf(back), back.error, back.thread.sequence]).toEqual([
        v2Projection.thread.title,
        null,
        5,
      ]);
      // A link that expired cannot come back by waiting, so the stream ends with it.
      expect(yield* Fiber.join(following)).toEqual(failure("expired"));
      expect(opened).toBe(2);
    }),
);

it.effect("loads the turns before a snapshot's window once per request", () =>
  Effect.gen(function* () {
    const asked: string[] = [];
    const page: OrchestrationV2ThreadHistoryPage = {
      snapshotSequence: 1,
      items: [],
      nextCursor: null,
      hasMoreHistory: false,
    };
    const views = yield* Queue.unbounded<LinkedThreadView>();
    yield* followLinkedThread({
      items: () => Stream.make(snapshot(1, "cursor-1")).pipe(Stream.concat(Stream.never)),
      historyPage: (cursor) =>
        Effect.sync(() => {
          asked.push(cursor);
          return page;
        }),
    }).pipe(
      Stream.runForEach((view) => Queue.offer(views, view)),
      Effect.forkScoped,
    );

    const shown = yield* Queue.take(views);
    expect(shown.thread.historyCursor).toBe("cursor-1");
    shown.loadEarlier();
    // A second tap while the page loads asks for nothing more.
    shown.loadEarlier();
    expect((yield* Queue.take(views)).history).toEqual({ loading: true, failed: false });
    const loaded = yield* Queue.take(views);
    expect([loaded.history.loading, loaded.thread.historyCursor]).toEqual([false, null]);
    // Nothing is left to load.
    loaded.loadEarlier();
    expect(asked).toEqual(["cursor-1"]);
  }).pipe(Effect.scoped),
);

it.effect("preserves older loaded messages across a same-sequence linked snapshot refresh", () =>
  Effect.gen(function* () {
    const olderMessage: OrchestrationV2ConversationMessage = {
      id: MessageId.make("msg-older"),
      threadId: v2Projection.thread.id,
      runId: RunId.make("run-older"),
      nodeId: null,
      role: "assistant",
      text: "Earlier reply",
      streaming: false,
      attachments: [],
      createdBy: "agent",
      creationSource: "provider",
      createdAt: v2Now,
      updatedAt: v2Now,
    };
    const page: OrchestrationV2ThreadHistoryPage = {
      snapshotSequence: 1,
      items: [],
      messages: [olderMessage],
      nextCursor: null,
      hasMoreHistory: false,
    };
    const items = yield* Queue.unbounded<OrchestrationV2ThreadStreamItem>();
    const views = yield* Queue.unbounded<LinkedThreadView>();
    yield* followLinkedThread({
      items: () => Stream.fromQueue(items),
      historyPage: () => Effect.succeed(page),
    }).pipe(
      Stream.runForEach((view) => Queue.offer(views, view)),
      Effect.forkScoped,
    );

    yield* Queue.offer(items, snapshot(1, "cursor-1"));
    const first = yield* Queue.take(views);
    first.loadEarlier();
    yield* Queue.take(views); // loading: true
    const loaded = yield* Queue.take(views);
    expect(loaded.thread.projection?.messages.some((m) => m.id === olderMessage.id)).toBe(true);

    // Same-sequence snapshot refresh merges previously loaded history including messages.
    yield* Queue.offer(items, snapshot(1, "cursor-1"));
    const refreshed = yield* Queue.take(views);
    expect(refreshed.thread.projection?.messages.some((m) => m.id === olderMessage.id)).toBe(true);
  }).pipe(Effect.scoped),
);

it.effect(
  "resubscribes on unappliable text deltas and drops acceptTextDeltas after repeated mismatches",
  () =>
    Effect.gen(function* () {
      const messageId = MessageId.make("msg-stream");
      const itemId = TurnItemId.make("item-stream");
      const runId = RunId.make("run-stream");
      const later = DateTime.makeUnsafe("2026-06-20T00:00:01.000Z");
      const snap = (
        snapshotSequence: number,
        text: string,
        streaming = true,
      ): OrchestrationV2ThreadStreamItem => {
        const message: OrchestrationV2ConversationMessage = {
          id: messageId,
          threadId: v2Projection.thread.id,
          runId,
          nodeId: null,
          role: "assistant",
          text,
          streaming,
          attachments: [],
          createdBy: "agent",
          creationSource: "provider",
          createdAt: v2Now,
          updatedAt: v2Now,
        };
        const item: OrchestrationV2TurnItem = {
          id: itemId,
          type: "assistant_message",
          threadId: v2Projection.thread.id,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: streaming ? "running" : "completed",
          title: null,
          startedAt: v2Now,
          completedAt: streaming ? null : later,
          updatedAt: v2Now,
          messageId,
          text,
          streaming,
        };
        return {
          kind: "snapshot",
          snapshotSequence,
          projection: {
            ...v2Projection,
            messages: [message],
            turnItems: [item],
            visibleTurnItems: [
              {
                position: 0,
                visibility: "local",
                sourceThreadId: v2Projection.thread.id,
                sourceItemId: itemId,
                item,
              },
            ],
          },
        };
      };
      const delta = (
        sequence: number,
        offset: number,
        chunk: string,
      ): OrchestrationV2ThreadStreamItem => ({
        kind: "text-delta",
        sequence,
        target: "message",
        id: messageId,
        mirrorItemId: itemId,
        offset,
        chunk,
        occurredAt: later,
      });

      const subs = yield* Queue.unbounded<{
        readonly acceptTextDeltas: boolean;
        readonly items: Queue.Queue<OrchestrationV2ThreadStreamItem>;
        readonly closed: Deferred.Deferred<void>;
      }>();
      const views = yield* Queue.unbounded<LinkedThreadView>();
      yield* followLinkedThread({
        items: ({ acceptTextDeltas }) =>
          Stream.unwrap(
            Effect.gen(function* () {
              const items = yield* Queue.unbounded<OrchestrationV2ThreadStreamItem>();
              const closed = yield* Deferred.make<void>();
              yield* Queue.offer(subs, { acceptTextDeltas, items, closed });
              return Stream.fromQueue(items).pipe(
                Stream.ensuring(Deferred.succeed(closed, undefined)),
              );
            }),
          ),
        historyPage: () => Effect.die("unused"),
      }).pipe(
        Stream.runForEach((view) => Queue.offer(views, view)),
        Effect.forkScoped,
      );

      const first = yield* Queue.take(subs);
      expect(first.acceptTextDeltas).toBe(true);
      yield* Queue.offerAll(first.items, [snap(10, "Hel"), delta(11, 3, "lo")]);
      expect((yield* Queue.take(views)).thread.projection?.messages[0]?.text).toBe("Hel");
      expect((yield* Queue.take(views)).thread.projection?.messages[0]?.text).toBe("Hello");

      // Mismatch #1: closes stale stream, drops trailing items, resubscribes with deltas.
      yield* Queue.offerAll(first.items, [delta(12, 99, "CORRUPT"), retitled(13, "Stale")]);
      const second = yield* Queue.take(subs);
      yield* Deferred.await(first.closed);
      expect(second.acceptTextDeltas).toBe(true);
      yield* Queue.offer(second.items, snap(15, "Hello recovered!"));
      const recovered = yield* Queue.take(views);
      expect(recovered.thread.projection?.messages[0]?.text).toBe("Hello recovered!");
      expect(titleOf(recovered)).toBe(v2Projection.thread.title);

      // Mismatch #2: stops asking for text deltas after 2 resyncs; #3 backs off 250 ms.
      yield* Queue.offer(second.items, delta(16, 99, "CORRUPT"));
      const third = yield* Queue.take(subs);
      yield* Deferred.await(second.closed);
      expect(third.acceptTextDeltas).toBe(false);
      yield* Queue.offerAll(third.items, [snap(17, "Still streaming"), delta(18, 99, "CORRUPT")]);
      yield* Queue.take(views);
      yield* Deferred.await(third.closed);
      yield* TestClock.adjust("249 millis");
      expect(Option.isNone(yield* Queue.poll(subs))).toBe(true);
      yield* TestClock.adjust("1 millis");
      const fourth = yield* Queue.take(subs);
      expect(fourth.acceptTextDeltas).toBe(false);
      yield* Queue.offer(fourth.items, snap(20, "Hello fallback!", false));
      expect((yield* Queue.take(views)).thread.projection?.messages[0]?.text).toBe(
        "Hello fallback!",
      );
    }).pipe(Effect.scoped),
);

it("suspends admission with the gateway off while allowing each side to clean up independently", () => {
  const online = { online: true };
  const offline = { online: false };
  for (const step of ["reserve", "host", "confirm", "waiting"] as const) {
    expect(canAdvanceShareOffer(step, online, online, false)).toBe(false);
    expect(canAdvanceShareOffer(step, online, offline, true)).toBe(false);
    expect(canAdvanceShareOffer(step, offline, online, true)).toBe(false);
    expect(canAdvanceShareOffer(step, online, online, true)).toBe(true);
  }
  expect(canAdvanceShareOffer("undo", offline, undefined, false)).toBe(true);
  expect(canAdvanceShareOffer("cancel", undefined, offline, false)).toBe(true);
  expect(shareOfferRetryDelay(shareOfferRetryDelay())).toBe(2000);
  expect(shareOfferRetryDelay(60000)).toBe(60000);
});

it("revalidates a saved friend switch before replacing a share after a lost reply", async () => {
  const calls: string[] = [];
  const first = await advanceShareOffer("reserve", undefined, async (action) => {
    calls.push(action);
    return action === "reserve" ? "accepted" : "retry";
  });
  expect(first).toBeNull();
  expect(calls).toEqual(["reserve", "host"]);
  for (const step of ["reserve", "host"] as const) {
    calls.length = 0;
    const replay = async (action: string) => {
      calls.push(action);
      return action === "reserve" ? ("refused" as const) : ("accepted" as const);
    };
    const resumed = await advanceShareOffer(step, undefined, replay);
    expect(resumed).toBe("undo");
    const next = await advanceShareOffer("undo", undefined, replay);
    expect(next).toBe("cancel");
    expect(await advanceShareOffer("cancel", undefined, replay)).toBe("failed");
    expect(calls).toEqual(["reserve", "undo", "cancel"]);
  }
});

it("retains an accepted suggestion until its turn appears, without reviving old sends on reconnect", () => {
  const tracker = trackSuggestions();
  const shareId = GuestShareId.make("share-1");
  const guestMessageId = GuestMessageId.make("suggestion-1");
  const date = DateTime.formatIso(v2Now);
  const share = (status: "pending" | "sent"): ThreadGuestShare => ({
    id: shareId,
    host: "self",
    guestName: "Sam",
    createdAt: date,
    expiresAt: date,
    messages: [{ id: guestMessageId, status, submittedAt: date, text: "Hello" }],
  });
  const refresh = (status: "pending" | "sent") =>
    tracker.entry({
      kind: "snapshot",
      snapshotSequence: 1,
      hasMoreHistory: true,
      historyCursor: "older",
      projection: {
        ...v2Projection,
        thread: { ...v2Projection.thread, guestShare: share(status) },
      },
    });
  refresh("pending");
  refresh("sent");
  expect(tracker.remaining(share("sent"))).toHaveLength(1);
  const { item } = v2MessageRow("Hello", 1);
  if (item.type !== "user_message") throw new Error("Expected a user message");
  tracker.placed({
    ...item,
    context: {
      version: 1,
      records: [],
      guest: { name: "Sam", text: "Hello", shareId, guestMessageId },
    },
  });
  refresh("sent");
  expect(tracker.remaining(share("sent"))).toHaveLength(0);
});

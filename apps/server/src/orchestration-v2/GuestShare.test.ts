// oxlint-disable effecttsgo/node-builtin-import -- Live loopback ingress tests connect directly via node:http to 127.0.0.1.
import * as NodeHttp from "node:http";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Clock from "effect/Clock";
import * as TestClock from "effect/testing/TestClock";
import { makeRemote } from "../friends/RemoteShares.ts";
import { bindLoopback } from "../friends/ingress.ts";
import * as CommandOutputHub from "./CommandOutputHub.ts";
import { layerProjectService } from "./runtimeLayer.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "../project/ProjectFaviconResolver.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as NoliProjectFileLoader from "../project/NoliProjectFileLoader.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as ServerConfig from "../config.ts";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  GuestMessageId,
  GuestShareId,
  MessageId,
  ProjectId,
  ThreadId,
  TurnItemId,
} from "@noli/contracts/baseSchemas";
import {
  GUEST_PENDING_MESSAGE_LIMIT,
  GUEST_RESOLVED_MESSAGE_LIMIT,
} from "@noli/contracts/guestShare";
import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import type * as ProviderAdapter from "@noli/provider-core/server/ProviderAdapter";

import * as Result from "effect/Result";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import { makeFunnelIpcCoordinator, watchUndesiredFunnel } from "../friends/Friends.ts";
import * as FriendStore from "../friends/FriendStore.ts";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { decideGuestShareCommand, guestShareAfterCancelledSend } from "./GuestShareDecider.ts";
import { sharedProjection, sharedItem } from "../friends/timeline.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed for guest shares"),
} as ProviderAdapter.ProviderAdapter["Service"];
const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  layerDatabase,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest), Layer.provide(layerDatabase)),
  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "guest-share" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
);

const threadId = ThreadId.make("thread:guest-share");
const shareId = GuestShareId.make("share:one");
const guestMessageId = GuestMessageId.make("guest-message:one");

const setup = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create-guest-share"),
    threadId,
    projectId: ProjectId.make("project:guest-share"),
    title: "Review me",
    modelSelection: { instanceId, model: "gpt-5.1-codex" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  yield* orchestrator.dispatch({
    type: "thread.guest-share.open",
    commandId: CommandId.make("open-guest-share"),
    threadId,
    shareId,
    host: "self",
    friendId: "sam",
    expiresAt: DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 24 })),
  });
  return orchestrator;
});

const sendGuestMessage = (orchestrator: Orchestrator.OrchestratorV2["Service"], id: string) =>
  orchestrator.dispatch({
    type: "thread.guest-message.send",
    shareId,
    commandId: CommandId.make(id),
    threadId,
    messageId: MessageId.make(id),
    guestMessageId,
  });

it.effect("redeems a guest link once and sends each guest message once, with its turn", () =>
  Effect.gen(function* () {
    const orchestrator = yield* setup;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const redeem = (id: string) =>
      orchestrator.dispatch({
        type: "thread.guest-share.redeem",
        commandId: CommandId.make(id),
        threadId,
        shareId,
        guestName: "Sam",
      });
    yield* redeem("redeem-1");
    assert.isTrue(Exit.isFailure(yield* Effect.exit(redeem("redeem-2"))));

    yield* orchestrator.dispatch({
      type: "thread.guest-message.submit",
      commandId: CommandId.make("submit-1"),
      threadId,
      shareId,
      guestMessageId,
      text: "Why not keep the old cache?",
    });
    assert.equal((yield* projections.getThreadShell(threadId))?.pendingGuestMessageCount, 1);

    assert.lengthOf((yield* projections.getThreadProjection(threadId)).runs, 0);
    yield* orchestrator.dispatch({
      type: "thread.guest-message.submit",
      commandId: CommandId.make("retry"),
      threadId,
      shareId,
      guestMessageId,
      text: "changed",
    });
    yield* orchestrator.dispatch({
      type: "thread.guest-share.close",
      commandId: CommandId.make("stale-stop"),
      threadId,
      shareId: GuestShareId.make("old"),
    });
    const now = yield* DateTime.now;
    const replacement = orchestrator.dispatch({
      type: "thread.guest-share.open",
      commandId: CommandId.make("replace-pending-share"),
      threadId,
      shareId: GuestShareId.make("share:replacement"),
      replaces: shareId,
      host: "self",
      friendId: "sam",
      expiresAt: DateTime.formatIso(DateTime.add(now, { hours: 24 })),
    });
    assert.isTrue(Exit.isFailure(yield* Effect.exit(replacement)));
    assert.equal((yield* projections.getThread(threadId)).guestShare?.id, shareId);
    assert.equal((yield* projections.getThreadShell(threadId))?.pendingGuestMessageCount, 1);

    yield* sendGuestMessage(orchestrator, "send-1");
    const projection = yield* projections.getThreadProjection(threadId);
    const publicView = sharedProjection(projection);
    assert.equal(publicView.thread.guestShare?.id, shareId);
    assert.isUndefined(publicView.thread.guestShare?.friendId);
    assert.notEqual(publicView.thread.projectId, projection.thread.projectId);
    assert.isEmpty(publicView.providerSessions);
    assert.deepEqual(sharedProjection(publicView), publicView);
    assert.deepEqual(
      projection.thread.guestShare?.messages.map((message) => message.status),
      ["sent"],
    );
    const cancelled = guestShareAfterCancelledSend(
      projection.thread,
      { shareId, guestMessageId },
      now,
    );
    assert.equal(cancelled.guestShare?.messages[0]?.status, "dismissed");
    assert.equal(
      guestShareAfterCancelledSend(cancelled, { shareId, guestMessageId }, now),
      cancelled,
    );
    const secret = sharedItem({
      id: TurnItemId.make("owner-secret"),
      threadId,
      runId: null,
      nodeId: null,
      parentItemId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      ordinal: 0,
      status: "pending",
      title: null,
      startedAt: now,
      completedAt: null,
      updatedAt: now,
      type: "secret_request",
      delivery: "file",
      label: "Private",
      reason: "Owner only",
      secretStatus: "pending",
      url: "https://example.invalid/private",
    });
    assert.equal(secret.type, "system_notice");
    assert.notInclude(JSON.stringify(secret), "private");
    const sent = projection.messages.find((message) => message.id === MessageId.make("send-1"));
    assert.equal(
      sent?.text,
      "Message from guest Sam, sent by the owner:\n\nWhy not keep the old cache?",
    );
    assert.deepEqual(sent?.context?.guest, {
      guestMessageId,
      name: "Sam",
      text: "Why not keep the old cache?",
      shareId,
    });
    assert.lengthOf(projection.runs, 1);
    assert.equal((yield* projections.getThreadShell(threadId))?.pendingGuestMessageCount, 0);

    // A second owner device clicking Send must not start another turn.
    assert.isTrue(Exit.isFailure(yield* Effect.exit(sendGuestMessage(orchestrator, "send-2"))));
    assert.lengthOf((yield* projections.getThreadProjection(threadId)).runs, 1);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("answering the oldest pending suggestion retains the new answer at the limit", () =>
  Effect.gen(function* () {
    const orchestrator = yield* setup;
    const { thread } = yield* orchestrator.getThreadRecords(threadId, []);
    const now = yield* DateTime.now;
    const message = {
      id: guestMessageId,
      text: "Earlier",
      status: "pending" as const,
      submittedAt: DateTime.formatIso(now),
    };
    const answered = Array.from({ length: GUEST_RESOLVED_MESSAGE_LIMIT }, (_, i) => ({
      ...message,
      id: GuestMessageId.make("newer:" + i),
      status: "dismissed" as const,
    }));
    const result = decideGuestShareCommand({
      thread: {
        ...thread,
        guestShare: { ...thread.guestShare!, messages: [message, ...answered] },
      },
      command: {
        type: "thread.guest-message.dismiss",
        threadId,
        shareId,
        guestMessageId,
        commandId: CommandId.make("dismiss-old"),
      },
      now,
    });
    assert.isTrue(Result.isSuccess(result));
    if (Result.isSuccess(result)) {
      const messages = result.success.guestShare!.messages;
      assert.lengthOf(messages, GUEST_RESOLVED_MESSAGE_LIMIT);
      assert.deepEqual(messages.at(-1), { ...message, status: "dismissed" });
      assert.equal(messages[0]?.id, answered[1]?.id);
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect("rejects guest messages until the link is redeemed and after archive", () =>
  Effect.gen(function* () {
    const orchestrator = yield* setup;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const submit = orchestrator.dispatch({
      type: "thread.guest-message.submit",
      commandId: CommandId.make("submit-early"),
      threadId,
      shareId,
      guestMessageId,
      text: "Hello",
    });
    assert.isTrue(Exit.isFailure(yield* Effect.exit(submit)));

    yield* orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive-guest-share"),
      threadId,
    });
    assert.isNull((yield* projections.getThread(threadId)).guestShare ?? null);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("brings a settled thread back when its guest sends a request", () =>
  Effect.gen(function* () {
    const orchestrator = yield* setup;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    yield* orchestrator.dispatch({
      type: "thread.guest-share.redeem",
      commandId: CommandId.make("redeem"),
      threadId,
      shareId,
      guestName: "Sam",
    });
    yield* orchestrator.dispatch({
      type: "thread.settle",
      commandId: CommandId.make("settle"),
      threadId,
    });
    assert.equal(
      (yield* projections.getThreadProjection(threadId)).thread.settledOverride,
      "settled",
    );
    yield* orchestrator.dispatch({
      type: "thread.guest-message.submit",
      commandId: CommandId.make("submit"),
      threadId,
      shareId,
      guestMessageId,
      text: "Why?",
    });
    const { thread } = yield* projections.getThreadProjection(threadId);
    assert.isNull(thread.settledOverride);
    assert.isNull(thread.settledAt);
  }).pipe(Effect.provide(layerTest)),
);

it.effect(
  "a failed worktree launch keeps a guest suggestion pending and never runs it in the checkout",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* setup;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      yield* orchestrator.dispatch({
        type: "thread.guest-share.redeem",
        commandId: CommandId.make("guest:redeem"),
        threadId,
        shareId,
        guestName: "Sam",
      });
      yield* orchestrator.dispatch({
        type: "thread.guest-message.submit",
        commandId: CommandId.make("guest:submit"),
        threadId,
        shareId,
        guestMessageId,
        text: "Review this checkout",
      });
      yield* tracker.failWorkspace(threadId, "Worktree unavailable");
      const result = yield* Effect.result(sendGuestMessage(orchestrator, "guest:send"));
      assert.isTrue(Result.isFailure(result));
      const projection = yield* projections.getThreadProjection(threadId);
      assert.isEmpty(projection.runs);
      assert.equal(projection.thread.guestShare?.messages[0]?.status, "pending");
    }).pipe(Effect.provide(Layer.mergeAll(layerTest, WorktreeSetupTracker.layer))),
);

const friendsFor = (
  status?: MeshControl.MeshControl["Service"]["status"],
  open: {
    before?: Effect.Effect<void>;
    after?: Effect.Effect<void>;
    afterRead?: Effect.Effect<void>;
  } = {},
  onRead: () => void = () => undefined,
) =>
  FriendStore.layer.pipe(
    Layer.updateService(ThreadManagement.ThreadManagementService, (threads) => ({
      ...threads,
      dispatch: (command) =>
        command.type === "thread.guest-share.open"
          ? (open.before ?? Effect.void).pipe(
              Effect.andThen(threads.dispatch(command)),
              Effect.tap(() => open.after ?? Effect.void),
            )
          : threads.dispatch(command),
      getThreadRecords: (...args) => {
        onRead();
        return threads
          .getThreadRecords(...args)
          .pipe(Effect.tap(() => open.afterRead ?? Effect.void));
      },
    })),
    Layer.updateService(MeshControl.MeshControl, (control) =>
      status ? { ...control, status } : control,
    ),
    Layer.provideMerge(FleetDatabase.layerMemory),
    Layer.provideMerge(
      MeshControl.layer.pipe(
        Layer.provide(
          Layer.succeed(
            MeshPaths.MeshPaths,
            MeshPaths.deriveMeshPaths({
              platform: "linux",
              stateDir: "friends-test",
              runtimeDir: undefined,
            }),
          ),
        ),
      ),
    ),
    Layer.provideMerge(
      ThreadManagement.layer.pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
      ),
    ),
    Layer.provideMerge(layerTest),
    Layer.provide(NodeCrypto.layer),
  );

it.effect("a disconnected caller cannot interrupt Off after the settings write", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    yield* store.setSharing(
      { type: "enable", publicName: "demo", name: "Alex" },
      undefined,
      () => Effect.void,
    );
    const committed = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    let published = false;
    const request = yield* Effect.forkChild(
      store.setSharing({ type: "disable" }, undefined, (saved) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(committed, undefined);
          yield* Deferred.await(resume);
          published = saved?.enabled === 0;
        }),
      ),
    );
    yield* Deferred.await(committed);
    request.interruptUnsafe();
    yield* Deferred.succeed(resume, undefined);
    yield* Fiber.await(request);
    assert.equal((yield* store.settings)?.enabled, 0);
    assert.equal((yield* store.settings)?.cleanup_pending, 1);
    assert.isTrue(published);
    const pending = yield* store.pendingCleanup;
    assert.isDefined(pending);
    assert.isTrue(pending!.forget);
    assert.isTrue(yield* store.confirmCleanup(true, pending!.revision));
    assert.isUndefined(yield* store.pendingCleanup);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("a second client's Off cannot overtake publication of On", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const committed = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const published: number[] = [];
    const enable = yield* Effect.forkChild(
      store.setSharing({ type: "enable", publicName: "demo", name: "Alex" }, undefined, (saved) =>
        Effect.gen(function* () {
          yield* Deferred.succeed(committed, undefined);
          yield* Deferred.await(resume);
          if (saved) published.push(saved.enabled);
        }),
      ),
    );
    yield* Deferred.await(committed);
    const disable = yield* Effect.forkChild(
      store.setSharing({ type: "disable" }, undefined, (saved) =>
        Effect.sync(() => {
          if (saved) published.push(saved.enabled);
        }),
      ),
      { startImmediately: true },
    );
    yield* Deferred.succeed(resume, undefined);
    yield* Fiber.join(enable);
    yield* Fiber.join(disable);
    assert.deepEqual(published, [1, 0]);
    assert.equal((yield* store.settings)?.enabled, 0);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("only a deliberate public name change clears the previous address warning", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const configure = (publicName: string, name: string) =>
      store.setSharing({ type: "enable", publicName, name }, undefined, () => Effect.void);
    yield* configure("demo", "Alex");
    yield* store.noteAddress("demo.example.ts.net", {
      provider: "tailscale_funnel",
      publicName: "demo",
    });
    yield* store.noteAddress("demo-2.example.ts.net", {
      provider: "tailscale_funnel",
      publicName: "demo",
    });
    yield* configure("demo", "Sam");
    assert.equal((yield* store.settings)?.prior_address, "demo.example.ts.net");
    yield* configure("other", "Sam");
    const updated = yield* store.noteAddress("other.example.ts.net", {
      provider: "tailscale_funnel",
      publicName: "other",
    });
    assert.isNull(updated?.prior_address);
    assert.equal(updated?.issued_address, "other.example.ts.net");
  }).pipe(Effect.provide(friendsFor())),
);

it.effect(
  "a renewed invitation admits one credential, permits its retry and revokes it on removal",
  () =>
    Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      yield* setup;
      const friendId = "0ee5647a-8085-4eff-b30c-9a0815ab7c97";
      const id = "21c3c2f3-d01a-484b-a3ea-92cc18a20a42";
      const secret = "a".repeat(32);
      const previous = "b".repeat(32);
      const share = {
        type: "share",
        id,
        secret: previous,
        friendId,
        threadId,
        replaces: shareId,
      } as const;
      yield* store.manage(share);
      yield* store.manage(share);
      assert.lengthOf(yield* store.list(friendId), 1);
      assert.isTrue(Result.isFailure(yield* Effect.result(store.admit("other", id))));
      yield* store.manage({ type: "renew", friendId, secret });
      const guests = ["c", "d"].map((value) => ({
        name: "Sam",
        credential: value.repeat(64),
        secret,
      }));
      assert.isTrue(
        Result.isFailure(yield* Effect.result(store.join({ ...guests[0]!, secret: previous }))),
      );
      const results = yield* Effect.forEach(guests, (guest) => Effect.result(store.join(guest)), {
        concurrency: 2,
      });
      assert.lengthOf(results.filter(Result.isSuccess), 1);
      const winner = guests[results.findIndex(Result.isSuccess)]!;
      yield* store.join(winner);
      assert.equal(store.authenticate(winner.credential), friendId);
      for (const guest of guests)
        if (guest !== winner) assert.isUndefined(store.authenticate(guest.credential));
      yield* store.manage({ type: "remove", friendId });
      assert.isUndefined(store.authenticate(winner.credential));
      assert.isTrue(Result.isFailure(yield* Effect.result(store.admit(friendId, id))));
      assert.isTrue(Result.isFailure(yield* Effect.result(store.join(winner))));
    }).pipe(Effect.provide(friendsFor())),
);

const invitation = {
  type: "share",
  id: GuestShareId.make("21c3c2f3-d01a-484b-a3ea-92cc18a20a42"),
  friendId: "0ee5647a-8085-4eff-b30c-9a0815ab7c97",
  secret: "a".repeat(32),
  threadId,
  replaces: shareId,
} as const;

it.effect("retrying Share after Remove cannot restore the friend or the invitation", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    yield* setup;
    yield* store.manage(invitation);
    const guest = { name: "Sam", credential: "c".repeat(64), secret: invitation.secret };
    yield* store.join(guest);
    yield* store.manage({ type: "remove", friendId: invitation.friendId });
    assert.deepInclude(yield* Effect.flip(store.manage(invitation)), { reason: "changed" });
    assert.isEmpty(yield* store.readFriends);
    assert.isEmpty(yield* store.list());
    assert.deepInclude(yield* Effect.flip(store.join(guest)), { reason: "used" });
    assert.isUndefined(store.authenticate(guest.credential));
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("Join repairs admission when redemption committed but the caller disconnected", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const { sql } = yield* FleetDatabase.FleetDatabase;
    yield* setup;
    yield* store.manage(invitation);
    const guest = { name: "Sam", credential: "c".repeat(64), secret: invitation.secret };
    // Reproduce the boundary between the durable write and the in-memory update.
    const digest = "52b6419d27bd7f547cee3b92f8c17a908b8a49601ecbec161e5030de1dfe9e0a";
    yield* sql`UPDATE friends SET credential=${digest},joined=1,name='Sam' WHERE id=${invitation.friendId}`;
    assert.isUndefined(store.authenticate(guest.credential));
    yield* store.join(guest);
    assert.equal(store.authenticate(guest.credential), invitation.friendId);
    yield* store.manage({ type: "remove", friendId: invitation.friendId });
    assert.isTrue(Result.isFailure(yield* Effect.result(store.join(guest))));
    assert.isUndefined(store.authenticate(guest.credential));
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("a suggestion refused at capacity can be retried without duplicating it", () =>
  Effect.gen(function* () {
    const orchestrator = yield* setup;
    yield* orchestrator.dispatch({
      type: "thread.guest-share.redeem",
      threadId,
      shareId,
      guestName: "Sam",
      commandId: CommandId.make("redeem"),
    });
    const submit = (id: GuestMessageId) =>
      orchestrator.dispatch({
        type: "thread.guest-message.submit",
        threadId,
        shareId,
        guestMessageId: id,
        text: "Please review",
        commandId: FriendStore.attemptId(),
      });
    const pending = Array.from({ length: GUEST_PENDING_MESSAGE_LIMIT }, (_, index) =>
      GuestMessageId.make("queued:" + index),
    );
    yield* Effect.forEach(pending, submit);
    assert.isTrue(Result.isFailure(yield* Effect.result(submit(guestMessageId))));
    yield* orchestrator.dispatch({
      type: "thread.guest-message.dismiss",
      threadId,
      shareId,
      guestMessageId: pending[0]!,
      commandId: FriendStore.attemptId(),
    });
    assert.isNotEmpty((yield* submit(guestMessageId)).storedEvents);
    assert.isEmpty((yield* submit(guestMessageId)).storedEvents);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("a late thread read cannot cache the list from before a suggestion", () => {
  const reading = Deferred.makeUnsafe<void>();
  const resume = Deferred.makeUnsafe<void>();
  let pause = false;
  const afterRead = Effect.suspend(() => {
    if (!pause) return Effect.void;
    pause = false;
    return Deferred.succeed(reading, undefined).pipe(Effect.andThen(Deferred.await(resume)));
  });
  return Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const orchestrator = yield* setup;
    yield* store.manage(invitation);
    const share = { threadId, shareId: invitation.id };
    const pull = yield* Stream.toPull(store.listChanges(invitation.friendId));
    yield* pull;
    yield* orchestrator.dispatch({
      ...share,
      type: "thread.guest-share.redeem",
      guestName: "Sam",
      commandId: FriendStore.attemptId(),
    });
    // Drain the share update before pausing a read, or an earlier event can pause the listener.
    yield* pull;
    pause = true;
    const listing = yield* Effect.forkChild(store.list(invitation.friendId));
    yield* Deferred.await(reading);
    yield* orchestrator.dispatch({
      ...share,
      type: "thread.guest-message.submit",
      guestMessageId,
      text: "Another suggestion",
      commandId: FriendStore.attemptId(),
    });
    yield* pull;
    yield* Deferred.succeed(resume, undefined);
    assert.equal((yield* Fiber.join(listing))[0]?.waiting, 0);
    assert.equal((yield* store.list(invitation.friendId))[0]?.waiting, 1);
  }).pipe(Effect.provide(friendsFor(undefined, { afterRead })));
});

it.effect("an owner can retry Send once a move that prevented it is cancelled", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const orchestrator = yield* setup;
    yield* store.manage(invitation);
    const share = { threadId, shareId: invitation.id };
    yield* orchestrator.dispatch({
      ...share,
      type: "thread.guest-share.redeem",
      guestName: "Sam",
      commandId: CommandId.make("redeem"),
    });
    yield* orchestrator.dispatch({
      ...share,
      type: "thread.guest-message.submit",
      guestMessageId,
      text: "retry",
      commandId: FriendStore.attemptId(),
    });
    yield* orchestrator.dispatch({
      type: "thread.handoff.update",
      threadId,
      commandId: CommandId.make("moving"),
      expected: null,
      handoff: {
        handoffId: "test-move",
        environmentId: EnvironmentId.make("box"),
        label: "Box",
        state: "departing",
        projectId: ProjectId.make("project:guest-share"),
      },
    });
    const action = { type: "send", ...share, guestMessageId } as const;
    assert.isTrue(Result.isFailure(yield* Effect.result(store.resolve(action))));
    yield* orchestrator.dispatch({
      type: "thread.handoff.update",
      threadId,
      commandId: CommandId.make("cancel"),
      expected: "departing",
      handoff: null,
    });
    yield* store.resolve(action);
    assert.isTrue(Result.isFailure(yield* Effect.result(store.resolve(action))));
    assert.lengthOf((yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs, 1);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("Stop closes a share after a separate restore loses its fleet row", () =>
  Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    const orchestrator = yield* setup;
    yield* store.resolve({ type: "stop", threadId, shareId });
    assert.isNull((yield* orchestrator.getThreadRecords(threadId, [])).thread.guestShare);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect.each(["removed", "repaired", "chat-only"] as const)(
  "a quiet helper preserves the grant, then revokes it when %s",
  (change) => {
    const peer = { controllerId: "a".repeat(64), generation: "one", role: "control" };
    const granted = {
      controller_id: peer.controllerId,
      generation: peer.generation,
      role: peer.role,
      name: "Controller",
      created_ms: 0,
      request_id: "one",
    };
    let controllers = [granted];
    let silent = false;
    let online = true;
    const status = Effect.suspend(() =>
      silent
        ? Effect.fail(new MeshControl.MeshHelperUnavailableError({}))
        : Effect.succeed({
            enabled: true,
            state: online ? "online" : "starting",
            instance_id: "demo",
            name: "Demo",
            auth_url: null,
            error: null,
            peers: [],
            servers: [],
            pairings: [],
            controllers,
          }),
    );
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      yield* setup;
      const id = "21c3c2f3-d01a-484b-a3ea-92cc18a20a42";
      const friendId = "0ee5647a-8085-4eff-b30c-9a0815ab7c97";
      yield* store.manage(
        { type: "share", id, friendId, threadId, secret: "a".repeat(32), replaces: shareId },
        peer,
      );
      const dropped = new Set<string>();
      store.subscribers.add((_, share) => {
        if (share) dropped.add(share);
      });
      silent = true;
      assert.isTrue(Result.isFailure(yield* Effect.result(store.admit(friendId, id))));
      const readers = new Set([friendId, "other"]);
      yield* store.recheck(readers);
      assert.isEmpty(dropped);
      assert.lengthOf(yield* store.list(), 1);
      silent = false;
      online = false;
      yield* store.recheck(readers);
      assert.isTrue(Result.isFailure(yield* Effect.result(store.admit(friendId, id))));
      assert.isEmpty(dropped);
      online = true;
      yield* store.admit(friendId, id);
      controllers =
        change === "removed"
          ? []
          : [
              {
                ...granted,
                ...(change === "repaired" ? { generation: "two" } : { role: "chat" }),
              },
            ];
      yield* store.recheck(readers);
      assert.isTrue(dropped.has(id));
      assert.isEmpty(yield* store.list());
      assert.isNull((yield* store.readFriends)[0]?.invite);
    }).pipe(Effect.provide(friendsFor(status)));
  },
);

it.effect("a disconnect after Open commits leaves the share visible to both sides", () =>
  Effect.gen(function* () {
    const committed = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const after = Deferred.succeed(committed, undefined).pipe(
      Effect.andThen(Deferred.await(resume)),
    );
    yield* Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      yield* setup;
      const request = yield* Effect.forkChild(store.manage(invitation));
      yield* Deferred.await(committed);
      request.interruptUnsafe();
      yield* Deferred.succeed(resume, undefined);
      yield* Fiber.await(request);
      assert.equal((yield* store.owner(false)).shares[0]?.shareId, invitation.id);
      assert.equal((yield* store.list(invitation.friendId))[0]?.shareId, invitation.id);
      yield* store.admit(invitation.friendId, invitation.id);
    }).pipe(Effect.provide(friendsFor(undefined, { after })));
  }),
);

it.effect("Remove wins while a new share is between the two databases", () =>
  Effect.gen(function* () {
    const entered = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const pause = Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(resume)));
    yield* Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const orchestrator = yield* setup;
      const open = yield* Effect.forkChild(Effect.result(store.manage(invitation)));
      yield* Deferred.await(entered);
      yield* store.manage({ type: "remove", friendId: invitation.friendId });
      const replay = yield* Effect.forkChild(Effect.result(store.manage(invitation)), {
        startImmediately: true,
      });
      yield* Deferred.succeed(resume, undefined);
      assert.isTrue(Result.isFailure(yield* Fiber.join(open)));
      assert.isTrue(Result.isFailure(yield* Fiber.join(replay)));
      assert.isEmpty(yield* store.readFriends);
      assert.isNull((yield* orchestrator.getThreadRecords(threadId, [])).thread.guestShare);
    }).pipe(Effect.provide(friendsFor(undefined, { before: pause })));
  }),
);

it.effect("a local share's timed check makes no thread reads or Mesh requests", () => {
  let reads = 0;
  return Effect.gen(function* () {
    const store = yield* FriendStore.FriendStore;
    yield* setup;
    const friendId = "0ee5647a-8085-4eff-b30c-9a0815ab7c97";
    yield* store.manage({
      type: "share",
      id: "21c3c2f3-d01a-484b-a3ea-92cc18a20a42",
      friendId,
      threadId,
      replaces: shareId,
      secret: "a".repeat(32),
    });
    const before = reads;
    yield* store.recheck(new Set([friendId]));
    assert.equal(reads, before);
  }).pipe(
    Effect.provide(
      friendsFor(Effect.die("unexpected helper request"), {}, () => {
        reads++;
      }),
    ),
  );
});

const onlineMesh = (instance_id: string) =>
  Effect.succeed({
    enabled: true,
    state: "online",
    instance_id,
    tailnet: "example.ts.net",
    share_api: 1,
    name: "Demo",
    auth_url: null,
    error: null,
    peers: [],
    servers: [],
    pairings: [],
    controllers: [],
  });

const target = {
  gateway: "b".repeat(64),
  machine: "a".repeat(64),
  tailnet: "example.ts.net",
};
const controller = { controllerId: "c".repeat(64), generation: "one", role: "control" };
const controlledMesh = (key: string, role = controller.role) =>
  onlineMesh(key).pipe(
    Effect.map((current) => ({
      ...current,
      controllers: [
        {
          controller_id: controller.controllerId,
          generation: controller.generation,
          role,
          name: "Controller",
          created_ms: 0,
          request_id: "one",
        },
      ],
    })),
  );
function pausedLookup(key: string) {
  const entered = Deferred.makeUnsafe<void>();
  const resume = Deferred.makeUnsafe<void>();
  const status = Deferred.succeed(entered, undefined).pipe(
    Effect.andThen(Deferred.await(resume)),
    Effect.andThen(controlledMesh(key)),
  );
  return { entered: Deferred.await(entered), resume: Deferred.succeed(resume, undefined), status };
}

it.effect.each(["local", "gateway", "controller", "all", "interrupted", "tailnet"] as const)(
  "Host is cancellable from its first Mesh lookup (%s)",
  (stop) => {
    const lookup = pausedLookup(target.machine);
    const peer = stop === "local" || stop === "tailnet" ? undefined : controller;
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const orchestrator = yield* setup;
      const host = {
        ...target,
        type: "host",
        id: invitation.id,
        threadId,
        friendId: invitation.friendId,
        replaces: shareId,
      } as const;
      const request = store.manage(host, peer);
      const open = yield* Effect.forkChild(Effect.result(request));
      yield* lookup.entered;
      if (stop === "interrupted" || stop === "tailnet") {
        yield* Fiber.interrupt(open);
        yield* lookup.resume;
        yield* request;
        assert.isTrue(store.has(host.id, target.gateway));
        return;
      }
      const key =
        stop === "controller"
          ? controller.controllerId
          : stop === "all"
            ? undefined
            : target.gateway;
      yield* store.stopAll(key).pipe(Effect.ensuring(lookup.resume));
      assert.isTrue(Result.isFailure(yield* Fiber.join(open)));
      assert.deepInclude(yield* Effect.flip(request), { reason: "changed" });
      assert.equal(
        (yield* orchestrator.getThreadRecords(threadId, [])).thread.guestShare?.id,
        shareId,
      );
    }).pipe(Effect.provide(friendsFor(lookup.status)));
  },
);

it.effect.each(["machine", "controller", "all", "unrelated"] as const)(
  "a pending Reserve only survives removal of an unrelated machine (%s)",
  (stop) => {
    const lookup = pausedLookup(target.gateway);
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const remote = yield* makeRemote(null).pipe(
        Effect.updateService(MeshControl.MeshControl, (control) => ({
          ...control,
          status: lookup.status,
        })),
      );
      const request = remote.manage(
        {
          ...target,
          type: "reserve",
          id: invitation.id,
          friendId: invitation.friendId,
          inviteHash: "e".repeat(64),
          label: "Source",
          title: "Thread",
          threadId,
          issued: yield* Clock.currentTimeMillis,
        },
        controller,
      );
      const reserve = yield* Effect.forkChild(Effect.result(request));
      yield* lookup.entered;
      const key = {
        machine: target.machine,
        controller: controller.controllerId,
        all: undefined,
        unrelated: "d".repeat(64),
      }[stop];
      yield* remote.stopAll(key).pipe(Effect.ensuring(lookup.resume));
      const result = yield* Fiber.join(reserve);
      if (stop === "unrelated") {
        assert.isTrue(Result.isSuccess(result));
        yield* request;
        assert.lengthOf((yield* remote.owner()).remote, 1);
        return;
      }
      assert.isTrue(Result.isFailure(result));
      assert.deepInclude(yield* Effect.flip(request), { reason: "changed" });
      assert.isEmpty(yield* store.readFriends);
      assert.isEmpty((yield* remote.owner()).remote);
    }).pipe(Effect.provide(friendsFor(lookup.status)));
  },
);

it.effect.each(["gateway", "all", "end", "local"] as const)(
  "recovery cannot restore a cancelled Open committed before acknowledgement (%s)",
  (stop) => {
    const machine = "a".repeat(64),
      gateway = "b".repeat(64);
    const committed = Deferred.makeUnsafe<void>(),
      resume = Deferred.makeUnsafe<void>();
    const after = Deferred.succeed(committed, undefined).pipe(
      Effect.andThen(Deferred.await(resume)),
    );
    const status = onlineMesh(machine);
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const orchestrator = yield* setup;
      const host = {
        type: "host",
        id: invitation.id,
        threadId,
        friendId: invitation.friendId,
        replaces: shareId,
        name: "Kim",
        machine,
        gateway,
        tailnet: "example.ts.net",
      } as const;
      const action = stop === "local" ? invitation : host;
      const open = yield* Effect.forkChild(Effect.result(store.manage(action)));
      yield* Deferred.await(committed);
      yield* Effect.gen(function* () {
        if (stop === "end") yield* store.stop(host.id, gateway);
        else yield* store.stopAll(stop === "gateway" ? gateway : undefined);
        assert.equal(
          (yield* orchestrator.getThreadRecords(threadId, [])).thread.guestShare?.id,
          action.id,
        );
        // Start a second store on the same databases before the old Open can compensate.
        yield* Effect.gen(function* () {
          const recovered = yield* FriendStore.FriendStore;
          assert.equal(recovered.count(), 0);
          assert.isNull((yield* orchestrator.getThreadRecords(threadId, [])).thread.guestShare);
          assert.deepInclude(yield* Effect.flip(recovered.manage(action)), { reason: "changed" });
        }).pipe(Effect.provide(Layer.fresh(FriendStore.layer)));
      }).pipe(Effect.ensuring(Deferred.succeed(resume, undefined)));
      assert.isTrue(Result.isFailure(yield* Fiber.join(open)));
    }).pipe(Effect.provide(friendsFor(status, { after })));
  },
);

it.effect.each(["unrelated", "gateway", "all", "end"] as const)(
  "a pending switch only stops for a matching cancellation (%s)",
  (stop) => {
    const gateway = "b".repeat(64),
      machine = "a".repeat(64);
    const entered = Deferred.makeUnsafe<void>(),
      resume = Deferred.makeUnsafe<void>();
    const before = Deferred.succeed(entered, undefined).pipe(
      Effect.andThen(Deferred.await(resume)),
    );
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const orchestrator = yield* setup;
      const host = {
        type: "host",
        id: invitation.id,
        threadId,
        friendId: invitation.friendId,
        replaces: shareId,
        name: "Kim",
        machine,
        gateway,
        tailnet: "example.ts.net",
      } as const;
      const open = yield* Effect.forkChild(Effect.result(store.manage(host)));
      yield* Deferred.await(entered);
      if (stop === "end") yield* store.stop(host.id, gateway);
      else
        yield* store.stopAll(
          stop === "all" ? undefined : stop === "gateway" ? gateway : "c".repeat(64),
        );
      yield* Deferred.succeed(resume, undefined);
      const kept = stop === "unrelated";
      assert.equal(Result.isSuccess(yield* Fiber.join(open)), kept);
      assert.equal(store.has(host.id, gateway), kept);
      const projection = yield* orchestrator.getThreadRecords(threadId, []);
      assert.equal(projection.thread.guestShare?.id, kept ? host.id : undefined);
    }).pipe(Effect.provide(friendsFor(onlineMesh(machine), { before })));
  },
);

it.effect(
  "only the designated gateway sees a hosted share and a delayed Open cannot undo Stop",
  () => {
    const machine = "a".repeat(64),
      gateway = "b".repeat(64),
      other = "c".repeat(64);
    const tailnet = "example.ts.net";
    const entered = Deferred.makeUnsafe<void>();
    const release = Deferred.makeUnsafe<void>();
    let pause = false;
    const status = Effect.suspend(() => {
      const status = onlineMesh(machine);
      if (!pause) return status;
      pause = false;
      return Deferred.succeed(entered, undefined).pipe(
        Effect.andThen(Deferred.await(release)),
        Effect.andThen(status),
      );
    });
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      yield* setup;
      const host = {
        type: "host",
        id: invitation.id,
        friendId: invitation.friendId,
        threadId,
        replaces: shareId,
        name: "Sam",
        machine,
        gateway,
        tailnet,
      } as const;
      assert.deepInclude(yield* Effect.flip(store.manage({ ...host, tailnet: "another.ts.net" })), {
        reason: "changed",
      });
      yield* store.manage(host);
      pause = true;
      const listing = yield* Effect.forkChild(store.list(undefined, undefined, gateway));
      yield* Deferred.await(entered);
      yield* store.manage(host);
      yield* Deferred.succeed(release, undefined);
      assert.lengthOf(yield* Fiber.join(listing), 1);
      assert.isEmpty(yield* store.list(host.friendId));
      assert.isEmpty(yield* store.list(undefined, undefined, other));
      assert.isTrue(yield* Effect.isFailure(store.admit(host.friendId, host.id)));
      assert.isTrue(yield* Effect.isFailure(store.admit(other, host.id, other)));
      assert.equal((yield* store.admit(gateway, host.id, gateway)).guestShare?.guestName, "Sam");
      assert.lengthOf(yield* store.list(undefined, undefined, gateway), 1);
      yield* store.stop(host.id, other);
      assert.isTrue(store.has(host.id, gateway));
      yield* store.stopAll(gateway);
      assert.isTrue(yield* Effect.isFailure(store.manage(host)));
      assert.isEmpty(yield* store.list(undefined, undefined, gateway));
    }).pipe(Effect.provide(friendsFor(status)));
  },
);

it.effect.each(["expired", "stopped", "failed", "ready"] as const)(
  "only a successful Check releases a new friend's invite (%s)",
  (phase) => {
    const status = onlineMesh(target.gateway);
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const { sql } = yield* FleetDatabase.FleetDatabase;
      const remote = yield* makeRemote(null).pipe(
        Effect.updateService(MeshControl.MeshControl, (control) => ({ ...control, status })),
      );
      const { id, friendId } = invitation;
      const initial = "e".repeat(32);
      const inviteHash = "dfb417454d7432715ecfaa33d89abdaba4457c3b2cbd85a4a20620d0cd806da6";
      const renew = store.manage({ type: "renew", friendId, secret: invitation.secret });
      yield* store.setSharing(
        { type: "enable", publicName: "demo", name: "Alex" },
        undefined,
        () => Effect.void,
      );
      yield* remote.manage({
        ...target,
        type: "reserve",
        id,
        friendId,
        inviteHash,
        label: "Source",
        title: "Thread",
        threadId,
        issued: yield* Clock.currentTimeMillis,
      });
      assert.deepInclude(yield* Effect.flip(renew), { reason: "changed" });
      if (phase === "expired" || phase === "stopped") {
        yield* store.setSharing({ type: "disable" }, undefined, () => Effect.void);
        assert.isFalse((yield* store.pendingCleanup)?.forget);
      }
      if (phase === "expired") {
        const p1 = (yield* store.pendingCleanup)!;
        assert.isTrue(yield* store.confirmCleanup(false, p1.revision));
        assert.isUndefined(yield* store.pendingCleanup);
        yield* sql`DELETE FROM friend_remote WHERE id=${id}`;
        assert.isEmpty(yield* store.readFriends);
        assert.isTrue((yield* store.pendingCleanup)?.forget);
        return;
      }
      yield* remote.manage({ ...target, type: "confirm", id });
      if (phase === "stopped") {
        yield* remote.manage({ type: "cancel", id, gateway: target.gateway });
        assert.isEmpty(yield* store.readFriends);
        const p2 = (yield* store.pendingCleanup)!;
        assert.isFalse(yield* store.confirmCleanup(false, p2.revision));
        assert.isTrue((yield* store.pendingCleanup)?.forget);
        assert.isTrue(yield* store.confirmCleanup(true, p2.revision));
        assert.isUndefined(yield* store.pendingCleanup);
        return;
      }
      assert.deepInclude(yield* Effect.flip(renew), { reason: "changed" });
      assert.isTrue(
        yield* Effect.isFailure(
          store.join({ name: "Kim", secret: initial, credential: "c".repeat(64) }),
        ),
      );
      yield* sql`UPDATE friend_remote SET phase=${phase} WHERE id=${id}`;
      if (phase === "failed") {
        assert.deepInclude(yield* Effect.flip(renew), { reason: "changed" });
        yield* remote.manage({ type: "cancel", id, gateway: target.gateway, inviteHash });
        assert.isEmpty(yield* store.readFriends);
      } else {
        yield* renew;
        yield* store.join({ name: "Kim", secret: invitation.secret, credential: "c".repeat(64) });
        assert.equal((yield* store.readFriends)[0]?.name, "Kim");
      }
    }).pipe(Effect.provide(friendsFor(status)));
  },
);

it.effect("Off suspends Check across restarts while End still runs", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const { id, friendId } = invitation;
    yield* sql`INSERT INTO friends(id,expires,joined) VALUES(${friendId},0,1)`;
    yield* sql`INSERT INTO friend_remote(id,machine,label,thread,friend,title,created,gateway,tailnet,phase)
      VALUES(${id},${target.machine},'Source',${threadId},${friendId},'Thread',0,${target.gateway},${target.tailnet},'checking')`;
    let enabled = true;
    let checks = 0;
    const started = yield* Deferred.make<void>();
    const stopped = yield* Deferred.make<void>();
    const resumed = yield* Deferred.make<void>();
    const end = yield* Deferred.make<void>();
    const gateway = makeRemote({ helperChanges: Stream.never, enabled: () => enabled }).pipe(
      Effect.updateService(MeshControl.MeshControl, (control) => ({
        ...control,
        status: Effect.gen(function* () {
          checks++;
          yield* Deferred.succeed(checks === 1 ? started : resumed, undefined);
          return yield* Effect.never;
        }).pipe(Effect.onInterrupt(() => Deferred.succeed(stopped, undefined))),
        shareDial: () => Deferred.succeed(end, undefined).pipe(Effect.andThen(Effect.never)),
      })),
    );
    yield* Effect.scoped(
      Effect.gen(function* () {
        const remote = yield* gateway;
        yield* Deferred.await(started);
        enabled = false;
        yield* remote.sharingChanged;
        yield* Deferred.await(stopped);
        yield* TestClock.adjust("1 minute");
        assert.equal(checks, 1);
      }),
    );
    const now = yield* Clock.currentTimeMillis;
    yield* sql`INSERT INTO friend_remote(id,machine,label,thread,title,created,gateway,tailnet,ended)
      VALUES('ended',${target.machine},'Source','other','Other',${now},${target.gateway},${target.tailnet},${now})`;
    const restarted = yield* gateway;
    yield* Deferred.await(end);
    yield* TestClock.adjust("1 minute");
    assert.equal(checks, 1);
    assert.equal((yield* restarted.owner()).remote[0]?.status, "checking");
    enabled = true;
    yield* restarted.sharingChanged;
    yield* Deferred.await(resumed);
    assert.equal(checks, 2);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("an offline gateway can block one source and retry End without affecting the other", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const { friendId } = invitation;
    const other = "e".repeat(64);
    yield* sql`INSERT INTO friends(id,expires,joined) VALUES(${friendId},0,1)`;
    const now = yield* Clock.currentTimeMillis;
    for (const [machine, label, id] of [
      [target.machine, "Studio", invitation.id],
      [other, "Office", "61c3c2f3-d01a-484b-a3ea-92cc18a20a42"],
    ] as const) {
      yield* sql`INSERT INTO friend_remote(id,machine,label,thread,friend,title,created,gateway,tailnet,phase,reported)
        VALUES(${id},${machine},${label},${threadId},${friendId},'Thread',${now},${target.gateway},${target.tailnet},'ready',1)`;
    }
    const first = yield* Deferred.make<string>();
    const retry = yield* Deferred.make<string>();
    let online = false;
    const remote = yield* makeRemote({ helperChanges: Stream.never, enabled: () => true }).pipe(
      Effect.updateService(MeshControl.MeshControl, (control) => ({
        ...control,
        status: Effect.fail(new MeshControl.MeshHelperUnavailableError({})),
        shareDial: (key) =>
          online
            ? Deferred.succeed(retry, key).pipe(Effect.andThen(Effect.never))
            : Deferred.succeed(first, key).pipe(
                Effect.andThen(Effect.fail(new MeshControl.MeshHelperUnavailableError({}))),
              ),
      })),
    );
    const block = {
      type: "allowMachine",
      friendId,
      machine: target.machine,
      label: "Studio",
    } as const;
    yield* remote.manage({ ...block, allowed: false });
    assert.equal(yield* Deferred.await(first), target.machine);
    const offline = yield* remote.owner();
    assert.deepEqual(offline.disabled, [{ friendId, machine: target.machine, label: "Studio" }]);
    assert.deepEqual(
      offline.remote.map((r) => [r.machine, r.gateway]),
      [[other, target.gateway]],
    );
    online = true;
    yield* TestClock.adjust("1 second");
    assert.equal(yield* Deferred.await(retry), target.machine);
    yield* remote.manage({ ...block, allowed: true });
    const restored = yield* remote.owner(target.gateway);
    assert.isEmpty(restored.disabled);
    assert.deepEqual(
      restored.remote.map((r) => r.machine),
      [other],
    );
    assert.isUndefined(restored.remote[0]?.gateway);
  }).pipe(Effect.provide(friendsFor())),
);

it.effect("gateway settings recheck all ready shares once even without a connected friend", () => {
  let reads = 0;
  let role = "control";
  const status = Effect.suspend(() => {
    reads++;
    return role
      ? controlledMesh(target.gateway, role)
      : Effect.fail(new MeshControl.MeshHelperUnavailableError({}));
  });
  return Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const remote = yield* makeRemote(null).pipe(
      Effect.updateService(MeshControl.MeshControl, (control) => ({ ...control, status })),
    );
    const { friendId } = invitation;
    yield* sql`INSERT INTO friends(id,expires,joined) VALUES(${friendId},0,1)`;
    for (const id of [invitation.id, "61c3c2f3-d01a-484b-a3ea-92cc18a20a42"]) {
      yield* remote.manage(
        {
          type: "reserve",
          ...target,
          id,
          friendId,
          label: "Source",
          title: "Thread",
          threadId,
          issued: yield* Clock.currentTimeMillis,
        },
        controller,
      );
      yield* sql`UPDATE friend_remote SET phase='ready' WHERE id=${id}`;
    }
    for (role of ["control", "", "chat"]) {
      reads = 0;
      const rows = (yield* remote.owner()).remote;
      assert.lengthOf(rows, role === "chat" ? 0 : 2);
      assert.isTrue(rows.every((row) => row.waitingStale));
      assert.deepEqual(yield* remote.totals, {
        hosted: rows.length,
        waiting: { count: 0, uncertain: rows.length > 0 },
      });
      assert.equal(reads, 1);
    }
    assert.equal((yield* remote.totals).hosted, 0);
    reads = 0;
    assert.isEmpty((yield* remote.owner()).remote);
    assert.equal(reads, 0);
  }).pipe(Effect.provide(friendsFor(status)));
});

it.effect("a confirmed friend switch retires the old gateway grant without a live list", () => {
  let silent = false;
  const status = Effect.suspend(() =>
    silent
      ? Effect.fail(new MeshControl.MeshHelperUnavailableError({}))
      : onlineMesh(target.gateway),
  );
  return Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const remote = yield* makeRemote(null).pipe(
      Effect.updateService(MeshControl.MeshControl, (control) => ({ ...control, status })),
    );
    const before = GuestShareId.make("51c3c2f3-d01a-484b-a3ea-92cc18a20a42");
    const oldFriend = "2ee5647a-8085-4eff-b30c-9a0815ab7c97";
    const { id, friendId } = invitation;
    yield* sql`INSERT INTO friends(id,expires,joined) VALUES(${oldFriend},0,1),(${friendId},0,1)`;
    const reserve = {
      type: "reserve",
      ...target,
      label: "Source",
      title: "Thread",
      threadId,
      issued: yield* Clock.currentTimeMillis,
    } as const;
    yield* remote.manage({ ...reserve, id: before, friendId: oldFriend });
    yield* sql`UPDATE friend_remote SET phase='ready',reported=1,controller='owner',generation='first' WHERE id=${before}`;
    const expired = { ...reserve, id: "61c3c2f3-d01a-484b-a3ea-92cc18a20a42", friendId };
    yield* remote.manage(expired);
    yield* sql`UPDATE friend_attempts SET created=created-${31 * 86400000} WHERE id=${expired.id}`;
    assert.deepInclude(yield* Effect.flip(remote.manage(expired)), { reason: "changed" });
    yield* sql`UPDATE friend_attempts SET created=${reserve.issued} WHERE id=${expired.id}`;
    yield* sql`DELETE FROM friend_remote WHERE id=${expired.id}`;
    assert.deepInclude(yield* Effect.flip(remote.manage(expired)), { reason: "changed" });
    assert.equal((yield* remote.totals).hosted, 1);
    yield* remote.manage({ ...reserve, id, friendId });
    yield* sql`UPDATE friend_remote SET created=created-600000 WHERE id=${id}`;
    yield* remote.manage({ ...reserve, id, friendId });
    const [renewed] = yield* sql<{
      created: number;
    }>`SELECT created FROM friend_remote WHERE id=${id}`;
    assert.isAtLeast(renewed!.created, reserve.issued);
    silent = true;
    yield* remote.recheck(new Set([oldFriend]));
    assert.lengthOf((yield* remote.owner()).remote, 2);
    silent = false;
    const confirm = { type: "confirm", ...target, id, replaces: before } as const;
    yield* remote.manage(confirm);
    yield* remote.manage(confirm);
    const rows = (yield* remote.owner()).remote;
    assert.equal((yield* remote.totals).hosted, 1);
    assert.deepEqual(
      rows.map((r) => [r.friendId, r.status]),
      [[friendId, "checking"]],
    );
    assert.isEmpty(yield* remote.listing(oldFriend));
    assert.lengthOf(
      yield* sql`SELECT id FROM friend_remote WHERE id=${before} AND friend IS NULL AND ended IS NOT NULL`,
      1,
    );
  }).pipe(Effect.provide(friendsFor(status)));
});

const rawLoopbackRequest = (input: {
  readonly port: number;
  readonly method: "GET" | "POST";
  readonly path: string;
  readonly headers: NodeHttp.OutgoingHttpHeaders;
  readonly body?: string;
}) =>
  Effect.tryPromise({
    try: () =>
      new Promise<{
        readonly statusCode: number | undefined;
        readonly headers: NodeHttp.IncomingHttpHeaders;
        readonly body: string;
      }>((resolve, reject) => {
        const req = NodeHttp.request(
          {
            hostname: "127.0.0.1",
            port: input.port,
            method: input.method,
            path: input.path,
            agent: false,
            headers: input.headers,
          },
          (res) => {
            const chunks: Buffer[] = [];
            res.on("data", (chunk: Buffer) => chunks.push(chunk));
            res.once("end", () =>
              resolve({
                statusCode: res.statusCode,
                headers: res.headers,
                body: Buffer.concat(chunks).toString("utf8"),
              }),
            );
            res.once("error", reject);
          },
        );
        req.once("error", reject);
        req.end(input.body);
      }),
    catch: () => FriendStore.failure("offline"),
  });

it.effect(
  "bindLoopback enforces Cloudflare admission, per-IP-first global join caps, probe echo, >20s quiet NDJSON streams, revocation disconnect, and clean port rebind",
  () =>
    Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const remote = yield* makeRemote(null);
      yield* setup;
      yield* store.setSharing(
        { type: "enable", publicName: "demo", name: "Alex" },
        undefined,
        () => Effect.void,
      );
      yield* store.manage(invitation);
      const token = "a".repeat(64);
      yield* store.join({ name: "Sam", credential: token, secret: invitation.secret });

      // Non-loopback host is unconditionally rejected.
      const nonLoopback = yield* Effect.flip(
        Effect.scoped(
          bindLoopback({
            enabled: () => true,
            remote,
            port: 0,
            host: "0.0.0.0",
            expectedHostname: "friends.example.com",
          }),
        ),
      );
      assert.equal(nonLoopback.reason, "invalid");

      let activeNonce: string | null = "probe-nonce-42";
      let reusedPort = 0;

      yield* Effect.scoped(
        Effect.gen(function* () {
          const listener = yield* bindLoopback({
            enabled: () => true,
            remote,
            port: 0,
            expectedHostname: "friends.example.com",
            getProbeNonce: () => activeNonce,
            globalJoinLimit: 6,
            acceptRatePerSecond: 1000,
            acceptBurst: 100,
          });
          reusedPort = listener.port;
          assert.isAbove(reusedPort, 0);

          // Wrong Host, missing cf-ray, and multi-value cf-connecting-ip are rejected cleanly.
          const wrongHost = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "GET",
            path: "/join",
            headers: {
              host: "other.example.com",
              "cf-ray": "ray-1",
              "cf-connecting-ip": "203.0.113.5",
            },
          });
          assert.equal(wrongHost.statusCode, 404);
          assert.equal(listener.activeIpCount("203.0.113.5"), 0);

          const missingRay = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "GET",
            path: "/join",
            headers: {
              host: "friends.example.com",
              "cf-connecting-ip": "203.0.113.5",
            },
          });
          assert.equal(missingRay.statusCode, 404);

          const multiIp = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "GET",
            path: "/join",
            headers: {
              host: "friends.example.com",
              "cf-ray": "ray-2",
              "cf-connecting-ip": "203.0.113.5, 198.51.100.1",
            },
          });
          assert.equal(multiIp.statusCode, 404);

          // Valid GET /join?probe echoes x-noli-friends-probe ONLY on exact match and sets no-transform.
          const matchedProbe = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "GET",
            path: "/join?probe=probe-nonce-42",
            headers: {
              host: "friends.example.com",
              "cf-ray": "ray-3",
              "cf-connecting-ip": "203.0.113.5",
            },
          });
          assert.equal(matchedProbe.statusCode, 200);
          assert.equal(matchedProbe.headers["x-noli-friends-probe"], "probe-nonce-42");
          assert.equal(matchedProbe.headers["cache-control"], "no-store, no-transform");

          activeNonce = null;
          const unmatchedProbe = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "GET",
            path: "/join?probe=probe-nonce-42",
            headers: {
              host: "friends.example.com",
              "cf-ray": "ray-4",
              "cf-connecting-ip": "203.0.113.5",
            },
          });
          assert.equal(unmatchedProbe.statusCode, 200);
          assert.isUndefined(unmatchedProbe.headers["x-noli-friends-probe"]);

          // Per-IP POST /join runs before the global limit (6): 8 attempts from IP A consume only 5 global slots,
          // so IP B still passes global limit on its first POST /join.
          for (let i = 0; i < 8; i++) {
            const res = yield* rawLoopbackRequest({
              port: reusedPort,
              method: "POST",
              path: "/join",
              headers: {
                host: "friends.example.com",
                "cf-ray": `ray-join-a-${i}`,
                "cf-connecting-ip": "203.0.113.10",
                "content-type": "application/json",
              },
              body: "{}",
            });
            assert.equal(res.statusCode, i < 5 ? 400 : 429);
          }
          const ipBFirst = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "POST",
            path: "/join",
            headers: {
              host: "friends.example.com",
              "cf-ray": "ray-join-b-0",
              "cf-connecting-ip": "203.0.113.11",
              "content-type": "application/json",
            },
            body: "{}",
          });
          assert.equal(ipBFirst.statusCode, 400);
          const ipBSecond = yield* rawLoopbackRequest({
            port: reusedPort,
            method: "POST",
            path: "/join",
            headers: {
              host: "friends.example.com",
              "cf-ray": "ray-join-b-1",
              "cf-connecting-ip": "203.0.113.11",
              "content-type": "application/json",
            },
            body: "{}",
          });
          assert.equal(ipBSecond.statusCode, 429);

          // Open a live /list NDJSON stream, advance TestClock past 10s deadline AND 20s keepalive,
          // verify stream stays alive and emits keepalive, then verify friend removal immediately drops it.
          const streamOpened = yield* Deferred.make<{
            readonly res: NodeHttp.IncomingMessage;
            readonly req: NodeHttp.ClientRequest;
          }>();
          const streamClosed = yield* Deferred.make<void>();
          let receivedData = "";
          const streamReq = NodeHttp.request(
            {
              hostname: "127.0.0.1",
              port: reusedPort,
              method: "GET",
              path: "/list",
              agent: false,
              headers: {
                host: "friends.example.com",
                "cf-ray": "ray-list-1",
                "cf-connecting-ip": "203.0.113.20",
                authorization: `Bearer ${token}`,
                "noli-friend-mesh": "1",
              },
            },
            (res) => {
              res.setEncoding("utf8");
              res.on("data", (chunk: string) => {
                receivedData += chunk;
              });
              res.once("close", () => {
                Deferred.doneUnsafe(streamClosed, Effect.void);
              });
              Deferred.doneUnsafe(streamOpened, Effect.succeed({ res, req: streamReq }));
            },
          );
          streamReq.end();

          const opened = yield* Deferred.await(streamOpened);
          assert.equal(opened.res.statusCode, 200);
          assert.equal(opened.res.headers["cache-control"], "no-store, no-transform");
          assert.equal(listener.count(), 1);
          assert.equal(listener.activeIpCount("203.0.113.20"), 1);

          // Advance TestClock > 20s: 10s pre-request deadline was cancelled and keepalive runs without cutting the stream.
          yield* TestClock.adjust("22 seconds");
          assert.isFalse(yield* Deferred.isDone(streamClosed));
          assert.equal(listener.count(), 1);
          assert.include(receivedData, "\n");

          // Removing the friend immediately drops the live loopback reader via store.subscribers.
          yield* store.manage({ type: "remove", friendId: invitation.friendId });
          yield* Deferred.await(streamClosed);
          assert.equal(listener.count(), 0);
        }),
      );

      // Immediate rebind on the exact same port succeeds (awaited netServer.close prevents EADDRINUSE).
      yield* Effect.scoped(
        bindLoopback({
          enabled: () => true,
          remote,
          port: reusedPort,
          expectedHostname: "friends.example.com",
        }),
      );
    }).pipe(
      Effect.provide(
        (() => {
          const base = friendsFor();
          const projectMetadata = ProjectEnrichmentService.layer.pipe(
            Layer.provide(RepositoryIdentityResolver.layer),
            Layer.provide(
              ProjectFaviconResolver.layer.pipe(Layer.provide(NoliProjectFileLoader.layer)),
            ),
            Layer.provideMerge(WorkspacePaths.layer),
          );
          return Layer.mergeAll(
            CommandOutputHub.layer,
            OrchestrationEventStore.layer,
            layerProjectService.pipe(
              Layer.provide(projectMetadata),
              Layer.provide(ServerSettings.layerTest()),
            ),
          ).pipe(
            Layer.provideMerge(base),
            Layer.provideMerge(
              ServerConfig.layerTest(process.cwd(), { prefix: "noli-friends-loopback-" }),
            ),
            Layer.provideMerge(NodeServices.layer),
            Layer.provideMerge(NodeCrypto.layer),
          );
        })(),
      ),
    ),
);

it.effect(
  "FriendStore migration 028 preserves Funnel cleanup across Funnel -> cloudflared -> disable, guards remote provider edits, validates atomically, and ignores stale noteAddress",
  () => {
    const peer = { controllerId: "a".repeat(64), generation: "one", role: "control" };
    const status = Effect.succeed({
      enabled: true,
      state: "online" as const,
      instance_id: "demo",
      name: "Demo",
      auth_url: null,
      error: null,
      peers: [],
      servers: [],
      pairings: [],
      controllers: [
        {
          controller_id: peer.controllerId,
          generation: peer.generation,
          role: peer.role,
          name: "Remote Mac",
          created_ms: 0,
          request_id: "req-1",
        },
      ],
    });
    return Effect.gen(function* () {
      const store = yield* FriendStore.FriendStore;
      const { sql } = yield* FleetDatabase.FleetDatabase;

      // 1. Remote full-control peer can enable default Funnel initially, and identical resubmit returns saved === undefined.
      let lastSaved: FriendStore.Preferences | undefined;
      yield* store.setSharing({ type: "enable", name: "Alex", publicName: "demo" }, peer, (saved) =>
        Effect.sync(() => {
          lastSaved = saved;
        }),
      );
      assert.equal(lastSaved?.provider, "tailscale_funnel");

      // Identical Try-again resubmit matches 0 rows so saved === undefined (never falsely treated as renameOnly).
      yield* store.setSharing(
        { type: "enable", name: "Alex", publicName: "demo" },
        undefined,
        (saved) =>
          Effect.sync(() => {
            lastSaved = saved;
          }),
      );
      assert.isUndefined(lastSaved);

      // 2. Remote peer is denied switching to cloudflared or changing customHostname/loopbackPort.
      const remoteSwitch = yield* Effect.flip(
        store.setSharing(
          {
            type: "enable",
            name: "Alex",
            provider: "cloudflared",
            customHostname: "friends.example.com",
            loopbackPort: 7444,
          },
          peer,
          () => Effect.void,
        ),
      );
      assert.deepInclude(remoteSwitch, { reason: "denied" });

      // 3. Failed validate (missing token) rolls back cleanly and NEVER invokes publish.
      let publishedOnFailure = false;
      const missingToken = yield* Effect.flip(
        store.setSharing(
          {
            type: "enable",
            name: "Alex",
            provider: "cloudflared",
            customHostname: "friends.example.com",
            loopbackPort: 7444,
          },
          undefined,
          () =>
            Effect.sync(() => {
              publishedOnFailure = true;
            }),
          { validate: () => FriendStore.failure("invalid") },
        ),
      );
      assert.deepInclude(missingToken, { reason: "invalid" });
      assert.isFalse(publishedOnFailure);
      assert.equal((yield* store.settings)?.provider, "tailscale_funnel");

      // 4. Switch Funnel (enabled) -> cloudflared -> disable: Funnel cleanup_pending & revision stay intact!
      yield* store.noteAddress("demo.example.ts.net", {
        provider: "tailscale_funnel",
        publicName: "demo",
      });
      yield* store.setSharing(
        {
          type: "enable",
          name: "Alex",
          provider: "cloudflared",
          customHostname: "friends.example.com",
          loopbackPort: 7555,
        },
        undefined,
        () => Effect.void,
      );
      const afterSwitch = yield* store.settings;
      assert.equal(afterSwitch?.provider, "cloudflared");
      assert.equal(afterSwitch?.cleanup_pending, 1);
      assert.isNull(afterSwitch?.issued_address);
      assert.isNull(afterSwitch?.prior_address);
      const pendingOnSwitch = (yield* store.pendingCleanup)!;
      assert.isTrue(pendingOnSwitch.forget);

      // Late Funnel noteAddress after switching to cloudflared returns undefined and does not pollute DB!
      const staleFunnel = yield* store.noteAddress("demo.example.ts.net", {
        provider: "tailscale_funnel",
        publicName: "demo",
      });
      assert.isUndefined(staleFunnel);
      assert.isNull((yield* store.settings)?.issued_address);

      // Valid cloudflared noteAddress succeeds; stale hostname noteAddress is ignored.
      const cfAddr = yield* store.noteAddress("friends.example.com", {
        provider: "cloudflared",
        customHostname: "friends.example.com",
      });
      assert.equal(cfAddr?.issued_address, "friends.example.com");
      assert.isUndefined(
        yield* store.noteAddress("other.example.com", {
          provider: "cloudflared",
          customHostname: "other.example.com",
        }),
      );

      // Disabling cloudflared does NOT overwrite or lose the pending Funnel cleanup revision!
      yield* store.setSharing({ type: "disable" }, undefined, () => Effect.void);
      const pendingAfterDisable = (yield* store.pendingCleanup)!;
      assert.equal(pendingAfterDisable.revision, pendingOnSwitch.revision);
      assert.isFalse(yield* store.confirmCleanup(true, pendingOnSwitch.revision + 99));
      assert.isTrue(yield* store.confirmCleanup(true, pendingOnSwitch.revision));
      assert.isUndefined(yield* store.pendingCleanup);

      // 5. friend_last_removed trigger does NOT mark cleanup_pending=1 when provider is cloudflared.
      yield* sql`INSERT INTO friends(id,expires,joined) VALUES('0ee5647a-8085-4eff-b30c-9a0815ab7c97',0,1)`;
      yield* sql`DELETE FROM friends WHERE id='0ee5647a-8085-4eff-b30c-9a0815ab7c97'`;
      assert.isUndefined(yield* store.pendingCleanup);
      assert.equal((yield* store.settings)?.cleanup_pending, 0);

      // 6. disableIfProvider atomically disables a concurrent cloudflared enable serialized under switches.
      const enableEntered = Deferred.makeUnsafe<void>();
      const releaseEnable = Deferred.makeUnsafe<void>();
      const enableFiber = yield* store
        .setSharing(
          {
            type: "enable",
            name: "Alex",
            provider: "cloudflared",
            customHostname: "friends.example.com",
            loopbackPort: 7555,
          },
          undefined,
          () =>
            Deferred.succeed(enableEntered, undefined).pipe(
              Effect.andThen(Deferred.await(releaseEnable)),
            ),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.await(enableEntered);
      let disabledSaved: FriendStore.Preferences | undefined;
      const disableFiber = yield* store
        .disableIfProvider("cloudflared", (saved) =>
          Effect.sync(() => {
            disabledSaved = saved;
          }),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.succeed(releaseEnable, undefined);
      yield* Fiber.join(enableFiber);
      yield* Fiber.join(disableFiber);
      assert.equal(disabledSaved?.enabled, 0);
      assert.equal((yield* store.settings)?.enabled, 0);
    }).pipe(Effect.provide(friendsFor(status)));
  },
);

it.effect(
  "watchUndesiredFunnel skips SQLite reads on settled unchanged frames yet stops repeated collapsed on frames",
  () =>
    Effect.gen(function* () {
      let stopCalls = 0;
      let pendingReads = 0;
      const helperUpdates = yield* Queue.unbounded<{
        readonly helper: MeshControl.HelperStatus | null;
        readonly friendsSeq: number;
      }>();
      const firstStopDone = Deferred.makeUnsafe<void>();
      const secondStopDone = Deferred.makeUnsafe<void>();
      const settledChecked = Deferred.makeUnsafe<void>();
      const baseHelper: MeshControl.HelperStatus = {
        enabled: true,
        state: "online",
        auth_url: null,
        error: null,
        instance_id: "a".repeat(64),
        name: "Machine",
        peers: [],
        servers: [],
        controllers: [],
        pairings: [],
        ipc_version: 9,
        tailscale: {
          enabled: true,
          state: "online",
          control_url: "",
          auth_url: null,
          error: null,
        },
        lan: { enabled: false, state: "disabled", error: null },
      };
      const offHelper: MeshControl.HelperStatus = {
        ...baseHelper,
        friends: { state: "off" },
      };
      const onHelper: MeshControl.HelperStatus = {
        ...baseHelper,
        friends: { state: "on", address: "demo.example.ts.net" },
      };
      const coordinator = yield* makeFunnelIpcCoordinator({
        status: Effect.succeed(offHelper),
        statusWait: () => Effect.succeed({ seq: 0, status: null }),
        request: () => Effect.succeed(offHelper),
        statusAfter: (req) =>
          Effect.sync(() => {
            if (req.op === "friends_off") {
              stopCalls += 1;
              if (stopCalls === 1) Deferred.doneUnsafe(firstStopDone, Exit.void);
              if (stopCalls === 2) Deferred.doneUnsafe(secondStopDone, Exit.void);
            }
            return offHelper;
          }),
      });
      const fiber = yield* watchUndesiredFunnel({
        coordinator,
        removals: Stream.never,
        friendsHelperChanges: Stream.fromQueue(helperUpdates),
        isFunnelUndesired: () => true,
        pendingCleanup: Effect.sync(() => {
          pendingReads += 1;
          return undefined;
        }),
        confirmCleanup: () => Effect.succeed(true),
        fallbackForgetName: Effect.succeed(true),
        onCleanupState: (state) =>
          Effect.sync(() => {
            if (state === "idle" && pendingReads >= 1) {
              Deferred.doneUnsafe(settledChecked, Exit.void);
            }
          }),
      }).pipe(Effect.forkChild);

      // Initial settled off frame queries once; repeated unchanged frames with same friendsSeq do zero reads.
      yield* Queue.offer(helperUpdates, { helper: offHelper, friendsSeq: 1 });
      yield* Deferred.await(settledChecked);
      const readsAfterSettle = pendingReads;
      yield* Queue.offer(helperUpdates, { helper: offHelper, friendsSeq: 1 });
      yield* Queue.offer(helperUpdates, { helper: offHelper, friendsSeq: 1 });

      // First late "on" frame triggers friends_off; a second collapsed "on" frame with higher friendsSeq
      // must NOT be skipped even though helper.friends equals the previous "on" snapshot.
      yield* Queue.offer(helperUpdates, { helper: onHelper, friendsSeq: 2 });
      yield* Deferred.await(firstStopDone);
      yield* Queue.offer(helperUpdates, { helper: onHelper, friendsSeq: 4 });
      yield* Deferred.await(secondStopDone);

      assert.equal(readsAfterSettle, 1);
      // 1 initial settle + 0 for 2 duplicate off frames + 2 reads per handled "on" frame = 5.
      assert.equal(pendingReads, 5);
      assert.equal(stopCalls, 2);
      yield* Fiber.interrupt(fiber);
    }),
);

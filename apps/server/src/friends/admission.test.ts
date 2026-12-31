import { decodeInventory, inventory, inventoryFrames, validateAssets } from "./shareTransport.ts";
import * as TestClock from "effect/testing/TestClock";
import { checkDecision, makeRemoteTitles, reconcileShare } from "./RemoteShares.ts";
import * as Fiber from "effect/Fiber";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Deferred from "effect/Deferred";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Schema from "effect/Schema";
import { GuestShareId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  FriendAddress,
  isLegacyTailscaleFriendAddress,
  type FriendEntrance,
  type FriendsState,
} from "@noli/contracts/friends";
import { makeDelivery } from "./FriendDelivery.ts";
import * as FleetDatabase from "../fleet/FleetDatabase.ts";
import type * as Mesh from "../mesh/Mesh.ts";
import * as MeshControl from "../mesh/MeshControl.ts";
import { assert, it } from "@effect/vitest";
import {
  acceptTokenBucket,
  globalJoinLimiter,
  joinLimiter,
  readerCredential,
  roomForRequest,
  transferUploads,
} from "./admission.ts";
import { canManage, canOperate, failure, initialAndChanges } from "./FriendStore.ts";
import {
  followFriendsEntrance,
  makeFriendsGenerations,
  makeFunnelIpcCoordinator,
  mergeNotedAddress,
  projectLegacyFriendsState,
  stopEntrance,
  watchUndesiredFunnel,
} from "./Friends.ts";
import {
  acquireResponse,
  friendSecretKey,
  publicAnswers,
  terminalStatus,
  readerEntries,
  readMarkers,
} from "./FriendRelay.ts";
import { matchesExpectedHost, parseCfConnectingIp } from "./ingress.ts";
import { inviteHeaders } from "./invitation.ts";
import { ownsAttachment } from "./assets.ts";
import { createDeterministicAttachmentId } from "../attachmentStore.ts";

it("limits requests per source and per friend and accepts a credential only on the reader routes", () => {
  const admit = joinLimiter();
  for (let n = 0; n < 5; n++) assert.isTrue(admit("one", 0));
  assert.isFalse(admit("one", 59999));
  assert.isTrue(admit("two", 0));
  assert.isTrue(admit("one", 60000));
  const token = "f".repeat(64);
  assert.equal(readerCredential("/thread", "GET", "Bearer " + token), token);
  assert.isNull(readerCredential("/thread", "GET", undefined));
  assert.isNull(readerCredential("/api", "GET", "Bearer " + token));
  assert.isNull(readerCredential("/suggest", "GET", "Bearer " + token));
  assert.isFalse(
    roomForRequest(
      Array.from({ length: 4 }, () => ({ route: "/thread" })),
      "/thread",
    ),
  );
  assert.isFalse(roomForRequest([{ route: "/suggest" }], "/suggest"));
  assert.isFalse(
    roomForRequest(
      Array.from({ length: 16 }, () => ({ route: "/item" })),
      "/list",
    ),
  );
});

it("requires a human manager and a current full-control grant on Mesh", () => {
  const session = {
    subject: "owner",
    scopes: ["orchestration:operate", "settings:write", "access:write"],
  } as const;
  assert.isTrue(canManage(session));
  for (const subject of ["mcp-client", "mcp-approval:control", "mcp-approval:peer-link:control"]) {
    assert.isFalse(canOperate({ ...session, subject }));
    assert.isFalse(canManage({ ...session, subject }));
  }
  const peer = { controllerId: "c".repeat(64), role: "control", generation: "one" };
  const chat = {
    ...session,
    meshController: { ...peer, role: "control_no_ssh" },
    scopes: ["orchestration:operate"],
  } as const;
  assert.isTrue(canOperate(chat));
  assert.isFalse(canManage(chat));
  assert.isFalse(canOperate({ ...chat, scopes: ["orchestration:read"] }));
  assert.isTrue(canManage({ ...session, meshController: peer }));
  assert.isFalse(canManage({ ...session, meshController: { ...peer, role: "chat" } }));
  assert.isFalse(canManage({ ...session, meshController: { ...peer, generation: "" } }));
});

it("keeps a connection on transient failures and only consumes a pending invitation", () => {
  assert.isFalse(publicAnswers([]));
  assert.isFalse(publicAnswers([{ address: "127.0.0.1" }]));
  assert.isFalse(publicAnswers([{ address: "8.8.8.8" }, { address: "::1" }]));
  assert.isNull(terminalStatus("joining", "offline"));
  assert.isNull(terminalStatus("online", "invalid"));
  assert.isNull(terminalStatus("offline", "used"));
  assert.equal(terminalStatus("joining", "used"), "used");
  assert.equal(terminalStatus("online", "removed"), "removed");
});

it("resolves a fork's attachments against the thread that contributed the row", () => {
  const id = createDeterministicAttachmentId("source", "image")!;
  assert.isTrue(ownsAttachment("source", id));
  assert.isFalse(ownsAttachment("fork", id));
  assert.isFalse(ownsAttachment("source", "../" + id));
});

it.effect("a change during the first read reaches the same subscriber", () =>
  Effect.gen(function* () {
    const signals = yield* PubSub.sliding<number>(1);
    const events = yield* initialAndChanges(signals, 1).pipe(
      Stream.tap((value) => (value === 1 ? PubSub.publish(signals, 2) : Effect.void)),
      Stream.take(2),
      Stream.runCollect,
    );
    assert.deepEqual(Array.from(events), [1, 2]);
  }),
);

it.effect("disabling waits for confirmed cleanup and reports a failed shutdown", () =>
  Effect.gen(function* () {
    const status = {
      enabled: true,
      state: "online",
      name: "Demo",
      instance_id: "one",
      auth_url: null,
      error: null,
      peers: [],
      servers: [],
      controllers: [],
      pairings: [],
    };
    const close = (state: "off" | "unsupported" | "unavailable") =>
      stopEntrance(
        {
          status: Effect.succeed({ ...status, friends: { state: "on" as const } }),
          statusAfter: (request) => {
            assert.deepEqual(request, { op: "friends_off", public_name: "" });
            return Effect.succeed({ ...status, friends: { state: "stopping" as const } });
          },
          statusWait: () => Effect.succeed({ seq: 1, status: { ...status, friends: { state } } }),
        },
        true,
      );
    yield* close("off");
    yield* close("unsupported");
    assert.equal((yield* Effect.flip(close("unavailable")))._tag, "FriendsError");
    yield* stopEntrance(
      {
        status: Effect.succeed(status),
        statusAfter: () => Effect.die("IPC 4 does not have friends_off"),
        statusWait: () => Effect.die("IPC 4 cannot report Friends status"),
      },
      true,
    );
  }),
);

it.effect("an unreadable initial snapshot fails with an update hint", () =>
  Effect.gen(function* () {
    const error = yield* Effect.flip(
      Stream.runDrain(readerEntries(Stream.succeed('{"kind":"snapshot","projection":{}}'))),
    );
    assert.equal(error.reason, "update");
    const closed = yield* Effect.flip(Stream.runDrain(readerEntries(Stream.empty)));
    assert.equal(closed.reason, "offline");
  }),
);

it.effect(
  "accepts once before delivery, resumes the staged files after shutdown, and preserves unclaimed text",
  () =>
    Effect.gen(function* () {
      const { sql } = yield* FleetDatabase.FleetDatabase;
      const address = "host.example.ts.net";
      yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
      const shareId = GuestShareId.make("share:one");
      const suggestion = {
        id: "21c3c2f3-d01a-484b-a3ea-92cc18a20a42",
        text: "Please review",
        files: [{ name: "demo.txt", mimeType: "text/plain", data: "eA==" }],
      };
      const entered = yield* Deferred.make<void>();
      yield* Effect.scoped(
        Effect.gen(function* () {
          const queue = yield* makeDelivery(
            () => Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never)),
            Effect.void,
          );
          yield* queue.enqueue({ type: "suggest", address, shareId, suggestion }, "Review");
          yield* Deferred.await(entered);
          yield* queue.enqueue({ type: "suggest", address, shareId, suggestion }, "Review");
          assert.lengthOf(yield* queue.snapshot, 1);
        }),
      );
      const sent = yield* Deferred.make<void>();
      const recovered = yield* makeDelivery(
        (_address, _share, body) =>
          Effect.sync(() => {
            assert.deepEqual(body, suggestion);
          }),
        Deferred.succeed(sent, undefined),
      );
      yield* recovered.resume;
      yield* Deferred.await(sent);
      assert.equal((yield* recovered.snapshot)[0]?.delivery.status, "waiting");
      yield* recovered.reconcile(address, [], undefined);
      assert.deepInclude((yield* recovered.snapshot)[0]?.delivery, {
        status: "unsent",
        text: suggestion.text,
      });
      yield* recovered.edit({ type: "discard", address, shareId, id: suggestion.id });
      assert.isEmpty(yield* recovered.snapshot);
    }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect(
  "resumed suggestions share one upload slot per gateway without blocking other friends",
  () =>
    Effect.gen(function* () {
      const { sql } = yield* FleetDatabase.FleetDatabase;
      const address = "host.example.ts.net";
      const other = "other.example.ts.net";
      yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','online'),(${other},'Sam','online')`;
      for (let i = 0; i < 4; i++)
        yield* sql`INSERT INTO friend_delivery(address,share,id,text,title,status)
        VALUES(${address},${"share:" + i},'one','Check','Review','pending')`;
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const sent = yield* Deferred.make<void>();
      let active = 0;
      let peak = 0;
      let completed = 0;
      const queue = yield* makeDelivery(
        (target) =>
          Effect.gen(function* () {
            if (target === other) {
              yield* Deferred.succeed(release, undefined);
              return;
            }
            peak = Math.max(peak, ++active);
            if (yield* Deferred.succeed(entered, undefined)) yield* Deferred.await(release);
            active--;
            if (++completed === 4) yield* Deferred.succeed(sent, undefined);
          }),
        Effect.void,
      );
      yield* queue.resume;
      yield* Deferred.await(entered);
      yield* queue.enqueue(
        {
          type: "suggest",
          address: other,
          shareId: GuestShareId.make("share:other"),
          suggestion: { id: "two", text: "Check", files: [] },
        },
        "Review",
      );
      yield* Deferred.await(sent);
      assert.equal(peak, 1);
    }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect("a restarted reader recognizes forwarded reads until the share or connection ends", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const address = "host.example.ts.net";
    yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
    const remote = GuestShareId.make("share:remote");
    const local = GuestShareId.make("share:local");
    const markers = yield* readMarkers;
    yield* markers.mark(address, remote, true);
    yield* sql`INSERT INTO friend_opened VALUES(${address},${local})`;
    const restarted = yield* readMarkers;
    const saved = (yield* restarted.load).get(address)!;
    assert.sameMembers(saved.opened, [local, remote]);
    assert.deepEqual([...saved.forwarded], [remote]);
    yield* sql`DELETE FROM friend_opened WHERE address=${address} AND share=${remote}`;
    yield* sql`INSERT INTO friend_opened VALUES(${address},${remote})`;
    const legacy = (yield* restarted.load).get(address)!;
    assert.isEmpty([...legacy.forwarded]);
    yield* restarted.classify(address, legacy.unknown, new Set([local]), undefined);
    assert.deepEqual([...legacy.unknown], [remote]);
    const beforeSplit = (yield* restarted.load).get(address)!;
    assert.deepEqual([...beforeSplit.unknown], [remote]);
    const forwarded = new Set([remote, GuestShareId.make("share:unopened")]);
    yield* restarted.classify(
      address,
      beforeSplit.unknown,
      new Set([local, ...forwarded]),
      forwarded,
    );
    const upgraded = (yield* restarted.load).get(address)!;
    assert.sameMembers(upgraded.opened, [local, remote]);
    assert.deepEqual([...upgraded.forwarded], [remote]);
    const other = "other.example.ts.net";
    yield* sql`INSERT INTO friend_connections VALUES(${other},'Kim','offline')`;
    yield* markers.mark(other, remote, true);
    yield* markers.end(address, "removed");
    assert.deepEqual(yield* sql`SELECT status FROM friend_connections WHERE address=${address}`, [
      { status: "removed" },
    ]);
    const remaining = yield* restarted.load;
    assert.isFalse(remaining.has(address));
    assert.deepEqual([...(remaining.get(other)?.forwarded ?? [])], [remote]);
    yield* sql`DELETE FROM friend_connections WHERE address=${other}`;
    assert.equal((yield* restarted.load).size, 0);
    assert.isEmpty(yield* sql`SELECT * FROM friend_forwarded_reads`);
  }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect.each(["current", "legacy failed", "legacy in flight", "legacy listing first"] as const)(
  "an older gateway preserves a %s forwarded delivery and its staged file",
  (mode) =>
    Effect.gen(function* () {
      const { sql } = yield* FleetDatabase.FleetDatabase;
      const address = "host.example.ts.net";
      yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
      const shareId = GuestShareId.make("share:remote");
      const suggestion = {
        id: "21c3c2f3-d01a-484b-a3ea-92cc18a20a42",
        text: "Please review",
        files: [{ name: "demo.txt", mimeType: "text/plain", data: "eA==" }],
      };
      const input = { type: "suggest", address, shareId, suggestion } as const;
      const thread = { shareId, title: "Review", updatedAt: "now" };
      const forwarded = new Set([shareId]);
      yield* Effect.scoped(
        Effect.gen(function* () {
          const staged = yield* makeDelivery(() => Effect.never, Effect.void);
          if (mode === "current") return yield* staged.enqueue(input, "Review", true);
          const status = mode === "legacy in flight" ? "pending" : "failed";
          yield* sql`INSERT INTO friend_delivery(address,share,id,text,title,status)
            VALUES(${address},${shareId},${suggestion.id},${suggestion.text},'Review',${status})`;
          yield* sql`INSERT INTO friend_delivery_files VALUES(${address},${shareId},${suggestion.id},0,'demo.txt','text/plain','eA==')`;
          if (status === "failed") {
            if (mode === "legacy failed") yield* staged.reconcile(address, [thread], forwarded);
            yield* staged.reconcile(address, [], undefined);
            assert.equal((yield* staged.snapshot)[0]?.delivery.status, "failed");
            yield* staged.edit({ type: "retry", address, shareId, id: suggestion.id });
          }
        }),
      );
      const older = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const replied = yield* Deferred.make<void>();
      let attempts = 0;
      const queue = yield* makeDelivery(
        (_address, _id, body) =>
          Effect.gen(function* () {
            assert.deepEqual(body, suggestion);
            if (++attempts === 1) {
              yield* Deferred.succeed(older, undefined);
              if (mode === "legacy in flight") yield* Deferred.await(release);
              return yield* failure("update");
            }
          }),
        Deferred.succeed(replied, undefined),
      );
      yield* queue.resume;
      yield* Deferred.await(older);
      if (mode === "legacy in flight") yield* queue.reconcile(address, [thread], forwarded);
      yield* queue.reconcile(address, [], undefined);
      assert.equal((yield* queue.snapshot)[0]?.delivery.status, "pending");
      assert.equal(attempts, 1);
      yield* Deferred.succeed(release, undefined);
      yield* queue.reconcile(address, [thread], forwarded);
      yield* Deferred.await(replied);
      yield* queue.reconcile(address, [], undefined);
      assert.equal((yield* queue.snapshot)[0]?.delivery.status, "waiting");
      yield* queue.reconcile(
        address,
        [
          {
            ...thread,
            answers: [{ id: shareId + ":" + suggestion.id, status: "sent" }],
          },
        ],
        forwarded,
      );
      assert.isEmpty(yield* queue.snapshot);
      assert.equal(attempts, 2);
    }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect("a legacy listing can retire only deliveries known to be local", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const address = "host.example.ts.net";
    const local = GuestShareId.make("share:local");
    const unknown = GuestShareId.make("share:unknown");
    yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
    for (const share of [local, unknown])
      yield* sql`INSERT INTO friend_delivery(address,share,id,text,title,status)
        VALUES(${address},${share},'draft','Review','Demo','failed')`;
    const queue = yield* makeDelivery(() => Effect.never, Effect.void);
    yield* queue.reconcile(
      address,
      [{ shareId: local, title: "Demo", updatedAt: "now" }],
      undefined,
    );
    yield* queue.reconcile(address, [], undefined);
    const deliveries = (yield* queue.snapshot).map((r) => r.delivery);
    assert.equal(deliveries.find((d) => d.shareId === local)?.status, "unsent");
    assert.equal(deliveries.find((d) => d.shareId === unknown)?.status, "failed");
    yield* queue.reconcile(address, [], new Set());
    assert.isTrue((yield* queue.snapshot).every((r) => r.delivery.status === "unsent"));
  }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect("Forget aborts a stalled upload even when the listing already confirmed receipt", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const address = "host.example.ts.net";
    yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
    const entered = yield* Deferred.make<AbortSignal>();
    const queue = yield* makeDelivery(
      () =>
        acquireResponse((signal) => {
          Deferred.doneUnsafe(entered, Effect.succeed(signal));
          return new Promise<never>(() => {});
        }, "75 seconds").pipe(Effect.scoped, Effect.asVoid),
      Effect.void,
    );
    const suggestion = {
      id: "21c3c2f3-d01a-484b-a3ea-92cc18a20a42",
      text: "Please review",
      files: [{ name: "demo.txt", mimeType: "text/plain", data: "eA==" }],
    };
    const shareId = GuestShareId.make("share:one");
    yield* queue.enqueue({ type: "suggest", address, shareId, suggestion }, "Review");
    const signal = yield* Deferred.await(entered);
    yield* queue.reconcile(
      address,
      [
        {
          shareId,
          title: "Review",
          updatedAt: "2026-01-01T00:00:00.000Z",
          answers: [{ id: shareId + ":" + suggestion.id, status: "pending" }],
        },
      ],
      new Set(),
    );
    assert.equal((yield* queue.snapshot)[0]?.delivery.status, "waiting");
    assert.isFalse(signal.aborted);
    yield* sql`DELETE FROM friend_connections WHERE address=${address}`;
    yield* queue.forget(address);
    assert.isTrue(signal.aborted);
  }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect("choosing Leave again retries the failed delivery for the same share", () =>
  Effect.gen(function* () {
    const { sql } = yield* FleetDatabase.FleetDatabase;
    const address = "host.example.ts.net";
    const shareId = GuestShareId.make("share:one");
    yield* sql`INSERT INTO friend_connections VALUES(${address},'Alex','offline')`;
    yield* sql`INSERT INTO friend_delivery(address,share,id,text,title,status)
      VALUES(${address},${shareId},'leave','','Demo','failed')`;
    const started = yield* Deferred.make<void>();
    const queue = yield* makeDelivery(
      (_, share, body) =>
        Effect.gen(function* () {
          assert.equal(share, shareId);
          assert.isNull(body);
          yield* Deferred.succeed(started, undefined);
          return yield* Effect.never;
        }),
      Effect.void,
    );
    yield* queue.enqueue({ type: "leave", address, shareId }, "Demo");
    const rows = yield* queue.snapshot;
    assert.lengthOf(rows, 1);
    assert.equal(rows[0]?.delivery.status, "pending");
    yield* Deferred.await(started);
  }).pipe(Effect.provide(FleetDatabase.layerMemory)),
);

it.effect("a lost reply after the command commits never reclaims the attachment", () =>
  Effect.gen(function* () {
    let released = 0;
    const cleanup = Effect.sync(() => {
      released++;
    });
    const committed = yield* Deferred.make<void>();
    const lost = yield* Effect.forkChild(
      transferUploads(
        Effect.void,
        () => Deferred.succeed(committed, undefined).pipe(Effect.andThen(Effect.interrupt)),
        cleanup,
      ),
    );
    yield* Deferred.await(committed);
    yield* Fiber.await(lost);
    assert.equal(released, 0);
    yield* transferUploads(Effect.void, () => Effect.succeed({ replayed: true as const }), cleanup);
    assert.equal(released, 1);
    yield* Effect.ignore(
      transferUploads(
        Effect.void,
        () => Effect.fail({ _tag: "OrchestratorCommandRejectedError" }),
        cleanup,
      ),
    );
    assert.equal(released, 2);
    yield* transferUploads(Effect.void, () => Effect.succeed({ storedEvents: [] }), cleanup);
    assert.equal(released, 3);
  }),
);

it.effect(
  "a disconnected source keeps its last title and writes only the final rename in a minute",
  () =>
    Effect.gen(function* () {
      const saved: string[] = [];
      const titles = yield* makeRemoteTitles((_row, title) => Effect.sync(() => saved.push(title)));
      const row = { id: "one", machine: "source", title: "First", reported: 1 };
      yield* titles.report({ ...row, reported: 0 }, row.title);
      yield* titles.report(row, "Second");
      yield* TestClock.adjust("59 seconds");
      yield* titles.report(row, "Last", 1);
      assert.equal(titles.get(row), "Last");
      assert.equal(titles.waiting(row), 1);
      assert.deepEqual(saved, ["First"]);
      yield* TestClock.adjust("1 second");
      assert.deepEqual(saved, ["First", "Last"]);
      yield* titles.report(row, "Removed");
      const clock = yield* TestClock.testClockWith(Effect.succeed);
      yield* TestClock.adjust("1 second");
      assert.lengthOf(clock.stateUnsafe().sleeps, 1);
      yield* titles.forget(row.id);
      assert.equal(titles.waiting(row), 0);
      assert.isEmpty(clock.stateUnsafe().sleeps);
      yield* TestClock.adjust("1 minute");
      assert.deepEqual(saved, ["First", "Last"]);
    }),
);

it("reconciles only authoritative lists and protects a just-checked share from an older snapshot", () => {
  const row = { friend: "friend", reported: 0, phase: "ready", created: 0 } as const;
  const ended = { ...row, friend: null };
  assert.equal(reconcileShare(undefined, true, 1), "end");
  assert.equal(reconcileShare(ended, true, 1), "end");
  assert.equal(reconcileShare(ended, false, 1), "ignore");
  assert.equal(reconcileShare(ended, false, 600000), "delete");
  assert.equal(reconcileShare(row, true, 1), "show");
  const reserved = { ...row, phase: "reserved" as const };
  assert.equal(reconcileShare(reserved, true, 3600000), "ignore");
  assert.equal(reconcileShare(reserved, false, 3600000), "delete");
  assert.equal(reconcileShare({ ...row, phase: "checking" }, false, 3600000), "ignore");
  assert.equal(reconcileShare(row, true, 3600000), "show");
  assert.equal(reconcileShare({ ...row, phase: "checking" }, true, 1), "ignore");
  assert.equal(reconcileShare(row, false, 599999), "ignore");
  assert.equal(reconcileShare(row, false, 600000), "delete");
  assert.equal(reconcileShare({ ...row, reported: 1 }, false, 1), "delete");
});
it("requires a bounded snapshot before deltas and validates image bytes and types across chunks", () => {
  const row = { shareId: "one", title: "title", updatedAt: "now" };
  const accept = inventory();
  assert.isNull(inventory()({ update: row }, 0));
  assert.isNull(inventory()({ snapshot: [row, row] }, 0));
  assert.isNull(
    inventory()(
      {
        snapshot: Array.from({ length: 400 }, (_, i) => ({
          ...row,
          shareId: String(i),
          title: "x".repeat(200),
        })),
      },
      0,
    ),
  );
  assert.equal(accept({ snapshot: [row] }, 0)?.size, 1);
  for (let i = 0; i < 20; i++)
    assert.equal(accept({ update: { ...row, title: String(i) } }, i)?.get("one")?.title, String(i));
  assert.isNull(accept({ remove: "one" }, 21));
  assert.equal(accept({ remove: "one" }, 1000)?.size, 0);
  assert.isFalse(validateAssets("viewed")("image/png", "PGh0bWw+"));
  assert.isFalse(validateAssets("attachment")("text/html", "PGh0bWw+"));
  assert.isTrue(validateAssets("reply")("audio/ogg", "T2dnUw=="));
  assert.isTrue(validateAssets("reply")("video/mp4", "AAAA"));
  assert.isFalse(validateAssets("reply")("application/octet-stream", "AAAA"));
  assert.isFalse(validateAssets("viewed")("video/mp4", "AAAA"));
  const valid = validateAssets("tool");
  assert.isTrue(valid("image/png", "iVBORw0KGgo="));
  assert.isFalse(valid("image/jpeg", "/9j/"));
});

it("lets discovery finish after a restart but treats a definitive refusal as final", () => {
  assert.equal(checkDecision(undefined, false, 0), "retry");
  assert.equal(checkDecision(undefined, false, 30000), "retry");
  assert.equal(checkDecision(503, true, 60000), "retry");
  assert.equal(checkDecision(204, true, 61000), "ready");
  assert.equal(checkDecision(404, true, 0), "failed");
  assert.equal(checkDecision(undefined, true, 8000), "failed");
  assert.equal(checkDecision(undefined, false, 46000), "failed");
});

it.effect(
  "reassembles a full private list with bounded titles and separate suggestion receipts",
  () =>
    Effect.gen(function* () {
      const rows = Array.from({ length: 500 }, (_, n) => {
        const shareId = "ff1defe2-d01a-484b-a3ea-" + String(n).padStart(12, "0");
        return {
          shareId,
          title: "設定".repeat(100),
          updatedAt: "2026-12-27T00:00:00.000Z",
          answers: Array.from({ length: 20 }, (_, m) => ({
            id: shareId + ":ff1defe2-d01a-484b-a3ea-" + String(m).padStart(12, "0"),
            status: "sent" as const,
          })),
        };
      });
      const exact = rows
        .slice(0, 420)
        .map((row) => ({ ...row, title: "x".repeat(200), answers: [] }));
      const full = inventoryFrames()(exact);
      assert.equal(Buffer.byteLength(full[0]!), 65534);
      const exactInventory = inventory();
      yield* decodeInventory(Stream.fromIterable(full)).pipe(
        Stream.runForEach((change) =>
          Effect.sync(() => {
            assert.equal(exactInventory(change, 0)?.size, 420);
          }),
        ),
      );
      const encode = inventoryFrames();
      const frames = encode(rows);
      assert.isTrue(frames.every((frame) => Buffer.byteLength(frame) <= 65536));
      assert.isEmpty(encode(rows));
      const accept = inventory();
      let received = 0;
      yield* decodeInventory(Stream.fromIterable(frames)).pipe(
        Stream.runForEach((change) =>
          Effect.sync(() => {
            const items = accept(change, 0);
            assert.equal(items?.size, 500);
            assert.deepEqual(items?.get(rows[499]!.shareId)?.answers, rows[499]!.answers);
            received++;
          }),
        ),
      );
      assert.equal(received, 1);
    }),
);

const friendsHelperBase = (
  overrides: Partial<MeshControl.HelperStatus> = {},
): MeshControl.HelperStatus => ({
  enabled: false,
  state: "disabled",
  auth_url: null,
  error: null,
  instance_id: "this-machine",
  name: "this-machine",
  peers: [],
  servers: [],
  controllers: [],
  pairings: [],
  friends: { state: "off" },
  ...overrides,
});

it.effect(
  "friends entrance pre-arms friends_on without self-interrupting login and preserves retry backoff on unrelated updates",
  () =>
    Effect.gen(function* () {
      const updates = yield* Queue.unbounded<Mesh.FriendsHelperUpdate>();
      const entrance = yield* SubscriptionRef.make<FriendEntrance>({ state: "starting" });
      const friendsOnCalls = yield* Ref.make(0);
      const loginCalls = yield* Ref.make(0);
      let failFriendsOn = false;
      const afterFirstFriendsOn = yield* Deferred.make<void>();

      const fiber = yield* followFriendsEntrance({
        control: {
          statusAfter: () =>
            Effect.gen(function* () {
              const count = yield* Ref.updateAndGet(friendsOnCalls, (n) => n + 1);
              if (failFriendsOn) {
                return yield* new MeshControl.MeshHelperUnavailableError({});
              }
              const next = friendsHelperBase({
                enabled: false,
                state: "disabled",
                friends: { state: "needs_login" },
              });
              // Helper publishes a status update mid-call while friends_on is still returning.
              yield* Queue.offer(updates, { helper: next, friendsSeq: count * 10 });
              if (count === 1) yield* Deferred.succeed(afterFirstFriendsOn, undefined);
              return next;
            }),
          request: () =>
            Effect.gen(function* () {
              yield* Ref.update(loginCalls, (n) => n + 1);
              // Helper publishes a status update while login is still returning.
              yield* Queue.offer(updates, {
                helper: friendsHelperBase({
                  enabled: true,
                  state: "starting",
                  friends: { state: "needs_login" },
                }),
                friendsSeq: 15,
              });
              return null;
            }),
        },
        friendsHelperChanges: Stream.fromQueue(updates),
        publicName: "demo",
        initialLoginRequested: true,
        isEnabled: () => true,
        setEntrance: (next) => SubscriptionRef.set(entrance, next),
        show: (slice) =>
          SubscriptionRef.set(entrance, slice.friends ?? ({ state: "unavailable" } as const)),
      }).pipe(Effect.forkChild);

      // 1. Initial disabled status with loginRequested triggers exactly 1 friends_on and 1 login,
      // even though both calls publish status updates before returning.
      yield* Queue.offer(updates, { helper: friendsHelperBase(), friendsSeq: 1 });
      yield* Deferred.await(afterFirstFriendsOn);
      yield* TestClock.adjust("50 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 1);
      assert.equal(yield* Ref.get(loginCalls), 1);

      // 2. Helper restart (`null`) resets state; while `friends_on` fails, unrelated peer updates
      // (same slice and same friendsSeq) must NOT wake or reset the 250ms -> 500ms backoff.
      failFriendsOn = true;
      yield* Queue.offer(updates, { helper: null, friendsSeq: 20 });
      yield* TestClock.adjust("10 millis");
      assert.equal((yield* SubscriptionRef.get(entrance)).state, "unavailable");
      yield* Queue.offer(updates, { helper: friendsHelperBase(), friendsSeq: 21 });
      yield* TestClock.adjust("100 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 2);
      // Unrelated peer update leaves friendsSeq=21 unchanged: must not trigger an immediate retry.
      yield* Queue.offer(updates, {
        helper: friendsHelperBase({
          peers: [{ peer_id: "p1", instance_id: "i1", name: "other", online: true, paired: false }],
        }),
        friendsSeq: 21,
      });
      yield* TestClock.adjust("100 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 2);
      // Crossing the initial 250ms delay triggers retry #3; next backoff is 500ms.
      yield* TestClock.adjust("100 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 3);

      // 3. Genuine Friends-relevant change wakes backoff immediately, keeping backed-off delay on failure.
      yield* Queue.offer(updates, {
        helper: friendsHelperBase({ enabled: true, state: "online" }),
        friendsSeq: 22,
      });
      yield* TestClock.adjust("10 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 4);
      // Backoff stays elevated past 250ms rather than resetting on the failure.
      yield* TestClock.adjust("300 millis");
      assert.equal(yield* Ref.get(friendsOnCalls), 4);

      // 4. Helper goes down (`null`) mid-backoff: stops dead-helper retries cleanly.
      yield* Queue.offer(updates, { helper: null, friendsSeq: 23 });
      yield* TestClock.adjust("1 minute");
      assert.equal(yield* Ref.get(friendsOnCalls), 4);

      yield* Fiber.interrupt(fiber);
    }),
);

it.effect(
  "pre-arms friends_on when Mesh is disabled and login was not requested, without sending login",
  () =>
    Effect.gen(function* () {
      const updates = yield* Queue.unbounded<Mesh.FriendsHelperUpdate>();
      const entrance = yield* SubscriptionRef.make<FriendEntrance>({ state: "starting" });
      const friendsOn = yield* Deferred.make<void>();
      const logins = yield* Ref.make(0);

      const fiber = yield* followFriendsEntrance({
        control: {
          statusAfter: () =>
            Deferred.succeed(friendsOn, undefined).pipe(
              Effect.as(
                friendsHelperBase({
                  enabled: false,
                  state: "disabled",
                  friends: { state: "needs_login" },
                }),
              ),
            ),
          request: () => Ref.update(logins, (n) => n + 1).pipe(Effect.as(null)),
        },
        friendsHelperChanges: Stream.fromQueue(updates),
        publicName: "demo",
        initialLoginRequested: false,
        isEnabled: () => true,
        setEntrance: (next) => SubscriptionRef.set(entrance, next),
        show: (slice) =>
          SubscriptionRef.set(entrance, slice.friends ?? ({ state: "unavailable" } as const)),
      }).pipe(Effect.forkChild);

      yield* Queue.offer(updates, { helper: friendsHelperBase(), friendsSeq: 1 });
      yield* Deferred.await(friendsOn);
      yield* TestClock.adjust("50 millis");
      assert.equal(yield* Ref.get(logins), 0);
      assert.equal((yield* SubscriptionRef.get(entrance)).state, "needs_login");
      yield* Fiber.interrupt(fiber);
    }),
);

it.effect(
  "recovers a collapsed needs_login -> starting -> needs_login transition via friendsSeq and sends login",
  () =>
    Effect.gen(function* () {
      const updates = yield* Queue.unbounded<Mesh.FriendsHelperUpdate>();
      const entrance = yield* SubscriptionRef.make<FriendEntrance>({ state: "starting" });
      const firstFriendsOn = yield* Deferred.make<void>();
      const loginSent = yield* Deferred.make<void>();
      let friendsOnCalls = 0;

      const fiber = yield* followFriendsEntrance({
        control: {
          statusAfter: () =>
            Effect.sync(() => {
              friendsOnCalls += 1;
              Deferred.doneUnsafe(firstFriendsOn, Exit.void);
              return friendsOnCalls === 1
                ? friendsHelperBase({
                    enabled: true,
                    state: "starting",
                    friends: { state: "starting" },
                  })
                : friendsHelperBase({
                    enabled: true,
                    state: "needs_login",
                    friends: { state: "needs_login" },
                  });
            }),
          request: () => Deferred.succeed(loginSent, undefined).pipe(Effect.as(null)),
        },
        friendsHelperChanges: Stream.fromQueue(updates),
        publicName: "demo",
        initialLoginRequested: true,
        isEnabled: () => true,
        setEntrance: (next) => SubscriptionRef.set(entrance, next),
        show: (slice) =>
          SubscriptionRef.set(entrance, slice.friends ?? ({ state: "unavailable" } as const)),
      }).pipe(Effect.forkChild);

      const needsLogin = friendsHelperBase({
        enabled: true,
        state: "needs_login",
        friends: { state: "needs_login" },
      });
      yield* Queue.offer(updates, { helper: needsLogin, friendsSeq: 1 });
      yield* Deferred.await(firstFriendsOn);
      yield* TestClock.adjust("50 millis");
      // First `friends_on` returned `starting`, so `loginRequested` stays pending.
      assert.equal((yield* SubscriptionRef.get(entrance)).state, "starting");
      assert.equal(friendsOnCalls, 1);

      // Collapsed `starting -> needs_login` arrives with identical slice but higher `friendsSeq`:
      // must not be suppressed by slice deduplication, must send `login` and show `needs_login`.
      yield* Queue.offer(updates, { helper: needsLogin, friendsSeq: 3 });
      yield* Deferred.await(loginSent);
      yield* TestClock.adjust("50 millis");
      assert.equal(friendsOnCalls, 2);
      assert.equal((yield* SubscriptionRef.get(entrance)).state, "needs_login");
      yield* Fiber.interrupt(fiber);
    }),
);

it.effect(
  "handles IPC 9 unsupported Funnel distinctly for Headscale vs unenrolled LAN-only machines",
  () =>
    Effect.gen(function* () {
      const updates = yield* Queue.unbounded<Mesh.FriendsHelperUpdate>();
      const entrance = yield* SubscriptionRef.make<FriendEntrance>({ state: "starting" });
      const loginSent = yield* Deferred.make<void>();
      let friendsOnCalls = 0;
      let loginCalls = 0;

      const fiber = yield* followFriendsEntrance({
        control: {
          statusAfter: () =>
            Effect.sync(() => {
              friendsOnCalls += 1;
              return friendsHelperBase();
            }),
          request: () =>
            Effect.sync(() => {
              loginCalls += 1;
              Deferred.doneUnsafe(loginSent, Exit.void);
              return null;
            }),
        },
        friendsHelperChanges: Stream.fromQueue(updates),
        publicName: "demo",
        initialLoginRequested: true,
        isEnabled: () => true,
        setEntrance: (next) => SubscriptionRef.set(entrance, next),
        show: (slice) =>
          SubscriptionRef.set(entrance, slice.friends ?? ({ state: "unavailable" } as const)),
      }).pipe(Effect.forkChild);

      // 1. LAN-only with Tailscale unenrolled (`control_url === ""`) + explicit loginRequested
      // triggers interactive `login` instead of getting stuck in `unsupported`.
      const lanOnlyUnsupported: MeshControl.HelperStatus = {
        ...friendsHelperBase({ enabled: true, state: "online", friends: { state: "unsupported" } }),
        ipc_version: 9,
        tailscale: {
          enabled: false,
          state: "disabled",
          control_url: "",
          auth_url: null,
          error: null,
        },
        lan: { enabled: true, state: "online", port: 7443, error: null },
      };
      yield* Queue.offer(updates, { helper: lanOnlyUnsupported, friendsSeq: 1 });
      yield* Deferred.await(loginSent);
      yield* TestClock.adjust("50 millis");
      assert.equal(loginCalls, 1);
      assert.equal(friendsOnCalls, 0);
      assert.equal((yield* SubscriptionRef.get(entrance)).state, "starting");

      // 2. Headscale (`control_url !== ""`) publishes terminal `unsupported` without `friends_on` or `login`.
      const headscaleUnsupported: MeshControl.HelperStatus = {
        ...friendsHelperBase({ enabled: true, state: "online", friends: { state: "unsupported" } }),
        ipc_version: 9,
        tailscale: {
          enabled: true,
          state: "online",
          control_url: "https://headscale.example.com",
          auth_url: null,
          error: null,
        },
        lan: { enabled: true, state: "online", port: 7443, error: null },
      };
      yield* Queue.offer(updates, { helper: headscaleUnsupported, friendsSeq: 2 });
      yield* SubscriptionRef.changes(entrance).pipe(
        Stream.filter(({ state }) => state === "unsupported"),
        Stream.runHead,
      );
      assert.equal(loginCalls, 1);
      assert.equal(friendsOnCalls, 0);
      yield* Fiber.interrupt(fiber);
    }),
);

it("preserves short friend secret keys and hashes FQDNs longer than 150 characters", () => {
  assert.equal(friendSecretKey("friend", "demo.example.ts.net"), "friend-demo.example.ts.net");
  assert.equal(friendSecretKey("joining", "demo.example.ts.net"), "joining-demo.example.ts.net");

  const boundary = `${"a".repeat(138)}.example.com`;
  assert.equal(boundary.length, 150);
  assert.equal(friendSecretKey("friend", boundary), `friend-${boundary}`);

  const longA = `${"a".repeat(50)}.${"b".repeat(50)}.${"c".repeat(50)}.example.com`;
  const longB = `${"a".repeat(50)}.${"b".repeat(50)}.${"d".repeat(50)}.example.com`;
  assert.isAbove(longA.length, 150);
  const keyA = friendSecretKey("friend", longA);
  const keyB = friendSecretKey("friend", longB);
  const joinA = friendSecretKey("joining", longA);
  assert.match(keyA, /^friend-h-[0-9a-f]{64}$/);
  assert.match(joinA, /^joining-h-[0-9a-f]{64}$/);
  assert.notEqual(keyA, keyB);
  assert.isBelow(keyA.length, 100);
});

it("validates Cloudflare loopback ingress Host, cf-connecting-ip, token bucket, global join cap, and no-transform headers", () => {
  assert.equal(inviteHeaders["cache-control"], "no-store, no-transform");

  assert.isTrue(matchesExpectedHost("Friends.Example.com", "friends.example.com"));
  assert.isTrue(matchesExpectedHost("friends.example.com:443", "friends.example.com"));
  assert.isTrue(matchesExpectedHost("friends.example.com:80", "friends.example.com"));
  assert.isFalse(matchesExpectedHost("friends.example.com:8443", "friends.example.com"));
  assert.isFalse(matchesExpectedHost("evil.example.com", "friends.example.com"));
  assert.isFalse(matchesExpectedHost(["friends.example.com"], "friends.example.com"));
  assert.isFalse(matchesExpectedHost(undefined, "friends.example.com"));

  assert.equal(parseCfConnectingIp("203.0.113.10"), "203.0.113.10");
  assert.equal(parseCfConnectingIp("::ffff:203.0.113.10"), "203.0.113.10");
  assert.equal(parseCfConnectingIp("2001:db8::1"), "2001:db8::1");
  assert.isNull(parseCfConnectingIp("203.0.113.10, 198.51.100.1"));
  assert.isNull(parseCfConnectingIp(" 203.0.113.10"));
  assert.isNull(parseCfConnectingIp(["203.0.113.10"]));
  assert.isNull(parseCfConnectingIp("not-an-ip"));

  const bucket = acceptTokenBucket(20, 2);
  assert.isTrue(bucket(0));
  assert.isTrue(bucket(0));
  assert.isFalse(bucket(0));
  assert.isTrue(bucket(50));

  const globalLimit = globalJoinLimiter(3, 60_000);
  assert.isTrue(globalLimit(0));
  assert.isTrue(globalLimit(1));
  assert.isTrue(globalLimit(2));
  assert.isFalse(globalLimit(3));
  assert.isTrue(globalLimit(60_000));
});

it("validates public FQDNs for FriendAddress while rejecting private/reserved suffixes and distinguishes *.ts.net", () => {
  const isAddr = Schema.is(FriendAddress);
  assert.isTrue(isAddr("demo.tailnet.ts.net"));
  assert.isTrue(isLegacyTailscaleFriendAddress("demo.tailnet.ts.net"));
  assert.isTrue(isAddr("friends.example.com"));
  assert.isFalse(isLegacyTailscaleFriendAddress("friends.example.com"));
  assert.isTrue(isAddr("friends.xn--bcher-kva.de"));
  assert.isTrue(isAddr("share.xn--p1ai"));

  for (const rejected of [
    "localhost",
    "app.localhost",
    "box.local",
    "host.internal",
    "router.lan",
    "printer.home.arpa",
    "box.localdomain",
    "intranet.corp",
    "my.home",
    "app.intranet",
    "demo.invalid",
    "demo.test",
    "demo.example",
    "127.0.0.1",
    "203.0.113.10",
    "Friends.Example.com",
    "friends.example.com.",
    "-bad.example.com",
    "singlelabel",
    `${"a".repeat(60)}.${"b".repeat(60)}.${"c".repeat(60)}.${"d".repeat(60)}.example.com`,
  ]) {
    assert.isFalse(isAddr(rejected), `expected FriendAddress to reject ${rejected}`);
  }
});

// Frozen copy of the pre-public-ingress FriendsState schema to prove older clients decode cleanly.
const FrozenLegacyAddress = Schema.String.check(
  Schema.isPattern(/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.[a-z0-9-]{1,63}\.ts\.net$/),
);
const FrozenLegacyEntrance = Schema.Struct({
  state: Schema.Literals([
    "off",
    "stopping",
    "cleanup_failed",
    "needs_login",
    "needs_approval",
    "not_allowed",
    "starting",
    "on",
    "certificate_error",
    "unavailable",
  ]),
  public_name: Schema.optionalKey(Schema.String),
  address: Schema.optionalKey(FrozenLegacyAddress),
  approval_url: Schema.optionalKey(Schema.String),
  previousAddress: Schema.optionalKey(FrozenLegacyAddress),
  check: Schema.optionalKey(Schema.Literals(["pending", "reachable", "unverified"])),
});
const FrozenLegacyFriendsState = Schema.Struct({
  mesh: Schema.optionalKey(
    Schema.Struct({
      key: Schema.String,
      tailnet: Schema.String,
      online: Schema.Boolean,
      hosted: Schema.Number,
      disabled: Schema.Array(Schema.Unknown),
      remote: Schema.Array(Schema.Unknown),
    }),
  ),
  allowed: Schema.Boolean,
  manage: Schema.Boolean,
  join: Schema.Boolean,
  enabled: Schema.Boolean,
  entrance: FrozenLegacyEntrance,
  name: Schema.String,
  connected: Schema.Number,
  friends: Schema.Array(Schema.Unknown),
  shares: Schema.Array(Schema.Unknown),
  connections: Schema.Array(
    Schema.Struct({
      address: FrozenLegacyAddress,
      name: Schema.String,
      status: Schema.Literals(["joining", "online", "offline", "removed", "used", "known"]),
      threads: Schema.Array(Schema.Unknown),
      opened: Schema.Array(GuestShareId),
    }),
  ),
});

it("projectLegacyFriendsState strips custom domains, new states, and new fields for older clients", () => {
  const decodeLegacy = Schema.decodeUnknownSync(FrozenLegacyFriendsState);
  const baseState: FriendsState = {
    mesh: {
      key: "a".repeat(64),
      tailnet: "example.ts.net",
      online: true,
      tailscaleOnline: true,
      hosted: 0,
      disabled: [],
      remote: [],
    },
    allowed: true,
    manage: true,
    canConfigureLocalIngress: true,
    join: true,
    enabled: true,
    entrance: {
      state: "on",
      provider: "cloudflared",
      hostname: "friends.example.com",
      loopbackPort: 7444,
      hasToken: true,
      protocol: "quic",
      address: "friends.example.com",
      previousAddress: "old.example.com",
      check: "unverified",
      probeIssue: "edge_blocked",
    },
    name: "Alex",
    connected: 1,
    friends: [],
    shares: [],
    connections: [
      {
        address: "peer.example.ts.net",
        name: "Sam",
        status: "online",
        threads: [],
        opened: [],
      },
      {
        address: "friends.other.org",
        name: "Pat",
        status: "online",
        threads: [],
        opened: [],
      },
    ],
  };

  // 1. Active cloudflared gateway + custom domain connection: projects to unavailable, omits custom addresses & connections.
  const projectedActive = projectLegacyFriendsState(baseState);
  const decodedActive = decodeLegacy(projectedActive);
  assert.equal(decodedActive.entrance.state, "unavailable");
  assert.isUndefined(decodedActive.entrance.address);
  assert.isUndefined(decodedActive.entrance.previousAddress);
  assert.isUndefined((projectedActive as Record<string, unknown>).canConfigureLocalIngress);
  assert.isUndefined((projectedActive.mesh as Record<string, unknown>)?.tailscaleOnline);
  assert.deepEqual(
    decodedActive.connections.map((c) => c.address),
    ["peer.example.ts.net"],
  );

  // 2. Disabled or stopping cloudflared gateway preserves "off" and "stopping".
  const {
    address: _addr,
    previousAddress: _prev,
    ...entranceWithoutAddresses
  } = baseState.entrance;
  for (const state of ["off", "stopping"] as const) {
    const projected = projectLegacyFriendsState({
      ...baseState,
      enabled: false,
      entrance: { ...entranceWithoutAddresses, state },
    });
    const decoded = decodeLegacy(projected);
    assert.equal(decoded.entrance.state, state);
  }

  // 3. Switching back to Funnel with a custom-domain previousAddress keeps *.ts.net address and omits custom previousAddress.
  const switchedBack = projectLegacyFriendsState({
    ...baseState,
    entrance: {
      state: "on",
      provider: "tailscale_funnel",
      public_name: "demo",
      address: "demo.example.ts.net",
      previousAddress: "friends.example.com",
      check: "reachable",
    },
  });
  const decodedBack = decodeLegacy(switchedBack);
  assert.equal(decodedBack.entrance.state, "on");
  assert.equal(decodedBack.entrance.address, "demo.example.ts.net");
  assert.isUndefined(decodedBack.entrance.previousAddress);

  // 4. All new entrance error states project cleanly to unavailable.
  for (const state of [
    "unsupported",
    "tool_missing",
    "tool_damaged",
    "auth_error",
    "bind_error",
  ] as const) {
    const decoded = decodeLegacy(
      projectLegacyFriendsState({
        ...baseState,
        entrance: { state, provider: "cloudflared" },
      }),
    );
    assert.equal(decoded.entrance.state, "unavailable");
  }
});

it.effect(
  "Funnel IPC coordinator serializes delayed mutations and watchUndesiredFunnel stops late friends_on after cleanup and handles Headscale unsupported",
  () =>
    Effect.gen(function* () {
      const order: Array<string> = [];
      const releaseFirst = yield* Deferred.make<void>();
      const firstStarted = yield* Deferred.make<void>();
      const helperUpdates = yield* Queue.unbounded<Mesh.FriendsHelperUpdate>();
      const removals = yield* Queue.unbounded<void>();

      let pending: { readonly forget: boolean; readonly revision: number } | undefined;
      let confirmedRevisions: Array<number> = [];
      let helperFriendsState: "off" | "on" | "unsupported" = "off";
      let offDispatches = 0;

      const coordinator = yield* makeFunnelIpcCoordinator({
        status: Effect.sync(() =>
          friendsHelperBase({
            enabled: true,
            state: "online",
            friends: { state: helperFriendsState },
          }),
        ),
        statusWait: () =>
          Effect.succeed({
            seq: 1,
            status: friendsHelperBase({
              enabled: true,
              state: "online",
              friends: { state: helperFriendsState },
            }),
          }),
        statusAfter: (request) =>
          Effect.gen(function* () {
            order.push(`start:${request.op}`);
            if (request.op === "friends_off" && offDispatches === 0) {
              offDispatches += 1;
              yield* Deferred.succeed(firstStarted, undefined);
              yield* Deferred.await(releaseFirst);
              helperFriendsState = "off";
            } else if (request.op === "friends_off") {
              offDispatches += 1;
              if (helperFriendsState !== "unsupported") helperFriendsState = "off";
            }
            order.push(`end:${request.op}`);
            return friendsHelperBase({
              enabled: true,
              state: "online",
              friends: { state: helperFriendsState },
            });
          }),
        request: () => Effect.succeed(null),
      });

      // 1. Delayed friends_off serializes before a subsequent friends_on (never interleaved).
      const offFiber = yield* Effect.forkChild(
        coordinator.control.statusAfter({ op: "friends_off" }),
      );
      yield* Deferred.await(firstStarted);
      const onFiber = yield* Effect.forkChild(
        coordinator.control.statusAfter({ op: "friends_on", public_name: "demo" }),
      );
      yield* TestClock.adjust("50 millis");
      assert.deepEqual(order, ["start:friends_off"]);
      yield* Deferred.succeed(releaseFirst, undefined);
      yield* Fiber.join(offFiber);
      yield* Fiber.join(onFiber);
      assert.deepEqual(order, [
        "start:friends_off",
        "end:friends_off",
        "start:friends_on",
        "end:friends_on",
      ]);

      // 2. Continuous undesired-Funnel watch: zero IPC at rest, then stops a late friends_on arriving AFTER cleanup!
      const cleanupStates: Array<string> = [];
      const watcher = yield* Effect.forkChild(
        watchUndesiredFunnel({
          coordinator,
          removals: Stream.fromQueue(removals),
          friendsHelperChanges: Stream.fromQueue(helperUpdates),
          isFunnelUndesired: () => true,
          pendingCleanup: Effect.sync(() => pending),
          confirmCleanup: (_forgot, revision) =>
            Effect.sync(() => {
              confirmedRevisions.push(revision);
              pending = undefined;
              return true;
            }),
          fallbackForgetName: Effect.succeed(true),
          onCleanupState: (state) =>
            Effect.sync(() => {
              cleanupStates.push(state);
            }),
        }),
      );

      const dispatchesBeforeIdle = offDispatches;
      yield* Queue.offer(helperUpdates, {
        helper: friendsHelperBase({ enabled: true, state: "online", friends: { state: "off" } }),
        friendsSeq: 1,
      });
      yield* TestClock.adjust("50 millis");
      assert.equal(offDispatches, dispatchesBeforeIdle);

      // Late timed-out friends_on arrives when cleanup_pending is already 0 -> must dispatch friends_off!
      helperFriendsState = "on";
      yield* Queue.offer(helperUpdates, {
        helper: friendsHelperBase({ enabled: true, state: "online", friends: { state: "on" } }),
        friendsSeq: 2,
      });
      yield* TestClock.adjust("50 millis");
      assert.equal(offDispatches, dispatchesBeforeIdle + 1);
      assert.equal(helperFriendsState, "off");

      // 3. Headscale unsupported -> cloudflared -> disable: stopEntrance accepts "unsupported" & clears cleanup_pending!
      helperFriendsState = "unsupported";
      pending = { forget: true, revision: 7 };
      yield* Queue.offer(removals, undefined);
      yield* TestClock.adjust("50 millis");
      assert.deepEqual(confirmedRevisions, [7]);
      assert.isUndefined(pending);
      assert.equal(cleanupStates.at(-1), "idle");

      yield* Fiber.interrupt(watcher);
      assert.isDefined(ThreadId.make("t"));
    }),
);

it("keeps Funnel generation intact across cloudflared token updates and guards address merges on empty RETURNING", () => {
  const gens = makeFriendsGenerations();
  const activeFunnel = gens.bumpFunnel();
  const activeCloudflared = gens.cloudflared();

  // Replacing or clearing a cloudflared token bumps ONLY cloudflaredGen, never invalidating active Funnel.
  gens.onTokenChanged();
  assert.isTrue(gens.isFunnelCurrent(activeFunnel));
  assert.isFalse(gens.isCloudflaredCurrent(activeCloudflared));

  // Switching provider / hostname bumps cloudflaredGen so delayed /ready callbacks are dropped.
  const nextCloudflared = gens.bumpCloudflared();
  assert.isTrue(gens.isCloudflaredCurrent(nextCloudflared));
  gens.bumpCloudflared();
  assert.isFalse(gens.isCloudflaredCurrent(nextCloudflared));

  // mergeNotedAddress preserves concurrent display-name renames and is a clean no-op on undefined RETURNING.
  const current = {
    name: "Renamed Alex",
    enabled: 1,
    cleanup_pending: 0,
    cleanup_revision: 0,
    provider: "tailscale_funnel" as const,
    public_name: "demo",
    custom_hostname: null,
    loopback_port: 7444,
    issued_address: "demo.example.ts.net",
    prior_address: null,
  };
  assert.strictEqual(mergeNotedAddress(current, undefined), current);
  assert.deepEqual(
    mergeNotedAddress(current, {
      issued_address: "demo-2.example.ts.net",
      prior_address: "demo.example.ts.net",
    }),
    {
      ...current,
      issued_address: "demo-2.example.ts.net",
      prior_address: "demo.example.ts.net",
    },
  );
});

// oxlint-disable effecttsgo/node-builtin-import -- openRoute and collapsed status_stream tests stand up real local sockets.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  AuthEnvironmentMaintainScope,
  AuthFilesystemReadScope,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  AuthPreviewOperateScope,
} from "@noli/contracts/auth";
import type { FriendEntrance } from "@noli/contracts/friends";
import { WS_METHODS } from "@noli/contracts/rpc";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";

import * as RpcAuthorization from "../auth/RpcAuthorization.ts";
import { followFriendsEntrance } from "../friends/Friends.ts";
import * as Mesh from "./Mesh.ts";
import * as MeshControl from "./MeshControl.ts";
import * as MeshControlTestkit from "./MeshControl.testkit.ts";
import * as MeshForward from "./MeshForward.ts";
import * as MeshHelper from "./MeshHelper.ts";
import * as MeshPaths from "./MeshPaths.ts";
import * as MeshPresence from "./MeshPresence.ts";
import * as MeshPresenceTestkit from "./MeshPresence.testkit.ts";
import * as MeshSessions from "./MeshSessions.ts";
import * as MeshSsh from "./MeshSsh.ts";

const SERVER = "c".repeat(64);
const PHONE = "d".repeat(64);

const pairing = (requestId: string, instanceId: string) => ({
  request_id: requestId,
  peer_id: `peer-${requestId}`,
  instance_id: instanceId,
  name: requestId,
  direction: "incoming" as const,
  code: "",
  state: "pending",
  expires_ms: 0,
  error: null,
});

const helperStatus: MeshControl.HelperStatus = {
  enabled: true,
  state: "online",
  auth_url: null,
  error: null,
  instance_id: "this-machine",
  name: "this-machine",
  // Discovery finds a server that listens; a phone only dials out and is never among the peers.
  peers: [
    { peer_id: "peer-server", instance_id: SERVER, name: "server", online: true, paired: false },
  ],
  servers: [],
  controllers: [
    {
      controller_id: "e".repeat(64),
      name: "Build box",
      created_ms: 0,
      generation: "f".repeat(64),
      request_id: "0".repeat(64),
      role: "control_fleet_sync",
    },
  ],
  pairings: [pairing("from-server", SERVER), pairing("from-phone", PHONE)],
};

const unreached = (name: string) => () => Effect.die(`${name} is not reached by these tests`);

/** Mesh's forwards, sessions and SSH aliases, which these tests never reach. */
const layerUnreached = Layer.mergeAll(
  MeshPresenceTestkit.layerTemp,
  MeshHelper.layerStopped,
  MeshHelper.layerVersion,
  Layer.succeed(
    MeshForward.MeshForward,
    MeshForward.MeshForward.of({ portFor: unreached("portFor"), close: () => Effect.void }),
  ),
  Layer.succeed(
    MeshSessions.MeshSessions,
    MeshSessions.MeshSessions.of({
      beforeRemoval: new Set(),
      tokenFor: unreached("tokenFor"),
      end: () => Effect.void,
    }),
  ),
  Layer.succeed(
    MeshSsh.MeshSsh,
    MeshSsh.MeshSsh.of({
      status: unreached("status")(),
      refresh: unreached("refresh")(),
      aliasFor: unreached("aliasFor"),
      prune: Effect.void,
      rewrite: Effect.void,
    }),
  ),
);

const withMesh = <A, E>(
  use: (
    mesh: Mesh.Mesh["Service"],
    sent: Ref.Ref<ReadonlyArray<MeshControl.HelperRequest>>,
  ) => Effect.Effect<A, E>,
) =>
  Effect.gen(function* () {
    const sent = yield* Ref.make<ReadonlyArray<MeshControl.HelperRequest>>([]);
    const mesh = yield* Mesh.Mesh.pipe(
      Effect.provide(
        Mesh.layer.pipe(
          Layer.provide(
            Layer.merge(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                request: (request) =>
                  Ref.update(sent, (all) => [...all, request]).pipe(Effect.as(null)),
              }),
              layerUnreached,
            ),
          ),
        ),
      ),
    );
    return yield* use(mesh, sent);
  });

const layerDialling = (
  dial: (options: MeshControl.DialOptions) => Effect.Effect<NodeNet.Socket>,
  portFor: MeshForward.MeshForward["Service"]["portFor"],
) =>
  Mesh.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        MeshControlTestkit.layer(Effect.succeed(helperStatus), {
          dial: (_id, options) => dial(options),
        }),
        MeshPresenceTestkit.layerTemp,
        MeshHelper.layerStopped,
        MeshHelper.layerVersion,
        Layer.succeed(
          MeshForward.MeshForward,
          MeshForward.MeshForward.of({
            portFor,
            close: () => Effect.void,
          }),
        ),
        Layer.succeed(
          MeshSessions.MeshSessions,
          MeshSessions.MeshSessions.of({
            beforeRemoval: new Set(),
            tokenFor: unreached("tokenFor"),
            end: () => Effect.void,
          }),
        ),
        Layer.succeed(
          MeshSsh.MeshSsh,
          MeshSsh.MeshSsh.of({
            status: unreached("status")(),
            refresh: unreached("refresh")(),
            aliasFor: unreached("aliasFor"),
            prune: Effect.void,
            rewrite: Effect.void,
          }),
        ),
      ),
    ),
  );

describe("Mesh roles", () => {
  it.effect("reports each controller's role from the helper", () =>
    withMesh((mesh) =>
      Effect.gen(function* () {
        const status = yield* mesh.status;
        expect(status.controllers.map((controller) => controller.role)).toEqual([
          "control_fleet_sync",
        ]);
      }),
    ),
  );

  it.effect("sends the role chosen at approval, and fleet sync only to a discovered server", () =>
    withMesh((mesh, sent) =>
      Effect.gen(function* () {
        yield* mesh.run({
          _tag: "approvePairing",
          requestId: "from-server",
          role: "control_fleet_sync",
        });
        const refused = yield* mesh
          .run({ _tag: "approvePairing", requestId: "from-phone", role: "control_fleet_sync" })
          .pipe(Effect.flip);
        expect(refused.reason).toBe("rejected");
        yield* mesh.run({ _tag: "approvePairing", requestId: "from-phone" });

        expect(yield* Ref.get(sent)).toEqual([
          { op: "pair_approve", request_id: "from-server", role: "control_fleet_sync" },
          { op: "pair_approve", request_id: "from-phone", role: "control" },
        ]);
      }),
    ),
  );

  it.effect("looks for a requester it had not found before deciding on fleet sync", () =>
    Effect.gen(function* () {
      const sent = yield* Ref.make<ReadonlyArray<MeshControl.HelperRequest>>([]);
      const control = yield* MeshControl.MeshControl.pipe(
        Effect.provide(
          MeshControlTestkit.layer(Effect.succeed({ ...helperStatus, peers: [] }), {
            // Looking finds the server.
            statusAfter: () => Effect.succeed(helperStatus),
            request: (request) =>
              Ref.update(sent, (all) => [...all, request]).pipe(Effect.as(null)),
          }),
        ),
      );
      yield* MeshControl.approvePairing(control, "from-server", "control_fleet_sync");
      expect(yield* Ref.get(sent)).toEqual([
        { op: "pair_approve", request_id: "from-server", role: "control_fleet_sync" },
      ]);
    }),
  );

  it.effect("changes a grant's role in place, fleet sync only for a discovered server", () =>
    Effect.gen(function* () {
      const sent = yield* Ref.make<ReadonlyArray<MeshControl.HelperRequest>>([]);
      const grant = (controllerId: string) => ({
        ...helperStatus.controllers[0]!,
        controller_id: controllerId,
        role: "control",
      });
      const control = yield* MeshControl.MeshControl.pipe(
        Effect.provide(
          MeshControlTestkit.layer(
            Effect.succeed({ ...helperStatus, controllers: [grant(SERVER), grant(PHONE)] }),
            {
              request: (request) =>
                Ref.update(sent, (all) => [...all, request]).pipe(Effect.as(null)),
            },
          ),
        ),
      );
      expect(yield* MeshControl.setControllerRole(control, PHONE, "control")).toBe(false);
      const refused = yield* MeshControl.setControllerRole(
        control,
        PHONE,
        "control_fleet_sync",
      ).pipe(Effect.flip);
      expect(refused._tag).toBe("MeshHelperRejectedError");
      const missing = yield* MeshControl.setControllerRole(control, "gone", "control").pipe(
        Effect.flip,
      );
      expect(missing._tag).toBe("MeshHelperRejectedError");
      expect(yield* MeshControl.setControllerRole(control, PHONE, "control_no_ssh")).toBe(true);
      expect(yield* MeshControl.setControllerRole(control, SERVER, "control_fleet_sync")).toBe(
        true,
      );
      expect(yield* Ref.get(sent)).toEqual([
        { op: "set_role", controller_id: PHONE, role: "control_no_ssh" },
        { op: "set_role", controller_id: SERVER, role: "control_fleet_sync" },
      ]);
    }),
  );
});

describe("Mesh refusals", () => {
  it("tells a chat-only grant's SSH refusal apart from a revoked pairing", () => {
    const chatOnly = MeshControl.toMeshError(
      MeshControl.helperRefusal("the paired server does not allow SSH for this device"),
    );
    expect(chatOnly.reason).toBe("chat_only");
    expect(chatOnly.detail).toBe("This machine allows chat only from this device.");
    expect(
      MeshControl.toMeshError(
        MeshControl.helperRefusal("the paired server refused this device; pair with it again"),
      ).reason,
    ).toBe("denied");
    expect(
      MeshControl.toMeshError(MeshControl.helperRefusal("active tunnel limit reached")),
    ).toMatchObject({ reason: "rejected", detail: "active tunnel limit reached" });
  });
});

describe("Mesh status push", () => {
  it.effect("follows the helper with one long poll, only while someone subscribes", () =>
    Effect.gen(function* () {
      const asked = yield* Ref.make<ReadonlyArray<number>>([]);
      const waiting = yield* Deferred.make<void>();
      const stopped = yield* Deferred.make<void>();
      const layer = Mesh.layer.pipe(
        Layer.provide(
          Layer.merge(
            MeshControlTestkit.layer(Effect.succeed(helperStatus), {
              statusWait: (afterSeq) =>
                Ref.update(asked, (all) => [...all, afterSeq]).pipe(
                  Effect.andThen(
                    afterSeq === 0
                      ? Effect.succeed({ seq: 3, status: helperStatus })
                      : Deferred.succeed(waiting, undefined).pipe(
                          Effect.andThen(Effect.never),
                          Effect.onInterrupt(() => Deferred.succeed(stopped, undefined)),
                        ),
                  ),
                ),
            }),
            layerUnreached,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const mesh = yield* Mesh.Mesh;
        // Nothing asks the helper before a client subscribes.
        expect(yield* Ref.get(asked)).toEqual([]);

        const delivered = yield* Deferred.make<string>();
        const subscriber = yield* mesh.statusChanges.pipe(
          Stream.runForEach((status) => Deferred.succeed(delivered, status.state)),
          Effect.forkChild,
        );
        expect(yield* Deferred.await(delivered)).toBe("online");
        yield* Deferred.await(waiting);
        // It asked once for the status, then waits for the next change after it.
        expect(yield* Ref.get(asked)).toEqual([0, 3]);

        yield* Fiber.interrupt(subscriber);
        yield* Deferred.await(stopped);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("publishes a request from a machine it had not found only after looking for it", () =>
    Effect.gen(function* () {
      const looks = yield* Ref.make(0);
      const layer = Mesh.layer.pipe(
        Layer.provide(
          Layer.merge(
            MeshControlTestkit.layer(Effect.succeed(helperStatus), {
              statusWait: (afterSeq) =>
                afterSeq === 0
                  ? Effect.succeed({ seq: 3, status: { ...helperStatus, peers: [] } })
                  : Effect.never,
              statusAfter: () =>
                Ref.update(looks, (count) => count + 1).pipe(Effect.as(helperStatus)),
            }),
            layerUnreached,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const mesh = yield* Mesh.Mesh;
        const { status } = yield* mesh.waitStatus(0);
        // What a client first sees already says whether approving may offer sharing.
        expect(status.peers.map((peer) => peer.instanceId)).toEqual([SERVER]);
        expect(yield* Ref.get(looks)).toBe(1);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("tells a subscriber why the helper stopped, once it has", () =>
    Effect.gen(function* () {
      const stopped = yield* Ref.make<string | null>(null);
      const seen = yield* Queue.unbounded<string | null>();
      const layer = Mesh.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            MeshControlTestkit.layer(Effect.fail(new MeshControl.MeshHelperUnavailableError({})), {
              statusWait: () => Effect.fail(new MeshControl.MeshHelperUnavailableError({})),
            }),
            layerUnreached,
            Layer.succeed(MeshHelper.MeshHelperStopped, stopped),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const mesh = yield* Mesh.Mesh;
        yield* mesh.statusChanges.pipe(
          Stream.runForEach((status) => Queue.offer(seen, status.error)),
          Effect.forkScoped,
        );
        expect(yield* Queue.take(seen)).toBeNull();
        yield* Ref.set(stopped, "It runs as administrator.");
        // The clock moves on until the next ask, whenever its delay began.
        const next = yield* Effect.raceFirst(
          Queue.take(seen),
          Effect.forever(TestClock.adjust("1 second").pipe(Effect.andThen(Effect.yieldNow))),
        );
        expect(next).toBe("It runs as administrator.");
        expect(yield* mesh.status).toMatchObject({
          available: false,
          error: "It runs as administrator.",
        });
        // Asked again and again, it is said once.
        yield* TestClock.adjust("1 minute");
        expect(yield* Queue.size(seen)).toBe(0);
      }).pipe(Effect.scoped, Effect.provide(layer));
    }),
  );

  it.effect(
    "rewrites SSH aliases at start, and prunes them whenever the paired servers change",
    () =>
      Effect.gen(function* () {
        const calls = yield* Ref.make<ReadonlyArray<string>>([]);
        const prunedTwice = yield* Deferred.make<void>();
        const record = (call: string) =>
          Ref.updateAndGet(calls, (all) => [...all, call]).pipe(
            Effect.flatMap((all) =>
              all.filter((entry) => entry === "prune").length === 2
                ? Deferred.succeed(prunedTwice, undefined)
                : Effect.void,
            ),
          );
        // No open request: one from a machine not found yet would make Mesh look for it.
        const unpaired = { ...helperStatus, pairings: [] };
        const paired = {
          ...unpaired,
          servers: [{ instance_id: SERVER, peer_id: "p", name: "s" }],
        };
        // The same servers twice, then the pairing gone.
        const answers = [paired, paired, unpaired];
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                statusWait: (afterSeq) =>
                  afterSeq < answers.length
                    ? Effect.succeed({ seq: afterSeq + 1, status: answers[afterSeq]! })
                    : Effect.never,
              }),
              MeshPresenceTestkit.layerTemp,
              MeshHelper.layerStopped,
              MeshHelper.layerVersion,
              Layer.succeed(
                MeshForward.MeshForward,
                MeshForward.MeshForward.of({
                  portFor: unreached("portFor"),
                  close: () => Effect.void,
                }),
              ),
              Layer.succeed(
                MeshSessions.MeshSessions,
                MeshSessions.MeshSessions.of({
                  beforeRemoval: new Set(),
                  tokenFor: unreached("tokenFor"),
                  end: () => Effect.void,
                }),
              ),
              Layer.succeed(
                MeshSsh.MeshSsh,
                MeshSsh.MeshSsh.of({
                  status: unreached("status")(),
                  refresh: unreached("refresh")(),
                  aliasFor: unreached("aliasFor"),
                  prune: record("prune"),
                  rewrite: record("rewrite"),
                }),
              ),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          const subscriber = yield* mesh.statusChanges.pipe(Stream.runDrain, Effect.forkChild);
          yield* Deferred.await(prunedTwice);
          yield* Fiber.interrupt(subscriber);
          expect((yield* Ref.get(calls)).toSorted()).toEqual(["prune", "prune", "rewrite"]);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "follows status_stream solely for helperChanges / friendsHelperChanges and stops on unsubscribe",
    () =>
      Effect.gen(function* () {
        const opened = yield* Ref.make(0);
        const closed = yield* Deferred.make<void>();
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.merge(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                statusStream: (options) =>
                  Stream.unwrap(
                    Effect.acquireRelease(
                      Ref.update(opened, (n) => n + 1),
                      () => Deferred.succeed(closed, undefined),
                    ).pipe(
                      Effect.as(
                        Stream.concat(
                          Stream.sync(() => {
                            const update = { seq: 1, status: helperStatus };
                            options?.onFrame?.(update);
                            return update;
                          }),
                          Stream.never,
                        ),
                      ),
                    ),
                  ),
              }),
              layerUnreached,
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          expect(yield* Ref.get(opened)).toBe(0);
          const got = yield* Deferred.make<string | null>();
          const sub = yield* mesh.helperChanges.pipe(
            Stream.runForEach((helper) => Deferred.succeed(got, helper?.state ?? null)),
            Effect.forkChild,
          );
          expect(yield* Deferred.await(got)).toBe("online");
          expect(yield* Ref.get(opened)).toBe(1);
          yield* Fiber.interrupt(sub);
          yield* Deferred.await(closed);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "suppresses identical reconnect snapshot for sole-follower waitStatus and projects public fields only",
    () =>
      Effect.gen(function* () {
        const opens = yield* Ref.make(0);
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.merge(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                statusStream: (options) =>
                  Stream.unwrap(
                    Ref.update(opens, (n) => n + 1).pipe(
                      Effect.as(
                        Stream.concat(
                          Stream.sync(() => {
                            const update = { seq: 5, status: helperStatus };
                            options?.onFrame?.(update);
                            return update;
                          }),
                          Stream.never,
                        ),
                      ),
                    ),
                  ),
              }),
              layerUnreached,
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          const first = yield* mesh.waitStatus(0);
          // Public projection must never leak raw `helper` or internal `friendsSeq`.
          expect(Object.keys(JSON.parse(JSON.stringify(first)) as object).toSorted()).toEqual([
            "generation",
            "seq",
            "status",
          ]);
          expect(first.seq).toBe(1);
          expect(first.generation).toBe(1);

          // Second sole-follower waitStatus reopens status_stream, receives the identical snapshot,
          // and must NOT return immediately — it waits until timeout.
          const secondFiber = yield* Effect.forkChild(mesh.waitStatus(first.seq));
          yield* TestClock.adjust("1 second");
          expect(yield* Ref.get(opens)).toBe(2);
          expect(secondFiber.pollUnsafe()).toBeUndefined();
          yield* TestClock.adjust("25 seconds");
          const second = yield* Fiber.join(secondFiber);
          expect(Object.keys(JSON.parse(JSON.stringify(second)) as object).toSorted()).toEqual([
            "generation",
            "seq",
            "status",
          ]);
          expect(second.seq).toBe(first.seq);
          expect(second.generation).toBe(first.generation);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "reconnects once on protocol error without bumping generation, and uses raw helper seq on statusWait fallback",
    () =>
      Effect.gen(function* () {
        const streamAttempts = yield* Ref.make(0);
        const waitAsked = yield* Ref.make<ReadonlyArray<number>>([]);
        const waitDone = yield* Deferred.make<void>();
        const updated = { ...helperStatus, name: "renamed" };
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.merge(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                statusStream: (options) =>
                  Stream.unwrap(
                    Ref.updateAndGet(streamAttempts, (n) => n + 1).pipe(
                      Effect.map(
                        (
                          attempt,
                        ): Stream.Stream<
                          MeshControl.HelperStatusUpdate,
                          MeshControl.MeshControlError
                        > => {
                          if (attempt === 1) {
                            return Stream.concat(
                              Stream.sync(() => {
                                const u = { seq: 1, status: helperStatus };
                                options?.onFrame?.(u);
                                return u;
                              }),
                              Stream.fail(new MeshControl.MeshHelperProtocolError({})),
                            );
                          }
                          if (attempt === 2) {
                            return Stream.concat(
                              Stream.sync(() => {
                                const u = { seq: 2, status: updated };
                                options?.onFrame?.(u);
                                return u;
                              }),
                              Stream.fail(MeshControl.helperRefusal("unknown control operation")),
                            );
                          }
                          return Stream.never;
                        },
                      ),
                    ),
                  ),
                statusWait: (afterSeq) =>
                  Ref.updateAndGet(waitAsked, (all) => [...all, afterSeq]).pipe(
                    Effect.flatMap((all) => {
                      if (all.length === 1) {
                        // Helper seq 10 diverges from server-monotonic publishedSeq (3).
                        return Effect.succeed({ seq: 10, status: { ...updated, name: "ten" } });
                      }
                      return Deferred.succeed(waitDone, undefined).pipe(
                        Effect.andThen(Effect.never),
                      );
                    }),
                  ),
              }),
              layerUnreached,
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          const seenAvailable: Array<boolean> = [];
          const sawTen = yield* Deferred.make<void>();
          // Keep one continuous follower alive across attempt 1 -> protocol error -> attempt 2 -> fallback.
          const sub = yield* mesh.statusChanges.pipe(
            Stream.runForEach((s) =>
              Effect.sync(() => void seenAvailable.push(s.available)).pipe(
                Effect.andThen(
                  s.name === "ten" ? Deferred.succeed(sawTen, undefined) : Effect.void,
                ),
              ),
            ),
            Effect.forkChild,
          );
          yield* Deferred.await(waitDone);
          yield* Deferred.await(sawTen);
          const afterFallback = yield* mesh.waitStatus(0);
          expect(yield* Ref.get(streamAttempts)).toBe(2);
          // Single protocol-error reconnect did not publish unavailable or bump generation.
          expect(seenAvailable.length).toBeGreaterThan(0);
          expect(seenAvailable.every((available) => available)).toBe(true);
          expect(afterFallback.generation).toBe(1);
          expect(afterFallback.status.name).toBe("ten");
          // statusWait received raw helper sequences (2 then 10), never publishedSeq.
          expect(yield* Ref.get(waitAsked)).toEqual([2, 10]);
          yield* Fiber.interrupt(sub);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect(
    "publishes unavailable and backs off exponentially on repeated snapshot-then-protocol-error streams",
    () =>
      Effect.gen(function* () {
        const streamAttempts = yield* Ref.make(0);
        const attempt3Started = yield* Deferred.make<void>();
        const attempt4Started = yield* Deferred.make<void>();
        const availabilities = yield* Queue.unbounded<boolean>();
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.merge(
              MeshControlTestkit.layer(Effect.succeed(helperStatus), {
                statusStream: (options) =>
                  Stream.unwrap(
                    Ref.updateAndGet(streamAttempts, (n) => n + 1).pipe(
                      Effect.tap((attempt) =>
                        attempt === 3
                          ? Deferred.succeed(attempt3Started, undefined)
                          : attempt === 4
                            ? Deferred.succeed(attempt4Started, undefined)
                            : Effect.void,
                      ),
                      Effect.as(
                        Stream.concat(
                          Stream.sync(() => {
                            const u = { seq: 1, status: { ...helperStatus, pairings: [] } };
                            options?.onFrame?.(u);
                            return u;
                          }),
                          Stream.fail(new MeshControl.MeshHelperProtocolError({})),
                        ),
                      ),
                    ),
                  ),
              }),
              layerUnreached,
            ),
          ),
        );
        const takeUntilUnavailable = Effect.gen(function* () {
          while (true) {
            if (!(yield* Queue.take(availabilities))) return;
          }
        });
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          const sub = yield* mesh.statusChanges.pipe(
            Stream.runForEach((s) => Queue.offer(availabilities, s.available)),
            Effect.forkChild,
          );
          // Attempt 1 gets 1 immediate grace reconnect; attempt 2 fails after only 1 frame (snapshot)
          // and must publish unavailable + enter 100ms backoff rather than spinning immediately.
          yield* takeUntilUnavailable;
          expect(yield* Ref.get(streamAttempts)).toBe(2);
          yield* TestClock.adjust("50 millis");
          expect(yield* Ref.get(streamAttempts)).toBe(2);
          yield* TestClock.adjust("50 millis");
          yield* Deferred.await(attempt3Started);
          expect(yield* Ref.get(streamAttempts)).toBe(3);

          // Attempt 3 also fails after 1 snapshot: backoff must double to 200ms (not reset to 100ms).
          yield* takeUntilUnavailable;
          yield* TestClock.adjust("150 millis");
          expect(yield* Ref.get(streamAttempts)).toBe(3);
          yield* TestClock.adjust("50 millis");
          yield* Deferred.await(attempt4Started);
          expect(yield* Ref.get(streamAttempts)).toBe(4);
          yield* Fiber.interrupt(sub);
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("discards stale discover results when a newer stream frame arrives via onFrame", () =>
    Effect.gen(function* () {
      const discoverStarted = yield* Deferred.make<void>();
      const releaseDiscover = yield* Deferred.make<void>();
      const streamReady = yield* Deferred.make<void>();
      const unfound = { ...helperStatus, peers: [] };
      const newer = { ...helperStatus, name: "newer-frame", pairings: [] };
      let pushFrame: ((u: MeshControl.HelperStatusUpdate) => void) | undefined;
      const layer = Mesh.layer.pipe(
        Layer.provide(
          Layer.merge(
            MeshControlTestkit.layer(Effect.succeed(helperStatus), {
              statusStream: (options) =>
                Stream.callback<MeshControl.HelperStatusUpdate, MeshControl.MeshControlError>(
                  (queue) =>
                    Effect.sync(() => {
                      pushFrame = (u) => {
                        options?.onFrame?.(u);
                        Queue.offerUnsafe(queue, u);
                      };
                      pushFrame({ seq: 1, status: unfound });
                      Deferred.doneUnsafe(streamReady, Effect.void);
                    }),
                  { bufferSize: 1, strategy: "sliding" },
                ),
              statusAfter: () =>
                Deferred.succeed(discoverStarted, undefined).pipe(
                  Effect.andThen(Deferred.await(releaseDiscover)),
                  Effect.as({ ...helperStatus, name: "stale-discover" }),
                ),
            }),
            layerUnreached,
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const mesh = yield* Mesh.Mesh;
        const names = yield* Queue.unbounded<string>();
        const sub = yield* mesh.statusChanges.pipe(
          Stream.runForEach((s) => Queue.offer(names, s.name)),
          Effect.forkChild,
        );
        yield* Deferred.await(streamReady);
        yield* Deferred.await(discoverStarted);
        // Push seq 2 independently while seq 1 is blocked inside `discover`, matching real sockets.
        pushFrame!({ seq: 2, status: newer });
        yield* Deferred.succeed(releaseDiscover, undefined);
        expect(yield* Queue.take(names)).toBe("newer-frame");
        yield* Fiber.interrupt(sub);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.live(
    "announces each look once, one at a time and the newest last, to a server that takes one",
    () =>
      Effect.gen(function* () {
        const looks: Array<string> = [];
        const answers: Array<(status?: string) => void> = [];
        const arrived = yield* Queue.unbounded<string>();
        const opening = yield* Queue.unbounded<() => void>();
        let takesLook = false;
        let holdGrant = false;
        const server = NodeNet.createServer((socket) => {
          // The client may drop the stream with an answer unread.
          socket.on("error", () => {});
          let request = "";
          socket.on("data", (chunk) => {
            request += chunk.toString("utf8");
            // Headers and body may arrive apart.
            const head = request.indexOf("\r\n\r\n");
            const length = Number(/content-length: (\d+)/i.exec(request)?.[1] ?? "0");
            if (head < 0 || request.length < head + 4 + length) return;
            const reply = (status: string, body: string) =>
              socket.end(
                `HTTP/1.1 ${status}\r\ncontent-length: ${Buffer.byteLength(body)}\r\nconnection: close\r\n\r\n${body}`,
              );
            if (request.startsWith("POST /api/mesh/session")) {
              const grant = JSON.stringify({
                bearerToken: "t",
                ...(takesLook ? { machineLook: true } : {}),
              });
              if (holdGrant) Queue.offerUnsafe(opening, () => reply("200 OK", grant));
              else reply("200 OK", grant);
              return;
            }
            const body = request.slice(head + 4);
            looks.push(body);
            answers.push((status = "204 No Content") => reply(status, ""));
            Queue.offerUnsafe(arrived, body);
          });
        });
        yield* Effect.acquireRelease(
          Effect.callback<void>((resume) => {
            server.listen(0, "127.0.0.1", () => resume(Effect.void));
          }),
          () => Effect.sync(() => server.close()),
        );
        const { port } = server.address() as NodeNet.AddressInfo;
        const dial = () =>
          Effect.callback<NodeNet.Socket>((resume) => {
            const socket = NodeNet.createConnection(port, "127.0.0.1");
            socket.once("connect", () => {
              socket.pause();
              resume(Effect.succeed(socket));
            });
          });
        const shown = (icon: string) => ({ kind: "laptop" as const, look: { icon, badge: null } });
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          yield* mesh.openRoute(SERVER, shown("thinkpad"));
          yield* mesh.announceLook(shown("rack").look);
          expect(looks).toEqual([]);

          // The look changes while the route opens: the one read before it is never sent.
          takesLook = true;
          holdGrant = true;
          const route = yield* mesh.openRoute(SERVER, shown("rack")).pipe(Effect.forkChild);
          const grant = yield* Queue.take(opening);
          yield* mesh.announceLook(shown("nas").look);
          grant();
          yield* Fiber.join(route);
          expect(yield* Queue.take(arrived)).toContain("nas");

          // Both land while the first is unanswered: only the newest follows it.
          yield* mesh.announceLook(shown("tower").look);
          yield* mesh.announceLook(shown("cat").look);
          expect(looks).toHaveLength(1);
          answers[0]!();
          expect(yield* Queue.take(arrived)).toContain("cat");
          answers[1]!();

          // A route reopened with nothing new sends nothing: the next look to arrive is the change.
          holdGrant = false;
          yield* mesh.openRoute(SERVER, shown("cat"));
          yield* mesh.announceLook(shown("dog").look);
          expect(yield* Queue.take(arrived)).toContain("dog");
          answers[2]!();

          // A look whose answer failed may have landed, so going back to the one before is sent.
          yield* mesh.announceLook(shown("fox").look);
          expect(yield* Queue.take(arrived)).toContain("fox");
          yield* mesh.announceLook(shown("dog").look);
          answers[3]!("500 Internal Server Error");
          expect(yield* Queue.take(arrived)).toContain("dog");
          answers[4]!();
          expect(looks).toHaveLength(5);
        }).pipe(Effect.provide(layerDialling(dial, () => Effect.succeed(1))));
      }).pipe(Effect.scoped),
  );

  it.live(
    "openRoute decodes session before opening a forward port, maps forward errors, and post forwards lane",
    () =>
      Effect.gen(function* () {
        let requests = 0;
        const grantBody = JSON.stringify({ bearerToken: "session-token" });
        const server = NodeNet.createServer((socket) => {
          // The client may drop the stream with an answer unread.
          socket.on("error", () => {});
          socket.once("data", () => {
            requests += 1;
            const body = requests === 1 ? "bad" : grantBody;
            socket.end(
              `HTTP/1.1 200 OK\r\ncontent-length: ${Buffer.byteLength(body)}\r\nconnection: close\r\n\r\n${body}`,
            );
          });
        });
        yield* Effect.acquireRelease(
          Effect.callback<number>((resume) => {
            server.listen(0, "127.0.0.1", () =>
              resume(Effect.succeed((server.address() as NodeNet.AddressInfo).port)),
            );
          }),
          () => Effect.sync(() => server.close()),
        );
        const port = (server.address() as NodeNet.AddressInfo).port;
        const forwardCalls = yield* Ref.make(0);
        const dialOptions = yield* Ref.make<ReadonlyArray<MeshControl.DialOptions>>([]);
        const dialSocket = (options: MeshControl.DialOptions) =>
          Ref.update(dialOptions, (all) => [...all, options]).pipe(
            Effect.andThen(
              Effect.callback<NodeNet.Socket>((resume) => {
                const socket = NodeNet.createConnection(port, "127.0.0.1");
                socket.once("connect", () => {
                  socket.pause();
                  resume(Effect.succeed(socket));
                });
              }),
            ),
          );
        const layer = layerDialling(dialSocket, () =>
          Ref.update(forwardCalls, (n) => n + 1).pipe(
            Effect.andThen(
              Effect.fail(new MeshControl.MeshHelperRejectedError({ detail: "restart required" })),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          // Malformed 200 session body must fail before forward.portFor is called.
          const badRoute = yield* mesh.openRoute(SERVER).pipe(Effect.flip);
          expect(badRoute.reason).toBe("protocol");
          expect(yield* Ref.get(forwardCalls)).toBe(0);
          // Valid 200 session reaches forward.portFor and maps MeshControl errors into MeshError.
          const rejectedForward = yield* mesh.openRoute(SERVER).pipe(Effect.flip);
          expect(rejectedForward.reason).toBe("rejected");
          expect(rejectedForward.detail).toBe("restart required");
          expect(yield* Ref.get(forwardCalls)).toBe(1);
          // Mesh.post propagates explicit bulk lane.
          yield* mesh.post(
            SERVER,
            "/api/fleet/replica",
            "{}",
            { responseBytes: 1024, timeout: "5 seconds" },
            "bulk",
          );
          expect(yield* Ref.get(dialOptions)).toEqual([
            { forwarded: false, lane: "control" },
            { forwarded: false, lane: "control" },
            { forwarded: false, lane: "bulk" },
          ]);
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.scoped),
  );

  it.live(
    "preserves a collapsed starting -> off burst in one socket read through real status_stream to Friends",
    () =>
      Effect.gen(function* () {
        const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-friends-burst-"));
        const sock = NodePath.join(directory, "mesh.sock");
        let streamSocket: NodeNet.Socket | undefined;
        let friendsOnCount = 0;
        const firstFriendsOnInFlight = yield* Deferred.make<void>();
        const secondFriendsOnDone = yield* Deferred.make<void>();
        let resolveFirstFriendsOn: (() => void) | undefined;

        const line = (payload: unknown) => `${JSON.stringify(payload)}\n`;
        const offStatus: MeshControl.HelperStatus = {
          ...helperStatus,
          pairings: [],
          friends: { state: "off" },
        };

        const server = NodeNet.createServer((socket) => {
          // The client may drop the stream with an answer unread.
          socket.on("error", () => {});
          let buffer = "";
          socket.on("data", (chunk) => {
            buffer += chunk.toString("utf8");
            const nl = buffer.indexOf("\n");
            if (nl < 0) return;
            const req = JSON.parse(buffer.slice(0, nl)) as { readonly op: string };
            if (req.op === "status_stream") {
              streamSocket = socket;
              socket.write(
                line({ ok: true, value: { type: "snapshot", seq: 1, status: offStatus } }),
              );
              return;
            }
            if (req.op === "friends_on") {
              friendsOnCount += 1;
              if (friendsOnCount === 1) {
                resolveFirstFriendsOn = () => socket.end(line({ ok: true, value: offStatus }));
                Deferred.doneUnsafe(firstFriendsOnInFlight, Exit.void);
                return;
              }
              socket.end(
                line({
                  ok: true,
                  value: { ...offStatus, friends: { state: "on", address: "demo.example.ts.net" } },
                }),
              );
              Deferred.doneUnsafe(secondFriendsOnDone, Exit.void);
              return;
            }
            socket.end(line({ ok: true, value: offStatus }));
          });
        });

        yield* Effect.acquireRelease(
          Effect.callback<void>((resume) => {
            server.listen(sock, () => resume(Effect.void));
          }),
          () =>
            Effect.sync(() => {
              server.close();
              NodeFS.rmSync(directory, { recursive: true, force: true });
            }),
        );

        const controlLayer = MeshControl.layer.pipe(
          Layer.provide(
            Layer.succeed(
              MeshPaths.MeshPaths,
              MeshPaths.MeshPaths.of({ stateDir: directory, controlPath: sock, ingressPath: "" }),
            ),
          ),
        );
        const layer = Mesh.layer.pipe(
          Layer.provideMerge(controlLayer),
          Layer.provide(layerUnreached),
        );

        yield* Effect.gen(function* () {
          const control = yield* MeshControl.MeshControl;
          const mesh = yield* Mesh.Mesh;
          const entrance = yield* SubscriptionRef.make<FriendEntrance>({ state: "starting" });
          const fiber = yield* followFriendsEntrance({
            control,
            friendsHelperChanges: mesh.friendsHelperChanges,
            publicName: "demo",
            initialLoginRequested: false,
            isEnabled: () => true,
            setEntrance: (next) => SubscriptionRef.set(entrance, next),
            show: (slice) =>
              SubscriptionRef.set(entrance, slice.friends ?? ({ state: "unavailable" } as const)),
          }).pipe(Effect.forkChild);

          yield* Deferred.await(firstFriendsOnInFlight);
          // Write both `starting` and `off` deltas in ONE socket.write while `friends_on` #1 is
          // unresolved: MeshControl.statusStream's sliding(1) drops `starting`, yet pre-buffer
          // `friendsTransitionSeq` survives so Friends re-arms instead of sticking in `off`.
          streamSocket!.write(
            line({
              ok: true,
              value: {
                type: "delta",
                seq: 2,
                base_seq: 1,
                changes: { friends: { state: "starting" } },
              },
            }) +
              line({
                ok: true,
                value: {
                  type: "delta",
                  seq: 3,
                  base_seq: 2,
                  changes: { friends: { state: "off" } },
                },
              }),
          );
          yield* mesh.friendsHelperChanges.pipe(
            Stream.filter((update) => update.friendsSeq >= 3),
            Stream.runHead,
          );
          resolveFirstFriendsOn!();
          yield* Deferred.await(secondFriendsOnDone);
          expect(friendsOnCount).toBe(2);
          yield* Fiber.interrupt(fiber);
        }).pipe(Effect.provide(layer));
      }).pipe(Effect.scoped),
  );
});

describe("Mesh chat-only grants", () => {
  it("leave out terminals, files, previews and updates, which full control keeps", () => {
    const chatOnly = MeshSessions.meshControllerScopes("control_no_ssh");
    const full = MeshSessions.meshControllerScopes("control");
    for (const method of [
      WS_METHODS.terminalOpen,
      WS_METHODS.terminalWrite,
      WS_METHODS.terminalObserve,
    ]) {
      const scope = RpcAuthorization.requiredScopeForRpcMethod(method);
      expect(chatOnly).not.toContain(scope);
      expect(full).toContain(scope);
    }
    for (const scope of [
      AuthFilesystemReadScope,
      AuthFilesystemWriteScope,
      AuthPreviewOperateScope,
      AuthEnvironmentMaintainScope,
    ]) {
      expect(chatOnly).not.toContain(scope);
    }
    expect(chatOnly).toContain(AuthOrchestrationOperateScope);
    // A role this build does not know is never granted more than chat.
    expect(MeshSessions.meshControllerScopes("control_future")).toEqual(chatOnly);
  });
});

describe("Mesh IPC 9 commands and Friends projection", () => {
  it.effect(
    "reconnects LAN-only without Tailscale login, gates IPC 9 ops on IPC 8, and validates auth keys/control URLs",
    () =>
      Effect.gen(function* () {
        const lanOnlyStatus: MeshControl.HelperStatus = {
          ...helperStatus,
          ipc_version: 9,
          enabled: false,
          state: "disabled",
          tailscale: {
            enabled: false,
            state: "disabled",
            auth_url: null,
            error: null,
          },
          lan: {
            enabled: true,
            state: "disabled",
            error: null,
          },
          peers: [
            {
              peer_id: "",
              instance_id: SERVER,
              name: "lan-server",
              online: true,
              paired: false,
              transports: ["lan"],
            },
          ],
        };

        const sent = yield* Ref.make<ReadonlyArray<MeshControl.HelperRequest>>([]);
        const pairTargets = yield* Ref.make<ReadonlyArray<unknown>>([]);
        const meshIpc9 = yield* Mesh.Mesh.pipe(
          Effect.provide(
            Mesh.layer.pipe(
              Layer.provide(
                MeshControlTestkit.layer(Effect.succeed(lanOnlyStatus), {
                  request: (req) =>
                    Ref.update(sent, (items) => [...items, req]).pipe(
                      Effect.andThen(
                        req.op === "enable"
                          ? Effect.fail(MeshControl.helperRefusal("unknown control operation"))
                          : Effect.succeed(null),
                      ),
                    ),
                  startPairing: (target) =>
                    Ref.update(pairTargets, (items) => [...items, target]).pipe(
                      Effect.as(pairing("lan-pair", SERVER)),
                    ),
                }),
              ),
              Layer.provide(layerUnreached),
            ),
          ),
        );

        // LAN-only reconnect tries `enable` and falls back to `lan_set_enabled: true` — never `login`.
        yield* meshIpc9.run({ _tag: "connect" });
        yield* meshIpc9.run({ _tag: "signInTailscale" });
        yield* meshIpc9.run({ _tag: "startPairing", instanceId: SERVER });
        yield* meshIpc9.run({
          _tag: "setControlServer",
          controlUrl: "https://headscale.example.com:443/",
        });
        yield* meshIpc9.run({
          _tag: "enableWithAuthKey",
          authKey: Redacted.make("tskey-auth-valid123"),
        });

        const ops = yield* Ref.get(sent);
        expect(ops).toEqual([
          { op: "enable" },
          { op: "lan_set_enabled", enabled: true },
          { op: "login" },
          { op: "set_control_server", control_url: "https://headscale.example.com" },
          { op: "enable_with_auth_key", auth_key: "tskey-auth-valid123" },
        ]);
        expect(yield* Ref.get(pairTargets)).toEqual([{ instanceId: SERVER }]);

        // Rejects OAuth client secrets and loopback control URLs.
        const badKey = yield* meshIpc9
          .run({
            _tag: "enableWithAuthKey",
            authKey: Redacted.make("tskey-client-not-allowed"),
          })
          .pipe(Effect.flip);
        expect(badKey.reason).toBe("rejected");
        const badUrl = yield* meshIpc9
          .run({ _tag: "setControlServer", controlUrl: "https://127.0.0.1:8443" })
          .pipe(Effect.flip);
        expect(badUrl.reason).toBe("rejected");

        // On IPC 8, IPC 9-only commands fail cleanly with an update refusal.
        const meshIpc8 = yield* Mesh.Mesh.pipe(
          Effect.provide(
            Mesh.layer.pipe(
              Layer.provide(MeshControlTestkit.layer(Effect.succeed(helperStatus))),
              Layer.provide(layerUnreached),
            ),
          ),
        );
        const refusedOnV8 = yield* meshIpc8
          .run({ _tag: "setLanEnabled", enabled: true })
          .pipe(Effect.flip);
        expect(refusedOnV8.reason).toBe("rejected");
        expect(refusedOnV8.detail).toContain("Update Noli Mesh");
      }),
  );

  it("projects Tailscale-specific Friends slice on IPC 9 even while LAN is online", () => {
    const lanOnlineTsOff: MeshControl.HelperStatus = {
      ...helperStatus,
      ipc_version: 9,
      enabled: true,
      state: "online",
      auth_url: null,
      tailscale: {
        enabled: false,
        state: "disabled",
        control_url: "",
        auth_url: null,
        error: null,
      },
      lan: {
        enabled: true,
        state: "online",
        port: 7443,
        error: null,
      },
      friends: { state: "unsupported" },
    };
    expect(Mesh.projectFriendsSlice(lanOnlineTsOff)).toEqual({
      ipc9: true,
      enabled: false,
      state: "disabled",
      controlUrl: "",
      auth_url: null,
      friends: { state: "unsupported" },
    });

    const lanOnlineTsNeedsLogin: MeshControl.HelperStatus = {
      ...lanOnlineTsOff,
      tailscale: {
        enabled: true,
        state: "needs_login",
        control_url: "https://headscale.example.com",
        auth_url: "https://headscale.example.com/register/abc",
        error: null,
      },
    };
    expect(Mesh.projectFriendsSlice(lanOnlineTsNeedsLogin)).toEqual({
      ipc9: true,
      enabled: true,
      state: "needs_login",
      controlUrl: "https://headscale.example.com",
      auth_url: "https://headscale.example.com/register/abc",
      friends: { state: "unsupported" },
    });
  });

  it.effect(
    "auto-trusts safe private current networks on 1-tap setLanEnabled while skipping public and virtual-router networks",
    () =>
      Effect.gen(function* () {
        const sent = yield* Ref.make<Array<MeshControl.HelperRequest>>([]);
        const baseIpc9: MeshControl.HelperStatus = {
          ...helperStatus,
          ipc_version: 9,
          enabled: false,
          state: "disabled",
          tailscale: {
            enabled: false,
            state: "disabled",
            control_url: "",
            auth_url: null,
            error: null,
          },
          lan: { enabled: false, state: "disabled", error: null },
        };
        const detectedStatus: MeshControl.HelperStatus = {
          ...baseIpc9,
          enabled: true,
          state: "suspended_unrecognized",
          lan: {
            enabled: true,
            state: "suspended_unrecognized",
            current_networks: [
              {
                id: "a".repeat(64),
                iface_name: "en0",
                subnet: "192.168.10.0/24",
                gateway_ip: "192.168.10.1",
                trusted: false,
                eligible: false,
              },
              {
                id: "b".repeat(64),
                iface_name: "Wi-Fi",
                subnet: "10.0.0.0/24",
                gateway_ip: "10.0.0.1",
                win_category: "public",
                trusted: false,
                eligible: false,
              },
              {
                id: "c".repeat(64),
                iface_name: "eth1",
                subnet: "172.16.0.0/24",
                gateway_ip: "172.16.0.1",
                virtual_router: true,
                trusted: false,
                eligible: false,
              },
            ],
            error: null,
          },
        };
        const onlineStatus: MeshControl.HelperStatus = {
          ...detectedStatus,
          state: "online",
          lan: {
            ...detectedStatus.lan!,
            state: "online",
            port: 7443,
            trusted_networks: [
              {
                id: "a".repeat(64),
                label: "192.168.10.0/24",
                subnet: "192.168.10.0/24",
                added_ms: 1,
              },
            ],
          },
        };
        let current = baseIpc9;
        const mesh = yield* Mesh.Mesh.pipe(
          Effect.provide(
            Mesh.layer.pipe(
              Layer.provide(
                MeshControlTestkit.layer(
                  Effect.sync(() => current),
                  {
                    statusAfter: (req) =>
                      Ref.update(sent, (list) => [...list, req]).pipe(
                        Effect.map(() => {
                          if (req.op === "lan_set_enabled") current = detectedStatus;
                          if (req.op === "lan_trust_network") current = onlineStatus;
                          return current;
                        }),
                      ),
                    statusWait: () => Effect.succeed({ seq: 0, status: null }),
                  },
                ),
              ),
              Layer.provide(layerUnreached),
            ),
          ),
        );

        const after = yield* mesh.run({
          _tag: "setLanEnabled",
          enabled: true,
          trustCurrentNetwork: true,
        });
        expect(after.lan?.state).toBe("online");
        expect(yield* Ref.get(sent)).toEqual([
          { op: "lan_set_enabled", enabled: true },
          { op: "lan_trust_network", network_id: "a".repeat(64), label: "192.168.10.0/24" },
        ]);
      }),
  );

  it.effect("surfaces MeshHelperVersion on MeshStatus and pushes live updates to subscribers", () =>
    Effect.gen(function* () {
      const version = yield* SubscriptionRef.make<string | null>(null);
      const layer = Mesh.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            MeshControlTestkit.layer(Effect.succeed(helperStatus), {
              statusWait: (afterSeq) =>
                afterSeq === 0 ? Effect.succeed({ seq: 1, status: helperStatus }) : Effect.never,
            }),
            layerUnreached,
            Layer.succeed(MeshHelper.MeshHelperVersion, version),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const mesh = yield* Mesh.Mesh;
        const first = yield* mesh.waitStatus(0);
        expect(first.status.coreVersion).toBeUndefined();

        const nextFiber = yield* Effect.forkChild(mesh.waitStatus(first.seq));
        yield* SubscriptionRef.set(version, "0.2.5");
        const updated = yield* Fiber.join(nextFiber);
        expect(updated.status.coreVersion).toBe("0.2.5");
        expect((yield* mesh.status).coreVersion).toBe("0.2.5");

        const clearedFiber = yield* Effect.forkChild(mesh.waitStatus(updated.seq));
        yield* SubscriptionRef.set(version, null);
        const cleared = yield* Fiber.join(clearedFiber);
        expect(cleared.status.coreVersion).toBeUndefined();
        expect((yield* mesh.status).coreVersion).toBeUndefined();
      }).pipe(Effect.scoped, Effect.provide(layer));
    }),
  );

  it.effect(
    "preserves a MeshHelperVersion update that arrives while presence.discovered is in flight",
    () =>
      Effect.gen(function* () {
        const version = yield* SubscriptionRef.make<string | null>(null);
        const discoveredEntered = yield* Deferred.make<void>();
        const releaseDiscovered = yield* Deferred.make<void>();
        const pausedPresence = Layer.effect(
          MeshPresence.MeshPresence,
          Effect.map(MeshPresence.MeshPresence, (base) =>
            MeshPresence.MeshPresence.of({
              ...base,
              discovered: (status, fresh) =>
                Deferred.succeed(discoveredEntered, undefined).pipe(
                  Effect.andThen(Deferred.await(releaseDiscovered)),
                  Effect.andThen(base.discovered(status, fresh)),
                ),
            }),
          ),
        ).pipe(Layer.provide(MeshPresenceTestkit.layerTemp));
        const unpaired = { ...helperStatus, pairings: [] };
        const layer = Mesh.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              MeshControlTestkit.layer(Effect.succeed(unpaired), {
                statusWait: (afterSeq) =>
                  afterSeq === 0 ? Effect.succeed({ seq: 1, status: unpaired }) : Effect.never,
              }),
              layerUnreached,
              pausedPresence,
              Layer.succeed(MeshHelper.MeshHelperVersion, version),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const mesh = yield* Mesh.Mesh;
          const waitFiber = yield* Effect.forkChild(mesh.waitStatus(0));
          yield* Deferred.await(discoveredEntered);
          // Version arrives after `presence.discovered` began and before `publish` commits `latest`.
          yield* SubscriptionRef.set(version, "0.2.5");
          yield* Deferred.succeed(releaseDiscovered, undefined);
          const first = yield* Fiber.join(waitFiber);
          expect(first.status.coreVersion).toBe("0.2.5");
        }).pipe(Effect.scoped, Effect.provide(layer));
      }),
  );
});

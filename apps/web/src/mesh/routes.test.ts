import {
  BearerConnectionCredential,
  BearerConnectionProfile,
  BearerConnectionRegistration,
  BearerConnectionTarget,
} from "@noli/client-runtime/connection";
import { EnvironmentId } from "@noli/contracts/baseSchemas";
import { MeshError, type MeshStatus, type MeshStatusUpdate } from "@noli/contracts/mesh";
import { describe, expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import type { LaunchMeshServers } from "./launch.logic";
import { makeMeshRouteFollower, type MeshRouteSource } from "./routes";

// What the helper reports: at load every paired server reads offline until discovery reaches it.
const helperStatus = (
  seq: number,
  {
    online = false,
    state = "online",
    available = true,
    generation,
  }: {
    readonly online?: boolean;
    readonly state?: string;
    readonly available?: boolean;
    readonly generation?: number;
  },
  ...instanceIds: ReadonlyArray<string>
): MeshStatusUpdate => ({
  seq,
  ...(generation === undefined ? {} : { generation }),
  status: {
    available,
    enabled: available,
    state: available ? state : "unavailable",
    authUrl: null,
    error: null,
    instanceId: available ? "this-machine" : "",
    name: available ? "This machine" : "",
    peers: available
      ? instanceIds.map((instanceId) => ({
          peerId: `peer-${instanceId}`,
          instanceId,
          name: instanceId,
          online,
          paired: true,
        }))
      : [],
    servers: available
      ? instanceIds.map((instanceId) => ({
          instanceId,
          peerId: `peer-${instanceId}`,
          name: instanceId,
        }))
      : [],
    controllers: [],
    pairings: [],
  } satisfies MeshStatus,
});
const statusAtLoad = (...instanceIds: ReadonlyArray<string>) => helperStatus(1, {}, ...instanceIds);

const opened = (instanceId: string) => ({
  registration: new BearerConnectionRegistration({
    target: new BearerConnectionTarget({
      environmentId: EnvironmentId.make(`environment-${instanceId}`),
      label: instanceId,
      connectionId: `mesh:${instanceId}`,
    }),
    profile: new BearerConnectionProfile({
      connectionId: `mesh:${instanceId}`,
      environmentId: EnvironmentId.make(`environment-${instanceId}`),
      label: instanceId,
      httpBaseUrl: "http://127.0.0.1:4001/",
      wsBaseUrl: "ws://127.0.0.1:4001/",
    }),
    credential: new BearerConnectionCredential({ token: "session" }),
  }),
  alwaysOn: undefined,
});

const notInNetmapYet = new MeshError({ reason: "unavailable", detail: "not in the netmap yet" });

/** A helper whose status answers come from `updates`, and which records when each server is dialled. */
const fakeHelper = Effect.fnUntraced(function* (
  open: (instanceId: string, attempt: number) => ReturnType<MeshRouteSource["open"]>,
  launch: LaunchMeshServers = {},
) {
  const updates = yield* Queue.unbounded<MeshStatusUpdate>();
  const dials = yield* Queue.unbounded<string>();
  const dialledAt = new Map<string, Array<number>>();
  const state = { launch };
  const follower = yield* makeMeshRouteFollower({
    waitStatus: () => Queue.take(updates),
    open: (server) =>
      Effect.gen(function* () {
        const times = dialledAt.get(server.instanceId) ?? [];
        dialledAt.set(server.instanceId, [...times, yield* Clock.currentTimeMillis]);
        yield* Queue.offer(dials, server.instanceId);
        return yield* open(server.instanceId, times.length);
      }),
    updateLaunchServers: (update) => Effect.sync(() => (state.launch = update(state.launch))),
  });
  const routed = (instanceId: string) =>
    follower.changes.pipe(
      Stream.mapEffect(() => follower.registrations),
      Stream.filter((registrations) =>
        registrations.some(
          (registration) => registration.target.connectionId === `mesh:${instanceId}`,
        ),
      ),
      Stream.runHead,
    );
  return { updates, dials, dialledAt, state, follower, routed };
});

describe("Mesh route follower", () => {
  it.effect("dials a server the helper lists offline as soon as the helper comes online", () =>
    Effect.gen(function* () {
      const helper = yield* fakeHelper((instanceId, attempt) =>
        attempt < 2 ? Effect.fail(notInNetmapYet) : Effect.succeed(opened(instanceId)),
      );
      yield* Queue.offer(helper.updates, statusAtLoad("box"));
      yield* Queue.take(helper.dials);
      yield* TestClock.adjust("1 minute");

      yield* helper.routed("box");
      expect(helper.dialledAt.get("box")).toEqual([0, 250, 750]);
      expect(helper.state.launch).toEqual({ box: {} });
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("does not let a server whose dial hangs hold another's route", () =>
    Effect.gen(function* () {
      const helper = yield* fakeHelper((instanceId) =>
        instanceId === "asleep" ? Effect.never : Effect.succeed(opened(instanceId)),
      );
      yield* Queue.offer(helper.updates, statusAtLoad("asleep", "box"));

      yield* helper.routed("box");
      expect((yield* helper.follower.registrations).map((r) => r.target.connectionId)).toEqual([
        "mesh:box",
      ]);
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("stops retrying at the burst's deadline, and at once for a server that refused", () =>
    Effect.gen(function* () {
      const helper = yield* fakeHelper(
        (instanceId) =>
          Effect.fail(
            instanceId === "revoked"
              ? new MeshError({ reason: "denied", detail: "pair with it again" })
              : notInNetmapYet,
          ),
        { off: {}, revoked: {} },
      );
      yield* Queue.offer(helper.updates, statusAtLoad("off", "revoked"));
      yield* Queue.take(helper.dials);
      yield* TestClock.adjust("1 minute");
      // Nothing runs on a timer once the burst is over: the next attempt waits for a status.
      yield* TestClock.adjust("10 minutes");

      expect(helper.dialledAt.get("off")).toEqual([0, 250, 750, 1_750, 3_750, 7_750]);
      expect(helper.dialledAt.get("revoked")).toEqual([0]);
      // Neither holds the next launch's splash.
      expect(helper.state.launch).toEqual({});
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("dials a waiting server again as soon as the helper lists it online", () =>
    Effect.gen(function* () {
      const helper = yield* fakeHelper((instanceId, attempt) =>
        attempt < 3 ? Effect.fail(notInNetmapYet) : Effect.succeed(opened(instanceId)),
      );
      yield* Queue.offer(helper.updates, statusAtLoad("box"));
      yield* Queue.take(helper.dials);
      // Failed at 0, 250 and 750 ms; the next retry would be at 1750 ms.
      yield* TestClock.adjust("1 second");
      yield* Queue.offer(helper.updates, helperStatus(2, { online: true }, "box"));

      yield* helper.routed("box");
      expect(helper.dialledAt.get("box")).toEqual([0, 250, 750, 1_000]);
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("retries at once when the helper lists the server online during a dial", () =>
    Effect.gen(function* () {
      const helper = yield* fakeHelper((instanceId, attempt) =>
        attempt === 0
          ? Effect.fail(notInNetmapYet)
          : attempt === 1
            ? Effect.sleep("500 millis").pipe(Effect.andThen(Effect.fail(notInNetmapYet)))
            : Effect.succeed(opened(instanceId)),
      );
      yield* Queue.offer(helper.updates, statusAtLoad("box"));
      yield* Queue.take(helper.dials);
      // The second dial starts at 250 ms and fails at 750 ms.
      yield* TestClock.adjust("500 millis");
      yield* Queue.offer(helper.updates, helperStatus(2, { online: true }, "box"));
      yield* TestClock.adjust("100 millis");
      yield* TestClock.adjust("1 second");

      yield* helper.routed("box");
      // Without the trigger the third dial would wait out the backoff, to 1250 ms.
      expect(helper.dialledAt.get("box")).toEqual([0, 250, 750]);
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("stops dialling when the helper goes offline or forgets the server", () =>
    Effect.gen(function* () {
      const stopped = yield* Queue.unbounded<string>();
      const helper = yield* fakeHelper((instanceId) =>
        Effect.never.pipe(Effect.onInterrupt(() => Queue.offer(stopped, instanceId))),
      );
      yield* Queue.offer(helper.updates, statusAtLoad("box"));
      yield* Queue.take(helper.dials);
      yield* Queue.offer(helper.updates, helperStatus(2, { state: "needs_login" }, "box"));
      expect(yield* Queue.take(stopped)).toBe("box");

      yield* Queue.offer(helper.updates, helperStatus(3, {}, "box"));
      yield* Queue.take(helper.dials);
      yield* Queue.offer(helper.updates, helperStatus(4, {}));
      expect(yield* Queue.take(stopped)).toBe("box");
      expect(yield* helper.follower.registrations).toEqual([]);
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect(
    "reopens cached routes within the 20s refresh window on helper restart with equal or higher seq",
    () =>
      Effect.gen(function* () {
        const helper = yield* fakeHelper((instanceId, attempt) =>
          Effect.succeed({
            ...opened(instanceId),
            registration: new BearerConnectionRegistration({
              ...opened(instanceId).registration,
              profile: new BearerConnectionProfile({
                ...opened(instanceId).registration.profile,
                httpBaseUrl: `http://127.0.0.1:${4001 + attempt}/`,
                wsBaseUrl: `ws://127.0.0.1:${4001 + attempt}/`,
              }),
            }),
          }),
        );
        // Initial reply with generation: 1 opens once without false invalidation.
        yield* Queue.offer(helper.updates, helperStatus(2, { generation: 1 }, "box"));
        yield* helper.routed("box");
        expect(helper.dialledAt.get("box")).toEqual([0]);

        // Missed-downtime helper restart with EQUAL seq (2) and bumped generation (2).
        yield* TestClock.adjust("5 seconds");
        yield* Queue.offer(helper.updates, helperStatus(2, { generation: 2 }, "box"));
        yield* Queue.take(helper.dials);
        yield* Queue.take(helper.dials);
        expect(helper.dialledAt.get("box")).toEqual([0, 5_000]);

        // Missed-downtime helper restart with HIGHER seq (7) and bumped generation (3).
        yield* TestClock.adjust("5 seconds");
        yield* Queue.offer(helper.updates, helperStatus(7, { generation: 3 }, "box"));
        yield* Queue.take(helper.dials);
        expect(helper.dialledAt.get("box")).toEqual([0, 5_000, 10_000]);

        // Backward seq rollback even with unchanged generation invalidates and reopens.
        yield* TestClock.adjust("2 seconds");
        yield* Queue.offer(helper.updates, helperStatus(1, { generation: 3 }, "box"));
        yield* Queue.take(helper.dials);
        expect(helper.dialledAt.get("box")).toEqual([0, 5_000, 10_000, 12_000]);

        // Transitioning between numeric and undefined generation (server downgrade/upgrade) reopens.
        yield* TestClock.adjust("2 seconds");
        yield* Queue.offer(helper.updates, helperStatus(2, {}, "box"));
        yield* Queue.take(helper.dials);
        expect(helper.dialledAt.get("box")).toEqual([0, 5_000, 10_000, 12_000, 14_000]);

        yield* TestClock.adjust("2 seconds");
        yield* Queue.offer(helper.updates, helperStatus(3, { generation: 1 }, "box"));
        yield* Queue.take(helper.dials);
        expect(helper.dialledAt.get("box")).toEqual([0, 5_000, 10_000, 12_000, 14_000, 16_000]);
      }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect("expires cached routes and resets lastGeneration across a waitStatus failure", () =>
    Effect.gen(function* () {
      const answers = yield* Queue.unbounded<Effect.Effect<MeshStatusUpdate, MeshError>>();
      const dials = yield* Queue.unbounded<string>();
      const dialledAt = new Map<string, Array<number>>();
      const askedAfter: Array<number> = [];
      const failureServed = yield* Deferred.make<void>();
      const retryAfterFailure = yield* Deferred.make<void>();
      let failedOnce = false;
      const follower = yield* makeMeshRouteFollower({
        waitStatus: (afterSeq) =>
          Effect.gen(function* () {
            askedAfter.push(afterSeq);
            if (failedOnce && afterSeq === -1) {
              yield* Deferred.succeed(retryAfterFailure, undefined);
            }
            return yield* Queue.take(answers).pipe(Effect.flatten);
          }),
        open: (server) =>
          Effect.gen(function* () {
            const times = dialledAt.get(server.instanceId) ?? [];
            const attempt = times.length;
            dialledAt.set(server.instanceId, [...times, yield* Clock.currentTimeMillis]);
            yield* Queue.offer(dials, server.instanceId);
            const base = opened(server.instanceId);
            return {
              ...base,
              registration: new BearerConnectionRegistration({
                ...base.registration,
                profile: new BearerConnectionProfile({
                  ...base.registration.profile,
                  httpBaseUrl: `http://127.0.0.1:${4001 + attempt}/`,
                  wsBaseUrl: `ws://127.0.0.1:${4001 + attempt}/`,
                }),
              }),
            };
          }),
        updateLaunchServers: () => Effect.void,
      });
      yield* Queue.offer(answers, Effect.succeed(helperStatus(2, { generation: 1 }, "box")));
      expect(yield* Queue.take(dials)).toBe("box");
      yield* follower.changes.pipe(
        Stream.mapEffect(() => follower.registrations),
        Stream.filter((regs) =>
          regs.some((r) => r.profile.httpBaseUrl === "http://127.0.0.1:4001/"),
        ),
        Stream.runHead,
      );

      // Local server outage expires refresh deadlines (keeping existing registrations visible)
      // and resets afterSeq / lastGeneration before retrying after 250ms.
      yield* Queue.offer(
        answers,
        Effect.sync(() => (failedOnce = true)).pipe(
          Effect.andThen(Deferred.succeed(failureServed, undefined)),
          Effect.andThen(
            Effect.fail(new MeshError({ reason: "unavailable", detail: "server restarting" })),
          ),
        ),
      );
      yield* Deferred.await(failureServed);
      yield* TestClock.adjust("250 millis");
      yield* Deferred.await(retryAfterFailure);
      expect(askedAfter).toEqual([-1, 2, -1]);
      expect((yield* follower.registrations).map((r) => r.target.connectionId)).toEqual([
        "mesh:box",
      ]);

      // Reconnecting to a fresh server at generation 1 reopens immediately within the 20s window.
      yield* Queue.offer(answers, Effect.succeed(helperStatus(1, { generation: 1 }, "box")));
      expect(yield* Queue.take(dials)).toBe("box");
      yield* follower.changes.pipe(
        Stream.mapEffect(() => follower.registrations),
        Stream.filter((regs) =>
          regs.some((r) => r.profile.httpBaseUrl === "http://127.0.0.1:4002/"),
        ),
        Stream.runHead,
      );
      // Follow-up at same generation 1 and higher seq stays cached within the 20s window.
      yield* Queue.offer(answers, Effect.succeed(helperStatus(2, { generation: 1 }, "box")));
      yield* TestClock.adjust("1 second");
      expect(dialledAt.get("box")).toEqual([0, 250]);
    }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );

  it.effect(
    "interrupts an unresolved opening and starts a replacement on online-to-online generation change",
    () =>
      Effect.gen(function* () {
        const interrupted = yield* Queue.unbounded<number>();
        const helper = yield* fakeHelper((instanceId, attempt) =>
          attempt === 0
            ? Effect.never.pipe(Effect.onInterrupt(() => Queue.offer(interrupted, attempt)))
            : Effect.succeed(opened(instanceId)),
        );
        yield* Queue.offer(helper.updates, helperStatus(1, { generation: 1 }, "box"));
        expect(yield* Queue.take(helper.dials)).toBe("box");

        // Online-to-online generation bump must stop the hung attempt and immediately start a new one.
        yield* Queue.offer(helper.updates, helperStatus(2, { generation: 2 }, "box"));
        expect(yield* Queue.take(interrupted)).toBe(0);
        expect(yield* Queue.take(helper.dials)).toBe("box");
        yield* helper.routed("box");
        expect((yield* helper.follower.registrations).map((r) => r.target.connectionId)).toEqual([
          "mesh:box",
        ]);
      }).pipe(Effect.scoped, Effect.provide(FetchHttpClient.layer)),
  );
});

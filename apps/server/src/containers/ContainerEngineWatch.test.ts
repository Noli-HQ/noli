import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { RunId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerEngineIssueKind } from "@noli/contracts/containers";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";

const layerDatabase = Layer.fresh(SqlitePersistence.layerMemory).pipe(
  Layer.provide(NodeServices.layer),
  Layer.orDie,
);

const makeEngine = () => {
  const engine = { status: "docker_stopped" as "ready" | ContainerEngineIssueKind, probes: 0 };
  const layer = Layer.succeed(
    ContainerEngineWatch.ContainerEngineProbe,
    ContainerEngineWatch.ContainerEngineProbe.of({
      probe: Effect.sync(() => {
        engine.probes += 1;
        return engine.status;
      }),
    }),
  );
  return Object.assign(engine, { layer });
};

const wait = (name: string, reason: ContainerEngineIssueKind = "docker_stopped") => ({
  threadId: ThreadId.make(`thread:${name}`),
  runId: RunId.make(`run:${name}`),
  stage: "turn" as const,
  reason,
});

const addContainer = Effect.fnUntraced(function* (name: string) {
  const sql = yield* SqlClient.SqlClient;
  const at = "2027-01-01T00:00:00.000Z";
  yield* sql`
    INSERT INTO thread_containers (
      thread_id, project_id, execution_target, workspace_mode, image, generation,
      desired_state, actual_state, created_at, updated_at
    ) VALUES (
      ${`thread:${name}`}, 'project', 'container', 'bind_worktree', 'image', 3,
      'running', 'running', ${at}, ${at}
    )
  `;
});

const storedWaits = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  return yield* sql<{ readonly wait_run_id: string; readonly wait_reason: string }>`
    SELECT wait_run_id, wait_reason FROM thread_containers
    WHERE wait_run_id IS NOT NULL ORDER BY wait_run_id
  `;
});

const committed = Effect.succeed(true);

it.effect("probes a stopped Docker only while a run waits, and starts each run once", () => {
  const engine = makeEngine();
  return Effect.gen(function* () {
    const watch = yield* ContainerEngineWatch.ContainerEngineWatch;
    const resumed = yield* Queue.unbounded<string>();
    yield* watch.onReady(["turn"], ({ runId }) => Queue.offer(resumed, runId).pipe(Effect.asVoid));
    yield* addContainer("a");
    yield* addContainer("b");
    yield* TestClock.adjust("1 hour");
    expect(engine.probes).toBe(0);

    expect(yield* watch.park(wait("a"), committed)).toBe(true);
    expect(yield* watch.park(wait("b"), committed)).toBe(true);
    // 1, 2, 4, 8 and 16 seconds apart, then every 30.
    yield* TestClock.adjust("31 seconds");
    expect(engine.probes).toBe(5);
    yield* TestClock.adjust("1 minute");
    expect(engine.probes).toBe(7);

    engine.status = "ready";
    yield* TestClock.adjust("30 seconds");
    expect([yield* Queue.take(resumed), yield* Queue.take(resumed)].toSorted()).toEqual([
      "run:a",
      "run:b",
    ]);
    expect(yield* storedWaits).toEqual([]);
    const after = engine.probes;
    yield* TestClock.adjust("1 hour");
    expect(engine.probes).toBe(after);
    expect(yield* Queue.size(resumed)).toBe(0);
  }).pipe(
    Effect.provide(
      ContainerEngineWatch.layer.pipe(
        Layer.provide(engine.layer),
        Layer.provideMerge(layerDatabase),
      ),
    ),
    Effect.scoped,
  );
});

it.effect("Stop ends a wait and its probing at once, and nothing starts later", () => {
  const engine = makeEngine();
  return Effect.gen(function* () {
    const watch = yield* ContainerEngineWatch.ContainerEngineWatch;
    const resumed: Array<string> = [];
    yield* watch.onReady(["turn"], ({ runId }) => Effect.sync(() => void resumed.push(runId)));
    yield* addContainer("a");
    yield* watch.park(wait("a"), committed);
    yield* TestClock.adjust("1 second");
    expect(engine.probes).toBe(1);

    yield* watch.cancel(wait("a"));
    expect(yield* storedWaits).toEqual([]);
    engine.status = "ready";
    yield* TestClock.adjust("1 hour");
    yield* watch.probeNow;
    expect(engine.probes).toBe(1);
    expect(resumed).toEqual([]);

    // A run that was stopped before its wait began leaves nothing behind either.
    expect(yield* watch.park(wait("a"), Effect.succeed(false))).toBe(false);
    expect(yield* watch.park(wait("no-container"), committed)).toBe(false);
    expect(yield* storedWaits).toEqual([]);
  }).pipe(
    Effect.provide(
      ContainerEngineWatch.layer.pipe(
        Layer.provide(engine.layer),
        Layer.provideMerge(layerDatabase),
      ),
    ),
    Effect.scoped,
  );
});

it.effect("a wait outlives a restart, and only a stopped Docker is probed by itself", () => {
  const engine = makeEngine();
  return Effect.gen(function* () {
    const database = Layer.succeedContext(yield* Layer.build(layerDatabase));
    const server = ContainerEngineWatch.layer.pipe(
      Layer.provide(engine.layer),
      Layer.provideMerge(database),
    );
    engine.status = "rootless_docker";
    yield* Effect.gen(function* () {
      const watch = yield* ContainerEngineWatch.ContainerEngineWatch;
      yield* addContainer("a");
      yield* watch.park(wait("a", "rootless_docker"), committed);
      yield* TestClock.adjust("1 hour");
      expect(engine.probes).toBe(0);
      // Docker then stops, which Noli can see come back.
      engine.status = "docker_stopped";
      yield* watch.probeNow;
      expect(yield* storedWaits).toEqual([{ wait_run_id: "run:a", wait_reason: "docker_stopped" }]);
    }).pipe(Effect.provide(server), Effect.scoped);

    const before = engine.probes;
    yield* TestClock.adjust("1 hour");
    expect(engine.probes).toBe(before);
    engine.status = "ready";
    yield* Effect.gen(function* () {
      const watch = yield* ContainerEngineWatch.ContainerEngineWatch;
      const resumed = yield* Deferred.make<ContainerEngineWatch.ContainerEngineWait>();
      yield* watch.onReady(["turn"], (ready) =>
        Deferred.succeed(resumed, ready).pipe(Effect.asVoid),
      );
      expect(yield* Deferred.await(resumed)).toMatchObject({ runId: "run:a", generation: 3 });
    }).pipe(Effect.provide(Layer.fresh(server)), Effect.scoped);
  }).pipe(Effect.scoped);
});

it.effect("a run that could not be started waits again", () => {
  const engine = makeEngine();
  return Effect.gen(function* () {
    const watch = yield* ContainerEngineWatch.ContainerEngineWatch;
    let attempts = 0;
    yield* watch.onReady(["turn"], () =>
      Effect.suspend(() => {
        attempts += 1;
        return attempts === 1 ? Effect.fail("database is busy") : Effect.void;
      }),
    );
    yield* addContainer("a");
    yield* watch.park(wait("a"), committed);
    engine.status = "ready";
    yield* TestClock.adjust("1 second");
    expect(yield* storedWaits).toHaveLength(1);
    yield* TestClock.adjust("2 seconds");
    expect(attempts).toBe(2);
    expect(yield* storedWaits).toEqual([]);
  }).pipe(
    Effect.provide(
      ContainerEngineWatch.layer.pipe(
        Layer.provide(engine.layer),
        Layer.provideMerge(layerDatabase),
      ),
    ),
    Effect.scoped,
  );
});

/**
 * Runs that wait for the container engine. A wait is a row, not a worker: the run goes back to
 * `preparing`, and starts again once Docker answers. Nothing is probed while nothing waits.
 */
import { RunId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerEngineIssueKind } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as SqlClient from "effect/sql/SqlClient";

const FIRST_PROBE_MS = 1_000;
const MAX_PROBE_MS = 30_000;
/** How many waiting runs start at once, so a returning engine is not asked for all of them. */
const WAKE_CONCURRENCY = 4;

/** What the wait interrupted: making the container, its setup script, a turn, or a running turn. */
export type ContainerWaitStage = "container" | "setup" | "turn" | "resume";

export interface ContainerEngineWait {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly stage: ContainerWaitStage;
  readonly reason: ContainerEngineIssueKind;
  /** The container's generation when the wait began; with the run, it names this one wait. */
  readonly generation: number;
}

export class ContainerEngineProbe extends Context.Service<
  ContainerEngineProbe,
  {
    /** One look at Docker and the broker. */
    readonly probe: Effect.Effect<"ready" | ContainerEngineIssueKind>;
  }
>()("noli/containers/ContainerEngineWatch/ContainerEngineProbe") {}

export class ContainerEngineWatch extends Context.Service<
  ContainerEngineWatch,
  {
    /**
     * Stores the wait, then runs `commit`, which puts the run back to `preparing`. False, leaving
     * nothing behind, when `commit` is false or the thread has no container to wait for.
     */
    readonly park: <E, R>(
      wait: Omit<ContainerEngineWait, "generation">,
      commit: Effect.Effect<boolean, E, R>,
    ) => Effect.Effect<boolean, E, R>;
    /** Ends a wait now, as Stop, archive and delete do. */
    readonly cancel: (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
    }) => Effect.Effect<void>;
    /**
     * Starts the runs that waited at these stages. `resume` may run again for the same wait after
     * a crash, so it starts a run only while that run is still `preparing`.
     */
    readonly onReady: <E>(
      stages: ReadonlyArray<ContainerWaitStage>,
      resume: (wait: ContainerEngineWait) => Effect.Effect<void, E>,
    ) => Effect.Effect<void, never, Scope.Scope>;
    /**
     * Looks once: after Retry, a Docker settings change or an install. Only a stopped Docker is
     * probed by itself; every other reason needs one of these to change.
     */
    readonly probeNow: Effect.Effect<void>;
    readonly waits: Effect.Effect<ReadonlyArray<ContainerEngineWait>>;
    /** What stops a container from starting now, or null. */
    readonly issue: Effect.Effect<ContainerEngineIssueKind | null>;
  }
>()("noli/containers/ContainerEngineWatch") {}

interface WaitRow {
  readonly thread_id: string;
  readonly wait_reason: string;
  readonly wait_stage: string;
  readonly wait_run_id: string;
  readonly wait_generation: number;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const engine = yield* ContainerEngineProbe;
  const scope = yield* Effect.scope;
  // One run of a thread starts at a time, so a thread has one wait.
  const waits = new Map<ThreadId, ContainerEngineWait>();
  /** Each answers whether the run was dealt with; one that was not waits for the next look. */
  const resumes = new Map<
    ContainerWaitStage,
    (wait: ContainerEngineWait) => Effect.Effect<boolean>
  >();
  let prober: Fiber.Fiber<void> | undefined;

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);

  const clearRow = Effect.fnUntraced(function* (
    wait: Pick<ContainerEngineWait, "threadId" | "runId">,
  ) {
    yield* sql`
      UPDATE thread_containers
      SET wait_reason = NULL, wait_stage = NULL, wait_run_id = NULL, wait_generation = NULL,
          updated_at = ${yield* nowIso}
      WHERE thread_id = ${wait.threadId} AND wait_run_id = ${wait.runId}
    `.pipe(Effect.orDie);
  });

  const dockerStopped = () => [...waits.values()].some((wait) => wait.reason === "docker_stopped");

  const wake = Effect.fn("ContainerEngineWatch.wake")(function* (wait: ContainerEngineWait) {
    const resume = resumes.get(wait.stage);
    // Cancelled or replaced since the look began, or its stage has no owner yet.
    if (resume === undefined || waits.get(wait.threadId) !== wait) return;
    waits.delete(wait.threadId);
    const resumed = yield* resume(wait);
    // The run may already wait again, and then the row is that wait's.
    if (waits.has(wait.threadId)) return;
    if (resumed) yield* clearRow(wait);
    else waits.set(wait.threadId, wait);
    // A new wait restarts the prober, which must not cut a resume in half.
  }, Effect.uninterruptible);

  const look = Effect.fn("ContainerEngineWatch.look")(function* () {
    if (waits.size === 0) return;
    const status = yield* engine.probe;
    if (status === "ready") {
      yield* Effect.forEach([...waits.values()], wake, {
        concurrency: WAKE_CONCURRENCY,
        discard: true,
      });
      return;
    }
    for (const wait of waits.values()) {
      if (wait.reason === status) continue;
      waits.set(wait.threadId, { ...wait, reason: status });
      yield* sql`
        UPDATE thread_containers SET wait_reason = ${status}
        WHERE thread_id = ${wait.threadId} AND wait_run_id = ${wait.runId}
      `.pipe(Effect.orDie);
    }
  });

  const probeWhileStopped = Effect.gen(function* () {
    let delayMs = FIRST_PROBE_MS;
    while (dockerStopped()) {
      yield* Effect.sleep(Duration.millis(delayMs));
      yield* look();
      delayMs = Math.min(delayMs * 2, MAX_PROBE_MS);
    }
  });

  /** One prober while a wait needs it and none otherwise; a new wait is looked at soon. */
  const followWaits = Effect.fnUntraced(function* (restart: boolean) {
    if (prober !== undefined && (restart || !dockerStopped())) {
      const ended = prober;
      prober = undefined;
      yield* Fiber.interrupt(ended);
    }
    if (prober === undefined && dockerStopped()) {
      prober = yield* probeWhileStopped.pipe(
        Effect.ensuring(
          Effect.withFiber((fiber) =>
            Effect.sync(() => {
              if (prober === fiber) prober = undefined;
            }),
          ),
        ),
        Effect.forkIn(scope),
      );
    }
  });

  const park: ContainerEngineWatch["Service"]["park"] = Effect.fn("ContainerEngineWatch.park")(
    function* (wait, commit) {
      const [row] = yield* sql<{ readonly generation: number }>`
        UPDATE thread_containers
        SET wait_reason = ${wait.reason}, wait_stage = ${wait.stage}, wait_run_id = ${wait.runId},
            wait_generation = generation, updated_at = ${yield* nowIso}
        WHERE thread_id = ${wait.threadId} AND desired_state != 'deleted'
        RETURNING generation
      `.pipe(Effect.orDie);
      if (row === undefined) return false;
      const parked = yield* commit.pipe(Effect.onError(() => clearRow(wait)));
      if (!parked) {
        yield* clearRow(wait);
        return false;
      }
      waits.set(wait.threadId, { ...wait, generation: row.generation });
      yield* followWaits(true);
      return true;
    },
    Effect.uninterruptible,
  );

  const cancel: ContainerEngineWatch["Service"]["cancel"] = Effect.fn(
    "ContainerEngineWatch.cancel",
  )(function* (input) {
    if (waits.get(input.threadId)?.runId === input.runId) waits.delete(input.threadId);
    yield* clearRow(input);
    yield* followWaits(false);
  }, Effect.uninterruptible);

  for (const row of yield* sql<WaitRow>`
    SELECT thread_id, wait_reason, wait_stage, wait_run_id, wait_generation
    FROM thread_containers
    WHERE wait_reason IS NOT NULL AND wait_run_id IS NOT NULL AND desired_state != 'deleted'
  `.pipe(Effect.orDie)) {
    const threadId = ThreadId.make(row.thread_id);
    waits.set(threadId, {
      threadId,
      runId: RunId.make(row.wait_run_id),
      stage: row.wait_stage as ContainerWaitStage,
      reason: row.wait_reason as ContainerEngineIssueKind,
      generation: row.wait_generation,
    });
  }

  const onReady: ContainerEngineWatch["Service"]["onReady"] = Effect.fn(
    "ContainerEngineWatch.onReady",
  )(function* (stages, resume) {
    const run = (wait: ContainerEngineWait) =>
      resume(wait).pipe(
        Effect.as(true),
        Effect.catchCause((cause) =>
          Effect.logWarning("container-engine-watch.resume-failed", {
            threadId: wait.threadId,
            runId: wait.runId,
            cause,
          }).pipe(Effect.as(false)),
        ),
      );
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        for (const stage of stages) resumes.set(stage, run);
      }),
      () =>
        Effect.sync(() => {
          for (const stage of stages) if (resumes.get(stage) === run) resumes.delete(stage);
        }),
    );
    // Waits from before a restart: whatever stopped them may be fixed by now.
    if ([...waits.values()].some((wait) => stages.includes(wait.stage))) {
      yield* look().pipe(Effect.andThen(followWaits(false)), Effect.forkIn(scope));
    }
  });

  return ContainerEngineWatch.of({
    park,
    cancel,
    onReady,
    probeNow: look().pipe(Effect.andThen(followWaits(false))),
    waits: Effect.sync(() => [...waits.values()]),
    issue: Effect.map(engine.probe, (status) => (status === "ready" ? null : status)),
  });
});

export const layer = Layer.effect(ContainerEngineWatch, make);

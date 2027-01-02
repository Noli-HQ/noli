/**
 * Runs that wait for the container engine. A wait is a row, not a worker: the run goes back to
 * `preparing`, and starts again once Docker answers. Nothing is probed while nothing waits.
 */
import { RunId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerEngineIssueKind } from "@noli/contracts/containers";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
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
  readonly generation: number;
  /** Names this one wait in this process: the same run can stop waiting and wait again. */
  readonly token: number;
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
     * Stores the wait, then runs `commit`, which puts the run back to `preparing`. Null, leaving
     * nothing behind, when `commit` is false or the thread has no container to wait for.
     */
    readonly park: <E, R>(
      wait: Omit<ContainerEngineWait, "generation" | "token">,
      commit: Effect.Effect<boolean, E, R>,
    ) => Effect.Effect<ContainerEngineWait | null, E, R>;
    /** Ends the run's wait now, as Stop, archive and delete do. With a token, only that wait. */
    readonly cancel: (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
      readonly token?: number;
    }) => Effect.Effect<void>;
    /** Completes once this wait is over, however it ended. */
    readonly settled: (
      wait: Pick<ContainerEngineWait, "threadId" | "token">,
    ) => Effect.Effect<void>;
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

interface Entry {
  wait: ContainerEngineWait;
  /** Only `waiting` is probed for and woken. */
  phase: "parking" | "waiting" | "resuming";
  readonly ended: Deferred.Deferred<void>;
}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const engine = yield* ContainerEngineProbe;
  const scope = yield* Effect.scope;
  // One run of a thread starts at a time, so a thread has one wait.
  const entries = new Map<ThreadId, Entry>();
  /** Each answers whether the run was dealt with; one that was not waits for the next look. */
  const resumes = new Map<
    ContainerWaitStage,
    (wait: ContainerEngineWait) => Effect.Effect<boolean>
  >();
  /** Keeps a thread's entry and its row about the same wait. Held for one statement at a time. */
  const rows = yield* Semaphore.make(1);
  let prober: Fiber.Fiber<void> | undefined;
  let lastToken = 0;

  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
  const isCurrent = (entry: Entry) => entries.get(entry.wait.threadId) === entry;

  /** An interrupt still ends the caller; anything else is logged and the caller carries on. */
  const logged = (message: string) =>
    Effect.catchCause((cause: Cause.Cause<unknown>) =>
      Cause.hasInterrupts(cause) ? Effect.interrupt : Effect.logWarning(message, { cause }),
    );

  /** Ends the wait, clearing its row unless a newer wait already owns it. */
  const settle = Effect.fn("ContainerEngineWatch.settle")(
    function* (entry: Entry) {
      if (!isCurrent(entry)) return;
      entries.delete(entry.wait.threadId);
      yield* sql`
        UPDATE thread_containers
        SET wait_reason = NULL, wait_stage = NULL, wait_run_id = NULL, wait_generation = NULL,
            updated_at = ${yield* nowIso}
        WHERE thread_id = ${entry.wait.threadId} AND wait_run_id = ${entry.wait.runId}
          AND wait_generation = ${entry.wait.generation}
      `;
    },
    rows.withPermits(1),
    // A row left behind names a run that is no longer preparing, which the next start clears.
    logged("container-engine-watch.clear-failed"),
    (clearing, entry) => Effect.ensuring(clearing, Deferred.succeed(entry.ended, undefined)),
    Effect.uninterruptible,
  );

  const dockerStopped = () =>
    [...entries.values()].some(
      ({ phase, wait }) => phase === "waiting" && wait.reason === "docker_stopped",
    );

  const wake = Effect.fn("ContainerEngineWatch.wake")(function* (entry: Entry) {
    const resume = resumes.get(entry.wait.stage);
    // Cancelled or replaced since the look began, or its stage has no owner yet.
    if (resume === undefined || entry.phase !== "waiting" || !isCurrent(entry)) return;
    entry.phase = "resuming";
    const { wait } = entry;
    const resumed = yield* Effect.gen(function* () {
      const [row] = yield* sql<{ readonly generation: number }>`
        SELECT generation FROM thread_containers
        WHERE thread_id = ${wait.threadId} AND wait_run_id = ${wait.runId}
          AND wait_generation = ${wait.generation} AND desired_state != 'deleted'
      `;
      // The row is the authority: a wait it no longer holds starts nothing.
      if (row === undefined) return true;
      // A container replaced in the meantime still owes its waiting run a start.
      return yield* resume({ ...wait, generation: row.generation });
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("container-engine-watch.resume-failed", {
          threadId: wait.threadId,
          runId: wait.runId,
          cause,
        }).pipe(Effect.as(false)),
      ),
    );
    if (resumed) yield* settle(entry);
    else entry.phase = "waiting";
    // A new wait restarts the prober, which must not cut a resume in half.
  }, Effect.uninterruptible);

  const look = Effect.fn("ContainerEngineWatch.look")(
    function* () {
      if (entries.size === 0) return;
      const status = yield* engine.probe;
      if (status === "ready") {
        yield* Effect.forEach([...entries.values()], wake, {
          concurrency: WAKE_CONCURRENCY,
          discard: true,
        });
        return;
      }
      for (const entry of entries.values()) {
        const { wait } = entry;
        if (wait.reason === status) continue;
        entry.wait = { ...wait, reason: status };
        yield* sql`
          UPDATE thread_containers SET wait_reason = ${status}
          WHERE thread_id = ${wait.threadId} AND wait_run_id = ${wait.runId}
            AND wait_generation = ${wait.generation}
        `;
      }
    },
    // One failed look must not end the probing that every waiting run depends on.
    logged("container-engine-watch.look-failed"),
  );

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
      const entry = yield* Effect.gen(function* () {
        const [row] = yield* sql<{ readonly generation: number }>`
          UPDATE thread_containers
          SET wait_reason = ${wait.reason}, wait_stage = ${wait.stage}, wait_run_id = ${wait.runId},
              wait_generation = generation, updated_at = ${yield* nowIso}
          WHERE thread_id = ${wait.threadId} AND desired_state != 'deleted'
          RETURNING generation
        `.pipe(Effect.orDie);
        if (row === undefined) return undefined;
        const replaced = entries.get(wait.threadId);
        const parking: Entry = {
          wait: { ...wait, generation: row.generation, token: ++lastToken },
          phase: "parking",
          ended: Deferred.makeUnsafe<void>(),
        };
        entries.set(wait.threadId, parking);
        if (replaced !== undefined) Deferred.doneUnsafe(replaced.ended, Exit.void);
        return parking;
      }).pipe(rows.withPermits(1));
      if (entry === undefined) return null;
      const parked = yield* commit.pipe(Effect.onError(() => settle(entry)));
      if (!parked) {
        yield* settle(entry);
        return null;
      }
      entry.phase = "waiting";
      yield* followWaits(true);
      return entry.wait;
    },
    Effect.uninterruptible,
  );

  const cancel: ContainerEngineWatch["Service"]["cancel"] = Effect.fn(
    "ContainerEngineWatch.cancel",
  )(function* (input) {
    const entry = entries.get(input.threadId);
    if (
      entry === undefined ||
      entry.wait.runId !== input.runId ||
      (input.token !== undefined && entry.wait.token !== input.token)
    ) {
      return;
    }
    yield* settle(entry);
    yield* followWaits(false);
  }, Effect.uninterruptible);

  const settled: ContainerEngineWatch["Service"]["settled"] = (wait) =>
    Effect.suspend(() => {
      const entry = entries.get(wait.threadId);
      return entry?.wait.token === wait.token ? Deferred.await(entry.ended) : Effect.void;
    });

  for (const row of yield* sql<WaitRow>`
    SELECT thread_id, wait_reason, wait_stage, wait_run_id, wait_generation
    FROM thread_containers
    WHERE wait_reason IS NOT NULL AND wait_run_id IS NOT NULL AND desired_state != 'deleted'
  `.pipe(Effect.orDie)) {
    const threadId = ThreadId.make(row.thread_id);
    entries.set(threadId, {
      wait: {
        threadId,
        runId: RunId.make(row.wait_run_id),
        stage: row.wait_stage as ContainerWaitStage,
        reason: row.wait_reason as ContainerEngineIssueKind,
        generation: row.wait_generation,
        token: ++lastToken,
      },
      phase: "waiting",
      ended: Deferred.makeUnsafe<void>(),
    });
  }

  const onReady: ContainerEngineWatch["Service"]["onReady"] = Effect.fn(
    "ContainerEngineWatch.onReady",
  )(function* (stages, resume) {
    const run = (wait: ContainerEngineWait) => resume(wait).pipe(Effect.as(true), Effect.orDie);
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
    if ([...entries.values()].some(({ wait }) => stages.includes(wait.stage))) {
      yield* look().pipe(Effect.andThen(followWaits(false)), Effect.forkIn(scope));
    }
  });

  return ContainerEngineWatch.of({
    park,
    cancel,
    settled,
    onReady,
    probeNow: look().pipe(Effect.andThen(followWaits(false))),
    waits: Effect.sync(() => [...entries.values()].map(({ wait }) => wait)),
    issue: Effect.map(engine.probe, (status) => (status === "ready" ? null : status)),
  });
});

export const layer = Layer.effect(ContainerEngineWatch, make);

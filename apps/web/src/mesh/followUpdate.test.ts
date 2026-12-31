import { it } from "@effect/vitest";
import type { MeshUpdateStatus } from "@noli/contracts/mesh";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { describe, expect } from "vite-plus/test";

import { followUpdate, isChecking, updateInOrder } from "./followUpdate";

const status = (phase: string | null, version = "1.0.0"): MeshUpdateStatus => ({
  v: 1,
  version,
  canUpdate: true,
  ...(phase === null ? {} : { attempt: { phase, to: "1.1.0" } }),
});

/** Answers each ask in turn; an "away" or "refused" answer fails, and the last one repeats. */
const script = (...answers: ReadonlyArray<MeshUpdateStatus | "away" | "refused">) => {
  let asks = 0;
  return {
    asks: () => asks,
    ask: Effect.suspend(() => {
      const answer = answers[Math.min(asks++, answers.length - 1)]!;
      return typeof answer === "string" ? Effect.fail(answer) : Effect.succeed(answer);
    }),
  };
};
const follow = (ask: Effect.Effect<MeshUpdateStatus, string>, known: MeshUpdateStatus | null) =>
  followUpdate({
    ask,
    known,
    whenVisible: Effect.void,
    refused: (error) => error === "refused",
  }).pipe(Stream.runCollect, Effect.result, Effect.forkChild);

describe("followUpdate", () => {
  it.effect("asks once while no update runs", () =>
    Effect.gen(function* () {
      const server = script(status(null));
      const result = yield* Fiber.join(yield* follow(server.ask, null));
      expect(result).toMatchObject({ _tag: "Success", success: [status(null)] });
      expect(server.asks()).toBe(1);
    }),
  );

  it.effect(
    "starts from the accepted answer, so a restart before the first ask loses nothing",
    () =>
      Effect.gen(function* () {
        const done = status(null, "1.1.0");
        const server = script("away", "away", status("health_check", "1.1.0"), done);
        const fiber = yield* follow(server.ask, status("starting"));
        yield* TestClock.adjust("2 minutes");
        expect(yield* Fiber.join(fiber)).toMatchObject({
          _tag: "Success",
          success: [status("starting"), status("health_check", "1.1.0"), done],
        });
      }),
  );

  it.effect("asks for a check once and follows it to its answer, or gives up on a silence", () =>
    Effect.gen(function* () {
      const checking: MeshUpdateStatus = { ...status(null), checking: true };
      const answer: MeshUpdateStatus = { ...status(null), checkedAt: 1 };
      const followCheck = (server: ReturnType<typeof script>) =>
        followUpdate({
          first: Effect.succeed(checking),
          ask: server.ask,
          known: null,
          whenVisible: Effect.void,
          refused: () => false,
        }).pipe(Stream.runCollect, Effect.result, Effect.forkChild);
      const found = yield* followCheck(script(checking, answer));
      yield* TestClock.adjust("2 seconds");
      expect(yield* Fiber.join(found)).toMatchObject({ success: [checking, checking, answer] });
      const silent = yield* followCheck(script("away"));
      yield* TestClock.adjust("1 minute");
      expect(yield* Fiber.join(silent)).toMatchObject({ _tag: "Failure" });
      // Every answer takes a while, and counts: a stuck check ends on time all the same.
      const slow = Effect.succeed(checking).pipe(Effect.delay("9 seconds"));
      const stuck = yield* followCheck({ ...script(checking), ask: slow });
      yield* TestClock.adjust("100 seconds");
      const { success } = (yield* Fiber.join(stuck)) as { success: ReadonlyArray<unknown> };
      expect(success.at(-1)).toMatchObject({ checking: false, checkError: { code: "not_run" } });
    }),
  );

  it.effect("ends when the server keeps refusing this device", () =>
    Effect.gen(function* () {
      const server = script("refused");
      const fiber = yield* follow(server.ask, status("downloading"));
      yield* TestClock.adjust("1 minute");
      expect(yield* Fiber.join(fiber)).toMatchObject({ _tag: "Failure", failure: "refused" });
      expect(server.asks()).toBe(3);
    }),
  );

  it.effect("waits out a long first start, asking less often, then gives up", () =>
    Effect.gen(function* () {
      const server = script("away");
      const fiber = yield* follow(server.ask, status("restarting"));
      yield* TestClock.adjust("15 minutes");
      expect(fiber.pollUnsafe()).toBeUndefined();
      expect(server.asks()).toBeLessThan(40);
      yield* TestClock.adjust("10 minutes");
      expect(yield* Fiber.join(fiber)).toMatchObject({ _tag: "Failure", failure: "away" });
    }),
  );
});

it("shows an install that follows a check as an install", () => {
  const asked = { id: 1, answered: true };
  const unanswered = { ...asked, answered: false };
  expect(isChecking(status(null), unanswered, true)).toBe(true);
  // The connection dropped before the answer.
  expect(isChecking(status(null), unanswered, false)).toBe(false);
  expect(isChecking({ ...status(null), checking: true }, asked, true)).toBe(true);
  expect(isChecking(status("downloading"), unanswered, true)).toBe(false);
  expect(isChecking(status(null), asked, true)).toBe(false);
});

describe("updateInOrder", () => {
  it("updates this machine only after every paired one has answered", async () => {
    const order: Array<string | null> = [];
    const slow = Promise.withResolvers<void>();
    const done = updateInOrder([null, "slow", "quick"], async (machine) => {
      if (machine === "slow") await slow.promise;
      order.push(machine);
    });
    slow.resolve();
    await done;
    expect(order.at(-1)).toBe(null);
    expect(order).toHaveLength(3);
  });
});

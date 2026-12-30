import * as Effect from "effect/Effect";
export function joinLimiter() {
  const attempts = new Map<string, { until: number; count: number }>();
  return (ip: string, now: number) => {
    let a = attempts.get(ip);
    if (!a || a.until <= now) {
      if (attempts.size >= 2048) {
        for (const [key, bucket] of attempts) if (bucket.until <= now) attempts.delete(key);
        if (attempts.size >= 2048) return false;
      }
      a = { until: now + 60000, count: 0 };
      attempts.set(ip, a);
    }
    return ++a.count <= 5;
  };
}
export function globalJoinLimiter(limit = 30, windowMs = 60_000) {
  let until = 0;
  let count = 0;
  return (now: number) => {
    if (until <= now) {
      until = now + windowMs;
      count = 0;
    }
    if (count >= limit) return false;
    count += 1;
    return true;
  };
}
export function acceptTokenBucket(ratePerSecond = 20, burst = 20) {
  let tokens = burst;
  let lastMs = -1;
  return (nowMs: number) => {
    if (lastMs < 0) {
      lastMs = nowMs;
    } else if (nowMs > lastMs) {
      tokens = Math.min(burst, tokens + ((nowMs - lastMs) / 1000) * ratePerSecond);
      lastMs = nowMs;
    }
    if (tokens < 1) return false;
    tokens -= 1;
    return true;
  };
}
export function readerCredential(
  route: string | undefined,
  method: string | undefined,
  authorization: string | undefined,
) {
  if (
    !route ||
    !["/list", "/thread", "/history", "/asset", "/item", "/output", "/leave", "/suggest"].includes(
      route,
    ) ||
    method !== (route === "/suggest" || route === "/leave" ? "POST" : "GET")
  )
    return null;
  const token = /^Bearer ([a-f0-9]{64})$/.exec(authorization ?? "")?.[1];
  return token ?? null;
}
export function roomForRequest(other: readonly { route: string }[], route: string) {
  return !(
    other.length >= 16 ||
    (route === "/thread" && other.filter((r) => r.route === route).length >= 4) ||
    (route === "/suggest" && other.some((r) => r.route === route))
  );
}

// A transport interruption can lose the reply to a committed command. Only a
// confirmed rejection or replay leaves these newly staged files unclaimed.
export const transferUploads = Effect.fn("Friends.transferUploads")(function* <
  A,
  E,
  E2 extends { _tag: string },
  R,
  R2,
  R3,
>(
  stage: Effect.Effect<A, E, R>,
  commit: (
    value: A,
  ) => Effect.Effect<
    { readonly replayed?: true; readonly storedEvents?: readonly unknown[] },
    E2,
    R2
  >,
  release: Effect.Effect<unknown, never, R3>,
) {
  const staged = yield* stage.pipe(Effect.onError(() => release));
  yield* commit(staged).pipe(
    Effect.tapError((e) =>
      e._tag === "OrchestratorCommandRejectedError" ||
      e._tag === "OrchestratorCommandPreviouslyRejectedError"
        ? release
        : Effect.void,
    ),
    Effect.tap((result) =>
      result.replayed || result.storedEvents?.length === 0 ? release : Effect.void,
    ),
    Effect.uninterruptible,
  );
});

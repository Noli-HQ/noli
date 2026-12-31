import { type MeshUpdateStatus, meshUpdateRunning } from "@noli/contracts/mesh";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

// Often enough to follow each step of an update, rarely enough to cost nothing while it downloads.
const POLL_MS = 3_000;
const MAX_POLL_MS = 30_000;
// A server that is starting may refuse once before its grants are read.
const REFUSALS_BEFORE_ENDING = 3;
// Past the server's own limit for a first start that upgrades a large database.
const SILENCE_LIMIT_MS = 20 * 60 * 1000;
// A release check answers within seconds, and no restart explains a silence.
const CHECK_POLL_MS = 1_000;
const CHECK_SILENCE_LIMIT_MS = 30 * 1000;
// Longer than the feed's own time limits; past it the server's check is stuck.
const CHECK_LIMIT_MS = 90 * 1000;

interface Following {
  readonly last: MeshUpdateStatus;
  readonly misses: number;
  readonly refusals: number;
  readonly silentMs: number;
  /** When the release check that is followed was first seen, on this clock. */
  readonly checkingSince: number;
}
type Page = readonly [ReadonlyArray<MeshUpdateStatus>, Option.Option<Following | null>];

const heard = (status: MeshUpdateStatus, now: number, checkingSince = now): Page => {
  const updating = meshUpdateRunning(status);
  if (!updating && status.checking === true && now - checkingSince >= CHECK_LIMIT_MS) {
    return [[{ ...status, checking: false, checkError: { code: "not_run" } }], Option.none()];
  }
  return [
    [status],
    updating || status.checking === true
      ? Option.some({ last: status, misses: 0, refusals: 0, silentMs: 0, checkingSince })
      : Option.none(),
  ];
};

const hear = (status: MeshUpdateStatus, checkingSince?: number) =>
  Clock.currentTimeMillis.pipe(Effect.map((now) => heard(status, now, checkingSince)));

/**
 * A server's update status: asked once, then followed until its update or release check ends. A
 * restart is part of an update, so an unanswered ask is tried again, ever more slowly; a server
 * that keeps refusing, or stays silent, ends it with the error.
 */
export const followUpdate = <E>(options: {
  readonly ask: Effect.Effect<MeshUpdateStatus, E>;
  /** The first ask when a click has the server look for a release now. */
  readonly first?: Effect.Effect<MeshUpdateStatus, E>;
  /** The answer an update was accepted with: a restart may already prevent the first ask. */
  readonly known: MeshUpdateStatus | null;
  /** Resolves at once in a visible window, and otherwise when it is shown again. */
  readonly whenVisible: Effect.Effect<void>;
  readonly refused: (error: E) => boolean;
}): Stream.Stream<MeshUpdateStatus, E> =>
  Stream.paginate<Following | null, MeshUpdateStatus, E>(null, (following) => {
    if (following === null) {
      return options.known === null
        ? (options.first ?? options.ask).pipe(Effect.flatMap((status) => hear(status)))
        : hear(options.known);
    }
    const updating = meshUpdateRunning(following.last);
    const wait = Math.min(
      (updating ? POLL_MS : CHECK_POLL_MS) * 2 ** following.misses,
      MAX_POLL_MS,
    );
    const silenceLimit = updating ? SILENCE_LIMIT_MS : CHECK_SILENCE_LIMIT_MS;
    const { checkingSince } = following;
    return Effect.sleep(Duration.millis(wait)).pipe(
      Effect.andThen(options.whenVisible),
      Effect.andThen(options.ask),
      Effect.flatMap((status) => hear(status, updating ? undefined : checkingSince)),
      Effect.catch((error) => {
        const refusals = options.refused(error) ? following.refusals + 1 : 0;
        const silentMs = following.silentMs + wait;
        if (refusals >= REFUSALS_BEFORE_ENDING || silentMs >= silenceLimit) {
          return Effect.fail(error);
        }
        const { last, misses } = following;
        const next: Following = { last, misses: misses + 1, refusals, silentMs, checkingSince };
        return Effect.succeed<Page>([[], Option.some(next)]);
      }),
    );
  });

/** A click had a server look for a release; `answered` once it replied to that, or failed. */
export interface AskedCheck {
  readonly id: number;
  readonly answered: boolean;
}

/**
 * A check is on its way to the server or running there. An install that runs is never a check, and
 * an unanswered click counts only while something still waits for it: a dropped connection ends that.
 */
export const isChecking = (
  status: MeshUpdateStatus | null,
  asked: AskedCheck | null,
  waiting: boolean,
) =>
  status !== null && meshUpdateRunning(status)
    ? false
    : status?.checking === true || (waiting && asked?.answered === false);

// Enough for a fleet of one's own, few enough not to flood this machine's Mesh helper.
const UPDATES_AT_ONCE = 8;

/**
 * Starts an update on each machine and answers when each has accepted or failed. `null` is this
 * machine: it goes last, since its restart ends the page that asks the others.
 */
export async function updateInOrder<A>(
  machines: ReadonlyArray<string | null>,
  start: (machine: string | null) => Promise<A>,
): Promise<ReadonlyArray<A>> {
  const paired = machines.filter((machine) => machine !== null).values();
  const answers: Array<A> = [];
  await Promise.all(
    Array.from({ length: UPDATES_AT_ONCE }, async () => {
      for (const machine of paired) answers.push(await start(machine));
    }),
  );
  if (machines.includes(null)) answers.push(await start(null));
  return answers;
}

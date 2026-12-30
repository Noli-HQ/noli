import { type MeshUpdateStatus, meshUpdateRunning } from "@noli/contracts/mesh";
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

interface Following {
  readonly last: MeshUpdateStatus;
  readonly misses: number;
  readonly refusals: number;
  readonly silentMs: number;
}
type Page = readonly [ReadonlyArray<MeshUpdateStatus>, Option.Option<Following | null>];

const heard = (status: MeshUpdateStatus): Page => [
  [status],
  meshUpdateRunning(status) || status.checking === true
    ? Option.some({ last: status, misses: 0, refusals: 0, silentMs: 0 })
    : Option.none(),
];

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
        ? (options.first ?? options.ask).pipe(Effect.map(heard))
        : Effect.succeed(heard(options.known));
    }
    const updating = meshUpdateRunning(following.last);
    const wait = Math.min(
      (updating ? POLL_MS : CHECK_POLL_MS) * 2 ** following.misses,
      MAX_POLL_MS,
    );
    const silenceLimit = updating ? SILENCE_LIMIT_MS : CHECK_SILENCE_LIMIT_MS;
    return Effect.sleep(Duration.millis(wait)).pipe(
      Effect.andThen(options.whenVisible),
      Effect.andThen(options.ask),
      Effect.map(heard),
      Effect.catch((error) => {
        const refusals = options.refused(error) ? following.refusals + 1 : 0;
        const silentMs = following.silentMs + wait;
        if (refusals >= REFUSALS_BEFORE_ENDING || silentMs >= silenceLimit) {
          return Effect.fail(error);
        }
        const { last, misses } = following;
        const next: Following = { last, misses: misses + 1, refusals, silentMs };
        return Effect.succeed<Page>([[], Option.some(next)]);
      }),
    );
  });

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

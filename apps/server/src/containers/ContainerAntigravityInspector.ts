/**
 * Reads a container's Antigravity session log without opening it on the host. Noli's own static
 * `sqlite3` runs inside the container as the agent's user, against one named session, with one of
 * the fixed queries below. Neither SQL nor a path is ever taken from a caller.
 */
import type { ContainerOperationError } from "@noli/contracts/containers";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import {
  AntigravityInspectionError,
  type AntigravitySessionInspector,
  type AntigravityStepEvidence,
  CONVERSATION_SEGMENTS,
  DONE_STEP_STATUS,
  INVOKE_SUBAGENT_STEP_TYPE,
  MAX_ERROR_PAYLOAD_BYTES,
  MAX_INVOKE_ROWS,
  MAX_METADATA_BLOB_BYTES,
  MAX_STEP_BYTES,
  PLANNER_RESPONSE_STEP_TYPE,
  USER_INPUT_STEP_TYPE,
} from "../provider/acp/AntigravityProfileAccess.ts";
import type { ContainerExecCommandOutput } from "./framedExec.ts";

export const CONTAINER_SQLITE3_BIN = "/noli/bin/sqlite3";

const BUSY_TIMEOUT_MS = 250;
const EXEC_TIMEOUT_MS = 5_000;
// Payloads cross the bridge as hex, so a scan costs twice its size there.
const MAX_CONTAINER_SCAN_BYTES = 4 * 1024 * 1024;
const MAX_PLANNER_INDEXES = 64;
const LINE_OVERHEAD_BYTES = 1_024;
// Settling a turn and one subagent check may overlap. More would eat into the container's process limit.
const MAX_CONCURRENT_READS = 2;
const MAX_RECENT_ANSWERS = 16;
const MAX_RECENT_BYTES = 16 * 1024 * 1024;
// Subagent checks repeat while a child works; its launch record does not change that often.
const SUBAGENT_READ_INTERVAL_MS = 2_000;

const SessionId = Schema.String.check(Schema.isPattern(/^[A-Za-z0-9-]{1,64}$/));
const StepIndex = Schema.Int.check(Schema.isBetween({ minimum: -1, maximum: 2 ** 31 }));

/** Everything that can be asked. A request that is not exactly one of these never runs. */
export const AntigravityInspection = Schema.Union([
  Schema.Struct({ op: Schema.Literal("last-step"), sessionId: SessionId }),
  Schema.Struct({
    op: Schema.Literal("steps-after"),
    sessionId: SessionId,
    index: StepIndex,
    turnStartIndex: StepIndex,
  }),
  Schema.Struct({
    op: Schema.Literal("planner-steps"),
    sessionId: SessionId,
    indexes: Schema.Array(StepIndex).check(
      Schema.isMinLength(1),
      Schema.isMaxLength(MAX_PLANNER_INDEXES),
    ),
  }),
  Schema.Struct({
    op: Schema.Literal("invoke-steps-after"),
    sessionId: SessionId,
    index: StepIndex,
  }),
  Schema.Struct({ op: Schema.Literal("invoke-steps"), sessionId: SessionId }),
  Schema.Struct({ op: Schema.Literal("trajectory-metadata"), sessionId: SessionId }),
]);
export type AntigravityInspection = typeof AntigravityInspection.Type;
const decodeInspection = Schema.decodeUnknownOption(AntigravityInspection, {
  onExcessProperty: "error",
});

// A missing `steps` table fails every later statement, so this answer comes first. The transaction
// makes all of them read one snapshot, write-ahead log included.
const SCHEMA_PROBE = `SELECT json_object(
  'steps', EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'steps'),
  'format', EXISTS(SELECT 1 FROM pragma_table_info('steps') WHERE name = 'step_format'))`;
const blob = (column: string) => `CASE typeof(${column}) WHEN 'blob' THEN hex(${column}) END`;

const query = (inspection: AntigravityInspection): string => {
  switch (inspection.op) {
    case "last-step":
      return "SELECT json_object('index', max(idx)) FROM steps";
    case "steps-after": {
      const { index, turnStartIndex } = inspection;
      // Older logs lack `status` or `step_format`: the name then resolves to the outer NULL.
      return `SELECT json_object(
  'index', i, 'type', t, 'status', s, 'format', f, 'payload', p,
  'userInputRead', json(CASE WHEN EXISTS(SELECT 1 FROM steps WHERE idx > ${index} AND idx < i AND step_type = ${USER_INPUT_STEP_TYPE}) THEN 'true' ELSE 'false' END),
  'planner', CASE WHEN t = ${PLANNER_RESPONSE_STEP_TYPE} AND s = ${DONE_STEP_STATUS} AND f = 0 THEN
    (SELECT ${blob("step_payload")} FROM steps WHERE idx = i AND length(step_payload) <= ${MAX_STEP_BYTES}) END,
  'reachedModel', json(CASE WHEN EXISTS(SELECT 1 FROM steps WHERE idx > ${turnStartIndex} AND step_type = ${PLANNER_RESPONSE_STEP_TYPE}) THEN 'true' ELSE 'false' END))
FROM (SELECT newest.idx AS i, newest.step_type AS t,
    (SELECT status FROM steps AS step WHERE step.idx = newest.idx) AS s,
    (SELECT step_format FROM steps AS step WHERE step.idx = newest.idx) AS f,
    CASE typeof(newest.step_payload) WHEN 'blob' THEN hex(substr(newest.step_payload, 1, ${MAX_ERROR_PAYLOAD_BYTES})) END AS p
  FROM (SELECT NULL AS status, NULL AS step_format) AS absent, steps AS newest
  WHERE newest.idx > ${index} ORDER BY newest.idx DESC LIMIT 1)`;
    }
    case "planner-steps":
      // Rows past the scan's size come back by name only, for the caller to ask again.
      return `SELECT json_object('index', idx, 'deferred', json(CASE WHEN total > ${MAX_CONTAINER_SCAN_BYTES} THEN 'true' ELSE 'false' END),
  'payload', CASE WHEN total <= ${MAX_CONTAINER_SCAN_BYTES} THEN ${blob("step_payload")} END)
FROM (SELECT idx, step_payload, sum(length(step_payload)) OVER (ORDER BY idx) AS total FROM steps
  WHERE idx IN (${[...new Set(inspection.indexes)].join(", ")}) AND step_format = 0 AND length(step_payload) <= ${MAX_STEP_BYTES})
ORDER BY idx`;
    case "invoke-steps-after":
      // The running totals stop the scan at the first row past a bound, as the host's reader does.
      return `SELECT json_object('payload', ${blob("step_payload")}) FROM (
  SELECT idx, step_payload, row_number() OVER scan AS n,
    sum(length(step_payload)) OVER scan AS total, max(length(step_payload)) OVER scan AS largest
  FROM (SELECT idx, step_payload FROM steps
    WHERE step_type = ${INVOKE_SUBAGENT_STEP_TYPE} AND step_format = 0 AND idx > ${inspection.index}
    ORDER BY idx LIMIT ${MAX_INVOKE_ROWS + 1})
  WINDOW scan AS (ORDER BY idx))
WHERE n <= ${MAX_INVOKE_ROWS} AND coalesce(total, 0) <= ${MAX_CONTAINER_SCAN_BYTES} AND coalesce(largest, 0) <= ${MAX_STEP_BYTES} ORDER BY idx`;
    case "invoke-steps": {
      const bounds = `SELECT count(*) <= ${MAX_INVOKE_ROWS} AND coalesce(sum(length(step_payload)), 0) <= ${MAX_CONTAINER_SCAN_BYTES}
  AND coalesce(max(length(step_payload)), 0) <= ${MAX_STEP_BYTES} AND coalesce(sum(step_format IS NOT 0), 0) = 0
  FROM steps WHERE step_type = ${INVOKE_SUBAGENT_STEP_TYPE}`;
      return `SELECT json_object('withinBounds', json(CASE WHEN (${bounds}) THEN 'true' ELSE 'false' END));
SELECT json_object('payload', ${blob("step_payload")}) FROM steps
WHERE step_type = ${INVOKE_SUBAGENT_STEP_TYPE} AND (${bounds}) ORDER BY idx`;
    }
    case "trajectory-metadata":
      return `SELECT json_object('payload', ${blob("data")}) FROM trajectory_metadata_blob
WHERE length(data) <= ${MAX_METADATA_BLOB_BYTES} LIMIT 2`;
  }
};

const maxOutputBytes = (inspection: AntigravityInspection): number => {
  switch (inspection.op) {
    case "last-step":
      return 4 * LINE_OVERHEAD_BYTES;
    case "steps-after":
      return 2 * (MAX_ERROR_PAYLOAD_BYTES + MAX_STEP_BYTES) + 4 * LINE_OVERHEAD_BYTES;
    case "trajectory-metadata":
      return 4 * MAX_METADATA_BLOB_BYTES + 4 * LINE_OVERHEAD_BYTES;
    default:
      return 2 * MAX_CONTAINER_SCAN_BYTES + (MAX_INVOKE_ROWS + 4) * LINE_OVERHEAD_BYTES;
  }
};

// It goes into a `file:` URI, where `?`, `#` and `%` mean something, and it must not climb.
const PROFILE_PATH = /^(?:\/(?!\.{1,2}(?:\/|$))[A-Za-z0-9._-]+)+$/;

/** The exact command for one inspection, which is already validated. */
export const antigravityInspectionCommand = (
  geminiHome: string,
  inspection: AntigravityInspection,
): ReadonlyArray<string> => {
  if (!PROFILE_PATH.test(geminiHome)) throw invalidProfilePath;
  return [
    CONTAINER_SQLITE3_BIN,
    "-batch",
    "-bail",
    // The agent owns its home, and `~/.sqliterc` may hold shell commands.
    "-init",
    "/dev/null",
    "-safe",
    "-readonly",
    "-noheader",
    "-list",
    "-cmd",
    `.timeout ${BUSY_TIMEOUT_MS}`,
    `file:${geminiHome}/${CONVERSATION_SEGMENTS.join("/")}/${inspection.sessionId}.db?mode=ro`,
    inspection.op === "trajectory-metadata"
      ? `${query(inspection)};`
      : `BEGIN;\n${SCHEMA_PROBE};\n${query(inspection)};\nCOMMIT;`,
  ];
};

const Hex = Schema.NullOr(
  Schema.String.check(
    Schema.isMaxLength(2 * MAX_STEP_BYTES),
    Schema.isPattern(/^(?:[0-9A-F]{2})*$/),
  ),
);
const line = <S extends Schema.Top>(schema: S) => Schema.fromJsonString(schema);
const decodeProbe = Schema.decodeUnknownOption(
  line(Schema.Struct({ steps: Schema.Literals([0, 1]), format: Schema.Literals([0, 1]) })),
);
const decodeLastStep = Schema.decodeUnknownOption(
  line(Schema.Struct({ index: Schema.NullOr(StepIndex) })),
);
const decodeStep = Schema.decodeUnknownOption(
  line(
    Schema.Struct({
      index: StepIndex,
      type: Schema.Int,
      status: Schema.NullOr(Schema.Int),
      format: Schema.NullOr(Schema.Int),
      payload: Hex,
      userInputRead: Schema.Boolean,
      planner: Hex,
      reachedModel: Schema.Boolean,
    }),
  ),
);
const decodeIndexedPayload = Schema.decodeUnknownOption(
  line(Schema.Struct({ index: StepIndex, deferred: Schema.Boolean, payload: Hex })),
);
const decodePayload = Schema.decodeUnknownOption(line(Schema.Struct({ payload: Hex })));
const decodeBounds = Schema.decodeUnknownOption(
  line(Schema.Struct({ withinBounds: Schema.Boolean })),
);

const bytesOf = (hex: string | null) =>
  hex === null ? undefined : new Uint8Array(Buffer.from(hex, "hex"));

const failure = (reason: AntigravityInspectionError["reason"], detail: string) =>
  new AntigravityInspectionError({ reason, detail });

const invalidProfilePath = failure("invalid_request", "the profile is not a plain absolute path.");
const invalidOutput = failure("invalid_output", "its session log gave an unexpected answer.");

// Only which failure it was: sqlite's own text can quote the agent's data.
const exitFailure = (stderr: string) => {
  if (/database is (?:locked|busy)/i.test(stderr)) {
    return failure("busy", "its session log stayed locked.");
  }
  if (/malformed|not a database|corrupt/i.test(stderr)) {
    return failure("corrupt", "its session log is damaged.");
  }
  return failure("unavailable", "its session log could not be read.");
};

interface InspectionRows {
  readonly probe: { readonly steps: boolean; readonly format: boolean };
  readonly lines: ReadonlyArray<string>;
}

const readRows = (
  inspection: AntigravityInspection,
  output: ContainerExecCommandOutput,
): InspectionRows | AntigravityInspectionError => {
  if (output.stdoutTruncated) {
    return failure("output_limit", "its session log gave more than Noli reads at once.");
  }
  const lines = output.stdout.split("\n").filter((text) => text !== "");
  if (inspection.op === "trajectory-metadata") {
    return output.exitCode === 0
      ? { probe: { steps: true, format: true }, lines }
      : exitFailure(output.stderr);
  }
  const probed = lines[0] === undefined ? Option.none() : decodeProbe(lines[0]);
  if (Option.isSome(probed) && probed.value.steps === 0) {
    // The statements after the probe name the missing table, so sqlite3 then exits with an error.
    return { probe: { steps: false, format: false }, lines: [] };
  }
  if (output.exitCode !== 0) return exitFailure(output.stderr);
  if (Option.isNone(probed)) return invalidOutput;
  return { probe: { steps: true, format: probed.value.format === 1 }, lines: lines.slice(1) };
};

const decodeAll = <A>(
  lines: ReadonlyArray<string>,
  decode: (text: string) => Option.Option<A>,
): ReadonlyArray<A> => {
  const decoded = lines.map(decode);
  if (!decoded.every(Option.isSome)) throw invalidOutput;
  return decoded.map((entry) => entry.value);
};

const inspectionKey = (fileIdentity: string, inspection: AntigravityInspection) =>
  [
    fileIdentity,
    inspection.op,
    inspection.sessionId,
    "index" in inspection ? inspection.index : "",
    "indexes" in inspection ? inspection.indexes.join() : "",
  ].join(":");

const noStepsYet = failure("unavailable", "its session log has no steps table.");

/** One session launch's inspector. `exec` runs a command in that launch's container. */
export const makeContainerAntigravityInspector = Effect.fn("ContainerAntigravityInspector.make")(
  function* (input: {
    readonly geminiHome: string;
    readonly exec: (command: {
      readonly cmd: ReadonlyArray<string>;
      readonly timeoutMs: number;
      readonly maxOutputBytes: number;
    }) => Effect.Effect<ContainerExecCommandOutput, ContainerOperationError>;
  }) {
    if (!PROFILE_PATH.test(input.geminiHome)) return yield* invalidProfilePath;
    const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
    const reads = yield* Semaphore.make(MAX_CONCURRENT_READS);
    // Subagent checks never hold more than one of them, so a turn can always settle.
    const sharedReads = yield* Semaphore.make(1);

    const inspect = Effect.fn("ContainerAntigravityInspector.inspect")(function* (
      request: unknown,
    ) {
      const decoded = decodeInspection(request);
      if (Option.isNone(decoded)) {
        return yield* failure("invalid_request", "the request is not one Noli makes.");
      }
      const inspection = decoded.value;
      yield* Effect.annotateCurrentSpan({ op: inspection.op });
      const output = yield* reads.withPermits(1)(
        input
          .exec({
            cmd: antigravityInspectionCommand(input.geminiHome, inspection),
            timeoutMs: EXEC_TIMEOUT_MS,
            maxOutputBytes: maxOutputBytes(inspection),
          })
          .pipe(
            Effect.mapError((error) =>
              /timed out/i.test(error.detail)
                ? failure("timeout", "its session log took too long to read.")
                : failure("unavailable", "its container did not answer."),
            ),
          ),
      );
      const rows = readRows(inspection, output);
      return "_tag" in rows ? yield* rows : rows;
    });

    // Keyed by the whole request, so a prompt's own reads are never answered from an earlier one.
    const flights = new Map<
      string,
      Deferred.Deferred<InspectionRows, AntigravityInspectionError>
    >();
    const recent = new Map<
      string,
      { readonly at: number; readonly bytes: number; readonly rows: InspectionRows }
    >();
    const remember = (key: string, at: number, rows: InspectionRows) => {
      const bytes = rows.lines.reduce((total, text) => total + text.length, 0);
      recent.set(key, { at, bytes, rows });
      let total = 0;
      for (const answer of recent.values()) total += answer.bytes;
      for (const [oldest, answer] of recent) {
        if (recent.size <= MAX_RECENT_ANSWERS && total <= MAX_RECENT_BYTES) break;
        recent.delete(oldest);
        total -= answer.bytes;
      }
    };

    /** For checks that repeat while subagents work: one process per question, and not too often. */
    const inspectShared = Effect.fn("ContainerAntigravityInspector.inspectShared")(function* (
      fileIdentity: string,
      inspection: AntigravityInspection,
    ) {
      const key = inspectionKey(fileIdentity, inspection);
      const now = yield* Clock.currentTimeMillis;
      for (const [other, { at }] of recent) {
        if (now - at >= SUBAGENT_READ_INTERVAL_MS) recent.delete(other);
      }
      const known = recent.get(key);
      if (known !== undefined) return known.rows;
      const running = flights.get(key);
      if (running !== undefined) return yield* Deferred.await(running);
      const flight = Deferred.makeUnsafe<InspectionRows, AntigravityInspectionError>();
      flights.set(key, flight);
      return yield* sharedReads
        .withPermits(1)(inspect(inspection))
        .pipe(
          Effect.tap((rows) =>
            Effect.map(Clock.currentTimeMillis, (at) => remember(key, at, rows)),
          ),
          Effect.onExit((exit) =>
            Effect.sync(() => {
              flights.delete(key);
              Deferred.doneUnsafe(
                flight,
                Exit.isSuccess(exit) || Exit.hasFails(exit)
                  ? exit
                  : Exit.fail(failure("unavailable", "the read was stopped.")),
              );
            }),
          ),
        );
    });

    /** Reads of one session log. `fileIdentity` keeps another file's answers from passing for its own. */
    const inspectorFor = (fileIdentity: string): AntigravitySessionInspector => ({
      lastStepIndex: async (sessionId) => {
        const { probe, lines } = await runPromise(inspect({ op: "last-step", sessionId }));
        if (!probe.steps) return undefined;
        const [row, ...others] = decodeAll(lines, decodeLastStep);
        if (row === undefined || others.length > 0) throw invalidOutput;
        return row.index ?? -1;
      },
      stepsAfter: async (sessionId, after): Promise<AntigravityStepEvidence | undefined> => {
        const { probe, lines } = await runPromise(
          inspect({ op: "steps-after", sessionId, ...after }),
        );
        if (!probe.steps) return undefined;
        const [row, ...others] = decodeAll(lines, decodeStep);
        if (others.length > 0 || (row !== undefined && row.index <= after.index))
          throw invalidOutput;
        return {
          hasFormat: probe.format,
          last:
            row === undefined
              ? undefined
              : {
                  index: row.index,
                  type: row.type,
                  status: row.status,
                  format: row.format,
                  payload: bytesOf(row.payload) ?? null,
                },
          userInputRead: row?.userInputRead === true,
          plannerPayload: bytesOf(row?.planner ?? null),
          reachedModel: row?.reachedModel === true,
        };
      },
      plannerSteps: async (sessionId, indexes) => {
        const payloads = new Map<number, Uint8Array | undefined>();
        let wanted: ReadonlyArray<number> = [...new Set(indexes)];
        while (wanted.length > 0) {
          const asked = wanted.slice(0, MAX_PLANNER_INDEXES);
          const { probe, lines } = await runPromise(
            inspectShared(fileIdentity, { op: "planner-steps", sessionId, indexes: asked }),
          );
          if (!probe.steps) throw noStepsYet;
          const rows = decodeAll(lines, decodeIndexedPayload);
          const deferred = rows.flatMap((row) => (row.deferred ? [row.index] : []));
          // One step always fits, so an answer that defers all it names is not sqlite's.
          if (deferred.length > 0 && deferred.length === rows.length) throw invalidOutput;
          for (const row of rows) if (!row.deferred) payloads.set(row.index, bytesOf(row.payload));
          wanted = [...deferred, ...wanted.slice(MAX_PLANNER_INDEXES)];
        }
        return indexes.map((index) => payloads.get(index));
      },
      findInvokeStep: async (sessionId, index, match) => {
        const { probe, lines } = await runPromise(
          inspectShared(fileIdentity, { op: "invoke-steps-after", sessionId, index }),
        );
        if (!probe.steps) throw noStepsYet;
        for (const { payload } of decodeAll(lines, decodePayload)) {
          const bytes = bytesOf(payload);
          const found = bytes === undefined ? undefined : match(bytes);
          if (found !== undefined) return found;
        }
        return undefined;
      },
      invokeSteps: async (sessionId) => {
        const { probe, lines } = await runPromise(
          inspectShared(fileIdentity, { op: "invoke-steps", sessionId }),
        );
        if (!probe.steps) throw noStepsYet;
        const [bounds] = decodeAll(lines.slice(0, 1), decodeBounds);
        if (bounds === undefined) throw invalidOutput;
        return bounds.withinBounds
          ? decodeAll(lines.slice(1), decodePayload).map(({ payload }) => bytesOf(payload))
          : undefined;
      },
      trajectoryMetadata: async (sessionId) => {
        const { lines } = await runPromise(inspect({ op: "trajectory-metadata", sessionId }));
        return decodeAll(lines, decodePayload).flatMap(({ payload }) => bytesOf(payload) ?? []);
      },
    });
    return { inspect, inspectorFor };
  },
);

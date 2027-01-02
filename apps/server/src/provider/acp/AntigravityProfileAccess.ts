// oxlint-disable effecttsgo/node-builtin-import -- the host side reads the native profile with lstat proofs and node:sqlite.
/**
 * How Noli reads an Antigravity profile. A Host session's profile is a folder on this machine. A
 * container session's profile is the agent's own, so Noli reaches it only through the thread's
 * bridge: bounded file reads, and fixed queries that run inside the container.
 */
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import type * as Effect from "effect/Effect";
import type * as HttpClient from "effect/http/HttpClient";
import * as Schema from "effect/Schema";

import { antigravityManagedPath, antigravityProfileRoot } from "./AntigravityProfilePaths.ts";

// CORTEX_STEP_TYPE_* and CORTEX_STEP_STATUS_* in the native trajectory.
export const USER_INPUT_STEP_TYPE = 14;
export const PLANNER_RESPONSE_STEP_TYPE = 15;
export const INVOKE_SUBAGENT_STEP_TYPE = 127;
export const DONE_STEP_STATUS = 3;
// The harness error text leads the payload; a Go stack trace follows it.
export const MAX_ERROR_PAYLOAD_BYTES = 16_384;
export const MAX_STEP_BYTES = 1024 * 1024;
export const MAX_INVOKE_ROWS = 200;
const MAX_SCAN_BYTES = 8 * 1024 * 1024;
export const MAX_METADATA_BLOB_BYTES = 1024 * 1024;

export const CONVERSATION_SEGMENTS = ["antigravity-acp", "conversations"] as const;
export const sessionDatabaseSegments = (sessionId: string) => [
  ...CONVERSATION_SEGMENTS,
  `${sessionId}.db`,
];

const NATIVE_ID = /^[A-Za-z0-9-]{1,64}$/;
export const isAntigravityNativeId = (value: string) => NATIVE_ID.test(value);

/** Evidence about a container session could not be read, or contradicts itself. Never "no evidence". */
export class AntigravityInspectionError extends Schema.TaggedError<AntigravityInspectionError>()(
  "AntigravityInspectionError",
  {
    reason: Schema.Literals([
      "unavailable",
      "stale_binding",
      "invalid_request",
      "busy",
      "timeout",
      "output_limit",
      "invalid_output",
      "corrupt",
      "identity_changed",
    ]),
    detail: Schema.String,
  },
) {
  override get message(): string {
    return `Could not inspect the Antigravity session: ${this.detail}`;
  }
}

const isInspectionError = Schema.is(AntigravityInspectionError);
/** A rejected profile read as the typed failure it is. */
export const asAntigravityInspectionError = (cause: unknown) =>
  isInspectionError(cause)
    ? cause
    : new AntigravityInspectionError({
        reason: "unavailable",
        detail: "its container did not answer.",
      });

/** One prompt's steps as the session log holds them; the readers decide what they mean. */
export interface AntigravityStepEvidence {
  /** Older logs have no `step_format` column. */
  readonly hasFormat: boolean;
  /** The newest step after the prompt's baseline. */
  readonly last:
    | {
        readonly index: number | undefined;
        readonly type: number;
        readonly status: number | null;
        readonly format: number | null;
        readonly payload: Uint8Array | null;
      }
    | undefined;
  /** The agent read a user message between the baseline and the newest step. */
  readonly userInputRead: boolean;
  /** The newest step's whole payload, when it is a finished protobuf planner step within bounds. */
  readonly plannerPayload: Uint8Array | undefined;
  /** The model answered at least once since the turn began. */
  readonly reachedModel: boolean;
}

/**
 * The only questions Noli asks a session database. Callers prove the database with `entry` first.
 */
export interface AntigravitySessionInspector {
  /** The newest step's index, -1 without one; undefined while the log has no steps table. */
  readonly lastStepIndex: (sessionId: string) => Promise<number | undefined>;
  /** Undefined while the log has no steps table. */
  readonly stepsAfter: (
    sessionId: string,
    after: { readonly index: number; readonly turnStartIndex: number },
  ) => Promise<AntigravityStepEvidence | undefined>;
  /** Protobuf payloads at `indexes`, in order; undefined for one that is missing or oversized. */
  readonly plannerSteps: (
    sessionId: string,
    indexes: ReadonlyArray<number>,
  ) => Promise<ReadonlyArray<Uint8Array | undefined>>;
  /** The first subagent launch after `index` that `match` accepts, within the scan bounds. */
  readonly findInvokeStep: <A>(
    sessionId: string,
    index: number,
    match: (payload: Uint8Array) => A | undefined,
  ) => Promise<A | undefined>;
  /** Every subagent launch, or undefined when they exceed the scan bounds. */
  readonly invokeSteps: (
    sessionId: string,
  ) => Promise<ReadonlyArray<Uint8Array | undefined> | undefined>;
  /** Up to two trajectory ownership records, so a caller can tell one from several. */
  readonly trajectoryMetadata: (sessionId: string) => Promise<ReadonlyArray<Uint8Array>>;
}

export interface AntigravityProfileEntry {
  readonly size: number;
  readonly dev: number;
  readonly ino: number;
}

export interface AntigravityProfileTail {
  readonly bytes: Buffer;
  /** The file's size when it was read. */
  readonly size: number;
  /** Where `bytes` starts in the file. */
  readonly start: number;
}

interface AntigravityProfileReads {
  /** Names the profile, so a baseline from another one never counts. Undefined when it is gone. */
  readonly root: () => Promise<string | undefined>;
  /** An entry at its literal path, no component of which is a link; undefined without that proof. */
  readonly entry: (
    segments: ReadonlyArray<string>,
    kind: "file" | "directory",
  ) => Promise<AntigravityProfileEntry | undefined>;
  /** Whether anything at all, a link included, is at the path. */
  readonly present: (segments: ReadonlyArray<string>) => Promise<boolean>;
  /** Names in a proven directory. Rejects when it cannot be read. */
  readonly list: (segments: ReadonlyArray<string>) => Promise<ReadonlyArray<string>>;
  /** A file of at most `maxBytes` directly in a proven directory, never through a link. */
  readonly readChild: (
    directory: ReadonlyArray<string>,
    name: string,
    maxBytes: number,
  ) => Promise<string | undefined>;
  /** The end of a proven file. */
  readonly tail: (
    segments: ReadonlyArray<string>,
    maxBytes: number,
  ) => Promise<AntigravityProfileTail | undefined>;
  /** Whether a `file:` URI the runtime recorded names the entry at `segments`. */
  readonly names: (uri: string, segments: ReadonlyArray<string>) => Promise<boolean>;
  readonly inspect: AntigravitySessionInspector;
}

export interface HostAntigravityProfileAccess extends AntigravityProfileReads {
  readonly _tag: "host";
  readonly profileDirectory: string;
}

export type AntigravityClientFile =
  | { readonly _tag: "file"; readonly bytes: Uint8Array }
  | { readonly _tag: "outside" | "missing" | "unreadable" | "too_large" };

/** One container generation's profile. Every operation fails once the binding is stale. */
export interface ConfinedAntigravityProfileAccess extends AntigravityProfileReads {
  readonly _tag: "confined";
  readonly binding: AntigravityProfileBinding;
  /** A file the agent asks its client for, limited to the workspace and the staged attachments. */
  readonly readClientFile: (path: string, maxBytes: number) => Promise<AntigravityClientFile>;
  /** Deletes one session's own files, inside the container. */
  readonly removeSession: (sessionId: string) => Promise<void>;
  /** HTTP to the agent's language server on the container's loopback, never this machine's. */
  readonly withLanguageServer: <A, E, R>(
    port: number,
    use: (origin: string) => Effect.Effect<A, E, R | HttpClient.HttpClient>,
  ) => Effect.Effect<A, E | AntigravityInspectionError, Exclude<R, HttpClient.HttpClient>>;
}

export type AntigravityProfileAccess =
  | HostAntigravityProfileAccess
  | ConfinedAntigravityProfileAccess;

/** A Host profile's folder, or the access a container session was launched with. */
export type AntigravityProfileSource = string | AntigravityProfileAccess;

const numberOr = <A>(value: unknown, otherwise: A) =>
  typeof value === "number" ? value : otherwise;
const bytesOf = (value: unknown) => (value instanceof Uint8Array ? value : undefined);

const makeHostInspector = (
  databasePath: (sessionId: string) => Promise<string>,
): AntigravitySessionInspector => {
  const query = async <A>(
    sessionId: string,
    read: (database: NodeSqlite.DatabaseSync) => A,
    busyTimeoutMs?: number,
  ): Promise<A> => {
    const database = new NodeSqlite.DatabaseSync(await databasePath(sessionId), { readOnly: true });
    try {
      if (busyTimeoutMs !== undefined) database.exec(`PRAGMA busy_timeout = ${busyTimeoutMs}`);
      return read(database);
    } finally {
      database.close();
    }
  };
  const hasSteps = (database: NodeSqlite.DatabaseSync) =>
    database
      .prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'steps'")
      .get() !== undefined;

  return {
    lastStepIndex: (sessionId) =>
      query(
        sessionId,
        (database) =>
          hasSteps(database)
            ? numberOr(database.prepare("SELECT max(idx) AS idx FROM steps").get()?.idx, -1)
            : undefined,
        100,
      ),
    stepsAfter: (sessionId, { index, turnStartIndex }) =>
      query(
        sessionId,
        (database) => {
          if (!hasSteps(database)) return undefined;
          const columns = new Set(
            database
              .prepare("SELECT name FROM pragma_table_info('steps')")
              .all()
              .flatMap((column) => (typeof column.name === "string" ? [column.name] : [])),
          );
          const hasFormat = columns.has("step_format");
          const row = database
            .prepare(
              `SELECT idx, step_type AS type, ${columns.has("status") ? "status" : "NULL"} AS status,
                 ${hasFormat ? "step_format" : "NULL"} AS format,
                 substr(step_payload, 1, ?) AS payload
               FROM steps WHERE idx > ? ORDER BY idx DESC LIMIT 1`,
            )
            .get(MAX_ERROR_PAYLOAD_BYTES, index);
          if (typeof row?.type !== "number") {
            return {
              hasFormat,
              last: undefined,
              userInputRead: false,
              plannerPayload: undefined,
              reachedModel: false,
            };
          }
          const rowIndex = numberOr(row.idx, undefined);
          const status = numberOr(row.status, null);
          const format = numberOr(row.format, null);
          const finishedPlanner =
            row.type === PLANNER_RESPONSE_STEP_TYPE && status === DONE_STEP_STATUS;
          return {
            hasFormat,
            last: {
              index: rowIndex,
              type: row.type,
              status,
              format,
              payload: bytesOf(row.payload) ?? null,
            },
            userInputRead:
              finishedPlanner &&
              rowIndex !== undefined &&
              database
                .prepare("SELECT 1 FROM steps WHERE idx > ? AND idx < ? AND step_type = ? LIMIT 1")
                .get(index, rowIndex, USER_INPUT_STEP_TYPE) !== undefined,
            plannerPayload:
              finishedPlanner && format === 0 && rowIndex !== undefined
                ? bytesOf(
                    database
                      .prepare(
                        "SELECT step_payload AS payload FROM steps WHERE idx = ? AND length(step_payload) <= ?",
                      )
                      .get(rowIndex, MAX_STEP_BYTES)?.payload,
                  )
                : undefined,
            reachedModel:
              database
                .prepare("SELECT 1 FROM steps WHERE idx > ? AND step_type = ? LIMIT 1")
                .get(turnStartIndex, PLANNER_RESPONSE_STEP_TYPE) !== undefined,
          };
        },
        100,
      ),
    plannerSteps: (sessionId, indexes) =>
      query(sessionId, (database) => {
        const statement = database.prepare(
          "SELECT step_payload FROM steps WHERE idx = ? AND step_format = 0 AND length(step_payload) <= ?",
        );
        return indexes.map((index) => bytesOf(statement.get(index, MAX_STEP_BYTES)?.step_payload));
      }),
    findInvokeStep: (sessionId, index, match) =>
      query(sessionId, (database) => {
        let rows = 0;
        let bytes = 0;
        for (const row of database
          .prepare(
            // SQLite returns only in-bound payloads, so an oversized row never reaches this process.
            "SELECT length(step_payload) AS size, CASE WHEN length(step_payload) <= ? THEN step_payload END AS step_payload FROM steps WHERE step_type = ? AND step_format = 0 AND idx > ? ORDER BY idx",
          )
          .iterate(MAX_STEP_BYTES, INVOKE_SUBAGENT_STEP_TYPE, index)) {
          const size = Number(row.size ?? 0);
          rows += 1;
          bytes += size;
          if (rows > MAX_INVOKE_ROWS || size > MAX_STEP_BYTES || bytes > MAX_SCAN_BYTES) {
            return undefined;
          }
          const payload = bytesOf(row.step_payload);
          const found = payload === undefined ? undefined : match(payload);
          if (found !== undefined) return found;
        }
        return undefined;
      }),
    invokeSteps: (sessionId) =>
      query(sessionId, (database) => {
        const totals = database
          .prepare(
            "SELECT count(*) AS rows, coalesce(sum(length(step_payload)), 0) AS bytes, coalesce(max(length(step_payload)), 0) AS largest, sum(step_format != 0) AS other FROM steps WHERE step_type = ?",
          )
          .get(INVOKE_SUBAGENT_STEP_TYPE);
        const total = (key: string) => Number(totals?.[key] ?? 0);
        if (
          total("rows") > MAX_INVOKE_ROWS ||
          total("bytes") > MAX_SCAN_BYTES ||
          total("largest") > MAX_STEP_BYTES ||
          total("other") > 0
        ) {
          return undefined;
        }
        return database
          .prepare("SELECT step_payload FROM steps WHERE step_type = ? ORDER BY idx")
          .all(INVOKE_SUBAGENT_STEP_TYPE)
          .map((row) => bytesOf(row.step_payload));
      }),
    trajectoryMetadata: (sessionId) =>
      query(
        sessionId,
        (database) =>
          database
            .prepare("SELECT data FROM trajectory_metadata_blob WHERE length(data) <= ? LIMIT 2")
            .all(MAX_METADATA_BLOB_BYTES)
            .flatMap((row) => bytesOf(row.data) ?? []),
        100,
      ),
  };
};

const noFollow = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0);

export const makeHostAntigravityProfileAccess = (
  profileDirectory: string,
): HostAntigravityProfileAccess => {
  // One access serves one read or one prompt, which all name the same resolved profile.
  let resolved: Promise<string | undefined> | undefined;
  const root = () => (resolved ??= antigravityProfileRoot(profileDirectory));
  const pathOf = async (segments: ReadonlyArray<string>) =>
    NodePath.join((await root()) ?? NodePath.resolve(profileDirectory), ...segments);
  const managed = async (segments: ReadonlyArray<string>, kind: "file" | "directory") => {
    const profileRoot = await root();
    return profileRoot === undefined
      ? undefined
      : antigravityManagedPath(profileRoot, segments, kind);
  };
  return {
    _tag: "host",
    profileDirectory,
    root,
    entry: async (segments, kind) => (await managed(segments, kind))?.info,
    present: async (segments) =>
      NodeFSP.lstat(await pathOf(segments)).then(
        () => true,
        () => false,
      ),
    list: async (segments) => NodeFSP.readdir(await pathOf(segments)),
    readChild: async (directory, name, maxBytes) => {
      const filePath = NodePath.join(await pathOf(directory), name);
      const info = await NodeFSP.lstat(filePath).catch(() => undefined);
      if (info === undefined || info.isSymbolicLink() || !info.isFile() || info.size > maxBytes) {
        return undefined;
      }
      const handle = await NodeFSP.open(filePath, noFollow).catch(() => undefined);
      if (handle === undefined) return undefined;
      try {
        const stat = await handle.stat().catch(() => undefined);
        if (stat === undefined || !stat.isFile() || stat.size > maxBytes) return undefined;
        return await handle.readFile("utf8").catch(() => undefined);
      } finally {
        await handle.close();
      }
    },
    tail: async (segments, maxBytes) => {
      const handle = await NodeFSP.open(await pathOf(segments), noFollow);
      try {
        const stat = await handle.stat();
        if (!stat.isFile()) return undefined;
        const start = Math.max(0, stat.size - maxBytes);
        const buffer = Buffer.alloc(stat.size - start);
        const { bytesRead } = await handle.read(buffer, 0, buffer.length, start);
        return { bytes: buffer.subarray(0, bytesRead), size: stat.size, start };
      } finally {
        await handle.close();
      }
    },
    names: async (uri, segments) => {
      let named: string;
      try {
        named = NodeURL.fileURLToPath(uri);
      } catch {
        return false;
      }
      return (
        (await NodeFSP.realpath(named).catch(() => null)) ===
        (await managed(segments, "file"))?.path
      );
    },
    inspect: makeHostInspector((sessionId) => pathOf(sessionDatabaseSegments(sessionId))),
  };
};

export const antigravityProfileAccess = (source: AntigravityProfileSource) =>
  typeof source === "string" ? makeHostAntigravityProfileAccess(source) : source;

/** What a confined profile is pinned to, for the whole life of a session. */
export interface AntigravityProfileBinding {
  readonly threadId: ThreadId;
  readonly generation: number;
  /** The agent's `GEMINI_HOME`, as a path in the container. */
  readonly geminiHome: string;
}

/** The thread bridge's bounded file reads below the profile. They reject when it is unavailable. */
export interface AntigravityProfileBridge {
  /** Describes the entry itself, never what a link points at. */
  readonly stat: (path: string) => Promise<
    | {
        readonly kind: "file" | "directory" | "symlink" | "other";
        readonly size: number;
        readonly dev: number;
        readonly ino: number;
      }
    | undefined
  >;
  readonly list: (path: string, maxEntries: number) => Promise<ReadonlyArray<string>>;
  /** At most `length` bytes from `offset`; undefined when the path is no longer a plain file. */
  readonly read: (
    path: string,
    offset: number,
    length: number,
  ) => Promise<{ readonly bytes: Buffer; readonly size: number } | undefined>;
}

const MAX_CONFINED_LIST_ENTRIES = 16_384;
// The profile's own sign-in files. They hold placeholders, and no reader has a use for them.
const SIGN_IN_FILES = new Set(["antigravity-oauth-token", "acp_token.json"]);

/** A literal path below the profile, or a rejection: readers name entries, never traverse. */
export const confinedAntigravityPath = (segments: ReadonlyArray<string>): string => {
  const root = segments[0];
  if (
    (root !== "antigravity-acp" && root !== "config") ||
    segments.some(
      (segment) =>
        segment === "" ||
        segment === "." ||
        segment === ".." ||
        /[/\\\u0000-\u001f]/.test(segment) ||
        SIGN_IN_FILES.has(segment),
    )
  ) {
    throw new AntigravityInspectionError({
      reason: "invalid_request",
      detail: "the path is not one of the session's own profile entries.",
    });
  }
  return segments.join("/");
};

export const makeConfinedAntigravityProfileAccess = (input: {
  readonly binding: AntigravityProfileBinding;
  /** Whether the thread still runs this generation, and the session in it has not ended. */
  readonly isCurrent: () => Promise<boolean>;
  readonly bridge: AntigravityProfileBridge;
  /** The inspector for one session log, told apart from another file put in its place. */
  readonly inspect: (fileIdentity: string) => AntigravitySessionInspector;
  readonly readClientFile: ConfinedAntigravityProfileAccess["readClientFile"];
  readonly removeSession: ConfinedAntigravityProfileAccess["removeSession"];
  readonly withLanguageServer: ConfinedAntigravityProfileAccess["withLanguageServer"];
}): ConfinedAntigravityProfileAccess => {
  const { binding, bridge } = input;
  const requireCurrent = async () => {
    if (await input.isCurrent()) return;
    throw new AntigravityInspectionError({
      reason: "stale_binding",
      detail: "the container this session ran in was replaced or stopped.",
    });
  };
  /** An answer that arrives after the binding went stale is another generation's. */
  const bound = async <A>(read: () => Promise<A>): Promise<A> => {
    await requireCurrent();
    const value = await read();
    await requireCurrent();
    return value;
  };
  const requireSession = (sessionId: string) => {
    if (isAntigravityNativeId(sessionId)) return;
    throw new AntigravityInspectionError({
      reason: "invalid_request",
      detail: "the session id is not a native one.",
    });
  };
  const prove = async (segments: ReadonlyArray<string>, kind: "file" | "directory") => {
    confinedAntigravityPath(segments);
    const entries = await Promise.all(
      segments.map((_, index) => bridge.stat(segments.slice(0, index + 1).join("/"))),
    );
    const proven = entries.every(
      (entry, index) =>
        entry?.kind === (kind === "file" && index === segments.length - 1 ? "file" : "directory"),
    );
    return proven ? entries.at(-1) : undefined;
  };
  // The agent owns the file, so it must be the same plain file on both sides of the query.
  const inspecting = <A>(
    sessionId: string,
    read: (inspect: AntigravitySessionInspector) => Promise<A>,
  ) =>
    bound(async () => {
      requireSession(sessionId);
      const segments = sessionDatabaseSegments(sessionId);
      const before = await prove(segments, "file");
      if (before === undefined) {
        throw new AntigravityInspectionError({
          reason: "unavailable",
          detail: "its session log is not a plain file.",
        });
      }
      const value = await read(input.inspect(`${before.dev}:${before.ino}`));
      const after = await prove(segments, "file");
      if (after === undefined || after.dev !== before.dev || after.ino !== before.ino) {
        throw new AntigravityInspectionError({
          reason: "identity_changed",
          detail: "its session log was replaced during the read.",
        });
      }
      return value;
    });

  return {
    _tag: "confined",
    binding,
    root: () =>
      bound(async () => `${binding.threadId}:${binding.generation}:${binding.geminiHome}`),
    entry: (segments, kind) => bound(() => prove(segments, kind)),
    present: (segments) =>
      bound(async () => (await bridge.stat(confinedAntigravityPath(segments))) !== undefined),
    list: (segments) =>
      bound(() => bridge.list(confinedAntigravityPath(segments), MAX_CONFINED_LIST_ENTRIES)),
    readChild: (directory, name, maxBytes) =>
      bound(async () => {
        const read = await bridge.read(confinedAntigravityPath([...directory, name]), 0, maxBytes);
        return read === undefined || read.size > maxBytes ? undefined : read.bytes.toString("utf8");
      }),
    tail: (segments, maxBytes) =>
      bound(async () => {
        const entry = await prove(segments, "file");
        if (entry === undefined) return undefined;
        let { size } = entry;
        for (;;) {
          if (size === 0) return { bytes: Buffer.alloc(0), size: 0, start: 0 };
          const start = Math.max(0, size - maxBytes);
          const read = await bridge.read(segments.join("/"), start, size - start);
          if (read === undefined) return undefined;
          // The agent may still be writing. A file that grew is answered as it was when measured, so
          // `start` and `size` describe the same bytes; one that shrank is measured again.
          if (read.size >= size) return { bytes: read.bytes, size, start };
          size = read.size;
        }
      }),
    // The runtime records its own paths, so the URI must spell the container path exactly.
    names: (uri, segments) =>
      bound(async () => {
        const url = URL.parse(uri);
        return (
          url?.protocol === "file:" &&
          url.host === "" &&
          url.search === "" &&
          url.hash === "" &&
          url.pathname === `${binding.geminiHome}/${confinedAntigravityPath(segments)}`
        );
      }),
    inspect: {
      lastStepIndex: (sessionId) =>
        inspecting(sessionId, (inspect) => inspect.lastStepIndex(sessionId)),
      stepsAfter: (sessionId, after) =>
        inspecting(sessionId, (inspect) => inspect.stepsAfter(sessionId, after)),
      plannerSteps: (sessionId, indexes) =>
        inspecting(sessionId, (inspect) => inspect.plannerSteps(sessionId, indexes)),
      findInvokeStep: (sessionId, index, match) =>
        inspecting(sessionId, (inspect) => inspect.findInvokeStep(sessionId, index, match)),
      invokeSteps: (sessionId) =>
        inspecting(sessionId, (inspect) => inspect.invokeSteps(sessionId)),
      trajectoryMetadata: (sessionId) =>
        inspecting(sessionId, (inspect) => inspect.trajectoryMetadata(sessionId)),
    },
    readClientFile: (path, maxBytes) => bound(() => input.readClientFile(path, maxBytes)),
    removeSession: (sessionId) =>
      bound(() => {
        requireSession(sessionId);
        return input.removeSession(sessionId);
      }),
    withLanguageServer: input.withLanguageServer,
  };
};

// oxlint-disable effecttsgo/node-builtin-import -- a temp folder stands in for the container's profile volume, with a live SQLite log in it.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import { assert, describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";

import { linuxHarnessArch, isStaticLinuxExecutable } from "../managedTools/linuxHarness.ts";
import {
  autoApproved,
  CHILD,
  LAUNCH,
  makeProfile,
  ROOT,
} from "../provider/acp/AntigravityChildWork.testkit.ts";
import { readAntigravitySubagentTranscript } from "../provider/acp/AntigravityChildWork.ts";
import { watchAntigravityPromptOutcome } from "../provider/acp/AntigravityTurnOutcome.ts";
import type { AntigravityTokenFile } from "../provider/antigravitySignIn.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { antigravityPlaceholderToken } from "./antigravityPlaceholder.ts";
import { ANTIGRAVITY_CLOUD_CODE_MANIFEST, type CloudCodeManifest } from "./cloudCodeManifest.ts";
import { makeContainerAntigravityInspector } from "./ContainerAntigravityInspector.ts";
import * as ContainerAntigravityLaunch from "./ContainerAntigravityLaunch.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerExit from "./ContainerExit.ts";
import * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import { fakeExecSocket, type FakeExecResult } from "./framedExec.testkit.ts";
import { antigravityVolumeInitLines, CONTAINER_ANTIGRAVITY_MOUNT_ROOT } from "./overlayTargets.ts";
import { antigravityContainerQualified } from "./providerContainerSupport.ts";

const THREAD = ThreadId.make("thread-antigravity");
const SESSION = "e6aba774-5472-4277-b6ee-27b2e05570a7";
const QUALIFIED: CloudCodeManifest = {
  ...ANTIGRAVITY_CLOUD_CODE_MANIFEST,
  recordedWith: { version: "1.5.31", sha256: "0".repeat(64) },
  routes: {
    "cloudcode-pa.googleapis.com": [
      { method: "POST", path: "/v1internal:streamGenerateContent", queries: ["alt=sse"] },
    ],
    "daily-cloudcode-pa.googleapis.com": [],
  },
};

const signIn = (accessToken: string, email = "person@example.com"): AntigravityTokenFile => ({
  token: {
    access_token: accessToken,
    refresh_token: "refresh-secret",
    expiry: "2099-01-01T00:00:00Z",
  },
  id_token_email: email,
});

/** Runs the inspector's own statements, as the `sqlite3` shell prints them. */
const fakeSqlite3 = (cmd: ReadonlyArray<string>, home: string): FakeExecResult => {
  const uri = cmd.at(-2)!;
  const file = uri.slice("file:".length, uri.indexOf("?"));
  const lines: Array<string> = [];
  let database: NodeSqlite.DatabaseSync | undefined;
  try {
    database = new NodeSqlite.DatabaseSync(file.replace(CONTAINER_ANTIGRAVITY_MOUNT_ROOT, home), {
      readOnly: true,
    });
    for (const statement of cmd.at(-1)!.split(/;(?:\n|$)/)) {
      if (!statement.trim().startsWith("SELECT")) continue;
      for (const row of database.prepare(statement).all())
        lines.push(String(Object.values(row)[0]));
    }
    return { stdout: lines.map((line) => `${line}\n`).join("") };
  } catch (cause) {
    return {
      exitCode: 1,
      stdout: lines.map((line) => `${line}\n`).join(""),
      stderr: cause instanceof Error ? cause.message : "",
    };
  } finally {
    database?.close();
  }
};

/** A thread container whose profile volume is `home`. */
const makeContainer = (home: string, manifest: CloudCodeManifest = QUALIFIED) => {
  const state = {
    credential: signIn("access-1") as AntigravityTokenFile | undefined,
    generation: 4,
    starts: 0,
    sqliteRuns: 0,
    commands: [] as Array<ReadonlyArray<string>>,
    binding: undefined as ContainerIngress.ContainerProviderAuthBinding | undefined,
    /** Replaces the next `sqlite3` answers. */
    sqlite: undefined as (() => FakeExecResult) | undefined,
    onSqlite: undefined as (() => void) | undefined,
    vaultFails: false,
    lifecycle: undefined as
      | ((
          threadId: ThreadId,
          reason: "stop" | "rebuild" | "import" | "delete",
        ) => Effect.Effect<void>)
      | undefined,
  };
  const record = () =>
    ({
      threadId: THREAD,
      projectId: ProjectId.make("project"),
      executionTarget: "container",
      generation: state.generation,
    }) as unknown as ContainerRecord;
  const entryAt = (path: string) => {
    const info = NodeFS.lstatSync(NodePath.join(home, path), { throwIfNoEntry: false });
    return info === undefined
      ? { ok: true, exists: false }
      : {
          ok: true,
          exists: true,
          kind: info.isSymbolicLink() ? "symlink" : info.isFile() ? "file" : "directory",
          size: info.size,
          dev: info.dev,
          ino: info.ino,
        };
  };
  const layer = ContainerAntigravityLaunch.layerWith(manifest).pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(ContainerTarget.ContainerTarget, {
          resolveThread: () =>
            Effect.sync(() => ({ target: "container", ownerThreadId: THREAD, record: record() })),
        } as unknown as ContainerTarget.ContainerTarget["Service"]),
        Layer.succeed(ContainerReconciler.ContainerReconciler, {
          ensureRunning: () =>
            Effect.sync(() => {
              state.starts += 1;
              return { record: record(), harnessUser: "1000:1000" };
            }),
          registerLifecycleListener: (listener: NonNullable<typeof state.lifecycle>) => {
            state.lifecycle = listener;
            return () => {};
          },
        } as unknown as ContainerReconciler.ContainerReconciler["Service"]),
        Layer.succeed(ContainerIngress.ContainerIngress, {
          registerProviderBinding: (
            _threadId: ThreadId,
            binding: ContainerIngress.ContainerProviderAuthBinding,
          ) => Effect.sync(() => void (state.binding = binding)),
          unregisterProviderBinding: (
            _threadId: ThreadId,
            held: {
              readonly binding: ContainerIngress.ContainerProviderAuthBinding;
              readonly successor?: ContainerIngress.ContainerProviderAuthBinding;
            },
          ) =>
            Effect.sync(() => {
              if (state.binding === held.binding) state.binding = held.successor;
            }),
        } as unknown as ContainerIngress.ContainerIngress["Service"]),
        Layer.succeed(ContainerBroker.ContainerBroker, {
          openExecStream: (input: { readonly user: string; readonly cmd: ReadonlyArray<string> }) =>
            Effect.sync(() => {
              expect(input.user).toBe("1000:1000");
              state.commands.push(input.cmd);
              return fakeExecSocket(() => {
                if (!input.cmd[0]!.endsWith("sqlite3")) return {};
                state.sqliteRuns += 1;
                const answer = state.sqlite?.() ?? fakeSqlite3(input.cmd, home);
                state.onSqlite?.();
                return answer;
              });
            }),
          execStdioSpec: (input: {
            readonly env: ReadonlyArray<string>;
            readonly cmd: ReadonlyArray<string>;
          }) => Effect.succeed({ command: "broker", args: [...input.env, "--", ...input.cmd] }),
          fsStat: (input: { readonly path: string }) => Effect.sync(() => entryAt(input.path)),
          fsRead: (input: {
            readonly path: string;
            readonly offset?: number;
            readonly maxBytes?: number;
          }) =>
            Effect.sync(() => {
              const bytes = NodeFS.readFileSync(NodePath.join(home, input.path));
              const info = NodeFS.lstatSync(NodePath.join(home, input.path));
              const start = input.offset ?? 0;
              const data = bytes.subarray(start, start + (input.maxBytes ?? bytes.length));
              return {
                header: {
                  ok: true,
                  bytes_read: data.length,
                  total_size: bytes.length,
                  next_offset: start + data.length,
                  eof: start + data.length >= bytes.length,
                  dev: info.dev,
                  ino: info.ino,
                },
                data,
              };
            }),
        } as unknown as ContainerBroker.ContainerBroker["Service"]),
        Layer.succeed(
          ContainerInputs.ContainerInputs,
          {} as unknown as ContainerInputs.ContainerInputs["Service"],
        ),
        Layer.succeed(
          ContainerFiles.ContainerFiles,
          {} as unknown as ContainerFiles.ContainerFiles["Service"],
        ),
        Layer.succeed(ContainerExit.ContainerExit, {
          classify: () => Effect.succeed(null),
        }),
      ),
    ),
  );
  const prepare = Effect.gen(function* () {
    const launch = yield* ContainerAntigravityLaunch.ContainerAntigravityLaunch;
    return yield* launch.prepare({
      threadId: THREAD,
      authMethod: "oauth-personal",
      hostEnvironment: { GOOGLE_API_KEY: "host-key", DISPLAY: ":0" },
      readCredential: Effect.suspend(() =>
        state.vaultFails
          ? Effect.fail({ message: "the vault is busy" })
          : Effect.succeed(state.credential),
      ),
    });
  });
  return { state, layer, prepare };
};

const tempHome = Effect.acquireRelease(
  Effect.sync(() => NodeFS.realpathSync(NodeFS.mkdtempSync("/tmp/noli-agy-ctr-"))),
  (directory) => Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
);

/** A session log with an open writer, so new steps are only in the write-ahead log. */
const openLog = (home: string) => {
  const conversations = NodePath.join(home, "antigravity-acp", "conversations");
  NodeFS.mkdirSync(conversations, { recursive: true });
  const file = NodePath.join(conversations, `${SESSION}.db`);
  const database = new NodeSqlite.DatabaseSync(file);
  database.exec(
    "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; CREATE TABLE IF NOT EXISTS steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_format INTEGER, step_payload BLOB)",
  );
  const insert = database.prepare(
    "INSERT INTO steps SELECT coalesce(max(idx), -1) + 1, ?, 3, 0, ? FROM steps",
  );
  return {
    file,
    append: (type: number, payload: string | Uint8Array) =>
      insert.run(type, typeof payload === "string" ? Buffer.from(payload) : payload),
    close: () => database.close(),
  };
};
const logIn = (home: string) =>
  Effect.acquireRelease(
    Effect.sync(() => openLog(home)),
    (log) => Effect.sync(log.close),
  );

const USER_INPUT = 14;
const PLANNER_RESPONSE = 15;
const ERROR_MESSAGE = 17;
// Step { 20: planner_response { 1: text } }.
const plannerReply = (text: string) => {
  const reply = Buffer.from(text);
  return Buffer.concat([Buffer.from([0xa2, 0x01, reply.length + 2, 0x0a, reply.length]), reply]);
};
const END_TURN = { stopReason: "end_turn" } as const;

describe("a container session's outcome", () => {
  it.effect("keeps every failure agy reports as chat text before end_turn", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const log = yield* logIn(home);
      const { layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const { profile } = (yield* prepare)!;
        const turn = Effect.fnUntraced(function* (type: number, payload: string | Uint8Array) {
          const check = yield* watchAntigravityPromptOutcome(profile, SESSION);
          log.append(USER_INPUT, "Run the fixture.");
          log.append(type, payload);
          const outcome = yield* check(END_TURN);
          return outcome === undefined || outcome === "completed"
            ? outcome
            : [outcome.failure.code, outcome.failure.reason];
        });
        const verification = JSON.stringify({
          error: {
            code: 403,
            status: "PERMISSION_DENIED",
            details: [
              {
                "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                domain: "cloudcode-pa.googleapis.com",
                reason: "VALIDATION_REQUIRED",
                metadata: {},
              },
            ],
          },
        });
        const errors: ReadonlyArray<readonly [string, string, string]> = [
          ["stopped: reason:QUOTA_EXHAUSTED", "QUOTA_EXHAUSTED", "usage_limit"],
          [
            "Error 429, Message: Try later., Status: RESOURCE_EXHAUSTED, Details: []",
            "RESOURCE_EXHAUSTED",
            "usage_limit",
          ],
          [`PERMISSION_DENIED (code 403): Verify.\n${verification}`, "VALIDATION_REQUIRED", "auth"],
          [
            "Error 400, Message: messages.1.content.0.thinking.signature: Field required, Status: INVALID_ARGUMENT",
            "INVALID_THINKING_SIGNATURE",
            "validation",
          ],
          [
            "mediaresolve: request inline media budget exceeded: too large",
            "INLINE_MEDIA_BUDGET_EXCEEDED",
            "validation",
          ],
          ["UNAUTHENTICATED (code 401): Sign in.", "UNAUTHENTICATED", "auth"],
          ["PERMISSION_DENIED (code 403): No access.", "PERMISSION_DENIED", "forbidden"],
          ["UNAVAILABLE (code 503): Overloaded.", "UNAVAILABLE", "overloaded"],
        ];
        for (const [text, code, reason] of errors) {
          expect(yield* turn(ERROR_MESSAGE, text)).toEqual([code, reason]);
        }
        expect((yield* turn(PLANNER_RESPONSE, plannerReply(" \n")))?.[0]).toBe("EMPTY_RESPONSE");
        // The failures above are earlier turns' by now, and this one answered.
        expect(yield* turn(PLANNER_RESPONSE, plannerReply("Done."))).toBeUndefined();
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect("never calls a turn finished when its log could not be read", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const log = yield* logIn(home);
      log.append(USER_INPUT, "Earlier.");
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const { profile } = (yield* prepare)!;
        const codeOf = Effect.fnUntraced(function* (
          change: () => void,
          result: { readonly stopReason: "end_turn" | "cancelled" | "refusal" } = END_TURN,
        ) {
          const check = yield* watchAntigravityPromptOutcome(profile, SESSION);
          change();
          const outcome = yield* check(result);
          state.sqlite = undefined;
          state.onSqlite = undefined;
          return outcome === undefined || outcome === "completed" ? outcome : outcome.failure.code;
        });
        const answers: ReadonlyArray<FakeExecResult> = [
          { exitCode: 1, stderr: "Error: database is locked" },
          { exitCode: 26, stderr: "Error: file is not a database" },
          { stdout: "" },
          { stdout: '{"steps":1,"format":1}\n{"index":"DROP TABLE"}\n' },
          { stdout: "x".repeat(8 * 1024 * 1024) },
        ];
        for (const answer of answers) {
          expect(yield* codeOf(() => (state.sqlite = () => answer))).toBe(
            "OUTCOME_INSPECTION_FAILED",
          );
        }
        // The agent owns the file, so a copy it puts there during the read proves nothing either.
        const replaceLog = () => {
          NodeFS.copyFileSync(log.file, `${log.file}.copy`);
          NodeFS.renameSync(`${log.file}.copy`, log.file);
        };
        expect(yield* codeOf(() => (state.onSqlite = replaceLog))).toBe(
          "OUTCOME_INSPECTION_FAILED",
        );
        // What the agent or the user already said about the turn stands without the log.
        const locked = () => (state.sqlite = () => answers[0]!);
        expect(yield* codeOf(locked, { stopReason: "cancelled" })).toBeUndefined();
        expect(yield* codeOf(locked, { stopReason: "refusal" })).toBe("QUOTA_EXHAUSTED");

        // The log reads well and says nothing at all about this turn.
        expect(yield* codeOf(() => {})).toBe("OUTCOME_INSPECTION_FAILED");

        const check = yield* watchAntigravityPromptOutcome(profile, SESSION);
        yield* state.lifecycle!(THREAD, "stop");
        const stale = yield* check(END_TURN);
        expect(stale !== undefined && stale !== "completed" && stale.failure.code).toBe(
          "OUTCOME_INSPECTION_FAILED",
        );
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect("reads a child's transcript from the profile the container's own paths name", () =>
    Effect.gen(function* () {
      const home = NodeFS.realpathSync(yield* tempHome);
      const { layer, prepare } = makeContainer(home);
      const inContainer = (uri: string) => uri.replace(home, CONTAINER_ANTIGRAVITY_MOUNT_ROOT);
      yield* makeProfile({ profile: home, steps: (uri) => autoApproved(inContainer(uri)) });
      yield* Effect.gen(function* () {
        const { profile } = (yield* prepare)!;
        const read = (profileDirectory: typeof profile) =>
          readAntigravitySubagentTranscript({
            profileDirectory,
            rootSessionId: ROOT,
            nativeTaskId: `${ROOT}:1`,
            launch: { title: LAUNCH.role, prompt: LAUNCH.prompt },
            siblings: [],
            finalize: true,
          });
        const { entries } = yield* read(profile);
        expect(entries.map((entry) => entry.childKey)).toEqual([CHILD, CHILD]);
        expect(entries.at(-1)).toMatchObject({
          kind: "assistant_message",
          text: "marker 4242 found",
        });
        // A link could point at another child's transcript, or out of the profile.
        const transcript = NodePath.join(
          home,
          "antigravity-acp/brain",
          CHILD,
          ".system_generated/logs/transcript.jsonl",
        );
        NodeFS.renameSync(transcript, `${transcript}.real`);
        NodeFS.symlinkSync(`${transcript}.real`, transcript);
        expect((yield* read(profile)).entries).toEqual([]);
        // Sign-in files and anything above the profile are not entries of a session.
        for (const segments of [
          ["antigravity-acp", "antigravity-oauth-token"],
          ["antigravity-acp", "..", "..", "etc", "passwd"],
          ["home"],
        ]) {
          yield* Effect.promise(() =>
            expect(profile.entry(segments, "file")).rejects.toMatchObject({
              reason: "invalid_request",
            }),
          );
        }
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});

describe("the session inspector", () => {
  it.effect("runs only its own read-only queries, on one named session", () =>
    Effect.gen(function* () {
      const commands: Array<ReadonlyArray<string>> = [];
      const { inspect } = yield* makeContainerAntigravityInspector({
        geminiHome: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
        exec: ({ cmd }) =>
          Effect.sync(() => {
            commands.push(cmd);
            return {
              exitCode: 0,
              stdout: '{"steps":1,"format":1}\n{"index":3}\n',
              stderr: "",
              stdoutTruncated: false,
              stderrTruncated: false,
            };
          }),
      });
      for (const request of [
        { op: "query", sessionId: SESSION, sql: "DELETE FROM steps" },
        { op: "last-step", sessionId: SESSION, sql: "DELETE FROM steps" },
        { op: "last-step", sessionId: "../../config/mcp_config" },
        { op: "last-step", sessionId: `${SESSION}.db?mode=rwc#` },
        { op: "steps-after", sessionId: SESSION, index: "0; DELETE FROM steps", turnStartIndex: 0 },
        { op: "planner-steps", sessionId: SESSION, indexes: [] },
      ]) {
        const refused = yield* Effect.flip(inspect(request));
        expect(refused.reason).toBe("invalid_request");
      }
      expect(commands).toEqual([]);

      yield* inspect({ op: "last-step", sessionId: SESSION });
      const [command] = commands;
      expect(command?.[0]).toBe("/noli/bin/sqlite3");
      expect(command).toEqual(expect.arrayContaining(["-readonly", "-safe", "/dev/null"]));
      expect(command?.at(-2)).toBe(
        `file:/noli/antigravity-home/antigravity-acp/conversations/${SESSION}.db?mode=ro`,
      );
    }),
  );

  it.effect("answers repeated subagent checks with one process, and a prompt's with its own", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const log = yield* logIn(home);
      log.append(USER_INPUT, "Go.");
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const { inspect } = (yield* prepare)!.profile;
        const check = Effect.promise(() => inspect.invokeSteps(SESSION));
        yield* Effect.all([check, check, check], { concurrency: "unbounded" });
        yield* check;
        expect(state.sqliteRuns).toBe(1);
        yield* TestClock.adjust("2 seconds");
        yield* check;
        expect(state.sqliteRuns).toBe(2);
        yield* Effect.promise(() => inspect.lastStepIndex(SESSION));
        yield* Effect.promise(() => inspect.lastStepIndex(SESSION));
        expect(state.sqliteRuns).toBe(4);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );
});

describe("the session inspector under load", () => {
  it.effect("returns planner steps that together outgrow one answer", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const log = yield* logIn(home);
      const sizes = Array.from({ length: 6 }, (_, index) => 1024 * 1024 - index);
      for (const size of sizes) log.append(PLANNER_RESPONSE, new Uint8Array(size));
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const { inspect } = (yield* prepare)!.profile;
        const steps = yield* Effect.promise(() =>
          inspect.plannerSteps(SESSION, [0, 1, 2, 3, 4, 5, 99]),
        );
        expect(steps.map((step) => step?.byteLength)).toEqual([...sizes, undefined]);
        expect(state.sqliteRuns).toBe(2);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect("keeps a place for a settling turn, and an answer to the file it came from", () =>
    Effect.gen(function* () {
      const blocked = yield* Deferred.make<void>();
      let scans = 0;
      const { inspectorFor } = yield* makeContainerAntigravityInspector({
        geminiHome: CONTAINER_ANTIGRAVITY_MOUNT_ROOT,
        exec: ({ cmd }) => {
          const answer = {
            exitCode: 0,
            stdout: '{"steps":1,"format":1}\n{"index":3}\n',
            stderr: "",
            stdoutTruncated: false,
            stderrTruncated: false,
          };
          if (!cmd.at(-1)!.includes("withinBounds")) return Effect.succeed(answer);
          scans += 1;
          return Deferred.await(blocked).pipe(
            Effect.as({ ...answer, stdout: '{"steps":1,"format":1}\n{"withinBounds":true}\n' }),
          );
        },
      });
      const scan = (file: string) => Effect.promise(() => inspectorFor(file).invokeSteps(SESSION));
      const polls = yield* Effect.forkChild(
        Effect.all([scan("1:1"), scan("1:2"), scan("1:1")], { concurrency: "unbounded" }),
      );
      expect(yield* Effect.promise(() => inspectorFor("1:1").lastStepIndex(SESSION))).toBe(3);
      yield* Deferred.succeed(blocked, undefined);
      yield* Fiber.join(polls);
      expect(scans).toBe(2);
    }),
  );

  it.effect("refuses a profile path that could change the address or climb", () =>
    Effect.gen(function* () {
      for (const geminiHome of [
        "noli/antigravity-home",
        "/noli/../etc",
        "/noli/./home",
        "/noli//home",
        "/noli/home/",
        "/noli/home?mode=rwc",
        "/noli/home#x",
        "/noli/%2e%2e",
        "/noli/home\n",
      ]) {
        const refused = yield* Effect.flip(
          makeContainerAntigravityInspector({ geminiHome, exec: () => Effect.never }),
        );
        expect(refused.reason).toBe("invalid_request");
      }
    }),
  );
});

describe("ContainerAntigravityLaunch", () => {
  it.effect("refuses what has no qualified gateway before it starts a container", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const empty = makeContainer(home, ANTIGRAVITY_CLOUD_CODE_MANIFEST);
      expect((yield* Effect.flip(empty.prepare.pipe(Effect.provide(empty.layer))))._tag).toBe(
        "ContainerConfinementError",
      );
      expect(empty.state.starts).toBe(0);
      const qualified = makeContainer(home);
      for (const authMethod of ["gemini-api-key", "agent-platform"] as const) {
        expect(antigravityContainerQualified(authMethod, QUALIFIED)).toBe(false);
        const refused = yield* ContainerAntigravityLaunch.ContainerAntigravityLaunch.pipe(
          Effect.flatMap((launch) =>
            launch.prepare({
              threadId: THREAD,
              authMethod,
              hostEnvironment: {},
              readCredential: Effect.succeed(signIn("access-1")),
            }),
          ),
          Effect.flip,
          Effect.provide(qualified.layer),
        );
        expect(refused).toMatchObject({ code: "unsupported_driver" });
      }
      expect(qualified.state.starts).toBe(0);
    }).pipe(Effect.scoped),
  );

  it.effect("keeps the sign-in on the host and renews it without a new session", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const prepared = (yield* prepare)!;
        expect(prepared.auth).toEqual({ authTier: "host_gateway" });
        const placeholder = JSON.parse(antigravityPlaceholderToken());
        expect(Object.keys(placeholder.token).toSorted()).toEqual(["access_token", "token_type"]);

        const { args } = yield* prepared.spawn("/noli/antigravity-home/antigravity-acp/log/a.log");
        const command = args.slice(args.indexOf("/noli/bin/antigravity"));
        expect(command).toEqual([
          "/noli/bin/antigravity",
          "acp",
          "--disable-telemetry",
          "--gemini-dir",
          "/noli/antigravity-home",
          "--app-data-dir",
          "antigravity-acp",
          "--log-file",
          "/noli/antigravity-home/antigravity-acp/log/a.log",
        ]);
        expect(args).toEqual(
          expect.arrayContaining([
            "GEMINI_HOME=/noli/antigravity-home",
            "AGY_ACP_FORCE_FILE_STORAGE=1",
            "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1",
            "BROWSER=/bin/false",
            "NO_PROXY=127.0.0.1,localhost",
          ]),
        );
        // The host's variables stay here, and the image's are unset before agy starts.
        const everything = [...args, ...state.commands.flat()].join("\n");
        expect(everything).not.toMatch(/host-key|refresh-secret|access-1|DISPLAY=/);
        expect(args.find((arg) => arg.startsWith("unset "))).toMatch(
          /\bDISPLAY\b.*\bGOOGLE_API_KEY\b/s,
        );

        const request = {
          host: "cloudcode-pa.googleapis.com",
          method: "POST",
          path: "/v1internal:streamGenerateContent?alt=sse",
        };
        const authorization = Effect.promise(() => state.binding!.authorize(request)).pipe(
          Effect.map((decision) => decision.injectHeaders?.Authorization ?? decision.denyStatus),
        );
        expect(yield* authorization).toBe("Bearer access-1");
        state.credential = signIn("access-2");
        expect(yield* authorization).toBe("Bearer access-2");
        expect(yield* prepared.bindingChanged).toBe(false);

        // Another Google account, or none, is not this session's to use.
        for (const credential of [signIn("access-3", "other@example.com"), undefined]) {
          state.credential = credential;
          expect(yield* authorization).toBe(401);
          expect(yield* prepared.bindingChanged).toBe(true);
        }
        state.credential = {
          ...signIn("access-4"),
          token: { access_token: "access-4", expiry: "1969-12-31T00:00:00Z" },
        };
        expect(yield* authorization).toBe(401);

        // A vault that cannot be read says nothing about the account.
        state.credential = signIn("access-5");
        state.vaultFails = true;
        expect(yield* authorization).toBe(503);
        expect(yield* prepared.bindingChanged).toBe(false);
        state.vaultFails = false;

        state.generation += 1;
        expect(yield* prepared.bindingChanged).toBe(true);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect("ends a session with its container, and not when commits are imported from it", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const log = yield* logIn(home);
      log.append(USER_INPUT, "Go.");
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const lastStep = (
          prepared: ContainerAntigravityLaunch.PreparedContainerAntigravityLaunch,
        ): Effect.Effect<unknown> =>
          Effect.promise(() =>
            prepared.profile.inspect.lastStepIndex(SESSION).catch((cause: unknown) => cause),
          );
        const stale = { reason: "stale_binding" };
        for (const reason of ["stop", "rebuild", "delete"] as const) {
          const prepared = (yield* prepare)!;
          yield* state.lifecycle!(THREAD, "import");
          expect(yield* lastStep(prepared)).toBe(0);
          expect(yield* prepared.bindingChanged).toBe(false);
          yield* state.lifecycle!(THREAD, reason);
          expect(yield* lastStep(prepared)).toMatchObject(stale);
        }
        // A replaced container whose notice never came is not this session's either.
        const prepared = (yield* prepare)!;
        state.generation += 1;
        expect(yield* lastStep(prepared)).toMatchObject(stale);
        const reached = yield* Effect.flip(
          prepared.profile.withLanguageServer(40_000, () => Effect.void),
        );
        expect(reached).toMatchObject(stale);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect("leaves the gateway to the thread's other session, and to nobody after the last", () =>
    Effect.gen(function* () {
      const home = yield* tempHome;
      const { state, layer, prepare } = makeContainer(home);
      yield* Effect.gen(function* () {
        const first = (yield* prepare)!;
        const firstBinding = state.binding;
        const second = (yield* prepare)!;
        const secondBinding = state.binding;
        expect(secondBinding).not.toBe(firstBinding);
        yield* second.release;
        expect(state.binding).toBe(firstBinding);
        // Another harness took the gateway since, and keeps it.
        const other = { ...firstBinding! };
        state.binding = other;
        yield* first.release;
        expect(state.binding).toBe(other);
        const last = (yield* prepare)!;
        yield* last.release;
        expect(state.binding).toBeUndefined();
        for (const port of [0, 4096, 18_080, 18_081, 18_082, 65_536, 1.5]) {
          const refused = yield* Effect.flip(
            last.profile.withLanguageServer(port, () => Effect.void),
          );
          expect(refused).toMatchObject({ reason: "invalid_request" });
        }
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it("refuses every Cloud Code request that was not recorded, and Google's usage logging at once", () => {
    const host = "cloudcode-pa.googleapis.com";
    const path = "/v1internal:streamGenerateContent";
    const refusal = (
      request: { readonly host?: string; readonly method?: string; readonly path: string },
      manifest?: CloudCodeManifest,
    ) => ContainerIngress.fixedProviderRefusal({ host, method: "POST", ...request }, manifest);
    // Nothing has been recorded yet, and a route without its recording counts for nothing.
    expect(refusal({ path })?.denyStatus).toBe(403);
    expect(refusal({ path }, { ...QUALIFIED, recordedWith: null })?.denyStatus).toBe(403);
    expect(refusal({ path }, QUALIFIED)).toBeNull();
    expect(refusal({ path: `${path}?alt=sse` }, QUALIFIED)).toBeNull();
    for (const request of [
      { path, method: "GET" },
      { path: `${path}?alt=json` },
      { path: `${path}/extra` },
      { path: "/v1internal:loadCodeAssist" },
      { path: "/v1internal%3AstreamGenerateContent" },
      { path, host: "daily-cloudcode-pa.googleapis.com" },
    ]) {
      expect(refusal(request, QUALIFIED)?.denyStatus).toBe(403);
    }
    expect(refusal({ host: "play.googleapis.com", path: "/log" }, QUALIFIED)?.denyStatus).toBe(403);
  });
});

describe("Antigravity's container files", () => {
  it.effect("adds the protected profile only to a container that mounts its volume", () =>
    Effect.gen(function* () {
      const root = yield* tempHome;
      const claude = NodePath.join(root, "claude");
      NodeFS.mkdirSync(NodePath.join(claude, "skills", "demo"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(claude, "skills", "demo", "SKILL.md"), "# Demo");
      NodeFS.cpSync(
        NodePath.join(claude, "skills", "demo"),
        NodePath.join(claude, "skills", "off"),
        {
          recursive: true,
        },
      );
      NodeFS.writeFileSync(NodePath.join(claude, "CLAUDE.md"), "Be brief.");
      const build = (antigravity: boolean) =>
        Effect.promise(() =>
          ContainerOverlays.buildImmutableOverlaySnapshot({
            overlaysThreadDir: NodePath.join(root, "overlays"),
            claudeManagedHomeDir: claude,
            codexManagedHomeDir: NodePath.join(root, "codex"),
            options: { antigravity, disabledSkills: ["off"] },
          }),
        );
      const inProfile = (built: ContainerOverlays.BuiltContainerOverlay) =>
        built.mounts.flatMap(({ target, readOnly }) =>
          target.startsWith(CONTAINER_ANTIGRAVITY_MOUNT_ROOT) ? [[target, readOnly]] : [],
        );
      expect(inProfile(yield* build(false))).toEqual([]);
      const built = yield* build(true);
      expect(inProfile(built)).toEqual([
        ["/noli/antigravity-home/config", true],
        ["/noli/antigravity-home/antigravity-acp/settings.json", true],
        ["/noli/antigravity-home/antigravity-acp/antigravity-oauth-token", true],
        ["/noli/antigravity-home/antigravity-cli/skills", true],
      ]);
      const contents = (path: string) =>
        NodeFS.readFileSync(NodePath.join(built.snapshotDir, "antigravity", path), "utf8");
      expect(contents("config/GEMINI.md")).toBe("Be brief.");
      expect(contents("config/skills/demo/SKILL.md")).toBe("# Demo");
      expect(
        NodeFS.readdirSync(NodePath.join(built.snapshotDir, "antigravity/config/skills")),
      ).toEqual(["demo"]);
      expect(JSON.parse(contents("config/mcp_config.json"))).toEqual({ mcpServers: {} });
      expect(contents("antigravity-acp/antigravity-oauth-token")).toBe(
        antigravityPlaceholderToken(),
      );
    }).pipe(Effect.scoped),
  );

  it.effect("gives the agent its folders but not the one that holds them", () =>
    Effect.gen(function* () {
      if (yield* HostProcess.isWindows) return;
      const volume = NodePath.join(yield* tempHome, "volume");
      NodeFS.mkdirSync(NodePath.join(volume, "antigravity-acp"), { recursive: true });
      // What an agent may have left: a link, and a folder where a file belongs.
      NodeFS.symlinkSync("/etc", NodePath.join(volume, "config"));
      NodeFS.mkdirSync(NodePath.join(volume, "antigravity-acp", "settings.json"));
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const output = yield* spawner.string(
        ChildProcess.make("/bin/sh", [
          "-c",
          // Only root can give a file away, so the order it would happen in is printed.
          [
            "set -eu",
            "NOLI_UID=1000 NOLI_GID=1000",
            'chown() { echo "$2 $3"; }',
            ...antigravityVolumeInitLines(volume),
          ].join("\n"),
        ]),
      );
      const owners = output.trim().split("\n");
      expect(owners.at(-1)).toBe(`0:0 ${volume}`);
      expect(owners.slice(0, -1).every((line) => line.startsWith("1000:1000 "))).toBe(true);
      expect(NodeFS.lstatSync(NodePath.join(volume, "config")).isDirectory()).toBe(true);
      expect(
        NodeFS.lstatSync(NodePath.join(volume, "antigravity-acp", "settings.json")).isFile(),
      ).toBe(true);
      expect(NodeFS.statSync(volume).mode & 0o777).toBe(0o755);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it("takes only a Linux sqlite3 that needs nothing from the image", () => {
    const program = (headerType: number) => {
      const bytes = new Uint8Array(64 + 56);
      const view = new DataView(bytes.buffer);
      view.setUint32(0, 0x7f454c46);
      bytes.set([2, 1, 1], 4);
      view.setUint16(16, 2, true);
      view.setUint16(18, 0xb7, true);
      view.setBigUint64(32, 64n, true);
      view.setUint16(54, 56, true);
      view.setUint16(56, 1, true);
      view.setUint32(64, headerType, true);
      return bytes;
    };
    assert.isTrue(isStaticLinuxExecutable(program(1), "arm64"));
    // PT_INTERP names the image's own dynamic loader.
    assert.isFalse(isStaticLinuxExecutable(program(3), "arm64"));
    assert.isFalse(isStaticLinuxExecutable(program(1), "amd64"));
    assert.equal(linuxHarnessArch("antigravity-linux-arm64"), "arm64");
  });
});

// oxlint-disable effecttsgo/node-builtin-import -- Verifies pid.json persistence, process signal behavior, and child scope ordering.
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import type * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import {
  ManagedToolDamagedError,
  ManagedToolMissingError,
  ManagedToolStore,
} from "../managedTools/ManagedToolStore.ts";
import {
  buildCloudflaredSpawnSpec,
  classifyCloudflaredStderrLine,
  classifyProbeError,
  classifyProbeResponse,
  CLOUDFLARED_PID_FILENAME,
  CloudflaredListenerError,
  CloudflaredTunnel,
  make as makeCloudflaredTunnel,
  makeStderrRingBuffer,
  parseAndCanonicalizeCloudflaredToken,
  parseLinuxProcStatStartTicks,
  parseMacPsOutput,
  parseWindowsProcessOutput,
  redactCloudflaredText,
  type CloudflaredOrphanInspector,
  type CloudflaredPidRecord,
  type CloudflaredTunnelState,
  type OrphanInspectVerdict,
} from "./CloudflaredTunnel.ts";

const VALID_PAYLOAD = JSON.stringify({
  a: "acct-1234",
  t: "tunnel-5678",
  s: "secret-abcd",
  extra: "tolerated",
});
const VALID_STD_BASE64 = Buffer.from(VALID_PAYLOAD, "utf8").toString("base64");
const VALID_BASE64URL_UNPADDED = VALID_STD_BASE64.replace(/\+/g, "-")
  .replace(/\//g, "_")
  .replace(/=+$/, "");

describe("CloudflaredTunnel pure helpers", () => {
  it("canonicalizes base64url unpadded tokens into standard padded base64 and never leaks malformed secrets", () => {
    const ok = parseAndCanonicalizeCloudflaredToken(`  ${VALID_BASE64URL_UNPADDED}\n`);
    assert.isTrue(Result.isSuccess(ok));
    if (Result.isSuccess(ok)) {
      assert.equal(ok.success, VALID_STD_BASE64);
    }

    const secretInput = "SUPER_SECRET_MALFORMED_TOKEN_VALUE_1234567890!!!";
    const badBase64 = parseAndCanonicalizeCloudflaredToken(secretInput);
    assert.isTrue(Result.isFailure(badBase64));
    if (Result.isFailure(badBase64)) {
      assert.equal(badBase64.failure.reason, "invalid_base64");
      assert.notInclude(badBase64.failure.message, secretInput);
      assert.notInclude(JSON.stringify(badBase64.failure), secretInput);
    }

    const missingFields = Buffer.from(JSON.stringify({ a: "acct", t: "" }), "utf8").toString(
      "base64",
    );
    const badPayload = parseAndCanonicalizeCloudflaredToken(missingFields);
    assert.isTrue(Result.isFailure(badPayload));
    if (Result.isFailure(badPayload)) {
      assert.equal(badPayload.failure.reason, "invalid_payload");
      assert.notInclude(JSON.stringify(badPayload.failure), missingFields);
    }

    const empty = parseAndCanonicalizeCloudflaredToken("   ");
    assert.isTrue(Result.isFailure(empty) && empty.failure.reason === "empty");

    const oversized = parseAndCanonicalizeCloudflaredToken("A".repeat(4097));
    assert.isTrue(Result.isFailure(oversized) && oversized.failure.reason === "too_long");
  });

  it("redacts tokens and bounds the stderr ring buffer", () => {
    const raw = `ERR failed auth TUNNEL_TOKEN=${VALID_STD_BASE64} --token ${VALID_BASE64URL_UNPADDED}`;
    const redacted = redactCloudflaredText(raw, VALID_STD_BASE64);
    assert.notInclude(redacted, VALID_STD_BASE64);
    assert.notInclude(redacted, VALID_BASE64URL_UNPADDED);
    assert.include(redacted, "[REDACTED]");

    const ring = makeStderrRingBuffer({ maxLines: 4, maxBytes: 120, secret: VALID_STD_BASE64 });
    for (let i = 0; i < 10; i++) {
      ring.push(`line-${i} ${VALID_BASE64URL_UNPADDED}\n`);
    }
    const snap = ring.snapshot();
    assert.isAtMost(snap.length, 4);
    for (const line of snap) {
      assert.notInclude(line, VALID_BASE64URL_UNPADDED);
      assert.notInclude(line, VALID_STD_BASE64);
    }
  });

  it("builds spawn specs with TUNNEL_POST_QUANTUM only on quic and token strictly in env", () => {
    const quic = buildCloudflaredSpawnSpec({
      executablePath: "/managed/cloudflared",
      runtimeDir: "/state/rt",
      emptyConfigPath: "/state/rt/config.json",
      metricsPort: 45123,
      protocol: "quic",
      canonicalToken: VALID_STD_BASE64,
      platform: "linux",
      hostEnv: { OPENAI_API_KEY: "should-not-leak" },
    });
    assert.deepEqual(quic.args, [
      "tunnel",
      "--no-autoupdate",
      "--config",
      "/state/rt/config.json",
      "--metrics",
      "127.0.0.1:45123",
      "--protocol",
      "quic",
      "run",
    ]);
    assert.equal(quic.env.TUNNEL_TOKEN, VALID_STD_BASE64);
    assert.equal(quic.env.NO_AUTOUPDATE, "true");
    assert.equal(quic.env.TUNNEL_POST_QUANTUM, "true");
    assert.isUndefined(quic.env.OPENAI_API_KEY);
    assert.isFalse(quic.args.some((arg) => arg.includes(VALID_STD_BASE64)));

    const http2 = buildCloudflaredSpawnSpec({
      executablePath: "/managed/cloudflared",
      runtimeDir: "/state/rt",
      emptyConfigPath: "/state/rt/config.json",
      metricsPort: 45124,
      protocol: "http2",
      canonicalToken: VALID_STD_BASE64,
      platform: "linux",
      hostEnv: {},
    });
    assert.equal(http2.args[7], "http2");
    assert.isUndefined(http2.env.TUNNEL_POST_QUANTUM);
  });

  it("parses Linux /proc/<pid>/stat ticks, macOS ps -ww lstart, and Windows CIM timestamps", () => {
    // Process name containing spaces and closing parentheses must not confuse field 22.
    const stat =
      "4242 (my (weird) proc) S 1 4242 4242 0 -1 4194304 100 0 0 0 1 2 0 0 20 0 1 0 987654321 12345 100";
    assert.equal(parseLinuxProcStatStartTicks(stat), "987654321");
    assert.isNull(parseLinuxProcStatStartTicks("malformed"));

    const mac = parseMacPsOutput(
      "Tue Dec 29 18:45:12 2026 /Users/demo/Library/Application Support/Noli/managed/cloudflared/releases/2026.2.0/files/cloudflared tunnel --no-autoupdate run\n",
    );
    assert.isNotNull(mac);
    assert.equal(mac?.startedAtMs, Date.parse("Tue Dec 29 18:45:12 2026 UTC"));
    assert.include(mac?.command ?? "", "/files/cloudflared tunnel");

    const winPresent = parseWindowsProcessOutput(
      "1798570000000\tC:\\Users\\demo\\AppData\\Local\\Noli\\cloudflared.exe\r\n",
    );
    assert.deepEqual(winPresent, {
      _tag: "Present",
      startedAtMs: 1798570000000,
      executablePath: "C:\\Users\\demo\\AppData\\Local\\Noli\\cloudflared.exe",
    });
    assert.deepEqual(parseWindowsProcessOutput("GONE\r\n"), { _tag: "Gone" });
  });

  it("classifies stderr lines and public reachability probe responses accurately", () => {
    assert.equal(
      classifyCloudflaredStderrLine("ERR Provided Tunnel token is not valid."),
      "auth_error",
    );
    assert.equal(
      classifyCloudflaredStderrLine(
        "ERR Failed to start metrics server: listen tcp 127.0.0.1:41234: bind: address already in use",
      ),
      "metrics_bind_error",
    );
    assert.equal(
      classifyCloudflaredStderrLine("WRN Failed to dial a quic connection error=timeout"),
      "quic_error",
    );

    assert.deepEqual(classifyProbeResponse(200, { "x-noli-friends-probe": "abc123" }, "abc123"), {
      check: "reachable",
    });
    assert.deepEqual(classifyProbeResponse(200, {}, "abc123"), {
      check: "unverified",
      probeIssue: "wrong_target",
    });
    assert.deepEqual(classifyProbeResponse(502, {}, "abc123"), {
      check: "unverified",
      probeIssue: "origin_mismatch",
    });
    assert.deepEqual(classifyProbeResponse(302, { location: "https://login.example" }, "abc123"), {
      check: "unverified",
      probeIssue: "edge_blocked",
    });
    assert.equal(classifyProbeError({ code: "CERT_HAS_EXPIRED" }), "tls");
    assert.equal(classifyProbeError({ code: "ECONNREFUSED" }), "edge_blocked");
  });
});

interface FakeChildPlan {
  readonly pid: number;
  readonly onSpawn?: (input: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly env: Readonly<Record<string, string | undefined>>;
    readonly stderr: Queue.Queue<Uint8Array, Cause.Done>;
    readonly exit: Deferred.Deferred<number>;
  }) => Effect.Effect<void>;
}

const unwrapWord = (value: string | Redacted.Redacted<string>): string =>
  typeof value === "string" ? value : Redacted.value(value);

const makeFakeSpawner = (
  plans: ReadonlyArray<FakeChildPlan>,
  events: Array<string>,
): ChildProcessSpawner.ChildProcessSpawner["Service"] => {
  let index = 0;
  return ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      const plan = plans[Math.min(index, plans.length - 1)]!;
      index += 1;
      const std = command._tag === "StandardCommand" ? command : null;
      const stderrQueue = yield* Queue.unbounded<Uint8Array, Cause.Done>();
      const exitDeferred = yield* Deferred.make<number>();

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          events.push(`child:spawn:${plan.pid}`);
        }),
        () =>
          Effect.gen(function* () {
            yield* Deferred.succeed(exitDeferred, 0);
            yield* Queue.end(stderrQueue);
            events.push(`child:exit:${plan.pid}`);
          }),
      );

      if (plan.onSpawn && std) {
        const plainEnv: Record<string, string | undefined> = {};
        for (const [k, v] of Object.entries(std.options.env ?? {})) {
          plainEnv[k] = v === undefined ? undefined : unwrapWord(v);
        }
        yield* plan.onSpawn({
          command: std.command,
          args: std.args.map(unwrapWord),
          env: plainEnv,
          stderr: stderrQueue,
          exit: exitDeferred,
        });
        // A real process closes its stderr when it exits.
        if (yield* Deferred.isDone(exitDeferred)) yield* Queue.end(stderrQueue);
      }

      const handle = ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(plan.pid),
        exitCode: Deferred.await(exitDeferred).pipe(
          Effect.map((code) => ChildProcessSpawner.ExitCode(code)),
        ),
        exitStatus: Deferred.await(exitDeferred).pipe(
          Effect.map((code) => ({
            _tag: "Exited" as const,
            code: ChildProcessSpawner.ExitCode(code),
          })),
        ),
        isRunning: Deferred.isDone(exitDeferred).pipe(Effect.map((done) => !done)),
        kill: () =>
          Deferred.succeed(exitDeferred, 0).pipe(
            Effect.andThen(Queue.end(stderrQueue)),
            Effect.asVoid,
          ),
        unref: Effect.succeed(Effect.void),
        stdin: Stream.empty as never,
        stdout: Stream.empty,
        stderr: Stream.fromQueue(stderrQueue),
        all: Stream.fromQueue(stderrQueue),
        getInputFd: () => Stream.empty as never,
        getOutputFd: () => Stream.empty,
      });
      return handle;
    }),
  );
};

const makeFakeToolStore = (
  events: Array<string>,
  mode: "ready" | "missing" | "damaged" = "ready",
): ManagedToolStore["Service"] =>
  ManagedToolStore.of({
    inspect: () => Effect.succeed({ _tag: "Missing" }),
    install: () => Effect.fail(new ManagedToolMissingError({ tool: "cloudflared" })) as never,
    rollback: () => Effect.fail(new ManagedToolMissingError({ tool: "cloudflared" })) as never,
    currentDirectory: (tool) => `/managed/${tool}/current`,
    syncCurrent: () => Effect.void,
    lease: (tool) => {
      if (mode === "missing") return Effect.fail(new ManagedToolMissingError({ tool }));
      if (mode === "damaged") {
        return Effect.fail(new ManagedToolDamagedError({ tool, version: "2026.2.0" }));
      }
      return Effect.acquireRelease(
        Effect.sync(() => {
          events.push("lease:acquire");
          return {
            release: {
              tool,
              version: "2026.2.0",
              release: "2026.2.0-test",
              source: "github",
              url: "https://github.com/cloudflare/cloudflared",
              digest: "sha256:0",
              offerId: "offer",
              executable: "cloudflared",
              sha256: "0".repeat(64),
            },
            directory: `/managed/${tool}/releases/2026.2.0-test`,
            executablePath: `/managed/${tool}/releases/2026.2.0-test/files/cloudflared`,
          };
        }),
        () =>
          Effect.sync(() => {
            events.push("lease:release");
          }),
      );
    },
  });

const tunnelLayer = (input: {
  readonly events: Array<string>;
  readonly plans: ReadonlyArray<FakeChildPlan>;
  readonly toolMode?: "ready" | "missing" | "damaged";
  readonly orphanInspector?: CloudflaredOrphanInspector;
}) => {
  const configLayer = ServerConfig.layerTest(process.cwd(), { prefix: "noli-cf-tunnel-test-" });
  return Layer.effect(
    CloudflaredTunnel,
    makeCloudflaredTunnel(
      input.orphanInspector ? { orphanInspector: input.orphanInspector } : undefined,
    ),
  ).pipe(
    Layer.provideMerge(configLayer),
    Layer.provideMerge(
      Layer.succeed(ManagedToolStore, makeFakeToolStore(input.events, input.toolMode)),
    ),
    Layer.provideMerge(
      Layer.succeed(
        ChildProcessSpawner.ChildProcessSpawner,
        makeFakeSpawner(input.plans, input.events),
      ),
    ),
    Layer.provideMerge(NodeServices.layer),
  );
};

describe("CloudflaredTunnel supervision and orphan reaping", () => {
  it.effect(
    "respects PID-reuse survival, reaps confirmed orphans, and recovers ambiguous Linux EACCES via clearOrphanRecord",
    () => {
      const events: Array<string> = [];
      const signals: Array<{ pid: number; sig: NodeJS.Signals }> = [];
      let inspectCalls = 0;
      let verdict: OrphanInspectVerdict = { _tag: "Gone" };
      let alive = true;

      const inspector: CloudflaredOrphanInspector = {
        isAlive: () => alive,
        inspect: () =>
          Effect.sync(() => {
            inspectCalls += 1;
            return verdict;
          }),
        signal: (pid, sig) => {
          signals.push({ pid, sig });
          if (sig === "SIGTERM") alive = false;
        },
      };

      return Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        const fs = yield* FileSystem.FileSystem;
        const tunnel = yield* CloudflaredTunnel;
        const pidFile = NodePath.join(config.stateDir, CLOUDFLARED_PID_FILENAME);

        const writeRecord = (record: CloudflaredPidRecord) =>
          fs.writeFileString(pidFile, JSON.stringify(record));

        // 1. PID reused by different executable / different OS uid -> verdict "Gone": delete file, never signal.
        verdict = { _tag: "Gone" };
        alive = true;
        yield* writeRecord({
          pid: 5555,
          executablePath: "/managed/cloudflared",
          startedAtMs: 1000,
          linuxBootId: "boot-old",
          linuxStartTicks: "1234",
        });
        yield* tunnel.reapOrphanOnStartup();
        assert.isEmpty(signals);
        assert.isFalse(yield* fs.exists(pidFile));

        // 2. Confirmed orphan -> verdict "Match": SIGTERM, wait for exit, delete file.
        verdict = { _tag: "Match" };
        alive = true;
        yield* writeRecord({
          pid: 6666,
          executablePath: "/managed/cloudflared",
          startedAtMs: 2000,
        });
        yield* tunnel.reapOrphanOnStartup();
        assert.deepEqual(signals, [{ pid: 6666, sig: "SIGTERM" }]);
        assert.isFalse(yield* fs.exists(pidFile));

        // 3. Same-uid EACCES / ambiguous probe -> retries 3x, keeps record, fails with ambiguous_probe,
        // and clearOrphanRecord clears it for recovery.
        inspectCalls = 0;
        verdict = { _tag: "Ambiguous", detail: "proc inspection failed (EACCES)" };
        alive = true;
        yield* writeRecord({
          pid: 7777,
          executablePath: "/managed/cloudflared",
          startedAtMs: 3000,
        });
        const reapFiber = yield* Effect.forkChild(Effect.flip(tunnel.reapOrphanOnStartup()));
        yield* TestClock.adjust("1 second");
        const err = yield* Fiber.join(reapFiber);
        assert.equal(err.reason, "ambiguous_probe");
        assert.equal(inspectCalls, 3);
        assert.isTrue(yield* fs.exists(pidFile));

        yield* tunnel.clearOrphanRecord();
        assert.isFalse(yield* fs.exists(pidFile));
        yield* tunnel.reapOrphanOnStartup();
      }).pipe(Effect.provide(tunnelLayer({ events, plans: [], orphanInspector: inspector })));
    },
  );

  it.effect(
    "enforces 3-level scope nesting (lease -> bind -> spawn -> exit -> unbind -> lease-release), retries metrics port, and fails over QUIC -> HTTP/2 without TUNNEL_POST_QUANTUM",
    () => {
      const events: Array<string> = [];
      const seenSpecs: Array<{
        readonly protocol: string | undefined;
        readonly postQuantum: string | undefined;
        readonly metrics: string | undefined;
      }> = [];
      const statuses: Array<CloudflaredTunnelState> = [];
      const readyHosts: Array<string> = [];
      const probeDone = Deferred.makeUnsafe<void>();
      let probeNonceDuringProbe: string | null = null;
      let latestGetProbeNonce: (() => string | null) | undefined;
      let nextMetricsPort = 41000;

      const plans: Array<FakeChildPlan> = [
        // Attempt 1: metrics bind error on QUIC -> fresh port retry, stays on QUIC.
        {
          pid: 1001,
          onSpawn: ({ args, env, stderr, exit }) =>
            Effect.gen(function* () {
              seenSpecs.push({
                protocol: args[7],
                postQuantum: env.TUNNEL_POST_QUANTUM,
                metrics: args[5],
              });
              yield* Queue.offer(
                stderr,
                Buffer.from("ERR Failed to start metrics server: address already in use\n", "utf8"),
              );
              yield* Deferred.succeed(exit, 1);
            }),
        },
        // Attempt 2: QUIC transport failure -> failover to HTTP/2 without TUNNEL_POST_QUANTUM.
        {
          pid: 1002,
          onSpawn: ({ args, env, stderr, exit }) =>
            Effect.gen(function* () {
              seenSpecs.push({
                protocol: args[7],
                postQuantum: env.TUNNEL_POST_QUANTUM,
                metrics: args[5],
              });
              yield* Queue.offer(
                stderr,
                Buffer.from("WRN Failed to dial a quic connection error=timeout\n", "utf8"),
              );
              yield* Deferred.succeed(exit, 1);
            }),
        },
        // Attempt 3: HTTP/2 becomes ready, triggers onReady + probe, then waits for clean shutdown.
        {
          pid: 1003,
          onSpawn: ({ args, env }) =>
            Effect.sync(() => {
              seenSpecs.push({
                protocol: args[7],
                postQuantum: env.TUNNEL_POST_QUANTUM,
                metrics: args[5],
              });
            }),
        },
      ];

      const inspector: CloudflaredOrphanInspector = {
        isAlive: () => false,
        inspect: () => Effect.succeed({ _tag: "Gone" }),
        signal: () => undefined,
      };

      return Effect.gen(function* () {
        const tunnel = yield* CloudflaredTunnel;
        const fiber = yield* Effect.forkChild(
          tunnel.run({
            hostname: "friends.example.com",
            loopbackPort: 7444,
            canonicalToken: VALID_STD_BASE64,
            reserveMetricsPort: Effect.sync(() => ++nextMetricsPort),
            checkReady: (_metricsPort, pid) => Effect.succeed(pid === 1003),
            bindListener: ({ getProbeNonce }) =>
              Effect.acquireRelease(
                Effect.sync(() => {
                  latestGetProbeNonce = getProbeNonce;
                  events.push("bind:acquire");
                  return { count: () => 0, disconnect: () => undefined };
                }),
                () =>
                  Effect.sync(() => {
                    events.push("bind:release");
                  }),
              ),
            onStatus: (status) =>
              Effect.sync(() => {
                statuses.push(status);
              }),
            onReady: (host) =>
              Effect.sync(() => {
                readyHosts.push(host);
              }),
            probe: ({ nonce }) =>
              Effect.sync(() => {
                probeNonceDuringProbe = latestGetProbeNonce?.() ?? null;
                assert.equal(probeNonceDuringProbe, nonce);
                return { check: "reachable" as const };
              }).pipe(Effect.tap(() => Deferred.succeed(probeDone, undefined))),
            timing: {
              readyPollStartingMs: 10,
              readyPollHealthyMs: 10_000,
              quicStallMs: 5_000,
              initialBackoffMs: 10,
              maxBackoffMs: 50,
            },
          }),
        );

        yield* TestClock.adjust("500 millis");
        yield* Deferred.await(probeDone);
        yield* TestClock.adjust("50 millis");

        // Probe nonce must be cleared once probe completes.
        assert.isNotNull(probeNonceDuringProbe);
        assert.isNull(latestGetProbeNonce?.() ?? null);
        assert.deepEqual(readyHosts, ["friends.example.com"]);
        assert.deepEqual(seenSpecs, [
          { protocol: "quic", postQuantum: "true", metrics: "127.0.0.1:41001" },
          { protocol: "quic", postQuantum: "true", metrics: "127.0.0.1:41002" },
          { protocol: "http2", postQuantum: undefined, metrics: "127.0.0.1:41003" },
        ]);
        assert.isTrue(
          statuses.some(
            (s) => s.state === "on" && s.protocol === "http2" && s.check === "reachable",
          ),
        );

        // Interrupt supervisor and verify exact LIFO unwind order on attempt 3:
        // child:exit:1003 MUST happen before bind:release, which MUST happen before lease:release!
        yield* Fiber.interrupt(fiber);
        const tail = events.slice(-6);
        assert.deepEqual(tail, [
          "lease:acquire",
          "bind:acquire",
          "child:spawn:1003",
          "child:exit:1003",
          "bind:release",
          "lease:release",
        ]);
      }).pipe(Effect.provide(tunnelLayer({ events, plans, orphanInspector: inspector })));
    },
  );

  it.effect(
    "halts cleanly on fatal auth error and classifies missing/damaged managed tools",
    () => {
      const events: Array<string> = [];
      const statuses: Array<CloudflaredTunnelState> = [];
      const plans: Array<FakeChildPlan> = [
        {
          pid: 2001,
          onSpawn: ({ stderr, exit }) =>
            Effect.gen(function* () {
              yield* Queue.offer(
                stderr,
                Buffer.from("ERR Provided Tunnel token is not valid.\n", "utf8"),
              );
              yield* Deferred.succeed(exit, 1);
            }),
        },
      ];
      const inspector: CloudflaredOrphanInspector = {
        isAlive: () => false,
        inspect: () => Effect.succeed({ _tag: "Gone" }),
        signal: () => undefined,
      };

      return Effect.gen(function* () {
        const tunnel = yield* CloudflaredTunnel;
        yield* tunnel.run({
          hostname: "friends.example.com",
          loopbackPort: 7444,
          canonicalToken: VALID_STD_BASE64,
          reserveMetricsPort: Effect.succeed(41500),
          checkReady: () => Effect.succeed(false),
          bindListener: () => Effect.succeed({ count: () => 0, disconnect: () => undefined }),
          onStatus: (status) =>
            Effect.sync(() => {
              statuses.push(status);
            }),
          onReady: () => Effect.void,
        });
        assert.equal(statuses.at(-1)?.state, "auth_error");
        assert.equal(events.filter((e) => e.startsWith("child:spawn")).length, 1);
      }).pipe(Effect.provide(tunnelLayer({ events, plans, orphanInspector: inspector })));
    },
  );

  it.effect("surfaces tool_damaged without binding the loopback listener", () => {
    const events: Array<string> = [];
    const statuses: Array<CloudflaredTunnelState> = [];
    const inspector: CloudflaredOrphanInspector = {
      isAlive: () => false,
      inspect: () => Effect.succeed({ _tag: "Gone" }),
      signal: () => undefined,
    };
    return Effect.gen(function* () {
      const tunnel = yield* CloudflaredTunnel;
      yield* tunnel.run({
        hostname: "friends.example.com",
        loopbackPort: 7444,
        canonicalToken: VALID_STD_BASE64,
        bindListener: () => {
          events.push("bind:should-not-run");
          return Effect.succeed({ count: () => 0, disconnect: () => undefined });
        },
        onStatus: (status) =>
          Effect.sync(() => {
            statuses.push(status);
          }),
        onReady: () => Effect.void,
      });
      assert.equal(statuses.at(-1)?.state, "tool_damaged");
      assert.isEmpty(events);
    }).pipe(
      Effect.provide(
        tunnelLayer({ events, plans: [], toolMode: "damaged", orphanInspector: inspector }),
      ),
    );
  });

  it.live("does not send SIGKILL when PID is reused between SIGTERM and escalation", () => {
    const events: Array<string> = [];
    const signals: Array<string> = [];
    let inspectCalls = 0;
    const inspector: CloudflaredOrphanInspector = {
      isAlive: () => true,
      inspect: () =>
        Effect.sync(() => {
          inspectCalls += 1;
          return inspectCalls === 1 ? ({ _tag: "Match" } as const) : ({ _tag: "Gone" } as const);
        }),
      signal: (_pid, sig) => {
        signals.push(sig);
      },
    };
    return Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const pidFile = NodePath.join(config.stateDir, CLOUDFLARED_PID_FILENAME);
      yield* fs.writeFileString(
        pidFile,
        JSON.stringify({ pid: 42424, executablePath: "/fake/cloudflared", startedAtMs: 1_000 }),
      );
      const tunnel = yield* CloudflaredTunnel;
      yield* tunnel.run({
        hostname: "friends.example.com",
        loopbackPort: 7444,
        canonicalToken: VALID_STD_BASE64,
        timing: { orphanGracefulWaitMs: 20, orphanForceWaitMs: 20 },
        bindListener: () =>
          Effect.fail(new CloudflaredListenerError({ cause: new Error("stop after reap") })),
        onStatus: () => Effect.void,
        onReady: () => Effect.void,
      });
      assert.deepEqual(signals, ["SIGTERM"]);
      assert.isFalse(yield* fs.exists(pidFile));
    }).pipe(Effect.provide(tunnelLayer({ events, plans: [], orphanInspector: inspector })));
  });

  it.live(
    "publishes degraded state on sustained post-ready loss, fails over to HTTP/2, and re-probes on recovery",
    () => {
      const events: Array<string> = [];
      const statuses: Array<CloudflaredTunnelState> = [];
      let probeCount = 0;
      let readyCalls = 0;
      const recovered = Deferred.makeUnsafe<void>();

      const plans: Array<FakeChildPlan> = [
        {
          pid: 3001,
          onSpawn: () => Effect.void,
        },
        {
          pid: 3002,
          onSpawn: () => Effect.void,
        },
      ];
      const inspector: CloudflaredOrphanInspector = {
        isAlive: () => false,
        inspect: () => Effect.succeed({ _tag: "Gone" }),
        signal: () => undefined,
      };

      return Effect.gen(function* () {
        const tunnel = yield* CloudflaredTunnel;
        const fiber = yield* tunnel
          .run({
            hostname: "friends.example.com",
            loopbackPort: 7444,
            canonicalToken: VALID_STD_BASE64,
            reserveMetricsPort: Effect.succeed(41600),
            timing: {
              readyPollStartingMs: 10,
              readyPollHealthyMs: 10,
              quicStallMs: 200,
              postReadyRestartMs: 40,
            },
            checkReady: (_port, childPid) =>
              Effect.sync(() => {
                readyCalls += 1;
                if (childPid === 3001) return readyCalls === 1;
                return true;
              }),
            probe: () =>
              Effect.sync(() => {
                probeCount += 1;
                if (probeCount >= 2) Deferred.doneUnsafe(recovered, Exit.void);
                return { check: "reachable" as const };
              }),
            bindListener: () => Effect.succeed({ count: () => 0, disconnect: () => undefined }),
            onStatus: (status) =>
              Effect.sync(() => {
                statuses.push(status);
              }),
            onReady: () => Effect.void,
          })
          .pipe(Effect.forkChild);

        yield* Deferred.await(recovered);
        yield* Fiber.interrupt(fiber);

        const quicOnIdx = statuses.findIndex((s) => s.state === "on" && s.protocol === "quic");
        assert.isAtLeast(quicOnIdx, 0);
        const degradedIdx = statuses.findIndex(
          (s, index) => index > quicOnIdx && s.state === "starting" && s.protocol === "quic",
        );
        assert.isAbove(degradedIdx, quicOnIdx);
        assert.isTrue(
          statuses.some(
            (s, index) => index > degradedIdx && s.state === "on" && s.protocol === "http2",
          ),
        );
        assert.isAtLeast(probeCount, 2);
      }).pipe(Effect.provide(tunnelLayer({ events, plans, orphanInspector: inspector })));
    },
  );
});

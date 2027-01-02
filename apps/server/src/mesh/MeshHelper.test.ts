import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import type { ManagedPolicyLimits } from "@noli/contracts/managedPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as MeshHelper from "./MeshHelper.ts";
import {
  parseHelperVersion,
  reportsContainerSsh,
  reportsForwardedMark,
  reportsSshStdio,
} from "./MeshHelper.ts";
import * as MeshPaths from "./MeshPaths.ts";

describe("parseHelperVersion", () => {
  it.each([
    ["noli-mesh 0.2.5\n", "0.2.5"],
    ["noli-mesh 0.2.0-rc.8+build.42", "0.2.0-rc.8+build.42"],
    ["noli-mesh 0.1.0", "0.1.0"],
    ["", null],
    ["noli-mesh", null],
    ["noli-mesh v0.2.5", null],
    ["tailscale 1.80.0", null],
  ])("%j → %j", (output, expected) => {
    expect(parseHelperVersion(output)).toBe(expected);
  });
});

describe("reportsForwardedMark", () => {
  it.each([
    ["noli-mesh 0.2.0-rc.8\n", true],
    // Pre-releases compare by number, and a release outranks its candidates.
    ["noli-mesh 0.2.0-rc.10", true],
    ["noli-mesh 0.2.0", true],
    ["noli-mesh 0.3.1", true],
    ["noli-mesh 0.2.0-rc.7", false],
    // A source build is never stamped.
    ["noli-mesh 0.1.0", false],
    ["", false],
    ["noli-mesh", false],
    ["noli-mesh dev", false],
    ["tailscale 1.80.0", false],
    ["noli-mesh 0.2.0-rc.9 extra", false],
    // Malformed versions fail closed rather than read as a release.
    ["noli-mesh 0.2", false],
    ["noli-mesh 0.2.0-", false],
    ["noli-mesh v0.2.0", false],
    ["noli-mesh 0.2.0-rc.08", false],
    // Build metadata is valid SemVer and does not change precedence.
    ["noli-mesh 0.2.0-rc.9+build.42", true],
  ])("%j → %s", (output, expected) => {
    expect(reportsForwardedMark(output)).toBe(expected);
  });
});

describe("reportsSshStdio", () => {
  it.each([
    ["noli-mesh 0.2.3\n", true],
    ["noli-mesh 0.2.4", true],
    ["noli-mesh 0.3.0-rc.1", true],
    ["noli-mesh 0.2.3+build.1", true],
    ["noli-mesh 0.2.3-rc.1", false],
    ["noli-mesh 0.2.2", false],
    ["noli-mesh 0.1.0", false],
    ["", false],
    ["noli-mesh 0.2", false],
  ])("%j → %s", (output, expected) => {
    expect(reportsSshStdio(output)).toBe(expected);
  });
});

describe("reportsContainerSsh", () => {
  it.each([
    ["noli-mesh 0.2.7\n", true],
    ["noli-mesh 0.2.7-nightly.20270101.7", true],
    ["noli-mesh 0.3.0", true],
    ["noli-mesh 0.2.6", false],
    // A source build is never stamped.
    ["noli-mesh 0.1.0", false],
    ["", false],
  ])("%j → %s", (output, expected) => {
    expect(reportsContainerSsh(output)).toBe(expected);
  });
});

/** Runs `use` over a helper that writes `stderr` and exits as soon as it is started. */
const withHelperThatWrites = <A>(
  stderr: string,
  use: (helper: {
    /** The arguments of each start. */
    readonly starts: Queue.Queue<ReadonlyArray<string>>;
    /** One entry per run the supervisor has finished with. */
    readonly ended: Queue.Queue<void>;
    readonly reason: Effect.Effect<string | null>;
    readonly version: Effect.Effect<string | null>;
    readonly local: MeshHelper.MeshLocalHelper["Service"];
  }) => Effect.Effect<A>,
  options?: {
    readonly versionStdout?: string;
    readonly holdExit?: Deferred.Deferred<void>;
    readonly limits?: ManagedPolicyLimits;
    /** Answers the first `--version` with no exit code of success, as on a busy machine. */
    readonly firstProbeFails?: boolean;
    /** Answers the first N `--version` probes with failure before succeeding. */
    readonly failProbesCount?: number;
  },
) =>
  Effect.gen(function* () {
    const starts = yield* Queue.unbounded<ReadonlyArray<string>>();
    const ended = yield* Queue.unbounded<void>();
    let probes = 0;
    const spawner = ChildProcessSpawner.make((command) =>
      Effect.gen(function* () {
        const args = (command as { readonly args: ReadonlyArray<string> }).args;
        const serves = args[0] === "serve";
        const probesVersion = args[0] === "--version";
        if (probesVersion) probes += 1;
        const failCount = options?.failProbesCount ?? (options?.firstProbeFails === true ? 1 : 0);
        const answersVersion =
          probesVersion && options?.versionStdout !== undefined && probes > failCount;
        const killed = yield* Deferred.make<void>();
        if (serves) {
          yield* Queue.offer(starts, args);
          yield* Effect.addFinalizer(() => Queue.offer(ended, undefined));
        }
        const exitCode =
          serves && options?.holdExit !== undefined
            ? Effect.raceFirst(Deferred.await(options.holdExit), Deferred.await(killed)).pipe(
                Effect.as(ChildProcessSpawner.ExitCode(1)),
              )
            : Effect.succeed(ChildProcessSpawner.ExitCode(answersVersion ? 0 : 1));
        return ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(1),
          exitCode,
          exitStatus: Effect.map(exitCode, (code) => ({ _tag: "Exited", code })),
          isRunning: Effect.succeed(false),
          kill: () => Deferred.succeed(killed, undefined).pipe(Effect.asVoid),
          unref: Effect.succeed(Effect.void),
          stdin: Sink.drain,
          stdout: answersVersion
            ? Stream.encodeText(Stream.make(options.versionStdout!))
            : Stream.empty,
          stderr: Stream.encodeText(Stream.make(serves ? stderr : "")),
          all: Stream.empty,
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
        });
      }),
    );
    return yield* Effect.gen(function* () {
      const stopped = yield* MeshHelper.MeshHelperStopped;
      const version = yield* MeshHelper.MeshHelperVersion;
      const local = yield* MeshHelper.MeshLocalHelper;
      return yield* use({
        starts,
        ended,
        reason: Ref.get(stopped),
        version: SubscriptionRef.get(version),
        local,
      });
    }).pipe(
      Effect.provide(
        MeshHelper.layer.pipe(
          Layer.provideMerge(MeshHelper.layerStopped),
          Layer.provideMerge(MeshHelper.layerVersion),
          Layer.provideMerge(MeshHelper.layerLocal),
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(HostProcess.Environment, { NOLI_MESH_BINARY: process.execPath }),
              Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
              Layer.succeed(MeshPaths.MeshPaths, {
                stateDir: "/state/mesh",
                controlPath: "/state/mesh.sock",
                ingressPath: "/state/mesh-ingress.sock",
              }),
              Layer.succeed(ServerEnvironment.ServerEnvironment, {
                getEnvironmentId: Effect.die("unused"),
                getDescriptor: Effect.succeed({ label: "box" } as never),
              }),
              ManagedPolicy.layerTest(
                options?.limits === undefined
                  ? undefined
                  : { schemaVersion: 1, organization: "Example Corp", limits: options.limits },
              ),
              ServerConfig.layerTest(process.cwd(), { prefix: "noli-mesh-helper-" }),
            ).pipe(Layer.provideMerge(NodeServices.layer)),
          ),
        ),
      ),
    );
  });

describe("a helper that stops", () => {
  it.effect("is not started again when it refuses administrator rights, and says so", () =>
    withHelperThatWrites(
      // Mesh Core's own words (`internal/desktop/local_windows.go`).
      "noli-mesh: refusing to run elevated (as administrator). An elevated helper would make its files and pipes administrator objects; start Noli from a normal, non-elevated session\r\n",
      ({ starts, ended, reason }) =>
        Effect.gen(function* () {
          yield* Queue.take(ended);
          expect(yield* reason).toContain("administrator rights");
          yield* TestClock.adjust("1 minute");
          expect(yield* Queue.size(starts)).toBe(1);
        }),
    ),
  );

  it.effect.each([
    [
      "noli-mesh: directory must be a real directory owned by and private to this user\n",
      "The Noli Mesh helper stopped: directory must be a real directory owned by and private to this user",
    ],
    // A crash prints a trace, which is for the log.
    ["panic: oops\n\ngoroutine 1 [running]:\n", null],
  ])("is started again after %j", ([stderr, expected]) =>
    withHelperThatWrites(stderr!, ({ starts, ended, reason }) =>
      Effect.gen(function* () {
        yield* Queue.take(starts);
        yield* Queue.take(ended);
        expect(yield* reason).toBe(expected);
        // The clock moves on until the restart delay, whenever it began, has passed.
        yield* Effect.raceFirst(
          Queue.take(starts),
          Effect.forever(TestClock.adjust("5 seconds").pipe(Effect.andThen(Effect.yieldNow))),
        );
      }),
    ),
  );

  it.effect("publishes the probed helper SemVer before spawn and clears it on exit", () =>
    Effect.gen(function* () {
      const holdExit = yield* Deferred.make<void>();
      yield* withHelperThatWrites(
        "",
        ({ starts, ended, version }) =>
          Effect.gen(function* () {
            // `supervise` sets `MeshHelperVersion` before calling `spawner.spawn`.
            yield* Queue.take(starts);
            expect(yield* version).toBe("0.2.5");
            yield* Deferred.succeed(holdExit, undefined);
            yield* Queue.take(ended);
            expect(yield* version).toBeNull();
          }),
        { versionStdout: "noli-mesh 0.2.5\n", holdExit },
      );
    }),
  );
});

describe("a helper where policy allows no remote clients", () => {
  const limits = { clients: ["desktop"] } as const;
  const M4_HELPER = "noli-mesh 0.2.7\n";
  const withBroker = Effect.provideService(
    MeshHelper.MeshHelperContainerBroker,
    "/state/broker-mesh.sock",
  );
  /** Why editors can't open a container, once the supervisor says so. */
  const unavailableIn = (local: MeshHelper.MeshLocalHelper["Service"]) =>
    SubscriptionRef.changes(local.state).pipe(
      Stream.filter((state) => state.unavailable !== null),
      Stream.runHead,
      Effect.map(Option.flatMap((state) => Option.fromNullOr(state.unavailable))),
      Effect.map(Option.getOrElse(() => "")),
    );

  it.effect("starts only once a container editor needs one, with no way in from a network", () =>
    Effect.gen(function* () {
      const holdExit = yield* Deferred.make<void>();
      yield* withHelperThatWrites(
        "",
        ({ starts, ended, local }) =>
          Effect.gen(function* () {
            yield* TestClock.adjust("1 minute");
            expect(yield* Queue.size(starts)).toBe(0);

            yield* local.request;
            expect(yield* Queue.take(starts)).toEqual([
              "serve",
              "--state-dir",
              "/state/mesh",
              "--control",
              "/state/mesh.sock",
              "--local-only",
              "--container-broker",
              "/state/broker-mesh.sock",
              "--name",
              "box",
              "--owner-stdin",
            ]);
            const running = yield* SubscriptionRef.changes(local.state).pipe(
              Stream.filter((state) => state.mode !== null),
              Stream.runHead,
            );
            expect(running).toEqual(
              Option.some({ mode: "local_only", epoch: 1, unavailable: null }),
            );
            // Every connection went with it; whoever counts on them reads it here.
            yield* Deferred.succeed(holdExit, undefined);
            yield* Queue.take(ended);
            expect((yield* SubscriptionRef.get(local.state)).mode).toBeNull();
          }),
        { versionStdout: M4_HELPER, holdExit, limits },
      );
    }).pipe(withBroker),
  );

  it.effect.each([
    [
      "policy forbids container editors",
      { ...limits, containerEditors: false },
      M4_HELPER,
      "Example Corp's policy does not allow opening containers in an editor.",
    ],
    // Its only mode is the one with a network.
    ["the helper is older", limits, "noli-mesh 0.2.6\n", "too old"],
  ] as const)("starts none when %s, and says so", ([, limited, versionStdout, reason]) =>
    withHelperThatWrites(
      "",
      ({ starts, local }) =>
        Effect.gen(function* () {
          yield* local.request;
          expect(yield* unavailableIn(local)).toContain(reason);
          yield* TestClock.adjust("1 minute");
          expect(yield* Queue.size(starts)).toBe(0);
        }),
      { versionStdout, limits: limited },
    ).pipe(withBroker),
  );

  it.effect("asks a helper again that did not say its version, and starts it then", () =>
    withHelperThatWrites(
      "",
      ({ starts, local }) =>
        Effect.gen(function* () {
          yield* local.request;
          expect(yield* unavailableIn(local)).toContain("trying again");
          // The clock moves on until the restart delay, whenever it began, has passed.
          const args = yield* Effect.raceFirst(
            Queue.take(starts),
            Effect.forever(TestClock.adjust("5 seconds").pipe(Effect.andThen(Effect.yieldNow))),
          );
          expect(args).toContain("--local-only");
        }),
      { versionStdout: M4_HELPER, limits, firstProbeFails: true },
    ).pipe(withBroker),
  );

  it.effect("says so, and starts none, while there is no broker to reach containers through", () =>
    withHelperThatWrites(
      "",
      ({ starts, local }) =>
        Effect.gen(function* () {
          yield* local.request;
          expect(yield* unavailableIn(local)).toContain("container service is not running");
          yield* TestClock.adjust("1 minute");
          expect(yield* Queue.size(starts)).toBe(0);
        }),
      { versionStdout: M4_HELPER, limits },
    ),
  );

  it.effect("forbids editors without cutting a networked helper off from the broker", () =>
    Effect.gen(function* () {
      const holdExit = yield* Deferred.make<void>();
      yield* withHelperThatWrites(
        "",
        ({ starts, local }) =>
          Effect.gen(function* () {
            const args = yield* Queue.take(starts);
            expect(args).toContain("--ingress");
            expect(args).toContain("--container-broker");
            expect(yield* unavailableIn(local)).toContain("policy does not allow");
          }),
        { versionStdout: M4_HELPER, holdExit, limits: { containerEditors: false } },
      );
    }).pipe(withBroker),
  );

  it.effect(
    "restarts a remote helper once with --container-broker instead of clearing unavailable while running without it",
    () =>
      Effect.gen(function* () {
        const holdExit = yield* Deferred.make<void>();
        yield* withHelperThatWrites(
          "",
          ({ starts, ended, local, version }) =>
            Effect.gen(function* () {
              // Both initial --version probes fail, so the first remote child runs without --container-broker.
              const firstArgs = yield* Queue.take(starts);
              expect(firstArgs).toContain("--ingress");
              expect(firstArgs).not.toContain("--container-broker");
              expect(yield* unavailableIn(local)).toContain("trying again");

              // After the deferred re-probe succeeds, the child is restarted (keeping unavailable non-null
              // until the restarted child is spawned WITH --container-broker).
              yield* Effect.raceFirst(
                Queue.take(ended),
                Effect.forever(TestClock.adjust("5 seconds").pipe(Effect.andThen(Effect.yieldNow))),
              );
              expect((yield* SubscriptionRef.get(local.state)).unavailable).not.toBeNull();

              const secondArgs = yield* Effect.raceFirst(
                Queue.take(starts),
                Effect.forever(TestClock.adjust("5 seconds").pipe(Effect.andThen(Effect.yieldNow))),
              );
              expect(secondArgs).toContain("--container-broker");
              expect(secondArgs).toContain("/state/broker-mesh.sock");
              expect(yield* version).toBe("0.2.7");
              const recovered = yield* SubscriptionRef.changes(local.state).pipe(
                Stream.filter((state) => state.mode === "remote" && state.epoch === 2),
                Stream.runHead,
              );
              expect(recovered).toEqual(
                Option.some({ mode: "remote", epoch: 2, unavailable: null }),
              );
            }),
          { versionStdout: M4_HELPER, holdExit, failProbesCount: 2 },
        );
      }).pipe(withBroker),
  );
});

describe("helperServeArgs", () => {
  it("tells a helper with a network where to hand in streams", () => {
    const args = MeshHelper.helperServeArgs({
      mode: "remote",
      paths: { stateDir: "/s", controlPath: "/c.sock", ingressPath: "/i.sock" },
      name: "box",
      containerBroker: undefined,
    });
    expect(args).toContain("--ingress");
    expect(args).not.toContain("--local-only");
    expect(args).not.toContain("--container-broker");
  });
});

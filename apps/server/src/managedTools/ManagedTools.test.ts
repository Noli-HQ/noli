import type { ManagedToolOperation, ManagedToolsState } from "@noli/contracts/managedTools";
import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";
import { isQualifiedDriver } from "@noli/contracts/qualifiedDrivers";
import type { ServerProvider } from "@noli/contracts/server";
import { describe, expect, it } from "@effect/vitest";
import { DEFAULT_FEED_BASES, PRODUCTION_PUBLIC_KEY } from "@noli/shared/updateManifest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { digestFromHex } from "./managedToolFetch.ts";
import * as ManagedTools from "./ManagedTools.ts";
import * as ManagedToolStore from "./ManagedToolStore.ts";
import { ManagedToolsStateRef } from "./managedExecutable.ts";
import { makeOffer } from "./offer.ts";
import { DEFAULT_ENDPOINTS, type ManagedToolRelease } from "./sources/common.ts";
import { BUNDLED_TOOL_COMPATIBILITY } from "./toolCompatibility.ts";

const INSTANCE = ProviderInstanceId.make("codex-work");

const codexProvider: ServerProvider = {
  instanceId: INSTANCE,
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "0.177.0",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-12-01T00:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
};

const release = (version: string): ManagedToolRelease => {
  const offer = makeOffer("codex", version, [`https://example.invalid/${version}`]);
  return {
    offer,
    plan: {
      tool: "codex",
      version,
      offerId: offer.id,
      source: "github",
      feed: {
        bases: DEFAULT_FEED_BASES,
        channel: "stable",
        publicKey: PRODUCTION_PUBLIC_KEY,
        userAgent: "Noli/test",
        qualificationPort: null,
      },
      url: `https://example.invalid/${version}`,
      redirects: "github",
      digest: digestFromHex("sha256", "0".repeat(64))!,
      maxBytes: 1024,
      payload: { _tag: "Archive", format: "tar.gz", top: null },
      executable: "bin/codex",
      versionOutput: `codex-cli ${version}`,
    },
  };
};

const provenance = (version: string): ManagedToolStore.ManagedToolProvenance => ({
  tool: "codex",
  version,
  release: `${version}-00000000-0000-4000-8000-000000000000`,
  source: "github",
  url: `https://example.invalid/${version}`,
  digest: "sha256-AAAA",
  offerId: "0".repeat(32),
  executable: "bin/codex",
  sha256: "0".repeat(64),
});

interface Harness {
  /** What the publisher names now; null for nothing offerable. */
  published: ManagedToolRelease | null;
  cloudflaredPublished: ManagedToolRelease | null;
  checks: number;
  /** Checks that reached the OpenCode publisher. */
  opencodeChecks: number;
  cloudflaredChecks: number;
  installs: number;
  active: ManagedToolStore.ManagedToolProvenance | null;
  cloudflaredActive: ManagedToolStore.ManagedToolProvenance | null;
  previous: ManagedToolStore.ManagedToolProvenance | null;
  /** The first provider probe anything asked for. */
  firstProbe: Deferred.Deferred<string>;
}

/** A store that records the swap instead of touching disk, keeping its phase order. */
const fakeStore = (harness: Harness) =>
  Layer.succeed(
    ManagedToolStore.ManagedToolStore,
    ManagedToolStore.ManagedToolStore.of({
      inspect: (tool) =>
        Effect.sync(() => {
          const active = tool === "cloudflared" ? harness.cloudflaredActive : harness.active;
          return active === null
            ? { _tag: "Missing" as const }
            : {
                _tag: "Ready" as const,
                active,
                previous: tool === "cloudflared" ? null : harness.previous,
              };
        }),
      install: (plan, options = {}) =>
        Effect.gen(function* () {
          harness.installs += 1;
          const phase = options.onPhase ?? (() => Effect.void);
          yield* phase("downloading");
          yield* phase("installing");
          yield* phase("verifying");
          const installed: ManagedToolStore.ManagedToolProvenance = {
            ...provenance(plan.version),
            tool: plan.tool,
            executable: plan.executable,
          };
          const swap = phase("activating").pipe(
            Effect.andThen(
              Effect.sync(() => {
                if (plan.tool === "cloudflared") {
                  harness.cloudflaredActive = installed;
                } else {
                  harness.previous = harness.active;
                  harness.active = installed;
                }
              }),
            ),
          );
          yield* options.aroundSwap === undefined ? swap : options.aroundSwap(swap);
          return installed;
        }),
      rollback: (_tool, options = {}) =>
        Effect.gen(function* () {
          const target = harness.previous!;
          const swap = Effect.sync(() => {
            harness.previous = harness.active;
            harness.active = target;
          });
          yield* options.aroundSwap === undefined ? swap : options.aroundSwap(swap);
          return target;
        }),
      lease: () => Effect.die("unused"),
      currentDirectory: (tool) => `/managed/${tool}/current`,
      syncCurrent: () => Effect.void,
    }),
  );

const makeHarness = (initial: Partial<Harness> = {}): Harness => ({
  published: null,
  cloudflaredPublished: null,
  checks: 0,
  opencodeChecks: 0,
  cloudflaredChecks: 0,
  installs: 0,
  active: null,
  cloudflaredActive: null,
  previous: null,
  firstProbe: Deferred.makeUnsafe<string>(),
  ...initial,
});

const probingRegistry = (harness: Harness) =>
  Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.gen(function* () {
      const registry = yield* ProviderRegistry.ProviderRegistry;
      return {
        ...registry,
        refresh: (driver?: ProviderDriverKind) =>
          Deferred.succeed(harness.firstProbe, `default instance of ${driver}`).pipe(
            Effect.andThen(registry.refresh(driver)),
          ),
        refreshInstance: (instanceId: ProviderInstanceId) =>
          Deferred.succeed(harness.firstProbe, `instance ${instanceId}`).pipe(
            Effect.andThen(registry.refreshInstance(instanceId)),
          ),
      };
    }),
  ).pipe(Layer.provide(ProviderRegistryMock.layer([codexProvider])));

const layerFor = (
  harness: Harness,
  settings: { readonly managedToolChecks: boolean },
  qualified: (driver: string) => boolean = isQualifiedDriver,
) =>
  Layer.effect(
    ManagedTools.ManagedTools,
    ManagedTools.make({
      sources: [
        {
          tool: "codex",
          label: "Codex",
          supports: () => true,
          check: () =>
            Effect.sync(() => {
              harness.checks += 1;
              return harness.published;
            }),
        },
        {
          tool: "opencode",
          label: "OpenCode",
          supports: () => true,
          check: () =>
            Effect.sync(() => {
              harness.opencodeChecks += 1;
              return null;
            }),
        },
        {
          tool: "cloudflared",
          label: "Cloudflare Tunnel (cloudflared)",
          onDemand: true,
          supports: () => true,
          check: () =>
            Effect.sync(() => {
              harness.cloudflaredChecks += 1;
              return harness.cloudflaredPublished;
            }),
        },
      ],
      endpoints: DEFAULT_ENDPOINTS,
      compatibility: BUNDLED_TOOL_COMPATIBILITY,
      qualified,
    }),
  ).pipe(
    Layer.provide(fakeStore(harness)),
    Layer.provide(
      Layer.effect(
        ManagedToolsStateRef,
        SubscriptionRef.make<ManagedToolsState>({ automaticChecks: true, tools: [] }),
      ),
    ),
    Layer.provide(ProviderInstallationGate.layer),
    Layer.provide(probingRegistry(harness)),
    Layer.provide(ServerSettingsService.layerTest(settings)),
  );

const codexOf = (state: ManagedToolsState) => state.tools.find((tool) => tool.tool === "codex")!;

/** Waits, through the state stream, for the first state `matches` accepts. */
const awaitState = (
  tools: ManagedTools.ManagedTools["Service"],
  matches: (state: ManagedToolsState) => boolean,
) =>
  tools.state.pipe(
    Stream.filter(matches),
    Stream.runHead,
    Effect.map((state) => (state._tag === "Some" ? state.value : null)),
  );

const finished = (state: ManagedToolsState) => {
  const operation = codexOf(state).operation;
  return operation !== null && operation.state !== "running";
};

const offered = (state: ManagedToolsState) =>
  codexOf(state).offer !== null && !codexOf(state).checking;

describe("ManagedTools", () => {
  it.effect("leaves out a tool whose driver is not qualified, and refuses to install it", () => {
    const harness = makeHarness({ published: release("0.177.3") });
    const qualified = (driver: string) => isQualifiedDriver(driver) && driver !== "opencode";
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* TestClock.adjust("1 minute");
      const state = yield* awaitState(tools, offered);
      expect(state!.tools.map((tool) => tool.tool)).toEqual(["codex", "cloudflared"]);
      expect(harness.opencodeChecks).toBe(0);
      expect(
        yield* Effect.flip(tools.install({ tool: "opencode", offerId: "a".repeat(32) })),
      ).toMatchObject({ _tag: "ManagedToolsError", tool: "opencode", code: "unsupported" });
      expect(yield* Effect.flip(tools.rollback("opencode"))).toMatchObject({
        code: "unsupported",
      });
      expect(harness.installs).toBe(0);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: true }, qualified)));
  });

  it.effect("lists and checks the tool once its driver is qualified", () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      const state = yield* tools.snapshot;
      expect(state.tools.map((tool) => [tool.tool, tool.label])).toEqual([
        ["codex", "Codex"],
        ["opencode", "OpenCode"],
        ["cloudflared", "Cloudflare Tunnel (cloudflared)"],
      ]);
      yield* tools.check("opencode");
      yield* awaitState(tools, (current) =>
        current.tools.some((tool) => tool.tool === "opencode" && tool.checkedAt !== null),
      );
      expect(harness.opencodeChecks).toBe(1);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("with automatic checks off, nothing reaches the publishers", () => {
    const harness = makeHarness({ published: release("0.177.3") });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* TestClock.adjust("2 hours");
      expect(harness.checks).toBe(0);
      expect((yield* tools.snapshot).automaticChecks).toBe(false);
      // A check on request still runs.
      yield* tools.check("codex");
      yield* awaitState(tools, offered);
      expect(harness.checks).toBe(1);
      expect(harness.installs).toBe(0);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("checks run on the schedule, offer only a newer release and never install", () => {
    const harness = makeHarness({
      published: release("0.177.3"),
      active: provenance("0.177.0"),
    });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* TestClock.adjust("1 minute");
      const state = yield* awaitState(tools, offered);
      expect(codexOf(state!).offer?.version).toBe("0.177.3");
      expect(codexOf(state!).active?.version).toBe("0.177.0");
      yield* TestClock.adjust("18 minutes");
      expect(harness.checks).toBe(2);
      expect(harness.installs).toBe(0);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: true })));
  });

  it.effect("refuses a stale offer id", () => {
    const harness = makeHarness({ published: release("0.177.3") });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* tools.check("codex");
      yield* awaitState(tools, offered);
      const error = yield* Effect.flip(tools.install({ tool: "codex", offerId: "f".repeat(32) }));
      expect(error).toMatchObject({ _tag: "ManagedToolsError", code: "offer_stale" });
      expect(error.message).toBe(
        "The codex update offer is no longer current. Check for updates and try again.",
      );
      expect(harness.installs).toBe(0);
      expect(codexOf(yield* tools.snapshot).operation).toBe(null);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("a recheck that finds another release publishes it and installs nothing", () => {
    const harness = makeHarness({ published: release("0.177.2") });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* tools.check("codex");
      const first = codexOf((yield* awaitState(tools, offered))!).offer!;
      harness.published = release("0.177.3");
      const operation = yield* tools.install({
        tool: "codex",
        offerId: first.id,
        operationId: "click-1",
      });
      expect(operation).toMatchObject({ id: "click-1", state: "running", offerId: first.id });
      // A repeated click is answered with the same operation.
      expect(
        (yield* tools.install({ tool: "codex", offerId: first.id, operationId: "click-1" })).id,
      ).toBe("click-1");
      const state = codexOf((yield* awaitState(tools, finished))!);
      expect(state.operation?.state).toBe("stale");
      expect(state.operation?.message).toContain("A different Codex release appeared");
      expect(state.offer).toStrictEqual({
        id: harness.published.offer.id,
        version: "0.177.3",
      });
      expect(harness.installs).toBe(0);
      expect(harness.active).toBe(null);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("an install reports its phases in order and rollback swaps back", () => {
    const harness = makeHarness({
      published: release("0.177.3"),
      active: provenance("0.177.0"),
    });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* tools.check("codex");
      const offer = codexOf((yield* awaitState(tools, offered))!).offer!;
      const phases = yield* tools.state.pipe(
        Stream.map((state) => codexOf(state).operation),
        Stream.takeUntil((operation) => operation !== null && operation.state !== "running"),
        Stream.runCollect,
        Effect.forkChild({ startImmediately: true }),
      );
      yield* tools.install({ tool: "codex", offerId: offer.id });
      const operations = (yield* Fiber.join(phases)).filter(
        (operation): operation is ManagedToolOperation => operation !== null,
      );
      const seen = operations
        .map((operation) => operation.phase)
        .filter((phase, index, all) => phase !== null && phase !== all[index - 1]);
      expect(seen).toStrictEqual([
        "preparing",
        "downloading",
        "installing",
        "verifying",
        "waiting",
        "activating",
      ]);
      expect(operations.at(-1)).toMatchObject({ state: "succeeded", version: "0.177.3" });
      const installed = codexOf(yield* tools.snapshot);
      expect(installed.active?.version).toBe("0.177.3");
      expect(installed.previous?.version).toBe("0.177.0");
      expect(installed.offer).toBe(null);

      yield* tools.rollback("codex");
      const rolledBack = codexOf(
        (yield* awaitState(
          tools,
          (state) => codexOf(state).operation?.kind === "rollback" && finished(state),
        ))!,
      );
      expect(rolledBack.operation?.state).toBe("succeeded");
      expect(rolledBack.active?.version).toBe("0.177.0");
      expect(rolledBack.previous?.version).toBe("0.177.3");
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("a finished install re-probes every instance that runs the tool", () => {
    const harness = makeHarness({
      published: release("0.177.3"),
      active: provenance("0.177.0"),
    });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      yield* tools.check("codex");
      const offer = codexOf((yield* awaitState(tools, offered))!).offer!;
      yield* tools.install({ tool: "codex", offerId: offer.id });
      // Account and named instances are never the driver's default instance.
      expect(yield* Deferred.await(harness.firstProbe)).toBe(`instance ${INSTANCE}`);
    }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
  });

  it.effect("a tool in use is not swapped until the session using it ends", () => {
    const harness = makeHarness({
      published: release("0.177.3"),
      active: provenance("0.177.0"),
    });
    return Effect.gen(function* () {
      const tools = yield* ManagedTools.ManagedTools;
      const gate = yield* ProviderInstallationGate.ProviderInstallationGate;
      const sessionEnds = yield* Deferred.make<void>();
      const sessionStarted = yield* Deferred.make<void>();
      const session = yield* gate
        .execute(
          INSTANCE,
          Deferred.succeed(sessionStarted, undefined).pipe(
            Effect.andThen(Deferred.await(sessionEnds)),
          ),
        )
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(sessionStarted);

      yield* tools.check("codex");
      const offer = codexOf((yield* awaitState(tools, offered))!).offer!;
      yield* tools.install({ tool: "codex", offerId: offer.id });
      yield* awaitState(tools, (state) => codexOf(state).operation?.phase === "waiting");
      expect(harness.active?.version).toBe("0.177.0");

      yield* Deferred.succeed(sessionEnds, undefined);
      yield* Fiber.join(session);
      const state = codexOf((yield* awaitState(tools, finished))!);
      expect(state.operation?.state).toBe("succeeded");
      expect(harness.active?.version).toBe("0.177.3");
    }).pipe(
      Effect.provide(
        layerFor(harness, { managedToolChecks: false }).pipe(
          Layer.provideMerge(ProviderInstallationGate.layer),
        ),
      ),
    );
  });

  it.effect(
    "skips uninstalled onDemand tools in checkAll, runs targeted checks, and invokes registered swap barriers",
    () => {
      const barrierEvents: Array<string> = [];
      const cfOffer = makeOffer("cloudflared", "2026.2.0", ["https://example.invalid/cf"]);
      const cfRelease: ManagedToolRelease = {
        offer: cfOffer,
        plan: {
          tool: "cloudflared",
          version: "2026.2.0",
          offerId: cfOffer.id,
          source: "github",
          feed: {
            bases: DEFAULT_FEED_BASES,
            channel: "stable",
            publicKey: PRODUCTION_PUBLIC_KEY,
            userAgent: "Noli/test",
            qualificationPort: null,
          },
          url: "https://example.invalid/cf",
          redirects: "github",
          digest: digestFromHex("sha256", "0".repeat(64))!,
          maxBytes: 1024,
          payload: { _tag: "Executable" },
          executable: "cloudflared",
          versionOutput: /^cloudflared version 2026\.2\.0/u,
        },
      };
      const harness = makeHarness({ cloudflaredPublished: cfRelease });
      return Effect.gen(function* () {
        const tools = yield* ManagedTools.ManagedTools;
        const unregister = yield* tools.registerSwapBarrier("cloudflared", (swap) =>
          Effect.sync(() => {
            barrierEvents.push("drain");
          }).pipe(
            Effect.andThen(swap),
            Effect.ensuring(
              Effect.sync(() => {
                barrierEvents.push("resume");
              }),
            ),
          ),
        );
        // Periodic/bulk `check()` skips uninstalled `onDemand` tools.
        yield* tools.check();
        yield* TestClock.adjust("50 millis");
        expect(harness.cloudflaredChecks).toBe(0);

        // Targeted `check("cloudflared")` runs and publishes the offer.
        yield* tools.check("cloudflared");
        const offeredState = yield* tools.state.pipe(
          Stream.filter((s) => s.tools.some((t) => t.tool === "cloudflared" && t.offer !== null)),
          Stream.runHead,
        );
        const offerId =
          offeredState._tag === "Some"
            ? offeredState.value.tools.find((t) => t.tool === "cloudflared")?.offer?.id
            : undefined;
        expect(offerId).toBe(cfOffer.id);
        expect(harness.cloudflaredChecks).toBe(1);

        yield* tools.install({ tool: "cloudflared", offerId: offerId! });
        yield* tools.state.pipe(
          Stream.filter((s) =>
            s.tools.some((t) => t.tool === "cloudflared" && t.operation?.state === "succeeded"),
          ),
          Stream.runHead,
        );
        expect(barrierEvents).toEqual(["drain", "resume"]);
        expect(harness.cloudflaredActive?.version).toBe("2026.2.0");

        // Once installed, bulk `check()` now checks for updates too.
        yield* tools.check();
        yield* tools.state.pipe(
          Stream.filter(() => harness.cloudflaredChecks >= 2),
          Stream.runHead,
        );
        unregister();
      }).pipe(Effect.provide(layerFor(harness, { managedToolChecks: false })));
    },
  );
});

/**
 * Fetches the Linux Claude Code and Codex that container threads run, from the same publishers and
 * under the same checks as this machine's own. They are internal: Settings never lists them, and
 * nothing downloads until a container needs one.
 */
import * as HostProcess from "@noli/shared/HostProcess";
import { compareSemverVersions } from "@noli/shared/semver";
import { configuredFeed } from "@noli/shared/updateFeed";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import packageJson from "../../package.json" with { type: "json" };
import {
  type LinuxHarness,
  type LinuxHarnessArch,
  linuxHarnessKey,
  type LinuxHarnessKey,
} from "./linuxHarness.ts";
import type { ManagedToolFetchError } from "./managedToolFetch.ts";
import * as ManagedToolStore from "./ManagedToolStore.ts";
import { claudeCodeSource } from "./sources/claudeCode.ts";
import { codexSource } from "./sources/codex.ts";
import {
  DEFAULT_ENDPOINTS,
  type ManagedToolEndpoints,
  type ManagedToolSource,
  ManagedToolSourceError,
} from "./sources/common.ts";
import { BUNDLED_TOOL_COMPATIBILITY, type ManagedToolCompatibility } from "./toolCompatibility.ts";

const SOURCES: Record<LinuxHarness, ManagedToolSource> = {
  "claude-code": claudeCodeSource,
  codex: codexSource,
};

/** The publisher has no Linux release Noli may offer, and none is installed. */
export class LinuxHarnessUnavailableError extends Schema.TaggedError<LinuxHarnessUnavailableError>()(
  "LinuxHarnessUnavailableError",
  { tool: Schema.String },
) {
  override get message(): string {
    return `No usable ${this.tool} release is available for containers.`;
  }
}

export type LinuxHarnessError =
  | LinuxHarnessUnavailableError
  | ManagedToolSourceError
  | ManagedToolFetchError
  | ManagedToolStore.ManagedToolInstallError;

export class LinuxHarnesses extends Context.Service<
  LinuxHarnesses,
  {
    /**
     * The installed release, kept on disk until the scope closes. Downloads the newest one first
     * when none is intact; callers waiting for the same harness share that download.
     */
    readonly lease: (
      harness: LinuxHarness,
      arch: LinuxHarnessArch,
    ) => Effect.Effect<
      ManagedToolStore.ManagedToolLease,
      | LinuxHarnessError
      | ManagedToolStore.ManagedToolMissingError
      | ManagedToolStore.ManagedToolDamagedError,
      Scope.Scope
    >;
    /** Installs a newer release if there is one. Leases keep the release they started with. */
    readonly update: (
      harness: LinuxHarness,
      arch: LinuxHarnessArch,
    ) => Effect.Effect<void, LinuxHarnessError>;
  }
>()("noli/managedTools/LinuxHarnesses") {}

export const make = Effect.fn("LinuxHarnesses.make")(function* (options: {
  readonly endpoints: ManagedToolEndpoints;
  readonly compatibility: ManagedToolCompatibility;
}) {
  const store = yield* ManagedToolStore.ManagedToolStore;
  const environment = yield* HostProcess.Environment;
  const scope = yield* Effect.scope;
  const flights = new Map<LinuxHarnessKey, Deferred.Deferred<void, LinuxHarnessError>>();

  const fetchNewest = Effect.fn("LinuxHarnesses.fetchNewest")(function* (
    harness: LinuxHarness,
    arch: LinuxHarnessArch,
  ) {
    const tool = linuxHarnessKey(harness, arch);
    yield* Effect.annotateCurrentSpan({ tool });
    const installed = yield* store.inspect(tool);
    const source = SOURCES[harness];
    const feed = yield* Effect.try({
      try: () => configuredFeed(packageJson.version, environment),
      catch: (cause) => new ManagedToolSourceError({ tool: source.tool, reason: "feed", cause }),
    });
    const release = yield* source.check({
      feed,
      host: { platform: "linux", arch: arch === "amd64" ? "x64" : "arm64" },
      endpoints: options.endpoints,
      compatibility: options.compatibility,
    });
    if (release === null) {
      if (installed._tag === "Ready") return;
      return yield* new LinuxHarnessUnavailableError({ tool });
    }
    if (
      installed._tag === "Ready" &&
      compareSemverVersions(release.plan.version, installed.active.version) <= 0
    ) {
      return;
    }
    yield* store.install({ ...release.plan, tool });
  });

  // The download belongs to the service, so stopping the turn that asked for it does not
  // cancel it for the others. Registration and fork are uninterruptible so an early interrupt
  // never leaves an unresolved flight stuck in `flights`.
  const update: LinuxHarnesses["Service"]["update"] = (harness, arch) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const tool = linuxHarnessKey(harness, arch);
        const running = flights.get(tool);
        if (running !== undefined) return yield* restore(Deferred.await(running));
        const flight = Deferred.makeUnsafe<void, LinuxHarnessError>();
        flights.set(tool, flight);
        const fiber = yield* fetchNewest(harness, arch).pipe(
          Effect.onExit((exit) =>
            Effect.suspend(() => {
              if (flights.get(tool) === flight) flights.delete(tool);
              return Deferred.done(flight, exit);
            }),
          ),
          Effect.forkIn(scope),
        );
        // If `scope` was already closed, forkIn returns an interrupted fiber without running its
        // onExit finalizer; settle and evict `flight` immediately so waiters never hang.
        const immediateExit = fiber.pollUnsafe();
        if (immediateExit !== undefined) {
          if (flights.get(tool) === flight) flights.delete(tool);
          Deferred.doneUnsafe(flight, immediateExit);
        }
        return yield* restore(Deferred.await(flight));
      }),
    );

  const lease: LinuxHarnesses["Service"]["lease"] = Effect.fn("LinuxHarnesses.lease")(
    function* (harness, arch) {
      const tool = linuxHarnessKey(harness, arch);
      if ((yield* store.inspect(tool))._tag !== "Ready") yield* update(harness, arch);
      return yield* store.lease(tool);
    },
  );

  return LinuxHarnesses.of({ lease, update });
});

export const layer = Layer.effect(
  LinuxHarnesses,
  make({ endpoints: DEFAULT_ENDPOINTS, compatibility: BUNDLED_TOOL_COMPATIBILITY }),
);

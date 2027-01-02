// oxlint-disable effecttsgo/node-builtin-import -- resolves the bundled helper path synchronously, before any layer runs.
import * as NodePath from "node:path";

import { managedCapabilityDenial } from "@noli/contracts/managedPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import { compareSemverVersions } from "@noli/shared/semver";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Latch from "effect/Latch";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerConfig from "../config.ts";
import type * as MeshControl from "./MeshControl.ts";
import * as MeshPaths from "./MeshPaths.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";

const RESTART_DELAY = "5 seconds";
const STDERR_TAIL_BYTES = 2_000;
const VERSION_TIMEOUT = "5 seconds";

/**
 * Mesh Core 0.2.0-rc.8 is the first helper that carries a dial's forwarded mark to the host; an
 * older one drops it without saying so, and the host would then treat a stream from a phone's
 * loopback port as the phone itself.
 */
const FORWARDED_MARK_SINCE = "0.2.0-rc.8";
const SSH_STDIO_SINCE = "0.2.3";
/**
 * The first helper with `serve --local-only`, `ssh-stdio --container` and `ssh_container_dial`. The
 * lowest pre-release of the version after 0.2.6, the last without them, so its own candidates count.
 */
const CONTAINER_SSH_SINCE = "0.2.7-0";
const CONTAINER_SSH_OUTDATED =
  "Noli's Mesh helper is too old to open containers in an editor. Update Noli, then try again.";
const CONTAINER_SSH_UNCHECKED =
  "Noli could not tell which Mesh helper it has, and is trying again.";
const CONTAINER_SSH_NO_BROKER =
  "Noli's container service is not running, so editors can't open containers.";

const PRERELEASE_IDENTIFIER = String.raw`(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)`;
// SemVer 2.0.0 exactly: the shared parser would also accept `0.2` or `0.2.0-` as a release.
const HELPER_VERSION = new RegExp(
  String.raw`^noli-mesh ((?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)` +
    String.raw`(?:-${PRERELEASE_IDENTIFIER}(?:\.${PRERELEASE_IDENTIFIER})*)?` +
    String.raw`(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?)$`,
);

/** Parses SemVer from `<helper> --version` output (`noli-mesh <version>`), or null when unrecognized. */
export const parseHelperVersion = (versionOutput: string): string | null =>
  HELPER_VERSION.exec(versionOutput.trim())?.[1] ?? null;

/**
 * Whether `<helper> --version` output (`noli-mesh <version>`) names a helper that honours the
 * forwarded mark. A source build reports `0.1.0` and does not.
 */
export const reportsForwardedMark = (versionOutput: string): boolean => {
  const version = parseHelperVersion(versionOutput);
  return version !== null && compareSemverVersions(version, FORWARDED_MARK_SINCE) >= 0;
};

/** Whether `<helper> --version` names a helper that serves `ssh-stdio` directly. */
export const reportsSshStdio = (versionOutput: string): boolean => {
  const version = parseHelperVersion(versionOutput);
  return version !== null && compareSemverVersions(version, SSH_STDIO_SINCE) >= 0;
};

/** Whether `<helper> --version` names a helper that reaches containers, by itself or for others. */
export const reportsContainerSsh = (versionOutput: string): boolean => {
  const version = parseHelperVersion(versionOutput);
  return version !== null && compareSemverVersions(version, CONTAINER_SSH_SINCE) >= 0;
};

// Mesh Core's `errElevated`, told apart by its opening words.
const ELEVATED = "refusing to run elevated";

/**
 * Why a helper stopped, from what it wrote to stderr (`noli-mesh: <reason>`), and whether starting
 * it again could help. Null when it gave no reason, as when it was killed or crashed.
 */
const helperStopReason = (stderr: string) => {
  const reason = /^noli-mesh: (.+)$/m.exec(stderr.trim())?.[1];
  if (reason === undefined) return null;
  return reason.startsWith(ELEVATED)
    ? {
        text: "Noli Mesh does not run with administrator rights. Close Noli and start it without them.",
        permanent: true,
      }
    : { text: `The Noli Mesh helper stopped: ${reason}`, permanent: false };
};

/**
 * Why the helper last stopped, for the Mesh status to show while no helper answers. Kept apart
 * from `MeshHelper`, which starts after the services that read it.
 */
export class MeshHelperStopped extends Context.Service<MeshHelperStopped, Ref.Ref<string | null>>()(
  "noli/mesh/MeshHelper/MeshHelperStopped",
) {}

export const layerStopped = Layer.effect(MeshHelperStopped, Ref.make<string | null>(null));

/**
 * SemVer reported by the running helper's `--version`, or null while none runs. Kept apart from
 * `MeshHelper`, which starts after the services that read it.
 */
export class MeshHelperVersion extends Context.Service<
  MeshHelperVersion,
  SubscriptionRef.SubscriptionRef<string | null>
>()("noli/mesh/MeshHelper/MeshHelperVersion") {}

export const layerVersion = Layer.effect(
  MeshHelperVersion,
  SubscriptionRef.make<string | null>(null),
);

/**
 * `local_only`: the helper serves this machine's own containers to this machine, with no network,
 * discovery, pairing or remote listener. It is all that runs where policy allows no remote clients.
 */
export type MeshHelperMode = "remote" | "local_only";

export interface MeshLocalHelperState {
  /** Null while no helper runs. */
  readonly mode: MeshHelperMode | null;
  /** Counts the helpers started. Each begins with no container grants and no connections. */
  readonly epoch: number;
  /** Why an editor can't open a container through the helper here, for the user. */
  readonly unavailable: string | null;
}

/**
 * The helper as container editors need it. Kept apart from `MeshHelper`, which starts after the
 * services that read it.
 */
export class MeshLocalHelper extends Context.Service<
  MeshLocalHelper,
  {
    readonly state: SubscriptionRef.SubscriptionRef<MeshLocalHelperState>;
    /**
     * Asks for a helper that serves local containers and returns at once. Where Mesh runs anyway
     * it changes nothing; where policy keeps Mesh off, no helper runs until the first request.
     */
    readonly request: Effect.Effect<void>;
    /** Resolves once someone asked. */
    readonly requested: Effect.Effect<void>;
  }
>()("noli/mesh/MeshHelper/MeshLocalHelper") {}

export const layerLocal = Layer.effect(
  MeshLocalHelper,
  Effect.gen(function* () {
    const requested = yield* Latch.make(false);
    return MeshLocalHelper.of({
      state: yield* SubscriptionRef.make<MeshLocalHelperState>({
        mode: null,
        epoch: 0,
        unavailable: null,
      }),
      request: Effect.asVoid(requested.open),
      requested: requested.await,
    });
  }),
);

/**
 * The container broker's restricted endpoint, which the helper runs editor sessions through. Unset
 * until this server runs a broker that has one.
 */
export const MeshHelperContainerBroker = Context.Reference<string | undefined>(
  "noli/mesh/MeshHelper/MeshHelperContainerBroker",
  { defaultValue: () => undefined },
);

/** This machine's own instance id and SSH host key. The helper serves both with its network off. */
export const localSshIdentity = Effect.fn("MeshHelper.localSshIdentity")(function* (
  control: Pick<MeshControl.MeshControl["Service"], "status" | "sshInfo">,
) {
  const { instance_id: instanceId } = yield* control.status;
  return { instanceId, hostKey: yield* control.sshInfo(instanceId) };
});

/** What the helper is started with. A local-only one is never told of an ingress to hand streams to. */
export const helperServeArgs = (input: {
  readonly mode: MeshHelperMode;
  readonly paths: MeshPaths.MeshPaths["Service"];
  readonly name: string;
  readonly containerBroker: string | undefined;
}): ReadonlyArray<string> => [
  "serve",
  "--state-dir",
  input.paths.stateDir,
  "--control",
  input.paths.controlPath,
  ...(input.mode === "local_only" ? ["--local-only"] : ["--ingress", input.paths.ingressPath]),
  ...(input.containerBroker === undefined ? [] : ["--container-broker", input.containerBroker]),
  "--name",
  input.name,
  "--owner-stdin",
];

export class MeshHelper extends Context.Service<
  MeshHelper,
  {
    /**
     * True while the running helper honours the forwarded mark, as its own `--version` reported
     * when it was started; false while none runs.
     */
    readonly honoursForwardedMark: Effect.Effect<boolean>;
  }
>()("noli/mesh/MeshHelper") {}

// Enrolment is interactive. The helper must never pick up provisioning keys, a control URL or
// force-login switches that belong to an unrelated system Tailscale setup.
const TAILSCALE_ENVIRONMENT = [
  "TS_AUTHKEY",
  "TS_AUTH_KEY",
  "TS_CLIENT_SECRET",
  "TS_CLIENT_ID",
  "TS_ID_TOKEN",
  "TS_AUDIENCE",
  "TSNET_FORCE_LOGIN",
  "TS_CONTROL_URL",
  "TS_EXTRA_ARGS",
];

const asarBundledHelperPath = (dirname: string, name: string): string | undefined => {
  const parts = dirname.split(NodePath.sep);
  const asarIndex = parts.findIndex((part) => part === "app.asar" || part === "server.asar");
  if (asarIndex <= 0) return undefined;
  return NodePath.join(parts.slice(0, asarIndex).join(NodePath.sep) || NodePath.sep, "mesh", name);
};

/**
 * The pinned helper: the copy the desktop app ships, an explicit path, the copy beside the
 * packaged `noli` executable, or the copy `node mesh/stage-helper.ts` verified in a checkout.
 * Never a system `tailscale`.
 */
export const resolveHelperBinary = Effect.fn("MeshHelper.resolveHelperBinary")(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const serverConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const name = (yield* HostProcess.Platform) === "win32" ? "noli-mesh.exe" : "noli-mesh";
  const candidates = [
    Option.isSome(serverConfig) ? serverConfig.value.meshHelperPath : undefined,
    (yield* HostProcess.Environment).NOLI_MESH_BINARY,
    (yield* HostProcess.IsExecutable)
      ? NodePath.join(NodePath.dirname(yield* HostProcess.ExecutablePath), name)
      : undefined,
    asarBundledHelperPath(import.meta.dirname, name),
    NodePath.resolve(import.meta.dirname, "../../../mesh/staged", name),
    NodePath.resolve(import.meta.dirname, "../../../../mesh/staged", name),
  ];
  for (const candidate of candidates) {
    if (
      candidate &&
      (yield* fileSystem.exists(candidate).pipe(Effect.orElseSucceed(() => false)))
    ) {
      return candidate;
    }
  }
  return undefined;
});

/** Runs `<binary> --version`, returning stdout on exit 0 or null on error/timeout. */
export const probeHelperVersion = Effect.fn("MeshHelper.probeHelperVersion")(function* (
  binary: string,
  env?: Readonly<Record<string, string | undefined>>,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  return yield* Effect.gen(function* () {
    const probe = yield* spawner.spawn(
      ChildProcess.make(binary, ["--version"], {
        detached: false,
        shell: false,
        ...(env === undefined ? {} : { env }),
        stdin: "ignore",
        stdout: "pipe",
        stderr: "ignore",
      }),
    );
    const [output, exitCode] = yield* Effect.all(
      [probe.stdout.pipe(Stream.decodeText(), Stream.mkString), probe.exitCode],
      { concurrency: "unbounded" },
    );
    return Number(exitCode) === 0 ? output : null;
  }).pipe(
    Effect.scoped,
    Effect.timeoutOrElse({ duration: VERSION_TIMEOUT, orElse: () => Effect.succeed(null) }),
    Effect.orElseSucceed(() => null),
  );
});

/**
 * Runs the unmodified helper as this server's own child with this home's private state, and
 * restarts it when it exits. It starts disabled unless the user enabled this identity before.
 * The helper watches its stdin, so it cannot outlive the server.
 */
const supervise = Effect.fnUntraced(function* (forwardedMark: Ref.Ref<boolean>) {
  const paths = yield* MeshPaths.MeshPaths;
  const stopped = yield* MeshHelperStopped;
  const version = yield* MeshHelperVersion;
  const local = yield* MeshLocalHelper;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const editorsUnavailable = (unavailable: string) =>
    SubscriptionRef.update(local.state, (state) => ({ ...state, unavailable }));
  const binary = yield* resolveHelperBinary();
  if (binary === undefined) {
    yield* editorsUnavailable("The Noli Mesh helper is not packaged with this build.");
    yield* Effect.logWarning(
      "The Noli Mesh helper is not packaged with this build. Other machines are unreachable; local work is unaffected.",
    );
    return;
  }
  const policy = (yield* ManagedPolicy.ManagedPolicy).summary;
  const editorDenial = managedCapabilityDenial(policy, "containerEditors");
  // A helper reaches containers only through the broker.
  const broker = yield* MeshHelperContainerBroker;
  const withheld = editorDenial ?? (broker === undefined ? CONTAINER_SSH_NO_BROKER : undefined);
  if (withheld !== undefined) yield* editorsUnavailable(withheld);
  // Mesh is the only way in from another machine, so the administrator's "no remote clients"
  // is honoured by never starting one that has a network.
  const denial = managedCapabilityDenial(policy, "remoteClients");
  const mode: MeshHelperMode = denial === undefined ? "remote" : "local_only";
  if (denial !== undefined) {
    yield* Effect.logInfo("Noli Mesh stays off", { reason: denial });
    if (withheld !== undefined) return;
    yield* local.requested;
  }
  const environment = { ...(yield* HostProcess.Environment) };
  for (const key of TAILSCALE_ENVIRONMENT) delete environment[key];
  // Other devices see this environment under the name it already goes by in this app.
  const name = (yield* (yield* ServerEnvironment.ServerEnvironment).getDescriptor).label;

  // The binary that is about to run, which `NOLI_MESH_BINARY` may have replaced. Anything but a
  // clean exit with a qualifying version gives no guard.
  const probeHelperInfo = probeHelperVersion(binary, environment).pipe(
    Effect.map((output) => ({
      answered: output !== null,
      coreVersion: output === null ? null : parseHelperVersion(output),
      honoursForwardedMark: output !== null && reportsForwardedMark(output),
      servesContainers: output !== null && reportsContainerSsh(output),
    })),
  );

  let restartedForBroker = false;

  const runOnce = Effect.gen(function* () {
    let info = yield* probeHelperInfo;
    // In remote mode, retry a transient `--version` probe failure once immediately before spawning
    // so `--container-broker` and the version ref do not stick on null across a transient hiccup.
    if (!info.answered && mode === "remote") {
      info = yield* probeHelperInfo;
    }
    // Publish the probed version before spawning so the first helper status frame already sees it.
    yield* SubscriptionRef.set(version, info.coreVersion);
    const unavailable =
      withheld ??
      (info.servesContainers
        ? null
        : info.answered
          ? CONTAINER_SSH_OUTDATED
          : CONTAINER_SSH_UNCHECKED);
    // An older helper has no local-only mode, and its only other one is what policy forbids. One
    // that did not say, as on a busy machine, is asked again.
    if (mode === "local_only" && unavailable !== null) {
      yield* editorsUnavailable(unavailable);
      return info.answered;
    }
    const containerBrokerArg = info.servesContainers ? broker : undefined;
    const child = yield* spawner.spawn(
      ChildProcess.make(
        binary,
        helperServeArgs({
          mode,
          paths,
          name,
          // Not only for editors: containers of paired machines talk through it too.
          containerBroker: containerBrokerArg,
        }),
        {
          detached: false,
          shell: false,
          env: environment,
          stdin: "pipe",
          stdout: "ignore",
          stderr: "pipe",
        },
      ),
    );
    if (containerBrokerArg !== undefined) {
      restartedForBroker = false;
    }
    yield* Ref.set(forwardedMark, info.honoursForwardedMark);
    yield* SubscriptionRef.update(local.state, ({ epoch }) => ({
      mode,
      epoch: epoch + 1,
      unavailable,
    }));
    if (!info.answered && mode === "remote") {
      // One deferred re-probe refreshes version/mark metadata if the host was momentarily busy.
      // Never clear `unavailable` while the running child lacks `--container-broker`; restart once
      // so the helper respawns with `--container-broker` attached.
      yield* Effect.sleep(RESTART_DELAY).pipe(
        Effect.andThen(probeHelperInfo),
        Effect.flatMap((retried) =>
          retried.answered
            ? Effect.gen(function* () {
                yield* SubscriptionRef.set(version, retried.coreVersion);
                yield* Ref.set(forwardedMark, retried.honoursForwardedMark);
                if (!retried.servesContainers) {
                  yield* SubscriptionRef.update(local.state, (state) => ({
                    ...state,
                    unavailable: withheld ?? CONTAINER_SSH_OUTDATED,
                  }));
                  return;
                }
                if (broker !== undefined && !restartedForBroker) {
                  restartedForBroker = true;
                  yield* Effect.logInfo(
                    "Restarting Noli Mesh helper with container broker after delayed version probe",
                    { pid: Number(child.pid), coreVersion: retried.coreVersion },
                  );
                  yield* child.kill().pipe(Effect.ignore);
                }
              })
            : Effect.void,
        ),
        Effect.ignoreCause,
        Effect.forkScoped,
      );
    }
    yield* Effect.logInfo("Noli Mesh helper started", {
      pid: Number(child.pid),
      mode,
      coreVersion: info.coreVersion,
      honoursForwardedMark: info.honoursForwardedMark,
    });
    const stderr = yield* child.stderr.pipe(Stream.decodeText(), Stream.mkString);
    const exitCode = yield* child.exitCode;
    const reason = helperStopReason(stderr);
    yield* Ref.set(stopped, reason?.text ?? null);
    const permanent = reason?.permanent === true;
    if (permanent) yield* editorsUnavailable(reason.text);
    yield* Effect.logWarning(
      permanent ? "Noli Mesh stays off" : "Noli Mesh helper exited; restarting",
      { exitCode: Number(exitCode), stderr: stderr.slice(-STDERR_TAIL_BYTES).trim() },
    );
    return permanent;
  }).pipe(
    Effect.ensuring(
      Ref.set(forwardedMark, false).pipe(
        Effect.andThen(SubscriptionRef.set(version, null)),
        Effect.andThen(SubscriptionRef.update(local.state, (state) => ({ ...state, mode: null }))),
      ),
    ),
    Effect.scoped,
    Effect.catch((cause) =>
      Effect.logWarning("Could not start the Noli Mesh helper", { cause }).pipe(Effect.as(false)),
    ),
  );

  while (!(yield* runOnce)) yield* Effect.sleep(RESTART_DELAY);
});

export const layer = Layer.effect(
  MeshHelper,
  Effect.gen(function* () {
    const forwardedMark = yield* Ref.make(false);
    yield* Effect.forkScoped(supervise(forwardedMark));
    return MeshHelper.of({ honoursForwardedMark: Ref.get(forwardedMark) });
  }),
);

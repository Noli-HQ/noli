/**
 * Short-lived containers for account work, used only on a machine whose policy isolates provider
 * sign-ins. There are two, and they share no authority: one exchanges a credential with its issuer
 * and can reach nothing else, the other reads usage through the gateway and never holds a
 * credential. Neither knows any workspace, and each is gone when its operation ends, however it ends.
 */
// oxlint-disable effecttsgo/node-builtin-import -- random container names, and removal of the container's own CA and identity files.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { AccountId } from "@noli/contracts/accounts";
import { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerEngineUnavailable, ContainerOperationError } from "@noli/contracts/containers";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as PlatformError from "effect/PlatformError";
import type * as Scope from "effect/Scope";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { DockerConnection } from "../docker/DockerEngine.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { ANTIGRAVITY_MANAGED_ENVIRONMENT } from "../managedTools/managedExecutable.ts";
import * as ServerSettings from "../serverSettings.ts";
import { antigravityPlaceholderToken } from "./antigravityPlaceholder.ts";
import {
  ANTIGRAVITY_CLOUD_CODE_MANIFEST,
  CLOUD_CODE_HOSTS,
  type CloudCodeManifest,
  isCloudCodeQualified,
} from "./cloudCodeManifest.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import { containerHostConfig } from "./ContainerEnginePolicy.ts";
import { containerHarnessEnvironment } from "./containerHarnessEnv.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import { runFramedExecOnSocket } from "./framedExec.ts";

/** The private home: memory in the container, so nothing in it reaches a disk. */
const SYSTEM_HOME = "/noli/system-home";
const TOKEN_FILE = `${SYSTEM_HOME}/.gemini/antigravity-cli/antigravity-oauth-token`;
const MAX_TOKEN_BYTES = 64 * 1024;
const ROLES = { exchange: "system-auth-exchange", read: "system-read-only" } as const;
const SYSTEM_ROLES: ReadonlySet<string> = new Set(Object.values(ROLES));
const MAX_ORPHANS = 32;
const EXCHANGE_LIMIT = Duration.minutes(10);
const READ_LIMIT = Duration.minutes(1);

/** Everything an exchange may ask of Google: a token for a code, or for a refresh token. */
const ISSUER_OPERATIONS: ReadonlyArray<{
  readonly host: string;
  readonly method: string;
  readonly path: string;
}> = [{ host: "oauth2.googleapis.com", method: "POST", path: "/token" }];

/** The one command each purpose runs. agy renews a token only for a request that needs it. */
const EXCHANGE_COMMANDS = {
  "sign-in": ["login", "--no-browser"],
  refresh: ["usage", "--json"],
} as const;

export type ContainerAuthPurpose = keyof typeof EXCHANGE_COMMANDS;

export type ContainerSystemError = ContainerEngineUnavailable | ContainerOperationError;

export interface ContainerAuthExchange {
  /** Starts the purpose's command. Its input is a pipe for a sign-in and closed for a refresh. */
  readonly start: Effect.Effect<
    ChildProcessSpawner.ChildProcessHandle,
    ContainerSystemError | PlatformError.PlatformError,
    Scope.Scope
  >;
  /** The sign-in the command left behind; undefined when there is none. */
  readonly readCredentialFile: Effect.Effect<string | undefined, ContainerSystemError>;
}

export interface ContainerReadResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

export class ContainerSystemRuntime extends Context.Service<
  ContainerSystemRuntime,
  {
    /**
     * One account's sign-in or refresh, reaching only its issuer. `credentialFile` is the record a
     * refresh starts from. The caller validates what comes back before the vault takes it.
     */
    readonly withAuthExchange: <A, E, R>(
      input: {
        readonly accountId: AccountId | null;
        readonly purpose: ContainerAuthPurpose;
        readonly credentialFile?: string | undefined;
      },
      use: (exchange: ContainerAuthExchange) => Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E | ContainerSystemError, Exclude<R, Scope.Scope>>;
    /**
     * One `usage --json`. The container gets a placeholder; `accessToken` is added to the recorded
     * Cloud Code operations at the gateway, and there is no way to hand over a refresh token.
     */
    readonly withReadOnlyOperation: <A, E, R>(
      input: {
        readonly accountId: AccountId | null;
        readonly accessToken: Effect.Effect<string | undefined>;
      },
      use: (result: ContainerReadResult) => Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E | ContainerSystemError, R>;
    /**
     * Removes what an earlier run of the server left on the engine, at most `MAX_ORPHANS` of them.
     * For startup too: it heeds no policy, as one turned off since still has containers to clear.
     */
    readonly reconcileOrphans: Effect.Effect<void, ContainerSystemError>;
  }
>()("noli/containers/ContainerSystemRuntime") {}

const failed = (operation: string, detail: string) =>
  new ContainerOperationError({ operation, detail });
const engineFailed = (error: { readonly message: string }) =>
  new ContainerEngineUnavailable({ reason: error.message });

const SYSTEM_ENVIRONMENT = Object.entries({
  ...containerHarnessEnvironment({ TERM: "dumb" }),
  HOME: SYSTEM_HOME,
  TMPDIR: "/tmp",
  XDG_CONFIG_HOME: `${SYSTEM_HOME}/.config`,
  XDG_CACHE_HOME: `${SYSTEM_HOME}/.cache`,
  XDG_DATA_HOME: `${SYSTEM_HOME}/.local/share`,
  XDG_STATE_HOME: `${SYSTEM_HOME}/.local/state`,
  NO_COLOR: "1",
  BROWSER: "/bin/false",
  ...ANTIGRAVITY_MANAGED_ENVIRONMENT,
}).map(([name, value]) => `${name}=${value}`);

interface SystemContainer {
  readonly brokerThreadId: ThreadId;
  readonly harnessUser: string;
}

/** `manifest` is the recorded Cloud Code operations; only tests and a qualification run pass one. */
export const make = Effect.fn("ContainerSystemRuntime.make")(function* (
  manifest: CloudCodeManifest = ANTIGRAVITY_CLOUD_CODE_MANIFEST,
) {
  const runtime = yield* ContainerRuntime.ContainerRuntime;
  const tools = yield* ContainerToolsVolume.ContainerToolsVolume;
  const broker = yield* ContainerBroker.ContainerBroker;
  const ingress = yield* ContainerIngress.ContainerIngress;
  const store = yield* ContainerStore.ContainerStore;
  const paths = yield* ContainerPaths.ContainerPaths;
  const settings = yield* ServerSettings.ServerSettingsService;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const environment = yield* Effect.serviceOption(ServerEnvironment.ServerEnvironmentIdentity);
  const environmentId = Option.isSome(environment)
    ? yield* environment.value.getEnvironmentId
    : undefined;
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());

  const requireIsolation = Effect.fnUntraced(function* (operation: string) {
    const isolated = yield* settings.getSettings.pipe(
      Effect.map((current) => current.containerPolicy.isolateProviderAuth),
      Effect.mapError(() => failed(operation, "Noli could not read this machine's policy.")),
    );
    if (!isolated) {
      return yield* failed(operation, "This machine keeps provider sign-ins on the host.");
    }
  });

  /** Containers of this run that may still exist. */
  const live = new Set<string>();
  // Engines with nothing left from an earlier run. One that could not be cleared is tried again.
  const swept = new Set<string>();

  const removeHostFiles = (name: string) =>
    Effect.forEach(
      [
        paths.caDirFor(name),
        paths.passwdPathFor(name),
        paths.groupPathFor(name),
        ContainerPaths.helperMetadataPaths(paths.stateDir, name, name).directory,
        ContainerPaths.threadMetadataPaths(paths.stateDir, name).directory,
      ],
      (path) =>
        Effect.promise(() => NodeFSP.rm(path, { recursive: true, force: true }).catch(() => {})),
      { discard: true },
    );

  /** Whether the container is gone, and its files with it. */
  const removeContainer = (connection: DockerConnection, name: string): Effect.Effect<boolean> =>
    connection
      .send("removeSystemContainer", "DELETE", `/containers/${encodeURIComponent(name)}?force=true`)
      .pipe(
        Effect.flatMap((response) =>
          // Its record stays while it may still exist, so the next start of Noli removes it.
          response.status < 300 || response.status === 404
            ? removeHostFiles(name).pipe(
                Effect.andThen(
                  store.removeRuntimeResource({
                    engineId: connection.info.id,
                    kind: "container",
                    name,
                  }),
                ),
                Effect.as(true),
              )
            : Effect.logWarning("container-system-runtime.remove-failed", {
                status: response.status,
              }).pipe(Effect.as(false)),
        ),
        Effect.catch(() =>
          Effect.logWarning("container-system-runtime.remove-failed").pipe(Effect.as(false)),
        ),
        Effect.tap((removed) =>
          // It has something to clear again.
          Effect.sync(() => void (removed || swept.delete(connection.info.id))),
        ),
      );

  const sweepOrphans = Effect.fn("ContainerSystemRuntime.sweepOrphans")(function* (
    connection: DockerConnection,
  ) {
    const engineId = connection.info.id;
    if (swept.has(engineId)) return;
    const orphans = (yield* store.listRuntimeResources(engineId)).filter(
      (resource) =>
        resource.kind === "container" &&
        SYSTEM_ROLES.has(resource.role) &&
        !live.has(resource.name),
    );
    const removed = yield* Effect.forEach(orphans.slice(0, MAX_ORPHANS), (orphan) =>
      removeContainer(connection, orphan.name),
    );
    if (orphans.length <= MAX_ORPHANS && removed.every(Boolean)) swept.add(engineId);
  });

  /** A running container with a bridge, removed with everything that was made for it. */
  const acquire = Effect.fn("ContainerSystemRuntime.acquire")(function* (input: {
    readonly operation: string;
    readonly role: (typeof ROLES)[keyof typeof ROLES];
    readonly binding: Omit<ContainerIngress.ContainerProviderAuthBinding, "generation">;
  }) {
    const { operation } = input;
    const {
      connection,
      engineProfile: connectedProfile,
      identity,
    } = yield* runtime.connectEngine();
    yield* sweepOrphans(connection);
    const engineId = connection.info.id;
    const image = ContainerRuntime.DEFAULT_CONTAINER_IMAGE;
    const present = yield* connection
      .send("inspectSystemImage", "GET", `/images/${encodeURIComponent(image)}/json`)
      .pipe(Effect.mapError(engineFailed));
    if (present.status !== 200) {
      return yield* failed(
        operation,
        "Noli's container image is not on this machine yet. Open a container thread once to get it.",
      );
    }
    const { volumeName: toolsVolume } = yield* tools.ensureToolsVolume(connection);

    const name = `noli-${input.role}-${NodeCrypto.randomBytes(8).toString("hex")}`;
    const brokerThreadId = ThreadId.make(name);
    // Registered first and removed last: each step below may already have run when one fails.
    yield* Effect.addFinalizer(() => removeHostFiles(name));
    // Live until the container is gone, so no sweep takes it for an earlier run's.
    live.add(name);
    yield* Effect.addFinalizer(() => Effect.sync(() => live.delete(name)));
    yield* ingress.registerProviderBinding(brokerThreadId, { ...input.binding, generation: 1 });
    yield* Effect.addFinalizer(() => ingress.closeThread(brokerThreadId));

    const caPem = yield* broker.prepareCA(connection.endpoint.socketPath, brokerThreadId, 1);
    const engineProfile =
      connectedProfile ??
      (connection.containerEngine?.kind === "profile" ? connection.containerEngine.profile : null);
    const selinuxEnforcingPodman =
      engineProfile?.family === "podman" && engineProfile.selinux === "enforcing";
    const helperMeta = selinuxEnforcingPodman
      ? ContainerPaths.helperMetadataPaths(paths.stateDir, name, name)
      : null;
    const caDir =
      helperMeta !== null
        ? yield* ContainerRuntime.writeCABundleAt(NodePath.join(helperMeta.directory, "ca"), caPem)
        : yield* runtime.writeCABundle(brokerThreadId, caPem);
    const { passwdPath, groupPath } =
      helperMeta !== null
        ? yield* ContainerToolsVolume.writeIdentityFilesAt(
            helperMeta.passwdPath,
            helperMeta.groupPath,
            identity.uid,
            identity.gid,
          )
        : yield* ContainerToolsVolume.ensureIdentityFiles(paths, name, identity.uid, identity.gid);
    yield* store.registerRuntimeResource({
      engineId,
      kind: "container",
      name,
      role: input.role,
      threadId: null,
      dockerId: null,
      createdAt: DateTime.formatIso(yield* DateTime.now),
    });
    yield* Effect.addFinalizer(() => removeContainer(connection, name));

    const readOnlyBind = (Source: string, Target: string) => ({
      Type: "bind",
      Source,
      Target,
      ReadOnly: true,
    });
    const baseHostConfig = {
      NetworkMode: "none",
      CapDrop: ["ALL"],
      CapAdd: ["KILL"],
      SecurityOpt: ["no-new-privileges:true"],
      ReadonlyRootfs: true,
      PidsLimit: 128,
      Memory: 1024 * 1024 * 1024,
      Tmpfs: {
        "/tmp": "rw,nosuid,nodev,size=64m",
        [SYSTEM_HOME]: `rw,nosuid,nodev,noexec,size=64m,mode=0700,uid=${identity.uid},gid=${identity.gid}`,
      },
      Mounts: [
        readOnlyBind(caDir, "/noli/ca"),
        readOnlyBind(passwdPath, "/etc/passwd"),
        readOnlyBind(groupPath, "/etc/group"),
        { Type: "volume", Source: toolsVolume, Target: "/noli/bin", ReadOnly: true },
      ],
    };
    const hostConfig =
      engineProfile !== null
        ? yield* containerHostConfig(
            engineProfile,
            "system",
            baseHostConfig,
            helperMeta === null ? [] : [helperMeta.directory],
          )
        : baseHostConfig;
    const created = yield* (
      connection
        .send(
          "createSystemContainer",
          "POST",
          `/containers/create?name=${encodeURIComponent(name)}`,
          {
            Image: image,
            User: "0:0",
            WorkingDir: "/tmp",
            Entrypoint: ["/noli/bin/noli-bridge", "init"],
            Labels: {
              "noli.managed": input.role,
              "codes.noli.owner": "runtime",
              ...(environmentId === undefined ? {} : { "codes.noli.environment": environmentId }),
            },
            HostConfig: hostConfig,
          },
        )
        // Interrupted halfway, Docker could still make the container after its removal below.
        .pipe(Effect.mapError(engineFailed), Effect.uninterruptible)
    );
    const body = created.body as { readonly Id?: unknown } | null;
    const containerId = typeof body?.Id === "string" ? body.Id : undefined;
    if (created.status >= 300 || containerId === undefined) {
      return yield* failed(operation, `Docker returned HTTP ${created.status}.`);
    }
    yield* store.setRuntimeResourceDockerId({
      engineId,
      kind: "container",
      name,
      dockerId: containerId,
    });
    const started = yield* connection
      .send("startSystemContainer", "POST", `/containers/${encodeURIComponent(containerId)}/start`)
      .pipe(Effect.mapError(engineFailed));
    if (started.status >= 300 && started.status !== 304) {
      return yield* failed(operation, `Docker returned HTTP ${started.status}.`);
    }

    yield* Effect.addFinalizer(() => broker.detach(brokerThreadId));
    const attached = yield* broker.attach({
      dockerEndpoint: connection.endpoint.socketPath,
      threadId: brokerThreadId,
      containerId,
      generation: 1,
      bridgeUser: identity.bridgeUser,
      harnessUser: identity.harnessUser,
      fsRoots: {},
      // No site is open: every request goes through the gateway, which the binding decides.
      allowedHosts: [],
      gatewayHosts: [...input.binding.allowedHosts],
    });
    if (!attached.ok || attached.tainted) {
      return yield* failed(operation, "The container's bridge did not start.");
    }
    return { brokerThreadId, harnessUser: identity.harnessUser } satisfies SystemContainer;
  });

  const exec = (
    container: SystemContainer,
    input: {
      readonly cmd: ReadonlyArray<string>;
      readonly stdin?: string;
      readonly timeoutMs: number;
      readonly maxOutputBytes: number;
    },
  ) =>
    broker
      .openExecStream({
        threadId: container.brokerThreadId,
        user: container.harnessUser,
        workingDir: "/tmp",
        env: SYSTEM_ENVIRONMENT,
        cmd: input.cmd,
      })
      .pipe(
        Effect.flatMap((socket) =>
          runFramedExecOnSocket({
            socket,
            stdin: input.stdin,
            timeoutMs: input.timeoutMs,
            maxOutputBytes: input.maxOutputBytes,
          }),
        ),
      );

  /** Over the command's input, never its arguments: those show in `ps` and in Docker's events. */
  const writeTokenFile = Effect.fnUntraced(function* (
    container: SystemContainer,
    operation: string,
    contents: string,
  ) {
    const written = yield* exec(container, {
      cmd: ["/bin/sh", "-c", `umask 077 && mkdir -p "$(dirname "$0")" && cat > "$0"`, TOKEN_FILE],
      stdin: contents,
      timeoutMs: 10_000,
      maxOutputBytes: 4_096,
    });
    if (written.exitCode !== 0) {
      return yield* failed(operation, "The container's private home could not be prepared.");
    }
  });

  const withAuthExchange: ContainerSystemRuntime["Service"]["withAuthExchange"] = (input, use) => {
    const operation = `auth exchange (${input.purpose})`;
    return Effect.gen(function* () {
      yield* requireIsolation(operation);
      yield* Effect.annotateCurrentSpan({ purpose: input.purpose });
      // Settled before Docker hears of it: an unproven refresh can spend a grant and lose the
      // token, and a sign-in's account check has nothing to ask until its operations are recorded.
      if (
        input.purpose === "refresh"
          ? !manifest.issuerOnlyRefreshQualified
          : !isCloudCodeQualified(manifest)
      ) {
        return yield* failed(operation, "Antigravity cannot do this in a container yet.");
      }
      const container = yield* acquire({
        operation,
        role: ROLES.exchange,
        binding: {
          allowedHosts: new Set(ISSUER_OPERATIONS.map(({ host }) => host)),
          authorize: (request) =>
            Promise.resolve(
              ISSUER_OPERATIONS.some(
                (issuer) =>
                  issuer.host === request.host.toLowerCase() &&
                  issuer.method === request.method.toUpperCase() &&
                  issuer.path === request.path,
              )
                ? { allowed: true }
                : {
                    allowed: false,
                    denyStatus: 403,
                    denyReason: "provider request denied by policy: not a sign-in operation",
                  },
            ),
        },
      });
      if (input.credentialFile !== undefined) {
        yield* writeTokenFile(container, operation, input.credentialFile);
      }
      return yield* use({
        start: broker
          .execStdioSpec({
            threadId: container.brokerThreadId,
            user: container.harnessUser,
            workingDir: "/tmp",
            env: SYSTEM_ENVIRONMENT,
            cmd: ["/noli/bin/antigravity", ...EXCHANGE_COMMANDS[input.purpose]],
          })
          .pipe(
            Effect.flatMap((spec) =>
              spawner.spawn(
                ChildProcess.make(spec.command, spec.args, {
                  shell: false,
                  stdin: input.purpose === "sign-in" ? "pipe" : "ignore",
                }),
              ),
            ),
          ),
        readCredentialFile: exec(container, {
          cmd: ["/bin/cat", TOKEN_FILE],
          timeoutMs: 10_000,
          maxOutputBytes: MAX_TOKEN_BYTES + 1,
        }).pipe(
          Effect.map((read) =>
            read.exitCode !== 0 || read.stdoutTruncated || read.stdout.length > MAX_TOKEN_BYTES
              ? undefined
              : read.stdout,
          ),
        ),
      });
    }).pipe(
      Effect.scoped,
      Effect.timeoutOrElse({
        duration: EXCHANGE_LIMIT,
        orElse: () => Effect.fail(failed(operation, "It did not finish in time.")),
      }),
      Effect.withSpan("ContainerSystemRuntime.withAuthExchange"),
    );
  };

  const readUsage = Effect.fn("ContainerSystemRuntime.readUsage")(
    function* (accessToken: Effect.Effect<string | undefined>) {
      const operation = "usage read";
      yield* requireIsolation(operation);
      if (!isCloudCodeQualified(manifest)) {
        return yield* failed(
          operation,
          "Antigravity's gateway has no recorded operations yet, so its usage cannot be read from a container.",
        );
      }
      const container = yield* acquire({
        operation,
        role: ROLES.read,
        binding: {
          allowedHosts: new Set<string>(CLOUD_CODE_HOSTS),
          cloudCodeManifest: manifest,
          authorize: () =>
            runPromise(
              Effect.map(accessToken, (token) =>
                token === undefined
                  ? {
                      allowed: false,
                      denyStatus: 401,
                      denyReason: "This Antigravity account is signed out on this machine.",
                    }
                  : {
                      allowed: true,
                      stripHeaders: [
                        "authorization",
                        "proxy-authorization",
                        "x-goog-api-key",
                        "cookie",
                      ],
                      injectHeaders: { Authorization: `Bearer ${token}` },
                    },
              ),
            ),
        },
      });
      yield* writeTokenFile(container, operation, antigravityPlaceholderToken());
      const startedAt = yield* Clock.currentTimeMillis;
      const read = yield* exec(container, {
        cmd: ["/noli/bin/antigravity", "usage", "--json"],
        timeoutMs: 30_000,
        maxOutputBytes: 256 * 1024,
      });
      yield* Effect.annotateCurrentSpan({
        exitCode: read.exitCode,
        elapsedMs: (yield* Clock.currentTimeMillis) - startedAt,
      });
      if (read.stdoutTruncated) {
        return yield* failed(operation, "Antigravity answered with more than Noli reads.");
      }
      return { exitCode: read.exitCode, stdout: read.stdout, stderr: read.stderr };
    },
    Effect.scoped,
    Effect.timeoutOrElse({
      duration: READ_LIMIT,
      orElse: () => Effect.fail(failed("usage read", "It did not finish in time.")),
    }),
  );

  const withReadOnlyOperation: ContainerSystemRuntime["Service"]["withReadOnlyOperation"] = (
    input,
    use,
  ) => Effect.flatMap(readUsage(input.accessToken), use);

  const reconcileOrphans = Effect.gen(function* () {
    const { connection } = yield* runtime.connectEngine();
    yield* sweepOrphans(connection);
  }).pipe(Effect.withSpan("ContainerSystemRuntime.reconcileOrphans"));

  return ContainerSystemRuntime.of({ withAuthExchange, withReadOnlyOperation, reconcileOrphans });
});

export const layer = Layer.effect(ContainerSystemRuntime, make());

/** The runtime under another list of recorded operations. */
export const layerWith = (manifest: CloudCodeManifest) =>
  Layer.effect(ContainerSystemRuntime, make(manifest));

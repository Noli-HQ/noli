// oxlint-disable effecttsgo/node-builtin-import -- supervises the Go container broker daemon over an owner-only Unix socket / pipe.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerEngineUnavailable,
  ContainerOperationError,
  type ContainerTaintReason,
} from "@noli/contracts/containers";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import { meshEndpointAddress } from "../mesh/meshEndpoint.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const RPC_TIMEOUT_MS = 15_000;
const STARTUP_WAIT_MS = 5_000;
const STOP_GRACE = Duration.seconds(3);
const STOP_KILL_WAIT = Duration.seconds(1);

interface BrokerControlRequest {
  readonly op: string;
  readonly thread_id?: string;
  readonly container_id?: string;
  readonly generation?: number;
  readonly bridge_user?: string;
  readonly allowed_hosts?: ReadonlyArray<string>;
  readonly gateway_hosts?: ReadonlyArray<string>;
}

interface BrokerControlResponse {
  readonly ok: boolean;
  readonly error?: string;
  readonly error_code?: string;
  readonly version?: string;
  readonly ca_pem?: string;
  readonly bridge_version?: string;
  readonly tainted?: boolean;
  readonly taint_reason?: string;
}

export interface BrokerAttachInput {
  readonly dockerEndpoint: string;
  readonly threadId: ThreadId;
  readonly containerId: string;
  readonly generation: number;
  readonly bridgeUser: string;
  readonly allowedHosts: ReadonlyArray<string>;
  readonly gatewayHosts: ReadonlyArray<string>;
}

export interface BrokerAttachResult {
  readonly ok: boolean;
  readonly caPem?: string | undefined;
  readonly bridgeVersion?: string | undefined;
  readonly tainted: boolean;
  readonly taintReason?: ContainerTaintReason | undefined;
  readonly error?: string | undefined;
}

export interface ExecStdioSpec {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
}

export const buildExecStdioSpec = (input: {
  readonly brokerBin: string;
  readonly controlSocketPath: string;
  readonly threadId: ThreadId;
  readonly user: string;
  readonly workingDir: string;
  readonly env: ReadonlyArray<string>;
  readonly cmd: ReadonlyArray<string>;
}): ExecStdioSpec => {
  const args: Array<string> = [
    "exec-stdio",
    "--control",
    input.controlSocketPath,
    "--thread",
    input.threadId,
    "--user",
    input.user,
    "--workdir",
    input.workingDir,
  ];
  for (const pair of input.env) {
    args.push("--env", pair);
  }
  args.push("--", ...input.cmd);
  return { command: input.brokerBin, args };
};

export class ContainerBroker extends Context.Service<
  ContainerBroker,
  {
    readonly ensureRunning: (
      dockerEndpoint: string,
    ) => Effect.Effect<string, ContainerEngineUnavailable | ContainerOperationError>;
    readonly prepareCA: (
      dockerEndpoint: string,
      threadId: ThreadId,
      generation: number,
    ) => Effect.Effect<string, ContainerEngineUnavailable | ContainerOperationError>;
    readonly attach: (
      input: BrokerAttachInput,
    ) => Effect.Effect<BrokerAttachResult, ContainerEngineUnavailable | ContainerOperationError>;
    readonly detach: (threadId: ThreadId) => Effect.Effect<void>;
    readonly updatePolicy: (input: {
      readonly threadId: ThreadId;
      readonly allowedHosts: ReadonlyArray<string>;
      readonly gatewayHosts: ReadonlyArray<string>;
    }) => Effect.Effect<void, ContainerOperationError>;
    readonly execStdioSpec: (input: {
      readonly threadId: ThreadId;
      readonly user: string;
      readonly workingDir: string;
      readonly env: ReadonlyArray<string>;
      readonly cmd: ReadonlyArray<string>;
    }) => Effect.Effect<ExecStdioSpec, ContainerEngineUnavailable>;
  }
>()("noli/containers/ContainerBroker") {}

const toTaintReason = (raw: string | undefined): ContainerTaintReason | undefined => {
  if (raw === "port_squat" || raw === "version_mismatch" || raw === "bridge_error") return raw;
  return undefined;
};

const signalChild = (
  proc: NodeChildProcess.ChildProcess,
  sig: NodeJS.Signals,
): Effect.Effect<void> =>
  Effect.sync(() => {
    try {
      proc.kill(sig);
    } catch {
      // Child already exited.
    }
  });

const awaitExitWithin = (exited: Promise<void>, timeout: Duration.Input): Effect.Effect<boolean> =>
  Effect.promise(() => exited).pipe(Effect.timeoutOption(timeout), Effect.map(Option.isSome));

const sendControlRpc = (
  socketAddress: string,
  request: BrokerControlRequest,
): Promise<BrokerControlResponse> =>
  new Promise((resolve, reject) => {
    const conn = NodeNet.createConnection(socketAddress);
    let settled = false;
    let buffer = "";
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      conn.destroy();
      fn();
    };
    conn.setTimeout(RPC_TIMEOUT_MS, () =>
      finish(() => reject(new Error(`broker RPC ${request.op} timed out`))),
    );
    conn.once("error", (err) => finish(() => reject(err)));
    conn.once("connect", () => {
      conn.write(`${JSON.stringify(request)}\n`);
    });
    conn.on("data", (chunk: Buffer) => {
      buffer += chunk.toString("utf8");
      const newline = buffer.indexOf("\n");
      if (newline < 0) return;
      const line = buffer.slice(0, newline);
      try {
        const parsed = JSON.parse(line) as BrokerControlResponse;
        finish(() => resolve(parsed));
      } catch (err) {
        finish(() => reject(err));
      }
    });
    conn.once("close", () =>
      finish(() => reject(new Error(`broker closed connection before ${request.op} response`))),
    );
  });

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const paths = yield* ContainerPaths.ContainerPaths;
  const env = yield* HostProcess.Environment;
  const platform = yield* HostProcess.Platform;
  const startupLock = Semaphore.makeUnsafe(1);

  let child: NodeChildProcess.ChildProcess | null = null;
  let childExit: Promise<void> | null = null;
  let activeDockerEndpoint: string | null = null;

  // Wait for the previous broker to exit before spawning a replacement so its deferred
  // `os.Remove(controlSocket)` cannot unlink the new broker's socket.
  const stopChildAndWait = Effect.fnUntraced(function* () {
    const current = child;
    const exited = childExit;
    child = null;
    childExit = null;
    activeDockerEndpoint = null;
    if (current === null) return;
    if (current.exitCode === null && current.signalCode === null) {
      current.stdin?.end();
      yield* signalChild(current, "SIGTERM");
    }
    if (exited === null) return;
    const stopped = yield* awaitExitWithin(exited, STOP_GRACE);
    if (!stopped && current.exitCode === null && current.signalCode === null) {
      yield* signalChild(current, "SIGKILL");
      yield* awaitExitWithin(exited, STOP_KILL_WAIT);
    }
  });

  yield* Effect.addFinalizer(() => stopChildAndWait());

  const resolveBrokerBinary = Effect.fnUntraced(function* () {
    const exeName = platform === "win32" ? "noli-container-broker.exe" : "noli-container-broker";
    const accessMode = platform === "win32" ? NodeFS.constants.F_OK : NodeFS.constants.X_OK;
    const candidates = [
      env.NOLI_CONTAINER_BROKER_BIN?.trim(),
      config.meshHelperPath
        ? NodePath.join(NodePath.dirname(config.meshHelperPath), exeName)
        : undefined,
      NodePath.join(config.stateDir, "bin", exeName),
      NodePath.resolve(import.meta.dirname, "../../../containers/staged", exeName),
      NodePath.resolve(import.meta.dirname, "../../../../containers/staged", exeName),
    ].filter((value): value is string => Boolean(value));

    for (const candidate of candidates) {
      const ok = yield* Effect.promise(() =>
        NodeFSP.stat(candidate)
          .then((st) =>
            st.isFile() ? NodeFSP.access(candidate, accessMode).then(() => true) : false,
          )
          .catch(() => false),
      );
      if (ok) return candidate;
    }
    return yield* new ContainerEngineUnavailable({
      reason:
        "Executable noli-container-broker binary was not found. Run `node containers/stage-broker.ts` (or set NOLI_CONTAINER_BROKER_BIN).",
    });
  });

  const rpc = Effect.fnUntraced(function* (request: BrokerControlRequest) {
    const address = yield* meshEndpointAddress(paths.controlSocketPath).pipe(
      Effect.mapError(
        (err) =>
          new ContainerOperationError({
            operation: request.op,
            detail: err.message,
          }),
      ),
    );
    return yield* Effect.tryPromise({
      try: () => sendControlRpc(address, request),
      catch: (cause) =>
        new ContainerOperationError({
          operation: request.op,
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const ensureRunning = Effect.fn("ContainerBroker.ensureRunning")(function* (
    dockerEndpoint: string,
  ) {
    const binPath = yield* resolveBrokerBinary();
    return yield* startupLock.withPermits(1)(
      Effect.gen(function* () {
        if (child !== null && child.exitCode === null && activeDockerEndpoint === dockerEndpoint) {
          const pinged = yield* rpc({ op: "ping" }).pipe(Effect.orElseSucceed(() => null));
          if (pinged?.ok === true) return binPath;
          yield* stopChildAndWait();
        } else if (child !== null) {
          yield* stopChildAndWait();
        }

        const ingressAddr = yield* meshEndpointAddress(paths.ingressSocketPath).pipe(
          Effect.orElseSucceed(() => paths.ingressSocketPath),
        );
        const proc = NodeChildProcess.spawn(
          binPath,
          [
            "serve",
            "--control",
            paths.controlSocketPath,
            "--ingress",
            ingressAddr,
            "--docker",
            dockerEndpoint,
          ],
          {
            cwd: paths.stateDir,
            stdio: ["pipe", "ignore", "pipe"],
            windowsHide: true,
          },
        );
        let stderrTail = "";
        const spawnState: { error: Error | null } = { error: null };
        let resolveExit!: () => void;
        const exitPromise = new Promise<void>((resolve) => {
          resolveExit = resolve;
        });
        proc.stderr?.on("data", (chunk: Buffer) => {
          stderrTail = (stderrTail + chunk.toString("utf8")).slice(-2048);
        });
        proc.once("error", (err) => {
          spawnState.error = err;
          if (child === proc) {
            child = null;
            childExit = null;
            activeDockerEndpoint = null;
          }
          resolveExit();
        });
        proc.once("exit", () => {
          if (child === proc) {
            child = null;
            childExit = null;
            activeDockerEndpoint = null;
          }
          resolveExit();
        });
        child = proc;
        childExit = exitPromise;
        activeDockerEndpoint = dockerEndpoint;

        const deadline = (yield* Clock.currentTimeMillis) + STARTUP_WAIT_MS;
        while ((yield* Clock.currentTimeMillis) < deadline) {
          if (spawnState.error !== null) {
            yield* stopChildAndWait();
            return yield* new ContainerEngineUnavailable({
              reason: `Failed to spawn noli-container-broker: ${spawnState.error.message}`,
            });
          }
          if (proc.exitCode !== null) {
            yield* stopChildAndWait();
            return yield* new ContainerEngineUnavailable({
              reason: `noli-container-broker exited during startup (code ${proc.exitCode}): ${stderrTail.trim()}`,
            });
          }
          const pong = yield* rpc({ op: "ping" }).pipe(Effect.orElseSucceed(() => null));
          if (pong?.ok === true) return binPath;
          yield* Effect.sleep("50 millis");
        }
        yield* stopChildAndWait();
        return yield* new ContainerEngineUnavailable({
          reason: `Timed out waiting for noli-container-broker control socket (${stderrTail.trim()}).`,
        });
      }),
    );
  });

  const prepareCA = Effect.fn("ContainerBroker.prepareCA")(function* (
    dockerEndpoint: string,
    threadId: ThreadId,
    generation: number,
  ) {
    yield* ensureRunning(dockerEndpoint);
    const resp = yield* rpc({ op: "prepare_ca", thread_id: threadId, generation });
    if (!resp.ok || !resp.ca_pem) {
      return yield* new ContainerOperationError({
        operation: "prepareCA",
        detail: resp.error ?? "broker returned empty CA certificate",
      });
    }
    return resp.ca_pem;
  });

  const attach = Effect.fn("ContainerBroker.attach")(function* (input: BrokerAttachInput) {
    yield* ensureRunning(input.dockerEndpoint);
    const resp = yield* rpc({
      op: "attach",
      thread_id: input.threadId,
      container_id: input.containerId,
      generation: input.generation,
      bridge_user: input.bridgeUser,
      allowed_hosts: input.allowedHosts,
      gateway_hosts: input.gatewayHosts,
    });
    return {
      ok: resp.ok,
      caPem: resp.ca_pem,
      bridgeVersion: resp.bridge_version,
      tainted: resp.tainted === true,
      taintReason: toTaintReason(resp.taint_reason ?? resp.error_code),
      error: resp.error,
    } satisfies BrokerAttachResult;
  });

  const detach = Effect.fn("ContainerBroker.detach")(function* (threadId: ThreadId) {
    if (child === null || child.exitCode !== null) return;
    yield* rpc({ op: "detach", thread_id: threadId }).pipe(Effect.ignore);
  });

  const updatePolicy = Effect.fn("ContainerBroker.updatePolicy")(function* (input: {
    readonly threadId: ThreadId;
    readonly allowedHosts: ReadonlyArray<string>;
    readonly gatewayHosts: ReadonlyArray<string>;
  }) {
    if (child === null || child.exitCode !== null) return;
    const resp = yield* rpc({
      op: "update_policy",
      thread_id: input.threadId,
      allowed_hosts: input.allowedHosts,
      gateway_hosts: input.gatewayHosts,
    });
    if (!resp.ok) {
      return yield* new ContainerOperationError({
        operation: "updatePolicy",
        detail: resp.error ?? "failed to update container egress policy",
      });
    }
  });

  const execStdioSpec = Effect.fn("ContainerBroker.execStdioSpec")(function* (input: {
    readonly threadId: ThreadId;
    readonly user: string;
    readonly workingDir: string;
    readonly env: ReadonlyArray<string>;
    readonly cmd: ReadonlyArray<string>;
  }) {
    const brokerBin = yield* resolveBrokerBinary();
    return buildExecStdioSpec({
      brokerBin,
      controlSocketPath: paths.controlSocketPath,
      ...input,
    });
  });

  return ContainerBroker.of({
    ensureRunning,
    prepareCA,
    attach,
    detach,
    updatePolicy,
    execStdioSpec,
  });
});

export const layer = Layer.effect(ContainerBroker, make);

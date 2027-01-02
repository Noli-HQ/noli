/** What a Codex session needs to know about the container its app-server runs in, if any. */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerConfinementError } from "@noli/contracts/containers";
import type { McpProviderSessionConfig } from "@noli/provider-core/server/mcpSession";
import * as ProviderAdapter from "@noli/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ContainerCodexLaunch from "../../containers/ContainerCodexLaunch.ts";
import * as ContainerExit from "../../containers/ContainerExit.ts";
import { CONTAINER_WORKSPACE } from "../../containers/containerHarnessEnv.ts";
import * as ContainerTarget from "../../containers/ContainerTarget.ts";
import { CODEX_DRIVER_KIND } from "./CodexAdapterSupport.ts";

type RuntimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy;

/**
 * The run's policy as the container sees it: its one workspace, without the host's folders or the
 * workspace's variables, which can hold a token. The container is the sandbox, so Codex starts no
 * second one; who approves what stays as it was.
 */
export const containedRuntimePolicy = (policy: RuntimePolicy): RuntimePolicy => ({
  runtimeMode: policy.runtimeMode,
  interactionMode: policy.interactionMode,
  cwd: CONTAINER_WORKSPACE,
  ...(policy.approvalPolicy === undefined ? {} : { approvalPolicy: policy.approvalPolicy }),
  ...(policy.maxRuntimeMode === undefined ? {} : { maxRuntimeMode: policy.maxRuntimeMode }),
  sandboxPolicy: { type: "externalSandbox", networkAccess: "enabled" },
});

/** Noli's own server over the bridge. The user's servers and the host's browser stay out. */
export const containedMcpSession = (
  session: McpProviderSessionConfig,
  endpoint: string,
): McpProviderSessionConfig => {
  const { relayCommands: _relay, agentDeviceEnvironment: _device, tools, ...rest } = session;
  return {
    ...rest,
    endpoint,
    browserToolsAvailable: false,
    capabilities: new Set(),
    ...(tools === undefined ? {} : { tools: { ...tools, servers: [] } }),
  };
};

const refusal = (threadId: ThreadId, reason: string) =>
  new ContainerConfinementError({
    code: "confinement_escalation",
    reason: `Cannot run thread ${threadId} in this Codex session: ${reason}`,
  });

/** The container services, where the server has them. A server without them runs Host threads only. */
export const makeCodexContainers = Effect.gen(function* () {
  const launches = yield* Effect.serviceOption(ContainerCodexLaunch.ContainerCodexLaunch);
  const targets = yield* Effect.serviceOption(ContainerTarget.ContainerTarget);
  const exits = yield* Effect.serviceOption(ContainerExit.ContainerExit);

  /** Null for a Host thread; never the host for any other. */
  const prepare = Effect.fn("CodexContainers.prepare")(function* (
    input: Parameters<ContainerCodexLaunch.ContainerCodexLaunch["Service"]["prepare"]>[0],
  ) {
    if (Option.isSome(launches)) return yield* launches.value.prepare(input);
    if (Option.isNone(targets)) return null;
    const target = yield* targets.value.resolveThread(input.threadId);
    if (target.target === "host") return null;
    return yield* refusal(input.threadId, "container threads are not available on this server.");
  });

  /**
   * One Host app-server serves every Host thread of an account, so each thread is checked again as
   * it arrives: a container's thread must not land on the host, nor in another thread's container.
   */
  const admit = Effect.fn("CodexContainers.admit")(function* (
    container: ContainerCodexLaunch.PreparedContainerCodexLaunch | null,
    threadId: ThreadId,
  ) {
    if (Option.isSome(targets)) {
      const target = yield* targets.value.resolveThread(threadId);
      const belongs =
        container === null
          ? target.target === "host"
          : target.target === "container" && target.ownerThreadId === container.threadId;
      if (!belongs) {
        return yield* new ProviderAdapter.ProviderAdapterEnsureThreadError({
          driver: CODEX_DRIVER_KIND,
          threadId,
          cause: refusal(
            threadId,
            container === null
              ? "it runs on the host and the thread does not."
              : "it runs in another thread's container.",
          ),
        });
      }
    }
    if (container !== null) yield* container.bindGateway;
  });

  /** Why a contained session failed, when its container did and the provider did not. */
  const exitReason = (
    container: ContainerCodexLaunch.PreparedContainerCodexLaunch | null,
    text?: string,
  ): Effect.Effect<ContainerExit.ContainerExitReason | null> =>
    container === null
      ? Effect.succeed(null)
      : Option.isNone(exits)
        ? Effect.succeed(ContainerExit.containerFailureInText(text) ?? null)
        : exits.value.classify({
            threadId: container.threadId,
            generation: container.generation,
            text,
          });

  return { prepare, admit, exitReason };
});

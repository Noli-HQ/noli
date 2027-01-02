import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ContainerApprovals from "../../../containers/ContainerApprovals.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { ContainersToolkit } from "./tools.ts";

const requireConfinedCaller = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.confinement !== "container" || scope.thread === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message:
        "Container access request tools are only available inside confined container threads.",
    });
  }
  const approvals = yield* Effect.serviceOption(ContainerApprovals.ContainerApprovals);
  if (Option.isNone(approvals)) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "Container approval service is unavailable on this server.",
    });
  }
  return { threadId: scope.thread.threadId, approvals: approvals.value };
});

const handlers = {
  container_request_site: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { threadId, approvals } = yield* requireConfinedCaller;
      const outcome = yield* approvals.requestSite({
        threadId,
        host: input.host,
        port: input.port,
        reason: input.reason,
      });
      return {
        status: outcome.status,
        ...("requestId" in outcome ? { requestId: outcome.requestId } : {}),
        ...("answer" in outcome ? { answer: outcome.answer } : {}),
        message: outcome.message,
      };
    }),
  ),
  container_request_folder: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { threadId, approvals } = yield* requireConfinedCaller;
      const outcome = yield* approvals.requestFolder({
        threadId,
        path: input.path,
        mode: input.mode,
        reason: input.reason,
      });
      return {
        status: outcome.status,
        ...("requestId" in outcome ? { requestId: outcome.requestId } : {}),
        ...("answer" in outcome ? { answer: outcome.answer } : {}),
        message: outcome.message,
      };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof ContainersToolkit.tools>;

export const layer = McpToolAccess.toLayer(ContainersToolkit, handlers);

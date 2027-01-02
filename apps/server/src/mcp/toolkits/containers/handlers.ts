import { CommandId } from "@noli/contracts/baseSchemas";
import type { ContainerC2CConnection, ContainerError } from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ContainerApprovals from "../../../containers/ContainerApprovals.ts";
import * as ContainerConnections from "../../../containers/ContainerConnections.ts";
import * as ContainerStore from "../../../containers/ContainerStore.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { ContainersToolkit } from "./tools.ts";

const summarizeConnection = (connection: ContainerC2CConnection) => ({
  id: connection.id,
  direction: connection.direction,
  targetEnvironmentId: connection.targetEnvironmentId,
  targetThreadId: connection.targetThreadId,
  targetPort: connection.targetPort,
  localPort: connection.localPort,
  desiredState: connection.desiredState,
  installedState: connection.installedState,
  expiresAt: connection.expiresAt,
});

const mapContainerError = (error: ContainerError): OrchestratorMcpFailure =>
  error._tag === "ContainerConfinementError"
    ? new OrchestratorMcpFailure({
        code:
          error.code === "reserved_port" ||
          error.code === "lease_exceeds_maximum" ||
          error.code === "connection_conflict"
            ? "invalid_request"
            : "capability_denied",
        message: error.reason,
      })
    : new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: error.message,
      });

const requireConfinedThread = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  if (scope.confinement !== "container" || scope.thread === undefined) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Container tools are only available inside confined container threads.",
    });
  }
  return scope.thread.threadId;
});

const requireConfinedApprovals = Effect.gen(function* () {
  const threadId = yield* requireConfinedThread;
  const approvals = yield* Effect.serviceOption(ContainerApprovals.ContainerApprovals);
  if (Option.isNone(approvals)) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "Container approval service is unavailable on this server.",
    });
  }
  return { threadId, approvals: approvals.value };
});

const requireConfinedConnections = Effect.gen(function* () {
  const threadId = yield* requireConfinedThread;
  const connections = yield* Effect.serviceOption(ContainerConnections.ContainerConnections);
  if (Option.isNone(connections)) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "Container connections service is unavailable on this server.",
    });
  }
  return { threadId, connections: connections.value };
});

const handlers = {
  container_request_site: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { threadId, approvals } = yield* requireConfinedApprovals;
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
      const { threadId, approvals } = yield* requireConfinedApprovals;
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
  container_status: McpToolAccess.readsAsCaller(() =>
    Effect.gen(function* () {
      const threadId = yield* requireConfinedThread;
      const store = yield* Effect.serviceOption(ContainerStore.ContainerStore);
      if (Option.isNone(store)) {
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "Container state is unavailable on this server.",
        });
      }
      const record = yield* store.value.get(threadId).pipe(Effect.mapError(mapContainerError));
      if (record === null || record.executionTarget !== "container") {
        return yield* new OrchestratorMcpFailure({
          code: "thread_not_found",
          message: `No active container record exists for thread ${threadId}.`,
        });
      }
      const connections = yield* Effect.serviceOption(ContainerConnections.ContainerConnections);
      const listed = Option.isSome(connections)
        ? yield* connections.value
            .listConnections({ threadId })
            .pipe(Effect.mapError(mapContainerError))
        : { connections: [] };
      const ownConnections = listed.connections.filter(
        (connection) =>
          connection.sourceThreadId === threadId && connection.direction !== "inbound",
      );
      return {
        threadId,
        state: record.actualState,
        generation: record.generation,
        workspaceMode: record.workspaceMode,
        connections: ownConnections.map(summarizeConnection),
      };
    }),
  ),
  container_request_connection: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { threadId, connections } = yield* requireConfinedConnections;
      const now = yield* Clock.currentTimeMillis;
      const commandId = CommandId.make(
        `mcp:c2c:${threadId}:${input.targetEnvironmentId ?? "local"}:${input.targetThreadId}:${input.targetPort}:${now}`,
      );
      const outcome = yield* connections
        .requestConnection(
          {
            commandId,
            sourceThreadId: threadId,
            ...(input.targetEnvironmentId === undefined
              ? {}
              : { targetEnvironmentId: input.targetEnvironmentId }),
            targetThreadId: input.targetThreadId,
            targetPort: input.targetPort,
            ...(input.ttlMs === undefined ? {} : { ttlMs: input.ttlMs }),
            reason: input.reason,
          },
          { waitForApproval: true },
        )
        .pipe(Effect.mapError(mapContainerError));
      if (outcome.status === "declined") {
        return {
          status: "declined" as const,
          ...(outcome.requestId === undefined ? {} : { requestId: outcome.requestId }),
          message:
            outcome.message ??
            "The user declined this container connection request. Tell them and stop; do not retry.",
        };
      }
      if (outcome.status === "refused") {
        return {
          status: "refused" as const,
          ...(outcome.requestId === undefined ? {} : { requestId: outcome.requestId }),
          message: outcome.message ?? "This container connection request was refused.",
        };
      }
      if (outcome.status === "pending_approval") {
        return {
          status: "pending" as const,
          ...(outcome.requestId === undefined ? {} : { requestId: outcome.requestId }),
          message:
            "Waiting for the user to approve or decline this container connection in this thread. Tell the user what is needed and stop until they answer.",
        };
      }
      const connection =
        outcome.connection === undefined ? undefined : summarizeConnection(outcome.connection);
      return {
        status: "approved" as const,
        ...(outcome.requestId === undefined ? {} : { requestId: outcome.requestId }),
        ...(connection === undefined ? {} : { connection }),
        message:
          connection?.localPort != null
            ? `Connection approved and listening on 127.0.0.1:${connection.localPort}.`
            : "Connection approved and installation is in progress. Check container_connection_status for the assigned localPort.",
      };
    }),
  ),
  container_connection_status: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { threadId, connections } = yield* requireConfinedConnections;
      if (input.requestId !== undefined) {
        const outcome = yield* connections
          .getRequestOutcome({ threadId, requestId: input.requestId })
          .pipe(Effect.mapError(mapContainerError));
        return {
          status: outcome.status,
          requestId: outcome.requestId,
          ...(outcome.status === "approved"
            ? { connection: summarizeConnection(outcome.connection) }
            : {}),
          connections: [],
        };
      }
      const listed = yield* connections
        .listConnections({ threadId })
        .pipe(Effect.mapError(mapContainerError));
      const ownConnections = listed.connections.filter(
        (connection) =>
          connection.sourceThreadId === threadId && connection.direction !== "inbound",
      );
      return {
        status: "listed" as const,
        connections: ownConnections.map(summarizeConnection),
      };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof ContainersToolkit.tools>;

export const layer = McpToolAccess.toLayer(ContainersToolkit, handlers);

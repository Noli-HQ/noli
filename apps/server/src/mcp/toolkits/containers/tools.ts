import { EnvironmentId, RuntimeRequestId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerC2CDesiredState,
  ContainerC2CDirection,
  ContainerC2CInstalledState,
  ContainerGrantMode,
  ContainerWorkspaceMode,
} from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
];

export const ContainerRequestSiteInput = Schema.Struct({
  host: Schema.String.annotate({
    description:
      "Exact hostname to allow outbound connections to (for example `registry.npmjs.org`). No wildcards, IPs, schemes, or paths.",
  }),
  port: Schema.optional(
    Schema.Literals([443, 80]).annotate({
      description: "Outbound port (443 or 80). Defaults to 443.",
    }),
  ),
  reason: Schema.String.annotate({
    description: "Short explanation shown to the user for why this site is needed.",
  }),
});

export const ContainerRequestFolderInput = Schema.Struct({
  path: Schema.String.annotate({
    description: "Absolute path of an existing host directory to mount into the container.",
  }),
  mode: ContainerGrantMode.annotate({
    description: "Requested mount access: `ro` (read-only) or `rw` (read-write).",
  }),
  reason: Schema.String.annotate({
    description: "Short explanation shown to the user for why this folder is needed.",
  }),
});

export const ContainerRequestResult = Schema.Struct({
  status: Schema.Literals(["approved", "declined", "pending", "refused"]),
  requestId: Schema.optional(Schema.String),
  answer: Schema.optional(Schema.String),
  message: Schema.String,
});

export const ContainerConnectionSummary = Schema.Struct({
  id: Schema.String,
  direction: ContainerC2CDirection,
  targetEnvironmentId: EnvironmentId,
  targetThreadId: ThreadId,
  targetPort: Schema.Int,
  localPort: Schema.NullOr(Schema.Int),
  desiredState: ContainerC2CDesiredState,
  installedState: ContainerC2CInstalledState,
  expiresAt: Schema.String,
});

export const ContainerStatusInput = Schema.Struct({});

export const ContainerStatusResult = Schema.Struct({
  threadId: ThreadId,
  state: Schema.String,
  generation: Schema.Int,
  workspaceMode: ContainerWorkspaceMode,
  connections: Schema.Array(ContainerConnectionSummary),
});

export const ContainerRequestConnectionToolInput = Schema.Struct({
  targetThreadId: ThreadId.annotate({
    description: "Exact target container thread ID to connect to.",
  }),
  targetPort: Schema.Int.annotate({
    description:
      "Target TCP port inside the target container (1-65535; reserved ports 4096, 18080, 18081, 18082 are rejected).",
  }),
  targetEnvironmentId: Schema.optional(
    EnvironmentId.annotate({
      description:
        "Paired target environment ID for cross-machine connections. Omit for a container thread on the same machine.",
    }),
  ),
  ttlMs: Schema.optional(
    Schema.Int.annotate({
      description: "Optional connection lease in milliseconds (default 1 hour, hard max 24 hours).",
    }),
  ),
  reason: Schema.String.annotate({
    description: "Short explanation shown to the user for why this connection is needed.",
  }),
});

export const ContainerRequestConnectionToolResult = Schema.Struct({
  status: Schema.Literals(["approved", "declined", "pending", "refused"]),
  requestId: Schema.optional(RuntimeRequestId),
  connection: Schema.optional(ContainerConnectionSummary),
  message: Schema.String,
});

export const ContainerConnectionStatusToolInput = Schema.Struct({
  requestId: Schema.optional(
    RuntimeRequestId.annotate({
      description:
        "Request ID returned by container_request_connection. Omit to list this container thread's current connections.",
    }),
  ),
});

export const ContainerConnectionStatusToolResult = Schema.Struct({
  status: Schema.Literals([
    "pending_approval",
    "approved",
    "declined",
    "cancelled",
    "expired",
    "not_found",
    "listed",
  ]),
  requestId: Schema.optional(RuntimeRequestId),
  connection: Schema.optional(ContainerConnectionSummary),
  connections: Schema.Array(ContainerConnectionSummary),
});

const ContainerRequestSiteTool = Tool.make("container_request_site", {
  description:
    "Ask the user in this thread to allow this container to reach an external website or registry (port 443 or 80) after a network request was blocked. Waits up to 50 seconds for an answer; if the user has not answered yet, returns `pending`. If the user declines or it is still pending, tell them and stop; do not retry, switch registries, or work around the block.",
  parameters: ContainerRequestSiteInput,
  success: ContainerRequestResult,
  failure: OrchestratorMcpFailure,
  dependencies,
})
  .annotate(Tool.Title, "Request outbound site access")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.confinedThreadsOnly);

const ContainerRequestFolderTool = Tool.make("container_request_folder", {
  description:
    "Ask the user in this thread to share an existing host folder (`ro` or `rw`) with this container. Waits up to 50 seconds for an answer; if approved, the folder mounts on the next container restart. If the user declines or it is still pending, tell them and stop; do not try to reach host files another way.",
  parameters: ContainerRequestFolderInput,
  success: ContainerRequestResult,
  failure: OrchestratorMcpFailure,
  dependencies,
})
  .annotate(Tool.Title, "Request shared host folder")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.confinedThreadsOnly);

const ContainerStatusTool = Tool.make("container_status", {
  description:
    "Read this container thread's runtime state, generation, workspace mode, and active container-to-container connections. Always scoped to the calling container thread.",
  parameters: ContainerStatusInput,
  success: ContainerStatusResult,
  failure: OrchestratorMcpFailure,
  dependencies,
})
  .annotate(Tool.Title, "Read container status")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.confinedThreadsOnly);

const ContainerRequestConnectionTool = Tool.make("container_request_connection", {
  description:
    "Ask the user in this thread to approve a directional TCP connection from this container to a specific port on another container thread (same machine or paired environment). Always requires human approval; never accepts host addresses or reserved ports (4096, 18080-18082). Waits up to 50 seconds; if the user declines or has not answered yet, tell them and stop.",
  parameters: ContainerRequestConnectionToolInput,
  success: ContainerRequestConnectionToolResult,
  failure: OrchestratorMcpFailure,
  dependencies,
})
  .annotate(Tool.Title, "Request container connection")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.confinedThreadsOnly);

const ContainerConnectionStatusTool = Tool.make("container_connection_status", {
  description:
    "Read the outcome of a connection request started by container_request_connection (including the assigned loopback localPort once installed) or list active connections for this container thread.",
  parameters: ContainerConnectionStatusToolInput,
  success: ContainerConnectionStatusToolResult,
  failure: OrchestratorMcpFailure,
  dependencies,
})
  .annotate(Tool.Title, "Read container connection status")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.confinedThreadsOnly);

export const ContainersToolkit = Toolkit.make(
  ContainerRequestSiteTool,
  ContainerRequestFolderTool,
  ContainerStatusTool,
  ContainerRequestConnectionTool,
  ContainerConnectionStatusTool,
);

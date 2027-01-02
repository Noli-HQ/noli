import { ContainerGrantMode } from "@noli/contracts/containers";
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

export const ContainersToolkit = Toolkit.make(ContainerRequestSiteTool, ContainerRequestFolderTool);

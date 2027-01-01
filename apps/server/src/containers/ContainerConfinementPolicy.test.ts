import { describe, expect, it } from "@effect/vitest";
import { CONTAINER_ENGINE_UNAVAILABLE_PREFIX } from "@noli/contracts/containers";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import { claudeFailureReason } from "../orchestration-v2/Adapters/claudeFailureReason.ts";
import { fallbackTriggered } from "../orchestration-v2/FallbackPlan.ts";
import { buildContainerClaudeEnv } from "./ContainerClaudeLaunch.ts";
import {
  assertMcpToolAllowedForConfinement,
  assertPeerSupportsConfinement,
  CONTAINER_M1_ALLOWED_MCP_TOOLS,
  isMcpToolAllowedForConfinement,
  resolveMonotonicExecutionTarget,
} from "./ContainerConfinementPolicy.ts";

describe("ContainerConfinementPolicy", () => {
  it.effect.each([
    "docker_list",
    "docker_inspect",
    "docker_remove",
    "noli_project_create",
    "noli_project_update",
    "noli_project_delete",
    "noli_project_clone",
    "noli_mcp_server_update",
    "noli_environment_preferences_update",
    "noli_theme_set",
    "schedule_task",
    "delete_scheduled_task",
    "run_scheduled_task_now",
    "noli_workflow",
    "noli_workflow_stop",
    "delegate_task",
    "create_threads",
    "noli_thread_launch",
    "noli_thread_import",
    "noli_thread_send",
    "noli_thread_handoff",
    "noli_thread_transfer",
    "noli_thread_configure",
    "preview_open",
    "device_open",
    "request_secret",
    "noli_attachment_prepare_upload",
    "html_preview",
    "noli_worktree_status",
    "pull_request_create",
    "unknown_future_upstream_tool",
  ])("default-denies %s for confined container threads", (toolName) =>
    Effect.gen(function* () {
      expect(isMcpToolAllowedForConfinement("container", toolName)).toBe(false);
      expect(isMcpToolAllowedForConfinement(undefined, toolName)).toBe(true);
      const exit = yield* Effect.exit(assertMcpToolAllowedForConfinement("container", toolName));
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  );

  it("permits only the explicit M1 read and self-thread allowlist", () => {
    for (const allowed of CONTAINER_M1_ALLOWED_MCP_TOOLS) {
      expect(isMcpToolAllowedForConfinement("container", allowed)).toBe(true);
    }
  });

  it.effect("enforces monotonic confinement (never relaxes container -> host)", () =>
    Effect.gen(function* () {
      const escalation = yield* Effect.exit(resolveMonotonicExecutionTarget("container", "host"));
      expect(Exit.isFailure(escalation)).toBe(true);

      expect(yield* resolveMonotonicExecutionTarget("container", undefined)).toBe("container");
      expect(yield* resolveMonotonicExecutionTarget("container", "container")).toBe("container");
      expect(yield* resolveMonotonicExecutionTarget(undefined, "container")).toBe("container");
      expect(yield* resolveMonotonicExecutionTarget(undefined, undefined)).toBe("host");
    }),
  );

  it.effect("fails closed when a confined call targets a peer without container support", () =>
    Effect.gen(function* () {
      const blocked = yield* Effect.exit(assertPeerSupportsConfinement("container", false));
      expect(Exit.isFailure(blocked)).toBe(true);

      const allowed = yield* Effect.exit(assertPeerSupportsConfinement("container", true));
      expect(Exit.isSuccess(allowed)).toBe(true);
    }),
  );

  it("classifies ContainerEngineUnavailable as non-fallback so confined threads never move to host", () => {
    const reason = claudeFailureReason({
      status: null,
      result: `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} No local Docker engine was found.`,
    });
    expect(reason).toBe("other");
    expect(
      fallbackTriggered(reason!, {
        switchWhen: { unavailable: true, overloaded: true, limitReached: true },
        onUsageLimit: "move",
      }),
    ).toBe(false);
  });

  it("scrubs real secrets and ANTHROPIC_BASE_URL from container Claude env while preserving OAuth metadata", () => {
    const oauthEnv = buildContainerClaudeEnv(
      {
        CLAUDE_CODE_OAUTH_TOKEN: "real-secret-oauth-access-token",
        ANTHROPIC_API_KEY: "sk-ant-real-secret-key",
        ANTHROPIC_BASE_URL: "https://custom.invalid",
        CLAUDE_CODE_OAUTH_SCOPES: "user:inference user:profile",
        CLAUDE_CODE_SUBSCRIPTION_TYPE: "max",
        CLAUDE_CODE_RATE_LIMIT_TIER: "default_claude_max_20x",
        CLAUDE_CODE_ORGANIZATION_UUID: "11111111-1111-4111-8111-111111111111",
        CLAUDE_CODE_ACCOUNT_UUID: "22222222-2222-4222-8222-222222222222",
      },
      "oauth",
    );
    expect(oauthEnv.CLAUDE_CODE_OAUTH_TOKEN).not.toBe("real-secret-oauth-access-token");
    expect(oauthEnv.ANTHROPIC_API_KEY).toBeUndefined();
    expect(oauthEnv.ANTHROPIC_BASE_URL).toBeUndefined();
    expect(oauthEnv.CLAUDE_CODE_OAUTH_SCOPES).toBe("user:inference user:profile");
    expect(oauthEnv.CLAUDE_CODE_SUBSCRIPTION_TYPE).toBe("max");
    expect(oauthEnv.HTTPS_PROXY).toBe("http://127.0.0.1:18080");
    expect(oauthEnv.SSL_CERT_FILE).toBe("/noli/ca/combined.crt");
    expect(oauthEnv.NODE_EXTRA_CA_CERTS).toBe("/noli/ca/ca.pem");

    const apiKeyEnv = buildContainerClaudeEnv(
      {
        ANTHROPIC_API_KEY: "sk-ant-real-secret-key",
        ANTHROPIC_BASE_URL: "https://custom.invalid",
      },
      "api_key",
    );
    expect(apiKeyEnv.ANTHROPIC_API_KEY).not.toBe("sk-ant-real-secret-key");
    expect(apiKeyEnv.CLAUDE_CODE_OAUTH_TOKEN).toBeUndefined();
    expect(apiKeyEnv.ANTHROPIC_BASE_URL).toBeUndefined();
  });
});

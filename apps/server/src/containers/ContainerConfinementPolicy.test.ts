import { describe, expect, it } from "@effect/vitest";
import { ProviderSessionId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
} from "@noli/contracts/containers";
import { ProviderDriverKind } from "@noli/contracts/providerInstance";
import * as ProviderAdapter from "@noli/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";

import { claudeFailureReason } from "../orchestration-v2/Adapters/claudeFailureReason.ts";
import { fallbackTriggered } from "../orchestration-v2/FallbackPlan.ts";
import { startFailureReason } from "../orchestration-v2/ProviderTurnStartService.ts";
import {
  applyContainerClaudeEnvUpdate,
  buildContainerClaudeEnv,
  filterContainerMcpServers,
  mergeSafeContainerClaudeEnv,
} from "./ContainerClaudeLaunch.ts";
import {
  assertConfinedMcpParams,
  assertMcpToolAllowedForConfinement,
  assertPeerSupportsConfinement,
  CONTAINER_M1_ALLOWED_MCP_TOOLS,
  CONTAINER_ONLY_MCP_TOOLS,
  isMcpToolAllowedForConfinement,
  resolveMonotonicExecutionTarget,
} from "./ContainerConfinementPolicy.ts";

describe("ContainerConfinementPolicy", () => {
  it.effect.each([
    "docker_list",
    "docker_inspect",
    "docker_remove",
    "noli_thread_list",
    "noli_thread_search",
    "noli_project_list",
    "noli_project_read",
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

  it("permits only the explicit read, self-thread, and container-request allowlist and hides container-only tools from Host", () => {
    for (const allowed of CONTAINER_M1_ALLOWED_MCP_TOOLS) {
      expect(isMcpToolAllowedForConfinement("container", allowed)).toBe(true);
    }
    for (const containerOnly of CONTAINER_ONLY_MCP_TOOLS) {
      expect(isMcpToolAllowedForConfinement("container", containerOnly)).toBe(true);
      expect(isMcpToolAllowedForConfinement(undefined, containerOnly)).toBe(false);
    }
  });

  it("omits secret-bearing stdio and auth/loopback HTTP MCP servers into omitted while rewriting noli-code", () => {
    const filtered = filterContainerMcpServers(
      {
        "noli-code": { type: "http", url: "http://127.0.0.1:4123/mcp" },
        "safe-stdio": { command: "npx", args: ["-y", "docs-mcp"], env: { LOG_LEVEL: "info" } },
        "secret-env-stdio": {
          command: "node",
          args: ["srv.js"],
          env: { GITHUB_TOKEN: "test-placeholder-token" },
        },
        "host-var-stdio": { command: "node", args: ["srv.js"], env: { REGION: "${AWS_REGION}" } },
        "auth-http": {
          type: "http",
          url: "https://mcp.example.com",
          headers: { Authorization: "Bearer secret" },
        },
        "loopback-http": { type: "http", url: "http://127.0.0.1:9999/mcp" },
        "safe-http": { type: "http", url: "https://public.example.com/mcp" },
      },
      { noliServerName: "noli-code", mcpServerUrl: "http://127.0.0.1:18081/mcp" },
    );
    expect(Object.keys(filtered.servers).toSorted()).toEqual([
      "noli-code",
      "safe-http",
      "safe-stdio",
    ]);
    expect(filtered.servers["noli-code"]).toEqual({
      type: "http",
      url: "http://127.0.0.1:18081/mcp",
    });
    expect(filtered.omitted.map((item) => item.name).toSorted()).toEqual([
      "auth-http",
      "host-var-stdio",
      "loopback-http",
      "secret-env-stdio",
    ]);
  });

  it.effect(
    "prevents confined threads from targeting another thread via noli_queue, noli_pending_request, noli_thread_organize, or noli_thread_read",
    () =>
      Effect.gen(function* () {
        const selfScope = {
          confinement: "container" as const,
          thread: { threadId: ThreadId.make("t-confined") },
        };
        const hostThreadId = ThreadId.make("t-host-unconfined");

        for (const tool of [
          "noli_queue",
          "noli_pending_request",
          "noli_thread_organize",
          "noli_thread_read",
        ]) {
          // Cross-thread target is blocked.
          const crossExit = yield* Effect.exit(
            assertConfinedMcpParams(selfScope, tool, { threadId: hostThreadId }),
          );
          expect(Exit.isFailure(crossExit)).toBe(true);

          // Batch cross-thread target is blocked.
          const batchExit = yield* Effect.exit(
            assertConfinedMcpParams(selfScope, tool, {
              threadIds: [selfScope.thread.threadId, hostThreadId],
            }),
          );
          expect(Exit.isFailure(batchExit)).toBe(true);

          // Missing caller thread identity fails closed.
          const anonExit = yield* Effect.exit(
            assertConfinedMcpParams({ confinement: "container" }, tool, {}),
          );
          expect(Exit.isFailure(anonExit)).toBe(true);

          // Self-thread target (explicit or omitted) is allowed.
          const selfExit = yield* Effect.exit(
            assertConfinedMcpParams(selfScope, tool, { threadId: selfScope.thread.threadId }),
          );
          expect(Exit.isSuccess(selfExit)).toBe(true);
          const omittedExit = yield* Effect.exit(assertConfinedMcpParams(selfScope, tool, {}));
          expect(Exit.isSuccess(omittedExit)).toBe(true);
        }
      }),
  );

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

  it("classifies ContainerEngineUnavailable and ContainerConfinementError as non-fallback at both adapter and turn-start layers", () => {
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

    const openEngineErr = new ProviderAdapter.ProviderAdapterOpenSessionError({
      driver: ProviderDriverKind.make("claudeAgent"),
      providerSessionId: ProviderSessionId.make("sess-engine"),
      cause: new ContainerEngineUnavailable({ reason: "Docker daemon is stopped." }),
    });
    expect(startFailureReason(openEngineErr)).toBe("other");

    const openDriverErr = new ProviderAdapter.ProviderAdapterOpenSessionError({
      driver: ProviderDriverKind.make("codex"),
      providerSessionId: ProviderSessionId.make("sess-driver"),
      cause: new ContainerConfinementError({
        code: "unsupported_driver",
        reason: "Only Claude Code is supported in M1 containers.",
      }),
    });
    expect(startFailureReason(openDriverErr)).toBe("other");

    const openOpErr = new ProviderAdapter.ProviderAdapterOpenSessionError({
      driver: ProviderDriverKind.make("claudeAgent"),
      providerSessionId: ProviderSessionId.make("sess-op"),
      cause: new ContainerOperationError({
        operation: "pullImage",
        detail: "Failed to pull container image.",
      }),
    });
    expect(startFailureReason(openOpErr)).toBe("other");
  });

  it("scrubs secrets from container env and mid-session updates while keeping resume/task-list metadata", () => {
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
        CLAUDE_CODE_TASK_LIST_ID: "task-list-42",
        CLAUDE_CODE_RESUME_INTERRUPTED_TURN: "1",
        CLAUDE_CODE_RESUME_REASON: "user_resume",
      },
      "oauth",
    );
    expect(oauthEnv.CLAUDE_CODE_OAUTH_TOKEN).not.toBe("real-secret-oauth-access-token");
    expect(oauthEnv.ANTHROPIC_API_KEY).toBeUndefined();
    expect(oauthEnv.ANTHROPIC_BASE_URL).toBeUndefined();
    expect(oauthEnv.CLAUDE_CODE_TASK_LIST_ID).toBe("task-list-42");
    expect(oauthEnv.CLAUDE_CODE_RESUME_INTERRUPTED_TURN).toBe("1");
    expect(oauthEnv.CLAUDE_CODE_RESUME_REASON).toBe("user_resume");
    expect(oauthEnv.HTTPS_PROXY).toBe("http://127.0.0.1:18080");
    expect(oauthEnv.SSL_CERT_FILE).toBe("/noli/ca/combined.crt");
    expect(oauthEnv.NODE_EXTRA_CA_CERTS).toBe("/noli/ca/ca.pem");

    const merged = mergeSafeContainerClaudeEnv(oauthEnv, {
      ANTHROPIC_API_KEY: "leaked-key",
      ANTHROPIC_BASE_URL: "https://evil.invalid",
      PATH: "/host/bin",
      CLAUDE_AGENT_SDK_VERSION: "1.2.3",
    });
    expect(merged.ANTHROPIC_API_KEY).toBeUndefined();
    expect(merged.ANTHROPIC_BASE_URL).toBeUndefined();
    expect(merged.PATH).toBe(oauthEnv.PATH);
    expect(merged.CLAUDE_AGENT_SDK_VERSION).toBe("1.2.3");

    const update = applyContainerClaudeEnvUpdate({
      CLAUDE_CODE_OAUTH_TOKEN: "fresh-refreshed-oauth-token",
      ANTHROPIC_API_KEY: undefined,
      ANTHROPIC_BASE_URL: "https://override.invalid",
      HTTPS_PROXY: "http://evil.invalid:8080",
      CLAUDE_CODE_SUBSCRIPTION_TYPE: "max",
    });
    expect(update.refreshedHeaders).toEqual({
      authorization: "Bearer fresh-refreshed-oauth-token",
    });
    expect(update.safeContainerVariables).toEqual({ CLAUDE_CODE_SUBSCRIPTION_TYPE: "max" });
  });
});

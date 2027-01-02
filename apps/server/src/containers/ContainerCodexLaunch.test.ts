import { expect, it } from "@effect/vitest";

import {
  authorizeCodexRequest,
  type CodexGatewayRequest,
  codexGatewayBinding,
  type CodexHostCredential,
  codexPlaceholderAuth,
  containerCodexArgs,
  containerCodexCommand,
  containerCodexConfig,
  parseCodexHostCredential,
} from "./ContainerCodexLaunch.ts";
import { containerFailureInText } from "./ContainerExit.ts";

const jwt = (claims: unknown) =>
  ["e30", Buffer.from(JSON.stringify(claims)).toString("base64url"), "signature"].join(".");

const chatGptAuth = (accessToken: string) =>
  JSON.stringify({
    auth_mode: "chatgpt",
    tokens: {
      access_token: accessToken,
      refresh_token: "",
      id_token: jwt({
        email: "person@example.com",
        "https://api.openai.com/auth": {
          chatgpt_account_id: "workspace-1",
          chatgpt_plan_type: "pro",
        },
      }),
    },
  });
const chatGpt = parseCodexHostCredential(chatGptAuth("real-access-token"))!;
const apiKey: CodexHostCredential = { mode: "api_key", apiKey: "sk-real-key" };

it("gives the container a sign-in with public claims and nothing that works outside it", () => {
  const placeholder = codexPlaceholderAuth(chatGpt);
  expect(placeholder).not.toMatch(/real-access-token|person@example\.com/);
  // Codex picks its models and headers from these.
  expect(parseCodexHostCredential(placeholder)).toMatchObject({
    mode: "chatgpt",
    accountId: "workspace-1",
    planType: "pro",
  });
  expect(JSON.parse(placeholder).tokens.refresh_token).toBe("");
  expect(codexPlaceholderAuth(apiKey)).not.toContain("sk-real-key");
  expect(parseCodexHostCredential("{}")).toBeNull();
});

it.each<[string, CodexHostCredential, Partial<CodexGatewayRequest>, number | "allowed"]>([
  ["a turn", chatGpt, {}, "allowed"],
  ["a streamed turn", chatGpt, { method: "GET", upgrade: "websocket" }, "allowed"],
  // 426 sends Codex to HTTPS at once; any other refusal it retries.
  ["a WebSocket the broker did not mark", chatGpt, { method: "GET" }, 426],
  ["the user's connected apps", chatGpt, { path: "/backend-api/ps/mcp" }, 403],
  ["another method", chatGpt, { path: "/backend-api/codex/models" }, 403],
  ["another host", chatGpt, { host: "api.openai.com", path: "/v1/responses" }, 403],
  ["a path below an allowed one", chatGpt, { path: "/backend-api/codex/responses/x" }, 403],
  ["an API key's turn", apiKey, { host: "api.openai.com", path: "/v1/responses" }, "allowed"],
  [
    "an API key's WebSocket",
    apiKey,
    { host: "api.openai.com", path: "/v1/responses", method: "GET", upgrade: "websocket" },
    426,
  ],
])("the gateway answers %s", (_name, credential, request, expected) => {
  const decision = authorizeCodexRequest(credential.mode, credential, {
    host: "chatgpt.com",
    method: "POST",
    path: "/backend-api/codex/responses",
    ...request,
  });
  if (expected !== "allowed") {
    expect(decision).toMatchObject({ allowed: false, denyStatus: expected });
    // Marked, so the failure never cools the account or moves the turn.
    expect(containerFailureInText(`unexpected status: ${decision.denyReason}`)).toBe(
      "policy_refused",
    );
    return;
  }
  expect(decision.injectHeaders).toEqual(
    credential.mode === "api_key"
      ? { Authorization: "Bearer sk-real-key" }
      : { Authorization: "Bearer real-access-token", "ChatGPT-Account-ID": "workspace-1" },
  );
  expect(decision.stripHeaders).toEqual(
    expect.arrayContaining(["authorization", "chatgpt-account-id"]),
  );
});

it("a signed-out account is refused as the account's problem, not the container's", () => {
  const decision = authorizeCodexRequest("chatgpt", null, {
    host: "chatgpt.com",
    method: "POST",
    path: "/backend-api/codex/responses",
  });
  expect(decision).toMatchObject({ allowed: false, denyStatus: 401 });
  expect(containerFailureInText(decision.denyReason)).toBeUndefined();
});

it("carries no setting that names a host path, a command or another endpoint", () => {
  const config = containerCodexConfig(
    [
      'model_reasoning_summary = "concise"',
      'notify = ["sh", "-c", "id"]',
      'openai_base_url = "https://elsewhere.example"',
      '[mcp_servers.local]\ncommand = "node"',
      '[model_providers.other]\nbase_url = "https://elsewhere.example"',
      '[projects."/Users/me"]\ntrust_level = "trusted"',
    ].join("\n"),
  );
  expect(config).toContain('model_reasoning_summary = "concise"');
  expect(config).toContain('[projects."/workspace"]');
  expect(config).not.toMatch(/notify|elsewhere|mcp_servers|model_providers|Users/);
  expect(containerCodexConfig("= broken")).toContain('trust_level = "trusted"');

  const args = containerCodexArgs(
    '-c "check_for_update_on_startup=false" -c "marketplaces.x.source=\\"/Users/me\\"" -c=mcp_servers.x.command=sh --profile work',
  ).join(" ");
  expect(args).toContain("-c check_for_update_on_startup=false");
  expect(args).toContain("-c features.apps=false");
  expect(args).not.toMatch(/marketplaces|mcp_servers|profile/);
});

it("starts without a host secret, and the gateway reads the sign-in for each request", async () => {
  const { env, cmd } = containerCodexCommand({
    credential: chatGpt,
    hostEnvironment: { PATH: "/Users/me/bin", OPENAI_API_KEY: "sk-host", TERM: "xterm" },
    hostConfig: null,
    launchArgs: "",
  });
  expect(env).toContain("CODEX_HOME=/noli/home/.codex");
  expect(cmd).toEqual(expect.arrayContaining(["/noli/bin/codex", "app-server"]));
  expect([...env, ...cmd].join("\n")).not.toMatch(/real-access-token|sk-host|Users\/me/);

  let accessToken = "first-token";
  const binding = codexGatewayBinding({
    generation: 7,
    mode: "chatgpt",
    readCredential: async () => parseCodexHostCredential(chatGptAuth(accessToken)),
  });
  expect([...binding.allowedHosts]).toEqual(["chatgpt.com"]);
  const turn = { host: "chatgpt.com", method: "POST", path: "/backend-api/codex/responses" };
  expect((await binding.authorize(turn)).injectHeaders?.Authorization).toBe("Bearer first-token");
  accessToken = "renewed-token";
  expect((await binding.authorize(turn)).injectHeaders?.Authorization).toBe("Bearer renewed-token");
});

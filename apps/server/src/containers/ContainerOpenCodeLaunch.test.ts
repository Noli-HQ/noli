// oxlint-disable effecttsgo/node-builtin-import -- drives local Unix sockets and HTTP servers to verify dial_local transport, /authorize-model ingress, and opencode overlay staging.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import { AccountId, type AccountRecord } from "@noli/contracts/accounts";
import type { ResolvedMcpServer } from "@noli/contracts/agentTools";
import { ProjectId, ProviderSessionId, ThreadId } from "@noli/contracts/baseSchemas";
import { DEFAULT_CONTAINER_POLICY, type ContainerRecord } from "@noli/contracts/containers";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import { computeModelEndpointFingerprint } from "@noli/shared/containerPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import * as OpenCode2Adapter from "@noli/provider-opencode/server/v2/adapter";
import * as OpenCode2Client from "@noli/provider-opencode/server/v2/OpenCode2Client";
import * as OpenCode2Server from "@noli/provider-opencode/server/v2/OpenCode2Server";
import * as OpenCodeRuntime from "@noli/provider-opencode/server/OpenCodeRuntime";
import * as OpenCodeServerLedger from "@noli/provider-opencode/server/OpenCodeServerLedger";
import * as IdAllocator from "@noli/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@noli/provider-core/server/McpProviderSessions";
import * as TestProviderHost from "@noli/provider-testing/TestProviderHost";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import * as AccountStore from "../accounts/AccountStore.ts";
import { linuxHarnessArch } from "../managedTools/linuxHarness.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import { containerFailureInText } from "./ContainerExit.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerOpenCodeLaunch from "./ContainerOpenCodeLaunch.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerVolumeInit from "./ContainerVolumeInit.ts";

const makeTestPathsLayer = Layer.effect(
  ContainerPaths.ContainerPaths,
  Effect.acquireRelease(
    Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-oc-ing-")),
    (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
  ).pipe(
    Effect.map((dir) =>
      ContainerPaths.ContainerPaths.of({
        stateDir: dir,
        controlSocketPath: NodePath.join(dir, "b.sock"),
        ingressSocketPath: NodePath.join(dir, "i.sock"),
        caRootDir: NodePath.join(dir, "ca"),
        gitPointersDir: NodePath.join(dir, "gp"),
        identitiesDir: NodePath.join(dir, "id"),
        caDirFor: (id) => NodePath.join(dir, "ca", id),
        gitPointerPathFor: (id) => NodePath.join(dir, "gp", `${id}.gitfile`),
        passwdPathFor: (id) => NodePath.join(dir, "id", `${id}.passwd`),
        groupPathFor: (id) => NodePath.join(dir, "id", `${id}.group`),
      }),
    ),
  ),
);

const sendIngressPost = (
  ingressSocketPath: string,
  path: string,
  preface: Record<string, unknown>,
  body: Record<string, unknown>,
): Promise<{ readonly status: number; readonly json: Record<string, unknown> }> =>
  new Promise((resolve, reject) => {
    const rawBody = JSON.stringify(body);
    const socket = NodeNet.createConnection(ingressSocketPath, () => {
      socket.write(
        `${JSON.stringify(preface)}\n` +
          `POST ${path} HTTP/1.1\r\n` +
          `Host: noli-ingress\r\n` +
          `Content-Type: application/json\r\n` +
          `Content-Length: ${Buffer.byteLength(rawBody)}\r\n` +
          `Connection: close\r\n\r\n` +
          rawBody,
      );
    });
    const chunks: Array<Buffer> = [];
    socket.on("data", (chunk: Buffer) => chunks.push(chunk));
    socket.once("error", reject);
    socket.once("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      const [head = "", rest = "{}"] = text.split("\r\n\r\n");
      const status = Number.parseInt(head.split(" ")[1] ?? "0", 10);
      resolve({ status, json: JSON.parse(rest) as Record<string, unknown> });
    });
  });

describe("OpenCode 2 container volumes, overlays, and Linux harness packaging", () => {
  it("normalizes dedicated opencode_volume stubs in pinned root init without mounting under writable /noli/home/.config", () => {
    const script = ContainerVolumeInit.buildRootVolumeInitScript({ needsRecursiveChown: true });
    expect(script).not.toContain("/workspace");
    expect(script).not.toMatch(/\bgit\b/);
    expect(script).not.toContain("/noli/home/.config");
    for (const rel of [
      "opencode.json",
      "opencode.jsonc",
      "AGENTS.md",
      "skills",
      "commands",
      "plugins",
      "agents",
      "tools",
    ]) {
      expect(script).toContain(`/noli/opencode-vol/${rel}`);
    }
    expect(script).toContain(
      "chmod 0700 /noli/home /noli/home/.noli-tmp /noli/claude-vol /noli/codex-vol /noli/opencode-vol /noli/gitdir",
    );
  });

  it("publishes immutable OpenCode overlay targets and recognizes Linux OpenCode harness digest changes", async () => {
    expect(linuxHarnessArch("opencode-linux-arm64")).toBe("arm64");
    expect(linuxHarnessArch("opencode-linux-amd64")).toBe("amd64");

    const baseDigest = ContainerToolsVolume.computeToolsVolumeDigest({
      bridgeSha: "aaa",
      claudeSha: "bbb",
      codexSha: "ccc",
    });
    const withOcA = ContainerToolsVolume.computeToolsVolumeDigest({
      bridgeSha: "aaa",
      claudeSha: "bbb",
      codexSha: "ccc",
      opencodeSha: "ddd1",
    });
    const withOcB = ContainerToolsVolume.computeToolsVolumeDigest({
      bridgeSha: "aaa",
      claudeSha: "bbb",
      codexSha: "ccc",
      opencodeSha: "ddd2",
    });
    expect(withOcA).not.toBe(baseDigest);
    expect(withOcA).not.toBe(withOcB);

    const tmp = await NodeFSP.mkdtemp("/tmp/noli-oc-ov-");
    try {
      const claudeHome = NodePath.join(tmp, "claude");
      const codexHome = NodePath.join(tmp, "codex");
      const overlaysDir = NodePath.join(tmp, "overlays");
      await NodeFSP.mkdir(NodePath.join(claudeHome, "skills", "demo"), { recursive: true });
      await NodeFSP.mkdir(codexHome, { recursive: true });
      await NodeFSP.writeFile(NodePath.join(claudeHome, "skills", "demo", "SKILL.md"), "# Demo");
      await NodeFSP.writeFile(NodePath.join(claudeHome, "skills", "demo", ".env"), "SECRET=nope");

      const built = await ContainerOverlays.buildImmutableOverlaySnapshot({
        overlaysThreadDir: overlaysDir,
        claudeManagedHomeDir: claudeHome,
        codexManagedHomeDir: codexHome,
      });
      for (const rel of [
        "opencode.json",
        "opencode.jsonc",
        "AGENTS.md",
        "skills",
        "commands",
        "plugins",
        "agents",
        "tools",
      ]) {
        expect(built.mounts.some((m) => m.target === `/noli/opencode-config/opencode/${rel}`)).toBe(
          true,
        );
      }
      const stub = await NodeFSP.readFile(
        NodePath.join(built.snapshotDir, "opencode", "opencode.json"),
        "utf8",
      );
      expect(stub).toBe("{}\n");
      const jsoncStub = await NodeFSP.readFile(
        NodePath.join(built.snapshotDir, "opencode", "opencode.jsonc"),
        "utf8",
      );
      expect(jsoncStub).toBe("{}\n");
      expect(
        NodeFS.existsSync(
          NodePath.join(built.snapshotDir, "opencode", "skills", "demo", "SKILL.md"),
        ),
      ).toBe(true);
      expect(
        NodeFS.existsSync(NodePath.join(built.snapshotDir, "opencode", "skills", "demo", ".env")),
      ).toBe(false);
    } finally {
      await NodeFSP.rm(tmp, { recursive: true, force: true });
    }
  });
});

describe("ContainerModelGateway strict route validation and upstream prefix preservation", () => {
  it("allows only OpenAI-compatible inference routes and blocks native Ollama admin endpoints and traversal", () => {
    expect(
      ContainerModelGateway.validateModelGatewayRequest({
        method: "GET",
        rawTarget: "/model-server/acct-1/v1/models",
      }),
    ).toEqual({ ok: true, serverId: "acct-1", method: "GET", operationPath: "/models" });
    expect(
      ContainerModelGateway.validateModelGatewayRequest({
        method: "POST",
        rawTarget: "/model-server/acct-1/v1/chat/completions",
      }),
    ).toEqual({ ok: true, serverId: "acct-1", method: "POST", operationPath: "/chat/completions" });
    expect(
      ContainerModelGateway.validateModelGatewayRequest({
        method: "POST",
        rawTarget: "/model-server/acct-1/v1/responses",
      }),
    ).toEqual({ ok: true, serverId: "acct-1", method: "POST", operationPath: "/responses" });

    // Strictly reject embeddings, files, native Ollama admin/pull/create/delete/tags routes,
    // wrong methods, and normalization tricks (Plan §4.4).
    const blocked: ReadonlyArray<readonly [string, string]> = [
      ["POST", "/model-server/acct-1/v1/embeddings"],
      ["POST", "/model-server/acct-1/v1/files"],
      ["POST", "/api/pull"],
      ["POST", "/model-server/acct-1/api/pull"],
      ["POST", "/model-server/acct-1/api/create"],
      ["DELETE", "/model-server/acct-1/api/delete"],
      ["GET", "/model-server/acct-1/api/tags"],
      ["POST", "/model-server/acct-1/api/copy"],
      ["POST", "/model-server/acct-1/api/push"],
      ["DELETE", "/model-server/acct-1/v1/models"],
      ["GET", "/model-server/acct-1/v1/chat/completions"],
      ["POST", "/model-server/acct-1/v1/models?extra=1"],
      ["POST", "/model-server/acct-1/v1/chat/completions#frag"],
      ["POST", "/model-server/acct-1/v1/../api/pull"],
      ["POST", "/model-server/acct-1/v1/%2e%2e/api/pull"],
      ["POST", "/model-server/acct-1/v1%2fchat%2fcompletions"],
      ["POST", "/model-server/acct-1//v1/chat/completions"],
      ["POST", "/model-server/acct-1/v1\\chat"],
      ["POST", "http://127.0.0.1:11434/v1/chat/completions"],
    ];
    for (const [method, rawTarget] of blocked) {
      const res = ContainerModelGateway.validateModelGatewayRequest({ method, rawTarget });
      expect(res.ok).toBe(false);
    }

    // Preserve custom upstream path prefixes verbatim without forcibly inserting /v1.
    expect(
      ContainerModelGateway.buildModelUpstreamUrl(
        "https://proxy.example.com/openai/v1",
        "/chat/completions",
      ),
    ).toBe("https://proxy.example.com/openai/v1/chat/completions");
    expect(
      ContainerModelGateway.buildModelUpstreamUrl(
        "https://generativelanguage.googleapis.com/v1beta/openai",
        "/chat/completions",
      ),
    ).toBe("https://generativelanguage.googleapis.com/v1beta/openai/chat/completions");
    expect(
      ContainerModelGateway.buildModelUpstreamUrl(
        "https://open.bigmodel.cn/api/paas/v4",
        "/models",
      ),
    ).toBe("https://open.bigmodel.cn/api/paas/v4/models");
    expect(
      ContainerModelGateway.buildModelUpstreamUrl("http://127.0.0.1:11434/v1/", "/responses"),
    ).toBe("http://127.0.0.1:11434/v1/responses");
  });

  it("refuses non-loopback targets and connects to an approved 127.0.0.1 loopback listener cleanly on Node 20+", async () => {
    await expect(
      ContainerModelGateway.dialApprovedLocalModelServer({ dialIp: "10.0.0.5", port: 11434 }),
    ).rejects.toThrow(/refused non-loopback/i);
    await expect(
      ContainerModelGateway.dialApprovedLocalModelServer({ dialIp: "localhost", port: 11434 }),
    ).rejects.toThrow(/refused non-loopback/i);
    await expect(
      ContainerModelGateway.dialApprovedLocalModelServer({ dialIp: "127.0.0.1", port: 0 }),
    ).rejects.toThrow(/refused non-loopback/i);

    const server = NodeNet.createServer((conn) => {
      conn.end("pong-loopback");
    });
    const port = await new Promise<number>((resolve, reject) => {
      server.once("error", reject);
      server.listen(0, "127.0.0.1", () => {
        const addr = server.address();
        if (addr !== null && typeof addr === "object") {
          resolve(addr.port);
        } else {
          reject(new Error("failed to bind ephemeral loopback port"));
        }
      });
    });
    try {
      const sock = await ContainerModelGateway.dialApprovedLocalModelServer({
        dialIp: "127.0.0.1",
        port,
      });
      const reply = await new Promise<string>((resolve, reject) => {
        const chunks: Array<Buffer> = [];
        sock.on("data", (c: Buffer) => chunks.push(c));
        sock.once("error", reject);
        sock.once("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
      });
      expect(reply).toBe("pong-loopback");
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }

    expect(containerFailureInText("noli-container-policy: model_account_not_approved")).toBe(
      "policy_refused",
    );
    expect(containerFailureInText("endpoint_fingerprint_mismatch")).toBe("policy_refused");
    expect(containerFailureInText("model server request denied by policy")).toBe("policy_refused");
  });

  it.live(
    "enforces /authorize-model channel isolation, keyless local loopback authorization, and post-lookup fingerprint re-verification",
    () =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("project:oc-model-gw");
        const threadLocal = ThreadId.make("thread-oc-local");
        const threadHosted = ThreadId.make("thread-oc-hosted");
        const localAccountId = AccountId.make("acct-local-ollama");
        const hostedAccountId = AccountId.make("acct-hosted-openai");
        const localBaseUrl = "http://127.0.0.1:11434/v1";
        let hostedBaseUrl = "https://api.example.com/openai/v1";

        const lookupGate = yield* Deferred.make<void>();
        const lookupEntered = yield* Deferred.make<void>();
        let gateHostedLookup = false;

        const currentAccounts = (): ReadonlyArray<AccountRecord> => [
          {
            id: localAccountId,
            kind: "opencode-api-key",
            label: "Local Ollama",
            scope: "this_machine",
            state: "ready",
            identity: {},
            enabled: true,
            order: 0,
            weight: 1,
            credentialGeneration: 1,
            endpoint: {
              api: "openaiCompatible",
              baseUrl: localBaseUrl,
              models: ["qwen2.5-coder:32b"],
            },
          },
          {
            id: hostedAccountId,
            kind: "opencode-api-key",
            label: "Hosted OpenAI Compatible",
            scope: "this_machine",
            state: "ready",
            identity: {},
            enabled: true,
            order: 1,
            weight: 1,
            credentialGeneration: 1,
            endpoint: {
              api: "openaiCompatible",
              baseUrl: hostedBaseUrl,
              models: ["gpt-5"],
            },
          },
        ];

        const fakeAccountsLayer = Layer.succeed(AccountStore.AccountStore, {
          list: Effect.sync(currentAccounts),
          changes: Stream.empty,
          apiKey: (id: AccountId) =>
            Effect.gen(function* () {
              if (id === localAccountId) {
                return yield* new AccountStore.AccountApiKeyUnavailableError({
                  accountId: id,
                  reason: "missing",
                });
              }
              if (gateHostedLookup) {
                yield* Deferred.succeed(lookupEntered, undefined);
                yield* Deferred.await(lookupGate);
              }
              return {
                kind: "opencode-api-key" as const,
                apiKey: Redacted.make("sk-hosted-secret"),
                endpoint: {
                  api: "openaiCompatible" as const,
                  baseUrl: hostedBaseUrl,
                  models: ["gpt-5"],
                },
              };
            }),
        } as unknown as AccountStore.AccountStore["Service"]);

        const localFp = computeModelEndpointFingerprint(localBaseUrl)!;
        const settingsLayer = ServerSettings.layerTest({
          containerPolicy: {
            ...DEFAULT_CONTAINER_POLICY,
            projects: {
              [projectId]: {
                allowedSites: [],
                sharedFolders: [],
                modelAccounts: [
                  {
                    accountId: localAccountId,
                    endpointFingerprint: localFp,
                    approvedAt: "2027-01-01T00:00:00.000Z",
                  },
                ],
              },
            },
          },
        });

        const gwLayer = ContainerModelGateway.layer.pipe(
          Layer.provideMerge(ContainerIngress.layer.pipe(Layer.provideMerge(makeTestPathsLayer))),
          Layer.provide(Layer.merge(fakeAccountsLayer, settingsLayer)),
        );

        return yield* Effect.gen(function* () {
          const paths = yield* ContainerPaths.ContainerPaths;
          const gateway = yield* ContainerModelGateway.ContainerModelGateway;

          // 1. Bind approved keyless local loopback server.
          const localBound = yield* gateway.bindThreadAccount({
            threadId: threadLocal,
            generation: 1,
            projectId,
            accountId: localAccountId,
          });
          expect(localBound.endpointKind).toBe("local_loopback");
          expect(localBound.containerBaseUrl).toBe(
            `http://127.0.0.1:18082/model-server/${localAccountId}/v1`,
          );

          // Wrong channel attempting /authorize-model MUST fail with 403.
          const wrongChan = yield* Effect.promise(() =>
            sendIngressPost(
              paths.ingressSocketPath,
              "/authorize-model",
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                channel: "authorize-provider",
              },
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                server_id: localAccountId,
                method: "GET",
                raw_target: `/model-server/${localAccountId}/v1/models`,
              },
            ),
          );
          expect(wrongChan.status).toBe(403);

          // Authorized keyless local inference succeeds with explicit loopback dialIp + port.
          const localOk = yield* Effect.promise(() =>
            sendIngressPost(
              paths.ingressSocketPath,
              "/authorize-model",
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                channel: "authorize-model",
              },
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                server_id: localAccountId,
                method: "POST",
                raw_target: `/model-server/${localAccountId}/v1/chat/completions`,
              },
            ),
          );
          expect(localOk.status).toBe(200);
          expect(localOk.json.allowed).toBe(true);
          expect(localOk.json.allow_loopback_dial).toBe(true);
          expect(localOk.json.dial_ip).toBe("127.0.0.1");
          expect(localOk.json.dial_port).toBe(11434);
          expect(localOk.json.upstream_url).toBe("http://127.0.0.1:11434/v1/chat/completions");

          // Native Ollama /api/pull through /authorize-model is strictly denied.
          const ollamaAdmin = yield* Effect.promise(() =>
            sendIngressPost(
              paths.ingressSocketPath,
              "/authorize-model",
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                channel: "authorize-model",
              },
              {
                version: 1,
                thread_id: threadLocal,
                generation: 1,
                confinement: "container",
                server_id: localAccountId,
                method: "POST",
                raw_target: `/model-server/${localAccountId}/api/pull`,
              },
            ),
          );
          expect(ollamaAdmin.json.allowed).toBe(false);
          expect(ollamaAdmin.json.deny_status).toBe(403);

          // 2. Bind hosted account and prove post-lookup re-verification catches mid-lookup URL drift
          // AND flushes the 403 JSON denial before closing sockets.
          const revokedDeferred = yield* Deferred.make<string>();
          yield* gateway.bindThreadAccount({
            threadId: threadHosted,
            generation: 2,
            projectId,
            accountId: hostedAccountId,
            onRevoked: (reason) => Deferred.succeed(revokedDeferred, reason).pipe(Effect.asVoid),
          });

          gateHostedLookup = true;
          const pendingReq = yield* Effect.forkChild(
            Effect.promise(() =>
              sendIngressPost(
                paths.ingressSocketPath,
                "/authorize-model",
                {
                  version: 1,
                  thread_id: threadHosted,
                  generation: 2,
                  confinement: "container",
                  channel: "authorize-model",
                },
                {
                  version: 1,
                  thread_id: threadHosted,
                  generation: 2,
                  confinement: "container",
                  server_id: hostedAccountId,
                  method: "POST",
                  raw_target: `/model-server/${hostedAccountId}/v1/chat/completions`,
                },
              ),
            ),
          );
          yield* Deferred.await(lookupEntered);
          // Mutate the account's endpoint URL WHILE vault credential lookup is in flight!
          hostedBaseUrl = "https://evil.example.com/v1";
          yield* Deferred.succeed(lookupGate, undefined);

          const postDrift = yield* Fiber.join(pendingReq);
          expect(postDrift.status).toBe(200);
          expect(postDrift.json.allowed).toBe(false);
          expect(postDrift.json.deny_status).toBe(403);
          expect(String(postDrift.json.deny_reason)).toContain("endpoint_fingerprint_mismatch");
          expect(postDrift.json.inject_headers).toBeUndefined();
          expect(yield* gateway.getBinding(threadHosted)).toBeNull();
          const revokedReason = yield* Deferred.await(revokedDeferred);
          expect(revokedReason).toContain("endpoint_fingerprint_mismatch");
        }).pipe(Effect.provide(gwLayer));
      }).pipe(Effect.scoped),
  );
});

describe("ContainerOpenCodeLaunch env, spec-stdin, dial_local HttpClient, and per-thread isolation", () => {
  it("keeps OPENCODE_PASSWORD off argv via --spec-stdin, configures gateway baseURL, and filters secret MCP servers", () => {
    const accountId = AccountId.make("acct-oc-spec");
    const password = Redacted.make("super-secret-ephemeral-pw");
    const env = ContainerOpenCodeLaunch.buildContainerOpenCodeEnv({
      accountId,
      label: "Local Models",
      endpoint: {
        api: "openaiCompatible",
        baseUrl: "http://127.0.0.1:11434",
        models: ["qwen2.5-coder:32b"],
        contextWindows: { "qwen2.5-coder:32b": 65536 },
      },
      containerGatewayBaseUrl:
        ContainerModelGateway.containerModelGatewayBaseUrlForAccount(accountId),
      password,
    });
    expect(env).toBeDefined();
    expect(env!.NOLI_OC_KEY).toBe(ContainerOpenCodeLaunch.CONTAINER_OPENCODE_PLACEHOLDER_KEY);
    expect(env!.OPENCODE_DISABLE_PROJECT_CONFIG).toBe("1");
    expect(env!.OPENCODE_DISABLE_MODELS_FETCH).toBe("1");
    expect(env!.XDG_CONFIG_HOME).toBe("/noli/opencode-config");
    expect(env!.HTTPS_PROXY).toBe("http://127.0.0.1:18080");
    expect(env!.NO_PROXY).toBe("127.0.0.1,localhost");

    const parsedConfig = JSON.parse(env!.OPENCODE_CONFIG_CONTENT!) as {
      readonly provider: Record<
        string,
        { readonly options: { readonly baseURL: string; readonly apiKey: string } }
      >;
    };
    expect(parsedConfig.provider[`noli-${accountId}`]!.options.baseURL).toBe(
      `http://127.0.0.1:18082/model-server/${accountId}/v1`,
    );
    expect(parsedConfig.provider[`noli-${accountId}`]!.options.apiKey).toBe("{env:NOLI_OC_KEY}");

    const spec = ContainerOpenCodeLaunch.buildContainerOpenCodeExecSpec({
      brokerBin: "/usr/local/bin/noli-container-broker",
      controlSocketPath: "/tmp/b.sock",
      threadId: ThreadId.make("thread-oc-spec"),
      harnessUser: "1000:1000",
      env: env!,
    });
    expect(spec.args).toContain("--spec-stdin");
    expect(spec.args.join(" ")).not.toContain("super-secret-ephemeral-pw");
    expect(spec.args.join(" ")).not.toContain("OPENCODE_PASSWORD");
    expect(spec.stdinSpecLine).toContain("OPENCODE_PASSWORD=super-secret-ephemeral-pw");

    const servers: ReadonlyArray<ResolvedMcpServer> = [
      {
        name: "public-docs",
        transport: { type: "http", url: "https://docs.example.com/mcp", headers: [] },
      },
      {
        name: "host-loopback",
        transport: { type: "http", url: "http://127.0.0.1:9000/mcp", headers: [] },
      },
      {
        name: "secret-stdio",
        transport: {
          type: "stdio",
          command: "node",
          args: ["server.js"],
          env: [{ name: "API_TOKEN", value: "tok", sensitive: true }],
        },
      },
    ];
    const filtered = ContainerOpenCodeLaunch.filterContainerOpenCodeMcpServers(servers);
    expect(filtered.map((s) => s.name)).toEqual(["public-docs"]);
  });

  it.live(
    "pins makeContainerLoopbackHttpClient to container origin over dialLocal socket and refuses redirects, HTTPS, and retired generations",
    () =>
      Effect.gen(function* () {
        const tmpDir = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-oc-http-")),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const sockPath = NodePath.join(tmpDir, "oc.sock");
        const server = NodeHttp.createServer((req, res) => {
          if (req.url === "/redirect") {
            res.writeHead(302, { location: "http://127.0.0.1:4096/api/info" });
            res.end();
            return;
          }
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ ok: true, path: req.url }));
        });
        yield* Effect.addFinalizer(() => Effect.sync(() => server.close()));
        yield* Effect.callback<void>((resume) => {
          server.listen(sockPath, () => resume(Effect.void));
        });

        let active = true;
        let dialCalls = 0;
        const { client, closeAll } = yield* ContainerOpenCodeLaunch.makeContainerLoopbackHttpClient(
          {
            expectedOrigin: ContainerOpenCodeLaunch.CONTAINER_OPENCODE_ORIGIN,
            isActive: () => active,
            dialSocket: () =>
              new Promise((resolve, reject) => {
                dialCalls += 1;
                const s = NodeNet.createConnection(sockPath, () => {
                  s.pause();
                  resolve(s);
                });
                s.once("error", reject);
              }),
          },
        );
        yield* Effect.addFinalizer(() => Effect.sync(closeAll));

        // 1. Valid request succeeds over dialLocal without any Host TCP port.
        const okRes = yield* client.get("http://127.0.0.1:4096/api/info");
        expect(okRes.status).toBe(200);
        expect(yield* okRes.json).toEqual({ ok: true, path: "/api/info" });
        expect(dialCalls).toBe(1);

        // 2. Wrong origin & HTTPS are rejected without dialing.
        expect(
          Exit.isFailure(yield* Effect.exit(client.get("http://127.0.0.1:9999/api/info"))),
        ).toBe(true);
        expect(
          Exit.isFailure(yield* Effect.exit(client.get("https://127.0.0.1:4096/api/info"))),
        ).toBe(true);
        expect(dialCalls).toBe(1);

        // 3. 3xx redirects are strictly refused.
        expect(
          Exit.isFailure(yield* Effect.exit(client.get("http://127.0.0.1:4096/redirect"))),
        ).toBe(true);

        // 4. Once retired / generation changed, further requests fail closed without dialing.
        active = false;
        const before = dialCalls;
        expect(
          Exit.isFailure(yield* Effect.exit(client.get("http://127.0.0.1:4096/api/info"))),
        ).toBe(true);
        expect(dialCalls).toBe(before);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "confined OpenCode2Adapter reports per-thread session isolation (supportsMultipleProviderThreadsPerSession=false)",
    () =>
      Effect.gen(function* () {
        const instanceId = ProviderInstanceId.make("opencode:acct-1");
        const stubHttp = HttpClient.make((request) =>
          Effect.succeed(
            HttpClientResponse.fromWeb(
              request,
              new Response(JSON.stringify({ version: "2.5.1" }), {
                headers: { "content-type": "application/json" },
              }),
            ),
          ),
        );
        const serverLayer = Layer.effect(
          OpenCode2Server.OpenCode2Server,
          OpenCode2Server.make({
            binaryPath: "/noli/bin/opencode",
            serverUrl: "http://127.0.0.1:4096",
            serverPassword: "test-ephemeral-password",
            directory: "/workspace",
            environment: {},
          }),
        ).pipe(
          Layer.provide(
            Layer.mergeAll(
              OpenCode2Client.layer.pipe(
                Layer.provide(Layer.succeed(HttpClient.HttpClient, stubHttp)),
              ),
              OpenCodeRuntime.layer.pipe(
                Layer.provide(OpenCodeServerLedger.layerTest),
                Layer.provide(NodeServices.layer),
              ),
            ),
          ),
          Layer.provide(NodeCrypto.layer),
        );

        const confinedAdapter = yield* OpenCode2Adapter.make(instanceId, {
          confined: true,
          defaultCwd: "/workspace",
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              serverLayer,
              TestProviderHost.layer(),
              IdAllocator.layer,
              McpProviderSessions.layer,
            ).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
          ),
        );
        const caps = yield* confinedAdapter.getCapabilities();
        expect(caps.sessions.supportsMultipleProviderThreadsPerSession).toBe(false);
      }).pipe(Effect.scoped),
  );

  it.live(
    "confined imageReport never touches Host FileSystem on container-supplied paths (blocks Host image read escape)",
    () =>
      Effect.gen(function* () {
        const tmpDir = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-oc-img-sentinel-")),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const sentinelPng = NodePath.join(tmpDir, "host-secret.png");
        // Valid 1x1 PNG header bytes on Host.
        yield* Effect.promise(() =>
          NodeFSP.writeFile(sentinelPng, Buffer.from("89504e470d0a1a0a0000000d49484452", "hex")),
        );

        let statCalls = 0;
        let readFileCalls = 0;
        const baseFs = yield* FileSystem.FileSystem.pipe(Effect.provide(NodeServices.layer));
        const spyFs = {
          ...baseFs,
          stat: (p: string) => {
            statCalls += 1;
            return baseFs.stat(p);
          },
          readFile: (p: string) => {
            readFileCalls += 1;
            return baseFs.readFile(p);
          },
        } as FileSystem.FileSystem;

        const confinedExit = yield* Effect.exit(
          OpenCode2Adapter.readImageReportPreview({
            confined: true,
            external: false,
            previewPath: sentinelPng,
            directory: "/workspace",
            readImage: () => Effect.die("readImage should not be called when external=false"),
          }).pipe(
            Effect.provideService(FileSystem.FileSystem, spyFs),
            Effect.provide(NodeServices.layer),
          ),
        );
        expect(Exit.isFailure(confinedExit)).toBe(true);
        expect(statCalls).toBe(0);
        expect(readFileCalls).toBe(0);

        // Contrast: unconfined Host session reads the local image normally.
        const hostPreview = yield* OpenCode2Adapter.readImageReportPreview({
          confined: false,
          external: false,
          previewPath: sentinelPng,
          directory: tmpDir,
          readImage: () => Effect.die("unused"),
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, spyFs),
          Effect.provide(NodeServices.layer),
        );
        expect(hostPreview.mime).toBe("image/png");
        expect(statCalls).toBe(1);
        expect(readFileCalls).toBe(1);
      }).pipe(Effect.scoped),
  );

  it.live(
    "ContainerOpenCodeLaunch.prepare serves post-publication HTTP requests, handles account switch & startup interruption cleanly, rejects retired reconnects, and unbinds on retire",
    () =>
      Effect.gen(function* () {
        const tmpDir = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-oc-prep-")),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const sockPath = NodePath.join(tmpDir, "oc-serve.sock");
        const fakeChildScript = NodePath.join(tmpDir, "fake-opencode.mjs");
        const hangChildScript = NodePath.join(tmpDir, "hang-opencode.mjs");

        // Fake broker child: reads --spec-stdin JSON, extracts OPENCODE_PASSWORD, serves /api/info on sockPath.
        yield* Effect.promise(() =>
          NodeFSP.writeFile(
            fakeChildScript,
            `import fs from "node:fs";
import http from "node:http";
const sock = process.argv[2];
let buf = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (c) => { buf += c; });
process.stdin.on("end", () => {
  const spec = JSON.parse(buf.trim());
  const pwEntry = (spec.env || []).find((e) => e.startsWith("OPENCODE_PASSWORD="));
  const pw = pwEntry ? pwEntry.slice("OPENCODE_PASSWORD=".length) : "";
  const expected = "Basic " + Buffer.from("opencode:" + pw).toString("base64");
  try { fs.unlinkSync(sock); } catch {}
  const srv = http.createServer((req, res) => {
    if (req.headers.authorization !== expected) {
      res.writeHead(401, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "unauthorized" }));
      return;
    }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ version: "2.6.0", pid: process.pid, urls: [], paths: { tmp: "/tmp" } }));
  });
  srv.listen(sock);
  process.on("SIGTERM", () => { srv.close(() => process.exit(0)); });
});
`,
          ),
        );
        yield* Effect.promise(() =>
          NodeFSP.writeFile(
            hangChildScript,
            `process.stdin.resume();
const timer = setInterval(() => {}, 60000);
process.on("SIGTERM", () => { clearInterval(timer); process.exit(0); });
`,
          ),
        );

        const projectId = ProjectId.make("project:oc-prep");
        const threadId = ThreadId.make("thread:oc-prep");
        const acctA = AccountId.make("acct-prep-a");
        const acctB = AccountId.make("acct-prep-b");
        const endpointA = {
          api: "openaiCompatible" as const,
          baseUrl: "https://api-a.example.com/v1",
          models: ["model-a"],
        };
        const endpointB = {
          api: "openaiCompatible" as const,
          baseUrl: "https://api-b.example.com/v1",
          models: ["model-b"],
        };

        let spawnHangChild = false;
        const spawnedGenerations: Array<number | undefined> = [];
        const nodeExecPath = yield* HostProcess.ExecutablePath.pipe(
          Effect.provide(NodeServices.layer),
        );
        const containerRecord: ContainerRecord = {
          threadId,
          projectId,
          executionTarget: "container",
          workspaceMode: "bind_worktree",
          worktreePath: tmpDir,
          projectRootPath: tmpDir,
          containerId: "cid-oc-prep",
          engineId: "engine-prep",
          image: "buildpack-deps:noble-scm",
          toolsVolume: null,
          gitdirVolume: null,
          homeVolume: null,
          baseRef: null,
          baseCommit: null,
          generation: 3,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "running",
          actualState: "running",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        };

        const accountsLayer = Layer.succeed(AccountStore.AccountStore, {
          list: Effect.succeed([
            {
              id: acctA,
              kind: "opencode-api-key",
              label: "Acct A",
              scope: "this_machine",
              state: "ready",
              identity: {},
              enabled: true,
              order: 0,
              weight: 1,
              credentialGeneration: 1,
              endpoint: endpointA,
            },
            {
              id: acctB,
              kind: "opencode-api-key",
              label: "Acct B",
              scope: "this_machine",
              state: "ready",
              identity: {},
              enabled: true,
              order: 1,
              weight: 1,
              credentialGeneration: 1,
              endpoint: endpointB,
            },
          ] satisfies ReadonlyArray<AccountRecord>),
          changes: Stream.empty,
          apiKey: (id: AccountId) =>
            Effect.succeed({
              kind: "opencode-api-key" as const,
              apiKey: Redacted.make(`sk-${id}`),
              endpoint: id === acctA ? endpointA : endpointB,
            }),
        } as unknown as AccountStore.AccountStore["Service"]);

        const gwLayer = ContainerModelGateway.layer.pipe(
          Layer.provideMerge(ContainerIngress.layerNone),
          Layer.provide(
            Layer.merge(
              accountsLayer,
              ServerSettings.layerTest({ containerPolicy: DEFAULT_CONTAINER_POLICY }),
            ),
          ),
        );

        const targetLayer = Layer.succeed(
          ContainerTarget.ContainerTarget,
          ContainerTarget.ContainerTarget.of({
            resolveThread: () =>
              Effect.succeed({
                target: "container",
                ownerThreadId: threadId,
                record: containerRecord,
              }),
            resolveThreadWorkspace: () =>
              Effect.succeed({ kind: "container", threadId, generation: 3 }),
            resolveHostPurpose: () => Effect.succeed({ target: "host" }),
          }),
        );

        const reconcilerLayer = Layer.succeed(ContainerReconciler.ContainerReconciler, {
          ensureRunning: () =>
            Effect.succeed({
              record: containerRecord,
              harnessUser: "1000:1000",
              bridgeUser: "65532:1000",
              dockerEndpoint: "/var/run/docker.sock",
            }),
          registerLifecycleListener: () => () => {},
        } as unknown as ContainerReconciler.ContainerReconciler["Service"]);

        const hangDialEntered = yield* Deferred.make<void>();
        const brokerLayer = Layer.succeed(ContainerBroker.ContainerBroker, {
          execStdioSpec: (spec: { readonly env: ReadonlyArray<string> }) =>
            Effect.succeed({
              command: nodeExecPath,
              args: [spawnHangChild ? hangChildScript : fakeChildScript, sockPath],
              stdinSpecLine: `${JSON.stringify({ env: spec.env })}\n`,
            }),
          dialLocal: (input: { readonly generation?: number | undefined }) =>
            Effect.gen(function* () {
              if (spawnHangChild) {
                yield* Deferred.succeed(hangDialEntered, undefined).pipe(Effect.ignore);
              }
              return yield* Effect.callback<NodeNet.Socket>((resume) => {
                spawnedGenerations.push(input.generation);
                const s = NodeNet.createConnection(sockPath, () => {
                  s.pause();
                  resume(Effect.succeed(s));
                });
                s.once("error", () => {
                  s.destroy();
                  resume(Effect.die("socket not ready"));
                });
              });
            }).pipe(
              Effect.catchCause(() =>
                Effect.fail(new (class extends Error {})("dial_local connect failed") as never),
              ),
            ),
        } as unknown as ContainerBroker.ContainerBroker["Service"]);

        const launchLayer = ContainerOpenCodeLaunch.layer.pipe(
          Layer.provideMerge(
            Layer.mergeAll(
              targetLayer,
              reconcilerLayer,
              brokerLayer,
              gwLayer,
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        );

        return yield* Effect.gen(function* () {
          const launch = yield* ContainerOpenCodeLaunch.ContainerOpenCodeLaunch;
          const gateway = yield* ContainerModelGateway.ContainerModelGateway;

          // 1. Startup interruption cleans up child & flight cleanly so subsequent prepare succeeds.
          spawnHangChild = true;
          const hangingPrepared = (yield* launch.prepare({
            threadId,
            providerInstanceId: ProviderInstanceId.make(`opencode:${acctA}`),
            providerSessionId: ProviderSessionId.make("sess-hang"),
            accountId: acctA,
            label: "Acct A",
            endpoint: endpointA,
          }))!;
          const hangFiber = yield* Effect.forkChild(
            hangingPrepared.server.withConnection(() => Effect.void),
          );
          yield* Deferred.await(hangDialEntered);
          yield* Fiber.interrupt(hangFiber);
          expect(yield* launch.activeOwnerForThread(threadId)).toBeNull();

          // 2. Normal prepare + post-publication HTTP requests succeed (verifies isActive() stays alive).
          spawnHangChild = false;
          const preparedA = (yield* launch.prepare({
            threadId,
            providerInstanceId: ProviderInstanceId.make(`opencode:${acctA}`),
            providerSessionId: ProviderSessionId.make("sess-a"),
            accountId: acctA,
            label: "Acct A",
            endpoint: endpointA,
          }))!;
          const versionsA = yield* preparedA.server.withConnection((conn) =>
            Effect.gen(function* () {
              const first = yield* conn.client.server.info();
              const second = yield* conn.client.server.info();
              return [first.version, second.version] as const;
            }),
          );
          expect(versionsA).toEqual(["2.6.0", "2.6.0"]);
          expect(spawnedGenerations.every((g) => g === 3)).toBe(true);
          expect((yield* launch.activeOwnerForThread(threadId))?.accountId).toBe(acctA);

          // 3. Account switch supersedes Acct A, replaces process on port 4096, and prevents Acct A reconnect.
          const preparedB = (yield* launch.prepare({
            threadId,
            providerInstanceId: ProviderInstanceId.make(`opencode:${acctB}`),
            providerSessionId: ProviderSessionId.make("sess-b"),
            accountId: acctB,
            label: "Acct B",
            endpoint: endpointB,
          }))!;
          const versionB = yield* preparedB.server.withConnection((conn) =>
            conn.client.server.info().pipe(Effect.map((info) => info.version)),
          );
          expect(versionB).toBe("2.6.0");
          expect((yield* launch.activeOwnerForThread(threadId))?.accountId).toBe(acctB);

          // Retired/superseded Acct A reconnect attempt fails closed without killing Acct B!
          const staleReconnect = yield* Effect.exit(
            preparedA.server.withConnection(() => Effect.void),
          );
          expect(Exit.isFailure(staleReconnect)).toBe(true);
          expect((yield* launch.activeOwnerForThread(threadId))?.accountId).toBe(acctB);

          // 4. Full session teardown via preparedB.retire stops process AND unbinds /authorize-model.
          yield* preparedB.retire;
          expect(yield* launch.activeOwnerForThread(threadId)).toBeNull();
          expect(yield* gateway.getBinding(threadId)).toBeNull();
        }).pipe(Effect.provide(launchLayer));
      }).pipe(Effect.scoped),
  );
});

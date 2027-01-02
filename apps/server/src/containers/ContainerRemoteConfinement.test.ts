import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterEach, describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
} from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import { OrchestratorMcpFailure } from "@noli/contracts/orchestratorMcp";
import { PeerLinkError } from "@noli/contracts/peerLink";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as HttpRouter from "effect/http/HttpRouter";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpSessionRegistry from "../mcp/McpSessionRegistry.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ProjectHandlers from "../mcp/toolkits/project/handlers.ts";
import { ProjectToolkit } from "../mcp/toolkits/project/tools.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as PeerForwarding from "../peer/PeerForwarding.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import { clearAllConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import {
  assertConfinedMcpParams,
  assertMcpToolAllowedForScope,
  assertPeerSupportsConfinement,
  assertRemoteConfinedChildAccess,
  CONTAINER_CONFINEMENT_ENFORCED_HEADER,
  CONTAINER_CONFINEMENT_HEADER,
  isMcpToolAllowedForScope,
  REMOTE_CONFINED_ALLOWED_MCP_TOOLS,
  type RemoteConfinedPrincipal,
} from "./ContainerConfinementPolicy.ts";
import * as ContainerTarget from "./ContainerTarget.ts";

const ENV_A = EnvironmentId.make("env-source");
const ENV_B = EnvironmentId.make("env-target");
const PARENT_THREAD = ThreadId.make("thread:parent-container");
const CHILD_THREAD = ThreadId.make("thread:child-container");
const BASE_ISO = "2027-01-01T00:00:00.000Z";

afterEach(() => {
  clearAllConfinedWorktreeRoots();
});

const ProbeResult = Schema.Struct({ ok: Schema.Boolean });

const makeHereEnvLayer = Layer.succeed(
  ServerEnvironment.ServerEnvironment,
  ServerEnvironment.ServerEnvironment.of({
    getEnvironmentId: Effect.succeed(ENV_A),
    getDescriptor: Effect.succeed(
      descriptorOf(ENV_A, "Source Machine", { containerConfinement: true }),
    ),
  }),
);

const peerLinkFixtureErr = new PeerLinkError({
  reason: "unknown_link",
  message: "not configured in confinement test fixture",
});

const makePeerLinksLayer = (
  resolved: PeerLinks.ResolvedPeerLink | (() => PeerLinks.ResolvedPeerLink),
  recordedOutcomes?: Array<{ readonly error: string | null }>,
) =>
  Layer.succeed(
    PeerLinks.PeerLinks,
    PeerLinks.PeerLinks.of({
      link: () => Effect.fail(peerLinkFixtureErr),
      linkUnlessLinked: () => Effect.fail(peerLinkFixtureErr),
      list: Effect.succeed([]),
      names: Effect.succeed([]),
      get: () => Effect.succeedSome((typeof resolved === "function" ? resolved() : resolved).link),
      unlink: () => Effect.succeed({ removed: false, endedThere: false }),
      resolve: () => Effect.sync(() => (typeof resolved === "function" ? resolved() : resolved)),
      recordOutcome: (_envId, outcome) =>
        Effect.sync(() => {
          recordedOutcomes?.push(outcome);
        }),
      recordExpiry: () => Effect.void,
    }),
  );

const makeResolvedLink = (overrides: {
  readonly mesh?: boolean | undefined;
  readonly containerConfinement?: boolean | undefined;
  readonly linkSessionId?: string | undefined;
}): PeerLinks.ResolvedPeerLink => ({
  link: {
    environmentId: ENV_B,
    label: "Target Machine",
    urls: [overrides.mesh ? "mesh://inst-target" : "http://127.0.0.1:4123"],
    access: "auto",
    linkedAt: DateTime.makeUnsafe(BASE_ISO),
    expiresAt: DateTime.makeUnsafe("2027-02-01T00:00:00.000Z"),
    lastReachedAt: null,
    lastError: null,
  },
  url: "http://127.0.0.1:4123",
  mesh: overrides.mesh,
  linkSessionId: overrides.linkSessionId ?? "secret-link-1",
  token: "peer-link-token",
  capabilities: {
    repositoryIdentity: true,
    mcpModeLimitHeader: true,
    linkFence: true,
    ...(overrides.containerConfinement === undefined
      ? {}
      : { containerConfinement: overrides.containerConfinement }),
  },
});

describe("Monotonic Remote Confinement (§7.6)", () => {
  it.effect(
    "sender refuses plain loopback links and peers without containerConfinement before sending any HTTP traffic",
    () =>
      Effect.gen(function* () {
        let httpRequests = 0;
        const recordedOutcomes: Array<{ readonly error: string | null }> = [];
        const countingHttp = HttpClient.make((request) =>
          Effect.sync(() => {
            httpRequests += 1;
            return HttpClientResponse.fromWeb(request, new Response("{}", { status: 200 }));
          }),
        );

        const loopbackClient = yield* PeerMcpClient.PeerMcpClient.pipe(
          Effect.provide(
            PeerMcpClient.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(HttpClient.HttpClient, countingHttp),
                  makeHereEnvLayer,
                  makePeerLinksLayer(
                    makeResolvedLink({ mesh: false, containerConfinement: true }),
                    recordedOutcomes,
                  ),
                ),
              ),
            ),
          ),
        );
        const loopbackFailure = yield* loopbackClient
          .call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent" },
            success: ProbeResult,
          })
          .pipe(Effect.flip);
        expect(loopbackFailure.code).toBe("capability_denied");
        expect(httpRequests).toBe(0);
        // Confined-only refusals must never pollute shared link.last_error.
        expect(recordedOutcomes).toEqual([]);

        const noCapClient = yield* PeerMcpClient.PeerMcpClient.pipe(
          Effect.provide(
            PeerMcpClient.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(HttpClient.HttpClient, countingHttp),
                  makeHereEnvLayer,
                  makePeerLinksLayer(
                    makeResolvedLink({ mesh: true, containerConfinement: false }),
                    recordedOutcomes,
                  ),
                ),
              ),
            ),
          ),
        );
        const noCapFailure = yield* noCapClient
          .call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent" },
            success: ProbeResult,
          })
          .pipe(Effect.flip);
        expect(noCapFailure.code).toBe("capability_denied");
        expect(httpRequests).toBe(0);
        expect(recordedOutcomes).toEqual([]);

        expect(
          Exit.isFailure(
            yield* Effect.exit(assertPeerSupportsConfinement("container", true, false)),
          ),
        ).toBe(true);
        expect(
          Exit.isFailure(
            yield* Effect.exit(assertPeerSupportsConfinement("container", false, true)),
          ),
        ).toBe(true);
        expect(
          Exit.isSuccess(
            yield* Effect.exit(assertPeerSupportsConfinement("container", true, true)),
          ),
        ).toBe(true);
      }),
  );

  it.effect(
    "partitions confined MCP sessions by link, mode ceiling, confinement, and parent identity, and requires Noli-Confinement-Enforced echo including after 404 renewal",
    () =>
      Effect.gen(function* () {
        let sessionCounter = 0;
        const observed: Array<{
          readonly method: string;
          readonly sessionId: string | undefined;
          readonly confinement: string | undefined;
          readonly sender: string | undefined;
        }> = [];
        let echoOnInit = true;
        let echoOnNotified = true;
        let echoOnCall = true;
        let failFirstCallWith404 = false;
        let currentLinkSessionId = "secret-link-1";

        const mockHttp = HttpClient.make((request) =>
          Effect.sync(() => {
            const bodyText =
              request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "";
            const parsed = JSON.parse(bodyText) as { readonly method: string };
            observed.push({
              method: parsed.method,
              sessionId: request.headers["mcp-session-id"],
              confinement: request.headers[CONTAINER_CONFINEMENT_HEADER],
              sender: request.headers[McpInvocationContext.SENDER_THREAD_HEADER],
            });
            if (parsed.method === "initialize") {
              sessionCounter += 1;
              return HttpClientResponse.fromWeb(
                request,
                new Response("", {
                  status: 200,
                  headers: {
                    "mcp-session-id": `sess-${sessionCounter}`,
                    ...(echoOnInit ? { [CONTAINER_CONFINEMENT_ENFORCED_HEADER]: "container" } : {}),
                  },
                }),
              );
            }
            if (parsed.method === "notifications/initialized") {
              return HttpClientResponse.fromWeb(
                request,
                new Response("", {
                  status: 202,
                  headers: echoOnNotified
                    ? { [CONTAINER_CONFINEMENT_ENFORCED_HEADER]: "container" }
                    : {},
                }),
              );
            }
            if (failFirstCallWith404) {
              failFirstCallWith404 = false;
              return HttpClientResponse.fromWeb(request, new Response("", { status: 404 }));
            }
            return HttpClientResponse.fromWeb(
              request,
              new Response(
                JSON.stringify({ result: { content: [{ type: "text", text: '{"ok":true}' }] } }),
                {
                  status: 200,
                  headers: echoOnCall
                    ? { [CONTAINER_CONFINEMENT_ENFORCED_HEADER]: "container" }
                    : {},
                },
              ),
            );
          }),
        );

        const client = yield* PeerMcpClient.PeerMcpClient.pipe(
          Effect.provide(
            PeerMcpClient.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(HttpClient.HttpClient, mockHttp),
                  makeHereEnvLayer,
                  makePeerLinksLayer(() =>
                    makeResolvedLink({
                      mesh: true,
                      containerConfinement: true,
                      linkSessionId: currentLinkSessionId,
                    }),
                  ),
                ),
              ),
            ),
          ),
        );

        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });

        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent A" },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });

        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: {
              environmentId: ENV_A,
              threadId: ThreadId.make("thread:parent-b"),
              title: "B",
            },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });

        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "approval-required", interactionMode: "plan" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent A" },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });

        expect(sessionCounter).toBe(4);

        failFirstCallWith404 = true;
        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent A" },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });
        expect(sessionCounter).toBe(5);
        const renewedInit = observed.findLast((entry) => entry.method === "initialize");
        expect(renewedInit?.confinement).toBe("container");
        expect(renewedInit?.sender).toBeDefined();

        echoOnCall = false;
        const missingCallEcho = yield* client
          .call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent A" },
            success: ProbeResult,
          })
          .pipe(Effect.flip);
        expect(missingCallEcho.code).toBe("capability_denied");

        echoOnCall = true;
        echoOnInit = false;
        const missingInitEcho = yield* client
          .call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: {
              environmentId: ENV_A,
              threadId: ThreadId.make("thread:parent-c"),
              title: "C",
            },
            success: ProbeResult,
          })
          .pipe(Effect.flip);
        expect(missingInitEcho.code).toBe("capability_denied");

        // Missing confinement echo on notifications/initialized also fails closed.
        echoOnInit = true;
        echoOnNotified = false;
        const missingNotifiedEcho = yield* client
          .call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: {
              environmentId: ENV_A,
              threadId: ThreadId.make("thread:parent-d"),
              title: "D",
            },
            success: ProbeResult,
          })
          .pipe(Effect.flip);
        expect(missingNotifiedEcho.code).toBe("capability_denied");

        // Rotating linkSessionId opens a fresh MCP session instead of reusing the prior link's session.
        echoOnNotified = true;
        const countBeforeRotate = sessionCounter;
        currentLinkSessionId = "secret-link-2";
        expect(
          yield* client.call({
            environmentId: ENV_B,
            tool: "orchestrator_capabilities",
            arguments: {},
            limits: { runtimeMode: "auto", interactionMode: "default" },
            confinement: "container",
            sender: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent A" },
            success: ProbeResult,
          }),
        ).toEqual({ ok: true });
        expect(sessionCounter).toBe(countBeforeRotate + 1);
      }),
  );

  it.effect(
    "receiver rejects unverified confinement headers, binds verified Mesh remoteConfinedPrincipal, echoes Noli-Confinement-Enforced, and isolates children",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const capturedPrincipals: Array<RemoteConfinedPrincipal | undefined> = [];
          const capturedNamespaces: Array<string> = [];
          const capturedCapabilities: Array<ReadonlyArray<string>> = [];
          const probeToolkit = Toolkit.make(
            Tool.make("orchestrator_capabilities", {
              description: "Test probe",
              success: ProbeResult,
              dependencies: [McpInvocationContext.McpInvocationContext],
            }),
          );
          const probeHandlers = McpToolAccess.toLayer(probeToolkit, {
            orchestrator_capabilities: McpToolAccess.reads(() =>
              McpInvocationContext.McpInvocationContext.pipe(
                Effect.map((scope) => {
                  capturedPrincipals.push(scope.remoteConfinedPrincipal);
                  capturedNamespaces.push(scope.requestNamespace);
                  capturedCapabilities.push([...scope.capabilities]);
                  return { ok: true };
                }),
              ),
            ),
          });

          const authLayer = Layer.succeed(
            McpHttpServer.McpClientAuthenticator,
            McpHttpServer.McpClientAuthenticator.of({
              authenticate: (request) =>
                Effect.sync(() => {
                  const auth = request.headers.authorization;
                  if (auth === "Bearer mesh-token") {
                    return {
                      environmentId: ENV_B,
                      requestNamespace: "client:mesh-sess-1",
                      thread: undefined,
                      client: {
                        sessionId: "mesh-sess-1",
                        label: "Source Machine",
                        access: "auto" as const,
                        linked: true,
                        meshControllerId: "ctrl-a".repeat(10) + "0000",
                        meshGeneration: "gen-42",
                        peerEnvironmentId: ENV_A,
                      },
                      capabilities: new Set<McpInvocationContext.McpCapability>([
                        "orchestration",
                        "worktree",
                        "pull-requests",
                      ]),
                      issuedAt: 0,
                    };
                  }
                  if (auth === "Bearer loopback-token") {
                    return {
                      environmentId: ENV_B,
                      requestNamespace: "client:loopback-sess-1",
                      thread: undefined,
                      client: {
                        sessionId: "loopback-sess-1",
                        label: "Plain Loopback",
                        access: "auto" as const,
                        linked: true,
                      },
                      capabilities: new Set<McpInvocationContext.McpCapability>(["orchestration"]),
                      issuedAt: 0,
                    };
                  }
                  return undefined;
                }),
            }),
          );

          const serverDeps = Layer.mergeAll(
            authLayer,
            McpSessionRegistry.layer.pipe(
              Layer.provide(makeHereEnvLayer),
              Layer.provide(NodeCrypto.layer),
            ),
            ServerSettings.layerTest(),
            ServerConfig.layerTest(process.cwd(), { prefix: "noli-remote-conf-" }),
          ).pipe(Layer.provideMerge(NodeCrypto.layer));

          const serverLayer = HttpRouter.serve(
            McpHttpServer.layerMcpTransport(
              McpHttpServer.toolkitRegistration(probeToolkit, probeHandlers),
            ),
            { disableListenLog: true, disableLogger: true },
          ).pipe(Layer.provide(serverDeps), Layer.provideMerge(NodeHttpServer.layerTest));

          const context = yield* Layer.build(serverLayer);
          const http = Context.get(context, HttpClient.HttpClient);
          const senderHeaderValue = [ENV_A, PARENT_THREAD, "Parent"]
            .map((part) => encodeURIComponent(part))
            .join("/");

          const initBody = JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: "initialize",
            params: {
              protocolVersion: "2025-06-18",
              capabilities: {},
              clientInfo: { name: "test", version: "1" },
            },
          });

          const loopbackResp = yield* http.post("/mcp", {
            headers: {
              accept: "application/json, text/event-stream",
              authorization: "Bearer loopback-token",
              [CONTAINER_CONFINEMENT_HEADER]: "container",
              [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
            },
            body: HttpBody.text(initBody, "application/json"),
          });
          expect(loopbackResp.status).toBe(403);

          const missingSenderResp = yield* http.post("/mcp", {
            headers: {
              accept: "application/json, text/event-stream",
              authorization: "Bearer mesh-token",
              [CONTAINER_CONFINEMENT_HEADER]: "container",
            },
            body: HttpBody.text(initBody, "application/json"),
          });
          expect(missingSenderResp.status).toBe(403);

          const okInitResp = yield* http.post("/mcp", {
            headers: {
              accept: "application/json, text/event-stream",
              authorization: "Bearer mesh-token",
              [CONTAINER_CONFINEMENT_HEADER]: "container",
              [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
            },
            body: HttpBody.text(initBody, "application/json"),
          });
          expect(okInitResp.status).toBe(200);
          expect(okInitResp.headers[CONTAINER_CONFINEMENT_ENFORCED_HEADER]).toBe("container");
          const sessionId = okInitResp.headers["mcp-session-id"]!;

          const callResp = yield* http.post("/mcp", {
            headers: {
              accept: "application/json, text/event-stream",
              authorization: "Bearer mesh-token",
              "mcp-session-id": sessionId,
              "mcp-protocol-version": "2025-06-18",
              [CONTAINER_CONFINEMENT_HEADER]: "container",
              [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
            },
            body: HttpBody.text(
              JSON.stringify({
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: { name: "orchestrator_capabilities", arguments: {} },
              }),
              "application/json",
            ),
          });
          expect(callResp.status).toBe(200);
          expect(callResp.headers[CONTAINER_CONFINEMENT_ENFORCED_HEADER]).toBe("container");
          expect(capturedNamespaces).toEqual([
            `remote-confined:mesh-sess-1:${ENV_A}:${PARENT_THREAD}`,
          ]);
          expect(capturedCapabilities).toEqual([["orchestration"]]);
          expect(capturedPrincipals).toEqual([
            {
              sessionId: "mesh-sess-1",
              meshControllerId: "ctrl-a".repeat(10) + "0000",
              meshGeneration: "gen-42",
              parentEnvironmentId: ENV_A,
              parentThreadId: PARENT_THREAD,
              parentTitle: "Parent",
            },
          ]);

          // Spoofed parentEnvironmentId (impersonating receiver or unrelated peer) is rejected with 403.
          const spoofedEnvHeader = [ENV_B, PARENT_THREAD, "Spoof"]
            .map((part) => encodeURIComponent(part))
            .join("/");
          const spoofedEnvResp = yield* http.post("/mcp", {
            headers: {
              accept: "application/json, text/event-stream",
              authorization: "Bearer mesh-token",
              [CONTAINER_CONFINEMENT_HEADER]: "container",
              [McpInvocationContext.SENDER_THREAD_HEADER]: spoofedEnvHeader,
            },
            body: HttpBody.text(initBody, "application/json"),
          });
          expect(spoofedEnvResp.status).toBe(403);

          // Stateful mcp-session-id binding rejects different parent, different mode limit, or stripped confinement with 403.
          const otherParentHeader = [ENV_A, ThreadId.make("thread:other-parent"), "Other"]
            .map((part) => encodeURIComponent(part))
            .join("/");
          const probeCallBody = JSON.stringify({
            jsonrpc: "2.0",
            id: 3,
            method: "tools/call",
            params: { name: "orchestrator_capabilities", arguments: {} },
          });
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.SENDER_THREAD_HEADER]: otherParentHeader,
              },
              body: HttpBody.text(probeCallBody, "application/json"),
            })).status,
          ).toBe(403);
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(probeCallBody, "application/json"),
            })).status,
          ).toBe(403);
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.MODE_LIMIT_HEADER]: "approval-required/plan",
                [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
              },
              body: HttpBody.text(probeCallBody, "application/json"),
            })).status,
          ).toBe(403);

          // A rejected DELETE /mcp (HTTP 400 on bad MCP-Protocol-Version) must NOT strip session binding.
          expect(
            (yield* http.del("/mcp", {
              headers: {
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "1999-01-01",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
              },
            })).status,
          ).toBe(400);
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(probeCallBody, "application/json"),
            })).status,
          ).toBe(403);

          // A stateless 2026-07-28 unknown-method POST returning HTTP 404 must NOT strip a live stateful session binding.
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2026-07-28",
                "mcp-method": "unknown/probe",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
              },
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 99,
                  method: "unknown/probe",
                  params: {
                    _meta: {
                      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                      "io.modelcontextprotocol/clientCapabilities": {},
                    },
                  },
                }),
                "application/json",
              ),
            })).status,
          ).toBe(404);
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(probeCallBody, "application/json"),
            })).status,
          ).toBe(403);

          // Confined callers are denied all events/* methods (via header or JSON-RPC body).
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
                "mcp-method": "events/poll",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
              },
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 4,
                  method: "events/poll",
                  params: { name: "thread.run_settled", cursor: null },
                }),
                "application/json",
              ),
            })).status,
          ).toBe(403);
          expect(
            (yield* http.post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                authorization: "Bearer mesh-token",
                "mcp-session-id": sessionId,
                "mcp-protocol-version": "2025-06-18",
                [CONTAINER_CONFINEMENT_HEADER]: "container",
                [McpInvocationContext.SENDER_THREAD_HEADER]: senderHeaderValue,
              },
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 5,
                  method: "events/subscribe",
                  params: { name: "thread.run_settled" },
                }),
                "application/json",
              ),
            })).status,
          ).toBe(403);

          const principal = capturedPrincipals[0]!;
          const remoteScope = {
            confinement: "container" as const,
            remoteConfinedPrincipal: principal,
          };
          for (const allowed of REMOTE_CONFINED_ALLOWED_MCP_TOOLS) {
            expect(isMcpToolAllowedForScope(remoteScope, allowed)).toBe(true);
          }
          for (const denied of [
            "noli_project_list",
            "noli_thread_list",
            "docker_list",
            "tool_call",
            "noli_mcp_server_update",
            "container_request_site",
            "noli_thread_force_stop",
          ]) {
            expect(isMcpToolAllowedForScope(remoteScope, denied)).toBe(false);
            expect(
              Exit.isFailure(yield* Effect.exit(assertMcpToolAllowedForScope(remoteScope, denied))),
            ).toBe(true);
          }

          expect(
            Exit.isFailure(
              yield* Effect.exit(
                assertConfinedMcpParams(remoteScope, "noli_thread_read", {
                  threadIds: [CHILD_THREAD],
                }),
              ),
            ),
          ).toBe(true);
          expect(
            Exit.isFailure(
              yield* Effect.exit(
                assertConfinedMcpParams(remoteScope, "noli_thread_read", {
                  referenceId: "ref-1",
                }),
              ),
            ),
          ).toBe(true);

          expect(
            Exit.isSuccess(
              yield* Effect.exit(
                assertRemoteConfinedChildAccess(principal, {
                  id: CHILD_THREAD,
                  executionTarget: "container",
                  linkOrigin: { sessionId: principal.sessionId },
                  delegatedFrom: { environmentId: ENV_A, threadId: PARENT_THREAD },
                }),
              ),
            ),
          ).toBe(true);
          for (const badTarget of [
            {
              id: "t-host",
              executionTarget: "host" as const,
              linkOrigin: { sessionId: principal.sessionId },
              delegatedFrom: { environmentId: ENV_A, threadId: PARENT_THREAD },
            },
            {
              id: "t-other-link",
              executionTarget: "container" as const,
              linkOrigin: { sessionId: "other-session" },
              delegatedFrom: { environmentId: ENV_A, threadId: PARENT_THREAD },
            },
            {
              id: "t-other-parent",
              executionTarget: "container" as const,
              linkOrigin: { sessionId: principal.sessionId },
              delegatedFrom: { environmentId: ENV_A, threadId: ThreadId.make("t-someone-else") },
            },
          ]) {
            expect(
              Exit.isFailure(
                yield* Effect.exit(assertRemoteConfinedChildAccess(principal, badTarget)),
              ),
            ).toBe(true);
          }
        }),
      ),
  );

  it.effect(
    "RemoteDelegation propagates monotonic container confinement on launch and reconstructs followScope confinement from persisted state across restarts",
    () =>
      Effect.gen(function* () {
        const taskId = NodeId.make("node-remote-task-1");
        const parentThread = {
          id: PARENT_THREAD,
          projectId: ProjectId.make("proj-local"),
          title: "Confined Parent",
          executionTarget: "container" as const,
          providerInstanceId: ProviderInstanceId.make("claudeAgent"),
          modelSelection: {
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-sonnet-4-6",
          },
          runtimeMode: "auto" as const,
          interactionMode: "default" as const,
          archivedAt: null,
          deletedAt: null,
        };
        const forwardingNotUsed = Effect.fail(
          new OrchestratorMcpFailure({ code: "orchestration_error", message: "not called" }),
        );

        const makeRemoteLayer = (
          capturedLaunchCalls: Array<{
            readonly scope: McpInvocationContext.McpInvocationScope;
            readonly tool: string;
            readonly params: unknown;
          }>,
          waitScopeDeferred: Deferred.Deferred<McpInvocationContext.McpInvocationScope>,
        ) => {
          const testForwarding = Layer.succeed(
            PeerForwarding.PeerForwarding,
            PeerForwarding.PeerForwarding.of({
              call: (scope, tool, _envId, params) => {
                capturedLaunchCalls.push({ scope, tool: tool.name, params });
                return Effect.succeed({
                  threadId: CHILD_THREAD,
                  link: "noli-thread://v2/env-target/thread:child-container",
                  projectId: ProjectId.make("proj-remote"),
                  modelSelection: parentThread.modelSelection,
                  runId: RunId.make("run-remote-1"),
                  status: "running",
                } as never);
              },
              readThread: () => forwardingNotUsed,
              interruptThread: () => forwardingNotUsed,
              waitForThread: (scope) =>
                Deferred.succeed(waitScopeDeferred, scope).pipe(Effect.andThen(Effect.never)),
              links: () => forwardingNotUsed,
            }),
          );

          const testThreads = Layer.succeed(ThreadManagementService.ThreadManagementService, {
            getThreadRecords: (_threadId: ThreadId, fields: ReadonlyArray<string>) =>
              Effect.succeed({
                thread: parentThread,
                runs: fields.includes("runs")
                  ? [
                      {
                        id: RunId.make("run-parent-1"),
                        ordinal: 1,
                        status: "running",
                        rootNodeId: NodeId.make("root-1"),
                        providerInstanceId: parentThread.providerInstanceId,
                      },
                    ]
                  : [],
                subagents: fields.includes("subagents")
                  ? [
                      {
                        id: taskId,
                        threadId: PARENT_THREAD,
                        status: "running",
                        result: null,
                        remoteChild: {
                          environmentId: ENV_B,
                          threadId: CHILD_THREAD,
                          label: "Target Machine",
                          runId: RunId.make("run-remote-1"),
                        },
                      },
                    ]
                  : [],
              }),
            getThreadEventSequence: () => Effect.succeed(1),
            streamStoredEventsFrom: () => Stream.empty,
            streamReactorEvents: () => Stream.empty,
            dispatch: () =>
              Effect.succeed({
                storedEvents: [
                  {
                    event: {
                      type: "subagent.updated",
                      payload: { id: taskId },
                    },
                  },
                ],
              }),
          } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

          const testProjections = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
            getOpenRemoteDelegatedTasks: Effect.succeed([
              { parentThreadId: PARENT_THREAD, taskId },
            ]),
            getThreadRecords: () => Effect.succeed({ subagents: [] }),
          } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);

          return RemoteDelegation.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                testForwarding,
                makePeerLinksLayer(makeResolvedLink({ mesh: true, containerConfinement: true })),
                Layer.succeed(ProviderRegistry.ProviderRegistry, {
                  getProviders: Effect.succeed([]),
                } as unknown as ProviderRegistry.ProviderRegistry["Service"]),
                testThreads,
                testProjections,
                Layer.succeed(ProjectService.ProjectService, {
                  getById: () => Effect.succeedNone,
                } as unknown as ProjectService.ProjectService["Service"]),
                Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
                  resolve: () => Effect.succeed(null),
                } as unknown as RepositoryIdentityResolver.RepositoryIdentityResolver["Service"]),
                makeHereEnvLayer,
                NodeCrypto.layer,
              ),
            ),
            Layer.provide(Layer.succeed(RemoteDelegation.FollowRetrySchedule, Schedule.recurs(0))),
          );
        };

        // Part A: confined delegate requires explicit target.projectId and forces worktree + confinement.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const capturedLaunchCalls: Array<{
              readonly scope: McpInvocationContext.McpInvocationScope;
              readonly tool: string;
              readonly params: unknown;
            }> = [];
            const launchWaitScope = yield* Deferred.make<McpInvocationContext.McpInvocationScope>();
            const builtRemote = yield* Layer.build(
              makeRemoteLayer(capturedLaunchCalls, launchWaitScope),
            );
            const remote = Context.get(builtRemote, RemoteDelegation.RemoteDelegation);
            const parentScope: McpInvocationContext.McpThreadInvocationScope = {
              environmentId: ENV_A,
              requestNamespace: `thread:${PARENT_THREAD}`,
              capabilities: new Set(["orchestration"]),
              issuedAt: 0,
              thread: {
                threadId: PARENT_THREAD,
                providerSessionId: "sess-parent",
                providerInstanceId: parentThread.providerInstanceId,
              },
              client: undefined,
              confinement: "container",
            };

            const missingProject = yield* remote
              .delegate(parentScope, {
                task: "Run isolated task",
                target: { environmentId: ENV_B },
              })
              .pipe(Effect.flip);
            expect(missingProject.code).toBe("target_required");
            expect(capturedLaunchCalls).toEqual([]);

            const delegated = yield* remote.delegate(parentScope, {
              task: "Run isolated task",
              target: { environmentId: ENV_B, projectId: ProjectId.make("proj-remote") },
            });
            expect(delegated.taskId).toBe(taskId);
            expect(capturedLaunchCalls).toHaveLength(1);
            expect(capturedLaunchCalls[0]!.tool).toBe("noli_thread_launch");
            expect(capturedLaunchCalls[0]!.scope.confinement).toBe("container");
            expect(capturedLaunchCalls[0]!.params).toMatchObject({
              workspaceStrategy: { type: "worktree", startFromOrigin: true },
            });
          }),
        );

        // Part B: simulated server restart recovers followScope confinement strictly from persisted executionTarget.
        yield* Effect.scoped(
          Effect.gen(function* () {
            const recoveredWaitScope =
              yield* Deferred.make<McpInvocationContext.McpInvocationScope>();
            const builtRestarted = yield* Layer.build(makeRemoteLayer([], recoveredWaitScope));
            const restarted = Context.get(builtRestarted, RemoteDelegation.RemoteDelegation);
            yield* restarted.start();
            const followedScope = yield* Deferred.await(recoveredWaitScope);
            expect(followedScope.confinement).toBe("container");
            expect(followedScope.thread?.threadId).toBe(PARENT_THREAD);
          }),
        );
      }),
  );

  it.effect(
    "noli_thread_launch enforces monotonic container execution, refuses root/existing_worktree/scratch/spoofed delegatedFrom, and binds server linkOrigin + delegatedFrom",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectId = ProjectId.make("project:remote-confined");
          const modelSelection = {
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-opus",
          };
          const launched: Array<ThreadLaunch.ThreadLaunchInput> = [];

          // Seed a real temporary git repository so defaultWorktreeStrategy succeeds deterministically.
          const repoRoot = yield* Effect.gen(function* () {
            const fs = yield* FileSystem.FileSystem;
            const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
            const dir = yield* fs.makeTempDirectoryScoped({ prefix: "noli-remote-git-" });
            const runGit = (args: ReadonlyArray<string>) =>
              Effect.scoped(
                spawner.string(
                  ChildProcess.make("git", ["-C", dir, ...args], {
                    cwd: dir,
                    extendEnv: true,
                    env: {
                      GIT_CONFIG_NOSYSTEM: "1",
                      GIT_CONFIG_GLOBAL: "/dev/null",
                      GIT_AUTHOR_NAME: "Noli Test",
                      GIT_AUTHOR_EMAIL: "test@noli.local",
                      GIT_COMMITTER_NAME: "Noli Test",
                      GIT_COMMITTER_EMAIL: "test@noli.local",
                    },
                  }),
                ),
              );
            yield* runGit(["init"]);
            yield* runGit(["commit", "--allow-empty", "-m", "init"]);
            return dir;
          }).pipe(Effect.provide(NodeServices.layer));

          const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({
            prefix: "noli-remote-launch-",
            name: "mcp-remote-confined-launch",
            environmentDescriptor: descriptorOf(ENV_B, "Target", { containerConfinement: true }),
          });
          const layerSeed = Layer.effectDiscard(
            Effect.gen(function* () {
              const projectStore = yield* ProjectStore.ProjectStoreV2;
              yield* projectStore.apply({
                sequence: 1,
                eventId: EventId.make("seed:project:remote-confined"),
                aggregateKind: "project",
                aggregateId: projectId,
                occurredAt: BASE_ISO,
                commandId: null,
                causationEventId: null,
                correlationId: null,
                metadata: {},
                type: "project.created",
                payload: {
                  projectId,
                  title: "remote-confined",
                  workspaceRoot: repoRoot,
                  defaultModelSelection: modelSelection,
                  scripts: [],
                  createdAt: BASE_ISO,
                  updatedAt: BASE_ISO,
                },
              });
            }),
          );
          const layerSupport = layerSeed.pipe(Layer.provideMerge(layerBase));
          const layerWrappedLaunch = Layer.effect(
            ThreadLaunch.ThreadLaunchService,
            Effect.map(ThreadLaunch.ThreadLaunchService, (real) =>
              ThreadLaunch.ThreadLaunchService.of({
                ...real,
                checkWorktreeBase: () => Effect.void,
                launch: (launch) => {
                  launched.push(launch);
                  const launchedId = launch.threadId ?? CHILD_THREAD;
                  return Effect.succeed({
                    threadId: launchedId,
                    projection: idleThreadProjection({
                      ...liveThreadShell(launchedId, {
                        runtimeMode: launch.runtimeMode,
                        interactionMode: launch.interactionMode,
                      }),
                      projectId: launch.projectId,
                      title: launch.title,
                      modelSelection: launch.modelSelection ?? modelSelection,
                    }),
                    resumed: false,
                  });
                },
              }),
            ),
          ).pipe(Layer.provide(layerSupport));

          const remotePrincipal: RemoteConfinedPrincipal = {
            sessionId: "mesh-sess-launch",
            meshControllerId: "ctrl-a".repeat(10) + "0000",
            meshGeneration: "gen-42",
            parentEnvironmentId: ENV_A,
            parentThreadId: PARENT_THREAD,
            parentTitle: "Confined Parent",
          };
          const scopeLayer = Layer.succeed(McpInvocationContext.McpInvocationContext, {
            environmentId: ENV_B,
            requestNamespace: "client:mesh-sess-launch",
            thread: undefined,
            client: {
              sessionId: "mesh-sess-launch",
              label: "Source Machine",
              access: "auto",
              linked: true,
              meshControllerId: remotePrincipal.meshControllerId,
              meshGeneration: remotePrincipal.meshGeneration,
              senderThread: {
                environmentId: ENV_A,
                threadId: PARENT_THREAD,
                title: "Confined Parent",
              },
            },
            confinement: "container",
            remoteConfinedPrincipal: remotePrincipal,
            issuedAt: 0,
            capabilities: new Set(["orchestration" as const]),
          });

          const layerDeps = Layer.mergeAll(
            layerSupport,
            ProviderRegistryMock.layer([]),
            layerWrappedLaunch,
            scopeLayer,
            DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer)),
          );
          const built = yield* Layer.build(
            McpToolAccess.HandlersLayer.layer(ProjectHandlers.layer).pipe(
              Layer.provideMerge(layerDeps),
            ),
          );
          const toolkit = yield* ProjectToolkit.pipe(Effect.provideContext(built));
          const callLaunch = (params: Parameters<typeof toolkit.handle<"noli_thread_launch">>[1]) =>
            toolkit.handle("noli_thread_launch", params).pipe(
              Stream.unwrap,
              Stream.runCollect,
              Effect.map((items) => items.at(-1)?.result),
              Effect.provideContext(built),
            );

          expect(
            yield* callLaunch({
              projectId,
              title: "Root Escape",
              message: "Try host root",
              workspaceStrategy: { type: "root" },
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(
            yield* callLaunch({
              projectId,
              title: "Existing Escape",
              message: "Try existing worktree",
              workspaceStrategy: { type: "existing_worktree", worktreePath: "/tmp/wt" },
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(
            yield* callLaunch({
              title: "Scratch Escape",
              message: "Try scratch",
              scratch: true,
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(
            yield* callLaunch({
              projectId,
              title: "Spoofed Parent",
              message: "Try spoofing parent",
              delegatedFrom: {
                environmentId: ENV_A,
                threadId: ThreadId.make("thread:someone-else"),
                title: "Spoof",
              },
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(
            yield* callLaunch({
              projectId,
              title: "Review PR Escape",
              message: "Try review thread",
              reviewPullRequest: "https://github.com/org/repo/pull/1",
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(
            yield* callLaunch({
              projectId,
              title: "Workflow Run Escape",
              message: "Try workflow run origin",
              workflowRun: {
                environmentId: ENV_A,
                runId: "wf-run-1",
                workflow: "deploy",
                step: "ship",
              },
            }),
          ).toMatchObject({ code: "capability_denied" });
          expect(launched).toHaveLength(0);

          const okRes = yield* callLaunch({
            projectId,
            title: "Confined Child",
            message: "Do isolated work",
          });
          expect(okRes).toMatchObject({ projectId });
          expect(launched).toHaveLength(1);
          expect(launched[0]).toMatchObject({
            projectId,
            executionTarget: "container",
            workspaceStrategy: { type: "worktree", startFromOrigin: true },
            linkOrigin: { sessionId: "mesh-sess-launch", label: "Source Machine" },
            delegatedFrom: {
              environmentId: ENV_A,
              threadId: PARENT_THREAD,
              title: "Confined Parent",
            },
          });
        }),
      ),
  );

  it.effect(
    "ThreadLaunchService.resolveLaunchExecutionTarget skips foreign-environment delegatedFrom while enforcing ContainerTarget on local callers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectId = ProjectId.make("project:resolve-exec-target");
          const localContainerThread = ThreadId.make("thread:local-container-caller");
          const modelSelection = {
            instanceId: ProviderInstanceId.make("claudeAgent"),
            model: "claude-opus",
          };
          const localContainerRecord: ContainerRecord = {
            threadId: localContainerThread,
            projectId,
            executionTarget: "container",
            workspaceMode: "bind_worktree",
            worktreePath: "/tmp/wt/local-container",
            projectRootPath: "/tmp/repo",
            containerId: "cid-local",
            engineId: "engine-1",
            image: "buildpack-deps:noble-scm",
            toolsVolume: "vol-tools",
            gitdirVolume: "vol-git",
            homeVolume: "vol-home",
            baseRef: "main",
            baseCommit: "0".repeat(40),
            generation: 1,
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
            createdAt: BASE_ISO,
            updatedAt: BASE_ISO,
          };

          const containerTargetService = ContainerTarget.makeFromLookup(
            (threadId) =>
              Effect.succeed(
                threadId === localContainerThread
                  ? {
                      kind: "found" as const,
                      thread: {
                        id: localContainerThread,
                        projectId,
                        executionTarget: "container" as const,
                        lineage: { parentThreadId: null, relationshipToParent: null },
                      },
                    }
                  : { kind: "missing" as const },
              ),
            {
              get: (threadId) =>
                Effect.succeed(threadId === localContainerThread ? localContainerRecord : null),
            },
          );

          const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({
            prefix: "noli-launch-target-",
            name: "mcp-launch-target",
            environmentDescriptor: descriptorOf(ENV_B, "Target", {
              containers: true,
              containerConfinement: true,
            }),
          });
          const layerRealLaunch = Layer.fresh(ThreadLaunch.layer).pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.succeed(ContainerTarget.ContainerTarget, containerTargetService),
                layerBase,
              ),
            ),
          );
          const built = yield* Layer.build(layerRealLaunch);
          const launchService = Context.get(built, ThreadLaunch.ThreadLaunchService);

          // 1. Foreign-environment delegatedFrom skips local ContainerTarget and resolves executionTarget="container"
          // (advancing past resolveLaunchExecutionTarget to the container worktree check).
          const remoteDelegatedFailure = yield* launchService
            .launch({
              commandId: CommandId.make("cmd-remote-delegated-1"),
              projectId,
              title: "Remote Child",
              modelSelection,
              runtimeMode: "auto",
              interactionMode: "default",
              executionTarget: "container",
              workspaceStrategy: { type: "root" },
              createdBy: "agent",
              creationSource: "mcp",
              delegatedFrom: {
                environmentId: ENV_A,
                threadId: PARENT_THREAD,
                title: "Remote Parent",
              },
              launchedFrom: {
                environmentId: ENV_A,
                threadId: PARENT_THREAD,
              },
            })
            .pipe(Effect.flip);
          expect(remoteDelegatedFailure._tag).toBe("ThreadLaunchError");
          if (remoteDelegatedFailure._tag === "ThreadLaunchError") {
            expect(remoteDelegatedFailure.operation).toBe("provision-worktree");
            expect(String(remoteDelegatedFailure.cause)).toContain("dedicated worktree");
          }

          // 2. Local-environment container caller is still resolved by ContainerTarget and refused executionTarget="host".
          const localEscalationFailure = yield* launchService
            .launch({
              commandId: CommandId.make("cmd-local-escalation-1"),
              projectId,
              title: "Local Host Escape",
              modelSelection,
              runtimeMode: "auto",
              interactionMode: "default",
              executionTarget: "host",
              workspaceStrategy: { type: "root" },
              createdBy: "agent",
              creationSource: "mcp",
              delegatedFrom: {
                environmentId: ENV_B,
                threadId: localContainerThread,
                title: "Local Container",
              },
            })
            .pipe(Effect.flip);
          expect(localEscalationFailure._tag).toBe("ThreadLaunchError");
          if (localEscalationFailure._tag === "ThreadLaunchError") {
            expect(localEscalationFailure.operation).toBe("create-thread");
            expect(String(localEscalationFailure.cause)).toContain("cannot launch a Host thread");
          }

          // 3. Unknown local-environment caller still fails closed on ContainerTarget "unknown".
          const localUnknownFailure = yield* launchService
            .launch({
              commandId: CommandId.make("cmd-local-unknown-1"),
              projectId,
              title: "Missing Local Caller",
              modelSelection,
              runtimeMode: "auto",
              interactionMode: "default",
              executionTarget: "container",
              workspaceStrategy: { type: "root" },
              createdBy: "agent",
              creationSource: "mcp",
              delegatedFrom: {
                environmentId: ENV_B,
                threadId: ThreadId.make("thread:missing-local-caller"),
                title: "Missing Local",
              },
            })
            .pipe(Effect.flip);
          expect(localUnknownFailure._tag).toBe("ThreadLaunchError");
          if (localUnknownFailure._tag === "ThreadLaunchError") {
            expect(localUnknownFailure.operation).toBe("create-thread");
            expect(String(localUnknownFailure.cause)).toContain(
              "container target state is unknown",
            );
          }
        }),
      ),
  );

  it.effect(
    "McpToolAccess.writesThreads checks remoteConfinedPrincipal before mode/link checks and returns uniform thread_not_found",
    () =>
      Effect.gen(function* () {
        const ownedChild = ThreadId.make("thread:owned-child");
        const hostFullAccessThread = ThreadId.make("thread:host-full-access");
        const otherLinkChild = ThreadId.make("thread:other-link-child");
        const missingThread = ThreadId.make("thread:does-not-exist");

        const principal: RemoteConfinedPrincipal = {
          sessionId: "mesh-sess-oracle",
          meshControllerId: "ctrl-a".repeat(10) + "0000",
          meshGeneration: "gen-1",
          parentEnvironmentId: ENV_A,
          parentThreadId: PARENT_THREAD,
        };
        const scope: McpInvocationContext.McpInvocationScope = {
          environmentId: ENV_B,
          requestNamespace: `remote-confined:${principal.sessionId}:${ENV_A}:${PARENT_THREAD}`,
          thread: undefined,
          client: {
            sessionId: principal.sessionId,
            label: "Source Machine",
            access: "auto",
            linked: true,
            meshControllerId: principal.meshControllerId,
            meshGeneration: principal.meshGeneration,
            senderThread: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent" },
          },
          confinement: "container",
          remoteConfinedPrincipal: principal,
          capabilities: new Set(["orchestration"]),
          issuedAt: 0,
        };

        const shells = new Map([
          [
            ownedChild,
            {
              ...liveThreadShell(ownedChild, { runtimeMode: "auto", interactionMode: "default" }),
              executionTarget: "container" as const,
              linkOrigin: { sessionId: principal.sessionId, label: "Source Machine" },
              delegatedFrom: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent" },
            },
          ],
          [
            hostFullAccessThread,
            {
              ...liveThreadShell(hostFullAccessThread, {
                runtimeMode: "full-access",
                interactionMode: "default",
              }),
              executionTarget: "host" as const,
            },
          ],
          [
            otherLinkChild,
            {
              ...liveThreadShell(otherLinkChild, {
                runtimeMode: "auto",
                interactionMode: "default",
              }),
              executionTarget: "container" as const,
              linkOrigin: { sessionId: "other-link-session", label: "Other Machine" },
              delegatedFrom: { environmentId: ENV_A, threadId: PARENT_THREAD, title: "Parent" },
            },
          ],
        ]);

        const mockThreads = Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getThreadShell: (id: ThreadId) => Effect.succeed(shells.get(id) ?? null),
        } as unknown as ThreadManagementService.ThreadManagementService["Service"]);

        const writeToolkit = Toolkit.make(
          Tool.make("noli_thread_send", {
            description: "Write test thread",
            parameters: Schema.Struct({ threadId: ThreadId }),
            success: Schema.Struct({ ok: Schema.Boolean, threadId: ThreadId }),
            failure: OrchestratorMcpFailure,
            failureMode: "return",
            dependencies: [
              McpInvocationContext.McpInvocationContext,
              ThreadManagementService.ThreadManagementService,
            ],
          }),
        );
        const writeHandlers = McpToolAccess.toLayer(writeToolkit, {
          noli_thread_send: McpToolAccess.writesThreads(
            (params) => [params.threadId],
            (params) => Effect.succeed({ ok: true, threadId: params.threadId }),
          ),
        });
        const builtWrite = yield* Layer.build(
          McpToolAccess.HandlersLayer.layer(writeHandlers).pipe(
            Layer.provideMerge(mockThreads),
            Layer.provideMerge(Layer.succeed(McpInvocationContext.McpInvocationContext, scope)),
          ),
        );
        const builtToolkit = yield* writeToolkit.pipe(Effect.provideContext(builtWrite));

        const runWrite = (threadId: ThreadId) =>
          builtToolkit.handle("noli_thread_send", { threadId }).pipe(
            Stream.unwrap,
            Stream.runCollect,
            Effect.map((items) => items.at(-1)!),
            Effect.provideContext(builtWrite),
          );

        // Missing thread, full-access Host thread, and other-link container thread all yield identical thread_not_found.
        const missingRes = yield* runWrite(missingThread);
        const hostRes = yield* runWrite(hostFullAccessThread);
        const otherLinkRes = yield* runWrite(otherLinkChild);
        expect(missingRes.isFailure).toBe(true);
        expect(hostRes.isFailure).toBe(true);
        expect(otherLinkRes.isFailure).toBe(true);
        expect(missingRes.result).toMatchObject({ code: "thread_not_found" });
        expect(hostRes.result).toMatchObject({ code: "thread_not_found" });
        expect(otherLinkRes.result).toMatchObject({ code: "thread_not_found" });

        // Owned container child succeeds cleanly.
        const ownedRes = yield* runWrite(ownedChild);
        expect(ownedRes.isFailure).toBe(false);
        expect(ownedRes.result).toEqual({ ok: true, threadId: ownedChild });
      }).pipe(Effect.scoped),
  );
});

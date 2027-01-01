// oxlint-disable effecttsgo/node-builtin-import -- drives the ContainerIngress Unix socket with real node:net/node:http streams.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import { expect, it } from "@effect/vitest";
import { ThreadId } from "@noli/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";

const makeTestPathsLayer = Layer.effect(
  ContainerPaths.ContainerPaths,
  Effect.acquireRelease(
    // Keep Unix socket path short under /tmp so macOS's 104-byte sun_path limit never trips.
    Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-cin-")),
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

const layerIngressTest = ContainerIngress.layer.pipe(Layer.provideMerge(makeTestPathsLayer));

const sendIngressAuth = (
  ingressSocketPath: string,
  preface: Record<string, unknown>,
  body: Record<string, unknown>,
): Promise<{ readonly status: number; readonly json: Record<string, unknown> }> =>
  new Promise((resolve, reject) => {
    const rawBody = JSON.stringify(body);
    const socket = NodeNet.createConnection(ingressSocketPath, () => {
      socket.write(
        `${JSON.stringify(preface)}\n` +
          `POST /authorize-provider HTTP/1.1\r\n` +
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

it("restricts ContainerIngress HTTP requests to POST/GET/DELETE /mcp and method-pins Claude paths", () => {
  expect(ContainerIngress.isAllowedContainerIngressRequest("POST", "/mcp")).toBe(true);
  expect(ContainerIngress.isAllowedContainerIngressRequest("GET", "/mcp?session=1")).toBe(true);
  expect(ContainerIngress.isAllowedContainerIngressRequest("DELETE", "/mcp/")).toBe(true);

  expect(ContainerIngress.isAllowedContainerIngressRequest("PUT", "/mcp")).toBe(false);
  expect(ContainerIngress.isAllowedContainerIngressRequest("POST", "/mcp/up/github")).toBe(false);
  expect(ContainerIngress.isAllowedContainerIngressRequest("GET", "/api/settings")).toBe(false);
  expect(ContainerIngress.isAllowedContainerIngressRequest("GET", "/ws")).toBe(false);
  expect(ContainerIngress.isAllowedContainerIngressRequest("GET", "/oauth/callback")).toBe(false);
  expect(ContainerIngress.isAllowedContainerIngressRequest("GET", "/mcp/%2e%2e/api")).toBe(false);

  expect(ContainerIngress.isAllowedClaudeGatewayPath("/v1/messages", "POST")).toBe(true);
  expect(ContainerIngress.isAllowedClaudeGatewayPath("/v1/messages", "GET")).toBe(false);
  expect(ContainerIngress.isAllowedClaudeGatewayPath("/v1/models", "GET")).toBe(true);
  expect(ContainerIngress.isAllowedClaudeGatewayPath("/v1/models", "DELETE")).toBe(false);
  expect(ContainerIngress.isAllowedClaudeGatewayPath("/v1/admin/keys", "POST")).toBe(false);
});

it.live(
  "authorizes only allowlisted Claude paths for matching (thread, generation), blocks HTTP upgrades, and closes sockets on closeThread",
  () =>
    Effect.gen(function* () {
      const paths = yield* ContainerPaths.ContainerPaths;
      const ingress = yield* ContainerIngress.ContainerIngress;
      const threadA = ThreadId.make("thread-ingress-a");
      const threadB = ThreadId.make("thread-ingress-b");

      // Attach a stub HTTP server to accept MCP sockets and hold them open.
      let upgradeReachedApp = false;
      const mcpServer = NodeHttp.createServer((_req, res) => {
        res.writeHead(200);
        res.write("ok");
      });
      mcpServer.on("upgrade", () => {
        upgradeReachedApp = true;
      });
      yield* Effect.addFinalizer(() => Effect.sync(() => mcpServer.close()));
      ingress.attach(mcpServer);

      yield* ingress.registerProviderBinding(threadA, {
        generation: 2,
        allowedHosts: new Set(["api.anthropic.com"]),
        authorize: async ({ method, path }) =>
          ContainerIngress.isAllowedClaudeGatewayPath(path, method)
            ? { allowed: true, injectHeaders: { Authorization: "Bearer host-secret-token" } }
            : { allowed: false, denyStatus: 403, denyReason: "path not allowed" },
      });

      // 1. Valid thread + generation + method + path injects host-side credential.
      const ok = yield* Effect.promise(() =>
        sendIngressAuth(
          paths.ingressSocketPath,
          {
            version: 1,
            thread_id: threadA,
            generation: 2,
            confinement: "container",
            channel: "authorize-provider",
          },
          {
            version: 1,
            thread_id: threadA,
            generation: 2,
            confinement: "container",
            host: "api.anthropic.com",
            method: "POST",
            path: "/v1/messages?beta=true",
          },
        ),
      );
      expect(ok.status).toBe(200);
      expect(ok.json.allowed).toBe(true);
      expect(ok.json.inject_headers).toEqual({ Authorization: "Bearer host-secret-token" });

      // 2. Wrong HTTP method on an allowlisted path is refused.
      const wrongMethod = yield* Effect.promise(() =>
        sendIngressAuth(
          paths.ingressSocketPath,
          {
            version: 1,
            thread_id: threadA,
            generation: 2,
            confinement: "container",
            channel: "authorize-provider",
          },
          {
            version: 1,
            thread_id: threadA,
            generation: 2,
            confinement: "container",
            host: "api.anthropic.com",
            method: "GET",
            path: "/v1/messages",
          },
        ),
      );
      expect(wrongMethod.json.allowed).toBe(false);
      expect(wrongMethod.json.inject_headers).toBeUndefined();

      // 3. Stale generation is refused (403).
      const staleGen = yield* Effect.promise(() =>
        sendIngressAuth(
          paths.ingressSocketPath,
          {
            version: 1,
            thread_id: threadA,
            generation: 1,
            confinement: "container",
            channel: "authorize-provider",
          },
          {
            version: 1,
            thread_id: threadA,
            generation: 1,
            confinement: "container",
            host: "api.anthropic.com",
            method: "POST",
            path: "/v1/messages",
          },
        ),
      );
      expect(staleGen.status).toBe(403);
      expect(staleGen.json.allowed).toBe(false);

      // 4. WebSocket upgrade attempts on ContainerIngress sockets are destroyed before WS handlers run.
      yield* Effect.callback<void>((resume) => {
        const sock = NodeNet.createConnection(paths.ingressSocketPath, () => {
          sock.write(
            `${JSON.stringify({
              version: 1,
              thread_id: threadA,
              generation: 2,
              confinement: "container",
              channel: "mcp",
            })}\nGET /ws HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n`,
          );
        });
        sock.once("close", () => resume(Effect.void));
        sock.once("error", () => resume(Effect.void));
      });
      expect(upgradeReachedApp).toBe(false);

      // 5. Open MCP sockets for threadA and threadB; closeThread(threadA) closes only threadA.
      const openMcp = (threadId: ThreadId) =>
        Effect.callback<NodeNet.Socket>((resume) => {
          const sock = NodeNet.createConnection(paths.ingressSocketPath, () => {
            sock.write(
              `${JSON.stringify({
                version: 1,
                thread_id: threadId,
                generation: 2,
                confinement: "container",
                channel: "mcp",
              })}\nGET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`,
            );
          });
          sock.once("data", () => resume(Effect.succeed(sock)));
        });

      const sockA = yield* openMcp(threadA);
      const sockB = yield* openMcp(threadB);
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          sockA.destroy();
          sockB.destroy();
        }),
      );

      const closedA = Effect.callback<void>((resume) => {
        if (sockA.destroyed || sockA.readableEnded) return resume(Effect.void);
        sockA.once("close", () => resume(Effect.void));
      });

      yield* ingress.closeThread(threadA);
      yield* closedA;
      expect(sockB.destroyed).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(layerIngressTest)),
);

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import type { ResolvedMcpServer } from "@noli/contracts/agentTools";
import { ContainerOperationError } from "@noli/contracts/containers";
import type * as AcpSessionRuntime from "@noli/provider-acp/server/AcpSessionRuntime";
import type { McpProviderSessionConfig } from "@noli/provider-core/server/mcpSession";
import type * as ProviderAdapter from "@noli/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";

import {
  confineSession,
  containedAntigravityMcpSession,
  containedRuntimePolicy,
  stagedFilesOnly,
  withHttpMcpOnly,
} from "./antigravityContainerSession.ts";

const HOST_POLICY = {
  runtimeMode: "approval-required",
  interactionMode: "default",
  cwd: "/host/project",
  sandboxPolicy: { type: "readOnly", writableRoots: ["/host/elsewhere"] },
  workspace: { folders: [], extraRoots: ["/host/other"] },
  environment: { GH_TOKEN: Redacted.make("host-token") },
} as unknown as ProviderAdapter.ProviderAdapterRuntimePolicy;

describe("a container's Antigravity session", () => {
  it.effect("names only HTTP servers whenever it opens, loads, resumes or copies a session", () =>
    Effect.gen(function* () {
      const calls: Array<AcpSessionRuntime.AcpSessionActivationOptions | undefined> = [];
      const record =
        (at: number) =>
        (...args: ReadonlyArray<unknown>) =>
          Effect.sync(() => {
            calls.push(args[at] as AcpSessionRuntime.AcpSessionActivationOptions | undefined);
          });
      const runtime = withHttpMcpOnly({
        newSession: record(0),
        loadSession: record(1),
        resumeSession: record(1),
        forkSession: record(1),
      } as unknown as AcpSessionRuntime.AcpSessionRuntime["Service"]);
      const relay = { name: "noli-code", command: "/host/noli", args: [], env: [] };
      const http = {
        type: "http" as const,
        name: "noli-code",
        url: "http://127.0.0.1:18081/mcp",
        headers: [],
      };
      const activation = { mcpServers: [relay], acpMcpServers: [relay], httpMcpServers: [http] };
      yield* runtime.newSession(activation);
      yield* runtime.loadSession("session", activation);
      yield* runtime.resumeSession("session", activation);
      yield* runtime.forkSession("session", activation);
      expect(calls).toEqual(
        Array.from({ length: 4 }, () => ({
          mcpServers: [http],
          acpMcpServers: [],
          httpMcpServers: [http],
        })),
      );
      // Without options the runtime falls back to the list it was made with.
      yield* runtime.newSession();
      expect(calls.at(-1)).toBeUndefined();
    }),
  );

  it("offers the user's HTTP servers, and none that runs on the host", () => {
    const server = (name: string, transport: ResolvedMcpServer["transport"]) =>
      ({ name, transport }) as ResolvedMcpServer;
    const contained = containedAntigravityMcpSession(
      {
        endpoint: "http://127.0.0.1:4000/mcp",
        tools: {
          servers: [
            server("local", { type: "stdio", command: "npx", args: ["server"], env: [] }),
            server("remote", { type: "http", url: "https://mcp.example.com/mcp", headers: [] }),
          ],
          disabledSkills: [],
          fingerprint: "fixture",
        },
      } as unknown as McpProviderSessionConfig,
      "http://127.0.0.1:18081/mcp",
    );
    expect(contained.endpoint).toBe("http://127.0.0.1:18081/mcp");
    expect(contained.tools?.servers.map(({ name }) => name)).toEqual(["remote"]);
  });

  it("keeps a read-only run read-only without the host's folders and variables", () => {
    expect(containedRuntimePolicy(HOST_POLICY)).toEqual({
      runtimeMode: "approval-required",
      interactionMode: "default",
      cwd: "/workspace",
      sandboxPolicy: { type: "readOnly" },
    });
  });

  it.effect("tells the agent about no host file but its staged attachments", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "noli-agy-staged-" });
      const [staged, other] = [path.join(directory, "staged"), path.join(directory, "other")];
      yield* fileSystem.writeFileString(staged, "attached");
      yield* fileSystem.writeFileString(other, "private");
      const seen = stagedFilesOnly(fileSystem, (candidate) => candidate === staged);
      expect((yield* seen.stat(staged)).type).toBe("File");
      expect(new TextDecoder().decode(yield* seen.readFile(staged))).toBe("attached");
      for (const look of [
        Effect.asVoid(seen.stat(other)),
        Effect.asVoid(seen.readFile(other)),
        Effect.asVoid(seen.readFileString(other)),
        Effect.asVoid(seen.readDirectory(directory)),
        Effect.asVoid(seen.realPath(other)),
        Stream.runDrain(seen.stream(other)),
      ]) {
        const refused = yield* Effect.flip(look);
        expect(refused).toMatchObject({ reason: { _tag: "NotFound" } });
      }
      expect(yield* seen.exists(other)).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("takes its gateway and contains its policy before every call to the agent", () =>
    Effect.gen(function* () {
      const calls: Array<string> = [];
      const policies: Array<unknown> = [];
      let stagingFails = false;
      const call = (name: string) => (input: { readonly runtimePolicy?: unknown }) =>
        Effect.sync(() => {
          calls.push(name);
          if (input.runtimePolicy !== undefined) policies.push(input.runtimePolicy);
        });
      const names = [
        "ensureThread",
        "resumeThread",
        "forkThread",
        "rollbackThread",
        "readThreadSnapshot",
        "startTurn",
        "compactThread",
        "steerTurn",
      ] as const;
      const session = confineSession(
        {
          events: Stream.empty,
          ...Object.fromEntries(names.map((name) => [name, call(name)])),
        } as unknown as ProviderAdapter.ProviderAdapterSessionRuntime,
        {
          bindGateway: Effect.sync(() => void calls.push("bind")),
          stageAttachments: () =>
            stagingFails
              ? Effect.fail(new ContainerOperationError({ operation: "stage", detail: "full" }))
              : Effect.sync(() => void calls.push("stage")),
          classifyExit: () => Effect.succeed(null),
        },
      );
      const input = {
        threadId: "thread",
        runId: "run",
        providerTurnId: "turn",
        providerThread: { id: "provider-thread" },
        message: { text: "Go.", attachments: [] },
        runtimePolicy: HOST_POLICY,
      };
      const { runtimePolicy: _policy, ...withoutPolicy } = input;
      for (const name of names) {
        calls.length = 0;
        const carriesPolicy = !["rollbackThread", "readThreadSnapshot", "steerTurn"].includes(name);
        yield* session[name]!((carriesPolicy ? input : withoutPolicy) as never);
        const carriesMessage = ["startTurn", "compactThread", "steerTurn"].includes(name);
        expect(calls).toEqual(["bind", ...(carriesMessage ? ["stage"] : []), name]);
      }
      expect(policies).toHaveLength(5);
      expect(JSON.stringify(policies)).not.toContain("/host/");

      stagingFails = true;
      calls.length = 0;
      const failures = yield* Effect.all([
        Effect.flip(session.startTurn(input as never)),
        Effect.flip(session.compactThread!(input as never)),
        Effect.flip(session.steerTurn(withoutPolicy as never)),
      ]);
      expect(failures.map((failure) => failure._tag)).toEqual([
        "ProviderAdapterTurnStartError",
        "ProviderAdapterTurnStartError",
        "ProviderAdapterSteerRunError",
      ]);
      expect(calls).toEqual(["bind", "bind", "bind"]);
    }),
  );
});

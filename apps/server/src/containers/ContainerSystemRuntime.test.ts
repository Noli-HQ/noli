// oxlint-disable effecttsgo/node-builtin-import -- a temp folder holds the files made for each container, to see them go.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { AccountId } from "@noli/contracts/accounts";
import { ContainerEngineUnavailable } from "@noli/contracts/containers";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerConfig from "../config.ts";
import type { DockerConnection } from "../docker/DockerEngine.ts";
import * as AntigravityInstallation from "../provider/AntigravityInstallation.ts";
import { makeAntigravityRefresh } from "../provider/antigravityRefresh.ts";
import {
  decodeAntigravityCredential,
  encodeAntigravityCredential,
} from "../provider/antigravitySignIn.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ANTIGRAVITY_CLOUD_CODE_MANIFEST, type CloudCodeManifest } from "./cloudCodeManifest.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerSystemRuntime from "./ContainerSystemRuntime.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import { fakeExecSocket } from "./framedExec.testkit.ts";

const ACCOUNT = AccountId.make("8c3d4e5f-6a7b-4c8d-9e0f-1a2b3c4d5e6f");
const QUALIFIED: CloudCodeManifest = {
  ...ANTIGRAVITY_CLOUD_CODE_MANIFEST,
  recordedWith: { version: "1.5.31", sha256: "0".repeat(64) },
  routes: {
    "cloudcode-pa.googleapis.com": [{ method: "POST", path: "/v1internal:retrieveUserQuota" }],
    "daily-cloudcode-pa.googleapis.com": [],
  },
};
const RECORD = {
  token: {
    access_token: "access-1",
    refresh_token: "refresh-1",
    expiry: "2099-01-01T00:00:00Z",
  },
  id_token_email: "person@example.com",
};

interface CommandResult {
  readonly exitCode?: number;
  readonly stderr?: string;
  /** What the command leaves in its token file. */
  readonly tokenFile?: string;
}

/** An engine and bridge that record what was asked of them. */
const makeMachine = (options: {
  readonly stateDir: string;
  readonly isolated?: boolean;
  readonly manifest?: CloudCodeManifest;
  readonly command?: CommandResult;
  readonly engineDown?: boolean;
  readonly leftovers?: ReadonlyArray<string>;
}) => {
  const state = {
    docker: [] as Array<string>,
    created: [] as Array<Record<string, unknown>>,
    registered: new Set<string>(options.leftovers),
    binding: undefined as ContainerIngress.ContainerProviderAuthBinding | undefined,
    attached: undefined as ContainerBroker.BrokerAttachInput | undefined,
    closed: 0,
    /** Every argument and variable a process was started with, which others can read. */
    visible: [] as Array<string>,
    /** What went over a command's input. */
    inputs: [] as Array<string>,
    tokenFile: undefined as string | undefined,
  };
  const { stateDir } = options;
  const connection = {
    endpoint: { socketPath: "/var/run/docker.sock" },
    info: { id: "engine" },
    send: (operation: string, _method: string, path: string, body?: Record<string, unknown>) =>
      Effect.sync(() => {
        state.docker.push(`${operation} ${decodeURIComponent(path)}`);
        if (operation === "createSystemContainer") {
          state.created.push(body ?? {});
          return { status: 201, body: { Id: "container-id" } };
        }
        return { status: operation === "inspectSystemImage" ? 200 : 204, body: null };
      }),
  } as unknown as DockerConnection;
  const at = (...segments: ReadonlyArray<string>) => NodePath.join(stateDir, ...segments);
  const layer = ContainerSystemRuntime.layerWith(options.manifest ?? QUALIFIED).pipe(
    Layer.provide(
      Layer.mergeAll(
        ServerSettings.layerTest({
          containerPolicy: { isolateProviderAuth: options.isolated ?? true },
        }),
        Layer.succeed(ContainerRuntime.ContainerRuntime, {
          connectEngine: () =>
            options.engineDown === true
              ? Effect.fail(new ContainerEngineUnavailable({ reason: "Docker is stopped." }))
              : Effect.succeed({
                  connection,
                  identity: {
                    uid: 1000,
                    gid: 1000,
                    harnessUser: "1000:1000",
                    bridgeUser: "65532:1000",
                  },
                }),
          writeCABundle: (name: string) =>
            Effect.sync(() => {
              NodeFS.mkdirSync(at("ca", name), { recursive: true });
              return at("ca", name);
            }),
        } as unknown as ContainerRuntime.ContainerRuntime["Service"]),
        Layer.succeed(ContainerToolsVolume.ContainerToolsVolume, {
          ensureToolsVolume: () => Effect.succeed({ volumeName: "noli-tools", arch: "arm64" }),
        }),
        Layer.succeed(ContainerPaths.ContainerPaths, {
          caDirFor: (name: string) => at("ca", name),
          passwdPathFor: (name: string) => at(`${name}.passwd`),
          groupPathFor: (name: string) => at(`${name}.group`),
        } as unknown as ContainerPaths.ContainerPaths["Service"]),
        Layer.succeed(ContainerStore.ContainerStore, {
          listRuntimeResources: () =>
            Effect.sync(() => [
              ...[...state.registered].map((name) => ({
                kind: "container",
                name,
                role: "system-auth-exchange",
              })),
              { kind: "container", name: "a-thread", role: "thread-container" },
            ]),
          registerRuntimeResource: ({ name }: { readonly name: string }) =>
            Effect.sync(() => void state.registered.add(name)),
          setRuntimeResourceDockerId: () => Effect.void,
          removeRuntimeResource: ({ name }: { readonly name: string }) =>
            Effect.sync(() => void state.registered.delete(name)),
        } as unknown as ContainerStore.ContainerStore["Service"]),
        Layer.succeed(ContainerIngress.ContainerIngress, {
          registerProviderBinding: (
            _threadId: string,
            binding: ContainerIngress.ContainerProviderAuthBinding,
          ) => Effect.sync(() => void (state.binding = binding)),
          closeThread: () => Effect.sync(() => void (state.closed += 1)),
        } as unknown as ContainerIngress.ContainerIngress["Service"]),
        Layer.succeed(ContainerBroker.ContainerBroker, {
          prepareCA: () => Effect.succeed("CA"),
          attach: (input: ContainerBroker.BrokerAttachInput) =>
            Effect.sync(() => {
              state.attached = input;
              return { ok: true, tainted: false };
            }),
          detach: () => Effect.void,
          execStdioSpec: (input: {
            readonly env: ReadonlyArray<string>;
            readonly cmd: ReadonlyArray<string>;
          }) =>
            Effect.sync(() => {
              state.visible.push(...input.env, ...input.cmd);
              return { command: "broker", args: input.cmd };
            }),
          openExecStream: (input: {
            readonly env: ReadonlyArray<string>;
            readonly cmd: ReadonlyArray<string>;
          }) =>
            Effect.sync(() => {
              state.visible.push(...input.env, ...input.cmd);
              return fakeExecSocket((stdin) => {
                if (input.cmd[0] === "/bin/cat") {
                  return state.tokenFile === undefined
                    ? { exitCode: 1 }
                    : { stdout: state.tokenFile };
                }
                if (input.cmd[0] === "/bin/sh") {
                  state.inputs.push(stdin);
                  state.tokenFile = stdin;
                  return {};
                }
                return { stdout: '{"status":"SUCCESS"}' };
              });
            }),
        } as unknown as ContainerBroker.ContainerBroker["Service"]),
        Layer.succeed(
          ChildProcessSpawner.ChildProcessSpawner,
          ChildProcessSpawner.make(() =>
            Effect.sync(() => {
              const { exitCode = 0, stderr = "", tokenFile } = options.command ?? {};
              if (tokenFile !== undefined) state.tokenFile = tokenFile;
              return ChildProcessSpawner.makeHandle({
                pid: ChildProcessSpawner.ProcessId(1),
                exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(exitCode)),
                exitStatus: Effect.succeed({
                  _tag: "Exited",
                  code: ChildProcessSpawner.ExitCode(exitCode),
                }),
                isRunning: Effect.succeed(false),
                kill: () => Effect.void,
                stdin: Sink.drain,
                stdout: Stream.empty,
                stderr: Stream.make(new TextEncoder().encode(stderr)),
                all: Stream.empty,
                getInputFd: () => Sink.drain,
                getOutputFd: () => Stream.empty,
                unref: Effect.succeed(Effect.void),
              });
            }),
          ),
        ),
      ),
    ),
  );
  const expectNothingLeft = () => {
    expect([...state.registered]).toEqual([]);
    expect(state.docker.at(-1)).toMatch(/^removeSystemContainer /);
    expect(state.closed).toBe(state.created.length);
    expect(NodeFS.readdirSync(stateDir).filter((name) => name !== "ca")).toEqual([]);
    expect(NodeFS.readdirSync(at("ca"))).toEqual([]);
  };
  return { state, layer, expectNothingLeft };
};

const tempState = Effect.acquireRelease(
  Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-sys-")),
  (directory) => Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
);

describe("ContainerSystemRuntime", () => {
  it.effect("exchanges a credential with its issuer and nobody else, then leaves nothing", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      const machine = makeMachine({ stateDir, leftovers: ["left-by-a-crash"] });
      const { state } = machine;
      yield* Effect.gen(function* () {
        const runtime = yield* ContainerSystemRuntime.ContainerSystemRuntime;
        const file = yield* runtime.withAuthExchange(
          { accountId: ACCOUNT, purpose: "refresh", credentialFile: "refresh-secret" },
          (exchange) => exchange.readCredentialFile,
        );
        expect(file).toBe("refresh-secret");
        machine.expectNothingLeft();

        // The credential went over an input, and no process or container setting shows it.
        expect(state.inputs).toEqual(["refresh-secret"]);
        expect([...state.visible, JSON.stringify(state.created)].join("\n")).not.toContain(
          "refresh-secret",
        );
        const [body] = state.created;
        const host = body?.HostConfig as {
          readonly NetworkMode: string;
          readonly Mounts: ReadonlyArray<{ readonly Target: string; readonly ReadOnly: boolean }>;
        };
        expect(host.NetworkMode).toBe("none");
        expect(host.Mounts.map((mount) => mount.Target)).toEqual([
          "/noli/ca",
          "/etc/passwd",
          "/etc/group",
          "/noli/bin",
        ]);
        expect(host.Mounts.every((mount) => mount.ReadOnly)).toBe(true);

        expect(state.attached).toMatchObject({
          allowedHosts: [],
          gatewayHosts: ["oauth2.googleapis.com"],
        });
        const allowed = (request: { host?: string; method?: string; path?: string }) =>
          Effect.promise(() =>
            state.binding!.authorize({
              host: "oauth2.googleapis.com",
              method: "POST",
              path: "/token",
              ...request,
            }),
          ).pipe(Effect.map((decision) => decision.allowed));
        expect(yield* allowed({})).toBe(true);
        for (const request of [
          { method: "GET" },
          { path: "/revoke" },
          { path: "/token?x=1" },
          { host: "cloudcode-pa.googleapis.com" },
        ]) {
          expect(yield* allowed(request)).toBe(false);
        }

        // An earlier run's container went first, once, and no thread's did.
        const removed = () => state.docker.filter((entry) => entry.startsWith("remove"));
        expect(removed()[0]).toContain("left-by-a-crash");
        expect(removed()).toHaveLength(2);
      }).pipe(Effect.provide(machine.layer));
    }).pipe(Effect.scoped),
  );

  it.effect("cleans up after a failed and an interrupted exchange", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      const machine = makeMachine({ stateDir });
      yield* Effect.gen(function* () {
        const runtime = yield* ContainerSystemRuntime.ContainerSystemRuntime;
        const failed = yield* Effect.flip(
          runtime.withAuthExchange({ accountId: ACCOUNT, purpose: "sign-in" }, () =>
            Effect.fail("not signed in" as const),
          ),
        );
        expect(failed).toBe("not signed in");
        machine.expectNothingLeft();

        const entered = yield* Deferred.make<void>();
        const fiber = yield* Effect.forkChild(
          runtime.withAuthExchange({ accountId: ACCOUNT, purpose: "sign-in" }, () =>
            Effect.andThen(Deferred.succeed(entered, undefined), Effect.never),
          ),
        );
        yield* Deferred.await(entered);
        expect(machine.state.registered.size).toBe(1);
        yield* Fiber.interrupt(fiber);
        machine.expectNothingLeft();
      }).pipe(Effect.provide(machine.layer));
    }).pipe(Effect.scoped),
  );

  it.effect("reads usage with a placeholder, and adds the access token at the gateway only", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      const machine = makeMachine({ stateDir });
      const { state } = machine;
      yield* Effect.gen(function* () {
        const runtime = yield* ContainerSystemRuntime.ContainerSystemRuntime;
        const result = yield* runtime.withReadOnlyOperation(
          { accountId: ACCOUNT, accessToken: Effect.succeed("access-secret") },
          Effect.succeed,
        );
        expect(result).toEqual({ exitCode: 0, stdout: '{"status":"SUCCESS"}', stderr: "" });
        machine.expectNothingLeft();
        const everything = [...state.visible, ...state.inputs, JSON.stringify(state.created)];
        expect(everything.join("\n")).not.toMatch(/access-secret|refresh_token/);
        expect(state.attached?.gatewayHosts).not.toContain("oauth2.googleapis.com");
        expect(state.binding?.cloudCodeManifest).toBe(QUALIFIED);
        const decision = yield* Effect.promise(() =>
          state.binding!.authorize({
            host: "cloudcode-pa.googleapis.com",
            method: "POST",
            path: "/v1internal:retrieveUserQuota",
          }),
        );
        expect(decision.injectHeaders).toEqual({ Authorization: "Bearer access-secret" });
      }).pipe(Effect.provide(machine.layer));
    }).pipe(Effect.scoped),
  );

  it.effect("starts nothing without the policy, or without recorded operations to read with", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      const read = ContainerSystemRuntime.ContainerSystemRuntime.pipe(
        Effect.flatMap((runtime) =>
          runtime.withReadOnlyOperation(
            { accountId: ACCOUNT, accessToken: Effect.succeed("access-1") },
            Effect.succeed,
          ),
        ),
      );
      const exchange = ContainerSystemRuntime.ContainerSystemRuntime.pipe(
        Effect.flatMap((runtime) =>
          runtime.withAuthExchange(
            { accountId: ACCOUNT, purpose: "sign-in" },
            (session) => session.readCredentialFile,
          ),
        ),
      );
      const open = makeMachine({ stateDir, isolated: false });
      yield* Effect.flip(read.pipe(Effect.provide(open.layer)));
      yield* Effect.flip(exchange.pipe(Effect.provide(open.layer)));
      expect(open.state.docker).toEqual([]);
      const unqualified = makeMachine({ stateDir, manifest: ANTIGRAVITY_CLOUD_CODE_MANIFEST });
      yield* Effect.flip(read.pipe(Effect.provide(unqualified.layer)));
      expect(unqualified.state.docker).toEqual([]);
    }).pipe(Effect.scoped),
  );
});

describe("Antigravity refresh in a container", () => {
  const renewed = JSON.stringify({
    token: { access_token: "access-2", expiry: "2099-06-01T00:00:00Z" },
    id_token_email: "person@example.com",
  });
  const refreshOn = Effect.fn("refreshOn")(function* (
    machine: ReturnType<typeof makeMachine>,
    isolateProviderAuth = true,
  ) {
    let hostClients = 0;
    const executable = Effect.sync(() => {
      hostClients += 1;
      return { executablePath: "/nonexistent/agy", version: "1.5.31" };
    });
    const result = yield* makeAntigravityRefresh.pipe(
      Effect.flatMap((refresher) =>
        refresher.refresh({ accountId: ACCOUNT, credential: encodeAntigravityCredential(RECORD) }),
      ),
      Effect.result,
      Effect.provide(
        Layer.mergeAll(
          machine.layer,
          Layer.succeed(AntigravityInstallation.AntigravityInstallation, {
            resolve: () => executable,
            acquire: () => executable,
            compatibility: () => Effect.undefined,
          }),
          ServerSettings.layerTest({ containerPolicy: { isolateProviderAuth } }),
        ),
      ),
    );
    return { result, hostClients };
  });

  it.effect("trusts the renewed file over the command's exit, and keeps the refresh token", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      // The usage request fails under issuer-only access, after the token was renewed.
      const machine = makeMachine({
        stateDir,
        command: { exitCode: 1, stderr: "usage denied. Please sign in.", tokenFile: renewed },
      });
      const { result, hostClients } = yield* refreshOn(machine);
      expect(hostClients).toBe(0);
      expect(result._tag).toBe("Success");
      if (result._tag !== "Success") return;
      const record = decodeAntigravityCredential(result.success);
      expect(record?.token).toMatchObject({
        access_token: "access-2",
        refresh_token: "refresh-1",
      });
      machine.expectNothingLeft();
    }).pipe(
      Effect.scoped,
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "noli-sys-refresh-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
  );

  it.effect("rejects an account only when Google refuses its grant", () =>
    Effect.gen(function* () {
      const stateDir = yield* tempState;
      const cases: ReadonlyArray<
        readonly [string, Omit<Parameters<typeof makeMachine>[0], "stateDir">]
      > = [
        ["rejected", { command: { exitCode: 1, stderr: "invalid_grant" } }],
        // Denied usage access says the same words, and proves nothing about the sign-in.
        ["transient", { command: { exitCode: 1, stderr: "Please sign in." } }],
        ["transient", { engineDown: true }],
      ];
      for (const [reason, options] of cases) {
        const { result } = yield* refreshOn(makeMachine({ stateDir, ...options }));
        expect(result._tag === "Failure" && result.failure.reason).toBe(reason);
      }
      // A machine that keeps sign-ins on the host runs its own client and never asks for Docker.
      const native = makeMachine({ stateDir, isolated: false });
      expect((yield* refreshOn(native, false)).hostClients).toBe(1);
      expect(native.state.docker).toEqual([]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "noli-sys-refresh-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
  );
});

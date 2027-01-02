import * as NodeNet from "node:net";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import { assert, describe, expect, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerWorkspaceSeed from "./ContainerWorkspaceSeed.ts";

const makeTempGitRepo = Effect.fn("test.makeTempGitRepo")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "noli-ws-seed-" }));
  const repo = path.join(root, "repo");
  yield* fs.makeDirectory(repo, { recursive: true });
  const runGit = (...args: ReadonlyArray<string>) =>
    Effect.scoped(
      Effect.gen(function* () {
        const handle = yield* spawner.spawn(
          ChildProcess.make("git", ["-C", repo, ...args], {
            cwd: repo,
            extendEnv: true,
            env: {
              GIT_CONFIG_NOSYSTEM: "1",
              GIT_CONFIG_GLOBAL: "/dev/null",
              GIT_AUTHOR_NAME: "Test User",
              GIT_AUTHOR_EMAIL: "test@example.com",
              GIT_COMMITTER_NAME: "Test User",
              GIT_COMMITTER_EMAIL: "test@example.com",
            },
            stdout: "pipe",
            stderr: "pipe",
          }),
        );
        const code = yield* handle.exitCode;
        expect(code).toBe(0);
      }),
    );
  yield* runGit("init", "-b", "main");
  yield* fs.writeFileString(path.join(repo, "hello.txt"), "hello world\n");
  yield* runGit("add", "hello.txt");
  yield* runGit("commit", "-m", "initial commit");
  return { root, repo };
});

const readGitStdout = Effect.fn("test.readGitStdout")(function* (
  cwd: string,
  args: ReadonlyArray<string>,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  return (yield* spawner.string(
    ChildProcess.make("git", ["-C", cwd, ...args], {
      cwd,
      extendEnv: true,
      env: { GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null" },
    }),
  )).trim();
});

const encodeExitFrame = (exitCode: number): Buffer => {
  const buf = Buffer.allocUnsafe(4);
  buf.writeInt32BE(exitCode, 0);
  return ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EXIT, buf);
};

/** Opens a real local TCP loopback socket pair so ContainerBroker exec framing runs over genuine NodeNet.Socket. */
const openSocketPair = (
  onServerSocket: (serverSocket: NodeNet.Socket) => void,
): Effect.Effect<NodeNet.Socket> =>
  Effect.promise(
    () =>
      new Promise<NodeNet.Socket>((resolve, reject) => {
        const server = NodeNet.createServer((serverSock) => {
          server.close();
          serverSock.on("error", () => {});
          onServerSocket(serverSock);
        });
        server.once("error", reject);
        server.listen(0, "127.0.0.1", () => {
          const addr = server.address();
          if (addr === null || typeof addr === "string") {
            server.close();
            reject(new Error("Could not bind ephemeral loopback server"));
            return;
          }
          const client = NodeNet.createConnection({ host: "127.0.0.1", port: addr.port }, () => {
            resolve(client);
          });
          client.once("error", (err) => {
            server.close();
            reject(err);
          });
        });
      }),
  );

const makeRecord = (overrides: Partial<ContainerRecord> = {}): ContainerRecord => ({
  threadId: ThreadId.make("t-seed-1"),
  projectId: ProjectId.make("p-seed-1"),
  executionTarget: "container",
  workspaceMode: "volume",
  worktreePath: null,
  projectRootPath: "/tmp/repo",
  containerId: null,
  engineId: "engine-1",
  image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
  toolsVolume: null,
  gitdirVolume: ContainerRuntime.gitdirVolumeName(ThreadId.make("t-seed-1")),
  homeVolume: ContainerRuntime.homeVolumeName(ThreadId.make("t-seed-1")),
  baseRef: null,
  baseCommit: null,
  generation: 1,
  revision: 1,
  desiredRevision: 1,
  configDigest: null,
  forceDelete: false,
  deleteBlockedReason: null,
  worktreeRemovedAt: null,
  desiredState: "running",
  actualState: "absent",
  taintReason: null,
  lastError: null,
  createdAt: "2027-01-01T00:00:00.000Z",
  updatedAt: "2027-01-01T00:00:00.000Z",
  ...overrides,
});

describe("ContainerWorkspaceSeed pure helpers", () => {
  it("buildVolumeGitConfig writes self-contained /workspace worktree config with zero alternates", () => {
    const config = ContainerWorkspaceSeed.buildVolumeGitConfig([
      { name: "origin", fetchUrl: "https://github.com/Noli-HQ/noli.git" },
      { name: "bad name; rm -rf", fetchUrl: "https://example.com/evil.git" },
    ]);
    expect(config).toContain("worktree = /workspace");
    expect(config).toContain("directory = /workspace");
    expect(config).toContain("directory = /noli/gitdir");
    expect(config).toContain('[remote "origin"]');
    expect(config).not.toContain("alternates");
    expect(config).not.toContain("bad name");
  });

  it("canRecreateInterruptedSeed preserves seeded or previously exposed volumes and permits clean retention-purged reseed", () => {
    const fresh = makeRecord();
    expect(ContainerWorkspaceSeed.canRecreateInterruptedSeed(fresh, null)).toBe(true);

    expect(
      ContainerWorkspaceSeed.canRecreateInterruptedSeed(fresh, {
        threadId: fresh.threadId,
        claudeVolume: null,
        codexVolume: null,
        opencodeVolume: null,
        antigravityVolume: null,
        workspaceVolume: ContainerRuntime.workspaceVolumeName(fresh.threadId),
        workspaceSeededAt: "2027-01-01T00:01:00.000Z",
        uncommittedFiles: 0,
        purgeAfter: null,
        retentionBlockedReason: null,
        volumeLayout: 3,
        gitdirSeededAt: "2027-01-01T00:01:00.000Z",
        threadBranch: "main",
        overlayDesired: null,
        overlayMounted: null,
        clearHomePending: false,
        blockedOverflow: 0,
      }),
    ).toBe(false);

    // Exposed container (containerId set or workContainerAdmitted === true) must NOT recreate.
    expect(
      ContainerWorkspaceSeed.canRecreateInterruptedSeed(makeRecord({ containerId: "cid-1" }), null),
    ).toBe(false);
    expect(
      ContainerWorkspaceSeed.canRecreateInterruptedSeed(makeRecord({ generation: 1 }), {
        threadId: fresh.threadId,
        claudeVolume: null,
        codexVolume: null,
        opencodeVolume: null,
        antigravityVolume: null,
        workspaceVolume: ContainerRuntime.workspaceVolumeName(fresh.threadId),
        workspaceSeededAt: null,
        workContainerAdmitted: true,
        uncommittedFiles: null,
        purgeAfter: null,
        retentionBlockedReason: null,
        volumeLayout: 3,
        gitdirSeededAt: null,
        threadBranch: "main",
        overlayDesired: null,
        overlayMounted: null,
        clearHomePending: false,
        blockedOverflow: 0,
      }),
    ).toBe(false);
    // An interrupted post-retention re-seed at generation > 1 with workContainerAdmitted === false CAN recreate.
    expect(
      ContainerWorkspaceSeed.canRecreateInterruptedSeed(makeRecord({ generation: 2 }), {
        threadId: fresh.threadId,
        claudeVolume: null,
        codexVolume: null,
        opencodeVolume: null,
        antigravityVolume: null,
        workspaceVolume: ContainerRuntime.workspaceVolumeName(fresh.threadId),
        workspaceSeededAt: null,
        workContainerAdmitted: false,
        uncommittedFiles: null,
        purgeAfter: null,
        retentionBlockedReason: null,
        volumeLayout: 3,
        gitdirSeededAt: null,
        threadBranch: "main",
        overlayDesired: null,
        overlayMounted: null,
        clearHomePending: false,
        blockedOverflow: 0,
      }),
    ).toBe(true);

    // Cleanly retention-purged archived thread cleared volume columns -> safe to reseed on unarchive.
    expect(
      ContainerWorkspaceSeed.canRecreateInterruptedSeed(
        makeRecord({ generation: 3, actualState: "absent", gitdirVolume: null }),
        {
          threadId: fresh.threadId,
          claudeVolume: null,
          codexVolume: null,
          opencodeVolume: null,
          antigravityVolume: null,
          workspaceVolume: null,
          workspaceSeededAt: null,
          uncommittedFiles: null,
          purgeAfter: null,
          retentionBlockedReason: null,
          volumeLayout: 3,
          gitdirSeededAt: null,
          threadBranch: "main",
          overlayDesired: null,
          overlayMounted: null,
          clearHomePending: false,
          blockedOverflow: 0,
        },
      ),
    ).toBe(true);
  });
});

describe("ContainerWorkspaceSeed service", () => {
  it.effect(
    "pins refs/noli/bases/<slug>, streams pack-objects into non-root harness_user index-pack, commits workspace_seeded_at, and never reseeds existing volumes",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const { repo } = yield* makeTempGitRepo();
          const headSha = yield* readGitStdout(repo, ["rev-parse", "HEAD"]);
          const threadId = ThreadId.make("t-seed-nonroot");
          const projectId = ProjectId.make("p-seed-nonroot");

          let record: ContainerRecord | null = makeRecord({
            threadId,
            projectId,
            projectRootPath: repo,
            engineId: null,
          });
          let meta: ContainerStore.ContainerRuntimeMeta = {
            threadId,
            claudeVolume: null,
            codexVolume: null,
            opencodeVolume: null,
            antigravityVolume: null,
            workspaceVolume: null,
            workspaceSeededAt: null,
            uncommittedFiles: null,
            purgeAfter: null,
            retentionBlockedReason: null,
            volumeLayout: 3,
            gitdirSeededAt: null,
            threadBranch: null,
            overlayDesired: null,
            overlayMounted: null,
            clearHomePending: false,
            blockedOverflow: 0,
          };

          const seedContainerCreates: Array<ContainerRuntime.CreateSeedHelperContainerInput> = [];
          const execCalls: Array<{ readonly user: string; readonly cmd: ReadonlyArray<string> }> =
            [];
          const receivedPackChunks: Array<Buffer> = [];
          const removedSeedContainers: Array<string> = [];

          const storeLayer = Layer.effect(
            ContainerStore.ContainerStore,
            Effect.map(ContainerStore.ContainerStore, (empty) =>
              ContainerStore.ContainerStore.of({
                ...empty,
                get: () => Effect.succeed(record),
                getRuntimeMeta: () => Effect.succeed(meta),
                updateState: (_id, patch) =>
                  Effect.sync(() => {
                    if (record !== null) {
                      record = {
                        ...record,
                        engineId: patch.engineId !== undefined ? patch.engineId : record.engineId,
                        gitdirVolume:
                          patch.gitdirVolume !== undefined
                            ? patch.gitdirVolume
                            : record.gitdirVolume,
                        baseRef: patch.baseRef !== undefined ? patch.baseRef : record.baseRef,
                        baseCommit:
                          patch.baseCommit !== undefined ? patch.baseCommit : record.baseCommit,
                        actualState:
                          patch.actualState !== undefined ? patch.actualState : record.actualState,
                        updatedAt: patch.updatedAt,
                      };
                    }
                    meta = {
                      ...meta,
                      workspaceVolume:
                        patch.workspaceVolume !== undefined
                          ? patch.workspaceVolume
                          : meta.workspaceVolume,
                      workspaceSeededAt:
                        patch.workspaceSeededAt !== undefined
                          ? patch.workspaceSeededAt
                          : meta.workspaceSeededAt,
                      gitdirSeededAt:
                        patch.gitdirSeededAt !== undefined
                          ? patch.gitdirSeededAt
                          : meta.gitdirSeededAt,
                      threadBranch:
                        patch.threadBranch !== undefined ? patch.threadBranch : meta.threadBranch,
                      uncommittedFiles:
                        patch.uncommittedFiles !== undefined
                          ? patch.uncommittedFiles
                          : meta.uncommittedFiles,
                    };
                  }),
              }),
            ),
          ).pipe(Layer.provide(ContainerStore.layerEmpty));

          const runtimeLayer = Layer.succeed(ContainerRuntime.ContainerRuntime, {
            connectEngine: () =>
              Effect.succeed({
                connection: {
                  endpoint: { socketPath: "/var/run/docker.sock", source: "known" },
                  info: { id: "engine-1" },
                } as never,
                identity: {
                  uid: 1000,
                  gid: 1000,
                  harnessUser: "1000:1000",
                  bridgeUser: "65532:1000",
                },
              }),
            verifyVolumesExist: (names: ReadonlyArray<string>, engineId: string) =>
              Effect.succeed({ engineId, existing: names, missing: [] }),
            createAndStartSeedContainer: (input: ContainerRuntime.CreateSeedHelperContainerInput) =>
              Effect.sync(() => {
                seedContainerCreates.push(input);
                return {
                  containerId: "cid-seed-helper-1",
                  engineId: "engine-1",
                  dockerEndpoint: "/var/run/docker.sock",
                  toolsVolume: "noli-tools-test",
                  workspaceVolume: input.workspaceVolume,
                  gitdirVolume: input.gitdirVolume,
                  identity: {
                    uid: 1000,
                    gid: 1000,
                    harnessUser: "1000:1000",
                    bridgeUser: "65532:1000",
                  },
                };
              }),
            stopContainer: () => Effect.void,
            removeContainer: (cid: string) =>
              Effect.sync(() => {
                removedSeedContainers.push(cid);
              }),
          } as unknown as ContainerRuntime.ContainerRuntime["Service"]);

          const brokerLayer = Layer.succeed(ContainerBroker.ContainerBroker, {
            ensureRunning: () => Effect.succeed("/usr/local/bin/container-broker"),
            attach: () => Effect.succeed({ ok: true }),
            detach: () => Effect.void,
            openExecStream: (input: {
              readonly user: string;
              readonly cmd: ReadonlyArray<string>;
            }) => {
              execCalls.push({ user: input.user, cmd: input.cmd });
              const isIndexPack = input.cmd.includes("index-pack");
              const isRevParse = input.cmd.includes("rev-parse");
              return openSocketPair((serverSock) => {
                if (isIndexPack) {
                  const dec = new ContainerBroker.ExecFrameDecoder();
                  serverSock.on("data", (chunk: Buffer) => {
                    for (const frame of dec.push(chunk)) {
                      if (frame.kind === ContainerBroker.EXEC_FRAME_STDIN) {
                        receivedPackChunks.push(Buffer.from(frame.payload));
                      } else if (frame.kind === ContainerBroker.EXEC_FRAME_EOF) {
                        serverSock.write(encodeExitFrame(0));
                        serverSock.end();
                      }
                    }
                  });
                } else {
                  const stdoutText = isRevParse ? `${headSha}\n` : "";
                  if (stdoutText.length > 0) {
                    serverSock.write(
                      ContainerBroker.encodeExecFrame(
                        ContainerBroker.EXEC_FRAME_STDOUT,
                        Buffer.from(stdoutText, "utf8"),
                      ),
                    );
                  }
                  serverSock.write(encodeExitFrame(0));
                  serverSock.end();
                }
              });
            },
          } as unknown as ContainerBroker.ContainerBroker["Service"]);

          const gitLayer = Layer.succeed(ContainerGit.ContainerGit, {
            ensureGitPointerFile: (id: ThreadId) => Effect.succeed(`/tmp/gp/${id}.gitfile`),
            readHostRemotes: () => Effect.succeed([]),
          } as unknown as ContainerGit.ContainerGit["Service"]);

          const seedLayer = ContainerWorkspaceSeed.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                storeLayer,
                runtimeLayer,
                brokerLayer,
                gitLayer,
                Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
              ),
            ),
          );

          const result = yield* Effect.gen(function* () {
            const seeder = yield* ContainerWorkspaceSeed.ContainerWorkspaceSeed;
            const first = yield* seeder.seedWorkspace({
              threadId,
              projectId,
              projectRootPath: repo,
              baseRef: "HEAD",
              threadBranch: "feat/fast-mode",
            });
            const second = yield* seeder.seedWorkspace({
              threadId,
              projectId,
              projectRootPath: repo,
              baseRef: "HEAD",
              threadBranch: "feat/fast-mode",
            });
            return { first, second };
          }).pipe(Effect.provide(seedLayer));

          // 1. Pinned refs/noli/bases/<slug> exists in trusted Host repo and points at headSha.
          const expectedBaseRef = ContainerGit.hostBaseKeepRef(threadId);
          const pinnedSha = yield* readGitStdout(repo, ["rev-parse", expectedBaseRef]);
          expect(pinnedSha).toBe(headSha);

          // 2. Every container Git/seed command ran strictly as non-root harness_user (1000:1000).
          expect(execCalls.length).toBeGreaterThanOrEqual(5);
          for (const call of execCalls) {
            expect(call.user).toBe("1000:1000");
            expect(call.user).not.toBe("0:0");
            expect(call.user).not.toBe("root");
          }
          expect(
            execCalls.some((c) => c.cmd.includes("index-pack") && c.cmd.includes("--strict")),
          ).toBe(true);

          // 3. Real Git PACK bytes were streamed from Host pack-objects into container index-pack.
          const packBytes = Buffer.concat(receivedPackChunks);
          expect(packBytes.subarray(0, 4).toString("ascii")).toBe("PACK");

          // 4. workspace_seeded_at committed, actualState reset to absent, and helper container cleaned up.
          expect(result.first.reusedExisting).toBe(false);
          expect(result.first.baseCommit).toBe(headSha);
          expect(meta.workspaceSeededAt).not.toBeNull();
          expect(record?.actualState).toBe("absent");
          expect(removedSeedContainers).toEqual(["cid-seed-helper-1"]);

          // 5. Never reseeds an existing seeded volume on subsequent start/rebuild.
          expect(result.second.reusedExisting).toBe(true);
          expect(seedContainerCreates).toHaveLength(1);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect("enforces pack byte budget and leaves workspaceSeededAt unset on failure", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
        const { repo } = yield* makeTempGitRepo();
        const threadId = ThreadId.make("t-seed-budget");
        const projectId = ProjectId.make("p-seed-budget");
        let workspaceSeededAt: string | null = null;
        const createdContainers: Array<string> = [];
        const removedContainers: Array<string> = [];

        const storeLayer = Layer.effect(
          ContainerStore.ContainerStore,
          Effect.map(ContainerStore.ContainerStore, (empty) =>
            ContainerStore.ContainerStore.of({
              ...empty,
              get: () =>
                Effect.succeed(
                  makeRecord({
                    threadId,
                    projectId,
                    projectRootPath: repo,
                    engineId: null,
                  }),
                ),
              updateState: (_id, patch) =>
                Effect.sync(() => {
                  if (patch.workspaceSeededAt !== undefined) {
                    workspaceSeededAt = patch.workspaceSeededAt;
                  }
                }),
            }),
          ),
        ).pipe(Layer.provide(ContainerStore.layerEmpty));

        const runtimeLayer = Layer.succeed(ContainerRuntime.ContainerRuntime, {
          connectEngine: () =>
            Effect.succeed({
              connection: {
                endpoint: { socketPath: "/var/run/docker.sock", source: "known" },
                info: { id: "engine-1" },
              } as never,
              identity: {
                uid: 1000,
                gid: 1000,
                harnessUser: "1000:1000",
                bridgeUser: "65532:1000",
              },
            }),
          createAndStartSeedContainer: (input: ContainerRuntime.CreateSeedHelperContainerInput) =>
            Effect.sync(() => {
              createdContainers.push("cid-seed-budget-1");
              return {
                containerId: "cid-seed-budget-1",
                engineId: "engine-1",
                dockerEndpoint: "/var/run/docker.sock",
                toolsVolume: "noli-tools-test",
                workspaceVolume: input.workspaceVolume,
                gitdirVolume: input.gitdirVolume,
                identity: {
                  uid: 1000,
                  gid: 1000,
                  harnessUser: "1000:1000",
                  bridgeUser: "65532:1000",
                },
              };
            }),
          stopContainer: () => Effect.void,
          removeContainer: (cid: string) =>
            Effect.sync(() => {
              removedContainers.push(cid);
            }),
        } as unknown as ContainerRuntime.ContainerRuntime["Service"]);

        const brokerLayer = Layer.succeed(ContainerBroker.ContainerBroker, {
          ensureRunning: () => Effect.succeed("/usr/local/bin/container-broker"),
          attach: () => Effect.succeed({ ok: true }),
          detach: () => Effect.void,
          openExecStream: (input: { readonly cmd: ReadonlyArray<string> }) =>
            openSocketPair((serverSock) => {
              if (input.cmd.includes("index-pack")) {
                serverSock.on("data", () => {});
              } else {
                serverSock.write(encodeExitFrame(0));
                serverSock.end();
              }
            }),
        } as unknown as ContainerBroker.ContainerBroker["Service"]);

        const gitLayer = Layer.succeed(ContainerGit.ContainerGit, {
          ensureGitPointerFile: (id: ThreadId) => Effect.succeed(`/tmp/gp/${id}.gitfile`),
          readHostRemotes: () => Effect.succeed([]),
        } as unknown as ContainerGit.ContainerGit["Service"]);

        const seedLayer = ContainerWorkspaceSeed.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              storeLayer,
              runtimeLayer,
              brokerLayer,
              gitLayer,
              Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner),
            ),
          ),
        );

        const exit = yield* Effect.exit(
          Effect.gen(function* () {
            const seeder = yield* ContainerWorkspaceSeed.ContainerWorkspaceSeed;
            return yield* seeder.seedWorkspace({
              threadId,
              projectId,
              projectRootPath: repo,
              baseRef: "HEAD",
              budget: { maxPackBytes: 4, timeoutMs: 30_000 },
            });
          }).pipe(Effect.provide(seedLayer)),
        );

        assert.isTrue(Exit.isFailure(exit));
        if (Exit.isFailure(exit)) {
          const squashed = Cause.squash(exit.cause);
          expect(squashed).toMatchObject({
            _tag: "ContainerOperationError",
            operation: "seedWorkspace",
          });
          expect((squashed as { readonly detail: string }).detail).toContain("seed size limit");
        }
        expect(workspaceSeededAt).toBeNull();
        expect(createdContainers).toEqual(["cid-seed-budget-1"]);
        expect(removedContainers).toEqual(["cid-seed-budget-1"]);
      }).pipe(Effect.provide(NodeServices.layer)),
    ),
  );

  it.effect(
    "validateSharedFoldersForContainer refuses project root and Host Git directory for volume-mode threads",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const { root, repo } = yield* makeTempGitRepo();
          const stateDir = path.join(root, "state");
          const baseDir = path.join(root, "base");
          const homeDir = path.join(root, "home");
          yield* fs.makeDirectory(stateDir, { recursive: true });
          yield* fs.makeDirectory(baseDir, { recursive: true });
          yield* fs.makeDirectory(homeDir, { recursive: true });

          const repoExit = yield* Effect.exit(
            ContainerRuntime.validateSharedFoldersForContainer({
              folders: [{ path: repo, mode: "ro" }],
              platform: "darwin",
              homeDir,
              stateDir,
              baseDir,
              engineSockets: new Set(),
              projectRootPath: repo,
              worktreePath: undefined,
            }),
          );
          assert.isTrue(Exit.isFailure(repoExit));

          const dotGitExit = yield* Effect.exit(
            ContainerRuntime.validateSharedFoldersForContainer({
              folders: [{ path: path.join(repo, ".git"), mode: "ro" }],
              platform: "darwin",
              homeDir,
              stateDir,
              baseDir,
              engineSockets: new Set(),
              projectRootPath: repo,
              worktreePath: undefined,
            }),
          );
          assert.isTrue(Exit.isFailure(dotGitExit));

          // Monorepo subdirectory project must also refuse the enclosing parent repository `.git`.
          const monorepoSubdir = path.join(repo, "packages", "app");
          yield* fs.makeDirectory(monorepoSubdir, { recursive: true });
          const enclosingGitExit = yield* Effect.exit(
            ContainerRuntime.validateSharedFoldersForContainer({
              folders: [{ path: path.join(repo, ".git"), mode: "ro" }],
              platform: "darwin",
              homeDir,
              stateDir,
              baseDir,
              engineSockets: new Set(),
              projectRootPath: monorepoSubdir,
              worktreePath: undefined,
            }),
          );
          assert.isTrue(Exit.isFailure(enclosingGitExit));

          // External gitfile + commondir worktree project must refuse BOTH its gitdir and shared commondir.
          const externalWt = path.join(root, "external-wt");
          const externalGitdir = path.join(repo, ".git", "worktrees", "external-wt");
          yield* fs.makeDirectory(externalWt, { recursive: true });
          yield* fs.makeDirectory(externalGitdir, { recursive: true });
          yield* fs.writeFileString(path.join(externalWt, ".git"), `gitdir: ${externalGitdir}\n`);
          yield* fs.writeFileString(path.join(externalGitdir, "commondir"), "../..\n");
          const extGitdirExit = yield* Effect.exit(
            ContainerRuntime.validateSharedFoldersForContainer({
              folders: [{ path: externalGitdir, mode: "ro" }],
              platform: "darwin",
              homeDir,
              stateDir,
              baseDir,
              engineSockets: new Set(),
              projectRootPath: externalWt,
              worktreePath: undefined,
            }),
          );
          assert.isTrue(Exit.isFailure(extGitdirExit));
          const extCommonExit = yield* Effect.exit(
            ContainerRuntime.validateSharedFoldersForContainer({
              folders: [{ path: path.join(repo, ".git"), mode: "ro" }],
              platform: "darwin",
              homeDir,
              stateDir,
              baseDir,
              engineSockets: new Set(),
              projectRootPath: externalWt,
              worktreePath: undefined,
            }),
          );
          assert.isTrue(Exit.isFailure(extCommonExit));
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.live(
    "streamPackToContainerIndexPack interrupts cleanly on timeout when container index-pack hangs after EOF",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const { repo } = yield* makeTempGitRepo();
          const headSha = yield* readGitStdout(repo, ["rev-parse", "HEAD"]);
          let serverDestroyed = false;

          const socket = yield* openSocketPair((serverSock) => {
            serverSock.on("data", () => {});
            serverSock.on("close", () => {
              serverDestroyed = true;
            });
          });

          const exit = yield* Effect.exit(
            ContainerWorkspaceSeed.streamPackToContainerIndexPack({
              spawner,
              projectRootPath: repo,
              baseCommit: headSha,
              socket,
              maxPackBytes: 10 * 1024 * 1024,
              timeoutMs: 150,
            }),
          );

          assert.isTrue(Exit.isFailure(exit));
          if (Exit.isFailure(exit)) {
            const squashed = Cause.squash(exit.cause);
            expect(squashed).toMatchObject({
              _tag: "ContainerOperationError",
              operation: "seedWorkspace",
            });
            expect((squashed as { readonly detail: string }).detail).toContain("timed out");
          }
          expect(socket.destroyed || serverDestroyed).toBe(true);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );
});

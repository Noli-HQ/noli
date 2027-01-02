// oxlint-disable effecttsgo/node-builtin-import -- drives loopback test sockets, real local exec stdin forwarding, and deterministic utimes checks.
import * as NodeChildProcess from "node:child_process";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import { ContainerEngineUnavailable } from "@noli/contracts/containers";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerWorkspaceInspection from "./ContainerWorkspaceInspection.ts";

const makeHostRepo = Effect.fn("test.makeHostRepo")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const root = yield* fs.realPath(
    yield* fs.makeTempDirectoryScoped({ prefix: "noli-ws-inspect-" }),
  );
  const repo = path.join(root, "repo");
  yield* fs.makeDirectory(repo, { recursive: true });
  const runGit = (...args: ReadonlyArray<string>) =>
    Effect.scoped(
      Effect.gen(function* () {
        const out = yield* spawner.string(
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
          }),
        );
        return out.trim();
      }),
    );
  yield* runGit("init", "-b", "main");
  yield* fs.writeFileString(path.join(repo, "a.txt"), "one\n");
  yield* runGit("add", "a.txt");
  yield* runGit("commit", "-m", "base");
  const baseSha = yield* runGit("rev-parse", "HEAD");

  // Create a loose commit that exists in Host object DB (e.g. unreachable/unimported) vs an imported commit.
  yield* fs.writeFileString(path.join(repo, "a.txt"), "two\n");
  yield* runGit("add", "a.txt");
  yield* runGit("commit", "-m", "imported");
  const importedSha = yield* runGit("rev-parse", "HEAD");

  yield* fs.writeFileString(path.join(repo, "a.txt"), "three\n");
  yield* runGit("add", "a.txt");
  yield* runGit("commit", "-m", "loose-unimported");
  const looseSha = yield* runGit("rev-parse", "HEAD");

  // Reset main back to baseSha so looseSha exists as an object in Host ODB but is NOT reachable from imported refs.
  yield* runGit("reset", "--hard", baseSha);
  return { root, repo, baseSha, importedSha, looseSha, runGit };
});

const encodeExitFrame = (exitCode: number): Buffer => {
  const buf = Buffer.allocUnsafe(4);
  buf.writeInt32BE(exitCode, 0);
  return ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EXIT, buf);
};

const openScriptedSocket = (stdout: string, exitCode = 0): Effect.Effect<NodeNet.Socket> =>
  Effect.promise(
    () =>
      new Promise<NodeNet.Socket>((resolve, reject) => {
        const server = NodeNet.createServer((serverSock) => {
          server.close();
          serverSock.on("error", () => {});
          if (stdout.length > 0) {
            serverSock.write(
              ContainerBroker.encodeExecFrame(
                ContainerBroker.EXEC_FRAME_STDOUT,
                Buffer.from(stdout, "utf8"),
              ),
            );
          }
          serverSock.write(encodeExitFrame(exitCode));
          serverSock.end();
        });
        server.once("error", reject);
        server.listen(0, "127.0.0.1", () => {
          const addr = server.address();
          if (addr === null || typeof addr === "string") {
            server.close();
            reject(new Error("Could not bind loopback test socket"));
            return;
          }
          const client = NodeNet.createConnection({ host: "127.0.0.1", port: addr.port }, () =>
            resolve(client),
          );
          client.once("error", (err) => {
            server.close();
            reject(err);
          });
        });
      }),
  );

describe("ContainerWorkspaceInspection pure parsers", () => {
  it("parsePorcelainZInventory counts uncommitted, ignored, renames, conflicts independently and fails closed on budget/malformed input", () => {
    const sample = [
      "M  staged.ts",
      " M modified.ts",
      "?? untracked.txt",
      "R  renamed-new.ts",
      "renamed-old.ts",
      "UU conflicted.ts",
      "!! dist/bundle.js",
      "!! .env.local",
      "",
    ].join("\0");

    const parsed = ContainerWorkspaceInspection.parsePorcelainZInventory(sample);
    expect(parsed.overBudget).toBe(false);
    expect(parsed.uncommitted).toBe(5);
    expect(parsed.ignored).toBe(2);
    expect(parsed.hasConflicts).toBe(true);

    // Budget overflow fails closed.
    const over = ContainerWorkspaceInspection.parsePorcelainZInventory(sample, 4);
    expect(over.overBudget).toBe(true);

    // Malformed token fails closed.
    const malformed = ContainerWorkspaceInspection.parsePorcelainZInventory("BADTOKEN\0");
    expect(malformed.overBudget).toBe(true);
  });

  it("parseForEachRefZ counts tags (lightweight + annotated), stash, and additional private refs independently", () => {
    const shaA = "a".repeat(40);
    const shaB = "b".repeat(40);
    const shaC = "c".repeat(40);
    const shaD = "d".repeat(40);
    const stdout =
      `refs/heads/main\0commit\0${shaA}\0\0\n` +
      `refs/remotes/origin/main\0commit\0${shaA}\0\0\n` +
      `refs/tags/v1.0\0tag\0${shaB}\0${shaA}\0\n` +
      `refs/tags/lightweight\0commit\0${shaC}\0\0\n` +
      `refs/stash\0commit\0${shaD}\0\0\n` +
      `refs/notes/commits\0commit\0${shaC}\0\0\n`;

    const parsed = ContainerWorkspaceInspection.parseForEachRefZ(stdout);
    expect(parsed.overBudget).toBe(false);
    expect(parsed.hasStashRef).toBe(true);
    expect(parsed.tagCount).toBe(2);
    expect(parsed.unresolvedRefCount).toBe(1);

    // Malformed SHA (including invalid intermediate length like 45 hex chars) fails closed.
    const bad = ContainerWorkspaceInspection.parseForEachRefZ(
      "refs/heads/main\0commit\0notasha\0\0",
    );
    expect(bad.overBudget).toBe(true);
    const badLength = ContainerWorkspaceInspection.parseForEachRefZ(
      `refs/heads/main\0commit\0${"a".repeat(45)}\0\0`,
    );
    expect(badLength.overBudget).toBe(true);
  });

  it("parseLsFilesVFlagsZ detects assume-unchanged and skip-worktree index entries", () => {
    const parsed = ContainerWorkspaceInspection.parseLsFilesVFlagsZ(
      ["H normal.ts", "h hidden-assume.ts", "S skipped.ts", ""].join("\0"),
    );
    expect(parsed.overBudget).toBe(false);
    expect(parsed.paths).toEqual(["hidden-assume.ts", "skipped.ts"]);
    expect(parsed.entries).toEqual(["idx:S skipped.ts", "idx:h hidden-assume.ts"]);
  });

  it("computeWorkspaceContentDigest shifts on any preservation inventory or diff change and isWorkspaceCleanForPurge requires all zeros", () => {
    const baseCounts: ContainerWorkspaceInspection.WorkspacePreservationCounts = {
      unimportedCommits: 0,
      uncommitted: 0,
      ignored: 0,
      stash: 0,
      tag: 0,
      unresolvedRef: 0,
      hasConflicts: false,
      inProgressOperation: false,
    };
    expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(baseCounts)).toBe(true);
    expect(
      ContainerWorkspaceInspection.isWorkspaceCleanForPurge({ ...baseCounts, ignored: 1 }),
    ).toBe(false);
    expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge({ ...baseCounts, stash: 1 })).toBe(
      false,
    );
    expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge({ ...baseCounts, tag: 1 })).toBe(
      false,
    );
    expect(
      ContainerWorkspaceInspection.isWorkspaceCleanForPurge({ ...baseCounts, unresolvedRef: 1 }),
    ).toBe(false);

    const d1 = ContainerWorkspaceInspection.computeWorkspaceContentDigest({
      workspaceMode: "volume",
      baseCommit: "a".repeat(40),
      headSha: "a".repeat(40),
      refs: [],
      stashOids: [],
      inProgressOps: [],
      statusEntries: [],
      diffRawHash: "1111",
      counts: baseCounts,
    });
    const d2 = ContainerWorkspaceInspection.computeWorkspaceContentDigest({
      workspaceMode: "volume",
      baseCommit: "a".repeat(40),
      headSha: "a".repeat(40),
      refs: [],
      stashOids: [],
      inProgressOps: [],
      statusEntries: [],
      diffRawHash: "2222",
      counts: baseCounts,
    });
    expect(d1).not.toBe(d2);
  });
});

describe("ContainerWorkspaceInspection service", () => {
  it.effect(
    "inspects volume workspace as non-root harness_user with zero host object binds, hardened Git config, and Host cat-file/rev-list unimported comparison",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const { repo, baseSha, importedSha, looseSha, runGit } = yield* makeHostRepo();
          const threadId = ThreadId.make("t-inspect-vol-1");
          const workspaceVol = ContainerRuntime.workspaceVolumeName(threadId);
          const gitdirVol = ContainerRuntime.gitdirVolumeName(threadId);
          const importedRef = ContainerGit.hostImportedThreadRef(threadId);
          yield* runGit("update-ref", importedRef, importedSha);

          const record: ContainerRecord = {
            threadId,
            projectId: ProjectId.make("p-inspect-1"),
            executionTarget: "container",
            workspaceMode: "volume",
            worktreePath: null,
            projectRootPath: repo,
            containerId: null,
            engineId: "engine-1",
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            toolsVolume: null,
            gitdirVolume: gitdirVol,
            homeVolume: ContainerRuntime.homeVolumeName(threadId),
            baseRef: ContainerGit.hostBaseKeepRef(threadId),
            baseCommit: baseSha,
            generation: 1,
            revision: 2,
            desiredRevision: 1,
            configDigest: null,
            forceDelete: false,
            deleteBlockedReason: null,
            worktreeRemovedAt: null,
            desiredState: "running",
            actualState: "stopped",
            taintReason: null,
            lastError: null,
            createdAt: "2027-01-01T00:00:00.000Z",
            updatedAt: "2027-01-01T00:00:00.000Z",
          };

          const inspectCreates: Array<ContainerRuntime.CreateWorkspaceInspectContainerInput> = [];
          const execCalls: Array<{ readonly user: string; readonly cmd: ReadonlyArray<string> }> =
            [];

          const storeLayer = Layer.effect(
            ContainerStore.ContainerStore,
            Effect.map(ContainerStore.ContainerStore, (empty) =>
              ContainerStore.ContainerStore.of({
                ...empty,
                getRuntimeMeta: () =>
                  Effect.succeed({
                    threadId,
                    claudeVolume: null,
                    codexVolume: null,
                    opencodeVolume: null,
                    antigravityVolume: null,
                    workspaceVolume: workspaceVol,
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
                isRuntimeResource: () => true,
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
            createAndStartWorkspaceInspectContainer: (
              input: ContainerRuntime.CreateWorkspaceInspectContainerInput,
            ) =>
              Effect.sync(() => {
                inspectCreates.push(input);
                return {
                  containerId: "cid-inspect-vol-1",
                  dockerEndpoint: "/var/run/docker.sock",
                  identity: {
                    uid: 1000,
                    gid: 1000,
                    harnessUser: "1000:1000",
                    bridgeUser: "65532:1000",
                  },
                };
              }),
            stopContainer: () => Effect.void,
            removeContainer: () => Effect.void,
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
              const cmd = input.cmd;
              if (cmd.includes("rev-parse")) {
                return openScriptedSocket(`sha1\n${looseSha}\n`);
              }
              if (cmd.includes("config") && cmd.includes("--get-regexp")) {
                return openScriptedSocket("", 1);
              }
              if (cmd.includes("for-each-ref")) {
                const refsOut =
                  `refs/heads/main\0commit\0${looseSha}\0\0\n` +
                  `refs/tags/v0.1\0tag\0${"1".repeat(40)}\0${looseSha}\0\n` +
                  `refs/stash\0commit\0${"2".repeat(40)}\0\0\n` +
                  `refs/notes/review\0commit\0${"3".repeat(40)}\0\0\n`;
                return openScriptedSocket(refsOut);
              }
              if (cmd.includes("log") && cmd.includes("refs/stash")) {
                return openScriptedSocket(`${"2".repeat(40)}\n${"4".repeat(40)}\n`);
              }
              if (cmd[0] === "ls") {
                return openScriptedSocket("HEAD\nconfig\nobjects\nrefs\n");
              }
              if (cmd.includes("status")) {
                return openScriptedSocket("M  src/app.ts\0?? scratch.txt\0!! .cache/out.bin\0");
              }
              if (cmd.includes("ls-files")) {
                return openScriptedSocket("H src/app.ts\0");
              }
              if (cmd.includes("diff")) {
                return openScriptedSocket("diff --git a/src/app.ts b/src/app.ts\n+changed\n");
              }
              if (cmd[0] === "/bin/sh") {
                return openScriptedSocket(
                  [
                    "F",
                    "./.cache/out.bin",
                    "8",
                    "5".repeat(40),
                    "F",
                    "./scratch.txt",
                    "5",
                    "6".repeat(40),
                    "",
                  ].join("\0"),
                );
              }
              if (cmd.includes("rev-list") && cmd.includes("--reflog")) {
                return openScriptedSocket("");
              }
              if (cmd.includes("rev-list")) {
                // Report importedSha (preserved!), looseSha (exists loose on host but NOT imported!), and a brand-new unseen SHA.
                const unseenSha = "f".repeat(40);
                return openScriptedSocket(`${importedSha}\n${looseSha}\n${unseenSha}\n`);
              }
              return openScriptedSocket("");
            },
          } as unknown as ContainerBroker.ContainerBroker["Service"]);

          const gitLayer = Layer.succeed(ContainerGit.ContainerGit, {
            ensureGitPointerFile: (id: ThreadId) => Effect.succeed(`/tmp/gp/${id}.gitfile`),
            listHostImportedShas: () => Effect.succeed([importedSha]),
          } as unknown as ContainerGit.ContainerGit["Service"]);

          const layer = ContainerWorkspaceInspection.layer.pipe(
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
            const inspector = yield* ContainerWorkspaceInspection.ContainerWorkspaceInspection;
            return yield* inspector.inspectWorkspace(record);
          }).pipe(Effect.provide(layer));

          expect(result.status).toBe("inspected");
          if (result.status !== "inspected") return;

          // Zero Host /noli/git-objects bind and zero Host worktree bind for volume mode.
          expect(inspectCreates).toHaveLength(1);
          expect(inspectCreates[0]?.hostObjectsDir).toBeNull();
          expect(inspectCreates[0]?.worktreePath).toBeNull();
          expect(inspectCreates[0]?.workspaceVolume).toBe(workspaceVol);

          // Every Git invocation ran as non-root harness_user with untrusted-config hardening.
          for (const call of execCalls) {
            expect(call.user).toBe("1000:1000");
            if (call.cmd[0] === "git") {
              expect(call.cmd).toContain("core.hooksPath=/dev/null");
              expect(call.cmd).toContain("core.fsmonitor=false");
              expect(call.cmd).toContain("submodule.recurse=false");
            }
          }

          // importedSha is preserved; BOTH looseSha (unreachable on Host) and unseenSha count as unimported!
          expect(result.counts).toEqual({
            unimportedCommits: 2,
            uncommitted: 2,
            ignored: 1,
            stash: 2,
            tag: 1,
            unresolvedRef: 1,
            hasConflicts: false,
            inProgressOperation: false,
          });
          expect(result.contentDigest).toMatch(/^[0-9a-f]{64}$/u);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect(
    "fails closed as unknown on missing volume or engine unavailability without creating volumes",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const threadId = ThreadId.make("t-inspect-failclosed");
          const workspaceVol = ContainerRuntime.workspaceVolumeName(threadId);
          const gitdirVol = ContainerRuntime.gitdirVolumeName(threadId);
          const record: ContainerRecord = {
            threadId,
            projectId: ProjectId.make("p-inspect-fail"),
            executionTarget: "container",
            workspaceMode: "volume",
            worktreePath: null,
            projectRootPath: "/tmp/repo",
            containerId: null,
            engineId: "engine-1",
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            toolsVolume: null,
            gitdirVolume: gitdirVol,
            homeVolume: ContainerRuntime.homeVolumeName(threadId),
            baseRef: ContainerGit.hostBaseKeepRef(threadId),
            baseCommit: "a".repeat(40),
            generation: 1,
            revision: 1,
            desiredRevision: 1,
            configDigest: null,
            forceDelete: false,
            deleteBlockedReason: null,
            worktreeRemovedAt: null,
            desiredState: "running",
            actualState: "stopped",
            taintReason: null,
            lastError: null,
            createdAt: "2027-01-01T00:00:00.000Z",
            updatedAt: "2027-01-01T00:00:00.000Z",
          };

          let engineDown = false;
          let inspectContainerCreated = 0;

          const storeLayer = Layer.effect(
            ContainerStore.ContainerStore,
            Effect.map(ContainerStore.ContainerStore, (empty) =>
              ContainerStore.ContainerStore.of({
                ...empty,
                getRuntimeMeta: () =>
                  Effect.succeed({
                    threadId,
                    claudeVolume: null,
                    codexVolume: null,
                    opencodeVolume: null,
                    antigravityVolume: null,
                    workspaceVolume: workspaceVol,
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
                isRuntimeResource: () => true,
              }),
            ),
          ).pipe(Layer.provide(ContainerStore.layerEmpty));

          const runtimeLayer = Layer.succeed(ContainerRuntime.ContainerRuntime, {
            connectEngine: () =>
              engineDown
                ? Effect.fail(new ContainerEngineUnavailable({ reason: "Docker stopped" }))
                : Effect.succeed({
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
            verifyVolumesExist: (_names: ReadonlyArray<string>, engineId: string) =>
              engineDown
                ? Effect.fail(new ContainerEngineUnavailable({ reason: "Docker stopped" }))
                : Effect.succeed({ engineId, existing: [gitdirVol], missing: [workspaceVol] }),
            createAndStartWorkspaceInspectContainer: () => {
              inspectContainerCreated += 1;
              return Effect.die("must not create container when volume is missing");
            },
          } as unknown as ContainerRuntime.ContainerRuntime["Service"]);

          const brokerLayer = Layer.succeed(ContainerBroker.ContainerBroker, {} as never);
          const gitLayer = Layer.succeed(ContainerGit.ContainerGit, {} as never);

          const layer = ContainerWorkspaceInspection.layer.pipe(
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

          const { missingResult, downResult } = yield* Effect.gen(function* () {
            const inspector = yield* ContainerWorkspaceInspection.ContainerWorkspaceInspection;
            const first = yield* inspector.inspectWorkspace(record);
            engineDown = true;
            const second = yield* inspector.inspectWorkspace(record);
            return { missingResult: first, downResult: second };
          }).pipe(Effect.provide(layer));

          expect(missingResult.status).toBe("unknown");
          if (missingResult.status === "unknown") {
            expect(missingResult.reason).toBe("inspect_failed");
          }
          expect(inspectContainerCreated).toBe(0);

          expect(downResult.status).toBe("unknown");
          if (downResult.status === "unknown") {
            expect(downResult.reason).toBe("docker_stopped");
          }
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it.effect(
    "detects repeated in-place edits to dirty tracked, untracked, and ignored files plus assume-unchanged, skip-worktree, and bisect/sequencer markers on a real Git repo",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
          const { root, repo, baseSha } = yield* makeHostRepo();
          const threadId = ThreadId.make("t-inspect-realgit");
          const workspaceVol = ContainerRuntime.workspaceVolumeName(threadId);
          const gitdirVol = ContainerRuntime.gitdirVolumeName(threadId);

          const workspaceDir = path.join(root, "ws-real");
          const gitdirPath = path.join(root, "gitdir-real");
          yield* fs.makeDirectory(workspaceDir, { recursive: true });

          const runLocalGit = (args: ReadonlyArray<string>, cwd = workspaceDir) =>
            Effect.scoped(
              spawner.string(
                ChildProcess.make("git", [...args], {
                  cwd,
                  extendEnv: true,
                  env: {
                    GIT_CONFIG_NOSYSTEM: "1",
                    GIT_CONFIG_GLOBAL: "/dev/null",
                    GIT_AUTHOR_NAME: "Test",
                    GIT_AUTHOR_EMAIL: "test@example.com",
                    GIT_COMMITTER_NAME: "Test",
                    GIT_COMMITTER_EMAIL: "test@example.com",
                  },
                }),
              ),
            );

          // Seed a real standalone gitdir + workspace checked out at baseSha.
          yield* runLocalGit(["clone", "--bare", repo, gitdirPath], root);
          yield* runLocalGit([
            `--git-dir=${gitdirPath}`,
            `--work-tree=${workspaceDir}`,
            "read-tree",
            "--reset",
            "-u",
            baseSha,
          ]);
          yield* runLocalGit([
            `--git-dir=${gitdirPath}`,
            "update-ref",
            "--no-deref",
            "HEAD",
            baseSha,
          ]);
          yield* fs.writeFileString(path.join(gitdirPath, "info", "exclude"), "ignored_dir/\n");

          const record: ContainerRecord = {
            threadId,
            projectId: ProjectId.make("p-inspect-real"),
            executionTarget: "container",
            workspaceMode: "volume",
            worktreePath: null,
            projectRootPath: repo,
            containerId: null,
            engineId: "engine-1",
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            toolsVolume: null,
            gitdirVolume: gitdirVol,
            homeVolume: ContainerRuntime.homeVolumeName(threadId),
            baseRef: ContainerGit.hostBaseKeepRef(threadId),
            baseCommit: baseSha,
            generation: 1,
            revision: 1,
            desiredRevision: 1,
            configDigest: null,
            forceDelete: false,
            deleteBlockedReason: null,
            worktreeRemovedAt: null,
            desiredState: "running",
            actualState: "stopped",
            taintReason: null,
            lastError: null,
            createdAt: "2027-01-01T00:00:00.000Z",
            updatedAt: "2027-01-01T00:00:00.000Z",
          };

          const rewriteArg = (arg: string): string =>
            arg.replaceAll("/noli/gitdir", gitdirPath).replaceAll("/workspace", workspaceDir);

          const openRealExecSocket = (
            cmd: ReadonlyArray<string>,
            workingDir: string,
          ): Effect.Effect<NodeNet.Socket> =>
            Effect.promise(
              () =>
                new Promise<NodeNet.Socket>((resolve, reject) => {
                  const mappedCmd = cmd.map(rewriteArg);
                  const mappedCwd = workingDir === "/workspace" ? workspaceDir : root;
                  const server = NodeNet.createServer((serverSock) => {
                    server.close();
                    serverSock.on("error", () => {});
                    const child = NodeChildProcess.spawn(mappedCmd[0]!, mappedCmd.slice(1), {
                      cwd: mappedCwd,
                      env: {
                        ...process.env,
                        GIT_CONFIG_NOSYSTEM: "1",
                        GIT_CONFIG_GLOBAL: "/dev/null",
                        GIT_ATTR_NOSYSTEM: "1",
                        GIT_TERMINAL_PROMPT: "0",
                        GIT_OPTIONAL_LOCKS: "0",
                      },
                      stdio: ["pipe", "pipe", "pipe"],
                    });
                    const dec = new ContainerBroker.ExecFrameDecoder();
                    serverSock.on("data", (chunk: Buffer) => {
                      for (const frame of dec.push(chunk)) {
                        if (frame.kind === ContainerBroker.EXEC_FRAME_STDIN) {
                          child.stdin.write(frame.payload);
                        } else if (frame.kind === ContainerBroker.EXEC_FRAME_EOF) {
                          child.stdin.end();
                        }
                      }
                    });
                    child.stdout.on("data", (chunk: Buffer) => {
                      if (!serverSock.destroyed) {
                        serverSock.write(
                          ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_STDOUT, chunk),
                        );
                      }
                    });
                    child.stderr.on("data", (chunk: Buffer) => {
                      if (!serverSock.destroyed) {
                        serverSock.write(
                          ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_STDERR, chunk),
                        );
                      }
                    });
                    child.on("close", (code) => {
                      if (!serverSock.destroyed) {
                        serverSock.write(encodeExitFrame(code ?? 1));
                        serverSock.end();
                      }
                    });
                    child.on("error", () => {
                      if (!serverSock.destroyed) {
                        serverSock.write(encodeExitFrame(127));
                        serverSock.end();
                      }
                    });
                  });
                  server.once("error", reject);
                  server.listen(0, "127.0.0.1", () => {
                    const addr = server.address();
                    if (addr === null || typeof addr === "string") {
                      server.close();
                      reject(new Error("Could not bind real exec test socket"));
                      return;
                    }
                    const client = NodeNet.createConnection(
                      { host: "127.0.0.1", port: addr.port },
                      () => resolve(client),
                    );
                    client.once("error", (err) => {
                      server.close();
                      reject(err);
                    });
                  });
                }),
            );

          const storeLayer = Layer.effect(
            ContainerStore.ContainerStore,
            Effect.map(ContainerStore.ContainerStore, (empty) =>
              ContainerStore.ContainerStore.of({
                ...empty,
                getRuntimeMeta: () =>
                  Effect.succeed({
                    threadId,
                    claudeVolume: null,
                    codexVolume: null,
                    opencodeVolume: null,
                    antigravityVolume: null,
                    workspaceVolume: workspaceVol,
                    workspaceSeededAt: "2027-01-01T00:01:00.000Z",
                    uncommittedFiles: 0,
                    purgeAfter: null,
                    retentionBlockedReason: null,
                    volumeLayout: 3,
                    gitdirSeededAt: "2027-01-01T00:01:00.000Z",
                    threadBranch: null,
                    overlayDesired: null,
                    overlayMounted: null,
                    clearHomePending: false,
                    blockedOverflow: 0,
                  }),
                isRuntimeResource: () => true,
              }),
            ),
          ).pipe(Layer.provide(ContainerStore.layerEmpty));

          const runtimeLayer = Layer.succeed(ContainerRuntime.ContainerRuntime, {
            verifyVolumesExist: (names: ReadonlyArray<string>, engineId: string) =>
              Effect.succeed({ engineId, existing: names, missing: [] }),
            createAndStartWorkspaceInspectContainer: () =>
              Effect.succeed({
                containerId: "cid-real-inspect",
                dockerEndpoint: "/var/run/docker.sock",
                identity: {
                  uid: 1000,
                  gid: 1000,
                  harnessUser: "1000:1000",
                  bridgeUser: "65532:1000",
                },
              }),
            stopContainer: () => Effect.void,
            removeContainer: () => Effect.void,
          } as unknown as ContainerRuntime.ContainerRuntime["Service"]);

          const brokerLayer = Layer.succeed(ContainerBroker.ContainerBroker, {
            ensureRunning: () => Effect.succeed("/usr/local/bin/container-broker"),
            attach: () => Effect.succeed({ ok: true }),
            detach: () => Effect.void,
            openExecStream: (input: {
              readonly cmd: ReadonlyArray<string>;
              readonly workingDir: string;
            }) => openRealExecSocket(input.cmd, input.workingDir),
          } as unknown as ContainerBroker.ContainerBroker["Service"]);

          const gitLayer = Layer.succeed(ContainerGit.ContainerGit, {
            ensureGitPointerFile: (id: ThreadId) => Effect.succeed(`/tmp/gp/${id}.gitfile`),
            listHostImportedShas: () => Effect.succeed([]),
          } as unknown as ContainerGit.ContainerGit["Service"]);

          const layer = ContainerWorkspaceInspection.layer.pipe(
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

          yield* Effect.gen(function* () {
            const inspector = yield* ContainerWorkspaceInspection.ContainerWorkspaceInspection;

            // 1. Clean baseline.
            const clean = yield* inspector.inspectWorkspace(record);
            expect(clean.status).toBe("inspected");
            if (clean.status !== "inspected") return;
            expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(clean.counts)).toBe(true);

            // 2. Second in-place edit to an already-dirty tracked file shifts contentDigest.
            yield* fs.writeFileString(path.join(workspaceDir, "a.txt"), "dirty-v1\n");
            const dirty1 = yield* inspector.inspectWorkspace(record);
            yield* fs.writeFileString(path.join(workspaceDir, "a.txt"), "dirty-v2\n");
            const dirty2 = yield* inspector.inspectWorkspace(record);
            expect(dirty1.status).toBe("inspected");
            expect(dirty2.status).toBe("inspected");
            if (dirty1.status === "inspected" && dirty2.status === "inspected") {
              expect(dirty1.counts.uncommitted).toBe(1);
              expect(dirty2.counts.uncommitted).toBe(1);
              expect(dirty2.contentDigest).not.toBe(dirty1.contentDigest);
            }
            yield* fs.writeFileString(path.join(workspaceDir, "a.txt"), "one\n");

            // 3. Second in-place edit to an untracked file shifts contentDigest.
            yield* fs.writeFileString(path.join(workspaceDir, "notes.txt"), "alpha\n");
            const unt1 = yield* inspector.inspectWorkspace(record);
            yield* fs.writeFileString(path.join(workspaceDir, "notes.txt"), "bravo\n");
            const unt2 = yield* inspector.inspectWorkspace(record);
            expect(unt1.status).toBe("inspected");
            expect(unt2.status).toBe("inspected");
            if (unt1.status === "inspected" && unt2.status === "inspected") {
              expect(unt2.contentDigest).not.toBe(unt1.contentDigest);
            }
            yield* fs.remove(path.join(workspaceDir, "notes.txt"));

            // 4. Second in-place edit to a file inside an ignored directory shifts contentDigest.
            const ignoredDir = path.join(workspaceDir, "ignored_dir");
            yield* fs.makeDirectory(ignoredDir, { recursive: true });
            yield* fs.writeFileString(path.join(ignoredDir, "cache.dat"), "v1\n");
            const ign1 = yield* inspector.inspectWorkspace(record);
            yield* fs.writeFileString(path.join(ignoredDir, "cache.dat"), "v2\n");
            const ign2 = yield* inspector.inspectWorkspace(record);
            expect(ign1.status).toBe("inspected");
            expect(ign2.status).toBe("inspected");
            if (ign1.status === "inspected" && ign2.status === "inspected") {
              expect(ign1.counts.ignored).toBe(1);
              expect(ign2.contentDigest).not.toBe(ign1.contentDigest);
            }
            yield* fs.remove(ignoredDir, { recursive: true });

            // 5. assume-unchanged and skip-worktree index flags mark workspace unclean.
            yield* runLocalGit([
              `--git-dir=${gitdirPath}`,
              `--work-tree=${workspaceDir}`,
              "update-index",
              "--assume-unchanged",
              "a.txt",
            ]);
            const assumeRes = yield* inspector.inspectWorkspace(record);
            expect(assumeRes.status).toBe("inspected");
            if (assumeRes.status === "inspected") {
              expect(assumeRes.counts.uncommitted).toBe(1);
              expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(assumeRes.counts)).toBe(
                false,
              );
            }
            yield* runLocalGit([
              `--git-dir=${gitdirPath}`,
              `--work-tree=${workspaceDir}`,
              "update-index",
              "--no-assume-unchanged",
              "a.txt",
            ]);

            yield* runLocalGit([
              `--git-dir=${gitdirPath}`,
              `--work-tree=${workspaceDir}`,
              "update-index",
              "--skip-worktree",
              "a.txt",
            ]);
            const skipRes = yield* inspector.inspectWorkspace(record);
            expect(skipRes.status).toBe("inspected");
            if (skipRes.status === "inspected") {
              expect(skipRes.counts.uncommitted).toBe(1);
              expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(skipRes.counts)).toBe(
                false,
              );
            }
            yield* runLocalGit([
              `--git-dir=${gitdirPath}`,
              `--work-tree=${workspaceDir}`,
              "update-index",
              "--no-skip-worktree",
              "a.txt",
            ]);

            // 6. BISECT_START and sequencer markers flag inProgressOperation.
            yield* fs.writeFileString(path.join(gitdirPath, "BISECT_START"), "main\n");
            const bisectRes = yield* inspector.inspectWorkspace(record);
            expect(bisectRes.status).toBe("inspected");
            if (bisectRes.status === "inspected") {
              expect(bisectRes.counts.inProgressOperation).toBe(true);
            }
            yield* fs.remove(path.join(gitdirPath, "BISECT_START"));

            yield* fs.makeDirectory(path.join(gitdirPath, "sequencer"), { recursive: true });
            const seqRes = yield* inspector.inspectWorkspace(record);
            expect(seqRes.status).toBe("inspected");
            if (seqRes.status === "inspected") {
              expect(seqRes.counts.inProgressOperation).toBe(true);
            }
            yield* fs.remove(path.join(gitdirPath, "sequencer"), { recursive: true });

            // 7. Large ignored files past the content-hash byte cap AND special files (FIFO) stay
            // `status: "inspected"` (deletable!) while still reporting unclean and detecting in-place drift.
            yield* fs.makeDirectory(ignoredDir, { recursive: true });
            const bigPath = path.join(ignoredDir, "large-artifact.bin");
            const payloadV1 = Buffer.alloc(4096, 0x61);
            yield* fs.writeFile(bigPath, payloadV1);
            const big1 = yield* inspector.inspectWorkspace(record, { maxContentHashBytes: 512 });
            expect(big1.status).toBe("inspected");
            if (big1.status === "inspected") {
              expect(big1.counts.ignored).toBe(1);
              expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(big1.counts)).toBe(
                false,
              );
            }

            // Same-size in-place edit to the over-cap file shifts metadata mtime/ctime and contentDigest.
            const payloadV2 = Buffer.alloc(4096, 0x62);
            yield* fs.writeFile(bigPath, payloadV2);
            yield* Effect.promise(() => NodeFSP.utimes(bigPath, 1_800_000_010, 1_800_000_010));
            const big2 = yield* inspector.inspectWorkspace(record, { maxContentHashBytes: 512 });
            expect(big2.status).toBe("inspected");
            if (big1.status === "inspected" && big2.status === "inspected") {
              expect(big2.contentDigest).not.toBe(big1.contentDigest);
            }

            // Special file (FIFO) inside ignored directory stays inspected and shifts contentDigest.
            const fifoPath = path.join(ignoredDir, "dev.fifo");
            yield* Effect.scoped(spawner.string(ChildProcess.make("mkfifo", [fifoPath])));
            const fifoRes = yield* inspector.inspectWorkspace(record, {
              maxContentHashBytes: 512,
            });
            expect(fifoRes.status).toBe("inspected");
            if (big2.status === "inspected" && fifoRes.status === "inspected") {
              expect(fifoRes.contentDigest).not.toBe(big2.contentDigest);
            }
            yield* fs.remove(ignoredDir, { recursive: true });

            // 8. Large ignored directory collapsing (`--ignored=matching`) + truncated stat walk
            // hashes the full stream in-container so edits past the walk cap still shift contentDigest.
            const hugeNested = path.join(ignoredDir, "pkg", "nested");
            yield* fs.makeDirectory(hugeNested, { recursive: true });
            for (let i = 0; i < 40; i += 1) {
              const name = `entry-${String(i).padStart(2, "0")}.dat`;
              yield* fs.writeFileString(path.join(hugeNested, name), `payload-${i}\n`);
            }
            const trunc1 = yield* inspector.inspectWorkspace(record, {
              maxContentHashBytes: 64,
              maxWalkOutputBytes: 256,
            });
            expect(trunc1.status).toBe("inspected");
            if (trunc1.status === "inspected") {
              expect(trunc1.counts.ignored).toBe(1);
              expect(ContainerWorkspaceInspection.isWorkspaceCleanForPurge(trunc1.counts)).toBe(
                false,
              );
            }
            const tailFile = path.join(hugeNested, "entry-39.dat");
            yield* fs.writeFileString(tailFile, "payload-39-edited-after-truncation\n");
            yield* Effect.promise(() => NodeFSP.utimes(tailFile, 1_800_000_020, 1_800_000_020));
            const trunc2 = yield* inspector.inspectWorkspace(record, {
              maxContentHashBytes: 64,
              maxWalkOutputBytes: 256,
            });
            expect(trunc2.status).toBe("inspected");
            if (trunc1.status === "inspected" && trunc2.status === "inspected") {
              expect(trunc2.contentDigest).not.toBe(trunc1.contentDigest);
            }
            yield* fs.remove(ignoredDir, { recursive: true });
          }).pipe(Effect.provide(layer));
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );

  it("buildUntrustedRepoConfigDisables neutralizes diff.*.command and fails closed on unsafe subsections", () => {
    const safe = ContainerWorkspaceInspection.buildUntrustedRepoConfigDisables(
      "diff.custom.command\0filter.lfs.smudge\0hook.post-checkout.enabled\0",
    );
    expect(safe).not.toBeNull();
    expect(safe).toContain("diff.custom.command=");
    expect(safe).toContain("diff.custom.textconv=");
    expect(safe).toContain("diff.custom.external=");
    expect(safe).toContain("filter.lfs.smudge=");
    expect(safe).toContain("hook.post-checkout.enabled=false");

    expect(
      ContainerWorkspaceInspection.buildUntrustedRepoConfigDisables("diff.evil=x.textconv\0"),
    ).toBeNull();
    expect(
      ContainerWorkspaceInspection.buildUntrustedRepoConfigDisables("filter.evil\nline.clean\0"),
    ).toBeNull();
  });
});

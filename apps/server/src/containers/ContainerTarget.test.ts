// oxlint-disable effecttsgo/node-builtin-import -- sets up temporary sentinel project root directories for Gate W1 regression assertions.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import type { OrchestrationV2AppThread } from "@noli/contracts/orchestrationV2";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerProvider } from "@noli/contracts/server";
import type { ProviderInstance } from "@noli/provider-core/server/driver";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as RuntimePolicy from "../orchestration-v2/RuntimePolicy.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as ConfinedWorkspaces from "./ConfinedWorkspaces.ts";
import { wrapConfinedFileSystem } from "./confinedFileSystem.ts";
import { containerWorkspaceRef, setConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import { assertHostSpawnAllowedSync } from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import {
  isDefinitelyHost,
  makeFromLookup,
  resolveTargetFromState,
  ThreadWorkspaceResolutionError,
  type ThreadTargetLookupResult,
  type ThreadTargetSnapshot,
} from "./ContainerTarget.ts";

const makeRecord = (threadId: ThreadId): ContainerRecord => ({
  threadId,
  projectId: ProjectId.make("project:target-test"),
  executionTarget: "container",
  workspaceMode: "bind_worktree",
  worktreePath: "/tmp/wt-container",
  projectRootPath: "/tmp/repo",
  containerId: "cid-1",
  engineId: "engine-1",
  image: "buildpack-deps:noble-scm",
  toolsVolume: null,
  gitdirVolume: null,
  homeVolume: null,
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
  actualState: "running",
  taintReason: null,
  lastError: null,
  createdAt: "2026-12-01T00:00:00.000Z",
  updatedAt: "2026-12-01T00:00:00.000Z",
});

describe("ContainerTarget", () => {
  it("implements the fail-closed truth table for host, container, legacy, and inconsistent states", () => {
    const id = ThreadId.make("thread:truth");
    const rec = makeRecord(id);

    expect(
      resolveTargetFromState({ ownerThreadId: id, executionTarget: "container", record: rec }),
    ).toEqual({ target: "container", ownerThreadId: id, record: rec });

    expect(
      resolveTargetFromState({ ownerThreadId: id, executionTarget: "container", record: null }),
    ).toEqual({ target: "unknown", reason: "record_missing" });

    const host = resolveTargetFromState({
      ownerThreadId: id,
      executionTarget: "host",
      record: null,
    });
    expect(host).toEqual({ target: "host" });
    expect(isDefinitelyHost(host)).toBe(true);

    const inconsistent = resolveTargetFromState({
      ownerThreadId: id,
      executionTarget: "host",
      record: rec,
    });
    expect(inconsistent).toEqual({ target: "unknown", reason: "inconsistent" });
    expect(isDefinitelyHost(inconsistent)).toBe(false);

    // Legacy M1 threads without explicit executionTarget derive from presence of thread_containers row.
    expect(
      resolveTargetFromState({ ownerThreadId: id, executionTarget: undefined, record: rec }),
    ).toEqual({ target: "container", ownerThreadId: id, record: rec });
    expect(
      resolveTargetFromState({ ownerThreadId: id, executionTarget: undefined, record: null }),
    ).toEqual({ target: "host" });
  });

  it.effect(
    "follows native subagent lineage to the owning container thread and fails closed on errors/cycles",
    () =>
      Effect.gen(function* () {
        const parentId = ThreadId.make("thread:parent-container");
        const childId = ThreadId.make("thread:native-subagent");
        const cycleA = ThreadId.make("thread:cycle-a");
        const cycleB = ThreadId.make("thread:cycle-b");
        const missingId = ThreadId.make("thread:missing");
        const parentRecord = makeRecord(parentId);

        const snapshots = new Map<string, ThreadTargetSnapshot>([
          [
            parentId,
            {
              id: parentId,
              executionTarget: "container",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            childId,
            {
              id: childId,
              executionTarget: undefined,
              lineage: { parentThreadId: parentId, relationshipToParent: "subagent" },
            },
          ],
          [
            cycleA,
            {
              id: cycleA,
              executionTarget: undefined,
              lineage: { parentThreadId: cycleB, relationshipToParent: "subagent" },
            },
          ],
          [
            cycleB,
            {
              id: cycleB,
              executionTarget: undefined,
              lineage: { parentThreadId: cycleA, relationshipToParent: "subagent" },
            },
          ],
        ]);

        const target = makeFromLookup(
          (id): Effect.Effect<ThreadTargetLookupResult> => {
            if (id === ThreadId.make("thread:boom")) {
              return Effect.succeed({ kind: "read_failed" });
            }
            const found = snapshots.get(id);
            return Effect.succeed(
              found === undefined ? { kind: "missing" } : { kind: "found", thread: found },
            );
          },
          {
            get: (id) => Effect.succeed(id === parentId ? parentRecord : null),
          },
        );

        expect(yield* target.resolveThread(childId)).toEqual({
          target: "container",
          ownerThreadId: parentId,
          record: parentRecord,
        });
        expect(yield* target.resolveThread(cycleA)).toEqual({
          target: "unknown",
          reason: "inconsistent",
        });
        expect(yield* target.resolveThread(missingId)).toEqual({
          target: "unknown",
          reason: "thread_missing",
        });
        expect(yield* target.resolveThread(ThreadId.make("thread:boom"))).toEqual({
          target: "unknown",
          reason: "read_failed",
        });

        setConfinedWorktreeRoots(parentId, ["/tmp/wt-confined-target"]);
        try {
          expect(
            yield* target.resolveHostPurpose({
              purpose: "title",
              folderPath: "/tmp/other-project",
            }),
          ).toEqual({ target: "host" });
          expect(
            yield* target.resolveHostPurpose({
              purpose: "probe",
              folderPath: "/tmp/wt-confined-target/subdir",
            }),
          ).toEqual({ target: "unknown", reason: "inconsistent" });
        } finally {
          setConfinedWorktreeRoots(parentId, []);
        }
      }),
  );

  it.effect(
    "Gate W1: resolveThreadWorkspace owns sole Host fallback and refuses Host access for confined worktreePath=null threads",
    () =>
      Effect.gen(function* () {
        const sentinelRoot = yield* Effect.acquireRelease(
          Effect.promise(() => NodeFSP.mkdtemp("/tmp/noli-w1-sentinel-")),
          (dir) => Effect.promise(() => NodeFSP.rm(dir, { recursive: true, force: true })),
        );
        yield* Effect.promise(async () => {
          await NodeFSP.mkdir(NodePath.join(sentinelRoot, ".git"), { recursive: true });
          await NodeFSP.writeFile(NodePath.join(sentinelRoot, ".git", "config"), "[core]\n");
          await NodeFSP.writeFile(
            NodePath.join(sentinelRoot, "noli.json"),
            JSON.stringify({ setup: "touch /tmp/should-never-run" }),
          );
          await NodeFSP.writeFile(NodePath.join(sentinelRoot, "SENTINEL.txt"), "host-secret");
        });

        const projectId = ProjectId.make("project:w1-sentinel");
        const hostThreadId = ThreadId.make("thread:w1-host");
        const hostWorktreeThreadId = ThreadId.make("thread:w1-host-wt");
        const confinedNullWtId = ThreadId.make("thread:w1-container-null-wt");
        const pendingContainerId = ThreadId.make("thread:w1-container-pending");
        const closedContainerId = ThreadId.make("thread:w1-container-closed");
        const subagentId = ThreadId.make("thread:w1-container-subagent");

        const confinedRecord: ContainerRecord = {
          ...makeRecord(confinedNullWtId),
          projectId,
          workspaceMode: "volume",
          worktreePath: null,
          projectRootPath: sentinelRoot,
          generation: 3,
          actualState: "running",
          desiredState: "running",
        };
        const pendingRecord: ContainerRecord = {
          ...makeRecord(pendingContainerId),
          projectId,
          worktreePath: null,
          projectRootPath: sentinelRoot,
          containerId: null,
          generation: 1,
          actualState: "absent",
          desiredState: "running",
        };
        const closedRecord: ContainerRecord = {
          ...makeRecord(closedContainerId),
          projectId,
          worktreePath: null,
          projectRootPath: sentinelRoot,
          actualState: "deleted",
          desiredState: "deleted",
        };

        const snapshots = new Map<string, ThreadTargetSnapshot>([
          [
            hostThreadId,
            {
              id: hostThreadId,
              projectId,
              worktreePath: null,
              executionTarget: "host",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            hostWorktreeThreadId,
            {
              id: hostWorktreeThreadId,
              projectId,
              worktreePath: `${sentinelRoot}/wt-host`,
              executionTarget: "host",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            confinedNullWtId,
            {
              id: confinedNullWtId,
              projectId,
              worktreePath: null,
              executionTarget: "container",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            pendingContainerId,
            {
              id: pendingContainerId,
              projectId,
              worktreePath: null,
              executionTarget: "container",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            closedContainerId,
            {
              id: closedContainerId,
              projectId,
              worktreePath: null,
              executionTarget: "container",
              lineage: { parentThreadId: null, relationshipToParent: null },
            },
          ],
          [
            subagentId,
            {
              id: subagentId,
              projectId,
              worktreePath: null,
              executionTarget: undefined,
              lineage: { parentThreadId: confinedNullWtId, relationshipToParent: "subagent" },
            },
          ],
        ]);
        const records = new Map<string, ContainerRecord>([
          [confinedNullWtId, confinedRecord],
          [pendingContainerId, pendingRecord],
          [closedContainerId, closedRecord],
        ]);

        let projectRootReads = 0;
        const target = makeFromLookup(
          (id): Effect.Effect<ThreadTargetLookupResult> => {
            const found = snapshots.get(id);
            return Effect.succeed(
              found === undefined ? { kind: "missing" } : { kind: "found", thread: found },
            );
          },
          { get: (id) => Effect.succeed(records.get(id) ?? null) },
          (pid) => {
            projectRootReads += 1;
            return Effect.succeed(
              pid === projectId
                ? { kind: "found" as const, workspaceRoot: sentinelRoot }
                : { kind: "missing" as const },
            );
          },
        );

        // 1. Confirmed Host thread uses explicit worktree or sole fallback to projectRoot.
        expect(yield* target.resolveThreadWorkspace(hostWorktreeThreadId)).toEqual({
          kind: "host",
          path: `${sentinelRoot}/wt-host`,
        });
        expect(projectRootReads).toBe(0);
        expect(yield* target.resolveThreadWorkspace(hostThreadId)).toEqual({
          kind: "host",
          path: sentinelRoot,
        });
        expect(projectRootReads).toBe(1);

        // 2. Confined thread with worktreePath: null resolves to container without reading Host project root.
        expect(yield* target.resolveThreadWorkspace(confinedNullWtId)).toEqual({
          kind: "container",
          threadId: confinedNullWtId,
          generation: 3,
        });
        expect(yield* target.resolveThreadWorkspace(subagentId)).toEqual({
          kind: "container",
          threadId: confinedNullWtId,
          generation: 3,
        });
        expect(projectRootReads).toBe(1);

        // 3. Stale generation, pending without allowPending, closed, and missing fail closed.
        const expectFailCode = Effect.fnUntraced(function* (
          input: ContainerTarget.ResolveThreadWorkspaceInput,
          expectedReason: ThreadWorkspaceResolutionError["reason"],
        ) {
          const exit = yield* Effect.exit(target.resolveThreadWorkspace(input));
          expect(Exit.isFailure(exit)).toBe(true);
          if (Exit.isFailure(exit)) {
            const err = Cause.squash(exit.cause);
            expect(err).toBeInstanceOf(ThreadWorkspaceResolutionError);
            expect((err as ThreadWorkspaceResolutionError).reason).toBe(expectedReason);
          }
        });
        yield* expectFailCode(
          { threadId: confinedNullWtId, expectedGeneration: 2 },
          "stale_generation",
        );
        yield* expectFailCode({ threadId: pendingContainerId }, "workspace_pending");
        expect(
          yield* target.resolveThreadWorkspace({
            threadId: pendingContainerId,
            allowPending: true,
          }),
        ).toEqual({
          kind: "container",
          threadId: pendingContainerId,
          generation: 1,
        });
        yield* expectFailCode({ threadId: closedContainerId }, "workspace_closed");
        yield* expectFailCode(
          { threadId: ThreadId.make("thread:missing") },
          "workspace_unavailable",
        );

        // 4. Container workspace ref routes through ConfinedWorkspaces even when worktreePath === null,
        // and is refused by both ContainerSpawnGuard and wrapConfinedFileSystem.
        const wsRef = containerWorkspaceRef(confinedNullWtId);
        const confinedWsLayer = ConfinedWorkspaces.layer.pipe(
          Layer.provide(
            Layer.succeed(ContainerStore.ContainerStore, {
              get: (id: ThreadId) => Effect.succeed(records.get(id) ?? null),
              listAllActiveContainers: () => Effect.succeed([...records.values()]),
            } as unknown as ContainerStore.ContainerStore["Service"]),
          ),
        );
        const resolvedRef = yield* Effect.gen(function* () {
          const cw = yield* ConfinedWorkspaces.ConfinedWorkspaces;
          return yield* cw.resolvePath(`${wsRef}/src/index.ts`);
        }).pipe(Effect.provide(confinedWsLayer));
        expect(resolvedRef.kind).toBe("container");
        if (resolvedRef.kind === "container") {
          expect(resolvedRef.threadId).toBe(confinedNullWtId);
          expect(resolvedRef.relativePath).toBe("src/index.ts");
        }

        expect(() =>
          assertHostSpawnAllowedSync({ cwd: wsRef, command: "git", args: ["status"] }),
        ).toThrow();
        const guardedFs = wrapConfinedFileSystem(
          yield* FileSystem.FileSystem.pipe(Effect.provide(NodeFileSystem.layer)),
        );
        const fsExit = yield* Effect.exit(guardedFs.readFileString(`${wsRef}/SENTINEL.txt`));
        expect(Exit.isFailure(fsExit)).toBe(true);

        // 5. RuntimePolicy resolves confined thread with worktreePath: null to "/workspace"
        // with ZERO reads of sentinel project root, WorkspaceFolders, or AgentSourceControlEnvironment.
        let sentinelProjectLookups = 0;
        let workspaceFolderReads = 0;
        let agentEnvReads = 0;
        const claudeInstanceId = ProviderInstanceId.make("claudeAgent");
        const runtimePolicyLayer = RuntimePolicy.layerFromProjectStore.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(ContainerTarget.ContainerTarget, target),
              Layer.succeed(ProjectStore.ProjectStoreV2, {
                get: () => {
                  sentinelProjectLookups += 1;
                  return Effect.succeedSome({
                    id: projectId,
                    workspaceRoot: sentinelRoot,
                    title: "Sentinel",
                    defaultModelSelection: null,
                    scripts: [],
                    createdAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                    updatedAt: DateTime.makeUnsafe("2027-01-01T00:00:00.000Z"),
                  });
                },
              } as unknown as ProjectStore.ProjectStoreV2["Service"]),
              Layer.succeed(
                WorkspaceFolders.WorkspaceFolders,
                WorkspaceFolders.WorkspaceFolders.of({
                  forThread: () => {
                    workspaceFolderReads += 1;
                    return Effect.succeed({ folders: [], extraRoots: [] });
                  },
                  submodules: () => Effect.succeed([]),
                  list: () => Effect.succeed({ folders: [] }),
                  scan: () =>
                    Effect.succeed({
                      workspaceRoot: sentinelRoot,
                      isGitRepository: true,
                      codeWorkspaceFile: null,
                      folders: [],
                    }),
                }),
              ),
              Layer.succeed(
                AgentSourceControlEnvironment.AgentSourceControlEnvironment,
                AgentSourceControlEnvironment.AgentSourceControlEnvironment.of({
                  forCheckout: () => {
                    agentEnvReads += 1;
                    return Effect.succeed({});
                  },
                }),
              ),
              Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
                getInstance: () =>
                  Effect.succeed({
                    snapshot: {
                      getSnapshot: Effect.succeed({
                        supportedRuntimeModes: ["approval-required", "auto", "full-access"],
                      } as unknown as ServerProvider),
                    },
                  } as ProviderInstance),
                listInstances: Effect.succeed([]),
                listUnavailable: Effect.succeed([]),
                streamChanges: Stream.empty,
                subscribeChanges: Effect.never,
              }),
              ServerSettings.layerTest(),
            ),
          ),
        );
        const now = yield* DateTime.now;
        const confinedAppThread: OrchestrationV2AppThread = {
          createdBy: "user",
          creationSource: "web",
          id: confinedNullWtId,
          projectId,
          title: "Confined Null Worktree",
          providerInstanceId: claudeInstanceId,
          modelSelection: {
            instanceId: claudeInstanceId,
            model: "claude-sonnet-5-5",
          },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          executionTarget: "container",
          activeProviderThreadId: null,
          lineage: {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: confinedNullWtId,
          },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        };
        const resolvedPolicy = yield* Effect.gen(function* () {
          const rp = yield* RuntimePolicy.RuntimePolicyV2;
          return yield* rp.resolve({
            thread: confinedAppThread,
            modelSelection: confinedAppThread.modelSelection,
          });
        }).pipe(Effect.provide(runtimePolicyLayer));
        expect(resolvedPolicy.cwd).toBe("/workspace");
        expect(sentinelProjectLookups).toBe(0);
        expect(workspaceFolderReads).toBe(0);
        expect(agentEnvReads).toBe(0);

        // 6. Uncommitted Host thread.create + isolated Host subagent worktrees + volume pending +
        // malformed container ref fail-closed + zero-roots ContainerSpawnGuard check.
        const hostParentId = ThreadId.make("thread:host-parent");
        const hostIsolatedChildId = ThreadId.make("thread:host-isolated-child");
        const uncommittedHostId = ThreadId.make("thread:host-uncommitted");
        const volumePendingId = ThreadId.make("thread:volume-pending");
        const parentHostWt = NodePath.join(sentinelRoot, "host-parent-wt");
        const childHostWt = NodePath.join(sentinelRoot, "host-child-wt");
        yield* Effect.promise(() => NodeFSP.mkdir(parentHostWt, { recursive: true }));
        yield* Effect.promise(() => NodeFSP.mkdir(childHostWt, { recursive: true }));

        snapshots.set(hostParentId, {
          id: hostParentId,
          projectId,
          worktreePath: parentHostWt,
          deletedAt: null,
          executionTarget: "host",
          lineage: { parentThreadId: null, relationshipToParent: null },
        });
        snapshots.set(hostIsolatedChildId, {
          id: hostIsolatedChildId,
          projectId,
          worktreePath: childHostWt,
          deletedAt: null,
          executionTarget: "host",
          lineage: { parentThreadId: hostParentId, relationshipToParent: "subagent" },
        });
        snapshots.set(volumePendingId, {
          id: volumePendingId,
          projectId,
          worktreePath: null,
          deletedAt: null,
          executionTarget: "container",
          lineage: { parentThreadId: null, relationshipToParent: null },
        });
        records.set(volumePendingId, {
          ...makeRecord(volumePendingId),
          workspaceMode: "volume",
          worktreePath: null,
          containerId: null,
          actualState: "absent",
        });

        // Isolated Host subagent resolves to its OWN worktreePath, never its parent's worktreePath.
        expect(yield* target.resolveThreadWorkspace(hostIsolatedChildId)).toEqual({
          kind: "host",
          path: childHostWt,
        });

        // Uncommitted Host thread (not yet in ProjectionStore) succeeds when initialThread is supplied.
        const uncommittedSnapshot: ThreadTargetSnapshot = {
          id: uncommittedHostId,
          projectId,
          worktreePath: null,
          deletedAt: null,
          executionTarget: "host",
          lineage: { parentThreadId: hostParentId, relationshipToParent: "subagent" },
        };
        expect(
          yield* target.resolveThread({
            threadId: uncommittedHostId,
            initialThread: uncommittedSnapshot,
          }),
        ).toEqual({ target: "host" });
        expect(
          yield* target.resolveThreadWorkspace({
            threadId: uncommittedHostId,
            initialThread: uncommittedSnapshot,
          }),
        ).toEqual({ kind: "host", path: sentinelRoot });

        // Unprovisioned volume-mode container fails closed as workspace_pending unless allowPending.
        yield* expectFailCode({ threadId: volumePendingId }, "workspace_pending");
        expect(
          yield* target.resolveThreadWorkspace({ threadId: volumePendingId, allowPending: true }),
        ).toEqual({
          kind: "container",
          threadId: volumePendingId,
          generation: 1,
        });

        // ConfinedWorkspaces & ContainerSpawnGuard refuse container refs (including malformed ones)
        // even when zero bind-mounted roots are registered (volume-only mode).
        setConfinedWorktreeRoots(confinedNullWtId, []);
        expect(ConfinedWorkspaces.matchConfinedPathSync(wsRef)).not.toBeNull();
        expect(
          yield* Effect.promise(() => ConfinedWorkspaces.matchConfinedPathAsync(wsRef)),
        ).not.toBeNull();
        expect(
          yield* Effect.promise(() => ConfinedWorkspaces.matchConfinedOverlapAsync(`${wsRef}/src`)),
        ).not.toBeNull();
        const malformedRef = `${ContainerTarget.CONTAINER_WORKSPACE_REF_PREFIX}%ZZ`;
        expect(ConfinedWorkspaces.matchConfinedPathSync(malformedRef)).not.toBeNull();
        const resolvedMalformed = yield* Effect.gen(function* () {
          const cw = yield* ConfinedWorkspaces.ConfinedWorkspaces;
          return yield* cw.resolvePath(malformedRef);
        }).pipe(Effect.provide(confinedWsLayer));
        expect(resolvedMalformed.kind).toBe("unknown");
        expect(() =>
          assertHostSpawnAllowedSync({ cwd: wsRef, command: "git", args: ["status"] }),
        ).toThrow();
      }).pipe(Effect.scoped),
  );
});

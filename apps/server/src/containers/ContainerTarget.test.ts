import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerRecord } from "@noli/contracts/containers";
import * as Effect from "effect/Effect";

import { setConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";
import {
  isDefinitelyHost,
  makeFromLookup,
  resolveTargetFromState,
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
});

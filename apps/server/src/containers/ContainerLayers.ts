import { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerOperationError, type ContainerRecord } from "@noli/contracts/containers";
import { MeshError } from "@noli/contracts/mesh";
import { NOLI_PROJECT_FILE_NAME } from "@noli/contracts/noliProjectFile";
import { ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES } from "@noli/contracts/orchestrationV2";
import { parseNoliProjectFile } from "@noli/shared/noliProjectFile";
import { resolveProjectScripts } from "@noli/shared/projectScripts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";

import * as LinuxHarnesses from "../managedTools/LinuxHarnesses.ts";
import * as MeshSsh from "../mesh/MeshSsh.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ConfinedWorkspaces from "./ConfinedWorkspaces.ts";
import * as ContainerAntigravityLaunch from "./ContainerAntigravityLaunch.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerClaudeLaunch from "./ContainerClaudeLaunch.ts";
import * as ContainerCodexLaunch from "./ContainerCodexLaunch.ts";
import * as ContainerConnections from "./ContainerConnections.ts";
import * as ContainerEditor from "./ContainerEditor.ts";
import * as ContainerEditorStore from "./ContainerEditorStore.ts";
import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";
import * as ContainerExit from "./ContainerExit.ts";
import * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerGitCredentials from "./ContainerGitCredentials.ts";
import * as ContainerHostFork from "./ContainerHostFork.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInputs from "./ContainerInputs.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerOpenCodeLaunch from "./ContainerOpenCodeLaunch.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPreviews from "./ContainerPreviews.ts";
import * as ContainerPtyAdapter from "./ContainerPtyAdapter.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerSpawnGuard from "./ContainerSpawnGuard.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerSystemRuntime from "./ContainerSystemRuntime.ts";
import * as ContainerTarget from "./ContainerTarget.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerTranscripts from "./ContainerTranscripts.ts";
import * as ContainerWorkspaceInspection from "./ContainerWorkspaceInspection.ts";
import * as ContainerWorkspaceSeed from "./ContainerWorkspaceSeed.ts";
import * as ConfinedFileSystem from "./confinedFileSystem.ts";

const SHA_PATTERN = /^[0-9a-f]{40,64}$/u;

const countPorcelainZEntries = (stdout: string): number => {
  if (stdout.length === 0) return 0;
  const parts = stdout.split("\0");
  let count = 0;
  for (let index = 0; index < parts.length; index += 1) {
    const entry = parts[index];
    if (!entry || entry.length < 3) continue;
    count += 1;
    // Rename and copy entries carry a second NUL-delimited path token.
    if (entry[0] === "R" || entry[0] === "C" || entry[1] === "R" || entry[1] === "C") {
      index += 1;
    }
  }
  return count;
};

/** Probes Docker engine readiness and broker health for ContainerEngineWatch and ContainerExit. */
export const layerEngineProbe = Layer.effect(
  ContainerEngineWatch.ContainerEngineProbe,
  Effect.gen(function* () {
    const runtime = yield* ContainerRuntime.ContainerRuntime;
    const broker = yield* ContainerBroker.ContainerBroker;
    return ContainerEngineWatch.ContainerEngineProbe.of({
      probe: Effect.gen(function* () {
        const status = yield* runtime.probeEngineStatus(0);
        if (status.status !== "ready") return status.status;
        if (status.endpoint === null) return "docker_stopped";
        return yield* broker.ensureRunning(status.endpoint).pipe(
          Effect.as("ready" as const),
          Effect.catch((err) => Effect.succeed(ContainerExit.engineIssueOf(err) ?? "broker_error")),
        );
      }),
    });
  }),
);

/** Bridges ContainerHostFork to container storage, Git import, project commands, and Orchestrator. */
export const layerHostForkPorts = Layer.effect(
  ContainerHostFork.ContainerHostForkPorts,
  Effect.gen(function* () {
    const store = yield* ContainerStore.ContainerStore;
    const runtime = yield* ContainerRuntime.ContainerRuntime;
    const broker = yield* ContainerBroker.ContainerBroker;
    const git = yield* ContainerGit.ContainerGit;
    const paths = yield* ContainerPaths.ContainerPaths;
    const dispatcher = yield* ContainerHostFork.ContainerHostForkDispatcher;
    const vcsProcess = yield* VcsProcess.VcsProcess;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const random = yield* SecureRandom.SecureRandom;
    const projectionStore = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
    const projectStore = yield* Effect.serviceOption(ProjectStore.ProjectStoreV2);
    const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
    const workspaceInspection = yield* Effect.serviceOption(
      ContainerWorkspaceInspection.ContainerWorkspaceInspection,
    );

    const isBusy = Effect.fn("ContainerHostForkPorts.isBusy")(function* (threadId: ThreadId) {
      if (Option.isNone(projectionStore)) return false;
      const runs = yield* projectionStore.value.getThreadRecords(threadId, ["runs"]).pipe(
        Effect.map((projection) => projection.runs),
        Effect.catchTags({
          ProjectionStoreThreadNotFoundError: () => Effect.succeed([]),
        }),
        Effect.mapError(
          (cause) =>
            new ContainerOperationError({
              operation: "continueOnHost",
              detail: `Could not read thread run state (${cause.message}).`,
            }),
        ),
      );
      return runs.some((run) =>
        (ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES as ReadonlyArray<string>).includes(
          run.status,
        ),
      );
    });

    const requireContainerRecord = Effect.fnUntraced(function* (
      threadId: ThreadId,
      operation: string,
    ) {
      const record = yield* store.get(threadId);
      if (
        record === null ||
        record.executionTarget !== "container" ||
        record.desiredState === "deleted" ||
        record.actualState === "deleted"
      ) {
        return yield* new ContainerOperationError({
          operation,
          detail: `Thread ${threadId} is not an active container thread.`,
        });
      }
      if (record.projectRootPath === null || record.baseCommit === null) {
        return yield* new ContainerOperationError({
          operation,
          detail: `Container thread ${threadId} has no initialized repository base commit yet.`,
        });
      }
      return {
        ...record,
        projectRootPath: record.projectRootPath,
        baseCommit: record.baseCommit,
      };
    });

    const collectProjectCommands = Effect.fnUntraced(function* (
      projectId: ContainerRecord["projectId"],
      projectRootPath: string,
    ) {
      const commands = new Set<string>();
      if (Option.isSome(projectStore) && Option.isSome(serverSettings)) {
        const [project, settings] = yield* Effect.all([
          projectStore.value.get(projectId).pipe(
            Effect.mapError(
              (cause) =>
                new ContainerOperationError({
                  operation: "prepareHostFork",
                  detail: `Failed to read project scripts for held-file inspection: ${cause.message}`,
                }),
            ),
          ),
          serverSettings.value.getSettings.pipe(
            Effect.mapError(
              (cause) =>
                new ContainerOperationError({
                  operation: "prepareHostFork",
                  detail: `Failed to read server settings for held-file inspection: ${cause.message}`,
                }),
            ),
          ),
        ]);
        if (Option.isSome(project)) {
          for (const script of resolveProjectScripts(settings, {
            id: project.value.projectId,
            scripts: project.value.scripts,
          })) {
            if (script.command.trim().length > 0) commands.add(script.command);
          }
        }
      }
      const projectFilePath = path.join(projectRootPath, NOLI_PROJECT_FILE_NAME);
      const rawProjectFile = yield* fileSystem.readFileString(projectFilePath).pipe(
        Effect.catch((error) =>
          error._tag === "PlatformError" && error.reason._tag === "NotFound"
            ? Effect.succeed(null)
            : Effect.fail(
                new ContainerOperationError({
                  operation: "prepareHostFork",
                  detail: `Failed to read ${NOLI_PROJECT_FILE_NAME} for held-file inspection: ${error.message}`,
                }),
              ),
        ),
      );
      if (rawProjectFile !== null) {
        const parsed = parseNoliProjectFile(rawProjectFile);
        if (parsed === null) {
          return yield* new ContainerOperationError({
            operation: "prepareHostFork",
            detail: `Could not parse ${NOLI_PROJECT_FILE_NAME} while inspecting Continue on Host project commands.`,
          });
        }
        if (parsed.worktreeLayout?.create) commands.add(parsed.worktreeLayout.create);
        if (parsed.worktreeLayout?.remove) commands.add(parsed.worktreeLayout.remove);
        for (const script of parsed.scripts ?? []) {
          if (script.command.trim().length > 0) commands.add(script.command);
        }
      }
      return [...commands];
    });

    const uniqueInspectTag = Effect.fnUntraced(function* (prefix: string, threadId: ThreadId) {
      const rand = (yield* random.uuidV4()).replaceAll("-", "").slice(0, 8);
      return {
        containerNameOverride: `${prefix}-${ContainerPaths.containerThreadSlug(threadId)}-${rand}`,
        execThreadId: ThreadId.make(`${threadId}:${prefix}:${rand}`),
      };
    });

    const countUncommittedFilesBestEffort = Effect.fnUntraced(function* (
      record: ContainerRecord,
      hostObjectsDir: string,
    ): Effect.fn.Return<number | null> {
      if (record.worktreePath === null || record.gitdirVolume === null) return null;
      return yield* Effect.gen(function* () {
        if (record.actualState === "running" && record.containerId !== null) {
          const { identity } = yield* runtime.connectEngine(record.engineId);
          const socket = yield* broker.openExecStream({
            threadId: record.threadId,
            user: identity.harnessUser,
            workingDir: "/workspace",
            env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
            cmd: [
              "git",
              ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
              "-C",
              "/workspace",
              "status",
              "--porcelain=v1",
              "-z",
            ],
          });
          const result = yield* ContainerInspector.runFramedExecOnSocket({
            socket,
            timeoutMs: 15_000,
          });
          return result.exitCode === 0 ? countPorcelainZEntries(result.stdout) : null;
        }
        const hostGitPointerFile = yield* git.ensureGitPointerFile(record.threadId);
        const { containerNameOverride, execThreadId: inspectThreadId } = yield* uniqueInspectTag(
          "noli-hf-ws",
          record.threadId,
        );
        return yield* Effect.acquireUseRelease(
          runtime.createAndStartWorkspaceInspectContainer({
            threadId: record.threadId,
            image: record.image,
            gitdirVolume: record.gitdirVolume!,
            hostObjectsDir,
            worktreePath: record.worktreePath!,
            hostGitPointerFile,
            expectedEngineId: record.engineId,
            containerNameOverride,
          }),
          (inspect) =>
            Effect.gen(function* () {
              yield* broker.ensureRunning(inspect.dockerEndpoint);
              const attached = yield* broker.attach({
                dockerEndpoint: inspect.dockerEndpoint,
                threadId: inspectThreadId,
                containerId: inspect.containerId,
                generation: record.generation,
                bridgeUser: inspect.identity.bridgeUser,
                harnessUser: inspect.identity.harnessUser,
                allowedHosts: [],
                gatewayHosts: [],
              });
              if (!attached.ok) return null;
              const socket = yield* broker.openExecStream({
                threadId: inspectThreadId,
                user: inspect.identity.harnessUser,
                workingDir: "/workspace",
                env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV, "GIT_OPTIONAL_LOCKS=0"],
                cmd: [
                  "git",
                  ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
                  "-C",
                  "/workspace",
                  "status",
                  "--porcelain=v1",
                  "-z",
                ],
              });
              const result = yield* ContainerInspector.runFramedExecOnSocket({
                socket,
                timeoutMs: 15_000,
              });
              return result.exitCode === 0 ? countPorcelainZEntries(result.stdout) : null;
            }),
          (inspect) =>
            broker
              .detach(inspectThreadId)
              .pipe(
                Effect.andThen(
                  runtime.stopContainer(inspect.containerId, record.engineId).pipe(Effect.ignore),
                ),
                Effect.andThen(
                  runtime.removeContainer(inspect.containerId, record.engineId).pipe(Effect.ignore),
                ),
              ),
        );
      }).pipe(Effect.orElseSucceed(() => null));
    });

    const source = Effect.fn("ContainerHostForkPorts.source")(function* (threadId: ThreadId) {
      const record = yield* requireContainerRecord(threadId, "prepareHostFork");
      if (yield* isBusy(threadId)) {
        return yield* new ContainerOperationError({
          operation: "prepareHostFork",
          detail: "Stop the agent in this thread before continuing on the Host.",
        });
      }
      const projectCommands = yield* collectProjectCommands(
        record.projectId,
        record.projectRootPath,
      );
      return {
        projectRootPath: record.projectRootPath,
        baseCommit: record.baseCommit,
        projectCommands,
      };
    });

    const importCommits = Effect.fn("ContainerHostForkPorts.importCommits")(function* (
      threadId: ThreadId,
    ) {
      const record = yield* requireContainerRecord(threadId, "prepareHostFork");
      if (record.gitdirVolume === null) {
        return yield* new ContainerOperationError({
          operation: "prepareHostFork",
          detail: `Container thread ${threadId} has no private gitdir volume to import.`,
        });
      }
      const isVolumeMode = record.workspaceMode === "volume";
      const hostObjectsDir = isVolumeMode
        ? null
        : yield* git.resolveHostObjectsDir(record.projectRootPath);
      const { containerNameOverride, execThreadId } = yield* uniqueInspectTag(
        "noli-hf-git",
        threadId,
      );
      const imported = yield* Effect.acquireUseRelease(
        runtime.createAndStartGitInspectContainer({
          threadId,
          image: record.image,
          gitdirVolume: record.gitdirVolume,
          hostObjectsDir,
          expectedEngineId: record.engineId,
          containerNameOverride,
        }),
        (inspectContainer) =>
          Effect.gen(function* () {
            const brokerBin = yield* broker.ensureRunning(inspectContainer.dockerEndpoint);
            const attached = yield* broker.attach({
              dockerEndpoint: inspectContainer.dockerEndpoint,
              threadId: execThreadId,
              containerId: inspectContainer.containerId,
              generation: record.generation,
              bridgeUser: inspectContainer.identity.bridgeUser,
              harnessUser: inspectContainer.identity.harnessUser,
              allowedHosts: [],
              gatewayHosts: [],
            });
            if (!attached.ok) {
              return yield* new ContainerOperationError({
                operation: "prepareHostFork",
                detail: attached.error ?? "Failed to attach bridge to git inspection container.",
              });
            }
            return yield* git.importCommits({
              threadId,
              execThreadId,
              projectRootPath: record.projectRootPath,
              brokerBin,
              controlSocketPath: paths.controlSocketPath,
              containerUser: inspectContainer.identity.harnessUser,
            });
          }),
        (inspectContainer) =>
          broker
            .detach(execThreadId)
            .pipe(
              Effect.andThen(
                runtime
                  .stopContainer(inspectContainer.containerId, record.engineId)
                  .pipe(Effect.ignore),
              ),
              Effect.andThen(
                runtime
                  .removeContainer(inspectContainer.containerId, record.engineId)
                  .pipe(Effect.ignore),
              ),
            ),
      );
      if (isVolumeMode && Option.isSome(workspaceInspection)) {
        const inspected = yield* workspaceInspection.value.inspectWorkspace(record);
        if (inspected.status === "inspected") {
          return {
            commitSha: imported.importedCommit,
            uncommittedFiles: inspected.counts.uncommitted,
            ignoredFiles: inspected.counts.ignored,
            stashes: inspected.counts.stash,
            privateTags: inspected.counts.tag,
          };
        }
        return {
          commitSha: imported.importedCommit,
          uncommittedFiles: null,
          ignoredFiles: null,
          stashes: null,
          privateTags: null,
        };
      }
      const uncommittedFiles =
        hostObjectsDir === null
          ? null
          : yield* countUncommittedFilesBestEffort(record, hostObjectsDir);
      return { commitSha: imported.importedCommit, uncommittedFiles };
    });

    const hasNewerCommits = Effect.fn("ContainerHostForkPorts.hasNewerCommits")(function* (input: {
      readonly threadId: ThreadId;
      readonly commitSha: string;
    }) {
      const record = yield* requireContainerRecord(input.threadId, "forkToHost");
      if (record.gitdirVolume === null) return false;
      const hostObjectsDir =
        record.workspaceMode === "volume"
          ? null
          : yield* git.resolveHostObjectsDir(record.projectRootPath);
      const { containerNameOverride, execThreadId } = yield* uniqueInspectTag(
        "noli-hf-chk",
        input.threadId,
      );
      const containerHead = yield* Effect.acquireUseRelease(
        runtime.createAndStartGitInspectContainer({
          threadId: input.threadId,
          image: record.image,
          gitdirVolume: record.gitdirVolume,
          hostObjectsDir,
          expectedEngineId: record.engineId,
          containerNameOverride,
        }),
        (inspectContainer) =>
          Effect.gen(function* () {
            yield* broker.ensureRunning(inspectContainer.dockerEndpoint);
            const attached = yield* broker.attach({
              dockerEndpoint: inspectContainer.dockerEndpoint,
              threadId: execThreadId,
              containerId: inspectContainer.containerId,
              generation: record.generation,
              bridgeUser: inspectContainer.identity.bridgeUser,
              harnessUser: inspectContainer.identity.harnessUser,
              allowedHosts: [],
              gatewayHosts: [],
            });
            if (!attached.ok) {
              return yield* new ContainerOperationError({
                operation: "forkToHost",
                detail: attached.error ?? "Failed to attach bridge to git inspection container.",
              });
            }
            const socket = yield* broker.openExecStream({
              threadId: execThreadId,
              user: inspectContainer.identity.harnessUser,
              workingDir: "/tmp",
              env: [...ContainerInspector.HARDENED_CONTAINER_GIT_ENV],
              cmd: [
                "git",
                ...ContainerInspector.HARDENED_CONTAINER_GIT_CONFIG_ARGS,
                "--git-dir=/noli/gitdir",
                "rev-parse",
                "--verify",
                "HEAD^{commit}",
              ],
            });
            const result = yield* ContainerInspector.runFramedExecOnSocket({
              socket,
              timeoutMs: 15_000,
            });
            if (result.exitCode !== 0) {
              return yield* new ContainerOperationError({
                operation: "forkToHost",
                detail: `Could not read container HEAD (${result.stderr.trim() || `exit ${result.exitCode}`}).`,
              });
            }
            return result.stdout.trim();
          }),
        (inspectContainer) =>
          broker
            .detach(execThreadId)
            .pipe(
              Effect.andThen(
                runtime
                  .stopContainer(inspectContainer.containerId, record.engineId)
                  .pipe(Effect.ignore),
              ),
              Effect.andThen(
                runtime
                  .removeContainer(inspectContainer.containerId, record.engineId)
                  .pipe(Effect.ignore),
              ),
            ),
      );
      if (!SHA_PATTERN.test(containerHead)) return true;
      if (containerHead === input.commitSha) return false;
      const ancestorCheck = yield* vcsProcess
        .run({
          operation: "ContainerHostForkPorts.isAncestor",
          command: "git",
          cwd: record.projectRootPath,
          args: ["merge-base", "--is-ancestor", containerHead, input.commitSha],
          allowNonZeroExit: true,
        })
        .pipe(Effect.orElseSucceed(() => ({ exitCode: 1 })));
      return ancestorCheck.exitCode !== 0;
    });

    const createHostThread = Effect.fn("ContainerHostForkPorts.createHostThread")(function* (
      input: ContainerHostFork.HostForkThread,
    ) {
      yield* dispatcher.dispatch({
        type: "thread.host-fork.create",
        commandId: input.commandId,
        threadId: input.threadId,
        sourceThreadId: input.sourceThreadId,
        operationId: input.operationId,
        commitSha: input.commitSha,
        digest: input.digest,
        branch: input.branch,
        worktreePath: input.worktreePath,
      });
    });

    return ContainerHostFork.ContainerHostForkPorts.of({
      source,
      importCommits,
      hasNewerCommits,
      createHostThread,
      isBusy,
    });
  }),
);

/** Transport-only container layers (no SQLite dependency) for attaching ContainerIngress to HTTP. */
export const layerTransport = ContainerIngress.layer.pipe(Layer.provideMerge(ContainerPaths.layer));

/** Wraps ChildProcessSpawner below SQLite using the live registry hydrated by ContainerStore. */
export const layerGuardedSpawner = ContainerSpawnGuard.guardChildProcessSpawnerLayer.pipe(
  Layer.provideMerge(ContainerSpawnGuard.layerGlobal),
);

/** Defense-in-depth FileSystem wrapper refusing host paths inside confined container worktrees. */
export const layerGuardedFileSystem = ConfinedFileSystem.guardFileSystemLayer;

/** Single memoized ContainerStore layer shared by ContainerLayers and Docker hiding (F7). */
export const layerStore = ContainerStore.layer;

/** Bridges ContainerEditor to ContainerConnections' single-owner `container_policy` session. */
export const layerEditorMeshPort = Layer.effect(
  ContainerEditor.ContainerEditorMeshPort,
  Effect.map(ContainerConnections.ContainerConnections, (connections) =>
    ContainerEditor.ContainerEditorMeshPort.of({
      unavailable: connections.editorUnavailable,
      localInstanceId: connections.localMeshInstanceId,
      currentPairing: connections.currentEditorPairing,
      requestHelper: connections.requestEditorHelper,
      register: connections.editorRegister,
      renew: connections.editorRenew,
      revoke: connections.editorRevoke,
      events: connections.editorEvents,
    }),
  ),
);

/** Bridges ContainerEditor to managed OpenSSH container aliases (`MeshContainerSsh`). */
const layerEditorSshPort = Layer.effect(
  ContainerEditor.ContainerEditorSshPort,
  Effect.map(Effect.serviceOption(MeshSsh.MeshContainerSsh), (ssh) =>
    Option.isSome(ssh)
      ? ContainerEditor.ContainerEditorSshPort.of({
          aliasFor: ssh.value.aliasFor,
          ...(ssh.value.lookupAlias === undefined ? {} : { lookupAlias: ssh.value.lookupAlias }),
          drop: ssh.value.drop,
          retain: ssh.value.retain,
        })
      : ContainerEditor.ContainerEditorSshPort.of({
          aliasFor: Effect.fn("ContainerEditor.ContainerEditorSshPort.aliasFor")(() =>
            Effect.fail(
              new MeshError({
                reason: "unavailable",
                detail: "Container SSH configuration is unavailable on this machine.",
              }),
            ),
          ),
          lookupAlias: Effect.fn("ContainerEditor.ContainerEditorSshPort.lookupAlias")(() =>
            Effect.succeed(null),
          ),
          drop: Effect.fn("ContainerEditor.ContainerEditorSshPort.drop")(() => Effect.void),
          retain: Effect.fn("ContainerEditor.ContainerEditorSshPort.retain")(() => Effect.void),
        }),
  ),
);

/** Bridges ContainerEditor to live running thread container generations. */
export const layerEditorThreadPort = Layer.effect(
  ContainerEditor.ContainerEditorThreadPort,
  Effect.map(ContainerStore.ContainerStore, (store) =>
    ContainerEditor.ContainerEditorThreadPort.of({
      runningGeneration: Effect.fn("ContainerEditorThreadPort.runningGeneration")(
        function* (threadId) {
          const record = yield* store.get(threadId);
          return record !== null &&
            record.executionTarget === "container" &&
            record.desiredState === "running" &&
            record.actualState === "running" &&
            record.taintReason === null
            ? record.generation
            : null;
        },
      ),
    }),
  ),
);

/** Hooks container thread & Mesh pairing invalidation plus push notifications into ContainerEditor. */
export const layerEditorLifecycle = Layer.effectDiscard(
  Effect.gen(function* () {
    const editor = yield* ContainerEditor.ContainerEditor;
    const reconciler = yield* ContainerReconciler.ContainerReconciler;
    const connections = yield* ContainerConnections.ContainerConnections;
    const store = yield* ContainerStore.ContainerStore;

    const unregisterLifecycle = reconciler.registerLifecycleListener((threadId, reason) =>
      Effect.gen(function* () {
        if (reason === "import") return;
        if (reason === "delete") {
          yield* editor.endForThread(threadId, "deleted");
          return;
        }
        if (reason === "rebuild") {
          yield* editor.endForThread(threadId, "rebuilt");
          return;
        }
        const record = yield* store.get(threadId);
        const endReason =
          record?.desiredState === "absent"
            ? "archived"
            : record?.desiredState === "stopped"
              ? "settled"
              : "container_stopped";
        yield* editor.endForThread(threadId, endReason);
      }),
    );
    yield* Effect.addFinalizer(() => Effect.sync(unregisterLifecycle));

    const unregisterPairing = connections.registerPairingInvalidationListener((event) =>
      event.pairingIdentity === undefined
        ? Effect.void
        : editor.endForPairing(event.pairingIdentity, event.reason),
    );
    yield* Effect.addFinalizer(() => Effect.sync(unregisterPairing));

    if (reconciler.notifyEditorChanged !== undefined) {
      const notifyEditorChanged = reconciler.notifyEditorChanged;
      yield* editor.changes.pipe(
        Stream.runForEach((attachment) => notifyEditorChanged(attachment.threadId)),
        Effect.ignoreCause,
        Effect.forkScoped,
      );
    }
  }),
);

/** Composes all container services so `noliServerLayers.ts` wires them in one seam. */
export const layer = (() => {
  const stage0 = Layer.mergeAll(
    layerTransport,
    layerStore,
    ContainerEditorStore.layer,
    ContainerGitCredentials.layer,
    ContainerHostFork.layerDispatcher,
  );
  const stage1 = Layer.mergeAll(
    ContainerTarget.layer,
    ConfinedWorkspaces.layer,
    ContainerGit.layer,
    ContainerOverlays.layer,
    ContainerInputs.layer,
    LinuxHarnesses.layer,
    ContainerBroker.layer,
  ).pipe(Layer.provideMerge(stage0));
  const stage1b = Layer.mergeAll(
    ContainerToolsVolume.layer,
    // Placed after ContainerBroker so layerBrokerSocket subscribes to onBrokerReset invalidation.
    ContainerPreviews.layer.pipe(Layer.provide(ContainerPreviews.layerBrokerSocket)),
  ).pipe(Layer.provideMerge(stage1));
  const stage2 = Layer.mergeAll(ContainerGitAuthz.layer, ContainerRuntime.layer).pipe(
    Layer.provideMerge(stage1b),
  );
  const stage2b = Layer.mergeAll(
    ContainerWorkspaceSeed.layer,
    ContainerWorkspaceInspection.layer,
    ContainerSystemRuntime.layer,
  ).pipe(Layer.provideMerge(stage2));
  const stage3 = Layer.mergeAll(
    layerEngineProbe,
    ContainerApprovals.layer,
    ContainerHostFork.layer.pipe(Layer.provide(layerHostForkPorts)),
  ).pipe(Layer.provideMerge(stage2b));
  const stage3b = Layer.mergeAll(
    ContainerEngineWatch.layer,
    ContainerExit.layer,
    ContainerModelGateway.layer,
  ).pipe(Layer.provideMerge(stage3));
  const stage4 = ContainerReconciler.layer.pipe(Layer.provideMerge(stage3b));
  const stage5 = Layer.mergeAll(
    ContainerInspector.layer,
    ContainerPtyAdapter.layer,
    ContainerClaudeLaunch.layer,
    ContainerCodexLaunch.layer,
    ContainerOpenCodeLaunch.layer,
    ContainerConnections.layer,
  ).pipe(Layer.provideMerge(stage4));
  const stage5b = ContainerEditor.layer.pipe(
    Layer.provide(Layer.mergeAll(layerEditorMeshPort, layerEditorSshPort, layerEditorThreadPort)),
    Layer.provideMerge(stage5),
  );
  const stage6 = Layer.mergeAll(ContainerFiles.layer, layerEditorLifecycle).pipe(
    Layer.provideMerge(stage5b),
  );
  return Layer.mergeAll(ContainerTranscripts.layer, ContainerAntigravityLaunch.layer).pipe(
    Layer.provideMerge(stage6),
  );
})();

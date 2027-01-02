import { failure as friendsFailure } from "./friends/FriendStore.ts";
import * as Friends from "./friends/Friends.ts";
import { AccountsRpcError } from "@noli/contracts/accounts";
import { ContainerOperationError } from "@noli/contracts/containers";
import { FleetRpcError } from "@noli/contracts/fleet";
import {
  isOnDemandTool,
  isProfileCliTool,
  type ManagedToolsState,
} from "@noli/contracts/managedTools";
import { MeshError } from "@noli/contracts/mesh";
import { WS_METHODS, type WsRpcGroup } from "@noli/contracts/rpc";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import type * as RpcGroup from "effect/rpc/RpcGroup";

import * as AccountStore from "./accounts/AccountStore.ts";
import { accountsViewChanges } from "./accounts/accountsView.ts";
import type * as EnvironmentAuth from "./auth/EnvironmentAuth.ts";
import * as ContainerConnections from "./containers/ContainerConnections.ts";
import * as ContainerEditor from "./containers/ContainerEditor.ts";
import * as ContainerReconciler from "./containers/ContainerReconciler.ts";
import * as DockerService from "./docker/DockerService.ts";
import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import * as FleetJournal from "./fleet/FleetJournal.ts";
import * as FleetPolicy from "./fleet/FleetPolicy.ts";
import { FleetSecretSync } from "./fleet/FleetSecretSync.ts";
import * as FleetSync from "./fleet/FleetSync.ts";
import * as ForgeAccounts from "./forge/ForgeAccounts.ts";
import * as ManagedTools from "./managedTools/ManagedTools.ts";
import * as Mesh from "./mesh/Mesh.ts";
import * as MeshPresence from "./mesh/MeshPresence.ts";
import * as ThreadReferences from "./references/ThreadReferences.ts";
import * as ServerSettings from "./serverSettings.ts";
import * as Skills from "./skills/Skills.ts";
import * as ThreadStats from "./threadStats/ThreadStats.ts";
import * as HostMetrics from "./resourceTelemetry/HostMetrics.ts";
import * as HeadlessUpdate from "./update/HeadlessUpdate.ts";
import * as LedgerUsage from "./usageLedger/LedgerUsage.ts";

const filterManagedTools = (
  state: ManagedToolsState,
  options: { readonly includeSourceControl: boolean; readonly includePublicIngress: boolean },
): ManagedToolsState => ({
  ...state,
  tools: state.tools.filter(
    ({ tool }) =>
      (options.includeSourceControl || !isProfileCliTool(tool)) &&
      (options.includePublicIngress || !isOnDemandTool(tool)),
  ),
});

// Noli's Mesh, Fleet, Accounts, ManagedTools, Skills, usage ledger, thread statistics, host metrics,
// Docker and thread reference RPC handlers, which ws.ts spreads into its handler object.
export const makeNoliWsHandlers = Effect.fn("makeNoliWsHandlers")(function* (
  session: EnvironmentAuth.AuthenticatedSession,
) {
  const friends = yield* Friends.Friends;
  const mesh = yield* Mesh.Mesh;
  const headlessUpdate = yield* HeadlessUpdate.HeadlessUpdate;
  const meshPresence = yield* MeshPresence.MeshPresence;
  const fleetSync = yield* FleetSync.FleetSync;
  const fleetPolicy = yield* FleetPolicy.FleetPolicy;
  const fleetJournal = yield* FleetJournal.FleetJournal;
  const accountStore = yield* AccountStore.AccountStore;
  const fleetSecretSync = yield* FleetSecretSync;
  const forgeAccounts = yield* ForgeAccounts.ForgeAccounts;
  const managedTools = yield* ManagedTools.ManagedTools;
  const skills = yield* Skills.Skills;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const threadReferences = yield* ThreadReferences.ThreadReferences;
  const ledgerUsage = yield* LedgerUsage.LedgerUsage;
  const threadStats = yield* ThreadStats.ThreadStats;
  const hostMetrics = yield* HostMetrics.HostMetrics;
  const docker = yield* DockerService.DockerService;
  const containers = yield* ContainerReconciler.ContainerReconciler;
  const containerConnections = yield* Effect.serviceOption(
    ContainerConnections.ContainerConnections,
  );
  const containerEditor = yield* Effect.serviceOption(ContainerEditor.ContainerEditor);
  const requireContainerConnections = Effect.fnUntraced(function* (operation: string) {
    const svc = Option.getOrUndefined(containerConnections);
    if (svc === undefined) {
      return yield* new ContainerOperationError({
        operation,
        detail: "ContainerConnections service is unavailable.",
      });
    }
    return svc;
  });
  const requireContainerEditor = Effect.fnUntraced(function* (operation: string) {
    const svc = Option.getOrUndefined(containerEditor);
    if (svc === undefined) {
      return yield* new ContainerOperationError({
        operation,
        detail: "ContainerEditor service is unavailable.",
      });
    }
    return svc;
  });
  const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
  const machineLabel = serverEnvironment.getDescriptor.pipe(
    Effect.map((descriptor) => descriptor.label),
    Effect.orElseSucceed(() => "this machine"),
  );
  // A grant names the controller that asked for it, so re-pairing that controller revokes it.
  const controllerId = ThreadReferences.controllerIdOfSubject(session.subject);
  return {
    [WS_METHODS.friendsWatch]: (input) => friends.watch(session, input.mesh, input.publicIngress),
    [WS_METHODS.friendsAction]: (input) => friends.action(session, input),
    [WS_METHODS.friendsAsset]: (input) =>
      friends.mayRead(session) ? friends.relay.asset(input) : Stream.fail(friendsFailure("denied")),
    [WS_METHODS.friendsThread]: (input) =>
      friends.mayRead(session)
        ? friends.relay.entries(input)
        : Stream.fail(friendsFailure("denied")),
    [WS_METHODS.friendsOutput]: (input) =>
      friends.mayRead(session)
        ? friends.relay.output(input)
        : Stream.fail(friendsFailure("denied")),
    [WS_METHODS.friendsHistory]: (input) =>
      friends.mayRead(session)
        ? friends.relay.history(input)
        : Effect.fail(friendsFailure("denied")),
    [WS_METHODS.friendsItem]: (input) =>
      friends.mayRead(session) ? friends.relay.item(input) : Effect.fail(friendsFailure("denied")),
    [WS_METHODS.meshUpdateStatus]: ({ instanceId, check }) =>
      instanceId !== undefined
        ? mesh.updateStatus(instanceId, check)
        : check === true
          ? headlessUpdate.meshCheck
          : headlessUpdate.meshStatus,
    [WS_METHODS.meshRequestUpdate]: ({ instanceId, release }) =>
      instanceId === undefined
        ? headlessUpdate
            .startDetached(release)
            .pipe(
              Effect.mapError(
                (error) => new MeshError({ reason: "protocol", detail: error.message }),
              ),
            )
        : mesh.requestUpdate(instanceId, release),
    [WS_METHODS.threadReferencesPrepare]: (input) => threadReferences.prepare(input),
    [WS_METHODS.threadReferencesDelegate]: (input) =>
      threadReferences.delegate(input, controllerId),
    [WS_METHODS.threadReferencesActivate]: (input) => threadReferences.activate(input),
    [WS_METHODS.threadReferencesRevoke]: (input) => threadReferences.revoke(input),
    [WS_METHODS.threadReferencesStatus]: (input) => threadReferences.status(input),
    [WS_METHODS.fleetSetGrant]: (input) => fleetSync.setGrant(input),
    [WS_METHODS.fleetResolveConflict]: (input) => fleetSync.resolveConflict(input),
    [WS_METHODS.fleetApproveKey]: ({ transport, pendingAuthor }) =>
      fleetSync.approveKey(transport, pendingAuthor),
    [WS_METHODS.fleetSetScope]: (input) =>
      serverSettings.getSettings.pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("Could not read settings for a fleet scope change", { cause }),
        ),
        Effect.mapError(() => new FleetRpcError({ reason: "storage" })),
        Effect.flatMap((shown) => fleetSync.setScope(input, shown)),
      ),
    [WS_METHODS.fleetSetTargets]: (input) => fleetPolicy.setTargets(input),
    [WS_METHODS.fleetSetClientSettings]: ({ edits }) => fleetPolicy.setClientSettings(edits),
    [WS_METHODS.accountsAdd]: (input) =>
      accountStore.add(input).pipe(
        Effect.catchTags({
          AccountStorePersistError: () => Effect.fail(new AccountsRpcError({ reason: "storage" })),
          AccountEndpointError: ({ detail }) =>
            Effect.fail(new AccountsRpcError({ reason: "endpoint", detail })),
        }),
      ),
    [WS_METHODS.accountsUpdate]: (input) =>
      accountStore.update(input).pipe(
        Effect.catchTags({
          AccountNotFoundError: () => Effect.fail(new AccountsRpcError({ reason: "not_found" })),
          AccountStorePersistError: () => Effect.fail(new AccountsRpcError({ reason: "storage" })),
          AccountEndpointError: ({ detail }) =>
            Effect.fail(new AccountsRpcError({ reason: "endpoint", detail })),
          AccountScopeRefusedError: ({ reason }) => Effect.fail(new AccountsRpcError({ reason })),
        }),
      ),
    [WS_METHODS.accountsRemove]: ({ id }) =>
      forgeAccounts.cancelSignIn(id).pipe(
        Effect.andThen(accountStore.remove(id)),
        Effect.catchTags({
          AccountNotFoundError: () => Effect.fail(new AccountsRpcError({ reason: "not_found" })),
          AccountStorePersistError: () => Effect.fail(new AccountsRpcError({ reason: "storage" })),
        }),
      ),
    [WS_METHODS.accountsSignInStart]: ({ id }) => forgeAccounts.startSignIn(id),
    [WS_METHODS.accountsSignInWait]: ({ id }) => forgeAccounts.waitForSignIn(id),
    [WS_METHODS.accountsSignInCancel]: ({ id }) => forgeAccounts.cancelSignIn(id),
    [WS_METHODS.accountsSignInWithToken]: ({ id, token }) =>
      forgeAccounts.signInWithToken(id, token),
    [WS_METHODS.accountsForgeActing]: (input) => forgeAccounts.acting(input),
    [WS_METHODS.managedToolsState]: ({ includeSourceControl, includePublicIngress }) => {
      const options = {
        includeSourceControl: includeSourceControl === true,
        includePublicIngress: includePublicIngress === true,
      };
      return options.includeSourceControl && options.includePublicIngress
        ? managedTools.state
        : managedTools.state.pipe(Stream.map((state) => filterManagedTools(state, options)));
    },
    [WS_METHODS.managedToolsCheck]: ({ tool, includeSourceControl, includePublicIngress }) =>
      managedTools.check(tool).pipe(
        Effect.map((state) =>
          filterManagedTools(state, {
            includeSourceControl:
              includeSourceControl === true || (tool !== undefined && isProfileCliTool(tool)),
            includePublicIngress:
              includePublicIngress === true || (tool !== undefined && isOnDemandTool(tool)),
          }),
        ),
      ),
    [WS_METHODS.managedToolsInstall]: (input) => managedTools.install(input),
    [WS_METHODS.managedToolsRollback]: ({ tool }) => managedTools.rollback(tool),
    [WS_METHODS.managedToolsCancel]: ({ tool }) => managedTools.cancel(tool).pipe(Effect.as({})),
    [WS_METHODS.skillsState]: () => skills.state,
    [WS_METHODS.skillsDetail]: (input) => skills.detail(input),
    [WS_METHODS.skillsFile]: (input) => skills.file(input),
    [WS_METHODS.skillsInstall]: (input) => skills.install(input),
    [WS_METHODS.skillsRemove]: (input) => skills.remove(input),
    [WS_METHODS.usageLedgerOverview]: (input) => ledgerUsage.overview(input),
    [WS_METHODS.threadStatsSubscribe]: ({ threadId }) => threadStats.subscribe(threadId),
    [WS_METHODS.hostMetricsSubscribe]: (_input) => hostMetrics.samples,
    [WS_METHODS.dockerSummary]: (_input) => docker.summary,
    [WS_METHODS.dockerList]: (input) => docker.list(input),
    [WS_METHODS.dockerRefreshDiskUse]: (_input) => docker.refreshDiskUse,
    [WS_METHODS.dockerAnswerApproval]: (input) => docker.answerApproval(input),
    [WS_METHODS.dockerPreviewAdopt]: (input) => docker.previewAdopt(input),
    [WS_METHODS.dockerAdopt]: (input) => docker.adopt(input),
    [WS_METHODS.dockerRelease]: (input) => docker.release(input),
    [WS_METHODS.dockerSetKeep]: (input) => docker.setKeep(input),
    [WS_METHODS.dockerListAccess]: (input) => docker.listAccess(input),
    [WS_METHODS.dockerPreviewRevoke]: (input) => docker.previewRevoke(input),
    [WS_METHODS.dockerRevokeAccess]: (input) => docker.revokeAccess(input),
    [WS_METHODS.dockerStop]: ({ container }) =>
      docker.stop(container).pipe(Effect.map((result) => ({ result }))),
    [WS_METHODS.dockerStart]: ({ container }) =>
      docker.start(container).pipe(Effect.map((result) => ({ result }))),
    [WS_METHODS.dockerRestart]: ({ container }) =>
      docker.restart(container).pipe(Effect.map((result) => ({ result }))),
    [WS_METHODS.dockerStopLane]: ({ owner }) => docker.laneAction("stop", owner),
    [WS_METHODS.dockerStartLane]: ({ owner }) => docker.laneAction("start", owner),
    [WS_METHODS.dockerRemove]: (input) =>
      docker.remove(input).pipe(Effect.map((result) => ({ result }))),
    [WS_METHODS.dockerScheduleRemoval]: (input) => docker.scheduleRemoval(input),
    [WS_METHODS.dockerPreviewThreadDeletion]: ({ threadId }) =>
      docker.previewThreadDeletion(threadId),
    [WS_METHODS.dockerPreviewProjectRemoval]: ({ projectId }) =>
      docker.previewProjectRemoval(projectId),
    [WS_METHODS.dockerPreviewCleanup]: (input) => docker.previewCleanup(input),
    [WS_METHODS.dockerApplyCleanup]: ({ planToken }) => docker.applyCleanup(planToken),
    [WS_METHODS.dockerListVolumeFiles]: (input) => docker.listVolumeFiles(input),
    [WS_METHODS.dockerReadVolumeFile]: (input) => docker.readVolumeFile(input),
    [WS_METHODS.dockerCloseVolumeFiles]: ({ volume }) => docker.closeVolumeFiles(volume),
    [WS_METHODS.subscribeDockerResources]: (input) => docker.subscribeResources(input),
    [WS_METHODS.subscribeDockerLogs]: (input) => docker.subscribeLogs(input),
    [WS_METHODS.subscribeDockerStats]: (input) => docker.subscribeStats(input),
    [WS_METHODS.containerGetEngineStatus]: (_input) => containers.getEngineStatus(),
    [WS_METHODS.containerRetryEngine]: (_input) => containers.retryEngine(),
    [WS_METHODS.subscribeContainerEngineStatus]: (_input) => containers.subscribeEngineStatus(),
    [WS_METHODS.subscribeContainerState]: ({ threadId }) => containers.subscribeState(threadId),
    [WS_METHODS.subscribeContainerStats]: ({ threadId }) => containers.subscribeStats(threadId),
    [WS_METHODS.subscribeContainerLogs]: (input) => containers.subscribeLogs(input),
    [WS_METHODS.containerListBlocked]: (input) => containers.listBlocked(input),
    [WS_METHODS.containerRestart]: (input) => containers.requestRestart(input),
    [WS_METHODS.containerRebuild]: (input) => containers.requestRebuild(input),
    [WS_METHODS.containerImportCommits]: (input) => containers.requestImportCommits(input),
    [WS_METHODS.containerGrantSite]: (input) => containers.requestGrantSite(input),
    [WS_METHODS.containerRevokeGrant]: (input) => containers.requestRevokeGrant(input),
    [WS_METHODS.containerAnswerApproval]: (input) => containers.answerApproval(input),
    [WS_METHODS.containerPreviewThreadDeletion]: ({ threadId }) =>
      machineLabel.pipe(
        Effect.flatMap((label) =>
          containers.previewThreadDeletion({ threadId, machineLabel: label }),
        ),
      ),
    [WS_METHODS.containerPreviewProjectDeletion]: ({ projectId }) =>
      machineLabel.pipe(
        Effect.flatMap((label) =>
          containers.previewProjectDeletion({ projectId, machineLabel: label }),
        ),
      ),
    [WS_METHODS.containerListPendingCleanups]: (_input) => containers.listPendingCleanups(),
    [WS_METHODS.containerImportAndPurgeDeleted]: (input) => containers.importAndPurgeDeleted(input),
    [WS_METHODS.containerForkToContainer]: (input) => containers.forkToContainer(input),
    [WS_METHODS.containerPrepareHostFork]: (input) => containers.prepareHostFork(input),
    [WS_METHODS.containerForkToHost]: (input) => containers.forkToHost(input),
    [WS_METHODS.containerReleaseHeldFiles]: (input) => containers.releaseHeldFiles(input),
    [WS_METHODS.containerRequestConnection]: (input) =>
      requireContainerConnections("requestConnection").pipe(
        Effect.flatMap((svc) => svc.requestConnection(input)),
      ),
    [WS_METHODS.containerRenewConnection]: (input) =>
      requireContainerConnections("renewConnection").pipe(
        Effect.flatMap((svc) => svc.renewConnection(input)),
      ),
    [WS_METHODS.containerRevokeConnection]: (input) =>
      requireContainerConnections("revokeConnection").pipe(
        Effect.flatMap((svc) => svc.revokeConnection(input)),
      ),
    [WS_METHODS.containerListConnections]: (input) =>
      Option.isSome(containerConnections)
        ? containerConnections.value.listConnections(input)
        : Effect.succeed({ connections: [] }),
    [WS_METHODS.containerGrantEditor]: (input) =>
      requireContainerEditor("grantEditor").pipe(
        Effect.flatMap((svc) => svc.grantEditor(input, { meshController: session.meshController })),
      ),
    [WS_METHODS.containerRenewEditor]: (input) =>
      requireContainerEditor("renewEditor").pipe(Effect.flatMap((svc) => svc.renewEditor(input))),
    [WS_METHODS.containerRevokeEditor]: (input) =>
      requireContainerEditor("revokeEditor").pipe(Effect.flatMap((svc) => svc.revokeEditor(input))),
    [WS_METHODS.containerEditorStatus]: ({ threadId }) =>
      Option.isSome(containerEditor)
        ? containerEditor.value.editorStatus(threadId)
        : Effect.succeed({
            attachments: [],
            editorSshAvailable: false,
            unavailableReason: "Container editor service is unavailable.",
            managedPolicyAllowsEditors: true,
          }),
    [WS_METHODS.subscribeContainerEditor]: ({ threadId }) =>
      Option.isSome(containerEditor)
        ? containerEditor.value.subscribeEditor(threadId)
        : Stream.make({
            attachments: [],
            editorSshAvailable: false,
            unavailableReason: "Container editor service is unavailable.",
            managedPolicyAllowsEditors: true,
          }),
    [WS_METHODS.subscribeMeshStatus]: (_input) => mesh.statusChanges,
    [WS_METHODS.subscribeMeshPresence]: (_input) =>
      MeshPresence.snapshots(meshPresence, mesh.statusChanges),
    [WS_METHODS.subscribeFleet]: (_input) => fleetSync.view,
    [WS_METHODS.accountsList]: (_input) =>
      accountsViewChanges({
        accounts: accountStore.changes,
        // Each status with this machine's grants: one small read, not the whole fleet view.
        fleet: fleetSync.statusChanges.pipe(
          Stream.mapEffect((status) =>
            fleetJournal.grants.pipe(
              Effect.map((grants) => ({
                status,
                grants: grants.map((grant) => ({
                  transport: grant.peer,
                  domain: grant.domain,
                  granted: grant.granted,
                })),
              })),
              // An unreadable read leaves the switches unknown rather than holding the list back.
              Effect.tapCause((cause) =>
                Effect.logWarning("accounts-view.grants-read-failed", { cause }),
              ),
              Effect.orElseSucceed(() => ({ status, grants: undefined })),
            ),
          ),
        ),
        secretChanges: fleetSecretSync.changes,
        refreshRight: fleetSecretSync.refreshRight,
      }),
  } satisfies Partial<RpcGroup.HandlersFrom<RpcGroup.Rpcs<typeof WsRpcGroup>>>;
});

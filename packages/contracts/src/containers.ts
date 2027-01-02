import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  CommandId,
  EnvironmentId,
  IsoDateTime,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  RuntimeRequestId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { DockerEngineId, DockerEngineProduct } from "./docker.ts";

export const ContainerEngineFamily = Schema.Literals(["docker", "podman"]);
export type ContainerEngineFamily = typeof ContainerEngineFamily.Type;

export const ContainerEngineIdentity = Schema.Struct({
  family: ContainerEngineFamily,
  engineId: DockerEngineId,
});
export type ContainerEngineIdentity = typeof ContainerEngineIdentity.Type;

/** Where a thread executes. Fixed at thread creation; never silently downgraded to `host`. */
export const ExecutionTarget = Schema.Literals(["host", "container"]);
export type ExecutionTarget = typeof ExecutionTarget.Type;

/** Monotonic confinement marker stamped by ContainerIngress or propagated across Mesh. */
export const ContainerConfinement = Schema.Literals(["container"]);
export type ContainerConfinement = typeof ContainerConfinement.Type;

export const ContainerWorkspaceMode = Schema.Literals(["bind_worktree", "volume"]);
export type ContainerWorkspaceMode = typeof ContainerWorkspaceMode.Type;

export const ContainerDesiredState = Schema.Literals(["running", "stopped", "absent", "deleted"]);
export type ContainerDesiredState = typeof ContainerDesiredState.Type;

export const ContainerActualState = Schema.Literals([
  "creating",
  "running",
  "stopping",
  "stopped",
  "absent",
  "failed",
  "needs_rebuild",
  "delete_pending_import",
  "deleted",
]);
export type ContainerActualState = typeof ContainerActualState.Type;

export const ContainerTaintReason = Schema.Literals([
  "port_squat",
  "version_mismatch",
  "bridge_error",
]);
export type ContainerTaintReason = typeof ContainerTaintReason.Type;

export const ContainerGrantKind = Schema.Literals(["site", "folder", "local_port"]);
export type ContainerGrantKind = typeof ContainerGrantKind.Type;

export const ContainerGrantScope = Schema.Literals(["thread", "project"]);
export type ContainerGrantScope = typeof ContainerGrantScope.Type;

export const ContainerGrantMode = Schema.Literals(["ro", "rw"]);
export type ContainerGrantMode = typeof ContainerGrantMode.Type;

export const ContainerEngineIssueKind = Schema.Literals([
  "docker_stopped",
  "rootless_docker",
  "windows_containers",
  "docker_missing",
  "broker_error",
]);
export type ContainerEngineIssueKind = typeof ContainerEngineIssueKind.Type;

export const ContainerEngineStatus = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("ready"),
    product: DockerEngineProduct,
    endpoint: Schema.String,
    engineFamily: Schema.optionalKey(ContainerEngineFamily),
    rootless: Schema.optionalKey(Schema.Boolean),
    selinuxEnforcing: Schema.optionalKey(Schema.Boolean),
    supportedWorkspaceModes: Schema.optionalKey(Schema.Array(ContainerWorkspaceMode)),
    retainedDeletes: NonNegativeInt.pipe(Schema.withDecodingDefault(Effect.succeed(0))),
    checkedAt: IsoDateTime,
  }),
  Schema.Struct({
    status: ContainerEngineIssueKind,
    product: Schema.NullOr(DockerEngineProduct),
    endpoint: Schema.NullOr(Schema.String),
    canLaunchEngine: Schema.Boolean,
    detail: Schema.NullOr(Schema.String),
    retainedDeletes: NonNegativeInt.pipe(Schema.withDecodingDefault(Effect.succeed(0))),
    checkedAt: IsoDateTime,
  }),
]);
export type ContainerEngineStatus = typeof ContainerEngineStatus.Type;

export const ContainerShellStatus = Schema.Struct({
  actualState: ContainerActualState,
  engineIssue: Schema.NullOr(ContainerEngineIssueKind),
  taintReason: Schema.NullOr(ContainerTaintReason),
});
export type ContainerShellStatus = typeof ContainerShellStatus.Type;

export const ContainerSitesPreset = Schema.Literals(["provider_and_git", "package_registries"]);
export type ContainerSitesPreset = typeof ContainerSitesPreset.Type;

export const ContainerSharedFolderRule = Schema.Struct({
  path: TrimmedNonEmptyString,
  mode: ContainerGrantMode,
});
export type ContainerSharedFolderRule = typeof ContainerSharedFolderRule.Type;

export const ContainerProjectModelAccountApproval = Schema.Struct({
  accountId: TrimmedNonEmptyString,
  endpointFingerprint: TrimmedNonEmptyString,
  approvedAt: IsoDateTime,
});
export type ContainerProjectModelAccountApproval = typeof ContainerProjectModelAccountApproval.Type;

export const ContainerProjectPolicy = Schema.Struct({
  defaultExecutionTarget: Schema.optionalKey(ExecutionTarget),
  workspaceMode: Schema.optionalKey(ContainerWorkspaceMode),
  sitesPreset: Schema.optionalKey(ContainerSitesPreset),
  allowedSites: Schema.Array(TrimmedNonEmptyString).pipe(
    Schema.withDecodingDefault(Effect.succeed([])),
  ),
  sharedFolders: Schema.Array(ContainerSharedFolderRule).pipe(
    Schema.withDecodingDefault(Effect.succeed([])),
  ),
  modelAccounts: Schema.optionalKey(Schema.Array(ContainerProjectModelAccountApproval)),
  image: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString)),
});
export type ContainerProjectPolicy = typeof ContainerProjectPolicy.Type;

/**
 * Security-boundary container policy (`ServerSettings.containerPolicy`, mirrors `dockerPolicy`).
 * Writing it requires `AuthAccessWriteScope`, which Mesh controllers never hold.
 */
export const ContainerPolicy = Schema.Struct({
  defaultExecutionTarget: ExecutionTarget.pipe(
    Schema.withDecodingDefault(Effect.succeed("host" as const)),
  ),
  isolateProviderAuth: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
  defaultWorkspaceMode: ContainerWorkspaceMode.pipe(
    Schema.withDecodingDefault(Effect.succeed("bind_worktree" as const)),
  ),
  sitesPreset: ContainerSitesPreset.pipe(
    Schema.withDecodingDefault(Effect.succeed("provider_and_git" as const)),
  ),
  allowedSites: Schema.Array(TrimmedNonEmptyString).pipe(
    Schema.withDecodingDefault(Effect.succeed([])),
  ),
  sharedFolders: Schema.Array(ContainerSharedFolderRule).pipe(
    Schema.withDecodingDefault(Effect.succeed([])),
  ),
  image: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString)),
  projects: Schema.Record(ProjectId, ContainerProjectPolicy).pipe(
    Schema.withDecodingDefault(Effect.succeed({})),
  ),
  revision: NonNegativeInt.pipe(Schema.withDecodingDefault(Effect.succeed(0))),
});
export type ContainerPolicy = typeof ContainerPolicy.Type;

export const DEFAULT_CONTAINER_POLICY: ContainerPolicy = Schema.decodeSync(ContainerPolicy)({});

export const ContainerArchivedRetention = Schema.Literals(["keep", "30d", "90d"]);
export type ContainerArchivedRetention = typeof ContainerArchivedRetention.Type;

export const ContainerLimits = Schema.Struct({
  cpuCores: PositiveInt,
  memoryGb: PositiveInt,
  pidsLimit: PositiveInt,
});
export type ContainerLimits = typeof ContainerLimits.Type;

export const DEFAULT_CONTAINER_LIMITS: ContainerLimits = {
  cpuCores: 4,
  memoryGb: 4,
  pidsLimit: 512,
};

export const ContainerLimitsPatch = Schema.Struct({
  cpuCores: Schema.optionalKey(PositiveInt),
  memoryGb: Schema.optionalKey(PositiveInt),
  pidsLimit: Schema.optionalKey(PositiveInt),
});
export type ContainerLimitsPatch = typeof ContainerLimitsPatch.Type;

/** Non-boundary resource and storage preferences (project-overridable under `AuthSettingsWriteScope`). */
export const ContainerPreferences = Schema.Struct({
  limits: ContainerLimits.pipe(
    Schema.withDecodingDefault(Effect.succeed(DEFAULT_CONTAINER_LIMITS)),
  ),
  archivedRetention: ContainerArchivedRetention.pipe(
    Schema.withDecodingDefault(Effect.succeed("keep" as const)),
  ),
});
export type ContainerPreferences = typeof ContainerPreferences.Type;

export const DEFAULT_CONTAINER_PREFERENCES: ContainerPreferences = Schema.decodeSync(
  ContainerPreferences,
)({});

export const ContainerPreferencesPatch = Schema.Struct({
  limits: Schema.optionalKey(ContainerLimitsPatch),
  archivedRetention: Schema.optionalKey(ContainerArchivedRetention),
});
export type ContainerPreferencesPatch = typeof ContainerPreferencesPatch.Type;

export const ContainerRecord = Schema.Struct({
  threadId: ThreadId,
  projectId: ProjectId,
  executionTarget: ExecutionTarget,
  workspaceMode: ContainerWorkspaceMode,
  worktreePath: Schema.NullOr(Schema.String),
  projectRootPath: Schema.NullOr(Schema.String),
  containerId: Schema.NullOr(Schema.String),
  engineId: Schema.NullOr(Schema.String),
  image: Schema.String,
  toolsVolume: Schema.NullOr(Schema.String),
  gitdirVolume: Schema.NullOr(Schema.String),
  homeVolume: Schema.NullOr(Schema.String),
  baseRef: Schema.NullOr(Schema.String),
  baseCommit: Schema.NullOr(Schema.String),
  generation: NonNegativeInt,
  revision: NonNegativeInt.pipe(Schema.withDecodingDefault(Effect.succeed(1))),
  desiredRevision: NonNegativeInt.pipe(Schema.withDecodingDefault(Effect.succeed(1))),
  configDigest: Schema.NullOr(Schema.String).pipe(Schema.withDecodingDefault(Effect.succeed(null))),
  forceDelete: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
  deleteBlockedReason: Schema.NullOr(Schema.String).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  worktreeRemovedAt: Schema.NullOr(IsoDateTime).pipe(
    Schema.withDecodingDefault(Effect.succeed(null)),
  ),
  desiredState: ContainerDesiredState,
  actualState: ContainerActualState,
  taintReason: Schema.NullOr(ContainerTaintReason),
  lastError: Schema.NullOr(Schema.String),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
});
export type ContainerRecord = typeof ContainerRecord.Type;

export const ContainerGrant = Schema.Struct({
  id: TrimmedNonEmptyString,
  scope: ContainerGrantScope,
  threadId: Schema.NullOr(ThreadId),
  projectId: ProjectId,
  kind: ContainerGrantKind,
  target: TrimmedNonEmptyString,
  mode: Schema.NullOr(ContainerGrantMode),
  createdAt: IsoDateTime,
  revokedAt: Schema.NullOr(IsoDateTime),
});
export type ContainerGrant = typeof ContainerGrant.Type;

export const ContainerGrantOrigin = Schema.Literals(["preset", "project", "thread"]);
export type ContainerGrantOrigin = typeof ContainerGrantOrigin.Type;

export const ContainerEffectiveGrant = Schema.Struct({
  id: TrimmedNonEmptyString,
  origin: ContainerGrantOrigin,
  grantId: Schema.NullOr(TrimmedNonEmptyString),
  kind: ContainerGrantKind,
  target: TrimmedNonEmptyString,
  mode: Schema.NullOr(ContainerGrantMode),
  createdAt: Schema.NullOr(IsoDateTime),
});
export type ContainerEffectiveGrant = typeof ContainerEffectiveGrant.Type;

export const ContainerAccountBinding = Schema.Struct({
  kind: Schema.Literals(["provider", "git"]),
  label: TrimmedNonEmptyString,
  providerName: Schema.NullOr(TrimmedNonEmptyString),
  authTier: Schema.Literal("host_gateway"),
});
export type ContainerAccountBinding = typeof ContainerAccountBinding.Type;

export const ContainerExposedPort = Schema.Struct({
  port: PositiveInt,
  previewUrl: TrimmedNonEmptyString,
});
export type ContainerExposedPort = typeof ContainerExposedPort.Type;

export const ContainerBlockedEntry = Schema.Struct({
  id: TrimmedNonEmptyString,
  hostPort: TrimmedNonEmptyString,
  count: PositiveInt,
  lastSeenAt: IsoDateTime,
  allowable: Schema.Boolean,
  denyReason: Schema.NullOr(Schema.Literals(["gateway_only", "policy_private_ip"])),
});
export type ContainerBlockedEntry = typeof ContainerBlockedEntry.Type;

export const ContainerBlockedHit = ContainerBlockedEntry;
export type ContainerBlockedHit = ContainerBlockedEntry;

export const ContainerOperationKind = Schema.Literals([
  "restart",
  "rebuild",
  "import_commits",
  "retry_retention",
  "discard_volumes",
  "grant_site",
  "revoke_grant",
  "fork_to_host",
  "fork_to_container",
  "release_held_files",
]);
export type ContainerOperationKind = typeof ContainerOperationKind.Type;

export const ContainerOperationStatus = Schema.Literals(["pending", "succeeded", "failed"]);
export type ContainerOperationStatus = typeof ContainerOperationStatus.Type;

export const ContainerOperationRecord = Schema.Struct({
  commandId: CommandId,
  kind: ContainerOperationKind,
  status: ContainerOperationStatus,
  updatedAt: IsoDateTime,
  error: Schema.optionalKey(Schema.String),
  grantId: Schema.optionalKey(TrimmedNonEmptyString),
});
export type ContainerOperationRecord = typeof ContainerOperationRecord.Type;

export const ContainerOmittedItem = Schema.Struct({
  kind: Schema.Literals(["mcp_server", "setting", "skill", "plugin"]),
  name: TrimmedNonEmptyString,
  reason: TrimmedNonEmptyString,
});
export type ContainerOmittedItem = typeof ContainerOmittedItem.Type;

export const ContainerApprovalAnswer = Schema.Literals([
  "decline",
  "allowThread",
  "allowProject",
  "allowRo",
  "allowRw",
]);
export type ContainerApprovalAnswer = typeof ContainerApprovalAnswer.Type;

export const ContainerApprovalDetail = Schema.Union([
  Schema.TaggedStruct("site", {
    host: TrimmedNonEmptyString,
    port: PositiveInt,
    answers: Schema.Array(ContainerApprovalAnswer),
  }),
  Schema.TaggedStruct("folder", {
    path: TrimmedNonEmptyString,
    resolvedPath: Schema.optionalKey(TrimmedNonEmptyString),
    requestedMode: ContainerGrantMode,
    answers: Schema.Array(ContainerApprovalAnswer),
  }),
  Schema.TaggedStruct("connection", {
    direction: Schema.Literals(["local", "outbound"]),
    targetEnvironmentId: EnvironmentId,
    targetEnvironmentLabel: Schema.optionalKey(TrimmedNonEmptyString),
    targetThreadId: ThreadId,
    targetThreadTitle: Schema.optionalKey(Schema.String),
    targetPort: PositiveInt,
    ttlMs: PositiveInt,
    expiresAt: IsoDateTime,
    answers: Schema.Array(ContainerApprovalAnswer),
  }),
]);
export type ContainerApprovalDetail = typeof ContainerApprovalDetail.Type;

export const CONTAINER_C2C_DEFAULT_TTL_MS = 60 * 60 * 1000;
export const CONTAINER_C2C_MAX_TTL_MS = 24 * 60 * 60 * 1000;
export const CONTAINER_RESERVED_PORTS: ReadonlySet<number> = new Set([4096, 18080, 18081, 18082]);

export const ContainerC2CDirection = Schema.Literals(["local", "outbound", "inbound"]);
export type ContainerC2CDirection = typeof ContainerC2CDirection.Type;

export const ContainerC2CDesiredState = Schema.Literals([
  "pending",
  "active",
  "revoked",
  "expired",
]);
export type ContainerC2CDesiredState = typeof ContainerC2CDesiredState.Type;

export const ContainerC2CInstalledState = Schema.Literals([
  "absent",
  "installing",
  "installed",
  "failed",
]);
export type ContainerC2CInstalledState = typeof ContainerC2CInstalledState.Type;

export const ContainerC2CConnection = Schema.Struct({
  id: TrimmedNonEmptyString,
  direction: ContainerC2CDirection,
  sourceEnvironmentId: EnvironmentId,
  sourceInstanceId: TrimmedNonEmptyString,
  sourceThreadId: ThreadId,
  sourceGeneration: NonNegativeInt,
  targetEnvironmentId: EnvironmentId,
  targetInstanceId: TrimmedNonEmptyString,
  targetThreadId: ThreadId,
  targetGeneration: NonNegativeInt,
  targetPort: PositiveInt,
  localPort: Schema.NullOr(PositiveInt),
  desiredState: ContainerC2CDesiredState,
  installedState: ContainerC2CInstalledState,
  revision: PositiveInt,
  approvedAt: IsoDateTime,
  expiresAt: IsoDateTime,
  approvedTtlMs: PositiveInt,
  peerAckRevision: Schema.NullOr(PositiveInt),
  peerNotificationPending: Schema.Boolean,
  revokedAt: Schema.NullOr(IsoDateTime),
  revocationReason: Schema.NullOr(Schema.String),
  installError: Schema.NullOr(Schema.String),
  updatedAt: IsoDateTime,
});
export type ContainerC2CConnection = typeof ContainerC2CConnection.Type;

export const ContainerPendingApproval = Schema.Struct({
  requestId: RuntimeRequestId,
  threadId: ThreadId,
  detail: ContainerApprovalDetail,
  prompt: Schema.optional(Schema.String),
  reason: Schema.optional(Schema.String),
  fullAccessOverride: Schema.optional(Schema.Literal("container_boundary")),
});
export type ContainerPendingApproval = typeof ContainerPendingApproval.Type;

export const ContainerHostForkHeldEntry = Schema.Struct({
  path: TrimmedNonEmptyString,
  change: Schema.Literals(["added", "modified", "deleted"]),
  reason: TrimmedNonEmptyString,
});
export type ContainerHostForkHeldEntry = typeof ContainerHostForkHeldEntry.Type;

export const ContainerHostForkReview = Schema.Struct({
  operationId: TrimmedNonEmptyString,
  baseCommit: TrimmedNonEmptyString,
  commitSha: TrimmedNonEmptyString,
  commits: NonNegativeInt,
  uncommittedFiles: Schema.NullOr(NonNegativeInt),
  ignoredFiles: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
  stashes: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
  privateTags: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
  held: Schema.Array(ContainerHostForkHeldEntry),
  heldMore: NonNegativeInt,
  digest: TrimmedNonEmptyString,
});
export type ContainerHostForkReview = typeof ContainerHostForkReview.Type;

export const ContainerHostForkSummary = Schema.Struct({
  operationId: TrimmedNonEmptyString,
  sourceThreadId: ThreadId,
  commitSha: TrimmedNonEmptyString,
  digest: TrimmedNonEmptyString,
  heldCount: NonNegativeInt,
  releasedAt: Schema.NullOr(IsoDateTime),
});
export type ContainerHostForkSummary = typeof ContainerHostForkSummary.Type;

export const ContainerDeleteConfirmationEntry = Schema.Struct({
  threadId: ThreadId,
  generation: NonNegativeInt,
  revision: NonNegativeInt,
  /** Canonical inspected content-state digest for volume-mode preservation verification. */
  contentDigest: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString)),
  /** Server-evaluated flag: true only when this specific thread had unsaved commits or volume changes. */
  requiresForce: Schema.optionalKey(Schema.Boolean),
});
export type ContainerDeleteConfirmationEntry = typeof ContainerDeleteConfirmationEntry.Type;

/** Opaque server-issued token bound to exact affected container threads and `(generation, revision)`. */
export const ContainerDeleteConfirmation = Schema.Struct({
  token: TrimmedNonEmptyString,
  previewedAt: IsoDateTime,
  entries: Schema.Array(ContainerDeleteConfirmationEntry),
});
export type ContainerDeleteConfirmation = typeof ContainerDeleteConfirmation.Type;

export const ContainerThreadDeletionPreviewEntry = Schema.Union([
  Schema.TaggedStruct("ready", {
    threadId: ThreadId,
    title: Schema.String,
    unimportedCommits: NonNegativeInt,
    uncommittedFilesInVolume: Schema.NullOr(NonNegativeInt),
    ignoredFilesInVolume: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    stashCount: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    tagCount: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    unresolvedRefCount: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    hasConflicts: Schema.optionalKey(Schema.Boolean),
    workspaceMode: ContainerWorkspaceMode,
    machineLabel: TrimmedNonEmptyString,
    checkedAt: IsoDateTime,
  }),
  Schema.TaggedStruct("unavailable", {
    threadId: ThreadId,
    title: Schema.String,
    reason: Schema.Literals(["docker_stopped", "inspect_failed", "tainted_unreadable"]),
    detail: Schema.String,
    machineLabel: TrimmedNonEmptyString,
  }),
]);
export type ContainerThreadDeletionPreviewEntry = typeof ContainerThreadDeletionPreviewEntry.Type;

export const ContainerThreadDeletionPreviewResult = Schema.Struct({
  affected: Schema.Array(ContainerThreadDeletionPreviewEntry),
  totalUnimportedCommits: NonNegativeInt,
  unavailableCount: NonNegativeInt,
  confirmation: Schema.NullOr(ContainerDeleteConfirmation),
});
export type ContainerThreadDeletionPreviewResult = typeof ContainerThreadDeletionPreviewResult.Type;

export const ContainerProjectDeletionPreviewResult = Schema.Struct({
  projectId: ProjectId,
  affected: Schema.Array(ContainerThreadDeletionPreviewEntry),
  totalUnimportedCommits: NonNegativeInt,
  unavailableCount: NonNegativeInt,
  confirmation: Schema.NullOr(ContainerDeleteConfirmation),
});
export type ContainerProjectDeletionPreviewResult =
  typeof ContainerProjectDeletionPreviewResult.Type;

export const ContainerPendingCleanupEntry = Schema.Struct({
  threadId: ThreadId,
  projectId: ProjectId,
  worktreePath: Schema.NullOr(Schema.String),
  baseCommit: Schema.NullOr(Schema.String),
  generation: NonNegativeInt,
  revision: NonNegativeInt,
  deleteBlockedReason: Schema.NullOr(Schema.String),
  lastError: Schema.NullOr(Schema.String),
  updatedAt: IsoDateTime,
  workspaceMode: Schema.optionalKey(ContainerWorkspaceMode),
  retentionBlockedReason: Schema.optionalKey(Schema.NullOr(Schema.String)),
  kind: Schema.optionalKey(Schema.Literals(["deleted", "retention_blocked"])),
});
export type ContainerPendingCleanupEntry = typeof ContainerPendingCleanupEntry.Type;

export const ContainerPendingCleanupsResult = Schema.Struct({
  entries: Schema.Array(ContainerPendingCleanupEntry),
});
export type ContainerPendingCleanupsResult = typeof ContainerPendingCleanupsResult.Type;

export const ContainerThreadSnapshot = Schema.Struct({
  record: ContainerRecord,
  engineStatus: ContainerEngineStatus,
  startedAt: Schema.NullOr(IsoDateTime),
  imageDigest: Schema.NullOr(Schema.String),
  grants: Schema.Array(ContainerEffectiveGrant),
  accounts: Schema.Array(ContainerAccountBinding),
  ports: Schema.Array(ContainerExposedPort),
  blocked: Schema.Array(ContainerBlockedEntry),
  blockedTotal: NonNegativeInt,
  blockedNextCursor: Schema.NullOr(TrimmedNonEmptyString),
  unimportedCommits: Schema.NullOr(NonNegativeInt),
  uncommittedFiles: Schema.NullOr(NonNegativeInt),
  recentOperations: Schema.Array(ContainerOperationRecord),
  omitted: Schema.Array(ContainerOmittedItem),
  pendingRestart: Schema.Boolean,
  hostFork: Schema.NullOr(ContainerHostForkSummary),
  workspaceVolume: Schema.optionalKey(Schema.NullOr(Schema.String)),
  workspaceSeededAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
  purgeAfter: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
  retentionBlockedReason: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type ContainerThreadSnapshot = typeof ContainerThreadSnapshot.Type;

export const ContainerStateEvent = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("snapshot"),
    snapshot: ContainerThreadSnapshot,
  }),
  Schema.Struct({
    type: Schema.Literal("update"),
    record: Schema.optionalKey(ContainerRecord),
    engineStatus: Schema.optionalKey(ContainerEngineStatus),
    startedAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
    imageDigest: Schema.optionalKey(Schema.NullOr(Schema.String)),
    grants: Schema.optionalKey(Schema.Array(ContainerEffectiveGrant)),
    accounts: Schema.optionalKey(Schema.Array(ContainerAccountBinding)),
    ports: Schema.optionalKey(Schema.Array(ContainerExposedPort)),
    blockedAddedOrUpdated: Schema.optionalKey(Schema.Array(ContainerBlockedEntry)),
    blockedTotal: Schema.optionalKey(NonNegativeInt),
    unimportedCommits: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    uncommittedFiles: Schema.optionalKey(Schema.NullOr(NonNegativeInt)),
    settledOperations: Schema.optionalKey(Schema.Array(ContainerOperationRecord)),
    omitted: Schema.optionalKey(Schema.Array(ContainerOmittedItem)),
    pendingRestart: Schema.optionalKey(Schema.Boolean),
    hostFork: Schema.optionalKey(Schema.NullOr(ContainerHostForkSummary)),
    workspaceVolume: Schema.optionalKey(Schema.NullOr(Schema.String)),
    workspaceSeededAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
    purgeAfter: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
    retentionBlockedReason: Schema.optionalKey(Schema.NullOr(Schema.String)),
    connectionsChanged: Schema.optionalKey(Schema.Boolean),
    editorChanged: Schema.optionalKey(Schema.Boolean),
  }),
]);
export type ContainerStateEvent = typeof ContainerStateEvent.Type;

export const ContainerStatsEvent = Schema.Struct({
  cpuPercent: Schema.Number,
  memoryBytes: NonNegativeInt,
  memoryLimitBytes: NonNegativeInt,
});
export type ContainerStatsEvent = typeof ContainerStatsEvent.Type;

export const ContainerLogEvent = Schema.Struct({
  text: Schema.String,
  truncated: Schema.Boolean,
});
export type ContainerLogEvent = typeof ContainerLogEvent.Type;
export const ContainerLogChunk = ContainerLogEvent;
export type ContainerLogChunk = ContainerLogEvent;

// RPC request / response schemas

export const ContainerEmptyInput = Schema.Struct({});
export type ContainerEmptyInput = typeof ContainerEmptyInput.Type;

export const ContainerThreadInput = Schema.Struct({
  threadId: ThreadId,
});
export type ContainerThreadInput = typeof ContainerThreadInput.Type;

export const ContainerSubscribeLogsInput = Schema.Struct({
  threadId: ThreadId,
  follow: Schema.optionalKey(Schema.Boolean),
  tail: Schema.optionalKey(PositiveInt),
});
export type ContainerSubscribeLogsInput = typeof ContainerSubscribeLogsInput.Type;

export const ContainerListBlockedInput = Schema.Struct({
  threadId: ThreadId,
  cursor: Schema.NullOr(TrimmedNonEmptyString),
  limit: PositiveInt,
});
export type ContainerListBlockedInput = typeof ContainerListBlockedInput.Type;

export const ContainerListBlockedResult = Schema.Struct({
  entries: Schema.Array(ContainerBlockedEntry),
  total: NonNegativeInt,
  nextCursor: Schema.NullOr(TrimmedNonEmptyString),
});
export type ContainerListBlockedResult = typeof ContainerListBlockedResult.Type;

export const ContainerOperationAccepted = Schema.Struct({
  commandId: CommandId,
});
export type ContainerOperationAccepted = typeof ContainerOperationAccepted.Type;

export const ContainerForkAccepted = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
});
export type ContainerForkAccepted = typeof ContainerForkAccepted.Type;

export const ContainerRestartInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
});
export type ContainerRestartInput = typeof ContainerRestartInput.Type;

export const ContainerRebuildInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  clearHome: Schema.Boolean,
});
export type ContainerRebuildInput = typeof ContainerRebuildInput.Type;

export const ContainerImportCommitsInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
});
export type ContainerImportCommitsInput = typeof ContainerImportCommitsInput.Type;

export const ContainerGrantSiteInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  host: TrimmedNonEmptyString,
  scope: ContainerGrantScope,
});
export type ContainerGrantSiteInput = typeof ContainerGrantSiteInput.Type;

export const ContainerRevokeGrantInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  grantId: TrimmedNonEmptyString,
});
export type ContainerRevokeGrantInput = typeof ContainerRevokeGrantInput.Type;

export const ContainerAnswerApprovalInput = Schema.Struct({
  threadId: ThreadId,
  requestId: RuntimeRequestId,
  answer: ContainerApprovalAnswer,
});
export type ContainerAnswerApprovalInput = typeof ContainerAnswerApprovalInput.Type;

export const ContainerPreviewThreadDeletionInput = Schema.Struct({
  threadId: ThreadId,
});
export type ContainerPreviewThreadDeletionInput = typeof ContainerPreviewThreadDeletionInput.Type;

export const ContainerPreviewProjectDeletionInput = Schema.Struct({
  projectId: ProjectId,
});
export type ContainerPreviewProjectDeletionInput = typeof ContainerPreviewProjectDeletionInput.Type;

export const ContainerImportAndPurgeDeletedInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  mode: Schema.Literals(["import", "discard", "retry_retention"]),
  confirmation: Schema.optionalKey(ContainerDeleteConfirmation),
});
export type ContainerImportAndPurgeDeletedInput = typeof ContainerImportAndPurgeDeletedInput.Type;

export const ContainerForkToContainerInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
});
export type ContainerForkToContainerInput = typeof ContainerForkToContainerInput.Type;

export const ContainerPrepareHostForkInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
});
export type ContainerPrepareHostForkInput = typeof ContainerPrepareHostForkInput.Type;

export const ContainerForkToHostInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  operationId: TrimmedNonEmptyString,
  confirmedCommit: TrimmedNonEmptyString,
  confirmedDigest: TrimmedNonEmptyString,
});
export type ContainerForkToHostInput = typeof ContainerForkToHostInput.Type;

export const ContainerReleaseHeldFilesInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  operationId: TrimmedNonEmptyString,
  confirmedCommit: TrimmedNonEmptyString,
  confirmedDigest: TrimmedNonEmptyString,
});
export type ContainerReleaseHeldFilesInput = typeof ContainerReleaseHeldFilesInput.Type;

export const ContainerRequestConnectionInput = Schema.Struct({
  commandId: CommandId,
  sourceThreadId: ThreadId,
  targetEnvironmentId: Schema.optionalKey(EnvironmentId),
  targetThreadId: ThreadId,
  targetPort: PositiveInt,
  ttlMs: Schema.optionalKey(PositiveInt),
  reason: Schema.optionalKey(Schema.String),
});
export type ContainerRequestConnectionInput = typeof ContainerRequestConnectionInput.Type;

export const ContainerRenewConnectionInput = Schema.Struct({
  commandId: CommandId,
  grantId: TrimmedNonEmptyString,
  ttlMs: Schema.optionalKey(PositiveInt),
});
export type ContainerRenewConnectionInput = typeof ContainerRenewConnectionInput.Type;

export const ContainerRevokeConnectionInput = Schema.Struct({
  commandId: CommandId,
  grantId: TrimmedNonEmptyString,
  reason: Schema.optionalKey(Schema.String),
});
export type ContainerRevokeConnectionInput = typeof ContainerRevokeConnectionInput.Type;

export const ContainerListConnectionsInput = Schema.Struct({
  threadId: Schema.optionalKey(ThreadId),
  includeTerminal: Schema.optionalKey(Schema.Boolean),
});
export type ContainerListConnectionsInput = typeof ContainerListConnectionsInput.Type;

export const ContainerListConnectionsResult = Schema.Struct({
  connections: Schema.Array(ContainerC2CConnection),
});
export type ContainerListConnectionsResult = typeof ContainerListConnectionsResult.Type;

export const ContainerConnectionRequestResult = Schema.Struct({
  commandId: CommandId,
  status: Schema.Literals(["pending_approval", "active", "pending", "declined", "refused"]),
  requestId: Schema.optionalKey(RuntimeRequestId),
  connection: Schema.optionalKey(ContainerC2CConnection),
  message: Schema.optionalKey(Schema.String),
});
export type ContainerConnectionRequestResult = typeof ContainerConnectionRequestResult.Type;

export const ContainerConnectionMutationResult = Schema.Struct({
  commandId: CommandId,
  connection: ContainerC2CConnection,
});
export type ContainerConnectionMutationResult = typeof ContainerConnectionMutationResult.Type;

export const ContainerEditorKind = Schema.Literals(["vscode", "cursor", "ssh"]);
export type ContainerEditorKind = typeof ContainerEditorKind.Type;

export const ContainerEditorAttachmentStatus = Schema.Literals([
  "preparing",
  "ready",
  "attached",
  "disconnected",
  "expired",
  "revoked",
]);
export type ContainerEditorAttachmentStatus = typeof ContainerEditorAttachmentStatus.Type;

export const ContainerEditorAttachmentWire = Schema.Struct({
  grantId: TrimmedNonEmptyString,
  threadId: ThreadId,
  generation: NonNegativeInt,
  instanceId: TrimmedNonEmptyString,
  threadSlug: TrimmedNonEmptyString,
  workspace: Schema.Literal("/workspace"),
  editor: ContainerEditorKind,
  hardExpiresAt: IsoDateTime,
  disconnectExpiresAt: Schema.optionalKey(IsoDateTime),
  status: ContainerEditorAttachmentStatus,
  sshAlias: Schema.NullOr(TrimmedNonEmptyString),
  sshCommand: Schema.NullOr(TrimmedNonEmptyString),
  editorUri: Schema.NullOr(TrimmedNonEmptyString),
});
export type ContainerEditorAttachmentWire = typeof ContainerEditorAttachmentWire.Type;

export const ContainerGrantEditorRemoteTarget = Schema.Struct({
  instanceId: TrimmedNonEmptyString,
  generation: PositiveInt,
});
export type ContainerGrantEditorRemoteTarget = typeof ContainerGrantEditorRemoteTarget.Type;

export const ContainerGrantEditorInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  editor: ContainerEditorKind,
  lifetimeMs: Schema.optionalKey(PositiveInt),
  trustContainer: Schema.Boolean,
  manageSshConfig: Schema.optionalKey(Schema.Boolean),
  remoteTarget: Schema.optionalKey(ContainerGrantEditorRemoteTarget),
});
export type ContainerGrantEditorInput = typeof ContainerGrantEditorInput.Type;

export const ContainerRenewEditorInput = Schema.Struct({
  commandId: CommandId,
  grantId: TrimmedNonEmptyString,
  lifetimeMs: Schema.optionalKey(PositiveInt),
});
export type ContainerRenewEditorInput = typeof ContainerRenewEditorInput.Type;

export const ContainerRevokeEditorInput = Schema.Struct({
  commandId: CommandId,
  grantId: TrimmedNonEmptyString,
});
export type ContainerRevokeEditorInput = typeof ContainerRevokeEditorInput.Type;

export const ContainerRevokeEditorResult = Schema.Struct({
  commandId: CommandId,
  revoked: Schema.Literal(true),
});
export type ContainerRevokeEditorResult = typeof ContainerRevokeEditorResult.Type;

export const ContainerEditorStatusResult = Schema.Struct({
  attachments: Schema.Array(ContainerEditorAttachmentWire),
  editorSshAvailable: Schema.Boolean,
  unavailableReason: Schema.NullOr(Schema.String),
  managedPolicyAllowsEditors: Schema.Boolean,
});
export type ContainerEditorStatusResult = typeof ContainerEditorStatusResult.Type;

/**
 * The Docker engine or container broker is unavailable for a confined thread.
 * Always classified non-fallback: a container thread waits with this notice and never runs on host.
 */
export class ContainerEngineUnavailable extends Schema.TaggedError<ContainerEngineUnavailable>()(
  "ContainerEngineUnavailable",
  {
    reason: Schema.String,
    engineKind: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export const ContainerConfinementErrorCode = Schema.Literals([
  "local_workspace_unsupported",
  "confinement_escalation",
  "peer_unsupported",
  "unimported_commits",
  "container_tainted",
  "unsupported_driver",
  "launch_required",
  "execution_target_immutable",
  "non_git_project",
  "task_folder_unsupported",
  "confined_path",
  "container_still_present",
  "container_source_unsupported",
  "host_fork_stale",
  "delete_confirmation_stale",
  "workspace_pending",
  "workspace_unavailable",
  "stale_generation",
  "workspace_closed",
  "engine_switch_blocked",
  "model_account_not_approved",
  "endpoint_fingerprint_mismatch",
  "unsupported_model_endpoint",
  "reserved_port",
  "lease_exceeds_maximum",
  "connection_revoked",
  "connection_expired",
  "connection_conflict",
  "mesh_unavailable",
  "remote_confinement_required",
  "workspace_mode_unsupported",
  "editor_consent_required",
  "editor_unavailable",
]);
export type ContainerConfinementErrorCode = typeof ContainerConfinementErrorCode.Type;

export class ContainerConfinementError extends Schema.TaggedError<ContainerConfinementError>()(
  "ContainerConfinementError",
  {
    code: ContainerConfinementErrorCode,
    reason: Schema.String,
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export class ContainerDeleteConfirmationStaleError extends Schema.TaggedError<ContainerDeleteConfirmationStaleError>()(
  "ContainerDeleteConfirmationStaleError",
  {
    reason: Schema.String,
  },
) {
  override get message(): string {
    return this.reason;
  }
}

export class ContainerOperationError extends Schema.TaggedError<ContainerOperationError>()(
  "ContainerOperationError",
  {
    operation: Schema.String,
    detail: Schema.String,
  },
) {
  override get message(): string {
    return `Container ${this.operation} failed: ${this.detail}`;
  }
}

export const ContainerError = Schema.Union([
  ContainerEngineUnavailable,
  ContainerConfinementError,
  ContainerDeleteConfirmationStaleError,
  ContainerOperationError,
]);
export type ContainerError = typeof ContainerError.Type;

/** Standard prefix in provider/turn error strings so FallbackPlan classifies it non-fallback. */
export const CONTAINER_ENGINE_UNAVAILABLE_PREFIX = "NOLI_CONTAINER_ENGINE_UNAVAILABLE:";

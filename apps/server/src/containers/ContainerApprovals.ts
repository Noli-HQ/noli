// oxlint-disable effecttsgo/node-builtin-import -- generates UUIDs and validates realpath/device/inode for shared folder approval targets.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  CommandId,
  NodeId,
  RuntimeRequestId,
  TurnItemId,
  type ProjectId,
  type ThreadId,
} from "@noli/contracts/baseSchemas";
import {
  ContainerOperationError,
  type ContainerApprovalAnswer,
  type ContainerApprovalDetail,
  type ContainerGrantMode,
} from "@noli/contracts/containers";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ExecutionNode,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2TurnItem,
} from "@noli/contracts/orchestrationV2";
import type { ProviderApprovalDecision } from "@noli/contracts/providerPolicy";
import * as IdAllocator from "@noli/provider-core/server/IdAllocator";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerStore from "./ContainerStore.ts";

const VALID_HOSTNAME_RE = /^(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$/;

export const normalizeSiteTarget = (raw: string): string | null => {
  const trimmed = raw.trim().toLowerCase();
  const colon = trimmed.lastIndexOf(":");
  const host = colon > 0 ? trimmed.slice(0, colon) : trimmed;
  const portStr = colon > 0 ? trimmed.slice(colon + 1) : "443";
  if (!VALID_HOSTNAME_RE.test(host)) return null;
  if (portStr !== "443" && portStr !== "80") return null;
  return `${host}:${portStr}`;
};

/** Maximum time an MCP `container_request_*` call waits before returning `"pending"` (§11.2). */
export const CONTAINER_APPROVAL_WAIT_MS = 50_000;
/** Durable approval rows stay open for 24 hours (§11.2). */
export const CONTAINER_APPROVAL_TTL_MS = 24 * 60 * 60 * 1000;
/** Declined targets cannot be re-requested for 10 minutes (§11.2). */
export const CONTAINER_APPROVAL_DECLINE_COOLDOWN_MS = 10 * 60 * 1000;
/** Maximum simultaneous open approvals per container thread (§11.2). */
export const CONTAINER_APPROVAL_MAX_PENDING_PER_THREAD = 3;

const GATEWAY_ONLY_PROVIDER_HOSTS: ReadonlySet<string> = new Set([
  "api.anthropic.com",
  "api.openai.com",
  "chatgpt.com",
  "generativelanguage.googleapis.com",
]);

const FORBIDDEN_CREDENTIAL_FOLDERS = [
  ".ssh",
  ".aws",
  ".gnupg",
  ".kube",
  ".docker",
  ".config/gh",
  ".config/gcloud",
  ".claude",
  ".codex",
  ".npmrc",
  ".netrc",
  ".pypirc",
] as const;

const ENGINE_SOCKET_BASENAMES = new Set([
  "docker.sock",
  "podman.sock",
  "containerd.sock",
  "orbstack.sock",
]);

const DECISION_FOR_ANSWER: Record<ContainerApprovalAnswer, ProviderApprovalDecision> = {
  decline: "decline",
  allowThread: "acceptForSession",
  allowProject: "acceptAlways",
  allowRo: "acceptForSession",
  allowRw: "acceptForSession",
};

const isCaseInsensitive = (platform: NodeJS.Platform): boolean =>
  platform === "darwin" || platform === "win32";

const normalizePathForCompare = (value: string, platform: NodeJS.Platform): string => {
  const resolved = NodePath.resolve(value);
  return isCaseInsensitive(platform) ? resolved.toLowerCase() : resolved;
};

const pathsOverlap = (a: string, b: string, platform: NodeJS.Platform): boolean => {
  const na = normalizePathForCompare(a, platform);
  const nb = normalizePathForCompare(b, platform);
  if (na === nb) return true;
  const sep = NodePath.sep;
  const aPrefix = na.endsWith(sep) ? na : `${na}${sep}`;
  const bPrefix = nb.endsWith(sep) ? nb : `${nb}${sep}`;
  return na.startsWith(bPrefix) || nb.startsWith(aPrefix);
};

export interface SiteValidationResult {
  readonly ok: true;
  readonly host: string;
  readonly port: number;
  readonly normalizedTarget: string;
}

/** Validates an agent-requested site hostname & port (Server v2 §11.1, §11.2). */
export function validateRequestedSite(input: {
  readonly host: string;
  readonly port?: number | undefined;
  readonly gatewayGitHosts?: ReadonlySet<string> | undefined;
}): SiteValidationResult | { readonly ok: false; readonly reason: string } {
  const port = input.port ?? 443;
  if (port !== 443 && port !== 80) {
    return { ok: false, reason: "Only ports 443 and 80 can be requested for site access." };
  }
  const rawHost = input.host.trim().toLowerCase();
  if (
    rawHost.length === 0 ||
    rawHost.includes("*") ||
    rawHost.includes("://") ||
    rawHost.includes("/")
  ) {
    return {
      ok: false,
      reason: "Site must be an exact hostname without wildcards, scheme, or path.",
    };
  }
  if (!rawHost.includes(".")) {
    return { ok: false, reason: "Single-label hostnames are not permitted." };
  }
  if (
    rawHost.endsWith(".local") ||
    rawHost.endsWith(".localhost") ||
    rawHost.endsWith(".internal") ||
    rawHost === "localhost"
  ) {
    return { ok: false, reason: "Local and internal hostnames cannot be requested." };
  }
  // Reject IPv4 / IPv6 literals.
  if (/^\d{1,3}(?:\.\d{1,3}){3}$/.test(rawHost) || rawHost.includes(":")) {
    return { ok: false, reason: "IP addresses cannot be requested; provide an exact hostname." };
  }
  const normalized = normalizeSiteTarget(`${rawHost}:${port}`);
  if (normalized === null) {
    return { ok: false, reason: "Invalid site hostname." };
  }
  if (GATEWAY_ONLY_PROVIDER_HOSTS.has(rawHost)) {
    return {
      ok: false,
      reason: `${rawHost} is a gateway-only provider host and cannot be granted directly.`,
    };
  }
  if (input.gatewayGitHosts?.has(rawHost)) {
    return {
      ok: false,
      reason: `${rawHost} is a gateway-only Git host and cannot be granted directly.`,
    };
  }
  return { ok: true, host: rawHost, port, normalizedTarget: normalized };
}

/** Validates an agent-requested shared host folder path (Server v2 §11.1). */
export async function validateRequestedFolder(input: {
  readonly folderPath: string;
  readonly existingGrantPaths: ReadonlyArray<string>;
  readonly forbiddenRoots: ReadonlyArray<string>;
  readonly platform?: NodeJS.Platform | undefined;
}): Promise<
  | { readonly ok: true; readonly resolvedPath: string }
  | { readonly ok: false; readonly reason: string }
> {
  const platform = input.platform ?? "linux";
  const raw = input.folderPath.trim();
  if (raw.length === 0 || !NodePath.isAbsolute(raw) || raw.includes("\0")) {
    return { ok: false, reason: "Folder path must be an absolute path on the host." };
  }
  let resolvedPath: string;
  try {
    resolvedPath = await NodeFSP.realpath(raw);
    const st = await NodeFSP.stat(resolvedPath);
    if (!st.isDirectory()) {
      return { ok: false, reason: "Requested folder path is not an existing directory." };
    }
  } catch {
    return { ok: false, reason: "Requested folder path does not exist on the host." };
  }

  const homeDir = NodePath.resolve(NodeOS.homedir());
  const normResolved = normalizePathForCompare(resolvedPath, platform);
  const normHome = normalizePathForCompare(homeDir, platform);
  // Refuse root, home directory itself, and any ancestor of home.
  if (
    resolvedPath === NodePath.parse(resolvedPath).root ||
    normResolved === normHome ||
    normHome.startsWith(`${normResolved}${NodePath.sep}`)
  ) {
    return { ok: false, reason: "Broad roots and the home directory cannot be shared." };
  }
  if (ENGINE_SOCKET_BASENAMES.has(NodePath.basename(resolvedPath).toLowerCase())) {
    return { ok: false, reason: "Container engine socket paths cannot be shared." };
  }
  for (const cred of FORBIDDEN_CREDENTIAL_FOLDERS) {
    const credPath = NodePath.join(homeDir, cred);
    if (pathsOverlap(resolvedPath, credPath, platform)) {
      return { ok: false, reason: `Credential folder (${cred}) cannot be shared.` };
    }
  }
  for (const forbidden of input.forbiddenRoots) {
    if (forbidden.length > 0 && pathsOverlap(resolvedPath, forbidden, platform)) {
      return { ok: false, reason: "Noli state, project, and worktree folders cannot be shared." };
    }
  }
  for (const existing of input.existingGrantPaths) {
    if (pathsOverlap(resolvedPath, existing, platform)) {
      return { ok: false, reason: "Requested folder overlaps an existing shared folder grant." };
    }
  }
  return { ok: true, resolvedPath };
}

export type ContainerRequestOutcome =
  | {
      readonly status: "approved";
      readonly requestId: RuntimeRequestId;
      readonly answer: ContainerApprovalAnswer;
      readonly message: string;
    }
  | {
      readonly status: "declined";
      readonly requestId: RuntimeRequestId;
      readonly message: string;
    }
  | {
      readonly status: "pending";
      readonly requestId: RuntimeRequestId;
      readonly message: string;
    }
  | {
      readonly status: "refused";
      readonly message: string;
    };

export class ContainerApprovals extends Context.Service<
  ContainerApprovals,
  {
    /** Agent asks for outbound site access (waits up to 50s, then returns `"pending"`). */
    readonly requestSite: (input: {
      readonly threadId: ThreadId;
      readonly host: string;
      readonly port?: number | undefined;
      readonly reason: string;
    }) => Effect.Effect<ContainerRequestOutcome>;
    /** Agent asks for a shared host folder (waits up to 50s, then returns `"pending"`). */
    readonly requestFolder: (input: {
      readonly threadId: ThreadId;
      readonly path: string;
      readonly mode: ContainerGrantMode;
      readonly reason: string;
    }) => Effect.Effect<ContainerRequestOutcome>;
    /** Human answers a pending container approval row from the UI / RPC. */
    readonly answerApproval: (input: {
      readonly threadId: ThreadId;
      readonly requestId: RuntimeRequestId;
      readonly answer: ContainerApprovalAnswer;
      /** Optional callback invoked after a grant is persisted so reconciler can push policy or mark pendingRestart. */
      readonly onApproved?: (effect: {
        readonly kind: "site" | "folder";
        readonly scope: "thread" | "project";
        readonly target: string;
        readonly mode: ContainerGrantMode | null;
      }) => Effect.Effect<void>;
    }) => Effect.Effect<void, ContainerOperationError>;
    /** Cancels every open container approval for a thread (archive, delete, clearHome). */
    readonly cancelForThread: (threadId: ThreadId) => Effect.Effect<void>;
    /** Wakes any in-flight MCP request waiting on `requestId` after reconciler settles it. */
    readonly notifySettled: (
      requestId: RuntimeRequestId,
      answer: ContainerApprovalAnswer | "cancelled",
    ) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerApprovals") {}

const encodeDetailJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const make = Effect.gen(function* () {
  const hostPlatform = yield* HostProcess.Platform;
  const store = yield* ContainerStore.ContainerStore;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const gitAuthz = yield* Effect.serviceOption(ContainerGitAuthz.ContainerGitAuthz);

  const waiters = new Map<
    RuntimeRequestId,
    Deferred.Deferred<ContainerApprovalAnswer | "cancelled">
  >();

  const writeEvents = (
    threadId: ThreadId,
    commandId: CommandId,
    events: ReadonlyArray<Omit<OrchestrationV2DomainEvent, "id">>,
    onlyIf?: Effect.Effect<boolean>,
  ) =>
    Effect.forEach(events, (event) =>
      ids.allocate
        .event({ threadId, commandId })
        .pipe(Effect.map((id) => ({ ...event, id }) as OrchestrationV2DomainEvent)),
    ).pipe(
      Effect.flatMap((stored) =>
        eventSink.write({ commandId, events: stored, ...(onlyIf ? { onlyIf } : {}) }),
      ),
    );

  const latestRunId = (threadId: ThreadId) =>
    projections.getThreadRecords(threadId, ["runs"]).pipe(
      Effect.map((records) => {
        let latest: (typeof records.runs)[number] | undefined;
        for (const run of records.runs) {
          if (!latest || run.ordinal > latest.ordinal) latest = run;
        }
        return latest?.id ?? null;
      }),
      Effect.orElseSucceed(() => null),
    );

  const emitPendingApprovalRow = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly requestId: RuntimeRequestId;
    readonly detail: ContainerApprovalDetail;
    readonly prompt: string;
    readonly reason: string;
  }) {
    const uuid = input.requestId.replace(/^runtime-request:container:/, "");
    const nodeId = NodeId.make(`node:runtime-request:container:${uuid}`);
    const runId = yield* latestRunId(input.threadId);
    const now = yield* DateTime.now;
    const node: OrchestrationV2ExecutionNode = {
      id: nodeId,
      threadId: input.threadId,
      runId: null,
      parentNodeId: null,
      rootNodeId: nodeId,
      kind: "approval_request",
      status: "waiting",
      countsForRun: false,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      runtimeRequestId: input.requestId,
      checkpointScopeId: null,
      startedAt: now,
      completedAt: null,
    };
    const request: OrchestrationV2RuntimeRequest = {
      id: input.requestId,
      nodeId,
      providerTurnId: null,
      nativeRequestRef: null,
      kind: "container",
      status: "pending",
      responseCapability: { type: "server" },
      createdAt: now,
      resolvedAt: null,
    };
    const item: OrchestrationV2TurnItem = {
      id: TurnItemId.make(`turn-item:runtime-request:container:${uuid}`),
      threadId: input.threadId,
      runId,
      nodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "waiting",
      title: null,
      startedAt: now,
      completedAt: null,
      updatedAt: now,
      type: "approval_request",
      requestId: input.requestId,
      requestKind: "container",
      prompt: input.prompt,
      reason: input.reason,
      fullAccessOverride: "container_boundary",
      container: input.detail,
    };
    yield* writeEvents(input.threadId, CommandId.make(`command:container-approval:${uuid}`), [
      {
        type: "node.updated",
        threadId: input.threadId,
        nodeId,
        occurredAt: now,
        payload: node,
      },
      {
        type: "runtime-request.updated",
        threadId: input.threadId,
        nodeId,
        occurredAt: now,
        payload: request,
      },
      {
        type: "turn-item.updated",
        threadId: input.threadId,
        ...(runId === null ? {} : { runId }),
        nodeId,
        occurredAt: now,
        payload: item,
      },
    ]);
  });

  const settleApprovalRow = Effect.fnUntraced(function* (
    threadId: ThreadId,
    requestId: RuntimeRequestId,
    answer: ContainerApprovalAnswer | "cancelled",
  ) {
    const context = yield* projections.getRuntimeResponseContext(threadId, requestId);
    const request = context.request;
    if (request === undefined || request.status !== "pending") return false;
    const now = yield* DateTime.now;
    const status = answer === "cancelled" || answer === "decline" ? "cancelled" : "completed";
    const stillPending = projections.getRuntimeRequest(threadId, requestId).pipe(
      Effect.map((current) => current?.status === "pending"),
      Effect.orElseSucceed(() => false),
    );
    const events: Array<Omit<OrchestrationV2DomainEvent, "id">> = [
      {
        type: "runtime-request.updated",
        threadId,
        nodeId: request.nodeId,
        occurredAt: now,
        payload: {
          ...request,
          status: answer === "cancelled" ? "cancelled" : "resolved",
          resolvedAt: now,
          ...(answer === "cancelled" ? {} : { decision: DECISION_FOR_ANSWER[answer] }),
        },
      },
    ];
    if (context.node !== undefined) {
      events.push({
        type: "node.updated",
        threadId,
        nodeId: context.node.id,
        occurredAt: now,
        payload: { ...context.node, status, completedAt: now },
      });
    }
    if (context.item !== undefined) {
      events.push({
        type: "turn-item.updated",
        threadId,
        ...(context.item.runId === null ? {} : { runId: context.item.runId }),
        nodeId: request.nodeId,
        occurredAt: now,
        payload: { ...context.item, status, completedAt: now, updatedAt: now },
      });
    }
    const stored = yield* writeEvents(
      threadId,
      CommandId.make(`command:container-approval-settle:${requestId}`),
      events,
      stillPending,
    );
    return stored.length > 0;
  });

  const enqueueAndWait = Effect.fnUntraced(function* (input: {
    readonly threadId: ThreadId;
    readonly projectId: ProjectId;
    readonly kind: "site" | "folder";
    readonly target: string;
    readonly mode: ContainerGrantMode | null;
    readonly reason: string;
    readonly prompt: string;
    readonly detail: ContainerApprovalDetail;
  }): Effect.fn.Return<ContainerRequestOutcome> {
    const now = yield* DateTime.now;
    const nowIso = DateTime.formatIso(now);
    yield* store.expirePendingApprovals(nowIso).pipe(Effect.ignore);

    const recentDeclineCutoff = DateTime.formatIso(
      DateTime.subtractDuration(now, Duration.millis(CONTAINER_APPROVAL_DECLINE_COOLDOWN_MS)),
    );
    const declined = yield* store
      .findRecentDeclinedApproval(input.threadId, input.kind, input.target, recentDeclineCutoff)
      .pipe(Effect.orElseSucceed(() => null));
    if (declined !== null) {
      return {
        status: "refused",
        message: `Access to ${input.target} was recently declined by the user. Wait before requesting it again or ask the user directly.`,
      };
    }

    const existing = yield* store
      .findPendingApprovalByTarget(input.threadId, input.kind, input.target)
      .pipe(Effect.orElseSucceed(() => null));
    if (existing !== null) {
      return {
        status: "pending",
        requestId: RuntimeRequestId.make(existing.requestId),
        message: `A request for ${input.target} is already waiting for the user's answer in this thread.`,
      };
    }

    const pending = yield* store
      .listPendingApprovals(input.threadId)
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<ContainerStore.ContainerApprovalRow>));
    if (pending.length >= CONTAINER_APPROVAL_MAX_PENDING_PER_THREAD) {
      return {
        status: "refused",
        message: `This thread already has ${CONTAINER_APPROVAL_MAX_PENDING_PER_THREAD} pending container requests. Wait for the user to answer them before requesting more.`,
      };
    }

    const uuid = NodeCrypto.randomUUID();
    const requestId = RuntimeRequestId.make(`runtime-request:container:${uuid}`);
    const expiresAt = DateTime.formatIso(
      DateTime.addDuration(now, Duration.millis(CONTAINER_APPROVAL_TTL_MS)),
    );
    const inserted = yield* store
      .insertApproval({
        requestId,
        threadId: input.threadId,
        kind: input.kind,
        target: input.target,
        requestedMode: input.mode,
        detailJson: encodeDetailJson(input.detail),
        status: "pending",
        answer: null,
        createdAt: nowIso,
        expiresAt,
        settledAt: null,
      })
      .pipe(
        Effect.as(true),
        Effect.catchCause(() => Effect.succeed(false)),
      );
    if (!inserted) {
      return {
        status: "pending",
        requestId,
        message: `A request for ${input.target} is already waiting for the user's answer in this thread.`,
      };
    }

    const waiter = yield* Deferred.make<ContainerApprovalAnswer | "cancelled">();
    waiters.set(requestId, waiter);

    yield* emitPendingApprovalRow({
      threadId: input.threadId,
      requestId,
      detail: input.detail,
      prompt: input.prompt,
      reason: input.reason,
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Failed to emit container approval row.", cause),
      ),
    );

    const outcome = yield* Deferred.await(waiter).pipe(
      Effect.timeoutOption(Duration.millis(CONTAINER_APPROVAL_WAIT_MS)),
      Effect.ensuring(
        Effect.sync(() => {
          if (waiters.get(requestId) === waiter) waiters.delete(requestId);
        }),
      ),
    );

    if (Option.isNone(outcome)) {
      return {
        status: "pending",
        requestId,
        message: `Waiting for the user to approve or decline ${input.target} in this thread. Tell the user what is needed and stop until they answer.`,
      };
    }
    if (outcome.value === "decline" || outcome.value === "cancelled") {
      return {
        status: "declined",
        requestId,
        message:
          outcome.value === "decline"
            ? `The user declined access to ${input.target}. Tell them and stop; do not retry or work around it.`
            : `The request for ${input.target} was cancelled.`,
      };
    }
    return {
      status: "approved",
      requestId,
      answer: outcome.value,
      message:
        input.kind === "folder"
          ? `Approved ${input.target} (${outcome.value === "allowRw" ? "read-write" : "read-only"}). It will mount when the container restarts.`
          : `Approved access to ${input.target}.`,
    };
  });

  const requestSite: ContainerApprovals["Service"]["requestSite"] = Effect.fn(
    "ContainerApprovals.requestSite",
  )(function* (input) {
    const record = yield* store.get(input.threadId).pipe(Effect.orElseSucceed(() => null));
    if (record === null || record.executionTarget !== "container") {
      return {
        status: "refused",
        message: "container_request_site is only available for confined container threads.",
      };
    }

    const gatewayGitHosts =
      Option.isSome(gitAuthz) && record.projectRootPath !== null
        ? new Set(
            (yield* gitAuthz.value
              .prepareForThread({
                threadId: input.threadId,
                generation: record.generation,
                projectRootPath: record.projectRootPath,
              })
              .pipe(Effect.orElseSucceed(() => null)))?.gitHosts ?? [],
          )
        : undefined;

    const checked = validateRequestedSite({
      host: input.host,
      port: input.port,
      gatewayGitHosts,
    });
    if (!checked.ok) {
      return { status: "refused", message: checked.reason };
    }

    const detail: ContainerApprovalDetail = {
      _tag: "site",
      host: checked.host,
      port: checked.port,
      answers: ["allowThread", "allowProject", "decline"],
    };
    return yield* enqueueAndWait({
      threadId: input.threadId,
      projectId: record.projectId,
      kind: "site",
      target: checked.normalizedTarget,
      mode: null,
      reason: input.reason.trim() || `Allow outbound access to ${checked.normalizedTarget}`,
      prompt: `Allow this container to reach ${checked.normalizedTarget}?`,
      detail,
    });
  });

  const requestFolder: ContainerApprovals["Service"]["requestFolder"] = Effect.fn(
    "ContainerApprovals.requestFolder",
  )(function* (input) {
    const record = yield* store.get(input.threadId).pipe(Effect.orElseSucceed(() => null));
    if (record === null || record.executionTarget !== "container") {
      return {
        status: "refused",
        message: "container_request_folder is only available for confined container threads.",
      };
    }

    const activeGrants = yield* store
      .listActiveGrants(input.threadId, record.projectId)
      .pipe(Effect.orElseSucceed(() => []));
    const existingFolderPaths = activeGrants
      .filter((grant) => grant.kind === "folder")
      .map((grant) => grant.target);
    const forbiddenRoots = [
      serverConfig.stateDir,
      serverConfig.baseDir,
      ...(record.projectRootPath ? [record.projectRootPath] : []),
      ...(record.worktreePath ? [record.worktreePath] : []),
    ];

    const checked = yield* Effect.promise(() =>
      validateRequestedFolder({
        folderPath: input.path,
        existingGrantPaths: existingFolderPaths,
        forbiddenRoots,
        platform: hostPlatform,
      }),
    );
    if (!checked.ok) {
      return { status: "refused", message: checked.reason };
    }

    const detail: ContainerApprovalDetail = {
      _tag: "folder",
      path: input.path,
      resolvedPath: checked.resolvedPath,
      requestedMode: input.mode,
      answers: ["allowRo", "allowRw", "decline"],
    };
    return yield* enqueueAndWait({
      threadId: input.threadId,
      projectId: record.projectId,
      kind: "folder",
      target: checked.resolvedPath,
      mode: input.mode,
      reason: input.reason.trim() || `Mount ${checked.resolvedPath} (${input.mode})`,
      prompt: `Share host folder ${checked.resolvedPath} (${input.mode}) with this container?`,
      detail,
    });
  });

  const answerApproval: ContainerApprovals["Service"]["answerApproval"] = Effect.fn(
    "ContainerApprovals.answerApproval",
  )(function* (input) {
    const row = yield* store.getApproval(input.requestId);
    if (row === null || row.threadId !== input.threadId) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: "Container approval request not found.",
      });
    }
    if (row.status !== "pending") {
      // Idempotent on same answer; otherwise already settled.
      if (row.answer === input.answer) return;
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Container approval request is already ${row.status}.`,
      });
    }
    const nowIso = DateTime.formatIso(yield* DateTime.now);
    if (row.expiresAt <= nowIso) {
      yield* store.expirePendingApprovals(nowIso).pipe(Effect.ignore);
      yield* settleApprovalRow(input.threadId, input.requestId, "cancelled").pipe(Effect.ignore);
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: "Container approval request has expired.",
      });
    }

    const allowedAnswers: ReadonlyArray<ContainerApprovalAnswer> =
      row.kind === "site"
        ? ["allowThread", "allowProject", "decline"]
        : ["allowRo", "allowRw", "decline"];
    if (!allowedAnswers.includes(input.answer)) {
      return yield* new ContainerOperationError({
        operation: "answerApproval",
        detail: `Answer "${input.answer}" is not valid for a ${row.kind} request.`,
      });
    }

    const nextStatus = input.answer === "decline" ? "declined" : "approved";
    const settled = yield* store.settleApproval({
      requestId: input.requestId,
      status: nextStatus,
      answer: input.answer,
      settledAt: nowIso,
    });
    if (!settled) return;

    yield* settleApprovalRow(input.threadId, input.requestId, input.answer).pipe(Effect.ignore);

    if (input.answer !== "decline") {
      const record = yield* store.get(input.threadId).pipe(Effect.orElseSucceed(() => null));
      if (record !== null) {
        const scope = input.answer === "allowProject" ? "project" : "thread";
        const mode: ContainerGrantMode | null =
          row.kind === "folder" ? (input.answer === "allowRw" ? "rw" : "ro") : null;
        if (row.kind === "site" && scope === "project") {
          // Persist project site allowance into containerPolicy under settings lock (§11.2).
          yield* serverSettings
            .updateContainerPolicy((current) => {
              const existingProject = current.projects[record.projectId] ?? {
                allowedSites: [],
                sharedFolders: [],
              };
              const allowedSites = existingProject.allowedSites.includes(row.target)
                ? existingProject.allowedSites
                : [...existingProject.allowedSites, row.target];
              return {
                ...current,
                projects: {
                  ...current.projects,
                  [record.projectId]: {
                    ...existingProject,
                    allowedSites,
                  },
                },
              };
            })
            .pipe(Effect.ignore);
        }
        yield* store
          .insertGrant({
            id: `grant:${NodeCrypto.randomUUID()}`,
            scope,
            threadId: scope === "thread" ? input.threadId : null,
            projectId: record.projectId,
            kind: row.kind,
            target: row.target,
            mode,
            createdAt: nowIso,
            revokedAt: null,
          })
          .pipe(Effect.ignore);
        if (input.onApproved !== undefined) {
          yield* input
            .onApproved({ kind: row.kind, scope, target: row.target, mode })
            .pipe(Effect.ignore);
        }
      }
    }

    const waiter = waiters.get(input.requestId);
    if (waiter !== undefined) {
      waiters.delete(input.requestId);
      yield* Deferred.succeed(waiter, input.answer);
    }
  });

  const cancelForThread: ContainerApprovals["Service"]["cancelForThread"] = Effect.fn(
    "ContainerApprovals.cancelForThread",
  )(function* (threadId) {
    const nowIso = DateTime.formatIso(yield* DateTime.now);
    const pending = yield* store
      .listPendingApprovals(threadId)
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<ContainerStore.ContainerApprovalRow>));
    yield* store.cancelPendingApprovalsForThread(threadId, nowIso).pipe(Effect.ignore);
    for (const row of pending) {
      const requestId = RuntimeRequestId.make(row.requestId);
      yield* settleApprovalRow(threadId, requestId, "cancelled").pipe(Effect.ignore);
      const waiter = waiters.get(requestId);
      if (waiter !== undefined) {
        waiters.delete(requestId);
        yield* Deferred.succeed(waiter, "cancelled");
      }
    }
  });

  const notifySettled: ContainerApprovals["Service"]["notifySettled"] = Effect.fn(
    "ContainerApprovals.notifySettled",
  )(function* (requestId, answer) {
    const waiter = waiters.get(requestId);
    if (waiter !== undefined) {
      waiters.delete(requestId);
      yield* Deferred.succeed(waiter, answer);
    }
  });

  return ContainerApprovals.of({
    requestSite,
    requestFolder,
    answerApproval,
    cancelForThread,
    notifySettled,
  });
});

export const layer = Layer.effect(ContainerApprovals, make);

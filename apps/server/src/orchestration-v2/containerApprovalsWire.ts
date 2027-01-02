import {
  CLIENT_CAPABILITIES_QUERY_PARAM,
  CONTAINER_APPROVALS_CAPABILITY,
  CONTAINER_CONNECTION_APPROVALS_CAPABILITY,
} from "@noli/contracts/environment";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ProjectedTurnItem,
  OrchestrationV2RuntimeRequest,
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadProjection,
  OrchestrationV2ThreadShell,
  OrchestrationV2ThreadStreamItem,
  OrchestrationV2TurnItem,
} from "@noli/contracts/orchestrationV2";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";

/**
 * Container approvals wire gate (Noli rule 7). Clients without `CONTAINER_APPROVALS_CAPABILITY`
 * see notices; clients without `CONTAINER_CONNECTION_APPROVALS_CAPABILITY` see notices for `"connection"`.
 */
export type ContainerApprovalsSupport = "notices" | "rows" | "rows_with_connections";

export const CONTAINER_APPROVAL_WAITING_NOTICE =
  "A container request is waiting for an answer in an up-to-date Noli app.";
export const CONTAINER_APPROVAL_ANSWERED_NOTICE =
  "A container request was answered in an up-to-date Noli app.";
export const CONTAINER_CONNECTION_REQUEST_PREFIX = "runtime-request:container:connection:";

export function containerApprovalsSupport(params: URLSearchParams): ContainerApprovalsSupport {
  return containerApprovalsSupportOf(params.get(CLIENT_CAPABILITIES_QUERY_PARAM)?.split(",") ?? []);
}

export function containerApprovalsSupportOf(
  capabilities: ReadonlyArray<string>,
): ContainerApprovalsSupport {
  if (!capabilities.includes(CONTAINER_APPROVALS_CAPABILITY)) return "notices";
  return capabilities.includes(CONTAINER_CONNECTION_APPROVALS_CAPABILITY)
    ? "rows_with_connections"
    : "rows";
}

const isContainerRequest = (request: OrchestrationV2RuntimeRequest) => request.kind === "container";
const isConnectionContainerRequest = (request: OrchestrationV2RuntimeRequest) =>
  request.kind === "container" && request.id.startsWith(CONTAINER_CONNECTION_REQUEST_PREFIX);

const shouldHideRequest = (
  request: OrchestrationV2RuntimeRequest,
  support: ContainerApprovalsSupport,
): boolean => {
  if (support === "rows_with_connections") return false;
  if (support === "rows") return isConnectionContainerRequest(request);
  return isContainerRequest(request);
};

export function hideContainerApprovalTurnItem(
  item: OrchestrationV2TurnItem,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2TurnItem {
  if (support === "rows_with_connections") return item;
  if (item.type !== "approval_request") return item;
  if (item.requestKind === "container") {
    if (support === "rows" && item.container?._tag !== "connection") {
      return item;
    }
    const {
      type: _type,
      requestId: _requestId,
      requestKind: _requestKind,
      docker: _docker,
      container: _container,
      prompt: _prompt,
      reason: _reason,
      fullAccessOverride: _fullAccessOverride,
      appName: _appName,
      pushHooks: _pushHooks,
      options: _options,
      ...base
    } = item;
    const waiting = item.status === "waiting";
    return {
      ...base,
      type: "system_notice",
      status: waiting ? "waiting" : "completed",
      level: waiting ? "warning" : "info",
      message: waiting ? CONTAINER_APPROVAL_WAITING_NOTICE : CONTAINER_APPROVAL_ANSWERED_NOTICE,
    };
  }
  if (support === "notices" && item.fullAccessOverride === "container_boundary") {
    return { ...item, fullAccessOverride: "provider_check" };
  }
  return item;
}

function hideInProjectedItems<T extends OrchestrationV2ProjectedTurnItem>(
  rows: ReadonlyArray<T>,
  hide: (item: OrchestrationV2TurnItem) => OrchestrationV2TurnItem,
): ReadonlyArray<T> {
  let changed = false;
  const next = rows.map((row) => {
    const item = hide(row.item);
    if (item === row.item) return row;
    changed = true;
    return { ...row, item };
  });
  return changed ? next : rows;
}

export function hideContainerApprovalsInProjection(
  projection: OrchestrationV2ThreadProjection,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2ThreadProjection {
  if (support === "rows_with_connections") return projection;
  const hidden = new Map<OrchestrationV2TurnItem, OrchestrationV2TurnItem>();
  const hide = (item: OrchestrationV2TurnItem) => {
    const cached = hidden.get(item);
    if (cached !== undefined) return cached;
    const next = hideContainerApprovalTurnItem(item, support);
    if (next !== item) hidden.set(item, next);
    return next;
  };
  const turnItems = projection.turnItems.map(hide);
  const visibleTurnItems = hideInProjectedItems(projection.visibleTurnItems, hide);
  const hasHiddenRequest = projection.runtimeRequests.some((request) =>
    shouldHideRequest(request, support),
  );
  if (hidden.size === 0 && !hasHiddenRequest) return projection;
  return {
    ...projection,
    runtimeRequests: hasHiddenRequest
      ? projection.runtimeRequests.filter((request) => !shouldHideRequest(request, support))
      : projection.runtimeRequests,
    turnItems,
    visibleTurnItems,
  };
}

/** Undefined when the client must not receive the event at all. */
export function hideContainerApprovalsInEvent(
  event: OrchestrationV2DomainEvent,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2DomainEvent | undefined {
  if (support === "rows_with_connections") return event;
  if (event.type === "runtime-request.updated") {
    return shouldHideRequest(event.payload, support) ? undefined : event;
  }
  if (event.type !== "turn-item.updated") return event;
  const payload = hideContainerApprovalTurnItem(event.payload, support);
  return payload === event.payload ? event : { ...event, payload };
}

export function hideContainerApprovalsInThreadStreamItem(
  item: OrchestrationV2ThreadStreamItem,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2ThreadStreamItem | undefined {
  switch (item.kind) {
    case "snapshot": {
      const projection = hideContainerApprovalsInProjection(item.projection, support);
      return projection === item.projection ? item : { ...item, projection };
    }
    case "event": {
      const event = hideContainerApprovalsInEvent(item.event, support);
      if (event === undefined) return undefined;
      return event === item.event ? item : { ...item, event };
    }
    default:
      return item;
  }
}

export const hideContainerApprovalsInThreadStream = <E, R>(
  stream: Stream.Stream<OrchestrationV2ThreadStreamItem, E, R>,
  support: ContainerApprovalsSupport = "notices",
): Stream.Stream<OrchestrationV2ThreadStreamItem, E, R> =>
  support === "rows_with_connections"
    ? stream
    : Stream.filterMap(stream, (item) => {
        const hidden = hideContainerApprovalsInThreadStreamItem(item, support);
        return hidden === undefined ? Result.failVoid : Result.succeed(hidden);
      });

export function hideContainerApprovalsInItems<
  T extends { readonly items: ReadonlyArray<OrchestrationV2ProjectedTurnItem> },
>(value: T, support: ContainerApprovalsSupport = "notices"): T {
  if (support === "rows_with_connections") return value;
  const items = hideInProjectedItems(value.items, (item) =>
    hideContainerApprovalTurnItem(item, support),
  );
  return items === value.items ? value : { ...value, items };
}

const shouldHideShellPendingRequest = (
  pending: OrchestrationV2ThreadShell["pendingRuntimeRequest"] | undefined,
  support: ContainerApprovalsSupport,
): boolean => {
  if (support === "rows_with_connections" || pending == null || pending.kind !== "container") {
    return false;
  }
  if (support === "rows") {
    return pending.id.startsWith(CONTAINER_CONNECTION_REQUEST_PREFIX);
  }
  return true;
};

export function hideContainerApprovalInShell(
  shell: OrchestrationV2ThreadShell,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2ThreadShell {
  return shouldHideShellPendingRequest(shell.pendingRuntimeRequest, support)
    ? { ...shell, pendingRuntimeRequest: null }
    : shell;
}

const hideInShells = (
  shells: ReadonlyArray<OrchestrationV2ThreadShell>,
  support: ContainerApprovalsSupport,
) => {
  const next = shells.map((shell) => hideContainerApprovalInShell(shell, support));
  return next.some((shell, index) => shell !== shells[index]) ? next : shells;
};

export function hideContainerApprovalsInShells<
  T extends {
    readonly threads: ReadonlyArray<OrchestrationV2ThreadShell>;
    readonly archivedThreads?: ReadonlyArray<OrchestrationV2ThreadShell>;
  },
>(value: T, support: ContainerApprovalsSupport = "notices"): T {
  if (support === "rows_with_connections") return value;
  const threads = hideInShells(value.threads, support);
  const archivedThreads =
    value.archivedThreads === undefined ? undefined : hideInShells(value.archivedThreads, support);
  if (threads === value.threads && archivedThreads === value.archivedThreads) return value;
  return {
    ...value,
    threads,
    ...(archivedThreads === undefined ? {} : { archivedThreads }),
  };
}

export function hideContainerApprovalsInShellStreamItem(
  item: OrchestrationV2ShellStreamItem,
  support: ContainerApprovalsSupport = "notices",
): OrchestrationV2ShellStreamItem {
  if (support === "rows_with_connections") return item;
  switch (item.kind) {
    case "snapshot": {
      const snapshot = hideContainerApprovalsInShells(item.snapshot, support);
      return snapshot === item.snapshot ? item : { ...item, snapshot };
    }
    case "thread.updated": {
      const thread = hideContainerApprovalInShell(item.thread, support);
      return thread === item.thread ? item : { ...item, thread };
    }
    case "thread.patched":
      return shouldHideShellPendingRequest(item.patch.pendingRuntimeRequest, support)
        ? { ...item, patch: { ...item.patch, pendingRuntimeRequest: null } }
        : item;
    default:
      return item;
  }
}

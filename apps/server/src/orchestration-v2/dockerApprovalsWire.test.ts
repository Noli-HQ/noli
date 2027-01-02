import {
  EnvironmentId,
  EventId,
  NodeId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@noli/contracts/baseSchemas";
import {
  OrchestrationV2TurnItem,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadStreamItem,
} from "@noli/contracts/orchestrationV2";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import {
  CONTAINER_APPROVAL_ANSWERED_NOTICE,
  CONTAINER_APPROVAL_WAITING_NOTICE,
  CONTAINER_CONNECTION_REQUEST_PREFIX,
  hideContainerApprovalsInShells,
  hideContainerApprovalsInShellStreamItem,
  hideContainerApprovalsInThreadStreamItem,
} from "./containerApprovalsWire.ts";
import {
  DOCKER_APPROVAL_ANSWERED_NOTICE,
  DOCKER_APPROVAL_WAITING_NOTICE,
  hideDockerApprovalsInShellStreamItem,
  hideDockerApprovalsInThreadStreamItem,
} from "./dockerApprovalsWire.ts";

const decodeTurnItem = Schema.decodeUnknownSync(OrchestrationV2TurnItem);
const at = DateTime.makeUnsafe("2026-12-01T00:00:00.000Z");
const threadId = ThreadId.make("thread-docker");
const nodeId = NodeId.make("node-docker");
const requestId = RuntimeRequestId.make("request-docker");

const dockerApproval = decodeTurnItem({
  id: TurnItemId.make("item-docker"),
  type: "approval_request",
  threadId,
  runId: null,
  nodeId,
  providerThreadId: null,
  providerTurnId: null,
  nativeItemRef: null,
  parentItemId: null,
  ordinal: 7,
  status: "waiting",
  title: "Docker",
  startedAt: at,
  completedAt: null,
  updatedAt: at,
  requestId,
  requestKind: "docker",
  docker: {
    operation: "container.create",
    resource: "postgres:16",
    breaks: [],
    source: "proxy",
    answers: ["allowOnce", "decline"],
  },
});
const providerApproval = decodeTurnItem({
  ...dockerApproval,
  id: TurnItemId.make("item-command"),
  requestId: RuntimeRequestId.make("request-command"),
  requestKind: "command",
  docker: undefined,
});
const dockerRequest = {
  id: requestId,
  nodeId,
  providerTurnId: null,
  nativeRequestRef: null,
  kind: "docker",
  status: "pending",
  responseCapability: { type: "server" },
  createdAt: at,
  resolvedAt: null,
} as unknown as OrchestrationV2RuntimeRequest;

// What an older client decodes: no Docker literal may reach it anywhere in a frame.
const carriesDocker = (value: unknown) =>
  /"(requestKind|kind)":"docker"|"type":"server"|"docker":/.test(JSON.stringify(value));

describe("Docker approvals for clients without the capability", () => {
  it("turns thread frames into notices and drops Docker runtime requests", () => {
    const projection = {
      runtimeRequests: [dockerRequest],
      turnItems: [dockerApproval, providerApproval],
      visibleTurnItems: [
        {
          position: 0,
          visibility: "local",
          sourceThreadId: threadId,
          sourceItemId: dockerApproval.id,
          item: dockerApproval,
        },
      ],
    } as unknown as OrchestrationV2ThreadProjection;
    const snapshot = hideDockerApprovalsInThreadStreamItem({
      kind: "snapshot",
      snapshotSequence: 3,
      projection,
    });
    if (snapshot?.kind !== "snapshot") throw new Error("expected a snapshot");
    expect(carriesDocker(snapshot)).toBe(false);
    expect(snapshot.projection.runtimeRequests).toEqual([]);
    const [notice, untouched] = snapshot.projection.turnItems;
    expect(notice).toMatchObject({
      id: dockerApproval.id,
      ordinal: 7,
      nodeId,
      type: "system_notice",
      status: "waiting",
      message: DOCKER_APPROVAL_WAITING_NOTICE,
    });
    expect(decodeTurnItem(notice)).toEqual(notice);
    expect(untouched).toBe(providerApproval);
    expect(snapshot.projection.visibleTurnItems[0]?.item).toBe(notice);

    const event = (payload: unknown, type: string): OrchestrationV2ThreadStreamItem =>
      ({
        kind: "event",
        sequence: 4,
        event: { id: EventId.make("event-docker"), threadId, occurredAt: at, type, payload },
      }) as OrchestrationV2ThreadStreamItem;
    expect(
      hideDockerApprovalsInThreadStreamItem(event(dockerRequest, "runtime-request.updated")),
    ).toBeUndefined();
    const answered = hideDockerApprovalsInThreadStreamItem(
      event({ ...dockerApproval, status: "completed", completedAt: at }, "turn-item.updated"),
    );
    expect(carriesDocker(answered)).toBe(false);
    expect(answered).toMatchObject({
      event: {
        payload: {
          type: "system_notice",
          status: "completed",
          message: DOCKER_APPROVAL_ANSWERED_NOTICE,
        },
      },
    });
    const providerEvent = event(providerApproval, "turn-item.updated");
    expect(hideDockerApprovalsInThreadStreamItem(providerEvent)).toBe(providerEvent);
  });

  it("leaves a pending Docker approval off shells", () => {
    const shell = {
      id: threadId,
      pendingRuntimeRequest: { id: requestId, kind: "docker", createdAt: at },
    } as unknown as OrchestrationV2ThreadShell;
    const item: OrchestrationV2ShellStreamItem = {
      kind: "thread.updated",
      sequence: 5,
      location: "active",
      thread: shell,
    };
    expect(hideDockerApprovalsInShellStreamItem(item)).toMatchObject({
      thread: { id: threadId, pendingRuntimeRequest: null },
    });
    const patched = hideDockerApprovalsInShellStreamItem({
      kind: "thread.patched",
      sequence: 6,
      location: "active",
      threadId,
      patch: { pendingRuntimeRequest: shell.pendingRuntimeRequest },
    } as OrchestrationV2ShellStreamItem);
    expect(carriesDocker(patched)).toBe(false);
  });
});

describe("Docker approval asks for clients without their capability", () => {
  const withAsks = decodeTurnItem({
    ...dockerApproval,
    docker: {
      ...(dockerApproval.type === "approval_request" ? dockerApproval.docker : {}),
      asks: [{ rule: "bindMounts", value: "/srv/fixtures" }],
    },
  });
  const frame = (payload: unknown): OrchestrationV2ThreadStreamItem =>
    ({
      kind: "event",
      sequence: 8,
      event: {
        id: EventId.make("event-asks"),
        threadId,
        occurredAt: at,
        type: "turn-item.updated",
        payload,
      },
    }) as OrchestrationV2ThreadStreamItem;

  it("keeps the row and leaves its asks off", () => {
    const shown = hideDockerApprovalsInThreadStreamItem(frame(withAsks), "rows");
    expect(JSON.stringify(shown)).not.toContain('"asks"');
    expect(shown).toMatchObject({
      event: { payload: { type: "approval_request", docker: { resource: "postgres:16" } } },
    });
  });

  it("sends a client that reads them the frame unchanged", () => {
    const item = frame(withAsks);
    expect(hideDockerApprovalsInThreadStreamItem(item, "asks")).toBe(item);
  });
});

describe("Container approvals wire filtering and Docker isolation", () => {
  const containerRequestId = RuntimeRequestId.make("request-container");
  const containerApproval = decodeTurnItem({
    id: TurnItemId.make("item-container"),
    type: "approval_request",
    threadId,
    runId: null,
    nodeId,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 9,
    status: "waiting",
    title: "Container",
    startedAt: at,
    completedAt: null,
    updatedAt: at,
    requestId: containerRequestId,
    requestKind: "container",
    fullAccessOverride: "container_boundary",
    container: {
      _tag: "site",
      host: "api.stripe.com",
      port: 443,
      answers: ["allowThread", "allowProject", "decline"],
    },
  });
  const containerRequest = {
    id: containerRequestId,
    nodeId,
    providerTurnId: null,
    nativeRequestRef: null,
    kind: "container",
    status: "pending",
    responseCapability: { type: "server" },
    createdAt: at,
    resolvedAt: null,
  } as unknown as OrchestrationV2RuntimeRequest;

  const eventFrame = (payload: unknown, type: string): OrchestrationV2ThreadStreamItem =>
    ({
      kind: "event",
      sequence: 11,
      event: { id: EventId.make("event-container"), threadId, occurredAt: at, type, payload },
    }) as OrchestrationV2ThreadStreamItem;

  it("keeps container approvals untouched in DockerApprovalsWire", () => {
    const containerItemFrame = eventFrame(containerApproval, "turn-item.updated");
    const containerReqFrame = eventFrame(containerRequest, "runtime-request.updated");
    expect(hideDockerApprovalsInThreadStreamItem(containerItemFrame, "notices")).toBe(
      containerItemFrame,
    );
    expect(hideDockerApprovalsInThreadStreamItem(containerReqFrame, "notices")).toBe(
      containerReqFrame,
    );
  });

  it("hides container approvals and maps container_boundary override for legacy clients", () => {
    const hiddenItem = hideContainerApprovalsInThreadStreamItem(
      eventFrame(containerApproval, "turn-item.updated"),
      "notices",
    );
    expect(hiddenItem).toMatchObject({
      event: {
        payload: {
          type: "system_notice",
          status: "waiting",
          message: CONTAINER_APPROVAL_WAITING_NOTICE,
        },
      },
    });
    expect(
      hideContainerApprovalsInThreadStreamItem(
        eventFrame(containerRequest, "runtime-request.updated"),
        "notices",
      ),
    ).toBeUndefined();

    const answered = hideContainerApprovalsInThreadStreamItem(
      eventFrame(
        { ...containerApproval, status: "completed", completedAt: at },
        "turn-item.updated",
      ),
      "notices",
    );
    expect(answered).toMatchObject({
      event: {
        payload: {
          type: "system_notice",
          status: "completed",
          message: CONTAINER_APPROVAL_ANSWERED_NOTICE,
        },
      },
    });

    const overrideOnly = decodeTurnItem({
      ...providerApproval,
      fullAccessOverride: "container_boundary",
    });
    const downgraded = hideContainerApprovalsInThreadStreamItem(
      eventFrame(overrideOnly, "turn-item.updated"),
      "notices",
    );
    expect(downgraded).toMatchObject({
      event: {
        payload: {
          type: "approval_request",
          fullAccessOverride: "provider_check",
        },
      },
    });

    const shellItem: OrchestrationV2ShellStreamItem = {
      kind: "thread.updated",
      sequence: 12,
      location: "active",
      thread: {
        id: threadId,
        pendingRuntimeRequest: { id: containerRequestId, kind: "container", createdAt: at },
      } as unknown as OrchestrationV2ThreadShell,
    };
    expect(hideContainerApprovalsInShellStreamItem(shellItem)).toMatchObject({
      thread: { id: threadId, pendingRuntimeRequest: null },
    });

    const capableFrame = eventFrame(containerApproval, "turn-item.updated");
    expect(hideContainerApprovalsInThreadStreamItem(capableFrame, "rows")).toBe(capableFrame);
  });

  it("gates connection container approvals separately across notices, rows, and rows_with_connections", () => {
    const connRequestId = RuntimeRequestId.make(`${CONTAINER_CONNECTION_REQUEST_PREFIX}req-1`);
    const connApproval = decodeTurnItem({
      id: TurnItemId.make("item-conn"),
      type: "approval_request",
      threadId,
      runId: null,
      nodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 12,
      status: "waiting",
      title: "Container connection",
      startedAt: at,
      completedAt: null,
      updatedAt: at,
      requestId: connRequestId,
      requestKind: "container",
      container: {
        _tag: "connection",
        direction: "local",
        targetEnvironmentId: EnvironmentId.make("env-local"),
        targetThreadId: ThreadId.make("thread-target"),
        targetPort: 5432,
        ttlMs: 3_600_000,
        expiresAt: "2027-01-01T01:00:00.000Z",
        answers: ["allowThread", "decline"],
      },
    });
    const connRequest = {
      id: connRequestId,
      nodeId,
      providerTurnId: null,
      nativeRequestRef: null,
      kind: "container",
      status: "pending",
      responseCapability: { type: "server" },
      createdAt: at,
      resolvedAt: null,
    } as unknown as OrchestrationV2RuntimeRequest;

    const connItemFrame = eventFrame(connApproval, "turn-item.updated");
    const connReqFrame = eventFrame(connRequest, "runtime-request.updated");
    const siteShell = {
      id: ThreadId.make("thread-site"),
      pendingRuntimeRequest: { id: containerRequestId, kind: "container", createdAt: at },
    } as unknown as OrchestrationV2ThreadShell;
    const connShell = {
      id: threadId,
      pendingRuntimeRequest: { id: connRequestId, kind: "container", createdAt: at },
    } as unknown as OrchestrationV2ThreadShell;

    // notices: hides both site and connection approvals in thread and shell frames.
    expect(hideContainerApprovalsInThreadStreamItem(connItemFrame, "notices")).toMatchObject({
      event: { payload: { type: "system_notice", message: CONTAINER_APPROVAL_WAITING_NOTICE } },
    });
    expect(hideContainerApprovalsInThreadStreamItem(connReqFrame, "notices")).toBeUndefined();
    expect(
      hideContainerApprovalsInShells({ threads: [siteShell, connShell] }, "notices").threads.map(
        (shell) => shell.pendingRuntimeRequest,
      ),
    ).toEqual([null, null]);

    // rows: keeps site approvals visible, hides connection approvals in thread AND shell frames.
    expect(hideContainerApprovalsInThreadStreamItem(connItemFrame, "rows")).toMatchObject({
      event: { payload: { type: "system_notice", message: CONTAINER_APPROVAL_WAITING_NOTICE } },
    });
    expect(hideContainerApprovalsInThreadStreamItem(connReqFrame, "rows")).toBeUndefined();
    const rowsShells = hideContainerApprovalsInShells({ threads: [siteShell, connShell] }, "rows");
    expect(rowsShells.threads[0]?.pendingRuntimeRequest?.id).toBe(containerRequestId);
    expect(rowsShells.threads[1]?.pendingRuntimeRequest).toBeNull();
    expect(
      hideContainerApprovalsInShellStreamItem(
        { kind: "thread.updated", sequence: 13, location: "active", thread: connShell },
        "rows",
      ),
    ).toMatchObject({ thread: { id: threadId, pendingRuntimeRequest: null } });
    expect(
      hideContainerApprovalsInShellStreamItem(
        {
          kind: "thread.patched",
          sequence: 14,
          location: "active",
          threadId,
          patch: { pendingRuntimeRequest: connShell.pendingRuntimeRequest },
        } as OrchestrationV2ShellStreamItem,
        "rows",
      ),
    ).toMatchObject({ patch: { pendingRuntimeRequest: null } });
    const rowsSiteShellItem: OrchestrationV2ShellStreamItem = {
      kind: "thread.updated",
      sequence: 15,
      location: "active",
      thread: siteShell,
    };
    expect(hideContainerApprovalsInShellStreamItem(rowsSiteShellItem, "rows")).toBe(
      rowsSiteShellItem,
    );

    // rows_with_connections: passes both thread and shell frames through untouched.
    expect(hideContainerApprovalsInThreadStreamItem(connItemFrame, "rows_with_connections")).toBe(
      connItemFrame,
    );
    expect(hideContainerApprovalsInThreadStreamItem(connReqFrame, "rows_with_connections")).toBe(
      connReqFrame,
    );
    const fullShells = { threads: [siteShell, connShell] };
    expect(hideContainerApprovalsInShells(fullShells, "rows_with_connections")).toBe(fullShells);
    const fullConnShellItem: OrchestrationV2ShellStreamItem = {
      kind: "thread.updated",
      sequence: 16,
      location: "active",
      thread: connShell,
    };
    expect(
      hideContainerApprovalsInShellStreamItem(fullConnShellItem, "rows_with_connections"),
    ).toBe(fullConnShellItem);
  });
});

import { ProjectId } from "@noli/contracts/baseSchemas";
import type { ChatAttachment } from "@noli/contracts/chatAttachment";
import type {
  OrchestrationV2ThreadStreamItem as Entry,
  OrchestrationV2TurnItem as Item,
  OrchestrationV2ThreadProjection as Projection,
  OrchestrationV2DomainEvent as Event,
  OrchestrationV2ThreadHistoryPage as Page,
} from "@noli/contracts/orchestrationV2";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import { mcpAppFromToolItem } from "@noli/shared/toolOutput";

function sharedAttachment(file: ChatAttachment): ChatAttachment {
  if (!("source" in file)) return file;
  const { source: _source, ...publicFile } = file;
  return publicFile;
}
const providerInstanceId = ProviderInstanceId.make("shared");
const modelSelection = { instanceId: providerInstanceId, model: "shared" };

const sharedThread = (t: Projection["thread"]): Projection["thread"] => ({
  id: t.id,
  createdBy: t.createdBy,
  creationSource: t.creationSource,
  projectId: ProjectId.make("shared"),
  title: t.title,
  providerInstanceId,
  modelSelection,
  runtimeMode: t.runtimeMode,
  interactionMode: t.interactionMode,
  branch: null,
  worktreePath: null,
  activeProviderThreadId: null,
  lineage: { parentThreadId: null, rootThreadId: t.id, relationshipToParent: null },
  forkedFrom: null,
  createdAt: t.createdAt,
  updatedAt: t.updatedAt,
  archivedAt: t.archivedAt,
  deletedAt: t.deletedAt,
  settledAt: null,
  settledOverride: null,
  lastVisitedAt: null,
  guestShare: t.guestShare
    ? {
        id: t.guestShare.id,
        host: "self",
        createdAt: t.guestShare.createdAt,
        expiresAt: t.guestShare.expiresAt,
        guestName: t.guestShare.guestName,
        messages: t.guestShare.messages,
      }
    : null,
});
const run = (r: Projection["runs"][number]): Projection["runs"][number] => ({
  id: r.id,
  threadId: r.threadId,
  ordinal: r.ordinal,
  providerInstanceId,
  modelSelection,
  providerThreadId: null,
  userMessageId: r.userMessageId,
  rootNodeId: r.rootNodeId,
  activeAttemptId: null,
  status: r.status,
  requestedAt: r.requestedAt,
  startedAt: r.startedAt,
  completedAt: r.completedAt,
  checkpointId: r.checkpointId,
  contextHandoffId: null,
});
const message = (m: Projection["messages"][number]): Projection["messages"][number] => ({
  id: m.id,
  threadId: m.threadId,
  runId: m.runId,
  nodeId: m.nodeId,
  role: m.role,
  text: m.text,
  createdBy: m.createdBy,
  creationSource: m.creationSource,
  attachments: m.attachments?.map(sharedAttachment),
  streaming: m.streaming,
  createdAt: m.createdAt,
  updatedAt: m.updatedAt,
  ...(m.context?.guest ? { context: { version: 1, records: [], guest: m.context.guest } } : {}),
});
const subagent = (s: Projection["subagents"][number]): Projection["subagents"][number] => ({
  id: s.id,
  threadId: s.threadId,
  runId: s.runId,
  parentNodeId: s.parentNodeId,
  origin: s.origin,
  createdBy: s.createdBy,
  driver: s.driver,
  providerInstanceId,
  providerThreadId: null,
  childThreadId: null,
  nativeTaskRef: null,
  prompt: s.prompt,
  ...(s.promptOmitted ? { promptOmitted: true } : {}),
  ...(s.resultOmitted ? { resultOmitted: true } : {}),
  title: s.title,
  model: s.model,
  status: s.status,
  progress: s.progress,
  result: s.result,
  startedAt: s.startedAt,
  completedAt: s.completedAt,
  updatedAt: s.updatedAt,
});

export function sharedItem(item: Item): Item {
  const base = {
    id: item.id,
    threadId: item.threadId,
    runId: item.runId,
    nodeId: item.nodeId,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: item.parentItemId,
    ordinal: item.ordinal,
    status: item.status,
    title: item.title,
    startedAt: item.startedAt,
    completedAt: item.completedAt,
    updatedAt: item.updatedAt,
  };
  const notice = (text: string): Item => ({ ...base, type: "system_notice", message: text });
  switch (item.type) {
    case "approval_request":
    case "secret_request":
    case "link_request":
    case "handoff_request":
    case "feedback_request":
      return notice("Owner action");
    case "thread_created":
    case "handoff":
    case "fork":
      return notice(item.title ?? "Thread");
    case "system_notice":
      return notice(item.message);
    case "dynamic_tool":
      return mcpAppFromToolItem(item)
        ? notice(item.toolName ?? "App")
        : {
            ...base,
            type: item.type,
            toolName: item.toolName,
            input: item.input,
            output: item.output,
            outputOmitted: item.outputOmitted,
            viewedImagePath: item.viewedImagePath,
          };
    case "error": {
      const { verificationUrl: _url, ...failure } = item.failure;
      return { ...base, type: item.type, failure };
    }
    case "user_message":
      return {
        ...base,
        type: item.type,
        messageId: item.messageId,
        createdBy: item.createdBy,
        creationSource: item.creationSource,
        text: item.text,
        ...(item.textOmitted ? { textOmitted: item.textOmitted } : {}),
        attachments: item.attachments?.map(sharedAttachment),
        inputIntent: item.inputIntent,
        ...(item.context?.guest
          ? { context: { version: 1, records: [], guest: item.context.guest } }
          : {}),
      };
    case "subagent":
      return {
        ...base,
        type: item.type,
        driver: item.driver,
        providerInstanceId,
        childThreadId: null,
        origin: item.origin,
        subagentId: item.subagentId,
        prompt: item.prompt,
        ...(item.promptOmitted ? { promptOmitted: true } : {}),
        ...(item.resultOmitted ? { resultOmitted: true } : {}),
        progress: item.progress,
        result: item.result,
      };
    case "assistant_message":
      return { ...item, ...base, attachments: item.attachments?.map(sharedAttachment) };
    case "notification":
      return {
        ...item,
        ...base,
        source: "childThreadId" in item.source ? { kind: "subagent" } : item.source,
      };
    case "user_input_request": {
      const answer = item.questionAnswer;
      return {
        ...item,
        ...base,
        ...(answer
          ? {
              questionAnswer: {
                ...answer,
                attachmentsByQuestionId: Object.fromEntries(
                  Object.entries(answer.attachmentsByQuestionId).map(([id, files]) => [
                    id,
                    files.map(({ source: _source, ...attachment }) => attachment),
                  ]),
                ),
              },
            }
          : {}),
      };
    }
    case "reasoning":
    case "proposed_plan":
    case "todo_list":
    case "file_change":
    case "command_execution":
    case "file_search":
    case "web_search":
    case "checkpoint":
    case "run_interrupt_request":
    case "run_interrupt_result":
    case "compaction":
      return { ...item, ...base };
  }
}
const row = (r: Page["items"][number]) => ({ ...r, item: sharedItem(r.item) });
export const sharedHistory = (page: Page): Page => ({
  ...page,
  items: page.items.map(row),
  ...(page.messages ? { messages: page.messages.map(message) } : {}),
  ...(page.subagents ? { subagents: page.subagents.map(subagent) } : {}),
});
export function sharedProjection(p: Projection): Projection {
  return {
    thread: sharedThread(p.thread),
    runs: p.runs.map(run),
    attempts: [],
    nodes: [],
    subagents: p.subagents.map(subagent),
    providerSessions: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    messages: p.messages.map(message),
    plans: p.plans,
    turnItems: p.turnItems.map(sharedItem),
    checkpointScopes: [],
    checkpoints: p.checkpoints,
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems: p.visibleTurnItems.map(row),
    updatedAt: p.updatedAt,
  };
}
function sharedEvent(e: Event): Event | null {
  const base = {
    id: e.id,
    threadId: e.threadId,
    occurredAt: e.occurredAt,
    runId: e.runId,
    nodeId: e.nodeId,
  };
  switch (e.type) {
    case "thread.guest-share-updated":
    case "thread.metadata-updated":
      return { ...base, type: e.type, payload: sharedThread(e.payload) };
    case "run.created":
    case "run.updated":
      return { ...base, type: e.type, payload: run(e.payload) };
    case "message.updated":
      return { ...base, type: e.type, payload: message(e.payload) };
    case "turn-item.updated":
      return { ...base, type: e.type, payload: sharedItem(e.payload) };
    case "subagent.updated":
      return { ...base, type: e.type, payload: subagent(e.payload) };
    case "checkpoint.captured":
    case "plan.updated":
      return { ...e, providerInstanceId };
    default:
      return null;
  }
}
export function belongsToShare(entry: Entry, share: string) {
  if (entry.kind === "snapshot") return entry.projection.thread.guestShare?.id === share;
  if (entry.kind !== "event") return true;
  switch (entry.event.type) {
    case "thread.archived":
    case "thread.deleted":
      return false;
    case "thread.guest-share-updated":
    case "thread.metadata-updated":
      return entry.event.payload.guestShare?.id === share;
    default:
      return true;
  }
}
export function sharedEntry(entry: Entry): Entry | null {
  if (entry.kind === "snapshot")
    return { ...entry, projection: sharedProjection(entry.projection) };
  if (entry.kind === "event") {
    const event = sharedEvent(entry.event);
    return event ? { ...entry, event } : null;
  }
  return entry.kind === "unknown-event" ? null : entry;
}

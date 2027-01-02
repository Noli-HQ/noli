import * as NodeOS from "node:os";
import * as Path from "effect/Path";
import type { FriendAssetRequest } from "@noli/contracts/friends";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2TurnItem,
} from "@noli/contracts/orchestrationV2";
import {
  toolOutputImages,
  htmlRenderFromToolItem,
  MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH,
} from "@noli/shared/toolOutput";
import { markdownDestinationHostPath } from "@noli/shared/markdownLinks";
import { mediaMimeTypeFromExtension, audioMimeTypeFromExtension } from "@noli/shared/mediaPreview";
import { isNetworkPath } from "@noli/shared/path";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import {
  resolveAttachmentPath,
  parseThreadSegmentFromAttachmentId,
  toSafeThreadAttachmentSegment,
  resolveAttachmentPathById,
  threadHtmlRenderAttachmentIds,
} from "../attachmentStore.ts";
import { guestHostImageType, matchesImageSignature } from "../guest/guestAttachments.ts";
import * as ServerConfig from "../config.ts";
import * as ContainerTarget from "../containers/ContainerTarget.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectService from "../project/ProjectService.ts";
import { failure } from "./FriendStore.ts";

function audioOrVideo(extension: string) {
  const type = audioMimeTypeFromExtension(extension) ?? mediaMimeTypeFromExtension(extension);
  return type?.startsWith("video/") || type?.startsWith("audio/") ? type : null;
}
const maxBytes = 100 * 1024 * 1024;
export function below(path: Path.Path, root: string, file: string) {
  const relative = path.relative(root, file);
  return (
    relative !== "" &&
    relative !== ".." &&
    !relative.startsWith(".." + path.sep) &&
    !path.isAbsolute(relative)
  );
}
export function stepNamesFile(step: OrchestrationV2TurnItem, file: string) {
  if (step.type === "dynamic_tool") {
    if (step.viewedImagePath === file || step.input === file) return true;
    if (typeof step.input !== "object" || !step.input) return false;
    return Object.values(step.input).includes(file);
  }
  if (step.type !== "command_execution") return false;
  return step.input.split(/[\s"'`;&|<>()=]+/u).includes(file);
}
export function ownsAttachment(threadId: string, id: string) {
  const segment = toSafeThreadAttachmentSegment(threadId);
  return !!segment && parseThreadSegmentFromAttachmentId(id) === segment;
}
export const readAsset = Effect.fn("Friends.readAsset")(function* (
  thread: OrchestrationV2AppThread,
  visible: OrchestrationV2TurnItem,
  input: typeof FriendAssetRequest.Type,
) {
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const item = yield* orchestrator.getTurnItem({ threadId: visible.threadId, itemId: visible.id });
  if (!item || item.id !== input.itemId) return yield* failure("changed");
  let root = attachmentsDir;
  let file: string | null = null;
  let mimeType = "application/octet-stream";
  if (input.kind === "attachment") {
    const files =
      item.type === "user_message" || item.type === "assistant_message"
        ? item.attachments
        : item.type === "user_input_request" && item.questionAnswer
          ? Object.values(item.questionAnswer.attachmentsByQuestionId).flat()
          : [];
    const match = files?.find((a) => a.id === input.source);
    if (!match || !ownsAttachment(item.threadId, match.id)) return yield* failure("invalid");
    file = resolveAttachmentPath({ attachmentsDir, attachment: match });
    mimeType =
      match.type === "image"
        ? match.mimeType
        : (audioOrVideo(path.extname(match.name)) ?? mimeType);
  } else if (input.kind === "visual" && item.type === "dynamic_tool") {
    const [id] = threadHtmlRenderAttachmentIds(item.threadId, [item]);
    if (!id || htmlRenderFromToolItem(item)?.attachmentId !== id) return yield* failure("invalid");
    file = resolveAttachmentPathById({ attachmentsDir, attachmentId: id });
    mimeType = "text/html";
  } else if (input.kind === "tool" && item.type === "dynamic_tool") {
    const image = toolOutputImages(item.output)[Number(input.source)];
    if (!image?.data || image.data.length > MAX_TOOL_OUTPUT_IMAGE_BASE64_LENGTH)
      return yield* failure("invalid");
    const bytes = Buffer.from(image.data, "base64");
    if (!matchesImageSignature(image.mimeType, bytes)) return yield* failure("invalid");
    return Stream.range(0, Math.ceil(bytes.length / 65536) - 1).pipe(
      Stream.map((i) =>
        JSON.stringify({
          mimeType: image.mimeType,
          data: bytes.toString("base64", i * 65536, (i + 1) * 65536),
        }),
      ),
    );
  } else if (input.kind === "viewed" || input.kind === "reply") {
    let source =
      item.type === "dynamic_tool" && input.kind === "viewed" ? item.viewedImagePath : null;
    if (input.kind === "reply" && item.type === "assistant_message") {
      const { chatMarkdownImageSources } = yield* Effect.promise(
        () => import("@noli/shared/markdownPipeline"),
      );
      if (!chatMarkdownImageSources(item.text).includes(input.source))
        return yield* failure("invalid");
      source = markdownDestinationHostPath(input.source);
    }
    if (!source || isNetworkPath(source) || /^[a-z]+:\/\//i.test(source))
      return yield* failure("invalid");
    // The caller resolved the entry through the shared fork's visible timeline.
    const origin =
      item.threadId === thread.id
        ? thread
        : (yield* orchestrator.getThreadRecords(item.threadId, [])).thread;
    const containerTarget = yield* Effect.serviceOption(ContainerTarget.ContainerTarget);
    let cwd: string | null | undefined;
    if (Option.isSome(containerTarget)) {
      const workspace = yield* containerTarget.value
        .resolveThreadWorkspace({
          threadId: origin.id,
          allowPending: true,
          initialThread: {
            id: origin.id,
            projectId: origin.projectId,
            worktreePath: origin.worktreePath,
            deletedAt: origin.deletedAt,
            executionTarget: origin.executionTarget,
            lineage: origin.lineage,
          },
        })
        .pipe(Effect.option);
      if (Option.isNone(workspace) || workspace.value.kind !== "host") {
        return yield* failure("invalid");
      }
      cwd = workspace.value.path;
    } else {
      if (origin.executionTarget === "container") return yield* failure("invalid");
      const project = yield* (yield* ProjectService.ProjectService).getById(origin.projectId);
      cwd = origin.worktreePath ?? Option.getOrNull(project)?.workspaceRoot;
    }
    if (!cwd || isNetworkPath(cwd)) return yield* failure("invalid");
    root = cwd;
    file = path.resolve(root, source);
    const type =
      guestHostImageType(file) ??
      (input.kind === "reply" ? audioOrVideo(path.extname(file)) : null);
    if (!type) return yield* failure("invalid");
    mimeType = type;
  }
  if (!file) return yield* failure("invalid");
  const canonical = yield* fs.realPath(file);
  const attachmentRoot = yield* fs.realPath(attachmentsDir).pipe(Effect.orElseSucceed(() => null));
  if (attachmentRoot && below(path, attachmentRoot, canonical)) {
    const id = path.basename(canonical, path.extname(canonical));
    if (path.dirname(canonical) !== attachmentRoot || !ownsAttachment(item.threadId, id))
      return yield* failure("invalid");
  } else if (root === attachmentsDir) return yield* failure("invalid");
  else if (!below(path, yield* fs.realPath(root), canonical)) {
    if (!item.runId || !below(path, yield* fs.realPath(NodeOS.tmpdir()), canonical))
      return yield* failure("invalid");
    const { turnItems } = yield* orchestrator.getThreadRecords(item.threadId, ["turnItems"], {
      runIds: [item.runId],
      turnItemTypes: ["command_execution", "dynamic_tool"],
    });
    if (!turnItems.some((step) => step.runId === item.runId && stepNamesFile(step, file)))
      return yield* failure("invalid");
  }
  const stat = yield* fs.stat(canonical);
  if (stat.type !== "File" || stat.size <= 0 || stat.size > maxBytes)
    return yield* failure("invalid");
  const type = mimeType;
  let total = 0;
  return fs.stream(canonical, { chunkSize: 65536 }).pipe(
    Stream.mapEffect((chunk) => {
      if (total === 0 && type.startsWith("image/") && !matchesImageSignature(type, chunk))
        return Effect.fail(failure("invalid"));
      total += chunk.length;
      if (total > maxBytes) return Effect.fail(failure("invalid"));
      return Effect.succeed(
        JSON.stringify({ mimeType: type, data: Buffer.from(chunk).toString("base64") }),
      );
    }),
  );
});

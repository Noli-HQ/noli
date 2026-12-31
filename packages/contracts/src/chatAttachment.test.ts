import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  AgentChatFileAttachment,
  ChatAttachment,
  ChatFileAttachment,
  ChatImageAttachment,
  getProviderAttachmentLimitError,
  PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
} from "./chatAttachment.ts";
import { FriendSuggestion } from "./friends.ts";

const decodeAttachment = Schema.decodeUnknownEffect(ChatAttachment);
const encodeAttachment = Schema.encodeEffect(ChatAttachment);
const decodeFile = Schema.decodeUnknownEffect(ChatFileAttachment);
const decodeAgentFile = Schema.decodeUnknownEffect(AgentChatFileAttachment);
const decodeImage = Schema.decodeUnknownEffect(ChatImageAttachment);
const decodeFriendSuggestion = Schema.decodeUnknownEffect(FriendSuggestion);

it.effect("tolerates attachment types from newer builds", () =>
  Effect.gen(function* () {
    const attachment = yield* decodeAttachment({
      type: "somethingnew",
      id: "thread-1-00000000-0000-4000-8000-000000000003-glb",
      name: "scene.glb",
      mimeType: "model/gltf-binary",
      sizeBytes: 12,
    });
    assert.strictEqual(attachment.type, "somethingnew");
  }),
);

it.effect("writes a file past the usual cap in a form older readers accept", () =>
  Effect.gen(function* () {
    const sizeBytes = 300 * 1024 * 1024;
    const file = {
      type: "file" as const,
      id: "thread-1-00000000-0000-4000-8000-000000000004-mp4",
      name: "recording.mp4",
      mimeType: "video/mp4",
      sizeBytes,
    };
    const wire = yield* encodeAttachment(file);
    // Older readers reject the whole thread when `sizeBytes` is past the cap they know.
    assert.deepStrictEqual(wire, {
      ...file,
      sizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES,
      fullSizeBytes: sizeBytes,
    });
    assert.deepStrictEqual(yield* decodeAttachment(wire), file);
  }),
);

it.effect("enforces 2 GiB direct file boundaries and keeps image, agent, and Friends caps", () =>
  Effect.gen(function* () {
    const baseFile = {
      type: "file" as const,
      id: "thread-1-00000000-0000-4000-8000-000000000005-bin",
      name: "archive.bin",
      mimeType: "application/octet-stream",
    };
    for (const sizeBytes of [
      PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES - 1,
      PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
    ]) {
      const encoded = yield* encodeAttachment({ ...baseFile, sizeBytes });
      assert.deepStrictEqual(yield* decodeFile(encoded), { ...baseFile, sizeBytes });
    }
    const overDirect = yield* decodeFile({
      ...baseFile,
      sizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES,
      fullSizeBytes: PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES + 1,
    }).pipe(Effect.result);
    assert.strictEqual(overDirect._tag, "Failure");

    // Agent-prepared files remain capped at 50 MiB.
    assert.strictEqual(
      (yield* decodeAgentFile({
        ...baseFile,
        sizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1,
      }).pipe(Effect.result))._tag,
      "Failure",
    );

    // Image attachments remain capped at 10 MiB each and 80 MiB total.
    assert.strictEqual(
      (yield* decodeImage({
        type: "image",
        id: "thread-1-00000000-0000-4000-8000-000000000006-png",
        name: "big.png",
        mimeType: "image/png",
        sizeBytes: PROVIDER_SEND_TURN_MAX_IMAGE_BYTES + 1,
      }).pipe(Effect.result))._tag,
      "Failure",
    );
    const eightMaxImages = Array.from({ length: 8 }, () => ({
      type: "image" as const,
      mimeType: "image/png",
      sizeBytes: PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
    }));
    assert.strictEqual(getProviderAttachmentLimitError(eightMaxImages), undefined);
    assert.isDefined(
      getProviderAttachmentLimitError([
        ...eightMaxImages,
        { type: "image", mimeType: "image/png", sizeBytes: 1 },
      ]),
    );

    // Friends suggestions remain capped at 4 files.
    const validFile = { name: "note.txt", mimeType: "text/plain", data: "aGVsbG8=" };
    assert.strictEqual(
      (yield* decodeFriendSuggestion({
        id: "00000000-0000-4000-8000-000000000007",
        text: "hello",
        files: Array.from({ length: 5 }, () => validFile),
      }).pipe(Effect.result))._tag,
      "Failure",
    );
  }),
);

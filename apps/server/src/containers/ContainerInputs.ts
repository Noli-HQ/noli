// oxlint-disable effecttsgo/node-builtin-import -- copies host attachment files safely into a thread's read-only `/noli/inputs` directory.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerOperationError } from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ContainerPaths from "./ContainerPaths.ts";
import { CONTAINER_INPUTS_DIR } from "./overlayTargets.ts";

const MAX_INPUT_ATTACHMENT_BYTES = 64 * 1024 * 1024;

export interface StagedContainerInput {
  readonly hostPath: string;
  readonly containerPath: string;
  readonly fileName: string;
  readonly sizeBytes: number;
}

const sanitizeAttachmentName = (rawName: string): string => {
  const base = NodePath.basename(rawName).replace(/[^A-Za-z0-9._-]+/g, "_");
  const trimmed = base.replace(/^\.+/, "").slice(0, 96);
  return trimmed.length > 0 ? trimmed : "attachment";
};

export class ContainerInputs extends Context.Service<
  ContainerInputs,
  {
    /** Ensures `<stateDir>/containers/inputs/<slug>` exists so `/noli/inputs:ro` always mounts. */
    readonly ensureInputsDir: (
      threadId: ThreadId,
    ) => Effect.Effect<string, ContainerOperationError>;
    /**
     * Copies a host attachment regular file into `<stateDir>/containers/inputs/<slug>` and
     * returns its immutable `/noli/inputs/...` container path (Server v2 §8.4).
     */
    readonly stageHostAttachment: (input: {
      readonly threadId: ThreadId;
      readonly hostFilePath: string;
      readonly preferredName?: string | undefined;
    }) => Effect.Effect<StagedContainerInput, ContainerOperationError>;
    /** Deletes the thread's staged inputs directory when the thread is removed. */
    readonly removeThreadInputs: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerInputs") {}

const make = Effect.gen(function* () {
  const paths = yield* ContainerPaths.ContainerPaths;

  const ensureInputsDir = Effect.fn("ContainerInputs.ensureInputsDir")(function* (
    threadId: ThreadId,
  ) {
    const dir = ContainerPaths.inputsDirFor(paths.stateDir, threadId);
    const legacyDir = ContainerPaths.legacyThreadMetadataPaths(paths.stateDir, threadId).inputsDir;
    yield* Effect.tryPromise({
      try: async () => {
        await NodeFSP.mkdir(dir, { recursive: true, mode: 0o755 });
        // Carry forward pre-M4 staged attachments so recreated containers keep reading them.
        if (legacyDir !== dir) {
          const entries = await NodeFSP.readdir(legacyDir, { withFileTypes: true }).catch(() => []);
          for (const entry of entries) {
            if (!entry.isFile() || entry.isSymbolicLink()) continue;
            const src = NodePath.join(legacyDir, entry.name);
            const dst = NodePath.join(dir, entry.name);
            const exists = await NodeFSP.lstat(dst)
              .then(() => true)
              .catch(() => false);
            if (exists) continue;
            const bytes = await NodeFSP.readFile(src);
            const tmp = `${dst}.tmp.${process.pid}.${NodeCrypto.randomBytes(4).toString("hex")}`;
            await NodeFSP.writeFile(tmp, bytes, { mode: 0o444 });
            await NodeFSP.chmod(tmp, 0o444);
            await NodeFSP.rename(tmp, dst);
          }
        }
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "ensureInputsDir",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
    return dir;
  });

  const stageHostAttachment = Effect.fn("ContainerInputs.stageHostAttachment")(function* (input: {
    readonly threadId: ThreadId;
    readonly hostFilePath: string;
    readonly preferredName?: string | undefined;
  }) {
    const dir = yield* ensureInputsDir(input.threadId);
    return yield* Effect.tryPromise({
      try: async () => {
        const st = await NodeFSP.lstat(input.hostFilePath);
        if (st.isSymbolicLink() || !st.isFile()) {
          throw new Error("Only regular host files may be staged into /noli/inputs.");
        }
        if (st.size > MAX_INPUT_ATTACHMENT_BYTES) {
          throw new Error(`Attachment exceeds ${MAX_INPUT_ATTACHMENT_BYTES} byte limit.`);
        }
        const safeName = sanitizeAttachmentName(input.preferredName ?? input.hostFilePath);
        const bytes = await NodeFSP.readFile(input.hostFilePath);
        const digest = NodeCrypto.createHash("sha256").update(bytes).digest("hex").slice(0, 12);
        const fileName = `${digest}-${safeName}`;
        const destPath = NodePath.join(dir, fileName);
        const tmpPath = `${destPath}.tmp.${process.pid}.${NodeCrypto.randomBytes(4).toString("hex")}`;
        await NodeFSP.writeFile(tmpPath, bytes, { mode: 0o444 });
        await NodeFSP.chmod(tmpPath, 0o444);
        await NodeFSP.rename(tmpPath, destPath);
        return {
          hostPath: destPath,
          containerPath: `${CONTAINER_INPUTS_DIR}/${fileName}`,
          fileName,
          sizeBytes: bytes.length,
        } satisfies StagedContainerInput;
      },
      catch: (cause) =>
        new ContainerOperationError({
          operation: "stageHostAttachment",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const removeThreadInputs = Effect.fn("ContainerInputs.removeThreadInputs")(function* (
    threadId: ThreadId,
  ) {
    const dir = ContainerPaths.inputsDirFor(paths.stateDir, threadId);
    const legacyDir = ContainerPaths.legacyThreadMetadataPaths(paths.stateDir, threadId).inputsDir;
    yield* Effect.promise(() =>
      Promise.all([
        NodeFSP.rm(dir, { recursive: true, force: true }).catch(() => {}),
        NodeFSP.rm(legacyDir, { recursive: true, force: true }).catch(() => {}),
      ]),
    );
  });

  return ContainerInputs.of({
    ensureInputsDir,
    stageHostAttachment,
    removeThreadInputs,
  });
});

export const layer = Layer.effect(ContainerInputs, make);

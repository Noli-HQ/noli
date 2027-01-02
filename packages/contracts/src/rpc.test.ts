import { describe, expect, it } from "vite-plus/test";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";

import { AssetCreateUrlResult, AttachmentCreateUploadUrlResult } from "./assets.ts";
import { ContainerEngineStatus, ContainerGrantEditorInput } from "./containers.ts";
import { ORCHESTRATION_V2_WS_METHODS } from "./orchestrationV2.ts";
import { WS_METHODS, WsRpcGroup } from "./rpc.ts";

const decodeContainerEngineStatus = Schema.decodeUnknownExit(ContainerEngineStatus);
const decodeContainerGrantEditorInput = Schema.decodeUnknownExit(ContainerGrantEditorInput);

describe("WebSocket RPC contracts", () => {
  it("only accepts asset and upload URLs on their own server routes", () => {
    const decodeAsset = Schema.decodeUnknownExit(AssetCreateUrlResult);
    const decodeUpload = Schema.decodeUnknownExit(AttachmentCreateUploadUrlResult);
    const expiresAt = 10_000;

    expect(
      Exit.isSuccess(
        decodeAsset({ relativeUrl: "/api/assets/token.sig/my%20file.png", expiresAt }),
      ),
    ).toBe(true);
    expect(
      Exit.isSuccess(
        decodeUpload({
          relativeUrl: "/api/attachments/upload/token.sig",
          expiresAt,
          attachmentId: "attachment",
        }),
      ),
    ).toBe(true);

    for (const relativeUrl of [
      "data:text/plain,hello",
      "file:///tmp/document",
      "https://other.example/document",
      "//other.example/document",
      "/api/assets/token/../../../other",
    ]) {
      expect(Exit.isFailure(decodeAsset({ relativeUrl, expiresAt }))).toBe(true);
      expect(
        Exit.isFailure(decodeUpload({ relativeUrl, expiresAt, attachmentId: "attachment" })),
      ).toBe(true);
    }
  });

  it("rejects server-internal commands sent to dispatchCommand", () => {
    const dispatchCommand = WsRpcGroup.requests.get(ORCHESTRATION_V2_WS_METHODS.dispatchCommand);
    if (dispatchCommand === undefined) throw new Error("dispatchCommand is not registered");
    const decode = Schema.decodeUnknownExit(dispatchCommand.payloadSchema);

    expect(
      Exit.isFailure(
        decode({
          type: "checkpoint.rollback.fail",
          commandId: "forged-rollback-failure",
          threadId: "thread-1",
          requestId: "rollback-1",
          message: "Forged failure.",
        }),
      ),
    ).toBe(true);
    expect(
      Exit.isSuccess(
        decode({
          type: "checkpoint.rollback",
          commandId: "rollback-1",
          threadId: "thread-1",
          scopeId: "scope-1",
          checkpointId: "checkpoint-1",
        }),
      ),
    ).toBe(true);
  });

  it("lets the server pick a new worktree's folder", () => {
    const createWorktree = WsRpcGroup.requests.get(WS_METHODS.vcsCreateWorktree);
    if (createWorktree === undefined) throw new Error("vcs.createWorktree is not registered");
    const decode = Schema.decodeUnknownExit(createWorktree.payloadSchema);
    const request = { cwd: "/repo", refName: "main", newRefName: "feature/x" };

    expect(Exit.isSuccess(decode({ ...request, path: null }))).toBe(true);
    expect(Exit.isFailure(decode({ ...request, path: "/repo/.git/hooks" }))).toBe(true);
  });

  it("registers flat container editor RPCs and preserves backward-compatible ContainerEngineStatus decoding", () => {
    expect(
      Exit.isSuccess(
        decodeContainerEngineStatus({
          status: "ready",
          product: "desktop",
          endpoint: "/var/run/docker.sock",
          checkedAt: "2027-01-01T00:00:00.000Z",
        }),
      ),
    ).toBe(true);
    expect(
      Exit.isSuccess(
        decodeContainerEngineStatus({
          status: "ready",
          product: "podman",
          endpoint: "/run/user/1000/podman/podman.sock",
          engineFamily: "podman",
          rootless: true,
          selinuxEnforcing: true,
          supportedWorkspaceModes: ["volume"],
          checkedAt: "2027-01-01T00:00:00.000Z",
        }),
      ),
    ).toBe(true);

    const grantRpc = WsRpcGroup.requests.get(WS_METHODS.containerGrantEditor);
    const renewRpc = WsRpcGroup.requests.get(WS_METHODS.containerRenewEditor);
    const revokeRpc = WsRpcGroup.requests.get(WS_METHODS.containerRevokeEditor);
    const statusRpc = WsRpcGroup.requests.get(WS_METHODS.containerEditorStatus);
    const subscribeRpc = WsRpcGroup.requests.get(WS_METHODS.subscribeContainerEditor);
    expect(grantRpc).toBeDefined();
    expect(renewRpc).toBeDefined();
    expect(revokeRpc).toBeDefined();
    expect(statusRpc).toBeDefined();
    expect(subscribeRpc).toBeDefined();

    const validGrant: unknown = {
      commandId: "cmd-ed-1",
      threadId: "t-1",
      editor: "vscode",
      trustContainer: true,
      manageSshConfig: true,
    };
    const invalidGrant: unknown = {
      commandId: "cmd-ed-2",
      threadId: "t-1",
      editor: "zed",
      trustContainer: true,
    };
    expect(Exit.isSuccess(decodeContainerGrantEditorInput(validGrant))).toBe(true);
    expect(Exit.isFailure(decodeContainerGrantEditorInput(invalidGrant))).toBe(true);
  });
});

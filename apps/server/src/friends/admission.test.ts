import { assert, it } from "@effect/vitest";
import { readerCredential, joinLimiter, roomForRequest } from "./admission.ts";
import { canManage } from "./FriendStore.ts";
import { publicAnswers, terminalStatus } from "./FriendRelay.ts";
import { ownsAttachment } from "./assets.ts";
import { createDeterministicAttachmentId } from "../attachmentStore.ts";

it("limits requests per source and per friend and accepts a credential only on the reader routes", () => {
  const admit = joinLimiter();
  for (let n = 0; n < 5; n++) assert.isTrue(admit("one", 0));
  assert.isFalse(admit("one", 59999));
  assert.isTrue(admit("two", 0));
  assert.isTrue(admit("one", 60000));
  const token = "f".repeat(64);
  assert.equal(readerCredential("/thread", "GET", "Bearer " + token), token);
  assert.isNull(readerCredential("/thread", "GET", undefined));
  assert.isNull(readerCredential("/api", "GET", "Bearer " + token));
  assert.isNull(readerCredential("/suggest", "GET", "Bearer " + token));
  assert.isFalse(
    roomForRequest(
      Array.from({ length: 4 }, () => ({ route: "/thread" })),
      "/thread",
    ),
  );
  assert.isFalse(roomForRequest([{ route: "/suggest" }], "/suggest"));
  assert.isFalse(
    roomForRequest(
      Array.from({ length: 16 }, () => ({ route: "/item" })),
      "/list",
    ),
  );
});

it("requires a human manager and a current full-control grant on Mesh", () => {
  const session = {
    subject: "owner",
    scopes: ["orchestration:operate", "settings:write", "access:write"],
  } as const;
  assert.isTrue(canManage(session));
  for (const subject of ["mcp-client", "mcp-approval:control", "mcp-approval:peer-link:control"])
    assert.isFalse(canManage({ ...session, subject }));
  const peer = { controllerId: "c".repeat(64), role: "control", generation: "one" };
  assert.isTrue(canManage({ ...session, meshController: peer }));
  assert.isFalse(canManage({ ...session, meshController: { ...peer, role: "chat" } }));
  assert.isFalse(canManage({ ...session, meshController: { ...peer, generation: "" } }));
});

it("keeps a connection on transient failures and only consumes a pending invitation", () => {
  assert.isFalse(publicAnswers([]));
  assert.isFalse(publicAnswers([{ address: "127.0.0.1" }]));
  assert.isFalse(publicAnswers([{ address: "8.8.8.8" }, { address: "::1" }]));
  assert.isNull(terminalStatus("joining", "offline"));
  assert.isNull(terminalStatus("online", "invalid"));
  assert.isNull(terminalStatus("offline", "used"));
  assert.equal(terminalStatus("joining", "used"), "used");
  assert.equal(terminalStatus("online", "removed"), "removed");
});

it("resolves a fork's attachments against the thread that contributed the row", () => {
  const id = createDeterministicAttachmentId("source", "image")!;
  assert.isTrue(ownsAttachment("source", id));
  assert.isFalse(ownsAttachment("fork", id));
  assert.isFalse(ownsAttachment("source", "../" + id));
});

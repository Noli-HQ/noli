// oxlint-disable effecttsgo/global-timers -- The Node socket client owns its response deadline and clears it on every completion path.
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect stat follows symlinks; IPC ownership validation requires lstat.
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";

import {
  DesktopAppActivationResponse,
  type DesktopAppActivationRequest,
} from "@noli/contracts/desktopAppActivation";
import {
  MACOS_SOCKET_RECLAIM_INTERVAL_MS,
  type DesktopAppControlAddress,
} from "@noli/shared/desktopAppControl";
import * as Schema from "effect/Schema";
const CLI_RESPONSE_TIMEOUT_MS = 17_000;
const SOCKET_RETRY_MS = 200;
const MAX_RESPONSE_BYTES = 64 * 1024;
const isDesktopAppActivationResponse = Schema.is(DesktopAppActivationResponse);

export async function sendDesktopAppActivationRequest(
  input: {
    readonly address: DesktopAppControlAddress;
    readonly fallbackAddress?: DesktopAppControlAddress;
    readonly userId: number | undefined;
    readonly request: DesktopAppActivationRequest;
  },
  retryMs = input.request.platform === "darwin"
    ? MACOS_SOCKET_RECLAIM_INTERVAL_MS + SOCKET_RETRY_MS
    : 0,
): Promise<DesktopAppActivationResponse> {
  // An older desktop may need one poll to reclaim the socket. Never replay a sent request.
  const unavailable = async (error: Error) => {
    if (retryMs > 0) {
      await new Promise<void>((resolve) => setTimeout(resolve, SOCKET_RETRY_MS));
      return sendDesktopAppActivationRequest(input, retryMs - SOCKET_RETRY_MS);
    }
    const { fallbackAddress, userId, request } = input;
    if (fallbackAddress === undefined) throw error;
    return sendDesktopAppActivationRequest({ address: fallbackAddress, userId, request }, 0);
  };
  if (input.address.directory !== null) {
    let stat;
    try {
      stat = await NodeFSP.lstat(input.address.directory);
    } catch (error) {
      if (retryMs > 0 && error instanceof Error && "code" in error && error.code === "ENOENT") {
        return unavailable(error);
      }
      throw error;
    }
    if (
      !stat.isDirectory() ||
      input.userId === undefined ||
      stat.uid !== input.userId ||
      (stat.mode & 0o077) !== 0
    ) {
      throw new Error("The desktop app socket directory is not private or owned by this user.");
    }
  }
  return new Promise((resolve, reject) => {
    const socket = NodeNet.createConnection(input.address.address);
    socket.setEncoding("utf8");
    let buffer = "";
    let settled = false;
    let connected = false;

    const finish = (
      result:
        | { readonly type: "success"; readonly response: DesktopAppActivationResponse }
        | { readonly type: "failure"; readonly error: Error },
    ) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeout);
      socket.destroy();
      if (result.type === "success") resolve(result.response);
      else reject(result.error);
    };

    const timeout = setTimeout(() => {
      finish({
        type: "failure",
        error: new Error("The desktop app did not respond in time."),
      });
    }, CLI_RESPONSE_TIMEOUT_MS);

    socket.once("connect", () => {
      connected = true;
      socket.write(`${JSON.stringify(input.request)}\n`);
    });
    socket.on("data", (chunk) => {
      buffer += chunk;
      if (Buffer.byteLength(buffer, "utf8") > MAX_RESPONSE_BYTES) {
        finish({ type: "failure", error: new Error("The desktop app response is too large.") });
        return;
      }
      const newline = buffer.indexOf("\n");
      if (newline === -1) return;

      let parsed: unknown;
      try {
        parsed = JSON.parse(buffer.slice(0, newline));
      } catch {
        finish({
          type: "failure",
          error: new Error("The desktop app response is not valid JSON."),
        });
        return;
      }
      if (!isDesktopAppActivationResponse(parsed)) {
        finish({ type: "failure", error: new Error("The desktop app response is invalid.") });
        return;
      }
      if (parsed.requestId !== input.request.requestId) {
        finish({
          type: "failure",
          error: new Error("The desktop app response did not match this request."),
        });
        return;
      }
      finish({ type: "success", response: parsed });
    });
    socket.once("error", (error: NodeJS.ErrnoException) => {
      if (!settled && !connected && (error.code === "ENOENT" || error.code === "ECONNREFUSED")) {
        settled = true;
        clearTimeout(timeout);
        socket.destroy();
        resolve(unavailable(error));
        return;
      }
      finish({ type: "failure", error });
    });
    socket.once("end", () => {
      finish({ type: "failure", error: new Error("The desktop app closed the connection.") });
    });
  });
}

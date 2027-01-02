// oxlint-disable effecttsgo/node-builtin-import -- runs the real CLI against a fake helper on a Unix socket.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import { afterEach, describe, expect, it } from "vite-plus/test";

import { parseSshProxyArgs, sshProxyArgs, sshStdioArgs } from "./sshProxy.ts";

const binPath = NodeURL.fileURLToPath(new URL("../bin.ts", import.meta.url));
const SERVER = "a".repeat(64);
const THREAD_SLUG = "0123456789abcdef01234567";
const TIMEOUT = 60_000;

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

/** A helper that answers one dial per connection, then hands the stream to `stream`. */
const fakeHelper = (reply: object, stream: (socket: NodeNet.Socket) => void = () => {}) => {
  const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-ssh-proxy-"));
  const controlPath = NodePath.join(directory, "mesh.sock");
  const requests: Array<unknown> = [];
  // Half open: the proxy's end of input arrives as end of stream, and the reply still goes out.
  const server = NodeNet.createServer({ allowHalfOpen: true }, (socket) => {
    let received = Buffer.alloc(0);
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if (newline < 0) return;
      socket.off("data", onData);
      requests.push(JSON.parse(received.subarray(0, newline).toString("utf8")));
      socket.write(`${JSON.stringify(reply)}\n`);
      const rest = received.subarray(newline + 1);
      if (rest.length > 0) socket.unshift(rest);
      stream(socket);
    };
    socket.on("data", onData);
  });
  server.listen(controlPath);
  cleanups.push(() => {
    server.close();
    NodeFS.rmSync(directory, { recursive: true, force: true });
  });
  const { promise, resolve } = Promise.withResolvers<{
    controlPath: string;
    requests: Array<unknown>;
  }>();
  server.once("listening", () => resolve({ controlPath, requests }));
  return promise;
};

/** The real CLI, as OpenSSH's ProxyCommand starts it. */
const runProxy = (
  controlPath: string,
  input: (stdin: NodeJS.WritableStream) => void,
  threadSlug?: string,
) => {
  const { promise, resolve, reject } = Promise.withResolvers<{
    code: number | null;
    stdout: Buffer;
    stderr: string;
  }>();
  const child = NodeChildProcess.spawn(
    process.execPath,
    [binPath, ...sshProxyArgs(controlPath, SERVER, threadSlug)],
    { stdio: ["pipe", "pipe", "pipe"] },
  );
  const stdout: Array<Buffer> = [];
  let stderr = "";
  child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
  child.stderr.on("data", (chunk: Buffer) => (stderr += chunk.toString("utf8")));
  child.once("error", reject);
  child.once("close", (code) => resolve({ code, stdout: Buffer.concat(stdout), stderr }));
  // The proxy may exit before reading everything; that is not this test's failure.
  child.stdin.on("error", () => {});
  input(child.stdin);
  return promise;
};

describe("mesh ssh-proxy", () => {
  it("takes back exactly the arguments an alias's ProxyCommand passes", () => {
    const control = "/run/user/1000/noli mesh/it's%h.sock";
    const [mesh, command, ...rest] = sshProxyArgs(control, SERVER);
    expect([mesh, command]).toEqual(["mesh", "ssh-proxy"]);
    expect(parseSshProxyArgs(rest)).toEqual({ controlPath: control, instanceId: SERVER });
    expect(parseSshProxyArgs(["--control", "relative.sock", SERVER])).toBeUndefined();
    expect(parseSshProxyArgs(["--control", control, "build-box.example"])).toBeUndefined();
    expect(parseSshProxyArgs(["--control", control, SERVER, "-v"])).toBeUndefined();

    const [, , ...inContainer] = sshProxyArgs(control, SERVER, THREAD_SLUG);
    expect(inContainer).toEqual(["--control", control, "--container", THREAD_SLUG, SERVER]);
    expect(parseSshProxyArgs(inContainer)).toEqual({
      controlPath: control,
      instanceId: SERVER,
      threadSlug: THREAD_SLUG,
    });
    expect(sshStdioArgs(control, SERVER, THREAD_SLUG)).toEqual(["ssh-stdio", ...inContainer]);
  });

  it.each([
    ["empty", ["--container", "", SERVER]],
    ["missing", ["--container", SERVER]],
    ["repeated", ["--container", THREAD_SLUG, "--container", THREAD_SLUG, SERVER]],
    ["written with =", [`--container=${THREAD_SLUG}`, SERVER]],
    ["after the machine", [SERVER, "--container", THREAD_SLUG]],
    ["too short", ["--container", THREAD_SLUG.slice(1), SERVER]],
    ["in capitals", ["--container", THREAD_SLUG.toUpperCase(), SERVER]],
    ["a thread id", ["--container", "delegated:child%3A1", SERVER]],
  ])("never takes a container that is %s for its machine", (_name, target) => {
    expect(parseSshProxyArgs(["--control", "/run/mesh.sock", ...target])).toBeUndefined();
  });

  it(
    "relays to a container once the helper names the one it bound",
    async () => {
      const helper = await fakeHelper(
        {
          ok: true,
          value: { container_ssh_api: 1, instance_id: SERVER, target_slug: THREAD_SLUG },
        },
        (socket) => socket.end("SSH-2.0-container\r\n"),
      );
      const result = await runProxy(helper.controlPath, () => {}, THREAD_SLUG);
      expect(helper.requests).toEqual([
        {
          op: "ssh_container_dial",
          instance_id: SERVER,
          payload: { target_slug: THREAD_SLUG },
        },
      ]);
      expect(result).toMatchObject({ code: 0, stderr: "" });
      expect(result.stdout.toString("utf8")).toBe("SSH-2.0-container\r\n");
    },
    TIMEOUT,
  );

  it(
    "relays nothing when the helper bound another container, or can't reach one at all",
    async () => {
      const replies = [
        // What `ssh_dial` answers: the machine itself.
        { ok: true, value: null },
        {
          ok: true,
          value: { container_ssh_api: 1, instance_id: SERVER, target_slug: "f".repeat(24) },
        },
        { ok: false, error: "unknown control operation" },
      ];
      const results = await Promise.all(
        replies.map(async (reply) => {
          const helper = await fakeHelper(reply, (socket) => socket.end("SSH-2.0-machine\r\n"));
          const result = await runProxy(helper.controlPath, (stdin) => stdin.end(), THREAD_SLUG);
          return { ...result, requests: helper.requests.length };
        }),
      );
      for (const result of results) {
        // One request each: no second one for the machine.
        expect(result).toMatchObject({ code: 1, requests: 1 });
        expect(result.stdout.length).toBe(0);
      }
      expect(results[2]!.stderr).toContain("too old to reach containers");
    },
    TIMEOUT,
  );

  it(
    "relays 300 KB both ways, and half-closes so the server still sends what it owes",
    async () => {
      // Answers only after the proxy's input ended: the stream must stay open to carry it.
      const helper = await fakeHelper({ ok: true, value: null }, (socket) => {
        const received: Array<Buffer> = [];
        socket.on("data", (chunk: Buffer) => received.push(chunk));
        socket.once("end", () => socket.end(Buffer.concat(received).reverse()));
      });
      const payload = Buffer.alloc(300 * 1024);
      for (let index = 0; index < payload.length; index += 1) payload[index] = index % 251;

      const result = await runProxy(helper.controlPath, (stdin) => stdin.end(payload));

      expect(helper.requests).toEqual([{ op: "ssh_dial", instance_id: SERVER }]);
      expect(result.code).toBe(0);
      expect(result.stderr).toBe("");
      expect(result.stdout.equals(Buffer.from(payload).reverse())).toBe(true);
    },
    TIMEOUT,
  );

  it(
    "exits when the server closes the stream, even while its input stays open",
    async () => {
      const helper = await fakeHelper({ ok: true, value: null }, (socket) =>
        socket.end("SSH-2.0-bye\r\n"),
      );
      // Input is never ended.
      const result = await runProxy(helper.controlPath, () => {});
      expect(result.code).toBe(0);
      expect(result.stdout.toString("utf8")).toBe("SSH-2.0-bye\r\n");
      expect(result.stderr).toBe("");
    },
    TIMEOUT,
  );

  it(
    "reports a refusal and a missing helper on standard error only, and fails",
    async () => {
      const helper = await fakeHelper({
        ok: false,
        error: "the paired server does not allow SSH for this device",
      });
      const refused = await runProxy(helper.controlPath, (stdin) => stdin.end());
      expect(refused.code).toBe(1);
      expect(refused.stdout.length).toBe(0);
      expect(refused.stderr).toBe("This machine allows chat only from this device.\n");

      const missing = await runProxy(
        NodePath.join(NodeOS.tmpdir(), `noli-no-helper-${process.pid}.sock`),
        (stdin) => stdin.end(),
      );
      expect(missing.code).toBe(1);
      expect(missing.stdout.length).toBe(0);
      expect(missing.stderr).toContain("Noli Mesh helper is unavailable");
    },
    TIMEOUT,
  );
});

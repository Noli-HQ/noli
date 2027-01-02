import * as NodeNet from "node:net";

import { expect, it } from "@effect/vitest";

import { openContainerBrowserProxy } from "./ContainerBrowserProxy.ts";

const listen = async () => {
  const server = NodeNet.createServer((socket) => void socket.pipe(socket));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return {
    port: (server.address() as NodeNet.AddressInfo).port,
    [Symbol.asyncDispose]: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
};

const literal = (host: string) => {
  if (NodeNet.isIPv4(host)) return Buffer.from([1, ...host.split(".").map(Number)]);
  if (host === "::1") return Buffer.from([4, ...Array<number>(15).fill(0), 1]);
  return Buffer.from([3, host.length, ...Buffer.from(host, "latin1")]);
};

/** A SOCKS client as Chromium is one: the reply code, and what came back through an open tunnel. */
const connect = (server: string, host: string, port: number) =>
  new Promise<{ readonly code: number | undefined; readonly echoed: string }>((resolve, reject) => {
    const socket = NodeNet.createConnection(Number(new URL(server).port), "127.0.0.1");
    let received = Buffer.alloc(0);
    socket.on("error", reject);
    socket.on("close", () => resolve({ code: received[3], echoed: "" }));
    socket.on("data", (chunk: Buffer) => {
      const before = received.length;
      received = Buffer.concat([received, chunk]);
      if (before < 2 && received.length >= 2) {
        const ports = Buffer.alloc(2);
        ports.writeUInt16BE(port);
        socket.write(Buffer.concat([Buffer.from([5, 1, 0]), literal(host), ports]));
      }
      if (before < 12 && received.length >= 12 && received[3] === 0) socket.write("ping");
      if (received.length >= 16) {
        resolve({ code: received[3], echoed: received.subarray(12).toString("utf8") });
        socket.destroy();
      }
    });
    socket.write(Uint8Array.of(5, 1, 0));
  });

it("connects a container's page to its own previews and to no other local address", async () => {
  await using preview = await listen();
  await using victim = await listen();
  const own = "0123456789abcdef01234567.localhost";
  const proxy = await openContainerBrowserProxy(
    (host, port) => host === own && port === preview.port,
  );
  expect(await connect(proxy.server, own.toUpperCase(), preview.port)).toEqual({
    code: 0,
    echoed: "ping",
  });
  for (const host of [
    "127.0.0.1",
    "::1",
    "0.0.0.0",
    "localhost",
    "localhost.",
    "other.localhost",
    // The thread's own name still resolves here, where Noli's own port answers too.
    own,
    "10.0.0.1",
    "192.168.1.1",
    "169.254.169.254",
    "100.64.0.1",
  ]) {
    expect([host, (await connect(proxy.server, host, victim.port)).code]).toEqual([host, 2]);
  }

  // What a client sends along with its request, before the answer, still arrives.
  const early = NodeNet.createConnection(Number(new URL(proxy.server).port), "127.0.0.1");
  const ports = Buffer.alloc(2);
  ports.writeUInt16BE(preview.port);
  const answer = new Promise<Buffer>((resolve) => {
    let received = Buffer.alloc(0);
    early.on("data", (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      if (received.length >= 2 + 10 + 5) resolve(received);
    });
  });
  early.write(
    Buffer.concat([
      Uint8Array.of(5, 1, 0),
      Uint8Array.of(5, 1, 0),
      literal(own),
      ports,
      Buffer.from("early"),
    ]),
  );
  expect((await answer).subarray(12).toString("utf8")).toBe("early");
  early.destroy();

  await proxy.close();
  await expect(connect(proxy.server, own, preview.port)).rejects.toThrow("ECONNREFUSED");
});

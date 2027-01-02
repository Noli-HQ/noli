/**
 * The only way out for a page from a container. Its script is the container's, but the server's
 * browser runs on the host, where every loopback and LAN address answers. Request interception
 * sees neither redirects nor service workers; a proxy for the whole context sees every connection.
 */
import * as NodeDnsPromises from "node:dns/promises";
import * as NodeNet from "node:net";

import { isGloballyRoutable } from "../mcp/McpWebhookTransport.ts";

const MAX_CONNECTIONS = 256;
const CONNECT_TIMEOUT_MS = 10_000;
/** Greeting and request together: a name is at most 255 bytes. */
const MAX_REQUEST_BYTES = 1024;

const REPLY_SUCCEEDED = 0;
const REPLY_FAILURE = 1;
const REPLY_NOT_ALLOWED = 2;
const reply = (code: number) => Uint8Array.of(5, code, 0, 1, 0, 0, 0, 0, 0, 0);

interface Destination {
  readonly host: string;
  readonly port: number;
}

/** Reads a SOCKS5 CONNECT. Undefined until it is whole, and null when it is not one. */
const parseConnect = (data: Buffer): Destination | null | undefined => {
  if (data.length < 5) return undefined;
  if (data[0] !== 5 || data[1] !== 1) return null;
  const type = data[3];
  const length = type === 1 ? 4 : type === 4 ? 16 : type === 3 ? 1 + data[4]! : 0;
  if (length === 0) return null;
  const end = 4 + length;
  if (data.length < end + 2) return undefined;
  const address = data.subarray(4, end);
  const host =
    type === 3
      ? address.subarray(1).toString("latin1").toLowerCase().replace(/\.$/u, "")
      : type === 1
        ? address.join(".")
        : Array.from({ length: 8 }, (_, index) =>
            address.readUInt16BE(index * 2).toString(16),
          ).join(":");
  return { host, port: data.readUInt16BE(end) };
};

export interface ContainerBrowserProxy {
  /** For a Playwright context's `proxy.server`. */
  readonly server: string;
  readonly close: () => Promise<void>;
}

/**
 * Serves one thread's pages. `isOwnOrigin` names its current previews, the only local addresses it
 * connects to; everything else must be public, and is dialled at the address that was checked.
 */
export const openContainerBrowserProxy = async (
  isOwnOrigin: (host: string, port: number) => boolean,
): Promise<ContainerBrowserProxy> => {
  const sockets = new Set<NodeNet.Socket>();
  const keep = (socket: NodeNet.Socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
    // Every error also closes the socket, and that ends its peer.
    socket.on("error", () => undefined);
    return socket;
  };

  const addressOf = async ({ host, port }: Destination): Promise<string | null> => {
    if (isOwnOrigin(host, port)) return "127.0.0.1";
    if (NodeNet.isIP(host) !== 0) return isGloballyRoutable(host) ? host : null;
    if (host === "localhost" || host.endsWith(".localhost")) return null;
    const addresses = await NodeDnsPromises.lookup(host, { all: true });
    return addresses.length > 0 && addresses.every(({ address }) => isGloballyRoutable(address))
      ? addresses[0]!.address
      : null;
  };

  const connect = async (client: NodeNet.Socket, destination: Destination) => {
    const address = await addressOf(destination).catch(() => undefined);
    if (client.destroyed) return;
    if (address == null) {
      client.end(reply(address === null ? REPLY_NOT_ALLOWED : REPLY_FAILURE));
      return;
    }
    const upstream = keep(NodeNet.createConnection({ host: address, port: destination.port }));
    upstream.setTimeout(CONNECT_TIMEOUT_MS, () => upstream.destroy());
    client.once("close", () => upstream.destroy());
    let connected = false;
    upstream.once("connect", () => {
      connected = true;
      upstream.setTimeout(0);
      client.write(reply(REPLY_SUCCEEDED));
      client.pipe(upstream);
      upstream.pipe(client);
    });
    upstream.once("close", () => {
      if (connected) client.destroy();
      else client.end(reply(REPLY_FAILURE));
    });
  };

  const server = NodeNet.createServer((socket) => {
    const client = keep(socket);
    if (sockets.size > MAX_CONNECTIONS) return void client.destroy();
    client.setTimeout(CONNECT_TIMEOUT_MS, () => client.destroy());
    let received = Buffer.alloc(0);
    let greeted = false;
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      if (received.length > MAX_REQUEST_BYTES) return void client.destroy();
      if (!greeted) {
        const methods = received[1];
        if (methods === undefined || received.length < 2 + methods) return;
        if (received[0] !== 5 || !received.subarray(2, 2 + methods).includes(0)) {
          return void client.end(Uint8Array.of(5, 0xff));
        }
        client.write(Uint8Array.of(5, 0));
        received = received.subarray(2 + methods);
        greeted = true;
      }
      const destination = parseConnect(received);
      if (destination === undefined) return;
      // The client sends nothing more until it is answered.
      client.pause().off("data", onData);
      client.setTimeout(0);
      if (destination === null) return void client.end(reply(REPLY_FAILURE));
      void connect(client, destination);
    };
    client.on("data", onData);
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const { port } = server.address() as NodeNet.AddressInfo;
  return {
    server: `socks5://127.0.0.1:${port}`,
    close: () =>
      new Promise((resolve) => {
        server.close(() => resolve());
        for (const socket of sockets) socket.destroy();
      }),
  };
};

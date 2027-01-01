// oxlint-disable effecttsgo/node-builtin-import -- tests raw socket teardown on ProxyConnection.
import { describe, expect, it } from "@effect/vitest";
import * as NodeNet from "node:net";
import * as NodeStream from "node:stream";

import { ProxyConnection, requestFraming, type Header } from "./DockerProxyHttp.ts";

const head = (headers: ReadonlyArray<Header>) => ({
  method: "POST",
  target: "/containers/create",
  version: "HTTP/1.1",
  headers,
});

describe("DockerProxyHttp.requestFraming", () => {
  it.each([
    [[], { kind: "none" }],
    [[["Content-Length", "0"]], { kind: "none" }],
    [[["content-length", "12"]], { kind: "length", length: 12 }],
    [[["Transfer-Encoding", "Chunked"]], { kind: "chunked" }],
  ] as const)("reads %j", (headers, expected) => {
    expect(requestFraming(head(headers))).toEqual(expected);
  });

  // Each could be read one way here and another by the daemon on the same connection.
  it.each([
    [
      [
        ["Content-Length", "5"],
        ["Transfer-Encoding", "chunked"],
      ],
    ],
    [
      [
        ["Content-Length", "5"],
        ["Content-Length", "5"],
      ],
    ],
    [[["Content-Length", "5, 7"]]],
    [[["Content-Length", "0x10"]]],
    [[["Content-Length", "-1"]]],
    [[["Transfer-Encoding", "gzip, chunked"]]],
    [
      [
        ["Transfer-Encoding", "chunked"],
        ["Transfer-Encoding", "chunked"],
      ],
    ],
    [[["Transfer-Encoding", "identity"]]],
  ] as const)("refuses %j", (headers) => {
    expect(requestFraming(head(headers))).toBeNull();
  });
});

describe("ProxyConnection.forward closed-socket guards", () => {
  it("refuses before connecting and before writing if clientSocket is destroyed before or during dial", async () => {
    let dialed = 0;
    const preClosed = new NodeNet.Socket();
    preClosed.destroy();
    const connPre = new ProxyConnection(preClosed, "/unused.sock", () => {
      dialed += 1;
      return new NodeStream.PassThrough();
    });
    await expect(
      connPre.forward(
        { method: "POST", target: "/exec/e1/start", version: "HTTP/1.1", headers: [] },
        { kind: "none" },
        { kind: "hijack" },
      ),
    ).rejects.toThrow("socket closed");
    expect(dialed).toBe(0);

    const written: Array<Buffer> = [];
    const midClosed = new NodeNet.Socket();
    const engineDuplex = new NodeStream.Duplex({
      read() {},
      write(chunk: Buffer, _encoding, callback) {
        written.push(chunk);
        callback();
      },
    });
    const connMid = new ProxyConnection(midClosed, "/unused.sock", () => {
      dialed += 1;
      midClosed.destroy();
      return engineDuplex;
    });
    await expect(
      connMid.forward(
        { method: "POST", target: "/exec/e1/start", version: "HTTP/1.1", headers: [] },
        { kind: "none" },
        { kind: "hijack" },
      ),
    ).rejects.toThrow("socket closed");
    expect(dialed).toBe(1);
    expect(written).toEqual([]);
    expect(engineDuplex.destroyed).toBe(true);
  });
});

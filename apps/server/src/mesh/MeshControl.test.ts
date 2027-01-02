// oxlint-disable effecttsgo/node-builtin-import -- the tests stand up a real Unix-socket control server in a temp dir.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as MeshControl from "./MeshControl.ts";
import * as MeshPaths from "./MeshPaths.ts";

const STATUS: MeshControl.HelperStatus = {
  enabled: true,
  state: "online",
  auth_url: null,
  error: null,
  instance_id: "this-machine",
  name: "this-machine",
  peers: [],
  servers: [],
  controllers: [],
  pairings: [],
};

/** An answer the helper sends as `{ ok: false, error: text }`. */
class Refusal {
  readonly text: string;
  constructor(text: string) {
    this.text = text;
  }
}

/** A helper control socket that answers each request line with `answer(request)`. */
const withHelper = <A, E>(
  answer: (request: Record<string, unknown>) => unknown,
  use: (
    control: MeshControl.MeshControl["Service"],
    requests: Array<Record<string, unknown>>,
  ) => Effect.Effect<A, E>,
) => {
  const requests: Array<Record<string, unknown>> = [];
  return Effect.acquireRelease(
    Effect.callback<{ readonly directory: string; readonly server: NodeNet.Server }>((resume) => {
      const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-control-"));
      const server = NodeNet.createServer((socket) => {
        let buffer = "";
        socket.on("data", (chunk) => {
          buffer += chunk.toString("utf8");
          const newline = buffer.indexOf("\n");
          if (newline < 0) return;
          const request = JSON.parse(buffer.slice(0, newline)) as Record<string, unknown>;
          requests.push(request);
          const answered = answer(request);
          socket.end(
            `${JSON.stringify(answered instanceof Refusal ? { ok: false, error: answered.text } : { ok: true, value: answered })}\n`,
          );
        });
      });
      server.listen(NodePath.join(directory, "mesh.sock"), () =>
        resume(Effect.succeed({ directory, server })),
      );
    }),
    ({ directory, server }) =>
      Effect.sync(() => {
        server.close();
        NodeFS.rmSync(directory, { recursive: true, force: true });
      }),
  ).pipe(
    Effect.flatMap(({ directory }) =>
      MeshControl.MeshControl.pipe(
        Effect.flatMap((control) => use(control, requests)),
        Effect.provide(
          MeshControl.layer.pipe(
            Layer.provide(
              Layer.succeed(
                MeshPaths.MeshPaths,
                MeshPaths.MeshPaths.of({
                  stateDir: directory,
                  controlPath: NodePath.join(directory, "mesh.sock"),
                  ingressPath: "",
                }),
              ),
            ),
          ),
        ),
      ),
    ),
    Effect.scoped,
  );
};

it.live("status_wait answers a change with its status, and a timeout with none", () =>
  withHelper(
    (request) =>
      request.after_seq === 0
        ? { seq: 4, status: STATUS }
        : { seq: request.after_seq, status: null },
    (control, sent) =>
      Effect.gen(function* () {
        const changed = yield* control.statusWait(0, 60_000);
        expect(changed).toEqual({ seq: 4, status: STATUS });
        const unchanged = yield* control.statusWait(4, 1_000);
        expect(unchanged).toEqual({ seq: 4, status: null });
        // The wait is capped below the control timeout.
        expect(sent).toEqual([
          { op: "status_wait", after_seq: 0, timeout_ms: MeshControl.MAX_STATUS_WAIT_MS },
          { op: "status_wait", after_seq: 4, timeout_ms: 1_000 },
        ]);
      }),
  ),
);

it.live("a scoped context request names only the server, and a refusal reads as denied", () =>
  withHelper(
    (request) => {
      const payload = request.payload as { readonly reference_id: string };
      if (payload.reference_id === "r".repeat(64)) return new Refusal("context request denied");
      if (payload.reference_id === "u".repeat(64)) return new Refusal("context peer unavailable");
      return { active: true };
    },
    (control, sent) =>
      Effect.gen(function* () {
        const server = "a".repeat(64);
        const answered = yield* control.contextRequest(server, {
          op: "check",
          reference_id: "c".repeat(64),
        });
        expect(answered).toEqual({ active: true });
        expect(sent).toEqual([
          {
            op: "context_request",
            instance_id: server,
            payload: { op: "check", reference_id: "c".repeat(64) },
          },
        ]);

        const outcome = (referenceId: string) =>
          control
            .contextRequest(server, { op: "inspect", reference_id: referenceId })
            .pipe(Effect.match({ onFailure: (error) => error._tag, onSuccess: () => "answered" }));
        expect(yield* outcome("r".repeat(64))).toBe("MeshHelperDeniedError");
        expect(yield* outcome("u".repeat(64))).toBe("MeshHelperRejectedError");
      }),
  ),
);

/** A custom socket server for streaming or multi-frame control tests. */
const withRawHelper = <A, E>(
  onConnection: (socket: NodeNet.Socket) => void,
  use: (control: MeshControl.MeshControl["Service"]) => Effect.Effect<A, E>,
) =>
  Effect.acquireRelease(
    Effect.callback<{ readonly directory: string; readonly server: NodeNet.Server }>((resume) => {
      const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-control-"));
      const server = NodeNet.createServer(onConnection);
      server.listen(NodePath.join(directory, "mesh.sock"), () =>
        resume(Effect.succeed({ directory, server })),
      );
    }),
    ({ directory, server }) =>
      Effect.sync(() => {
        server.close();
        NodeFS.rmSync(directory, { recursive: true, force: true });
      }),
  ).pipe(
    Effect.flatMap(({ directory }) =>
      MeshControl.MeshControl.pipe(
        Effect.flatMap(use),
        Effect.provide(
          MeshControl.layer.pipe(
            Layer.provide(
              Layer.succeed(
                MeshPaths.MeshPaths,
                MeshPaths.MeshPaths.of({
                  stateDir: directory,
                  controlPath: NodePath.join(directory, "mesh.sock"),
                  ingressPath: "",
                }),
              ),
            ),
          ),
        ),
      ),
    ),
    Effect.scoped,
  );

const line = (payload: unknown) => `${JSON.stringify(payload)}\n`;

it.live("a dial goes ahead only when the helper echoes whether it is forwarded", () =>
  Effect.gen(function* () {
    const dialWith = (answer: (request: Record<string, unknown>) => unknown, forwarded: boolean) =>
      withHelper(answer, (control, requests) =>
        control.dial("server", { forwarded }).pipe(
          Effect.tap((socket) => Effect.sync(() => socket.destroy())),
          Effect.as("dialled" as const),
          Effect.catchTags({
            MeshHelperProtocolError: () => Effect.succeed("refused" as const),
          }),
          Effect.map((outcome) => ({ outcome, sent: requests[0] })),
        ),
      );
    const echoing = (request: Record<string, unknown>) => ({ forwarded: request.forwarded });

    const forwarded = yield* dialWith(echoing, true);
    expect(forwarded).toEqual({
      outcome: "dialled",
      sent: { op: "dial", instance_id: "server", forwarded: true },
    });
    expect((yield* dialWith(echoing, false)).outcome).toBe("dialled");
    // A helper older than the mark answers no echo; one that ignored it echoes the wrong value.
    expect((yield* dialWith(() => null, true)).outcome).toBe("refused");
    expect((yield* dialWith(() => ({ forwarded: false }), true)).outcome).toBe("refused");
  }),
);

it.live(
  "dial passes lanes on direct dials, omits lane when forwarded, and retries pre-IPC-8 helpers",
  () =>
    Effect.gen(function* () {
      const server = "a".repeat(64);
      yield* withHelper(
        (request) => ({ forwarded: request.forwarded }),
        (control, sent) =>
          Effect.gen(function* () {
            const ctrl = yield* control.dial(server, { forwarded: false, lane: "control" });
            ctrl.destroy();
            const bulk = yield* control.dial(server, { forwarded: false, lane: "bulk" });
            bulk.destroy();
            const fwd = yield* control.dial(server, { forwarded: true, lane: "bulk" });
            fwd.destroy();
            expect(sent).toEqual([
              { op: "dial", instance_id: server, forwarded: false, lane: "control" },
              { op: "dial", instance_id: server, forwarded: false, lane: "bulk" },
              { op: "dial", instance_id: server, forwarded: true },
            ]);
          }),
      );

      yield* withHelper(
        (request) =>
          "lane" in request
            ? new Refusal("invalid control request")
            : { forwarded: request.forwarded },
        (control, sent) =>
          Effect.gen(function* () {
            const socket = yield* control.dial(server, { forwarded: false, lane: "control" });
            socket.destroy();
            expect(sent).toEqual([
              { op: "dial", instance_id: server, forwarded: false, lane: "control" },
              { op: "dial", instance_id: server, forwarded: false },
            ]);
          }),
      );
    }),
);

it.live(
  "forward_open, forward_close and forward_list validate replies and reject outdated helpers",
  () =>
    Effect.gen(function* () {
      const server = "b".repeat(64);
      yield* withHelper(
        (request) => {
          if (request.op === "forward_open")
            return { instance_id: request.instance_id, port: 41234 };
          if (request.op === "forward_list") return [{ instance_id: server, port: 41234 }];
          return null;
        },
        (control, sent) =>
          Effect.gen(function* () {
            expect(yield* control.forwardOpen(server)).toBe(41234);
            expect(yield* control.forwardList).toEqual([{ instance_id: server, port: 41234 }]);
            yield* control.forwardClose(server);
            expect(sent).toEqual([
              { op: "forward_open", instance_id: server },
              { op: "forward_list" },
              { op: "forward_close", instance_id: server },
            ]);
          }),
      );

      // Mismatched instance_id or invalid port is a protocol error.
      yield* withHelper(
        () => ({ instance_id: "c".repeat(64), port: 41234 }),
        (control) =>
          Effect.gen(function* () {
            const err = yield* control.forwardOpen(server).pipe(Effect.flip);
            expect(err._tag).toBe("MeshHelperProtocolError");
          }),
      );
      yield* withHelper(
        () => ({ instance_id: server, port: 70_000 }),
        (control) =>
          Effect.gen(function* () {
            const err = yield* control.forwardOpen(server).pipe(Effect.flip);
            expect(err._tag).toBe("MeshHelperProtocolError");
          }),
      );

      // Pre-IPC-7 helper fails closed with a restart/update message.
      yield* withHelper(
        () => new Refusal("unknown control operation"),
        (control) =>
          Effect.gen(function* () {
            const err = yield* control.forwardOpen(server).pipe(Effect.flip);
            expect(err._tag).toBe("MeshHelperRejectedError");
            expect(err.message).toContain("Restart or update Noli");
          }),
      );
    }),
);

it.live(
  "status_stream folds incremental deltas canonically, supports resync, and fails on bad frames or EOF",
  () =>
    Effect.gen(function* () {
      const initial: MeshControl.HelperStatus = {
        ...STATUS,
        friends: { state: "on", address: "box.example.ts.net" },
        share_api: 1,
        tailnet: "example.ts.net",
        auth_url: "https://login.example/1",
        error: "warn",
        context_api: 1,
        state_reset: "corrupt",
        peers: [
          { peer_id: "p2", instance_id: "i2", name: "two", online: false, paired: false },
          { peer_id: "p1", instance_id: "i1", name: "one", online: true, paired: true },
        ],
        servers: [{ instance_id: "s2", peer_id: "p2", name: "two" }],
        controllers: [
          {
            controller_id: "c2",
            name: "two",
            created_ms: 2,
            generation: "g2",
            request_id: "r2",
            role: "control",
          },
        ],
        pairings: [
          {
            request_id: "req2",
            peer_id: "p2",
            instance_id: "i2",
            name: "two",
            direction: "incoming",
            code: "1111",
            state: "pending",
            expires_ms: 100,
            error: null,
          },
        ],
      };

      const reconstructed = MeshControl.applyHelperStatusDelta(
        initial,
        {
          friends: null,
          share_api: 0,
          tailnet: "",
          auth_url: null,
          error: null,
          context_api: 0,
          state_reset: "",
          peers: {
            remove: ["p2"],
            upsert: [
              { peer_id: "p0", instance_id: "i0", name: "zero", online: true, paired: false },
            ],
          },
          servers: {
            upsert: [{ instance_id: "s1", peer_id: "p1", name: "one" }],
          },
          controllers: {
            remove: ["c2"],
          },
          pairings: {
            upsert: [
              {
                request_id: "req1",
                peer_id: "p1",
                instance_id: "i1",
                name: "one",
                direction: "outgoing",
                code: "2222",
                state: "complete",
                expires_ms: 200,
                error: null,
              },
            ],
          },
        },
        8,
      );
      const fullExpected: MeshControl.HelperStatus = {
        enabled: true,
        state: "online",
        auth_url: null,
        error: null,
        instance_id: "this-machine",
        name: "this-machine",
        peers: [
          { peer_id: "p0", instance_id: "i0", name: "zero", online: true, paired: false },
          { peer_id: "p1", instance_id: "i1", name: "one", online: true, paired: true },
        ],
        servers: [
          { instance_id: "s1", peer_id: "p1", name: "one" },
          { instance_id: "s2", peer_id: "p2", name: "two" },
        ],
        controllers: [],
        pairings: [
          {
            request_id: "req1",
            peer_id: "p1",
            instance_id: "i1",
            name: "one",
            direction: "outgoing",
            code: "2222",
            state: "complete",
            expires_ms: 200,
            error: null,
          },
          {
            request_id: "req2",
            peer_id: "p2",
            instance_id: "i2",
            name: "two",
            direction: "incoming",
            code: "1111",
            state: "pending",
            expires_ms: 100,
            error: null,
          },
        ],
        context_api: 0,
      };
      expect(reconstructed).not.toBeNull();
      if (!reconstructed) throw new Error("Expected folded delta");
      expect(Equal.equals(reconstructed, fullExpected)).toBe(true);
      expect("friends" in reconstructed).toBe(false);
      expect("share_api" in reconstructed).toBe(false);
      expect("tailnet" in reconstructed).toBe(false);
      expect("state_reset" in reconstructed).toBe(false);
      expect(reconstructed.context_api).toBe(0);

      // Split chunk framing, delta folding, resync snapshot, and clean EOF -> MeshHelperUnavailableError.
      const seenOnFrame: Array<number> = [];
      yield* withRawHelper(
        (socket) => {
          socket.once("data", () => {
            const payload =
              line({ ok: true, value: { type: "snapshot", seq: 1, status: STATUS } }) +
              line({
                ok: true,
                value: { type: "delta", seq: 2, base_seq: 1, changes: { name: "renamed" } },
              }) +
              line({
                ok: true,
                value: { type: "snapshot", seq: 5, status: { ...STATUS, name: "resynced" } },
              });
            // Split mid-JSON across two writes.
            socket.write(payload.slice(0, 40));
            socket.end(payload.slice(40));
          });
        },
        (control) =>
          Effect.gen(function* () {
            const received: Array<MeshControl.HelperStatusUpdate> = [];
            const err = yield* control
              .statusStream({ onFrame: (update) => seenOnFrame.push(update.seq) })
              .pipe(
                Stream.runForEach((update) =>
                  Effect.sync(() => {
                    received.push(update);
                  }),
                ),
                Effect.flip,
              );
            expect(err._tag).toBe("MeshHelperUnavailableError");
            expect(seenOnFrame).toEqual([1, 2, 5]);
            expect(received.at(-1)).toEqual({ seq: 5, status: { ...STATUS, name: "resynced" } });
          }),
      );

      // Stalled consumer: sliding(1) drops intermediates while onFrame observes every frame synchronously.
      const gate = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const allFourObserved = yield* Deferred.make<void>();
      const deliveredFour = yield* Deferred.make<void>();
      const burstObserved: Array<number> = [];
      const burstDelivered: Array<number> = [];
      const closedByCancel = yield* Deferred.make<void>();
      let serverSocket: NodeNet.Socket | undefined;
      const connected = yield* Deferred.make<void>();
      yield* withRawHelper(
        (socket) => {
          socket.once("close", () => {
            Deferred.doneUnsafe(closedByCancel, Exit.void);
          });
          socket.once("data", () => {
            serverSocket = socket;
            socket.write(line({ ok: true, value: { type: "snapshot", seq: 1, status: STATUS } }));
            Deferred.doneUnsafe(connected, Exit.void);
          });
        },
        (control) =>
          Effect.gen(function* () {
            const fiber = yield* control
              .statusStream({
                onFrame: (update) => {
                  burstObserved.push(update.seq);
                  // Defer signaling until after `onLine` offers `update` into the sliding queue so
                  // synchronous `Deferred.doneUnsafe` cannot resume the consumer before seq 4 evicts seq 3.
                  if (update.seq === 4) {
                    queueMicrotask(() => {
                      Deferred.doneUnsafe(allFourObserved, Exit.void);
                    });
                  }
                },
              })
              .pipe(
                Stream.runForEach((update) =>
                  Effect.gen(function* () {
                    burstDelivered.push(update.seq);
                    if (update.seq === 1) {
                      yield* Deferred.succeed(gate, undefined);
                      yield* Deferred.await(release);
                    }
                    if (update.seq === 4) {
                      yield* Deferred.succeed(deliveredFour, undefined);
                    }
                  }),
                ),
                Effect.forkChild,
              );
            yield* Deferred.await(connected);
            yield* Deferred.await(gate);
            serverSocket!.write(
              line({
                ok: true,
                value: {
                  type: "delta",
                  seq: 2,
                  base_seq: 1,
                  changes: { friends: { state: "starting" } },
                },
              }) +
                line({
                  ok: true,
                  value: {
                    type: "delta",
                    seq: 3,
                    base_seq: 2,
                    changes: { friends: { state: "off" } },
                  },
                }) +
                line({
                  ok: true,
                  value: { type: "delta", seq: 4, base_seq: 3, changes: { name: "final" } },
                }),
            );
            yield* Deferred.await(allFourObserved);
            yield* Deferred.succeed(release, undefined);
            yield* Deferred.await(deliveredFour);
            yield* Fiber.interrupt(fiber);
            yield* Deferred.await(closedByCancel);
            expect(burstObserved).toEqual([1, 2, 3, 4]);
            expect(burstDelivered).toEqual([1, 4]);
          }),
      );

      // Out-of-order base_seq or orphan delta fails with MeshHelperProtocolError.
      yield* withRawHelper(
        (socket) => {
          socket.once("data", () => {
            socket.write(
              line({ ok: true, value: { type: "delta", seq: 2, base_seq: 1, changes: {} } }),
            );
          });
        },
        (control) =>
          Effect.gen(function* () {
            const err = yield* control.statusStream().pipe(Stream.runDrain, Effect.flip);
            expect(err._tag).toBe("MeshHelperProtocolError");
          }),
      );
      yield* withRawHelper(
        (socket) => {
          socket.once("data", () => {
            socket.write(
              line({ ok: true, value: { type: "snapshot", seq: 1, status: STATUS } }) +
                line({
                  ok: true,
                  value: { type: "delta", seq: 3, base_seq: 2, changes: { name: "gap" } },
                }),
            );
          });
        },
        (control) =>
          Effect.gen(function* () {
            const err = yield* control.statusStream().pipe(Stream.runDrain, Effect.flip);
            expect(err._tag).toBe("MeshHelperProtocolError");
          }),
      );
    }),
);

it("IPC 9 delta folding keys peers by instance_id, preserves tailscale/lan, and fails closed on transport guards", () => {
  const ipc9Base: MeshControl.HelperStatus = {
    ...STATUS,
    ipc_version: 9,
    state: "online",
    tailscale: {
      enabled: false,
      state: "disabled",
      control_url: "https://headscale.example.com",
      auth_url: null,
      error: null,
    },
    lan: {
      enabled: true,
      state: "online",
      port: 7443,
      error: null,
    },
    peers: [
      {
        peer_id: "",
        instance_id: "i-lan-b",
        name: "lan-b",
        online: true,
        paired: true,
        transports: ["lan"],
      },
      {
        peer_id: "p-ts",
        instance_id: "i-ts",
        name: "ts-box",
        online: true,
        paired: true,
        transports: ["tailscale"],
      },
    ],
  };

  // Unrelated delta preserves tailscale and lan verbatim, and keys peers by instance_id even when peer_id is empty.
  const folded = MeshControl.applyHelperStatusDelta(
    ipc9Base,
    {
      name: "renamed",
      peers: {
        remove: ["i-lan-b"],
        upsert: [
          {
            peer_id: "",
            instance_id: "i-lan-a",
            name: "lan-a",
            online: true,
            paired: false,
            transports: ["lan"],
          },
        ],
      },
    },
    9,
  );
  expect(folded).not.toBeNull();
  expect(folded?.tailscale).toEqual(ipc9Base.tailscale);
  expect(folded?.lan).toEqual(ipc9Base.lan);
  expect(folded?.peers.map((peer) => peer.instance_id)).toEqual(["i-lan-a", "i-ts"]);

  // Conflicting ipc_version or empty peer keys force protocol resync (`null`).
  expect(MeshControl.applyHelperStatusDelta(ipc9Base, { ipc_version: 8 }, 9)).toBeNull();
  expect(MeshControl.applyHelperStatusDelta(ipc9Base, { peers: { remove: [""] } }, 9)).toBeNull();

  // Tailscale transport guards fail closed on IPC 9 when only LAN is online or transports are missing.
  expect(MeshControl.isTailscaleTransportOnline(ipc9Base)).toBe(false);
  expect(
    MeshControl.isTailscaleTransportOnline({
      ...ipc9Base,
      tailscale: { ...ipc9Base.tailscale!, enabled: true, state: "online" },
    }),
  ).toBe(true);
  expect(MeshControl.isTailscaleTransportOnline(STATUS)).toBe(true);
  expect(MeshControl.isPeerTailscaleOnline(ipc9Base, ipc9Base.peers[0]!)).toBe(false);
  expect(MeshControl.isPeerTailscaleOnline(ipc9Base, ipc9Base.peers[1]!)).toBe(true);
  expect(
    MeshControl.isPeerTailscaleOnline(ipc9Base, {
      peer_id: "p-missing",
      instance_id: "i-missing",
      name: "missing-transports",
      online: true,
      paired: false,
    }),
  ).toBe(false);
  expect(
    MeshControl.isPeerTailscaleOnline(STATUS, {
      peer_id: "p-legacy",
      instance_id: "i-legacy",
      name: "legacy",
      online: true,
      paired: false,
    }),
  ).toBe(true);

  // Secret redaction & unsupported-control matching.
  expect(MeshControl.helperRefusal("bad key tskey-auth-secret123 failed").message).not.toContain(
    "tskey-auth-secret123",
  );
  expect(
    MeshControl.isUnsupportedControlError(MeshControl.helperRefusal("unknown control operation")),
  ).toBe(true);
  expect(
    MeshControl.isUnsupportedControlError(MeshControl.helperRefusal("invalid control request")),
  ).toBe(true);
});

it("validates IPC 10 discovery headers, thread IDs with %, reserved ports, 24h ceiling, and IPC 9 gating", () => {
  expect(
    MeshControl.parseDiscoveryContainerCapabilities({
      "Noli-C2C": "1",
      "Noli-Container-SSH": "1",
    }),
  ).toEqual({ c2c: true, containerSsh: true });
  expect(
    MeshControl.parseDiscoveryContainerCapabilities({
      "noli-c2c": "0",
      "noli-container-ssh": "bogus",
    }),
  ).toEqual({ c2c: false, containerSsh: false });

  expect(MeshControl.isHelperIpc10({ desktop_ipc: 9 })).toBe(false);
  expect(MeshControl.isHelperIpc10({ desktop_ipc: 10 })).toBe(true);
  expect(MeshControl.helperSupportsC2c({ desktop_ipc: 9, c2c_api: 1 })).toBe(false);
  expect(MeshControl.helperSupportsC2c({ desktop_ipc: 10, c2c_api: 1 })).toBe(true);
  expect(MeshControl.helperSupportsContainerSsh({ desktop_ipc: 10, container_ssh_api: 0 })).toBe(
    false,
  );
  expect(MeshControl.helperSupportsContainerSsh({ desktop_ipc: 10, container_ssh_api: 1 })).toBe(
    true,
  );

  // Thread IDs may contain `%` and `:` (real Noli thread IDs) while rejecting control bytes.
  expect(MeshControl.validateContainerThreadId("thread:delegated-task:foo%3Abar")).toBeNull();
  expect(MeshControl.validateContainerThreadId("")).not.toBeNull();
  expect(MeshControl.validateContainerThreadId("bad\nthread")).not.toBeNull();

  // Reserved infrastructure ports are always refused.
  for (const port of [0, 4096, 18080, 18081, 18082, 65536]) {
    expect(MeshControl.validateContainerPort(port)).not.toBeNull();
  }
  expect(MeshControl.validateContainerPort(8080)).toBeNull();

  // Hard 24h ceiling: reject over-limit instead of clamping.
  const baseMs = 1_800_000_000_000;
  expect(MeshControl.validateContainerLease(baseMs, baseMs)).not.toBeNull();
  expect(
    MeshControl.validateContainerLease(baseMs + MeshControl.MESH_CONTAINER_LEASE_MAX_MS, baseMs),
  ).toBeNull();
  expect(
    MeshControl.validateContainerLease(
      baseMs + MeshControl.MESH_CONTAINER_LEASE_MAX_MS + 1,
      baseMs,
    ),
  ).not.toBeNull();

  // 24-hex lowercase container thread slug is deterministic.
  const slug = MeshControl.deriveContainerThreadSlug("thread:delegated-task:foo%3Abar");
  expect(slug).toMatch(MeshControl.CONTAINER_THREAD_SLUG_RE);
  expect(MeshControl.deriveContainerThreadSlug("thread:delegated-task:foo%3Abar")).toBe(slug);
});

it.live(
  "negotiates IPC 10 container_capabilities, ssh_info self, and ssh_container_dial with exact payload.target_slug wire format",
  () =>
    withHelper(
      (request) => {
        if (request.op === "status") {
          return { ...STATUS, ipc_version: 10 };
        }
        if (request.op === "container_capabilities") {
          return {
            desktop_ipc: 10,
            c2c_api: 1,
            container_ssh_api: 1,
            broker_ready: true,
          };
        }
        if (request.op === "ssh_info" && request.instance_id === STATUS.instance_id) {
          return { host_key: "ssh-ed25519 AAAAselfkey" };
        }
        if (request.op === "ssh_container_dial") {
          const keys = Object.keys(request).toSorted();
          const payload = request.payload as Record<string, unknown> | undefined;
          if (
            keys.join(",") !== "instance_id,op,payload" ||
            payload === undefined ||
            Object.keys(payload).join(",") !== "target_slug"
          ) {
            return new Refusal("invalid ssh_container_dial payload shape");
          }
          return {
            instance_id: request.instance_id,
            target_slug: payload.target_slug,
            container_ssh_api: 1,
          };
        }
        return new Refusal("unexpected op");
      },
      (control, sent) =>
        Effect.gen(function* () {
          const caps = yield* control.containerCapabilities!();
          expect(caps).toEqual({
            desktop_ipc: 10,
            c2c_api: 1,
            container_ssh_api: 1,
            broker_ready: true,
          });

          const selfKey = yield* control.sshInfoSelf!();
          expect(selfKey).toEqual({
            instanceId: STATUS.instance_id,
            hostKey: "ssh-ed25519 AAAAselfkey",
          });

          // Malformed slug fails closed before hitting the socket.
          const badSlug = yield* Effect.exit(
            control.sshContainerDial!({ instanceId: "inst-a", threadSlug: "not-24-hex" }),
          );
          expect(Exit.isFailure(badSlug)).toBe(true);

          const slug = MeshControl.deriveContainerThreadSlug("thread:container-1");
          const dialed = yield* control.sshContainerDial!({
            instanceId: "inst-a",
            threadSlug: slug,
          });
          expect(dialed.instanceId).toBe("inst-a");
          expect(dialed.targetSlug).toBe(slug);
          expect(dialed.containerSshApi).toBe(1);
          dialed.socket.destroy();

          expect(sent.map((entry) => entry.op)).toEqual([
            "status",
            "container_capabilities",
            "status",
            "ssh_info",
            "ssh_container_dial",
          ]);
        }),
    ),
);

it.live("sends zero IPC 10 ops to an IPC 9 helper and fails closed locally", () =>
  withHelper(
    (request) => {
      if (request.op === "status") {
        return { ...STATUS, ipc_version: 9 };
      }
      return new Refusal(`IPC 10 op ${String(request.op)} should never be sent to IPC 9 helper`);
    },
    (control, sent) =>
      Effect.gen(function* () {
        const slug = MeshControl.deriveContainerThreadSlug("thread:ipc9");
        expect(Exit.isFailure(yield* Effect.exit(control.containerCapabilities!()))).toBe(true);
        expect(
          Exit.isFailure(yield* Effect.exit(Effect.scoped(control.openContainerPolicy!()))),
        ).toBe(true);
        expect(
          Exit.isFailure(
            yield* Effect.exit(
              control.sshContainerDial!({ instanceId: "inst-a", threadSlug: slug }),
            ),
          ),
        ).toBe(true);
        expect(Exit.isFailure(yield* Effect.exit(control.sshInfoSelf!()))).toBe(true);
        // Only the initial status probe was sent; zero IPC 10 frames reached the IPC 9 helper.
        expect(sent.map((entry) => entry.op)).toEqual(["status"]);
      }),
  ),
);

it.live(
  "runs single-owner container_policy NDJSON mutations and delivers coalesced grant_state events",
  () => {
    const receivedFrames: Array<Record<string, unknown>> = [];
    const grantId = "a".repeat(64);
    return withRawHelper(
      (socket) => {
        let buffer = "";
        socket.on("data", (chunk) => {
          buffer += chunk.toString("utf8");
          let newline = buffer.indexOf("\n");
          while (newline >= 0) {
            const line = buffer.slice(0, newline);
            buffer = buffer.slice(newline + 1);
            const msg = JSON.parse(line) as Record<string, unknown>;
            receivedFrames.push(msg);
            if (msg.op === "status") {
              socket.end(
                `${JSON.stringify({ ok: true, value: { ...STATUS, ipc_version: 10 } })}\n`,
              );
            } else if (msg.op === "container_policy") {
              socket.write(`${JSON.stringify({ ok: true, value: { policy_epoch: 7 } })}\n`);
            } else if (msg.op === "broker_state") {
              socket.write(
                `${JSON.stringify({ ok: true, value: { seq: msg.seq, state: "ok" } })}\n`,
              );
            } else if (msg.op === "c2c_register") {
              socket.write(
                `${JSON.stringify({ ok: true, value: { seq: msg.seq, state: "registered" } })}\n`,
              );
              // Push an async Mesh -> Node grant_state event on the same policy stream.
              socket.write(
                `${JSON.stringify({
                  event: "grant_state",
                  policy_epoch: 7,
                  grant_id: grantId,
                  state: "attached",
                  reason: "ready",
                })}\n`,
              );
            } else if (msg.op === "grant_renew" || msg.op === "grant_revoke") {
              socket.write(
                `${JSON.stringify({ ok: true, value: { seq: msg.seq, state: "ok" } })}\n`,
              );
            }
            newline = buffer.indexOf("\n");
          }
        });
      },
      (control) =>
        Effect.scoped(
          Effect.gen(function* () {
            const expiresAtMs = (yield* Clock.currentTimeMillis) + 3_600_000;
            const session = yield* control.openContainerPolicy!();
            expect(session.policyEpoch).toBe(7);

            yield* session.brokerState({
              ready: true,
              meshBrokerApi: 1,
              c2c: true,
              containerSsh: false,
            });
            yield* session.c2cRegister({
              direction: "outbound",
              targetPeerId: "peer-b",
              sourceGeneration: 1,
              grant: {
                grantId,
                sourcePeerId: "peer-a",
                sourceThreadId: "t-src",
                targetThreadId: "t-dst",
                targetPort: 8080,
                expiresAtMs,
              },
            });
            const c2cFrame = receivedFrames.find((frame) => frame.op === "c2c_register");
            expect(c2cFrame).toBeDefined();
            expect(Object.hasOwn(c2cFrame!, "target_generation")).toBe(false);
            expect(c2cFrame?.source_generation).toBe(1);

            const firstEvent = yield* session.events.pipe(Stream.take(1), Stream.runCollect);
            expect([...firstEvent]).toEqual([
              {
                event: "grant_state",
                policy_epoch: 7,
                grant_id: grantId,
                state: "attached",
                reason: "ready",
              },
            ]);

            yield* session.grantRenew({ grantId, expiresAtMs: expiresAtMs + 60_000 });
            yield* session.grantRevoke({ grantId });
            expect(receivedFrames.map((frame) => frame.op)).toEqual([
              "status",
              "container_policy",
              "broker_state",
              "c2c_register",
              "grant_renew",
              "grant_revoke",
            ]);
          }),
        ),
    );
  },
);

it.live(
  "probes container_capabilities when status omits ipc_version, preserves >= 10 across later status frames, and caches legacy < 10 refusals",
  () =>
    Effect.gen(function* () {
      // (a) Pre-PR-#8 IPC 10 helper: status omits ipc_version, container_capabilities returns desktop_ipc: 10.
      yield* withHelper(
        (request) => {
          if (request.op === "status") {
            return STATUS;
          }
          if (request.op === "container_capabilities") {
            return { desktop_ipc: 10, c2c_api: 1, container_ssh_api: 1, broker_ready: true };
          }
          if (request.op === "ssh_info" && request.instance_id === STATUS.instance_id) {
            return { host_key: "ssh-ed25519 AAAAselfkey" };
          }
          return new Refusal("unexpected op");
        },
        (control, sent) =>
          Effect.gen(function* () {
            const caps = yield* control.containerCapabilities!();
            expect(caps.desktop_ipc).toBe(10);
            // Subsequent status frame omitting ipc_version MUST NOT downgrade observedIpcVersion.
            yield* control.status;
            const selfKey = yield* control.sshInfoSelf!(STATUS.instance_id);
            expect(selfKey.hostKey).toBe("ssh-ed25519 AAAAselfkey");
            expect(sent.map((entry) => entry.op)).toEqual([
              "status",
              "container_capabilities",
              "status",
              "ssh_info",
            ]);
          }),
      );

      // (b) Legacy helper omitting ipc_version that rejects container_capabilities caches < 10 so
      //     zero further IPC 10 ops reach the socket.
      yield* withHelper(
        (request) => {
          if (request.op === "status") {
            return STATUS;
          }
          if (request.op === "container_capabilities") {
            return new Refusal("unknown control operation");
          }
          return new Refusal(`unexpected op ${String(request.op)}`);
        },
        (control, sent) =>
          Effect.gen(function* () {
            const slug = MeshControl.deriveContainerThreadSlug("thread:legacy-omit");
            expect(Exit.isFailure(yield* Effect.exit(control.containerCapabilities!()))).toBe(true);
            expect(Exit.isFailure(yield* Effect.exit(control.containerCapabilities!()))).toBe(true);
            expect(
              Exit.isFailure(yield* Effect.exit(Effect.scoped(control.openContainerPolicy!()))),
            ).toBe(true);
            expect(
              Exit.isFailure(
                yield* Effect.exit(
                  control.sshContainerDial!({ instanceId: "inst-a", threadSlug: slug }),
                ),
              ),
            ).toBe(true);
            expect(Exit.isFailure(yield* Effect.exit(control.sshInfoSelf!()))).toBe(true);
            // Only the initial status + single container_capabilities probe hit the legacy socket.
            expect(sent.map((entry) => entry.op)).toEqual(["status", "container_capabilities"]);
          }),
      );
    }),
);

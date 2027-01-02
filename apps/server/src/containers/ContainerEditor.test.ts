import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { CommandId, ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerConfinementError } from "@noli/contracts/containers";
import { MeshError } from "@noli/contracts/mesh";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as MeshSsh from "../mesh/MeshSsh.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ContainerEditor from "./ContainerEditor.ts";
import * as ContainerEditorStore from "./ContainerEditorStore.ts";
import { containerThreadSlug } from "./ContainerPaths.ts";

const MINUTE_MS = 60_000;
const HOUR_MS = 60 * MINUTE_MS;
// Delegated threads' ids hold both characters a command line can't.
const THREAD = ThreadId.make("delegated:child%3A1");
const OTHER_THREAD = ThreadId.make("thread-2");
const SELF = "a".repeat(64);
const PEER = "b".repeat(64);

const layerDatabase = Layer.fresh(SqlitePersistence.layerMemory).pipe(
  Layer.provide(NodeServices.layer),
  Layer.orDie,
);
const layerStore = ContainerEditorStore.layer.pipe(Layer.provideMerge(layerDatabase));

const iso = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

/** The helper, the alias file and the thread's container, as one machine has them. */
const makeMachine = Effect.fnUntraced(function* () {
  const calls = yield* Queue.unbounded<string>();
  const machine = {
    /** What the helper and the alias file were told, in order. */
    calls,
    self: SELF as string | null,
    unavailable: null as string | null,
    generations: new Map<string, number>([
      [THREAD, 3],
      [OTHER_THREAD, 1],
    ]),
    leases: new Map<string, number>(),
    /** Who this machine is paired with, by the peer's instance id. */
    pairings: new Map<string, ContainerEditor.ContainerEditorPairing>([
      [PEER, { identity: "pairing-1", allowsEditors: true }],
    ]),
    register: (_binding: ContainerEditor.ContainerEditorBinding) =>
      Effect.void as Effect.Effect<void, ContainerEditor.ContainerEditorMeshError>,
    revoke: (_grantId: string) =>
      Effect.void as Effect.Effect<void, ContainerEditor.ContainerEditorMeshError>,
    /** Runs between a grant's activation and what its install does with it. */
    afterActivate: Effect.void as Effect.Effect<void>,
    dueQueries: 0,
  };
  const call = (text: string) => Effect.asVoid(Queue.offer(calls, text));
  const layerPorts = Layer.mergeAll(
    Layer.succeed(
      ContainerEditor.ContainerEditorMeshPort,
      ContainerEditor.ContainerEditorMeshPort.of({
        unavailable: Effect.sync(() => machine.unavailable),
        localInstanceId: Effect.sync(() => machine.self),
        currentPairing: (_direction, peer) => Effect.sync(() => machine.pairings.get(peer) ?? null),
        requestHelper: Effect.void,
        register: (binding) =>
          Effect.suspend(() => machine.register(binding)).pipe(
            Effect.andThen(
              Effect.sync(() => machine.leases.set(binding.grantId, binding.expiresAtMs)),
            ),
            Effect.andThen(call(`register ${binding.grantId}`)),
          ),
        renew: (grantId, expiresAtMs) =>
          Effect.sync(() => machine.leases.set(grantId, expiresAtMs)).pipe(
            Effect.andThen(call(`renew ${grantId}`)),
          ),
        revoke: (grantId) =>
          Effect.suspend(() => machine.revoke(grantId)).pipe(
            Effect.andThen(Effect.sync(() => machine.leases.delete(grantId))),
            Effect.andThen(call(`revoke ${grantId}`)),
          ),
        events: Stream.never,
      }),
    ),
    Layer.succeed(
      ContainerEditor.ContainerEditorSshPort,
      (() => {
        const aliases = new Map<string, string>();
        return ContainerEditor.ContainerEditorSshPort.of({
          aliasFor: ({ instanceId, threadSlug }) => {
            const host = `noli-container-box-${threadSlug}`;
            aliases.set(`${instanceId}:${threadSlug}`, host);
            return call(`alias ${threadSlug}`).pipe(Effect.as(host));
          },
          lookupAlias: ({ instanceId, threadSlug }) =>
            Effect.sync(() => aliases.get(`${instanceId}:${threadSlug}`) ?? null),
          drop: ({ instanceId, threadSlug }) => {
            aliases.delete(`${instanceId}:${threadSlug}`);
            return call(`drop ${threadSlug}`);
          },
          retain: () => Effect.void,
        });
      })(),
    ),
    Layer.succeed(
      ContainerEditor.ContainerEditorThreadPort,
      ContainerEditor.ContainerEditorThreadPort.of({
        runningGeneration: (threadId) =>
          Effect.sync(() => machine.generations.get(threadId) ?? null),
      }),
    ),
    Layer.effect(
      ContainerEditorStore.ContainerEditorStore,
      Effect.map(ContainerEditorStore.ContainerEditorStore, (store) => ({
        ...store,
        activate: (id, now) =>
          store.activate(id, now).pipe(Effect.tap(Effect.suspend(() => machine.afterActivate))),
        nextDueExpiry: () =>
          Effect.suspend(() => {
            machine.dueQueries += 1;
            return store.nextDueExpiry();
          }),
      })),
    ),
  );
  return {
    ...machine,
    machine,
    /** One run of the server: the service starts, `use` runs, and it stops in order. */
    run: <A, E, R>(
      use: (editor: ContainerEditor.ContainerEditor["Service"]) => Effect.Effect<A, E, R>,
    ) =>
      Effect.flatMap(ContainerEditor.ContainerEditor, use).pipe(
        Effect.provide(Layer.fresh(ContainerEditor.layer).pipe(Layer.provide(layerPorts))),
      ),
  };
});

type Editor = ContainerEditor.ContainerEditor["Service"];

/** Runs `trigger` and answers the grant's attachment once it has `status`. */
const until = Effect.fnUntraced(function* <A, E, R>(
  editor: Editor,
  grantId: string,
  status: ContainerEditor.ContainerEditorStatus,
  trigger: Effect.Effect<A, E, R>,
) {
  const seen = yield* editor.changes.pipe(
    Stream.filter((change) => change.grantId === grantId && change.status === status),
    Stream.runHead,
    Effect.forkChild({ startImmediately: true }),
  );
  yield* trigger;
  return yield* Effect.flatMap(Fiber.join(seen), Effect.fromOption);
});

const sessionReady = (policyEpoch = 1, instanceId = SELF) =>
  ({ _tag: "SessionReady", policyEpoch, instanceId }) as const;
const grantState = (
  grantId: string,
  state: "attached" | "detached" | "retired",
  options: { readonly policyEpoch?: number; readonly reason?: string } = {},
) =>
  ({
    _tag: "GrantState",
    policyEpoch: options.policyEpoch ?? 1,
    grantId,
    state,
    reason: options.reason ?? "",
  }) as const;

const local = (grantId: string, lifetimeMs?: number) =>
  ({
    grantId,
    threadId: THREAD,
    editor: "vscode",
    route: { direction: "local" },
    ...(lifetimeMs === undefined ? {} : { lifetimeMs }),
  }) as const;

/** A machine whose helper is up, with `grantId` open and ready. */
const openReady = (editor: Editor, grantId: string, lifetimeMs?: number) =>
  editor
    .onMeshEvent(sessionReady())
    .pipe(Effect.andThen(until(editor, grantId, "ready", editor.open(local(grantId, lifetimeMs)))));

const fromPeer = (grantId: string) =>
  ({
    ...local(grantId),
    threadId: OTHER_THREAD,
    route: { direction: "inbound", controllerInstanceId: PEER, pairingIdentity: "pairing-1" },
  }) as const;

describe("ContainerEditor leases", () => {
  it.effect("gives four hours, and refuses more than the limit instead of shortening it", () =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          const ready = yield* openReady(editor, "g1");
          expect(ready).toEqual({
            grantId: "g1",
            threadId: THREAD,
            generation: 3,
            instanceId: SELF,
            threadSlug: containerThreadSlug(THREAD),
            workspace: "/workspace",
            hardExpiresAt: iso(4 * HOUR_MS),
            disconnectExpiresAt: iso(30 * MINUTE_MS),
            status: "ready",
          });
          expect(ready.threadSlug).toMatch(/^[0-9a-f]{24}$/);
          expect(machine.leases.get("g1")).toBe(4 * HOUR_MS);

          const other = { ...local("g2"), threadId: OTHER_THREAD };
          const tooLong = yield* editor
            .open({ ...other, lifetimeMs: 24 * HOUR_MS + 1 })
            .pipe(Effect.flip);
          expect(tooLong._tag).toBe("ContainerEditorLeaseError");
          expect(yield* editor.get("g2")).toBeNull();
          const longest = yield* editor.open({ ...other, lifetimeMs: 24 * HOUR_MS });
          expect(longest.hardExpiresAt).toBe(iso(24 * HOUR_MS));
          expect((yield* editor.renew("g1", 25 * HOUR_MS).pipe(Effect.flip))._tag).toBe(
            "ContainerEditorLeaseError",
          );
        }),
      );
      // A policy's own, lower limit is the default's limit too.
      yield* run((editor) =>
        Effect.gen(function* () {
          const third = { ...local("g3"), threadId: ThreadId.make("thread-3") };
          machine.generations.set("thread-3", 1);
          expect(
            (yield* editor.open({ ...third, lifetimeMs: 2 * HOUR_MS }).pipe(Effect.flip))._tag,
          ).toBe("ContainerEditorLeaseError");
          expect((yield* editor.open(third)).hardExpiresAt).toBe(iso(HOUR_MS));
        }),
      ).pipe(Effect.provideService(ContainerEditor.ContainerEditorMaxLifetime, HOUR_MS));
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("starts the grace when the last connection closes, and only then", () =>
    Effect.gen(function* () {
      const { calls, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          const attached = yield* until(
            editor,
            "g1",
            "attached",
            editor.onMeshEvent(grantState("g1", "attached")),
          );
          expect(attached.disconnectExpiresAt).toBeUndefined();

          // One of several channels closed: the helper still counts a connection and says nothing.
          yield* TestClock.adjust("2 hours");
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          expect((yield* editor.get("g1"))?.status).toBe("attached");

          const closed = yield* until(
            editor,
            "g1",
            "disconnected",
            editor.onMeshEvent(grantState("g1", "detached")),
          );
          expect(closed.disconnectExpiresAt).toBe(iso(2 * HOUR_MS + 30 * MINUTE_MS));

          // A repeated event must not move the deadline, and a new connection stops the clock.
          yield* TestClock.adjust("10 minutes");
          yield* editor.onMeshEvent(grantState("g1", "detached"));
          expect((yield* editor.get("g1"))?.disconnectExpiresAt).toBe(closed.disconnectExpiresAt);
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* TestClock.adjust("1 hour");
          expect((yield* editor.get("g1"))?.status).toBe("attached");

          yield* editor.onMeshEvent(grantState("g1", "detached"));
          yield* until(editor, "g1", "expired", TestClock.adjust("30 minutes"));
          expect(yield* Queue.take(calls)).toBe("register g1");
          expect(yield* Queue.take(calls)).toBe("revoke g1");
          expect(yield* Queue.take(calls)).toBe(`drop ${containerThreadSlug(THREAD)}`);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("ends at the lease's end even while an editor is connected", () =>
    Effect.gen(function* () {
      const { calls, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1", HOUR_MS);
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* until(editor, "g1", "expired", TestClock.adjust("1 hour"));
          expect(yield* Queue.take(calls)).toBe("register g1");
          expect(yield* Queue.take(calls)).toBe("revoke g1");
          expect((yield* editor.renew("g1").pipe(Effect.flip))._tag).toBe(
            "ContainerEditorEndedError",
          );
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("ends a grant no editor ever connected with", () =>
    Effect.gen(function* () {
      const { run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* until(editor, "g1", "expired", TestClock.adjust("30 minutes"));
          const store = yield* ContainerEditorStore.ContainerEditorStore;
          expect((yield* store.get("g1"))?.revocationReason).toBe("not_connected");
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("renews a connected grant in place", () =>
    Effect.gen(function* () {
      const { calls, machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* TestClock.adjust("3 hours");
          const renewed = yield* editor.renew("g1");
          expect(renewed).toMatchObject({ status: "attached", hardExpiresAt: iso(7 * HOUR_MS) });
          // Told the new end, not asked to take the grant again, which would close the connection.
          expect(yield* Queue.take(calls)).toBe("register g1");
          expect(yield* Queue.take(calls)).toBe("renew g1");
          expect(machine.leases.get("g1")).toBe(7 * HOUR_MS);

          yield* TestClock.adjust("2 hours");
          expect((yield* editor.get("g1"))?.status).toBe("attached");
          // A shorter lease than it has changes nothing.
          expect((yield* editor.renew("g1", HOUR_MS)).hardExpiresAt).toBe(iso(7 * HOUR_MS));
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("answers before the helper does, and says why nothing can open here", () =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      const held = yield* Deferred.make<void>();
      machine.register = () => Deferred.await(held);
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* editor.onMeshEvent(sessionReady());
          expect((yield* editor.open(local("g1"))).status).toBe("preparing");
          // Revoking does not wait for the registration either.
          yield* editor.revoke("g1");
          expect((yield* editor.get("g1"))?.status).toBe("revoked");

          machine.unavailable = "Example Corp's policy does not allow opening containers.";
          const refused = yield* editor.open(local("g2")).pipe(Effect.flip);
          expect(refused.message).toBe(machine.unavailable);
          machine.unavailable = null;
          machine.generations.delete(THREAD);
          expect((yield* editor.open(local("g2")).pipe(Effect.flip))._tag).toBe(
            "ContainerEditorNotRunningError",
          );
          machine.self = null;
          expect((yield* editor.open(local("g2")).pipe(Effect.flip))._tag).toBe(
            "ContainerEditorUnavailableError",
          );

          const { route } = fromPeer("g3");
          const outbound = {
            direction: "outbound",
            targetInstanceId: PEER,
            pairingIdentity: "pairing-1",
            generation: 1,
          } as const;
          for (const wrong of [
            { ...route, controllerInstanceId: "build-box" },
            { ...route, pairingIdentity: " " },
            { ...outbound, targetInstanceId: PEER.toUpperCase() },
            { ...outbound, generation: 0 },
          ]) {
            expect(
              (yield* editor.open({ ...local("g3"), route: wrong }).pipe(Effect.flip))._tag,
            ).toBe("ContainerEditorRouteError");
          }
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );
});

describe("ContainerEditor revocation", () => {
  it.effect("ends a thread's and a pairing's grants for good", () =>
    Effect.gen(function* () {
      const { calls, run } = yield* makeMachine();
      const inbound = fromPeer("from-peer");
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* until(editor, "from-peer", "ready", editor.open(inbound));
          yield* editor.onMeshEvent(grantState("g1", "attached"));

          yield* editor.endForThread(THREAD, "settled");
          expect((yield* editor.get("g1"))?.status).toBe("revoked");
          expect((yield* editor.get("from-peer"))?.status).toBe("ready");
          yield* editor.endForPairing("pairing-1", "role_lost");
          expect((yield* editor.get("from-peer"))?.status).toBe("revoked");
          expect([...(yield* Queue.takeN(calls, 5))].toSorted()).toEqual([
            `drop ${containerThreadSlug(THREAD)}`,
            "register from-peer",
            "register g1",
            "revoke from-peer",
            "revoke g1",
          ]);

          // Nothing brings one back: not a late event, a renewal, or the same request again.
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          expect((yield* editor.renew("g1").pipe(Effect.flip))._tag).toBe(
            "ContainerEditorEndedError",
          );
          expect((yield* editor.open(local("g1"))).status).toBe("revoked");
          expect((yield* editor.open(inbound)).status).toBe("revoked");
          expect(Exit.isFailure(yield* Effect.exit(editor.sshAlias("g1")))).toBe(true);
          expect(yield* editor.list(THREAD)).toEqual([]);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("takes a grant to the old container back before it registers the new one", () =>
    Effect.gen(function* () {
      const { calls, machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          // The same container again is the same grant.
          expect((yield* editor.open(local("again"))).grantId).toBe("g1");

          machine.generations.set(THREAD, 4);
          const replaced = yield* until(editor, "g2", "ready", editor.open(local("g2")));
          expect(replaced.generation).toBe(4);
          expect((yield* editor.get("g1"))?.status).toBe("revoked");
          const order = yield* Queue.takeAll(calls);
          expect(order.filter((call) => !call.startsWith("drop"))).toEqual([
            "register g1",
            "revoke g1",
            "register g2",
          ]);
          expect(yield* editor.sshAlias("g2")).toBe(
            `noli-container-box-${containerThreadSlug(THREAD)}`,
          );
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("keeps a grant through a lost helper, and not through a new identity", () =>
    Effect.gen(function* () {
      const { calls, machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* TestClock.adjust("1 hour");

          yield* editor.onMeshEvent({ _tag: "SessionLost" });
          expect(yield* editor.get("g1")).toMatchObject({
            status: "preparing",
            disconnectExpiresAt: iso(HOUR_MS + 30 * MINUTE_MS),
          });
          const back = yield* until(
            editor,
            "g1",
            "disconnected",
            editor.onMeshEvent(sessionReady(2)),
          );
          expect(back.hardExpiresAt).toBe(iso(4 * HOUR_MS));
          expect(machine.leases.get("g1")).toBe(4 * HOUR_MS);
          // Said by the session before: that connection is long gone.
          yield* editor.onMeshEvent(grantState("g1", "attached", { policyEpoch: 1 }));
          expect((yield* editor.get("g1"))?.status).toBe("disconnected");

          yield* editor.onMeshEvent(sessionReady(3, PEER));
          expect((yield* editor.get("g1"))?.status).toBe("revoked");
          expect(yield* Queue.takeN(calls, 3)).toEqual(["register g1", "register g1", "revoke g1"]);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("follows what the helper retired by itself", () =>
    Effect.gen(function* () {
      const { calls, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* editor.onMeshEvent(grantState("g1", "retired", { reason: "pairing_changed" }));
          const store = yield* ContainerEditorStore.ContainerEditorStore;
          expect(yield* store.get("g1")).toMatchObject({
            state: "revoked",
            revocationReason: "pairing_changed",
          });
          // The helper already has it retired.
          expect(yield* Queue.takeN(calls, 2)).toEqual([
            "register g1",
            `drop ${containerThreadSlug(THREAD)}`,
          ]);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );
});

describe("ContainerEditor ordering", () => {
  it.effect("never calls a grant ready once it ended, however late its install finishes", () =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          const seen: Array<string> = [];
          yield* editor.changes.pipe(
            Stream.filter((change) => change.grantId === "g1"),
            Stream.runForEach((change) => Effect.sync(() => seen.push(change.status))),
            Effect.forkChild({ startImmediately: true }),
          );
          yield* editor.onMeshEvent(sessionReady());
          // The install has read a live grant, and acts on what it read after the revocation.
          machine.afterActivate = editor.revoke("g1");
          yield* until(editor, "g1", "revoked", editor.open(local("g1")));
          machine.afterActivate = Effect.void;
          yield* until(editor, "g2", "ready", editor.open(local("g2")));
          expect(seen).toEqual(["preparing", "revoked"]);
          expect((yield* editor.get("g1"))?.status).toBe("revoked");
          expect([...machine.leases.keys()]).toEqual(["g2"]);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("writes an alias only after those of ended grants are gone", () =>
    Effect.gen(function* () {
      const { calls, machine, run } = yield* makeMachine();
      const held = yield* Deferred.make<void>();
      machine.revoke = (grantId) => (grantId === "g1" ? Deferred.await(held) : Effect.void);
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* editor.revoke("g1");
          yield* editor.open(local("g2"));
          // Ended too, before the first one was taken back.
          yield* editor.revoke("g2");
          yield* editor.open(local("g3"));
          const alias = yield* Effect.forkChild(editor.sshAlias("g3"), { startImmediately: true });
          yield* until(editor, "g3", "ready", Deferred.succeed(held, undefined));
          yield* Fiber.join(alias);
          const order = yield* Queue.takeAll(calls);
          // The alias is the container's, so the live grant's use of it keeps it.
          expect(order.at(-1)).toMatch(/^(?:alias|register g3)/);
          expect(order.indexOf("register g3")).toBeGreaterThan(order.indexOf("revoke g1"));
          expect(order).not.toContain("register g2");
          expect(order.slice(order.findIndex((call) => call.startsWith("alias")))).not.toContain(
            `drop ${containerThreadSlug(THREAD)}`,
          );
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );
});

describe("ContainerEditor after a restart", () => {
  it.effect("goes on with what is left of the lease", () =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* openReady(editor, "g1");
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* TestClock.adjust("1 hour");
        }),
      );
      // Stopped in order, which closed the connection: the grace began then.
      yield* TestClock.adjust("20 minutes");
      machine.leases.clear();
      yield* run((editor) =>
        Effect.gen(function* () {
          const waiting = yield* editor.get("g1");
          expect(waiting).toMatchObject({
            status: "preparing",
            hardExpiresAt: iso(4 * HOUR_MS),
            disconnectExpiresAt: iso(HOUR_MS + 30 * MINUTE_MS),
          });
          yield* until(editor, "g1", "disconnected", editor.onMeshEvent(sessionReady(2)));
          expect(machine.leases.get("g1")).toBe(4 * HOUR_MS);
          yield* until(editor, "g1", "expired", TestClock.adjust("10 minutes"));
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect(
    "ends what it can't prove: a lost disconnect, a passed deadline, another container",
    () =>
      Effect.gen(function* () {
        const { machine, run } = yield* makeMachine();
        const store = yield* ContainerEditorStore.ContainerEditorStore;
        const row = (id: string, threadId: ThreadId, disconnectMinutes: number) =>
          store.insert({
            id,
            threadId,
            generation: machine.generations.get(threadId)!,
            controllerInstanceId: SELF,
            targetInstanceId: SELF,
            direction: "local",
            pairingIdentity: null,
            editor: "ssh",
            issuedAt: iso(0),
            hardExpiresAt: iso(4 * HOUR_MS),
            disconnectExpiresAt: iso(disconnectMinutes * MINUTE_MS),
          });
        machine.generations.set("thread-3", 1);
        // As a killed server leaves them: connected, long overdue, and for a container since rebuilt.
        yield* row("connected", THREAD, 30);
        yield* store.markAttached("connected", iso(MINUTE_MS));
        yield* row("overdue", OTHER_THREAD, 30);
        yield* row("rebuilt", ThreadId.make("thread-3"), 90);
        machine.generations.set("thread-3", 2);
        yield* TestClock.adjust("1 hour");

        yield* run((editor) =>
          Effect.gen(function* () {
            expect((yield* editor.get("connected"))?.status).toBe("revoked");
            expect((yield* editor.get("overdue"))?.status).toBe("expired");
            yield* until(editor, "rebuilt", "revoked", editor.onMeshEvent(sessionReady()));
            expect([...machine.leases.keys()]).toEqual([]);
          }),
        );
      }).pipe(Effect.provide(layerStore)),
  );

  it.effect.each([
    ["pairing_replaced", { identity: "pairing-2", allowsEditors: true }],
    ["role_lost", { identity: "pairing-1", allowsEditors: false }],
    ["unpaired", null],
  ] as const)("does not carry a grant past a pairing that changed meanwhile: %s", ([reason, now]) =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      yield* run((editor) =>
        editor
          .onMeshEvent(sessionReady())
          .pipe(Effect.andThen(until(editor, "g1", "ready", editor.open(fromPeer("g1"))))),
      );
      // Paired again, or not, while the server was down: no event will ever say so.
      machine.leases.clear();
      machine.pairings.delete(PEER);
      if (now !== null) machine.pairings.set(PEER, now);
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* until(editor, "g1", "revoked", editor.onMeshEvent(sessionReady(2)));
          const store = yield* ContainerEditorStore.ContainerEditorStore;
          expect((yield* store.get("g1"))?.revocationReason).toBe(reason);
          expect(machine.leases.size).toBe(0);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("asks the database nothing while no grant is open, and once for each deadline", () =>
    Effect.gen(function* () {
      const { machine, run } = yield* makeMachine();
      yield* run((editor) =>
        Effect.gen(function* () {
          yield* TestClock.adjust("24 hours");
          expect(machine.dueQueries).toBe(1);

          yield* openReady(editor, "g1");
          yield* editor.onMeshEvent(grantState("g1", "attached"));
          yield* TestClock.adjust("31 minutes");
          const settled = machine.dueQueries;
          yield* TestClock.adjust("3 hours");
          expect(machine.dueQueries).toBe(settled);
        }),
      );
    }).pipe(Effect.provide(layerStore)),
  );
});

describe("ContainerEditorStore", () => {
  const grant = (id: string) =>
    ({
      id,
      threadId: THREAD,
      generation: 3,
      controllerInstanceId: PEER,
      targetInstanceId: SELF,
      direction: "inbound",
      pairingIdentity: "pairing-1",
      editor: "cursor",
      issuedAt: iso(0),
      hardExpiresAt: iso(HOUR_MS),
      disconnectExpiresAt: iso(30 * MINUTE_MS),
    }) as const;

  it.effect("tells a repeated delivery from a conflicting one, and allows one live binding", () =>
    Effect.gen(function* () {
      const store = yield* ContainerEditorStore.ContainerEditorStore;
      const sql = yield* SqlClient.SqlClient;
      expect((yield* store.insert(grant("g1"))).outcome).toBe("inserted");
      // A retry never starts the lease over.
      const repeated = yield* store.insert({ ...grant("g1"), hardExpiresAt: iso(9 * HOUR_MS) });
      expect(repeated).toMatchObject({
        outcome: "duplicate",
        grant: { hardExpiresAt: iso(HOUR_MS), revision: 1 },
      });
      expect((yield* store.insert({ ...grant("g1"), generation: 4 })).outcome).toBe("conflict");
      expect(yield* store.insert(grant("g2"))).toMatchObject({
        outcome: "bound",
        grant: { id: "g1" },
      });
      const second = sql`
        INSERT INTO container_editor_grants (
          id, thread_id, generation, controller_instance_id, target_instance_id, direction,
          pairing_identity, editor, desired_state, issued_at, hard_expires_at, updated_at
        ) VALUES (
          'g3', ${THREAD}, 3, ${PEER}, ${SELF}, 'inbound', 'pairing-1', 'ssh', 'active',
          ${iso(0)}, ${iso(HOUR_MS)}, ${iso(0)}
        )
      `;
      expect(Exit.isFailure(yield* Effect.exit(second))).toBe(true);
      // Nothing from another machine is ever without the pairing that allowed it.
      const unpaired = store.insert({
        ...grant("g4"),
        threadId: OTHER_THREAD,
        pairingIdentity: null,
      });
      expect(Exit.isFailure(yield* Effect.exit(unpaired))).toBe(true);

      const ended = { id: "g1", state: "revoked", reason: "revoked", now: iso(1) } as const;
      expect((yield* store.end(ended))?.state).toBe("revoked");
      expect((yield* store.insert(grant("g2"))).outcome).toBe("inserted");

      // Ended is final, whatever arrives late.
      expect(yield* store.activate("g1", iso(2))).toBeNull();
      expect(yield* store.markAttached("g1", iso(2))).toBeNull();
      expect(yield* store.markDetached("g1", iso(2), iso(3))).toBeNull();
      expect(
        yield* store.renew({
          id: "g1",
          revision: 2,
          now: iso(2),
          hardExpiresAt: iso(2 * HOUR_MS),
          disconnectExpiresAt: null,
        }),
      ).toBeNull();
      expect(yield* store.end({ ...ended, state: "expired" })).toBeNull();
      expect(yield* store.insert(grant("g1"))).toMatchObject({
        outcome: "duplicate",
        grant: { state: "revoked", revocationReason: "revoked" },
      });
    }).pipe(Effect.provide(layerStore)),
  );

  it.effect("names the earliest deadline of a live grant", () =>
    Effect.gen(function* () {
      const store = yield* ContainerEditorStore.ContainerEditorStore;
      expect(yield* store.nextDueExpiry()).toBeNull();
      yield* store.insert(grant("g1"));
      expect(yield* store.nextDueExpiry()).toBe(iso(30 * MINUTE_MS));
      // A connection that never opened can't close, and must not buy the grant more time.
      expect(yield* store.markDetached("g1", iso(1), iso(HOUR_MS))).toBeNull();
      expect(yield* store.nextDueExpiry()).toBe(iso(30 * MINUTE_MS));
      yield* store.markAttached("g1", iso(1));
      expect(yield* store.nextDueExpiry()).toBe(iso(HOUR_MS));
      expect(yield* store.markDetached("g1", iso(HOUR_MS), iso(2 * HOUR_MS))).toBeNull();
      expect(yield* store.expireDue(iso(HOUR_MS - 1))).toEqual([]);
    }).pipe(Effect.provide(layerStore)),
  );
});

describe("M4-C1: Flat editor RPC service methods & consent gates", () => {
  it.effect(
    "enforces trustContainer and manageSshConfig consent gates, builds flat wire aliases/URIs, supports renew/revoke/status/subscribe, and handles inbound Mesh callers",
    () =>
      Effect.gen(function* () {
        const { machine, run } = yield* makeMachine();
        yield* run((editor) =>
          Effect.gen(function* () {
            yield* editor.onMeshEvent(sessionReady());

            // 1. trustContainer MUST be true.
            const untrusted = yield* Effect.exit(
              editor.grantEditor({
                commandId: CommandId.make("cmd-untrusted"),
                threadId: THREAD,
                editor: "ssh",
                trustContainer: false,
              }),
            );
            expect(Exit.isFailure(untrusted)).toBe(true);
            if (Exit.isFailure(untrusted)) {
              const err = Cause.squash(untrusted.cause);
              expect(err).toBeInstanceOf(ContainerConfinementError);
              expect((err as ContainerConfinementError).code).toBe("editor_consent_required");
            }

            // 2. vscode and cursor REQUIRE manageSshConfig: true.
            for (const kind of ["vscode", "cursor"] as const) {
              const noSshConsent = yield* Effect.exit(
                editor.grantEditor({
                  commandId: CommandId.make(`cmd-no-ssh-${kind}`),
                  threadId: THREAD,
                  editor: kind,
                  trustContainer: true,
                }),
              );
              expect(Exit.isFailure(noSshConsent)).toBe(true);
              if (Exit.isFailure(noSshConsent)) {
                const err = Cause.squash(noSshConsent.cause);
                expect(err).toBeInstanceOf(ContainerConfinementError);
                expect((err as ContainerConfinementError).code).toBe("editor_consent_required");
              }
            }

            // 3. subscribeEditor pushes initial empty snapshot, then live updates through grant + revoke.
            let sawActiveSnapshot = false;
            const liveUpdates = yield* editor.subscribeEditor(THREAD).pipe(
              Stream.takeUntil((snap) => {
                if (snap.attachments.length > 0) {
                  sawActiveSnapshot = true;
                  return false;
                }
                return sawActiveSnapshot;
              }),
              Stream.runCollect,
              Effect.forkChild({ startImmediately: true }),
            );

            // 4. vscode grant with both consents returns flat wire fields + URI + ssh command.
            const waitReady = yield* editor.changes.pipe(
              Stream.filter((item) => item.grantId === "cmd-vscode-ok" && item.status === "ready"),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            const granted = yield* editor.grantEditor({
              commandId: CommandId.make("cmd-vscode-ok"),
              threadId: THREAD,
              editor: "vscode",
              trustContainer: true,
              manageSshConfig: true,
            });
            yield* Fiber.join(waitReady);
            const slug = containerThreadSlug(THREAD);
            expect(granted).toMatchObject({
              grantId: "cmd-vscode-ok",
              threadId: THREAD,
              generation: 3,
              instanceId: SELF,
              threadSlug: slug,
              workspace: "/workspace",
              editor: "vscode",
              sshAlias: `noli-container-box-${slug}`,
              sshCommand: `ssh -t noli-container-box-${slug}`,
              editorUri: `vscode://vscode-remote/ssh-remote+noli-container-box-${slug}/workspace`,
            });

            // Reusing an existing live grant for another editor returns the requested editor's URI.
            const reusedAsCursor = yield* editor.grantEditor({
              commandId: CommandId.make("cmd-cursor-reuse"),
              threadId: THREAD,
              editor: "cursor",
              trustContainer: true,
              manageSshConfig: true,
            });
            expect(reusedAsCursor.grantId).toBe(granted.grantId);
            expect(reusedAsCursor.editor).toBe("cursor");
            expect(reusedAsCursor.editorUri).toBe(
              `cursor://vscode-remote/ssh-remote+noli-container-box-${slug}/workspace`,
            );

            // 5. editorStatus returns active attachment and availability read-only.
            const status = yield* editor.editorStatus(THREAD);
            expect(status.editorSshAvailable).toBe(true);
            expect(status.unavailableReason).toBeNull();
            expect(status.managedPolicyAllowsEditors).toBe(true);
            expect(status.attachments).toHaveLength(1);
            expect(status.attachments[0]?.sshAlias).toBe(`noli-container-box-${slug}`);

            // 6. Mark grant attached before advancing 1h past the 30m connect window, then renewEditor.
            yield* editor.onMeshEvent(grantState(granted.grantId, "attached"));
            yield* TestClock.adjust("1 hour");
            const renewed = yield* editor.renewEditor({
              commandId: CommandId.make("cmd-vscode-renew"),
              grantId: granted.grantId,
              lifetimeMs: 6 * HOUR_MS,
            });
            expect(renewed.hardExpiresAt).toBe(iso(7 * HOUR_MS));
            expect(renewed.sshAlias).toBe(`noli-container-box-${slug}`);

            // 7. revokeEditor revokes cleanly and pushes empty snapshot to subscribeEditor.
            const revoked = yield* editor.revokeEditor({
              commandId: CommandId.make("cmd-vscode-revoke"),
              grantId: granted.grantId,
            });
            expect(revoked).toEqual({ commandId: "cmd-vscode-revoke", revoked: true });
            expect((yield* editor.editorStatus(THREAD)).attachments).toEqual([]);

            const snapshots = [...(yield* Fiber.join(liveUpdates))];
            expect(snapshots[0]?.attachments).toHaveLength(0);
            expect(snapshots.some((snap) => snap.attachments.length === 1)).toBe(true);
            expect(snapshots.at(-1)?.attachments).toHaveLength(0);

            // 8. Inbound Mesh controller grant returns null local alias/URI, and refuses chat-only role.
            const inboundDenied = yield* Effect.exit(
              editor.grantEditor(
                {
                  commandId: CommandId.make("cmd-inbound-chat"),
                  threadId: THREAD,
                  editor: "ssh",
                  trustContainer: true,
                },
                {
                  meshController: {
                    controllerId: PEER,
                    generation: "gen-1",
                    role: "control_no_ssh",
                  },
                },
              ),
            );
            expect(Exit.isFailure(inboundDenied)).toBe(true);

            machine.pairings.set(PEER, { identity: `${PEER}:gen-1`, allowsEditors: true });
            const waitInboundReady = yield* editor.changes.pipe(
              Stream.filter((item) => item.grantId === "cmd-inbound-ok" && item.status === "ready"),
              Stream.runHead,
              Effect.forkChild({ startImmediately: true }),
            );
            const inboundOk = yield* editor.grantEditor(
              {
                commandId: CommandId.make("cmd-inbound-ok"),
                threadId: THREAD,
                editor: "ssh",
                trustContainer: true,
              },
              {
                meshController: {
                  controllerId: PEER,
                  generation: "gen-1",
                  role: "control",
                },
              },
            );
            yield* Fiber.join(waitInboundReady);
            expect(inboundOk.sshAlias).toBeNull();
            expect(inboundOk.sshCommand).toBeNull();
            expect(inboundOk.editorUri).toBeNull();
            expect((yield* editor.get("cmd-inbound-ok"))?.status).toBe("ready");
          }),
        );
      }).pipe(Effect.provide(layerStore)),
  );

  it.effect(
    "avoids local_only cold-start deadlock with absent ~/.ssh/config, populates alias on SessionReady, and rolls back newly created grants on alias failure",
    () =>
      Effect.gen(function* () {
        // (a) Cold start: ~/.ssh/config is absent and helper is not yet running when grantEditor is called.
        const events: Array<string> = [];
        let helperStarted = false;
        let sshConfigState: "absent" | "included" = "absent";
        const aliases = new Map<string, string>();
        let aliasFailureReason: MeshError["reason"] | null = null;

        const coldPorts = Layer.mergeAll(
          Layer.succeed(
            ContainerEditor.ContainerEditorMeshPort,
            ContainerEditor.ContainerEditorMeshPort.of({
              unavailable: Effect.succeed(null),
              localInstanceId: Effect.succeed(SELF),
              currentPairing: () => Effect.succeed(null),
              requestHelper: Effect.sync(() => {
                events.push("requestHelper");
              }),
              register: () => Effect.void,
              renew: () => Effect.void,
              revoke: (grantId) =>
                Effect.sync(() => {
                  events.push(`revoke:${grantId}`);
                }),
              events: Stream.never,
            }),
          ),
          Layer.succeed(
            ContainerEditor.ContainerEditorSshPort,
            ContainerEditor.ContainerEditorSshPort.of({
              aliasFor: ({ instanceId, threadSlug }) => {
                if (aliasFailureReason !== null) {
                  return Effect.fail(
                    new MeshError({ reason: aliasFailureReason, detail: "alias failed" }),
                  );
                }
                if (!helperStarted) {
                  return Effect.fail(
                    new MeshError({ reason: "unavailable", detail: "helper starting" }),
                  );
                }
                const alias = `noli-container-cold-${threadSlug}`;
                aliases.set(`${instanceId}:${threadSlug}`, alias);
                events.push("aliasFor:ok");
                return Effect.succeed(alias);
              },
              lookupAlias: ({ instanceId, threadSlug }) =>
                Effect.sync(() => aliases.get(`${instanceId}:${threadSlug}`) ?? null),
              drop: ({ instanceId, threadSlug }) =>
                Effect.sync(() => {
                  aliases.delete(`${instanceId}:${threadSlug}`);
                }),
              retain: () => Effect.void,
            }),
          ),
          Layer.succeed(
            ContainerEditor.ContainerEditorThreadPort,
            ContainerEditor.ContainerEditorThreadPort.of({
              runningGeneration: () => Effect.succeed(1),
            }),
          ),
          Layer.succeed(
            MeshSsh.MeshSsh,
            MeshSsh.MeshSsh.of({
              status: Effect.sync(() => ({
                config: sshConfigState,
                configPath: "/home/user/.ssh/config",
                includeLines: [],
                machines: [],
              })),
              refresh: Effect.suspend(() => {
                events.push("ssh.refresh");
                if (!helperStarted) {
                  return Effect.fail(
                    new MeshError({ reason: "unavailable", detail: "helper starting" }),
                  );
                }
                sshConfigState = "included";
                return Effect.void;
              }),
              aliases: Effect.succeed([]),
            } as unknown as MeshSsh.MeshSsh["Service"]),
          ),
        );

        yield* Effect.gen(function* () {
          const editor = yield* ContainerEditor.ContainerEditor;
          const slug = containerThreadSlug(THREAD);

          const waitPopulated = yield* editor.subscribeEditor(THREAD).pipe(
            Stream.filter(
              (snap) =>
                snap.attachments.length === 1 &&
                snap.attachments[0]?.status === "ready" &&
                snap.attachments[0]?.sshAlias !== null,
            ),
            Stream.runHead,
            Effect.forkChild({ startImmediately: true }),
          );

          // Cold start: requestHelper runs BEFORE ssh.refresh, and preparing state returns cleanly.
          const preparing = yield* editor.grantEditor({
            commandId: CommandId.make("cmd-cold-start"),
            threadId: THREAD,
            editor: "vscode",
            trustContainer: true,
            manageSshConfig: true,
          });
          expect(preparing.status).toBe("preparing");
          expect(preparing.sshAlias).toBeNull();
          expect(preparing.editorUri).toBeNull();
          expect(events.indexOf("requestHelper")).toBeGreaterThanOrEqual(0);
          expect(events.indexOf("requestHelper")).toBeLessThan(events.indexOf("ssh.refresh"));

          // Once the local_only helper starts and SessionReady fires, alias/URI are materialized!
          helperStarted = true;
          yield* editor.onMeshEvent(sessionReady());
          const populated = yield* Fiber.join(waitPopulated);
          expect(populated._tag).toBe("Some");
          if (populated._tag === "Some") {
            expect(populated.value.attachments[0]).toMatchObject({
              grantId: "cmd-cold-start",
              status: "ready",
              sshAlias: `noli-container-cold-${slug}`,
              sshCommand: `ssh -t noli-container-cold-${slug}`,
              editorUri: `vscode://vscode-remote/ssh-remote+noli-container-cold-${slug}/workspace`,
            });
          }

          // (b) Alias failure on a NEW grant revokes that newly created grant (no lease leak).
          aliasFailureReason = "rejected";
          const failedNew = yield* Effect.exit(
            editor.grantEditor({
              commandId: CommandId.make("cmd-alias-fail"),
              threadId: OTHER_THREAD,
              editor: "vscode",
              trustContainer: true,
              manageSshConfig: true,
            }),
          );
          expect(Exit.isFailure(failedNew)).toBe(true);
          expect((yield* editor.get("cmd-alias-fail"))?.status).toBe("revoked");
          expect((yield* editor.editorStatus(OTHER_THREAD)).attachments).toEqual([]);

          // (c) Alias failure when reusing an ALREADY live grant does NOT revoke the existing grant.
          const failedReuse = yield* Effect.exit(
            editor.grantEditor({
              commandId: CommandId.make("cmd-reuse-fail"),
              threadId: THREAD,
              editor: "cursor",
              trustContainer: true,
              manageSshConfig: true,
            }),
          );
          expect(Exit.isFailure(failedReuse)).toBe(true);
          expect((yield* editor.get("cmd-cold-start"))?.status).toBe("ready");
        }).pipe(Effect.provide(Layer.fresh(ContainerEditor.layer).pipe(Layer.provide(coldPorts))));
      }).pipe(Effect.provide(layerStore)),
  );
});

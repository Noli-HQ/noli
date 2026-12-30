import { createEnvironmentRpcCommand } from "@noli/client-runtime/state/runtime";
import { EnvironmentAuthorizationError } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { MeshError, meshUpdateRunning, type MeshUpdateStatus } from "@noli/contracts/mesh";
import { WS_METHODS } from "@noli/contracts/rpc";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import type * as AtomRegistry from "effect/reactivity/AtomRegistry";

import { connectionAtomRuntime } from "../connection/runtime";
import { getDocumentActivity, subscribeDocumentReturn } from "../lib/documentActivity";
import { type AskedCheck, followUpdate } from "./followUpdate";

// A headless server keeps a release check for 30 minutes; asking a little later never hits that one.
const RECHECK_MS = 35 * 60 * 1000;
const FIRST_RETRY_MS = 30 * 1000;
// A follow outlives a sidebar that closes or a connection that drops while the server restarts.
const FOLLOW_IDLE_TTL = "5 minutes";
// Atom.family needs a primitive key; environment and instance ids hold no NUL.
const KEY_DELIMITER = "\u0000";
const updateKey = (environmentId: EnvironmentId, instanceId: string | null) =>
  `${environmentId}${KEY_DELIMITER}${instanceId ?? ""}`;

/** Asks a paired server through this machine's server, over Mesh, or that server itself. */
const meshUpdateStatus = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "environment-data:mesh:update-status",
  tag: WS_METHODS.meshUpdateStatus,
});

export const meshRequestUpdate = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "environment-data:mesh:request-update",
  tag: WS_METHODS.meshRequestUpdate,
  concurrency: {
    mode: "singleFlight",
    key: ({ environmentId, input }) => `${environmentId}${KEY_DELIMITER}${input.instanceId ?? ""}`,
  },
});

const isMeshError = Schema.is(MeshError);
const isAuthorizationError = Schema.is(EnvironmentAuthorizationError);
/** The server answered that this device may not update it, unlike one that is only away. */
export const isUpdateRefusal = (error: unknown) =>
  isAuthorizationError(error) ||
  (isMeshError(error) && (error.reason === "chat_only" || error.reason === "denied"));

const whenVisible = Effect.callback<void>((resume) => {
  if (getDocumentActivity().visible) return resume(Effect.void);
  const stop = subscribeDocumentReturn(() => {
    stop();
    resume(Effect.void);
  });
  return Effect.sync(stop);
});

/** The answer an update was accepted with, which its next follow starts from. */
const acceptedFamily = Atom.family((key: string) =>
  Atom.make<MeshUpdateStatus | null>(null).pipe(Atom.withLabel(`mesh:update-accepted:${key}`)),
);

let askedChecks = 0;
const askedCheckFamily = Atom.family((key: string) =>
  Atom.make<AskedCheck | null>(null).pipe(
    Atom.keepAlive,
    Atom.withLabel(`mesh:update-check-asked:${key}`),
  ),
);

/** A server's update status, followed while its update or check runs; see `followUpdate`. */
const serverUpdateFamily = Atom.family((key: string) => {
  const [environmentId = "", instanceId = ""] = key.split(KEY_DELIMITER);
  return Atom.make((get) => {
    const known = get.registry.get(acceptedFamily(key));
    if (known !== null) get.registry.set(acceptedFamily(key), null);
    const { registry } = get;
    const asked = registry.get(askedCheckFamily(key));
    const ask = (check: boolean) =>
      meshUpdateStatus.run(registry, {
        environmentId: environmentId as EnvironmentId,
        input: { ...(instanceId === "" ? {} : { instanceId }), ...(check ? { check } : {}) },
      });
    // An ask that another refresh cut off has no answer, so the next one carries the check.
    const settle = (check: AskedCheck, interrupted: boolean) =>
      Effect.sync(() => {
        const current = registry.get(askedCheckFamily(key));
        if (interrupted || current?.id !== check.id) return;
        registry.set(askedCheckFamily(key), { ...check, answered: true });
      });
    return followUpdate({
      ask: ask(false),
      ...(asked === null || asked.answered
        ? {}
        : {
            first: ask(true).pipe(Effect.onExit((exit) => settle(asked, Exit.hasInterrupts(exit)))),
          }),
      known,
      whenVisible,
      refused: isUpdateRefusal,
    });
  }).pipe(Atom.setIdleTTL(FOLLOW_IDLE_TTL), Atom.withLabel(`mesh:update:${instanceId}`));
});

/** `instanceId` null: the update of the server that answers, `environmentId` itself. */
export const meshServerUpdateAtom = (environmentId: EnvironmentId, instanceId: string | null) =>
  serverUpdateFamily(updateKey(environmentId, instanceId));

/** Shows the status a server accepted its update with, at once, and follows it from there. */
export function followServerUpdate(
  registry: AtomRegistry.AtomRegistry,
  environmentId: EnvironmentId,
  instanceId: string | null,
  accepted: MeshUpdateStatus,
): void {
  const key = updateKey(environmentId, instanceId);
  registry.set(acceptedFamily(key), accepted);
  // Following the update cuts off a check that had no answer yet, and nothing asks it again.
  const asked = registry.get(askedCheckFamily(key));
  if (asked !== null) registry.set(askedCheckFamily(key), { ...asked, answered: true });
  registry.refresh(serverUpdateFamily(key));
}

/**
 * Has each server look for a release now; `null` is `environmentId` itself. One whose update runs
 * is left alone: asking anew could meet its restart and lose sight of it.
 */
export function checkForServerUpdates(
  registry: AtomRegistry.AtomRegistry,
  environmentId: EnvironmentId,
  instanceIds: ReadonlyArray<string | null>,
): void {
  for (const instanceId of instanceIds) {
    const key = updateKey(environmentId, instanceId);
    const update = serverUpdateFamily(key);
    const current = registry.get(update);
    if (AsyncResult.isSuccess(current) && meshUpdateRunning(current.value)) continue;
    registry.set(askedCheckFamily(key), { id: ++askedChecks, answered: false });
    registry.refresh(update);
  }
}

export const serverCheckAskedAtom = (environmentId: EnvironmentId, instanceId: string | null) =>
  askedCheckFamily(updateKey(environmentId, instanceId));

/**
 * While something shows it, asks for the status again every 35 minutes that the window is visible,
 * on the return to a window hidden for longer, and sooner after a server that did not answer.
 */
export const meshServerUpdateRecheckAtom = Atom.family(
  (update: ReturnType<typeof meshServerUpdateAtom>) =>
    Atom.make((get) => {
      let askedAt = Date.now();
      let retryMs = FIRST_RETRY_MS;
      let retry: ReturnType<typeof setTimeout> | undefined;
      let missedWhileHidden = false;
      const ask = () => {
        const current = get.registry.get(update);
        if (!getDocumentActivity().visible) {
          missedWhileHidden = true;
          return;
        }
        missedWhileHidden = false;
        if (AsyncResult.isSuccess(current) && meshUpdateRunning(current.value)) return;
        askedAt = Date.now();
        get.registry.refresh(update);
      };
      const timer = setInterval(ask, RECHECK_MS);
      get.addFinalizer(() => {
        clearInterval(timer);
        clearTimeout(retry);
      });
      get.addFinalizer(
        subscribeDocumentReturn(() => {
          if (missedWhileHidden || Date.now() - askedAt >= RECHECK_MS) ask();
        }),
      );
      get.subscribe(
        update,
        (result) => {
          if (AsyncResult.isSuccess(result)) retryMs = FIRST_RETRY_MS;
          if (!AsyncResult.isFailure(result) || result.waiting) return;
          if (isUpdateRefusal(Cause.squash(result.cause)) || retryMs >= RECHECK_MS) return;
          clearTimeout(retry);
          retry = setTimeout(ask, retryMs);
          retryMs *= 2;
        },
        { immediate: true },
      );
      return null;
    }).pipe(Atom.withLabel("mesh:update-recheck")),
);

/** Every listed server's update status in one subscription, for "Update all". */
const serverUpdatesFamily = Atom.family((key: string) => {
  const [environmentId = "", ...ids] = key.split(KEY_DELIMITER);
  return Atom.make((get) =>
    ids.map((id) => {
      const instanceId = id === "" ? null : id;
      const of = environmentId as EnvironmentId;
      return {
        instanceId,
        result: get(meshServerUpdateAtom(of, instanceId)),
        asked: get(serverCheckAskedAtom(of, instanceId)),
      };
    }),
  ).pipe(Atom.withLabel("mesh:updates"));
});

/** `null` among the ids is `environmentId` itself. */
export const meshServerUpdatesAtom = (
  environmentId: EnvironmentId,
  instanceIds: ReadonlyArray<string | null>,
) => serverUpdatesFamily([environmentId, ...instanceIds.map((id) => id ?? "")].join(KEY_DELIMITER));

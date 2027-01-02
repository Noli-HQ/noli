/**
 * Tells a container's own failure from the provider's. Docker stopping, a rebuilt or tainted
 * container and a policy refusal look like a dropped connection or a 403, and would otherwise cool
 * an account and move the turn to another one, which fails the same way.
 */
import type { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  type ContainerEngineIssueKind,
  ContainerEngineIssueKind as ContainerEngineIssueKindSchema,
} from "@noli/contracts/containers";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";
import * as ContainerTarget from "./ContainerTarget.ts";

export type ContainerExitReason =
  | "engine_unavailable"
  | "container_gone"
  | "container_replaced"
  | "container_stopped"
  | "container_tainted"
  | "policy_refused";

const MESSAGES: Record<ContainerExitReason, string> = {
  engine_unavailable: "Docker stopped while this turn ran. Send the message again once it is back.",
  container_gone: "This thread's container is gone. Send the message again to make a new one.",
  container_replaced: "This thread's container was rebuilt while this turn ran.",
  container_stopped: "This thread's container was stopped while this turn ran.",
  container_tainted: "This thread's container needs a rebuild before it can run another turn.",
  policy_refused: "This container's network policy refused the request.",
};

export const containerExitMessage = (reason: ContainerExitReason) => MESSAGES[reason];

/** Marks a refusal Noli's own gateway policy makes, where a harness repeats the response's text. */
export const CONTAINER_POLICY_REFUSAL = "noli-container-policy";

// The fixed texts of the broker's gateway and of ContainerIngress. A 401 for a missing sign-in is
// not among them: that one is the account's, and another account can serve.
const POLICY_REFUSAL_TEXTS = [
  CONTAINER_POLICY_REFUSAL,
  "provider request denied by policy",
  "websocket upgrade denied by policy",
  "websocket upgrade denied by provider gateway policy",
  "websocket upgrade denied by model gateway policy",
  "provider authorization unavailable",
  "provider authorization failed",
  "gateway host revoked",
  "container identity mismatch",
  "no active provider binding for thread",
  "no active model binding for thread",
  "model server request denied by policy",
  "model_account_not_approved",
  "endpoint_fingerprint_mismatch",
  "unsupported_model_endpoint",
];

// ContainerIngress names the host in this one.
const PROVIDER_HOST_REFUSAL = /\bprovider host \S+ not allowed\b/u;

/** What a harness's failure text says about the container around it, if anything. */
export const containerFailureInText = (
  text: string | null | undefined,
): "engine_unavailable" | "policy_refused" | undefined => {
  if (text == null) return undefined;
  if (text.includes(CONTAINER_ENGINE_UNAVAILABLE_PREFIX)) return "engine_unavailable";
  const lowered = text.toLowerCase();
  return POLICY_REFUSAL_TEXTS.some((refusal) => lowered.includes(refusal)) ||
    PROVIDER_HOST_REFUSAL.test(lowered)
    ? "policy_refused"
    : undefined;
};

const isEngineIssueKind = Schema.is(ContainerEngineIssueKindSchema);

/** What is wrong with the engine, when that is why `error` happened: the reason a run waits. */
export const engineIssueOf = (error: unknown): ContainerEngineIssueKind | undefined => {
  let current = error;
  for (let depth = 0; depth < 12 && Predicate.isObject(current); depth += 1) {
    if (Predicate.isTagged(current, "ContainerEngineUnavailable")) {
      // A broker that is missing or does not start names no kind.
      return "engineKind" in current && isEngineIssueKind(current.engineKind)
        ? current.engineKind
        : "broker_error";
    }
    current = "cause" in current ? current.cause : undefined;
  }
  return undefined;
};

export class ContainerExit extends Context.Service<
  ContainerExit,
  {
    /**
     * Why a failed turn or an ended harness process is the container's failure. Null for a Host
     * thread and for a healthy container: the provider's own reason then stands.
     */
    readonly classify: (input: {
      readonly threadId: ThreadId;
      /** The generation the harness started in, when known. */
      readonly generation?: number | undefined;
      readonly text?: string | undefined;
    }) => Effect.Effect<ContainerExitReason | null>;
  }
>()("noli/containers/ContainerExit") {}

const make = Effect.gen(function* () {
  const targets = yield* ContainerTarget.ContainerTarget;
  const engine = yield* ContainerEngineWatch.ContainerEngineProbe;

  const classify: ContainerExit["Service"]["classify"] = Effect.fn("ContainerExit.classify")(
    function* (input) {
      const resolved = yield* targets.resolveThread(input.threadId);
      if (resolved.target === "host") return null;
      // Nothing may fail over while it is unclear where the thread runs.
      if (resolved.target === "unknown") return "container_gone";
      const named = containerFailureInText(input.text);
      if (named !== undefined) return named;
      const { record } = resolved;
      if (record.taintReason !== null || record.actualState === "needs_rebuild") {
        return "container_tainted";
      }
      if (record.desiredState === "deleted" || record.actualState === "deleted") {
        return "container_gone";
      }
      if (input.generation !== undefined && record.generation !== input.generation) {
        return "container_replaced";
      }
      if (record.desiredState !== "running" || record.actualState !== "running") {
        return "container_stopped";
      }
      return (yield* engine.probe) === "ready" ? null : "engine_unavailable";
    },
  );

  return ContainerExit.of({ classify });
});

export const layer = Layer.effect(ContainerExit, make);

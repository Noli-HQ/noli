import { expect, it } from "@effect/vitest";
import { ThreadId } from "@noli/contracts/baseSchemas";
import {
  CONTAINER_ENGINE_UNAVAILABLE_PREFIX,
  ContainerEngineUnavailable,
  type ContainerRecord,
} from "@noli/contracts/containers";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { claudeFailureReason } from "../orchestration-v2/Adapters/claudeFailureReason.ts";
import { codexFailureReason } from "../orchestration-v2/Adapters/codexFailureReason.ts";
import * as ContainerEngineWatch from "./ContainerEngineWatch.ts";
import * as ContainerExit from "./ContainerExit.ts";
import * as ContainerTarget from "./ContainerTarget.ts";

const threadId = ThreadId.make("thread:contained");
const healthy = {
  threadId,
  generation: 4,
  taintReason: null,
  desiredState: "running",
  actualState: "running",
} as ContainerRecord;

type ThreadLookup = ContainerTarget.ThreadTargetLookupResult["kind"] | "host";

it.effect.each<
  [
    string,
    { readonly thread?: ThreadLookup; readonly record?: Partial<ContainerRecord> },
    { readonly text?: string; readonly engine?: "docker_stopped" },
    ContainerExit.ContainerExitReason | null,
  ]
>([
  ["a healthy container", {}, {}, null],
  ["a Host thread while Docker is down", { thread: "host" }, { engine: "docker_stopped" }, null],
  ["an unclear target", { thread: "read_failed" }, {}, "container_gone"],
  ["Docker stopping mid-turn", {}, { engine: "docker_stopped" }, "engine_unavailable"],
  ["a rebuild", { record: { generation: 5 } }, {}, "container_replaced"],
  ["a taint", { record: { taintReason: "port_squat" } }, {}, "container_tainted"],
  ["a settle", { record: { desiredState: "stopped" } }, {}, "container_stopped"],
  ["a delete", { record: { desiredState: "deleted" } }, {}, "container_gone"],
  ["a gateway refusal", {}, { text: "403: provider request denied by policy" }, "policy_refused"],
  [
    "a provider host the gateway does not serve",
    {},
    { text: "unexpected status 403 Forbidden: provider host auth.openai.com not allowed" },
    "policy_refused",
  ],
  ["a provider's own refusal", {}, { text: "403: this model is not allowed for you" }, null],
  ["a real usage limit", {}, { text: "You've hit your usage limit." }, null],
])("classifies %s", ([, { thread = "found", record }, { text, engine }, expected]) =>
  Effect.gen(function* () {
    const exits = yield* ContainerExit.ContainerExit;
    expect(yield* exits.classify({ threadId, generation: 4, text })).toBe(expected);
  }).pipe(
    Effect.provide(
      ContainerExit.layer.pipe(
        Layer.provide(
          Layer.succeed(
            ContainerTarget.ContainerTarget,
            ContainerTarget.makeFromLookup(
              () =>
                Effect.succeed(
                  thread === "found" || thread === "host"
                    ? {
                        kind: "found",
                        thread: {
                          id: threadId,
                          executionTarget: thread === "host" ? "host" : "container",
                          lineage: { parentThreadId: null, relationshipToParent: null },
                        },
                      }
                    : { kind: thread },
                ),
              { get: () => Effect.succeed(thread === "host" ? null : { ...healthy, ...record }) },
            ),
          ),
        ),
        Layer.provide(
          Layer.succeed(
            ContainerEngineWatch.ContainerEngineProbe,
            ContainerEngineWatch.ContainerEngineProbe.of({
              probe: Effect.succeed(engine ?? "ready"),
            }),
          ),
        ),
      ),
    ),
  ),
);

it("neither adapter blames the account for its container, and both still blame it for a limit", () => {
  const claude = (status: number, result: string) => claudeFailureReason({ status, result });
  for (const text of [
    `${CONTAINER_ENGINE_UNAVAILABLE_PREFIX} Docker is stopped.`,
    `${ContainerExit.CONTAINER_POLICY_REFUSAL}: POST /backend-api/ps/mcp is not allowed`,
    "gateway host revoked",
  ]) {
    expect(codexFailureReason(403, "httpConnectionFailed", text)).toBe("other");
    expect(claude(403, text)).toBe("other");
  }
  expect(codexFailureReason(null, "usageLimitExceeded", "usage limit")).toBe("usage_limit");
  expect(codexFailureReason(403, null, "account blocked")).toBe("forbidden");
  expect(claude(403, "account blocked")).toBe("forbidden");
});

it("reads the engine's state from anywhere in the cause chain", () => {
  const wrapped = (engineKind?: string) => ({
    cause: {
      cause: new ContainerEngineUnavailable({
        reason: "no engine",
        ...(engineKind === undefined ? {} : { engineKind }),
      }),
    },
  });
  expect(ContainerExit.engineIssueOf(wrapped("docker_stopped"))).toBe("docker_stopped");
  // A broker that cannot start names no kind, and waits for Retry rather than being probed.
  expect(ContainerExit.engineIssueOf(wrapped())).toBe("broker_error");
  expect(ContainerExit.engineIssueOf(new Error("other"))).toBeUndefined();
});

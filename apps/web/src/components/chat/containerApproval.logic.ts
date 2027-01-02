import type { ContainerApprovalAnswer, ContainerApprovalDetail } from "@noli/contracts/containers";
import { ServerSettingsError } from "@noli/contracts/settings";
import * as Schema from "effect/Schema";

const isServerSettingsError = Schema.is(ServerSettingsError);

export const SITE_ANSWER_ORDER: readonly ContainerApprovalAnswer[] = [
  "decline",
  "allowProject",
  "allowThread",
];

export const FOLDER_ANSWER_ORDER: readonly ContainerApprovalAnswer[] = [
  "decline",
  "allowRw",
  "allowRo",
];

export const CONNECTION_ANSWER_ORDER: readonly ContainerApprovalAnswer[] = [
  "decline",
  "allowThread",
];

/**
 * Intersects server-offered container approval answers with per-answer client permissions,
 * preserving button order and guaranteeing a single primary choice (`allowThread` or `allowRo`).
 */
export function resolveContainerApprovalChoices(
  detail: ContainerApprovalDetail,
  permitted: Readonly<Record<ContainerApprovalAnswer, boolean>>,
): {
  readonly answers: ReadonlyArray<ContainerApprovalAnswer>;
  readonly primaryChoice: ContainerApprovalAnswer;
} {
  const order =
    detail._tag === "site"
      ? SITE_ANSWER_ORDER
      : detail._tag === "connection"
        ? CONNECTION_ANSWER_ORDER
        : FOLDER_ANSWER_ORDER;
  return {
    answers: order.filter((choice) => detail.answers.includes(choice) && permitted[choice]),
    primaryChoice: detail._tag === "folder" ? "allowRo" : "allowThread",
  };
}

export function isContainerPolicyConflict(error: unknown): boolean {
  if (isServerSettingsError(error)) {
    return error.operation === "container-policy-changed";
  }
  return (
    typeof error === "object" &&
    error !== null &&
    "operation" in error &&
    (error as { readonly operation?: unknown }).operation === "container-policy-changed"
  );
}

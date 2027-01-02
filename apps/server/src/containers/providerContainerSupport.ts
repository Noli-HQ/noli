import type { ProviderDriverKind } from "@noli/contracts/providerInstance";
import { evaluateProviderContainerSupport } from "@noli/shared/containerPolicy";

import type * as ContainerTarget from "./ContainerTarget.ts";

/** Where a turn runs, as account routing needs it. */
export type TurnTarget = ContainerTarget.ResolvedContainerTarget["target"];

/**
 * Whether a turn for this target may run on the driver. An unclear target allows none, since a
 * harness that cannot run in a container would otherwise start on the host.
 */
export const driverServesTarget = (
  driver: ProviderDriverKind | undefined,
  target: TurnTarget | undefined,
  account: {
    readonly chatGpt?: boolean | undefined;
    readonly openCodeEndpointSupported?: boolean | undefined;
  } = {},
): boolean =>
  target === undefined ||
  target === "host" ||
  (target === "container" &&
    driver !== undefined &&
    evaluateProviderContainerSupport(driver, account) === "supported");

export const CHATGPT_UNSUPPORTED_REASON =
  "Codex cannot run in a container on a ChatGPT sign-in yet. Pick Claude Code, a Codex account with an API key, or a qualifying OpenCode account.";

export const unsupportedDriverReason = (driverName: string) =>
  `${driverName} cannot run in a container thread yet. Pick Claude Code, Codex, or a qualifying OpenCode endpoint account.`;

import type { ProviderDriverKind } from "@noli/contracts/providerInstance";
import { evaluateProviderContainerSupport } from "@noli/shared/containerPolicy";

import { ANTIGRAVITY_CLOUD_CODE_MANIFEST, isCloudCodeQualified } from "./cloudCodeManifest.ts";
import type * as ContainerTarget from "./ContainerTarget.ts";

/** Where a turn runs, as account routing needs it. */
export type TurnTarget = ContainerTarget.ResolvedContainerTarget["target"];

/**
 * Whether an Antigravity account can run in a container. Only a personal Google sign-in has a
 * gateway: a Gemini API key and Agent Platform each need one of their own, which does not exist.
 */
export const antigravityContainerQualified = (
  authMethod: string | null | undefined,
  manifest = ANTIGRAVITY_CLOUD_CODE_MANIFEST,
): boolean => authMethod === manifest.authMethod && isCloudCodeQualified(manifest);

export const ANTIGRAVITY_UNSUPPORTED_REASONS = {
  "gemini-api-key":
    "Antigravity cannot run in a container on a Gemini API key. Pick Claude Code, Codex, or a qualifying OpenCode account.",
  "agent-platform":
    "Antigravity cannot run in a container on Agent Platform. Pick Claude Code, Codex, or a qualifying OpenCode account.",
  "oauth-personal":
    "Antigravity cannot run in a container yet. Pick Claude Code, Codex, or a qualifying OpenCode account.",
} as const;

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
    readonly antigravityQualified?: boolean | undefined;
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

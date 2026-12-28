import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerProvider } from "@noli/contracts/server";

import { FIRST_RUN_HARNESSES } from "./firstRunSteps.logic";

/**
 * Where "Open provider settings" goes for `instanceId`. A harness driver with no instance names
 * a harness that has no account yet, which Settings cannot show; the Welcome page adds one.
 */
export function providerSetupTarget(
  environmentId: EnvironmentId,
  instanceId: ProviderInstanceId,
  providers: ReadonlyArray<ServerProvider>,
) {
  const driver: string = instanceId;
  const needsAccount =
    FIRST_RUN_HARNESSES.some((harness) => harness.driver === driver) &&
    !providers.some((provider) => provider.driver === driver);
  return needsAccount
    ? ({
        to: "/welcome",
        search: { setup: instanceId },
        hash: `agents:${environmentId}`,
      } as const)
    : ({ to: "/settings/providers", search: { environmentId, instanceId } } as const);
}

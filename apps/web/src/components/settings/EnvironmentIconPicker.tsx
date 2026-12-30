import { AuthSettingsWriteScope } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { ENVIRONMENT_MACHINE_KINDS } from "@noli/contracts/environment";
import { resolveEnvironmentMachineKind, type ServerConfig } from "@noli/contracts/server";
import { mSource, msg, useGT, useMessages } from "gt-react";

import type { MessageResolver } from "../../i18n/messages";
import { useUpdateEnvironmentSettings } from "../../hooks/useSettings";
import { cn } from "../../lib/utils";
import { useEnvironmentScope } from "../../state/session";
import { ENVIRONMENT_MACHINE_KIND_LABELS, EnvironmentMachineIcon } from "../EnvironmentMachineIcon";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";

/** Inline 1-click machine icon picker bar used inside Settings → Noli Mesh → <machine>. */
export function EnvironmentIconPickerBar({
  environmentId,
  serverConfig,
}: {
  readonly environmentId: EnvironmentId;
  readonly serverConfig: Pick<ServerConfig, "environment"> | null;
}) {
  const gt = useGT();
  const resolve = useMessages();
  const updateSettings = useUpdateEnvironmentSettings(environmentId);
  const operateAccess = useEnvironmentScope(environmentId, AuthSettingsWriteScope)
    ? "granted"
    : "denied";
  const lock = resolveEnvironmentIconPickerLock({ serverConfig, operateAccess }, resolve);
  const detected = serverConfig?.environment.platform.machine ?? "server";
  const resolved = resolveEnvironmentMachineKind(serverConfig);

  return (
    <div role="group" aria-label={gt`Machine icon`} className="flex flex-wrap items-center gap-1">
      {ENVIRONMENT_MACHINE_KINDS.map((kind) => {
        const active = kind === resolved;
        const label = resolve(ENVIRONMENT_MACHINE_KIND_LABELS[kind]);
        return (
          <SharedTooltipTrigger
            key={kind}
            label={lock ?? label}
            render={
              <button
                type="button"
                aria-label={label}
                aria-pressed={active}
                aria-disabled={lock !== null || undefined}
                onClick={() => {
                  if (lock !== null) return;
                  updateSettings({ environmentIcon: kind === detected ? null : kind });
                }}
                className={cn(
                  "flex size-7 items-center justify-center rounded-sm border transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) aria-disabled:cursor-not-allowed aria-disabled:opacity-50",
                  active
                    ? "border-(--instrument-lit) bg-(--instrument-lit)/10 text-(--instrument-lit-ink)"
                    : "border-border bg-background text-muted-foreground hover:bg-muted/40 hover:text-foreground",
                )}
              >
                <EnvironmentMachineIcon kind={kind} className="size-3.5" aria-hidden />
              </button>
            }
          />
        );
      })}
    </div>
  );
}

function resolveEnvironmentIconPickerLock(
  input: {
    readonly serverConfig: Pick<ServerConfig, "environment"> | null;
    readonly operateAccess: "granted" | "denied" | "pending";
  },
  resolve: MessageResolver = mSource,
): string | null {
  if (input.serverConfig === null) {
    return resolve(msg("Connect to this environment to change its icon."));
  }
  if (input.operateAccess !== "granted") {
    return resolve(msg("Your session on this environment cannot change its settings."));
  }
  return null;
}

import { isMeshConnectionTarget } from "@noli/client-runtime/connection";
import type { KnownMachineIconId } from "@noli/contracts/machineIcons";
import { mSource, msg, useMessages } from "gt-react";
import type { ReactNode } from "react";

import { cn } from "~/lib/utils";
import type { EnvironmentPresentation } from "~/state/environments";
import { isDesktopLocalConnectionTarget } from "~/connection/desktopLocal";
import { MachineBadgedIcon } from "../EnvironmentMachineIcon";
import type { MessageResolver } from "../../i18n/messages";
import { textDirection } from "~/textDirection";

export function environmentTransportLabel(
  environment: EnvironmentPresentation,
  resolve: MessageResolver = mSource,
): string {
  const { entry } = environment;
  if (entry.target._tag === "PrimaryConnectionTarget") return resolve(msg("This machine"));
  if (isDesktopLocalConnectionTarget(entry.target)) return "WSL";
  if (isMeshConnectionTarget(entry.target)) return resolve(msg("Noli Mesh"));
  return environment.label;
}

export function useEnvironmentTransportLabel(environment: EnvironmentPresentation): string {
  return environmentTransportLabel(environment, useMessages());
}

export function EnvironmentTransportLabel(props: {
  readonly environment: EnvironmentPresentation;
}) {
  return useEnvironmentTransportLabel(props.environment);
}

export function EnvironmentRow({
  kind,
  badge = null,
  label,
  subtitle,
  below,
  detail,
  dimmed = false,
  className,
  children,
}: {
  readonly kind: KnownMachineIconId;
  readonly badge?: KnownMachineIconId | null;
  readonly label: string;
  readonly subtitle: ReactNode;
  readonly below?: ReactNode;
  readonly detail?: ReactNode;
  readonly dimmed?: boolean;
  readonly className?: string;
  readonly children?: ReactNode;
}) {
  return (
    <div
      className={cn(
        "group/env-row grid grid-cols-[auto_minmax(0,1fr)_auto] items-center gap-x-3 px-3 py-2.5 sm:px-4",
        className,
      )}
    >
      {/* Dim only identity so switched-off controls remain readable and distinct from disabled controls. */}
      <MachineBadgedIcon
        kind={kind}
        badge={badge}
        className={cn("text-muted-foreground", dimmed && "opacity-60")}
      />
      <div className={cn("min-w-0", dimmed && "opacity-60")}>
        <p
          className="truncate text-left text-sm font-medium text-foreground"
          dir={textDirection(label)}
        >
          {label}
        </p>
        <div className="truncate text-xs text-muted-foreground">{subtitle}</div>
        {below}
      </div>
      <div className="flex shrink-0 items-center gap-1">{children}</div>
      {detail ? <div className="col-span-2 col-start-2 min-w-0">{detail}</div> : null}
    </div>
  );
}

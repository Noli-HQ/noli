import type { EnvironmentPresentation } from "@noli/client-runtime/connection";
import {
  MACHINE_ICON_GROUP_LABELS,
  machineIconLabel,
  machineLookLabel,
  matchMachineIcons,
} from "@noli/client-runtime/machine-icon-labels";
import { AuthSettingsWriteScope } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { ENVIRONMENT_MACHINE_KINDS } from "@noli/contracts/environment";
import {
  isMachineBadge,
  isServerMachineIcon,
  type KnownMachineIconId,
  MACHINE_ICONS,
} from "@noli/contracts/machineIcons";
import { resolveMachineBadge, resolveMachineIcon } from "@noli/contracts/server";
import { mSource, msg, T, useGT, useMessages } from "gt-react";
import { SearchIcon } from "lucide-react";
import { useState, type KeyboardEvent } from "react";

import type { MessageResolver } from "../../i18n/messages";
import { useUpdateEnvironmentSettings } from "../../hooks/useSettings";
import { cn } from "../../lib/utils";
import { useEnvironmentScope } from "../../state/session";
import { EnvironmentMachineIcon } from "../EnvironmentMachineIcon";
import { Button } from "../ui/button";
import { InputGroup, InputGroupAddon, InputGroupInput } from "../ui/input-group";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import { ScrollArea } from "../ui/scroll-area";
import { SharedTooltipTrigger } from "../ui/shared-tooltip";
import { Toggle, ToggleGroup } from "../ui/toggle-group";

type Part = "icon" | "badge";

interface PendingChoice {
  readonly part: Part;
  readonly from: string | null;
  readonly to: string | null;
}

/** Arrow keys move across the icons, whatever their section; Tab passes them as one stop. */
function moveBetweenIcons(event: KeyboardEvent<HTMLDivElement>) {
  const icons = [...event.currentTarget.querySelectorAll<HTMLButtonElement>("button")];
  const from = icons.findIndex((icon) => icon === event.target);
  if (from === -1) return;
  const vertical = (rows: 1 | -1) => {
    const here = icons[from]!.getBoundingClientRect();
    const distance = (icon: HTMLButtonElement) => {
      const there = icon.getBoundingClientRect();
      return Math.abs(there.top - here.top) * 100 + Math.abs(there.left - here.left);
    };
    return icons
      .filter((icon) => (icon.getBoundingClientRect().top - here.top) * rows > 1)
      .reduce<HTMLButtonElement | undefined>(
        (best, icon) => (best === undefined || distance(icon) < distance(best) ? icon : best),
        undefined,
      );
  };
  const target =
    event.key === "ArrowRight"
      ? icons[from + 1]
      : event.key === "ArrowLeft"
        ? icons[from - 1]
        : event.key === "ArrowDown"
          ? vertical(1)
          : event.key === "ArrowUp"
            ? vertical(-1)
            : event.key === "Home"
              ? icons[0]
              : event.key === "End"
                ? icons.at(-1)
                : undefined;
  if (target === undefined) return;
  event.preventDefault();
  target.focus();
}

const OLDER_ICONS: ReadonlySet<string> = new Set(ENVIRONMENT_MACHINE_KINDS);

/** Chooses a machine's icon and badge, in Settings → Noli Mesh → <machine>. */
export function EnvironmentIconPicker({
  environmentId,
  serverConfig,
}: {
  readonly environmentId: EnvironmentId;
  readonly serverConfig: EnvironmentPresentation["serverConfig"];
}) {
  const gt = useGT();
  const resolve = useMessages();
  const operateAccess = useEnvironmentScope(environmentId, AuthSettingsWriteScope)
    ? "granted"
    : "denied";
  const lock = resolveEnvironmentIconPickerLock({ serverConfig, operateAccess }, resolve);
  const look = {
    icon: resolveMachineIcon(serverConfig),
    badge: resolveMachineBadge(serverConfig),
  };
  if (lock !== null || serverConfig === null) {
    // Still focusable, so the reason can be read from the keyboard.
    return (
      <SharedTooltipTrigger
        label={lock ?? ""}
        render={
          <Button size="sm" variant="outline" aria-disabled>
            {gt`Change icon`}
          </Button>
        }
      />
    );
  }
  return (
    <Popover>
      <PopoverTrigger
        aria-label={gt`Change icon, now ${{ icon: machineLookLabel(look, resolve) }}`}
        render={
          <Button size="sm" variant="outline">
            {gt`Change icon`}
          </Button>
        }
      />
      <PopoverPopup align="end" width="lg" padding="compact" aria-label={gt`Machine icon`}>
        <MachineIconChooser environmentId={environmentId} serverConfig={serverConfig} />
      </PopoverPopup>
    </Popover>
  );
}

function MachineIconChooser({
  environmentId,
  serverConfig,
}: {
  readonly environmentId: EnvironmentId;
  readonly serverConfig: NonNullable<EnvironmentPresentation["serverConfig"]>;
}) {
  const gt = useGT();
  const resolve = useMessages();
  const updateSettings = useUpdateEnvironmentSettings(environmentId);
  const [shownPart, setPart] = useState<Part>("icon");
  const [query, setQuery] = useState("");
  // An older server refuses every other icon, and has no badge.
  const all = serverConfig.environment.capabilities.machineIcons === true;
  const part = all ? shownPart : "icon";
  // The choice on its way to the machine, shown until its settings move on from `from`.
  const [pending, setPending] = useState<PendingChoice | null>(null);
  const saved = {
    icon: serverConfig.settings.environmentIcon,
    badge: serverConfig.settings.environmentBadge,
  };
  // Dropped for good once they do, or a later return to `from` would bring it back.
  const settled = pending !== null && saved[pending.part] !== pending.from;
  if (settled) setPending(null);
  const shown = pending !== null && !settled ? { ...saved, [pending.part]: pending.to } : saved;
  // One this version lacks follows what is detected, so it reads as automatic.
  const choice = shown[part];
  const chosen =
    part === "icon"
      ? isServerMachineIcon(choice)
        ? choice
        : null
      : choice === "none" || isMachineBadge(choice)
        ? choice
        : null;
  const automaticId =
    part === "icon"
      ? resolveMachineIcon({
          ...serverConfig,
          settings: { ...serverConfig.settings, environmentIcon: null },
        })
      : resolveMachineBadge({
          ...serverConfig,
          settings: {
            ...serverConfig.settings,
            environmentIcon: shown.icon,
            environmentBadge: null,
          },
        });

  const offered = matchMachineIcons(query, resolve).filter((id) =>
    part === "badge"
      ? isMachineBadge(id) && isServerMachineIcon(id)
      : isServerMachineIcon(id) && (all || OLDER_ICONS.has(id)),
  );
  const choose = (id: KnownMachineIconId | "none" | null) => {
    const next: PendingChoice = { part, from: saved[part], to: id };
    setPending(next);
    updateSettings(part === "icon" ? { environmentIcon: id } : { environmentBadge: id }, {
      onFailed: () => setPending((current) => (current === next ? null : current)),
    });
  };
  const tabStop = offered.find((id) => id === chosen) ?? offered[0];

  return (
    <div className="space-y-3">
      {all ? (
        <ToggleGroup
          variant="outline"
          size="sm"
          value={[part]}
          aria-label={gt`Icon or badge`}
          onValueChange={(value) => {
            const next = value[0];
            if (next === "icon" || next === "badge") setPart(next);
          }}
        >
          <Toggle value="icon">{gt({ context: "machine icon" })`Icon`}</Toggle>
          <Toggle value="badge">{gt({ context: "small system logo on an icon" })`Badge`}</Toggle>
        </ToggleGroup>
      ) : null}
      <div className="flex flex-wrap gap-1.5">
        <Button
          size="xs"
          variant={chosen === null ? "secondary" : "outline"}
          aria-pressed={chosen === null}
          onClick={() => choose(null)}
        >
          {automaticId === null ? null : <EnvironmentMachineIcon aria-hidden kind={automaticId} />}
          {automaticId === null
            ? gt({ context: "machine icon choice" })`Automatic`
            : gt`Automatic: ${{ icon: machineIconLabel(automaticId, resolve) }}`}
        </Button>
        {part === "badge" ? (
          <Button
            size="xs"
            variant={chosen === "none" ? "secondary" : "outline"}
            aria-pressed={chosen === "none"}
            onClick={() => choose("none")}
          >
            {gt({ context: "no badge on an icon" })`None`}
          </Button>
        ) : null}
      </div>
      <InputGroup>
        <InputGroupAddon>
          <SearchIcon aria-hidden />
        </InputGroupAddon>
        {/* Native search inputs clear on Escape even during IME composition. */}
        <InputGroupInput
          type="text"
          role="searchbox"
          value={query}
          aria-label={gt`Search icons`}
          placeholder={gt`Search icons`}
          autoComplete="off"
          onChange={(event) => setQuery(event.currentTarget.value)}
          onKeyDown={(event) => {
            if (event.key !== "Escape" || event.nativeEvent.isComposing || event.keyCode === 229)
              return;
            if (!query && !event.repeat) return;
            event.stopPropagation();
            setQuery("");
          }}
        />
      </InputGroup>
      <div className="h-72">
        <ScrollArea scrollFade focusRing={false}>
          <div className="space-y-3 p-0.5" onKeyDown={moveBetweenIcons}>
            {offered.length === 0 ? (
              <p className="py-10 text-center text-sm text-muted-foreground">
                <T>No icons found.</T>
              </p>
            ) : null}
            {MACHINE_ICON_GROUP_LABELS.map(([group, groupLabel]) => {
              const ids = offered.filter((id) => MACHINE_ICONS[id].group === group);
              return ids.length === 0 ? null : (
                <section
                  key={group}
                  aria-label={resolve(groupLabel)}
                  className="[contain-intrinsic-size:auto_10rem] [content-visibility:auto]"
                >
                  <div className="mb-1.5 text-xs font-medium text-muted-foreground">
                    {resolve(groupLabel)}
                  </div>
                  <div className="grid grid-cols-[repeat(auto-fill,minmax(2.25rem,1fr))] gap-0.5">
                    {ids.map((id) => (
                      <MachineIconOption
                        key={id}
                        id={id}
                        active={chosen === id}
                        tabStop={id === tabStop}
                        onSelect={choose}
                      />
                    ))}
                  </div>
                </section>
              );
            })}
          </div>
        </ScrollArea>
      </div>
    </div>
  );
}

function MachineIconOption({
  id,
  active,
  tabStop,
  onSelect,
}: {
  readonly id: KnownMachineIconId;
  readonly active: boolean;
  readonly tabStop: boolean;
  readonly onSelect: (id: KnownMachineIconId) => void;
}) {
  const label = machineIconLabel(id, useMessages());
  return (
    <SharedTooltipTrigger
      label={label}
      render={
        <button
          type="button"
          aria-label={label}
          aria-pressed={active}
          tabIndex={tabStop ? 0 : -1}
          onClick={() => onSelect(id)}
          className={cn(
            "flex size-9 items-center justify-center rounded-sm border transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus)",
            active
              ? "border-(--instrument-lit) bg-(--instrument-lit)/10 text-(--instrument-lit-ink)"
              : "border-transparent text-muted-foreground hover:bg-muted/40 hover:text-foreground",
          )}
        >
          <EnvironmentMachineIcon kind={id} className="size-5" aria-hidden />
        </button>
      }
    />
  );
}

function resolveEnvironmentIconPickerLock(
  input: {
    readonly serverConfig: EnvironmentPresentation["serverConfig"];
    readonly operateAccess: "granted" | "denied";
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

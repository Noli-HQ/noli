import type { EnvironmentMachineKind } from "@noli/contracts/environment";
import { MACHINE_ICONS, type KnownMachineIconId } from "@noli/contracts/machineIcons";
import { MACHINE_GLYPH_STROKE, type MachineGlyph } from "@noli/shared/brand/machineGlyphs/glyph";
import { CloudIcon, LaptopIcon, MonitorIcon, ServerIcon, type LucideProps } from "lucide-react";
import { createElement, useSyncExternalStore, type FunctionComponent, type SVGProps } from "react";

import { cn } from "../lib/utils";
import { LinuxIcon } from "./Icons";
import { machineGlyphsOf, subscribeMachineGlyphs } from "./machineGlyphs";

function MacMiniIcon(props: SVGProps<SVGSVGElement>) {
  return (
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" {...MACHINE_GLYPH_STROKE} {...props}>
      <rect width="18" height="12" x="3" y="6" rx="2.5" />
      <circle cx="7.5" cy="12" r="1" fill="currentColor" stroke="none" />
    </svg>
  );
}

function MacStudioIcon(props: SVGProps<SVGSVGElement>) {
  return (
    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" {...MACHINE_GLYPH_STROKE} {...props}>
      <rect width="18" height="14" x="3" y="5" rx="2" />
      <path d="M7 15h.01M11 15h.01M15 15h.01" />
    </svg>
  );
}

// Always in the bundle: they stand in for any other icon until its group has loaded.
const BUNDLED: Record<EnvironmentMachineKind, FunctionComponent<LucideProps>> = {
  server: ServerIcon,
  cloud: CloudIcon,
  linux: LinuxIcon,
  desktop: MonitorIcon,
  laptop: LaptopIcon,
  "mac-mini": MacMiniIcon,
  "mac-studio": MacStudioIcon,
};

function MachineGlyphSvg({ glyph, ...props }: LucideProps & { readonly glyph: MachineGlyph }) {
  const paint =
    glyph.paint === "stroke"
      ? { fill: "none", stroke: "currentColor", ...MACHINE_GLYPH_STROKE }
      : {
          fill: "currentColor",
          ...(glyph.strokeWidth === undefined
            ? {}
            : { stroke: "currentColor", strokeWidth: glyph.strokeWidth }),
        };
  return (
    <svg viewBox={glyph.viewBox} {...paint} {...props}>
      {glyph.nodes.map(([tag, attributes], index) =>
        createElement(tag, { key: index, ...attributes }),
      )}
    </svg>
  );
}

function LoadedMachineIcon({
  kind,
  ...props
}: LucideProps & { readonly kind: KnownMachineIconId }) {
  const { group, kind: nearest } = MACHINE_ICONS[kind];
  const subscribe = (listener: () => void) => subscribeMachineGlyphs(group, listener);
  const glyph = useSyncExternalStore(subscribe, () => machineGlyphsOf(group))?.[kind];
  if (glyph !== undefined) return <MachineGlyphSvg glyph={glyph} {...props} />;
  const Bundled = BUNDLED[nearest ?? "server"];
  return <Bundled {...props} />;
}

const isBundled = (kind: KnownMachineIconId): kind is EnvironmentMachineKind =>
  Object.hasOwn(BUNDLED, kind);

export function EnvironmentMachineIcon({
  kind,
  ...props
}: LucideProps & { readonly kind: KnownMachineIconId }) {
  if (!isBundled(kind)) return <LoadedMachineIcon kind={kind} {...props} />;
  const Bundled = BUNDLED[kind];
  return <Bundled {...props} />;
}

const components = new Map<KnownMachineIconId, FunctionComponent<LucideProps>>();

/** The icon as a component, the same one each time, for a list that holds icon components. */
export function environmentMachineIcon(kind: KnownMachineIconId): FunctionComponent<LucideProps> {
  let component = components.get(kind);
  if (component === undefined) {
    component = (props) => <EnvironmentMachineIcon kind={kind} {...props} />;
    components.set(kind, component);
  }
  return component;
}

const BADGED_SIZES = {
  sm: {
    root: "size-5",
    icon: "mask-[radial-gradient(circle_at_calc(100%-0.1875rem)_calc(100%-0.1875rem),transparent_0.40625rem,black_0.4375rem)]",
    badge: "size-2.5",
  },
  md: {
    root: "size-6",
    icon: "mask-[radial-gradient(circle_at_calc(100%-0.25rem)_calc(100%-0.25rem),transparent_0.5rem,black_0.53125rem)]",
    badge: "size-3",
  },
} as const;

/** The icon with its operating system in the corner, cut out so it sits on any surface. */
export function MachineBadgedIcon({
  kind,
  badge,
  size = "md",
  label,
  className,
}: {
  readonly kind: KnownMachineIconId;
  readonly badge: KnownMachineIconId | null;
  readonly size?: keyof typeof BADGED_SIZES;
  /** Names the icon where nothing beside it does; without one it is decoration. */
  readonly label?: string | undefined;
  readonly className?: string | undefined;
}) {
  const sizes = BADGED_SIZES[size];
  return (
    <span
      {...(label === undefined ? { "aria-hidden": true } : { role: "img", "aria-label": label })}
      className={cn("relative inline-flex shrink-0", sizes.root, className)}
    >
      <EnvironmentMachineIcon
        kind={kind}
        className={cn("size-full", badge !== null && sizes.icon)}
      />
      {badge === null ? null : (
        <EnvironmentMachineIcon
          kind={badge}
          className={cn("absolute -right-0.5 -bottom-0.5", sizes.badge)}
        />
      )}
    </span>
  );
}

import { scopeThreadRef, scopedThreadKey } from "@noli/client-runtime/environment";
import { activeOrderKeyAt } from "@noli/client-runtime/state/thread-sort";
import { EnvironmentMachineIcon } from "../EnvironmentMachineIcon";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { EnvironmentMachineKind } from "@noli/contracts/environment";
import { useParams } from "@tanstack/react-router";
import { useGT } from "gt-react";
import { UsersIcon } from "lucide-react";
import { SortableSidebarMarker } from "../sidebar/SidebarListMarkers";
import { cn } from "../../lib/utils";
import { friendRouteId, useFriendHosts } from "../../state/friends";
import {
  JumpHintBadge,
  RelativeTimeLabel,
  sidebarRowActiveClassName,
  sidebarRowBaseClassName,
  sidebarRowIdleClassName,
} from "../sidebar/SidebarThreadRow";

const inboxKey = (via: string, id: string) => `friend:${via}:${id}` as const;

export function useFriendRouteKey() {
  return useParams({
    strict: false,
    select: ({ viaEnvironmentId, sharedId }) =>
      viaEnvironmentId && sharedId ? inboxKey(viaEnvironmentId, sharedId) : null,
  });
}

export function useFriendInbox(
  excluded: ReadonlySet<EnvironmentId>,
  includeRows: boolean,
  activeKey: string | null,
) {
  const hosts = useFriendHosts();
  const outgoing = new Set(
    hosts.flatMap(
      (h) =>
        h.state?.shares.map((s) => scopedThreadKey(scopeThreadRef(h.environmentId, s.threadId))) ??
        [],
    ),
  );
  const rows = hosts
    .flatMap(({ state, environmentId, label }) => {
      if (!state || !includeRows || excluded.has(environmentId)) return [];
      return state.connections.flatMap((c) =>
        c.threads.flatMap((t) => {
          if (
            c.deliveries?.some(
              (d) => d.shareId === t.shareId && d.id === "leave" && d.status === "pending",
            )
          )
            return [];
          const sharedKey = inboxKey(environmentId, friendRouteId(c.address, t.shareId));
          return [
            {
              sharedKey,
              target: { environmentId, address: c.address, shareId: t.shareId },
              title: t.title,
              name: c.name,
              label,
              updatedAt: t.updatedAt,
              active: activeKey === sharedKey,
              unread: !c.opened.includes(t.shareId),
              offline: c.status !== "online",
              unavailable: t.unavailable,
              order: activeOrderKeyAt(Date.parse(t.updatedAt) || 0),
            },
          ];
        }),
      );
    })
    .sort((a, b) => (a.order < b.order ? -1 : a.order > b.order ? 1 : 0));
  return { rows, outgoing };
}
export type SharedInboxThread = ReturnType<typeof useFriendInbox>["rows"][number];

export function FriendInboxRow({
  row,
  onOpen,
  machine,
  jumpLabel,
  revealRef,
  search,
}: {
  row: SharedInboxThread;
  machine: EnvironmentMachineKind;
  onOpen: () => void;
  jumpLabel?: string | undefined;
  revealRef?: ((row: HTMLElement, key: string) => (() => void) | undefined) | undefined;
  search?: {
    id: string;
    highlighted: boolean;
    keyboard: boolean;
    reveal: boolean;
    highlight: () => void;
  };
}) {
  const gt = useGT();
  const selected = search?.highlighted ?? row.active;
  const reveal = search?.reveal;
  const revealRow = (element: HTMLButtonElement | null) => {
    if (!element) return;
    if (reveal) element.scrollIntoView({ block: "nearest" });
    return revealRef?.(element, row.sharedKey);
  };
  const button = (
    <button
      type="button"
      id={search?.id}
      role={search ? "option" : undefined}
      tabIndex={search ? -1 : undefined}
      aria-selected={search?.highlighted}
      aria-current={row.active ? "page" : undefined}
      data-sidebar-row={row.sharedKey}
      ref={revealRow}
      className={cn(
        sidebarRowBaseClassName,
        selected ? sidebarRowActiveClassName : sidebarRowIdleClassName,
        search?.keyboard && "ring-2 ring-inset ring-ring",
        search?.highlighted &&
          "forced-colors:outline-solid forced-colors:outline-2 forced-colors:-outline-offset-2",
        "block px-(--sidebar-row-content-inset) py-(--sidebar-content-inset)",
      )}
      onClick={onOpen}
      onPointerDown={search ? (event) => event.preventDefault() : undefined}
      onMouseMove={search?.highlight}
    >
      <span className="flex h-5 items-center gap-1.5 text-xs text-secondary-label">
        <UsersIcon className="size-3.5 shrink-0" />
        <span className="me-auto truncate">{gt`Shared by ${{ name: row.name }}`}</span>
        {jumpLabel ? (
          <JumpHintBadge label={jumpLabel} />
        ) : (
          <RelativeTimeLabel timestamp={row.updatedAt} />
        )}
      </span>
      <span className="mt-1 flex h-5 items-center gap-1.5 text-sm font-medium">
        <span dir="auto" className="truncate">
          {row.title}
        </span>
        {row.unread ? (
          <span
            role="img"
            aria-label={gt`Unread`}
            className="size-1.5 shrink-0 rounded-full bg-primary"
          />
        ) : null}
      </span>
      <span className="mt-0.5 flex min-h-4 items-center gap-1.5 text-xs text-secondary-label">
        <EnvironmentMachineIcon
          kind={machine}
          aria-hidden
          className="size-3.5 shrink-0 text-icon-muted"
        />
        <span className="truncate">
          {row.offline ? gt`Offline` : row.unavailable ? gt`Not available right now` : row.label}
        </span>
      </span>
    </button>
  );
  const className =
    "list-none py-0.5 [contain-intrinsic-size:auto_--spacing(19)] [content-visibility:auto]";
  return search ? (
    <li role="presentation" className={className}>
      {button}
    </li>
  ) : (
    <SortableSidebarMarker
      marker={row.sharedKey}
      className={className}
      data-sidebar-section="active"
    >
      {button}
    </SortableSidebarMarker>
  );
}

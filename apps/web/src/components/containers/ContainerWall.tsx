import { useAtomValue } from "@effect/atom-react";
import { scopedThreadKey } from "@noli/client-runtime/environment";
import {
  projectContainerWallState,
  type ContainerThreadOpsState,
  type ContainerWallGrantRow,
} from "@noli/client-runtime/state/containers";
import { CommandId, type ProjectId } from "@noli/contracts/baseSchemas";
import type {
  ContainerBlockedEntry,
  ContainerExposedPort,
  ContainerThreadSnapshot,
} from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { BRAILLE_CELL } from "@noli/shared/brand/braille";
import { normalizeContainerSiteHost } from "@noli/shared/containerPolicy";
import { part, plural, T, useGT, useMessages, Var } from "gt-react";
import { useState, type ReactNode } from "react";

import "~/brand/motion.css";
import { useClientSettings } from "../../hooks/useSettings";
import { cn, randomUUID } from "../../lib/utils";
import { observeVisibleAnimation } from "../../lib/visibleAnimation";
import { readLocalApi } from "../../localApi";
import { isPreviewSupportedInRuntime } from "../../previewStateStore";
import { useRightPanelStore } from "../../rightPanelStore";
import { containerEnvironment } from "../../state/containers";
import { useEnvironmentSupportsServerBrowser } from "../../state/entities";
import { previewEnvironment } from "../../state/preview";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatDayAwareTimestamp } from "../../timestampFormat";
import { openPreviewSession } from "../preview/openPreviewSession";
import { Button } from "../ui/button";
import { Menu, MenuItem, MenuPopup, MenuTrigger } from "../ui/menu";
import { useOpenContainerSettings } from "./containerNavigation";

const WALL_SPINE_YS = [2, 6, 10, 14, 18, 22, 26] as const;
const WALL_BRIDGE_SPINE_YS = [2, 6, 22, 26] as const;
const DESKTOP_BRIDGE_XS = [4, 9, 14, 19, 24] as const;
const MOBILE_BRIDGE_XS = [4, 8, 12] as const;
const OPENING_GRANTS_MAX = 16;

function extractHostFromHostPort(hostPort: string): string | null {
  const trimmed = hostPort.trim();
  if (trimmed.length === 0 || trimmed.startsWith("[")) return null;
  const colonIndex = trimmed.lastIndexOf(":");
  const candidate = colonIndex > 0 ? trimmed.slice(0, colonIndex) : trimmed;
  return normalizeContainerSiteHost(candidate);
}

function WallSpineCell({
  kind,
  open,
  opening = false,
  onOpeningEnd,
}: {
  readonly kind: "bridge" | "blocked" | "header";
  readonly open: boolean;
  readonly opening?: boolean;
  readonly onOpeningEnd?: () => void;
}) {
  const r = BRAILLE_CELL.radius;
  const showBridge = kind === "bridge" && open;
  return (
    <div
      aria-hidden
      className="flex h-7 w-4 shrink-0 items-center justify-center @md/container:w-7"
    >
      <svg
        viewBox="0 0 28 28"
        width={28}
        height={28}
        className="hidden h-7 w-7 shrink-0 @md/container:block"
      >
        {showBridge ? (
          <>
            {WALL_BRIDGE_SPINE_YS.map((cy) => (
              <circle key={`s:${cy}`} cx={14} cy={cy} r={r} fill="var(--instrument-unlit)" />
            ))}
            <g
              ref={opening ? observeVisibleAnimation : undefined}
              data-wall-bridge={opening ? "opening" : "open"}
              onAnimationEnd={opening ? onOpeningEnd : undefined}
            >
              {DESKTOP_BRIDGE_XS.map((cx) => (
                <circle
                  key={`b:${cx}`}
                  cx={cx}
                  cy={14}
                  r={r}
                  fill="var(--instrument-lit)"
                  data-lit=""
                />
              ))}
            </g>
          </>
        ) : (
          <>
            {WALL_SPINE_YS.map((cy) => (
              <circle key={`s:${cy}`} cx={14} cy={cy} r={r} fill="var(--instrument-unlit)" />
            ))}
            {kind === "blocked" ? (
              <circle
                cx={21}
                cy={14}
                r={r}
                fill="var(--instrument-warn)"
                data-wall-dot="warn"
                data-lit=""
              />
            ) : null}
          </>
        )}
      </svg>
      <svg
        viewBox="0 0 16 28"
        width={16}
        height={28}
        className="block h-7 w-4 shrink-0 @md/container:hidden"
      >
        {showBridge ? (
          <>
            {WALL_BRIDGE_SPINE_YS.map((cy) => (
              <circle key={`ms:${cy}`} cx={8} cy={cy} r={r} fill="var(--instrument-unlit)" />
            ))}
            <g
              ref={opening ? observeVisibleAnimation : undefined}
              data-wall-bridge={opening ? "opening" : "open"}
              onAnimationEnd={opening ? onOpeningEnd : undefined}
            >
              {MOBILE_BRIDGE_XS.map((cx) => (
                <circle
                  key={`mb:${cx}`}
                  cx={cx}
                  cy={14}
                  r={r}
                  fill="var(--instrument-lit)"
                  data-lit=""
                />
              ))}
            </g>
          </>
        ) : (
          <>
            {WALL_SPINE_YS.map((cy) => (
              <circle key={`ms:${cy}`} cx={8} cy={cy} r={r} fill="var(--instrument-unlit)" />
            ))}
            {kind === "blocked" ? (
              <circle
                cx={13}
                cy={14}
                r={r}
                fill="var(--instrument-warn)"
                data-wall-dot="warn"
                data-lit=""
              />
            ) : null}
          </>
        )}
      </svg>
    </div>
  );
}

function WallSectionHeader({ title }: { readonly title: string }) {
  return (
    <div className="grid grid-cols-[16px_minmax(0,1fr)] items-center gap-x-2 border-t border-border/60 pt-2 pb-1 first:border-t-0 @md/container:grid-cols-[minmax(0,1fr)_28px_minmax(0,1fr)]">
      <div className="col-start-1 flex items-center justify-center @md/container:col-start-2 @md/container:row-start-1">
        <WallSpineCell kind="header" open={false} />
      </div>
      <h3 className="col-start-2 font-chrome text-xs font-medium text-muted-foreground @md/container:col-start-1 @md/container:row-start-1">
        {title}
      </h3>
    </div>
  );
}

function WallRow({
  inside,
  outside,
  kind = "bridge",
  bridgeOpen,
  opening = false,
  onOpeningEnd,
  dimmed = false,
}: {
  readonly inside: ReactNode;
  readonly outside: ReactNode;
  readonly kind?: "bridge" | "blocked";
  readonly bridgeOpen: boolean;
  readonly opening?: boolean;
  readonly onOpeningEnd?: () => void;
  readonly dimmed?: boolean;
}) {
  return (
    <li
      className={cn(
        "grid grid-cols-[16px_minmax(0,1fr)] items-start gap-x-2 py-1.5 @md/container:grid-cols-[minmax(0,1fr)_28px_minmax(0,1fr)] @md/container:items-center",
        dimmed && "opacity-60",
      )}
    >
      <div className="col-start-1 row-span-2 flex items-start justify-center @md/container:col-start-2 @md/container:row-span-1 @md/container:row-start-1 @md/container:items-center">
        <WallSpineCell
          kind={kind}
          open={bridgeOpen}
          opening={opening}
          {...(onOpeningEnd ? { onOpeningEnd } : {})}
        />
      </div>
      <div className="col-start-2 min-w-0 text-xs text-foreground wrap-anywhere @md/container:col-start-1 @md/container:row-start-1">
        <span className="sr-only">
          <T>Inside:</T>{" "}
        </span>
        {inside}
      </div>
      <div className="col-start-2 mt-1 min-w-0 text-xs text-muted-foreground wrap-anywhere @md/container:col-start-3 @md/container:row-start-1 @md/container:mt-0">
        <span className="sr-only">
          <T>Outside:</T>{" "}
        </span>
        {outside}
      </div>
    </li>
  );
}

function FolderGrantRow({
  grant,
  wallOpen,
  opening,
  onOpeningEnd,
  canRevoke,
  onRevoke,
  onOpenSettings,
}: {
  readonly grant: ContainerWallGrantRow;
  readonly wallOpen: boolean;
  readonly opening: boolean;
  readonly onOpeningEnd: () => void;
  readonly canRevoke: boolean;
  readonly onRevoke: (grantId: string) => void;
  readonly onOpenSettings: () => void;
}) {
  const gt = useGT();
  const [confirming, setConfirming] = useState(false);
  const modeLabel =
    grant.mode === "rw"
      ? gt({ context: "folder access permission" })`Read and write`
      : gt({ context: "folder access permission" })`Read only`;

  return (
    <WallRow
      bridgeOpen={grant.bridgeOpen && !grant.revoking}
      opening={opening}
      onOpeningEnd={onOpeningEnd}
      dimmed={grant.revoking}
      inside={
        <div className="flex min-w-0 flex-col gap-0.5">
          <code dir="ltr" className="truncate font-chrome text-xs text-foreground">
            {grant.target}
          </code>
          <span className="font-chrome text-2xs text-muted-foreground">{modeLabel}</span>
        </div>
      }
      outside={
        grant.origin === "thread" && grant.grantId !== null ? (
          grant.revoking ? (
            <div className="flex items-center justify-end gap-2">
              <span className="font-chrome text-2xs text-muted-foreground">
                <T>Revoking…</T>
              </span>
            </div>
          ) : confirming && wallOpen ? (
            <div className="flex flex-wrap items-center justify-end gap-1.5">
              <span className="me-auto text-xs text-warning-foreground">
                <T>Revoking restarts the container.</T>
              </span>
              <Button size="xs" variant="outline" onClick={() => setConfirming(false)}>
                <T>Cancel</T>
              </Button>
              <Button
                size="xs"
                variant="destructive"
                disabled={!canRevoke}
                onClick={() => {
                  setConfirming(false);
                  if (grant.grantId !== null) onRevoke(grant.grantId);
                }}
              >
                <T>Revoke and restart</T>
              </Button>
            </div>
          ) : (
            <div className="flex items-center justify-end gap-2">
              <Button
                size="xs"
                variant="ghost"
                disabled={!canRevoke}
                onClick={() => {
                  if (wallOpen) {
                    setConfirming(true);
                  } else if (grant.grantId !== null) {
                    onRevoke(grant.grantId);
                  }
                }}
              >
                {gt({ context: "verb, removes an access grant" })`Revoke`}
              </Button>
            </div>
          )
        ) : grant.origin === "project" ? (
          <div className="flex items-center justify-end gap-2">
            <Button size="xs" variant="ghost" onClick={onOpenSettings}>
              <T>Settings</T>
            </Button>
          </div>
        ) : (
          <div className="flex items-center justify-end">
            <span className="font-chrome text-2xs text-muted-foreground">
              <T>Preset</T>
            </span>
          </div>
        )
      }
    />
  );
}

function BlockedHitRow({
  hit,
  projectName,
  granting,
  canGrantThread,
  canGrantProject,
  onGrant,
}: {
  readonly hit: ContainerBlockedEntry;
  readonly projectName: string | null;
  readonly granting: boolean;
  readonly canGrantThread: boolean;
  readonly canGrantProject: boolean;
  readonly onGrant: (host: string, scope: "thread" | "project") => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const host = extractHostFromHostPort(hit.hostPort);
  const canAllow = hit.allowable && host !== null && (canGrantThread || canGrantProject);
  const when = formatDayAwareTimestamp(hit.lastSeenAt, timestampFormat, undefined, undefined, m);

  return (
    <WallRow
      kind="blocked"
      bridgeOpen={false}
      inside={
        <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
          <code dir="ltr" className="truncate font-chrome text-xs text-foreground">
            {hit.hostPort}
          </code>
          <span className="font-chrome text-2xs tabular-nums text-muted-foreground">
            {`${hit.count}×`}
          </span>
          {when ? (
            <span className="font-chrome text-2xs tabular-nums text-muted-foreground">{when}</span>
          ) : null}
        </div>
      }
      outside={
        <div className="flex items-center justify-end gap-2">
          {granting ? (
            <span className="font-chrome text-2xs text-muted-foreground">
              <T>Allowing…</T>
            </span>
          ) : canAllow && host !== null ? (
            <Menu>
              <MenuTrigger
                render={
                  <Button size="xs" variant="outline">
                    {gt({ context: "verb, opens menu to allow a blocked site" })`Allow…`}
                  </Button>
                }
              />
              <MenuPopup align="end">
                {canGrantThread ? (
                  <MenuItem onClick={() => onGrant(host, "thread")}>
                    <T>Allow for this thread</T>
                  </MenuItem>
                ) : null}
                {canGrantProject ? (
                  <MenuItem onClick={() => onGrant(host, "project")}>
                    {projectName !== null
                      ? gt`Always for ${{ project: projectName }}`
                      : gt`Always for this project`}
                  </MenuItem>
                ) : null}
              </MenuPopup>
            </Menu>
          ) : hit.denyReason === "gateway_only" ? (
            <span className="font-chrome text-2xs text-muted-foreground">
              <T>Goes through this machine</T>
            </span>
          ) : hit.denyReason === "policy_private_ip" ? (
            <span className="font-chrome text-2xs text-muted-foreground">
              <T>Private address blocked</T>
            </span>
          ) : null}
        </div>
      }
    />
  );
}

/**
 * The Wall (`Inside ⋮ Outside`): pure projection of a thread container's active boundaries,
 * grants, exposed ports, and blocked egress attempts.
 */
export function ContainerWall({
  threadRef,
  projectId,
  projectName,
  machineLabel,
  snapshot,
  opsState,
  threadArchived,
  loadingMoreBlocked,
  onLoadMoreBlocked,
}: {
  readonly threadRef: ScopedThreadRef;
  readonly projectId: ProjectId | null;
  readonly projectName: string | null;
  readonly machineLabel: string;
  readonly snapshot: ContainerThreadSnapshot;
  readonly opsState: ContainerThreadOpsState;
  readonly threadArchived: boolean;
  readonly loadingMoreBlocked: boolean;
  readonly onLoadMoreBlocked: () => void;
}) {
  const gt = useGT();
  const openContainerSettings = useOpenContainerSettings();
  const wallState = projectContainerWallState(snapshot, opsState.pendingOps, { threadArchived });

  const canImportCommits = useAtomValue(
    containerEnvironment.importCommits.permissionAtom(threadRef.environmentId),
  );
  const canRevokeGrant = useAtomValue(
    containerEnvironment.revokeGrant.permissionAtom(threadRef.environmentId),
  );
  const canGrantThreadSite = useAtomValue(
    containerEnvironment.grantSite.permissionAtom(threadRef.environmentId, {
      scope: "thread",
    }),
  );
  const canGrantProjectSite = useAtomValue(
    containerEnvironment.grantSite.permissionAtom(threadRef.environmentId, {
      scope: "project",
    }),
  );
  const canOperatePreview = useAtomValue(
    previewEnvironment.open.permissionAtom(threadRef.environmentId),
  );
  const serverBrowserAvailable = useEnvironmentSupportsServerBrowser(threadRef.environmentId);
  const canOpenInAppPreview =
    canOperatePreview && (isPreviewSupportedInRuntime() || serverBrowserAvailable);

  const importCommits = useAtomCommand(containerEnvironment.importCommits, {
    reportFailure: true,
  });
  const revokeGrant = useAtomCommand(containerEnvironment.revokeGrant, { reportFailure: true });
  const grantSite = useAtomCommand(containerEnvironment.grantSite, { reportFailure: true });
  const openPreview = useAtomCommand(previewEnvironment.open, { reportFailure: false });

  // Track seen grant IDs in render-derived state so initial mounts, tab re-entry, and reconnects
  // never animate existing grants; only grants arriving incrementally while mounted open once.
  const currentThreadKey = scopedThreadKey(threadRef);
  const currentGrantIds = snapshot.grants.map((grant) => grant.id);
  const [grantAnim, setGrantAnim] = useState<{
    readonly threadKey: string;
    readonly knownIds: ReadonlySet<string>;
    readonly openingIds: ReadonlyArray<string>;
  }>(() => ({
    threadKey: currentThreadKey,
    knownIds: new Set(currentGrantIds),
    openingIds: [],
  }));
  if (grantAnim.threadKey !== currentThreadKey) {
    setGrantAnim({
      threadKey: currentThreadKey,
      knownIds: new Set(currentGrantIds),
      openingIds: [],
    });
  } else {
    const added = currentGrantIds.filter((id) => !grantAnim.knownIds.has(id));
    if (added.length > 0) {
      const nextKnown = new Set(grantAnim.knownIds);
      for (const id of added) nextKnown.add(id);
      const reduceMotion =
        typeof window !== "undefined" &&
        window.matchMedia("(prefers-reduced-motion: reduce)").matches;
      const nextOpening =
        reduceMotion || !wallState.wallOpen
          ? []
          : [...grantAnim.openingIds, ...added].slice(-OPENING_GRANTS_MAX);
      setGrantAnim({
        threadKey: currentThreadKey,
        knownIds: nextKnown,
        openingIds: nextOpening,
      });
    } else if (!wallState.wallOpen && grantAnim.openingIds.length > 0) {
      setGrantAnim({
        ...grantAnim,
        openingIds: [],
      });
    }
  }

  const clearOpeningGrantId = (grantId: string) => {
    setGrantAnim((current) =>
      current.openingIds.includes(grantId)
        ? { ...current, openingIds: current.openingIds.filter((id) => id !== grantId) }
        : current,
    );
  };

  const handleOpenSettings = () => {
    openContainerSettings({
      environmentId: threadRef.environmentId,
      ...(projectId === null ? {} : { projectId }),
    });
  };

  const handleImportCommits = () => {
    void importCommits({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
      },
    });
  };

  const handleRevokeGrant = (grantId: string) => {
    void revokeGrant({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
        grantId,
      },
    });
  };

  const handleGrantSite = (host: string, scope: "thread" | "project") => {
    void grantSite({
      environmentId: threadRef.environmentId,
      input: {
        commandId: CommandId.make(randomUUID()),
        threadId: threadRef.threadId,
        host,
        scope,
      },
    });
  };

  const handleOpenPortPreview = async ({ port, previewUrl }: ContainerExposedPort) => {
    if (canOpenInAppPreview) {
      const result = await openPreviewSession({
        openPreview,
        threadRef,
        // The browser maps the container's own port; `previewUrl` has this machine's.
        url: `http://localhost:${port}`,
      });
      if (result._tag === "Success") {
        useRightPanelStore.getState().openBrowser(threadRef, result.value.tabId);
        return;
      }
    }
    const api = readLocalApi();
    if (api) {
      await api.shell.openExternal(previewUrl).catch(() => undefined);
    }
  };

  const unimportedCount = snapshot.unimportedCommits ?? 0;
  const importButtonLabel = wallState.importingCommits
    ? gt`Importing…`
    : unimportedCount > 0
      ? gt`Import ${plural(
          { count: unimportedCount },
          {
            one: part`${{ count: unimportedCount }} commit`,
            other: part`${{ count: unimportedCount }} commits`,
          },
        )}`
      : gt`Import commits`;

  return (
    <div className="flex flex-col px-3 pb-4" data-container-wall-open={wallState.wallOpen}>
      <div className="hidden grid-cols-[minmax(0,1fr)_28px_minmax(0,1fr)] items-center gap-x-2 border-b border-border py-1.5 font-chrome text-2xs text-muted-foreground @md/container:grid">
        <span>{gt({ context: "container boundary side, inside container" })`Inside`}</span>
        <span aria-hidden />
        <span>{gt({ context: "container boundary side, host outside container" })`Outside`}</span>
      </div>

      {/* 1. Files */}
      <section aria-label={gt({ context: "container wall section" })`Files`}>
        <WallSectionHeader title={gt({ context: "container wall section" })`Files`} />
        <ul className="flex flex-col">
          <WallRow
            bridgeOpen={snapshot.record.workspaceMode !== "volume" && wallState.wallOpen}
            inside={
              <code dir="ltr" className="font-chrome text-xs text-foreground">
                /workspace
              </code>
            }
            outside={
              snapshot.record.workspaceMode === "volume" ? (
                <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
                  <span className="font-chrome text-xs text-foreground">
                    <T>Inside Docker</T>
                  </span>
                  <span className="font-chrome text-2xs text-muted-foreground">
                    {gt({ context: "folder access permission" })`Read and write`}
                  </span>
                </div>
              ) : (
                <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
                  <bdi dir="ltr" className="truncate font-chrome text-xs text-foreground">
                    {snapshot.record.worktreePath ?? gt`Project worktree`}
                  </bdi>
                  <span className="font-chrome text-2xs text-muted-foreground">
                    {gt({ context: "folder access permission" })`Read and write`}
                  </span>
                </div>
              )
            }
          />
          <WallRow
            bridgeOpen={false}
            inside={
              <span className="font-chrome text-xs text-foreground">
                <T>Private Git</T>
              </span>
            }
            outside={
              <div className="flex flex-col gap-1.5">
                <p className="text-xs text-muted-foreground">
                  <T>Commits stay here until you import them.</T>
                </p>
                <div>
                  <Button
                    size="xs"
                    variant="outline"
                    disabled={
                      !wallState.wallOpen || !canImportCommits || wallState.importingCommits
                    }
                    onClick={handleImportCommits}
                  >
                    {importButtonLabel}
                  </Button>
                </div>
              </div>
            }
          />
          {wallState.folders.map((grant) => (
            <FolderGrantRow
              key={grant.id}
              grant={grant}
              wallOpen={wallState.wallOpen}
              opening={grantAnim.openingIds.includes(grant.id)}
              onOpeningEnd={() => clearOpeningGrantId(grant.id)}
              canRevoke={canRevokeGrant}
              onRevoke={handleRevokeGrant}
              onOpenSettings={handleOpenSettings}
            />
          ))}
        </ul>
      </section>

      {/* 2. Accounts */}
      {snapshot.accounts.length > 0 ? (
        <section aria-label={gt({ context: "container wall section" })`Accounts`}>
          <WallSectionHeader title={gt({ context: "container wall section" })`Accounts`} />
          <ul className="flex flex-col">
            {snapshot.accounts.map((account) => (
              <WallRow
                key={`${account.kind}:${account.label}`}
                bridgeOpen={wallState.wallOpen}
                inside={
                  <span className="font-sans text-xs font-medium text-foreground">
                    {/* oxlint-disable-next-line noli/no-untranslated-copy -- Git is a proper product name */}
                    {account.providerName ?? (account.kind === "git" ? "Git" : account.label)}
                  </span>
                }
                outside={
                  <div className="flex min-w-0 flex-col gap-0.5">
                    <bdi className="truncate font-sans text-xs text-foreground">
                      {account.label}
                    </bdi>
                    <span className="text-xs text-muted-foreground">
                      {account.kind === "git" ? (
                        <T>
                          Token stays on{" "}
                          <bdi>
                            <Var>{machineLabel}</Var>
                          </bdi>
                        </T>
                      ) : (
                        <T>
                          Key stays on{" "}
                          <bdi>
                            <Var>{machineLabel}</Var>
                          </bdi>
                        </T>
                      )}
                    </span>
                  </div>
                }
              />
            ))}
          </ul>
        </section>
      ) : null}

      {/* 3. Sites */}
      {wallState.sites.length > 0 ? (
        <section aria-label={gt({ context: "container wall section, allowed domains" })`Sites`}>
          <WallSectionHeader
            title={gt({ context: "container wall section, allowed domains" })`Sites`}
          />
          <ul className="flex flex-col">
            {wallState.sites.map((grant) => (
              <WallRow
                key={grant.id}
                bridgeOpen={grant.bridgeOpen && !grant.revoking}
                opening={grantAnim.openingIds.includes(grant.id)}
                onOpeningEnd={() => clearOpeningGrantId(grant.id)}
                dimmed={grant.revoking}
                inside={
                  <code dir="ltr" className="truncate font-chrome text-xs text-foreground">
                    {grant.target}
                  </code>
                }
                outside={
                  grant.origin === "thread" && grant.grantId !== null ? (
                    <div className="flex items-center justify-end gap-2">
                      {grant.revoking ? (
                        <span className="font-chrome text-2xs text-muted-foreground">
                          <T>Revoking…</T>
                        </span>
                      ) : (
                        <Button
                          size="xs"
                          variant="ghost"
                          disabled={!canRevokeGrant}
                          onClick={() => {
                            if (grant.grantId !== null) handleRevokeGrant(grant.grantId);
                          }}
                        >
                          {gt({ context: "verb, removes an access grant" })`Revoke`}
                        </Button>
                      )}
                    </div>
                  ) : grant.origin === "project" ? (
                    <div className="flex items-center justify-end">
                      <Button size="xs" variant="ghost" onClick={handleOpenSettings}>
                        <T>Settings</T>
                      </Button>
                    </div>
                  ) : (
                    <div className="flex items-center justify-end">
                      <span className="font-chrome text-2xs text-muted-foreground">
                        <T>Preset</T>
                      </span>
                    </div>
                  )
                }
              />
            ))}
          </ul>
        </section>
      ) : null}

      {/* 4. Ports */}
      {snapshot.ports.length > 0 ? (
        <section aria-label={gt({ context: "container wall section, network ports" })`Ports`}>
          <WallSectionHeader
            title={gt({ context: "container wall section, network ports" })`Ports`}
          />
          <ul className="flex flex-col">
            {snapshot.ports.map((port) => (
              <WallRow
                key={port.port}
                bridgeOpen={wallState.wallOpen}
                inside={
                  <code dir="ltr" className="font-chrome text-xs text-foreground">
                    {`:${port.port}`}
                  </code>
                }
                outside={
                  <div className="flex items-center justify-end gap-2">
                    <Button
                      size="xs"
                      variant="outline"
                      disabled={!wallState.wallOpen}
                      onClick={() => void handleOpenPortPreview(port)}
                    >
                      <T>Open preview</T>
                    </Button>
                  </div>
                }
              />
            ))}
          </ul>
        </section>
      ) : null}

      {/* 5. Blocked */}
      {snapshot.blocked.length > 0 ? (
        <section
          aria-label={gt({ context: "container wall section, blocked outbound hosts" })`Blocked`}
        >
          <WallSectionHeader
            title={gt({ context: "container wall section, blocked outbound hosts" })`Blocked`}
          />
          <ul className="flex flex-col">
            {snapshot.blocked.map((hit) => {
              const host = extractHostFromHostPort(hit.hostPort);
              return (
                <BlockedHitRow
                  key={hit.id}
                  hit={hit}
                  projectName={projectName}
                  granting={host !== null && wallState.grantingHosts.has(host)}
                  canGrantThread={canGrantThreadSite}
                  canGrantProject={canGrantProjectSite}
                  onGrant={handleGrantSite}
                />
              );
            })}
          </ul>
          {snapshot.blockedNextCursor !== null ? (
            <div className="mt-1.5 flex justify-end">
              <Button
                size="xs"
                variant="ghost"
                disabled={loadingMoreBlocked}
                onClick={onLoadMoreBlocked}
              >
                {loadingMoreBlocked ? gt`Loading…` : gt`Show more`}
              </Button>
            </div>
          ) : null}
        </section>
      ) : null}
    </div>
  );
}

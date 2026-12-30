import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type {
  ManagedToolKey,
  ManagedToolOperation,
  ManagedToolStatus,
  ManagedToolsState,
} from "@noli/contracts/managedTools";
import { mSource, msg } from "gt-react";

import type { MessageResolver } from "../i18n/messages";

export type ManagedToolCategory = "harness" | "git" | "tunnel";

export const MANAGED_TOOL_CATEGORIES: ReadonlyArray<ManagedToolCategory> = [
  "harness",
  "git",
  "tunnel",
];

const MANAGED_TOOL_ORDER: ReadonlyArray<ManagedToolKey> = [
  "claude-code",
  "codex",
  "antigravity",
  "opencode",
  "gh",
  "glab",
  "origin",
  "gt",
  "cafe",
  "cloudflared",
];

export function managedToolCategory(tool: ManagedToolKey): ManagedToolCategory {
  switch (tool) {
    case "claude-code":
    case "codex":
    case "antigravity":
    case "opencode":
      return "harness";
    case "gh":
    case "glab":
    case "origin":
    case "gt":
    case "cafe":
      return "git";
    case "cloudflared":
      return "tunnel";
  }
}

export function managedToolSortRank(tool: ManagedToolKey): number {
  const index = MANAGED_TOOL_ORDER.indexOf(tool);
  return index === -1 ? MANAGED_TOOL_ORDER.length : index;
}

/** One machine that serves `managedTools.state`, as Settings sees it. */
export interface ManagedToolsMachine {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  /** Null until the machine's first state arrives. */
  readonly state: ManagedToolsState | null;
  /** The connection may install, roll back and cancel there (`environment:maintain`). */
  readonly canMaintain: boolean;
}

/** `repair` reinstalls the same version over a damaged release. */
export type ManagedToolAction = "install" | "update" | "repair";

export interface ManagedToolRow {
  readonly environmentId: EnvironmentId;
  readonly machineLabel: string;
  readonly canMaintain: boolean;
  readonly status: ManagedToolStatus;
  readonly action: ManagedToolAction | null;
  readonly running: ManagedToolOperation | null;
  readonly canRollback: boolean;
  /** Why the latest install or rollback did not finish. */
  readonly failure: string | null;
}

export interface ManagedToolUpdateTarget {
  readonly environmentId: EnvironmentId;
  readonly tool: ManagedToolKey;
  /** The offer this machine published; another machine's id would be refused as stale. */
  readonly offerId: string;
}

export interface ManagedToolGroup {
  readonly tool: ManagedToolKey;
  readonly label: string;
  readonly rows: ReadonlyArray<ManagedToolRow>;
  /** Machines with the tool installed run different versions of it. */
  readonly skewed: boolean;
  /** "Update all machines": each machine's own offer, where this connection may install. */
  readonly updateAll: ReadonlyArray<ManagedToolUpdateTarget>;
}

function actionFor(status: ManagedToolStatus, running: boolean): ManagedToolAction | null {
  if (running || status.offer === null) return null;
  switch (status.installation) {
    case "missing":
      return "install";
    case "damaged":
      return "repair";
    case "ready":
      return "update";
  }
}

function failureFor(operation: ManagedToolOperation | null, resolve: MessageResolver) {
  if (operation?.state === "stale") {
    return (
      operation.message ??
      resolve(msg("A newer release was published before this one installed. Try again."))
    );
  }
  if (operation?.state === "failed") {
    return (
      operation.message ??
      (operation.kind === "rollback"
        ? resolve(msg("The rollback did not finish."))
        : resolve(msg("The install did not finish. Check for updates and try again.")))
    );
  }
  return null;
}

/** Tools in the order the first machine lists them, one row per machine that supports the tool. */
export function managedToolGroups(
  machines: ReadonlyArray<ManagedToolsMachine>,
  resolve: MessageResolver = mSource,
): ReadonlyArray<ManagedToolGroup> {
  const groups = new Map<ManagedToolKey, { label: string; rows: ManagedToolRow[] }>();
  for (const machine of machines) {
    for (const status of machine.state?.tools ?? []) {
      if (!status.supported) continue;
      const running = status.operation?.state === "running" ? status.operation : null;
      const row: ManagedToolRow = {
        environmentId: machine.environmentId,
        machineLabel: machine.label,
        canMaintain: machine.canMaintain,
        status,
        action: actionFor(status, running !== null),
        running,
        canRollback: running === null && status.previous !== null,
        failure: running === null ? failureFor(status.operation, resolve) : null,
      };
      const group = groups.get(status.tool);
      if (group) group.rows.push(row);
      else groups.set(status.tool, { label: status.label, rows: [row] });
    }
  }
  return [...groups].map(([tool, { label, rows }]) => {
    const versions = new Set(rows.flatMap((row) => row.status.active?.version ?? []));
    return {
      tool,
      label,
      rows,
      skewed: versions.size > 1,
      updateAll: rows.flatMap((row) =>
        row.canMaintain && (row.action === "update" || row.action === "repair") && row.status.offer
          ? [{ environmentId: row.environmentId, tool, offerId: row.status.offer.id }]
          : [],
      ),
    };
  });
}

export function managedToolProgressLabel(
  operation: ManagedToolOperation,
  resolve: MessageResolver = mSource,
): string {
  switch (operation.phase) {
    case "preparing":
      return resolve(msg("Preparing…"));
    case "downloading":
      return resolve(msg("Downloading…"));
    case "installing":
      return resolve(msg("Installing…"));
    case "verifying":
      return resolve(msg("Verifying…"));
    case "waiting":
      return resolve(msg("Waiting for running sessions to finish…"));
    case "activating":
      return resolve(msg("Activating…"));
    case null:
      return operation.kind === "rollback"
        ? resolve(msg("Rolling back…"))
        : resolve(msg("Starting…"));
  }
}

/** The latest check across machines, or null when none has checked yet. */
export function lastManagedToolsCheck(machines: ReadonlyArray<ManagedToolsMachine>) {
  let latest: number | null = null;
  for (const machine of machines) {
    for (const status of machine.state?.tools ?? []) {
      if (status.checkedAt !== null && (latest === null || status.checkedAt > latest)) {
        latest = status.checkedAt;
      }
    }
  }
  return latest;
}

/** The managed tool a provider driver runs, or null for a driver Noli does not install. */
export function managedToolForDriver(driver: string): ManagedToolKey | null {
  switch (driver) {
    case "claudeAgent":
      return "claude-code";
    case "codex":
      return "codex";
    case "antigravity":
      return "antigravity";
    case "opencode":
      return "opencode";
    default:
      return null;
  }
}

/**
 * The install a view shows: the one its own start began. Right after the install is admitted,
 * the tool's state can still carry its previous operation.
 */
export const ownInstallOperation = (
  started: ManagedToolOperation,
  status: ManagedToolStatus | null | undefined,
): ManagedToolOperation => (status?.operation?.id === started.id ? status.operation : started);

/** Whether the install `started` began left its release active; `undefined` while it runs. */
export function managedInstallOutcome(
  started: ManagedToolOperation,
  status: ManagedToolStatus | null | undefined,
): boolean | undefined {
  const operation = ownInstallOperation(started, status);
  if (operation.state === "running") return undefined;
  return operation.state === "succeeded";
}

export interface InstalledToolSummary {
  readonly group: ManagedToolGroup;
  /** Number of visible machines where the tool is currently installed (`active !== null`). */
  readonly installedCount: number;
  /** Total visible machines that support this tool. */
  readonly supportedCount: number;
  /** Uniform active version, or `"min – max"` when versions differ across machines. */
  readonly versionSummary: string | null;
  readonly hasRunning: boolean;
  readonly hasDamaged: boolean;
  readonly hasFailure: boolean;
}

/**
 * Tools currently installed, updating, or damaged on at least one machine, summarized to one
 * scannable row per tool for Settings → Noli Mesh → Updates & tools.
 */
export function installedToolSummaries(
  machines: ReadonlyArray<ManagedToolsMachine>,
  resolve: MessageResolver = mSource,
): ReadonlyArray<InstalledToolSummary> {
  return managedToolGroups(machines, resolve)
    .filter((group) =>
      group.rows.some(
        (row) =>
          row.status.active !== null ||
          row.status.operation !== null ||
          row.status.installation === "damaged",
      ),
    )
    .sort((a, b) => managedToolSortRank(a.tool) - managedToolSortRank(b.tool))
    .map((group) => {
      const activeVersions = [
        ...new Set(
          group.rows.flatMap((row) =>
            row.status.active === null ? [] : [row.status.active.version],
          ),
        ),
      ].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
      const versionSummary =
        activeVersions.length === 0
          ? null
          : activeVersions.length === 1
            ? activeVersions[0]!
            : `${activeVersions[0]} – ${activeVersions.at(-1)}`;
      return {
        group,
        installedCount: group.rows.filter((row) => row.status.active !== null).length,
        supportedCount: group.rows.length,
        versionSummary,
        hasRunning: group.rows.some((row) => row.running !== null),
        hasDamaged: group.rows.some((row) => row.status.installation === "damaged"),
        hasFailure: group.rows.some(
          (row) => row.failure !== null || row.status.checkError !== null,
        ),
      };
    });
}

export interface InstallableToolTarget {
  readonly environmentId: EnvironmentId;
  readonly machineLabel: string;
  readonly status: ManagedToolStatus;
}

export interface InstallableToolCandidate {
  readonly tool: ManagedToolKey;
  readonly label: string;
  readonly category: ManagedToolCategory;
  readonly targets: ReadonlyArray<InstallableToolTarget>;
}

/**
 * Lists tools missing on at least one connected maintainable machine, sorted by functional
 * category (harnesses, git providers, tunnels) so the Install tool picker groups related tools.
 */
export function installableToolCandidates(
  machines: ReadonlyArray<ManagedToolsMachine>,
): ReadonlyArray<InstallableToolCandidate> {
  const byTool = new Map<
    ManagedToolKey,
    { label: string; category: ManagedToolCategory; targets: InstallableToolTarget[] }
  >();
  for (const machine of machines) {
    if (!machine.canMaintain || machine.state === null) continue;
    for (const status of machine.state.tools) {
      if (!status.supported || status.active !== null || status.operation?.state === "running") {
        continue;
      }
      const existing = byTool.get(status.tool);
      const target: InstallableToolTarget = {
        environmentId: machine.environmentId,
        machineLabel: machine.label,
        status,
      };
      if (existing) existing.targets.push(target);
      else {
        byTool.set(status.tool, {
          label: status.label,
          category: managedToolCategory(status.tool),
          targets: [target],
        });
      }
    }
  }
  return [...byTool.entries()]
    .map(([tool, entry]) => ({ tool, ...entry }))
    .sort((a, b) => managedToolSortRank(a.tool) - managedToolSortRank(b.tool));
}

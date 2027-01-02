import { useAtomValue } from "@effect/atom-react";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { AuthAccessWriteScope } from "@noli/contracts/auth";
import { CommandId, type EnvironmentId, type ProjectId } from "@noli/contracts/baseSchemas";
import type {
  ContainerArchivedRetention,
  ContainerDeleteConfirmation,
  ContainerEngineStatus,
  ContainerPendingCleanupEntry,
  ContainerPolicy,
  ContainerProjectModelAccountApproval,
  ContainerProjectPolicy,
  ContainerSharedFolderRule,
  ContainerSitesPreset,
  ContainerWorkspaceMode,
  ExecutionTarget,
} from "@noli/contracts/containers";
import { ServerSettingsError } from "@noli/contracts/settings";
import {
  classifyOpenCodeContainerEndpoint,
  CONTAINER_DEFAULT_GATEWAY_HOSTS,
  normalizeContainerSiteHost,
} from "@noli/shared/containerPolicy";
import { useNavigate } from "@tanstack/react-router";
import * as Schema from "effect/Schema";
import { msg, part, plural, T, useGT, useMessages, Var, type Msg } from "gt-react";
import { useEffect, useRef, useState, type FormEvent } from "react";

import { useDocumentVisible } from "../../lib/useDocumentVisible";
import { randomUUID } from "../../lib/utils";
import { accounts } from "../../state/accounts";
import { containerEnvironment } from "../../state/containers";
import { useServerConfigs } from "../../state/entities";
import { useEnvironments } from "../../state/environments";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { suppressContainerOperationToast } from "../containers/containerNotifications";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import { Toggle, ToggleGroup } from "../ui/toggle-group";
import { SettingsGroup } from "./SettingsGroup";
import { useSettingsScope } from "./SettingsScopeContext";
import { SettingsScopeNotice } from "./SettingsScopeNotice";
import {
  SettingResetButton,
  SettingsPageContainer,
  SettingsRow,
  SettingsSection,
} from "./settingsLayout";
import type { ResolvedSettingsScope } from "./settingsScope";
import { useScopedSettings, useUpdateScopedSettings } from "./useScopedSettings";

const isServerSettingsError = Schema.is(ServerSettingsError);

const EXECUTION_TARGETS: readonly ExecutionTarget[] = ["container", "host"];
const WORKSPACE_MODES: readonly ContainerWorkspaceMode[] = ["bind_worktree", "volume"];
const SITES_PRESETS: readonly ContainerSitesPreset[] = ["provider_and_git", "package_registries"];
const ARCHIVED_RETENTIONS: readonly ContainerArchivedRetention[] = ["keep", "30d", "90d"];
const CPU_CORE_CHOICES: readonly number[] = [1, 2, 4, 6, 8, 12, 16];
const MEMORY_GB_CHOICES: readonly number[] = [2, 4, 8, 12, 16, 24, 32];
const PIDS_LIMIT_CHOICES: readonly number[] = [256, 512, 1024, 2048, 4096];

const EMPTY_PROJECT_POLICY: ContainerProjectPolicy = {
  allowedSites: [],
  sharedFolders: [],
};

const TARGET_LABELS: Readonly<Record<ExecutionTarget, string | Msg>> = {
  container: msg({ context: "execution target, isolated container runtime" })`Container`,
  host: msg({ context: "execution target, runs directly on the host machine" })`Host`,
};

const WORKSPACE_MODE_LABELS_MAC: Readonly<Record<ContainerWorkspaceMode, string | Msg>> = {
  bind_worktree: msg({
    context: "container workspace storage, host worktree bind-mounted into Docker on macOS",
  })`Shared with this Mac`,
  volume: msg({
    context: "container workspace storage, isolated Docker volume on macOS",
  })`Inside Docker (faster on macOS)`,
};

const WORKSPACE_MODE_LABELS_HOST: Readonly<Record<ContainerWorkspaceMode, string | Msg>> = {
  bind_worktree: msg({
    context: "container workspace storage, host worktree bind-mounted into Docker on Linux/Windows",
  })`Shared with host`,
  volume: msg({
    context: "container workspace storage, isolated Docker volume with no host bind",
  })`Inside Docker`,
};

function workspaceModeLabel(mode: ContainerWorkspaceMode, isMac: boolean): string | Msg {
  return isMac ? WORKSPACE_MODE_LABELS_MAC[mode] : WORKSPACE_MODE_LABELS_HOST[mode];
}

const SITES_PRESET_LABELS: Readonly<Record<ContainerSitesPreset, string>> = {
  provider_and_git: msg("Provider and Git only"),
  package_registries: msg("Package registries"),
};

const ARCHIVED_RETENTION_LABELS: Readonly<Record<ContainerArchivedRetention, string | Msg>> = {
  keep: msg({ context: "storage retention, never automatically delete" })`Keep`,
  "30d": msg("Delete after 30 days"),
  "90d": msg("Delete after 90 days"),
};

// Out of the component: the React Compiler cannot compile a computed key in a destructuring pattern.
function withoutKey<T extends object, K extends keyof T>(record: T, key: K): Omit<T, K> {
  const { [key]: _removed, ...rest } = record;
  return rest;
}

function isDefaultProjectPolicy(project: ContainerProjectPolicy): boolean {
  return (
    project.defaultExecutionTarget === undefined &&
    project.workspaceMode === undefined &&
    project.sitesPreset === undefined &&
    project.allowedSites.length === 0 &&
    project.sharedFolders.length === 0 &&
    (project.modelAccounts?.length ?? 0) === 0 &&
    project.image === undefined
  );
}

function isContainerPolicyConflict(error: unknown): boolean {
  if (isServerSettingsError(error)) {
    return error.operation === "container-policy-changed";
  }
  return (
    typeof error === "object" &&
    error !== null &&
    "operation" in error &&
    (error as { readonly operation?: unknown }).operation === "container-policy-changed"
  );
}

function numericChoices(presets: readonly number[], current: number): readonly number[] {
  return presets.includes(current)
    ? presets
    : [...presets, current].toSorted((left, right) => left - right);
}

function containerPolicyTarget(
  scope: ResolvedSettingsScope,
): { readonly environmentId: EnvironmentId; readonly projectId: ProjectId | null } | null {
  const only = scope.environmentIds.length === 1 ? scope.environmentIds[0]! : null;
  switch (scope.kind) {
    case "all":
      return only === null ? null : { environmentId: only, projectId: null };
    case "environment":
      return { environmentId: scope.environmentId, projectId: null };
    case "checkout":
      return { environmentId: scope.environmentId, projectId: scope.checkout.id };
    case "project": {
      const environmentId = scope.environmentId ?? only;
      const member = scope.members.find((entry) => entry.environmentId === environmentId);
      return environmentId === null || member === undefined
        ? null
        : { environmentId, projectId: member.id };
    }
    default:
      return null;
  }
}

/**
 * CAS-checked writer for `ServerSettings.containerPolicy`. Always sends
 * `containerPolicyExpectedRevision` so concurrent approval grants are never silently overwritten;
 * rapid in-tab edits chain off each confirmed revision, and any failure aborts queued stale edits.
 */
function useContainerPolicy(environmentId: EnvironmentId) {
  const m = useMessages();
  const saved = useAtomValue(
    serverEnvironment.settingsValueAtom(environmentId),
    (settings) => settings?.containerPolicy ?? null,
  );
  const canWrite = useEnvironmentScope(environmentId, AuthAccessWriteScope);
  const save = useAtomCommand(serverEnvironment.updateSettings, { reportFailure: false });
  const [confirmed, setConfirmed] = useState<ContainerPolicy | null>(null);
  const [pending, setPending] = useState<ContainerPolicy | null>(null);
  const [error, setError] = useState<string | null>(null);

  const authoritative =
    confirmed !== null && (saved === null || confirmed.revision > saved.revision)
      ? confirmed
      : saved;
  const policy = pending ?? authoritative;

  const queueRef = useRef<{
    tail: Promise<{ readonly ok: true; readonly policy: ContainerPolicy } | { readonly ok: false }>;
    inFlight: number;
    optimistic: ContainerPolicy | null;
  }>({
    tail: Promise.resolve({ ok: false }),
    inFlight: 0,
    optimistic: null,
  });

  const write = async (update: (current: ContainerPolicy) => ContainerPolicy) => {
    if (!canWrite || authoritative === null) return;
    const queue = queueRef.current;
    const wasIdle = queue.inFlight === 0;
    const snapshotAuthoritative = authoritative;
    const optimisticBase =
      !wasIdle && queue.optimistic !== null ? queue.optimistic : snapshotAuthoritative;
    const optimisticNext = update(optimisticBase);
    queue.optimistic = optimisticNext;
    queue.inFlight += 1;
    setPending(optimisticNext);
    setError(null);

    const previousTail = queue.tail;
    const run = (async () => {
      let base: ContainerPolicy;
      if (wasIdle) {
        base = snapshotAuthoritative;
      } else {
        const previous = await previousTail;
        if (!previous.ok) {
          return { ok: false as const };
        }
        base = previous.policy;
      }
      const next = update(base);
      const result = await save({
        environmentId,
        input: {
          patch: {
            containerPolicy: next,
            containerPolicyExpectedRevision: base.revision,
          },
        },
      });
      if (result._tag === "Success") {
        const committed = result.value.containerPolicy;
        setConfirmed(committed);
        return { ok: true as const, policy: committed };
      }
      if (!isAtomCommandInterrupted(result)) {
        const failure = squashAtomCommandFailure(result);
        if (isContainerPolicyConflict(failure)) {
          setError(
            m(
              msg(
                "Container defaults changed while you were editing. The latest rules are shown; apply your change again if still needed.",
              ),
            ),
          );
        } else {
          setError(
            failure instanceof Error
              ? failure.message
              : m(msg("Container defaults could not be saved. The previous rules still apply.")),
          );
        }
      }
      return { ok: false as const };
    })();

    queue.tail = run;
    await run;
    queue.inFlight -= 1;
    if (queue.inFlight === 0) {
      queue.optimistic = null;
      setPending(null);
    }
  };

  return { policy, canWrite, write, error };
}

function EngineWarningRow({
  environmentId,
  engineStatus,
}: {
  readonly environmentId: EnvironmentId;
  readonly engineStatus: ContainerEngineStatus;
}) {
  const gt = useGT();
  const navigate = useNavigate();
  if (engineStatus.status === "ready") return null;
  const description =
    engineStatus.status === "rootless_docker"
      ? gt`This Docker engine does not support shared folders for containers.`
      : engineStatus.status === "windows_containers"
        ? gt`Switch Docker Desktop to Linux containers.`
        : engineStatus.status === "docker_missing"
          ? gt`No Docker engine was found on this machine.`
          : engineStatus.status === "broker_error"
            ? (engineStatus.detail ??
              gt`Noli's container service is not responding on this machine.`)
            : gt`Docker is not running on this machine.`;
  return (
    <SettingsRow
      title={gt`Docker engine needs attention`}
      description={description}
      control={
        <Button
          size="xs"
          variant="outline"
          onClick={() =>
            void navigate({
              to: "/settings/docker",
              search: { machine: environmentId },
              hash: "docker-engine",
            })
          }
        >
          <T>Docker engine settings</T>
        </Button>
      }
    />
  );
}

function ProjectsWithContainerDefaults({
  environmentId,
  policy,
}: {
  readonly environmentId: EnvironmentId;
  readonly policy: ContainerPolicy;
}) {
  const gt = useGT();
  const { groups, search, selectScope } = useSettingsScope();
  const projects = Object.entries(policy.projects).flatMap(([projectId, project]) => {
    if (isDefaultProjectPolicy(project)) return [];
    const group = groups.find((candidate) =>
      candidate.memberProjects.some(
        (member) => member.environmentId === environmentId && member.id === projectId,
      ),
    );
    return group === undefined ? [] : [{ projectId, project, group }];
  });
  if (projects.length === 0) return null;
  return (
    <SettingsRow title={gt`Projects with their own container defaults`}>
      <ul className="flex flex-col gap-1 pb-2">
        {projects.map(({ projectId, project, group }) => (
          <li key={projectId} className="flex min-w-0 items-center gap-3">
            <span className="min-w-0 flex-1 truncate text-sm text-foreground">
              <bdi>{group.displayName}</bdi>
            </span>
            <span className="flex shrink-0 items-center gap-3 font-chrome text-xs text-muted-foreground">
              {project.defaultExecutionTarget !== undefined ? <span>{gt`run in`}</span> : null}
              {project.workspaceMode !== undefined ? <span>{gt`storage`}</span> : null}
              {project.sitesPreset !== undefined || project.allowedSites.length > 0 ? (
                <span>{gt({ context: "allowed container sites summary" })`sites`}</span>
              ) : null}
              {project.sharedFolders.length > 0 ? <span>{gt`folders`}</span> : null}
              {(project.modelAccounts?.length ?? 0) > 0 ? <span>{gt`model servers`}</span> : null}
            </span>
            <Button
              size="xs"
              variant="outline"
              onClick={() =>
                selectScope({
                  project: group.projectKey,
                  ...(search.machine ? { machine: search.machine } : {}),
                })
              }
            >
              {gt({ context: "verb, opens project settings" })`Open`}
            </Button>
          </li>
        ))}
      </ul>
    </SettingsRow>
  );
}

function AllowedSitesList({
  inheritedSites,
  ownSites,
  disabled,
  onAdd,
  onRemove,
}: {
  readonly inheritedSites: ReadonlyArray<string>;
  readonly ownSites: ReadonlyArray<string>;
  readonly disabled: boolean;
  readonly onAdd: (host: string) => void;
  readonly onRemove: (host: string) => void;
}) {
  const gt = useGT();
  const [draftHost, setDraftHost] = useState("");
  const [validationError, setValidationError] = useState<string | null>(null);

  const handleSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (disabled) return;
    const normalized = normalizeContainerSiteHost(draftHost);
    if (normalized === null) {
      setValidationError(gt`Enter a domain name like registry.npmjs.org.`);
      return;
    }
    if (CONTAINER_DEFAULT_GATEWAY_HOSTS.includes(normalized)) {
      setValidationError(gt`Provider APIs always go through this machine.`);
      return;
    }
    if (ownSites.includes(normalized) || inheritedSites.includes(normalized)) {
      setValidationError(gt`This site is already allowed.`);
      return;
    }
    setValidationError(null);
    setDraftHost("");
    onAdd(normalized);
  };

  return (
    <div className="mt-1 mb-2 flex flex-col gap-2">
      <form onSubmit={handleSubmit} className="flex items-center gap-2">
        <div className="min-w-0 flex-1">
          <Input
            size="sm"
            font="mono"
            disabled={disabled}
            value={draftHost}
            onChange={(event) => {
              setDraftHost(event.currentTarget.value);
              if (validationError !== null) setValidationError(null);
            }}
            placeholder="registry.npmjs.org"
            aria-label={gt`Add an allowed site`}
          />
        </div>
        <Button type="submit" size="sm" variant="outline" disabled={disabled || !draftHost.trim()}>
          {gt({ context: "verb, adds a site to the allowlist" })`Add`}
        </Button>
      </form>
      {validationError !== null ? (
        <p role="alert" className="text-xs text-destructive-foreground">
          {validationError}
        </p>
      ) : null}
      {inheritedSites.length > 0 || ownSites.length > 0 ? (
        <ul className="flex flex-col">
          {inheritedSites.map((host) => (
            <li key={`machine:${host}`} className="flex min-h-7 min-w-0 items-center gap-3">
              <code
                dir="ltr"
                className="min-w-0 flex-1 truncate font-chrome text-xs text-foreground"
              >
                {host}
              </code>
              <span className="shrink-0 font-chrome text-xs text-muted-foreground">
                <T>From machine</T>
              </span>
            </li>
          ))}
          {ownSites.map((host) => (
            <li key={`own:${host}`} className="flex min-h-7 min-w-0 items-center gap-3">
              <code
                dir="ltr"
                className="min-w-0 flex-1 truncate font-chrome text-xs text-foreground"
              >
                {host}
              </code>
              <Button
                size="xs"
                variant="ghost"
                disabled={disabled}
                aria-label={gt`Remove ${{ site: host }}`}
                onClick={() => onRemove(host)}
              >
                {gt({ context: "verb, removes an item from a list" })`Remove`}
              </Button>
            </li>
          ))}
        </ul>
      ) : null}
    </div>
  );
}

function SharedFoldersList({
  inheritedFolders,
  ownFolders,
  disabled,
  onRemove,
}: {
  readonly inheritedFolders: ReadonlyArray<ContainerSharedFolderRule>;
  readonly ownFolders: ReadonlyArray<ContainerSharedFolderRule>;
  readonly disabled: boolean;
  readonly onRemove: (folder: ContainerSharedFolderRule) => void;
}) {
  const gt = useGT();
  const modeLabel = (mode: ContainerSharedFolderRule["mode"]) =>
    mode === "rw"
      ? gt({ context: "folder access permission" })`Read and write`
      : gt({ context: "folder access permission" })`Read only`;
  if (inheritedFolders.length === 0 && ownFolders.length === 0) {
    return (
      <p className="pb-2 text-xs text-muted-foreground">
        <T>Folders approved in a thread for this project appear here.</T>
      </p>
    );
  }
  return (
    <ul className="mt-1 mb-2 flex flex-col">
      {inheritedFolders.map((folder) => (
        <li
          key={`machine:${folder.path}:${folder.mode}`}
          className="flex min-h-7 min-w-0 items-center gap-3"
        >
          <code dir="ltr" className="min-w-0 flex-1 truncate font-chrome text-xs text-foreground">
            {folder.path}
          </code>
          <span className="shrink-0 font-chrome text-xs text-muted-foreground">
            {modeLabel(folder.mode)}
          </span>
          <span className="shrink-0 font-chrome text-xs text-muted-foreground">
            <T>From machine</T>
          </span>
        </li>
      ))}
      {ownFolders.map((folder) => (
        <li
          key={`own:${folder.path}:${folder.mode}`}
          className="flex min-h-7 min-w-0 items-center gap-3"
        >
          <code dir="ltr" className="min-w-0 flex-1 truncate font-chrome text-xs text-foreground">
            {folder.path}
          </code>
          <span className="shrink-0 font-chrome text-xs text-muted-foreground">
            {modeLabel(folder.mode)}
          </span>
          <Button
            size="xs"
            variant="ghost"
            disabled={disabled}
            aria-label={gt`Remove ${{ folder: folder.path }}`}
            onClick={() => onRemove(folder)}
          >
            {gt({ context: "verb, removes an item from a list" })`Remove`}
          </Button>
        </li>
      ))}
    </ul>
  );
}

function ProjectModelAccountsList({
  environmentId,
  approved,
  disabled,
  onApprove,
  onRevoke,
}: {
  readonly environmentId: EnvironmentId;
  readonly approved: ReadonlyArray<ContainerProjectModelAccountApproval>;
  readonly disabled: boolean;
  readonly onApprove: (accountId: string, endpointFingerprint: string) => void;
  readonly onRevoke: (accountId: string) => void;
}) {
  const gt = useGT();
  const m = useMessages();
  const visible = useDocumentVisible();
  const accountsQuery = useEnvironmentQuery(
    visible ? accounts.list({ environmentId, input: {} }) : null,
    m,
  );
  if (accountsQuery.error !== null) {
    return (
      <p role="alert" className="pb-2 text-xs text-destructive-foreground">
        {accountsQuery.error}
      </p>
    );
  }
  if (accountsQuery.isPending && accountsQuery.data === null) {
    return null;
  }

  const allAccounts = accountsQuery.data?.accounts ?? [];
  const accountsById = new Map<string, (typeof allAccounts)[number]>(
    allAccounts.map((account) => [account.id, account] as const),
  );
  const approvedById = new Map(approved.map((entry) => [entry.accountId, entry] as const));

  const eligibleRows: Array<{
    readonly accountId: string;
    readonly label: string;
    readonly fingerprint: string;
    readonly approvedEntry: ContainerProjectModelAccountApproval | undefined;
    readonly fingerprintChanged: boolean;
    readonly unsupportedEndpoint: boolean;
    readonly orphaned: boolean;
  }> = [];

  const seenIds = new Set<string>();
  for (const account of allAccounts) {
    if (account.kind !== "opencode-api-key") continue;
    const baseUrl = account.endpoint?.baseUrl;
    if (baseUrl === undefined) continue;
    const classified = classifyOpenCodeContainerEndpoint(baseUrl);
    if (classified.kind !== "local_loopback") continue;
    seenIds.add(account.id);
    const approvedEntry = approvedById.get(account.id);
    eligibleRows.push({
      accountId: account.id,
      label: account.label,
      fingerprint: classified.fingerprint,
      approvedEntry,
      fingerprintChanged:
        approvedEntry !== undefined && approvedEntry.endpointFingerprint !== classified.fingerprint,
      unsupportedEndpoint: false,
      orphaned: false,
    });
  }

  for (const entry of approved) {
    if (seenIds.has(entry.accountId)) continue;
    const existingAccount = accountsById.get(entry.accountId);
    if (existingAccount !== undefined) {
      eligibleRows.push({
        accountId: entry.accountId,
        label: existingAccount.label,
        fingerprint: entry.endpointFingerprint,
        approvedEntry: entry,
        fingerprintChanged: false,
        unsupportedEndpoint: true,
        orphaned: false,
      });
    } else {
      eligibleRows.push({
        accountId: entry.accountId,
        label: entry.accountId,
        fingerprint: entry.endpointFingerprint,
        approvedEntry: entry,
        fingerprintChanged: false,
        unsupportedEndpoint: false,
        orphaned: true,
      });
    }
  }

  if (eligibleRows.length === 0) {
    return (
      <p className="pb-2 text-xs text-muted-foreground">
        <T>
          Add a local OpenCode account on 127.0.0.1 or [::1] in Accounts to approve it for this
          project.
        </T>
      </p>
    );
  }

  return (
    <ul className="mt-1 mb-2 flex flex-col divide-y divide-border/60">
      {eligibleRows.map((row) => {
        const isApproved =
          row.approvedEntry !== undefined &&
          !row.fingerprintChanged &&
          !row.unsupportedEndpoint &&
          !row.orphaned;
        return (
          <li
            key={row.accountId}
            className="flex min-h-8 min-w-0 flex-wrap items-center gap-x-3 gap-y-1 py-1.5"
          >
            <div className="min-w-0 flex-1">
              <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
                <bdi className="truncate text-xs text-foreground">{row.label}</bdi>
                <code dir="ltr" className="truncate font-chrome text-xs text-muted-foreground">
                  {row.fingerprint}
                </code>
              </div>
              {row.fingerprintChanged ? (
                <p className="text-xs text-warning-foreground">
                  <T>Endpoint changed. Approve again to allow containers to reach it.</T>
                </p>
              ) : row.unsupportedEndpoint ? (
                <p className="text-xs text-warning-foreground">
                  <T>Endpoint is no longer a local loopback address.</T>
                </p>
              ) : row.orphaned ? (
                <p className="text-xs text-muted-foreground">
                  <T>Account removed from Accounts.</T>
                </p>
              ) : null}
            </div>
            <div className="flex shrink-0 items-center gap-1.5">
              {!row.orphaned && !row.unsupportedEndpoint && !isApproved ? (
                <Button
                  size="xs"
                  variant="outline"
                  disabled={disabled}
                  onClick={() => onApprove(row.accountId, row.fingerprint)}
                >
                  {gt({
                    context: "verb, approves a local model server for container access",
                  })`Approve`}
                </Button>
              ) : null}
              {row.approvedEntry !== undefined ? (
                <Button
                  size="xs"
                  variant="ghost"
                  disabled={disabled}
                  aria-label={gt`Revoke ${{ account: row.label }}`}
                  onClick={() => onRevoke(row.accountId)}
                >
                  {gt({
                    context: "verb, revokes container access to a local model server",
                  })`Revoke`}
                </Button>
              ) : null}
            </div>
          </li>
        );
      })}
    </ul>
  );
}

function ContainerDefaultsSection({
  environmentId,
  projectId,
  projectName,
  targetPlatformOs,
}: {
  readonly environmentId: EnvironmentId;
  readonly projectId: ProjectId | null;
  readonly projectName: string | null;
  readonly targetPlatformOs: "darwin" | "linux" | "windows" | "unknown";
}) {
  const gt = useGT();
  const m = useMessages();
  const visible = useDocumentVisible();
  const isMacTarget = targetPlatformOs === "darwin";
  const { policy, canWrite, write, error } = useContainerPolicy(environmentId);
  const engineQuery = useEnvironmentQuery(
    visible ? containerEnvironment.engineStatus({ environmentId, input: {} }) : null,
    m,
  );
  if (policy === null) return null;

  const project = projectId === null ? null : (policy.projects[projectId] ?? EMPTY_PROJECT_POLICY);
  const writeProject = (
    updateProject: (current: ContainerProjectPolicy) => ContainerProjectPolicy,
  ) => {
    if (projectId === null) return;
    void write((current) => {
      const existing = current.projects[projectId] ?? EMPTY_PROJECT_POLICY;
      const next = updateProject(existing);
      const others = withoutKey(current.projects, projectId);
      return {
        ...current,
        projects: isDefaultProjectPolicy(next) ? others : { ...others, [projectId]: next },
      };
    });
  };

  const inheritedSites = project === null ? [] : policy.allowedSites;
  const ownSites = project === null ? policy.allowedSites : project.allowedSites;
  const inheritedFolders = project === null ? [] : policy.sharedFolders;
  const ownFolders = project === null ? policy.sharedFolders : project.sharedFolders;
  const effectivePreset = project?.sitesPreset ?? policy.sitesPreset;

  return (
    <SettingsSection
      id="container-defaults"
      title={gt`Defaults`}
      {...(project === null
        ? {}
        : { description: gt`Anything you don't change here follows this machine.` })}
    >
      {!canWrite ? (
        <p className="px-3 py-2 text-xs text-muted-foreground sm:px-4">
          <T>
            Changing container defaults needs full access to this machine; change it on that
            machine.
          </T>
        </p>
      ) : null}
      {error !== null ? (
        <p role="alert" className="px-3 py-2 text-xs text-destructive-foreground sm:px-4">
          {error}
        </p>
      ) : null}
      {engineQuery.data !== null ? (
        <EngineWarningRow environmentId={environmentId} engineStatus={engineQuery.data} />
      ) : null}
      <SettingsRow
        id="container-default-target"
        title={gt`Run new threads in`}
        description={gt`Container isolates files and network. Host runs directly as you on this machine.`}
        control={
          <span className="flex items-center gap-1.5">
            {project !== null && project.defaultExecutionTarget !== undefined && canWrite ? (
              <SettingResetButton
                ariaLabel={gt`Reset Run new threads in to this machine's default`}
                tooltip={gt`Use this machine's default: ${{ target: m(TARGET_LABELS[policy.defaultExecutionTarget]) }}`}
                onClick={() =>
                  writeProject((current) => withoutKey(current, "defaultExecutionTarget"))
                }
              />
            ) : null}
            <ToggleGroup
              variant="latch"
              aria-label={gt`Run new threads in`}
              disabled={!canWrite}
              value={
                project === null
                  ? [policy.defaultExecutionTarget]
                  : project.defaultExecutionTarget === undefined
                    ? []
                    : [project.defaultExecutionTarget]
              }
              onValueChange={(next) => {
                const chosen = EXECUTION_TARGETS.find((candidate) => candidate === next[0]);
                if (chosen === undefined) return;
                if (project === null) {
                  if (chosen !== policy.defaultExecutionTarget) {
                    void write((current) => ({ ...current, defaultExecutionTarget: chosen }));
                  }
                } else if (chosen !== project.defaultExecutionTarget) {
                  writeProject((current) => ({ ...current, defaultExecutionTarget: chosen }));
                }
              }}
            >
              {EXECUTION_TARGETS.map((target) => {
                const isInherited =
                  project !== null &&
                  project.defaultExecutionTarget === undefined &&
                  policy.defaultExecutionTarget === target;
                return (
                  <Toggle
                    key={target}
                    value={target}
                    data-inherited={isInherited ? "" : undefined}
                    aria-label={
                      isInherited
                        ? gt`${{ target: m(TARGET_LABELS[target]) }}, this machine's default`
                        : undefined
                    }
                  >
                    {m(TARGET_LABELS[target])}
                  </Toggle>
                );
              })}
            </ToggleGroup>
          </span>
        }
      />
      <SettingsRow
        id="container-workspace-mode"
        title={gt`Workspace storage`}
        description={
          project !== null && project.workspaceMode === undefined
            ? gt`Inherited from this machine: ${{ mode: m(workspaceModeLabel(policy.defaultWorkspaceMode, isMacTarget)) }}.`
            : isMacTarget
              ? gt`Files stored inside Docker stay in a Docker volume instead of on this Mac.`
              : gt`Files stored inside Docker stay in a Docker volume instead of on the host.`
        }
        control={
          <span className="flex max-w-full items-center gap-1.5">
            {project !== null && project.workspaceMode !== undefined && canWrite ? (
              <SettingResetButton
                ariaLabel={gt`Reset Workspace storage to this machine's default`}
                tooltip={gt`Use this machine's default: ${{ mode: m(workspaceModeLabel(policy.defaultWorkspaceMode, isMacTarget)) }}`}
                onClick={() => writeProject((current) => withoutKey(current, "workspaceMode"))}
              />
            ) : null}
            <ToggleGroup
              className="max-w-full flex-wrap"
              variant="latch"
              aria-label={gt`Workspace storage`}
              disabled={!canWrite}
              value={
                project === null
                  ? [policy.defaultWorkspaceMode]
                  : project.workspaceMode === undefined
                    ? []
                    : [project.workspaceMode]
              }
              onValueChange={(next) => {
                const chosen = WORKSPACE_MODES.find((candidate) => candidate === next[0]);
                if (chosen === undefined) return;
                if (project === null) {
                  if (chosen !== policy.defaultWorkspaceMode) {
                    void write((current) => ({ ...current, defaultWorkspaceMode: chosen }));
                  }
                } else if (chosen !== project.workspaceMode) {
                  writeProject((current) => ({ ...current, workspaceMode: chosen }));
                }
              }}
            >
              {WORKSPACE_MODES.map((mode) => {
                const isInherited =
                  project !== null &&
                  project.workspaceMode === undefined &&
                  policy.defaultWorkspaceMode === mode;
                const modeLabel = m(workspaceModeLabel(mode, isMacTarget));
                return (
                  <Toggle
                    key={mode}
                    className="h-auto min-h-6 max-w-full whitespace-normal text-start"
                    value={mode}
                    data-inherited={isInherited ? "" : undefined}
                    aria-label={
                      isInherited ? gt`${{ mode: modeLabel }}, this machine's default` : undefined
                    }
                  >
                    {modeLabel}
                  </Toggle>
                );
              })}
            </ToggleGroup>
          </span>
        }
      />
      {project === null ? (
        <SettingsRow
          id="container-isolate-provider-auth"
          title={gt`Isolate provider sign-in`}
          description={gt`Run provider sign-in inside a container instead of using host credentials.`}
          control={
            <Switch
              checked={policy.isolateProviderAuth}
              disabled={!canWrite}
              aria-label={gt`Isolate provider sign-in`}
              onCheckedChange={(checked) => {
                if (checked !== policy.isolateProviderAuth) {
                  void write((current) => ({ ...current, isolateProviderAuth: checked }));
                }
              }}
            />
          }
        />
      ) : null}
      <SettingsRow
        id="container-sites-preset"
        title={gt`Sites new threads can reach`}
        description={
          project !== null && project.sitesPreset === undefined
            ? gt`Inherited from this machine: ${{ preset: m(SITES_PRESET_LABELS[policy.sitesPreset]) }}.`
            : gt`Package registries adds npm, PyPI, crates.io, Go, RubyGems, NuGet and Maven Central.`
        }
        control={
          <span className="flex items-center gap-1.5">
            {project !== null && project.sitesPreset !== undefined && canWrite ? (
              <SettingResetButton
                ariaLabel={gt`Reset Sites new threads can reach to this machine's default`}
                tooltip={gt`Use this machine's default: ${{ preset: m(SITES_PRESET_LABELS[policy.sitesPreset]) }}`}
                onClick={() => writeProject((current) => withoutKey(current, "sitesPreset"))}
              />
            ) : null}
            <Select
              value={effectivePreset}
              disabled={!canWrite}
              onValueChange={(next) => {
                const preset = SITES_PRESETS.find((candidate) => candidate === next);
                if (preset === undefined) return;
                if (project === null) {
                  if (preset !== policy.sitesPreset) {
                    void write((current) => ({ ...current, sitesPreset: preset }));
                  }
                } else if (preset !== project.sitesPreset) {
                  writeProject((current) => ({ ...current, sitesPreset: preset }));
                }
              }}
            >
              <SelectTrigger size="sm" aria-label={gt`Sites new threads can reach`}>
                <SelectValue>{m(SITES_PRESET_LABELS[effectivePreset])}</SelectValue>
              </SelectTrigger>
              <SelectPopup align="end" alignItemWithTrigger={false}>
                {SITES_PRESETS.map((preset) => (
                  <SelectItem key={preset} value={preset}>
                    {m(SITES_PRESET_LABELS[preset])}
                  </SelectItem>
                ))}
              </SelectPopup>
            </Select>
          </span>
        }
      />
      <SettingsRow
        id="container-allowed-sites"
        title={
          projectName !== null
            ? gt`Always allowed in ${{ project: projectName }}`
            : gt`Always allowed sites`
        }
        description={gt`Containers reach these without asking. Provider APIs always go through this machine.`}
      >
        <AllowedSitesList
          inheritedSites={inheritedSites}
          ownSites={ownSites}
          disabled={!canWrite}
          onAdd={(host) => {
            if (project === null) {
              void write((current) =>
                current.allowedSites.includes(host)
                  ? current
                  : { ...current, allowedSites: [...current.allowedSites, host] },
              );
            } else {
              writeProject((current) =>
                current.allowedSites.includes(host)
                  ? current
                  : { ...current, allowedSites: [...current.allowedSites, host] },
              );
            }
          }}
          onRemove={(host) => {
            if (project === null) {
              void write((current) => ({
                ...current,
                allowedSites: current.allowedSites.filter((entry) => entry !== host),
              }));
            } else {
              writeProject((current) => ({
                ...current,
                allowedSites: current.allowedSites.filter((entry) => entry !== host),
              }));
            }
          }}
        />
      </SettingsRow>
      <SettingsRow
        id="container-shared-folders"
        title={
          projectName !== null
            ? gt`Shared folders in ${{ project: projectName }}`
            : gt`Shared folders`
        }
        description={gt`Folders on this machine that containers can open.`}
      >
        <SharedFoldersList
          inheritedFolders={inheritedFolders}
          ownFolders={ownFolders}
          disabled={!canWrite}
          onRemove={(target) => {
            const matches = (entry: ContainerSharedFolderRule) =>
              entry.path === target.path && entry.mode === target.mode;
            if (project === null) {
              void write((current) => ({
                ...current,
                sharedFolders: current.sharedFolders.filter((entry) => !matches(entry)),
              }));
            } else {
              writeProject((current) => ({
                ...current,
                sharedFolders: current.sharedFolders.filter((entry) => !matches(entry)),
              }));
            }
          }}
        />
      </SettingsRow>
      {project !== null ? (
        <SettingsRow
          id="container-model-accounts"
          title={gt`Approved local model servers`}
          description={gt`Local OpenCode servers that containers in this project can reach.`}
        >
          <ProjectModelAccountsList
            environmentId={environmentId}
            approved={project.modelAccounts ?? []}
            disabled={!canWrite}
            onApprove={(accountId, endpointFingerprint) => {
              const approvedAt = new Date().toISOString();
              writeProject((current) => {
                const nextAccounts = (current.modelAccounts ?? []).filter(
                  (entry) => entry.accountId !== accountId,
                );
                nextAccounts.push({ accountId, endpointFingerprint, approvedAt });
                return { ...current, modelAccounts: nextAccounts };
              });
            }}
            onRevoke={(accountId) => {
              writeProject((current) => {
                const nextAccounts = (current.modelAccounts ?? []).filter(
                  (entry) => entry.accountId !== accountId,
                );
                return nextAccounts.length === 0
                  ? withoutKey(current, "modelAccounts")
                  : { ...current, modelAccounts: nextAccounts };
              });
            }}
          />
        </SettingsRow>
      ) : null}
      {project === null ? (
        <ProjectsWithContainerDefaults environmentId={environmentId} policy={policy} />
      ) : null}
    </SettingsSection>
  );
}

function ContainerLimitsSection({
  eligibleEnvironmentIds,
}: {
  readonly eligibleEnvironmentIds: readonly EnvironmentId[];
}) {
  const gt = useGT();
  const { targets, connectedEnvironments } = useSettingsScope();
  const scopedSettings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const limits = scopedSettings.containerPreferences.limits;

  if (
    connectedEnvironments.some(
      (environment) => environment.serverConfig?.environment.capabilities.containers !== true,
    )
  ) {
    return (
      <SettingsSection id="container-limits" title={gt`Limits`} variant="plain">
        <SettingsScopeNotice
          inline
          target="environment"
          eligibleEnvironmentIds={eligibleEnvironmentIds}
        >
          {gt`Update the selected machines or select one that supports containers to edit container limits.`}
        </SettingsScopeNotice>
      </SettingsSection>
    );
  }

  const cpuMixed = targets.some(
    (entry) => entry.settings.containerPreferences.limits.cpuCores !== limits.cpuCores,
  );
  const memoryMixed = targets.some(
    (entry) => entry.settings.containerPreferences.limits.memoryGb !== limits.memoryGb,
  );
  const pidsMixed = targets.some(
    (entry) => entry.settings.containerPreferences.limits.pidsLimit !== limits.pidsLimit,
  );

  const coreLabel = (count: number) =>
    gt`${plural(
      { count },
      {
        one: part`${{ count }} core`,
        other: part`${{ count }} cores`,
      },
    )}`;

  return (
    <SettingsSection
      id="container-limits"
      title={gt`Limits`}
      description={gt`For each container. Changes apply when it starts or is rebuilt.`}
    >
      <SettingsRow
        id="container-limit-cpu"
        title={gt`CPU`}
        serverScoped
        settingKeys={["containerPreferences"]}
        settingField="limits.cpuCores"
        mixed={cpuMixed}
        control={
          <Select
            value={cpuMixed ? null : String(limits.cpuCores)}
            onValueChange={(next) => {
              const parsed = Number(next);
              if (!Number.isInteger(parsed) || parsed < 1) return;
              if (!cpuMixed && parsed === limits.cpuCores) return;
              updateSettings({ containerPreferences: { limits: { cpuCores: parsed } } });
            }}
          >
            <SelectTrigger size="sm" aria-label={gt`CPU limit`}>
              <SelectValue>{cpuMixed ? gt`Mixed` : coreLabel(limits.cpuCores)}</SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {numericChoices(CPU_CORE_CHOICES, limits.cpuCores).map((cores) => (
                <SelectItem key={cores} value={String(cores)}>
                  {coreLabel(cores)}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        }
      />
      <SettingsRow
        id="container-limit-memory"
        title={gt`Memory`}
        serverScoped
        settingKeys={["containerPreferences"]}
        settingField="limits.memoryGb"
        mixed={memoryMixed}
        control={
          <Select
            value={memoryMixed ? null : String(limits.memoryGb)}
            onValueChange={(next) => {
              const parsed = Number(next);
              if (!Number.isInteger(parsed) || parsed < 1) return;
              if (!memoryMixed && parsed === limits.memoryGb) return;
              updateSettings({ containerPreferences: { limits: { memoryGb: parsed } } });
            }}
          >
            <SelectTrigger size="sm" aria-label={gt`Memory limit`}>
              <SelectValue>
                {memoryMixed ? gt`Mixed` : gt`${{ count: limits.memoryGb }} GB`}
              </SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {numericChoices(MEMORY_GB_CHOICES, limits.memoryGb).map((gb) => (
                <SelectItem key={gb} value={String(gb)}>
                  {gt`${{ count: gb }} GB`}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        }
      />
      <SettingsRow
        id="container-limit-pids"
        title={gt`Processes`}
        serverScoped
        settingKeys={["containerPreferences"]}
        settingField="limits.pidsLimit"
        mixed={pidsMixed}
        control={
          <Select
            value={pidsMixed ? null : String(limits.pidsLimit)}
            onValueChange={(next) => {
              const parsed = Number(next);
              if (!Number.isInteger(parsed) || parsed < 1) return;
              if (!pidsMixed && parsed === limits.pidsLimit) return;
              updateSettings({ containerPreferences: { limits: { pidsLimit: parsed } } });
            }}
          >
            <SelectTrigger size="sm" aria-label={gt`Processes limit`}>
              <SelectValue>{pidsMixed ? gt`Mixed` : String(limits.pidsLimit)}</SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {numericChoices(PIDS_LIMIT_CHOICES, limits.pidsLimit).map((pids) => (
                <SelectItem key={pids} value={String(pids)}>
                  {String(pids)}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        }
      />
    </SettingsSection>
  );
}

function PendingCleanupRow({
  environmentId,
  entry,
  archivedRetention,
}: {
  readonly environmentId: EnvironmentId;
  readonly entry: ContainerPendingCleanupEntry;
  readonly archivedRetention: ContainerArchivedRetention;
}) {
  const gt = useGT();
  const m = useMessages();
  const visible = useDocumentVisible();
  const isRetentionBlocked =
    entry.kind === "retention_blocked" || entry.retentionBlockedReason != null;
  const isVolumeMode = entry.workspaceMode === "volume";
  const [activeOp, setActiveOp] = useState<{
    readonly commandId: CommandId;
    readonly mode: "import" | "discard" | "retry_retention";
  } | null>(null);
  const [previewingDiscard, setPreviewingDiscard] = useState(false);
  const [discardPreview, setDiscardPreview] = useState<{
    readonly totalUnimportedCommits: number;
    readonly uncommitted: number;
    readonly ignored: number;
    readonly stashes: number;
    readonly privateTags: number;
    readonly unresolvedRefs: number;
    readonly hasConflicts: boolean;
    readonly confirmation: ContainerDeleteConfirmation;
  } | null>(null);
  const [rowError, setRowError] = useState<string | null>(null);
  const suppressedToastCleanupsRef = useRef<Set<() => void>>(new Set());
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- releases inline toast suppressions if this row unmounts before settling
  useEffect(() => {
    const cleanups = suppressedToastCleanupsRef.current;
    return () => {
      for (const release of cleanups) {
        release();
      }
      cleanups.clear();
    };
  }, []);
  const importAndPurge = useAtomCommand(containerEnvironment.importAndPurgeDeleted, {
    reportFailure: false,
  });
  const previewDeletion = useAtomCommand(containerEnvironment.previewThreadDeletion, {
    reportFailure: false,
  });

  const canImportAndPurge = useAtomValue(
    containerEnvironment.importAndPurgeDeleted.permissionAtom(environmentId, {
      mode: "import",
    }),
  );
  const canRetryRetention = useAtomValue(
    containerEnvironment.importAndPurgeDeleted.permissionAtom(environmentId, {
      mode: "retry_retention",
    }),
  );
  const canDiscard = useAtomValue(
    containerEnvironment.importAndPurgeDeleted.permissionAtom(environmentId, {
      mode: "discard",
    }),
  );
  const canPreviewDeletion = useAtomValue(
    containerEnvironment.previewThreadDeletion.permissionAtom(environmentId),
  );

  const opsState = useAtomValue(
    containerEnvironment.pendingOps({ environmentId, threadId: entry.threadId }),
  );
  const isTrackingActiveOp = activeOp !== null && opsState.pendingOps.has(activeOp.commandId);
  const isBusy = isTrackingActiveOp || opsState.pendingOps.size > 0;
  const busyMode: "import" | "discard" | "retry_retention" | null = isBusy
    ? (activeOp?.mode ?? "import")
    : null;

  // Subscribes only while a cleanup op is pending and visible so background settlement reconciles
  // `opsTracker` and surfaces async failures on this row.
  const stateQuery = useEnvironmentQuery(
    visible && isBusy
      ? containerEnvironment.state({ environmentId, input: { threadId: entry.threadId } })
      : null,
    m,
  );
  const asyncError =
    activeOp !== null ? (opsState.settledErrors.get(activeOp.commandId) ?? null) : null;
  const displayedError = rowError ?? asyncError ?? (isBusy ? stateQuery.error : null);

  const handleImport = async () => {
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setDiscardPreview(null);
    setRowError(null);
    setActiveOp({ commandId, mode: "import" });
    const result = await importAndPurge({
      environmentId,
      input: {
        commandId,
        threadId: entry.threadId,
        mode: "import",
      },
    });
    if (result._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      setActiveOp((current) => (current?.commandId === commandId ? null : current));
      if (!isAtomCommandInterrupted(result)) {
        const failure = squashAtomCommandFailure(result);
        setRowError(
          failure instanceof Error
            ? failure.message
            : gt`Could not import commits from this container.`,
        );
      }
    }
  };

  const handleRetryRetention = async () => {
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setDiscardPreview(null);
    setRowError(null);
    setActiveOp({ commandId, mode: "retry_retention" });
    const result = await importAndPurge({
      environmentId,
      input: {
        commandId,
        threadId: entry.threadId,
        mode: "retry_retention",
      },
    });
    if (result._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      setActiveOp((current) => (current?.commandId === commandId ? null : current));
      if (!isAtomCommandInterrupted(result)) {
        const failure = squashAtomCommandFailure(result);
        setRowError(
          failure instanceof Error
            ? failure.message
            : gt`Could not inspect this container's archived storage.`,
        );
      }
    }
  };

  const handleRequestDiscardPreview = async () => {
    setPreviewingDiscard(true);
    setDiscardPreview(null);
    setActiveOp(null);
    setRowError(null);
    const previewResult = await previewDeletion({
      environmentId,
      input: { threadId: entry.threadId },
    });
    setPreviewingDiscard(false);
    if (previewResult._tag === "Failure") {
      if (!isAtomCommandInterrupted(previewResult)) {
        const failure = squashAtomCommandFailure(previewResult);
        setRowError(
          failure instanceof Error
            ? failure.message
            : gt`Can't discard data while Docker is unavailable.`,
        );
      }
      return;
    }
    const confirmation = previewResult.value.confirmation;
    const targetItem = previewResult.value.affected.find(
      (item) => item.threadId === entry.threadId,
    );
    const volumeCountsIncomplete =
      targetItem?._tag === "ready" &&
      targetItem.workspaceMode === "volume" &&
      (targetItem.uncommittedFilesInVolume === null ||
        targetItem.ignoredFilesInVolume === null ||
        targetItem.stashCount === null ||
        targetItem.tagCount === null ||
        targetItem.unresolvedRefCount === null);
    if (
      confirmation === null ||
      previewResult.value.unavailableCount > 0 ||
      targetItem?._tag !== "ready" ||
      volumeCountsIncomplete
    ) {
      setRowError(
        gt`Can't check container data while Docker is unavailable. Try again once Docker is running.`,
      );
      return;
    }
    if (confirmation.entries.length !== 1 || confirmation.entries[0]?.threadId !== entry.threadId) {
      setRowError(
        gt`Child container threads still depend on this thread. Remove or clean up those child threads first.`,
      );
      return;
    }
    setDiscardPreview({
      totalUnimportedCommits: targetItem.unimportedCommits,
      uncommitted: targetItem.uncommittedFilesInVolume ?? 0,
      ignored: targetItem.ignoredFilesInVolume ?? 0,
      stashes: targetItem.stashCount ?? 0,
      privateTags: targetItem.tagCount ?? 0,
      unresolvedRefs: targetItem.unresolvedRefCount ?? 0,
      hasConflicts: targetItem.hasConflicts === true,
      confirmation,
    });
  };

  const handleConfirmDiscard = async () => {
    if (discardPreview === null) return;
    const { confirmation } = discardPreview;
    const commandId = CommandId.make(randomUUID());
    const releaseToast = suppressContainerOperationToast(commandId);
    suppressedToastCleanupsRef.current.add(releaseToast);
    setDiscardPreview(null);
    setRowError(null);
    setActiveOp({ commandId, mode: "discard" });
    const discardResult = await importAndPurge({
      environmentId,
      input: {
        commandId,
        threadId: entry.threadId,
        mode: "discard",
        confirmation,
      },
    });
    if (discardResult._tag === "Failure") {
      releaseToast();
      suppressedToastCleanupsRef.current.delete(releaseToast);
      setActiveOp((current) => (current?.commandId === commandId ? null : current));
      if (!isAtomCommandInterrupted(discardResult)) {
        const failure = squashAtomCommandFailure(discardResult);
        setRowError(
          failure instanceof Error ? failure.message : gt`Could not discard container data.`,
        );
      }
    }
  };

  const discardInventoryItems = (() => {
    if (discardPreview === null) return [] as ReadonlyArray<string>;
    const items: Array<string> = [];
    if (discardPreview.totalUnimportedCommits > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.totalUnimportedCommits },
          {
            one: part`${{ count: discardPreview.totalUnimportedCommits }} unimported commit`,
            other: part`${{ count: discardPreview.totalUnimportedCommits }} unimported commits`,
          },
        )}`,
      );
    }
    if (discardPreview.uncommitted > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.uncommitted },
          {
            one: part`${{ count: discardPreview.uncommitted }} uncommitted file`,
            other: part`${{ count: discardPreview.uncommitted }} uncommitted files`,
          },
        )}`,
      );
    }
    if (discardPreview.ignored > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.ignored },
          {
            one: part`${{ count: discardPreview.ignored }} ignored file or folder`,
            other: part`${{ count: discardPreview.ignored }} ignored files and folders`,
          },
        )}`,
      );
    }
    if (discardPreview.stashes > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.stashes },
          {
            one: part`${{ count: discardPreview.stashes }} stash`,
            other: part`${{ count: discardPreview.stashes }} stashes`,
          },
        )}`,
      );
    }
    if (discardPreview.privateTags > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.privateTags },
          {
            one: part`${{ count: discardPreview.privateTags }} private tag`,
            other: part`${{ count: discardPreview.privateTags }} private tags`,
          },
        )}`,
      );
    }
    if (discardPreview.unresolvedRefs > 0) {
      items.push(
        gt`${plural(
          { count: discardPreview.unresolvedRefs },
          {
            one: part`${{ count: discardPreview.unresolvedRefs }} private ref`,
            other: part`${{ count: discardPreview.unresolvedRefs }} private refs`,
          },
        )}`,
      );
    }
    if (discardPreview.hasConflicts) {
      items.push(gt`unresolved Git conflicts`);
    }
    return items;
  })();

  const statusReason = entry.retentionBlockedReason ?? entry.lastError ?? entry.deleteBlockedReason;

  return (
    <li className="flex flex-col gap-1.5 py-1.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="min-w-0 flex-1">
          <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-0.5">
            {isVolumeMode ? (
              <span className="font-chrome text-xs text-foreground">
                <T>Inside Docker</T>
              </span>
            ) : null}
            <code dir="ltr" className="block truncate font-chrome text-xs text-foreground">
              {entry.worktreePath ?? entry.threadId}
            </code>
          </div>
          {statusReason ? <p className="text-xs text-muted-foreground">{statusReason}</p> : null}
        </div>
        <div className="flex shrink-0 flex-wrap items-center gap-1.5">
          {isRetentionBlocked ? (
            <Button
              size="xs"
              variant="outline"
              disabled={!canRetryRetention || isBusy || previewingDiscard}
              onClick={() => void handleRetryRetention()}
            >
              {busyMode === "retry_retention"
                ? gt`Checking…`
                : archivedRetention === "keep"
                  ? gt`Retry inspection`
                  : gt`Retry cleanup`}
            </Button>
          ) : null}
          <Button
            size="xs"
            variant="outline"
            disabled={!canImportAndPurge || isBusy || previewingDiscard}
            onClick={() => void handleImport()}
          >
            {busyMode === "import" ? gt`Importing…` : gt`Import commits and delete data`}
          </Button>
          <Button
            size="xs"
            variant="ghost"
            disabled={!canDiscard || !canPreviewDeletion || isBusy || previewingDiscard}
            onClick={() => void handleRequestDiscardPreview()}
          >
            {busyMode === "discard"
              ? gt`Discarding…`
              : previewingDiscard
                ? gt`Checking…`
                : isRetentionBlocked
                  ? gt`Discard volumes`
                  : gt`Discard data`}
          </Button>
        </div>
      </div>
      {discardPreview !== null ? (
        <div
          role="region"
          aria-label={gt`Confirm discarding container data`}
          className="flex flex-wrap items-center justify-between gap-2 rounded-sm border border-border px-3 py-2"
        >
          <p className="min-w-0 flex-1 text-xs text-foreground">
            {discardInventoryItems.length > 0
              ? gt`Discard these volumes and lose ${{ items: discardInventoryItems.join(", ") }}?`
              : gt`Discard this container's data? It has no unimported commits or workspace changes. Its home folder is deleted.`}
          </p>
          <div className="flex shrink-0 items-center gap-1.5">
            <Button
              size="xs"
              variant="outline"
              disabled={isBusy}
              onClick={() => setDiscardPreview(null)}
            >
              <T>Cancel</T>
            </Button>
            <Button
              size="xs"
              variant="destructive"
              disabled={!canDiscard || isBusy}
              onClick={() => void handleConfirmDiscard()}
            >
              {isRetentionBlocked ? gt`Discard volumes` : gt`Discard data`}
            </Button>
          </div>
        </div>
      ) : null}
      {displayedError !== null ? (
        <p role="alert" className="text-xs text-destructive-foreground">
          {displayedError}
        </p>
      ) : null}
    </li>
  );
}

function PendingCleanupsForEnvironment({
  environmentId,
  label,
  showMachineLabel,
  archivedRetention,
}: {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly showMachineLabel: boolean;
  readonly archivedRetention: ContainerArchivedRetention;
}) {
  const gt = useGT();
  const m = useMessages();
  const visible = useDocumentVisible();
  const query = useEnvironmentQuery(
    visible ? containerEnvironment.pendingCleanups({ environmentId, input: {} }) : null,
    m,
  );
  const entries = query.data?.entries ?? [];
  if (entries.length === 0) return null;
  return (
    <SettingsRow
      title={
        showMachineLabel
          ? gt`Kept container data on ${{ machine: label }}`
          : gt`Kept container data`
      }
      description={gt`From deleted or archived threads with unsaved container data. Import commits, retry inspection, or discard the data.`}
    >
      <ul className="flex flex-col divide-y divide-border/60 pb-2">
        {entries.map((entry) => (
          <PendingCleanupRow
            key={entry.threadId}
            environmentId={environmentId}
            entry={entry}
            archivedRetention={archivedRetention}
          />
        ))}
      </ul>
    </SettingsRow>
  );
}

function ContainerStorageSection({
  eligibleEnvironmentIds,
}: {
  readonly eligibleEnvironmentIds: readonly EnvironmentId[];
}) {
  const gt = useGT();
  const m = useMessages();
  const { targets, connectedEnvironments } = useSettingsScope();
  const scopedSettings = useScopedSettings();
  const updateSettings = useUpdateScopedSettings();
  const retention = scopedSettings.containerPreferences.archivedRetention;
  const retentionMixed = targets.some(
    (entry) => entry.settings.containerPreferences.archivedRetention !== retention,
  );
  const containerEnvironments = connectedEnvironments.filter(
    (entry) => entry.serverConfig?.environment.capabilities.containers === true,
  );
  const hasUnsupportedMachine = connectedEnvironments.some(
    (entry) => entry.serverConfig?.environment.capabilities.containers !== true,
  );

  if (hasUnsupportedMachine) {
    return (
      <SettingsSection id="container-storage" title={gt`Storage`} variant="plain">
        <SettingsScopeNotice
          inline
          target="environment"
          eligibleEnvironmentIds={eligibleEnvironmentIds}
        >
          {gt`Update the selected machines or select one that supports containers to edit archived container retention.`}
        </SettingsScopeNotice>
        {containerEnvironments.length > 0 ? (
          <SettingsGroup className="empty:hidden">
            {containerEnvironments.map((environment) => {
              const envRetention =
                targets.find((entry) => entry.environmentId === environment.environmentId)?.settings
                  .containerPreferences.archivedRetention ?? retention;
              return (
                <PendingCleanupsForEnvironment
                  key={environment.environmentId}
                  environmentId={environment.environmentId}
                  label={environment.label}
                  showMachineLabel={containerEnvironments.length > 1}
                  archivedRetention={envRetention}
                />
              );
            })}
          </SettingsGroup>
        ) : null}
      </SettingsSection>
    );
  }

  return (
    <SettingsSection id="container-storage" title={gt`Storage`}>
      <SettingsRow
        id="container-archived-retention"
        title={gt`Archived container data`}
        description={gt`Home folder, private Git history, and Inside Docker workspace. Noli keeps them while unimported commits or workspace changes remain.`}
        serverScoped
        settingKeys={["containerPreferences"]}
        settingField="archivedRetention"
        mixed={retentionMixed}
        control={
          <Select
            value={retentionMixed ? null : retention}
            onValueChange={(next) => {
              const value = ARCHIVED_RETENTIONS.find((candidate) => candidate === next);
              if (value === undefined || (!retentionMixed && value === retention)) return;
              updateSettings({ containerPreferences: { archivedRetention: value } });
            }}
          >
            <SelectTrigger size="sm" aria-label={gt`Archived container data`}>
              <SelectValue>
                {retentionMixed ? gt`Mixed` : m(ARCHIVED_RETENTION_LABELS[retention])}
              </SelectValue>
            </SelectTrigger>
            <SelectPopup align="end" alignItemWithTrigger={false}>
              {ARCHIVED_RETENTIONS.map((option) => (
                <SelectItem key={option} value={option}>
                  {m(ARCHIVED_RETENTION_LABELS[option])}
                </SelectItem>
              ))}
            </SelectPopup>
          </Select>
        }
      />
      {containerEnvironments.map((environment) => {
        const envRetention =
          targets.find((entry) => entry.environmentId === environment.environmentId)?.settings
            .containerPreferences.archivedRetention ?? retention;
        return (
          <PendingCleanupsForEnvironment
            key={environment.environmentId}
            environmentId={environment.environmentId}
            label={environment.label}
            showMachineLabel={containerEnvironments.length > 1}
            archivedRetention={envRetention}
          />
        );
      })}
    </SettingsSection>
  );
}

/**
 * Settings › Agents › Containers: security-boundary container defaults (CAS-checked under
 * `AuthAccessWriteScope`), per-container resource limits, archived retention, and pending
 * container cleanup recovery.
 */
export function ContainerSettingsPanel() {
  const gt = useGT();
  const { scope, connectedEnvironments, groups } = useSettingsScope();
  const { environments: allEnvironments } = useEnvironments();
  const configs = useServerConfigs();
  const target = containerPolicyTarget(scope);
  const targetEnvironment =
    target === null ? undefined : configs.get(target.environmentId)?.environment;

  const eligibleAllEnvironmentIds = allEnvironments
    .filter((entry) => entry.serverConfig?.environment.capabilities.containers === true)
    .map((entry) => entry.environmentId);
  const eligibleSelectedEnvironmentIds = connectedEnvironments
    .filter((entry) => entry.serverConfig?.environment.capabilities.containers === true)
    .map((entry) => entry.environmentId);
  const hasAnySupportedMachine = eligibleSelectedEnvironmentIds.length > 0;

  if (scope.kind === "unavailable") return null;

  if (connectedEnvironments.length > 0 && !hasAnySupportedMachine && target === null) {
    return (
      <SettingsPageContainer>
        <SettingsSection id="container-defaults" title={gt`Defaults`} variant="plain">
          <SettingsScopeNotice
            inline
            target="environment"
            eligibleEnvironmentIds={eligibleAllEnvironmentIds}
          >
            {gt`Update or select a machine that supports containers to edit container settings.`}
          </SettingsScopeNotice>
        </SettingsSection>
      </SettingsPageContainer>
    );
  }

  if (target !== null && targetEnvironment?.capabilities.containers !== true) {
    const machineLabel = targetEnvironment?.label ?? gt`This machine`;
    return (
      <SettingsPageContainer>
        <p className="px-3 text-sm text-muted-foreground sm:px-4">
          <T>
            <bdi>
              <Var>{machineLabel}</Var>
            </bdi>{" "}
            does not support containers yet.
          </T>
        </p>
      </SettingsPageContainer>
    );
  }

  const projectName =
    target?.projectId != null
      ? (groups.find((group) =>
          group.memberProjects.some(
            (member) =>
              member.environmentId === target.environmentId && member.id === target.projectId,
          ),
        )?.displayName ?? null)
      : null;

  return (
    <SettingsPageContainer>
      {target !== null ? (
        <ContainerDefaultsSection
          key={`${target.environmentId}:${target.projectId ?? ""}`}
          environmentId={target.environmentId}
          projectId={target.projectId}
          projectName={projectName}
          targetPlatformOs={targetEnvironment?.platform.os ?? "unknown"}
        />
      ) : (
        <SettingsSection id="container-defaults" title={gt`Defaults`} variant="plain">
          <SettingsScopeNotice
            inline
            target="environment"
            eligibleEnvironmentIds={eligibleSelectedEnvironmentIds}
          >
            {gt`Choose one machine to edit container defaults.`}
          </SettingsScopeNotice>
        </SettingsSection>
      )}
      <ContainerLimitsSection eligibleEnvironmentIds={eligibleSelectedEnvironmentIds} />
      <ContainerStorageSection eligibleEnvironmentIds={eligibleSelectedEnvironmentIds} />
    </SettingsPageContainer>
  );
}

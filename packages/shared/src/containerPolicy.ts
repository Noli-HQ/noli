import type { ProjectId } from "@noli/contracts/baseSchemas";
import type {
  ContainerEffectiveGrant,
  ContainerGrant,
  ContainerGrantMode,
  ContainerPolicy,
  ContainerSharedFolderRule,
  ContainerSitesPreset,
  ExecutionTarget,
} from "@noli/contracts/containers";
import type { ProviderDriverKind } from "@noli/contracts/providerInstance";

/**
 * Codex on a ChatGPT sign-in stays out of containers until its gateway has run against the live
 * service, over HTTPS and WebSocket. Codex on an API key does not depend on this.
 */
export const CONTAINER_CODEX_CHATGPT_ENABLED: boolean = false;

/** Single authoritative provider container-support decision shared by launch, registry, and UI. */
export function evaluateProviderContainerSupport(
  driver: ProviderDriverKind,
  /** Whether the account is signed in with ChatGPT, where that is known. */
  account: { readonly chatGpt?: boolean | undefined } = {},
): "supported" | "unsupported" {
  if (driver === "claudeAgent") return "supported";
  if (driver !== "codex") return "unsupported";
  return account.chatGpt === true && !CONTAINER_CODEX_CHATGPT_ENABLED ? "unsupported" : "supported";
}

/** Provider API hosts that must always route through the host gateway, never generic CONNECT. */
export const CONTAINER_DEFAULT_GATEWAY_HOSTS: ReadonlyArray<string> = [
  "api.anthropic.com",
  "api.openai.com",
  "chatgpt.com",
];

export const CONTAINER_PRESET_SITES: Readonly<Record<ContainerSitesPreset, ReadonlyArray<string>>> =
  {
    provider_and_git: [],
    package_registries: [
      "registry.npmjs.org",
      "pypi.org",
      "files.pythonhosted.org",
      "crates.io",
      "static.crates.io",
      "index.crates.io",
      "proxy.golang.org",
      "sum.golang.org",
      "rubygems.org",
      "api.nuget.org",
      "repo1.maven.org",
    ],
  };

const IPV4_PATTERN = /^\d{1,3}(?:\.\d{1,3}){3}$/;
const VALID_HOST_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
const DISALLOWED_TLDS = new Set(["local", "localhost", "internal"]);

/**
 * Normalizes a container egress site hostname. Returns `null` for IP addresses, single-label
 * hostnames, wildcards, ports, schemes, or reserved local/internal domains.
 */
export function normalizeContainerSiteHost(raw: string): string | null {
  const trimmed = raw.trim().toLowerCase().replace(/\.+$/, "");
  if (trimmed.length === 0 || trimmed.length > 253) return null;
  if (
    trimmed.includes("*") ||
    trimmed.includes(":") ||
    trimmed.includes("/") ||
    trimmed.includes("@")
  ) {
    return null;
  }
  if (IPV4_PATTERN.test(trimmed)) return null;
  const labels = trimmed.split(".");
  if (labels.length < 2) return null;
  const tld = labels.at(-1);
  if (tld === undefined || DISALLOWED_TLDS.has(tld)) return null;
  if (!labels.every((label) => VALID_HOST_LABEL.test(label))) return null;
  return trimmed;
}

export interface ProjectContainerSiteEntry {
  readonly host: string;
  readonly provenance: "machine" | "project";
}

export interface ProjectContainerFolderEntry {
  readonly path: string;
  readonly mode: ContainerGrantMode;
  readonly provenance: "machine" | "project";
}

export interface ResolvedProjectContainerPolicy {
  readonly defaultExecutionTarget: ExecutionTarget;
  readonly sitesPreset: ContainerSitesPreset;
  readonly image: string | null;
  readonly allowedSites: ReadonlyArray<ProjectContainerSiteEntry>;
  readonly sharedFolders: ReadonlyArray<ProjectContainerFolderEntry>;
}

/** Resolves effective machine + project security-boundary policy with provenance. */
export function resolveProjectContainerPolicy(
  policy: ContainerPolicy,
  projectId: ProjectId | null,
): ResolvedProjectContainerPolicy {
  const project = projectId === null ? undefined : policy.projects[projectId];
  const defaultExecutionTarget = project?.defaultExecutionTarget ?? policy.defaultExecutionTarget;
  const sitesPreset = project?.sitesPreset ?? policy.sitesPreset;
  const image = project?.image !== undefined ? project.image : (policy.image ?? null);

  const sitesByHost = new Map<string, ProjectContainerSiteEntry>();
  for (const raw of policy.allowedSites) {
    const host = normalizeContainerSiteHost(raw);
    if (host !== null && !sitesByHost.has(host)) {
      sitesByHost.set(host, { host, provenance: "machine" });
    }
  }
  for (const raw of project?.allowedSites ?? []) {
    const host = normalizeContainerSiteHost(raw);
    if (host !== null && !sitesByHost.has(host)) {
      sitesByHost.set(host, { host, provenance: "project" });
    }
  }

  const foldersByPath = new Map<string, ProjectContainerFolderEntry>();
  const addFolder = (rule: ContainerSharedFolderRule, provenance: "machine" | "project") => {
    const normalized = rule.path.trim();
    if (normalized.length === 0) return;
    const existing = foldersByPath.get(normalized);
    if (existing === undefined) {
      foldersByPath.set(normalized, { path: normalized, mode: rule.mode, provenance });
    } else if (existing.mode === "ro" && rule.mode === "rw") {
      foldersByPath.set(normalized, { path: normalized, mode: "rw", provenance });
    }
  };
  for (const rule of policy.sharedFolders) addFolder(rule, "machine");
  for (const rule of project?.sharedFolders ?? []) addFolder(rule, "project");

  return {
    defaultExecutionTarget,
    sitesPreset,
    image,
    allowedSites: [...sitesByHost.values()],
    sharedFolders: [...foldersByPath.values()],
  };
}

export interface EffectiveContainerSharedFolder {
  readonly id: string;
  readonly origin: "project" | "thread";
  readonly grantId: string | null;
  readonly path: string;
  readonly mode: ContainerGrantMode;
  readonly createdAt: string | null;
}

export interface ResolvedEffectiveContainerPolicy {
  readonly defaultExecutionTarget: ExecutionTarget;
  readonly sitesPreset: ContainerSitesPreset;
  readonly image: string | null;
  readonly effectiveSites: ReadonlyArray<ContainerEffectiveGrant>;
  readonly effectiveSharedFolders: ReadonlyArray<EffectiveContainerSharedFolder>;
  readonly effectiveGrants: ReadonlyArray<ContainerEffectiveGrant>;
  /** Canonical deduplicated host list for broker egress, excluding gateway-only and Git hosts. */
  readonly allowedHosts: ReadonlyArray<string>;
}

/**
 * 4-tier effective policy resolver:
 *   (1) sitesPreset + (2) machine containerPolicy + (3) project containerPolicy + (4) thread grants
 * minus provider gateway hosts and Git remote hosts (which stay gateway-only).
 */
export function resolveEffectiveContainerPolicy(input: {
  readonly policy: ContainerPolicy;
  readonly projectId: ProjectId | null;
  readonly threadGrants: ReadonlyArray<ContainerGrant>;
  readonly gatewayHosts?: ReadonlyArray<string> | undefined;
  readonly gitHosts?: ReadonlyArray<string> | undefined;
}): ResolvedEffectiveContainerPolicy {
  const projectPolicy = resolveProjectContainerPolicy(input.policy, input.projectId);
  const blockedGatewayHosts = new Set<string>();
  for (const host of input.gatewayHosts ?? CONTAINER_DEFAULT_GATEWAY_HOSTS) {
    const normalized = normalizeContainerSiteHost(host);
    if (normalized !== null) blockedGatewayHosts.add(normalized);
  }
  for (const host of input.gitHosts ?? []) {
    const normalized = normalizeContainerSiteHost(host);
    if (normalized !== null) blockedGatewayHosts.add(normalized);
  }

  const sitesByHost = new Map<string, ContainerEffectiveGrant>();
  for (const presetHost of CONTAINER_PRESET_SITES[projectPolicy.sitesPreset]) {
    const host = normalizeContainerSiteHost(presetHost);
    if (host === null || blockedGatewayHosts.has(host) || sitesByHost.has(host)) continue;
    sitesByHost.set(host, {
      id: `preset:site:${host}`,
      origin: "preset",
      grantId: null,
      kind: "site",
      target: host,
      mode: null,
      createdAt: null,
    });
  }
  for (const entry of projectPolicy.allowedSites) {
    if (blockedGatewayHosts.has(entry.host) || sitesByHost.has(entry.host)) continue;
    sitesByHost.set(entry.host, {
      id: `${entry.provenance}:site:${entry.host}`,
      origin: "project",
      grantId: null,
      kind: "site",
      target: entry.host,
      mode: null,
      createdAt: null,
    });
  }

  const foldersByPath = new Map<string, EffectiveContainerSharedFolder>();
  for (const folder of projectPolicy.sharedFolders) {
    foldersByPath.set(folder.path, {
      id: `${folder.provenance}:folder:${folder.path}`,
      origin: "project",
      grantId: null,
      path: folder.path,
      mode: folder.mode,
      createdAt: null,
    });
  }

  for (const grant of input.threadGrants) {
    if (grant.scope !== "thread" || grant.revokedAt !== null) continue;
    if (grant.kind === "site") {
      const host = normalizeContainerSiteHost(grant.target);
      if (host === null || blockedGatewayHosts.has(host) || sitesByHost.has(host)) continue;
      sitesByHost.set(host, {
        id: `thread:site:${grant.id}`,
        origin: "thread",
        grantId: grant.id,
        kind: "site",
        target: host,
        mode: null,
        createdAt: grant.createdAt,
      });
    } else if (grant.kind === "folder") {
      const targetPath = grant.target.trim();
      if (targetPath.length === 0) continue;
      const mode: ContainerGrantMode = grant.mode ?? "ro";
      const existing = foldersByPath.get(targetPath);
      if (existing === undefined || (existing.mode === "ro" && mode === "rw")) {
        foldersByPath.set(targetPath, {
          id: `thread:folder:${grant.id}`,
          origin: "thread",
          grantId: grant.id,
          path: targetPath,
          mode,
          createdAt: grant.createdAt,
        });
      }
    }
  }

  const effectiveSites = [...sitesByHost.values()];
  const effectiveSharedFolders = [...foldersByPath.values()];
  const effectiveFolderGrants: ReadonlyArray<ContainerEffectiveGrant> = effectiveSharedFolders.map(
    (folder) => ({
      id: folder.id,
      origin: folder.origin,
      grantId: folder.grantId,
      kind: "folder",
      target: folder.path,
      mode: folder.mode,
      createdAt: folder.createdAt,
    }),
  );

  return {
    defaultExecutionTarget: projectPolicy.defaultExecutionTarget,
    sitesPreset: projectPolicy.sitesPreset,
    image: projectPolicy.image,
    effectiveSites,
    effectiveSharedFolders,
    effectiveGrants: [...effectiveSites, ...effectiveFolderGrants],
    allowedHosts: effectiveSites.map((entry) => entry.target),
  };
}

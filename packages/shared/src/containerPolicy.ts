import type { ProjectId } from "@noli/contracts/baseSchemas";
import type {
  ContainerEffectiveGrant,
  ContainerGrant,
  ContainerGrantMode,
  ContainerPolicy,
  ContainerProjectModelAccountApproval,
  ContainerSharedFolderRule,
  ContainerSitesPreset,
  ContainerWorkspaceMode,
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
  /** Account capabilities relevant to container confinement, where known. */
  account: {
    readonly chatGpt?: boolean | undefined;
    readonly openCodeEndpointSupported?: boolean | undefined;
    /** An Antigravity account on a Google sign-in whose gateway operations are qualified. */
    readonly antigravityQualified?: boolean | undefined;
  } = {},
): "supported" | "unsupported" {
  if (driver === "claudeAgent") return "supported";
  if (driver === "codex") {
    return account.chatGpt === true && !CONTAINER_CODEX_CHATGPT_ENABLED
      ? "unsupported"
      : "supported";
  }
  if (driver === "opencode") {
    return account.openCodeEndpointSupported === true ? "supported" : "unsupported";
  }
  if (driver === "antigravity") {
    return account.antigravityQualified === true ? "supported" : "unsupported";
  }
  return "unsupported";
}

/** Provider API hosts that must always route through the host gateway, never generic CONNECT. */
export const CONTAINER_DEFAULT_GATEWAY_HOSTS: ReadonlyArray<string> = [
  "api.anthropic.com",
  "api.openai.com",
  "chatgpt.com",
  "cloudcode-pa.googleapis.com",
  "daily-cloudcode-pa.googleapis.com",
  // The gateway only ever refuses this one; here it is never a site the user is asked to allow.
  "play.googleapis.com",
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
const CANONICAL_IPV4_OCTET = /^(?:0|[1-9]\d{0,2})$/;
const RAW_URL_PARTS = /^([a-z][a-z0-9+.-]*):\/\/([^/?#]*)([^?#]*)(.*)$/i;
const RAW_NUMERIC_HOST = /^(?:0x[0-9a-f]+|0[0-7]+|\d+)(?:\.(?:0x[0-9a-f]+|0[0-7]+|\d+)){0,3}\.?$/i;
const VALID_HOST_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
const DISALLOWED_TLDS = new Set(["local", "localhost", "internal"]);
const UNSAFE_ENDPOINT_PATH_TOKEN = /(?:\\|%2f|%5c|%2e|;|[\x00-\x1f\x7f])/i;

const isCanonicalIpv4Literal = (host: string): boolean => {
  const parts = host.split(".");
  if (parts.length !== 4) return false;
  return parts.every((part) => {
    if (!CANONICAL_IPV4_OCTET.test(part)) return false;
    const value = Number.parseInt(part, 10);
    return value >= 0 && value <= 255;
  });
};

const extractRawHostFromAuthority = (rawAuthority: string): string | null => {
  if (rawAuthority.length === 0 || rawAuthority.includes("@")) return null;
  if (rawAuthority.startsWith("[")) {
    const closeBracket = rawAuthority.indexOf("]");
    if (closeBracket < 0) return null;
    const rest = rawAuthority.slice(closeBracket + 1);
    if (rest !== "" && !/^:\d+$/.test(rest)) return null;
    return rawAuthority.slice(0, closeBracket + 1);
  }
  const colonIdx = rawAuthority.indexOf(":");
  if (colonIdx >= 0) {
    const portPart = rawAuthority.slice(colonIdx + 1);
    if (!/^\d+$/.test(portPart)) return null;
    return rawAuthority.slice(0, colonIdx);
  }
  return rawAuthority;
};

const hasUnsafeRawPathSegments = (rawPath: string): boolean => {
  if (rawPath.includes("//")) return true;
  return rawPath.split("/").some((segment) => segment === "." || segment === "..");
};

const isValidIpv4Octets = (host: string): ReadonlyArray<number> | null => {
  if (!IPV4_PATTERN.test(host)) return null;
  const parts = host.split(".").map((part) => Number.parseInt(part, 10));
  if (parts.length !== 4 || parts.some((n) => !Number.isInteger(n) || n < 0 || n > 255)) {
    return null;
  }
  return parts;
};

const parseLiteralLoopbackIp = (hostname: string): string | null => {
  const lowered = hostname.toLowerCase();
  if (lowered === "[::1]" || lowered === "::1") return "::1";
  const octets = isValidIpv4Octets(lowered);
  if (octets !== null && octets[0] === 127) return lowered;
  return null;
};

const normalizeModelEndpointPathPrefix = (rawPathname: string): string | null => {
  if (UNSAFE_ENDPOINT_PATH_TOKEN.test(rawPathname)) return null;
  if (rawPathname.includes("//")) return null;
  const segments = rawPathname.split("/").filter((seg) => seg.length > 0);
  if (segments.some((seg) => seg === "." || seg === "..")) return null;
  return segments.length === 0 ? "" : `/${segments.join("/")}`;
};

export type ClassifiedOpenCodeContainerEndpoint =
  | {
      readonly kind: "hosted_https";
      readonly fingerprint: string;
      readonly host: string;
      readonly port: number;
      readonly pathPrefix: string;
      readonly upstreamBaseUrl: string;
    }
  | {
      readonly kind: "local_loopback";
      readonly fingerprint: string;
      readonly dialIp: string;
      readonly host: string;
      readonly port: number;
      readonly pathPrefix: string;
      readonly upstreamBaseUrl: string;
    }
  | {
      readonly kind: "unsupported";
      readonly reason: string;
    };

/**
 * Classifies an OpenCode `AccountEndpoint.baseUrl` for container confinement and computes its
 * canonical endpoint fingerprint covering scheme, host, effective port, and normalized path prefix.
 */
export function classifyOpenCodeContainerEndpoint(
  baseUrl: string,
): ClassifiedOpenCodeContainerEndpoint {
  const trimmed = baseUrl.trim();
  if (trimmed.length === 0 || UNSAFE_ENDPOINT_PATH_TOKEN.test(trimmed)) {
    return { kind: "unsupported", reason: "Model endpoint URL contains disallowed characters." };
  }
  const rawMatch = RAW_URL_PARTS.exec(trimmed);
  if (rawMatch === null) {
    return { kind: "unsupported", reason: "Model endpoint URL is invalid." };
  }
  const rawAuthority = rawMatch[2] ?? "";
  const rawPath = rawMatch[3] ?? "";
  const rawHost = extractRawHostFromAuthority(rawAuthority);
  if (rawHost === null || rawHost.length === 0) {
    return { kind: "unsupported", reason: "Model endpoint URL has an invalid host or authority." };
  }
  if (hasUnsafeRawPathSegments(rawPath)) {
    return { kind: "unsupported", reason: "Model endpoint path contains disallowed segments." };
  }
  if (rawHost.startsWith("[")) {
    if (rawHost.toLowerCase() !== "[::1]") {
      return {
        kind: "unsupported",
        reason: "IPv6 literal container model endpoints must use canonical [::1].",
      };
    }
  } else if (RAW_NUMERIC_HOST.test(rawHost) && !isCanonicalIpv4Literal(rawHost)) {
    return {
      kind: "unsupported",
      reason: "Model endpoint host must use a canonical IPv4 address or hostname.",
    };
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { kind: "unsupported", reason: "Model endpoint URL is invalid." };
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    return { kind: "unsupported", reason: "Model endpoint must use http or https." };
  }
  if (parsed.username !== "" || parsed.password !== "") {
    return { kind: "unsupported", reason: "Model endpoint URL must not embed credentials." };
  }
  if (parsed.search !== "" || parsed.hash !== "") {
    return {
      kind: "unsupported",
      reason: "Model endpoint URL must not include query or fragment.",
    };
  }
  const pathPrefix = normalizeModelEndpointPathPrefix(parsed.pathname);
  if (pathPrefix === null) {
    return { kind: "unsupported", reason: "Model endpoint path contains disallowed segments." };
  }
  const defaultPort = parsed.protocol === "https:" ? 443 : 80;
  const port = parsed.port === "" ? defaultPort : Number.parseInt(parsed.port, 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    return { kind: "unsupported", reason: "Model endpoint port is invalid." };
  }

  const loopbackIp = parseLiteralLoopbackIp(parsed.hostname);
  if (loopbackIp !== null) {
    const formattedHost = loopbackIp === "::1" ? "[::1]" : loopbackIp;
    const fingerprint = `${parsed.protocol}//${formattedHost}:${port}${pathPrefix}`;
    const authority = port === defaultPort ? formattedHost : `${formattedHost}:${port}`;
    return {
      kind: "local_loopback",
      fingerprint,
      dialIp: loopbackIp,
      host: formattedHost,
      port,
      pathPrefix,
      upstreamBaseUrl: `${parsed.protocol}//${authority}${pathPrefix}`,
    };
  }

  if (parsed.protocol !== "https:") {
    return {
      kind: "unsupported",
      reason:
        "Non-loopback container model endpoints must use HTTPS; local model servers must use a literal loopback IP (127.0.0.1 or [::1]).",
    };
  }
  const normalizedHost = normalizeContainerSiteHost(parsed.hostname);
  if (normalizedHost === null) {
    return {
      kind: "unsupported",
      reason: "Hosted container model endpoints must use a public HTTPS hostname.",
    };
  }
  const fingerprint = `https://${normalizedHost}:${port}${pathPrefix}`;
  const authority = port === 443 ? normalizedHost : `${normalizedHost}:${port}`;
  return {
    kind: "hosted_https",
    fingerprint,
    host: normalizedHost,
    port,
    pathPrefix,
    upstreamBaseUrl: `https://${authority}${pathPrefix}`,
  };
}

/** Canonical fingerprint of a qualifying OpenCode container model endpoint, or `null` if unsupported. */
export function computeModelEndpointFingerprint(baseUrl: string): string | null {
  const classified = classifyOpenCodeContainerEndpoint(baseUrl);
  return classified.kind === "unsupported" ? null : classified.fingerprint;
}

export type ProjectModelAccountAuthResult =
  | {
      readonly allowed: true;
      readonly endpoint: Exclude<
        ClassifiedOpenCodeContainerEndpoint,
        { readonly kind: "unsupported" }
      >;
    }
  | {
      readonly allowed: false;
      readonly code:
        | "unsupported_model_endpoint"
        | "model_account_not_approved"
        | "endpoint_fingerprint_mismatch";
      readonly reason: string;
    };

/**
 * Authorizes an OpenCode account endpoint against `containerPolicy.projects[projectId].modelAccounts`.
 * Local loopback servers require explicit project approval with a matching canonical fingerprint;
 * hosted HTTPS endpoints fail closed if an existing project approval pin drifted.
 */
export function isModelAccountApprovedForProject(input: {
  readonly policy: ContainerPolicy;
  readonly projectId: ProjectId | null;
  readonly accountId: string;
  readonly baseUrl: string;
}): ProjectModelAccountAuthResult {
  const classified = classifyOpenCodeContainerEndpoint(input.baseUrl);
  if (classified.kind === "unsupported") {
    return {
      allowed: false,
      code: "unsupported_model_endpoint",
      reason: classified.reason,
    };
  }
  const approvals =
    input.projectId === null ? [] : (input.policy.projects[input.projectId]?.modelAccounts ?? []);
  const matching = approvals.find((entry) => entry.accountId === input.accountId);
  if (classified.kind === "local_loopback") {
    if (matching === undefined) {
      return {
        allowed: false,
        code: "model_account_not_approved",
        reason: `Local model server account ${input.accountId} is not approved for this project.`,
      };
    }
    if (matching.endpointFingerprint !== classified.fingerprint) {
      return {
        allowed: false,
        code: "endpoint_fingerprint_mismatch",
        reason: `Approved endpoint fingerprint for account ${input.accountId} no longer matches its current baseUrl.`,
      };
    }
    return { allowed: true, endpoint: classified };
  }
  if (matching !== undefined && matching.endpointFingerprint !== classified.fingerprint) {
    return {
      allowed: false,
      code: "endpoint_fingerprint_mismatch",
      reason: `Pinned endpoint fingerprint for account ${input.accountId} no longer matches its current baseUrl.`,
    };
  }
  return { allowed: true, endpoint: classified };
}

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
  readonly isolateProviderAuth: boolean;
  readonly workspaceMode: ContainerWorkspaceMode;
  readonly sitesPreset: ContainerSitesPreset;
  readonly image: string | null;
  readonly allowedSites: ReadonlyArray<ProjectContainerSiteEntry>;
  readonly sharedFolders: ReadonlyArray<ProjectContainerFolderEntry>;
  readonly modelAccounts: ReadonlyArray<ContainerProjectModelAccountApproval>;
}

/** Resolves effective machine + project security-boundary policy with provenance. */
export function resolveProjectContainerPolicy(
  policy: ContainerPolicy,
  projectId: ProjectId | null,
): ResolvedProjectContainerPolicy {
  const project = projectId === null ? undefined : policy.projects[projectId];
  const defaultExecutionTarget = project?.defaultExecutionTarget ?? policy.defaultExecutionTarget;
  const isolateProviderAuth = policy.isolateProviderAuth;
  const workspaceMode = project?.workspaceMode ?? policy.defaultWorkspaceMode;
  const sitesPreset = project?.sitesPreset ?? policy.sitesPreset;
  const image = project?.image !== undefined ? project.image : (policy.image ?? null);
  const modelAccounts = project?.modelAccounts ?? [];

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
    isolateProviderAuth,
    workspaceMode,
    sitesPreset,
    image,
    allowedSites: [...sitesByHost.values()],
    sharedFolders: [...foldersByPath.values()],
    modelAccounts,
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
  readonly isolateProviderAuth: boolean;
  readonly workspaceMode: ContainerWorkspaceMode;
  readonly sitesPreset: ContainerSitesPreset;
  readonly image: string | null;
  readonly effectiveSites: ReadonlyArray<ContainerEffectiveGrant>;
  readonly effectiveSharedFolders: ReadonlyArray<EffectiveContainerSharedFolder>;
  readonly effectiveGrants: ReadonlyArray<ContainerEffectiveGrant>;
  readonly modelAccounts: ReadonlyArray<ContainerProjectModelAccountApproval>;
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
    isolateProviderAuth: projectPolicy.isolateProviderAuth,
    workspaceMode: projectPolicy.workspaceMode,
    sitesPreset: projectPolicy.sitesPreset,
    image: projectPolicy.image,
    effectiveSites,
    effectiveSharedFolders,
    effectiveGrants: [...effectiveSites, ...effectiveFolderGrants],
    modelAccounts: projectPolicy.modelAccounts,
    allowedHosts: effectiveSites.map((entry) => entry.target),
  };
}

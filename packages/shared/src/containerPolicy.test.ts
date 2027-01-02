import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  DEFAULT_CONTAINER_POLICY,
  type ContainerGrant,
  type ContainerPolicy,
} from "@noli/contracts/containers";
import { ProviderDriverKind } from "@noli/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";

import {
  evaluateProviderContainerSupport,
  normalizeContainerSiteHost,
  resolveEffectiveContainerPolicy,
  resolveProjectContainerPolicy,
} from "./containerPolicy.ts";
import { mergeProjectContainerPreferences, resolveProjectSettings } from "./projectSettings.ts";
import { applyServerSettingsPatch } from "./serverSettings.ts";

const projectA = ProjectId.make("project:alpha");
const thread1 = ThreadId.make("thread:1");

describe("containerPolicy helpers", () => {
  it("normalizes valid FQDNs and rejects IPs, wildcards, ports, schemes, and reserved domains", () => {
    expect(normalizeContainerSiteHost("  Registry.NPMJS.org. ")).toBe("registry.npmjs.org");
    expect(normalizeContainerSiteHost("api.github.com")).toBe("api.github.com");
    expect(normalizeContainerSiteHost("*.npmjs.org")).toBeNull();
    expect(normalizeContainerSiteHost("127.0.0.1")).toBeNull();
    expect(normalizeContainerSiteHost("https://pypi.org")).toBeNull();
    expect(normalizeContainerSiteHost("pypi.org:443")).toBeNull();
    expect(normalizeContainerSiteHost("localhost")).toBeNull();
    expect(normalizeContainerSiteHost("printer.local")).toBeNull();
    expect(normalizeContainerSiteHost("service.internal")).toBeNull();
    expect(normalizeContainerSiteHost("singlelabel")).toBeNull();
  });

  it("merges machine + project security-boundary policy with provenance and rw widening", () => {
    const policy: ContainerPolicy = {
      ...DEFAULT_CONTAINER_POLICY,
      defaultExecutionTarget: "host",
      sitesPreset: "provider_and_git",
      image: "custom/base:1",
      allowedSites: ["docs.python.org", "registry.npmjs.org"],
      sharedFolders: [{ path: "/srv/data", mode: "ro" }],
      projects: {
        [projectA]: {
          defaultExecutionTarget: "container",
          sitesPreset: "package_registries",
          image: "custom/project:2",
          allowedSites: ["registry.npmjs.org", "crates.io"],
          sharedFolders: [
            { path: "/srv/data", mode: "rw" },
            { path: "/srv/fixtures", mode: "ro" },
          ],
        },
      },
    };

    const resolved = resolveProjectContainerPolicy(policy, projectA);
    expect(resolved.defaultExecutionTarget).toBe("container");
    expect(resolved.sitesPreset).toBe("package_registries");
    expect(resolved.image).toBe("custom/project:2");
    expect(resolved.allowedSites).toEqual([
      { host: "docs.python.org", provenance: "machine" },
      { host: "registry.npmjs.org", provenance: "machine" },
      { host: "crates.io", provenance: "project" },
    ]);
    expect(resolved.sharedFolders).toEqual([
      { path: "/srv/data", mode: "rw", provenance: "project" },
      { path: "/srv/fixtures", mode: "ro", provenance: "project" },
    ]);
  });

  it("merges all 4 tiers (preset + machine + project + thread grants) and excludes gateway/git hosts", () => {
    const policy: ContainerPolicy = {
      ...DEFAULT_CONTAINER_POLICY,
      sitesPreset: "package_registries",
      allowedSites: ["api.anthropic.com", "github.com", "docs.rs"],
      sharedFolders: [{ path: "/srv/shared", mode: "ro" }],
      projects: {
        [projectA]: {
          allowedSites: ["example.com"],
          sharedFolders: [],
        },
      },
    };
    const threadGrants: ReadonlyArray<ContainerGrant> = [
      {
        id: "grant-site-1",
        scope: "thread",
        threadId: thread1,
        projectId: projectA,
        kind: "site",
        target: "api.stripe.com",
        mode: null,
        createdAt: "2026-12-01T00:00:00.000Z",
        revokedAt: null,
      },
      {
        id: "grant-site-revoked",
        scope: "thread",
        threadId: thread1,
        projectId: projectA,
        kind: "site",
        target: "revoked.example.com",
        mode: null,
        createdAt: "2026-12-01T00:00:00.000Z",
        revokedAt: "2026-12-01T00:05:00.000Z",
      },
      {
        id: "grant-folder-1",
        scope: "thread",
        threadId: thread1,
        projectId: projectA,
        kind: "folder",
        target: "/srv/extra",
        mode: "ro",
        createdAt: "2026-12-01T00:00:00.000Z",
        revokedAt: null,
      },
    ];

    const effective = resolveEffectiveContainerPolicy({
      policy,
      projectId: projectA,
      threadGrants,
      gitHosts: ["github.com"],
    });

    expect(effective.allowedHosts).toContain("registry.npmjs.org");
    expect(effective.allowedHosts).toContain("docs.rs");
    expect(effective.allowedHosts).toContain("example.com");
    expect(effective.allowedHosts).toContain("api.stripe.com");
    expect(effective.allowedHosts).not.toContain("revoked.example.com");
    expect(effective.allowedHosts).not.toContain("api.anthropic.com");
    expect(effective.allowedHosts).not.toContain("github.com");
    expect(effective.effectiveSharedFolders.map((f) => ({ path: f.path, mode: f.mode }))).toEqual([
      { path: "/srv/shared", mode: "ro" },
      { path: "/srv/extra", mode: "ro" },
    ]);
    expect(effective.effectiveGrants.find((g) => g.target === "api.stripe.com")).toMatchObject({
      grantId: "grant-site-1",
      origin: "thread",
    });
    expect(effective.effectiveGrants.find((g) => g.target === "docs.rs")).toMatchObject({
      origin: "project",
      grantId: null,
    });
  });

  it("evaluates provider container support authoritatively", () => {
    const support = (driver: string) =>
      evaluateProviderContainerSupport(ProviderDriverKind.make(driver));
    expect(["claudeAgent", "codex"].map(support)).toEqual(["supported", "supported"]);
    expect(["antigravity", "opencode", "opencode2"].map(support)).toEqual([
      "unsupported",
      "unsupported",
      "unsupported",
    ]);
    // Until the gateway has run against the live service.
    const codex = ProviderDriverKind.make("codex");
    expect(evaluateProviderContainerSupport(codex, { chatGpt: true })).toBe("unsupported");
    expect(evaluateProviderContainerSupport(codex, { chatGpt: false })).toBe("supported");
  });

  it("merges nested containerPreferences.limits per field in both server and project settings", () => {
    const basePrefs = DEFAULT_SERVER_SETTINGS.containerPreferences;
    const merged = mergeProjectContainerPreferences(basePrefs, {
      limits: { memoryGb: 16 },
    });
    expect(merged.limits).toEqual({
      cpuCores: basePrefs.limits.cpuCores,
      memoryGb: 16,
      pidsLimit: basePrefs.limits.pidsLimit,
    });

    const patched = applyServerSettingsPatch(DEFAULT_SERVER_SETTINGS, {
      containerPreferences: { limits: { cpuCores: 8 } },
      projectSettingsOverrides: {
        [projectA]: {
          containerPreferences: { limits: { memoryGb: 12 } },
        },
      },
    });
    expect(patched.containerPreferences.limits).toEqual({
      cpuCores: 8,
      memoryGb: basePrefs.limits.memoryGb,
      pidsLimit: basePrefs.limits.pidsLimit,
    });
    const projectResolved = resolveProjectSettings(patched, projectA);
    expect(projectResolved.settings.containerPreferences.limits).toEqual({
      cpuCores: 8,
      memoryGb: 12,
      pidsLimit: basePrefs.limits.pidsLimit,
    });
  });

  it("whole-replaces containerPolicy and always increments revision by +1 on server settings patch", () => {
    const nextPolicy: ContainerPolicy = {
      ...DEFAULT_CONTAINER_POLICY,
      defaultExecutionTarget: "container",
      allowedSites: ["docs.rs"],
      revision: 99,
    };
    const patched = applyServerSettingsPatch(DEFAULT_SERVER_SETTINGS, {
      containerPolicy: nextPolicy,
    });
    expect(patched.containerPolicy.defaultExecutionTarget).toBe("container");
    expect(patched.containerPolicy.allowedSites).toEqual(["docs.rs"]);
    expect(patched.containerPolicy.revision).toBe(DEFAULT_CONTAINER_POLICY.revision + 1);
  });
});

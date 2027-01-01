// oxlint-disable effecttsgo/node-builtin-import -- Reads .github/workflows/canary.yml from disk for static workflow guardrails.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";

import {
  assertMonotonicCanaryVersion,
  compareCanaryVersions,
  isCanonicalSignedCanaryRelease,
  parseCanaryVersion,
  parseSlurpedReleasePages,
  runCanaryReleasesCli,
  selectCanaryTagsToPrune,
  type GithubReleaseSummary,
} from "./canary-releases.ts";

const signedCanary = (
  version: string,
  publishedAt: string,
  extra: Partial<GithubReleaseSummary> = {},
): GithubReleaseSummary => ({
  tag_name: `canary-${version}`,
  draft: false,
  prerelease: true,
  published_at: publishedAt,
  created_at: publishedAt,
  assets: [{ name: "noli-updater.json" }],
  ...extra,
});

describe("canary-releases helper", () => {
  it("parses multi-page gh --paginate --slurp output (>100 releases) and fails closed on empty input", () => {
    const page1 = Array.from({ length: 100 }, (_, i) => ({
      tag_name: `v0.1.${i}`,
      draft: false,
      prerelease: false,
      published_at: "2026-01-01T00:00:00Z",
      assets: [{ name: "noli-updater.json" }],
    }));
    const page2 = [signedCanary("0.2.6-canary.20261221.5", "2026-12-21T05:00:00Z")];
    const releases = parseSlurpedReleasePages(JSON.stringify([page1, page2]));
    expect(releases).toHaveLength(101);
    expect(parseSlurpedReleasePages("[]")).toEqual([]);
    expect(parseSlurpedReleasePages("[[]]")).toEqual([]);

    expect(() => parseSlurpedReleasePages("")).toThrow(/Empty GitHub releases response/);
    expect(() => parseSlurpedReleasePages("   \n")).toThrow(/Empty GitHub releases response/);
    expect(() => parseSlurpedReleasePages("{}")).toThrow(/Expected a JSON array/);
    expect(() => parseSlurpedReleasePages("not-json")).toThrow(/Invalid GitHub releases JSON/);
    expect(() => parseSlurpedReleasePages("[[null]]")).toThrow(/Unexpected entry/);
    expect(() => parseSlurpedReleasePages('[["bad"]]')).toThrow(/Unexpected entry/);
    expect(
      isCanonicalSignedCanaryRelease({
        tag_name: "canary-0.2.6-canary.20261221.1",
        prerelease: true,
        assets: [{ name: "noli-updater.json" }],
      }),
    ).toBe(false);
  });

  it("enforces strictly monotonic Canary versions across paginated pages", () => {
    expect(parseCanaryVersion("0.2.6-canary.20261221.0")).toEqual([0, 2, 6, 20261221, 0]);
    expect(parseCanaryVersion("0.2.6-canary.00261221.1")).toBeNull();
    expect(parseCanaryVersion("0.2.6-canary.20261221.01")).toBeNull();
    expect(
      compareCanaryVersions(
        parseCanaryVersion("0.2.6-canary.20261221.10")!,
        parseCanaryVersion("0.2.6-canary.20261221.2")!,
      ),
    ).toBeGreaterThan(0);

    const releases: ReadonlyArray<GithubReleaseSummary> = [
      // Higher version but draft or unsigned or non-canary must be ignored.
      signedCanary("9.9.9-canary.20270101.9", "2027-01-01T00:00:00Z", { draft: true }),
      signedCanary("9.9.9-canary.20270101.9", "2027-01-01T00:00:00Z", { assets: [] }),
      {
        tag_name: "qa-9.9.9-nightly.20270101.9",
        draft: false,
        prerelease: true,
        assets: [{ name: "noli-updater.json" }],
      },
      signedCanary("0.2.6-canary.20261221.5", "2026-12-21T05:00:00Z"),
    ];

    expect(() => assertMonotonicCanaryVersion("0.2.6-canary.20261221.6", releases)).not.toThrow();
    expect(() => assertMonotonicCanaryVersion("0.2.7-canary.20261220.1", releases)).not.toThrow();
    expect(() => assertMonotonicCanaryVersion("0.2.6-canary.20261221.5", releases)).toThrow(
      /already published/,
    );
    expect(() => assertMonotonicCanaryVersion("0.2.5-canary.20261222.9", releases)).toThrow(
      /already published/,
    );
  });

  it("prunes only canonical signed Canary prereleases while preserving unrelated canary-* tags and currentTag", () => {
    const releases: ReadonlyArray<GithubReleaseSummary> = [
      signedCanary("0.2.6-canary.20261221.1", "2026-12-21T01:00:00Z"),
      signedCanary("0.2.6-canary.20261221.2", "2026-12-21T02:00:00Z"),
      signedCanary("0.2.6-canary.20261221.3", "2026-12-21T03:00:00Z"),
      signedCanary("0.2.6-canary.20261221.4", "2026-12-21T04:00:00Z"),
      // Current release being published (even if timestamp were older, it must never be pruned).
      signedCanary("0.2.6-canary.20261221.5", "2026-12-20T00:00:00Z"),
      // Unrelated canary-* prereleases and unsigned canary-* tags must survive retention.
      {
        tag_name: "canary-manual-experiment",
        draft: false,
        prerelease: true,
        published_at: "2025-01-01T00:00:00Z",
        assets: [{ name: "noli-updater.json" }],
      },
      signedCanary("0.2.6-canary.20261220.1", "2025-01-01T00:00:00Z", { assets: [] }),
      {
        tag_name: "qa-0.2.6-nightly.20250101.1",
        draft: false,
        prerelease: true,
        published_at: "2025-01-01T00:00:00Z",
        assets: [{ name: "noli-updater.json" }],
      },
      {
        tag_name: "v0.2.6",
        draft: false,
        prerelease: false,
        published_at: "2025-01-01T00:00:00Z",
        assets: [{ name: "noli-updater.json" }],
      },
    ];

    expect(isCanonicalSignedCanaryRelease(releases[5]!)).toBe(false);
    expect(isCanonicalSignedCanaryRelease(releases[6]!)).toBe(false);

    const pruned = selectCanaryTagsToPrune(releases, "canary-0.2.6-canary.20261221.5", 3);
    expect(pruned).toEqual(["canary-0.2.6-canary.20261221.2", "canary-0.2.6-canary.20261221.1"]);

    const cliOut = runCanaryReleasesCli(
      ["prune-tags", "canary-0.2.6-canary.20261221.5", "3"],
      JSON.stringify([releases]),
    );
    expect(cliOut).toBe("canary-0.2.6-canary.20261221.2\ncanary-0.2.6-canary.20261221.1\n");
  });

  it("pins canary.yml triggers, 3-target matrix, branch-gated signing/publishing, and pipefail/slurp guards", () => {
    const workflowPath = NodePath.resolve(import.meta.dirname, "../.github/workflows/canary.yml");
    const workflow = NodeFS.readFileSync(workflowPath, "utf8");

    expect(workflow).toContain("branches: [canary]");
    expect(workflow).toContain("workflow_dispatch:");
    expect(workflow).not.toMatch(/\bschedule:/);
    expect(workflow).not.toMatch(/branches:.*staging/);
    expect(workflow).toMatch(/defaults:\s*\n\s*run:\s*\n\s*shell:\s*bash/);
    expect(workflow).toContain("environment: canary-signing");
    expect(workflow).toContain("if: github.ref == 'refs/heads/canary'");
    expect(workflow).toContain("needs.sign.result == 'success'");
    expect(workflow).toContain("name: signed-canary-metadata");
    expect(workflow).toContain("gh api --paginate --slurp");
    expect(workflow).toContain("node scripts/canary-releases.ts check-monotonic");
    expect(workflow).toContain("node scripts/canary-releases.ts prune-tags");
    expect(workflow).toContain(
      "linux-x86_64-appimage,darwin-aarch64-app,windows-x86_64-nsis,linux-x86_64-server,windows-x86_64-server",
    );
    // 3-target matrix only: no Intel macOS, no Linux arm64, no Windows arm64.
    expect(workflow).not.toContain("darwin-x86_64");
    expect(workflow).not.toContain("linux-aarch64");
    expect(workflow).not.toContain("windows-aarch64");

    // Any job that runs actions/setup-node without pnpm/action-setup must disable
    // package-manager-cache so setup-node@v5 does not fail trying to invoke pnpm.
    const jobsSection = workflow.split(/^jobs:\n/m)[1] ?? "";
    const jobBlocks = jobsSection.split(/\n(?=  [a-z0-9_-]+:\n)/);
    for (const block of jobBlocks) {
      if (!block.includes("uses: actions/setup-node@")) continue;
      if (block.includes("uses: pnpm/action-setup@")) continue;
      expect(block).toContain("package-manager-cache: false");
    }
  });
});

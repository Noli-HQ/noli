import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import {
  USAGE_CONTRACT_VERSION,
  USAGE_MERGE_COMPATIBLE_SINCE,
  UsageSummary,
  type UsageBucket,
  type UsageDay,
  type UsageProviderKind,
} from "@noli/contracts/usage";
import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import { canonicalAntigravityUsageModel, mergeUsage, type EnvironmentUsage } from "./usageMerge.ts";

const decodeSummary = Schema.decodeUnknownSync(UsageSummary);

function bucket(overrides: Partial<UsageBucket> = {}): UsageBucket {
  return {
    day: "2026-08-07" as UsageDay,
    provider: "claude",
    model: "claude-fable-5",
    totals: {
      uncachedInputTokens: 100,
      cachedInputTokens: 1000,
      cacheCreationTokens: 10,
      outputTokens: 50,
      reasoningTokens: 0,
    },
    costUsd: 10,
    cacheSavingsUsd: 2,
    costSource: "modelPriced",
    records: 5,
    unpricedRecords: 0,
    sessions: 1,
    ...overrides,
  };
}

function summary(
  buckets: readonly UsageBucket[],
  sources: readonly {
    provider: UsageProviderKind;
    hostId: string;
    homePath: string;
    volumeId?: string;
    physicalSourceId?: string;
    distinctSessions?: number;
  }[],
  contractVersion: number = USAGE_CONTRACT_VERSION,
): UsageSummary {
  return {
    contractVersion,
    readAt: "2026-08-07T00:00:00.000Z",
    timeZone: "UTC",
    sinceDay: "2026-08-01" as UsageDay,
    untilDay: "2026-08-31" as UsageDay,
    buckets,
    sources: sources.map((source) => ({
      fingerprint: {
        hostId: source.hostId,
        provider: source.provider,
        resolvedHomePath: source.homePath,
        volumeId: source.volumeId ?? `vol-${source.hostId}`,
        ...(source.physicalSourceId === undefined
          ? {}
          : { physicalSourceId: source.physicalSourceId }),
      },
      status: "ok" as const,
      scannedFiles: 1,
      skippedFiles: 0,
      malformedRecords: 0,
      distinctSessions: source.distinctSessions ?? 1,
      message: null,
    })),
    pricing: { status: "fresh", source: "litellm", fetchedAt: null, knownModels: 10 },
    scanDurationMs: 1,
  };
}

function environment(id: string, usageSummary: UsageSummary): EnvironmentUsage {
  return { environmentId: id as EnvironmentId, label: id, summary: usageSummary };
}

describe("mergeUsage", () => {
  it("distinguishes missing rates from zero savings across servers", () => {
    const reported = bucket({ costSource: "providerReported", cacheSavingsUsd: 0 });
    const costs = (...buckets: UsageBucket[]) =>
      mergeUsage(
        buckets.map((b, index) => {
          const hostId = String(index);
          return environment(
            hostId,
            summary([b], [{ provider: "claude", hostId, homePath: "/a" }]),
          );
        }),
        USAGE_CONTRACT_VERSION,
      ).costQuality;

    expect(costs(reported).cacheSavingsStatus).toBe("unavailable");
    expect(costs({ ...reported, pricedCachedInputTokens: 1000 })).toMatchObject({
      cacheSavingsUsd: 0,
      cacheSavingsStatus: "complete",
    });
    expect(costs(bucket(), { ...reported, pricedCachedInputTokens: 0 })).toMatchObject({
      cacheSavingsUsd: 2,
      cacheSavingsStatus: "partial",
    });

    const split = { input: 4, cacheRead: 1, cacheWrite: 1, output: 4 };
    expect(costs(bucket({ categoryCostUsd: split })).cacheSavingsStatus).toBe("complete");
    // An older server's mixed bucket: model-priced records split by category beside an unsplit charge.
    const mixed = bucket({ categoryCostUsd: { ...split, output: 1 } });
    expect(costs(mixed).cacheSavingsStatus).toBe("partial");
  });

  it("counts a shared transcript directory once", () => {
    const shared = { provider: "claude" as const, hostId: "mac", homePath: "/home/theo/.claude" };
    const merged = mergeUsage(
      [
        environment("env-a", summary([bucket()], [shared])),
        environment("env-b", summary([bucket()], [shared])),
      ],
      USAGE_CONTRACT_VERSION,
    );

    expect(merged.costUsd).toBe(10);
    expect(merged.records).toBe(5);
    expect(merged.sessions).toBe(1);
    expect(merged.duplicateSources).toHaveLength(1);
    expect(merged.contributingEnvironments).toEqual(["env-a"]);
  });

  it("drops only the duplicated provider, keeping the environment's other one", () => {
    const sharedClaude = {
      provider: "claude" as const,
      hostId: "mac",
      homePath: "/home/theo/.claude",
    };
    const merged = mergeUsage(
      [
        environment("env-a", summary([bucket()], [sharedClaude])),
        environment(
          "env-b",
          summary(
            [bucket(), bucket({ provider: "codex", model: "gpt-5.6-sol", costUsd: 4 })],
            [sharedClaude, { provider: "codex", hostId: "mac", homePath: "/home/theo/.codex" }],
          ),
        ),
      ],
      USAGE_CONTRACT_VERSION,
    );

    expect(merged.costUsd).toBe(14);
    expect(merged.providers.map((provider) => provider.provider).sort()).toEqual([
      "claude",
      "codex",
    ]);
    expect(merged.sessions).toBe(2);
    expect(
      Object.fromEntries(
        merged.providers.map((provider) => [provider.provider, provider.sessions]),
      ),
    ).toEqual({ claude: 1, codex: 1 });
  });

  it("counts overlapping provider roots once while keeping each environment's unique root", () => {
    const source = (homePath: string) => ({
      provider: "opencode" as const,
      hostId: "host",
      homePath,
    });
    const usage = (sourcePath: string, costUsd: number) =>
      bucket({ provider: "opencode", sourcePath, costUsd });
    const merged = mergeUsage(
      [
        environment(
          "env-a",
          summary([usage("/shared", 10), usage("/a", 2)], [source("/shared"), source("/a")]),
        ),
        environment(
          "env-b",
          summary([usage("/shared", 10), usage("/b", 3)], [source("/shared"), source("/b")]),
        ),
      ],
      USAGE_CONTRACT_VERSION,
    );
    expect(merged.costUsd).toBe(15);
    expect(merged.sessions).toBe(3);
  });

  it("uses the newest scan when environments share the same transcript directory", () => {
    const source = { provider: "claude" as const, hostId: "mac", homePath: "/home/theo/.claude" };
    const environments = [
      environment("env-a", summary([bucket({ costUsd: 4, records: 2 })], [source])),
      environment("env-b", {
        ...summary([bucket()], [source]),
        readAt: "2026-08-07T01:00:00.000Z",
      }),
    ];

    for (const ordered of [environments, environments.toReversed()]) {
      const merged = mergeUsage(ordered, USAGE_CONTRACT_VERSION);
      expect(merged.costUsd).toBe(10);
      expect(merged.records).toBe(5);
      expect(merged.sessions).toBe(1);
      expect(merged.contributingEnvironments).toEqual(["env-b"]);
      expect(merged.duplicateSources).toEqual(["env-a: /home/theo/.claude"]);
    }
  });

  it("prefers a complete scan over a newer partial scan of the same directory", () => {
    const source = { provider: "claude" as const, hostId: "mac", homePath: "/home/theo/.claude" };
    const incomplete = summary([bucket({ costUsd: 4, records: 2 })], [source]);
    const partial = environment("new", {
      ...incomplete,
      readAt: "2026-08-07T01:00:00.000Z",
      sources: incomplete.sources.map((entry) => ({ ...entry, status: "partial" as const })),
    });
    const complete = environment("old", summary([bucket()], [source]));

    for (const ordered of [
      [partial, complete],
      [complete, partial],
    ]) {
      const merged = mergeUsage(ordered, USAGE_CONTRACT_VERSION);
      expect(merged.costUsd).toBe(10);
      expect(merged.contributingEnvironments).toEqual(["old"]);
      expect(merged.duplicateSources).toEqual(["new: /home/theo/.claude"]);
    }
    expect(mergeUsage([partial], USAGE_CONTRACT_VERSION).costUsd).toBe(4);
  });

  it("keeps new cells from a later partial scan without recounting older cells", () => {
    const source = { provider: "claude" as const, hostId: "mac", homePath: "/home/theo/.claude" };
    const complete = environment(
      "old",
      summary([bucket()], [source], USAGE_MERGE_COMPATIBLE_SINCE),
    );
    const partialSummary = summary(
      [
        bucket({ sourcePath: source.homePath, costUsd: 4, records: 2 }),
        bucket({
          day: "2026-08-08" as UsageDay,
          sourcePath: source.homePath,
          costUsd: 3,
          records: 1,
        }),
      ],
      [{ ...source, distinctSessions: 2 }],
    );
    const partial = environment("new", {
      ...partialSummary,
      readAt: "2026-08-08T01:00:00.000Z",
      sources: partialSummary.sources.map((entry) => ({ ...entry, status: "partial" as const })),
    });

    for (const ordered of [
      [complete, partial],
      [partial, complete],
    ]) {
      const merged = mergeUsage(ordered, USAGE_CONTRACT_VERSION);
      expect(merged.costUsd).toBe(13);
      expect(merged.records).toBe(6);
      expect(merged.sessions).toBe(2);
      expect(merged.daily.map(({ day, costUsd }) => [day, costUsd])).toEqual([
        ["2026-08-07", 10],
        ["2026-08-08", 3],
      ]);
      expect(merged.contributingEnvironments).toEqual(
        ordered.map(({ environmentId }) => environmentId),
      );
      expect(merged.duplicateSources).toEqual(["new: /home/theo/.claude"]);
    }

    const filtered = environment("new", {
      ...partial.summary,
      modelFilter: { exclude: [{ model: "claude-fable-5" }] },
    });
    const merged = mergeUsage([complete, filtered], USAGE_CONTRACT_VERSION);
    expect(merged.costUsd).toBe(10);
    expect(merged.sessions).toBe(1);
  });

  it("identifies an environment reporting an older contract version", () => {
    const merged = mergeUsage(
      [
        environment(
          "env-a",
          summary([bucket()], [{ provider: "claude", hostId: "mac", homePath: "/a" }]),
        ),
        environment(
          "env-b",
          summary(
            [bucket()],
            [{ provider: "claude", hostId: "linux", homePath: "/b" }],
            USAGE_MERGE_COMPATIBLE_SINCE - 1,
          ),
        ),
      ],
      USAGE_CONTRACT_VERSION,
    );

    expect(merged.costUsd).toBe(10);
    expect(merged.contractMismatches).toEqual([
      {
        environmentId: "env-b",
        direction: "serverBehind",
        contractVersion: USAGE_MERGE_COMPATIBLE_SINCE - 1,
      },
    ]);
  });

  it("keeps known usage when newer providers and bucket variants cannot be decoded", () => {
    const known = summary([bucket()], [{ provider: "claude", hostId: "mac", homePath: "/a" }]);
    const decoded = decodeSummary({
      ...known,
      buckets: [
        ...known.buckets,
        { ...bucket(), provider: "future-provider", costUsd: 100 },
        { ...bucket(), costSource: "future-pricing", costUsd: 200 },
      ],
      sources: [
        ...known.sources,
        {
          ...known.sources[0],
          fingerprint: {
            ...known.sources[0]?.fingerprint,
            provider: "future-provider",
          },
        },
      ],
    });
    expect(decoded).toEqual(known);
    const merged = mergeUsage([environment("env-a", decoded)], USAGE_CONTRACT_VERSION);
    expect(merged.costUsd).toBe(10);
    expect(merged.totalTokens).toBe(1160);
    expect(merged.contractMismatches).toEqual([]);
  });

  it("keeps two machines apart when hostname and home path collide", () => {
    const shape = { provider: "claude" as const, hostId: "mac", homePath: "/Users/theo/.claude" };
    const merged = mergeUsage(
      [
        environment("env-a", summary([bucket()], [{ ...shape, volumeId: "16777220:1234" }])),
        environment("env-b", summary([bucket()], [{ ...shape, volumeId: "16777221:9999" }])),
      ],
      USAGE_CONTRACT_VERSION,
    );

    expect(merged.costUsd).toBe(20);
    expect(merged.duplicateSources).toHaveLength(0);
  });

  describe("one directory seen from both sides of a Windows and WSL boundary", () => {
    // Fingerprints the reporter captured for one NTFS directory, read natively by
    // Windows and through the drvfs mount by WSL. Path and dev:ino both differ.
    const physicalSourceId = "physical-claude-projects";
    const windows = {
      provider: "claude" as const,
      hostId: "MainPC",
      homePath: "C:\\Users\\user\\.claude\\projects",
      volumeId: "1280555009:3659174697951285",
      physicalSourceId,
      distinctSessions: 142,
    };
    const wsl = {
      provider: "claude" as const,
      hostId: "MainPC",
      homePath: "/mnt/c/Users/user/.claude/projects",
      volumeId: "112:3659174697951287",
      physicalSourceId,
      distinctSessions: 142,
    };

    it("counts it once, whichever scan is newer", () => {
      const environments = [
        environment(
          "windows",
          summary([bucket({ sourcePath: windows.homePath, records: 22433 })], [windows]),
        ),
        environment("wsl", {
          ...summary([bucket({ sourcePath: wsl.homePath, records: 22432 })], [wsl]),
          readAt: "2026-08-07T00:05:00.000Z",
        }),
      ];

      for (const ordered of [environments, environments.toReversed()]) {
        const merged = mergeUsage(ordered, USAGE_CONTRACT_VERSION);
        expect(merged.sessions).toBe(142);
        expect(merged.records).toBe(22432);
        expect(merged.costUsd).toBe(10);
        expect(merged.contributingEnvironments).toEqual(["wsl"]);
        expect(merged.duplicateSources).toEqual([`windows: ${windows.homePath}`]);
      }
    });
  });

  describe("Antigravity effort and routing variant grouping", () => {
    it("canonicalizes Antigravity Gemini and Claude variants while preserving distinct models", () => {
      expect(canonicalAntigravityUsageModel("gemini-4-neon")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-h")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-b")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-high")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-xhigh")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-extra-high")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-control")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-control-high")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-pro-orchestrator-neon")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-3-flash-agent")).toBe("gemini-3.5-flash");
      expect(canonicalAntigravityUsageModel("gemini-3-flash-high")).toBe("gemini-3-flash-preview");
      expect(canonicalAntigravityUsageModel("gemini-2.5-flash-lite")).toBe("gemini-2.5-flash-lite");
      expect(canonicalAntigravityUsageModel("claude-opus-5-5-high")).toBe("claude-opus-5-5");
      expect(canonicalAntigravityUsageModel("claude-opus-5-5-thinking-high")).toBe(
        "claude-opus-5-5",
      );
      expect(canonicalAntigravityUsageModel("claude-opus-5-5-(thinking)-high")).toBe(
        "claude-opus-5-5",
      );
      expect(canonicalAntigravityUsageModel("claude-opus-5-5(thinking)")).toBe("claude-opus-5-5");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-()")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-n")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("gemini-4-neon-r")).toBe("gemini-4-neon");
      expect(canonicalAntigravityUsageModel("glm-4.7-h")).toBe("glm-4.7-h");
      expect(canonicalAntigravityUsageModel("command-r")).toBe("command-r");
      expect(canonicalAntigravityUsageModel("()")).toBe("()");
      expect(canonicalAntigravityUsageModel("---")).toBe("---");
    });

    it("preserves server-aliased Antigravity targets when antigravityModelsCanonical is true", () => {
      const merged = mergeUsage(
        [
          environment("env-a", {
            ...summary(
              [bucket({ provider: "antigravity", model: "my-custom-high", costUsd: 42 })],
              [{ provider: "antigravity", hostId: "a", homePath: "/agy" }],
            ),
            antigravityModelsCanonical: true,
          }),
        ],
        USAGE_CONTRACT_VERSION,
      );

      expect(
        merged.models.map(({ provider, model, costUsd }) => ({ provider, model, costUsd })),
      ).toEqual([{ provider: "antigravity", model: "my-custom-high", costUsd: 42 }]);
    });

    it("adds up an open model served at several context sizes, and keeps other makers' apart", () => {
      const claude = { provider: "claude", model: "claude-opus-5-5[1m]", costUsd: 4 } as const;
      const merged = mergeUsage(
        [
          environment(
            "env-a",
            summary(
              [
                bucket({ provider: "opencode", model: "mistral-5-nano", costUsd: 1 }),
                bucket({ provider: "opencode", model: "mistral-5-nano-256k", costUsd: 2 }),
                bucket(claude),
              ],
              [
                { provider: "opencode", hostId: "a", homePath: "/opencode" },
                { provider: "claude", hostId: "a", homePath: "/claude" },
              ],
            ),
          ),
        ],
        USAGE_CONTRACT_VERSION,
      );

      expect(
        merged.models.map(({ provider, model, costUsd }) => ({ provider, model, costUsd })),
      ).toEqual([claude, { provider: "opencode", model: "mistral-5-nano", costUsd: 3 }]);
    });

    it("keeps a context size that only a newer partial scan has", () => {
      const source = { provider: "opencode", hostId: "a", homePath: "/opencode" } as const;
      const scan = (readAt: string, status: "ok" | "partial", models: readonly string[]) => {
        const base = summary(
          models.map((model) => bucket({ provider: "opencode", model, costUsd: 1 })),
          [source],
        );
        return {
          ...base,
          readAt,
          sources: base.sources.map((entry) => ({ ...entry, status })),
        };
      };
      const merged = mergeUsage(
        [
          environment("full", scan("2026-08-07T00:00:00.000Z", "ok", ["mistral-5-nano"])),
          environment(
            "partial",
            scan("2026-08-07T01:00:00.000Z", "partial", ["mistral-5-nano", "mistral-5-nano-256k"]),
          ),
        ],
        USAGE_CONTRACT_VERSION,
      );
      expect(merged.models.map(({ model, costUsd }) => ({ model, costUsd }))).toEqual([
        { model: "mistral-5-nano", costUsd: 2 },
      ]);
    });

    it("condenses Antigravity variants under their base model and keeps Antigravity Claude separate from Claude Code", () => {
      const merged = mergeUsage(
        [
          environment(
            "env-a",
            summary(
              [
                bucket({ provider: "antigravity", model: "gemini-4-neon", costUsd: 100 }),
                bucket({ provider: "antigravity", model: "gemini-4-neon-control", costUsd: 20 }),
                bucket({ provider: "antigravity", model: "gemini-4-neon-h", costUsd: 2 }),
                bucket({ provider: "antigravity", model: "gemini-4-neon-high", costUsd: 1 }),
                bucket({ provider: "antigravity", model: "claude-opus-5-5", costUsd: 5 }),
                bucket({ provider: "antigravity", model: "claude-opus-5-5-high", costUsd: 18 }),
                bucket({ provider: "claude", model: "claude-opus-5-5", costUsd: 500 }),
              ],
              [
                { provider: "antigravity", hostId: "a", homePath: "/agy" },
                { provider: "claude", hostId: "a", homePath: "/claude" },
              ],
            ),
          ),
        ],
        USAGE_CONTRACT_VERSION,
      );

      expect(
        merged.models.map(({ provider, model, costUsd }) => ({ provider, model, costUsd })),
      ).toEqual([
        { provider: "claude", model: "claude-opus-5-5", costUsd: 500 },
        { provider: "antigravity", model: "gemini-4-neon", costUsd: 123 },
        { provider: "antigravity", model: "claude-opus-5-5", costUsd: 23 },
      ]);
    });

    it("dedupes overlapping canonical cells across mixed-version scans while keeping multi-variant cells on unowned days", () => {
      const source = { provider: "antigravity" as const, hostId: "box", homePath: "/agy" };
      const owner: UsageSummary = {
        ...summary(
          [
            bucket({
              day: "2026-08-07" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon",
              costUsd: 10,
            }),
          ],
          [source],
        ),
        antigravityModelsCanonical: true,
      };
      const newerPartial: UsageSummary = {
        ...summary(
          [
            // Overlaps owner's canonical 2026-08-07 cell -> must not double-count.
            bucket({
              day: "2026-08-07" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon-high",
              costUsd: 4,
            }),
            // Two uncondensed variants from one older partial scan on an unowned day -> keep both.
            bucket({
              day: "2026-08-08" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon",
              costUsd: 7,
            }),
            bucket({
              day: "2026-08-08" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon-high",
              costUsd: 3,
            }),
          ],
          [source],
        ),
        readAt: "2026-08-08T01:00:00.000Z",
        sources: [
          {
            ...owner.sources[0]!,
            status: "partial",
          },
        ],
      };

      const merged = mergeUsage(
        [environment("upgraded", owner), environment("older", newerPartial)],
        USAGE_CONTRACT_VERSION,
      );

      expect(merged.costUsd).toBe(20);
      expect(merged.models).toHaveLength(1);
      expect(merged.models[0]).toMatchObject({
        provider: "antigravity",
        model: "gemini-4-neon",
        costUsd: 20,
      });

      // Reverse mixed-version direction: older ok owner + upgraded newer partial.
      const olderOwner = summary(
        [
          bucket({
            day: "2026-08-07" as UsageDay,
            provider: "antigravity",
            model: "gemini-4-neon-high",
            costUsd: 10,
          }),
        ],
        [source],
      );
      const upgradedPartial: UsageSummary = {
        ...summary(
          [
            bucket({
              day: "2026-08-07" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon",
              costUsd: 10,
            }),
            bucket({
              day: "2026-08-08" as UsageDay,
              provider: "antigravity",
              model: "gemini-4-neon",
              costUsd: 6,
            }),
          ],
          [source],
        ),
        readAt: "2026-08-08T01:00:00.000Z",
        antigravityModelsCanonical: true,
        sources: [
          {
            ...olderOwner.sources[0]!,
            status: "partial",
          },
        ],
      };
      const reverseMerged = mergeUsage(
        [environment("older", olderOwner), environment("upgraded", upgradedPartial)],
        USAGE_CONTRACT_VERSION,
      );
      expect(reverseMerged.costUsd).toBe(16);
      expect(reverseMerged.models).toHaveLength(1);
      expect(reverseMerged.models[0]).toMatchObject({
        provider: "antigravity",
        model: "gemini-4-neon",
        costUsd: 16,
      });
    });
  });
});

import { describe, expect, it, vi } from "@effect/vitest";

import {
  makeUsageDayFormatter,
  preAggregateFileRecords,
  resolveModelAliases,
  UsageAggregator,
} from "./usageAggregation.ts";
import { parseRateTable, type RateTable } from "./usagePricing.ts";
import type { UsageRecord } from "@noli/provider-core/server/usage";

const rates: RateTable = new Map([
  [
    "claude-fable-5",
    {
      inputCostPerToken: 1e-5,
      outputCostPerToken: 5e-5,
      cacheReadCostPerToken: 1e-6,
      cacheCreationCostPerToken: 1.25e-5,
      cacheCreation1hCostPerToken: 2e-5,
      fast: {
        inputCostPerToken: 2e-5,
        outputCostPerToken: 1e-4,
        cacheReadCostPerToken: 2e-6,
        cacheCreationCostPerToken: 2.5e-5,
        cacheCreation1hCostPerToken: 4e-5,
      },
      ultrafast: null,
      contextTiers: [],
    },
  ],
]);

function record(overrides: Partial<UsageRecord> = {}): UsageRecord {
  return {
    provider: "claude",
    timestampMs: Date.parse("2026-08-07T04:05:13.944Z"),
    model: "claude-fable-5",
    sessionId: "session-a",
    totals: {
      uncachedInputTokens: 100,
      cachedInputTokens: 1000,
      cacheCreationTokens: 10,
      outputTokens: 50,
      reasoningTokens: 0,
    },
    reportedCostUsd: null,
    speed: "standard",
    dedupeKey: null,
    ...overrides,
  };
}

function aggregate(
  records: readonly UsageRecord[],
  timeZone = "UTC",
  resolution: "day" | "hour" = "day",
) {
  const hourlyBounds =
    resolution === "hour"
      ? {
          sinceTimeMs: Date.parse("2026-08-06T04:37:00.000Z"),
          untilTimeMs: Date.parse("2026-08-07T04:37:00.000Z"),
        }
      : {};
  const aggregator = new UsageAggregator({
    timeZone,
    sinceDay: "2026-08-01",
    untilDay: "2026-08-31",
    resolution,
    ...hourlyBounds,
    rates,
  });
  for (const item of records) aggregator.add(item);
  return aggregator.finish();
}

describe("UsageAggregator", () => {
  it("splits a bucket's cost by category and speed", () => {
    const [bucket] = aggregate([record(), record({ speed: "fast" })]).buckets;

    expect(bucket).toMatchObject({
      costUsd: expect.closeTo(0.016875),
      categoryCostUsd: {
        input: expect.closeTo(0.003),
        cacheRead: expect.closeTo(0.003),
        cacheWrite: expect.closeTo(0.000375),
        output: expect.closeTo(0.0075),
      },
      fastCostUsd: expect.closeTo(0.01125),
      speedPremiumUsd: expect.closeTo(0.005625),
    });
    expect(bucket).not.toHaveProperty("ultrafastCostUsd");
  });

  it("merges partial copies of a key by channel maximum in the first copy's bucket", () => {
    const zeroTotals = {
      uncachedInputTokens: 0,
      cachedInputTokens: 0,
      cacheCreationTokens: 0,
      outputTokens: 0,
      reasoningTokens: 0,
    };
    const partial = record({
      dedupeKey: "msg_1:",
      speed: "fast",
      reportedCostUsd: 1,
      totals: { ...record().totals, cachedInputTokens: 1200, outputTokens: 3, reasoningTokens: 5 },
    });
    const complete = record({
      dedupeKey: "msg_1:",
      model: "claude-fable-5[1m]",
      timestampMs: Date.parse("2026-08-08T12:00:00Z"),
      sessionId: "session-fork",
      reportedCostUsd: 2,
      totals: {
        uncachedInputTokens: 2,
        cachedInputTokens: 1000,
        cacheCreationTokens: 40,
        outputTokens: 264,
        reasoningTokens: 135,
      },
    });
    const zero = { ...partial, totals: zeroTotals, reportedCostUsd: null };
    const merged = {
      reportedCostUsd: 2,
      totals: { ...complete.totals, uncachedInputTokens: 100, cachedInputTokens: 1200 },
    };

    for (const copies of [
      [zero, partial, complete, complete],
      [complete, partial, zero, zero],
    ]) {
      const aggregator = new UsageAggregator({
        timeZone: "UTC",
        sinceDay: "2026-08-01",
        untilDay: "2026-08-31",
        rates,
      });
      copies.forEach((copy, index) => aggregator.add(copy, `${index}.jsonl`));
      const result = aggregator.finish();
      const expected = aggregate([{ ...copies[0]!, ...merged }]).buckets[0];

      expect(result.buckets).toEqual([{ ...expected, sourcePath: "0.jsonl" }]);
    }
  });

  it("buckets by the day in the requested time zone", () => {
    const utc = aggregate([record()], "UTC");
    const losAngeles = aggregate([record()], "America/Los_Angeles");

    expect(utc.buckets[0]?.day).toBe("2026-08-07");
    expect(losAngeles.buckets[0]?.day).toBe("2026-08-06");
  });

  it("splits an hourly request into fixed buckets anchored to its exact start", () => {
    const result = aggregate(
      [
        record({ timestampMs: Date.parse("2026-08-07T02:40:13.944Z") }),
        record({ timestampMs: Date.parse("2026-08-07T03:40:13.944Z") }),
      ],
      "America/Los_Angeles",
      "hour",
    );

    expect(result.buckets.map((bucket) => [bucket.day, bucket.hourStart])).toEqual([
      ["2026-08-06", "2026-08-07T02:37:00.000Z"],
      ["2026-08-06", "2026-08-07T03:37:00.000Z"],
    ]);
  });

  it("keeps reported costs separate from cache savings coverage without a model rate", () => {
    const result = aggregate([record({ model: "kimi-k3" })]);

    expect(result.buckets[0]?.costUsd).toBe(0);
    expect(result.buckets[0]?.costSource).toBe("unpriced");
    expect(result.buckets[0]?.unpricedRecords).toBe(1);
    expect(result.buckets[0]?.totals.outputTokens).toBe(50);

    const reported = record({ model: "kimi-k3", reportedCostUsd: 2 });
    const rows = [reported, { ...reported, rateModel: "claude-fable-5" }];
    const options = { timeZone: "UTC", rates, sinceDay: "2026-08-01", untilDay: "2026-08-31" };
    const cached = new UsageAggregator(options);
    for (const entry of preAggregateFileRecords(rows, options).buckets) {
      cached.addPreAggregated(entry);
    }
    const direct = aggregate(rows).buckets;
    expect(cached.finish().buckets).toEqual(direct);
    expect(direct[0]).toMatchObject({
      costUsd: 4,
      unpricedRecords: 0,
      pricedCachedInputTokens: 1000,
      cacheSavingsUsd: expect.closeTo(0.009),
    });
  });

  it("folds a mapped model into its target and prices it there", () => {
    const aggregator = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates,
      modelAliases: resolveModelAliases({ "example-preview": "claude-fable-5" }),
      rateModel: () => "claude-fable",
    });
    aggregator.add(record());
    aggregator.add(record({ model: "example-preview", rateModel: "example-preview-high" }));
    const result = aggregator.finish();

    expect(result.buckets).toHaveLength(1);
    expect(result.buckets[0]?.model).toBe("claude-fable-5");
    expect(result.buckets[0]?.records).toBe(2);
    expect(result.buckets[0]?.costUsd).toBeCloseTo(0.00925, 9);
    expect(result.buckets[0]?.unpricedRecords).toBe(0);
  });

  it("maps an open model's context sizes with the model", () => {
    const { buckets } = preAggregateFileRecords([record({ model: "mistral-5-nano-256k" })], {
      rates,
      timeZone: "UTC",
      modelAliases: resolveModelAliases({ "mistral-5-nano": "claude-fable-5" }),
    });
    expect(buckets.map((b) => b.model)).toEqual(["claude-fable-5"]);
  });

  it("keeps sessions when a file switches model and then returns", () => {
    const rows = [
      record(),
      record({ sessionId: "s2" }),
      record({ model: "other" }),
      record({ sessionId: "s3" }),
    ];
    const { buckets } = preAggregateFileRecords(rows, { rates, timeZone: "UTC" });
    expect(buckets.map((b) => [b.model, b.records, b.sessionIds])).toEqual([
      ["claude-fable-5", 3, ["session-a", "s2", "s3"]],
      ["other", 1, ["session-a"]],
    ]);
  });

  it("groups Antigravity variants under their base model while keeping raw filters, overrides and aliases working", () => {
    const agyRates = parseRateTable({
      "gemini-4-neon": { input_cost_per_token: 2e-6, output_cost_per_token: 12e-6 },
      "claude-opus-5-5": { input_cost_per_token: 5e-6, output_cost_per_token: 25e-6 },
    });
    const agyRecord = (model: string, rateModel?: string) =>
      record({
        provider: "antigravity",
        model,
        ...(rateModel === undefined ? {} : { rateModel }),
        totals: {
          uncachedInputTokens: 1_000,
          cachedInputTokens: 0,
          cacheCreationTokens: 0,
          outputTokens: 0,
          reasoningTokens: 0,
        },
      });
    const baseOverrides = parseRateTable({
      // Exact variant override takes precedence over canonical base override.
      "gemini-4-neon-high": { input_cost_per_token: 10e-6, output_cost_per_token: 10e-6 },
      "gemini-4-neon": { input_cost_per_token: 4e-6, output_cost_per_token: 4e-6 },
    });
    const rows = [
      agyRecord("gemini-4-neon"),
      agyRecord("gemini-4-neon-h", "gemini-4-neon"),
      agyRecord("gemini-4-neon-high", "gemini-4-neon"),
      agyRecord("gemini-4-neon-control", "gemini-4-neon"),
      agyRecord("claude-opus-5-5-high", "claude-opus-5-5"),
    ];

    const grouped = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      priceOverrides: baseOverrides,
    });
    for (const row of rows) grouped.add(row);
    const groupedBuckets = grouped.finish().buckets;
    // Direct aggregation and pre-aggregation produce identical grouped buckets and override pricing.
    const preAggregated = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      priceOverrides: baseOverrides,
    });
    for (const entry of preAggregateFileRecords(rows, {
      timeZone: "UTC",
      rates: agyRates,
      priceOverrides: baseOverrides,
    }).buckets) {
      preAggregated.addPreAggregated(entry);
    }
    expect(preAggregated.finish().buckets).toEqual(groupedBuckets);
    expect(groupedBuckets.map((b) => [b.provider, b.model, b.records])).toEqual([
      ["antigravity", "claude-opus-5-5", 1],
      ["antigravity", "gemini-4-neon", 4],
    ]);
    // base (4e-3) + -h (4e-3) + -high exact override (10e-3) + -control (4e-3) = 22e-3.
    const neonBucket = groupedBuckets.find((b) => b.model === "gemini-4-neon");
    expect(neonBucket?.costUsd).toBeCloseTo(22e-3, 12);

    // Non-Antigravity providers with `rateModel` (e.g. Pi) do not inherit canonical overrides.
    const piOverrides = parseRateTable({
      "claude-opus-5-5": { input_cost_per_token: 99e-6, output_cost_per_token: 99e-6 },
    });
    const piAgg = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      priceOverrides: piOverrides,
    });
    piAgg.add(
      record({
        provider: "pi",
        model: "anthropic/claude-opus-5-5",
        rateModel: "claude-opus-5-5",
        reportedCostUsd: 1.25,
      }),
    );
    const piBucket = piAgg.finish().buckets[0];
    expect(piBucket?.costUsd).toBeCloseTo(1.25, 12);
    expect(piBucket?.costSource).toBe("providerReported");

    // modelFilter still matches original raw variant IDs (both include and exclude).
    const included = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      modelFilter: { include: [{ provider: "antigravity", model: "gemini-4-neon-high" }] },
    });
    for (const row of rows) included.add(row);
    expect(included.finish().buckets.map((b) => [b.model, b.records])).toEqual([
      ["gemini-4-neon", 1],
    ]);

    const excluded = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      modelFilter: { exclude: [{ provider: "antigravity", model: "gemini-4-neon-high" }] },
    });
    for (const row of rows) excluded.add(row);
    expect(excluded.finish().buckets.map((b) => [b.model, b.records])).toEqual([
      ["claude-opus-5-5", 1],
      ["gemini-4-neon", 3],
    ]);

    // Saved raw-variant aliases take precedence over canonical aliases; canonical aliases apply to remaining variants.
    const aliased = new UsageAggregator({
      timeZone: "UTC",
      sinceDay: "2026-08-01",
      untilDay: "2026-08-31",
      rates: agyRates,
      modelAliases: resolveModelAliases({
        "gemini-4-neon-high": "custom-neon-high",
        "gemini-4-neon": "team-neon",
      }),
    });
    for (const row of rows) aliased.add(row);
    expect(aliased.finish().buckets.map((b) => [b.model, b.records])).toEqual([
      ["claude-opus-5-5", 1],
      ["custom-neon-high", 1],
      ["team-neon", 3],
    ]);
  });
});

describe("makeUsageDayFormatter", () => {
  it("reuses Intl results across a non-UTC day", () => {
    const dayStart = Date.UTC(2026, 9, 14);
    const timestamps = Array.from({ length: 96 }, (_, i) => dayStart + i * 15 * 60 * 1000 + 1000);
    const toDay = makeUsageDayFormatter("America/New_York");
    using format = vi.spyOn(Intl.DateTimeFormat.prototype, "formatToParts");
    const labels = timestamps.map(toDay);
    expect(new Set(labels)).toEqual(new Set(["2026-10-13", "2026-10-14"]));
    expect(format.mock.calls.length).toBeGreaterThan(0);
    expect(format.mock.calls.length).toBeLessThanOrEqual(8);
  });

  it("keeps exact labels when a clock rollback crosses back over midnight", () => {
    // St. John's fell back from 00:01 to 23:01 on 2010-11-07, re-entering November 6.
    const toDay = makeUsageDayFormatter("America/St_Johns");
    expect(toDay(Date.parse("2010-11-07T02:35:00Z"))).toBe("2010-11-06");
    expect(toDay(Date.parse("2010-11-07T02:00:00Z"))).toBe("2010-11-06");
    expect(toDay(Date.parse("2010-11-07T02:30:30Z"))).toBe("2010-11-07");
  });
});

it("counts a forked session's shared usage once, as Noli's when it ran either fork", () => {
  const aggregator = new UsageAggregator({
    timeZone: "UTC",
    sinceDay: "2026-08-01",
    untilDay: "2026-08-31",
    rates,
    noliSessions: new Set(["noli-fork"]),
  });
  aggregator.add(record({ sessionId: "original", dedupeKey: "shared" }));
  aggregator.add(record({ sessionId: "noli-fork", dedupeKey: "shared" }));
  aggregator.add(record({ sessionId: "elsewhere", dedupeKey: "own" }));
  const [bucket] = aggregator.finish().buckets;
  expect(bucket?.records).toBe(2);
  expect(bucket?.noliCostUsd).toBeCloseTo(bucket!.costUsd / 2);
});

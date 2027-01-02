import { MACHINE_ICONS } from "@noli/contracts/machineIcons";
import { describe, expect, it } from "vite-plus/test";

import {
  BRAILLE_CELL,
  BRAILLE_DOTS,
  BRAILLE_PAIR_CELL,
  BRAILLE_PAIR_UNLIT_DOTS,
  ICON_DOT_RADIUS,
  brailleDots,
  brailleFrameSvg,
  brailleMultiCellDots,
  brailleSvg,
} from "./braille.ts";
import {
  EFFORT_FILL,
  EFFORT_RAINBOW_COLORS,
  EFFORT_RAINBOW_CYCLE,
  EFFORT_RAINBOW_STOPS,
  EFFORT_SPARKLES,
  EFFORT_TWINKLE,
  effortRankForLevels,
  effortRankForName,
} from "./effort.ts";
import {
  IDLE_PAIR,
  RUN_IN_GLYPHS,
  STATUS_GLYPHS,
  TOOL_GLYPHS,
  WALL_OPEN,
  WALL_OPEN_MS,
  WALL_OPEN_STEPS,
} from "./glyphs.ts";
import { cloudsGlyphs } from "./machineGlyphs/clouds.ts";
import { funGlyphs } from "./machineGlyphs/fun.ts";
import { hardwareGlyphs } from "./machineGlyphs/hardware.ts";
import { linuxGlyphs } from "./machineGlyphs/linux.ts";
import { makersGlyphs } from "./machineGlyphs/makers.ts";
import { mobileGlyphs } from "./machineGlyphs/mobile.ts";
import { rolesGlyphs } from "./machineGlyphs/roles.ts";
import { systemsGlyphs } from "./machineGlyphs/systems.ts";
import { virtualGlyphs } from "./machineGlyphs/virtual.ts";
import {
  EFFORT_METER_PATTERNS,
  diffStatSplit,
  effortMeterStep,
  meterLitColumns,
  meterMarkColumn,
  meterShareColumns,
  sparklineBucket,
  sparklineColumnCount,
  sparklineLevels,
  sparklinePeriods,
} from "./meter.ts";
import { SPINNER_FRAMES, SPINNER_FRAME_MS, TRAIL_PATH } from "./spinner.ts";
import { svgMarkup, type SvgNode } from "./svg.ts";
import { TASK_GLYPH_FRAMES, TASK_GLYPH_FRAME_MS } from "./taskGlyph.ts";

const slot = (dot: number) => BRAILLE_DOTS.findIndex((entry) => entry.dot === dot);

describe("svg markup", () => {
  it("writes attributes in data order, self-closes empty elements and nests children", () => {
    const node: SvgNode = {
      tag: "g",
      attrs: { fill: "none", d: "M0 0" },
      children: [
        { tag: "circle", attrs: { r: ".7" } },
        { tag: "g", attrs: {}, children: [] },
      ],
    };
    expect(svgMarkup(node)).toBe('<g fill="none" d="M0 0"><circle r=".7"/><g/></g>');
  });

  it("escapes attribute text so data cannot break out of the attribute", () => {
    expect(svgMarkup({ tag: "circle", attrs: { d: 'a"b<c&d' } })).toBe(
      '<circle d="a&quot;b&lt;c&amp;d"/>',
    );
  });
});

describe("braille cell", () => {
  it("lays dots 1-3 and 7 down the left column and 4-6 and 8 down the right", () => {
    expect(BRAILLE_DOTS.map(({ dot, cx, cy, r }) => [dot, cx, cy, r])).toEqual([
      [1, 2.5, 3, 1.35],
      [2, 2.5, 7, 1.35],
      [3, 2.5, 11, 1.35],
      [7, 2.5, 15, 1.35],
      [4, 7.5, 3, 1.35],
      [5, 7.5, 7, 1.35],
      [6, 7.5, 11, 1.35],
      [8, 7.5, 15, 1.35],
    ]);
    for (const { cx, cy, r } of BRAILLE_DOTS) {
      expect(cx - r).toBeGreaterThanOrEqual(0);
      expect(cx + r).toBeLessThanOrEqual(BRAILLE_CELL.width);
      expect(cy - r).toBeGreaterThanOrEqual(0);
      expect(cy + r).toBeLessThanOrEqual(BRAILLE_CELL.height);
    }
  });

  it("decodes the raised dots of a pattern and rejects anything else", () => {
    expect(brailleDots("⠋").map((dot) => dot.dot)).toEqual([1, 2, 4]);
    expect(brailleDots("⣿")).toEqual([...BRAILLE_DOTS]);
    expect(brailleDots("⠀")).toEqual([]);
    expect(() => brailleDots("a")).toThrow(RangeError);
    expect(() => brailleDots("⠋⠙")).toThrow(RangeError);
    expect(() => brailleDots("")).toThrow(RangeError);
  });

  it("draws a pattern as a standalone svg", () => {
    expect(svgMarkup(brailleSvg("⠉"))).toBe(
      '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 18"><circle cx="2.5" cy="3" r="1.35"/><circle cx="7.5" cy="3" r="1.35"/></svg>',
    );
  });
});

describe("spinner", () => {
  it("walks a head and two fading dots clockwise round the cell's eight dots in 800ms", () => {
    expect(new Set(TRAIL_PATH).size).toBe(8);
    expect(SPINNER_FRAMES).toHaveLength(8);
    expect(SPINNER_FRAMES[0]).toEqual([
      { dot: 1, opacity: 1 },
      { dot: 2, opacity: 0.55 },
      { dot: 3, opacity: 0.22 },
    ]);
    expect(SPINNER_FRAMES.map((frame) => frame[0]!.dot)).toEqual([...TRAIL_PATH]);
    // Each step moves the head to a dot beside the last one, round the outside of the cell.
    for (const [index, dot] of TRAIL_PATH.entries()) {
      const next = TRAIL_PATH[(index + 1) % TRAIL_PATH.length]!;
      const [a, b] = [BRAILLE_DOTS[slot(dot)]!, BRAILLE_DOTS[slot(next)]!];
      expect(Math.abs(a.cx - b.cx) + Math.abs(a.cy - b.cy)).toBeLessThanOrEqual(5);
    }
    expect(SPINNER_FRAMES.length * SPINNER_FRAME_MS).toBe(800);
  });

  it("writes per-dot alpha only for the dimmed trail", () => {
    expect(svgMarkup(brailleFrameSvg(SPINNER_FRAMES[0]!))).toBe(
      '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 10 18"><circle cx="2.5" cy="3" r="1.35"/><circle cx="2.5" cy="7" r="1.35" fill-opacity="0.55"/><circle cx="2.5" cy="11" r="1.35" fill-opacity="0.22"/></svg>',
    );
  });
});

describe("status glyphs", () => {
  it("gives every status a distinct shape that no tool letter repeats", () => {
    const { snoozed: _sameShapeDimmed, ...distinct } = STATUS_GLYPHS;
    const shapes = Object.values(distinct);
    expect(new Set(shapes).size).toBe(shapes.length);
    for (const letter of Object.values(TOOL_GLYPHS)) expect(shapes).not.toContain(letter);
    for (const pattern of [...shapes, ...Object.values(TOOL_GLYPHS)]) brailleDots(pattern);
  });

  it("rests on the wordmark's trail pair, the far dot smaller and dimmer", () => {
    expect(IDLE_PAIR.map(({ dot }) => dot)).toEqual([2, 5]);
    const [far, near] = IDLE_PAIR;
    expect(far!.scale).toBeLessThan(near!.scale);
    expect(far!.opacity).toBeLessThan(near!.opacity);
  });

  it("draws icon dots large enough to read but clear of their neighbours", () => {
    const rowGap = BRAILLE_CELL.rows[1] - BRAILLE_CELL.rows[0];
    expect(ICON_DOT_RADIUS).toBeGreaterThan(BRAILLE_CELL.radius);
    expect(ICON_DOT_RADIUS * 2).toBeLessThan(rowGap);
  });
});

describe("run-in glyphs", () => {
  it("decodes every two-cell run-in glyph in slot order with unique cell-dot keys", () => {
    const dotsByCell = (pattern: string) => {
      const dots = brailleMultiCellDots(pattern);
      const keys = dots.map(({ cell, dot }) => `${cell}:${dot}`);
      expect(new Set(keys).size).toBe(keys.length);
      return [
        dots.filter(({ cell }) => cell === 0).map(({ dot }) => dot),
        dots.filter(({ cell }) => cell === 1).map(({ dot }) => dot),
      ];
    };

    expect(dotsByCell(RUN_IN_GLYPHS.container)).toEqual([
      [1, 2, 3, 7, 4, 8],
      [1, 7, 4, 5, 6, 8],
    ]);
    expect(dotsByCell(RUN_IN_GLYPHS.host)).toEqual([
      [1, 2, 3, 7, 4, 8],
      [1, 7, 4, 8],
    ]);
    expect(dotsByCell(RUN_IN_GLYPHS.needsRebuild)).toEqual([
      [1, 2, 3, 7, 4],
      [7, 4, 5, 6, 8],
    ]);
    expect(() => brailleMultiCellDots("")).toThrow(RangeError);
    expect(() => brailleMultiCellDots("⣏a")).toThrow(RangeError);
  });

  it("keeps all run-in shapes distinct and free of single-cell collisions", () => {
    const patterns = Object.values(RUN_IN_GLYPHS);
    expect(new Set(patterns).size).toBe(patterns.length);
    const singleCellVocabulary = new Set<string>([
      ...Object.values(STATUS_GLYPHS),
      ...Object.values(TOOL_GLYPHS),
    ]);
    for (const pattern of patterns) {
      const cells = [...pattern];
      expect(cells).toHaveLength(BRAILLE_PAIR_CELL.cells);
      for (const cell of cells) {
        expect(singleCellVocabulary.has(cell)).toBe(false);
      }
    }
  });

  it("keeps every dot inside the 20×18 pair cell with positive clearance at ICON_DOT_RADIUS", () => {
    const r = ICON_DOT_RADIUS;
    const allSets = [
      BRAILLE_PAIR_UNLIT_DOTS,
      ...Object.values(RUN_IN_GLYPHS).map((pattern) => brailleMultiCellDots(pattern)),
    ];
    for (const dots of allSets) {
      for (const { cx, cy } of dots) {
        expect(cx - r).toBeGreaterThan(0);
        expect(cx + r).toBeLessThan(BRAILLE_PAIR_CELL.width);
        expect(cy - r).toBeGreaterThan(0);
        expect(cy + r).toBeLessThan(BRAILLE_PAIR_CELL.height);
      }
      for (let i = 0; i < dots.length; i += 1) {
        for (let j = i + 1; j < dots.length; j += 1) {
          const a = dots[i]!;
          const b = dots[j]!;
          const dist = Math.hypot(a.cx - b.cx, a.cy - b.cy);
          expect(dist).toBeGreaterThan(r * 2);
        }
      }
    }
  });

  it("pins the one-shot wall bridge opening timing", () => {
    expect(WALL_OPEN).toEqual({ durationMs: 240, steps: 3 });
    expect(WALL_OPEN_MS).toBe(240);
    expect(WALL_OPEN_STEPS).toBe(3);
  });
});

describe("task glyph", () => {
  it("decodes to the equalizer table in cell slot order", () => {
    expect(
      TASK_GLYPH_FRAMES.map((frame) => brailleDots(frame).map((dot) => slot(dot.dot))),
    ).toEqual([
      [3, 5, 6, 7],
      [2, 3, 4, 5, 6, 7],
      [1, 2, 3, 5, 6, 7],
      [0, 1, 2, 3, 6, 7],
      [1, 2, 3, 7],
      [2, 3, 6, 7],
    ]);
    // Both bottom dots stay lit so the strip reads as a level meter.
    for (const frame of TASK_GLYPH_FRAMES)
      expect(brailleDots(frame).map((dot) => dot.dot)).toEqual(expect.arrayContaining([7, 8]));
    expect(TASK_GLYPH_FRAMES.length * TASK_GLYPH_FRAME_MS).toBe(720);
  });
});

describe("effort brain", () => {
  it("spreads ordinary levels over ranks 1-6 with off empty and the top level the rainbow", () => {
    expect([0, 1, 2, 3, 4].map((filled) => effortRankForLevels(4, filled))).toEqual([
      0, 2, 3, 5, 6,
    ]);
    expect([1, 2, 3].map((filled) => effortRankForLevels(3, filled))).toEqual([2, 4, 6]);
    expect([1, 2, 3, 4, 5, 6, 7].map((filled) => effortRankForLevels(7, filled))).toEqual([
      1, 2, 3, 3, 4, 5, 6,
    ]);
  });

  it("ranks named levels as old Noli did, whatever the scale around them", () => {
    expect(
      ["off", "minimal", "low", "medium", "high", "xhigh", "Extra High", "max", "persistent"].map(
        effortRankForName,
      ),
    ).toEqual([0, 1, 2, 3, 4, 5, 5, 6, 6]);
    expect(effortRankForName("default")).toBeUndefined();
  });

  it("fills monotonically from empty to full", () => {
    expect(EFFORT_FILL).toHaveLength(7);
    expect(EFFORT_FILL[0]).toBe(0);
    expect(EFFORT_FILL[6]).toBe(1);
    expect([...EFFORT_FILL].toSorted((a, b) => a - b)).toEqual([...EFFORT_FILL]);
  });

  it("rainbow stops climb from 0 to 1 through the rainbow colours", () => {
    expect(EFFORT_RAINBOW_STOPS.map((stop) => Number(stop.offset))).toEqual([0, 0.35, 0.65, 1]);
    expect(EFFORT_RAINBOW_STOPS.map((stop) => stop.color)).toEqual([...EFFORT_RAINBOW_COLORS]);
    expect(EFFORT_RAINBOW_CYCLE.stopDelaysMs).toHaveLength(EFFORT_RAINBOW_STOPS.length);
  });

  it("sparkles twinkle and cycle out of phase within one period", () => {
    for (const [delays, duration] of [
      [EFFORT_SPARKLES.map((sparkle) => sparkle.twinkleDelayMs), EFFORT_TWINKLE.durationMs],
      [EFFORT_SPARKLES.map((sparkle) => sparkle.rainbowDelayMs), EFFORT_RAINBOW_CYCLE.durationMs],
      [[...EFFORT_RAINBOW_CYCLE.stopDelaysMs], EFFORT_RAINBOW_CYCLE.durationMs],
    ] as const) {
      expect(new Set(delays).size).toBe(delays.length);
      for (const delay of delays) expect(delay <= 0 && delay > -duration).toBe(true);
    }
    for (const sparkle of EFFORT_SPARKLES)
      expect<readonly string[]>(EFFORT_RAINBOW_COLORS).toContain(sparkle.stillColor);
    expect(EFFORT_TWINKLE.keyframes[0]).toEqual({ ...EFFORT_TWINKLE.keyframes.at(-1)!, offset: 0 });
  });
});

describe("braille meter", () => {
  it("lights one column for any use and leaves the last dark short of full", () => {
    expect([0, 0.1, 1.5, 50, 98.5, 99.9, 100, 140].map((v) => meterLitColumns(v, 32))).toEqual([
      0, 1, 1, 16, 31, 31, 32, 32,
    ]);
    expect(meterLitColumns(Number.NaN, 32)).toBe(0);
  });

  it("puts the mark in the column holding its percent, inside the row", () => {
    expect([0, 80, 99.9, 100].map((v) => meterMarkColumn(v, 32))).toEqual([0, 25, 31, 31]);
  });

  it("splits columns by share and keeps a column for every positive share", () => {
    expect(meterShareColumns([3, 1], 8)).toEqual([6, 2]);
    expect(meterShareColumns([1000, 1, 0], 10)).toEqual([9, 1, 0]);
    expect(meterShareColumns([0, 0], 10)).toEqual([0, 0]);
  });

  it("splits the diff stat between additions and deletions", () => {
    expect(diffStatSplit(0, 0)).toEqual({ additions: 0, deletions: 0 });
    expect(diffStatSplit(12, 0)).toEqual({ additions: 10, deletions: 0 });
    expect(diffStatSplit(0, 7)).toEqual({ additions: 0, deletions: 10 });
    expect(diffStatSplit(500, 1)).toEqual({ additions: 9, deletions: 1 });
    expect(diffStatSplit(1, 500)).toEqual({ additions: 1, deletions: 9 });
  });

  it("steps the effort meter up a row per level, xhigh and max full", () => {
    expect([0, 2, 3, 4, 5, 6].map((rank) => EFFORT_METER_PATTERNS[effortMeterStep(rank)])).toEqual([
      "⠀",
      "⣀",
      "⣤",
      "⣶",
      "⣿",
      "⣿",
    ]);
  });

  it("keeps every sparkline peak when values outnumber columns, and gaps values when there is room", () => {
    const levels = (values: number[], columns: number, max: number) =>
      sparklineLevels(values, sparklinePeriods([values], columns), 4, max);
    expect(levels([0, 10, 0, 0, 0, 40, 0, 0], 4, 40)).toEqual([1, 0, 4, 0]);
    expect(levels([20, 40], 6, 40)).toEqual([2, 2, 0, 4, 4, 0]);
    expect(levels([5], 2, 0)).toEqual([0, 0]);
    // A compressed column shows one period for every series: the one the hover reports.
    const providers = [
      [100, 0],
      [0, 80],
    ];
    expect(sparklinePeriods(providers, 1)).toEqual([0]);
    expect(providers.map((values) => sparklineLevels(values, [0], 4, 100))).toEqual([[4], [0]]);
    // The chart's hover reads the same buckets the columns draw.
    expect(sparklineBucket(1, 4, 8)).toEqual([2, 4]);
    expect(sparklineBucket(3, 6, 2)).toEqual([1, 2]);
    expect(sparklineColumnCount(0, 10, 4)).toBe(0);
  });
});

describe("machine glyphs", () => {
  const groups = {
    clouds: cloudsGlyphs,
    fun: funGlyphs,
    hardware: hardwareGlyphs,
    linux: linuxGlyphs,
    makers: makersGlyphs,
    mobile: mobileGlyphs,
    roles: rolesGlyphs,
    systems: systemsGlyphs,
    virtual: virtualGlyphs,
  };

  it("draws every icon in the catalog, in its own group", () => {
    const drawn = Object.entries(groups).flatMap(([group, glyphs]) =>
      Object.keys(glyphs).map((id) => `${group}/${id}`),
    );
    const listed = Object.entries(MACHINE_ICONS).map(([id, icon]) => `${icon.group}/${id}`);
    expect(drawn.toSorted()).toEqual(listed.toSorted());
  });

  it("holds plain geometry, which web and React Native both draw", () => {
    const shapes = new Set(["path", "rect", "circle", "ellipse", "line", "polyline", "polygon"]);
    const refused = Object.values(groups)
      .flatMap((glyphs) => Object.values(glyphs))
      .flatMap((glyph) => glyph.nodes)
      .filter(
        ([tag, attributes]) =>
          !shapes.has(tag) ||
          ["id", "style", "className", "mask", "clipPath"].some((name) => name in attributes),
      );
    expect(refused).toEqual([]);
  });
});

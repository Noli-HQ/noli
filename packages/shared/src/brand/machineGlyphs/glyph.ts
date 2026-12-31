/** SVG elements a machine glyph may use: geometry only, so web and React Native draw the same data. */
export type MachineGlyphTag =
  | "path"
  | "rect"
  | "circle"
  | "ellipse"
  | "line"
  | "polyline"
  | "polygon";

export interface MachineGlyph {
  readonly viewBox: string;
  /** `fill` paints the shapes; `stroke` outlines them at `MACHINE_GLYPH_STROKE`. */
  readonly paint: "fill" | "stroke";
  /** Thickens a `fill` logo too fine to read at 14px. */
  readonly strokeWidth?: number;
  readonly nodes: ReadonlyArray<readonly [MachineGlyphTag, Readonly<Record<string, string>>]>;
}

export type MachineGlyphs = Readonly<Record<string, MachineGlyph>>;

/** The outline every `stroke` glyph shares: hard ends and corners, like Noli's other icons. */
export const MACHINE_GLYPH_STROKE = {
  strokeWidth: 1.75,
  strokeLinecap: "square",
  strokeLinejoin: "miter",
} as const;

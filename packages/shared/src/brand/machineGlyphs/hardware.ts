import type { MachineGlyphs } from "./glyph.ts";

// Drawings from Lucide (ISC) and Noli. Logos are their owners' trademarks.
export const hardwareGlyphs: MachineGlyphs = {
  server: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "20", height: "8", x: "2", y: "2", rx: "2", ry: "2" }],
      ["rect", { width: "20", height: "8", x: "2", y: "14", rx: "2", ry: "2" }],
      ["line", { x1: "6", x2: "6.01", y1: "6", y2: "6" }],
      ["line", { x1: "6", x2: "6.01", y1: "18", y2: "18" }],
    ],
  },
  desktop: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "20", height: "14", x: "2", y: "3", rx: "2" }],
      ["line", { x1: "8", x2: "16", y1: "21", y2: "21" }],
      ["line", { x1: "12", x2: "12", y1: "17", y2: "21" }],
    ],
  },
  laptop: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M18 5a2 2 0 0 1 2 2v8.526a2 2 0 0 0 .212.897l1.068 2.127a1 1 0 0 1-.9 1.45H3.62a1 1 0 0 1-.9-1.45l1.068-2.127A2 2 0 0 0 4 15.526V7a2 2 0 0 1 2-2z",
        },
      ],
      ["path", { d: "M20.054 15.987H3.946" }],
    ],
  },
  "mac-mini": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "3", y: "6", width: "18", height: "12", rx: "2.5" }],
      ["circle", { cx: "7.5", cy: "12", r: "1", fill: "currentColor", stroke: "none" }],
    ],
  },
  "mac-studio": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "3", y: "5", width: "18", height: "14", rx: "2" }],
      ["path", { d: "M7 15h.01M11 15h.01M15 15h.01" }],
    ],
  },
  tower: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "14", height: "20", x: "5", y: "2", rx: "2" }],
      ["path", { d: "M15 14h.01" }],
      ["path", { d: "M9 6h6" }],
      ["path", { d: "M9 10h6" }],
    ],
  },
  "all-in-one": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "3", width: "20", height: "14", rx: "1" }],
      ["path", { d: "M2 13h20M10 17l-.5 4M14 17l.5 4M8 21h8" }],
    ],
  },
  rack: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "4", y: "2", width: "16", height: "20", rx: "1" }],
      ["path", { d: "M4 7h16M4 12h16M4 17h16" }],
      ["circle", { cx: "7.5", cy: "4.5", r: "1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "7.5", cy: "9.5", r: "1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "7.5", cy: "14.5", r: "1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "7.5", cy: "19.5", r: "1", fill: "currentColor", stroke: "none" }],
    ],
  },
  "blade-server": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "4", width: "20", height: "16", rx: "1" }],
      ["path", { d: "M7 4v16M12 4v16M17 4v16" }],
      ["circle", { cx: "4.5", cy: "16.5", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "9.5", cy: "16.5", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "14.5", cy: "16.5", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "19.5", cy: "16.5", r: "0.9", fill: "currentColor", stroke: "none" }],
    ],
  },
  nas: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "3", y: "4", width: "18", height: "16", rx: "1" }],
      ["path", { d: "M8 8v8M12 8v8M16 8v8" }],
    ],
  },
  board: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "5", width: "20", height: "14", rx: "1" }],
      ["rect", { x: "8", y: "9", width: "6", height: "6", rx: "1" }],
      ["path", { d: "M18 9v2M18 14v1" }],
      ["circle", { cx: "5", cy: "8", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "5", cy: "16", r: "0.9", fill: "currentColor", stroke: "none" }],
    ],
  },
  "gpu-box": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M2 17h18a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2H2" }],
      ["path", { d: "M2 21V3" }],
      ["path", { d: "M7 17v3a1 1 0 0 0 1 1h5a1 1 0 0 0 1-1v-3" }],
      ["circle", { cx: "16", cy: "11", r: "2" }],
      ["circle", { cx: "8", cy: "11", r: "2" }],
    ],
  },
  chip: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 20v2" }],
      ["path", { d: "M12 2v2" }],
      ["path", { d: "M17 20v2" }],
      ["path", { d: "M17 2v2" }],
      ["path", { d: "M2 12h2" }],
      ["path", { d: "M2 17h2" }],
      ["path", { d: "M2 7h2" }],
      ["path", { d: "M20 12h2" }],
      ["path", { d: "M20 17h2" }],
      ["path", { d: "M20 7h2" }],
      ["path", { d: "M7 20v2" }],
      ["path", { d: "M7 2v2" }],
      ["rect", { x: "4", y: "4", width: "16", height: "16", rx: "2" }],
      ["rect", { x: "8", y: "8", width: "8", height: "8", rx: "1" }],
    ],
  },
  microchip: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 12h4" }],
      ["path", { d: "M10 17h4" }],
      ["path", { d: "M10 7h4" }],
      ["path", { d: "M18 12h2" }],
      ["path", { d: "M18 18h2" }],
      ["path", { d: "M18 6h2" }],
      ["path", { d: "M4 12h2" }],
      ["path", { d: "M4 18h2" }],
      ["path", { d: "M4 6h2" }],
      ["rect", { x: "6", y: "2", width: "12", height: "20", rx: "2" }],
    ],
  },
  circuit: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "18", height: "18", x: "3", y: "3", rx: "2" }],
      ["path", { d: "M11 9h4a2 2 0 0 0 2-2V3" }],
      ["circle", { cx: "9", cy: "9", r: "2" }],
      ["path", { d: "M7 21v-4a2 2 0 0 1 2-2h4" }],
      ["circle", { cx: "15", cy: "15", r: "2" }],
    ],
  },
  handheld: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "1.5", y: "6", width: "21", height: "12", rx: "1" }],
      ["path", { d: "M7 6v12M17 6v12" }],
      ["circle", { cx: "4.25", cy: "10", r: "1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "19.75", cy: "10", r: "1", fill: "currentColor", stroke: "none" }],
    ],
  },
  "docked-laptop": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M9 7.5V3h13v10h-8.5M17.5 13v4M14.5 17h5" }],
      ["rect", { x: "2", y: "10", width: "9", height: "7", rx: "1" }],
      ["path", { d: "M1 20h11" }],
    ],
  },
  "dual-monitor": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "1.5", y: "5", width: "10", height: "8", rx: "1" }],
      ["rect", { x: "12.5", y: "5", width: "10", height: "8", rx: "1" }],
      ["path", { d: "M6.5 13v5M17.5 13v5M4 18h5M15 18h5" }],
    ],
  },
  ultrawide: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "1.5", y: "6", width: "21", height: "10", rx: "1" }],
      ["path", { d: "M12 16v3M8 19h8" }],
    ],
  },
  "closed-laptop": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "10", width: "20", height: "4", rx: "1" }],
      ["path", { d: "M9 10v1.5h6V10M5 17h14" }],
    ],
  },
  "mac-pro": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "5", y: "4", width: "14", height: "16", rx: "1" }],
      ["path", { d: "M8 4V2h8v2M7 22h1M16 22h1" }],
      ["circle", { cx: "9", cy: "8", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "9", cy: "12", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "9", cy: "16", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "12", cy: "8", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "12", cy: "12", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "12", cy: "16", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "15", cy: "8", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "15", cy: "12", r: "1.1", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "15", cy: "16", r: "1.1", fill: "currentColor", stroke: "none" }],
    ],
  },
  "cube-pc": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        { d: "M12 2.5l8.5 4.75v9.5L12 21.5l-8.5-4.75v-9.5zM3.5 7.25L12 12l8.5-4.75M12 12v9.5" },
      ],
    ],
  },
  cluster: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "8", y: "2", width: "8", height: "6", rx: "1" }],
      ["rect", { x: "2", y: "16", width: "8", height: "6", rx: "1" }],
      ["rect", { x: "14", y: "16", width: "8", height: "6", rx: "1" }],
      ["path", { d: "M12 8v4M6 16v-4h12v4" }],
    ],
  },
  "stacked-minis": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "3", y: "3", width: "18", height: "5", rx: "1" }],
      ["rect", { x: "3", y: "9.5", width: "18", height: "5", rx: "1" }],
      ["rect", { x: "3", y: "16", width: "18", height: "5", rx: "1" }],
      ["circle", { cx: "6.5", cy: "5.5", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "6.5", cy: "12", r: "0.9", fill: "currentColor", stroke: "none" }],
      ["circle", { cx: "6.5", cy: "18.5", r: "0.9", fill: "currentColor", stroke: "none" }],
    ],
  },
  wsl: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "3", width: "20", height: "18", rx: "1" }],
      ["path", { d: "M2 8h20M6 12l3 2.5L6 17M12 17h5" }],
    ],
  },
};

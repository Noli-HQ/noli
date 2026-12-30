import type { MachineGlyphs } from "./glyph.ts";

// Drawings from Lucide (ISC). Logos are their owners' trademarks.
export const rolesGlyphs: MachineGlyphs = {
  home: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M15 21v-8a1 1 0 0 0-1-1h-4a1 1 0 0 0-1 1v8" }],
      [
        "path",
        {
          d: "M3 10a2 2 0 0 1 .709-1.528l7-6a2 2 0 0 1 2.582 0l7 6A2 2 0 0 1 21 10v9a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z",
        },
      ],
    ],
  },
  office: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 12h4" }],
      ["path", { d: "M10 8h4" }],
      ["path", { d: "M14 21v-3a2 2 0 0 0-4 0v3" }],
      ["path", { d: "M6 10H4a2 2 0 0 0-2 2v7a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2V9a2 2 0 0 0-2-2h-2" }],
      ["path", { d: "M6 21V5a2 2 0 0 1 2-2h8a2 2 0 0 1 2 2v16" }],
    ],
  },
  lab: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M14 2v6a2 2 0 0 0 .245.96l5.51 10.08A2 2 0 0 1 18 22H6a2 2 0 0 1-1.755-2.96l5.51-10.08A2 2 0 0 0 10 8V2",
        },
      ],
      ["path", { d: "M6.453 15h11.094" }],
      ["path", { d: "M8.5 2h7" }],
    ],
  },
  "build-box": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 16h.01" }],
      ["path", { d: "M16 16h.01" }],
      [
        "path",
        {
          d: "M3 19a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V8.5a.5.5 0 0 0-.769-.422l-4.462 2.844A.5.5 0 0 1 15 10.5v-2a.5.5 0 0 0-.769-.422L9.77 10.922A.5.5 0 0 1 9 10.5V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2z",
        },
      ],
      ["path", { d: "M8 16h.01" }],
    ],
  },
  database: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["ellipse", { cx: "12", cy: "5", rx: "9", ry: "3" }],
      ["path", { d: "M3 5v14a9 3 0 0 0 18 0V5" }],
      ["path", { d: "M3 12a9 3 0 0 0 18 0" }],
    ],
  },
  "agent-box": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 8V4H8" }],
      ["rect", { width: "16", height: "12", x: "4", y: "8", rx: "2" }],
      ["path", { d: "M2 14h2" }],
      ["path", { d: "M20 14h2" }],
      ["path", { d: "M15 13v2" }],
      ["path", { d: "M9 13v2" }],
    ],
  },
  "web-server": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M15.686 15A14.5 14.5 0 0 1 12 22a14.5 14.5 0 0 1 0-20 10 10 0 1 0 9.542 13" }],
      ["path", { d: "M2 12h8.5" }],
      ["path", { d: "M20 6V4a2 2 0 1 0-4 0v2" }],
      ["rect", { width: "8", height: "5", x: "14", y: "6", rx: "1" }],
    ],
  },
  code: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m18 16 4-4-4-4" }],
      ["path", { d: "m6 8-4 4 4 4" }],
      ["path", { d: "m14.5 4-5 16" }],
    ],
  },
  terminal: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m7 11 2-2-2-2" }],
      ["path", { d: "M11 13h4" }],
      ["rect", { width: "18", height: "18", x: "3", y: "3", rx: "2", ry: "2" }],
    ],
  },
  git: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M15 6a9 9 0 0 0-9 9V3" }],
      ["circle", { cx: "18", cy: "6", r: "3" }],
      ["circle", { cx: "6", cy: "18", r: "3" }],
    ],
  },
  ci: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "8", height: "8", x: "3", y: "3", rx: "2" }],
      ["path", { d: "M7 11v4a2 2 0 0 0 2 2h4" }],
      ["rect", { width: "8", height: "8", x: "13", y: "13", rx: "2" }],
    ],
  },
  tests: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M14.5 2v17.5c0 1.4-1.1 2.5-2.5 2.5s-2.5-1.1-2.5-2.5V2" }],
      ["path", { d: "M8.5 2h7" }],
      ["path", { d: "M14.5 16h-5" }],
    ],
  },
  "test-bench": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 2v6.292a7 7 0 1 0 4 0V2" }],
      ["path", { d: "M5 15h14" }],
      ["path", { d: "M8.5 2h7" }],
    ],
  },
  deploy: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 13v8" }],
      ["path", { d: "M5 16.75A7 7 0 1 1 15.71 9h1.79a4.5 4.5 0 0 1 1.5 8.742" }],
      ["path", { d: "m9 16 3-3 3 3" }],
    ],
  },
  staging: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { x: "2", y: "6", width: "20", height: "8", rx: "1" }],
      ["path", { d: "M17 14v7" }],
      ["path", { d: "M7 14v7" }],
      ["path", { d: "M17 3v3" }],
      ["path", { d: "M7 3v3" }],
      ["path", { d: "M10 14 2.3 6.3" }],
      ["path", { d: "m14 6 7.7 7.7" }],
      ["path", { d: "m8 6 8 8" }],
    ],
  },
  production: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M3.85 8.62a4 4 0 0 1 4.78-4.77 4 4 0 0 1 6.74 0 4 4 0 0 1 4.78 4.78 4 4 0 0 1 0 6.74 4 4 0 0 1-4.77 4.78 4 4 0 0 1-6.75 0 4 4 0 0 1-4.78-4.77 4 4 0 0 1 0-6.76",
        },
      ],
      ["path", { d: "m16 9-5.5 5.5L8 12" }],
    ],
  },
  backup: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "20", height: "5", x: "2", y: "3", rx: "1" }],
      ["path", { d: "M4 8v11a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8" }],
      ["path", { d: "M10 12h4" }],
    ],
  },
  files: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M20 20a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.69-.9L9.6 3.9A2 2 0 0 0 7.93 3H4a2 2 0 0 0-2 2v13a2 2 0 0 0 2 2Z",
        },
      ],
    ],
  },
  media: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m12.296 3.464 3.02 3.956" }],
      ["path", { d: "M20.2 6 3 11l-.9-2.4c-.3-1.1.3-2.2 1.3-2.5l13.5-4c1.1-.3 2.2.3 2.5 1.3z" }],
      ["path", { d: "M3 11h18v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z" }],
      ["path", { d: "m6.18 5.276 3.1 3.899" }],
    ],
  },
  music: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M21 16V3a1 1 0 0 0-1.28-.96l-10 2.917a1 1 0 0 0-.72.96V19" }],
      ["circle", { cx: "18", cy: "16", r: "3" }],
      ["circle", { cx: "6", cy: "19", r: "3" }],
    ],
  },
  photos: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "18", height: "18", x: "3", y: "3", rx: "2", ry: "2" }],
      ["circle", { cx: "9", cy: "9", r: "2" }],
      ["path", { d: "m21 15-3.086-3.086a2 2 0 0 0-2.828 0L6 21" }],
    ],
  },
  gaming: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["line", { x1: "6", x2: "10", y1: "11", y2: "11" }],
      ["line", { x1: "8", x2: "8", y1: "9", y2: "13" }],
      ["line", { x1: "15", x2: "15.01", y1: "12", y2: "12" }],
      ["line", { x1: "18", x2: "18.01", y1: "10", y2: "10" }],
      [
        "path",
        {
          d: "M17.32 5H6.68a4 4 0 0 0-3.978 3.59l-.017.152C2.604 9.416 2 14.456 2 16a3 3 0 0 0 3 3c1 0 1.5-.5 2-1l1.414-1.414A2 2 0 0 1 9.828 16h4.344a2 2 0 0 1 1.414.586L17 18c.5.5 1 1 2 1a3 3 0 0 0 3-3c0-1.545-.604-6.584-.685-7.258q-.01-.075-.017-.151A4 4 0 0 0 17.32 5",
        },
      ],
    ],
  },
  streaming: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M2 8V6a2 2 0 0 1 2-2h16a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2h-6" }],
      ["path", { d: "M2 12a9 9 0 0 1 8 8" }],
      ["path", { d: "M2 16a5 5 0 0 1 4 4" }],
      ["line", { x1: "2", x2: "2.01", y1: "20", y2: "20" }],
    ],
  },
  mail: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m22 7-8.991 5.727a2 2 0 0 1-2.009 0L2 7" }],
      ["rect", { x: "2", y: "4", width: "20", height: "16", rx: "2" }],
    ],
  },
  chat: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M22 17a2 2 0 0 1-2 2H6.828a2 2 0 0 0-1.414.586l-2.202 2.202A.71.71 0 0 1 2 21.286V5a2 2 0 0 1 2-2h16a2 2 0 0 1 2 2z",
        },
      ],
    ],
  },
  calendar: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M8 2v3" }],
      ["path", { d: "M16 2v3" }],
      ["rect", { x: "3", y: "3", width: "18", height: "18", rx: "2" }],
      ["path", { d: "M3 9h18" }],
    ],
  },
  monitoring: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M22 12h-2.48a2 2 0 0 0-1.93 1.46l-2.35 8.36a.25.25 0 0 1-.48 0L9.24 2.18a.25.25 0 0 0-.48 0l-2.35 8.36A2 2 0 0 1 4.49 12H2",
        },
      ],
    ],
  },
  metrics: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M3 3v16a2 2 0 0 0 2 2h16" }],
      ["path", { d: "m19 9-5 5-4-4-3 3" }],
    ],
  },
  logs: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M15 12h-5" }],
      ["path", { d: "M15 8h-5" }],
      ["path", { d: "M19 17V5a2 2 0 0 0-2-2H4" }],
      [
        "path",
        {
          d: "M8 21h12a2 2 0 0 0 2-2v-1a1 1 0 0 0-1-1H11a1 1 0 0 0-1 1v1a2 2 0 1 1-4 0V5a2 2 0 1 0-4 0v2a1 1 0 0 0 1 1h3",
        },
      ],
    ],
  },
  security: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "18", height: "11", x: "3", y: "11", rx: "2", ry: "2" }],
      ["path", { d: "M7 11V7a5 5 0 0 1 10 0v4" }],
    ],
  },
  firewall: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "18", height: "18", x: "3", y: "3", rx: "2" }],
      ["path", { d: "M12 9v6" }],
      ["path", { d: "M16 15v6" }],
      ["path", { d: "M16 3v6" }],
      ["path", { d: "M3 15h18" }],
      ["path", { d: "M3 9h18" }],
      ["path", { d: "M8 15v6" }],
      ["path", { d: "M8 3v6" }],
    ],
  },
  vpn: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m10.586 5.414-5.172 5.172" }],
      ["path", { d: "m18.586 13.414-5.172 5.172" }],
      ["path", { d: "M6 12h12" }],
      ["circle", { cx: "12", cy: "20", r: "2" }],
      ["circle", { cx: "12", cy: "4", r: "2" }],
      ["circle", { cx: "20", cy: "12", r: "2" }],
      ["circle", { cx: "4", cy: "12", r: "2" }],
    ],
  },
  bastion: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 21H2" }],
      ["path", { d: "M10 3H7a2 2 0 0 0-2 2v16" }],
      ["path", { d: "M14 12h.01" }],
      [
        "path",
        { d: "M19 21V5a2 2 0 0 0-1.675-1.974l-6.163-1.013A1 1 0 0 0 10 3v18a1 1 0 0 0 1.124.992z" },
      ],
      ["path", { d: "M22 21h-3" }],
    ],
  },
  training: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 13h4" }],
      ["path", { d: "M12 18h6a2 2 0 0 1 2 2v1" }],
      ["path", { d: "M12 8h8" }],
      ["path", { d: "M12 9a4.17 4.17 0 0 1-3 4" }],
      ["path", { d: "M16 8V5a2 2 0 0 1 2-2" }],
      ["path", { d: "M6 18a4 4 0 0 1-2-7.465" }],
      ["path", { d: "M6.004 5.125a4 4 0 0 0-2.526 5.77" }],
      ["path", { d: "M6.294 6.294A3 3 0 1 1 12 5v13a4 4 0 1 1-7.967-.518" }],
      ["circle", { cx: "16", cy: "13", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "18", cy: "3", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "20", cy: "21", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "20", cy: "8", r: ".5", fill: "currentColor" }],
    ],
  },
  inference: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M11.017 2.814a1 1 0 0 1 1.966 0l1.051 5.558a2 2 0 0 0 1.594 1.594l5.558 1.051a1 1 0 0 1 0 1.966l-5.558 1.051a2 2 0 0 0-1.594 1.594l-1.051 5.558a1 1 0 0 1-1.966 0l-1.051-5.558a2 2 0 0 0-1.594-1.594l-5.558-1.051a1 1 0 0 1 0-1.966l5.558-1.051a2 2 0 0 0 1.594-1.594z",
        },
      ],
      ["path", { d: "M20 2v4" }],
      ["path", { d: "M22 4h-4" }],
      ["circle", { cx: "4", cy: "20", r: "2" }],
    ],
  },
  robotics: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 21 7.5 8.322" }],
      ["path", { d: "m14 7 1.75-3.767a.5.5 0 0 1 .662-.172L20 5.005" }],
      ["path", { d: "m20 8.998-3.588 1.944a.5.5 0 0 1-.662-.172L14 7H8" }],
      ["path", { d: "M3.486 21h10" }],
      ["path", { d: "M5 21V8.732" }],
      ["circle", { cx: "6", cy: "7", r: "2" }],
    ],
  },
  design: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M12 22a1 1 0 0 1 0-20 10 9 0 0 1 10 9 5 5 0 0 1-5 5h-2.25a1.75 1.75 0 0 0-1.4 2.8l.3.4a1.75 1.75 0 0 1-1.4 2.8z",
        },
      ],
      ["circle", { cx: "13.5", cy: "6.5", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "17.5", cy: "10.5", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "6.5", cy: "12.5", r: ".5", fill: "currentColor" }],
      ["circle", { cx: "8.5", cy: "7.5", r: ".5", fill: "currentColor" }],
    ],
  },
  drawing: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "m18 13-.654-4.736a4 4 0 0 0-2.756-3.266l-9.163-2.9a2 2 0 0 0-2.017.493l-.82.819a2 2 0 0 0-.492 2.017l2.9 9.163a4 4 0 0 0 3.266 2.756L13 18",
        },
      ],
      [
        "path",
        {
          d: "M18.648 12.352a1.205 1.205 0 0 1 1.704 0l1.296 1.296a1.205 1.205 0 0 1 0 1.704l-6.296 6.296a1.205 1.205 0 0 1-1.704 0l-1.296-1.296a1.205 1.205 0 0 1 0-1.704z",
        },
      ],
      ["path", { d: "m3 3 6.586 6.586" }],
      ["circle", { cx: "11", cy: "11", r: "2" }],
    ],
  },
  "video-edit": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "18", height: "18", x: "3", y: "3", rx: "2" }],
      ["path", { d: "M7 3v18" }],
      ["path", { d: "M3 7.5h4" }],
      ["path", { d: "M3 12h18" }],
      ["path", { d: "M3 16.5h4" }],
      ["path", { d: "M17 3v18" }],
      ["path", { d: "M17 7.5h4" }],
      ["path", { d: "M17 16.5h4" }],
    ],
  },
  audio: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M2 10v3" }],
      ["path", { d: "M6 6v11" }],
      ["path", { d: "M10 3v18" }],
      ["path", { d: "M14 8v7" }],
      ["path", { d: "M18 5v13" }],
      ["path", { d: "M22 10v3" }],
    ],
  },
  writing: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M13 21h8" }],
      [
        "path",
        {
          d: "M21.174 6.812a1 1 0 0 0-3.986-3.987L3.842 16.174a2 2 0 0 0-.5.83l-1.321 4.352a.5.5 0 0 0 .623.622l4.353-1.32a2 2 0 0 0 .83-.497z",
        },
      ],
    ],
  },
  library: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m16 6 4 14" }],
      ["path", { d: "M12 6v14" }],
      ["path", { d: "M8 8v12" }],
      ["path", { d: "M4 4v16" }],
    ],
  },
  research: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 5v16" }],
      [
        "path",
        {
          d: "M20.001 19A2 2 0 0 0 22 17V5a2 2 0 0 0-1.999-2L16 3.002A5 5 0 0 0 12 5a5 5 0 0 0-4-2H4a2 2 0 0 0-2 2v12a2 2 0 0 0 1.999 2H8a5 5 0 0 1 4 2 5 5 0 0 1 4-2z",
        },
      ],
    ],
  },
  classroom: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M21.42 10.922a1 1 0 0 0-.019-1.838L12.83 5.18a2 2 0 0 0-1.66 0L2.6 9.08a1 1 0 0 0 0 1.832l8.57 3.908a2 2 0 0 0 1.66 0z",
        },
      ],
      ["path", { d: "M22 10v6" }],
      ["path", { d: "M6 12.5V16a6 3 0 0 0 12 0v-3.5" }],
    ],
  },
  work: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M16 20V4a2 2 0 0 0-2-2h-4a2 2 0 0 0-2 2v16" }],
      ["rect", { width: "20", height: "14", x: "2", y: "6", rx: "2" }],
    ],
  },
  travel: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M4 10a4 4 0 0 1 4-4h8a4 4 0 0 1 4 4v10a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2z" }],
      ["path", { d: "M8 10h8" }],
      ["path", { d: "M8 18h8" }],
      ["path", { d: "M8 22v-6a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v6" }],
      ["path", { d: "M9 6V4a2 2 0 0 1 2-2h2a2 2 0 0 1 2 2v2" }],
    ],
  },
  couch: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M20 9V6a2 2 0 0 0-2-2H6a2 2 0 0 0-2 2v3" }],
      [
        "path",
        {
          d: "M2 16a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2v-5a2 2 0 0 0-4 0v1.5a.5.5 0 0 1-.5.5h-11a.5.5 0 0 1-.5-.5V11a2 2 0 0 0-4 0z",
        },
      ],
      ["path", { d: "M4 18v2" }],
      ["path", { d: "M20 18v2" }],
      ["path", { d: "M12 4v9" }],
    ],
  },
  bedroom: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M2 4v16" }],
      ["path", { d: "M2 8h18a2 2 0 0 1 2 2v10" }],
      ["path", { d: "M2 17h20" }],
      ["path", { d: "M6 8v9" }],
    ],
  },
  kitchen: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M2 12h20" }],
      ["path", { d: "M20 12v8a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2v-8" }],
      ["path", { d: "m4 8 16-4" }],
      [
        "path",
        { d: "m8.86 6.78-.45-1.81a2 2 0 0 1 1.45-2.43l1.94-.48a2 2 0 0 1 2.43 1.46l.45 1.8" },
      ],
    ],
  },
  workshop: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M16 12v4" }],
      ["path", { d: "M16 6V4a2 2 0 0 0-2-2h-4a2 2 0 0 0-2 2v2" }],
      [
        "path",
        {
          d: "M17 6a2 2 0 0 1 1.414.586l3 3A2 2 0 0 1 22 11v8a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-8a2 2 0 0 1 .586-1.414l3-3A2 2 0 0 1 7 6z",
        },
      ],
      ["path", { d: "M2 14h20" }],
      ["path", { d: "M8 12v4" }],
    ],
  },
  shared: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M14 22v-1a3 3 0 0 0-3-3H5a3 3 0 0 0-3 3v1" }],
      ["path", { d: "M22 16v-1a3 3 0 0 0-3-3h-4" }],
      ["circle", { cx: "16", cy: "5", r: "3" }],
      ["circle", { cx: "8", cy: "11", r: "3" }],
    ],
  },
  spare: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["circle", { cx: "12", cy: "12", r: "10" }],
      ["path", { d: "m4.93 4.93 4.24 4.24" }],
      ["path", { d: "m14.83 9.17 4.24-4.24" }],
      ["path", { d: "m14.83 14.83 4.24 4.24" }],
      ["path", { d: "m9.17 14.83-4.24 4.24" }],
      ["circle", { cx: "12", cy: "12", r: "4" }],
    ],
  },
  retired: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["rect", { width: "20", height: "5", x: "2", y: "3", rx: "1" }],
      ["path", { d: "M4 8v11a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8" }],
      ["path", { d: "m9.5 17 5-5" }],
      ["path", { d: "m9.5 12 5 5" }],
    ],
  },
  "always-on": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [["path", { d: "M6 16c5 0 7-8 12-8a4 4 0 0 1 0 8c-5 0-7-8-12-8a4 4 0 1 0 0 8" }]],
  },
  scheduled: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["circle", { cx: "12", cy: "13", r: "8" }],
      ["path", { d: "M12 9v4l2 2" }],
      ["path", { d: "M5 3 2 6" }],
      ["path", { d: "m22 6-3-3" }],
      ["path", { d: "M6.38 18.7 4 21" }],
      ["path", { d: "M17.64 18.67 20 21" }],
    ],
  },
  solar: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M11 2h2" }],
      ["path", { d: "m14.28 14-4.56 8" }],
      ["path", { d: "m21 22-1.558-4H4.558" }],
      ["path", { d: "M3 10v2" }],
      [
        "path",
        {
          d: "M6.245 15.04A2 2 0 0 1 8 14h12a1 1 0 0 1 .864 1.505l-3.11 5.457A2 2 0 0 1 16 22H4a1 1 0 0 1-.863-1.506z",
        },
      ],
      ["path", { d: "M7 2a4 4 0 0 1-4 4" }],
      ["path", { d: "m8.66 7.66 1.41 1.41" }],
    ],
  },
  battery: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m11 7-3 5h4l-3 5" }],
      ["path", { d: "M14.856 6H16a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2h-2.935" }],
      ["path", { d: "M22 14v-4" }],
      ["path", { d: "M5.14 18H4a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h2.936" }],
    ],
  },
  finance: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 18v-7" }],
      [
        "path",
        {
          d: "M11.119 2.205a2 2 0 0 1 1.762 0l7.84 3.846A.5.5 0 0 1 20.5 7h-17a.5.5 0 0 1-.22-.949z",
        },
      ],
      ["path", { d: "M14 18v-7" }],
      ["path", { d: "M18 18v-7" }],
      ["path", { d: "M3 22h18" }],
      ["path", { d: "M6 18v-7" }],
    ],
  },
  money: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M11 17h3v2a1 1 0 0 0 1 1h2a1 1 0 0 0 1-1v-3a3.16 3.16 0 0 0 2-2h1a1 1 0 0 0 1-1v-2a1 1 0 0 0-1-1h-1a5 5 0 0 0-2-4V3a4 4 0 0 0-3.2 1.6l-.3.4H11a6 6 0 0 0-6 6v1a5 5 0 0 0 2 4v3a1 1 0 0 0 1 1h2a1 1 0 0 0 1-1z",
        },
      ],
      ["path", { d: "M16 10h.01" }],
      ["path", { d: "M2 8v1a2 2 0 0 0 2 2h1" }],
    ],
  },
  shopping: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m2.05 2.05 1.099-.028a1 1 0 0 1 1.008.815l2.69 14.347A1 1 0 0 0 7.83 18H18" }],
      ["path", { d: "M4.563 5h16.435a1 1 0 0 1 .981 1.204l-1.026 6.226A2 2 0 0 1 18.962 14H6.25" }],
      ["circle", { cx: "18", cy: "20", r: "2" }],
      ["circle", { cx: "8", cy: "20", r: "2" }],
    ],
  },
  medical: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M11 2v2" }],
      ["path", { d: "M5 2v2" }],
      ["path", { d: "M5 3H4a2 2 0 0 0-2 2v4a6 6 0 0 0 12 0V5a2 2 0 0 0-2-2h-1" }],
      ["path", { d: "M8 15a6 6 0 0 0 12 0v-3" }],
      ["circle", { cx: "20", cy: "10", r: "2" }],
    ],
  },
  science: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "m10 16 1.5 1.5" }],
      ["path", { d: "m14 8-1.5-1.5" }],
      ["path", { d: "M15 2c-1.798 1.998-2.518 3.995-2.807 5.993" }],
      ["path", { d: "m16.5 10.5 1 1" }],
      ["path", { d: "m17 6-2.891-2.891" }],
      ["path", { d: "M2 15c6.667-6 13.333 0 20-6" }],
      ["path", { d: "m20 9 .891.891" }],
      ["path", { d: "M3.109 14.109 4 15" }],
      ["path", { d: "m6.5 12.5 1 1" }],
      ["path", { d: "m7 18 2.891 2.891" }],
      ["path", { d: "M9 22c1.798-1.998 2.518-3.995 2.807-5.993" }],
    ],
  },
  weather: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 2v2" }],
      ["path", { d: "m4.93 4.93 1.41 1.41" }],
      ["path", { d: "M20 12h2" }],
      ["path", { d: "m19.07 4.93-1.41 1.41" }],
      ["path", { d: "M15.947 12.65a4 4 0 0 0-5.925-4.128" }],
      ["path", { d: "M13 22H7a5 5 0 1 1 4.9-6H13a3 3 0 0 1 0 6" }],
    ],
  },
  maps: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M14.106 5.553a2 2 0 0 0 1.788 0l3.659-1.83A1 1 0 0 1 21 4.619v12.764a1 1 0 0 1-.553.894l-4.553 2.277a2 2 0 0 1-1.788 0l-4.212-2.106a2 2 0 0 0-1.788 0l-3.659 1.83A1 1 0 0 1 3 19.381V6.618a1 1 0 0 1 .553-.894l4.553-2.277a2 2 0 0 1 1.788 0z",
        },
      ],
      ["path", { d: "M15 5.764v15" }],
      ["path", { d: "M9 3.236v15" }],
    ],
  },
  warehouse: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M18 21V10a1 1 0 0 0-1-1H7a1 1 0 0 0-1 1v11" }],
      [
        "path",
        {
          d: "M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V8a2 2 0 0 1 1.132-1.803l7.95-3.974a2 2 0 0 1 1.837 0l7.948 3.974A2 2 0 0 1 22 8z",
        },
      ],
      ["path", { d: "M6 13h12" }],
      ["path", { d: "M6 17h12" }],
    ],
  },
  school: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M14 21v-3a2 2 0 0 0-4 0v3" }],
      ["path", { d: "M18 4.933V21" }],
      ["path", { d: "m4 6 7.106-3.79a2 2 0 0 1 1.788 0L20 6" }],
      [
        "path",
        {
          d: "m6 11-3.52 2.147a1 1 0 0 0-.48.854V19a2 2 0 0 0 2 2h16a2 2 0 0 0 2-2v-5a1 1 0 0 0-.48-.853L18 11",
        },
      ],
      ["path", { d: "M6 4.933V21" }],
      ["circle", { cx: "12", cy: "9", r: "2" }],
    ],
  },
  hospital: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 7v4" }],
      ["path", { d: "M14 21v-3a2 2 0 0 0-4 0v3" }],
      ["path", { d: "M14 9h-4" }],
      ["path", { d: "M18 11h2a2 2 0 0 1 2 2v6a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2v-9a2 2 0 0 1 2-2h2" }],
      ["path", { d: "M18 21V5a2 2 0 0 0-2-2H8a2 2 0 0 0-2 2v16" }],
    ],
  },
  shop: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M15 21v-5a1 1 0 0 0-1-1h-4a1 1 0 0 0-1 1v5" }],
      [
        "path",
        {
          d: "M17.774 10.31a1.12 1.12 0 0 0-1.549 0 2.5 2.5 0 0 1-3.451 0 1.12 1.12 0 0 0-1.548 0 2.5 2.5 0 0 1-3.452 0 1.12 1.12 0 0 0-1.549 0 2.5 2.5 0 0 1-3.77-3.248l2.889-4.184A2 2 0 0 1 7 2h10a2 2 0 0 1 1.653.873l2.895 4.192a2.5 2.5 0 0 1-3.774 3.244",
        },
      ],
      ["path", { d: "M4 10.95V19a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-8.05" }],
    ],
  },
  castle: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M10 5V3" }],
      ["path", { d: "M14 5V3" }],
      ["path", { d: "M15 21v-3a3 3 0 0 0-6 0v3" }],
      ["path", { d: "M18 3v8" }],
      ["path", { d: "M18 5H6" }],
      ["path", { d: "M22 11H2" }],
      ["path", { d: "M22 9v10a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V9" }],
      ["path", { d: "M6 3v8" }],
    ],
  },
  tent: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M3.5 21 14 3" }],
      ["path", { d: "M20.5 21 10 3" }],
      ["path", { d: "M15.5 21 12 15l-3.5 6" }],
      ["path", { d: "M2 21h20" }],
    ],
  },
  car: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M19 17h2c.6 0 1-.4 1-1v-3c0-.9-.7-1.7-1.5-1.9C18.7 10.6 16 10 16 10s-1.3-1.4-2.2-2.3c-.5-.4-1.1-.7-1.8-.7H5c-.6 0-1.1.4-1.4.9l-1.4 2.9A3.7 3.7 0 0 0 2 12v4c0 .6.4 1 1 1h2",
        },
      ],
      ["circle", { cx: "7", cy: "17", r: "2" }],
      ["path", { d: "M9 17h6" }],
      ["circle", { cx: "17", cy: "17", r: "2" }],
    ],
  },
  truck: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M14 18V6a2 2 0 0 0-2-2H4a2 2 0 0 0-2 2v11a1 1 0 0 0 1 1h2" }],
      ["path", { d: "M15 18H9" }],
      [
        "path",
        { d: "M19 18h2a1 1 0 0 0 1-1v-3.65a1 1 0 0 0-.22-.624l-3.48-4.35A1 1 0 0 0 17.52 8H14" },
      ],
      ["circle", { cx: "17", cy: "18", r: "2" }],
      ["circle", { cx: "7", cy: "18", r: "2" }],
    ],
  },
  plane: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M17.8 19.2 16 11l3.5-3.5C21 6 21.5 4 21 3c-1-.5-3 0-4.5 1.5L13 8 4.8 6.2c-.5-.1-.9.1-1.1.5l-.3.5c-.2.5-.1 1 .3 1.3L9 12l-2 3H4l-1 1 3 2 2 3 1-1v-3l3-2 3.5 5.3c.3.4.8.5 1.3.3l.5-.2c.4-.3.6-.7.5-1.2",
        },
      ],
    ],
  },
  ship: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M12 2v2" }],
      ["path", { d: "M12 9.189V13" }],
      ["path", { d: "M19 12V6a2 2 0 0 0-2-2H7a2 2 0 0 0-2 2v6" }],
      [
        "path",
        {
          d: "M19.38 19A11.6 11.6 0 0 0 21 13l-8.188-3.639a2 2 0 0 0-1.624 0L3 13.001a11.6 11.6 0 0 0 2.81 7.76",
        },
      ],
      [
        "path",
        {
          d: "M2 20c.6.5 1.2 1 2.5 1 2.5 0 2.5-2 5-2 1.3 0 1.9.5 2.5 1s1.2 1 2.5 1c2.5 0 2.5-2 5-2 1.3 0 1.9.5 2.5 1",
        },
      ],
    ],
  },
  satellite: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "m13.5 6.5-3.148-3.148a1.205 1.205 0 0 0-1.704 0L6.352 5.648a1.205 1.205 0 0 0 0 1.704L9.5 10.5",
        },
      ],
      ["path", { d: "M16.5 7.5 19 5" }],
      [
        "path",
        {
          d: "m17.5 10.5 3.148 3.148a1.205 1.205 0 0 1 0 1.704l-2.296 2.296a1.205 1.205 0 0 1-1.704 0L13.5 14.5",
        },
      ],
      ["path", { d: "M9 21a6 6 0 0 0-6-6" }],
      [
        "path",
        {
          d: "M9.352 10.648a1.205 1.205 0 0 0 0 1.704l2.296 2.296a1.205 1.205 0 0 0 1.704 0l4.296-4.296a1.205 1.205 0 0 0 0-1.704l-2.296-2.296a1.205 1.205 0 0 0-1.704 0z",
        },
      ],
    ],
  },
  "radio-tower": {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["path", { d: "M4.9 16.1C1 12.2 1 5.8 4.9 1.9" }],
      ["path", { d: "M7.8 4.7a6.14 6.14 0 0 0-.8 7.5" }],
      ["circle", { cx: "12", cy: "9", r: "2" }],
      ["path", { d: "M16.2 4.8c2 2 2.26 5.11.8 7.47" }],
      ["path", { d: "M19.1 1.9a9.96 9.96 0 0 1 0 14.1" }],
      ["path", { d: "M9.5 18h5" }],
      ["path", { d: "m8 22 4-11 4 11" }],
    ],
  },
  globe: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      ["circle", { cx: "12", cy: "12", r: "10" }],
      ["path", { d: "M12 2a14.5 14.5 0 0 0 0 20 14.5 14.5 0 0 0 0-20" }],
      ["path", { d: "M2 12h20" }],
    ],
  },
  mountain: {
    viewBox: "0 0 24 24",
    paint: "stroke",
    nodes: [
      [
        "path",
        {
          d: "M9.895 2.553a1 1 0 0 0-1.777-.021l-.061.135-6 17A1 1 0 0 0 3 21h18a1 1 0 0 0 .942-1.336l-5-14a1 1 0 0 0-1.717-.296l-1.208 1.993a1 1 0 0 1-1.752-.067z",
        },
      ],
    ],
  },
};

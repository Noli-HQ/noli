import { createLucideIcon } from "lucide-react";

// Small form of the onboarding MeshMark; its inner links clog at 16px, so only the centre remains.
export const MeshIcon = createLucideIcon("noli-mesh", [
  ["path", { d: "M10.75 7.67 5.75 16.33M13.25 7.67 18.25 16.33M7 18.5h10", key: "links" }],
  ["circle", { cx: "12", cy: "5.5", r: "2.5", key: "top" }],
  ["circle", { cx: "4.5", cy: "18.5", r: "2.5", key: "left" }],
  ["circle", { cx: "19.5", cy: "18.5", r: "2.5", key: "right" }],
  [
    "circle",
    { cx: "12", cy: "14.17", r: "1.25", fill: "currentColor", stroke: "none", key: "center" },
  ],
]);

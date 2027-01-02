import { describe, expect, it } from "vite-plus/test";

import {
  DEFAULT_STORED_SIDEBAR_ROW_LAYOUT,
  SIDEBAR_ROW_LAYOUT_GUIDE,
  sidebarRowLayoutProblem,
} from "./sidebarRowLayout.ts";

describe("sidebarRowLayoutProblem", () => {
  it.each([
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, side: [] }, '"side" is not a line'],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, keep: ["bottom,middle"] }, "`keep` must be"],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, middle: ["title:bold"] }, 'not "bold"'],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, middle: ["title", "time"] }, '"time" appears more'],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, middle: [], hidden: ["title"] }, "title cannot"],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, hidden: [] }, "Missing: branch"],
    [{ ...DEFAULT_STORED_SIDEBAR_ROW_LAYOUT, middle: Array(7).fill("spacer") }, "at most 6"],
  ])("refuses %j", (layout, problem) => {
    expect(sidebarRowLayoutProblem(layout)).toContain(problem);
  });

  it("accepts pre-runIn layouts with an empty bottom line and omits runIn from the guide", () => {
    expect(
      sidebarRowLayoutProblem({
        top: ["time"],
        middle: ["title"],
        bottom: [],
        hidden: [
          "projectIcon",
          "projectName",
          "branch",
          "agents",
          "environment",
          "terminals",
          "subagents",
          "pullRequest",
          "issues",
        ],
        keep: ["middle", "bottom"],
      }),
    ).toBeNull();
    expect(SIDEBAR_ROW_LAYOUT_GUIDE).not.toContain("runIn");
  });
});

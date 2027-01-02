import { EnvironmentId, ProjectId } from "@noli/contracts/baseSchemas";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";
import { resolveProjectSettings } from "@noli/shared/projectSettings";
import { describe, expect, it } from "vite-plus/test";

import { isEnvironmentSettingCustomized, settingInheritanceLayers } from "./SettingInheritance";

const environmentId = EnvironmentId.make("laptop");
const projectId = ProjectId.make("project");

describe("settingInheritanceLayers", () => {
  it("labels idle compaction modes and resolves the default layer", () => {
    const cases = [
      [
        { ...DEFAULT_SERVER_SETTINGS, idleCompaction: "onReturn" as const },
        [
          ["environment", "Inherits", false],
          ["built-in", "When you return", true],
        ],
      ],
      [
        { ...DEFAULT_SERVER_SETTINGS, idleCompaction: "beforeCacheExpires" as const },
        [
          ["environment", "Before the cache expires (beta)", true],
          ["built-in", "When you return", false],
        ],
      ],
      [
        { ...DEFAULT_SERVER_SETTINGS, idleCompaction: "off" as const },
        [
          ["environment", "Never", true],
          ["built-in", "When you return", false],
        ],
      ],
      [
        { ...DEFAULT_SERVER_SETTINGS, compactIdleThreads: true },
        [
          ["environment", "Before the cache expires (beta)", true],
          ["built-in", "When you return", false],
        ],
      ],
    ] as const;

    for (const [settings, expected] of cases) {
      const layers = settingInheritanceLayers(
        {
          environmentId,
          label: "Laptop",
          projectId: null,
          ...resolveProjectSettings(settings, projectId),
        },
        settings,
        "idleCompaction",
      );
      expect(layers.map((layer) => [layer.key, layer.value, layer.effective])).toEqual(expected);
      expect(isEnvironmentSettingCustomized(settings, "idleCompaction")).toBe(expected[0][2]);
      expect(isEnvironmentSettingCustomized(settings, "compactIdleThreads")).toBe(expected[0][2]);
    }
  });

  it("shows the pull request templates value, not the writing mode, on the templates row", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      sourceControlWritingStyle: {
        ...DEFAULT_SERVER_SETTINGS.sourceControlWritingStyle,
        mode: "conventional_commits" as const,
        followChangeRequestTemplates: false,
      },
    };
    const layers = settingInheritanceLayers(
      {
        environmentId,
        label: "Laptop",
        projectId: null,
        ...resolveProjectSettings(settings, projectId),
      },
      settings,
      "sourceControlWritingStyle",
      undefined,
      "followChangeRequestTemplates",
    );
    expect(layers.map((layer) => [layer.key, layer.value, layer.effective])).toEqual([
      ["environment", "Off", true],
      ["built-in", "On", false],
    ]);
    const modeOnly = {
      ...DEFAULT_SERVER_SETTINGS,
      sourceControlWritingStyle: {
        ...settings.sourceControlWritingStyle,
        followChangeRequestTemplates: true,
      },
    };
    expect(
      isEnvironmentSettingCustomized(
        modeOnly,
        "sourceControlWritingStyle",
        "followChangeRequestTemplates",
      ),
    ).toBe(false);
  });
  it("treats a project's pull request templates override as inherited on the writing row", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      projectSettingsOverrides: {
        [projectId]: {
          sourceControlWritingStyle: {
            ...DEFAULT_SERVER_SETTINGS.sourceControlWritingStyle,
            followChangeRequestTemplates: false,
          },
        },
      },
    };
    const layers = settingInheritanceLayers(
      {
        environmentId,
        label: "Laptop",
        projectId,
        ...resolveProjectSettings(settings, projectId),
      },
      settings,
      "sourceControlWritingStyle",
      undefined,
      ["mode", "customInstructions"],
    );
    expect(layers.map((layer) => [layer.key, layer.effective])).toEqual([
      ["project", false],
      ["environment", false],
      ["built-in", true],
    ]);
  });

  it("formats containerPreferences archivedRetention and limits fields with localized labels", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      containerPreferences: {
        limits: { cpuCores: 8, memoryGb: 16, pidsLimit: 1024 },
        archivedRetention: "keep" as const,
      },
    };
    const target = {
      environmentId,
      label: "Laptop",
      projectId: null,
      ...resolveProjectSettings(settings, null),
    };

    expect(
      settingInheritanceLayers(
        target,
        settings,
        "containerPreferences",
        undefined,
        "archivedRetention",
      ).map((layer) => [layer.key, layer.value]),
    ).toEqual([
      ["environment", "Keep"],
      ["built-in", "Delete after 30 days"],
    ]);

    expect(
      settingInheritanceLayers(
        target,
        settings,
        "containerPreferences",
        undefined,
        "limits.cpuCores",
      ).map((layer) => [layer.key, layer.value]),
    ).toEqual([
      ["environment", "8 cores"],
      ["built-in", "4 cores"],
    ]);

    expect(
      settingInheritanceLayers(
        target,
        settings,
        "containerPreferences",
        undefined,
        "limits.memoryGb",
      ).map((layer) => [layer.key, layer.value]),
    ).toEqual([
      ["environment", "16 GB"],
      ["built-in", "4 GB"],
    ]);

    expect(
      settingInheritanceLayers(
        target,
        settings,
        "containerPreferences",
        undefined,
        "limits.pidsLimit",
      ).map((layer) => [layer.key, layer.value]),
    ).toEqual([
      ["environment", "1024 processes"],
      ["built-in", "512 processes"],
    ]);
  });
});

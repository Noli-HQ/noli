import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerConfig } from "@noli/contracts/server";
import { describe, expect, it } from "vite-plus/test";

import {
  applyProviderDraft,
  EMPTY_PROVIDER_DRAFT,
  hasProviderDraft,
  providerDraftProblems,
  withProviderDraftText,
} from "./providerInstanceDraft.ts";
import { describeProviderInstance } from "./providerInstanceSettings.ts";

describe("provider instance draft", () => {
  const driver = ProviderDriverKind.make("claudeAgent");
  const describeSaved = (saved: object) =>
    describeProviderInstance({
      config: {
        environment: { label: "Mac", capabilities: {} },
        settings: { providerInstances: {}, projectSettingsOverrides: {} },
      } as unknown as ServerConfig,
      providers: [],
      row: {
        instanceId: ProviderInstanceId.make("claudeAgent"),
        driver,
        isDefault: true,
        explicitInstance: { driver, ...saved },
      },
      projectIds: null,
    });

  it("saves only the typed text, on top of what was saved meanwhile", () => {
    const { instance } = describeSaved({ config: { launchArgs: "--chrome" } });
    const draft = withProviderDraftText(
      EMPTY_PROVIDER_DRAFT,
      instance,
      "config.launchArgs",
      "--no-chrome",
    );

    expect(
      applyProviderDraft(
        draft,
        describeSaved({
          enabled: false,
          config: { launchArgs: "--chrome", autoCompactWindow: "300000" },
        }),
      ),
    ).toEqual({
      driver,
      enabled: false,
      config: { launchArgs: "--no-chrome", autoCompactWindow: "300000" },
    });
    expect(
      hasProviderDraft(withProviderDraftText(draft, instance, "config.launchArgs", "--chrome")),
    ).toBe(false);
  });

  it("names the texts that cannot be saved", () => {
    const description = describeSaved({});
    const draft = withProviderDraftText(
      EMPTY_PROVIDER_DRAFT,
      description.instance,
      "config.autoCompactWindow",
      "50",
    );
    expect([...providerDraftProblems(draft, description)]).toEqual(["config.autoCompactWindow"]);
  });
});

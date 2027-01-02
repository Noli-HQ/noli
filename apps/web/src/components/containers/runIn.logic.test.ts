import type { ContainerEngineStatus } from "@noli/contracts/containers";
import { EnvironmentId, IsoDateTime, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import { ProviderInstanceId } from "@noli/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { defaultsToContainer } from "./containerDefaults";
import { containerNoticeText, waitsForDocker } from "./containerNoticeCopy";
import {
  containerDraftBlock,
  inheritedRunInChange,
  resolveContainerNotices,
  resolveRunInTarget,
  selectedUnsupportedAccounts,
  staysInContainer,
  unreleasedHostFork,
  unsupportedContainerAccounts,
} from "./runIn.logic";

const checkedAt = IsoDateTime.make("2027-01-02T09:00:00.000Z");
const ready: ContainerEngineStatus = {
  status: "ready",
  product: "desktop",
  endpoint: "unix:///var/run/docker.sock",
  retainedDeletes: 0,
  checkedAt,
};
const stopped: ContainerEngineStatus = {
  status: "docker_stopped",
  product: "desktop",
  endpoint: null,
  canLaunchEngine: true,
  detail: null,
  retainedDeletes: 0,
  checkedAt,
};

describe("resolveRunInTarget", () => {
  it.each([
    ["a thread keeps its own target", "host", "container", true, "container", "host"],
    [
      "a draft's Container survives a machine without them",
      null,
      "container",
      false,
      "host",
      "container",
    ],
    ["a draft's Host beats a Container default", null, "host", true, "container", "host"],
    ["an open draft follows the default", null, undefined, true, "container", "container"],
    ["a default means nothing without containers", null, undefined, false, "container", "host"],
  ] as const)(
    "%s",
    (_label, threadTarget, draftTarget, containersSupported, defaultTarget, want) => {
      expect(
        resolveRunInTarget({ threadTarget, draftTarget, containersSupported, defaultTarget }),
      ).toBe(want);
    },
  );
});

describe("inheritedRunInChange", () => {
  it.each([
    ["adopts a Container default", undefined, false, true, "container", "container"],
    [
      "drops an inherited Container once the default is Host",
      "container",
      false,
      true,
      "host",
      null,
    ],
    ["never touches the user's own choice", "container", true, false, "host", undefined],
    [
      "writes nothing when the draft already follows",
      "container",
      false,
      true,
      "container",
      undefined,
    ],
  ] as const)(
    "%s",
    (_label, draftTarget, draftTargetExplicit, containersSupported, defaultTarget, want) => {
      expect(
        inheritedRunInChange({
          draftTarget,
          draftTargetExplicit,
          containersSupported,
          defaultTarget,
        }),
      ).toBe(want);
    },
  );
});

describe("containerDraftBlock", () => {
  const draft = {
    target: "container",
    containersSupported: true,
    isGitProject: true,
    engineStatus: ready,
  } as const;
  it.each([
    ["starts when everything is ready", {}, null],
    ["starts while the engine is still being read", { engineStatus: null }, null],
    ["a Host draft is never blocked", { target: "host", engineStatus: stopped }, null],
    [
      "the machine has no containers",
      { containersSupported: false },
      { kind: "machine_unsupported" },
    ],
    ["the folder is not a repository", { isGitProject: false }, { kind: "needs_git" }],
    ["Docker is stopped", { engineStatus: stopped }, { kind: "engine", issue: "docker_stopped" }],
  ] as const)("%s", (_label, change, want) => {
    expect(containerDraftBlock({ ...draft, ...change })).toEqual(want);
  });
});

describe("container accounts", () => {
  const claude = ProviderInstanceId.make("claude");
  const codex = ProviderInstanceId.make("codex");
  const unknown = ProviderInstanceId.make("unknown");
  const accounts = [
    { instanceId: claude, displayName: "Claude", snapshot: { containerSupport: "supported" } },
    { instanceId: codex, displayName: "Codex", snapshot: { containerSupport: "unsupported" } },
    { instanceId: unknown, displayName: "Other", snapshot: {} },
  ] as const;

  it("names every selected account a container cannot run, including one the server says nothing about", () => {
    const unsupported = unsupportedContainerAccounts("container", accounts);
    expect(selectedUnsupportedAccounts(unsupported, [claude, codex, unknown, codex])).toEqual([
      "Codex",
      "Other",
    ]);
    expect(unsupportedContainerAccounts("host", accounts).size).toBe(0);
  });
});

describe("resolveContainerNotices", () => {
  const thread = { needsRebuild: false, engineIssue: null, pendingRestart: false } as const;

  it("shows a draft's blocker before its account problem", () => {
    expect(
      resolveContainerNotices({
        target: "container",
        draftBlock: { kind: "engine", issue: "docker_stopped" },
        thread: null,
        unsupportedAccounts: ["Codex"],
      }),
    ).toEqual([{ kind: "engine", issue: "docker_stopped", phase: "draft" }]);
  });

  it.each([
    [
      "waits for Docker before asking for a rebuild",
      { needsRebuild: true, engineIssue: "docker_stopped" },
      ["engine"],
    ],
    [
      "asks for a rebuild before a restart",
      { needsRebuild: true, pendingRestart: true },
      ["needs_rebuild"],
    ],
    ["offers the restart settings wait for", { pendingRestart: true }, ["pending_restart"]],
  ] as const)("%s", (_label, change, kinds) => {
    const notices = resolveContainerNotices({
      target: "container",
      draftBlock: null,
      thread: { ...thread, ...change },
      unsupportedAccounts: [],
    });
    expect(notices.map((notice) => notice.kind)).toEqual(kinds);
  });

  it("says nothing on the host", () => {
    expect(
      resolveContainerNotices({
        target: "host",
        draftBlock: null,
        thread: { ...thread, pendingRestart: true },
        unsupportedAccounts: ["Codex"],
      }),
    ).toEqual([]);
  });
});

describe("staysInContainer", () => {
  const toContainers = { containersSupported: true, defaultTarget: "container" } as const;
  const toHost = { containersSupported: true, defaultTarget: "host" } as const;
  it.each([
    ["the user's Container survives any move", "container", true, false, toHost, true],
    ["an automatic move keeps an inherited Container", "container", false, true, toHost, true],
    ["a machine picked by hand applies its own default", "container", false, false, toHost, false],
    ["and that default can be Container", undefined, false, false, toContainers, true],
    ["the user's Host survives a Container default", "host", true, false, toContainers, false],
  ] as const)("%s", (_label, draftTarget, draftTargetExplicit, automatic, destination, want) => {
    expect(staysInContainer({ draftTarget, draftTargetExplicit, automatic, destination })).toBe(
      want,
    );
  });
});

describe("containerNoticeText on a started thread", () => {
  // Only a stopped Docker is watched for, so nothing else may promise to go on by itself.
  it.each([
    ["docker_stopped", "Waiting for Docker on Studio.", true],
    ["docker_missing", "Docker isn't installed on Studio.", false],
    ["rootless_docker", "This Docker engine doesn't support Noli's shared folders.", false],
    [
      "windows_containers",
      "Docker on Studio is set to Windows containers. Switch it to Linux containers.",
      false,
    ],
    ["broker_error", "Noli's container service isn't responding on Studio.", false],
  ] as const)("%s", (issue, text, waits) => {
    const notice = { kind: "engine", phase: "thread", issue } as const;
    expect(containerNoticeText(notice, "Studio")).toBe(text);
    expect(waitsForDocker(notice)).toBe(waits);
  });
});

describe("unreleasedHostFork", () => {
  const served = {
    operationId: "op",
    sourceThreadId: ThreadId.make("source"),
    commitSha: "abc",
    digest: "digest",
    heldCount: 2,
    releasedAt: null,
  };
  it.each([
    [
      "goes by this client's note until the server answers",
      undefined,
      3,
      { heldCount: 3, confirmed: false },
    ],
    ["then by what the server holds", served, 3, { heldCount: 2, confirmed: true }],
    ["a release on another client clears the note", { ...served, releasedAt: checkedAt }, 3, null],
    ["a thread that is no fork holds nothing", null, 3, null],
  ] as const)("%s", (_label, answer, remembered, want) => {
    expect(unreleasedHostFork(answer, remembered)).toEqual(want);
  });
});

describe("defaultsToContainer", () => {
  const machine = EnvironmentId.make("studio");
  const defaults = { studio: { machine: "container", projects: { site: "host" } } } as const;
  it.each([
    ["the machine's default", machine, "app", true],
    ["a project's own default wins", machine, "site", false],
    ["a machine without containers", EnvironmentId.make("laptop"), "app", false],
  ] as const)("%s", (_label, environmentId, projectId, want) => {
    expect(defaultsToContainer(defaults, environmentId, ProjectId.make(projectId))).toBe(want);
  });
});

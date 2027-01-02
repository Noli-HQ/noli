import { scopeThreadRef } from "@noli/client-runtime/environment";
import type { EnvironmentThreadShell } from "@noli/client-runtime/state/shell";
import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerActualState } from "@noli/contracts/containers";
import type { DesktopPreviewBridge } from "@noli/contracts/ipc";
import type { PreviewSessionSnapshot } from "@noli/contracts/preview";
import { DEFAULT_CLIENT_SETTINGS, type ClientSettings } from "@noli/contracts/settings";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import type * as Atom from "effect/reactivity/Atom";
import { describe, expect, it, vi } from "vite-plus/test";

import { act, fakeTimers, render } from "../../test/render";

const mocks = vi.hoisted(() => ({
  getClientSettings: vi.fn<() => Promise<ClientSettings | null>>(),
  setClientSettings: vi.fn<(settings: ClientSettings) => Promise<void>>(),
  createTab: vi.fn<DesktopPreviewBridge["createTab"]>(),
  closeTab: vi.fn<DesktopPreviewBridge["closeTab"]>(),
  registerWebview: vi.fn<DesktopPreviewBridge["registerWebview"]>(),
  getPreviewConfig: vi.fn<DesktopPreviewBridge["getPreviewConfig"]>(),
  closeContainerPreview: vi.fn<NonNullable<DesktopPreviewBridge["closeContainerPreview"]>>(),
}));

vi.mock(import("~/env"), async (original) => ({ ...(await original()), isElectron: true }));

vi.mock(import("~/state/session"), async (original) => ({
  ...(await original()),
  useEnvironmentScope: () => true,
}));

vi.mock(import("~/localApi"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    ensureLocalApi: () => ({ ...actual.ensureLocalApi(), persistence: mocks as never }),
  };
});

// The Electron desktop bridge; a browser has none.
vi.mock(import("~/components/preview/previewBridge"), async (original) => ({
  ...(await original()),
  previewBridge: {
    createTab: mocks.createTab,
    closeTab: mocks.closeTab,
    registerWebview: mocks.registerWebview,
    getPreviewConfig: mocks.getPreviewConfig,
    closeContainerPreview: mocks.closeContainerPreview,
    onStateChange: () => () => {},
  } as never,
}));

vi.mock(import("~/components/preview/usePreviewBridge"), async (original) => ({
  ...(await original()),
  usePreviewBridge: () => undefined,
}));

// The threads and the container state a connected server would stream.
const served = vi.hoisted(() => ({
  shells: null as unknown,
  containerState: null as unknown,
}));

vi.mock(import("~/state/threads"), async (original) => {
  const actual = await original();
  const { Atom } = await import("effect/reactivity");
  served.shells = Atom.keepAlive(Atom.make<ReadonlyMap<string, unknown>>(new Map()));
  return {
    ...actual,
    environmentThreadShells: {
      ...actual.environmentThreadShells,
      quietThreadShellAtom: (ref) =>
        Atom.make((get): EnvironmentThreadShell | null => {
          const shells = get(served.shells as Atom.Atom<ReadonlyMap<string, unknown>>);
          return (shells.get(ref.threadId) ?? null) as never;
        }),
    },
  };
});

vi.mock(import("~/state/containers"), async (original) => {
  const actual = await original();
  const { Atom, AsyncResult } = await import("effect/reactivity");
  served.containerState = Atom.keepAlive(Atom.make(AsyncResult.initial()));
  return {
    ...actual,
    containerEnvironment: {
      ...actual.containerEnvironment,
      state: () => served.containerState,
      listBlocked: { permissionAtom: () => Atom.make(true) },
    } as never,
  };
});

import {
  __resetClientSettingsPersistenceForTests,
  ensureClientSettingsHydrated,
} from "~/hooks/useSettings";
import { reconcilePreviewServerSessions, resetPreviewStateForTests } from "~/previewStateStore";
import { appAtomRegistry, AppAtomRegistryProvider } from "~/rpc/atomRegistry";
import { containerPreviewHost, containerPreviewUrl } from "./previewContainer";
import { ElectronBrowserHost } from "./ElectronBrowserHost";

const threadRef = scopeThreadRef(
  EnvironmentId.make("host-webview-order"),
  ThreadId.make("thread-webview-order"),
);

const snapshot = (tabId: string, updatedAt: string): PreviewSessionSnapshot => ({
  threadId: threadRef.threadId,
  tabId,
  navStatus: { _tag: "Success", url: `https://example.com/${tabId}`, title: tabId },
  canGoBack: false,
  canGoForward: false,
  updatedAt,
});

const shell = (executionTarget: "host" | "container", parentThreadId: ThreadId | null = null) => ({
  executionTarget,
  lineage: {
    parentThreadId,
    relationshipToParent: parentThreadId === null ? null : "subagent",
  },
});

const serveShells = (entries: ReadonlyArray<readonly [string, ReturnType<typeof shell>]>) =>
  appAtomRegistry.set(
    served.shells as Atom.Writable<ReadonlyMap<string, unknown>>,
    new Map(entries),
  );

const serveContainer = (result: AsyncResult.AsyncResult<unknown>) =>
  appAtomRegistry.set(
    served.containerState as Atom.Writable<AsyncResult.AsyncResult<unknown>>,
    result,
  );

const containerIs = (actualState: ContainerActualState) =>
  act(() => serveContainer(AsyncResult.success({ record: { actualState } })));

function setup(): Disposable {
  __resetClientSettingsPersistenceForTests();
  mocks.getClientSettings.mockReset().mockResolvedValue(DEFAULT_CLIENT_SETTINGS);
  mocks.setClientSettings.mockReset().mockResolvedValue(undefined);
  mocks.createTab.mockReset().mockResolvedValue(undefined);
  mocks.closeTab.mockReset().mockResolvedValue(undefined);
  mocks.registerWebview.mockReset().mockResolvedValue(undefined);
  mocks.closeContainerPreview.mockReset().mockResolvedValue(undefined);
  serveShells([[threadRef.threadId, shell("host")]]);
  serveContainer(AsyncResult.initial());
  mocks.getPreviewConfig.mockReset().mockResolvedValue({
    partition: "persist:noli-preview-default",
    webPreferences: "contextIsolation=yes",
    preloadUrl: null,
  });
  return {
    [Symbol.dispose]() {
      resetPreviewStateForTests();
      __resetClientSettingsPersistenceForTests();
    },
  };
}

async function renderHost() {
  await using stack = new AsyncDisposableStack();
  const screen = stack.use(
    await render(
      <AppAtomRegistryProvider>
        <ElectronBrowserHost />
      </AppAtomRegistryProvider>,
    ),
  );
  // Unmounting releases each tab on a close timer; run it now so it never fires in a later test.
  stack.defer(async () => {
    using _timers = fakeTimers();
    await screen.unmount();
    await vi.advanceTimersByTimeAsync(0);
  });
  await act(() => ensureClientSettingsHydrated());
  const environment = stack.move();
  return { container: screen.container, [Symbol.asyncDispose]: () => environment.disposeAsync() };
}

describe("ElectronBrowserHost", () => {
  it("never moves a tab's webview when the server reorders tabs by last update", async () => {
    using _state = setup();
    reconcilePreviewServerSessions(threadRef, {
      sessions: [
        snapshot("tab_7", "2026-01-01T00:00:01.000Z"),
        snapshot("tab_8", "2026-01-01T00:00:02.000Z"),
      ],
      serverEpoch: "server-a",
      revision: 1,
    });
    await using screen = await renderHost();

    const host = screen.container.querySelector("[data-electron-browser-host]")!;
    const webviews = () => [...host.querySelectorAll("webview")];
    const before = webviews();
    expect(before.map((node) => node.getAttribute("data-preview-server-tab")).toSorted()).toEqual([
      "tab_7",
      "tab_8",
    ]);

    // Electron destroys a webview's guest when its element leaves the DOM, so a reorder that
    // detaches and re-inserts the element blanks the tab.
    const detached: Node[] = [];
    const observer = new MutationObserver((records) => {
      for (const record of records) detached.push(...record.removedNodes);
    });
    observer.observe(host, { childList: true, subtree: true });

    await act(async () => {
      reconcilePreviewServerSessions(threadRef, {
        sessions: [
          snapshot("tab_8", "2026-01-01T00:00:02.000Z"),
          snapshot("tab_7", "2026-01-01T00:00:03.000Z"),
        ],
        serverEpoch: "server-a",
        revision: 2,
      });
    });
    observer.takeRecords().forEach((record) => detached.push(...record.removedNodes));
    observer.disconnect();

    expect(detached).toEqual([]);
    const after = webviews();
    expect(after).toHaveLength(2);
    expect(after.every((node, index) => node.isSameNode(before[index]!))).toBe(true);
  });

  const openTab = (url: string, ref = threadRef) =>
    reconcilePreviewServerSessions(ref, {
      sessions: [
        {
          ...snapshot("tab_1", "2026-01-01T00:00:01.000Z"),
          navStatus: { _tag: "Success", url, title: "App" },
        },
      ],
      serverEpoch: "server-a",
      revision: 1,
    });
  const webview = (screen: { readonly container: Element }) =>
    screen.container.querySelector("webview");

  it("gives a Host thread's tab its profile's session and no container", async () => {
    using _state = setup();
    // A machine of its own, because the profile's session outlives the tabs of an earlier test.
    const environmentId = EnvironmentId.make("host-thread-session");
    openTab("http://localhost:5173/", scopeThreadRef(environmentId, threadRef.threadId));
    await using screen = await renderHost();

    await expect.poll(() => webview(screen)?.getAttribute("src")).toBe("http://localhost:5173/");
    const calls = mocks.getPreviewConfig.mock.calls.filter(([id]) => id === environmentId);
    expect(calls).not.toHaveLength(0);
    for (const call of calls) expect(call[3]).toBeUndefined();
    expect(mocks.closeContainerPreview).not.toHaveBeenCalled();
  });

  it("gives a subagent's tab its parent's container, at the container's own name", async () => {
    using _state = setup();
    const owner = ThreadId.make("thread-with-container");
    // The subagent's own target says nothing: the server reads the thread that owns the container.
    serveShells([
      [threadRef.threadId, shell("host", owner)],
      [owner, shell("container")],
    ]);
    openTab("http://localhost:5173/app?tab=1");
    {
      await using screen = await renderHost();

      await expect
        .poll(() => webview(screen)?.getAttribute("src"))
        .toBe(`http://${containerPreviewHost(owner)}:5173/app?tab=1`);
      for (const call of mocks.getPreviewConfig.mock.calls) {
        expect(call[3]).toEqual({ threadId: owner, host: containerPreviewHost(owner) });
      }
    }
    await vi.waitFor(() =>
      expect(mocks.closeContainerPreview).toHaveBeenCalledWith(threadRef.environmentId, owner),
    );
  });

  it("loads nothing until it knows whether the thread runs in a container", async () => {
    using _state = setup();
    serveShells([]);
    openTab("http://localhost:5173/");
    await using screen = await renderHost();

    expect(webview(screen)).toBeNull();
    expect(mocks.getPreviewConfig).not.toHaveBeenCalled();
  });

  it("closes the way into a container when it stops, keeps the page, and opens it again", async () => {
    using _state = setup();
    serveShells([[threadRef.threadId, shell("container")]]);
    openTab("http://localhost:5173/");
    {
      await using screen = await renderHost();
      await containerIs("running");
      await expect.poll(() => webview(screen)).not.toBeNull();
      const page = webview(screen);
      const opened = mocks.getPreviewConfig.mock.calls.length;
      expect(mocks.closeContainerPreview).not.toHaveBeenCalled();

      await containerIs("stopped");
      expect(mocks.closeContainerPreview).toHaveBeenCalledExactlyOnceWith(
        threadRef.environmentId,
        threadRef.threadId,
      );
      expect(mocks.getPreviewConfig).toHaveBeenCalledTimes(opened);
      expect(webview(screen)).toBe(page);

      mocks.closeContainerPreview.mockClear();
      await containerIs("running");
      expect(mocks.closeContainerPreview).not.toHaveBeenCalled();
      expect(mocks.getPreviewConfig).toHaveBeenCalledTimes(opened + 1);
      expect(webview(screen)).toBe(page);
    }
    // The last tab is gone with the host.
    await vi.waitFor(() => expect(mocks.closeContainerPreview).toHaveBeenCalledOnce());
  });
});

describe("containerPreviewUrl", () => {
  const container = ThreadId.make("thread-1");
  // The server's `containerPreviewHost` for this thread; the desktop dials no other local name.
  const host = "4b0a5fefc328e6b9257bc535.localhost";
  it.each([
    ["http://localhost:3000/a?b#c", `http://${host}:3000/a?b#c`],
    ["http://127.0.0.1:3000/", `http://${host}:3000/`],
    ["http://[::1]:3000/", `http://${host}:3000/`],
    ["http://0.0.0.0:3000/", `http://${host}:3000/`],
    [`http://${host}:3000/`, `http://${host}:3000/`],
    ["https://example.com/", "https://example.com/"],
    ["about:blank", "about:blank"],
  ])("loads %s as %s", (url, want) => {
    expect(containerPreviewUrl(container, url)).toBe(want);
    expect(containerPreviewUrl(null, url)).toBe(url);
  });
});

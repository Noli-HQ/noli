import { type MeshCommand, MeshError, type MeshStatus } from "@noli/contracts/mesh";
import * as Effect from "effect/Effect";
import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { appAtomRegistry, AppAtomRegistryProvider } from "~/rpc/atomRegistry";
import { fakeTimers, render } from "../../test/render";

const FUTURE_MS = 4_102_444_800_000;
const ID = "a".repeat(64);

const apiState = vi.hoisted(() => ({
  commands: [] as MeshCommand[],
  runImpl: null as ((command: MeshCommand) => Effect.Effect<MeshStatus, MeshError>) | null,
}));

const statusWithWindow = (pairingWindowUntilMs: number | null): MeshStatus => ({
  available: true,
  enabled: true,
  state: "online",
  authUrl: null,
  error: null,
  instanceId: ID,
  name: "this-machine",
  ipcVersion: 9,
  lan: {
    enabled: true,
    state: "online",
    pairingWindowUntilMs,
    currentNetworks: [],
    trustedNetworks: [],
    error: null,
  },
  tailscale: {
    enabled: false,
    state: "disabled",
    controlUrl: "",
    authUrl: null,
    error: null,
  },
  peers: [],
  servers: [],
  controllers: [],
  pairings: [],
});

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- stub helper HTTP calls to observe open/close pairing-window sequencing.
vi.mock(import("./api"), async (original) => ({
  ...(await original()),
  run: ((command: MeshCommand) => {
    apiState.commands.push(command);
    if (apiState.runImpl !== null) return apiState.runImpl(command);
    return Effect.succeed(
      statusWithWindow(command._tag === "openPairingWindow" ? FUTURE_MS : null),
    );
  }) as never,
}));

import { MeshPairingPanel, useManualLanPairingWindow } from "./MeshPairingHint";
import { meshPairingWindowOwnerAtom, resetPairingWindowStateForTests } from "./state";

function PairingHarness({
  initialWindowUntilMs,
  initialShowPanel = true,
}: {
  readonly initialWindowUntilMs: number | null;
  readonly initialShowPanel?: boolean;
}) {
  const [windowUntilMs, setWindowUntilMs] = useState<number | null>(initialWindowUntilMs);
  const [showPanel, setShowPanel] = useState(initialShowPanel);
  const manualWindow = useManualLanPairingWindow(true, windowUntilMs);

  return (
    <div>
      <button type="button" onClick={() => setShowPanel((value) => !value)}>
        {showPanel ? "Leave Pair" : "Enter Pair"}
      </button>
      <button type="button" onClick={() => setWindowUntilMs(FUTURE_MS)}>
        Push window open
      </button>
      <button type="button" onClick={() => setWindowUntilMs(null)}>
        Push window closed
      </button>
      <button
        type="button"
        onClick={() => {
          void manualWindow.open().then(() => setWindowUntilMs(FUTURE_MS));
        }}
      >
        Open manual outside
      </button>
      {showPanel ? (
        <MeshPairingPanel
          instanceId={ID}
          ipc9
          lanOnline
          pairingWindowUntilMs={windowUntilMs}
          manualWindow={{
            ...manualWindow,
            open: async () => {
              await manualWindow.open();
              setWindowUntilMs(FUTURE_MS);
            },
            close: async () => {
              await manualWindow.close();
              setWindowUntilMs(null);
            },
          }}
        />
      ) : null}
    </div>
  );
}

function setup(
  runImpl: ((command: MeshCommand) => Effect.Effect<MeshStatus, MeshError>) | null = null,
) {
  apiState.commands = [];
  apiState.runImpl = runImpl;
  resetPairingWindowStateForTests();
  appAtomRegistry.set(meshPairingWindowOwnerAtom, null);
}

describe("MeshPairingPanel LAN pairing-window ownership", () => {
  it("borrows an already-open manual LAN window without closing it on leave", async () => {
    setup();
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={null} initialShowPanel={false} />
      </AppAtomRegistryProvider>,
    );

    await userEvent.click(page.getByRole("button", { name: "Open manual outside" }));
    await vi.waitFor(() => expect(apiState.commands).toEqual([{ _tag: "openPairingWindow" }]));

    await userEvent.click(page.getByRole("button", { name: "Enter Pair" }));
    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
    // Borrowing never opens a second window.
    expect(apiState.commands).toEqual([{ _tag: "openPairingWindow" }]);

    await userEvent.click(page.getByRole("button", { name: "Leave Pair" }));
    // Manual window remains open when leaving Pair.
    expect(apiState.commands).toEqual([{ _tag: "openPairingWindow" }]);
  });

  it("borrows an external or CLI-opened window without calling open or close", async () => {
    setup();
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={FUTURE_MS} initialShowPanel />
      </AppAtomRegistryProvider>,
    );

    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Leave Pair" }));
    expect(apiState.commands).toEqual([]);
  });

  it("promotes a QR-opened window to manual, latches expiry on close, and does not resurrect expired QR", async () => {
    setup();
    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={null} initialShowPanel />
      </AppAtomRegistryProvider>,
    );

    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Push window open" }));

    await userEvent.click(page.getByRole("button", { name: "Let another machine pair" }));
    await expect.element(page.getByRole("button", { name: "Close pairing window" })).toBeVisible();

    await userEvent.click(page.getByRole("button", { name: "Close pairing window" }));
    await expect.element(page.getByText("Code expired")).toBeVisible();

    // Reopening a window must NOT resurrect the expired QR without an explicit "Show a new code".
    await userEvent.click(page.getByRole("button", { name: "Push window open" }));
    await expect.element(page.getByText("Code expired")).toBeVisible();
  });

  it("restores QR ownership if promoting to manual fails so leaving Pair still closes the window", async () => {
    let openCalls = 0;
    setup((command) => {
      if (command._tag === "openPairingWindow") {
        openCalls += 1;
        if (openCalls === 1) return Effect.succeed(statusWithWindow(FUTURE_MS));
        return Effect.fail(new MeshError({ reason: "unavailable", detail: "helper busy" }));
      }
      return Effect.succeed(statusWithWindow(null));
    });

    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={null} initialShowPanel />
      </AppAtomRegistryProvider>,
    );

    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
    await userEvent.click(page.getByRole("button", { name: "Let another machine pair" }));
    await expect.element(page.getByText("helper busy")).toBeVisible();

    // Leaving Pair still closes the QR-owned window.
    await userEvent.click(page.getByRole("button", { name: "Leave Pair" }));
    await vi.waitFor(() =>
      expect(apiState.commands.map((cmd) => cmd._tag)).toEqual([
        "openPairingWindow",
        "openPairingWindow",
        "closePairingWindow",
      ]),
    );
  });

  it("emits exactly one close on mid-open unmount and opens fresh instead of borrowing a stale pre-close push", async () => {
    let resolveDelayedOpen: ((status: MeshStatus) => void) | null = null;
    let resolveDelayedClose: ((status: MeshStatus) => void) | null = null;
    let openCalls = 0;
    setup((command) => {
      if (command._tag === "openPairingWindow") {
        openCalls += 1;
        if (openCalls === 1) {
          return Effect.promise(
            () =>
              new Promise<MeshStatus>((resolve) => {
                resolveDelayedOpen = resolve;
              }),
          );
        }
        return Effect.succeed(statusWithWindow(FUTURE_MS));
      }
      return Effect.promise(
        () =>
          new Promise<MeshStatus>((resolve) => {
            resolveDelayedClose = resolve;
          }),
      );
    });

    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={null} initialShowPanel />
      </AppAtomRegistryProvider>,
    );

    await vi.waitFor(() => expect(resolveDelayedOpen).not.toBeNull());
    // Push the stale future expiry into state, then leave Pair while open is still in flight.
    await userEvent.click(page.getByRole("button", { name: "Push window open" }));
    await userEvent.click(page.getByRole("button", { name: "Leave Pair" }));
    resolveDelayedOpen!(statusWithWindow(FUTURE_MS));

    // Only ONE closePairingWindow is dispatched while held pending.
    await vi.waitFor(() => expect(resolveDelayedClose).not.toBeNull());
    expect(apiState.commands.map((cmd) => cmd._tag)).toEqual([
      "openPairingWindow",
      "closePairingWindow",
    ]);

    // Re-enter Pair while close is still unresolved and stale FUTURE_MS is still in props.
    await userEvent.click(page.getByRole("button", { name: "Enter Pair" }));
    resolveDelayedClose!(statusWithWindow(null));

    // Must open a fresh window rather than borrowing the stale pre-close FUTURE_MS.
    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
    expect(apiState.commands.map((cmd) => cmd._tag)).toEqual([
      "openPairingWindow",
      "closePairingWindow",
      "openPairingWindow",
    ]);
  });

  it("clears an expired QR while regenerating a new code over a deferred open response", async () => {
    using _timers = fakeTimers();
    let resolveRegenerate: ((status: MeshStatus) => void) | null = null;
    let openCalls = 0;
    const baseTime = 1_700_000_000_000;
    vi.setSystemTime(baseTime);
    setup((command) => {
      if (command._tag === "openPairingWindow") {
        openCalls += 1;
        if (openCalls === 1) {
          return Effect.succeed(statusWithWindow(baseTime + 5_000));
        }
        return Effect.promise(
          () =>
            new Promise<MeshStatus>((resolve) => {
              resolveRegenerate = resolve;
            }),
        );
      }
      return Effect.succeed(statusWithWindow(null));
    });

    await using _screen = await render(
      <AppAtomRegistryProvider>
        <PairingHarness initialWindowUntilMs={null} initialShowPanel />
      </AppAtomRegistryProvider>,
    );

    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();

    // Advance past the first QR's 5s deadline so it expires naturally.
    await vi.advanceTimersByTimeAsync(6_000);
    await expect.element(page.getByRole("button", { name: "Show a new code" })).toBeVisible();

    // Click "Show a new code" while the second open is deferred.
    await userEvent.click(page.getByRole("button", { name: "Show a new code" }));
    await vi.waitFor(() => expect(resolveRegenerate).not.toBeNull());
    await expect.element(page.getByText("Preparing code…")).toBeVisible();
    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .not.toBeInTheDocument();

    // Resolving the deferred open renders the fresh QR instead of re-expiring.
    resolveRegenerate!(statusWithWindow(baseTime + 600_000));
    await expect
      .element(page.getByRole("img", { name: "Pairing code for Noli Mobile" }))
      .toBeVisible();
  });
});

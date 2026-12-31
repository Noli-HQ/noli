import { AuthOrchestrationReadScope, type AuthSessionState } from "@noli/contracts/auth";
import type { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type { FriendsAction, FriendsState } from "@noli/contracts/friends";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Exit from "effect/Exit";
import { describe, expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import "~/index.css";
import { toastManager } from "~/components/ui/toast";
import { render } from "../../../test/render";

type ShutdownState = {
  hosts: Array<{
    environmentId: EnvironmentId;
    label: string;
    key: string | undefined;
    state: FriendsState | null;
    status: "loading" | "ready" | "error";
  }>;
  loadingLabels: string[];
  failedLabels: string[];
};

const mocks = vi.hoisted(() => ({
  friendsEnabled: true,
  shutdownState: {
    hosts: [],
    loadingLabels: [],
    failedLabels: [],
  } as ShutdownState,
  confirmResult: true,
  confirmCalls: [] as string[],
  updateCalls: [] as Array<Record<string, unknown>>,
  actionCalls: [] as Array<{ environmentId: EnvironmentId; input: FriendsAction }>,
  actionExit: ((_args: { environmentId: EnvironmentId; input: FriendsAction }) =>
    Exit.succeed(undefined)) as (args: {
    environmentId: EnvironmentId;
    input: FriendsAction;
  }) => Exit.Exit<unknown, unknown>,
}));

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- renders the Friends Labs row without a router context.
vi.mock(import("@tanstack/react-router"), async (original) => ({
  ...(await original()),
  Link: (({ children, to, ...rest }: { children?: React.ReactNode; to?: string }) => (
    <a href={to} {...rest}>
      {children}
    </a>
  )) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- drives Friends shutdown host states without live WebSockets.
vi.mock(import("~/state/friends"), async (original) => ({
  ...(await original()),
  useFriendsShutdownState: (() => mocks.shutdownState) as never,
  openFriends: vi.fn(),
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records scoped client setting writes directly.
vi.mock(import("./useScopedSettings"), async (original) => ({
  ...(await original()),
  useScopedSettings: (() => ({ friendsEnabled: mocks.friendsEnabled })) as never,
  useUpdateScopedSettings: (() => (patch: Record<string, unknown>) => {
    mocks.updateCalls.push(patch);
    if (typeof patch.friendsEnabled === "boolean") mocks.friendsEnabled = patch.friendsEnabled;
  }) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- stubs settings search highlight metadata for isolated row rendering.
vi.mock(import("./settingsSearch"), async (original) => ({
  ...(await original()),
  useSearchableSetting: (() => () => ({ id: "friends-beta", title: "Friends" })) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- intercepts Friends RPC actions without a server connection.
vi.mock(import("~/state/use-atom-command"), () => ({
  useAtomCommand: (() => async (args: { environmentId: EnvironmentId; input: FriendsAction }) => {
    mocks.actionCalls.push(args);
    return mocks.actionExit(args);
  }) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- drives confirmation dialog acceptance and cancellation deterministically.
vi.mock(import("~/confirmDialog"), () => ({
  requestConfirmDialog: async (message: string) => {
    mocks.confirmCalls.push(message);
    return mocks.confirmResult;
  },
}));

import {
  classifyFriendsShutdownEnvironments,
  classifyFriendsShutdownSessions,
} from "~/state/friends";
import { FriendsRow } from "./LabsSettingsPanel";

const ENV_A = "env-a" as EnvironmentId;
type ShareRow = FriendsState["shares"][number];

function resetMocks() {
  mocks.friendsEnabled = true;
  mocks.shutdownState = { hosts: [], loadingLabels: [], failedLabels: [] };
  mocks.confirmResult = true;
  mocks.confirmCalls.length = 0;
  mocks.updateCalls.length = 0;
  mocks.actionCalls.length = 0;
  mocks.actionExit = () => Exit.succeed(undefined);
}

function friendsState(overrides: Partial<FriendsState> = {}): FriendsState {
  return {
    allowed: true,
    manage: true,
    join: true,
    enabled: false,
    entrance: { state: "off" },
    name: "Host A",
    connected: 0,
    friends: [],
    shares: [],
    connections: [],
    ...overrides,
  };
}

describe("LabsSettingsPanel FriendsRow shutdown safety", () => {
  it("refuses to turn off Friends while a connected host is still loading or failed", async () => {
    resetMocks();
    using toast = vi.spyOn(toastManager, "add");
    mocks.shutdownState = {
      hosts: [
        { environmentId: ENV_A, label: "Studio", key: undefined, state: null, status: "loading" },
      ],
      loadingLabels: ["Studio"],
      failedLabels: [],
    };
    await using screen = await render(<FriendsRow />);
    await userEvent.click(page.getByRole("switch", { name: "Friends" }));

    expect(mocks.updateCalls).toEqual([]);
    expect(mocks.actionCalls).toEqual([]);
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "error",
        title: "Still checking Friends status on Studio. Try again in a moment.",
      }),
    );

    toast.mockClear();
    mocks.shutdownState = {
      hosts: [
        { environmentId: ENV_A, label: "Studio", key: undefined, state: null, status: "error" },
      ],
      loadingLabels: [],
      failedLabels: ["Studio"],
    };
    await screen.rerender(<FriendsRow />);
    await userEvent.click(page.getByRole("switch", { name: "Friends" }));

    expect(mocks.updateCalls).toEqual([]);
    expect(mocks.actionCalls).toEqual([]);
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "error",
        title: "Could not check Friends status on Studio. Try again before turning off Friends.",
      }),
    );
  });

  it("confirms and stops non-mesh local shares, honoring cancel and RPC failures", async () => {
    resetMocks();
    using toast = vi.spyOn(toastManager, "add");
    const activeLocalShareState = friendsState({
      enabled: true,
      manage: true,
      shares: [
        {
          shareId: "share-1" as ShareRow["shareId"],
          threadId: "thread-1" as ThreadId,
          title: "Shared thread",
          friendId: "friend-1",
          waiting: 0,
          updatedAt: "2026-01-01T00:00:00.000Z",
        },
      ],
    });
    mocks.shutdownState = {
      hosts: [
        {
          environmentId: ENV_A,
          label: "Studio",
          key: undefined,
          state: activeLocalShareState,
          status: "ready",
        },
      ],
      loadingLabels: [],
      failedLabels: [],
    };

    // Cancelling confirmation leaves Friends enabled and sends no RPCs.
    mocks.confirmResult = false;
    await using _screen = await render(<FriendsRow />);
    await userEvent.click(page.getByRole("switch", { name: "Friends" }));
    expect(mocks.confirmCalls).toHaveLength(1);
    expect(mocks.actionCalls).toEqual([]);
    expect(mocks.updateCalls).toEqual([]);

    // Partial failure (stopAll succeeds, disable fails) keeps Friends enabled and alerts.
    mocks.confirmResult = true;
    mocks.actionExit = ({ input }) =>
      input.type === "disable" ? Exit.fail("disable_failed") : Exit.succeed(undefined);
    await userEvent.click(page.getByRole("switch", { name: "Friends" }));
    expect(mocks.actionCalls).toEqual([
      { environmentId: ENV_A, input: { type: "stopAll" } },
      { environmentId: ENV_A, input: { type: "disable" } },
    ]);
    expect(mocks.updateCalls).toEqual([]);
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({
        type: "error",
        title: "Could not turn off Friends on Studio.",
      }),
    );

    // Succeeding sends stopAll + disable and turns Friends off.
    mocks.actionCalls.length = 0;
    mocks.actionExit = () => Exit.succeed(undefined);
    await userEvent.click(page.getByRole("switch", { name: "Friends" }));
    expect(mocks.actionCalls).toEqual([
      { environmentId: ENV_A, input: { type: "stopAll" } },
      { environmentId: ENV_A, input: { type: "disable" } },
    ]);
    expect(mocks.updateCalls).toEqual([{ friendsEnabled: false }]);
  });

  it("treats connected machines with unresolved serverConfig or pending sessions as loading", () => {
    const envs = [
      { label: "Unloaded", connection: { phase: "connected" }, serverConfig: null },
      {
        label: "FriendsHost",
        connection: { phase: "connected" },
        serverConfig: { environment: { capabilities: { friends: true } } },
      },
      {
        label: "NoFriends",
        connection: { phase: "connected" },
        serverConfig: { environment: { capabilities: { friends: false } } },
      },
      { label: "Offline", connection: { phase: "offline" }, serverConfig: null },
    ];
    const envResult = classifyFriendsShutdownEnvironments(true, envs);
    expect(envResult.unresolvedConfigLabels).toEqual(["Unloaded"]);
    expect(envResult.supported.map((e) => e.label)).toEqual(["FriendsHost"]);
    expect(classifyFriendsShutdownEnvironments(false, envs)).toEqual({
      supported: [],
      unresolvedConfigLabels: [],
    });

    const session = (scopes: ReadonlyArray<string>): AuthSessionState =>
      ({
        authenticated: true,
        scopes,
      }) as unknown as AuthSessionState;
    const sessionResult = classifyFriendsShutdownSessions([
      { env: { label: "Loading" }, session: AsyncResult.initial() },
      { env: { label: "Denied" }, session: AsyncResult.success(session([])) },
      { env: { label: "Failed" }, session: AsyncResult.fail("network") },
      {
        env: { label: "Readable" },
        session: AsyncResult.success(session([AuthOrchestrationReadScope])),
      },
    ]);
    expect(sessionResult.loadingLabels).toEqual(["Loading"]);
    expect(sessionResult.failedLabels).toEqual(["Failed"]);
    expect(sessionResult.readable.map((e) => e.label)).toEqual(["Readable"]);
  });
});

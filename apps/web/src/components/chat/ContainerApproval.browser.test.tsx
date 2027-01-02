import { RegistryContext } from "@effect/atom-react";
import type { ChildThreadApproval } from "@noli/client-runtime/state/thread-requests";
import {
  AuthAccessWriteScope,
  type AuthEnvironmentScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthTerminalOperateScope,
} from "@noli/contracts/auth";
import { EnvironmentId, RuntimeRequestId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ContainerApprovalDetail } from "@noli/contracts/containers";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import { expect, it, vi } from "vite-plus/test";

import "~/index.css";
import { grantedSession } from "../../../test/grantedSession";
import { render } from "../../../test/render";

const state = vi.hoisted(() => ({
  session: null as unknown,
  approvalsAtom: null as unknown,
  run: vi.fn(),
}));

// oxlint-disable-next-line noli/no-mock-soup-in-tests -- a signed-in session with chosen scopes, without a server.
vi.mock(import("@noli/client-runtime/state/session"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    createEnvironmentSessionAtoms: ((runtime: never) => ({
      ...actual.createEnvironmentSessionAtoms(runtime),
      sessionStateAtom: () => state.session,
    })) as never,
  };
});
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- records the answer sent to the server that holds the request.
vi.mock(import("../../state/use-atom-command"), async (original) => ({
  ...(await original()),
  useAtomCommand: ((command: { readonly label?: string }) => (value: unknown) =>
    state.run(command.label, value)) as never,
}));
// oxlint-disable-next-line noli/no-mock-soup-in-tests -- a child thread's pending approval, without its projection.
vi.mock(import("../../state/threads"), async (original) => ({
  ...(await original()),
  childThreadApprovalsAtom: (() => state.approvalsAtom) as never,
}));

import { appAtomRegistry } from "../../rpc/atomRegistry";
import { ChildThreadApprovals } from "./ChildThreadApprovals";

const site: ContainerApprovalDetail = {
  _tag: "site",
  host: "registry.example.com",
  port: 443,
  answers: ["decline", "allowThread", "allowProject"],
};
const folder: ContainerApprovalDetail = {
  _tag: "folder",
  path: "/data/fixtures",
  requestedMode: "rw",
  answers: ["decline", "allowRo", "allowRw"],
};

function setup(
  environment: string,
  detail: ContainerApprovalDetail,
  scopes: ReadonlyArray<AuthEnvironmentScope>,
) {
  const thread = {
    environmentId: EnvironmentId.make(environment),
    threadId: ThreadId.make("child"),
  };
  state.session = grantedSession(scopes);
  state.approvalsAtom = Atom.make<ReadonlyArray<ChildThreadApproval>>([
    {
      thread,
      title: "Compile task",
      approval: {
        requestId: RuntimeRequestId.make("request"),
        requestKind: "container",
        container: detail,
        createdAt: "2027-01-02T09:00:00.000Z",
        responseCapability: "server",
      },
    },
  ]);
  state.run.mockReset().mockResolvedValue(AsyncResult.success(undefined));
  return {
    thread,
    ui: (
      <RegistryContext.Provider value={appAtomRegistry}>
        <ChildThreadApprovals threadRef={thread} onOpenThread={() => {}} />
      </RegistryContext.Provider>
    ),
  };
}

const owner = [
  AuthOrchestrationReadScope,
  AuthOrchestrationOperateScope,
  AuthTerminalOperateScope,
  AuthAccessWriteScope,
];

it.each([
  ["Decline", "decline"],
  ["Allow for this thread", "allowThread"],
  ["Always for this project", "allowProject"],
] as const)("answers a site request with %s", async (name, answer) => {
  const { thread, ui } = setup(`env-site-${answer}`, site, owner);
  await using screen = await render(ui);
  await screen.getByRole("button", { name }).click();
  expect(state.run).toHaveBeenCalledWith("environment-data:containers:answer-approval", {
    environmentId: thread.environmentId,
    input: { threadId: thread.threadId, requestId: "request", answer },
  });
  // A site cannot be allowed for one request: an install makes many.
  await expect.element(screen.getByRole("button", { name: /once/i })).not.toBeInTheDocument();
});

it("answers a folder request with less than the agent asked for", async () => {
  const { thread, ui } = setup("env-folder", folder, owner);
  await using screen = await render(ui);
  await expect.element(screen.getByRole("button", { name: "Allow read and write" })).toBeVisible();
  await screen.getByRole("button", { name: "Allow read only" }).click();
  expect(state.run).toHaveBeenCalledWith("environment-data:containers:answer-approval", {
    environmentId: thread.environmentId,
    input: { threadId: thread.threadId, requestId: "request", answer: "allowRo" },
  });
});

it("keeps the project-wide answer from a connection that may not change access", async () => {
  const { ui } = setup("env-operator", site, [
    AuthOrchestrationReadScope,
    AuthOrchestrationOperateScope,
    AuthTerminalOperateScope,
  ]);
  await using screen = await render(ui);
  await expect.element(screen.getByRole("button", { name: "Allow for this thread" })).toBeVisible();
  await expect
    .element(screen.getByRole("button", { name: "Always for this project" }))
    .not.toBeInTheDocument();
});

it("shows a guest the request without any answer", async () => {
  const { ui } = setup("env-guest", site, [AuthOrchestrationReadScope]);
  await using screen = await render(ui);
  await expect
    .element(
      screen.getByText("Answering container requests needs terminal access to this machine."),
    )
    .toBeVisible();
  await expect
    .element(screen.getByRole("region", { name: "Approval from Compile task" }))
    .toHaveTextContent("registry.example.com:443");
  await expect.element(screen.getByRole("button", { name: "Decline" })).not.toBeInTheDocument();
});

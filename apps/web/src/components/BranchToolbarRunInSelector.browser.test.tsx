import { EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import { scopeProjectRef } from "@noli/client-runtime/environment";
import { expect, it } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";
import { render } from "../../test/render";
import { DraftId, useComposerDraftStore } from "../composerDraftStore";
import { BranchToolbarRunInSelector } from "./BranchToolbarRunInSelector";

const draftId = DraftId.make("draft-run-in");
const readDraft = () => useComposerDraftStore.getState().getDraftSession(draftId);

function setup() {
  useComposerDraftStore
    .getState()
    .setLogicalProjectDraftThreadId(
      "project-run-in",
      scopeProjectRef(EnvironmentId.make("env"), ProjectId.make("project")),
      draftId,
      { threadId: ThreadId.make("thread-run-in"), envMode: "local", executionTarget: null },
    );
}

function Selector({ isGitProject = true }: { readonly isGitProject?: boolean }) {
  const target = useComposerDraftStore(
    (store) => store.getDraftSession(draftId)?.executionTarget ?? "host",
  );
  return (
    <BranchToolbarRunInSelector
      runIn={{
        target,
        machine: {
          known: true,
          containersSupported: true,
          defaultTarget: "host",
          label: "Studio",
          os: "darwin",
        },
      }}
      draftTarget={draftId}
      isGitProject={isGitProject}
    />
  );
}

it("gives a Container draft its own worktree, and Host its old workspace back", async () => {
  setup();
  await using screen = await render(<Selector />, { router: false }); // no routes involved
  const trigger = screen.getByRole("combobox", { name: "Run in" });

  await trigger.click();
  await page.getByRole("option", { name: /^Container/ }).click();
  await expect.element(trigger).toHaveTextContent("Container");
  expect(readDraft()).toMatchObject({
    executionTarget: "container",
    executionTargetExplicit: true,
    envMode: "worktree",
    worktreePath: null,
  });

  await trigger.click();
  await page.getByRole("option", { name: /^Host/ }).click();
  await expect.element(trigger).toHaveTextContent("Host");
  expect(readDraft()).toMatchObject({ executionTarget: "host", envMode: "local" });
});

it("does not offer Container for a folder without Git, and says why", async () => {
  setup();
  await using screen = await render(<Selector isGitProject={false} />, { router: false }); // no routes involved
  await screen.getByRole("combobox", { name: "Run in" }).click();
  const container = page.getByRole("option", { name: /^Container/ });
  await expect.element(container).toHaveAttribute("aria-disabled", "true");
  await expect.element(container).toHaveTextContent("Containers need a Git project.");
});

/// <reference lib="dom" />
import { expect } from "e2e";

import { test, WEB } from "./noli.ts";

test(
  "Going back once after repeated Noli home clicks returns to the thread",
  WEB,
  async ({ noli, app, browser, screen }) => {
    const project = await noli.project("demo");
    const thread = await noli.thread({ project, title: "First work", messages: ["First start"] });
    await noli.open(thread);
    await screen.getByText("First start", { exact: true }).waitFor({ timeout: 60_000 });
    const threadPath = await browser.evaluate(() => location.pathname);

    const home = screen.getByRole("link", "Noli home");
    for (let click = 0; click < 4; click++) {
      await home.click();
      await browser.waitForURL(/\/draft\//);
      await browser.locator("[data-draft-project-trigger]").waitFor();
    }

    await browser.back();
    await app.screenshot("after-one-back");
    await expect.poll(() => browser.evaluate(() => location.pathname)).toBe(threadPath);
  },
);

import { expect, it } from "vite-plus/test";

import { containerPaletteActions } from "./CommandPaletteContainerItems.logic";

const everything = {
  read: true,
  restart: true,
  rebuild: true,
  importCommits: true,
  continueOnHost: true,
};
const nothing = {
  read: false,
  restart: false,
  rebuild: false,
  importCommits: false,
  continueOnHost: false,
};

it.each([
  [
    "a container thread gets every permitted command",
    { threadTarget: "container", can: everything },
    [
      "show",
      "restart",
      "rebuild",
      "import-commits",
      "continue-on-host",
      "new-host-thread",
      "settings",
    ],
  ],
  [
    "a viewer gets only what reads",
    { threadTarget: "container", offersHostThread: false, can: { ...nothing, read: true } },
    ["show", "settings"],
  ],
  [
    "a Host thread gets no command of the thread's own",
    { threadTarget: "host", can: everything },
    ["new-host-thread", "settings"],
  ],
  [
    "no machine with containers, no commands",
    {
      threadTarget: null,
      offersHostThread: false,
      anyMachineServesContainers: false,
      can: everything,
    },
    [],
  ],
] as const)("%s", (_label, input, want) => {
  expect(
    containerPaletteActions({
      offersHostThread: true,
      anyMachineServesContainers: true,
      ...input,
    }),
  ).toEqual(want);
});

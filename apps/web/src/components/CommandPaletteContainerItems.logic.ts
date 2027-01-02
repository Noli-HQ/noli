import type { ExecutionTarget } from "@noli/contracts/containers";

export type ContainerPaletteAction =
  | "show"
  | "restart"
  | "rebuild"
  | "import-commits"
  | "continue-on-host"
  | "new-host-thread"
  | "settings";

/** The container commands that can do something from here, in palette order. */
export function containerPaletteActions(input: {
  /** The open thread, or null without one or while its machine does not serve containers. */
  readonly threadTarget: ExecutionTarget | null;
  /** The project a new thread would open in is on a machine that serves containers. */
  readonly offersHostThread: boolean;
  readonly anyMachineServesContainers: boolean;
  readonly can: {
    readonly read: boolean;
    readonly restart: boolean;
    readonly rebuild: boolean;
    readonly importCommits: boolean;
    readonly continueOnHost: boolean;
  };
}): ReadonlyArray<ContainerPaletteAction> {
  const { can } = input;
  const inContainer = input.threadTarget === "container";
  return [
    ...(inContainer && can.read ? (["show"] as const) : []),
    ...(inContainer && can.restart ? (["restart"] as const) : []),
    ...(inContainer && can.rebuild ? (["rebuild"] as const) : []),
    ...(inContainer && can.importCommits ? (["import-commits"] as const) : []),
    ...(inContainer && can.continueOnHost ? (["continue-on-host"] as const) : []),
    ...(input.offersHostThread ? (["new-host-thread"] as const) : []),
    ...(input.anyMachineServesContainers ? (["settings"] as const) : []),
  ];
}

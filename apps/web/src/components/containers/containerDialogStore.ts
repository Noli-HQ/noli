import type { ScopedThreadRef } from "@noli/contracts/environment";
import * as Atom from "effect/reactivity/Atom";

import { appAtomRegistry } from "~/rpc/atomRegistry";

interface ContainerDialogRequest {
  readonly kind: "rebuild" | "continue-on-host" | "held-files";
  readonly threadRef: ScopedThreadRef;
}

/** Hosted once at the root, so the composer's notices and Cmd-K can open it. */
export const containerDialogRequestAtom = Atom.make<ContainerDialogRequest | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("container:dialog"),
);

export function openContainerDialog(request: ContainerDialogRequest): void {
  appAtomRegistry.set(containerDialogRequestAtom, request);
}

export function closeContainerDialog(): void {
  appAtomRegistry.set(containerDialogRequestAtom, null);
}

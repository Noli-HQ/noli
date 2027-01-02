import { scopedThreadKey } from "@noli/client-runtime/environment";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { create } from "zustand";
import { createJSONStorage, persist } from "zustand/middleware";

import { resolveStorage } from "../../lib/storage";

const MAX_REMEMBERED_FORKS = 50;

/**
 * Host threads this client started from a container, with the number of files each held back then.
 * It fills the time until the server says what the fork holds, and answers for a server that
 * cannot. A fork without held files still keeps the project's commands off.
 */
const useHostForkStore = create<{
  readonly heldByThreadKey: Readonly<Record<string, number>>;
}>()(
  persist(() => ({ heldByThreadKey: {} }), {
    name: "noli:container-host-forks:v1",
    storage: createJSONStorage(() =>
      resolveStorage(typeof window !== "undefined" ? window.localStorage : undefined),
    ),
  }),
);

function withoutFork(held: Readonly<Record<string, number>>, key: string) {
  const { [key]: _removed, ...others } = held;
  return others;
}

export function rememberHostFork(threadRef: ScopedThreadRef, heldCount: number): void {
  const key = scopedThreadKey(threadRef);
  useHostForkStore.setState((state) => ({
    heldByThreadKey: Object.fromEntries(
      [...Object.entries(withoutFork(state.heldByThreadKey, key)), [key, heldCount] as const].slice(
        -MAX_REMEMBERED_FORKS,
      ),
    ),
  }));
}

/** Drops a fork once its files are released, or when the user dismisses its notice. */
export function forgetHostFork(threadRef: ScopedThreadRef): void {
  useHostForkStore.setState((state) => ({
    heldByThreadKey: withoutFork(state.heldByThreadKey, scopedThreadKey(threadRef)),
  }));
}

export function useRememberedHostFork(threadRef: ScopedThreadRef | null): number | null {
  return useHostForkStore((state) =>
    threadRef === null ? null : (state.heldByThreadKey[scopedThreadKey(threadRef)] ?? null),
  );
}

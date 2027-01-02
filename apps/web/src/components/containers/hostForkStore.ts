import { scopedThreadKey } from "@noli/client-runtime/environment";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { create } from "zustand";
import { createJSONStorage, persist } from "zustand/middleware";

import { resolveStorage } from "../../lib/storage";

const MAX_REMEMBERED_FORKS = 50;

/**
 * Host threads started from a container on this client that are not released yet, with the number
 * of files each holds back. A fork without held files still keeps the project's commands off.
 * Neither the thread's shell nor a container stream says so for a Host thread, so the client that
 * confirmed the fork remembers it.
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

/** How many files an unreleased fork holds back, or null for any other thread. */
export function useUnreleasedHostFork(threadRef: ScopedThreadRef | null): number | null {
  return useHostForkStore((state) =>
    threadRef === null ? null : (state.heldByThreadKey[scopedThreadKey(threadRef)] ?? null),
  );
}

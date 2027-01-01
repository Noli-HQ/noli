// Live in-memory registry updated by ContainerStore when SQLite hydrates or mutates confined
// worktrees, so low-level host spawners below SQLite stay guarded without circular layer deps.
const confinedRootsByThread = new Map<string, ReadonlyArray<string>>();
const confinedRootSet = new Set<string>();

const rebuild = () => {
  confinedRootSet.clear();
  for (const entries of confinedRootsByThread.values()) {
    for (const entry of entries) confinedRootSet.add(entry);
  }
};

export const setConfinedWorktreeRoots = (threadId: string, roots: ReadonlyArray<string>): void => {
  if (roots.length === 0) {
    if (confinedRootsByThread.delete(threadId)) rebuild();
    return;
  }
  confinedRootsByThread.set(threadId, roots);
  rebuild();
};

export const clearAllConfinedWorktreeRoots = (): void => {
  confinedRootsByThread.clear();
  confinedRootSet.clear();
};

export const currentConfinedWorktreeRoots = (): ReadonlySet<string> => confinedRootSet;

// oxlint-disable effecttsgo/node-builtin-import -- synchronous path matching below Effect Path for host spawner/fs guards.
// Live in-memory registry updated by ContainerStore when SQLite hydrates or mutates confined
// worktrees, so low-level host spawners and file backstops below SQLite stay guarded without
// circular layer dependencies.
import * as NodePath from "node:path";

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

export interface ConfinedRootMatch {
  readonly threadId: string;
  readonly matchedRoot: string;
  readonly relativePath: string;
}

const normalizeForCompare = (value: string, caseInsensitive: boolean): string => {
  const resolved = NodePath.resolve(value);
  return caseInsensitive ? resolved.toLowerCase() : resolved;
};

/**
 * Synchronous O(1)-when-empty lookup mapping a normalized/resolved path back to its owning
 * confined container thread and root-relative POSIX path (`""` when targeting the root itself).
 */
export const matchConfinedWorktreeRoot = (
  candidatePath: string,
  caseInsensitive: boolean,
): ConfinedRootMatch | null => {
  if (confinedRootsByThread.size === 0) return null;
  const resolvedCandidate = NodePath.resolve(candidatePath);
  const normCandidate = normalizeForCompare(resolvedCandidate, caseInsensitive);

  for (const [threadId, roots] of confinedRootsByThread) {
    for (const root of roots) {
      const resolvedRoot = NodePath.resolve(root);
      const normRoot = normalizeForCompare(resolvedRoot, caseInsensitive);
      if (normCandidate === normRoot) {
        return { threadId, matchedRoot: resolvedRoot, relativePath: "" };
      }
      const prefix = normRoot.endsWith(NodePath.sep) ? normRoot : `${normRoot}${NodePath.sep}`;
      if (normCandidate.startsWith(prefix)) {
        const rel = NodePath.relative(resolvedRoot, resolvedCandidate)
          .split(NodePath.sep)
          .join("/");
        return { threadId, matchedRoot: resolvedRoot, relativePath: rel };
      }
    }
  }
  return null;
};

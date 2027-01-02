// oxlint-disable effecttsgo/node-builtin-import -- synchronous path matching below Effect Path for host spawner/fs guards.
// Live in-memory registry updated by ContainerStore when SQLite hydrates or mutates confined
// worktrees, so low-level host spawners and file backstops below SQLite stay guarded without
// circular layer dependencies.
import * as NodePath from "node:path";

export const CONTAINER_WORKSPACE_REF_PREFIX = "noli-container-workspace://";

export const containerWorkspaceRef = (threadId: string, relativePath = ""): string => {
  const encodedId = encodeURIComponent(threadId);
  const cleaned = relativePath.replace(/^\/+/, "");
  return cleaned.length === 0
    ? `${CONTAINER_WORKSPACE_REF_PREFIX}${encodedId}`
    : `${CONTAINER_WORKSPACE_REF_PREFIX}${encodedId}/${cleaned}`;
};

export const isContainerWorkspaceRef = (value: string): boolean =>
  value.startsWith(CONTAINER_WORKSPACE_REF_PREFIX);

export const parseContainerWorkspaceRef = (
  value: string,
): { readonly threadId: string; readonly relativePath: string } | null => {
  if (!value.startsWith(CONTAINER_WORKSPACE_REF_PREFIX)) return null;
  const rest = value.slice(CONTAINER_WORKSPACE_REF_PREFIX.length);
  if (rest.length === 0) return null;
  const slash = rest.indexOf("/");
  const rawId = slash < 0 ? rest : rest.slice(0, slash);
  const relativePath = slash < 0 ? "" : rest.slice(slash + 1).replace(/^\/+/, "");
  if (rawId.length === 0) return null;
  try {
    const threadId = decodeURIComponent(rawId);
    return threadId.length === 0 ? null : { threadId, relativePath };
  } catch {
    return null;
  }
};

const confinedRootsByThread = new Map<string, ReadonlyArray<string>>();
const confinedRootSet = new Set<string>();
const activeContainerTerminalsByThread = new Map<string, number>();

export const registerActiveContainerTerminal = (threadId: string): void => {
  activeContainerTerminalsByThread.set(
    threadId,
    (activeContainerTerminalsByThread.get(threadId) ?? 0) + 1,
  );
};

export const unregisterActiveContainerTerminal = (threadId: string): void => {
  const prev = activeContainerTerminalsByThread.get(threadId) ?? 0;
  if (prev <= 1) activeContainerTerminalsByThread.delete(threadId);
  else activeContainerTerminalsByThread.set(threadId, prev - 1);
};

export const hasActiveContainerTerminal = (threadId: string): boolean =>
  (activeContainerTerminalsByThread.get(threadId) ?? 0) > 0;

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
 * Bidirectional overlap lookup matching when `candidatePath` is inside a confined root OR is an
 * ancestor containing a confined root (blocking recursive remove/copy/rename/watch on parent dirs).
 */
export const matchConfinedWorktreeOverlap = (
  candidatePath: string,
  caseInsensitive: boolean,
): ConfinedRootMatch | null => {
  if (confinedRootsByThread.size === 0) return null;
  const inside = matchConfinedWorktreeRoot(candidatePath, caseInsensitive);
  if (inside !== null) return inside;
  const resolvedCandidate = NodePath.resolve(candidatePath);
  const normCandidate = normalizeForCompare(resolvedCandidate, caseInsensitive);
  const candidatePrefix = normCandidate.endsWith(NodePath.sep)
    ? normCandidate
    : `${normCandidate}${NodePath.sep}`;
  for (const [threadId, roots] of confinedRootsByThread) {
    for (const root of roots) {
      const resolvedRoot = NodePath.resolve(root);
      const normRoot = normalizeForCompare(resolvedRoot, caseInsensitive);
      if (normRoot.startsWith(candidatePrefix)) {
        return { threadId, matchedRoot: resolvedRoot, relativePath: "" };
      }
    }
  }
  return null;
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

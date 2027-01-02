/**
 * Which files of a container's commit stay out of a Host checkout until a person releases them:
 * everything a harness, Git, a shell or the project's own commands would run or obey by itself.
 */

export type HeldPathReason =
  | "agent_config"
  | "agent_instructions"
  | "mcp_servers"
  | "git_config"
  | "git_hooks"
  | "project_config"
  | "shell_environment"
  | "editor_config"
  | "project_command"
  | "symlink_target";

/** Names held at any depth, as a folder, a file or a symlink. Every name here is lower-case ASCII. */
const HELD_NAMES: ReadonlyMap<string, HeldPathReason> = new Map([
  [".claude", "agent_config"],
  [".codex", "agent_config"],
  [".agent", "agent_config"],
  [".agents", "agent_config"],
  [".cursor", "agent_config"],
  [".gemini", "agent_config"],
  [".opencode", "agent_config"],
  ["opencode.json", "agent_config"],
  ["opencode.jsonc", "agent_config"],
  ["agents.md", "agent_instructions"],
  ["agents.override.md", "agent_instructions"],
  ["claude.md", "agent_instructions"],
  ["claude.local.md", "agent_instructions"],
  ["gemini.md", "agent_instructions"],
  [".mcp.json", "mcp_servers"],
  [".gitattributes", "git_config"],
  [".gitmodules", "git_config"],
  [".husky", "git_hooks"],
  [".githooks", "git_hooks"],
  ["noli.json", "project_config"],
  [".envrc", "shell_environment"],
  [".vscode", "editor_config"],
]);

// The code points HFS+ ignores in a name, as Git's own `.git` check lists them.
const IGNORED_IN_NAMES = /[\u200c-\u200f\u202a-\u202e\u206a-\u206f\ufeff]/gu;

/**
 * A name as the least strict of our file systems compares it: without case, Unicode form or the
 * code points HFS+ ignores, and without the trailing dots, spaces and streams Windows drops.
 * Folding too much only holds one file more.
 */
const foldName = (name: string) =>
  name
    .replace(IGNORED_IN_NAMES, "")
    .normalize("NFKC")
    .toUpperCase()
    .toLowerCase()
    .replace(/:.*$/u, "")
    .replace(/[. ]+$/u, "");

const foldPath = (path: string) => path.split("/").map(foldName).join("/");

/** Why a path is held by its own name, or undefined. */
export const heldReasonOf = (path: string): HeldPathReason | undefined => {
  for (const name of path.split("/")) {
    const reason = HELD_NAMES.get(foldName(name));
    if (reason !== undefined) return reason;
  }
  return undefined;
};

/** Whether `path` is `held` or lies below it, compared as a case-insensitive file system would. */
export const isAtOrBelow = (path: string, held: string) => {
  const folded = foldPath(path);
  const root = foldPath(held);
  return folded === root || folded.startsWith(`${root}/`);
};

/**
 * Where a symlink at `linkPath` points inside the repository. Null when it leaves the repository,
 * and "" when it names the repository's root.
 */
export const symlinkTargetInRepository = (linkPath: string, target: string): string | null => {
  if (target.startsWith("/") || /^[A-Za-z]:/u.test(target)) return null;
  const parts = linkPath.split("/").slice(0, -1);
  for (const part of target.replaceAll("\\", "/").split("/")) {
    if (part === "" || part === ".") continue;
    if (part !== "..") parts.push(part);
    else if (parts.pop() === undefined) return null;
  }
  return parts.join("/");
};

/** Bounds the pairs below; no real command names this many files. */
const MAX_COMMAND_WORDS = 200;

/**
 * Repository paths a project's setup, settle and layout commands could name: each word, also read
 * from every folder the command names, as in `cd apps/web && ./setup.sh`. The caller keeps those
 * that exist in the commit.
 */
export const commandPathCandidates = (commands: ReadonlyArray<string>): ReadonlyArray<string> => {
  const candidates = new Set<string>();
  for (const command of commands) {
    const words = command
      // `$PWD/` and the like name the worktree itself.
      .replaceAll(/\$\{?\w+\}?\//gu, "")
      .split(/[\s"'`;&|()<>={}$]+/u)
      .flatMap((word) => symlinkTargetInRepository("", word) ?? [])
      .filter((word) => word !== "")
      .slice(0, MAX_COMMAND_WORDS);
    for (const word of words) {
      candidates.add(word);
      for (const folder of words) if (folder !== word) candidates.add(`${folder}/${word}`);
    }
  }
  return [...candidates];
};

/** An ASCII letter as both its cases, and a space or control, which ends a line, as any one byte. */
const patternCharacter = (character: string) => {
  if (/^[A-Za-z]$/u.test(character)) {
    return `[${character.toLowerCase()}${character.toUpperCase()}]`;
  }
  if (character.length === 1 && character.charCodeAt(0) <= 0x20) return "?";
  return /[\\*?[\]!#]/u.test(character) ? `\\${character}` : character;
};

const patternText = (path: string) => Array.from(path, patternCharacter).join("");

/**
 * Sparse-checkout lines that exclude held files, to append after the project's own: the last match
 * wins. Each needs both forms. Git matches files below an excluded folder again, so a project's own
 * `*.json` would otherwise bring `.claude/settings.json` back.
 */
export const heldSparsePatterns = (extraPaths: ReadonlyArray<string>): ReadonlyArray<string> => [
  ...[...HELD_NAMES.keys()].map(patternText).flatMap((name) => [`!${name}`, `!**/${name}/**`]),
  ...extraPaths.map(patternText).flatMap((path) => [`!/${path}`, `!/${path}/**`]),
];

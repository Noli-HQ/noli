/**
 * Pure classification behind scripts/upstream-report.ts and scripts/upstream-sync.ts: commit
 * titles, the security boundaries and harness paths of `.noli-prototype/UPSTREAM.md`, merge
 * conflicts and the release facts a report lists. Paths are upstream's, before the rename.
 */

export interface ConventionalTitle {
  /** The conventional type, lower case; `other` when the title is not conventional. */
  readonly type: string;
  readonly scopes: ReadonlyArray<string>;
  readonly breaking: boolean;
  readonly subject: string;
}

const CONVENTIONAL_TITLE = /^([A-Za-z]+)(?:\(([^)]*)\))?(!)?:\s*(.+)$/;

export const parseConventionalTitle = (title: string): ConventionalTitle => {
  const match = CONVENTIONAL_TITLE.exec(title.trim());
  if (match === null) return { type: "other", scopes: [], breaking: false, subject: title.trim() };
  const [, type = "", scope, bang, subject = ""] = match;
  return {
    type: type.toLowerCase(),
    scopes: (scope ?? "")
      .split(/[,|]/)
      .map((part) => part.trim())
      .filter(Boolean),
    breaking: bang !== undefined,
    subject,
  };
};

/** Section 6: where a security fix lands, since upstream does not label one. */
export const SECURITY_BOUNDARIES: ReadonlyArray<{
  readonly name: string;
  readonly pattern: RegExp;
}> = [
  {
    name: "Sessions, scopes, pairing",
    pattern: /^(?:apps\/server\/src\/auth\/|packages\/client-runtime\/src\/authorization(?:\/|\.))/,
  },
  {
    name: "Desktop IPC, preload, protocol handler",
    pattern: /^apps\/desktop\/src\/(?:ipc\/|electron\/|preload\.ts$)/,
  },
  {
    name: "The server's HTTP and WebSocket entry",
    pattern: /^apps\/server\/src\/(?:server|ws)\.ts$/,
  },
  { name: "MCP", pattern: /^apps\/server\/src\/mcp\// },
];

export const securityBoundaryOf = (path: string): string | undefined =>
  SECURITY_BOUNDARIES.find((boundary) => boundary.pattern.test(path))?.name;

export const HARNESSES = ["Claude", "Codex", "Antigravity", "OpenCode"] as const;
export type Harness = (typeof HARNESSES)[number];

const HARNESS_PATTERNS: Readonly<Record<Harness, RegExp>> = {
  Claude: /^apps\/server\/src\/(?:provider\/Drivers|orchestration-v2\/Adapters)\/claude/i,
  Codex:
    /^(?:apps\/server\/src\/(?:provider\/Drivers|orchestration-v2\/Adapters)\/codex|packages\/effect-codex-app-server\/)/i,
  Antigravity:
    /^(?:apps\/server\/src\/(?:provider\/Drivers|orchestration-v2\/Adapters)\/antigravity|packages\/provider-acp\/)/i,
  OpenCode:
    /^(?:apps\/server\/src\/orchestration-v2\/Adapters\/opencode|packages\/provider-opencode\/)/i,
};

export const harnessOf = (path: string): Harness | undefined =>
  HARNESSES.find((harness) => HARNESS_PATTERNS[harness].test(path));

const MIGRATIONS_DIR = "apps/server/src/persistence/Migrations/";

/** A database migration upstream added (`A` in `--name-status`), not its test. */
export const isNewMigration = (status: string, path: string): boolean =>
  status.startsWith("A") && path.startsWith(MIGRATIONS_DIR) && !isTestFile(path);

export const isTestFile = (path: string): boolean =>
  /(?:^|\/)__tests__\/|\.(?:test|spec)\.[A-Za-z]+$/.test(path);

export const LOCKFILE = "pnpm-lock.yaml";

/**
 * The fork's edit of one file since the previous renamed release. A cut only removes lines; a
 * trim removes more than it adds and adds five lines or fewer (UPSTREAM.md section 1).
 */
export type ForkShape = "unchanged" | "cut" | "trim" | "addition";

export const forkShape = (added: number, removed: number): ForkShape => {
  if (added === 0 && removed === 0) return "unchanged";
  if (added === 0) return "cut";
  if (added <= 5 && removed > added) return "trim";
  return "addition";
};

export type ConflictKind =
  | "test"
  | "lockfile"
  | "deleted-by-upstream"
  | "deleted-by-fork"
  | "content";
export type Resolution = "take-upstream" | "merge-keys" | "manual";

export interface ConflictInput {
  readonly path: string;
  /** Whether git left the fork's stage (2) and upstream's stage (3) of the path. */
  readonly fork: boolean;
  readonly upstream: boolean;
  /** Lines the fork added and removed since the merge base; undefined for a binary file. */
  readonly forkAdded: number | undefined;
  readonly forkRemoved: number | undefined;
}

export interface ConflictClassification {
  readonly path: string;
  readonly kind: ConflictKind;
  readonly forkShape: ForkShape | "binary";
  readonly upstreamDeleted: boolean;
  readonly forkDeleted: boolean;
  /** What the rules of UPSTREAM.md section 3 step 7 settle; `manual` waits for a person. */
  readonly resolution: Resolution;
}

/** Section 3 step 7: classify one conflicted path and pick the mechanical resolution, if any. */
export const classifyConflict = (input: ConflictInput): ConflictClassification => {
  const shape =
    input.forkAdded === undefined || input.forkRemoved === undefined
      ? "binary"
      : forkShape(input.forkAdded, input.forkRemoved);
  const upstreamDeleted = !input.upstream;
  const forkDeleted = !input.fork;
  const kind: ConflictKind =
    input.path === LOCKFILE
      ? "lockfile"
      : isTestFile(input.path)
        ? "test"
        : upstreamDeleted
          ? "deleted-by-upstream"
          : forkDeleted
            ? "deleted-by-fork"
            : "content";
  const mechanical =
    kind === "lockfile" ||
    (kind === "test" && !forkDeleted && (shape === "cut" || shape === "trim"));
  const keyed = isCatalog(input.path) || /(?:^|\/)package\.json$/.test(input.path);
  return {
    path: input.path,
    kind,
    forkShape: shape,
    upstreamDeleted,
    forkDeleted,
    resolution: mechanical
      ? "take-upstream"
      : keyed && !upstreamDeleted && !forkDeleted
        ? "merge-keys"
        : "manual",
  };
};

/** A translation catalog: one entry per English message, keyed by its hash. */
export const isCatalog = (path: string): boolean => /\/i18n\/translations\/[^/]+\.json$/.test(path);

type JsonObject = { readonly [key: string]: unknown };
const isJsonObject = (value: unknown): value is JsonObject =>
  typeof value === "object" && value !== null && !Array.isArray(value);

export interface KeyClash {
  /** Path of a key both sides changed differently. The merge holds the fork's side. */
  readonly key: string;
  readonly forkDeleted: boolean;
}

export interface KeyMerge {
  readonly merged: JsonObject;
  readonly clashes: ReadonlyArray<KeyClash>;
}

/** Merges two edits of one JSON object key by key, in upstream's order, then the fork's own keys. */
export const mergeJsonKeys = (
  base: JsonObject,
  fork: JsonObject,
  upstream: JsonObject,
): KeyMerge => {
  const clashes: Array<KeyClash> = [];
  const same = (left: unknown, right: unknown) => JSON.stringify(left) === JSON.stringify(right);
  const merge = (b: JsonObject, f: JsonObject, u: JsonObject, at: string): JsonObject => {
    const entries: Array<[string, unknown]> = [];
    for (const key of new Set([...Object.keys(u), ...Object.keys(f)])) {
      const inFork = Object.hasOwn(f, key);
      const inUpstream = Object.hasOwn(u, key);
      const unchangedBy = (side: JsonObject) =>
        Object.hasOwn(side, key) === Object.hasOwn(b, key) && same(side[key], b[key]);
      if (unchangedBy(f)) {
        if (inUpstream) entries.push([key, u[key]]);
        continue;
      }
      if (isJsonObject(f[key]) && isJsonObject(u[key])) {
        entries.push([
          key,
          merge(isJsonObject(b[key]) ? b[key] : {}, f[key], u[key], `${at}${key}/`),
        ]);
        continue;
      }
      if (!unchangedBy(u) && !(inFork === inUpstream && same(f[key], u[key]))) {
        clashes.push({ key: `${at}${key}`, forkDeleted: !inFork });
      }
      if (inFork) entries.push([key, f[key]]);
    }
    return Object.fromEntries(entries);
  };
  return { merged: merge(base, fork, upstream, ""), clashes };
};

/**
 * Merges two edits of a catalog. A message either side has stays, with the fork's wording:
 * `gt generate` drops an unused one, but puts a missing one back in English.
 */
export const mergeCatalog = (
  base: JsonObject,
  fork: JsonObject,
  upstream: JsonObject,
): KeyMerge => {
  const { merged, clashes } = mergeJsonKeys(base, fork, upstream);
  return { merged: { ...upstream, ...fork, ...merged }, clashes };
};

/**
 * Whether a manifest's clashes settle by rule: an entry the fork cut stays cut, and the version is
 * the fork's own. Any other, such as a dependency both moved, is a choice.
 */
export const manifestSettles = (clashes: ReadonlyArray<KeyClash>): boolean =>
  clashes.every(({ key, forkDeleted }) => forkDeleted || key === "version");

/**
 * The comma-separated symbols a source file uses fewer than `uses` times, outside its imports and
 * comments. A module path is looked for in the imports: upstream may export the same name.
 */
export const missingSeamSymbols = (source: string, symbols: string, uses = 1): Array<string> => {
  const code = source
    // Whole comment lines only: a glob in a string holds comment marks too.
    .replaceAll(/^\s*(?:\/\/|\/\*|\*).*$/gm, "")
    .replaceAll(/^import\s[\s\S]*?\sfrom\s+"[^"]+";$/gm, "");
  return symbols
    .split(", ")
    .filter((symbol) =>
      symbol.endsWith(".ts") ? !source.includes(symbol) : code.split(symbol).length - 1 < uses,
    );
};

const PROTOCOL_VERSION = /\bORCHESTRATION_PROTOCOL_VERSION\s*=\s*(\d+)/;

/** The orchestration protocol version in `packages/contracts/src/environment.ts`. */
export const protocolVersion = (source: string | undefined): number | undefined => {
  const match = source === undefined ? null : PROTOCOL_VERSION.exec(source);
  return match?.[1] === undefined ? undefined : Number(match[1]);
};

export interface ProtocolChange {
  readonly before: number | undefined;
  readonly after: number | undefined;
  readonly changed: boolean;
}

export const protocolChange = (
  before: string | undefined,
  after: string | undefined,
): ProtocolChange => {
  const from = protocolVersion(before);
  const to = protocolVersion(after);
  return { before: from, after: to, changed: from !== to };
};

/** Property names declared in a source file, one per line start (schema fields, interface keys). */
export const declaredKeys = (source: string): ReadonlySet<string> =>
  new Set(
    [...source.matchAll(/^\s+(?:readonly\s+)?([A-Za-z_$][\w$]*)\??\s*:/gm)].map(
      (match) => match[1] ?? "",
    ),
  );

export const addedKeys = (before: string | undefined, after: string | undefined) => {
  const old = declaredKeys(before ?? "");
  return [...declaredKeys(after ?? "")].filter((key) => !old.has(key)).toSorted();
};

export interface DependencyChange {
  readonly file: string;
  readonly section: string;
  readonly name: string;
  readonly before: string | undefined;
  readonly after: string | undefined;
}

const PACKAGE_SECTIONS = [
  "dependencies",
  "devDependencies",
  "peerDependencies",
  "optionalDependencies",
] as const;

const packageDependencies = (text: string | undefined): Map<string, string> => {
  const result = new Map<string, string>();
  if (text === undefined) return result;
  const json = JSON.parse(text) as Record<string, unknown>;
  for (const section of PACKAGE_SECTIONS) {
    const entries = json[section];
    if (typeof entries !== "object" || entries === null) continue;
    for (const [name, version] of Object.entries(entries)) {
      result.set(`${section}\0${name}`, String(version));
    }
  }
  return result;
};

const WORKSPACE_SECTIONS: Readonly<Record<string, true>> = {
  catalog: true,
  catalogs: true,
  overrides: true,
};
const unquote = (text: string) => text.trim().replace(/^(["'])(.*)\1$/, "$2");

/** Dependency pins in `pnpm-workspace.yaml`: the catalogs and overrides, keyed by their path. */
const workspaceDependencies = (text: string | undefined): Map<string, string> => {
  const result = new Map<string, string>();
  const stack: Array<{ indent: number; key: string }> = [];
  for (const line of (text ?? "").split("\n")) {
    const match = /^(\s*)("[^"]+"|'[^']+'|[^\s:#][^:#]*?):(?:\s+(.*?))?\s*(?:#.*)?$/.exec(line);
    if (match === null) continue;
    const indent = match[1]?.length ?? 0;
    while (stack.length > 0 && (stack.at(-1)?.indent ?? 0) >= indent) stack.pop();
    const key = unquote(match[2] ?? "");
    const value = match[3];
    const root = stack[0]?.key ?? key;
    if (value === undefined || value === "") {
      stack.push({ indent, key });
      continue;
    }
    if (stack.length > 0 && WORKSPACE_SECTIONS[root] === true) {
      result.set(`${stack.map((entry) => entry.key).join("/")}\0${key}`, unquote(value));
    }
  }
  return result;
};

const diffMaps = (
  file: string,
  before: Map<string, string>,
  after: Map<string, string>,
): Array<DependencyChange> =>
  [...new Set([...before.keys(), ...after.keys()])]
    .filter((key) => before.get(key) !== after.get(key))
    .toSorted()
    .map((key) => {
      const [section = "", name = ""] = key.split("\0");
      return { file, section, name, before: before.get(key), after: after.get(key) };
    });

/** Added, removed and changed dependencies of one `package.json` or `pnpm-workspace.yaml`. */
export const dependencyChanges = (
  file: string,
  before: string | undefined,
  after: string | undefined,
): Array<DependencyChange> =>
  file.endsWith("pnpm-workspace.yaml")
    ? diffMaps(file, workspaceDependencies(before), workspaceDependencies(after))
    : diffMaps(file, packageDependencies(before), packageDependencies(after));

/** Hosts named by `http://` and `https://` URLs in a text, lower case. */
export const urlHosts = (text: string): Array<string> =>
  [...text.matchAll(/https?:\/\/([A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?)/g)].map((match) =>
    (match[1] ?? "").toLowerCase(),
  );

export interface ParsedCommit {
  readonly sha: string;
  readonly title: string;
  readonly files: ReadonlyArray<{ readonly status: string; readonly path: string }>;
}

/**
 * Parses `git log --format=%x1e%H%x1f%s --name-status --no-renames` (with core.quotePath off).
 */
export const parseLog = (output: string): Array<ParsedCommit> =>
  output
    .split("\x1e")
    .filter((record) => record.trim() !== "")
    .map((record) => {
      const [header = "", ...lines] = record.split("\n");
      const [sha = "", title = ""] = header.split("\x1f");
      const files = lines
        .filter((line) => line.includes("\t"))
        .map((line) => {
          const [status = "", path = ""] = line.split("\t");
          return { status, path };
        });
      return { sha, title, files };
    });

/** The newest nightly by its date and build number (`vX.Y.Z-nightly.<date>.<n>`). */
export const newestNightly = (tags: ReadonlyArray<string>): string | undefined => {
  const key = (tag: string) => {
    const match = /-nightly\.(\d+)\.(\d+)$/.exec(tag);
    return match === null ? [-1, -1] : [Number(match[1]), Number(match[2])];
  };
  return tags
    .filter((tag) => /^v\d+\.\d+\.\d+-nightly\.\d+\.\d+$/.test(tag))
    .toSorted((left, right) => {
      const [leftDate = 0, leftBuild = 0] = key(left);
      const [rightDate = 0, rightBuild = 0] = key(right);
      return leftDate - rightDate || leftBuild - rightBuild;
    })
    .at(-1);
};

export const isStableTag = (tag: string): boolean => /^v\d+\.\d+\.\d+$/.test(tag);

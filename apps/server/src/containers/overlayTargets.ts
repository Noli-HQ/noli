export type OverlayHarness = "claude" | "codex" | "opencode" | "antigravity";
export type OverlayTargetKind = "file" | "directory";

export interface ContainerOverlayTarget {
  readonly harness: OverlayHarness;
  readonly relativePath: string;
  /** Path inside the thread container (under `.claude`, `.codex`, `/noli/opencode-config/opencode`, or `/noli/antigravity-home`). */
  readonly containerPath: string;
  /** Relative path inside a published immutable overlay snapshot directory. */
  readonly snapshotRelativePath: string;
  readonly kind: OverlayTargetKind;
  /** True for credential placeholder files that never mirror real host secrets. */
  readonly placeholder?: boolean | undefined;
}

export const CONTAINER_CLAUDE_MOUNT_ROOT = "/noli/home/.claude";
export const CONTAINER_CODEX_MOUNT_ROOT = "/noli/home/.codex";
/** Read-only rootfs parent for `XDG_CONFIG_HOME` so `$NOLI_UID` cannot rename the parent of `opencode_volume`. */
export const CONTAINER_OPENCODE_CONFIG_HOME = "/noli/opencode-config";
export const CONTAINER_OPENCODE_MOUNT_ROOT = `${CONTAINER_OPENCODE_CONFIG_HOME}/opencode`;
/** Antigravity's `GEMINI_HOME`: `antigravity_volume`, mounted under the read-only rootfs. */
export const CONTAINER_ANTIGRAVITY_MOUNT_ROOT = "/noli/antigravity-home";
/** The bridge's file root for the profile, which the container must be attached with. */
export const CONTAINER_ANTIGRAVITY_FS_ROOT = "antigravity";
export const CONTAINER_TMP_DIR = "/noli/home/.noli-tmp";
export const CONTAINER_INPUTS_DIR = "/noli/inputs";

const target = (
  harness: OverlayHarness,
  relativePath: string,
  kind: OverlayTargetKind,
  placeholder?: boolean,
): ContainerOverlayTarget => {
  const root =
    harness === "claude"
      ? CONTAINER_CLAUDE_MOUNT_ROOT
      : harness === "codex"
        ? CONTAINER_CODEX_MOUNT_ROOT
        : harness === "opencode"
          ? CONTAINER_OPENCODE_MOUNT_ROOT
          : CONTAINER_ANTIGRAVITY_MOUNT_ROOT;
  return {
    harness,
    relativePath,
    containerPath: `${root}/${relativePath}`,
    snapshotRelativePath: `${harness}/${relativePath}`,
    kind,
    ...(placeholder === undefined ? {} : { placeholder }),
  };
};

/**
 * Authoritative list of immutable `:ro` overlay targets mounted over per-harness volume roots
 * (`/noli/home/.claude`, `/noli/home/.codex`, and `/noli/opencode-config/opencode`). Every target
 * is ALWAYS mounted (as an empty stub when absent on the host) so an agent cannot plant files
 * or symlinks there.
 */
export const CONTAINER_OVERLAY_TARGETS: ReadonlyArray<ContainerOverlayTarget> = [
  // Claude files
  target("claude", "settings.json", "file"),
  target("claude", "settings.local.json", "file"),
  target("claude", "remote-settings.json", "file"),
  target("claude", "CLAUDE.md", "file"),
  target("claude", ".credentials.json", "file", true),
  // Claude folders
  target("claude", "skills", "directory"),
  target("claude", "rules", "directory"),
  target("claude", "commands", "directory"),
  target("claude", "agents", "directory"),
  target("claude", "output-styles", "directory"),
  target("claude", "plugins", "directory"),
  // Codex files
  target("codex", "config.toml", "file"),
  target("codex", "auth.json", "file", true),
  target("codex", "AGENTS.md", "file"),
  target("codex", "AGENTS.override.md", "file"),
  target("codex", "hooks.json", "file"),
  // Codex folders
  target("codex", "skills", "directory"),
  target("codex", "rules", "directory"),
  target("codex", "prompts", "directory"),
  target("codex", "plugins", "directory"),
  // OpenCode files & folders (dedicated opencode_volume mounted at /noli/opencode-config/opencode
  // under ReadonlyRootfs so neither the parent dir nor any global config load point can be replaced).
  target("opencode", "opencode.json", "file"),
  target("opencode", "opencode.jsonc", "file"),
  target("opencode", "AGENTS.md", "file"),
  target("opencode", "skills", "directory"),
  target("opencode", "commands", "directory"),
  target("opencode", "plugins", "directory"),
  target("opencode", "agents", "directory"),
  target("opencode", "tools", "directory"),
];

/**
 * Kept apart from `CONTAINER_OVERLAY_TARGETS`, whose every entry is mounted into every thread: these
 * belong to `antigravity_volume` and mean nothing in a container without it. `config` is mounted
 * whole, so its MCP servers, hooks, instructions, plugins and skills cannot be renamed away.
 */
export const CONTAINER_ANTIGRAVITY_OVERLAY_TARGETS: ReadonlyArray<ContainerOverlayTarget> = [
  target("antigravity", "config", "directory"),
  target("antigravity", "antigravity-acp/settings.json", "file"),
  target("antigravity", "antigravity-acp/antigravity-oauth-token", "file", true),
  target("antigravity", "antigravity-cli/skills", "directory"),
];

const shellQuote = (value: string): string => `'${value.replaceAll("'", "'\\''")}'`;

/**
 * Root's init of `antigravity_volume`, mounted at `volumeRoot`, before every container create. The
 * agent owns the folders it writes, but not their parent: it could otherwise rename
 * `antigravity-acp` and put settings of its own where the overlays were.
 */
export function antigravityVolumeInitLines(volumeRoot: string): ReadonlyArray<string> {
  const lines: Array<string> = [];
  const directory = (relativePath: string) => {
    const path = shellQuote(`${volumeRoot}/${relativePath}`);
    lines.push(
      `if [ -L ${path} ] || { [ -e ${path} ] && [ ! -d ${path} ]; }; then rm -rf -- ${path}; fi`,
      `mkdir -p -- ${path}`,
      `chown -h "$NOLI_UID:$NOLI_GID" ${path}`,
    );
  };
  for (const name of ["antigravity-acp", "antigravity-cli"]) directory(name);
  for (const { relativePath, kind } of CONTAINER_ANTIGRAVITY_OVERLAY_TARGETS) {
    if (kind === "directory") {
      directory(relativePath);
      continue;
    }
    const path = shellQuote(`${volumeRoot}/${relativePath}`);
    lines.push(
      `if [ -L ${path} ] || { [ -e ${path} ] && [ ! -f ${path} ]; }; then rm -rf -- ${path}; fi`,
      `if [ ! -e ${path} ]; then : > ${path}; fi`,
      `chown -h "$NOLI_UID:$NOLI_GID" ${path}`,
    );
  }
  const root = shellQuote(volumeRoot);
  lines.push(`chown -h 0:0 ${root}`, `chmod 0755 ${root}`);
  return lines;
}

export const CLAUDE_OVERLAY_TARGET_NAMES: ReadonlySet<string> = new Set(
  CONTAINER_OVERLAY_TARGETS.filter((entry) => entry.harness === "claude").map(
    (entry) => entry.relativePath,
  ),
);

export const CODEX_OVERLAY_TARGET_NAMES: ReadonlySet<string> = new Set(
  CONTAINER_OVERLAY_TARGETS.filter((entry) => entry.harness === "codex").map(
    (entry) => entry.relativePath,
  ),
);

export const OPENCODE_OVERLAY_TARGET_NAMES: ReadonlySet<string> = new Set(
  CONTAINER_OVERLAY_TARGETS.filter((entry) => entry.harness === "opencode").map(
    (entry) => entry.relativePath,
  ),
);

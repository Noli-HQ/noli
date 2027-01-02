export type OverlayHarness = "claude" | "codex" | "opencode";
export type OverlayTargetKind = "file" | "directory";

export interface ContainerOverlayTarget {
  readonly harness: OverlayHarness;
  readonly relativePath: string;
  /** Path inside the thread container (under `.claude`, `.codex`, or `/noli/opencode-config/opencode`). */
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
        : CONTAINER_OPENCODE_MOUNT_ROOT;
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

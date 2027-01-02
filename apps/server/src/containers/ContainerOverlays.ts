// oxlint-disable effecttsgo/node-builtin-import -- builds content-addressed immutable overlay snapshots with atomic directory renames and lstat regular-file checks.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerOperationError, type ContainerOmittedItem } from "@noli/contracts/containers";
import { isSkillDisabled } from "@noli/shared/agentTools";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { claudeManagedHome, codexManagedSharedHome } from "../provider/managedHomes.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import { filterContainerMcpServers } from "./containerMcpFilter.ts";
import {
  antigravityPlaceholderToken,
  ANTIGRAVITY_CONTAINER_SETTINGS,
} from "./antigravityPlaceholder.ts";
import {
  CONTAINER_ANTIGRAVITY_OVERLAY_TARGETS,
  CONTAINER_OVERLAY_TARGETS,
} from "./overlayTargets.ts";

const MAX_OVERLAY_FILE_BYTES = 1 * 1024 * 1024;
const MAX_OVERLAY_TOTAL_BYTES = 32 * 1024 * 1024;
const MAX_OVERLAY_DEPTH = 12;

/** Allowlisted non-command Claude settings keys permitted in immutable `:ro` container overlays. */
const CLAUDE_SETTINGS_ALLOWLIST: ReadonlySet<string> = new Set([
  "model",
  "alwaysThinkingEnabled",
  "cleanupPeriodDays",
  "includeCoAuthoredBy",
  "enabledPlugins",
  "language",
  "outputStyle",
  "effortLevel",
  "theme",
  "prefersReducedMotion",
  "showTurnDuration",
  "spinnerTipsEnabled",
  "terminalProgressBarEnabled",
  "respectGitignore",
]);

/** Explicitly command/secret-valued Claude settings keys that are always omitted and reported. */
const CLAUDE_SETTINGS_COMMAND_OR_SECRET_KEYS: ReadonlySet<string> = new Set([
  "env",
  "hooks",
  "apiKeyHelper",
  "statusLine",
  "awsAuthRefresh",
  "awsCredentialExport",
  "otelHeadersHelper",
  "mcpServers",
  "enabledMcpjsonServers",
  "disabledMcpjsonServers",
]);

/** Allowlisted Codex top-level config.toml keys permitted in container overlays (Server v2 §10.2). */
const CODEX_CONFIG_ALLOWLIST: ReadonlySet<string> = new Set([
  "model",
  "model_reasoning_effort",
  "model_reasoning_summary",
  "model_verbosity",
  "hide_agent_reasoning",
  "personality",
  "approval_policy",
  "disable_response_storage",
  "file_opener",
]);

const CODEX_DISALLOWED_TABLES: ReadonlySet<string> = new Set([
  "model_providers",
  "mcp_servers",
  "shell_environment_policy",
]);

const CODEX_WORKSPACE_TRUST_BLOCK = '\n[projects."/workspace"]\ntrust_level = "trusted"\n';

const CREDENTIAL_FILENAME_PATTERNS: ReadonlyArray<RegExp> = [
  /^\.env(?:\..+)?$/i,
  /^\.netrc$/i,
  /^\.npmrc$/i,
  /^\.pypirc$/i,
  /^\.htpasswd$/i,
  /^\.credentials\.json$/i,
  /^auth\.json$/i,
  /^id_(?:rsa|dsa|ecdsa|ed25519)(?:\.pub)?$/i,
  /\.(?:pem|key|p12|pfx|jks|keystore)$/i,
  /(?:secret|token|credential|password|apikey|api_key)/i,
];

export const isCredentialShapedFilename = (name: string): boolean =>
  CREDENTIAL_FILENAME_PATTERNS.some((pattern) => pattern.test(name));

export const sanitizeClaudeSettingsJson = (
  raw: string,
  sourceName: string,
): { readonly content: string; readonly omitted: ReadonlyArray<ContainerOmittedItem> } => {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return { content: "{}\n", omitted: [] };
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch {
    return {
      content: "{}\n",
      omitted: [{ kind: "setting", name: sourceName, reason: "invalid_json" }],
    };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return {
      content: "{}\n",
      omitted: [{ kind: "setting", name: sourceName, reason: "invalid_root_type" }],
    };
  }

  const out: Record<string, unknown> = {};
  const omitted: Array<ContainerOmittedItem> = [];
  for (const [key, value] of Object.entries(parsed as Record<string, unknown>)) {
    if (CLAUDE_SETTINGS_ALLOWLIST.has(key)) {
      out[key] = value;
      continue;
    }
    const reason = CLAUDE_SETTINGS_COMMAND_OR_SECRET_KEYS.has(key)
      ? "command_or_secret_setting_omitted"
      : "not_in_container_allowlist";
    omitted.push({ kind: "setting", name: `${sourceName}:${key}`, reason });
  }
  return { content: `${JSON.stringify(out, null, 2)}\n`, omitted };
};

export const sanitizeCodexConfigToml = (
  raw: string,
): { readonly content: string; readonly omitted: ReadonlyArray<ContainerOmittedItem> } => {
  const omitted: Array<ContainerOmittedItem> = [];
  const keptLines: Array<string> = [];
  let skippingTable: string | null = null;

  for (const rawLine of raw.split(/\r?\n/)) {
    const trimmed = rawLine.trim();
    // Drop comments and blank lines inside tables so host paths/notes never leak into container config.
    if (trimmed.length === 0 || trimmed.startsWith("#")) {
      continue;
    }
    const tableMatch = /^\[+\s*([^\]]+?)\s*\]+$/.exec(trimmed);
    if (tableMatch !== null) {
      const tableName = tableMatch[1]!.trim();
      const topSegment = tableName.split(".")[0]?.replace(/^["']|["']$/g, "") ?? "";
      skippingTable = tableName;
      if (CODEX_DISALLOWED_TABLES.has(topSegment)) {
        omitted.push({
          kind: "setting",
          name: `config.toml:[${tableName}]`,
          reason: "disallowed_codex_table",
        });
      } else if (topSegment !== "projects") {
        omitted.push({
          kind: "setting",
          name: `config.toml:[${tableName}]`,
          reason: "not_in_container_allowlist",
        });
      }
      continue;
    }
    if (skippingTable !== null) continue;

    const kvMatch = /^([A-Za-z0-9_-]+)\s*=/.exec(trimmed);
    if (kvMatch !== null) {
      const key = kvMatch[1]!;
      if (CODEX_CONFIG_ALLOWLIST.has(key)) {
        keptLines.push(rawLine);
      } else {
        omitted.push({
          kind: "setting",
          name: `config.toml:${key}`,
          reason: "not_in_container_allowlist",
        });
      }
    }
  }

  const base = keptLines.join("\n").trimEnd();
  const content = `${base.length > 0 ? `${base}\n` : ""}${CODEX_WORKSPACE_TRUST_BLOCK.trimStart()}`;
  return { content, omitted };
};

/**
 * Inspects a plugin `.mcp.json` / `mcp.json` payload using the shared strict container MCP filter,
 * stripping servers with secrets, host-shell `${VAR}` interpolation, URL queries/creds, or loopback URLs.
 */
export const sanitizePluginMcpJson = (
  raw: string,
  pluginLabel: string,
): { readonly content: string; readonly omitted: ReadonlyArray<ContainerOmittedItem> } => {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return {
      content: JSON.stringify({ mcpServers: {} }, null, 2) + "\n",
      omitted: [{ kind: "plugin", name: pluginLabel, reason: "invalid_plugin_mcp_json" }],
    };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { content: JSON.stringify({ mcpServers: {} }, null, 2) + "\n", omitted: [] };
  }
  const root = parsed as Record<string, unknown>;
  const rawServers =
    typeof root.mcpServers === "object" &&
    root.mcpServers !== null &&
    !Array.isArray(root.mcpServers)
      ? (root.mcpServers as Record<string, unknown>)
      : root;

  const { servers: kept, omitted } = filterContainerMcpServers(rawServers, {
    noliServerName: "",
    mcpServerUrl: "",
    itemKind: "plugin",
    namePrefix: pluginLabel,
  });

  return {
    content: `${JSON.stringify({ mcpServers: kept }, null, 2)}\n`,
    omitted,
  };
};

const sanitizePluginManifestJson = (
  raw: string,
  pluginLabel: string,
): { readonly content: string; readonly omitted: ReadonlyArray<ContainerOmittedItem> } => {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { content: raw, omitted: [] };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { content: raw, omitted: [] };
  }
  const root = parsed as Record<string, unknown>;
  if (!("mcpServers" in root) || root.mcpServers === undefined) {
    return { content: raw, omitted: [] };
  }
  if (
    typeof root.mcpServers !== "object" ||
    root.mcpServers === null ||
    Array.isArray(root.mcpServers)
  ) {
    const { mcpServers: _omittedServers, ...rest } = root;
    return {
      content: `${JSON.stringify(rest, null, 2)}\n`,
      omitted: [
        {
          kind: "plugin",
          name: pluginLabel,
          reason: "unsupported_plugin_mcp_servers_omitted",
        },
      ],
    };
  }
  const { servers: kept, omitted } = filterContainerMcpServers(
    root.mcpServers as Record<string, unknown>,
    {
      noliServerName: "",
      mcpServerUrl: "",
      itemKind: "plugin",
      namePrefix: pluginLabel,
    },
  );
  return {
    content: `${JSON.stringify({ ...root, mcpServers: kept }, null, 2)}\n`,
    omitted,
  };
};

export interface ContainerOverlayMount {
  readonly source: string;
  readonly target: string;
  readonly readOnly: true;
}

export interface BuiltContainerOverlay {
  readonly digest: string;
  readonly snapshotDir: string;
  readonly mounts: ReadonlyArray<ContainerOverlayMount>;
  readonly omitted: ReadonlyArray<ContainerOmittedItem>;
}

const copyDirectorySanitized = async (input: {
  readonly sourceDir: string;
  readonly destDir: string;
  readonly kind: "skill" | "plugin";
  readonly labelPrefix: string;
  readonly omitted: Array<ContainerOmittedItem>;
  readonly budget: { remaining: number };
  readonly depth: number;
  /** Top-level entries to leave out. */
  readonly skip?: ((name: string) => boolean) | undefined;
}): Promise<void> => {
  await NodeFSP.mkdir(input.destDir, { recursive: true, mode: 0o755 });
  if (input.depth === 0) {
    let rootStat: import("node:fs").Stats;
    try {
      rootStat = await NodeFSP.lstat(input.sourceDir);
    } catch {
      return;
    }
    if (rootStat.isSymbolicLink()) {
      input.omitted.push({
        kind: input.kind,
        name: input.labelPrefix,
        reason: "symlink_skipped",
      });
      return;
    }
    if (!rootStat.isDirectory()) return;
  }
  if (input.depth > MAX_OVERLAY_DEPTH) {
    input.omitted.push({
      kind: input.kind,
      name: input.labelPrefix,
      reason: "max_depth_exceeded",
    });
    return;
  }
  let entries: Array<import("node:fs").Dirent>;
  try {
    entries = await NodeFSP.readdir(input.sourceDir, { withFileTypes: true });
  } catch {
    return;
  }
  entries.sort((a, b) => a.name.localeCompare(b.name));

  for (const entry of entries) {
    if (entry.name === "." || entry.name === "..") continue;
    if (input.skip?.(entry.name) === true) continue;
    const srcPath = NodePath.join(input.sourceDir, entry.name);
    const dstPath = NodePath.join(input.destDir, entry.name);
    const relLabel = `${input.labelPrefix}/${entry.name}`;

    // Skip .git metadata directories in cloned plugin marketplaces so remote URLs/configs never leak.
    if (entry.name === ".git") {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "git_metadata_omitted" });
      continue;
    }

    // Reject symlinks unconditionally via lstat so host files outside managed homes are never copied.
    let st: import("node:fs").Stats;
    try {
      st = await NodeFSP.lstat(srcPath);
    } catch {
      continue;
    }
    if (st.isSymbolicLink()) {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "symlink_skipped" });
      continue;
    }
    if (isCredentialShapedFilename(entry.name)) {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "credential_file_omitted" });
      continue;
    }
    if (st.isDirectory()) {
      await copyDirectorySanitized({
        sourceDir: srcPath,
        destDir: dstPath,
        kind: input.kind,
        labelPrefix: relLabel,
        omitted: input.omitted,
        budget: input.budget,
        depth: input.depth + 1,
      });
      continue;
    }
    if (!st.isFile()) {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "non_regular_file_skipped" });
      continue;
    }
    if (st.size > MAX_OVERLAY_FILE_BYTES) {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "file_exceeds_size_limit" });
      continue;
    }
    if (st.size > input.budget.remaining) {
      input.omitted.push({ kind: input.kind, name: relLabel, reason: "overlay_size_cap_reached" });
      continue;
    }

    const rawBytes = await NodeFSP.readFile(srcPath);
    let outBytes: Buffer = rawBytes;
    const lowerName = entry.name.toLowerCase();
    if (input.kind === "plugin" && (lowerName === ".mcp.json" || lowerName === "mcp.json")) {
      const sanitized = sanitizePluginMcpJson(rawBytes.toString("utf8"), relLabel);
      input.omitted.push(...sanitized.omitted);
      outBytes = Buffer.from(sanitized.content, "utf8");
    } else if (input.kind === "plugin" && lowerName === "plugin.json") {
      const sanitized = sanitizePluginManifestJson(rawBytes.toString("utf8"), relLabel);
      input.omitted.push(...sanitized.omitted);
      outBytes = Buffer.from(sanitized.content, "utf8");
    }
    input.budget.remaining -= outBytes.length;
    await NodeFSP.writeFile(dstPath, outBytes, { mode: 0o444 });
    await NodeFSP.chmod(dstPath, 0o444);
  }
};

const hashDirectoryDeterministic = async (rootDir: string): Promise<string> => {
  const hash = NodeCrypto.createHash("sha256");
  const walk = async (dir: string, relPrefix: string): Promise<void> => {
    const entries = await NodeFSP.readdir(dir, { withFileTypes: true });
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      const fullPath = NodePath.join(dir, entry.name);
      const relPath = relPrefix.length === 0 ? entry.name : `${relPrefix}/${entry.name}`;
      if (entry.isDirectory()) {
        hash.update(`D:${relPath}\n`);
        await walk(fullPath, relPath);
      } else if (entry.isFile()) {
        const bytes = await NodeFSP.readFile(fullPath);
        hash.update(`F:${relPath}:${bytes.length}\n`);
        hash.update(bytes);
        hash.update("\n");
      }
    }
  };
  await walk(rootDir, "");
  return hash.digest("hex");
};

type OptionalRegularFileRead =
  | { readonly status: "ok"; readonly content: string }
  | { readonly status: "missing" }
  | { readonly status: "omitted"; readonly reason: string };

const readOptionalRegularFile = async (filePath: string): Promise<OptionalRegularFileRead> => {
  try {
    const st = await NodeFSP.lstat(filePath);
    if (st.isSymbolicLink()) return { status: "omitted", reason: "symlink_skipped" };
    if (!st.isFile()) return { status: "omitted", reason: "non_regular_file_skipped" };
    if (st.size > MAX_OVERLAY_FILE_BYTES) {
      return { status: "omitted", reason: "file_exceeds_size_limit" };
    }
    return { status: "ok", content: await NodeFSP.readFile(filePath, "utf8") };
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return { status: "missing" };
    return { status: "omitted", reason: "unreadable_file" };
  }
};

const writeImmutable = async (filePath: string, contents: string) => {
  await NodeFSP.writeFile(filePath, contents, { mode: 0o444 });
  await NodeFSP.chmod(filePath, 0o444);
};

/**
 * The parts of an Antigravity profile the agent may read but not change. Its instructions and
 * skills are the ones Noli renders for every harness. MCP servers reach a session over ACP, already
 * filtered, so the profile's own list stays empty, and no hook or plugin of the host's comes along.
 */
const buildAntigravityOverlay = async (input: {
  readonly root: string;
  readonly instructionsFile: string;
  readonly skillsDir: string;
  readonly disabledSkills: ReadonlyArray<string>;
  readonly omitted: Array<ContainerOmittedItem>;
}): Promise<void> => {
  const config = NodePath.join(input.root, "config");
  const acp = NodePath.join(input.root, "antigravity-acp");
  for (const directory of [
    NodePath.join(config, "plugins"),
    acp,
    NodePath.join(input.root, "antigravity-cli", "skills"),
  ]) {
    await NodeFSP.mkdir(directory, { recursive: true, mode: 0o755 });
  }
  const instructions = await readOptionalRegularFile(input.instructionsFile);
  if (instructions.status === "omitted") {
    input.omitted.push({
      kind: "setting",
      name: "antigravity/GEMINI.md",
      reason: instructions.reason,
    });
  }
  await writeImmutable(
    NodePath.join(config, "GEMINI.md"),
    instructions.status === "ok" ? instructions.content : "",
  );
  await writeImmutable(NodePath.join(config, "mcp_config.json"), '{"mcpServers":{}}\n');
  await writeImmutable(NodePath.join(config, "hooks.json"), "{}\n");
  await writeImmutable(NodePath.join(config, "config.json"), "{}\n");
  await writeImmutable(NodePath.join(acp, "settings.json"), ANTIGRAVITY_CONTAINER_SETTINGS);
  await writeImmutable(
    NodePath.join(acp, "antigravity-oauth-token"),
    antigravityPlaceholderToken(),
  );
  await copyDirectorySanitized({
    sourceDir: input.skillsDir,
    destDir: NodePath.join(config, "skills"),
    kind: "skill",
    labelPrefix: "antigravity/skills",
    omitted: input.omitted,
    budget: { remaining: MAX_OVERLAY_TOTAL_BYTES },
    depth: 0,
    // Antigravity has no switch of its own for a skill, so a disabled one is left out.
    skip: (name) => isSkillDisabled(input.disabledSkills, name),
  });
};

export interface ContainerOverlayOptions {
  /** The container mounts `antigravity_volume`, so its immutable files are mounted over it. */
  readonly antigravity?: boolean | undefined;
  /** Skills the user turned off. `buildForThread` reads them from the settings. */
  readonly disabledSkills?: ReadonlyArray<string> | undefined;
}

export const buildImmutableOverlaySnapshot = async (input: {
  readonly overlaysThreadDir: string;
  readonly claudeManagedHomeDir: string;
  readonly codexManagedHomeDir: string;
  readonly opencodeSkillsDir?: string | undefined;
  readonly options?: ContainerOverlayOptions | undefined;
}): Promise<BuiltContainerOverlay> => {
  const antigravity = input.options?.antigravity === true;
  await NodeFSP.mkdir(input.overlaysThreadDir, { recursive: true, mode: 0o700 });
  const stagingDir = NodePath.join(
    input.overlaysThreadDir,
    `.staging-${process.pid}-${NodeCrypto.randomBytes(8).toString("hex")}`,
  );
  const omitted: Array<ContainerOmittedItem> = [];
  const budget = { remaining: MAX_OVERLAY_TOTAL_BYTES };
  // Give OpenCode skills its own byte budget so shared skills are never double-charged against Claude/Codex.
  const opencodeBudget = { remaining: MAX_OVERLAY_TOTAL_BYTES };

  try {
    await NodeFSP.mkdir(NodePath.join(stagingDir, "claude"), { recursive: true, mode: 0o755 });
    await NodeFSP.mkdir(NodePath.join(stagingDir, "codex"), { recursive: true, mode: 0o755 });
    await NodeFSP.mkdir(NodePath.join(stagingDir, "opencode"), { recursive: true, mode: 0o755 });

    for (const target of CONTAINER_OVERLAY_TARGETS) {
      const dstPath = NodePath.join(stagingDir, target.snapshotRelativePath);

      if (target.harness === "opencode") {
        if (target.kind === "directory") {
          await NodeFSP.mkdir(dstPath, { recursive: true, mode: 0o755 });
          if (target.relativePath === "skills") {
            const opencodeSkillsSource =
              input.opencodeSkillsDir ?? NodePath.join(input.claudeManagedHomeDir, "skills");
            await copyDirectorySanitized({
              sourceDir: opencodeSkillsSource,
              destDir: dstPath,
              kind: "skill",
              labelPrefix: "opencode/skills",
              omitted,
              budget: opencodeBudget,
              depth: 0,
            });
          }
          continue;
        }
        // Immutable stubs preserve OPENCODE_CONFIG_CONTENT precedence and prevent planting global
        // opencode.json, opencode.jsonc, or AGENTS.md files inside opencode_volume.
        const stubContent = target.relativePath.endsWith(".md") ? "" : "{}\n";
        await NodeFSP.writeFile(dstPath, stubContent, { mode: 0o444 });
        await NodeFSP.chmod(dstPath, 0o444);
        continue;
      }

      const sourceRoot =
        target.harness === "claude" ? input.claudeManagedHomeDir : input.codexManagedHomeDir;
      const srcPath = NodePath.join(sourceRoot, target.relativePath);

      if (target.kind === "directory") {
        await NodeFSP.mkdir(dstPath, { recursive: true, mode: 0o755 });
        const dirKind = target.relativePath === "plugins" ? "plugin" : "skill";
        await copyDirectorySanitized({
          sourceDir: srcPath,
          destDir: dstPath,
          kind: dirKind,
          labelPrefix: `${target.harness}/${target.relativePath}`,
          omitted,
          budget,
          depth: 0,
        });
        continue;
      }

      // Placeholder auth files never mirror real host credentials.
      if (target.placeholder === true) {
        const placeholderBody = "{}\n";
        await NodeFSP.writeFile(dstPath, placeholderBody, { mode: 0o444 });
        await NodeFSP.chmod(dstPath, 0o444);
        continue;
      }

      const readResult = await readOptionalRegularFile(srcPath);
      if (readResult.status === "omitted") {
        omitted.push({
          kind: "setting",
          name: `${target.harness}/${target.relativePath}`,
          reason: readResult.reason,
        });
      }
      const raw = readResult.status === "ok" ? readResult.content : null;
      let outText = "";
      if (target.harness === "claude" && target.relativePath.endsWith(".json")) {
        const sanitized = sanitizeClaudeSettingsJson(raw ?? "", target.relativePath);
        omitted.push(...sanitized.omitted);
        outText = sanitized.content;
      } else if (target.harness === "codex" && target.relativePath === "config.toml") {
        const sanitized = sanitizeCodexConfigToml(raw ?? "");
        omitted.push(...sanitized.omitted);
        outText = sanitized.content;
      } else if (target.harness === "codex" && target.relativePath === "hooks.json") {
        // Codex host hooks never execute automatically inside a container from host home.
        if (raw !== null && raw.trim().length > 0 && raw.trim() !== "{}") {
          omitted.push({
            kind: "setting",
            name: "codex/hooks.json",
            reason: "host_hooks_omitted",
          });
        }
        outText = "{}\n";
      } else {
        outText = raw ?? "";
      }

      await NodeFSP.writeFile(dstPath, outText, { mode: 0o444 });
      await NodeFSP.chmod(dstPath, 0o444);
    }

    if (antigravity) {
      await buildAntigravityOverlay({
        root: NodePath.join(stagingDir, "antigravity"),
        // `AgentInstructions` writes the user's instructions to every harness's home alike.
        instructionsFile: NodePath.join(input.claudeManagedHomeDir, "CLAUDE.md"),
        skillsDir: NodePath.join(input.claudeManagedHomeDir, "skills"),
        disabledSkills: input.options?.disabledSkills ?? [],
        omitted,
      });
    }

    const digest = await hashDirectoryDeterministic(stagingDir);
    const snapshotDir = NodePath.join(input.overlaysThreadDir, digest);
    try {
      await NodeFSP.access(snapshotDir);
      // Already published with identical content digest; discard staging copy cleanly.
      await NodeFSP.rm(stagingDir, { recursive: true, force: true });
    } catch {
      try {
        await NodeFSP.rename(stagingDir, snapshotDir);
      } catch {
        // Concurrent publisher raced on the exact same content digest; verify published dir exists.
        await NodeFSP.access(snapshotDir);
        await NodeFSP.rm(stagingDir, { recursive: true, force: true }).catch(() => {});
      }
    }

    const mounts: Array<ContainerOverlayMount> = [
      ...CONTAINER_OVERLAY_TARGETS,
      ...(antigravity ? CONTAINER_ANTIGRAVITY_OVERLAY_TARGETS : []),
    ].map((target) => ({
      source: NodePath.join(snapshotDir, target.snapshotRelativePath),
      target: target.containerPath,
      readOnly: true,
    }));

    return { digest, snapshotDir, mounts, omitted };
  } catch (err) {
    await NodeFSP.rm(stagingDir, { recursive: true, force: true }).catch(() => {});
    throw err;
  }
};

export class ContainerOverlays extends Context.Service<
  ContainerOverlays,
  {
    /**
     * Builds an immutable content-addressed overlay snapshot outside any lock, returning its
     * digest, `:ro` mount specs for every target, and any omitted items.
     */
    readonly buildForThread: (
      threadId: ThreadId,
      options?: ContainerOverlayOptions,
    ) => Effect.Effect<BuiltContainerOverlay, ContainerOperationError>;
    /** Removes old unused overlay snapshots for a thread while retaining `keepDigests`. */
    readonly pruneOldSnapshots: (
      threadId: ThreadId,
      keepDigests: ReadonlyArray<string | null | undefined>,
    ) => Effect.Effect<void>;
    /** Removes all overlay snapshots for a deleted thread. */
    readonly removeThreadOverlays: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerOverlays") {}

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const paths = yield* ContainerPaths.ContainerPaths;
  const pathService = yield* Path.Path;
  const settings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const claudeHome = claudeManagedHome(pathService, config.stateDir);
  const codexHome = codexManagedSharedHome(pathService, config.stateDir);

  const buildForThread = Effect.fn("ContainerOverlays.buildForThread")(function* (
    threadId: ThreadId,
    options?: ContainerOverlayOptions,
  ) {
    const overlaysThreadDir = ContainerPaths.overlaysDirFor(paths.stateDir, threadId);
    const disabledSkills =
      options?.antigravity !== true || Option.isNone(settings)
        ? options?.disabledSkills
        : yield* settings.value.getSettings.pipe(
            Effect.map((current) => current.disabledSkills),
            Effect.mapError(
              (cause) =>
                new ContainerOperationError({
                  operation: "buildOverlay",
                  detail: `Noli could not read which skills are turned off: ${cause.message}`,
                }),
            ),
          );
    return yield* Effect.tryPromise({
      try: () =>
        buildImmutableOverlaySnapshot({
          overlaysThreadDir,
          claudeManagedHomeDir: claudeHome,
          codexManagedHomeDir: codexHome,
          options: { ...options, disabledSkills },
        }),
      catch: (cause) =>
        new ContainerOperationError({
          operation: "buildOverlay",
          detail: cause instanceof Error ? cause.message : String(cause),
        }),
    });
  });

  const pruneOldSnapshots = Effect.fn("ContainerOverlays.pruneOldSnapshots")(function* (
    threadId: ThreadId,
    keepDigests: ReadonlyArray<string | null | undefined>,
  ) {
    const overlaysThreadDir = ContainerPaths.overlaysDirFor(paths.stateDir, threadId);
    const keep = new Set(keepDigests.filter((d): d is string => Boolean(d)));
    yield* Effect.promise(async () => {
      const entries = await NodeFSP.readdir(overlaysThreadDir).catch(() => []);
      for (const name of entries) {
        if (keep.has(name) || name.startsWith(".staging-")) continue;
        await NodeFSP.rm(NodePath.join(overlaysThreadDir, name), {
          recursive: true,
          force: true,
        }).catch(() => {});
      }
    });
  });

  const removeThreadOverlays = Effect.fn("ContainerOverlays.removeThreadOverlays")(function* (
    threadId: ThreadId,
  ) {
    const overlaysThreadDir = ContainerPaths.overlaysDirFor(paths.stateDir, threadId);
    yield* Effect.promise(() =>
      NodeFSP.rm(overlaysThreadDir, { recursive: true, force: true }).catch(() => {}),
    );
  });

  return ContainerOverlays.of({
    buildForThread,
    pruneOldSnapshots,
    removeThreadOverlays,
  });
});

export const layer = Layer.effect(ContainerOverlays, make);

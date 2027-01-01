// oxlint-disable effecttsgo/node-builtin-import -- Verifies real symlink containment and runs a static isolation guard across production sources.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as HostProcess from "@noli/shared/HostProcess";
import { afterEach, describe, expect, it } from "vite-plus/test";

import {
  installIdentityForProfile,
  isCanaryBuildVersion,
  isPathWithinDirectory,
  readConfiguredCliPath,
  readConfiguredHome,
  resolveCanonicalPath,
  resolveCanonicalPathSync,
  resolveInstallIdentity,
} from "./installIdentity.ts";
import { WINDOWS_CANARY_INSTALLER_GUID, WINDOWS_INSTALLER_GUID } from "./windowsInstaller.ts";

const ELECTRON_BUILDER_NS_UUID = "50e065bc-3134-11e6-9bab-38c9862bdaf3";

function deriveElectronBuilderGuid(appId: string): string {
  const nsBytes = Buffer.from(ELECTRON_BUILDER_NS_UUID.replaceAll("-", ""), "hex");
  const hash = NodeCrypto.createHash("sha1").update(nsBytes).update(appId).digest();
  hash[6] = (hash[6]! & 0x0f) | 0x50;
  hash[8] = (hash[8]! & 0x3f) | 0x80;
  const hex = hash.subarray(0, 16).toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

const temps: Array<string> = [];
afterEach(async () => {
  for (const dir of temps.splice(0)) {
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
});

describe("installIdentity", () => {
  it("resolves distinct Standard and Canary identities and never marks dev builds as Canary", () => {
    const standard = resolveInstallIdentity("0.2.6");
    const nightly = resolveInstallIdentity("0.2.6-nightly.20261221.1");
    const canary = resolveInstallIdentity("0.2.6-canary.20261221.1");
    const canaryDev = resolveInstallIdentity("0.2.6-canary.20261221.1", true);

    expect(isCanaryBuildVersion("0.2.6-canary.20261221.1")).toBe(true);
    expect(isCanaryBuildVersion("0.2.6-nightly.20261221.1")).toBe(false);
    expect(standard).toEqual(nightly);
    expect(canaryDev).toEqual(standard);
    expect(canary.isCanary).toBe(true);
    expect(canary.displayName).toBe("Noli (Canary)");
    expect(canary.homeDirName).toBe(".noli-canary");
    expect(canary.homeEnvVar).toBe("NOLI_CANARY_HOME");
    expect(canary.cliPathEnvVar).toBe("NOLI_CANARY_CLI_PATH");
    expect(canary.userDataDirName).toBe("noli-canary");
    expect(canary.appId).toBe("codes.noli.canary");
    expect(canary.scheme).toBe("noli-canary");
    expect(canary.cliCommand).toBe("noli-canary");
    expect(canary.windowsCliCommand).toBe("noli-canary.cmd");
    expect(canary.headlessLibDirName).toBe("noli-canary");
    expect(canary.defaultPort).toBe(3774);
    expect(canary.systemdUnit).toBe("noli-canary.service");
    expect(canary.launchdLabel).toBe("codes.noli.canary.server");
    expect(canary.windowsTaskPrefix).toBe("Noli Canary");
  });

  it("matches electron-builder's UUIDv5 NSIS GUID derivation for Stable and Canary", () => {
    expect(WINDOWS_INSTALLER_GUID).toBe(deriveElectronBuilderGuid("codes.noli"));
    expect(WINDOWS_CANARY_INSTALLER_GUID).toBe(deriveElectronBuilderGuid("codes.noli.canary"));
    expect(installIdentityForProfile("canary").windowsInstallerGuid).toBe(
      WINDOWS_CANARY_INSTALLER_GUID,
    );
    expect(WINDOWS_CANARY_INSTALLER_GUID).not.toBe(WINDOWS_INSTALLER_GUID);
  });

  it("keeps Standard and Canary ownership markers mutually non-substring", () => {
    const standard = installIdentityForProfile("standard");
    const canary = installIdentityForProfile("canary");
    for (const field of [
      "cliShimMarker",
      "serviceManagedMarker",
      "windowsInstallCommandMarker",
    ] as const) {
      expect(canary[field].includes(standard[field])).toBe(false);
      expect(standard[field].includes(canary[field])).toBe(false);
    }
  });

  it("reads only the channel's own home and CLI env vars even when custom production overrides exist", () => {
    const standard = installIdentityForProfile("standard");
    const canary = installIdentityForProfile("canary");
    const env = {
      NOLI_HOME: "/data/production",
      NOLI_CLI_PATH: "/data/production/bin/noli",
      NOLI_CANARY_HOME: "/data/canary",
      NOLI_CANARY_CLI_PATH: "/data/canary/bin/noli-canary",
    };
    expect(readConfiguredHome(env, standard)).toBe("/data/production");
    expect(readConfiguredHome(env, canary)).toBe("/data/canary");
    expect(readConfiguredCliPath(env, standard)).toBe("/data/production/bin/noli");
    expect(readConfiguredCliPath(env, canary)).toBe("/data/canary/bin/noli-canary");

    const onlyProduction = {
      NOLI_HOME: "/data/production",
      NOLI_CLI_PATH: "/data/production/bin/noli",
    };
    expect(readConfiguredHome(onlyProduction, canary)).toBeUndefined();
    expect(readConfiguredCliPath(onlyProduction, canary)).toBeUndefined();
  });

  it("detects home containment for a nonexistent leaf beneath a symlinked ancestor", async () => {
    const root = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "noli-identity-link-"));
    temps.push(root);
    const standardHome = NodePath.join(root, ".noli");
    await NodeFSP.mkdir(standardHome, { recursive: true });
    const symlinkToStandard = NodePath.join(root, "alias-home");
    await NodeFSP.symlink(standardHome, symlinkToStandard);
    const nonexistentLeaf = NodePath.join(symlinkToStandard, "nested", "userdata");

    const canonicalStandard = resolveCanonicalPathSync(standardHome, NodePath, NodeFS.realpathSync);
    const syncResolved = resolveCanonicalPathSync(nonexistentLeaf, NodePath, NodeFS.realpathSync);
    const asyncResolved = await resolveCanonicalPath(nonexistentLeaf, NodePath, NodeFSP.realpath);

    const platform = HostProcess.Platform.defaultValue();
    expect(syncResolved).toBe(asyncResolved);
    expect(isPathWithinDirectory(syncResolved, canonicalStandard, platform)).toBe(true);
    expect(
      isPathWithinDirectory(
        resolveCanonicalPathSync(
          NodePath.join(root, ".noli-canary", "nested"),
          NodePath,
          NodeFS.realpathSync,
        ),
        canonicalStandard,
        platform,
      ),
    ).toBe(false);
  });
});

describe("Canary isolation static guard", () => {
  const repoRoot = NodePath.resolve(import.meta.dirname, "../../..");
  const scanRoots = [
    NodePath.join(repoRoot, "apps/server/src"),
    NodePath.join(repoRoot, "apps/desktop/src"),
    NodePath.join(repoRoot, "scripts/headless"),
  ];
  const forbiddenPatterns: ReadonlyArray<{ readonly label: string; readonly regex: RegExp }> = [
    { label: "direct .NOLI_HOME read", regex: /\.NOLI_HOME\b/ },
    { label: 'bracket ["NOLI_HOME"] read', regex: /\[["']NOLI_HOME["']\]/ },
    { label: 'Config.String("NOLI_HOME")', regex: /Config\.String\("NOLI_HOME"\)/ },
    { label: 'trimmedString("NOLI_HOME")', regex: /trimmedString\("NOLI_HOME"\)/ },
    { label: '".local", "lib", "noli"', regex: /"\.local",\s*"lib",\s*"noli"/ },
    { label: "hardcoded lib/noli", regex: /lib\/noli(?![-\w])/ },
    { label: "hardcoded lib\\noli", regex: /lib\\noli(?![-\w])/ },
    { label: "hardcoded noli.service", regex: /\bnoli\.service\b/ },
    { label: "hardcoded codes.noli.server", regex: /\bcodes\.noli\.server\b/ },
    { label: "hardcoded codes.noli.update", regex: /\bcodes\.noli\.update\b/ },
    { label: "hardcoded --unit=noli-update-", regex: /--unit=noli-update-/ },
    { label: "hardcoded journalctl --user -u noli", regex: /journalctl --user -u noli(?![-\w])/ },
    { label: "hardcoded Windows server task template", regex: /`Noli server \$\{/ },
    { label: "hardcoded Windows PowerShell stop task", regex: /"Noli server \$\(/ },
  ];

  // Legitimate single-source-of-truth config readers and non-Canary packaging boundaries only.
  const allowlist = new Set([
    "apps/desktop/src/app/DesktopConfig.ts",
    "apps/desktop/src/app/DesktopPreReadyPlatform.ts",
    "apps/desktop/src/flatpak/FlatpakHost.ts",
  ]);
  // Narrow line-level exceptions (e.g. Debian .deb package directory which is Standard-only).
  const lineAllowlist = new Map<string, RegExp>([
    ["apps/server/src/service/UserService.ts", /^const PACKAGE_LIB_DIR = "\/usr\/lib\/noli";$/],
  ]);

  function walkProductionFiles(dir: string): Array<string> {
    const found: Array<string> = [];
    for (const entry of NodeFS.readdirSync(dir, { withFileTypes: true })) {
      const full = NodePath.join(dir, entry.name);
      if (entry.isDirectory()) {
        found.push(...walkProductionFiles(full));
        continue;
      }
      if (!/\.(ts|tsx|sh)$/.test(entry.name)) continue;
      if (/\.(test|spec|story|testkit)\.(ts|tsx)$/.test(entry.name)) continue;
      found.push(full);
    }
    return found;
  }

  function stripCommentLines(source: string, isShell: boolean): Array<string> {
    let inBlock = false;
    return source.split("\n").map((line) => {
      const trimmed = line.trim();
      if (isShell) return trimmed.startsWith("#") ? "" : line;
      if (inBlock) {
        if (trimmed.includes("*/")) inBlock = false;
        return "";
      }
      if (trimmed.startsWith("//") || trimmed.startsWith("*")) return "";
      if (trimmed.startsWith("/*")) {
        if (!trimmed.includes("*/")) inBlock = true;
        return "";
      }
      return line;
    });
  }

  it("forbids stray hardcoded Standard-channel home, lib, and service identifiers in production code", () => {
    const violations: Array<string> = [];
    for (const root of scanRoots) {
      for (const file of walkProductionFiles(root)) {
        const rel = NodePath.relative(repoRoot, file).replaceAll("\\", "/");
        if (allowlist.has(rel)) continue;
        const allowedLine = lineAllowlist.get(rel);
        const lines = stripCommentLines(NodeFS.readFileSync(file, "utf8"), rel.endsWith(".sh"));
        lines.forEach((line, index) => {
          const trimmed = line.trim();
          if (allowedLine?.test(trimmed)) return;
          for (const rule of forbiddenPatterns) {
            if (rule.regex.test(line)) {
              violations.push(`${rel}:${index + 1} [${rule.label}]: ${trimmed}`);
            }
          }
        });
      }
    }
    expect(violations).toEqual([]);
  });
});

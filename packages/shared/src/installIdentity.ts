import {
  WINDOWS_CANARY_INSTALLER_GUID,
  WINDOWS_INSTALLER_GUID,
  windowsInstallerKeys,
} from "./windowsInstaller.ts";

/**
 * Installation identity separates side-by-side Canary installs from Standard (Stable/Nightly)
 * installs across desktop, headless server, CLI, WSL, and packaging without any Node built-ins.
 */
export type InstallProfile = "standard" | "canary";

export interface InstallIdentity {
  readonly profile: InstallProfile;
  readonly isCanary: boolean;
  readonly displayName: string;
  readonly homeDirName: ".noli" | ".noli-canary";
  readonly homeEnvVar: "NOLI_HOME" | "NOLI_CANARY_HOME";
  readonly cliPathEnvVar: "NOLI_CLI_PATH" | "NOLI_CANARY_CLI_PATH";
  readonly userDataDirName: "noli-v2" | "noli-canary";
  readonly windowsLocalAppDataDirName: "noli" | "noli-canary";
  readonly appId: "codes.noli" | "codes.noli.canary";
  readonly packageName: "noli" | "noli-canary";
  readonly scheme: "noli" | "noli-canary";
  readonly linuxDesktopEntryName: "com.noli.Noli.desktop" | "com.noli.Noli.Canary.desktop";
  readonly linuxStartupWmClass: "com.noli.Noli" | "com.noli.Noli.Canary";
  readonly linuxDataDirName: "noli" | "noli-canary";
  readonly kdeCaptureDesktopFile:
    | "com.noli.Noli.KdeCapture.desktop"
    | "com.noli.Noli.Canary.KdeCapture.desktop";
  readonly kdeCaptureDisplayName: "Noli SnapShots" | "Noli (Canary) SnapShots";
  readonly cliCommand: "noli" | "noli-canary";
  readonly windowsCliCommand: "noli.cmd" | "noli-canary.cmd";
  readonly cliShimMarker: string;
  readonly headlessLibDirName: "noli" | "noli-canary";
  readonly defaultPort: 3773 | 3774;
  readonly systemdUnit: "noli.service" | "noli-canary.service";
  readonly systemdServiceDescription: "Noli server" | "Noli (Canary) server";
  readonly systemdUpdatePrefix: "noli-update-" | "noli-canary-update-";
  readonly launchdLabel: "codes.noli.server" | "codes.noli.canary.server";
  readonly launchdUpdatePrefix: "codes.noli.update." | "codes.noli.canary.update.";
  readonly serviceManagedMarker: string;
  readonly windowsInstallCommandMarker: string;
  readonly windowsTaskPrefix: "Noli" | "Noli Canary";
  readonly windowsInstallerGuid: string;
  readonly windowsInstallerKeys: readonly [string, string];
  readonly macBundleName: "Noli.app" | "Noli (Canary).app";
}

const CANARY_VERSION_PATTERN =
  /^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)-canary\.[1-9]\d{7}\.(?:0|[1-9][0-9]*)$/;

export const isCanaryBuildVersion = (version: string): boolean =>
  CANARY_VERSION_PATTERN.test(version);

export const installProfileOf = (version: string, isDevelopment = false): InstallProfile =>
  !isDevelopment && isCanaryBuildVersion(version) ? "canary" : "standard";

const STANDARD_INSTALL_IDENTITY: InstallIdentity = {
  profile: "standard",
  isCanary: false,
  displayName: "Noli",
  homeDirName: ".noli",
  homeEnvVar: "NOLI_HOME",
  cliPathEnvVar: "NOLI_CLI_PATH",
  userDataDirName: "noli-v2",
  windowsLocalAppDataDirName: "noli",
  appId: "codes.noli",
  packageName: "noli",
  scheme: "noli",
  linuxDesktopEntryName: "com.noli.Noli.desktop",
  linuxStartupWmClass: "com.noli.Noli",
  linuxDataDirName: "noli",
  kdeCaptureDesktopFile: "com.noli.Noli.KdeCapture.desktop",
  kdeCaptureDisplayName: "Noli SnapShots",
  cliCommand: "noli",
  windowsCliCommand: "noli.cmd",
  // Ownership checks use `.includes(marker)`; standard and canary markers must never be substrings of each other.
  cliShimMarker: "Written by Noli: runs the desktop app's bundled noli CLI.",
  headlessLibDirName: "noli",
  defaultPort: 3773,
  systemdUnit: "noli.service",
  systemdServiceDescription: "Noli server",
  systemdUpdatePrefix: "noli-update-",
  launchdLabel: "codes.noli.server",
  launchdUpdatePrefix: "codes.noli.update.",
  serviceManagedMarker: "Managed by Noli (noli service install). Do not edit.",
  windowsInstallCommandMarker: "rem Managed by Noli (noli.exe install). Do not edit.",
  windowsTaskPrefix: "Noli",
  windowsInstallerGuid: WINDOWS_INSTALLER_GUID,
  windowsInstallerKeys: windowsInstallerKeys(WINDOWS_INSTALLER_GUID),
  macBundleName: "Noli.app",
};

const CANARY_INSTALL_IDENTITY: InstallIdentity = {
  profile: "canary",
  isCanary: true,
  displayName: "Noli (Canary)",
  homeDirName: ".noli-canary",
  homeEnvVar: "NOLI_CANARY_HOME",
  cliPathEnvVar: "NOLI_CANARY_CLI_PATH",
  userDataDirName: "noli-canary",
  windowsLocalAppDataDirName: "noli-canary",
  appId: "codes.noli.canary",
  packageName: "noli-canary",
  scheme: "noli-canary",
  linuxDesktopEntryName: "com.noli.Noli.Canary.desktop",
  linuxStartupWmClass: "com.noli.Noli.Canary",
  linuxDataDirName: "noli-canary",
  kdeCaptureDesktopFile: "com.noli.Noli.Canary.KdeCapture.desktop",
  kdeCaptureDisplayName: "Noli (Canary) SnapShots",
  cliCommand: "noli-canary",
  windowsCliCommand: "noli-canary.cmd",
  cliShimMarker: "Written by Noli Canary: runs the desktop app's bundled noli-canary CLI.",
  headlessLibDirName: "noli-canary",
  defaultPort: 3774,
  systemdUnit: "noli-canary.service",
  systemdServiceDescription: "Noli (Canary) server",
  systemdUpdatePrefix: "noli-canary-update-",
  launchdLabel: "codes.noli.canary.server",
  launchdUpdatePrefix: "codes.noli.canary.update.",
  serviceManagedMarker: "Managed by Noli Canary (noli-canary service install). Do not edit.",
  windowsInstallCommandMarker: "rem Managed by Noli Canary (noli-canary install). Do not edit.",
  windowsTaskPrefix: "Noli Canary",
  windowsInstallerGuid: WINDOWS_CANARY_INSTALLER_GUID,
  windowsInstallerKeys: windowsInstallerKeys(WINDOWS_CANARY_INSTALLER_GUID),
  macBundleName: "Noli (Canary).app",
};

export const installIdentityForProfile = (profile: InstallProfile): InstallIdentity =>
  profile === "canary" ? CANARY_INSTALL_IDENTITY : STANDARD_INSTALL_IDENTITY;

export const resolveInstallIdentity = (version: string, isDevelopment = false): InstallIdentity =>
  installIdentityForProfile(installProfileOf(version, isDevelopment));

export const readConfiguredHome = (
  env: Readonly<Record<string, string | undefined>>,
  identity: Pick<InstallIdentity, "homeEnvVar">,
): string | undefined => {
  const value = env[identity.homeEnvVar]?.trim();
  return value && value.length > 0 ? value : undefined;
};

export const readConfiguredCliPath = (
  env: Readonly<Record<string, string | undefined>>,
  identity: Pick<InstallIdentity, "cliPathEnvVar">,
): string | undefined => {
  const value = env[identity.cliPathEnvVar]?.trim();
  return value && value.length > 0 ? value : undefined;
};

interface PathOps {
  readonly resolve: (...segments: ReadonlyArray<string>) => string;
  readonly dirname: (value: string) => string;
  readonly basename: (value: string) => string;
  readonly join: (...segments: ReadonlyArray<string>) => string;
}

/**
 * Resolves `targetPath` through the deepest existing ancestor so a nonexistent leaf under a
 * symlinked directory still resolves its real parent before home-containment checks.
 */
export function resolveCanonicalPathSync(
  targetPath: string,
  pathOps: PathOps,
  realPathSync: (candidate: string) => string,
): string {
  let current = pathOps.resolve(targetPath);
  const tail: Array<string> = [];
  for (;;) {
    try {
      const real = realPathSync(current);
      return tail.length === 0 ? real : pathOps.join(real, ...tail.reverse());
    } catch {
      const parent = pathOps.dirname(current);
      if (parent === current) {
        return tail.length === 0 ? current : pathOps.join(current, ...tail.reverse());
      }
      tail.push(pathOps.basename(current));
      current = parent;
    }
  }
}

export async function resolveCanonicalPath(
  targetPath: string,
  pathOps: PathOps,
  realPath: (candidate: string) => Promise<string>,
): Promise<string> {
  let current = pathOps.resolve(targetPath);
  const tail: Array<string> = [];
  for (;;) {
    try {
      const real = await realPath(current);
      return tail.length === 0 ? real : pathOps.join(real, ...tail.reverse());
    } catch {
      const parent = pathOps.dirname(current);
      if (parent === current) {
        return tail.length === 0 ? current : pathOps.join(current, ...tail.reverse());
      }
      tail.push(pathOps.basename(current));
      current = parent;
    }
  }
}

const normalizeForContainment = (value: string, platform: NodeJS.Platform): string => {
  const normalized = value.replaceAll("\\", "/").replace(/\/+$/, "") || "/";
  return platform === "win32" || platform === "darwin" ? normalized.toLowerCase() : normalized;
};

/** True when `candidateCanonical` equals `baseCanonical` or sits inside it. */
export function isPathWithinDirectory(
  candidateCanonical: string,
  baseCanonical: string,
  platform: NodeJS.Platform,
): boolean {
  const candidate = normalizeForContainment(candidateCanonical, platform);
  const base = normalizeForContainment(baseCanonical, platform);
  return candidate === base || (base === "/" ? true : candidate.startsWith(`${base}/`));
}

export const canaryDefaultHomeCollisionMessage = (
  candidatePath: string,
  defaultStandardHome: string,
): string =>
  `Noli (Canary) will not open or write inside the standard Noli home (${defaultStandardHome}; resolved ${candidatePath}). Unset NOLI_CANARY_HOME or pass a separate --base-dir (default: ~/.noli-canary).`;

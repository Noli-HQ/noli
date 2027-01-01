// oxlint-disable effecttsgo/node-builtin-import -- runs before any layer: pre-ready Electron setup already writes into the home.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import {
  canaryDefaultHomeCollisionMessage,
  isPathWithinDirectory,
  readConfiguredHome,
  resolveCanonicalPathSync,
  resolveInstallIdentity,
} from "@noli/shared/installIdentity";
import { findLegacyNoliHomeMarker, legacyNoliHomeMessage } from "@noli/shared/legacyNoliHome";
import * as Option from "effect/Option";
import * as Electron from "electron";
import { msg } from "gt-i18n";

import { m } from "../i18n/messages.ts";
import { resolveDesktopBaseDir } from "./DesktopStatePaths.ts";

const isDevelopmentEnv = (env: NodeJS.ProcessEnv): boolean =>
  (env.VITE_DEV_SERVER_URL?.trim().length ?? 0) > 0;

/** The Noli 0.1.x marker in this app's home, decided by `lstat` alone. */
export function findDesktopLegacyNoliHomeMarker(input: {
  readonly env: NodeJS.ProcessEnv;
  readonly homeDirectory: string;
  readonly appVersion?: string | undefined;
}): string | undefined {
  const identity = resolveInstallIdentity(input.appVersion ?? "", isDevelopmentEnv(input.env));
  const baseDir = resolveDesktopBaseDir({
    homeDirectory: input.homeDirectory,
    joinPath: NodePath.join,
    noliHome: Option.fromUndefinedOr(readConfiguredHome(input.env, identity)),
    homeDirName: identity.homeDirName,
  });
  return findLegacyNoliHomeMarker((probe) => {
    try {
      const stats = NodeFS.lstatSync(NodePath.join(baseDir, probe), { throwIfNoEntry: false });
      if (stats === undefined) return "missing";
      return stats.isDirectory() ? "directory" : "other";
    } catch {
      return "missing";
    }
  });
}

/**
 * Checks whether this launch must stop before touching the home directory: either Canary was
 * pointed at Stable's default `~/.noli`, or the resolved home belongs to Noli 0.1.x.
 */
export function findDesktopStartupHomeRefusal(input: {
  readonly env: NodeJS.ProcessEnv;
  readonly homeDirectory: string;
  readonly appVersion: string;
  readonly platform: NodeJS.Platform;
  readonly realPathSync?: (candidate: string) => string;
}): string | undefined {
  const identity = resolveInstallIdentity(input.appVersion, isDevelopmentEnv(input.env));
  const configured = readConfiguredHome(input.env, identity);
  const baseDir = resolveDesktopBaseDir({
    homeDirectory: input.homeDirectory,
    joinPath: NodePath.join,
    noliHome: Option.fromUndefinedOr(configured),
    homeDirName: identity.homeDirName,
  });
  if (identity.isCanary) {
    const realPath = input.realPathSync ?? ((candidate: string) => NodeFS.realpathSync(candidate));
    const defaultStandardHome = NodePath.join(input.homeDirectory, ".noli");
    const resolvedBase = resolveCanonicalPathSync(baseDir, NodePath, realPath);
    const resolvedStandard = resolveCanonicalPathSync(defaultStandardHome, NodePath, realPath);
    if (isPathWithinDirectory(resolvedBase, resolvedStandard, input.platform)) {
      return canaryDefaultHomeCollisionMessage(resolvedBase, defaultStandardHome);
    }
  }
  const marker = findDesktopLegacyNoliHomeMarker(input);
  return marker === undefined ? undefined : legacyNoliHomeMessage(marker, identity.homeEnvVar);
}

/** Reports the refusal as a startup failure and exits; nothing else in the app starts. */
export function refuseDesktopStartupHome(message: string): void {
  process.stderr.write(`${message}\n`);
  void Electron.app.whenReady().then(() => {
    Electron.dialog.showErrorBox(m(msg("Noli could not start")), message);
    Electron.app.exit(1);
  });
}

export function refuseLegacyNoliHome(marker: string): void {
  refuseDesktopStartupHome(legacyNoliHomeMessage(marker));
}

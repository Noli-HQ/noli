/**
 * What the Windows desktop installer (NSIS, through electron-builder) and the app that updates
 * itself with it must agree on. No Effect: the packager's hooks import it too.
 */

/** Names the installer's registry keys. electron-builder derives this same id from `codes.noli`. */
export const WINDOWS_INSTALLER_GUID = "40eba963-2c08-5fb5-a232-8e91bbf258f4";

/** The installer's own key, which holds `InstallLocation`, and its entry in Installed apps. */
export const WINDOWS_INSTALLER_KEYS = [
  `HKCU\\Software\\${WINDOWS_INSTALLER_GUID}`,
  `HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${WINDOWS_INSTALLER_GUID}`,
] as const;

/** Relative to the install folder. */
export const WINDOWS_FILE_LIST = "resources/install-files.json";

/** Every file a build installs, written by the packager after its last edit. */
export interface WindowsFileList {
  readonly version: string;
  /** As `process.arch` names it. */
  readonly arch: string;
  /** The app's own program: `Noli.exe`, or `Noli (Nightly).exe` for a QA build. */
  readonly program: string;
  readonly files: ReadonlyArray<{
    /** Relative to the install folder, with `/`. */
    readonly path: string;
    readonly size: number;
    readonly sha256: string;
  }>;
}

/** The uninstaller electron-builder puts beside `program`. */
export const windowsUninstallerName = (program: string) => `Uninstall ${program}`;

/**
 * What the Windows desktop installer (NSIS, through electron-builder) and the app that updates
 * itself with it must agree on. No Effect: the packager's hooks import it too.
 */

/** Names the installer's registry keys. electron-builder derives this same id from `codes.noli`. */
export const WINDOWS_INSTALLER_GUID = "40eba963-2c08-5fb5-a232-8e91bbf258f4";

/** electron-builder's UUIDv5 derivation for `codes.noli.canary`. */
export const WINDOWS_CANARY_INSTALLER_GUID = "96ae7143-850d-5dbf-b1e5-12a94eb2b637";

export const windowsInstallerGuid = (isCanary: boolean): string =>
  isCanary ? WINDOWS_CANARY_INSTALLER_GUID : WINDOWS_INSTALLER_GUID;

export const windowsInstallerKeys = (guid: string): readonly [string, string] => [
  `HKCU\\Software\\${guid}`,
  `HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\${guid}`,
];

/** The installer's own key, which holds `InstallLocation`, and its entry in Installed apps. */
export const WINDOWS_INSTALLER_KEYS = windowsInstallerKeys(WINDOWS_INSTALLER_GUID);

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
